#!/usr/bin/env node
/**
 * Gate 1: Real PostgreSQL 16 verification for durable NDR polling,
 * monotonic lease_token fencing, crash recovery, and cross-source deduplication.
 *
 * Uses an isolated synthetic tenant and cleans up all test rows on exit.
 * Zero TMS writes. Zero paid LLM calls.
 */

import assert from "node:assert/strict";
import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { registerHooks } from "node:module";
import { pathToFileURL } from "node:url";
import pg from "pg";

const REPO_ROOT = process.cwd();
registerHooks({
  resolve(specifier, context, nextResolve) {
    if (specifier.startsWith("@/")) {
      const target = path.join(REPO_ROOT, "src", specifier.slice(2));
      return nextResolve(pathToFileURL(fs.existsSync(target + ".ts") ? target + ".ts" : target).href, context);
    }
    if ((specifier.startsWith("./") || specifier.startsWith("../")) && context.parentURL?.endsWith(".ts") && !path.extname(specifier)) {
      const base = path.resolve(path.dirname(new URL(context.parentURL).pathname), specifier);
      if (fs.existsSync(base + ".ts")) return nextResolve(pathToFileURL(base + ".ts").href, context);
    }
    return nextResolve(specifier, context);
  },
});

const DATABASE_URL = process.env.DATABASE_URL?.trim() || "postgres://127.0.0.1:5432/dellivery_ndr_rescue";
const parsedDb = new URL(DATABASE_URL);
if (!["127.0.0.1", "localhost", "::1"].includes(parsedDb.hostname)) {
  console.error("Safety stop: DATABASE_URL must target localhost");
  process.exit(1);
}

const { PostgresNdrPollRunStore, emptyPollCounts } = await import(pathToFileURL(path.join(REPO_ROOT, "src/lib/tms/ndr-poller.ts")).href);
const { ingestNdrRecord } = await import(pathToFileURL(path.join(REPO_ROOT, "src/lib/tms/ndr-ingestion.ts")).href);
const { PostgresConversationStore } = await import(pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/store.postgres.ts")).href);
const { ConversationOrchestrator } = await import(pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/orchestrator.ts")).href);
const { encryptAead, decryptAead, loadAeadKeyringFromEnv } = await import(pathToFileURL(path.join(REPO_ROOT, "src/lib/crypto/aead.ts")).href);

const keyB64 = crypto.randomBytes(32).toString("base64");
const keyring = loadAeadKeyringFromEnv({ APP_ACTIVE_KEY_ID: "k1", APP_ENCRYPTION_KEYS: JSON.stringify({ k1: keyB64 }) });
const tenantId = `gate1-test-${crypto.randomBytes(4).toString("hex")}`;

const pool = new pg.Pool({ connectionString: DATABASE_URL, max: 6 });
const runStore = new PostgresNdrPollRunStore(pool);
const convStore = new PostgresConversationStore(pool, {
  decryptPayload: (input) =>
    decryptAead(input.ciphertext, { tenantId: input.tenantId, table: input.table, column: input.column, recordId: input.recordId }, keyring),
});
const orchestrator = new ConversationOrchestrator({
  store: convStore,
  llm: { completeJson: async () => ({ ok: false, errorCode: "provider_unavailable" }) },
});
const encryptInboxPayload = (t, id, p) =>
  encryptAead(p, { tenantId: t, table: "inbox_events", column: "event_payload_encrypted", recordId: id }, keyring);

try {
  await pool.query(`INSERT INTO tenants (id, name, status) VALUES ($1, $2, 'active')`, [tenantId, `Gate 1 Test (${tenantId})`]);

  // 1. Concurrent acquireOrResumeRun(): exactly 1 winner, 1 null
  const [acqA, acqB] = await Promise.all([
    runStore.acquireOrResumeRun({ tenantId, workerId: "w1", mode: "incremental", perPage: 50, leaseDurationMs: 30_000 }),
    runStore.acquireOrResumeRun({ tenantId, workerId: "w2", mode: "incremental", perPage: 50, leaseDurationMs: 30_000 }),
  ]);
  const winners = [acqA, acqB].filter(Boolean);
  assert.equal(winners.length, 1, "Exactly one worker must acquire the lease");
  const run1 = winners[0];
  assert.equal(run1.leaseToken, 1);
  console.log("PASS 1: Concurrent acquire -> 1 winner (token=1), 1 null");

  // 2. Expired lease reclaim increments lease_token monotonically (even for SAME workerId!)
  await pool.query(
    `UPDATE ndr_poll_runs SET lease_expires_at = clock_timestamp() - interval '10 seconds' WHERE id = $1`,
    [run1.id]
  );
  const run2 = await runStore.acquireOrResumeRun({
    tenantId,
    workerId: run1.leaseOwner, // same workerId!
    mode: "incremental",
    perPage: 50,
    leaseDurationMs: 30_000,
  });
  assert.ok(run2);
  assert.equal(run2.id, run1.id);
  assert.equal(run2.leaseToken, 2, "Reclaimed lease must strictly increment lease_token");
  console.log("PASS 2: Expired lease reclaimed (same workerId) -> lease_token incremented 1 -> 2");

  // 3. Stale lease holder (token=1) cannot recordPageProgress()
  const staleProg = await runStore.recordPageProgress({
    runId: run1.id,
    tenantId,
    workerId: run1.leaseOwner,
    leaseToken: 1,
    nextPage: 99,
    pagesCompleted: 99,
    counts: emptyPollCounts(),
    leaseDurationMs: 30_000,
  });
  assert.equal(staleProg, false);
  const checkAfterStaleProg = await pool.query(`SELECT next_page, pages_completed FROM ndr_poll_runs WHERE id = $1`, [run1.id]);
  assert.equal(Number(checkAfterStaleProg.rows[0].next_page), 1);
  console.log("PASS 3: Stale lease_token=1 rejected by recordPageProgress (DB unchanged)");

  // 4. Stale lease holder (token=1) cannot finishRun()
  const staleFin = await runStore.finishRun({
    runId: run1.id,
    tenantId,
    workerId: run1.leaseOwner,
    leaseToken: 1,
    status: "completed",
    counts: emptyPollCounts(),
    lastErrorCode: null,
  });
  assert.equal(staleFin, false);
  const checkStatus = await pool.query(`SELECT status FROM ndr_poll_runs WHERE id = $1`, [run1.id]);
  assert.equal(checkStatus.rows[0].status, "in_progress");
  console.log("PASS 4: Stale lease_token=1 rejected by finishRun (remains in_progress)");

  // 5. Crash after ingestion but before checkpoint update -> recovery deduplicates cleanly
  const ndrEvent = { ndr_id: `NDR-${tenantId}-1`, awb: `AWB-${tenantId}-1`, reason_code: "ADDRESS_ISSUE" };
  const ing1 = await ingestNdrRecord({ tenantId, source: "tms_poll", orchestrator, encryptInboxPayload }, ndrEvent);
  assert.equal(ing1.outcome, "ingested");
  // Simulate crash before recordPageProgress() — re-ingesting same NDR after recovery must deduplicate
  const ing2 = await ingestNdrRecord({ tenantId, source: "tms_poll", orchestrator, encryptInboxPayload }, ndrEvent);
  assert.equal(ing2.outcome, "already_ingested");
  assert.equal(ing2.conversationId, ing1.conversationId);
  console.log("PASS 5: Simulated re-ingestion after interruption deduplicated cleanly");

  // 6. Cross-source duplicate (tms_poll -> tms_webhook) deduplicates to the exact same conversation
  const ingWh = await ingestNdrRecord({ tenantId, source: "tms_webhook", orchestrator, encryptInboxPayload }, ndrEvent);
  assert.equal(ingWh.outcome, "already_ingested");
  assert.equal(ingWh.conversationId, ing1.conversationId);
  const convCount = await pool.query(`SELECT count(*)::int AS cnt FROM conversations WHERE tenant_id = $1`, [tenantId]);
  assert.equal(convCount.rows[0].cnt, 1);
  console.log("PASS 6: Cross-source duplicate (tms_poll vs tms_webhook) -> 1 conversation");

  // 7. Concurrent progress updates cannot overwrite newer progress
  const activeProg = await runStore.recordPageProgress({
    runId: run2.id,
    tenantId,
    workerId: run2.leaseOwner,
    leaseToken: 2,
    nextPage: 3,
    pagesCompleted: 2,
    counts: { ...emptyPollCounts(), ingested: 1 },
    leaseDurationMs: 30_000,
  });
  assert.equal(activeProg, true);
  const lateStale = await runStore.recordPageProgress({
    runId: run1.id,
    tenantId,
    workerId: run1.leaseOwner,
    leaseToken: 1,
    nextPage: 2,
    pagesCompleted: 1,
    counts: emptyPollCounts(),
    leaseDurationMs: 30_000,
  });
  assert.equal(lateStale, false);
  const finalRow = await pool.query(`SELECT next_page, pages_completed FROM ndr_poll_runs WHERE id = $1`, [run2.id]);
  assert.equal(Number(finalRow.rows[0].next_page), 3);
  assert.equal(Number(finalRow.rows[0].pages_completed), 2);
  console.log("PASS 7: Sequential active-then-stale progress update blocked; next_page=3 preserved");

  // Extra check: verifyLeaseOwnership matches active token=2 and rejects stale token=1
  assert.equal(
    await runStore.verifyLeaseOwnership({ runId: run2.id, tenantId, workerId: run2.leaseOwner, leaseToken: 2 }),
    true
  );
  assert.equal(
    await runStore.verifyLeaseOwnership({ runId: run1.id, tenantId, workerId: run1.leaseOwner, leaseToken: 1 }),
    false
  );
  console.log("PASS 8: verifyLeaseOwnership accepts token=2 and rejects stale token=1");

  // 9 & 10. Expired lease WITHOUT reclaim (same owner & active token=2) must be rejected by both writes
  await pool.query(
    `UPDATE ndr_poll_runs SET lease_expires_at = clock_timestamp() - interval '10 seconds' WHERE id = $1`,
    [run2.id]
  );
  const expProg = await runStore.recordPageProgress({
    runId: run2.id,
    tenantId,
    workerId: run2.leaseOwner,
    leaseToken: 2,
    nextPage: 99,
    pagesCompleted: 99,
    counts: emptyPollCounts(),
    leaseDurationMs: 30_000,
  });
  assert.equal(expProg, false);
  const rowAfterExpProg = await pool.query(
    `SELECT next_page, pages_completed, status FROM ndr_poll_runs WHERE id = $1`,
    [run2.id]
  );
  assert.equal(Number(rowAfterExpProg.rows[0].next_page), 3);
  assert.equal(Number(rowAfterExpProg.rows[0].pages_completed), 2);
  console.log("PASS 9: Expired lease (no reclaim, same owner & token=2) rejected by recordPageProgress");

  const expFin = await runStore.finishRun({
    runId: run2.id,
    tenantId,
    workerId: run2.leaseOwner,
    leaseToken: 2,
    status: "completed",
    counts: emptyPollCounts(),
    lastErrorCode: null,
  });
  assert.equal(expFin, false);
  const rowAfterExpFin = await pool.query(
    `SELECT status FROM ndr_poll_runs WHERE id = $1`,
    [run2.id]
  );
  assert.equal(rowAfterExpFin.rows[0].status, "in_progress");
  console.log("PASS 10: Expired lease (no reclaim, same owner & token=2) rejected by finishRun");

  // Restore active expiry before final clean completion
  await pool.query(
    `UPDATE ndr_poll_runs SET lease_expires_at = clock_timestamp() + interval '30 seconds' WHERE id = $1`,
    [run2.id]
  );

  const done = await runStore.finishRun({
    runId: run2.id,
    tenantId,
    workerId: run2.leaseOwner,
    leaseToken: 2,
    status: "completed",
    counts: { ...emptyPollCounts(), ingested: 1 },
    lastErrorCode: null,
  });
  assert.equal(done, true);
  console.log("ALL 10 REAL POSTGRESQL 16 GATE 1 TESTS PASSED");
} finally {
  // Clean up strictly the isolated synthetic tenant rows
  await pool.query(`DELETE FROM timeline_events WHERE tenant_id = $1`, [tenantId]).catch(() => {});
  await pool.query(`DELETE FROM inbox_events WHERE tenant_id = $1`, [tenantId]).catch(() => {});
  await pool.query(`DELETE FROM conversations WHERE tenant_id = $1`, [tenantId]).catch(() => {});
  await pool.query(`DELETE FROM ndr_poll_runs WHERE tenant_id = $1`, [tenantId]).catch(() => {});
  await pool.query(`DELETE FROM tenants WHERE id = $1`, [tenantId]).catch(() => {});
  await pool.end();
}
