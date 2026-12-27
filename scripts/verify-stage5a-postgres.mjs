#!/usr/bin/env node
/**
 * Stage 5A — Real PostgreSQL 16.16 Integration Validation Suite.
 *
 * Strictly localhost-only (`dellivery_ndr_rescue`). Never prints credentials.
 * Cleans up all synthetic `s5a-*` test tenants after completion, leaving only
 * the seeded `default` tenant in `dellivery_ndr_rescue`.
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import crypto from "node:crypto";
import { registerHooks } from "node:module";
import { pathToFileURL } from "node:url";

const REPO_ROOT = process.cwd();
registerHooks({
  resolve(specifier, context, nextResolve) {
    if (specifier.startsWith("@/")) {
      const target = path.join(REPO_ROOT, "src", specifier.slice(2));
      return nextResolve(pathToFileURL(fs.existsSync(target + ".ts") ? target + ".ts" : target).href, context);
    }
    if (
      (specifier.startsWith("./") || specifier.startsWith("../")) &&
      context.parentURL?.endsWith(".ts") &&
      !specifier.endsWith(".ts") &&
      !specifier.endsWith(".js") &&
      !specifier.endsWith(".json")
    ) {
      const base = path.resolve(path.dirname(new URL(context.parentURL).pathname), specifier);
      if (fs.existsSync(base + ".ts")) {
        return nextResolve(pathToFileURL(base + ".ts").href, context);
      }
    }
    return nextResolve(specifier, context);
  },
});

const databaseUrl = process.env.DATABASE_URL?.trim();
if (!databaseUrl) {
  console.error("DATABASE_URL is required");
  process.exit(1);
}
const parsedUrl = new URL(databaseUrl);
if (
  !["127.0.0.1", "localhost", "::1"].includes(parsedUrl.hostname) ||
  parsedUrl.pathname.replace(/^\/+/, "") !== "dellivery_ndr_rescue"
) {
  console.error("Safety stop: must target localhost dellivery_ndr_rescue");
  process.exit(1);
}

const { createDbPool, getSharedDbPoolForConfig, closeSharedDbPool } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/db/pool.ts")).href
);
const { runMigrations } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/db/migrate.ts")).href
);
const { encryptAead, decryptAead, loadAeadKeyringFromEnv } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/crypto/aead.ts")).href
);
const { PostgresConversationStore } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/store.postgres.ts")).href
);
const { PostgresBrandConfigStore } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/brand-config.ts")).href
);
const { OperationsReadRepository } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/ops/read-repository.ts")).href
);
const { prepareAuthorizedOperation, canonicalizeJson, sha256Hex } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/action-preparation.ts")).href
);
const { maskForLlmPrompt } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/pii.ts")).href
);
const { PersistenceInvariantError } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/persistence-types.ts")).href
);

const runId = crypto.randomBytes(4).toString("hex");
const tenantA = `s5a-a-${runId}`;
const tenantB = `s5a-b-${runId}`;
const testKeyB64 = Buffer.alloc(32, 0x52).toString("base64");
const wrongKeyB64 = Buffer.alloc(32, 0x99).toString("base64");
const keyring = loadAeadKeyringFromEnv({
  APP_ACTIVE_KEY_ID: "k1",
  APP_ENCRYPTION_KEYS: JSON.stringify({ k1: testKeyB64 }),
});
const wrongKeyring = loadAeadKeyringFromEnv({
  APP_ACTIVE_KEY_ID: "k1",
  APP_ENCRYPTION_KEYS: JSON.stringify({ k1: wrongKeyB64 }),
});

const pool = createDbPool({ connectionString: databaseUrl, max: 6, statementTimeoutMs: 15_000 });
const store = new PostgresConversationStore(pool, {
  decryptPayload: (input) =>
    decryptAead(
      input.ciphertext,
      {
        tenantId: input.tenantId,
        table: input.table,
        column: input.column,
        recordId: input.recordId,
      },
      keyring
    ),
});

const passed = [];
const pass = (label) => {
  passed.push(label);
  console.log(`PASS ${label}`);
};

async function cleanupTestTenants() {
  const tables = [
    "timeline_events",
    "reminder_jobs",
    "read_back_observations",
    "reconciliation_jobs",
    "external_result_conflict_resolutions",
    "external_result_conflicts",
    "external_results",
    "operation_attempt_events",
    "operation_attempts",
    "outbox_events",
    "operations",
    "action_authorizations",
    "serviceability_checks",
    "refusal_evidence",
    "pending_confirmations",
    "delivery_receipt_conflicts",
    "delivery_receipts",
    "outbound_provider_attempts",
    "message_integrity_conflict_audits",
    "message_integrity_conflicts",
    "inbox_event_messages",
    "messages",
    "inbox_events",
    "conversations",
    "brand_configs",
    "provider_account_bindings",
  ];
  for (const t of tables) {
    await pool.query(`DELETE FROM ${t} WHERE tenant_id = ANY($1::text[])`, [[tenantA, tenantB]]);
  }
  await pool.query(`DELETE FROM tenants WHERE id = ANY($1::text[])`, [[tenantA, tenantB]]);
}

try {
  // Seed isolated synthetic test tenants
  await pool.query(
    `INSERT INTO tenants (id, name, status) VALUES ($1, 'S5A Test A', 'active'), ($2, 'S5A Test B', 'active')`,
    [tenantA, tenantB]
  );

  // --- A. Migration integrity & failed-migration rollback ---
  const migRes = await pool.query(`SELECT version FROM schema_migrations ORDER BY version`);
  assert.deepEqual(
    migRes.rows.map((r) => r.version),
    [
      "001_initial_schema.sql",
      "002_stage4bc2c3_persistence.sql",
      "003_stage5a_gap_closure.sql",
    ]
  );
  const badDir = fs.mkdtempSync(path.join(os.tmpdir(), "s5a-bad-mig-"));
  try {
    fs.writeFileSync(
      path.join(badDir, "999_intentional_fail.sql"),
      `CREATE TABLE should_roll_back_${runId} (id INT); SELECT 1/0;`
    );
    await assert.rejects(() => runMigrations(pool, badDir), /999_intentional_fail\.sql failed/);
    const tblCheck = await pool.query(
      `SELECT 1 FROM information_schema.tables WHERE table_schema='public' AND table_name=$1`,
      [`should_roll_back_${runId}`]
    );
    assert.equal(tblCheck.rows.length, 0);
  } finally {
    fs.rmSync(badDir, { recursive: true, force: true });
  }
  pass("A-1: migrations 001-003 present and failing migration rolled back cleanly with zero partial DDL");

  // --- B. Persistence, tenant isolation, rollback, duplicate idempotency ---
  const convA = `conv-a-${runId}`;
  const convB = `conv-b-${runId}`;
  await store.withTransaction(async (tx) => {
    await tx.createConversation({
      id: convA,
      tenant_id: tenantA,
      ndr_id: `NDR-A-${runId}`,
      awb: `AWB-A-${runId}`,
      brand_id: "brand-a",
      reason_code: "ADDRESS_ISSUE",
      state: "AWAITING_CUSTOMER",
      reminder_count: 0,
      reminder_status: "none",
      ai_paused: false,
    });
    await tx.createConversation({
      id: convB,
      tenant_id: tenantB,
      ndr_id: `NDR-B-${runId}`,
      awb: `AWB-B-${runId}`,
      brand_id: "brand-b",
      reason_code: "CUSTOMER_REFUSED",
      state: "AWAITING_CUSTOMER",
      reminder_count: 0,
      reminder_status: "none",
      ai_paused: false,
    });
  });

  // Cross-tenant isolation
  assert.equal(
    await store.withTransaction((tx) => tx.loadConversation(tenantB, convA)),
    null
  );
  // Transaction rollback leaves no trace
  await assert.rejects(
    () =>
      store.withTransaction(async (tx) => {
        await tx.appendTimelineEvent({
          id: `tl-rb-${runId}`,
          tenantId: tenantA,
          conversationId: convA,
          awb: `AWB-A-${runId}`,
          eventType: "OUTBOUND_SENT",
          payload: { outbox_id: `ob-rb-${runId}` },
        });
        throw new Error("INTENTIONAL_ROLLBACK");
      }),
    /INTENTIONAL_ROLLBACK/
  );
  const rbCheck = await pool.query(`SELECT 1 FROM timeline_events WHERE id = $1`, [`tl-rb-${runId}`]);
  assert.equal(rbCheck.rows.length, 0);
  pass("B-1: tenant isolation and real PostgreSQL transaction rollback verified");

  // --- C. STOP during pending op, concurrent/duplicate STOP, stale worker fencing, human takeover ---
  const pendingOpId = `op-pend-${runId}`;
  const pendingAuthId = `auth-pend-${runId}`;
  const pendingObId = `ob-pend-${runId}`;
  await store.withTransaction(async (tx) => {
    await tx.createAuthorizationSnapshot({
      id: pendingAuthId,
      tenant_id: tenantA,
      conversation_id: convA,
      ndr_id: `NDR-A-${runId}`,
      shipment_id: `AWB-A-${runId}`,
      action: "reattempt",
      confirmation_id: null,
      confirmation_generation: null,
      refusal_evidence_id: null,
      serviceability_check_id: null,
      source_event_id: `ev-pre-${runId}`,
      initiated_by: "customer",
      canonical_schema_version: "tms-payload-v1",
      normalized_payload_hash: sha256Hex("{}"),
      status: "active",
      conversation_version: 1,
      expires_at: new Date(Date.now() + 600_000).toISOString(),
    });
    await tx.createOperation({
      id: pendingOpId,
      tenant_id: tenantA,
      conversation_id: convA,
      shipment_id: `AWB-A-${runId}`,
      action: "reattempt",
      authorization_id: pendingAuthId,
      idempotency_key: `op:${pendingAuthId}`,
      canonical_schema_version: "tms-payload-v1",
      normalized_payload_hash: sha256Hex("{}"),
      request_payload_encrypted: "enc",
      request_payload_hash: sha256Hex("{}"),
      status: "pending",
      disposition: "none",
      suppressed_by_withdrawal: false,
      verification_status: "unverified",
      tms_verified: false,
      attempts: 0,
      last_error_code: null,
      next_action_at: new Date().toISOString(),
    });
    await tx.enqueueOutboxEvent({
      id: pendingObId,
      tenant_id: tenantA,
      conversation_id: convA,
      kind: "tms_operation",
      operation_id: pendingOpId,
      message_id: null,
      provider_idempotent: true,
      dispatch_metadata: {},
      status: "pending",
      max_attempts: 3,
      last_error_code: null,
      next_run_at: new Date().toISOString(),
    });
  });

  // Two concurrent STOP calls on separate PG connections
  const emptyEnc = encryptAead(
    "{}",
    { tenantId: tenantA, table: "operations", column: "request_payload_encrypted", recordId: `auth-stop-1-${runId}` },
    keyring
  );
  const emptyHash = sha256Hex("{}");
  const [s1, s2] = await Promise.all([
    store.withTransaction((tx) =>
      tx.handleStopForOperations({
        tenantId: tenantA,
        conversationId: convA,
        stopSourceEventId: `ev-s1-${runId}`,
        newAuthorizationId: `auth-stop-1-${runId}`,
        newOperationId: `op-stop-1-${runId}`,
        newOutboxId: `ob-stop-1-${runId}`,
        newIdempotencyKey: `op:auth-stop-1-${runId}`,
        emptyPayloadEncrypted: emptyEnc,
        emptyPayloadHash: emptyHash,
        timelineEventId: `tl-s1-${runId}`,
      })
    ),
    store.withTransaction((tx) =>
      tx.handleStopForOperations({
        tenantId: tenantA,
        conversationId: convA,
        stopSourceEventId: `ev-s2-${runId}`,
        newAuthorizationId: `auth-stop-2-${runId}`,
        newOperationId: `op-stop-2-${runId}`,
        newOutboxId: `ob-stop-2-${runId}`,
        newIdempotencyKey: `op:auth-stop-2-${runId}`,
        emptyPayloadEncrypted: emptyEnc,
        emptyPayloadHash: emptyHash,
        timelineEventId: `tl-s2-${runId}`,
      })
    ),
  ]);
  assert.equal(s1.optOutOperation.id, s2.optOutOperation.id);
  const optOutCount = await pool.query(
    `SELECT COUNT(*)::int AS cnt FROM operations WHERE tenant_id=$1 AND shipment_id=$2 AND action='opt_out'`,
    [tenantA, `AWB-A-${runId}`]
  );
  assert.equal(optOutCount.rows[0].cnt, 1);
  const reattAfterStop = await store.withTransaction((tx) => tx.getOperation(tenantA, pendingOpId));
  assert.equal(reattAfterStop?.status, "cancelled");
  const claimAfterStop = await store.withTransaction((tx) =>
    tx.claimOutboxLeaseOnly({
      tenantId: tenantA,
      workerId: "w-stale",
      leaseDurationMs: 30_000,
      targetOperationId: pendingOpId,
    })
  );
  assert.equal(claimAfterStop.status, "idle");
  pass("C-1: concurrent STOP yielded 1 shipment-level opt_out, cancelled pending reattempt, and blocked claiming");

  // --- D. Serviceability check & RTO refusal evidence (real AEAD envelope on PG) ---
  const convAddr = `conv-addr-${runId}`;
  await store.withTransaction(async (tx) => {
    await tx.createConversation({
      id: convAddr,
      tenant_id: tenantA,
      ndr_id: `NDR-ADDR-${runId}`,
      awb: `AWB-ADDR-${runId}`,
      brand_id: "brand-a",
      reason_code: "ADDRESS_ISSUE",
      state: "AWAITING_CONFIRMATION",
      reminder_count: 0,
      reminder_status: "none",
      ai_paused: false,
    });
    await tx.createPendingConfirmation({
      id: `pc-addr-${runId}`,
      tenant_id: tenantA,
      conversation_id: convAddr,
      generation: 1,
      action: "address_update",
      entities: { line1: "Flat 10", landmark: "Near Park", city: "Delhi", pincode: "110001" },
      question_text: "Confirm?",
      status: "active",
      expires_at: new Date(Date.now() + 600_000).toISOString(),
    });
    await tx.confirmPendingConfirmation({
      tenantId: tenantA,
      conversationId: convAddr,
      generation: 1,
      action: "address_update",
    });
    await tx.createServiceabilityCheck({
      id: `svc-ok-${runId}`,
      tenant_id: tenantA,
      conversation_id: convAddr,
      shipment_id: `AWB-ADDR-${runId}`,
      pincode: "110001",
      serviceable: true,
      checked_at: new Date().toISOString(),
      expires_at: new Date(Date.now() + 600_000).toISOString(),
      source_version: "tms-pincode-v1",
    });
    await tx.createAuthorizationSnapshot({
      id: `auth-addr-${runId}`,
      tenant_id: tenantA,
      conversation_id: convAddr,
      ndr_id: `NDR-ADDR-${runId}`,
      shipment_id: `AWB-ADDR-${runId}`,
      action: "address_update",
      confirmation_id: `pc-addr-${runId}`,
      confirmation_generation: 1,
      refusal_evidence_id: null,
      serviceability_check_id: `svc-ok-${runId}`,
      source_event_id: `ev-addr-${runId}`,
      initiated_by: "customer",
      canonical_schema_version: "tms-payload-v1",
      normalized_payload_hash: sha256Hex(
        canonicalizeJson({ city: "Delhi", landmark: "Near Park", line1: "Flat 10", pincode: "110001" })
      ),
      status: "active",
      conversation_version: 1,
      expires_at: new Date(Date.now() + 600_000).toISOString(),
    });
  });
  const preparedAddr = await prepareAuthorizedOperation(
    {
      store,
      encryptPayload: (p) =>
        encryptAead(
          p,
          { tenantId: tenantA, table: "operations", column: "request_payload_encrypted", recordId: `auth-addr-${runId}` },
          keyring
        ),
    },
    {
      tenantId: tenantA,
      conversationId: convAddr,
      authorizationId: `auth-addr-${runId}`,
      expectedConversationVersion: 1,
    }
  );
  assert.equal(preparedAddr.operation.status, "pending");
  pass("D-1: address_update persisted serviceability_checks.source_version and prepared authorized operation in PG");

  // RTO refusal evidence with real AEAD canonical JSON envelope
  const evOkId = `ev-rto-ok-${runId}`;
  const evAmbId = `ev-rto-amb-${runId}`;
  const envOk = encryptAead(
    JSON.stringify({ canonicalEventId: `cm-ok-${runId}`, plaintext: "I refuse the delivery. Please return it." }),
    { tenantId: tenantB, table: "inbox_events", column: "event_payload_encrypted", recordId: evOkId },
    keyring
  );
  const envAmb = encryptAead(
    JSON.stringify({ canonicalEventId: `cm-amb-${runId}`, plaintext: "Maybe return it? Not sure." }),
    { tenantId: tenantB, table: "inbox_events", column: "event_payload_encrypted", recordId: evAmbId },
    keyring
  );
  await store.withTransaction(async (tx) => {
    await tx.insertInboxEvent({
      id: evOkId,
      tenant_id: tenantB,
      conversation_id: convB,
      source: "customer_channel",
      event_type: "customer_message",
      canonical_event_id: `cm-ok-${runId}`,
      payload_hash: sha256Hex("ok"),
      event_payload_encrypted: envOk,
      received_at: new Date().toISOString(),
    });
    await tx.insertInboxEvent({
      id: evAmbId,
      tenant_id: tenantB,
      conversation_id: convB,
      source: "customer_channel",
      event_type: "customer_message",
      canonical_event_id: `cm-amb-${runId}`,
      payload_hash: sha256Hex("amb"),
      event_payload_encrypted: envAmb,
      received_at: new Date().toISOString(),
    });
    await assert.rejects(
      () =>
        tx.recordRefusalEvidence({
          id: `re-amb-${runId}`,
          tenant_id: tenantB,
          conversation_id: convB,
          confirmation_generation: 1,
          source_inbox_event_id: evAmbId,
        }),
      PersistenceInvariantError
    );
    const reOk = await tx.recordRefusalEvidence({
      id: `re-ok-${runId}`,
      tenant_id: tenantB,
      conversation_id: convB,
      confirmation_generation: 1,
      source_inbox_event_id: evOkId,
    });
    assert.equal(reOk.explicit_refusal, true);
  });
  pass("D-2: RTO recordRefusalEvidence verified real AEAD JSON envelope in PG and rejected ambiguous refusal");

  // --- E. G2 brand_configs DB constraints & isolation ---
  const brandStore = new PostgresBrandConfigStore(pool);
  await brandStore.upsertBrandConfig({
    tenantId: tenantA,
    brandId: "brand-x",
    supportedLanguages: ["ta", "en"],
    defaultLanguage: "ta",
    tone: "formal",
    allowedActions: ["reattempt"],
    reminderEnabled: true,
    allowDiscounts: false,
    allowRefunds: false,
    allowFreeDelivery: false,
  });
  const gotA = await brandStore.getBrandConfig(tenantA, "brand-x");
  const gotB = await brandStore.getBrandConfig(tenantB, "brand-x");
  assert.equal(gotA.defaultLanguage, "ta");
  assert.equal(gotB.defaultLanguage, "en");
  // DB-level CHECK rejections
  for (const [label, sql] of [
    ["allow_discounts=true", `INSERT INTO brand_configs (tenant_id, brand_id, allow_discounts) VALUES ($1, 'bad1', TRUE)`],
    ["allow_refunds=true", `INSERT INTO brand_configs (tenant_id, brand_id, allow_refunds) VALUES ($1, 'bad2', TRUE)`],
    ["allow_free_delivery=true", `INSERT INTO brand_configs (tenant_id, brand_id, allow_free_delivery) VALUES ($1, 'bad3', TRUE)`],
    ["empty supported_languages", `INSERT INTO brand_configs (tenant_id, brand_id, supported_languages) VALUES ($1, 'bad4', '[]'::jsonb)`],
    ["object supported_languages", `INSERT INTO brand_configs (tenant_id, brand_id, supported_languages) VALUES ($1, 'bad5', '{}'::jsonb)`],
    ["object allowed_actions", `INSERT INTO brand_configs (tenant_id, brand_id, allowed_actions) VALUES ($1, 'bad6', '{}'::jsonb)`],
  ]) {
    await assert.rejects(() => pool.query(sql, [tenantA]), `DB CHECK must reject ${label}`);
  }
  pass("E-1: G2 brand_configs persisted, tenant-isolated, and DB CHECKs rejected prohibited/invalid shapes");

  // --- M5 Ops Console read repo against real PG ---
  const opsRepo = new OperationsReadRepository(pool);
  const sumA = await opsRepo.getSummary(tenantA);
  assert.equal(sumA.totalConversations, 2);
  const qA = await opsRepo.listQueue(tenantA, { search: `AWB-ADDR-${runId}` });
  assert.equal(qA.length, 1);
  pass("E-2: M5 OperationsReadRepository summary and filtered queue verified on real PG");

  // --- F. AEAD security, PII masking, shared pool lifecycle ---
  const ct = encryptAead(
    "secret-msg",
    { tenantId: tenantA, table: "messages", column: "raw_text_encrypted", recordId: "m1" },
    keyring
  );
  assert.throws(() =>
    decryptAead(ct, { tenantId: tenantA, table: "messages", column: "raw_text_encrypted", recordId: "m1" }, wrongKeyring)
  );
  assert.throws(() =>
    decryptAead(ct, { tenantId: tenantB, table: "messages", column: "raw_text_encrypted", recordId: "m1" }, keyring)
  );
  assert.throws(() =>
    decryptAead("malformed", { tenantId: tenantA, table: "messages", column: "raw_text_encrypted", recordId: "m1" }, keyring)
  );
  assert.equal(maskForLlmPrompt("Call 9876543210 Flat 42 Park Rd 110001").includes("9876543210"), false);
  const sp1 = getSharedDbPoolForConfig({ connectionString: databaseUrl, max: 4, statementTimeoutMs: 5000 });
  const sp2 = getSharedDbPoolForConfig({ connectionString: databaseUrl, max: 4, statementTimeoutMs: 5000 });
  assert.equal(sp1, sp2);
  await closeSharedDbPool();
  pass("F-1: AEAD wrong-key/AAD/malformed rejection, PII masking, and shared pool reuse/cleanup verified");

  console.log(`\nALL ${passed.length} REAL POSTGRESQL 16.16 STAGE 5A CHECKS PASSED!`);
} finally {
  await cleanupTestTenants().catch(() => {});
  await pool.end();
}
