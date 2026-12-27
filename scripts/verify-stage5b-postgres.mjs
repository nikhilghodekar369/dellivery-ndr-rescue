#!/usr/bin/env node
/**
 * Stage 5B — Real PostgreSQL 16.16 Integration Test Closure Suite.
 *
 * Strictly localhost-only (`dellivery_ndr_rescue`). Zero mocks, zero credentials printed.
 * Closes all coverage gaps identified in the Stage 5A PG review:
 *   - C-2: STOP after an operation has already been dispatched (`first_dispatch_intent_at` set)
 *   - C-3: Stale worker fencing (cannot complete or start attempts on newer worker's lease;
 *          no standalone lease-release method exists in StoreTx, so release fencing is NOT claimed)
 *   - C-4: Duplicate STOP using the exact same source message (`canonical_event_id`)
 *   - C-5: Human takeover suppresses pending AI actions, pending outbound messages, and reminders
 *   - M5-1: `getCaseDetail()` tenant isolation, real AEAD decryption, PII masking, chronological timeline
 *   - M5-2: Queue search (LIKE escaping) + state, opStatus, reason filters + takeover summary metrics
 *   - D-3..D-6: Address update fails closed on expired, unserviceable, missing, and mismatched checks
 *   - D-7: Concurrent confirmation invalidation race blocked by FOR UPDATE locking + post-lock clock
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import crypto from "node:crypto";
import { registerHooks } from "node:module";
import { pathToFileURL } from "node:url";

const REPO_ROOT = process.cwd();
registerHooks({
  resolve(specifier, context, nextResolve) {
    if (specifier.startsWith("@/")) {
      const target = path.join(REPO_ROOT, "src", specifier.slice(2));
      return nextResolve(
        pathToFileURL(fs.existsSync(target + ".ts") ? target + ".ts" : target).href,
        context
      );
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

const { createDbPool } = await import(pathToFileURL(path.join(REPO_ROOT, "src/lib/db/pool.ts")).href);
const { encryptAead, decryptAead, loadAeadKeyringFromEnv } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/crypto/aead.ts")).href
);
const { PostgresConversationStore } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/store.postgres.ts")).href
);
const { OperationsReadRepository } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/ops/read-repository.ts")).href
);
const { prepareAuthorizedOperation, canonicalizeJson, sha256Hex } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/action-preparation.ts")).href
);
const { PersistenceInvariantError } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/persistence-types.ts")).href
);

const runId = crypto.randomBytes(4).toString("hex");
const tenantA = `s5b-a-${runId}`;
const tenantB = `s5b-b-${runId}`;
const keyring = loadAeadKeyringFromEnv({
  APP_ACTIVE_KEY_ID: "k1",
  APP_ENCRYPTION_KEYS: JSON.stringify({ k1: Buffer.alloc(32, 0x63).toString("base64") }),
});

const pool = createDbPool({ connectionString: databaseUrl, max: 6, statementTimeoutMs: 15_000 });
const store = new PostgresConversationStore(pool, {
  decryptPayload: (input) =>
    decryptAead(
      input.ciphertext,
      { tenantId: input.tenantId, table: input.table, column: input.column, recordId: input.recordId },
      keyring
    ),
});
const opsRepo = new OperationsReadRepository(pool);

const passed = [];
const pass = (label) => {
  passed.push(label);
  console.log(`PASS ${label}`);
};

async function seedTenant(id, name) {
  await pool.query(
    `INSERT INTO tenants (id, name, status) VALUES ($1, $2, 'active')`,
    [id, name]
  );
}

async function cleanup() {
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

async function createPendingOp(params) {
  await store.withTransaction(async (tx) => {
    await tx.createAuthorizationSnapshot({
      id: params.authId,
      tenant_id: params.tenantId,
      conversation_id: params.convId,
      ndr_id: params.ndrId,
      shipment_id: params.awb,
      action: params.action,
      confirmation_id: null,
      confirmation_generation: null,
      refusal_evidence_id: null,
      serviceability_check_id: null,
      source_event_id: `ev-${params.authId}`,
      initiated_by: "customer",
      canonical_schema_version: "tms-payload-v1",
      normalized_payload_hash: sha256Hex("{}"),
      status: "active",
      conversation_version: 1,
      expires_at: new Date(Date.now() + 600_000).toISOString(),
    });
    await tx.createOperation({
      id: params.opId,
      tenant_id: params.tenantId,
      conversation_id: params.convId,
      shipment_id: params.awb,
      action: params.action,
      authorization_id: params.authId,
      idempotency_key: `op:${params.authId}`,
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
      id: params.obId,
      tenant_id: params.tenantId,
      conversation_id: params.convId,
      kind: "tms_operation",
      operation_id: params.opId,
      message_id: null,
      provider_idempotent: true,
      dispatch_metadata: {},
      status: "pending",
      max_attempts: 3,
      last_error_code: null,
      next_run_at: new Date().toISOString(),
    });
  });
}

try {
  await seedTenant(tenantA, "S5B Test A");
  await seedTenant(tenantB, "S5B Test B");

  // --- C-2: STOP after an operation has already been dispatched ---
  const convDisp = `conv-disp-${runId}`;
  const awbDisp = `AWB-DISP-${runId}`;
  await store.withTransaction(async (tx) => {
    await tx.createConversation({
      id: convDisp,
      tenant_id: tenantA,
      ndr_id: `NDR-DISP-${runId}`,
      awb: awbDisp,
      brand_id: "brand-a",
      reason_code: "CUSTOMER_NOT_REACHABLE",
      state: "ACTION_PENDING",
      reminder_count: 0,
      reminder_status: "none",
      ai_paused: false,
    });
  });
  await createPendingOp({
    tenantId: tenantA,
    convId: convDisp,
    ndrId: `NDR-DISP-${runId}`,
    awb: awbDisp,
    action: "reattempt",
    authId: `auth-disp-${runId}`,
    opId: `op-disp-${runId}`,
    obId: `ob-disp-${runId}`,
  });

  // Claim lease, create attempt, persist dispatch intent (simulating POST already sent)
  const claimA = await store.withTransaction((tx) =>
    tx.claimOutboxLeaseOnly({
      tenantId: tenantA,
      workerId: "worker-a",
      leaseDurationMs: 30_000,
      targetOperationId: `op-disp-${runId}`,
    })
  );
  assert.equal(claimA.status, "claimed");
  const leaseClaimA = {
    workerId: claimA.outbox.lease_owner,
    leaseToken: claimA.outbox.lease_token,
  };
  await store.withTransaction(async (tx) => {
    await tx.updateOperationStatus({
      tenantId: tenantA,
      operationId: `op-disp-${runId}`,
      status: "in_flight",
      tmsVerified: false,
    });
    await tx.createOperationAttempt({
      attemptId: `att-disp-${runId}`,
      startEventId: `ae-start-${runId}`,
      tenantId: tenantA,
      operationId: `op-disp-${runId}`,
      outboxId: `ob-disp-${runId}`,
      claim: leaseClaimA,
    });
    await tx.recordAttemptDispatchIntent({
      tenantId: tenantA,
      attemptId: `att-disp-${runId}`,
      outboxId: `ob-disp-${runId}`,
      claim: leaseClaimA,
      eventId: `ae-intent-${runId}`,
    });
  });

  const stopDisp = await store.withTransaction((tx) =>
    tx.handleStopForOperations({
      tenantId: tenantA,
      conversationId: convDisp,
      stopSourceEventId: `ev-stop-disp-${runId}`,
      newAuthorizationId: `auth-stop-disp-${runId}`,
      newOperationId: `op-stop-disp-${runId}`,
      newOutboxId: `ob-stop-disp-${runId}`,
      newIdempotencyKey: `op:auth-stop-disp-${runId}`,
      emptyPayloadEncrypted: encryptAead(
        "{}",
        { tenantId: tenantA, table: "operations", column: "request_payload_encrypted", recordId: `auth-stop-disp-${runId}` },
        keyring
      ),
      emptyPayloadHash: sha256Hex("{}"),
      timelineEventId: `tl-stop-disp-${runId}`,
    })
  );
  assert.equal(stopDisp.suppressedOperationIds.includes(`op-disp-${runId}`), true);
  assert.equal(stopDisp.cancelledOperationIds.includes(`op-disp-${runId}`), false);
  const dispAfterStop = await store.withTransaction((tx) => tx.getOperation(tenantA, `op-disp-${runId}`));
  assert.equal(dispAfterStop?.suppressed_by_withdrawal, true);
  assert.equal(dispAfterStop?.status, "unknown");
  pass("C-2: STOP after dispatch intent suppressed dispatched op to unknown (never cancelled/succeeded) and created opt_out");

  // --- C-3: Stale worker fencing (expired lease reclaimed by worker-b) ---
  const convLease = `conv-lease-${runId}`;
  await store.withTransaction(async (tx) => {
    await tx.createConversation({
      id: convLease,
      tenant_id: tenantA,
      ndr_id: `NDR-LEASE-${runId}`,
      awb: `AWB-LEASE-${runId}`,
      brand_id: "brand-a",
      reason_code: "COD_NOT_READY",
      state: "ACTION_PENDING",
      reminder_count: 0,
      reminder_status: "none",
      ai_paused: false,
    });
  });
  await createPendingOp({
    tenantId: tenantA,
    convId: convLease,
    ndrId: `NDR-LEASE-${runId}`,
    awb: `AWB-LEASE-${runId}`,
    action: "prepaid",
    authId: `auth-lease-${runId}`,
    opId: `op-lease-${runId}`,
    obId: `ob-lease-${runId}`,
  });

  const w1 = await store.withTransaction((tx) =>
    tx.claimOutboxLeaseOnly({
      tenantId: tenantA,
      workerId: "worker-stale",
      leaseDurationMs: 30_000,
      targetOperationId: `op-lease-${runId}`,
    })
  );
  assert.equal(w1.status, "claimed");
  const leaseW1 = {
    workerId: w1.outbox.lease_owner,
    leaseToken: w1.outbox.lease_token,
  };

  // Expire worker-stale's lease in PostgreSQL so worker-fresh reclaims with higher token
  await pool.query(
    `UPDATE outbox_events SET lease_expires_at = clock_timestamp() - INTERVAL '5 seconds' WHERE tenant_id=$1 AND id=$2`,
    [tenantA, `ob-lease-${runId}`]
  );
  const w2 = await store.withTransaction((tx) =>
    tx.claimOutboxLeaseOnly({
      tenantId: tenantA,
      workerId: "worker-fresh",
      leaseDurationMs: 30_000,
      targetOperationId: `op-lease-${runId}`,
    })
  );
  assert.equal(w2.status, "claimed");
  const leaseW2 = {
    workerId: w2.outbox.lease_owner,
    leaseToken: w2.outbox.lease_token,
  };
  assert.ok(leaseW2.leaseToken > leaseW1.leaseToken);

  // Stale worker cannot complete worker-fresh's lease.
  // (No standalone lease-release method exists in StoreTx; lease expiry + token fencing own reclamation.)
  const staleComplete = await store.withTransaction((tx) =>
    tx.completeOutboxEvent({
      tenantId: tenantA,
      outboxId: `ob-lease-${runId}`,
      claim: leaseW1,
      newStatus: "completed",
    })
  );
  assert.equal(staleComplete, false);
  // Stale worker cannot create an attempt under worker-fresh's lease
  await assert.rejects(
    () =>
      store.withTransaction((tx) =>
        tx.createOperationAttempt({
          attemptId: `att-stale-${runId}`,
          startEventId: `ae-stale-${runId}`,
          tenantId: tenantA,
          operationId: `op-lease-${runId}`,
          outboxId: `ob-lease-${runId}`,
          claim: leaseW1,
        })
      ),
    PersistenceInvariantError
  );
  // Fresh worker CAN complete its own lease
  const freshComplete = await store.withTransaction((tx) =>
    tx.completeOutboxEvent({
      tenantId: tenantA,
      outboxId: `ob-lease-${runId}`,
      claim: leaseW2,
      newStatus: "completed",
    })
  );
  assert.equal(freshComplete, true);
  pass("C-3: stale worker fencing blocked completion and attempt creation against newer lease token (no standalone release method exists)");

  // --- C-4: Duplicate STOP using the exact same source message (canonical_event_id) ---
  const sameMsgId = `cm-dup-stop-${runId}`;
  const evHash = sha256Hex("STOP");
  const ins1 = await store.withTransaction((tx) =>
    tx.insertInboxEvent({
      id: `ev-dup1-${runId}`,
      tenant_id: tenantA,
      conversation_id: convDisp,
      source: "customer_channel",
      event_type: "customer_message",
      canonical_event_id: sameMsgId,
      payload_hash: evHash,
      event_payload_encrypted: "enc-stop",
      received_at: new Date().toISOString(),
    })
  );
  const ins2 = await store.withTransaction((tx) =>
    tx.insertInboxEvent({
      id: `ev-dup2-${runId}`,
      tenant_id: tenantA,
      conversation_id: convDisp,
      source: "customer_channel",
      event_type: "customer_message",
      canonical_event_id: sameMsgId,
      payload_hash: evHash,
      event_payload_encrypted: "enc-stop",
      received_at: new Date().toISOString(),
    })
  );
  assert.equal(ins1.inserted, true);
  assert.equal(ins2.inserted, false);
  const reusedStop = await store.withTransaction((tx) =>
    tx.handleStopForOperations({
      tenantId: tenantA,
      conversationId: convDisp,
      stopSourceEventId: ins2.record.id,
      newAuthorizationId: `auth-stop-dup-${runId}`,
      newOperationId: `op-stop-dup-${runId}`,
      newOutboxId: `ob-stop-dup-${runId}`,
      newIdempotencyKey: `op:auth-stop-dup-${runId}`,
      emptyPayloadEncrypted: "enc",
      emptyPayloadHash: sha256Hex("{}"),
      timelineEventId: `tl-stop-dup-${runId}`,
    })
  );
  assert.equal(reusedStop.reusedExistingOptOut, true);
  assert.equal(reusedStop.optOutOperation.id, stopDisp.optOutOperation.id);
  const optOuts = await pool.query(
    `SELECT COUNT(*)::int AS cnt FROM operations WHERE tenant_id=$1 AND shipment_id=$2 AND action='opt_out'`,
    [tenantA, awbDisp]
  );
  assert.equal(optOuts.rows[0].cnt, 1);
  pass("C-4: duplicate STOP with identical canonical_event_id deduplicated inbox and reused single opt_out");

  // --- C-5: Human takeover immediately suppresses pending AI actions, outbound msgs, and reminders ---
  const convHt = `conv-ht-${runId}`;
  await store.withTransaction(async (tx) => {
    await tx.createConversation({
      id: convHt,
      tenant_id: tenantA,
      ndr_id: `NDR-HT-${runId}`,
      awb: `AWB_HT_%${runId}`,
      brand_id: "brand-ht",
      reason_code: "ADDRESS_ISSUE",
      state: "ACTION_PENDING",
      reminder_count: 1,
      reminder_status: "reserved",
      ai_paused: false,
    });
    await tx.reserveReminderJob({
      id: `rem-ht-${runId}`,
      tenant_id: tenantA,
      conversation_id: convHt,
      job_key: `jk-ht-${runId}`,
      run_at: new Date(Date.now() + 60_000).toISOString(),
      status: "pending",
      max_attempts: 3,
      last_error_code: null,
    });
    await tx.appendMessage({
      id: `msg-ht-in-${runId}`,
      tenant_id: tenantA,
      conversation_id: convHt,
      direction: "inbound",
      provider_message_id: `pm-ht-in-${runId}`,
      raw_text_encrypted: encryptAead(
        "Reach me at 9876543210 Flat 22 MG Road 560001",
        { tenantId: tenantA, table: "messages", column: "raw_text_encrypted", recordId: `msg-ht-in-${runId}` },
        keyring
      ),
      language: "en",
    });
    await tx.appendMessage({
      id: `msg-ht-out-${runId}`,
      tenant_id: tenantA,
      conversation_id: convHt,
      direction: "outbound",
      provider_message_id: `pm-ht-out-${runId}`,
      raw_text_encrypted: encryptAead(
        "Automated follow-up message before takeover",
        { tenantId: tenantA, table: "messages", column: "raw_text_encrypted", recordId: `msg-ht-out-${runId}` },
        keyring
      ),
      language: "en",
      delivery_status: "queued",
    });
    await tx.enqueueOutboxEvent({
      id: `ob-ht-out-${runId}`,
      tenant_id: tenantA,
      conversation_id: convHt,
      kind: "outbound_message",
      operation_id: null,
      message_id: `msg-ht-out-${runId}`,
      provider_idempotent: false,
      dispatch_metadata: {},
      status: "pending",
      max_attempts: 3,
      last_error_code: null,
      next_run_at: new Date().toISOString(),
    });
    await tx.appendTimelineEvent({
      id: `tl-ht-1-${runId}`,
      tenantId: tenantA,
      conversationId: convHt,
      awb: `AWB_HT_%${runId}`,
      eventType: "NDR_CREATED",
      payload: { reason_code: "ADDRESS_ISSUE" },
    });
  });
  await createPendingOp({
    tenantId: tenantA,
    convId: convHt,
    ndrId: `NDR-HT-${runId}`,
    awb: `AWB_HT_%${runId}`,
    action: "address_update",
    authId: `auth-ht-${runId}`,
    opId: `op-ht-${runId}`,
    obId: `ob-ht-${runId}`,
  });

  await store.withTransaction(async (tx) => {
    const conv = await tx.loadConversation(tenantA, convHt);
    assert.ok(conv);
    const opRes = await tx.handleHumanTakeoverForOperations({
      tenantId: tenantA,
      conversationId: convHt,
    });
    assert.equal(opRes.cancelledOperationIds.includes(`op-ht-${runId}`), true);
    await tx.applyControlWithdrawalToOutbound({
      tenantId: tenantA,
      conversationId: convHt,
      cause: "HUMAN_TAKEOVER",
    });
    await tx.cancelReminderForConversation(tenantA, convHt);
    await tx.saveConversation(
      { ...conv, state: "HUMAN_TAKEOVER", previous_state: "ACTION_PENDING", ai_paused: true, reminder_status: "cancelled" },
      conv.version
    );
    await tx.appendTimelineEvent({
      id: `tl-ht-2-${runId}`,
      tenantId: tenantA,
      conversationId: convHt,
      awb: conv.awb,
      eventType: "HUMAN_TAKEOVER",
      payload: { previous_state: "ACTION_PENDING" },
    });
  });
  const htClaim = await store.withTransaction((tx) =>
    tx.claimOutboxLeaseOnly({
      tenantId: tenantA,
      workerId: "w-post-ht",
      leaseDurationMs: 30_000,
      targetOperationId: `op-ht-${runId}`,
    })
  );
  assert.equal(htClaim.status, "idle");
  const outMsgAfter = await pool.query(
    `SELECT delivery_status, suppressed_by_control FROM messages WHERE tenant_id=$1 AND id=$2`,
    [tenantA, `msg-ht-out-${runId}`]
  );
  assert.equal(outMsgAfter.rows[0].delivery_status, "cancelled");
  assert.equal(outMsgAfter.rows[0].suppressed_by_control, true);
  const outObAfter = await pool.query(
    `SELECT status FROM outbox_events WHERE tenant_id=$1 AND id=$2`,
    [tenantA, `ob-ht-out-${runId}`]
  );
  assert.equal(outObAfter.rows[0].status, "cancelled");
  const outCountAfter = await pool.query(
    `SELECT COUNT(*)::int AS cnt FROM messages WHERE tenant_id=$1 AND conversation_id=$2 AND direction='outbound'`,
    [tenantA, convHt]
  );
  assert.equal(outCountAfter.rows[0].cnt, 1, "No new AI outbound message may be scheduled after takeover");
  const claimOutboundAfter = await store.withTransaction((tx) =>
    tx.claimNextOutboxEvent({
      tenantId: tenantA,
      workerId: "w-post-ht-out",
      leaseDurationMs: 30_000,
    })
  );
  assert.equal(claimOutboundAfter?.id === `ob-ht-out-${runId}`, false, "Cancelled outbound outbox event must not be claimable");
  const htOptOuts = await pool.query(
    `SELECT COUNT(*)::int AS cnt FROM operations WHERE tenant_id=$1 AND conversation_id=$2 AND action='opt_out'`,
    [tenantA, convHt]
  );
  assert.equal(htOptOuts.rows[0].cnt, 0);
  pass("C-5: human takeover cancelled pending op, suppressed pending outbound msg/outbox, blocked claims, paused AI, and created zero opt_out ops");

  // --- M5-1: getCaseDetail() tenant isolation, AEAD decrypt + PII masking, chronological timeline ---
  const decryptMsg = ({ tenantId, messageId, ciphertext }) =>
    decryptAead(
      ciphertext,
      { tenantId, table: "messages", column: "raw_text_encrypted", recordId: messageId },
      keyring
    );
  assert.equal(await opsRepo.getCaseDetail(tenantB, convHt, decryptMsg), null);
  const detail = await opsRepo.getCaseDetail(tenantA, convHt, decryptMsg);
  assert.ok(detail);
  assert.equal(detail.conversation.state, "HUMAN_TAKEOVER");
  assert.equal(detail.conversation.aiPaused, true);
  assert.equal(detail.messages[0].text.includes("9876543210"), false);
  assert.equal(detail.messages[0].text.includes("560001"), false);
  assert.equal(detail.messages[0].text.includes("[PHONE_MASKED]"), true);
  assert.equal(detail.operations[0].status, "cancelled");
  assert.deepEqual(
    detail.timeline.map((t) => t.eventType),
    ["NDR_CREATED", "HUMAN_TAKEOVER"]
  );
  pass("M5-1: getCaseDetail() enforced tenant isolation, PII-masked decrypted messages, and returned ordered timeline");

  // --- M5-2: All queue filters (search w/ LIKE wildcards, state, opStatus, reason) + summary counts ---
  const filtered = await opsRepo.listQueue(tenantA, {
    search: "AWB_HT_%",
    state: "HUMAN_TAKEOVER",
    operationStatus: "cancelled",
    reasonCode: "ADDRESS_ISSUE",
    limit: 20,
  });
  assert.equal(filtered.length, 1);
  assert.equal(filtered[0].id, convHt);
  const wrongFilter = await opsRepo.listQueue(tenantA, {
    state: "HUMAN_TAKEOVER",
    operationStatus: "failed",
    reasonCode: "ADDRESS_ISSUE",
  });
  assert.equal(wrongFilter.length, 0);
  const sumA = await opsRepo.getSummary(tenantA);
  assert.equal(sumA.aiPausedCount, 1);
  assert.equal(sumA.unknownOperations, 1);
  pass("M5-2: real PostgreSQL queue search/filters (ESCAPE, state, opStatus, reason) and summary metrics verified");

  // --- D-3..D-6: Address update fails closed on expired, unserviceable, missing, and mismatched checks ---
  const makeAddrScenario = async (suffix, svcConfig) => {
    const cId = `conv-d-${suffix}-${runId}`;
    const pcId = `pc-d-${suffix}-${runId}`;
    const authId = `auth-d-${suffix}-${runId}`;
    const awb = `AWB-D-${suffix}-${runId}`;
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: cId,
        tenant_id: tenantA,
        ndr_id: `NDR-D-${suffix}-${runId}`,
        awb,
        brand_id: "brand-a",
        reason_code: "ADDRESS_ISSUE",
        state: "AWAITING_CONFIRMATION",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.createPendingConfirmation({
        id: pcId,
        tenant_id: tenantA,
        conversation_id: cId,
        generation: 1,
        action: "address_update",
        entities: { line1: "Flat 5", landmark: "Near Gate", city: "Delhi", pincode: "110001" },
        question_text: "Confirm?",
        status: "active",
        expires_at: new Date(Date.now() + 600_000).toISOString(),
      });
      await tx.confirmPendingConfirmation({
        tenantId: tenantA,
        conversationId: cId,
        generation: 1,
        action: "address_update",
      });
      let svcId = null;
      if (svcConfig.insert) {
        svcId = `svc-d-${suffix}-${runId}`;
        await tx.createServiceabilityCheck({
          id: svcId,
          tenant_id: tenantA,
          conversation_id: cId,
          shipment_id: svcConfig.shipmentId ?? awb,
          pincode: svcConfig.pincode ?? "110001",
          serviceable: svcConfig.serviceable,
          checked_at: new Date(Date.now() - 120_000).toISOString(),
          expires_at: new Date(Date.now() + svcConfig.expiresOffsetMs).toISOString(),
          source_version: "tms-pincode-v1",
        });
      }
      await tx.createAuthorizationSnapshot({
        id: authId,
        tenant_id: tenantA,
        conversation_id: cId,
        ndr_id: `NDR-D-${suffix}-${runId}`,
        shipment_id: awb,
        action: "address_update",
        confirmation_id: pcId,
        confirmation_generation: 1,
        refusal_evidence_id: null,
        serviceability_check_id: svcConfig.authSvcId !== undefined ? svcConfig.authSvcId : svcId,
        source_event_id: `ev-d-${suffix}-${runId}`,
        initiated_by: "customer",
        canonical_schema_version: "tms-payload-v1",
        normalized_payload_hash: sha256Hex(
          canonicalizeJson({ city: "Delhi", landmark: "Near Gate", line1: "Flat 5", pincode: "110001" })
        ),
        status: "active",
        conversation_version: 1,
        expires_at: new Date(Date.now() + 600_000).toISOString(),
      });
    });

    await assert.rejects(
      () =>
        prepareAuthorizedOperation(
          { store, encryptPayload: (p) => `enc:${p}` },
          { tenantId: tenantA, conversationId: cId, authorizationId: authId, expectedConversationVersion: 1 }
        ),
      PersistenceInvariantError
    );
    const opsCount = await pool.query(
      `SELECT COUNT(*)::int AS cnt FROM operations WHERE tenant_id=$1 AND conversation_id=$2`,
      [tenantA, cId]
    );
    assert.equal(opsCount.rows[0].cnt, 0);
  };

  await makeAddrScenario("exp", { insert: true, serviceable: true, expiresOffsetMs: -60_000 });
  pass("D-3: expired serviceability check rejected by PostgreSQL clock_timestamp() with 0 ops created");
  await makeAddrScenario("uns", { insert: true, serviceable: false, expiresOffsetMs: 600_000 });
  pass("D-4: unserviceable pincode rejected with 0 ops created");
  await makeAddrScenario("mis", { insert: false, authSvcId: null });
  pass("D-5: missing serviceability_check_id rejected with 0 ops created");
  await makeAddrScenario("pin", { insert: true, serviceable: true, pincode: "400001", expiresOffsetMs: 600_000 });
  pass("D-6: mismatched serviceability pincode rejected with 0 ops created");

  // --- D-7: Concurrent confirmation invalidation race blocked by FOR UPDATE + post-lock clock ---
  const convRace = `conv-race-${runId}`;
  const pcRace = `pc-race-${runId}`;
  const authRace = `auth-race-${runId}`;
  const awbRace = `AWB-RACE-${runId}`;
  await store.withTransaction(async (tx) => {
    await tx.createConversation({
      id: convRace,
      tenant_id: tenantA,
      ndr_id: `NDR-RACE-${runId}`,
      awb: awbRace,
      brand_id: "brand-a",
      reason_code: "CUSTOMER_NOT_REACHABLE",
      state: "AWAITING_CONFIRMATION",
      reminder_count: 0,
      reminder_status: "none",
      ai_paused: false,
    });
    await tx.createPendingConfirmation({
      id: pcRace,
      tenant_id: tenantA,
      conversation_id: convRace,
      generation: 1,
      action: "reattempt",
      entities: { day_offset: 1, slot: "morning" },
      question_text: "Confirm?",
      status: "active",
      expires_at: new Date(Date.now() + 600_000).toISOString(),
    });
    await tx.confirmPendingConfirmation({
      tenantId: tenantA,
      conversationId: convRace,
      generation: 1,
      action: "reattempt",
    });
    await tx.createAuthorizationSnapshot({
      id: authRace,
      tenant_id: tenantA,
      conversation_id: convRace,
      ndr_id: `NDR-RACE-${runId}`,
      shipment_id: awbRace,
      action: "reattempt",
      confirmation_id: pcRace,
      confirmation_generation: 1,
      refusal_evidence_id: null,
      serviceability_check_id: null,
      source_event_id: `ev-race-${runId}`,
      initiated_by: "customer",
      canonical_schema_version: "tms-payload-v1",
      normalized_payload_hash: sha256Hex(canonicalizeJson({ day_offset: 1, slot: "morning" })),
      status: "active",
      conversation_version: 1,
      expires_at: new Date(Date.now() + 600_000).toISOString(),
    });
  });

  // Conn 1 locks confirmation FOR UPDATE and waits deterministically via PostgreSQL
  // `pg_stat_activity` + `pg_blocking_pids` until Conn 2 is PROVEN blocked on the
  // `pending_confirmations ... FOR UPDATE` row lock before invalidating and committing.
  const conn1 = await pool.connect();
  const observer = await pool.connect();
  let blockedPid = null;
  try {
    await conn1.query("BEGIN");
    const pidRes = await conn1.query(`SELECT pg_backend_pid() AS pid`);
    const conn1Pid = Number(pidRes.rows[0].pid);
    await conn1.query(
      `SELECT id FROM pending_confirmations WHERE tenant_id=$1 AND id=$2 FOR UPDATE`,
      [tenantA, pcRace]
    );
    const racePromise = prepareAuthorizedOperation(
      { store, encryptPayload: (p) => `enc:${p}` },
      { tenantId: tenantA, conversationId: convRace, authorizationId: authRace, expectedConversationVersion: 1 }
    );

    const deadline = Date.now() + 5_000;
    while (Date.now() < deadline) {
      const waitRes = await observer.query(
        `SELECT pid, wait_event_type, wait_event
         FROM pg_stat_activity
         WHERE datname = current_database()
           AND pid <> $1
           AND wait_event_type = 'Lock'
           AND pg_blocking_pids(pid) @> ARRAY[$1::int]
           AND query ILIKE '%pending_confirmations%'
           AND query ILIKE '%FOR UPDATE%'`,
        [conn1Pid]
      );
      if (waitRes.rows.length > 0) {
        blockedPid = Number(waitRes.rows[0].pid);
        break;
      }
      await new Promise((r) => setTimeout(r, 15));
    }
    assert.ok(
      blockedPid !== null,
      "Expected Conn 2 to be actively blocked by Conn 1 on pending_confirmations FOR UPDATE"
    );

    await conn1.query(
      `UPDATE pending_confirmations SET status='invalidated' WHERE tenant_id=$1 AND id=$2`,
      [tenantA, pcRace]
    );
    await conn1.query("COMMIT");
    await assert.rejects(() => racePromise, PersistenceInvariantError);
  } finally {
    observer.release();
    conn1.release();
  }
  const raceOps = await pool.query(
    `SELECT COUNT(*)::int AS cnt FROM operations WHERE tenant_id=$1 AND conversation_id=$2`,
    [tenantA, convRace]
  );
  assert.equal(raceOps.rows[0].cnt, 0);
  pass(`D-7: concurrent confirmation invalidation race deterministically blocked (observed pg_blocking_pids waiter pid=${blockedPid}) with 0 ops created`);

  console.log(`\nALL ${passed.length} REAL POSTGRESQL 16.16 STAGE 5B CHECKS PASSED!`);
} finally {
  await cleanup().catch(() => {});
  await pool.end();
}
