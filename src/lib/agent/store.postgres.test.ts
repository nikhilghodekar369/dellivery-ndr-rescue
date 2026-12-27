import { describe, it } from "node:test";
import assert from "node:assert/strict";
import nodeModule from "node:module";
import type { Pool } from "pg";

(
  nodeModule as unknown as {
    registerHooks: (hooks: {
      resolve: (
        specifier: string,
        context: unknown,
        nextResolve: (specifier: string, context: unknown) => unknown
      ) => unknown;
    }) => void;
  }
).registerHooks({
  resolve(specifier: string, context: unknown, nextResolve: (s: string, c: unknown) => unknown) {
    const parentUrl = (context as { parentURL?: string }).parentURL ?? "";
    if (
      !parentUrl.includes("node_modules") &&
      (specifier.startsWith("./") || specifier.startsWith("../")) &&
      !specifier.endsWith(".ts") &&
      !specifier.endsWith(".js") &&
      !specifier.endsWith(".json")
    ) {
      return nextResolve(`${specifier}.ts`, context);
    }
    return nextResolve(specifier, context);
  },
});

const { PostgresConversationStore } = await import("./store.postgres");
const { PersistenceInvariantError } = await import("./persistence-types");
const { ConversationOrchestrator } = await import("./orchestrator");
const { encryptAead, decryptAead } = await import("../crypto/aead");

function makeMockPool(
  handler: (sql: string, params: unknown[] | undefined, callIdx: number) => { rows: unknown[] }
) {
  const queries: Array<{ sql: string; params: unknown[] | undefined }> = [];
  let released = 0;
  let connects = 0;
  let callIdx = 0;

  const client = {
    async query(sql: string, params?: unknown[]) {
      queries.push({ sql: sql.trim(), params });
      const idx = callIdx++;
      if (sql === "BEGIN" || sql === "COMMIT" || sql === "ROLLBACK") {
        return { rows: [] };
      }
      return handler(sql, params, idx);
    },
    release() {
      released += 1;
    },
  };

  const pool = {
    async connect() {
      connects += 1;
      return client;
    },
  } as unknown as Pool;

  return { pool, queries, getReleased: () => released, getConnects: () => connects };
}

const SAMPLE_ROW = {
  id: "b-1",
  tenant_id: "t-1",
  provider_name: "whatsapp",
  provider_account_id: "wa_acct-1",
  active: true,
  webhook_secrets_encrypted: ["enc:s1"],
  disabled_by: null,
  disabled_at: null,
  last_rotated_by: null,
  last_rotated_at: null,
  created_at: new Date("2026-12-27T10:00:00.000Z"),
  updated_at: new Date("2026-12-27T10:00:00.000Z"),
};

describe("Stage 4B-B1 PostgresConversationStore (mocked pool)", () => {
  it("commits transactions, reads clock_timestamp(), and releases client", async () => {
    const mock = makeMockPool((sql) => {
      if (sql.includes("clock_timestamp()")) {
        return { rows: [{ now: new Date("2026-12-27T10:00:00.000Z") }] };
      }
      return { rows: [] };
    });
    const store = new PostgresConversationStore(mock.pool, { retryDelayMs: () => 0 });
    const now = await store.withTransaction((tx) => tx.getTrustedNow());
    assert.equal(now.toISOString(), "2026-12-27T10:00:00.000Z");
    assert.deepEqual(
      mock.queries.map((q) => q.sql),
      ["BEGIN", "SELECT clock_timestamp() AS now", "COMMIT"]
    );
    assert.equal(mock.getConnects(), 1);
    assert.equal(mock.getReleased(), 1);
  });

  it("rolls back and releases client on error", async () => {
    const mock = makeMockPool(() => ({ rows: [] }));
    const store = new PostgresConversationStore(mock.pool, { retryDelayMs: () => 0 });
    await assert.rejects(
      () =>
        store.withTransaction(async () => {
          throw new Error("boom");
        }),
      /boom/
    );
    assert.deepEqual(
      mock.queries.map((q) => q.sql),
      ["BEGIN", "ROLLBACK"]
    );
    assert.equal(mock.getReleased(), 1);
  });

  it("retries ONLY 40001/40P01 and does not retry 23505", async () => {
    let attempts = 0;
    const mockRetry = makeMockPool(() => {
      attempts += 1;
      if (attempts === 1) {
        const err = Object.assign(new Error("serialization failure"), { code: "40001" });
        throw err;
      }
      return { rows: [{ now: new Date("2026-12-27T10:00:00.000Z") }] };
    });
    const storeRetry = new PostgresConversationStore(mockRetry.pool, { retryDelayMs: () => 0 });
    await storeRetry.withTransaction((tx) => tx.getTrustedNow());
    assert.equal(attempts, 2);
    assert.equal(mockRetry.getReleased(), 2);

    // 23505 unique violation must NOT retry
    let dupAttempts = 0;
    const mockDup = makeMockPool(() => {
      dupAttempts += 1;
      throw Object.assign(new Error("unique violation"), { code: "23505" });
    });
    const storeDup = new PostgresConversationStore(mockDup.pool, { retryDelayMs: () => 0 });
    await assert.rejects(
      () => storeDup.withTransaction((tx) => tx.getTrustedNow()),
      /unique violation/
    );
    assert.equal(dupAttempts, 1);
  });

  it("creates, queries metadata without secrets, rotates, and disables provider-account bindings", async () => {
    const mock = makeMockPool((sql) => {
      if (sql.includes("INSERT INTO provider_account_bindings")) {
        return { rows: [SAMPLE_ROW] };
      }
      if (sql.includes("FOR UPDATE") && sql.includes("disabled_by")) {
        return { rows: [SAMPLE_ROW] };
      }
      if (sql.includes("FOR UPDATE")) {
        return { rows: [{ id: "b-1", tenant_id: "t-1" }] };
      }
      if (sql.includes("SET active = FALSE")) {
        return {
          rows: [{ ...SAMPLE_ROW, active: false, disabled_by: "sec-admin", disabled_at: SAMPLE_ROW.updated_at }],
        };
      }
      if (sql.includes("SET webhook_secrets_encrypted")) {
        return {
          rows: [{ ...SAMPLE_ROW, last_rotated_by: "ops-admin", last_rotated_at: SAMPLE_ROW.updated_at }],
        };
      }
      if (sql.includes("webhook_secrets_encrypted")) {
        return { rows: [{ tenant_id: "t-1", active: true, webhook_secrets_encrypted: ["enc:s1"] }] };
      }
      return { rows: [SAMPLE_ROW] };
    });
    const store = new PostgresConversationStore(mock.pool, { retryDelayMs: () => 0 });

    await store.withTransaction(async (tx) => {
      const created = await tx.createProviderAccountBinding({
        id: "b-1",
        tenantId: "t-1",
        providerName: "whatsapp",
        providerAccountId: "wa_acct-1",
        webhookSecretsEncrypted: ["enc:s1"],
      });
      assert.equal(created.active, true);
      assert.equal("webhook_secrets_encrypted" in created, false);

      const secrets = await tx.getProviderAccountVerificationSecrets({
        providerName: "whatsapp",
        providerAccountId: "wa_acct-1",
      });
      assert.deepEqual(secrets, {
        status: "active",
        tenantId: "t-1",
        secretsEncrypted: ["enc:s1"],
      });

      const rotated = await tx.rotateProviderAccountWebhookSecrets({
        tenantId: "t-1",
        providerName: "whatsapp",
        providerAccountId: "wa_acct-1",
        newSecretsEncrypted: ["enc:s1", "enc:s2"],
        rotatedBy: "ops-admin",
      });
      assert.equal(rotated.last_rotated_by, "ops-admin");

      const disabled = await tx.disableProviderAccountBinding({
        tenantId: "t-1",
        providerName: "whatsapp",
        providerAccountId: "wa_acct-1",
        disabledBy: "sec-admin",
      });
      assert.equal(disabled.active, false);
      assert.equal(disabled.disabled_by, "sec-admin");

      // Invalid providerAccountId rejected before SQL
      await assert.rejects(
        () =>
          tx.createProviderAccountBinding({
            id: "b-bad",
            tenantId: "t-1",
            providerName: "whatsapp",
            providerAccountId: "BAD.ACCT",
            webhookSecretsEncrypted: ["enc:s1"],
          }),
        PersistenceInvariantError
      );
    });
  });

  it("returns not_found, inactive, missing_secrets, and rejects cross-tenant disable", async () => {
    const storeMissing = new PostgresConversationStore(makeMockPool(() => ({ rows: [] })).pool);
    await storeMissing.withTransaction(async (tx) => {
      assert.deepEqual(
        await tx.getProviderAccountVerificationSecrets({
          providerName: "whatsapp",
          providerAccountId: "missing_acct",
        }),
        { status: "not_found" }
      );
    });

    const storeInactive = new PostgresConversationStore(
      makeMockPool(() => ({
        rows: [{ tenant_id: "t-1", active: false, webhook_secrets_encrypted: ["enc:s1"] }],
      })).pool
    );
    await storeInactive.withTransaction(async (tx) => {
      assert.deepEqual(
        await tx.getProviderAccountVerificationSecrets({
          providerName: "whatsapp",
          providerAccountId: "wa_off",
        }),
        { status: "inactive" }
      );
      await assert.rejects(
        () =>
          tx.disableProviderAccountBinding({
            tenantId: "t-other",
            providerName: "whatsapp",
            providerAccountId: "wa_off",
            disabledBy: "attacker",
          }),
        PersistenceInvariantError
      );
    });

    const storeEmpty = new PostgresConversationStore(
      makeMockPool(() => ({
        rows: [{ tenant_id: "t-1", active: true, webhook_secrets_encrypted: [] }],
      })).pool
    );
    await storeEmpty.withTransaction(async (tx) => {
      assert.deepEqual(
        await tx.getProviderAccountVerificationSecrets({
          providerName: "whatsapp",
          providerAccountId: "wa_empty",
        }),
        { status: "missing_secrets" }
      );
    });
  });

  it("handles Stage 4B-B2 conversations, optimistic version conflict, and confirmations", async () => {
    const convRow = {
      id: "c-1",
      tenant_id: "t-1",
      ndr_id: "NDR-1",
      awb: "AWB-1",
      brand_id: "b-1",
      reason_code: "CUSTOMER_NOT_REACHABLE",
      state: "AWAITING_CUSTOMER",
      previous_state: null,
      reminder_count: 0,
      reminder_status: "none",
      reminder_scheduled_at: null,
      reminder_sent_at: null,
      last_customer_reply_at: null,
      ai_paused: false,
      version: 1,
      last_processed_provider_sequence: null,
      last_processed_received_at: null,
      created_at: new Date("2026-12-27T10:00:00.000Z"),
      updated_at: new Date("2026-12-27T10:00:00.000Z"),
    };
    const confRow = {
      id: "conf-1",
      tenant_id: "t-1",
      conversation_id: "c-1",
      generation: 1,
      action: "reattempt",
      question_text: "Confirm tomorrow morning?",
      entities: { day_offset: 1, slot: "morning" },
      status: "active",
      expires_at: new Date("2026-12-27T11:00:00.000Z"),
      created_at: new Date("2026-12-27T10:00:00.000Z"),
    };

    const mock = makeMockPool((sql) => {
      if (sql.includes("INSERT INTO conversations")) return { rows: [convRow] };
      if (sql.includes("SELECT * FROM conversations")) return { rows: [convRow] };
      if (sql.includes("UPDATE conversations")) return { rows: [] }; // simulate version conflict
      if (sql.includes("INSERT INTO pending_confirmations")) return { rows: [confRow] };
      if (sql.includes("UPDATE pending_confirmations") && sql.includes("'confirmed'")) {
        return { rows: [{ ...confRow, status: "confirmed" }] };
      }
      if (sql.includes("UPDATE pending_confirmations") && sql.includes("'invalidated'")) {
        return { rows: [{ id: "conf-1" }] };
      }
      if (sql.includes("FROM pending_confirmations")) return { rows: [confRow] };
      return { rows: [] };
    });

    const store = new PostgresConversationStore(mock.pool, { retryDelayMs: () => 0 });
    await store.withTransaction(async (tx) => {
      const created = await tx.createConversation({
        id: "c-1",
        tenant_id: "t-1",
        ndr_id: "NDR-1",
        awb: "AWB-1",
        brand_id: "b-1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      assert.equal(created.version, 1);

      const loaded = await tx.loadConversation("t-1", "c-1");
      assert.equal(loaded?.id, "c-1");

      await assert.rejects(
        () => tx.saveConversation(created, 99),
        (err: unknown) => err instanceof Error && err.name === "ConcurrencyConflictError"
      );

      const conf = await tx.createPendingConfirmation({
        id: "conf-1",
        tenant_id: "t-1",
        conversation_id: "c-1",
        generation: 1,
        action: "reattempt",
        question_text: "Confirm tomorrow morning?",
        entities: { day_offset: 1, slot: "morning" },
        status: "active",
        expires_at: "2026-12-27T11:00:00.000Z",
      });
      assert.equal(conf.status, "active");

      const active = await tx.getActiveConfirmation("t-1", "c-1");
      assert.equal(active?.id, "conf-1");

      const confirmed = await tx.confirmPendingConfirmation({
        tenantId: "t-1",
        conversationId: "c-1",
        generation: 1,
        action: "reattempt",
      });
      assert.equal(confirmed?.status, "confirmed");

      const invalidated = await tx.invalidateActiveConfirmations("t-1", "c-1");
      assert.equal(invalidated, 1);
    });
  });

  it("handles Stage 4B-B3 inbox V2 outcomes, lease fencing, messages, and integrity conflict audit", async () => {
    const inboxRow = {
      id: "ib-1",
      tenant_id: "t-1",
      conversation_id: "c-1",
      source: "customer_channel",
      event_type: "customer_message",
      canonical_event_id: "ev-1",
      provider_name: "whatsapp",
      provider_account_id: "wa_a1",
      payload_hash: "ph-orig",
      event_payload_encrypted: "enc:orig",
      provider_timestamp: null,
      provider_sequence: 1,
      received_at: new Date("2026-12-27T10:00:00.000Z"),
      processed_at: null,
      processing_status: "received",
      processing_owner: null,
      processing_token: 0,
      processing_lease_expires_at: null,
      processing_attempts: 0,
      max_processing_attempts: 3,
      last_error_code: null,
      next_retry_at: null,
    };
    const conflictRow = {
      id: "mic:ib-conf",
      tenant_id: "t-1",
      provider_name: "whatsapp",
      provider_account_id: "wa_a1",
      event_type: "customer_message",
      canonical_event_id: "ev-1",
      original_inbox_event_id: "ib-1",
      conflicting_event_id: "ib-conf",
      original_fingerprint: "ph-orig",
      conflicting_fingerprint: "ph-tampered",
      conflicting_payload_encrypted: "enc:tampered",
      detected_at: new Date("2026-12-27T10:00:00.000Z"),
      resolution_status: "unresolved",
      resolved_by: null,
      resolved_at: null,
      resolution_note: null,
    };
    const msgRow = {
      id: "m-1",
      tenant_id: "t-1",
      conversation_id: "c-1",
      direction: "inbound",
      provider_name: "whatsapp",
      provider_account_id: "wa_a1",
      provider_conversation_id: "pconv-1",
      provider_message_id: "pm-1",
      raw_text_encrypted: "enc:hi",
      language: null,
      delivery_status: null,
      dispatch_authorized_at: null,
      accepted_at: null,
      delivered_at: null,
      read_at: null,
      suppressed_by_control: false,
      last_error_code: null,
      version: 1,
      created_at: new Date("2026-12-27T10:00:00.000Z"),
    };

    const mock = makeMockPool((sql) => {
      if (sql.includes("FROM provider_account_bindings")) {
        return { rows: [{ tenant_id: "t-1", active: true }] };
      }
      if (sql.includes("INSERT INTO inbox_events") && sql.includes("DO NOTHING")) {
        return { rows: [] }; // simulate unique conflict
      }
      if (sql.includes("SELECT * FROM inbox_events") && sql.includes("canonical_event_id")) {
        return { rows: [inboxRow] };
      }
      if (sql.includes("SELECT * FROM message_integrity_conflicts")) {
        return { rows: [conflictRow] };
      }
      if (sql.includes("UPDATE message_integrity_conflicts")) {
        return {
          rows: [{ ...conflictRow, resolution_status: "resolved_keep_original", resolved_by: "ops-1", resolved_at: conflictRow.detected_at, resolution_note: "verified" }],
        };
      }
      if (sql.includes("INSERT INTO message_integrity_conflict_audits")) {
        return { rows: [] };
      }
      if (sql.includes("UPDATE inbox_events") && sql.includes("processing_token = processing_token + 1")) {
        return { rows: [{ ...inboxRow, processing_status: "processing", processing_owner: "w1", processing_token: 1 }] };
      }
      if (sql.includes("UPDATE inbox_events") && sql.includes("RETURNING id")) {
        return { rows: [{ id: "ib-1" }] };
      }
      if (sql.includes("INSERT INTO messages")) {
        return { rows: [msgRow] };
      }
      if (sql.includes("FROM messages")) {
        return { rows: [msgRow] };
      }
      return { rows: [] };
    });

    const store = new PostgresConversationStore(mock.pool, { retryDelayMs: () => 0 });
    await store.withTransaction(async (tx) => {
      const conf = await tx.insertInboxEventV2({
        id: "ib-conf",
        tenant_id: "t-1",
        conversation_id: "c-1",
        source: "customer_channel",
        event_type: "customer_message",
        canonical_event_id: "ev-1",
        provider_name: "whatsapp",
        provider_account_id: "wa_a1",
        payload_hash: "ph-tampered",
        event_payload_encrypted: "enc:tampered",
        received_at: "2026-12-27T10:00:00.000Z",
      });
      assert.equal(conf.outcome, "integrity_conflict");

      const resolved = await tx.resolveMessageIntegrityConflict({
        tenantId: "t-1",
        conflictId: "mic:ib-conf",
        resolutionStatus: "resolved_keep_original",
        resolvedBy: "ops-1",
        resolutionNote: "verified",
      });
      assert.equal(resolved.resolution_status, "resolved_keep_original");

      const claimed = await tx.claimInboxEvent({
        tenantId: "t-1",
        inboxEventId: "ib-1",
        workerId: "w1",
        leaseDurationMs: 5_000,
      });
      assert.equal(claimed?.processing_token, 1);

      const renewed = await tx.renewInboxEventClaim({
        tenantId: "t-1",
        inboxEventId: "ib-1",
        claim: { workerId: "w1", leaseToken: 1 },
        leaseDurationMs: 5_000,
      });
      assert.equal(renewed, true);

      const msg = await tx.appendMessage({
        id: "m-1",
        tenant_id: "t-1",
        conversation_id: "c-1",
        direction: "inbound",
        provider_message_id: "pm-1",
        provider_name: "whatsapp",
        provider_account_id: "wa_a1",
        provider_conversation_id: "pconv-1",
        raw_text_encrypted: "enc:hi",
      });
      assert.equal(msg.inserted, true);

      // Inbound message with null provider_message_id rejected before SQL
      await assert.rejects(
        () =>
          tx.appendMessage({
            id: "m-bad",
            tenant_id: "t-1",
            conversation_id: "c-1",
            direction: "inbound",
            provider_message_id: null,
            raw_text_encrypted: "enc:bad",
          }),
        PersistenceInvariantError
      );
    });
  });

  it("handles Stage 4B-B4 delivery receipts precedence and atomic explicit STOP ingestion", async () => {
    const emptyHash = "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a";
    const convRow = {
      id: "c-b4",
      tenant_id: "t-1",
      ndr_id: "NDR-B4",
      awb: "AWB-B4",
      brand_id: "b-1",
      reason_code: "CUSTOMER_NOT_REACHABLE",
      state: "AWAITING_CUSTOMER",
      previous_state: null,
      reminder_count: 0,
      reminder_status: "none",
      reminder_scheduled_at: null,
      reminder_sent_at: null,
      last_customer_reply_at: null,
      ai_paused: false,
      version: 1,
      last_processed_provider_sequence: null,
      last_processed_received_at: null,
      created_at: new Date("2026-12-27T10:00:00.000Z"),
      updated_at: new Date("2026-12-27T10:00:00.000Z"),
    };
    const msgRow = {
      id: "m-b4-out",
      tenant_id: "t-1",
      conversation_id: "c-b4",
      direction: "outbound",
      provider_name: "whatsapp",
      provider_account_id: "wa_a1",
      provider_conversation_id: "pconv-b4",
      provider_message_id: "pm-b4",
      raw_text_encrypted: "enc:hi",
      language: null,
      delivery_status: "delivered",
      dispatch_authorized_at: null,
      accepted_at: null,
      delivered_at: null,
      read_at: null,
      suppressed_by_control: false,
      last_error_code: null,
      version: 1,
      created_at: new Date("2026-12-27T10:00:00.000Z"),
    };
    const receiptRow = {
      id: "r-fail",
      tenant_id: "t-1",
      provider_name: "whatsapp",
      provider_account_id: "wa_a1",
      provider_receipt_id: "pr-fail",
      provider_message_id: "pm-b4",
      message_id: "m-b4-out",
      status: "failed",
      failed_semantics: "contradictory_or_ambiguous",
      payload_fingerprint: "fp-fail",
      correlation_state: "conflict",
      occurred_at: null,
      safe_error_code: null,
      received_at: new Date("2026-12-27T10:00:00.000Z"),
    };
    const inboxRow = {
      id: "ib-b4",
      tenant_id: "t-1",
      conversation_id: "c-b4",
      source: "customer_channel",
      event_type: "customer_message",
      canonical_event_id: "ev-b4",
      provider_name: "whatsapp",
      provider_account_id: "wa_a1",
      payload_hash: "ph-b4",
      event_payload_encrypted: "enc:stop",
      provider_timestamp: null,
      provider_sequence: null,
      received_at: new Date("2026-12-27T10:00:00.000Z"),
      processed_at: null,
      processing_status: "received",
      processing_owner: null,
      processing_token: 0,
      processing_lease_expires_at: null,
      processing_attempts: 0,
      max_processing_attempts: 3,
      last_error_code: null,
      next_retry_at: null,
    };

    const mock = makeMockPool((sql) => {
      if (sql.includes("FROM delivery_receipts")) return { rows: [] };
      if (sql.includes("FROM messages") && sql.includes("FOR UPDATE")) return { rows: [msgRow] };
      if (sql.includes("INSERT INTO delivery_receipts")) return { rows: [receiptRow] };
      if (sql.includes("FROM provider_account_bindings")) {
        return { rows: [{ tenant_id: "t-1", active: true }] };
      }
      if (sql.includes("FROM conversations") && sql.includes("FOR UPDATE")) {
        return { rows: [convRow] };
      }
      if (sql.includes("FROM inbox_events")) return { rows: [] };
      if (sql.includes("INSERT INTO inbox_events")) return { rows: [inboxRow] };
      if (sql.includes("INSERT INTO messages")) return { rows: [{ ...msgRow, id: "m-b4-in", direction: "inbound" }] };
      if (sql.includes("UPDATE conversations")) {
        return { rows: [{ ...convRow, state: "OPTED_OUT", ai_paused: true, version: 2 }] };
      }
      if (sql.includes("INSERT INTO operations")) return { rows: [{ id: "op:optout:ib-b4" }] };
      if (sql.includes("SELECT id FROM operations")) return { rows: [] };
      return { rows: [] };
    });

    const store = new PostgresConversationStore(mock.pool, { retryDelayMs: () => 0 });
    await store.withTransaction(async (tx) => {
      // delivered -> failed MUST return conflict
      const rec = await tx.recordDeliveryReceipt({
        id: "r-fail",
        tenantId: "t-1",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        providerReceiptId: "pr-fail",
        providerMessageId: "pm-b4",
        status: "failed",
        payloadFingerprint: "fp-fail",
      });
      assert.equal(rec.result, "conflict");

      // Explicit STOP with wrong hash rejected before SQL
      await assert.rejects(
        () =>
          tx.ingestInboundMessageWithControlAtomic({
            tenantId: "t-1",
            conversationId: "c-b4",
            providerName: "whatsapp",
            providerAccountId: "wa_a1",
            providerConversationId: "pconv-b4",
            inboxEventId: "ib-bad",
            canonicalEventId: "ev-bad",
            payloadHash: "ph-bad",
            eventPayloadEncrypted: "enc:bad",
            messageId: "m-bad",
            providerMessageId: "pm-bad",
            rawTextEncrypted: "enc:STOP",
            stopClassification: "explicit_stop",
            optOutEmptyPayloadEncrypted: "enc:{}",
            optOutEmptyPayloadHash: "wrong-hash",
          }),
        PersistenceInvariantError
      );

      // Valid explicit STOP returns OPTED_OUT + optOutOperationId
      const stop = await tx.ingestInboundMessageWithControlAtomic({
        tenantId: "t-1",
        conversationId: "c-b4",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        providerConversationId: "pconv-b4",
        inboxEventId: "ib-b4",
        canonicalEventId: "ev-b4",
        payloadHash: "ph-b4",
        eventPayloadEncrypted: "enc:stop",
        messageId: "m-b4-in",
        providerMessageId: "pm-b4-in",
        rawTextEncrypted: "enc:STOP",
        stopClassification: "explicit_stop",
        optOutEmptyPayloadEncrypted: "enc:{}",
        optOutEmptyPayloadHash: emptyHash,
      });
      assert.equal(stop.outcome, "ingested");
      if (stop.outcome === "ingested") {
        assert.equal(stop.conversation.state, "OPTED_OUT");
        assert.equal(stop.optOutOperationId, "op:optout:ib-b4");
      }
    });
  });

  it("acquires Rev 4 locks in strict canonical order before slot-9 inbox read/write on STOP", async () => {
    const emptyHash =
      "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a";
    const convRow = {
      id: "c-lock",
      tenant_id: "t-1",
      ndr_id: "NDR-L",
      awb: "AWB-L",
      brand_id: "b-1",
      reason_code: "UNAVAILABLE",
      state: "WAITING_REPLY",
      reminder_count: 0,
      reminder_status: "none",
      reminder_scheduled_at: null,
      reminder_sent_at: null,
      last_customer_reply_at: null,
      ai_paused: false,
      version: 1,
      last_processed_provider_sequence: null,
      last_processed_received_at: null,
      created_at: new Date("2026-12-27T10:00:00.000Z"),
      updated_at: new Date("2026-12-27T10:00:00.000Z"),
    };
    const inboxRow = {
      id: "ib-lock",
      tenant_id: "t-1",
      conversation_id: "c-lock",
      source: "customer_channel",
      event_type: "customer_message",
      canonical_event_id: "ev-lock",
      provider_name: "whatsapp",
      provider_account_id: "wa_a1",
      payload_hash: "ph-lock",
      event_payload_encrypted: "enc:stop",
      provider_timestamp: null,
      provider_sequence: null,
      received_at: new Date("2026-12-27T10:00:00.000Z"),
      processed_at: null,
      processing_status: "received",
      processing_owner: null,
      processing_token: 0,
      processing_lease_expires_at: null,
      processing_attempts: 0,
      max_processing_attempts: 3,
      last_error_code: null,
      next_retry_at: null,
    };
    const msgRow = {
      id: "m-lock-in",
      tenant_id: "t-1",
      conversation_id: "c-lock",
      direction: "inbound",
      provider_name: "whatsapp",
      provider_account_id: "wa_a1",
      provider_conversation_id: "pconv-lock",
      provider_message_id: "pm-lock-in",
      raw_text_encrypted: "enc:STOP",
      language: null,
      delivery_status: null,
      dispatch_authorized_at: null,
      accepted_at: null,
      delivered_at: null,
      read_at: null,
      suppressed_by_control: false,
      last_error_code: null,
      version: 1,
      created_at: new Date("2026-12-27T10:00:00.000Z"),
    };

    const mock = makeMockPool((sql) => {
      if (sql.includes("FROM provider_account_bindings")) {
        return { rows: [{ tenant_id: "t-1", active: true }] };
      }
      if (sql.includes("FROM conversations") && sql.includes("FOR UPDATE")) {
        return { rows: [convRow] };
      }
      if (sql.includes("FROM inbox_events")) return { rows: [] };
      if (sql.includes("INSERT INTO inbox_events")) return { rows: [inboxRow] };
      if (sql.includes("INSERT INTO messages")) return { rows: [msgRow] };
      if (sql.includes("UPDATE conversations")) {
        return { rows: [{ ...convRow, state: "OPTED_OUT", ai_paused: true, version: 2 }] };
      }
      if (sql.includes("SELECT id FROM operations") && sql.includes("action = 'opt_out'")) {
        return { rows: [{ id: "op:existing-optout" }] };
      }
      return { rows: [] };
    });

    const store = new PostgresConversationStore(mock.pool, { retryDelayMs: () => 0 });
    await store.withTransaction(async (tx) => {
      const res = await tx.ingestInboundMessageWithControlAtomic({
        tenantId: "t-1",
        conversationId: "c-lock",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        providerConversationId: "pconv-lock",
        inboxEventId: "ib-lock",
        canonicalEventId: "ev-lock",
        payloadHash: "ph-lock",
        eventPayloadEncrypted: "enc:stop",
        messageId: "m-lock-in",
        providerMessageId: "pm-lock-in",
        rawTextEncrypted: "enc:STOP",
        stopClassification: "explicit_stop",
        optOutEmptyPayloadEncrypted: "enc:{}",
        optOutEmptyPayloadHash: emptyHash,
      });
      assert.equal(res.outcome, "ingested");
      if (res.outcome === "ingested") {
        // Reuses existing opt_out operation without inserting a duplicate
        assert.equal(res.optOutOperationId, "op:existing-optout");
      }
    });

    const forUpdateTables = mock.queries
      .filter((c) => c.sql.includes("FOR UPDATE"))
      .map((c) => c.sql.match(/FROM\s+(\w+)/)?.[1]);

    assert.deepEqual(forUpdateTables, [
      "provider_account_bindings",
      "conversations",
      "operations",
      "action_authorizations",
      "outbox_events",
      "operation_attempts",
      "messages",
      "reminder_jobs",
      "pending_confirmations",
      "refusal_evidence",
    ]);

    // Shipment-level advisory lock for opt_out must sit strictly between slot 2 (conversations) and slot 3 (operations)
    const convLockIdx = mock.queries.findIndex(
      (c) => c.sql.includes("FROM conversations") && c.sql.includes("FOR UPDATE")
    );
    const advisoryLockIdx = mock.queries.findIndex((c) =>
      c.sql.includes("pg_advisory_xact_lock")
    );
    const opLockIdx = mock.queries.findIndex(
      (c) => c.sql.includes("FROM operations") && c.sql.includes("FOR UPDATE")
    );
    assert.ok(advisoryLockIdx > convLockIdx, "advisory lock must follow conversation lock");
    assert.ok(advisoryLockIdx < opLockIdx, "advisory lock must precede operations lock");

    // No FOR UPDATE query may happen after the first slot-9 inbox_events query
    const firstInboxIdx = mock.queries.findIndex((c) => c.sql.includes("inbox_events"));
    const lastForUpdateIdx = mock.queries.reduce(
      (acc, c, i) => (c.sql.includes("FOR UPDATE") ? i : acc),
      -1
    );
    assert.ok(firstInboxIdx > lastForUpdateIdx, "all FOR UPDATE locks must precede inbox_events access");
    assert.equal(
      mock.queries.some((c) => c.sql.includes("INSERT INTO operations")),
      false,
      "repeated explicit STOP must reuse existing opt_out operation"
    );
  });

  it("handles duplicate receipt idempotency, conflicting fingerprint, and legacy NULL account", async () => {
    const existingReceipt = {
      id: "r-dup",
      tenant_id: "t-1",
      provider_name: "whatsapp",
      provider_account_id: null,
      provider_receipt_id: "pr-dup",
      provider_message_id: "pm-dup",
      message_id: "m-dup",
      status: "delivered",
      failed_semantics: null,
      payload_fingerprint: "fp-orig",
      correlation_state: "matched",
      occurred_at: null,
      safe_error_code: null,
      received_at: new Date("2026-12-27T10:00:00.000Z"),
    };

    const mock = makeMockPool((sql) => {
      if (sql.includes("FROM delivery_receipts")) return { rows: [existingReceipt] };
      return { rows: [] };
    });

    const store = new PostgresConversationStore(mock.pool, { retryDelayMs: () => 0 });
    await store.withTransaction(async (tx) => {
      const dup = await tx.recordDeliveryReceipt({
        id: "r-dup-2",
        tenantId: "t-1",
        providerName: "whatsapp",
        providerAccountId: null,
        providerReceiptId: "pr-dup",
        providerMessageId: "pm-dup",
        status: "delivered",
        payloadFingerprint: "fp-orig",
      });
      assert.equal(dup.result, "duplicate_idempotent");

      const conf = await tx.recordDeliveryReceipt({
        id: "r-dup-3",
        tenantId: "t-1",
        providerName: "whatsapp",
        providerAccountId: null,
        providerReceiptId: "pr-dup",
        providerMessageId: "pm-dup",
        status: "failed",
        payloadFingerprint: "fp-different",
      });
      assert.equal(conf.result, "conflict");
    });

    assert.ok(
      mock.queries.some((c) => c.sql.includes("IS NOT DISTINCT FROM")),
      "receipt lookup must support legacy NULL provider_account_id"
    );
    assert.ok(
      mock.queries.some((c) => c.sql.includes("INSERT INTO delivery_receipt_conflicts")),
      "conflicting receipt fingerprint must persist conflict record"
    );
  });

  it("rolls back transaction on intermediate write failure during inbound ingestion", async () => {
    const convRow = {
      id: "c-rb",
      tenant_id: "t-1",
      ndr_id: "NDR-RB",
      awb: "AWB-RB",
      brand_id: "b-1",
      reason_code: "UNAVAILABLE",
      state: "WAITING_REPLY",
      reminder_count: 0,
      reminder_status: "none",
      reminder_scheduled_at: null,
      reminder_sent_at: null,
      last_customer_reply_at: null,
      ai_paused: false,
      version: 1,
      created_at: new Date("2026-12-27T10:00:00.000Z"),
      updated_at: new Date("2026-12-27T10:00:00.000Z"),
    };
    const mock = makeMockPool((sql) => {
      if (sql.includes("FROM provider_account_bindings")) {
        return { rows: [{ tenant_id: "t-1", active: true }] };
      }
      if (sql.includes("FROM conversations") && sql.includes("FOR UPDATE")) {
        return { rows: [convRow] };
      }
      if (sql.includes("FROM inbox_events")) return { rows: [] };
      if (sql.includes("INSERT INTO inbox_events")) {
        return {
          rows: [
            {
              id: "ib-rb",
              tenant_id: "t-1",
              conversation_id: "c-rb",
              source: "customer_channel",
              event_type: "customer_message",
              canonical_event_id: "ev-rb",
              provider_name: "whatsapp",
              provider_account_id: "wa_a1",
              payload_hash: "ph-rb",
              event_payload_encrypted: "enc:hi",
              provider_timestamp: null,
              provider_sequence: null,
              received_at: new Date("2026-12-27T10:00:00.000Z"),
              processed_at: null,
              processing_status: "received",
              processing_owner: null,
              processing_token: 0,
              processing_lease_expires_at: null,
              processing_attempts: 0,
              max_processing_attempts: 3,
              last_error_code: null,
              next_retry_at: null,
            },
          ],
        };
      }
      if (sql.includes("INSERT INTO messages")) {
        throw new Error("simulated intermediate write failure");
      }
      return { rows: [] };
    });

    const store = new PostgresConversationStore(mock.pool, { retryDelayMs: () => 0 });
    await assert.rejects(
      () =>
        store.withTransaction((tx) =>
          tx.ingestInboundMessageWithControlAtomic({
            tenantId: "t-1",
            conversationId: "c-rb",
            providerName: "whatsapp",
            providerAccountId: "wa_a1",
            providerConversationId: "pconv-rb",
            inboxEventId: "ib-rb",
            canonicalEventId: "ev-rb",
            payloadHash: "ph-rb",
            eventPayloadEncrypted: "enc:hi",
            messageId: "m-rb",
            providerMessageId: "pm-rb",
            rawTextEncrypted: "enc:hi",
            stopClassification: "none",
          })
        ),
      /simulated intermediate write failure/
    );
    assert.ok(mock.queries.some((c) => c.sql === "ROLLBACK"));
  });

  it("handles Stage 4B-C1 confirmed operation atomicity, outbox leasing, and fencing", async () => {
    const now = new Date("2026-12-27T10:00:00.000Z");
    const convRow = {
      id: "c-c1",
      tenant_id: "t-1",
      ndr_id: "NDR-C1",
      awb: "AWB-C1",
      brand_id: "b-1",
      reason_code: "UNAVAILABLE",
      state: "AWAITING_CONFIRMATION",
      reminder_count: 0,
      reminder_status: "none",
      reminder_scheduled_at: null,
      reminder_sent_at: null,
      last_customer_reply_at: null,
      ai_paused: false,
      version: 3,
      last_processed_provider_sequence: null,
      last_processed_received_at: null,
      created_at: now,
      updated_at: now,
    };
    const authRow = {
      id: "auth-c1",
      tenant_id: "t-1",
      conversation_id: "c-c1",
      ndr_id: "NDR-C1",
      shipment_id: "AWB-C1",
      action: "reattempt",
      status: "active",
      confirmation_id: "pc-c1",
      confirmation_generation: 1,
      refusal_evidence_id: null,
      serviceability_check_id: null,
      source_event_id: "ev-c1",
      initiated_by: "customer",
      canonical_schema_version: "tms-payload-v1",
      normalized_payload_hash: "hash-c1",
      conversation_version: 3,
      expires_at: null,
      created_at: now,
    };
    const opRow = {
      id: "op-c1",
      tenant_id: "t-1",
      conversation_id: "c-c1",
      shipment_id: "AWB-C1",
      action: "reattempt",
      authorization_id: "auth-c1",
      idempotency_key: "idem-c1",
      canonical_schema_version: "tms-payload-v1",
      normalized_payload_hash: "hash-c1",
      request_payload_encrypted: "enc:{}",
      request_payload_hash: "hash-c1",
      status: "pending",
      disposition: "none",
      suppressed_by_withdrawal: false,
      first_dispatch_intent_at: null,
      verification_status: "unverified",
      tms_verified: false,
      attempts: 0,
      last_error_code: null,
      next_action_at: null,
      created_at: now,
      updated_at: now,
    };
    const outboxRow = {
      id: "ob-c1",
      tenant_id: "t-1",
      conversation_id: "c-c1",
      kind: "tms_operation",
      operation_id: "op-c1",
      message_id: null,
      provider_idempotent: true,
      status: "pending",
      attempts: 0,
      max_attempts: 5,
      lease_owner: null,
      lease_token: 0,
      lease_expires_at: null,
      next_run_at: now,
      last_error_code: null,
      created_at: now,
      updated_at: now,
    };

    const mock = makeMockPool((sql, params) => {
      if (sql.includes("FROM conversations") && sql.includes("FOR UPDATE")) {
        return { rows: [convRow] };
      }
      if (sql.includes("SELECT clock_timestamp() AS now")) {
        return { rows: [{ now }] };
      }
      if (sql.includes("FROM pending_confirmations")) {
        return {
          rows: [
            {
              id: "pc-c1",
              tenant_id: "t-1",
              conversation_id: "c-c1",
              generation: 1,
              action: "reattempt",
              status: "confirmed",
              entities: { day_offset: 1, slot: "morning" },
              expires_at: new Date(now.getTime() + 600_000),
            },
          ],
        };
      }
      if (sql.includes("FROM action_authorizations") && sql.includes("FOR UPDATE")) {
        return { rows: [authRow] };
      }
      if (sql.includes("UPDATE action_authorizations")) {
        return { rows: [{ ...authRow, status: "consumed" }] };
      }
      if (sql.includes("INSERT INTO operations")) return { rows: [opRow] };
      if (sql.includes("INSERT INTO outbox_events")) return { rows: [outboxRow] };
      if (sql.includes("UPDATE conversations")) {
        return { rows: [{ ...convRow, version: 4 }] };
      }
      if (sql.includes("FROM outbox_events") && sql.includes("SKIP LOCKED")) {
        return { rows: [outboxRow] };
      }
      if (sql.includes("UPDATE outbox_events") && sql.includes("lease_owner = $3")) {
        // Only lease_token === 1 matches
        return { rows: [], rowCount: params?.[3] === 1 ? 1 : 0 };
      }
      if (sql.includes("UPDATE outbox_events") && sql.includes("SET status = 'in_flight'")) {
        return { rows: [{ ...outboxRow, status: "in_flight", lease_owner: "w-1", lease_token: 1, attempts: 1 }] };
      }
      return { rows: [] };
    });

    const store = new PostgresConversationStore(mock.pool, { retryDelayMs: () => 0 });
    await store.withTransaction(async (tx) => {
      const created = await tx.createConfirmedOperationAtomic({
        tenantId: "t-1",
        conversationId: "c-c1",
        authorizationId: "auth-c1",
        expectedConversationVersion: 3,
        operationId: "op-c1",
        outboxId: "ob-c1",
        timelineEventId: "tl-c1",
        idempotencyKey: "idem-c1",
        requestPayloadEncrypted: "enc:{}",
        requestPayloadHash: "hash-c1",
      });
      assert.equal(created.authorization.status, "consumed");
      assert.equal(created.operation.id, "op-c1");
      assert.equal(created.outbox.id, "ob-c1");
      assert.equal(created.conversation.version, 4);

      const claimed = await tx.claimOutboxLeaseOnly({
        tenantId: "t-1",
        workerId: "w-1",
        leaseDurationMs: 30_000,
      });
      assert.equal(claimed.status, "claimed");

      const stale = await tx.completeOutboxEvent({
        tenantId: "t-1",
        outboxId: "ob-c1",
        claim: { workerId: "w-1", leaseToken: 99 },
        newStatus: "sent",
      });
      assert.equal(stale, false);

      const ok = await tx.completeOutboxEvent({
        tenantId: "t-1",
        outboxId: "ob-c1",
        claim: { workerId: "w-1", leaseToken: 1 },
        newStatus: "sent",
      });
      assert.equal(ok, true);
    });

    const convLockIdx = mock.queries.findIndex(
      (c) => c.sql.includes("FROM conversations") && c.sql.includes("FOR UPDATE")
    );
    const advisoryIdx = mock.queries.findIndex((c) =>
      c.sql.includes("pg_advisory_xact_lock")
    );
    const opLockIdx = mock.queries.findIndex(
      (c) => c.sql.includes("FROM operations") && c.sql.includes("FOR UPDATE")
    );
    const authLockIdx = mock.queries.findIndex(
      (c) => c.sql.includes("FROM action_authorizations") && c.sql.includes("FOR UPDATE")
    );
    assert.ok(
      convLockIdx >= 0 && advisoryIdx > convLockIdx && opLockIdx > advisoryIdx && authLockIdx > opLockIdx,
      "lock order must be conversation -> advisory(op_idem) -> operations -> authorization"
    );
  });

  it("enforces recordRefusalEvidence trust boundary with real AEAD AAD and JSON envelope", async () => {
    const now = new Date("2026-12-27T10:00:00.000Z");
    const keyring = {
      activeKeyId: "k1",
      keys: new Map([["k1", Buffer.alloc(32, 0x42)]]),
    };
    const encEnv = (recordId: string, payload: string, tenantId = "t-1") =>
      encryptAead(
        payload,
        {
          tenantId,
          table: "inbox_events",
          column: "event_payload_encrypted",
          recordId,
        },
        keyring
      );
    const wrap = (plaintext: unknown, canonicalEventId = "ce-1") =>
      JSON.stringify({
        canonicalEventId,
        providerMessageId: "pm-1",
        providerConversationId: "pc-1",
        plaintext,
      });

    const events: Record<
      string,
      {
        id: string;
        conversation_id: string;
        event_type: string;
        canonical_event_id: string;
        event_payload_encrypted: string;
      }
    > = {
      "ev-ok": {
        id: "ev-ok",
        conversation_id: "c-ref",
        event_type: "customer_message",
        canonical_event_id: "ce-1",
        event_payload_encrypted: encEnv("ev-ok", wrap("I refuse delivery.")),
      },
      "ev-bad-ce": {
        id: "ev-bad-ce",
        conversation_id: "c-ref",
        event_type: "customer_message",
        canonical_event_id: "ce-expected",
        event_payload_encrypted: encEnv("ev-bad-ce", wrap("I refuse delivery.", "ce-other")),
      },
      "ev-wrong-aad": {
        id: "ev-wrong-aad",
        conversation_id: "c-ref",
        event_type: "customer_message",
        canonical_event_id: "ce-1",
        event_payload_encrypted: encEnv("ev-other-id", wrap("I refuse delivery.")),
      },
      "ev-bad-json": {
        id: "ev-bad-json",
        conversation_id: "c-ref",
        event_type: "customer_message",
        canonical_event_id: "ce-1",
        event_payload_encrypted: encEnv("ev-bad-json", "not-json{{"),
      },
      "ev-no-plaintext": {
        id: "ev-no-plaintext",
        conversation_id: "c-ref",
        event_type: "customer_message",
        canonical_event_id: "ce-1",
        event_payload_encrypted: encEnv(
          "ev-no-plaintext",
          JSON.stringify({ canonicalEventId: "ce-1" })
        ),
      },
      "ev-nonstring": {
        id: "ev-nonstring",
        conversation_id: "c-ref",
        event_type: "customer_message",
        canonical_event_id: "ce-1",
        event_payload_encrypted: encEnv("ev-nonstring", wrap(12345)),
      },
      "ev-amb": {
        id: "ev-amb",
        conversation_id: "c-ref",
        event_type: "customer_message",
        canonical_event_id: "ce-1",
        event_payload_encrypted: encEnv("ev-amb", wrap("I do not refuse delivery.")),
      },
      "ev-unrel": {
        id: "ev-unrel",
        conversation_id: "c-ref",
        event_type: "customer_message",
        canonical_event_id: "ce-1",
        event_payload_encrypted: encEnv("ev-unrel", wrap("Please deliver tomorrow.")),
      },
      "ev-receipt": {
        id: "ev-receipt",
        conversation_id: "c-ref",
        event_type: "delivery_receipt",
        canonical_event_id: "ce-1",
        event_payload_encrypted: encEnv("ev-receipt", wrap("I refuse delivery.")),
      },
    };
    const mock = makeMockPool((sql, params) => {
      if (sql.includes("FROM inbox_events")) {
        const row = events[String(params?.[1] ?? "")];
        return { rows: row ? [row] : [] };
      }
      if (sql.includes("INSERT INTO refusal_evidence")) {
        return {
          rows: [
            {
              id: params?.[0],
              tenant_id: params?.[1],
              conversation_id: params?.[2],
              confirmation_generation: params?.[3],
              source_inbox_event_id: params?.[4],
              validation_rule_id: params?.[5],
              explicit_refusal: true,
              status: "valid",
              created_at: now,
            },
          ],
        };
      }
      return { rows: [] };
    });

    // Fail closed when decryptPayload is not configured
    const unconfigured = new PostgresConversationStore(mock.pool, { retryDelayMs: () => 0 });
    await unconfigured.withTransaction(async (tx) => {
      await assert.rejects(
        () =>
          tx.recordRefusalEvidence({
            id: "re-unconf",
            tenant_id: "t-1",
            conversation_id: "c-ref",
            confirmation_generation: 1,
            source_inbox_event_id: "ev-ok",
          }),
        PersistenceInvariantError
      );
    });

    const store = new PostgresConversationStore(mock.pool, {
      retryDelayMs: () => 0,
      decryptPayload: ({ tenantId, table, column, recordId, ciphertext }) =>
        decryptAead(ciphertext, { tenantId, table, column, recordId }, keyring),
    });
    await store.withTransaction(async (tx) => {
      for (const badId of [
        "ev-bad-ce",
        "ev-wrong-aad",
        "ev-bad-json",
        "ev-no-plaintext",
        "ev-nonstring",
        "ev-amb",
        "ev-unrel",
        "ev-receipt",
        "ev-missing",
      ]) {
        await assert.rejects(
          () =>
            tx.recordRefusalEvidence({
              id: `re-${badId}`,
              tenant_id: "t-1",
              conversation_id: "c-ref",
              confirmation_generation: 1,
              source_inbox_event_id: badId,
            }),
          PersistenceInvariantError
        );
      }

      const valid = await tx.recordRefusalEvidence({
        id: "re-ok",
        tenant_id: "t-1",
        conversation_id: "c-ref",
        confirmation_generation: 1,
        source_inbox_event_id: "ev-ok",
      });
      assert.equal(valid.explicit_refusal, true);
      assert.equal(valid.status, "valid");
    });
  });

  it("reuses all pre-generated STOP IDs and ciphertext across real PostgresConversationStore 40001/40P01 retries", async () => {
    for (const sqlState of ["40001", "40P01"] as const) {
      let failedOnce = false;
      const inTxStack: boolean[] = [];
      let encryptCalls = 0;
      let encryptedInsideTx = false;
      const captured = {
        inboxIds: [] as string[],
        msgIds: [] as string[],
        optedOutTimelineIds: [] as string[],
        actionPendingTimelineIds: [] as string[],
        authIds: [] as string[],
        opIds: [] as string[],
        outboxIds: [] as string[],
        idemKeys: [] as string[],
        payloads: [] as string[],
      };

      const baseConv = {
        id: "c-pg-stop",
        tenant_id: "t-1",
        ndr_id: "NDR-PG-STOP",
        awb: "AWB-PG-STOP",
        brand_id: "b-1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        previous_state: null,
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
        version: 1,
        last_processed_provider_sequence: null,
        last_processed_provider_timestamp: null,
        last_processed_received_at: null,
        created_at: "2026-12-27T10:00:00.000Z",
        updated_at: "2026-12-27T10:00:00.000Z",
      };

      const mock = makeMockPool((sql, params) => {
        if (sql === "BEGIN") {
          inTxStack.push(true);
          return { rows: [] };
        }
        if (sql === "COMMIT" || sql === "ROLLBACK") {
          inTxStack.pop();
          return { rows: [] };
        }
        if (sql.includes("FROM conversations") && !sql.includes("FOR UPDATE")) {
          return { rows: [baseConv] };
        }
        if (sql.includes("SELECT awb FROM conversations") && sql.includes("FOR UPDATE")) {
          return { rows: [{ awb: baseConv.awb }] };
        }
        if (sql.includes("FROM conversations") && sql.includes("FOR UPDATE")) {
          return { rows: [baseConv] };
        }
        if (sql.includes("pg_advisory_xact_lock")) {
          return { rows: [] };
        }
        if (sql.includes("INSERT INTO inbox_events")) {
          captured.inboxIds.push(String(params?.[0]));
          return {
            rows: [
              {
                id: String(params?.[0]),
                tenant_id: "t-1",
                conversation_id: "c-pg-stop",
                source: "customer_channel",
                event_type: "customer_message",
                canonical_event_id: String(params?.[4]),
                provider_name: null,
                provider_account_id: null,
                payload_hash: String(params?.[7]),
                event_payload_encrypted: String(params?.[8]),
                received_at: "2026-12-27T10:00:00.000Z",
                provider_timestamp: null,
                provider_sequence: null,
                processed_at: null,
                processing_status: "received",
                processing_owner: null,
                processing_token: 0,
                processing_lease_expires_at: null,
                processing_attempts: 0,
                max_processing_attempts: 3,
                last_error_code: null,
                next_retry_at: null,
              },
            ],
          };
        }
        if (sql.includes("INSERT INTO messages")) {
          captured.msgIds.push(String(params?.[0]));
          return {
            rows: [
              {
                id: String(params?.[0]),
                tenant_id: "t-1",
                conversation_id: "c-pg-stop",
                direction: "inbound",
                provider_name: null,
                provider_account_id: null,
                provider_conversation_id: null,
                provider_message_id: "pm-pg-stop",
                raw_text_encrypted: "enc",
                language: null,
                delivery_status: null,
                suppressed_by_control: false,
                version: 1,
                created_at: "2026-12-27T10:00:00.000Z",
                updated_at: "2026-12-27T10:00:00.000Z",
              },
            ],
          };
        }
        if (sql.includes("UPDATE conversations")) {
          return { rows: [{ ...baseConv, state: "OPTED_OUT", ai_paused: true, version: 2 }] };
        }
        if (sql.includes("UPDATE inbox_events")) {
          return {
            rows: [
              {
                id: String(params?.[1] ?? captured.inboxIds[0] ?? "pg-id-1"),
                tenant_id: "t-1",
                conversation_id: "c-pg-stop",
                source: "customer_channel",
                event_type: "customer_message",
                canonical_event_id: "pm-pg-stop",
                provider_name: null,
                provider_account_id: null,
                payload_hash: "h-pg-stop",
                event_payload_encrypted: "enc-msg",
                received_at: "2026-12-27T10:00:00.000Z",
                provider_timestamp: null,
                provider_sequence: null,
                processed_at: "2026-12-27T10:00:00.000Z",
                processing_status: "processed",
                processing_owner: null,
                processing_token: 0,
                processing_lease_expires_at: null,
                processing_attempts: 0,
                max_processing_attempts: 3,
                last_error_code: null,
                next_retry_at: null,
              },
            ],
          };
        }
        if (sql.includes("UPDATE reminder_jobs") || sql.includes("UPDATE pending_confirmations") || sql.includes("UPDATE refusal_evidence")) {
          return { rows: [] };
        }
        if (sql.includes("INSERT INTO timeline_events")) {
          const evType = sql.includes("'ACTION_PENDING'")
            ? "ACTION_PENDING"
            : String(params?.[4] ?? "");
          if (evType === "OPTED_OUT") {
            captured.optedOutTimelineIds.push(String(params?.[0]));
          } else if (evType === "ACTION_PENDING") {
            captured.actionPendingTimelineIds.push(String(params?.[0]));
            if (!failedOnce) {
              failedOnce = true;
              throw Object.assign(new Error(`transient ${sqlState}`), { code: sqlState });
            }
          }
          return {
            rows: [
              {
                id: String(params?.[0]),
                tenant_id: "t-1",
                conversation_id: "c-pg-stop",
                awb: baseConv.awb,
                event_type: evType,
                payload: {},
                created_at: "2026-12-27T10:00:00.000Z",
              },
            ],
          };
        }
        if (sql.includes("FROM operations") && sql.includes("FOR UPDATE")) {
          return { rows: [] };
        }
        if (sql.includes("FROM outbox_events") && sql.includes("FOR UPDATE")) {
          return { rows: [] };
        }
        if (sql.includes("INSERT INTO action_authorizations")) {
          captured.authIds.push(String(params?.[0]));
          return { rows: [] };
        }
        if (sql.includes("INSERT INTO operations")) {
          captured.opIds.push(String(params?.[0]));
          captured.idemKeys.push(String(params?.[5]));
          captured.payloads.push(String(params?.[7]));
          return {
            rows: [
              {
                id: String(params?.[0]),
                tenant_id: "t-1",
                conversation_id: "c-pg-stop",
                shipment_id: baseConv.awb,
                action: "opt_out",
                authorization_id: String(params?.[4]),
                idempotency_key: String(params?.[5]),
                canonical_schema_version: "tms-payload-v1",
                normalized_payload_hash: String(params?.[6]),
                request_payload_encrypted: String(params?.[7]),
                request_payload_hash: String(params?.[6]),
                status: "pending",
                disposition: "none",
                suppressed_by_withdrawal: false,
                verification_status: "unverified",
                tms_verified: false,
                attempts: 0,
                last_error_code: null,
                next_action_at: "2026-12-27T10:00:00.000Z",
                created_at: "2026-12-27T10:00:00.000Z",
                updated_at: "2026-12-27T10:00:00.000Z",
              },
            ],
          };
        }
        if (sql.includes("INSERT INTO outbox_events")) {
          captured.outboxIds.push(String(params?.[0]));
          return { rows: [] };
        }
        return { rows: [] };
      });

      const store = new PostgresConversationStore(mock.pool, { retryDelayMs: () => 0 });
      let seq = 0;
      const orch = new ConversationOrchestrator({
        store,
        idGen: () => `pg-id-${++seq}`,
        encryptOptOutPayload: (tenantId, authId, json) => {
          encryptCalls += 1;
          if (inTxStack.length > 0) encryptedInsideTx = true;
          return `enc:${tenantId}:${authId}:${json}`;
        },
        llm: {
          completeJson: async () => ({ ok: true, rawText: "{}" }),
        },
      });

      const res = await orch.processInboundMessage({
        tenantId: "t-1",
        conversationId: "c-pg-stop",
        providerMessageId: "pm-pg-stop",
        text: "STOP",
        payloadHash: "h-pg-stop",
        rawTextEncrypted: "enc-msg",
      });

      assert.equal(res.optedOut, true);
      assert.equal(encryptCalls, 1, `${sqlState}: encryptOptOutPayload must execute once`);
      assert.equal(encryptedInsideTx, false, `${sqlState}: encryption must occur before BEGIN`);
      assert.equal(mock.queries.filter((q) => q.sql === "ROLLBACK").length, 1);
      assert.equal(mock.queries.filter((q) => q.sql === "COMMIT").length, 1);
      assert.equal(mock.getReleased(), 2);
      assert.equal(captured.inboxIds.length, 2);
      assert.equal(captured.inboxIds[0], captured.inboxIds[1]);
      assert.equal(captured.msgIds.length, 2);
      assert.equal(captured.msgIds[0], captured.msgIds[1]);
      assert.equal(captured.optedOutTimelineIds.length, 2);
      assert.equal(captured.optedOutTimelineIds[0], captured.optedOutTimelineIds[1]);
      assert.equal(captured.authIds.length, 2);
      assert.equal(captured.authIds[0], captured.authIds[1]);
      assert.equal(captured.actionPendingTimelineIds.length, 2);
      assert.equal(captured.actionPendingTimelineIds[0], captured.actionPendingTimelineIds[1]);
      assert.equal(captured.opIds.length, 2);
      assert.equal(captured.opIds[0], captured.opIds[1]);
      assert.equal(captured.outboxIds.length, 2);
      assert.equal(captured.outboxIds[0], captured.outboxIds[1]);
      assert.equal(captured.idemKeys.length, 2);
      assert.equal(captured.idemKeys[0], captured.idemKeys[1]);
      assert.equal(captured.payloads.length, 2);
      assert.equal(captured.payloads[0], captured.payloads[1]);
      assert.equal(captured.payloads[0], `enc:t-1:${captured.authIds[0]}:{}`);
    }
  });
});
