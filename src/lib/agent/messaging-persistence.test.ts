import { describe, it } from "node:test";
import assert from "node:assert/strict";
import nodeModule from "node:module";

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
    if (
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

const { InMemoryConversationStore } = await import("./store.memory");
const { PersistenceInvariantError } = await import("./persistence-types");

const BASE_MS = Date.parse("2026-12-27T10:00:00.000Z");

describe("Stage 3D-2 messaging & reminder persistence", () => {
  it("supports nullable provider_message_id on outbound creation and rejects null on inbound", async () => {
    const store = new InMemoryConversationStore({ now: () => new Date(BASE_MS) });
    await store.withTransaction(async (tx) => {
      await tx.createProviderAccountBinding({
        id: "b-v2-a1",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        webhookSecretsEncrypted: ["enc-s1"],
      });
      await tx.createProviderAccountBinding({
        id: "b-v2-a2",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a2",
        webhookSecretsEncrypted: ["enc-s2"],
      });
      await tx.createProviderAccountBinding({
        id: "b-v2-t2",
        tenantId: "t2",
        providerName: "whatsapp",
        providerAccountId: "wa_t2",
        webhookSecretsEncrypted: ["enc-t2"],
      });
      await tx.createConversation({
        id: "c1",
        tenant_id: "t1",
        ndr_id: "NDR-1",
        awb: "AWB-1",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });

      const out = await tx.appendMessage({
        id: "m-out-1",
        tenant_id: "t1",
        conversation_id: "c1",
        direction: "outbound",
        provider_message_id: null,
        provider_name: "web_chat",
        raw_text_encrypted: "enc-hello",
      });
      assert.equal(out.inserted, true);
      assert.equal(out.record.provider_message_id, null);
      assert.equal(out.record.delivery_status, "pending");

      await assert.rejects(
        () =>
          tx.appendMessage({
            id: "m-in-bad",
            tenant_id: "t1",
            conversation_id: "c1",
            direction: "inbound",
            provider_message_id: null,
            raw_text_encrypted: "enc-in",
          }),
        PersistenceInvariantError
      );
    });
  });

  it("claims only outbound_message rows, enforces lease fencing, and serializes competing workers", async () => {
    let clockMs = BASE_MS;
    const store = new InMemoryConversationStore({ now: () => new Date(clockMs) });

    await store.withTransaction(async (tx) => {
      await tx.createProviderAccountBinding({
        id: "b-v2-a1",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        webhookSecretsEncrypted: ["enc-s1"],
      });
      await tx.createProviderAccountBinding({
        id: "b-v2-a2",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a2",
        webhookSecretsEncrypted: ["enc-s2"],
      });
      await tx.createProviderAccountBinding({
        id: "b-v2-t2",
        tenantId: "t2",
        providerName: "whatsapp",
        providerAccountId: "wa_t2",
        webhookSecretsEncrypted: ["enc-t2"],
      });
      await tx.createConversation({
        id: "c2",
        tenant_id: "t1",
        ndr_id: "NDR-2",
        awb: "AWB-2",
        brand_id: "b1",
        reason_code: "ADDRESS_ISSUE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.createOperation({
        id: "op-tms-1",
        tenant_id: "t1",
        conversation_id: "c2",
        shipment_id: "AWB-2",
        action: "prepaid",
        idempotency_key: "k-tms-1",
        request_payload_encrypted: "enc",
        status: "pending",
        tms_verified: false,
        attempts: 0,
        last_error_code: null,
      });
      await tx.enqueueOutboxEvent({
        id: "ob-tms-1",
        tenant_id: "t1",
        conversation_id: "c2",
        kind: "tms_operation",
        operation_id: "op-tms-1",
        message_id: null,
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: new Date(BASE_MS - 1_000).toISOString(),
      });
      await tx.appendMessage({
        id: "m-out-2",
        tenant_id: "t1",
        conversation_id: "c2",
        direction: "outbound",
        provider_message_id: null,
        provider_name: "web_chat",
        raw_text_encrypted: "enc-msg",
      });
      await tx.enqueueOutboxEvent({
        id: "ob-msg-1",
        tenant_id: "t1",
        conversation_id: "c2",
        kind: "outbound_message",
        operation_id: null,
        message_id: "m-out-2",
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: new Date(BASE_MS).toISOString(),
      });
    });

    // Competing claims: only 1 succeeds, and it never claims the earlier TMS operation
    const [claimA, claimB] = await Promise.all([
      store.withTransaction((tx) =>
        tx.claimOutboundMessageLeaseOnly({ tenantId: "t1", workerId: "wA", leaseDurationMs: 5_000 })
      ),
      store.withTransaction((tx) =>
        tx.claimOutboundMessageLeaseOnly({ tenantId: "t1", workerId: "wB", leaseDurationMs: 5_000 })
      ),
    ]);
    const claimed = [claimA, claimB].filter((c) => c.status === "claimed");
    assert.equal(claimed.length, 1);
    assert.equal(claimed[0].status === "claimed" && claimed[0].outbox.id, "ob-msg-1");
    const firstLease = claimed[0].status === "claimed" ? claimed[0].outbox : null;

    // Authorize outbound attempt
    const authRes = await store.withTransaction((tx) =>
      tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c2",
        messageId: "m-out-2",
        outboxId: "ob-msg-1",
        attemptId: "att-1",
        claim: { workerId: firstLease!.lease_owner!, leaseToken: firstLease!.lease_token },
        payloadHash: "ph-1",
      })
    );
    assert.equal(authRes.authorized, true);

    // Expire lease -> second worker reclaims; first worker result is preserved on attempt only (applied: false)
    clockMs += 10_000;
    const reclaim = await store.withTransaction((tx) =>
      tx.claimOutboundMessageLeaseOnly({ tenantId: "t1", workerId: "wC", leaseDurationMs: 5_000 })
    );
    assert.equal(reclaim.status, "claimed");
    if (reclaim.status === "claimed") {
      assert.ok(reclaim.outbox.lease_token > firstLease!.lease_token);
    }

    const staleRes = await store.withTransaction((tx) =>
      tx.recordOutboundAttemptResult({
        tenantId: "t1",
        attemptId: "att-1",
        messageId: "m-out-2",
        outboxId: "ob-msg-1",
        claim: { workerId: firstLease!.lease_owner!, leaseToken: firstLease!.lease_token },
        resultCategory: "accepted",
        providerName: "web_chat",
        providerMessageId: "prov-1",
        responseReceivedAt: new Date(clockMs).toISOString(),
      })
    );
    assert.equal(staleRes.applied, false);
    assert.equal(staleRes.attempt.result_category, "accepted");
  });

  it("handles early unmatched receipts, correlation, idempotency, conflicts, and monotonic ordering", async () => {
    const store = new InMemoryConversationStore({ now: () => new Date(BASE_MS) });
    await store.withTransaction(async (tx) => {
      await tx.createProviderAccountBinding({
        id: "b-v2-a1",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        webhookSecretsEncrypted: ["enc-s1"],
      });
      await tx.createProviderAccountBinding({
        id: "b-v2-a2",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a2",
        webhookSecretsEncrypted: ["enc-s2"],
      });
      await tx.createProviderAccountBinding({
        id: "b-v2-t2",
        tenantId: "t2",
        providerName: "whatsapp",
        providerAccountId: "wa_t2",
        webhookSecretsEncrypted: ["enc-t2"],
      });
      await tx.createConversation({
        id: "c3",
        tenant_id: "t1",
        ndr_id: "NDR-3",
        awb: "AWB-3",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.appendMessage({
        id: "m-out-3",
        tenant_id: "t1",
        conversation_id: "c3",
        direction: "outbound",
        provider_message_id: null,
        provider_name: "web_chat",
        raw_text_encrypted: "enc-3",
      });
      await tx.enqueueOutboxEvent({
        id: "ob-msg-3",
        tenant_id: "t1",
        conversation_id: "c3",
        kind: "outbound_message",
        operation_id: null,
        message_id: "m-out-3",
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: new Date(BASE_MS).toISOString(),
      });

      // Early delivered receipt arrives BEFORE provider acceptance
      const early = await tx.recordDeliveryReceipt({
        id: "rcpt-1",
        tenantId: "t1",
        providerName: "web_chat",
        providerReceiptId: "pr-1",
        providerMessageId: "prov-3",
        status: "delivered",
        payloadFingerprint: "fp-deliv",
      });
      assert.equal(early.result, "inserted_unmatched");
      assert.equal((await tx.listUnmatchedDeliveryReceipts("t1", "web_chat")).length, 1);

      // Duplicate identical receipt is idempotent; different fingerprint is conflict
      const dup = await tx.recordDeliveryReceipt({
        id: "rcpt-1-dup",
        tenantId: "t1",
        providerName: "web_chat",
        providerReceiptId: "pr-1",
        providerMessageId: "prov-3",
        status: "delivered",
        payloadFingerprint: "fp-deliv",
      });
      assert.equal(dup.result, "duplicate_idempotent");

      const conf = await tx.recordDeliveryReceipt({
        id: "rcpt-1-conf",
        tenantId: "t1",
        providerName: "web_chat",
        providerReceiptId: "pr-1",
        providerMessageId: "prov-3",
        status: "failed",
        payloadFingerprint: "fp-diff",
      });
      assert.equal(conf.result, "conflict");

      // Cross-tenant receipt does not mutate t1 message
      const xTenant = await tx.recordDeliveryReceipt({
        id: "rcpt-t2",
        tenantId: "t2",
        providerName: "web_chat",
        providerReceiptId: "pr-t2",
        providerMessageId: "prov-3",
        status: "read",
        payloadFingerprint: "fp-t2",
      });
      assert.equal(xTenant.result, "inserted_unmatched");

      // Claim -> authorize -> accept -> early delivered receipt correlates & advances to delivered!
      const c = await tx.claimOutboundMessageLeaseOnly({
        tenantId: "t1",
        workerId: "w3",
        leaseDurationMs: 10_000,
      });
      assert.equal(c.status, "claimed");
      if (c.status !== "claimed") return;
      await tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c3",
        messageId: "m-out-3",
        outboxId: "ob-msg-3",
        attemptId: "att-3",
        claim: { workerId: "w3", leaseToken: c.outbox.lease_token },
        payloadHash: "ph-3",
      });
      const res = await tx.recordOutboundAttemptResult({
        tenantId: "t1",
        attemptId: "att-3",
        messageId: "m-out-3",
        outboxId: "ob-msg-3",
        claim: { workerId: "w3", leaseToken: c.outbox.lease_token },
        resultCategory: "accepted",
        providerName: "web_chat",
        providerMessageId: "prov-3",
        responseReceivedAt: new Date(BASE_MS + 100).toISOString(),
      });
      assert.equal(res.applied, true);
      assert.deepEqual(res.correlatedReceiptIds, ["rcpt-1"]);
      assert.equal((await tx.getMessageById("t1", "m-out-3"))?.delivery_status, "delivered");
      assert.equal((await tx.listUnmatchedDeliveryReceipts("t1", "web_chat")).length, 0);

      // Out-of-order accepted receipt cannot downgrade delivered -> accepted
      await tx.recordDeliveryReceipt({
        id: "rcpt-late-acc",
        tenantId: "t1",
        providerName: "web_chat",
        providerReceiptId: "pr-late",
        providerMessageId: "prov-3",
        status: "accepted",
        payloadFingerprint: "fp-acc",
      });
      assert.equal((await tx.getMessageById("t1", "m-out-3"))?.delivery_status, "delivered");
    });
  });

  it("cancels pending reminders on inbound reply and handles STOP before vs after dispatch authorization", async () => {
    const store = new InMemoryConversationStore({ now: () => new Date(BASE_MS) });
    await store.withTransaction(async (tx) => {
      await tx.createProviderAccountBinding({
        id: "b-v2-a1",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        webhookSecretsEncrypted: ["enc-s1"],
      });
      await tx.createProviderAccountBinding({
        id: "b-v2-a2",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a2",
        webhookSecretsEncrypted: ["enc-s2"],
      });
      await tx.createProviderAccountBinding({
        id: "b-v2-t2",
        tenantId: "t2",
        providerName: "whatsapp",
        providerAccountId: "wa_t2",
        webhookSecretsEncrypted: ["enc-t2"],
      });
      await tx.createConversation({
        id: "c4",
        tenant_id: "t1",
        ndr_id: "NDR-4",
        awb: "AWB-4",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 1,
        reminder_status: "reserved",
        ai_paused: false,
      });
      await tx.appendMessage({
        id: "m-rem-1",
        tenant_id: "t1",
        conversation_id: "c4",
        direction: "outbound",
        provider_message_id: null,
        provider_name: "web_chat",
        raw_text_encrypted: "enc-rem",
      });
      await tx.enqueueOutboxEvent({
        id: "ob-rem-1",
        tenant_id: "t1",
        conversation_id: "c4",
        kind: "outbound_message",
        operation_id: null,
        message_id: "m-rem-1",
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: new Date(BASE_MS).toISOString(),
      });
      await tx.reserveReminderJob({
        id: "rem-1",
        tenant_id: "t1",
        conversation_id: "c4",
        job_key: "jk-rem-1",
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        run_at: new Date(BASE_MS).toISOString(),
      });
      await tx.linkReminderToOutbox({
        tenantId: "t1",
        reminderId: "rem-1",
        outboxEventId: "ob-rem-1",
      });

      // Inbound reply cancels unsent reminder immediately (before LLM processing)
      const cancelled = await tx.cancelEligibleRemindersOnInboundReply({
        tenantId: "t1",
        conversationId: "c4",
      });
      assert.deepEqual(cancelled.cancelledReminderIds, ["rem-1"]);
      assert.deepEqual(cancelled.cancelledOutboxIds, ["ob-rem-1"]);
      assert.equal((await tx.getMessageById("t1", "m-rem-1"))?.delivery_status, "cancelled");

      // Post-authorization STOP marks suppression without claiming recall
      await tx.appendMessage({
        id: "m-inflight",
        tenant_id: "t1",
        conversation_id: "c4",
        direction: "outbound",
        provider_message_id: null,
        provider_name: "web_chat",
        raw_text_encrypted: "enc-inf",
      });
      await tx.enqueueOutboxEvent({
        id: "ob-inflight",
        tenant_id: "t1",
        conversation_id: "c4",
        kind: "outbound_message",
        operation_id: null,
        message_id: "m-inflight",
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: new Date(BASE_MS).toISOString(),
      });
      const c = await tx.claimOutboundMessageLeaseOnly({
        tenantId: "t1",
        workerId: "w4",
        leaseDurationMs: 10_000,
      });
      assert.equal(c.status, "claimed");
      if (c.status !== "claimed") return;
      await tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c4",
        messageId: "m-inflight",
        outboxId: "ob-inflight",
        attemptId: "att-inf",
        claim: { workerId: "w4", leaseToken: c.outbox.lease_token },
        payloadHash: "ph-inf",
      });

      const wd = await tx.applyControlWithdrawalToOutbound({
        tenantId: "t1",
        conversationId: "c4",
        cause: "STOP",
      });
      assert.deepEqual(wd.suppressedInFlightMessageIds, ["m-inflight"]);
      const infMsg = await tx.getMessageById("t1", "m-inflight");
      assert.equal(infMsg?.suppressed_by_control, true);
      assert.equal(infMsg?.delivery_status, "in_flight"); // does NOT claim recall
    });
  });

  it("rolls back all mutations when a transaction throws", async () => {
    const store = new InMemoryConversationStore({ now: () => new Date(BASE_MS) });
    await store.withTransaction(async (tx) => {
      await tx.createProviderAccountBinding({
        id: "b-v2-a1",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        webhookSecretsEncrypted: ["enc-s1"],
      });
      await tx.createProviderAccountBinding({
        id: "b-v2-a2",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a2",
        webhookSecretsEncrypted: ["enc-s2"],
      });
      await tx.createProviderAccountBinding({
        id: "b-v2-t2",
        tenantId: "t2",
        providerName: "whatsapp",
        providerAccountId: "wa_t2",
        webhookSecretsEncrypted: ["enc-t2"],
      });
      await tx.createConversation({
        id: "c-rb",
        tenant_id: "t1",
        ndr_id: "NDR-RB",
        awb: "AWB-RB",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
    });

    await assert.rejects(
      () =>
        store.withTransaction(async (tx) => {
          await tx.appendMessage({
            id: "m-rb",
            tenant_id: "t1",
            conversation_id: "c-rb",
            direction: "outbound",
            provider_message_id: null,
            provider_name: "web_chat",
            raw_text_encrypted: "enc-rb",
          });
          throw new Error("boom");
        }),
      /boom/
    );

    await store.withTransaction(async (tx) => {
      assert.equal(await tx.getMessageById("t1", "m-rb"), null);
    });
  });

  it("blocks duplicate dispatch on expired lease with unresolved attempt and correlates stale accepted attempt", async () => {
    let clockMs = BASE_MS;
    const store = new InMemoryConversationStore({ now: () => new Date(clockMs) });

    await store.withTransaction(async (tx) => {
      await tx.createProviderAccountBinding({
        id: "b-v2-a1",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        webhookSecretsEncrypted: ["enc-s1"],
      });
      await tx.createProviderAccountBinding({
        id: "b-v2-a2",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a2",
        webhookSecretsEncrypted: ["enc-s2"],
      });
      await tx.createProviderAccountBinding({
        id: "b-v2-t2",
        tenantId: "t2",
        providerName: "whatsapp",
        providerAccountId: "wa_t2",
        webhookSecretsEncrypted: ["enc-t2"],
      });
      await tx.createConversation({
        id: "c-dup",
        tenant_id: "t1",
        ndr_id: "NDR-DUP",
        awb: "AWB-DUP",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.appendMessage({
        id: "m-dup",
        tenant_id: "t1",
        conversation_id: "c-dup",
        direction: "outbound",
        provider_message_id: null,
        provider_name: "web_chat",
        raw_text_encrypted: "enc-dup",
      });
      await tx.enqueueOutboxEvent({
        id: "ob-dup",
        tenant_id: "t1",
        conversation_id: "c-dup",
        kind: "outbound_message",
        operation_id: null,
        message_id: "m-dup",
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: new Date(BASE_MS).toISOString(),
      });
    });

    // Worker A claims and authorizes attempt 1, then crashes before recording result
    const c1 = await store.withTransaction((tx) =>
      tx.claimOutboundMessageLeaseOnly({ tenantId: "t1", workerId: "wA", leaseDurationMs: 5_000 })
    );
    assert.equal(c1.status, "claimed");
    if (c1.status !== "claimed") return;

    const a1 = await store.withTransaction((tx) =>
      tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c-dup",
        messageId: "m-dup",
        outboxId: "ob-dup",
        attemptId: "att-dup-1",
        claim: { workerId: "wA", leaseToken: c1.outbox.lease_token },
        payloadHash: "ph-dup",
        providerSupportsIdempotency: true,
        idempotencyKey: "ik-dup",
        idempotencyRetentionExpiresAt: new Date(BASE_MS + 60_000).toISOString(),
      })
    );
    assert.equal(a1.authorized, true);

    // Lease expires; Worker B reclaims outbox
    clockMs += 10_000;
    const c2 = await store.withTransaction((tx) =>
      tx.claimOutboundMessageLeaseOnly({ tenantId: "t1", workerId: "wB", leaseDurationMs: 5_000 })
    );
    assert.equal(c2.status, "claimed");
    if (c2.status !== "claimed") return;

    // Worker B MUST be rejected because attempt 1 is still unresolved (started_authorized)
    const blocked = await store.withTransaction((tx) =>
      tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c-dup",
        messageId: "m-dup",
        outboxId: "ob-dup",
        attemptId: "att-dup-2",
        claim: { workerId: "wB", leaseToken: c2.outbox.lease_token },
        payloadHash: "ph-dup",
        providerSupportsIdempotency: true,
        idempotencyKey: "ik-dup",
        idempotencyRetentionExpiresAt: new Date(BASE_MS + 60_000).toISOString(),
      })
    );
    assert.equal(blocked.authorized, false);
    if (!blocked.authorized) {
      assert.equal(blocked.reason, "UNRESOLVED_ATTEMPT_EXISTS");
    }

    // Worker A wakes up late and persists accepted result (applied: false due to stale lease)
    const stale = await store.withTransaction((tx) =>
      tx.recordOutboundAttemptResult({
        tenantId: "t1",
        attemptId: "att-dup-1",
        messageId: "m-dup",
        outboxId: "ob-dup",
        claim: { workerId: "wA", leaseToken: c1.outbox.lease_token },
        resultCategory: "accepted",
        providerName: "web_chat",
        providerMessageId: "prov-dup-1",
        responseReceivedAt: new Date(clockMs).toISOString(),
      })
    );
    assert.equal(stale.applied, false);

    // Correlate stale accepted attempt without issuing another send
    const corr = await store.withTransaction((tx) =>
      tx.correlateAcceptedOutboundAttempt({
        tenantId: "t1",
        attemptId: "att-dup-1",
        messageId: "m-dup",
        outboxId: "ob-dup",
        providerName: "web_chat",
      })
    );
    assert.equal(corr.correlated, true);
    assert.equal(corr.message.provider_message_id, "prov-dup-1");
    assert.equal(corr.message.delivery_status, "accepted");
  });

  it("enforces payload hash, provider idempotency, and retention window on retry after unknown", async () => {
    let clockMs = BASE_MS;
    const store = new InMemoryConversationStore({ now: () => new Date(clockMs) });

    await store.withTransaction(async (tx) => {
      await tx.createProviderAccountBinding({
        id: "b-v2-a1",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        webhookSecretsEncrypted: ["enc-s1"],
      });
      await tx.createProviderAccountBinding({
        id: "b-v2-a2",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a2",
        webhookSecretsEncrypted: ["enc-s2"],
      });
      await tx.createProviderAccountBinding({
        id: "b-v2-t2",
        tenantId: "t2",
        providerName: "whatsapp",
        providerAccountId: "wa_t2",
        webhookSecretsEncrypted: ["enc-t2"],
      });
      await tx.createConversation({
        id: "c-ret",
        tenant_id: "t1",
        ndr_id: "NDR-RET",
        awb: "AWB-RET",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.appendMessage({
        id: "m-ret",
        tenant_id: "t1",
        conversation_id: "c-ret",
        direction: "outbound",
        provider_message_id: null,
        provider_name: "web_chat",
        raw_text_encrypted: "enc-ret",
      });
      await tx.enqueueOutboxEvent({
        id: "ob-ret",
        tenant_id: "t1",
        conversation_id: "c-ret",
        kind: "outbound_message",
        operation_id: null,
        message_id: "m-ret",
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 4,
        last_error_code: null,
        next_run_at: new Date(BASE_MS).toISOString(),
      });

      const c1 = await tx.claimOutboundMessageLeaseOnly({
        tenantId: "t1",
        workerId: "w1",
        leaseDurationMs: 10_000,
      });
      assert.equal(c1.status, "claimed");
      if (c1.status !== "claimed") return;

      const a1 = await tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c-ret",
        messageId: "m-ret",
        outboxId: "ob-ret",
        attemptId: "att-ret-1",
        claim: { workerId: "w1", leaseToken: c1.outbox.lease_token },
        payloadHash: "ph-orig",
        providerSupportsIdempotency: true,
        idempotencyKey: "ik-ret",
        idempotencyRetentionExpiresAt: new Date(BASE_MS + 30_000).toISOString(),
      });
      assert.equal(a1.authorized, true);

      await tx.recordOutboundAttemptResult({
        tenantId: "t1",
        attemptId: "att-ret-1",
        messageId: "m-ret",
        outboxId: "ob-ret",
        claim: { workerId: "w1", leaseToken: c1.outbox.lease_token },
        resultCategory: "unknown",
        errorCode: "TIMEOUT",
        responseReceivedAt: new Date(BASE_MS + 500).toISOString(),
      });

      // Re-open outbox for retry test
      const ob = await tx.getOutboxById("t1", "ob-ret");
      assert.equal(ob?.status, "unknown");
      // Force claimable via clock-independent status update in test
      await tx.enqueueOutboxEvent({
        id: "ob-ret-2",
        tenant_id: "t1",
        conversation_id: "c-ret",
        kind: "outbound_message",
        operation_id: null,
        message_id: "m-ret",
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 4,
        last_error_code: null,
        next_run_at: new Date(BASE_MS).toISOString(),
      });

      const c2 = await tx.claimOutboundMessageLeaseOnly({
        tenantId: "t1",
        workerId: "w2",
        leaseDurationMs: 10_000,
      });
      assert.equal(c2.status, "claimed");
      if (c2.status !== "claimed") return;

      // 1) Different payloadHash rejected
      const badHash = await tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c-ret",
        messageId: "m-ret",
        outboxId: "ob-ret-2",
        attemptId: "att-ret-bad-hash",
        claim: { workerId: "w2", leaseToken: c2.outbox.lease_token },
        payloadHash: "ph-different",
        providerSupportsIdempotency: true,
        idempotencyKey: "ik-ret",
        idempotencyRetentionExpiresAt: new Date(BASE_MS + 30_000).toISOString(),
      });
      assert.equal(badHash.authorized, false);
      if (!badHash.authorized) assert.equal(badHash.reason, "PAYLOAD_HASH_MISMATCH");

      // 2) Provider idempotency unsupported rejected
      const noIdemp = await tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c-ret",
        messageId: "m-ret",
        outboxId: "ob-ret-2",
        attemptId: "att-ret-no-idemp",
        claim: { workerId: "w2", leaseToken: c2.outbox.lease_token },
        payloadHash: "ph-orig",
        providerSupportsIdempotency: false,
        idempotencyKey: "ik-ret",
        idempotencyRetentionExpiresAt: new Date(BASE_MS + 30_000).toISOString(),
      });
      assert.equal(noIdemp.authorized, false);
      if (!noIdemp.authorized) assert.equal(noIdemp.reason, "PROVIDER_IDEMPOTENCY_UNSUPPORTED");

      // 3) Expired idempotency retention rejected
      clockMs += 40_000;
      const expired = await tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c-ret",
        messageId: "m-ret",
        outboxId: "ob-ret-2",
        attemptId: "att-ret-expired",
        claim: { workerId: "w2", leaseToken: c2.outbox.lease_token },
        payloadHash: "ph-orig",
        providerSupportsIdempotency: true,
        idempotencyKey: "ik-ret",
        idempotencyRetentionExpiresAt: new Date(BASE_MS + 30_000).toISOString(),
      });
      assert.equal(expired.authorized, false);
      if (!expired.authorized) {
        assert.ok(
          expired.reason === "IDEMPOTENCY_RETENTION_EXPIRED" ||
            expired.reason === "STALE_OR_INVALID_LEASE"
        );
      }
    });
  });

  it("durably records delivery receipt conflicts without overwriting the original receipt", async () => {
    const store = new InMemoryConversationStore({ now: () => new Date(BASE_MS) });
    await store.withTransaction(async (tx) => {
      const orig = await tx.recordDeliveryReceipt({
        id: "rcpt-orig",
        tenantId: "t1",
        providerName: "web_chat",
        providerReceiptId: "pr-durable-1",
        providerMessageId: "pm-durable-1",
        status: "delivered",
        payloadFingerprint: "fp-orig",
      });
      assert.equal(orig.result, "inserted_unmatched");

      const conflict = await tx.recordDeliveryReceipt({
        id: "rcpt-conf",
        tenantId: "t1",
        providerName: "web_chat",
        providerReceiptId: "pr-durable-1",
        providerMessageId: "pm-durable-1",
        status: "failed",
        payloadFingerprint: "fp-conflicting",
      });
      assert.equal(conflict.result, "conflict");
      assert.equal(conflict.receipt.payload_fingerprint, "fp-orig");
      assert.equal(conflict.receipt.status, "delivered");

      const conflicts = await tx.listDeliveryReceiptConflicts("t1", "web_chat");
      assert.equal(conflicts.length, 1);
      assert.equal(conflicts[0].provider_receipt_id, "pr-durable-1");
      assert.equal(conflicts[0].original_fingerprint, "fp-orig");
      assert.equal(conflicts[0].conflicting_fingerprint, "fp-conflicting");
    });
  });

  it("rejects forged idempotency guarantees and provider identity mismatch on retry/result/correlation", async () => {
    let clockMs = BASE_MS;
    const store = new InMemoryConversationStore({ now: () => new Date(clockMs) });

    // Helper to create conversation + message + outbox + claim
    const setupMsg = async (id: string, providerName = "web_chat") => {
      await store.withTransaction(async (tx) => {
        await tx.createConversation({
          id: `c-${id}`,
          tenant_id: "t1",
          ndr_id: `NDR-${id}`,
          awb: `AWB-${id}`,
          brand_id: "b1",
          reason_code: "CUSTOMER_NOT_REACHABLE",
          state: "AWAITING_CUSTOMER",
          reminder_count: 0,
          reminder_status: "none",
          ai_paused: false,
        });
        await tx.appendMessage({
          id: `m-${id}`,
          tenant_id: "t1",
          conversation_id: `c-${id}`,
          direction: "outbound",
          provider_message_id: null,
          provider_name: providerName,
          raw_text_encrypted: "enc",
        });
        await tx.enqueueOutboxEvent({
          id: `ob-${id}-1`,
          tenant_id: "t1",
          conversation_id: `c-${id}`,
          kind: "outbound_message",
          operation_id: null,
          message_id: `m-${id}`,
          provider_idempotent: true,
          dispatch_metadata: {},
          status: "pending",
          max_attempts: 4,
          last_error_code: null,
          next_run_at: new Date(clockMs).toISOString(),
        });
      });
    };

    const addRetryOutbox = async (id: string) => {
      await store.withTransaction(async (tx) => {
        await tx.enqueueOutboxEvent({
          id: `ob-${id}-2`,
          tenant_id: "t1",
          conversation_id: `c-${id}`,
          kind: "outbound_message",
          operation_id: null,
          message_id: `m-${id}`,
          provider_idempotent: true,
          dispatch_metadata: {},
          status: "pending",
          max_attempts: 4,
          last_error_code: null,
          next_run_at: new Date(clockMs).toISOString(),
        });
      });
    };

    // Case 1: Original had NO key; retry supplies a new key -> rejected
    await setupMsg("nokey");
    await store.withTransaction(async (tx) => {
      const c1 = await tx.claimOutboundMessageLeaseOnly({
        tenantId: "t1",
        workerId: "w1",
        leaseDurationMs: 10_000,
      });
      assert.equal(c1.status, "claimed");
      if (c1.status !== "claimed") return;
      const a1 = await tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c-nokey",
        messageId: "m-nokey",
        outboxId: c1.outbox.id,
        attemptId: "att-nokey-1",
        claim: { workerId: "w1", leaseToken: c1.outbox.lease_token },
        payloadHash: "ph-nokey",
        providerSupportsIdempotency: true,
        idempotencyKey: null,
        idempotencyRetentionExpiresAt: new Date(clockMs + 60_000).toISOString(),
      });
      assert.equal(a1.authorized, true);
      await tx.recordOutboundAttemptResult({
        tenantId: "t1",
        attemptId: "att-nokey-1",
        messageId: "m-nokey",
        outboxId: c1.outbox.id,
        claim: { workerId: "w1", leaseToken: c1.outbox.lease_token },
        resultCategory: "unknown",
        errorCode: "TIMEOUT",
        responseReceivedAt: new Date(clockMs + 100).toISOString(),
      });
    });
    await addRetryOutbox("nokey");
    await store.withTransaction(async (tx) => {
      const c2 = await tx.claimOutboundMessageLeaseOnly({
        tenantId: "t1",
        workerId: "w2",
        leaseDurationMs: 10_000,
      });
      assert.equal(c2.status, "claimed");
      if (c2.status !== "claimed") return;
      const r = await tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c-nokey",
        messageId: "m-nokey",
        outboxId: c2.outbox.id,
        attemptId: "att-nokey-2",
        claim: { workerId: "w2", leaseToken: c2.outbox.lease_token },
        payloadHash: "ph-nokey",
        providerSupportsIdempotency: true,
        idempotencyKey: "brand-new-key",
        idempotencyRetentionExpiresAt: new Date(clockMs + 60_000).toISOString(),
      });
      assert.equal(r.authorized, false);
      if (!r.authorized) assert.equal(r.reason, "IDEMPOTENCY_KEY_MISMATCH");
      assert.equal((await tx.listOutboundAttempts("t1", "m-nokey")).length, 1);
      // Consume outbox so next case claims its own
      await tx.completeOutboxEvent({
        tenantId: "t1",
        outboxId: c2.outbox.id,
        claim: { workerId: "w2", leaseToken: c2.outbox.lease_token },
        newStatus: "cancelled",
      });
    });

    // Case 2: Original had idempotency disabled; retry claims enabled -> rejected
    await setupMsg("noidemp");
    await store.withTransaction(async (tx) => {
      const c1 = await tx.claimOutboundMessageLeaseOnly({
        tenantId: "t1",
        workerId: "w1",
        leaseDurationMs: 10_000,
      });
      assert.equal(c1.status, "claimed");
      if (c1.status !== "claimed") return;
      await tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c-noidemp",
        messageId: "m-noidemp",
        outboxId: c1.outbox.id,
        attemptId: "att-noidemp-1",
        claim: { workerId: "w1", leaseToken: c1.outbox.lease_token },
        payloadHash: "ph-noidemp",
        providerSupportsIdempotency: false,
        idempotencyKey: "ik-1",
        idempotencyRetentionExpiresAt: new Date(clockMs + 60_000).toISOString(),
      });
      await tx.recordOutboundAttemptResult({
        tenantId: "t1",
        attemptId: "att-noidemp-1",
        messageId: "m-noidemp",
        outboxId: c1.outbox.id,
        claim: { workerId: "w1", leaseToken: c1.outbox.lease_token },
        resultCategory: "unknown",
        errorCode: "TIMEOUT",
        responseReceivedAt: new Date(clockMs + 100).toISOString(),
      });
    });
    await addRetryOutbox("noidemp");
    await store.withTransaction(async (tx) => {
      const c2 = await tx.claimOutboundMessageLeaseOnly({
        tenantId: "t1",
        workerId: "w2",
        leaseDurationMs: 10_000,
      });
      assert.equal(c2.status, "claimed");
      if (c2.status !== "claimed") return;
      const r = await tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c-noidemp",
        messageId: "m-noidemp",
        outboxId: c2.outbox.id,
        attemptId: "att-noidemp-2",
        claim: { workerId: "w2", leaseToken: c2.outbox.lease_token },
        payloadHash: "ph-noidemp",
        providerSupportsIdempotency: true,
        idempotencyKey: "ik-1",
        idempotencyRetentionExpiresAt: new Date(clockMs + 60_000).toISOString(),
      });
      assert.equal(r.authorized, false);
      if (!r.authorized) assert.equal(r.reason, "PROVIDER_IDEMPOTENCY_UNSUPPORTED");
      assert.equal((await tx.listOutboundAttempts("t1", "m-noidemp")).length, 1);
      await tx.completeOutboxEvent({
        tenantId: "t1",
        outboxId: c2.outbox.id,
        claim: { workerId: "w2", leaseToken: c2.outbox.lease_token },
        newStatus: "cancelled",
      });
    });

    // Case 3: Original retention expired; retry supplies a future expiry -> rejected
    // Case 4: Original key exists; retry supplies a different key -> rejected
    // Case 5: Provider mismatch in result and correlation -> rejected
    await setupMsg("extend", "whatsapp");
    await store.withTransaction(async (tx) => {
      const c1 = await tx.claimOutboundMessageLeaseOnly({
        tenantId: "t1",
        workerId: "w1",
        leaseDurationMs: 10_000,
      });
      assert.equal(c1.status, "claimed");
      if (c1.status !== "claimed") return;
      await tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c-extend",
        messageId: "m-extend",
        outboxId: c1.outbox.id,
        attemptId: "att-extend-1",
        claim: { workerId: "w1", leaseToken: c1.outbox.lease_token },
        payloadHash: "ph-extend",
        providerName: "whatsapp",
        providerSupportsIdempotency: true,
        idempotencyKey: "ik-orig",
        idempotencyRetentionExpiresAt: new Date(clockMs + 5_000).toISOString(),
      });
      // Wrong provider on result recording must throw
      await assert.rejects(
        () =>
          tx.recordOutboundAttemptResult({
            tenantId: "t1",
            attemptId: "att-extend-1",
            messageId: "m-extend",
            outboxId: c1.outbox.id,
            claim: { workerId: "w1", leaseToken: c1.outbox.lease_token },
            resultCategory: "unknown",
            providerName: "wrong_provider",
            responseReceivedAt: new Date(clockMs + 100).toISOString(),
          }),
        PersistenceInvariantError
      );
      await tx.recordOutboundAttemptResult({
        tenantId: "t1",
        attemptId: "att-extend-1",
        messageId: "m-extend",
        outboxId: c1.outbox.id,
        claim: { workerId: "w1", leaseToken: c1.outbox.lease_token },
        resultCategory: "unknown",
        providerName: "whatsapp",
        responseReceivedAt: new Date(clockMs + 100).toISOString(),
      });
    });

    await addRetryOutbox("extend");
    clockMs += 10_000; // original 5s retention has now expired
    await store.withTransaction(async (tx) => {
      const c2 = await tx.claimOutboundMessageLeaseOnly({
        tenantId: "t1",
        workerId: "w2",
        leaseDurationMs: 10_000,
      });
      assert.equal(c2.status, "claimed");
      if (c2.status !== "claimed") return;

      // Different key rejected
      const diffKey = await tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c-extend",
        messageId: "m-extend",
        outboxId: c2.outbox.id,
        attemptId: "att-extend-diffkey",
        claim: { workerId: "w2", leaseToken: c2.outbox.lease_token },
        payloadHash: "ph-extend",
        providerName: "whatsapp",
        providerSupportsIdempotency: true,
        idempotencyKey: "ik-different",
        idempotencyRetentionExpiresAt: new Date(clockMs + 60_000).toISOString(),
      });
      assert.equal(diffKey.authorized, false);
      if (!diffKey.authorized) assert.equal(diffKey.reason, "IDEMPOTENCY_KEY_MISMATCH");

      // Same key, caller tries to extend retention window into the future -> rejected
      const extended = await tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c-extend",
        messageId: "m-extend",
        outboxId: c2.outbox.id,
        attemptId: "att-extend-future",
        claim: { workerId: "w2", leaseToken: c2.outbox.lease_token },
        payloadHash: "ph-extend",
        providerName: "whatsapp",
        providerSupportsIdempotency: true,
        idempotencyKey: "ik-orig",
        idempotencyRetentionExpiresAt: new Date(clockMs + 60_000).toISOString(),
      });
      assert.equal(extended.authorized, false);
      if (!extended.authorized) assert.equal(extended.reason, "IDEMPOTENCY_RETENTION_EXPIRED");
      assert.equal((await tx.listOutboundAttempts("t1", "m-extend")).length, 1);
    });
  });

  it("rejects stale accepted-attempt correlation when provider_message_id conflicts or is already owned", async () => {
    let clockMs = BASE_MS;
    const store = new InMemoryConversationStore({ now: () => new Date(clockMs) });

    await store.withTransaction(async (tx) => {
      await tx.createProviderAccountBinding({
        id: "b-v2-a1",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        webhookSecretsEncrypted: ["enc-s1"],
      });
      await tx.createProviderAccountBinding({
        id: "b-v2-a2",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a2",
        webhookSecretsEncrypted: ["enc-s2"],
      });
      await tx.createProviderAccountBinding({
        id: "b-v2-t2",
        tenantId: "t2",
        providerName: "whatsapp",
        providerAccountId: "wa_t2",
        webhookSecretsEncrypted: ["enc-t2"],
      });
      await tx.createConversation({
        id: "c-corr",
        tenant_id: "t1",
        ndr_id: "NDR-CORR",
        awb: "AWB-CORR",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.appendMessage({
        id: "m-owner",
        tenant_id: "t1",
        conversation_id: "c-corr",
        direction: "outbound",
        provider_message_id: "prov-taken",
        provider_name: "web_chat",
        raw_text_encrypted: "enc-owner",
      });
      await tx.appendMessage({
        id: "m-target",
        tenant_id: "t1",
        conversation_id: "c-corr",
        direction: "outbound",
        provider_message_id: null,
        provider_name: "web_chat",
        raw_text_encrypted: "enc-target",
      });
      await tx.enqueueOutboxEvent({
        id: "ob-target",
        tenant_id: "t1",
        conversation_id: "c-corr",
        kind: "outbound_message",
        operation_id: null,
        message_id: "m-target",
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: new Date(clockMs).toISOString(),
      });
    });

    // Claim and authorize target attempt, expire lease so stale record returns applied: false
    const c1 = await store.withTransaction((tx) =>
      tx.claimOutboundMessageLeaseOnly({ tenantId: "t1", workerId: "wA", leaseDurationMs: 5_000 })
    );
    assert.equal(c1.status, "claimed");
    if (c1.status !== "claimed") return;

    await store.withTransaction((tx) =>
      tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c-corr",
        messageId: "m-target",
        outboxId: "ob-target",
        attemptId: "att-corr-1",
        claim: { workerId: "wA", leaseToken: c1.outbox.lease_token },
        payloadHash: "ph-corr",
        providerName: "web_chat",
      })
    );

    clockMs += 10_000;
    const staleRes = await store.withTransaction((tx) =>
      tx.recordOutboundAttemptResult({
        tenantId: "t1",
        attemptId: "att-corr-1",
        messageId: "m-target",
        outboxId: "ob-target",
        claim: { workerId: "wA", leaseToken: c1.outbox.lease_token },
        resultCategory: "accepted",
        providerName: "web_chat",
        providerMessageId: "prov-taken",
        responseReceivedAt: new Date(clockMs).toISOString(),
      })
    );
    assert.equal(staleRes.applied, false);

    // 1) Another message already owns prov-taken -> correlation rejected, state unchanged
    await assert.rejects(
      () =>
        store.withTransaction((tx) =>
          tx.correlateAcceptedOutboundAttempt({
            tenantId: "t1",
            attemptId: "att-corr-1",
            messageId: "m-target",
            outboxId: "ob-target",
            providerName: "web_chat",
          })
        ),
      PersistenceInvariantError
    );

    await store.withTransaction(async (tx) => {
      const target = await tx.getMessageById("t1", "m-target");
      assert.equal(target?.provider_message_id, null);
      const attempts = await tx.listOutboundAttempts("t1", "m-target");
      assert.equal(attempts[0].result_category, "accepted");
      assert.equal(attempts[0].provider_message_id, "prov-taken");
    });

    // 2) Target message already has a different provider_message_id -> correlation rejected, state unchanged
    const store2 = new InMemoryConversationStore({ now: () => new Date(clockMs) });
    await store2.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-bound",
        tenant_id: "t1",
        ndr_id: "NDR-BOUND",
        awb: "AWB-BOUND",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.appendMessage({
        id: "m-bound",
        tenant_id: "t1",
        conversation_id: "c-bound",
        direction: "outbound",
        provider_message_id: "prov-original",
        provider_name: "web_chat",
        raw_text_encrypted: "enc-bound",
      });
      await tx.enqueueOutboxEvent({
        id: "ob-bound",
        tenant_id: "t1",
        conversation_id: "c-bound",
        kind: "outbound_message",
        operation_id: null,
        message_id: "m-bound",
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: new Date(clockMs).toISOString(),
      });
    });

    const cb = await store2.withTransaction((tx) =>
      tx.claimOutboundMessageLeaseOnly({ tenantId: "t1", workerId: "wC", leaseDurationMs: 5_000 })
    );
    assert.equal(cb.status, "claimed");
    if (cb.status !== "claimed") return;

    await store2.withTransaction((tx) =>
      tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c-bound",
        messageId: "m-bound",
        outboxId: cb.outbox.id,
        attemptId: "att-bound-1",
        claim: { workerId: "wC", leaseToken: cb.outbox.lease_token },
        payloadHash: "ph-bound",
        providerName: "web_chat",
      })
    );

    clockMs += 10_000;
    const staleBound = await store2.withTransaction((tx) =>
      tx.recordOutboundAttemptResult({
        tenantId: "t1",
        attemptId: "att-bound-1",
        messageId: "m-bound",
        outboxId: cb.outbox.id,
        claim: { workerId: "wC", leaseToken: cb.outbox.lease_token },
        resultCategory: "accepted",
        providerName: "web_chat",
        providerMessageId: "prov-different",
        responseReceivedAt: new Date(clockMs).toISOString(),
      })
    );
    assert.equal(staleBound.applied, false);

    await assert.rejects(
      () =>
        store2.withTransaction((tx) =>
          tx.correlateAcceptedOutboundAttempt({
            tenantId: "t1",
            attemptId: "att-bound-1",
            messageId: "m-bound",
            outboxId: cb.outbox.id,
            providerName: "web_chat",
          })
        ),
      PersistenceInvariantError
    );

    await store2.withTransaction(async (tx) => {
      const m = await tx.getMessageById("t1", "m-bound");
      assert.equal(m?.provider_message_id, "prov-original");
      const attempts = await tx.listOutboundAttempts("t1", "m-bound");
      assert.equal(attempts[0].result_category, "accepted");
      assert.equal(attempts[0].provider_message_id, "prov-different");
    });
  });

  it("validates retry after unknown against the latest uncertain attempt, not an earlier retryable_no_mutation attempt", async () => {
    const clockMs = BASE_MS;
    const store = new InMemoryConversationStore({ now: () => new Date(clockMs) });

    await store.withTransaction(async (tx) => {
      await tx.createProviderAccountBinding({
        id: "b-v2-a1",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        webhookSecretsEncrypted: ["enc-s1"],
      });
      await tx.createProviderAccountBinding({
        id: "b-v2-a2",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a2",
        webhookSecretsEncrypted: ["enc-s2"],
      });
      await tx.createProviderAccountBinding({
        id: "b-v2-t2",
        tenantId: "t2",
        providerName: "whatsapp",
        providerAccountId: "wa_t2",
        webhookSecretsEncrypted: ["enc-t2"],
      });
      await tx.createConversation({
        id: "c-seq",
        tenant_id: "t1",
        ndr_id: "NDR-SEQ",
        awb: "AWB-SEQ",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.appendMessage({
        id: "m-seq",
        tenant_id: "t1",
        conversation_id: "c-seq",
        direction: "outbound",
        provider_message_id: null,
        provider_name: "web_chat",
        raw_text_encrypted: "enc-seq",
      });
      await tx.enqueueOutboxEvent({
        id: "ob-seq-1",
        tenant_id: "t1",
        conversation_id: "c-seq",
        kind: "outbound_message",
        operation_id: null,
        message_id: "m-seq",
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 5,
        last_error_code: null,
        next_run_at: new Date(clockMs).toISOString(),
      });
    });

    // Attempt 1: retryable_no_mutation with key-A
    const c1 = await store.withTransaction((tx) =>
      tx.claimOutboundMessageLeaseOnly({ tenantId: "t1", workerId: "w1", leaseDurationMs: 10_000 })
    );
    assert.equal(c1.status, "claimed");
    if (c1.status !== "claimed") return;
    await store.withTransaction(async (tx) => {
      const a1 = await tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c-seq",
        messageId: "m-seq",
        outboxId: c1.outbox.id,
        attemptId: "att-seq-1",
        claim: { workerId: "w1", leaseToken: c1.outbox.lease_token },
        payloadHash: "ph-seq",
        providerName: "web_chat",
        providerSupportsIdempotency: true,
        idempotencyKey: "key-A",
        idempotencyRetentionExpiresAt: new Date(clockMs + 60_000).toISOString(),
      });
      assert.equal(a1.authorized, true);
      await tx.recordOutboundAttemptResult({
        tenantId: "t1",
        attemptId: "att-seq-1",
        messageId: "m-seq",
        outboxId: c1.outbox.id,
        claim: { workerId: "w1", leaseToken: c1.outbox.lease_token },
        resultCategory: "retryable_no_mutation",
        errorCode: "RATE_LIMIT",
        retryAfterMs: 0,
        responseReceivedAt: new Date(clockMs + 100).toISOString(),
      });
    });

    // Attempt 2: unknown with key-B (retention valid)
    const c2 = await store.withTransaction((tx) =>
      tx.claimOutboundMessageLeaseOnly({ tenantId: "t1", workerId: "w2", leaseDurationMs: 10_000 })
    );
    assert.equal(c2.status, "claimed");
    if (c2.status !== "claimed") return;
    await store.withTransaction(async (tx) => {
      const a2 = await tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c-seq",
        messageId: "m-seq",
        outboxId: c2.outbox.id,
        attemptId: "att-seq-2",
        claim: { workerId: "w2", leaseToken: c2.outbox.lease_token },
        payloadHash: "ph-seq",
        providerName: "web_chat",
        providerSupportsIdempotency: true,
        idempotencyKey: "key-B",
        idempotencyRetentionExpiresAt: new Date(clockMs + 60_000).toISOString(),
      });
      assert.equal(a2.authorized, true);
      await tx.recordOutboundAttemptResult({
        tenantId: "t1",
        attemptId: "att-seq-2",
        messageId: "m-seq",
        outboxId: c2.outbox.id,
        claim: { workerId: "w2", leaseToken: c2.outbox.lease_token },
        resultCategory: "unknown",
        errorCode: "TIMEOUT",
        responseReceivedAt: new Date(clockMs + 200).toISOString(),
      });
    });

    // Attempt 3: enqueue retry outbox
    await store.withTransaction((tx) =>
      tx.enqueueOutboxEvent({
        id: "ob-seq-2",
        tenant_id: "t1",
        conversation_id: "c-seq",
        kind: "outbound_message",
        operation_id: null,
        message_id: "m-seq",
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 5,
        last_error_code: null,
        next_run_at: new Date(clockMs).toISOString(),
      })
    );
    const c3 = await store.withTransaction((tx) =>
      tx.claimOutboundMessageLeaseOnly({ tenantId: "t1", workerId: "w3", leaseDurationMs: 10_000 })
    );
    assert.equal(c3.status, "claimed");
    if (c3.status !== "claimed") return;

    // Retrying with key-A MUST be rejected because attempt 2 (unknown) used key-B
    await store.withTransaction(async (tx) => {
      const bad = await tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c-seq",
        messageId: "m-seq",
        outboxId: c3.outbox.id,
        attemptId: "att-seq-3-bad",
        claim: { workerId: "w3", leaseToken: c3.outbox.lease_token },
        payloadHash: "ph-seq",
        providerName: "web_chat",
        providerSupportsIdempotency: true,
        idempotencyKey: "key-A",
        idempotencyRetentionExpiresAt: new Date(clockMs + 60_000).toISOString(),
      });
      assert.equal(bad.authorized, false);
      if (!bad.authorized) assert.equal(bad.reason, "IDEMPOTENCY_KEY_MISMATCH");

      // Retrying with key-B while retention is still valid succeeds
      const ok = await tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c-seq",
        messageId: "m-seq",
        outboxId: c3.outbox.id,
        attemptId: "att-seq-3-ok",
        claim: { workerId: "w3", leaseToken: c3.outbox.lease_token },
        payloadHash: "ph-seq",
        providerName: "web_chat",
        providerSupportsIdempotency: true,
        idempotencyKey: "key-B",
        idempotencyRetentionExpiresAt: new Date(clockMs + 60_000).toISOString(),
      });
      assert.equal(ok.authorized, true);
    });
  });

  it("enforces immutable provider-account bindings, secret isolation, rotation, and disablement before dispatch", async () => {
    const store = new InMemoryConversationStore({ now: () => new Date(BASE_MS) });

    await store.withTransaction(async (tx) => {
      // Invalid charset (dot / uppercase) rejected
      await assert.rejects(
        () =>
          tx.createProviderAccountBinding({
            id: "b-bad",
            tenantId: "t1",
            providerName: "whatsapp",
            providerAccountId: "acct.BAD",
            webhookSecretsEncrypted: ["enc-s1"],
          }),
        PersistenceInvariantError
      );

      // Create valid binding; metadata omits secrets
      const created = await tx.createProviderAccountBinding({
        id: "b-1",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_acct-1",
        webhookSecretsEncrypted: ["enc-s1"],
      });
      assert.equal(created.active, true);
      assert.equal("webhook_secrets_encrypted" in created, false);

      // Duplicate binding (even for another tenant) rejected
      await assert.rejects(
        () =>
          tx.createProviderAccountBinding({
            id: "b-dup",
            tenantId: "t2",
            providerName: "whatsapp",
            providerAccountId: "wa_acct-1",
            webhookSecretsEncrypted: ["enc-s2"],
          }),
        PersistenceInvariantError
      );

      // Missing binding -> not_found
      assert.deepEqual(
        await tx.getProviderAccountVerificationSecrets({
          providerName: "whatsapp",
          providerAccountId: "unknown_acct",
        }),
        { status: "not_found" }
      );

      // Active binding -> returns secrets only via verification boundary
      const ver = await tx.getProviderAccountVerificationSecrets({
        providerName: "whatsapp",
        providerAccountId: "wa_acct-1",
      });
      assert.equal(ver.status, "active");
      if (ver.status === "active") {
        assert.equal(ver.tenantId, "t1");
        assert.deepEqual(ver.secretsEncrypted, ["enc-s1"]);
      }

      // Rotate secrets -> updated + audited
      const rot = await tx.rotateProviderAccountWebhookSecrets({
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_acct-1",
        newSecretsEncrypted: ["enc-s1", "enc-s2"],
        rotatedBy: "ops-admin",
      });
      assert.equal(rot.last_rotated_by, "ops-admin");
      assert.ok(rot.last_rotated_at);

      // Active binding with empty secrets -> missing_secrets
      await tx.createProviderAccountBinding({
        id: "b-empty",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_empty",
        webhookSecretsEncrypted: [],
      });
      assert.deepEqual(
        await tx.getProviderAccountVerificationSecrets({
          providerName: "whatsapp",
          providerAccountId: "wa_empty",
        }),
        { status: "missing_secrets" }
      );

      // Seed account-bound outbound message
      await tx.createConversation({
        id: "c-acct",
        tenant_id: "t1",
        ndr_id: "NDR-ACCT",
        awb: "AWB-ACCT",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.appendMessage({
        id: "m-acct",
        tenant_id: "t1",
        conversation_id: "c-acct",
        direction: "outbound",
        provider_message_id: null,
        provider_name: "whatsapp",
        provider_account_id: "wa_acct-1",
        raw_text_encrypted: "enc-msg",
      });
      await tx.enqueueOutboxEvent({
        id: "ob-acct",
        tenant_id: "t1",
        conversation_id: "c-acct",
        kind: "outbound_message",
        operation_id: null,
        message_id: "m-acct",
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: new Date(BASE_MS).toISOString(),
      });

      const c = await tx.claimOutboundMessageLeaseOnly({
        tenantId: "t1",
        workerId: "w-acct",
        leaseDurationMs: 10_000,
      });
      assert.equal(c.status, "claimed");
      if (c.status !== "claimed") return;

      // Mismatched providerAccountId rejected
      const mismatch = await tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c-acct",
        messageId: "m-acct",
        outboxId: "ob-acct",
        attemptId: "att-acct-mismatch",
        claim: { workerId: "w-acct", leaseToken: c.outbox.lease_token },
        payloadHash: "ph-acct",
        providerName: "whatsapp",
        providerAccountId: "wa_other",
      });
      assert.equal(mismatch.authorized, false);
      if (!mismatch.authorized) assert.equal(mismatch.reason, "PROVIDER_ACCOUNT_MISMATCH");

      // Disable account -> inactive & blocks outbound dispatch authorization
      const dis = await tx.disableProviderAccountBinding({
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_acct-1",
        disabledBy: "sec-admin",
      });
      assert.equal(dis.active, false);
      assert.equal(dis.disabled_by, "sec-admin");
      assert.deepEqual(
        await tx.getProviderAccountVerificationSecrets({
          providerName: "whatsapp",
          providerAccountId: "wa_acct-1",
        }),
        { status: "inactive" }
      );

      const blocked = await tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c-acct",
        messageId: "m-acct",
        outboxId: "ob-acct",
        attemptId: "att-acct-blocked",
        claim: { workerId: "w-acct", leaseToken: c.outbox.lease_token },
        payloadHash: "ph-acct",
        providerName: "whatsapp",
        providerAccountId: "wa_acct-1",
      });
      assert.equal(blocked.authorized, false);
      if (!blocked.authorized) assert.equal(blocked.reason, "PROVIDER_ACCOUNT_DISABLED");
      assert.equal((await tx.listOutboundAttempts("t1", "m-acct")).length, 0);

      // Invalid providerName rejected (colon separator / uppercase)
      await assert.rejects(
        () =>
          tx.createProviderAccountBinding({
            id: "b-bad-prov",
            tenantId: "t1",
            providerName: "Whats:App",
            providerAccountId: "wa_valid",
            webhookSecretsEncrypted: ["enc-s1"],
          }),
        PersistenceInvariantError
      );

      // Duplicate binding record ID rejected even for a different composite key
      await assert.rejects(
        () =>
          tx.createProviderAccountBinding({
            id: "b-1",
            tenantId: "t1",
            providerName: "whatsapp",
            providerAccountId: "wa_other-id",
            webhookSecretsEncrypted: ["enc-s1"],
          }),
        PersistenceInvariantError
      );

      // Legacy message (null account) cannot be newly authorized via requireAccountBinding or caller-supplied account
      await tx.appendMessage({
        id: "m-legacy-null",
        tenant_id: "t1",
        conversation_id: "c-acct",
        direction: "outbound",
        provider_message_id: null,
        provider_name: "whatsapp",
        raw_text_encrypted: "enc-legacy",
      });
      await tx.enqueueOutboxEvent({
        id: "ob-legacy-null",
        tenant_id: "t1",
        conversation_id: "c-acct",
        kind: "outbound_message",
        operation_id: null,
        message_id: "m-legacy-null",
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: new Date(BASE_MS).toISOString(),
      });
      const cLeg = await tx.claimOutboundMessageLeaseOnly({
        tenantId: "t1",
        workerId: "w-leg",
        leaseDurationMs: 10_000,
      });
      assert.equal(cLeg.status, "claimed");
      if (cLeg.status !== "claimed") return;

      const noAcct = await tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c-acct",
        messageId: "m-legacy-null",
        outboxId: cLeg.outbox.id,
        attemptId: "att-leg-1",
        claim: { workerId: "w-leg", leaseToken: cLeg.outbox.lease_token },
        payloadHash: "ph-leg",
        providerName: "whatsapp",
        requireAccountBinding: true,
      });
      assert.equal(noAcct.authorized, false);
      if (!noAcct.authorized) assert.equal(noAcct.reason, "MISSING_PROVIDER_ACCOUNT_ID");

      const bindLegacy = await tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c-acct",
        messageId: "m-legacy-null",
        outboxId: cLeg.outbox.id,
        attemptId: "att-leg-2",
        claim: { workerId: "w-leg", leaseToken: cLeg.outbox.lease_token },
        payloadHash: "ph-leg",
        providerName: "whatsapp",
        providerAccountId: "wa_empty",
      });
      assert.equal(bindLegacy.authorized, false);
      if (!bindLegacy.authorized) assert.equal(bindLegacy.reason, "MESSAGE_MISSING_PROVIDER_ACCOUNT");
      // Legacy message remains null (never silently bound)
      assert.equal((await tx.getMessageById("t1", "m-legacy-null"))?.provider_account_id ?? null, null);
    });
  });

  it("handles account-aware insertInboxEventV2 outcomes and durable MessageIntegrityConflictRecord", async () => {
    const store = new InMemoryConversationStore({ now: () => new Date(BASE_MS) });

    await store.withTransaction(async (tx) => {
      await tx.createProviderAccountBinding({
        id: "b-v2-a1",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        webhookSecretsEncrypted: ["enc-s1"],
      });
      await tx.createProviderAccountBinding({
        id: "b-v2-a2",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a2",
        webhookSecretsEncrypted: ["enc-s2"],
      });
      await tx.createProviderAccountBinding({
        id: "b-v2-t2",
        tenantId: "t2",
        providerName: "whatsapp",
        providerAccountId: "wa_t2",
        webhookSecretsEncrypted: ["enc-t2"],
      });
      await tx.createConversation({
        id: "c-v2",
        tenant_id: "t1",
        ndr_id: "NDR-V2",
        awb: "AWB-V2",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });

      const base = {
        tenant_id: "t1",
        conversation_id: "c-v2",
        source: "customer_channel" as const,
        event_type: "customer_message" as const,
        canonical_event_id: "pm-v2-1",
        provider_name: "whatsapp",
        provider_account_id: "wa_a1",
        payload_hash: "hash-orig",
        event_payload_encrypted: "enc-orig",
        received_at: new Date(BASE_MS).toISOString(),
        provider_sequence: 1,
      };

      // 1) First insert -> inserted (persists provider_name & provider_account_id)
      const r1 = await tx.insertInboxEventV2({ ...base, id: "ib-v2-1" });
      assert.equal(r1.outcome, "inserted");
      if (r1.outcome === "inserted") {
        assert.equal(r1.record.provider_name, "whatsapp");
        assert.equal(r1.record.provider_account_id, "wa_a1");
      }
      const loaded = await tx.loadInboxEvent("t1", "ib-v2-1");
      assert.equal(loaded?.provider_name, "whatsapp");
      assert.equal(loaded?.provider_account_id, "wa_a1");

      // 2) Same key + same hash -> duplicate_idempotent
      const r2 = await tx.insertInboxEventV2({ ...base, id: "ib-v2-2" });
      assert.equal(r2.outcome, "duplicate_idempotent");
      assert.equal(r2.record.id, "ib-v2-1");

      // 3) Same canonical_event_id on different provider_account_id -> inserted separately
      const rOtherAcct = await tx.insertInboxEventV2({
        ...base,
        id: "ib-v2-acct2",
        provider_account_id: "wa_a2",
      });
      assert.equal(rOtherAcct.outcome, "inserted");

      // 4) Same key + different hash -> integrity_conflict (original preserved, conflict durable)
      const rConf = await tx.insertInboxEventV2({
        ...base,
        id: "ib-v2-conf",
        payload_hash: "hash-tampered",
        event_payload_encrypted: "enc-tampered",
      });
      assert.equal(rConf.outcome, "integrity_conflict");
      if (rConf.outcome === "integrity_conflict") {
        assert.equal(rConf.original.payload_hash, "hash-orig");
        assert.equal(rConf.conflict.conflicting_event_id, "ib-v2-conf");
        assert.equal(rConf.conflict.original_fingerprint, "hash-orig");
        assert.equal(rConf.conflict.conflicting_fingerprint, "hash-tampered");
        assert.equal(rConf.conflict.resolution_status, "unresolved");

        // Repeating same conflict is idempotent
        const rConf2 = await tx.insertInboxEventV2({
          ...base,
          id: "ib-v2-conf2",
          payload_hash: "hash-tampered",
          event_payload_encrypted: "enc-tampered",
        });
        assert.equal(rConf2.outcome, "integrity_conflict");
        assert.equal((await tx.listMessageIntegrityConflicts("t1", "whatsapp", "wa_a1")).length, 1);

        // Operator resolution requires identity & note, rejects double resolve
        await assert.rejects(
          () =>
            tx.resolveMessageIntegrityConflict({
              tenantId: "t1",
              conflictId: rConf.conflict.id,
              resolutionStatus: "resolved_keep_original",
              resolvedBy: "   ",
              resolutionNote: "note",
            }),
          PersistenceInvariantError
        );
        const resolved = await tx.resolveMessageIntegrityConflict({
          tenantId: "t1",
          conflictId: rConf.conflict.id,
          resolutionStatus: "resolved_keep_original",
          resolvedBy: "ops-1",
          resolutionNote: "Verified original payload matches provider audit log",
        });
        assert.equal(resolved.resolution_status, "resolved_keep_original");
        assert.equal(resolved.resolved_by, "ops-1");
        assert.ok(resolved.resolved_at);

        const audits = await tx.listMessageIntegrityConflictAuditEvents("t1", rConf.conflict.id);
        assert.equal(audits.length, 1);
        assert.equal(audits[0].operator_id, "ops-1");
        assert.equal(audits[0].resolution_status, "resolved_keep_original");
        assert.equal(audits[0].resolved_at, resolved.resolved_at);

        await assert.rejects(
          () =>
            tx.resolveMessageIntegrityConflict({
              tenantId: "t1",
              conflictId: rConf.conflict.id,
              resolutionStatus: "resolved_escalated",
              resolvedBy: "ops-2",
              resolutionNote: "second attempt",
            }),
          PersistenceInvariantError
        );
      }

      // 5) Invalid provider_account_id rejected
      await assert.rejects(
        () =>
          tx.insertInboxEventV2({
            ...base,
            id: "ib-v2-bad",
            provider_account_id: "BAD.ACCT",
          }),
        PersistenceInvariantError
      );

      // 6) Empty canonical_event_id rejected
      await assert.rejects(
        () =>
          tx.insertInboxEventV2({
            ...base,
            id: "ib-v2-empty-cid",
            canonical_event_id: "   ",
          }),
        PersistenceInvariantError
      );

      // 7) Unknown account rejected
      await assert.rejects(
        () =>
          tx.insertInboxEventV2({
            ...base,
            id: "ib-v2-unknown-acct",
            provider_account_id: "wa_nonexistent",
          }),
        PersistenceInvariantError
      );

      // 8) Cross-tenant account rejected
      await assert.rejects(
        () =>
          tx.insertInboxEventV2({
            ...base,
            id: "ib-v2-xtenant",
            provider_account_id: "wa_t2",
          }),
        PersistenceInvariantError
      );

      // 9) Provider-name mismatch rejected
      await assert.rejects(
        () =>
          tx.insertInboxEventV2({
            ...base,
            id: "ib-v2-provmismatch",
            provider_name: "sms",
          }),
        PersistenceInvariantError
      );

      // 10) Disabled account rejected (even for duplicate event)
      await tx.disableProviderAccountBinding({
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        disabledBy: "sec-admin",
      });
      await assert.rejects(
        () =>
          tx.insertInboxEventV2({
            ...base,
            id: "ib-v2-after-disable",
          }),
        PersistenceInvariantError
      );
    });
  });

  it("atomically ingests explicit STOP, ambiguous STOP, duplicate STOP, and preserves dispatched TMS ops", async () => {
    const store = new InMemoryConversationStore({ now: () => new Date(BASE_MS) });

    await store.withTransaction(async (tx) => {
      await tx.createProviderAccountBinding({
        id: "b-stop-1",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_stop",
        webhookSecretsEncrypted: ["enc-stop"],
      });
      await tx.createConversation({
        id: "c-stop-atom",
        tenant_id: "t1",
        ndr_id: "NDR-STOP-A",
        awb: "AWB-STOP-A",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 1,
        reminder_status: "reserved",
        ai_paused: false,
      });

      // Unsent outbound message (should be cancelled)
      await tx.appendMessage({
        id: "m-out-unsent",
        tenant_id: "t1",
        conversation_id: "c-stop-atom",
        direction: "outbound",
        provider_message_id: null,
        provider_name: "whatsapp",
        provider_account_id: "wa_stop",
        raw_text_encrypted: "enc-unsent",
      });
      await tx.enqueueOutboxEvent({
        id: "ob-out-unsent",
        tenant_id: "t1",
        conversation_id: "c-stop-atom",
        kind: "outbound_message",
        operation_id: null,
        message_id: "m-out-unsent",
        provider_idempotent: false,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: new Date(BASE_MS).toISOString(),
      });

      // Pending reminder linked to unsent outbound (should be cancelled)
      await tx.reserveReminderJob({
        id: "rem-stop-atom",
        tenant_id: "t1",
        conversation_id: "c-stop-atom",
        job_key: "jk-stop-atom",
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        run_at: new Date(BASE_MS).toISOString(),
      });
      await tx.linkReminderToOutbox({
        tenantId: "t1",
        reminderId: "rem-stop-atom",
        outboxEventId: "ob-out-unsent",
      });

      // Active confirmation (should be invalidated)
      await tx.createPendingConfirmation({
        id: "conf-stop-atom",
        tenant_id: "t1",
        conversation_id: "c-stop-atom",
        generation: 1,
        action: "reattempt",
        question_text: "Confirm reattempt tomorrow morning?",
        entities: { day_offset: 1, slot: "morning" },
        status: "active",
        expires_at: new Date(BASE_MS + 60_000).toISOString(),
      });

      // Explicit STOP missing opt-out payload/hash -> rejected without creating operation
      await assert.rejects(
        () =>
          tx.ingestInboundMessageWithControlAtomic({
            tenantId: "t1",
            conversationId: "c-stop-atom",
            providerName: "whatsapp",
            providerAccountId: "wa_stop",
            providerConversationId: "pconv-stop-1",
            inboxEventId: "ib-stop-no-payload",
            canonicalEventId: "pm-stop-no-payload",
            payloadHash: "ph-stop-no-payload",
            eventPayloadEncrypted: "enc-stop-ev",
            messageId: "m-in-stop-no-payload",
            providerMessageId: "pm-stop-no-payload",
            rawTextEncrypted: "enc-STOP",
            stopClassification: "explicit_stop",
          }),
        PersistenceInvariantError
      );

      const canonicalEmptyHash =
        "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a"; // sha256("{}")

      // Seed an already-dispatched TMS operation (must become unknown + suppressed + needs_review, never cancelled)
      await tx.createOperation({
        id: "op-dispatched-stop",
        tenant_id: "t1",
        conversation_id: "c-stop-atom",
        shipment_id: "AWB-STOP-A",
        action: "reattempt",
        idempotency_key: "k-dispatched-stop",
        request_payload_encrypted: "enc-op-disp",
        status: "pending",
        tms_verified: false,
        attempts: 0,
        last_error_code: null,
      });
      await tx.enqueueOutboxEvent({
        id: "ob-dispatched-stop",
        tenant_id: "t1",
        conversation_id: "c-stop-atom",
        kind: "tms_operation",
        operation_id: "op-dispatched-stop",
        message_id: null,
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: new Date(BASE_MS - 1_000).toISOString(),
      });
      let dispClaim = await tx.claimNextOutboxEvent({
        tenantId: "t1",
        workerId: "w-disp-stop",
        leaseDurationMs: 10_000,
      });
      if (dispClaim && dispClaim.id !== "ob-dispatched-stop") {
        dispClaim = await tx.claimNextOutboxEvent({
          tenantId: "t1",
          workerId: "w-disp-stop",
          leaseDurationMs: 10_000,
        });
      }
      assert.equal(dispClaim?.id, "ob-dispatched-stop");
      await tx.createOperationAttempt({
        attemptId: "att-disp-stop",
        startEventId: "ev-disp-start",
        tenantId: "t1",
        operationId: "op-dispatched-stop",
        outboxId: "ob-dispatched-stop",
        claim: { workerId: "w-disp-stop", leaseToken: dispClaim!.lease_token },
      });
      await tx.recordAttemptDispatchIntent({
        tenantId: "t1",
        attemptId: "att-disp-stop",
        outboxId: "ob-dispatched-stop",
        claim: { workerId: "w-disp-stop", leaseToken: dispClaim!.lease_token },
        eventId: "ev-disp-intent",
      });

      // Explicit STOP arbitrary hash -> rejected
      await assert.rejects(
        () =>
          tx.ingestInboundMessageWithControlAtomic({
            tenantId: "t1",
            conversationId: "c-stop-atom",
            providerName: "whatsapp",
            providerAccountId: "wa_stop",
            providerConversationId: "pconv-stop-1",
            inboxEventId: "ib-stop-bad-hash",
            canonicalEventId: "pm-stop-bad-hash",
            payloadHash: "ph-stop-bad-hash",
            eventPayloadEncrypted: "enc-stop-ev",
            messageId: "m-in-stop-bad-hash",
            providerMessageId: "pm-stop-bad-hash",
            rawTextEncrypted: "enc-STOP",
            stopClassification: "explicit_stop",
            optOutEmptyPayloadEncrypted: "enc-real-empty-optout",
            optOutEmptyPayloadHash: "not-the-sha256-of-empty-object",
          }),
        PersistenceInvariantError
      );

      // Seed an undispatched TMS operation (should be cancelled, outbox cancelled)
      await tx.createOperation({
        id: "op-undispatched-stop",
        tenant_id: "t1",
        conversation_id: "c-stop-atom",
        shipment_id: "AWB-STOP-A",
        action: "prepaid",
        idempotency_key: "k-undispatched-stop",
        request_payload_encrypted: "enc-op",
        status: "pending",
        tms_verified: false,
        attempts: 0,
        last_error_code: null,
      });
      await tx.enqueueOutboxEvent({
        id: "ob-undispatched-stop",
        tenant_id: "t1",
        conversation_id: "c-stop-atom",
        kind: "tms_operation",
        operation_id: "op-undispatched-stop",
        message_id: null,
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: new Date(BASE_MS).toISOString(),
      });

      // Explicit STOP
      const r1 = await tx.ingestInboundMessageWithControlAtomic({
        tenantId: "t1",
        conversationId: "c-stop-atom",
        providerName: "whatsapp",
        providerAccountId: "wa_stop",
        providerConversationId: "pconv-stop-1",
        inboxEventId: "ib-stop-1",
        canonicalEventId: "pm-stop-1",
        payloadHash: "ph-stop-1",
        eventPayloadEncrypted: "enc-stop-ev",
        messageId: "m-in-stop-1",
        providerMessageId: "pm-stop-1",
        rawTextEncrypted: "enc-STOP",
        stopClassification: "explicit_stop",
        optOutEmptyPayloadEncrypted: "enc-real-empty-optout",
        optOutEmptyPayloadHash: canonicalEmptyHash,
        timelineEventId: "tl-stop-1",
      });
      assert.equal(r1.outcome, "ingested");
      if (r1.outcome !== "ingested") return;
      assert.equal(r1.message.provider_conversation_id, "pconv-stop-1");
      assert.equal(r1.conversation.state, "OPTED_OUT");
      assert.equal(r1.conversation.ai_paused, true);
      assert.deepEqual(r1.cancelledReminderIds, ["rem-stop-atom"]);
      assert.deepEqual(r1.cancelledOutboundMessageIds, ["m-out-unsent"]);
      assert.equal(r1.invalidatedConfirmations, 1);
      assert.ok(r1.optOutOperationId);

      // Verify persisted undispatched TMS operation and outbox were cancelled by applyWithdrawalToOperation()
      const undispatchedOp = await tx.getOperation("t1", "op-undispatched-stop");
      const undispatchedOb = await tx.getOutboxById("t1", "ob-undispatched-stop");
      assert.equal(undispatchedOp?.status, "cancelled");
      assert.equal(undispatchedOb?.status, "cancelled");

      // Verify persisted dispatched TMS operation became unknown + suppressed + needs_review (NOT cancelled)
      const dispatchedOp = await tx.getOperation("t1", "op-dispatched-stop");
      const dispatchedOb = await tx.getOutboxById("t1", "ob-dispatched-stop");
      assert.equal(dispatchedOp?.status, "unknown");
      assert.equal(dispatchedOp?.suppressed_by_withdrawal, true);
      assert.equal(dispatchedOp?.disposition, "needs_review");
      assert.equal(dispatchedOp?.next_action_at, null);
      assert.equal(dispatchedOb?.status, "unknown");
      assert.equal(dispatchedOb?.lease_owner, null);
      assert.equal(dispatchedOb?.lease_expires_at, null);
      // Verify dispatched attempt remains untouched for read-only reconciliation
      const dispAttempt = await tx.getOperationAttempt("t1", "att-disp-stop");
      assert.equal(dispAttempt?.outcome, "started");
      assert.equal(dispAttempt?.completed_at, null);
      assert.ok(dispAttempt?.dispatch_intent_at);

      // Duplicate event with mismatched providerConversationId -> rejected
      await assert.rejects(
        () =>
          tx.ingestInboundMessageWithControlAtomic({
            tenantId: "t1",
            conversationId: "c-stop-atom",
            providerName: "whatsapp",
            providerAccountId: "wa_stop",
            providerConversationId: "pconv-DIFFERENT",
            inboxEventId: "ib-stop-bad-pconv",
            canonicalEventId: "pm-stop-1",
            payloadHash: "ph-stop-1",
            eventPayloadEncrypted: "enc-stop-ev",
            messageId: "m-in-stop-bad-pconv",
            providerMessageId: "pm-stop-1",
            rawTextEncrypted: "enc-STOP",
            stopClassification: "none",
          }),
        /mismatched provider conversation/i
      );

      // Duplicate event with mismatched providerMessageId -> rejected
      await assert.rejects(
        () =>
          tx.ingestInboundMessageWithControlAtomic({
            tenantId: "t1",
            conversationId: "c-stop-atom",
            providerName: "whatsapp",
            providerAccountId: "wa_stop",
            providerConversationId: "pconv-stop-1",
            inboxEventId: "ib-stop-bad-pmid",
            canonicalEventId: "pm-stop-1",
            payloadHash: "ph-stop-1",
            eventPayloadEncrypted: "enc-stop-ev",
            messageId: "m-in-stop-bad-pmid",
            providerMessageId: "pm-DIFFERENT",
            rawTextEncrypted: "enc-STOP",
            stopClassification: "none",
          }),
        /mismatched provider conversation/i
      );

      // Duplicate STOP redelivery -> duplicate_idempotent, no second opt_out operation
      const rDup = await tx.ingestInboundMessageWithControlAtomic({
        tenantId: "t1",
        conversationId: "c-stop-atom",
        providerName: "whatsapp",
        providerAccountId: "wa_stop",
        providerConversationId: "pconv-stop-1",
        inboxEventId: "ib-stop-dup",
        canonicalEventId: "pm-stop-1",
        payloadHash: "ph-stop-1",
        eventPayloadEncrypted: "enc-stop-ev",
        messageId: "m-in-stop-dup",
        providerMessageId: "pm-stop-1",
        rawTextEncrypted: "enc-STOP",
        stopClassification: "explicit_stop",
        optOutEmptyPayloadEncrypted: "enc-real-empty-optout",
        optOutEmptyPayloadHash: canonicalEmptyHash,
      });
      assert.equal(rDup.outcome, "duplicate_idempotent");
      const ops = await tx.listOperationsForConversation("t1", "c-stop-atom");
      assert.equal(ops.filter((o) => o.action === "opt_out").length, 1);

      // Duplicate canonicalEventId mapped to a different conversation -> rejected
      await tx.createConversation({
        id: "c-amb-stop",
        tenant_id: "t1",
        ndr_id: "NDR-AMB",
        awb: "AWB-AMB",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await assert.rejects(
        () =>
          tx.ingestInboundMessageWithControlAtomic({
            tenantId: "t1",
            conversationId: "c-amb-stop",
            providerName: "whatsapp",
            providerAccountId: "wa_stop",
            providerConversationId: "pconv-amb-1",
            inboxEventId: "ib-stop-xconv",
            canonicalEventId: "pm-stop-1",
            payloadHash: "ph-stop-1",
            eventPayloadEncrypted: "enc-stop-ev",
            messageId: "m-in-stop-xconv",
            providerMessageId: "pm-stop-xconv",
            rawTextEncrypted: "enc-STOP",
            stopClassification: "none",
          }),
        /different conversation/i
      );

      // Same providerMessageId under a different canonicalEventId -> rejected
      await assert.rejects(
        () =>
          tx.ingestInboundMessageWithControlAtomic({
            tenantId: "t1",
            conversationId: "c-amb-stop",
            providerName: "whatsapp",
            providerAccountId: "wa_stop",
            providerConversationId: "pconv-amb-1",
            inboxEventId: "ib-dup-pmid",
            canonicalEventId: "pm-different-event-id",
            payloadHash: "ph-dup-pmid",
            eventPayloadEncrypted: "enc-dup-pmid",
            messageId: "m-in-dup-pmid",
            providerMessageId: "pm-stop-1",
            rawTextEncrypted: "enc-dup",
            stopClassification: "none",
          }),
        PersistenceInvariantError
      );

      // Ambiguous STOP on a separate conversation -> HUMAN_TAKEOVER, zero opt_out ops
      const rAmb = await tx.ingestInboundMessageWithControlAtomic({
        tenantId: "t1",
        conversationId: "c-amb-stop",
        providerName: "whatsapp",
        providerAccountId: "wa_stop",
        providerConversationId: "pconv-amb-1",
        inboxEventId: "ib-amb-1",
        canonicalEventId: "pm-amb-1",
        payloadHash: "ph-amb-1",
        eventPayloadEncrypted: "enc-amb-ev",
        messageId: "m-in-amb-1",
        providerMessageId: "pm-amb-1",
        rawTextEncrypted: "enc-stop-maybe",
        stopClassification: "ambiguous_stop",
      });
      assert.equal(rAmb.outcome, "ingested");
      if (rAmb.outcome === "ingested") {
        assert.equal(rAmb.conversation.state, "HUMAN_TAKEOVER");
        assert.equal(rAmb.conversation.ai_paused, true);
        assert.equal(rAmb.optOutOperationId, null);
      }
      assert.equal((await tx.listOperationsForConversation("t1", "c-amb-stop")).length, 0);
    });
  });

  it("invalidates undispatched authorization, cancels incomplete attempt, and records audit event on STOP", async () => {
    const store = new InMemoryConversationStore({ now: () => new Date(BASE_MS) });
    const canonicalEmptyHash =
      "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a";

    await store.withTransaction(async (tx) => {
      await tx.createProviderAccountBinding({
        id: "b-undisp-1",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_undisp",
        webhookSecretsEncrypted: ["enc-u"],
      });
      await tx.createConversation({
        id: "c-undisp",
        tenant_id: "t1",
        ndr_id: "NDR-UNDISP",
        awb: "AWB-UNDISP",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      const auth = await tx.createAuthorizationSnapshot({
        id: "auth-undisp-1",
        tenant_id: "t1",
        conversation_id: "c-undisp",
        ndr_id: "NDR-UNDISP",
        shipment_id: "AWB-UNDISP",
        action: "prepaid",
        status: "consumed",
        confirmation_id: null,
        confirmation_generation: null,
        refusal_evidence_id: null,
        serviceability_check_id: null,
        source_event_id: "ev-src-1",
        initiated_by: "customer",
        canonical_schema_version: "tms-payload-v1",
        normalized_payload_hash: "ph-undisp",
        conversation_version: 1,
        expires_at: new Date(BASE_MS + 60_000).toISOString(),
      });
      await tx.createOperation({
        id: "op-undisp-1",
        tenant_id: "t1",
        conversation_id: "c-undisp",
        shipment_id: "AWB-UNDISP",
        action: "prepaid",
        authorization_id: auth.id,
        idempotency_key: "k-undisp-1",
        request_payload_encrypted: "enc-op-undisp",
        status: "pending",
        tms_verified: false,
        attempts: 0,
        last_error_code: null,
      });
      await tx.enqueueOutboxEvent({
        id: "ob-undisp-1",
        tenant_id: "t1",
        conversation_id: "c-undisp",
        kind: "tms_operation",
        operation_id: "op-undisp-1",
        message_id: null,
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: new Date(BASE_MS).toISOString(),
      });
      const claim = await tx.claimNextOutboxEvent({
        tenantId: "t1",
        workerId: "w-undisp",
        leaseDurationMs: 10_000,
      });
      assert.equal(claim?.id, "ob-undisp-1");
      await tx.createOperationAttempt({
        attemptId: "att-undisp-1",
        startEventId: "ev-undisp-start",
        tenantId: "t1",
        operationId: "op-undisp-1",
        outboxId: "ob-undisp-1",
        claim: { workerId: "w-undisp", leaseToken: claim!.lease_token },
      });

      const res = await tx.ingestInboundMessageWithControlAtomic({
        tenantId: "t1",
        conversationId: "c-undisp",
        providerName: "whatsapp",
        providerAccountId: "wa_undisp",
        providerConversationId: "pconv-undisp-1",
        inboxEventId: "ib-undisp-stop",
        canonicalEventId: "pm-undisp-stop",
        payloadHash: "ph-undisp-stop",
        eventPayloadEncrypted: "enc-undisp-stop",
        messageId: "m-undisp-stop",
        providerMessageId: "pm-undisp-stop",
        rawTextEncrypted: "enc-STOP",
        stopClassification: "explicit_stop",
        optOutEmptyPayloadEncrypted: "enc-empty-optout",
        optOutEmptyPayloadHash: canonicalEmptyHash,
      });
      assert.equal(res.outcome, "ingested");

      const updatedAuth = await tx.getAuthorizationSnapshot("t1", "auth-undisp-1");
      const updatedOp = await tx.getOperation("t1", "op-undisp-1");
      const updatedOb = await tx.getOutboxById("t1", "ob-undisp-1");
      const updatedAtt = await tx.getOperationAttempt("t1", "att-undisp-1");
      const events = await tx.listOperationAttemptEvents("t1", "op-undisp-1");

      assert.equal(updatedAuth?.status, "invalidated_before_dispatch");
      assert.equal(updatedOp?.status, "cancelled");
      assert.equal(updatedOb?.status, "cancelled");
      assert.equal(updatedAtt?.outcome, "cancelled_before_dispatch");
      assert.ok(updatedAtt?.completed_at);
      assert.ok(updatedAtt?.error_code);
      assert.ok(events.some((e) => e.event_type === "ATTEMPT_CANCELLED_BEFORE_DISPATCH"));
    });
  });

  it("enforces account-aware receipt isolation, explicit precedence, and atomic conflict persistence", async () => {
    const store = new InMemoryConversationStore({ now: () => new Date(BASE_MS) });

    await store.withTransaction(async (tx) => {
      await tx.createProviderAccountBinding({
        id: "b-rcpt-a1",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        webhookSecretsEncrypted: ["enc-a1"],
      });
      await tx.createConversation({
        id: "c-rcpt",
        tenant_id: "t1",
        ndr_id: "NDR-RCPT",
        awb: "AWB-RCPT",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.appendMessage({
        id: "m-rcpt-a1",
        tenant_id: "t1",
        conversation_id: "c-rcpt",
        direction: "outbound",
        provider_message_id: "pm-shared-1",
        provider_name: "whatsapp",
        provider_account_id: "wa_a1",
        delivery_status: "accepted",
        raw_text_encrypted: "enc-a1-msg",
      });

      // 1) Receipt from wa_a2 with SAME provider_message_id must NOT correlate with wa_a1 message
      const wrongAcct = await tx.recordDeliveryReceipt({
        id: "r-wrong-acct",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a2",
        providerReceiptId: "pr-wrong-acct",
        providerMessageId: "pm-shared-1",
        status: "delivered",
        payloadFingerprint: "fp-wa-a2",
      });
      assert.equal(wrongAcct.result, "inserted_unmatched");
      assert.equal((await tx.getMessageById("t1", "m-rcpt-a1"))?.delivery_status, "accepted");

      // 2) accepted -> failed with contradictory_or_ambiguous preserves accepted & records conflict
      const ambFail = await tx.recordDeliveryReceipt({
        id: "r-amb-fail",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        providerReceiptId: "pr-amb-fail",
        providerMessageId: "pm-shared-1",
        status: "failed",
        failedSemantics: "contradictory_or_ambiguous",
        payloadFingerprint: "fp-amb-fail",
      });
      assert.equal(ambFail.result, "conflict");
      assert.equal((await tx.getMessageById("t1", "m-rcpt-a1"))?.delivery_status, "accepted");

      // 3) accepted -> delivered -> read (monotonic forward)
      const deliv = await tx.recordDeliveryReceipt({
        id: "r-deliv",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        providerReceiptId: "pr-deliv",
        providerMessageId: "pm-shared-1",
        status: "delivered",
        payloadFingerprint: "fp-deliv",
      });
      assert.equal(deliv.result, "inserted_matched");
      assert.equal((await tx.getMessageById("t1", "m-rcpt-a1"))?.delivery_status, "delivered");

      // 4) delivered -> failed preserves delivered & records conflict atomically
      const failAfterDeliv = await tx.recordDeliveryReceipt({
        id: "r-fail-after-deliv",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        providerReceiptId: "pr-fail-after-deliv",
        providerMessageId: "pm-shared-1",
        status: "failed",
        failedSemantics: "definitive_delivery_failure",
        payloadFingerprint: "fp-fail-after-deliv",
      });
      assert.equal(failAfterDeliv.result, "conflict");
      assert.equal((await tx.getMessageById("t1", "m-rcpt-a1"))?.delivery_status, "delivered");

      // 5) accepted -> failed with definitive_delivery_failure advances to failed, then later delivered conflicts
      await tx.appendMessage({
        id: "m-rcpt-fail",
        tenant_id: "t1",
        conversation_id: "c-rcpt",
        direction: "outbound",
        provider_message_id: "pm-fail-1",
        provider_name: "whatsapp",
        provider_account_id: "wa_a1",
        delivery_status: "accepted",
        raw_text_encrypted: "enc-fail-msg",
      });
      const defFail = await tx.recordDeliveryReceipt({
        id: "r-def-fail",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        providerReceiptId: "pr-def-fail",
        providerMessageId: "pm-fail-1",
        status: "failed",
        failedSemantics: "definitive_delivery_failure",
        payloadFingerprint: "fp-def-fail",
      });
      assert.equal(defFail.result, "inserted_matched");
      assert.equal((await tx.getMessageById("t1", "m-rcpt-fail"))?.delivery_status, "failed");
      assert.equal(defFail.receipt.failed_semantics, "definitive_delivery_failure");

      const lateDelivAfterFail = await tx.recordDeliveryReceipt({
        id: "r-deliv-after-fail",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        providerReceiptId: "pr-deliv-after-fail",
        providerMessageId: "pm-fail-1",
        status: "delivered",
        payloadFingerprint: "fp-deliv-after-fail",
      });
      assert.equal(lateDelivAfterFail.result, "conflict");
      assert.equal((await tx.getMessageById("t1", "m-rcpt-fail"))?.delivery_status, "failed");

      // 6) read -> failed is contradictory: preserve read and persist a conflict.
      await tx.appendMessage({
        id: "m-rcpt-read",
        tenant_id: "t1",
        conversation_id: "c-rcpt",
        direction: "outbound",
        provider_message_id: "pm-read-1",
        provider_name: "whatsapp",
        provider_account_id: "wa_a1",
        delivery_status: "read",
        raw_text_encrypted: "enc-read-msg",
      });
      const failAfterRead = await tx.recordDeliveryReceipt({
        id: "r-fail-after-read",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        providerReceiptId: "pr-fail-after-read",
        providerMessageId: "pm-read-1",
        status: "failed",
        failedSemantics: "definitive_delivery_failure",
        payloadFingerprint: "fp-fail-after-read",
      });
      assert.equal(failAfterRead.result, "conflict");
      assert.equal((await tx.getMessageById("t1", "m-rcpt-read"))?.delivery_status, "read");

      // 7) failed -> accepted/delivered/read all preserve failed and persist conflicts.
      await tx.appendMessage({
        id: "m-rcpt-failed-terminal",
        tenant_id: "t1",
        conversation_id: "c-rcpt",
        direction: "outbound",
        provider_message_id: "pm-failed-terminal",
        provider_name: "whatsapp",
        provider_account_id: "wa_a1",
        delivery_status: "failed",
        raw_text_encrypted: "enc-failed-terminal",
      });
      for (const [suffix, receiptStatus] of [
        ["accepted", "accepted"],
        ["delivered", "delivered"],
        ["read", "read"],
      ] as const) {
        const failedTerminal = await tx.recordDeliveryReceipt({
          id: `r-failed-terminal-${suffix}`,
          tenantId: "t1",
          providerName: "whatsapp",
          providerAccountId: "wa_a1",
          providerReceiptId: `pr-failed-terminal-${suffix}`,
          providerMessageId: "pm-failed-terminal",
          status: receiptStatus,
          payloadFingerprint: `fp-failed-terminal-${suffix}`,
        });
        assert.equal(failedTerminal.result, "conflict");
        assert.equal(
          (await tx.getMessageById("t1", "m-rcpt-failed-terminal"))?.delivery_status,
          "failed"
        );
      }

      // 8) Omitted failedSemantics defaults to ambiguous and is persisted for later correlation.
      await tx.appendMessage({
        id: "m-rcpt-amb-omitted",
        tenant_id: "t1",
        conversation_id: "c-rcpt",
        direction: "outbound",
        provider_message_id: "pm-amb-omitted",
        provider_name: "whatsapp",
        provider_account_id: "wa_a1",
        delivery_status: "accepted",
        raw_text_encrypted: "enc-amb-omitted",
      });
      const omittedSemantics = await tx.recordDeliveryReceipt({
        id: "r-amb-omitted",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        providerReceiptId: "pr-amb-omitted",
        providerMessageId: "pm-amb-omitted",
        status: "failed",
        payloadFingerprint: "fp-amb-omitted",
      });
      assert.equal(omittedSemantics.result, "conflict");
      assert.equal(omittedSemantics.receipt.failed_semantics, "contradictory_or_ambiguous");
      assert.equal(
        (await tx.getMessageById("t1", "m-rcpt-amb-omitted"))?.delivery_status,
        "accepted"
      );

      assert.equal((await tx.listDeliveryReceiptConflicts("t1", "whatsapp")).length, 8);
    });
  });

  it("applies persisted receipt semantics during late correlation and rejects explicit-null account mismatch", async () => {
    let clockMs = BASE_MS;
    const store = new InMemoryConversationStore({ now: () => new Date(clockMs) });

    await store.withTransaction(async (tx) => {
      await tx.createProviderAccountBinding({
        id: "b-late-wa-a1",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        webhookSecretsEncrypted: ["enc-a1"],
      });
      await tx.createConversation({
        id: "c-late-receipt",
        tenant_id: "t1",
        ndr_id: "NDR-LATE-RECEIPT",
        awb: "AWB-LATE-RECEIPT",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.appendMessage({
        id: "m-late-receipt",
        tenant_id: "t1",
        conversation_id: "c-late-receipt",
        direction: "outbound",
        provider_message_id: null,
        provider_name: "whatsapp",
        provider_account_id: "wa_a1",
        delivery_status: "pending",
        raw_text_encrypted: "enc-late-receipt",
      });
      await tx.enqueueOutboxEvent({
        id: "ob-late-receipt",
        tenant_id: "t1",
        conversation_id: "c-late-receipt",
        kind: "outbound_message",
        operation_id: null,
        message_id: "m-late-receipt",
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: new Date(BASE_MS).toISOString(),
      });
    });

    // Worker A dispatches, then its lease expires. Worker B reclaims the outbox.
    const claimA = await store.withTransaction((tx) =>
      tx.claimOutboundMessageLeaseOnly({ tenantId: "t1", workerId: "late-A", leaseDurationMs: 5_000 })
    );
    assert.equal(claimA.status, "claimed");
    if (claimA.status !== "claimed") return;
    const auth = await store.withTransaction((tx) =>
      tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c-late-receipt",
        messageId: "m-late-receipt",
        outboxId: "ob-late-receipt",
        attemptId: "att-late-receipt",
        claim: { workerId: "late-A", leaseToken: claimA.outbox.lease_token },
        payloadHash: "late-receipt-payload",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        requireAccountBinding: true,
      })
    );
    assert.equal(auth.authorized, true);

    const earlyFailed = await store.withTransaction((tx) =>
      tx.recordDeliveryReceipt({
        id: "r-late-ambiguous-failed",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        providerReceiptId: "pr-late-ambiguous-failed",
        providerMessageId: "provider-late-receipt",
        status: "failed",
        payloadFingerprint: "late-failed-fingerprint",
      })
    );
    assert.equal(earlyFailed.result, "inserted_unmatched");
    assert.equal(earlyFailed.receipt.failed_semantics, "contradictory_or_ambiguous");
    const earlyDelivered = await store.withTransaction((tx) =>
      tx.recordDeliveryReceipt({
        id: "r-late-delivered",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        providerReceiptId: "pr-late-delivered",
        providerMessageId: "provider-late-receipt",
        status: "delivered",
        payloadFingerprint: "late-delivered-fingerprint",
      })
    );
    assert.equal(earlyDelivered.result, "inserted_unmatched");
    const earlyFailedAfterDelivery = await store.withTransaction((tx) =>
      tx.recordDeliveryReceipt({
        id: "r-late-failed-after-delivery",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        providerReceiptId: "pr-late-failed-after-delivery",
        providerMessageId: "provider-late-receipt",
        status: "failed",
        failedSemantics: "definitive_delivery_failure",
        payloadFingerprint: "late-failed-after-delivery-fingerprint",
      })
    );
    assert.equal(earlyFailedAfterDelivery.result, "inserted_unmatched");

    // Expire Worker A's lease and let Worker B reclaim it.
    clockMs += 10_000;
    const claimB = await store.withTransaction((tx) =>
      tx.claimOutboundMessageLeaseOnly({ tenantId: "t1", workerId: "late-B", leaseDurationMs: 5_000 })
    );
    assert.equal(claimB.status, "claimed");
    if (claimB.status !== "claimed") return;

    const staleAccepted = await store.withTransaction((tx) =>
      tx.recordOutboundAttemptResult({
        tenantId: "t1",
        attemptId: "att-late-receipt",
        messageId: "m-late-receipt",
        outboxId: "ob-late-receipt",
        claim: { workerId: "late-A", leaseToken: claimA.outbox.lease_token },
        resultCategory: "accepted",
        providerName: "whatsapp",
        providerMessageId: "provider-late-receipt",
        responseReceivedAt: new Date(clockMs).toISOString(),
      })
    );
    assert.equal(staleAccepted.applied, false);

    const beforeMessage = await store.withTransaction((tx) => tx.getMessageById("t1", "m-late-receipt"));
    const beforeAttempt = await store.withTransaction((tx) => tx.listOutboundAttempts("t1", "m-late-receipt"));
    const beforeUnmatched = await store.withTransaction((tx) => tx.listUnmatchedDeliveryReceipts("t1", "whatsapp"));
    await assert.rejects(
      () =>
        store.withTransaction((tx) =>
          tx.correlateAcceptedOutboundAttempt({
            tenantId: "t1",
            attemptId: "att-late-receipt",
            messageId: "m-late-receipt",
            outboxId: "ob-late-receipt",
            providerName: "whatsapp",
            providerAccountId: null,
          })
        ),
      /Provider account identity mismatch/
    );
    const afterMismatchMessage = await store.withTransaction((tx) => tx.getMessageById("t1", "m-late-receipt"));
    const afterMismatchAttempt = await store.withTransaction((tx) => tx.listOutboundAttempts("t1", "m-late-receipt"));
    const afterMismatchUnmatched = await store.withTransaction((tx) => tx.listUnmatchedDeliveryReceipts("t1", "whatsapp"));
    assert.deepEqual(afterMismatchMessage, beforeMessage);
    assert.deepEqual(afterMismatchAttempt, beforeAttempt);
    assert.deepEqual(afterMismatchUnmatched, beforeUnmatched);

    // Omitted providerAccountId inherits the persisted attempt account; it does not mean null.
    const correlated = await store.withTransaction((tx) =>
      tx.correlateAcceptedOutboundAttempt({
        tenantId: "t1",
        attemptId: "att-late-receipt",
        messageId: "m-late-receipt",
        outboxId: "ob-late-receipt",
        providerName: "whatsapp",
      })
    );
    assert.equal(correlated.correlated, true);
    assert.deepEqual(correlated.correlatedReceiptIds, [
      "r-late-ambiguous-failed",
      "r-late-delivered",
      "r-late-failed-after-delivery",
    ]);
    assert.equal(correlated.message.delivery_status, "delivered");
    const receiptAfter = (await store.withTransaction((tx) => tx.listUnmatchedDeliveryReceipts("t1", "whatsapp")));
    assert.equal(receiptAfter.length, 0);
    const conflicts = await store.withTransaction((tx) => tx.listDeliveryReceiptConflicts("t1", "whatsapp"));
    assert.equal(conflicts.length, 2);
    assert.deepEqual(
      conflicts.map((c) => c.provider_receipt_id).sort(),
      ["pr-late-ambiguous-failed", "pr-late-failed-after-delivery"].sort()
    );

    // A separate late-correlation case proves definitive failed semantics survive persistence:
    // failed advances accepted -> failed, and a subsequent read receipt conflicts without recovery.
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-late-definitive",
        tenant_id: "t1",
        ndr_id: "NDR-LATE-DEFINITIVE",
        awb: "AWB-LATE-DEFINITIVE",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.appendMessage({
        id: "m-late-definitive",
        tenant_id: "t1",
        conversation_id: "c-late-definitive",
        direction: "outbound",
        provider_message_id: null,
        provider_name: "whatsapp",
        provider_account_id: "wa_a1",
        delivery_status: "pending",
        raw_text_encrypted: "enc-late-definitive",
      });
      await tx.enqueueOutboxEvent({
        id: "ob-late-definitive",
        tenant_id: "t1",
        conversation_id: "c-late-definitive",
        kind: "outbound_message",
        operation_id: null,
        message_id: "m-late-definitive",
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: new Date(clockMs).toISOString(),
      });
    });
    const claimC = await store.withTransaction((tx) =>
      tx.claimOutboundMessageLeaseOnly({ tenantId: "t1", workerId: "late-C", leaseDurationMs: 5_000 })
    );
    assert.equal(claimC.status, "claimed");
    if (claimC.status !== "claimed") return;
    const authDefinitive = await store.withTransaction((tx) =>
      tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c-late-definitive",
        messageId: "m-late-definitive",
        outboxId: "ob-late-definitive",
        attemptId: "att-late-definitive",
        claim: { workerId: "late-C", leaseToken: claimC.outbox.lease_token },
        payloadHash: "late-definitive-payload",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        requireAccountBinding: true,
      })
    );
    assert.equal(authDefinitive.authorized, true);
    const earlyDefinitiveFailed = await store.withTransaction((tx) =>
      tx.recordDeliveryReceipt({
        id: "r-late-definitive-failed",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        providerReceiptId: "pr-late-definitive-failed",
        providerMessageId: "provider-late-definitive",
        status: "failed",
        failedSemantics: "definitive_delivery_failure",
        payloadFingerprint: "late-definitive-failed-fingerprint",
      })
    );
    const earlyReadAfterFailure = await store.withTransaction((tx) =>
      tx.recordDeliveryReceipt({
        id: "r-late-read-after-failure",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        providerReceiptId: "pr-late-read-after-failure",
        providerMessageId: "provider-late-definitive",
        status: "read",
        payloadFingerprint: "late-read-after-failure-fingerprint",
      })
    );
    assert.equal(earlyDefinitiveFailed.result, "inserted_unmatched");
    assert.equal(earlyDefinitiveFailed.receipt.failed_semantics, "definitive_delivery_failure");
    assert.equal(earlyReadAfterFailure.result, "inserted_unmatched");

    clockMs += 10_000;
    const claimD = await store.withTransaction((tx) =>
      tx.claimOutboundMessageLeaseOnly({ tenantId: "t1", workerId: "late-D", leaseDurationMs: 5_000 })
    );
    assert.equal(claimD.status, "claimed");
    if (claimD.status !== "claimed") return;
    const staleDefinitiveAccepted = await store.withTransaction((tx) =>
      tx.recordOutboundAttemptResult({
        tenantId: "t1",
        attemptId: "att-late-definitive",
        messageId: "m-late-definitive",
        outboxId: "ob-late-definitive",
        claim: { workerId: "late-C", leaseToken: claimC.outbox.lease_token },
        resultCategory: "accepted",
        providerName: "whatsapp",
        providerMessageId: "provider-late-definitive",
        responseReceivedAt: new Date(clockMs).toISOString(),
      })
    );
    assert.equal(staleDefinitiveAccepted.applied, false);
    const definitiveCorrelation = await store.withTransaction((tx) =>
      tx.correlateAcceptedOutboundAttempt({
        tenantId: "t1",
        attemptId: "att-late-definitive",
        messageId: "m-late-definitive",
        outboxId: "ob-late-definitive",
        providerName: "whatsapp",
      })
    );
    assert.equal(definitiveCorrelation.message.delivery_status, "failed");
    assert.deepEqual(definitiveCorrelation.correlatedReceiptIds, [
      "r-late-definitive-failed",
      "r-late-read-after-failure",
    ]);
    const lateDefinitiveConflicts = await store.withTransaction((tx) =>
      tx.listDeliveryReceiptConflicts("t1", "whatsapp")
    );
    assert.ok(lateDefinitiveConflicts.some((c) => c.provider_receipt_id === "pr-late-read-after-failure"));
  });

  it("keeps account identity isolated when ordinary provider acceptance correlates early receipts", async () => {
    const store = new InMemoryConversationStore({ now: () => new Date(BASE_MS) });
    await store.withTransaction(async (tx) => {
      await tx.createProviderAccountBinding({
        id: "b-result-a1",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        webhookSecretsEncrypted: ["enc-a1"],
      });
      await tx.createProviderAccountBinding({
        id: "b-result-a2",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a2",
        webhookSecretsEncrypted: ["enc-a2"],
      });
      await tx.createConversation({
        id: "c-result-account",
        tenant_id: "t1",
        ndr_id: "NDR-RESULT-ACCOUNT",
        awb: "AWB-RESULT-ACCOUNT",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.appendMessage({
        id: "m-result-account",
        tenant_id: "t1",
        conversation_id: "c-result-account",
        direction: "outbound",
        provider_message_id: null,
        provider_name: "whatsapp",
        provider_account_id: "wa_a1",
        delivery_status: "pending",
        raw_text_encrypted: "enc-result-account",
      });
      await tx.enqueueOutboxEvent({
        id: "ob-result-account",
        tenant_id: "t1",
        conversation_id: "c-result-account",
        kind: "outbound_message",
        operation_id: null,
        message_id: "m-result-account",
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: new Date(BASE_MS).toISOString(),
      });

      const foreignReceipt = await tx.recordDeliveryReceipt({
        id: "r-result-wa-a2",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a2",
        providerReceiptId: "pr-result-wa-a2",
        providerMessageId: "provider-shared-across-accounts",
        status: "read",
        payloadFingerprint: "fp-result-wa-a2",
      });
      const earlyFailedReceipt = await tx.recordDeliveryReceipt({
        id: "r-result-wa-a1-failed",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        providerReceiptId: "pr-result-wa-a1-failed",
        providerMessageId: "provider-shared-across-accounts",
        status: "failed",
        payloadFingerprint: "fp-result-wa-a1-failed",
      });
      const matchingReceipt = await tx.recordDeliveryReceipt({
        id: "r-result-wa-a1",
        tenantId: "t1",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        providerReceiptId: "pr-result-wa-a1",
        providerMessageId: "provider-shared-across-accounts",
        status: "delivered",
        payloadFingerprint: "fp-result-wa-a1",
      });
      assert.equal(foreignReceipt.result, "inserted_unmatched");
      assert.equal(earlyFailedReceipt.result, "inserted_unmatched");
      assert.equal(earlyFailedReceipt.receipt.failed_semantics, "contradictory_or_ambiguous");
      assert.equal(matchingReceipt.result, "inserted_unmatched");
    });

    const claim = await store.withTransaction((tx) =>
      tx.claimOutboundMessageLeaseOnly({ tenantId: "t1", workerId: "result-worker", leaseDurationMs: 10_000 })
    );
    assert.equal(claim.status, "claimed");
    if (claim.status !== "claimed") return;
    const authorized = await store.withTransaction((tx) =>
      tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c-result-account",
        messageId: "m-result-account",
        outboxId: "ob-result-account",
        attemptId: "att-result-account",
        claim: { workerId: "result-worker", leaseToken: claim.outbox.lease_token },
        payloadHash: "result-account-payload",
        providerName: "whatsapp",
        providerAccountId: "wa_a1",
        requireAccountBinding: true,
      })
    );
    assert.equal(authorized.authorized, true);
    const accepted = await store.withTransaction((tx) =>
      tx.recordOutboundAttemptResult({
        tenantId: "t1",
        attemptId: "att-result-account",
        messageId: "m-result-account",
        outboxId: "ob-result-account",
        claim: { workerId: "result-worker", leaseToken: claim.outbox.lease_token },
        resultCategory: "accepted",
        providerName: "whatsapp",
        providerMessageId: "provider-shared-across-accounts",
        responseReceivedAt: new Date(BASE_MS + 100).toISOString(),
      })
    );
    assert.equal(accepted.applied, true);
    assert.deepEqual(accepted.correlatedReceiptIds, ["r-result-wa-a1-failed", "r-result-wa-a1"]);
    assert.equal((await store.withTransaction((tx) => tx.getMessageById("t1", "m-result-account")))?.delivery_status, "delivered");
    const unmatched = await store.withTransaction((tx) => tx.listUnmatchedDeliveryReceipts("t1", "whatsapp"));
    assert.equal(unmatched.length, 1);
    assert.equal(unmatched[0].id, "r-result-wa-a2");
    assert.equal(unmatched[0].provider_account_id, "wa_a2");
    const conflicts = await store.withTransaction((tx) => tx.listDeliveryReceiptConflicts("t1", "whatsapp"));
    assert.equal(conflicts.length, 1);
    assert.equal(conflicts[0].provider_receipt_id, "pr-result-wa-a1-failed");
    assert.equal(conflicts[0].provider_account_id, "wa_a1");
  });
});
