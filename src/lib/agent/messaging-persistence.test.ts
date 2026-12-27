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
});
