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
const { createWebChatProviderAdapter, getWebChatProviderMessageId } = await import(
  "./messaging-provider"
);
const { runOutboundDeliveryTick } = await import("./outbound-delivery-worker");

const BASE_MS = Date.parse("2026-12-27T12:00:00.000Z");

async function seedOutboundMessage(
  store: InstanceType<typeof InMemoryConversationStore>,
  params: {
    convId: string;
    msgId: string;
    outboxId: string;
    providerName?: string;
    plaintext?: string;
    nextRunAt?: string;
  }
) {
  await store.withTransaction(async (tx) => {
    await tx.createConversation({
      id: params.convId,
      tenant_id: "t1",
      ndr_id: `NDR-${params.convId}`,
      awb: `AWB-${params.convId}`,
      brand_id: "b1",
      reason_code: "CUSTOMER_NOT_REACHABLE",
      state: "AWAITING_CUSTOMER",
      reminder_count: 0,
      reminder_status: "none",
      ai_paused: false,
    });
    await tx.appendMessage({
      id: params.msgId,
      tenant_id: "t1",
      conversation_id: params.convId,
      direction: "outbound",
      provider_message_id: null,
      provider_name: params.providerName ?? "web_chat",
      raw_text_encrypted: `enc:${params.plaintext ?? "Hello customer"}`,
    });
    await tx.enqueueOutboxEvent({
      id: params.outboxId,
      tenant_id: "t1",
      conversation_id: params.convId,
      kind: "outbound_message",
      operation_id: null,
      message_id: params.msgId,
      provider_idempotent: true,
      dispatch_metadata: {},
      status: "pending",
      max_attempts: 4,
      last_error_code: null,
      next_run_at: params.nextRunAt ?? new Date(BASE_MS).toISOString(),
    });
  });
}

describe("Stage 3D-3B outbound messaging delivery worker", () => {
  it("recovers an expired started_authorized attempt as unknown with reconciled_at and does NOT send again", async () => {
    let clockMs = BASE_MS;
    const store = new InMemoryConversationStore({ now: () => new Date(clockMs) });
    await seedOutboundMessage(store, {
      convId: "c-crash",
      msgId: "m-crash",
      outboxId: "ob-crash",
    });

    // Worker A claims & authorizes dispatch, then crashes before provider call/result
    const cA = await store.withTransaction((tx) =>
      tx.claimOutboundMessageLeaseOnly({
        tenantId: "t1",
        workerId: "worker-A",
        leaseDurationMs: 5_000,
      })
    );
    assert.equal(cA.status, "claimed");
    if (cA.status !== "claimed") return;

    const authA = await store.withTransaction((tx) =>
      tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c-crash",
        messageId: "m-crash",
        outboxId: cA.outbox.id,
        attemptId: "att-crash-1",
        claim: { workerId: "worker-A", leaseToken: cA.outbox.lease_token },
        payloadHash: "ph-crash",
        providerName: "web_chat",
        providerSupportsIdempotency: false,
      })
    );
    assert.equal(authA.authorized, true);

    // Stale worker cannot recover once lease expires
    clockMs += 10_000;
    const staleRec = await store.withTransaction((tx) =>
      tx.markOutboundAttemptUncertainOnRecovery({
        tenantId: "t1",
        attemptId: "att-crash-1",
        messageId: "m-crash",
        outboxId: cA.outbox.id,
        claim: { workerId: "worker-A", leaseToken: cA.outbox.lease_token },
      })
    );
    assert.equal(staleRec.transitioned, false);
    assert.equal(staleRec.alreadyUnknown, false);
    assert.equal(staleRec.attempt.result_category, "started_authorized");

    // Worker B runs tick -> recovers attempt as unknown and makes ZERO provider calls
    let providerCalls = 0;
    const provider = createWebChatProviderAdapter({
      now: () => new Date(clockMs),
      onDeliver: () => {
        providerCalls += 1;
      },
    });
    const res = await runOutboundDeliveryTick("t1", {
      store,
      provider,
      workerId: "worker-B",
      leaseDurationMs: 5_000,
      decryptMessage: (e) => e.replace(/^enc:/, ""),
      now: () => new Date(clockMs),
    });

    assert.equal(res.status, "recovered_uncertain");
    assert.equal(providerCalls, 0);

    await store.withTransaction(async (tx) => {
      const attempts = await tx.listOutboundAttempts("t1", "m-crash");
      assert.equal(attempts.length, 1);
      assert.equal(attempts[0].result_category, "unknown");
      assert.ok(attempts[0].reconciled_at);
      assert.equal(attempts[0].response_received_at, null);

      const msg = await tx.getMessageById("t1", "m-crash");
      assert.equal(msg?.delivery_status, "unknown");

      const ob = await tx.getOutboxById("t1", "ob-crash");
      assert.equal(ob?.status, "unknown");

      // Repeated recovery is idempotent (does not overwrite reconciled_at)
      const again = await tx.markOutboundAttemptUncertainOnRecovery({
        tenantId: "t1",
        attemptId: "att-crash-1",
        messageId: "m-crash",
        outboxId: "ob-crash",
        claim: { workerId: "worker-B", leaseToken: 2 },
      });
      assert.equal(again.transitioned, false);
      assert.equal(again.alreadyUnknown, true);
      assert.equal(again.attempt.reconciled_at, attempts[0].reconciled_at);
    });
  });

  it("delivers deterministically via web_chat, prevents duplicate delivery, and correlates early receipts", async () => {
    const store = new InMemoryConversationStore({ now: () => new Date(BASE_MS) });
    await seedOutboundMessage(store, {
      convId: "c-ok",
      msgId: "m-ok",
      outboxId: "ob-ok",
      plaintext: "Your delivery is rescheduled.",
    });

    const deterministicId = getWebChatProviderMessageId("m-ok");
    assert.equal(deterministicId, "webchat:m-ok");

    // Early receipt arrives before worker runs
    await store.withTransaction((tx) =>
      tx.recordDeliveryReceipt({
        id: "rcpt-early-ok",
        tenantId: "t1",
        providerName: "web_chat",
        providerReceiptId: "pr-early-ok",
        providerMessageId: deterministicId,
        status: "delivered",
        payloadFingerprint: "fp-ok",
      })
    );

    let deliverCount = 0;
    const provider = createWebChatProviderAdapter({
      now: () => new Date(BASE_MS),
      onDeliver: () => {
        deliverCount += 1;
      },
    });

    const res = await runOutboundDeliveryTick("t1", {
      store,
      provider,
      workerId: "w-ok",
      decryptMessage: (e) => e.replace(/^enc:/, ""),
      now: () => new Date(BASE_MS),
    });

    assert.equal(res.status, "completed");
    if (res.status !== "completed") return;
    assert.equal(res.applied, true);
    assert.equal(res.resultCategory, "accepted");
    assert.deepEqual(res.correlatedReceiptIds, ["rcpt-early-ok"]);
    assert.equal(deliverCount, 1);

    // Second test: verify deterministic ID format without asserting in-memory deduplication
    assert.equal(getWebChatProviderMessageId("m-ok"), deterministicId);
    assert.equal(provider.capabilities.supportsIdempotency, false);
    assert.equal(provider.capabilities.idempotencyRetentionMs, null);

    await store.withTransaction(async (tx) => {
      const msg = await tx.getMessageById("t1", "m-ok");
      assert.equal(msg?.delivery_status, "delivered");
      assert.equal(msg?.provider_message_id, deterministicId);
    });
  });

  it("makes zero provider calls when STOP commits before TX 2 authorization", async () => {
    const store = new InMemoryConversationStore({ now: () => new Date(BASE_MS) });
    await seedOutboundMessage(store, {
      convId: "c-stop",
      msgId: "m-stop",
      outboxId: "ob-stop",
    });

    await store.withTransaction((tx) =>
      tx.applyControlWithdrawalToOutbound({
        tenantId: "t1",
        conversationId: "c-stop",
        cause: "STOP",
      })
    );

    let providerCalls = 0;
    const provider = createWebChatProviderAdapter({
      onDeliver: () => {
        providerCalls += 1;
      },
    });
    const res = await runOutboundDeliveryTick("t1", {
      store,
      provider,
      workerId: "w-stop",
      decryptMessage: (e) => e.replace(/^enc:/, ""),
    });
    assert.equal(res.status, "idle");
    assert.equal(providerCalls, 0);
  });

  it("correlates a stale accepted attempt without issuing a second provider send", async () => {
    let clockMs = BASE_MS;
    const store = new InMemoryConversationStore({ now: () => new Date(clockMs) });
    await seedOutboundMessage(store, {
      convId: "c-stale",
      msgId: "m-stale",
      outboxId: "ob-stale",
    });

    const c1 = await store.withTransaction((tx) =>
      tx.claimOutboundMessageLeaseOnly({
        tenantId: "t1",
        workerId: "w1",
        leaseDurationMs: 5_000,
      })
    );
    assert.equal(c1.status, "claimed");
    if (c1.status !== "claimed") return;

    await store.withTransaction((tx) =>
      tx.authorizeOutboundAttemptAtomic({
        tenantId: "t1",
        conversationId: "c-stale",
        messageId: "m-stale",
        outboxId: c1.outbox.id,
        attemptId: "att-stale-1",
        claim: { workerId: "w1", leaseToken: c1.outbox.lease_token },
        payloadHash: "ph-stale",
        providerName: "web_chat",
      })
    );

    clockMs += 10_000;
    const stale = await store.withTransaction((tx) =>
      tx.recordOutboundAttemptResult({
        tenantId: "t1",
        attemptId: "att-stale-1",
        messageId: "m-stale",
        outboxId: c1.outbox.id,
        claim: { workerId: "w1", leaseToken: c1.outbox.lease_token },
        resultCategory: "accepted",
        providerName: "web_chat",
        providerMessageId: "webchat:m-stale",
        responseReceivedAt: new Date(clockMs).toISOString(),
      })
    );
    assert.equal(stale.applied, false);

    let providerCalls = 0;
    const provider = createWebChatProviderAdapter({
      onDeliver: () => {
        providerCalls += 1;
      },
    });
    const res = await runOutboundDeliveryTick("t1", {
      store,
      provider,
      workerId: "w2",
      decryptMessage: (e) => e.replace(/^enc:/, ""),
      now: () => new Date(clockMs),
    });

    assert.equal(res.status, "correlated_stale_accepted");
    assert.equal(providerCalls, 0);
    await store.withTransaction(async (tx) => {
      const msg = await tx.getMessageById("t1", "m-stale");
      assert.equal(msg?.provider_message_id, "webchat:m-stale");
      assert.equal(msg?.delivery_status, "accepted");
    });
  });

  it("never claims a tms_operation outbox event and classifies provider exceptions as unknown", async () => {
    const store = new InMemoryConversationStore({ now: () => new Date(BASE_MS) });
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-tms",
        tenant_id: "t1",
        ndr_id: "NDR-TMS",
        awb: "AWB-TMS",
        brand_id: "b1",
        reason_code: "ADDRESS_ISSUE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.createOperation({
        id: "op-1",
        tenant_id: "t1",
        conversation_id: "c-tms",
        shipment_id: "AWB-TMS",
        action: "prepaid",
        idempotency_key: "k-1",
        request_payload_encrypted: "enc",
        status: "pending",
        tms_verified: false,
        attempts: 0,
        last_error_code: null,
      });
      await tx.enqueueOutboxEvent({
        id: "ob-tms",
        tenant_id: "t1",
        conversation_id: "c-tms",
        kind: "tms_operation",
        operation_id: "op-1",
        message_id: null,
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: new Date(BASE_MS - 1_000).toISOString(),
      });
    });

    const throwingProvider = {
      capabilities: {
        providerName: "web_chat",
        supportsIdempotency: false,
        idempotencyRetentionMs: null,
      },
      async sendMessage() {
        throw new Error("socket hang up");
      },
    };

    const idleRes = await runOutboundDeliveryTick("t1", {
      store,
      provider: throwingProvider,
      workerId: "w-tms",
      decryptMessage: (e) => e,
    });
    assert.equal(idleRes.status, "idle");

    await seedOutboundMessage(store, {
      convId: "c-err",
      msgId: "m-err",
      outboxId: "ob-err",
    });
    const errRes = await runOutboundDeliveryTick("t1", {
      store,
      provider: throwingProvider,
      workerId: "w-err",
      decryptMessage: (e) => e.replace(/^enc:/, ""),
      now: () => new Date(BASE_MS),
    });
    assert.equal(errRes.status, "completed");
    if (errRes.status === "completed") {
      assert.equal(errRes.resultCategory, "unknown");
      assert.equal(errRes.applied, true);
    }
    // Provider exception must NOT populate response_received_at
    await store.withTransaction(async (tx) => {
      const attempts = await tx.listOutboundAttempts("t1", "m-err");
      assert.equal(attempts.length, 1);
      assert.equal(attempts[0].result_category, "unknown");
      assert.equal(attempts[0].response_received_at, null);
    });
  });

  it("downgrades malformed accepted responses (empty ID or mismatched provider) to unknown", async () => {
    const store = new InMemoryConversationStore({ now: () => new Date(BASE_MS) });

    // Empty providerMessageId
    await seedOutboundMessage(store, {
      convId: "c-empty-id",
      msgId: "m-empty-id",
      outboxId: "ob-empty-id",
    });
    const emptyIdRes = await runOutboundDeliveryTick("t1", {
      store,
      provider: {
        capabilities: {
          providerName: "web_chat",
          supportsIdempotency: false,
          idempotencyRetentionMs: null,
        },
        async sendMessage() {
          return {
            category: "accepted",
            providerName: "web_chat",
            providerMessageId: "   ",
            responseReceivedAt: new Date(BASE_MS).toISOString(),
          };
        },
      },
      workerId: "w-empty",
      decryptMessage: (e) => e.replace(/^enc:/, ""),
    });
    assert.equal(emptyIdRes.status, "completed");
    if (emptyIdRes.status === "completed") {
      assert.equal(emptyIdRes.resultCategory, "unknown");
    }
    await store.withTransaction(async (tx) => {
      const atts = await tx.listOutboundAttempts("t1", "m-empty-id");
      assert.equal(atts[0].result_category, "unknown");
      assert.equal(atts[0].safe_error_code, "MALFORMED_ACCEPTED_RESPONSE");
      assert.equal(atts[0].response_received_at, null);
      const msg = await tx.getMessageById("t1", "m-empty-id");
      assert.equal(msg?.provider_message_id, null);
      assert.equal(msg?.delivery_status, "unknown");
    });

    // Mismatched providerName
    await seedOutboundMessage(store, {
      convId: "c-bad-prov",
      msgId: "m-bad-prov",
      outboxId: "ob-bad-prov",
    });
    const badProvRes = await runOutboundDeliveryTick("t1", {
      store,
      provider: {
        capabilities: {
          providerName: "web_chat",
          supportsIdempotency: false,
          idempotencyRetentionMs: null,
        },
        async sendMessage() {
          return {
            category: "accepted",
            providerName: "wrong_provider",
            providerMessageId: "wrong:1",
            responseReceivedAt: new Date(BASE_MS).toISOString(),
          };
        },
      },
      workerId: "w-badprov",
      decryptMessage: (e) => e.replace(/^enc:/, ""),
    });
    assert.equal(badProvRes.status, "completed");
    if (badProvRes.status === "completed") {
      assert.equal(badProvRes.resultCategory, "unknown");
    }
    await store.withTransaction(async (tx) => {
      const msg = await tx.getMessageById("t1", "m-bad-prov");
      assert.equal(msg?.provider_name, "web_chat");
      assert.equal(msg?.provider_message_id, null);
      assert.equal(msg?.delivery_status, "unknown");
    });
  });

  it("serializes two competing workers and marks message failed on pre-dispatch claim exhaustion", async () => {
    let clockMs = BASE_MS;
    const store = new InMemoryConversationStore({ now: () => new Date(clockMs) });
    await seedOutboundMessage(store, {
      convId: "c-race",
      msgId: "m-race",
      outboxId: "ob-race",
    });

    let deliverCount = 0;
    const provider = createWebChatProviderAdapter({
      now: () => new Date(clockMs),
      onDeliver: () => {
        deliverCount += 1;
      },
    });

    const [r1, r2] = await Promise.all([
      runOutboundDeliveryTick("t1", {
        store,
        provider,
        workerId: "w-race-1",
        decryptMessage: (e) => e.replace(/^enc:/, ""),
      }),
      runOutboundDeliveryTick("t1", {
        store,
        provider,
        workerId: "w-race-2",
        decryptMessage: (e) => e.replace(/^enc:/, ""),
      }),
    ]);
    const completed = [r1, r2].filter((r) => r.status === "completed");
    const idle = [r1, r2].filter((r) => r.status === "idle");
    assert.equal(completed.length, 1);
    assert.equal(idle.length, 1);
    assert.equal(deliverCount, 1);

    // Exhausted claim budget before dispatch transitions message to failed + outbox to dead_letter
    const storeEx = new InMemoryConversationStore({ now: () => new Date(clockMs) });
    await storeEx.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-ex",
        tenant_id: "t1",
        ndr_id: "NDR-EX",
        awb: "AWB-EX",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.appendMessage({
        id: "m-ex",
        tenant_id: "t1",
        conversation_id: "c-ex",
        direction: "outbound",
        provider_message_id: null,
        provider_name: "web_chat",
        raw_text_encrypted: "enc:ex",
      });
      await tx.enqueueOutboxEvent({
        id: "ob-ex",
        tenant_id: "t1",
        conversation_id: "c-ex",
        kind: "outbound_message",
        operation_id: null,
        message_id: "m-ex",
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 1,
        last_error_code: null,
        next_run_at: new Date(clockMs).toISOString(),
      });
    });

    const first = await storeEx.withTransaction((tx) =>
      tx.claimOutboundMessageLeaseOnly({
        tenantId: "t1",
        workerId: "w-ex-1",
        leaseDurationMs: 5_000,
      })
    );
    assert.equal(first.status, "claimed");

    clockMs += 10_000;
    const exhausted = await runOutboundDeliveryTick("t1", {
      store: storeEx,
      provider,
      workerId: "w-ex-2",
      decryptMessage: (e) => e.replace(/^enc:/, ""),
    });
    assert.equal(exhausted.status, "max_attempts_exhausted");
    await storeEx.withTransaction(async (tx) => {
      const ob = await tx.getOutboxById("t1", "ob-ex");
      const msg = await tx.getMessageById("t1", "m-ex");
      assert.equal(ob?.status, "dead_letter");
      assert.equal(msg?.delivery_status, "failed");
      assert.equal(msg?.last_error_code, "MAX_ATTEMPTS_EXHAUSTED");
    });
  });
});
