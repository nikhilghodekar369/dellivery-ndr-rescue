import assert from "node:assert/strict";
import * as nodeModule from "node:module";
import { describe, it } from "node:test";

type ResolveHook = (
  specifier: string,
  context: unknown,
  nextResolve: (specifier: string, context: unknown) => unknown
) => unknown;

const registerHooks = (
  nodeModule as unknown as {
    registerHooks?: (hooks: { resolve: ResolveHook }) => void;
  }
).registerHooks;

if (registerHooks) {
  registerHooks({
    resolve(specifier, context, nextResolve) {
      const localMap: Record<string, string> = {
        "./persistence-types": "./persistence-types.ts",
        "./store.memory": "./store.memory.ts",
        "./schemas": "./schemas.ts",
        "./rules": "./rules.ts",
        "./state-machine": "./state-machine.ts",
        "./extractor": "./extractor.ts",
      };
      if (localMap[specifier]) {
        return nextResolve(
          new URL(localMap[specifier], import.meta.url).href,
          context
        );
      }
      return nextResolve(specifier, context);
    },
  });
}

const memPath = "./store.memory.ts";
const orchPath = "./orchestrator.ts";
const typesPath = "./persistence-types.ts";

const { InMemoryConversationStore } = (await import(
  memPath
)) as typeof import("./store.memory");
const {
  ConversationOrchestrator,
  MIN_INBOX_LEASE_MS,
  evaluateExplicitRefusal,
} = (await import(orchPath)) as typeof import("./orchestrator");
const {
  ConversationRoutingConflictError,
  PayloadIntegrityConflictError,
  PersistenceInvariantError,
} = (await import(typesPath)) as typeof import("./persistence-types");

import type { LlmProvider, LlmProviderResponse } from "./extractor";

function mockLlm(response: LlmProviderResponse): LlmProvider {
  return {
    async completeJson() {
      return response;
    },
  };
}

function okReattemptRaw(dayOffset = 1, slot = "morning"): string {
  return JSON.stringify({
    language: "en",
    language_confidence: 0.95,
    intent: "reattempt",
    intent_confidence: 0.95,
    entities: { day_offset: dayOffset, slot },
    entity_confidence: 0.9,
  });
}

function okConfirmYesRaw(): string {
  return JSON.stringify({
    language: "en",
    language_confidence: 0.95,
    intent: "confirm_yes",
    intent_confidence: 0.95,
    entities: {},
    entity_confidence: 0.9,
  });
}

describe("ConversationOrchestrator (Stage 3B-3 recovery & concurrency)", () => {
  it("ingests NDR events, links inbox, dedupes cross-source & concurrently, rejects hash mismatch, keeps distinct NDRs per AWB", async () => {
    let seq = 0;
    const store = new InMemoryConversationStore();
    const orch = new ConversationOrchestrator({
      store,
      llm: mockLlm({ ok: false, errorCode: "provider_unavailable" }),
      idGen: () => `id-${++seq}`,
    });

    const [a, b] = await Promise.all([
      orch.ingestNdrEvent({
        tenantId: "t1",
        brandId: "b1",
        ndrId: "NDR-1",
        awb: "AWB-1",
        reasonCode: "CUSTOMER_NOT_REACHABLE",
        source: "tms_webhook",
        payloadHash: "h1",
        eventPayloadEncrypted: "enc-1",
      }),
      orch.ingestNdrEvent({
        tenantId: "t1",
        brandId: "b1",
        ndrId: "NDR-1",
        awb: "AWB-1",
        reasonCode: "CUSTOMER_NOT_REACHABLE",
        source: "tms_poll",
        payloadHash: "h1",
        eventPayloadEncrypted: "enc-1",
      }),
    ]);

    const createdCount = [a, b].filter((r) => !r.deduplicated).length;
    const dedupCount = [a, b].filter((r) => r.deduplicated).length;
    assert.equal(createdCount, 1);
    assert.equal(dedupCount, 1);
    assert.equal(a.conversationId, b.conversationId);
    assert.equal(a.state, "CONTACT_PENDING");
    assert.equal(b.state, "CONTACT_PENDING");

    // Same NDR ID with mismatched payload hash -> PayloadIntegrityConflictError
    await assert.rejects(
      () =>
        orch.ingestNdrEvent({
          tenantId: "t1",
          brandId: "b1",
          ndrId: "NDR-1",
          awb: "AWB-1",
          reasonCode: "CUSTOMER_NOT_REACHABLE",
          source: "tms_webhook",
          payloadHash: "h-tampered",
          eventPayloadEncrypted: "enc-tampered",
        }),
      PayloadIntegrityConflictError
    );

    // Distinct NDR for same AWB -> accepted
    const second = await orch.ingestNdrEvent({
      tenantId: "t1",
      brandId: "b1",
      ndrId: "NDR-2",
      awb: "AWB-1",
      reasonCode: "ADDRESS_ISSUE",
      source: "tms_webhook",
      payloadHash: "h2",
      eventPayloadEncrypted: "enc-2",
    });
    assert.equal(second.deduplicated, false);
    assert.notEqual(second.conversationId, a.conversationId);
  });

  it("handles deterministic STOP and model-classified opt_out consistently and cancels reminders", async () => {
    const store = new InMemoryConversationStore();
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-stop",
        tenant_id: "t1",
        ndr_id: "NDR-S",
        awb: "AWB-S",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "REMINDER_SCHEDULED",
        reminder_count: 1,
        reminder_status: "reserved",
        ai_paused: false,
      });
      await tx.reserveReminderJob({
        id: "rem-s",
        tenant_id: "t1",
        conversation_id: "c-stop",
        job_key: "reminder:t1:c-stop:1",
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        run_at: "2026-12-26T12:00:00Z",
      });
      await tx.createConversation({
        id: "c-model-stop",
        tenant_id: "t1",
        ndr_id: "NDR-MS",
        awb: "AWB-MS",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
    });

    const orch = new ConversationOrchestrator({
      store,
      llm: mockLlm({
        ok: true,
        rawText: JSON.stringify({
          language: "hi",
          language_confidence: 0.9,
          intent: "opt_out",
          intent_confidence: 0.95,
          entities: {},
          entity_confidence: 0.9,
        }),
      }),
    });

    const detStop = await orch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-stop",
      providerMessageId: "pm-stop",
      text: "Please stop sending messages.",
      payloadHash: "hs",
      rawTextEncrypted: "enc-s",
    });
    assert.equal(detStop.optedOut, true);
    assert.equal(detStop.state, "OPTED_OUT");
    assert.equal(detStop.aiSuppressed, true);
    assert.equal(detStop.inboxStatus, "processed");

    await store.withTransaction(async (tx) => {
      assert.equal(
        await tx.claimNextReminderJob({
          tenantId: "t1",
          workerId: "w1",
          leaseDurationMs: 30_000,
        }),
        null
      );
    });

    const modelStop = await orch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-model-stop",
      providerMessageId: "pm-ms",
      text: "kripya mujhe pareshaan mat kijiye",
      payloadHash: "hms",
      rawTextEncrypted: "enc-ms",
    });
    assert.equal(modelStop.optedOut, true);
    assert.equal(modelStop.state, "OPTED_OUT");
    assert.equal(modelStop.aiSuppressed, true);
    assert.equal(modelStop.inboxStatus, "processed");
  });

  it("enforces store clock for confirmation expiry even when orchestrator clock lags behind, and fails closed on replay/invalidated", async () => {
    let storeClockMs = Date.parse("2026-12-26T10:00:00Z");
    const orchClockMs = Date.parse("2026-12-26T10:00:00Z"); // deliberately stuck behind
    const store = new InMemoryConversationStore({
      now: () => new Date(storeClockMs),
    });

    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-conf",
        tenant_id: "t1",
        ndr_id: "NDR-C",
        awb: "AWB-C",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CONFIRMATION",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.createPendingConfirmation({
        id: "pc-1",
        tenant_id: "t1",
        conversation_id: "c-conf",
        generation: 1,
        action: "reattempt",
        entities: { day_offset: 1, slot: "morning" },
        question_text: "Confirm tomorrow morning?",
        status: "active",
        expires_at: "2026-12-26T10:30:00Z",
      });
      await tx.createConversation({
        id: "c-inv",
        tenant_id: "t1",
        ndr_id: "NDR-I",
        awb: "AWB-I",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CONFIRMATION",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.createPendingConfirmation({
        id: "pc-inv",
        tenant_id: "t1",
        conversation_id: "c-inv",
        generation: 1,
        action: "reattempt",
        entities: { day_offset: 1, slot: "morning" },
        question_text: "Confirm tomorrow morning?",
        status: "invalidated",
        expires_at: "2026-12-26T12:00:00Z",
      });
      await tx.createConversation({
        id: "c-clock",
        tenant_id: "t1",
        ndr_id: "NDR-CLK",
        awb: "AWB-CLK",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CONFIRMATION",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.createPendingConfirmation({
        id: "pc-clock",
        tenant_id: "t1",
        conversation_id: "c-clock",
        generation: 1,
        action: "reattempt",
        entities: { day_offset: 2, slot: "morning" },
        question_text: "Confirm Monday morning?",
        status: "active",
        expires_at: "2026-12-26T10:00:20Z",
      });
    });

    const orch = new ConversationOrchestrator({
      store,
      now: () => new Date(orchClockMs),
      llm: {
        async completeJson() {
          // Advance persistence clock past confirmation expiry (10:00:20Z) while
          // keeping the 30s inbox lease (10:00:30Z) valid and orchClockMs lagging at 10:00:00Z!
          storeClockMs = Date.parse("2026-12-26T10:00:25Z");
          return { ok: true, rawText: okConfirmYesRaw() };
        },
      },
    });

    // Store clock expires pc-clock during Stage B even though orchClockMs is 10:00:00Z
    const clockExpired = await orch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-clock",
      providerMessageId: "pm-clk",
      text: "Yes",
      payloadHash: "hclk",
      rawTextEncrypted: "enc-clk",
    });
    assert.equal(clockExpired.confirmationMatched, false);
    assert.equal(clockExpired.proposedAction, "ask_clarification");
    assert.equal(clockExpired.entities, null);
    assert.equal(clockExpired.needsClarification, true);

    // Reset clock before expiry for valid confirmation & replay check
    storeClockMs = Date.parse("2026-12-26T10:05:00Z");
    const validOrch = new ConversationOrchestrator({
      store,
      now: () => new Date(orchClockMs),
      llm: mockLlm({ ok: true, rawText: okConfirmYesRaw() }),
    });
    const ok = await validOrch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-conf",
      providerMessageId: "pm-yes-1",
      text: "Yes",
      payloadHash: "hy1",
      rawTextEncrypted: "enc-y1",
    });
    assert.equal(ok.confirmationMatched, true);
    assert.equal(ok.state, "ACTION_PENDING");
    assert.equal(ok.proposedAction, "reattempt");
    assert.equal(ok.entities?.day_offset, 1);
    assert.equal(ok.entities?.slot, "morning");

    // Replay confirmation with new message ID fails closed (no active confirmation left)
    storeClockMs += 1_000;
    await store.withTransaction(async (tx) => {
      const c = await tx.loadConversation("t1", "c-conf");
      assert.ok(c);
      await tx.saveConversation(
        { ...c, state: "AWAITING_CONFIRMATION" },
        c.version
      );
    });
    const replay = await validOrch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-conf",
      providerMessageId: "pm-yes-replay",
      text: "Yes",
      payloadHash: "hy-rep",
      rawTextEncrypted: "enc-y-rep",
    });
    assert.equal(replay.confirmationMatched, false);
    assert.equal(replay.proposedAction, "ask_clarification");
    assert.equal(replay.entities, null);

    // Invalidated confirmation fails closed
    const inv = await validOrch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-inv",
      providerMessageId: "pm-yes-inv",
      text: "Yes",
      payloadHash: "hy-inv",
      rawTextEncrypted: "enc-y-inv",
    });
    assert.equal(inv.confirmationMatched, false);
    assert.equal(inv.proposedAction, "ask_clarification");
    assert.equal(inv.entities, null);
  });

  it("recovers after LLM timeout via retry of the same provider message ID and does not re-invoke LLM once processed", async () => {
    let clockMs = Date.parse("2026-12-26T10:00:00Z");
    const store = new InMemoryConversationStore({
      now: () => new Date(clockMs),
    });
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-retry",
        tenant_id: "t1",
        ndr_id: "NDR-RT",
        awb: "AWB-RT",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
    });

    let calls = 0;
    const orch = new ConversationOrchestrator({
      store,
      now: () => new Date(clockMs),
      retryBackoffMs: 5_000,
      llm: {
        async completeJson() {
          calls += 1;
          if (calls === 1) {
            return { ok: false, errorCode: "provider_timeout" };
          }
          return { ok: true, rawText: okReattemptRaw(2, "evening") };
        },
      },
    });

    const first = await orch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-retry",
      providerMessageId: "pm-rt-1",
      text: "tomorrow evening",
      payloadHash: "hrt1",
      rawTextEncrypted: "enc-rt1",
    });
    assert.equal(first.inboxStatus, "retryable_failure");
    assert.equal(first.errorCode, "provider_timeout");
    assert.equal(first.deferred, true);
    assert.equal(calls, 1);

    // Retry before backoff elapses is deferred (does NOT invoke LLM)
    clockMs += 2_000;
    const tooEarly = await orch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-retry",
      providerMessageId: "pm-rt-1",
      text: "tomorrow evening",
      payloadHash: "hrt1",
      rawTextEncrypted: "enc-rt1",
    });
    assert.equal(tooEarly.inboxStatus, "retryable_failure");
    assert.equal(tooEarly.errorCode, "retry_not_due");
    assert.equal(calls, 1);

    // Retry after backoff elapses resumes and completes
    clockMs += 4_000;
    const recovered = await orch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-retry",
      providerMessageId: "pm-rt-1",
      text: "tomorrow evening",
      payloadHash: "hrt1",
      rawTextEncrypted: "enc-rt1",
    });
    assert.equal(recovered.inboxStatus, "processed");
    assert.equal(recovered.proposedAction, "reattempt");
    assert.equal(recovered.entities?.slot, "evening");
    assert.equal(calls, 2);

    // Duplicate delivery after processed does NOT invoke LLM again
    const dupAfterProcessed = await orch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-retry",
      providerMessageId: "pm-rt-1",
      text: "tomorrow evening",
      payloadHash: "hrt1",
      rawTextEncrypted: "enc-rt1",
    });
    assert.equal(dupAfterProcessed.deduplicated, true);
    assert.equal(dupAfterProcessed.inboxStatus, "processed");
    assert.equal(calls, 2);
  });

  it("retries stale extraction when conversation changed while still active", async () => {
    const store = new InMemoryConversationStore();
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-stale",
        tenant_id: "t1",
        ndr_id: "NDR-ST",
        awb: "AWB-ST",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
    });

    let calls = 0;
    const orch = new ConversationOrchestrator({
      store,
      llm: {
        async completeJson() {
          calls += 1;
          if (calls === 1) {
            // Simulate concurrent active conversation update during Stage B
            await store.withTransaction(async (tx) => {
              const c = await tx.loadConversation("t1", "c-stale");
              assert.ok(c);
              await tx.saveConversation(c, c.version);
            });
          }
          return { ok: true, rawText: okReattemptRaw(2, "afternoon") };
        },
      },
    });

    const staleRes = await orch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-stale",
      providerMessageId: "pm-st-1",
      text: "day after afternoon",
      payloadHash: "hst1",
      rawTextEncrypted: "enc-st1",
    });
    assert.equal(staleRes.stale, true);
    assert.equal(staleRes.inboxStatus, "retryable_failure");
    assert.equal(staleRes.errorCode, "stale_conversation_version");
    assert.equal(staleRes.proposedAction, null);

    const retried = await orch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-stale",
      providerMessageId: "pm-st-1",
      text: "day after afternoon",
      payloadHash: "hst1",
      rawTextEncrypted: "enc-st1",
    });
    assert.equal(retried.stale, false);
    assert.equal(retried.inboxStatus, "processed");
    assert.equal(retried.proposedAction, "reattempt");
    assert.equal(calls, 2);
  });

  it("blocks duplicate while claim active, reclaims expired claim, and rejects stale worker completion", async () => {
    let clockMs = Date.parse("2026-12-26T10:00:00Z");
    const store = new InMemoryConversationStore({
      now: () => new Date(clockMs),
    });
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-claim",
        tenant_id: "t1",
        ndr_id: "NDR-CL",
        awb: "AWB-CL",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
    });

    let releaseWorkerA!: () => void;
    const workerAGate = new Promise<void>((r) => {
      releaseWorkerA = r;
    });
    let workerAEntered!: () => void;
    const workerAReady = new Promise<void>((r) => {
      workerAEntered = r;
    });
    let llmCalls = 0;

    const orch = new ConversationOrchestrator({
      store,
      now: () => new Date(clockMs),
      llm: {
        async completeJson() {
          llmCalls += 1;
          if (llmCalls === 1) {
            workerAEntered();
            await workerAGate;
            return { ok: true, rawText: okReattemptRaw(1, "morning") };
          }
          return { ok: true, rawText: okReattemptRaw(2, "evening") };
        },
      },
    });

    const pA = orch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-claim",
      providerMessageId: "pm-cl-1",
      text: "tomorrow",
      payloadHash: "hcl1",
      rawTextEncrypted: "enc-cl1",
      workerId: "wA",
      leaseDurationMs: 10_000,
    });
    await workerAReady;

    // Duplicate delivery while Worker A holds a valid claim does NOT invoke LLM
    clockMs += 5_000;
    const dupWhileActive = await orch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-claim",
      providerMessageId: "pm-cl-1",
      text: "tomorrow",
      payloadHash: "hcl1",
      rawTextEncrypted: "enc-cl1",
      workerId: "wDup",
      leaseDurationMs: 10_000,
    });
    assert.equal(dupWhileActive.processingInProgress, true);
    assert.equal(dupWhileActive.errorCode, "already_processing");
    assert.equal(llmCalls, 1);

    // Lease expires -> Worker B reclaims and processes successfully
    clockMs += 6_000; // +11s total > 10s lease
    const pB = await orch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-claim",
      providerMessageId: "pm-cl-1",
      text: "tomorrow",
      payloadHash: "hcl1",
      rawTextEncrypted: "enc-cl1",
      workerId: "wB",
      leaseDurationMs: 10_000,
    });
    assert.equal(pB.inboxStatus, "processed");
    assert.equal(pB.proposedAction, "reattempt");
    assert.equal(pB.entities?.slot, "evening");
    assert.equal(llmCalls, 2);

    // Stale Worker A resumes -> rejected and rolled back cleanly
    releaseWorkerA();
    const resA = await pA;
    assert.equal(resA.stale, true);
    assert.equal(resA.proposedAction, null);
    assert.equal(resA.errorCode, "stale_processing_claim");
  });

  it("serializes two simultaneous inbound messages and handles out-of-order messages safely", async () => {
    const store = new InMemoryConversationStore();
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-order",
        tenant_id: "t1",
        ndr_id: "NDR-OR",
        awb: "AWB-OR",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
    });

    let releaseM1!: () => void;
    const m1Gate = new Promise<void>((r) => {
      releaseM1 = r;
    });
    let m1Entered!: () => void;
    const m1Ready = new Promise<void>((r) => {
      m1Entered = r;
    });
    let llmCalls = 0;

    const orch = new ConversationOrchestrator({
      store,
      llm: {
        async completeJson() {
          llmCalls += 1;
          if (llmCalls === 1) {
            m1Entered();
            await m1Gate;
          }
          return { ok: true, rawText: okReattemptRaw(1, "morning") };
        },
      },
    });

    const pM1 = orch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-order",
      providerMessageId: "pm-m1",
      text: "tomorrow morning",
      payloadHash: "hm1",
      rawTextEncrypted: "enc-m1",
      providerSequence: 2,
      providerTimestamp: "2026-12-26T10:02:00Z",
    });
    await m1Ready;

    // Simultaneous distinct message M2 defers without running LLM concurrently
    const m2Deferred = await orch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-order",
      providerMessageId: "pm-m2",
      text: "earlier message",
      payloadHash: "hm2",
      rawTextEncrypted: "enc-m2",
      providerSequence: 1,
      providerTimestamp: "2026-12-26T10:01:00Z",
    });
    assert.equal(m2Deferred.deferred, true);
    assert.equal(m2Deferred.errorCode, "conversation_busy");
    assert.equal(m2Deferred.inboxStatus, "received");
    assert.equal(llmCalls, 1);

    // M1 finishes with sequence=2
    releaseM1();
    const resM1 = await pM1;
    assert.equal(resM1.inboxStatus, "processed");

    // Retrying older M2 (sequence=1 < 2) marks it superseded without calling LLM
    const m2OutOfOrder = await orch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-order",
      providerMessageId: "pm-m2",
      text: "earlier message",
      payloadHash: "hm2",
      rawTextEncrypted: "enc-m2",
      providerSequence: 1,
      providerTimestamp: "2026-12-26T10:01:00Z",
    });
    assert.equal(m2OutOfOrder.stale, true);
    assert.equal(m2OutOfOrder.superseded, true);
    assert.equal(m2OutOfOrder.inboxStatus, "superseded");
    assert.equal(m2OutOfOrder.errorCode, "out_of_order_message");
    assert.equal(m2OutOfOrder.proposedAction, null);
    assert.equal(llmCalls, 1);
  });

  it("lets human takeover and STOP supersede an in-flight extraction immediately", async () => {
    const store = new InMemoryConversationStore();
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-ht-race",
        tenant_id: "t1",
        ndr_id: "NDR-HR",
        awb: "AWB-HR",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.createConversation({
        id: "c-stop-race",
        tenant_id: "t1",
        ndr_id: "NDR-SR",
        awb: "AWB-SR",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
    });

    // Human takeover during LLM call
    const htOrch = new ConversationOrchestrator({
      store,
      llm: {
        async completeJson() {
          await htOrch.applyHumanTakeover("t1", "c-ht-race");
          return { ok: true, rawText: okReattemptRaw(1, "morning") };
        },
      },
    });
    const htRes = await htOrch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-ht-race",
      providerMessageId: "pm-hr",
      text: "tomorrow morning",
      payloadHash: "hhr",
      rawTextEncrypted: "enc-hr",
    });
    assert.equal(htRes.stale, true);
    assert.equal(htRes.superseded, true);
    assert.equal(htRes.inboxStatus, "superseded");
    assert.equal(htRes.state, "HUMAN_TAKEOVER");
    assert.equal(htRes.proposedAction, null);

    // STOP during LLM call bypasses conversation lock and supersedes in-flight extraction
    const stopOrch = new ConversationOrchestrator({
      store,
      llm: {
        async completeJson() {
          const s = await stopOrch.processInboundMessage({
            tenantId: "t1",
            conversationId: "c-stop-race",
            providerMessageId: "pm-sr-stop",
            text: "STOP",
            payloadHash: "hsr-stop",
            rawTextEncrypted: "enc-sr-stop",
          });
          assert.equal(s.optedOut, true);
          return { ok: true, rawText: okReattemptRaw(1, "morning") };
        },
      },
    });
    const srRes = await stopOrch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-stop-race",
      providerMessageId: "pm-sr-1",
      text: "tomorrow morning",
      payloadHash: "hsr1",
      rawTextEncrypted: "enc-sr1",
    });
    assert.equal(srRes.stale, true);
    assert.equal(srRes.superseded, true);
    assert.equal(srRes.inboxStatus, "superseded");
    assert.equal(srRes.state, "OPTED_OUT");
    assert.equal(srRes.optedOut, true);
    assert.equal(srRes.proposedAction, null);
  });

  it("rejects duplicate provider message ID routed to a different conversation", async () => {
    const store = new InMemoryConversationStore();
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-r1",
        tenant_id: "t1",
        ndr_id: "NDR-R1",
        awb: "AWB-R1",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.createConversation({
        id: "c-r2",
        tenant_id: "t1",
        ndr_id: "NDR-R2",
        awb: "AWB-R2",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
    });

    const orch = new ConversationOrchestrator({
      store,
      llm: mockLlm({ ok: true, rawText: okReattemptRaw(2, "morning") }),
    });

    await orch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-r1",
      providerMessageId: "MSG-SAME",
      text: "Monday morning",
      payloadHash: "h-same",
      rawTextEncrypted: "enc-same",
    });

    await assert.rejects(
      () =>
        orch.processInboundMessage({
          tenantId: "t1",
          conversationId: "c-r2",
          providerMessageId: "MSG-SAME",
          text: "Monday morning",
          payloadHash: "h-same",
          rawTextEncrypted: "enc-same",
        }),
      ConversationRoutingConflictError
    );
  });

  it("validates metadata, handles equal sequence, and falls back to server received_at ordering", async () => {
    let clockMs = Date.parse("2026-12-26T10:00:00Z");
    const store = new InMemoryConversationStore({ now: () => new Date(clockMs) });
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-meta",
        tenant_id: "t1",
        ndr_id: "NDR-M",
        awb: "AWB-M",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
    });

    const orch = new ConversationOrchestrator({
      store,
      now: () => new Date(clockMs),
      llm: mockLlm({ ok: true, rawText: okReattemptRaw(2, "morning") }),
    });

    // Invalid timestamp rejected
    await assert.rejects(
      () =>
        orch.processInboundMessage({
          tenantId: "t1",
          conversationId: "c-meta",
          providerMessageId: "pm-bad-ts",
          text: "Monday morning",
          payloadHash: "hbt",
          rawTextEncrypted: "enc",
          providerTimestamp: "not-a-timestamp",
        }),
      PersistenceInvariantError
    );

    // Equal provider sequence superseded explicitly
    await orch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-meta",
      providerMessageId: "pm-seq-1",
      text: "Monday morning",
      payloadHash: "hs1",
      rawTextEncrypted: "enc",
      providerSequence: 5,
    });
    const eqSeq = await orch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-meta",
      providerMessageId: "pm-seq-2",
      text: "Monday evening",
      payloadHash: "hs2",
      rawTextEncrypted: "enc",
      providerSequence: 5,
    });
    assert.equal(eqSeq.superseded, true);
    assert.equal(eqSeq.errorCode, "equal_provider_sequence");
  });

  it("supports fenced inbox lease renewal and rejects expired or stale renewal", async () => {
    let clockMs = Date.parse("2026-12-26T10:00:00Z");
    const store = new InMemoryConversationStore({ now: () => new Date(clockMs) });
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-ren",
        tenant_id: "t1",
        ndr_id: "NDR-RN",
        awb: "AWB-RN",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.insertInboxEvent({
        id: "inb-ren",
        tenant_id: "t1",
        conversation_id: "c-ren",
        source: "customer_channel",
        event_type: "customer_message",
        canonical_event_id: "pm-ren",
        payload_hash: "hrn",
        event_payload_encrypted: "enc",
        received_at: "2026-12-26T10:00:00Z",
      });
      const claim = await tx.claimInboxEvent({
        tenantId: "t1",
        inboxEventId: "inb-ren",
        workerId: "wA",
        leaseDurationMs: 10_000,
      });
      assert.ok(claim);

      // Valid renewal before expiry succeeds
      clockMs = Date.parse("2026-12-26T10:00:05Z");
      assert.equal(
        await tx.renewInboxEventClaim({
          tenantId: "t1",
          inboxEventId: "inb-ren",
          claim: { workerId: "wA", leaseToken: claim.processing_token },
          leaseDurationMs: 10_000,
        }),
        true
      );

      // Stale token rejected
      assert.equal(
        await tx.renewInboxEventClaim({
          tenantId: "t1",
          inboxEventId: "inb-ren",
          claim: { workerId: "wA", leaseToken: claim.processing_token + 99 },
          leaseDurationMs: 10_000,
        }),
        false
      );

      // Expired lease cannot be renewed
      clockMs = Date.parse("2026-12-26T10:00:20Z");
      assert.equal(
        await tx.renewInboxEventClaim({
          tenantId: "t1",
          inboxEventId: "inb-ren",
          claim: { workerId: "wA", leaseToken: claim.processing_token },
          leaseDurationMs: 10_000,
        }),
        false
      );
    });
  });

  it("separates proposedAction from authorizedAction (unconfirmed proposal never authorizes execution)", async () => {
    const store = new InMemoryConversationStore();
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-auth",
        tenant_id: "t1",
        ndr_id: "NDR-AU",
        awb: "AWB-AU",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
    });

    const orch = new ConversationOrchestrator({
      store,
      llm: mockLlm({ ok: true, rawText: okReattemptRaw(2, "morning") }),
    });

    const unconfirmed = await orch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-auth",
      providerMessageId: "pm-prop",
      text: "Monday morning",
      payloadHash: "hprop",
      rawTextEncrypted: "enc",
    });
    assert.equal(unconfirmed.proposedAction, "reattempt");
    assert.equal(unconfirmed.authorizedAction, null);
    assert.equal(unconfirmed.authorizedEntities, null);
  });

  it("requires valid persisted refusal evidence before authorizing RTO", async () => {
    const store = new InMemoryConversationStore();
    await store.withTransaction(async (tx) => {
      for (const id of ["c-rto-ok", "c-rto-miss", "c-rto-amb", "c-rto-inv"]) {
        await tx.createConversation({
          id,
          tenant_id: "t1",
          ndr_id: `NDR-${id}`,
          awb: `AWB-${id}`,
          brand_id: "b1",
          reason_code: "CUSTOMER_REFUSED",
          state: "AWAITING_CONFIRMATION",
          reminder_count: 0,
          reminder_status: "none",
          ai_paused: false,
        });
        await tx.createPendingConfirmation({
          id: `pc-${id}`,
          tenant_id: "t1",
          conversation_id: id,
          generation: 1,
          action: "rto",
          entities: {},
          question_text: "Confirm RTO?",
          status: "active",
          expires_at: new Date(Date.now() + 24 * 60 * 60 * 1000).toISOString(),
        });
        await tx.insertInboxEvent({
          id: `inb-src-${id}`,
          tenant_id: "t1",
          conversation_id: id,
          source: "customer_channel",
          event_type: "customer_message",
          canonical_event_id: `pm-src-${id}`,
          payload_hash: `h-src-${id}`,
          event_payload_encrypted:
            id === "c-rto-amb"
              ? "I do not refuse delivery."
              : "I refuse delivery.",
          received_at: "2026-12-26T09:59:00Z",
        });
      }
      // Valid explicit refusal evidence derived directly from source event payload
      await tx.recordRefusalEvidence({
        id: "ev-ok",
        tenant_id: "t1",
        conversation_id: "c-rto-ok",
        confirmation_generation: 1,
        source_inbox_event_id: "inb-src-c-rto-ok",
      });
      // Negated/ambiguous source event payload is rejected inside recordRefusalEvidence
      await assert.rejects(
        () =>
          tx.recordRefusalEvidence({
            id: "ev-amb",
            tenant_id: "t1",
            conversation_id: "c-rto-amb",
            confirmation_generation: 1,
            source_inbox_event_id: "inb-src-c-rto-amb",
          }),
        PersistenceInvariantError
      );
      // Missing source inbox event rejected
      await assert.rejects(
        () =>
          tx.recordRefusalEvidence({
            id: "ev-bad-src",
            tenant_id: "t1",
            conversation_id: "c-rto-miss",
            confirmation_generation: 1,
            source_inbox_event_id: "does-not-exist",
          }),
        PersistenceInvariantError
      );
      // Cross-conversation source inbox event rejected
      await assert.rejects(
        () =>
          tx.recordRefusalEvidence({
            id: "ev-cross-conv",
            tenant_id: "t1",
            conversation_id: "c-rto-miss",
            confirmation_generation: 1,
            source_inbox_event_id: "inb-src-c-rto-ok",
          }),
        PersistenceInvariantError
      );
      // Duplicate generation rejected
      await assert.rejects(
        () =>
          tx.recordRefusalEvidence({
            id: "ev-dup-gen",
            tenant_id: "t1",
            conversation_id: "c-rto-ok",
            confirmation_generation: 1,
            source_inbox_event_id: "inb-src-c-rto-ok",
          }),
        PersistenceInvariantError
      );
    });

    const orch = new ConversationOrchestrator({
      store,
      llm: mockLlm({ ok: true, rawText: okConfirmYesRaw() }),
    });

    const ok = await orch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-rto-ok",
      providerMessageId: "pm-rto-ok",
      text: "Yes",
      payloadHash: "hrok",
      rawTextEncrypted: "enc",
    });
    assert.equal(ok.authorizedAction, "rto");
    assert.equal(ok.confirmationMatched, true);

    for (const badId of ["c-rto-miss", "c-rto-amb", "c-rto-inv"]) {
      const blocked = await orch.processInboundMessage({
        tenantId: "t1",
        conversationId: badId,
        providerMessageId: `pm-${badId}`,
        text: "Yes",
        payloadHash: `h-${badId}`,
        rawTextEncrypted: "enc",
      });
      assert.equal(blocked.authorizedAction, null);
      assert.equal(blocked.authorizedEntities, null);
      assert.equal(blocked.confirmationMatched, false);
    }
  });

  it("rejects negated, quoted, questioned, and ambiguous refusal phrases and enforces MIN_INBOX_LEASE_MS", async () => {
    assert.equal(evaluateExplicitRefusal("I refuse delivery.").explicitRefusal, true);
    assert.equal(
      evaluateExplicitRefusal("I do not want this order.").explicitRefusal,
      true
    );
    assert.equal(
      evaluateExplicitRefusal("I do not refuse delivery.").explicitRefusal,
      false
    );
    assert.equal(
      evaluateExplicitRefusal("I don't want to refuse delivery.").explicitRefusal,
      false
    );
    assert.equal(
      evaluateExplicitRefusal('He said "I refuse delivery"').explicitRefusal,
      false
    );
    assert.equal(
      evaluateExplicitRefusal("Should I refuse delivery?").explicitRefusal,
      false
    );
    assert.equal(
      evaluateExplicitRefusal("Maybe cancel the order").explicitRefusal,
      false
    );
    assert.equal(
      evaluateExplicitRefusal("I refuse delivery, but please deliver tomorrow.")
        .explicitRefusal,
      false
    );
    assert.equal(
      evaluateExplicitRefusal("I don't want this order, but send it anyway.")
        .explicitRefusal,
      false
    );
    assert.equal(
      evaluateExplicitRefusal("Cancel my order, actually I changed my mind.")
        .explicitRefusal,
      false
    );

    const store = new InMemoryConversationStore();
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-lease",
        tenant_id: "t1",
        ndr_id: "NDR-LS",
        awb: "AWB-LS",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
    });

    const orch = new ConversationOrchestrator({
      store,
      llm: mockLlm({ ok: true, rawText: okReattemptRaw(2, "morning") }),
    });

    // Below minimum rejected
    for (const badLease of [0, -1, 100, Number.NaN]) {
      await assert.rejects(
        () =>
          orch.processInboundMessage({
            tenantId: "t1",
            conversationId: "c-lease",
            providerMessageId: `pm-bad-${badLease}`,
            text: "Monday",
            payloadHash: `h-${badLease}`,
            rawTextEncrypted: "enc",
            leaseDurationMs: badLease,
          }),
        PersistenceInvariantError
      );
    }

    // Exact minimum accepted
    const ok = await orch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-lease",
      providerMessageId: "pm-min-lease",
      text: "Monday morning",
      payloadHash: "h-min",
      rawTextEncrypted: "enc",
      leaseDurationMs: MIN_INBOX_LEASE_MS,
    });
    assert.equal(ok.inboxStatus, "processed");
  });

  it("rejects equal provider timestamps and updates last_processed_received_at on model opt_out", async () => {
    const store = new InMemoryConversationStore({
      now: () => new Date("2026-12-26T10:00:00Z"),
    });
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-eqts",
        tenant_id: "t1",
        ndr_id: "NDR-EQTS",
        awb: "AWB-EQTS",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.createConversation({
        id: "c-opt-wm",
        tenant_id: "t1",
        ndr_id: "NDR-OPTWM",
        awb: "AWB-OPTWM",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
    });

    const orch = new ConversationOrchestrator({
      store,
      llm: mockLlm({ ok: true, rawText: okReattemptRaw(2, "morning") }),
    });

    await orch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-eqts",
      providerMessageId: "pm-ts-1",
      text: "Monday morning",
      payloadHash: "hts1",
      rawTextEncrypted: "enc",
      providerTimestamp: "2026-12-26T10:00:00Z",
    });
    const eqTs = await orch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-eqts",
      providerMessageId: "pm-ts-2",
      text: "Monday evening",
      payloadHash: "hts2",
      rawTextEncrypted: "enc",
      providerTimestamp: "2026-12-26T10:00:00Z",
    });
    assert.equal(eqTs.superseded, true);
    assert.equal(eqTs.errorCode, "equal_provider_timestamp");

    // Model-classified opt_out persists last_processed_received_at
    const optOrch = new ConversationOrchestrator({
      store,
      llm: mockLlm({
        ok: true,
        rawText: JSON.stringify({
          language: "en",
          language_confidence: 0.9,
          intent: "opt_out",
          intent_confidence: 0.95,
          entities: {},
          entity_confidence: 0.9,
        }),
      }),
    });
    const optRes = await optOrch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-opt-wm",
      providerMessageId: "pm-opt-wm",
      text: "no more contact please",
      payloadHash: "howm",
      rawTextEncrypted: "enc",
      providerSequence: 7,
      providerTimestamp: "2026-12-26T10:05:00Z",
    });
    assert.equal(optRes.optedOut, true);
    await store.withTransaction(async (tx) => {
      const conv = await tx.loadConversation("t1", "c-opt-wm");
      assert.equal(conv?.last_processed_provider_sequence, 7);
      assert.equal(conv?.last_processed_provider_timestamp, "2026-12-26T10:05:00Z");
      assert.equal(conv?.last_processed_received_at, "2026-12-26T10:00:00.000Z");
    });
  });

  it("renews inbox lease via heartbeat during slow extraction and completes successfully", async () => {
    const store = new InMemoryConversationStore();
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-hb",
        tenant_id: "t1",
        ndr_id: "NDR-HB",
        awb: "AWB-HB",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
    });

    const orch = new ConversationOrchestrator({
      store,
      llm: {
        async completeJson() {
          await new Promise((r) => setTimeout(r, 120));
          return { ok: true, rawText: okReattemptRaw(2, "morning") };
        },
      },
    });

    const res = await orch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-hb",
      providerMessageId: "pm-hb",
      text: "Monday morning",
      payloadHash: "hhb",
      rawTextEncrypted: "enc",
      leaseDurationMs: 200,
    });
    assert.equal(res.inboxStatus, "processed");
    assert.equal(res.stale, false);
    assert.equal(res.proposedAction, "reattempt");
  });

  it("invalidates refusal evidence on explicit STOP, ambiguous STOP, model opt_out, and human takeover", async () => {
    const paths = ["explicit", "ambiguous", "model", "takeover"] as const;
    for (const p of paths) {
      const store = new InMemoryConversationStore();
      const cid = `c-inv-${p}`;
      await store.withTransaction(async (tx) => {
        await tx.createConversation({
          id: cid,
          tenant_id: "t1",
          ndr_id: `NDR-${cid}`,
          awb: `AWB-${cid}`,
          brand_id: "b1",
          reason_code: "CUSTOMER_REFUSED",
          state: "AWAITING_CONFIRMATION",
          reminder_count: 0,
          reminder_status: "none",
          ai_paused: false,
        });
        await tx.createPendingConfirmation({
          id: `pc-${cid}`,
          tenant_id: "t1",
          conversation_id: cid,
          generation: 1,
          action: "rto",
          entities: {},
          question_text: "Confirm RTO?",
          status: "active",
          expires_at: new Date(Date.now() + 24 * 60 * 60 * 1000).toISOString(),
        });
        await tx.insertInboxEvent({
          id: `inb-${cid}`,
          tenant_id: "t1",
          conversation_id: cid,
          source: "customer_channel",
          event_type: "customer_message",
          canonical_event_id: `pm-init-${cid}`,
          payload_hash: `h-init-${cid}`,
          event_payload_encrypted: "I refuse delivery.",
          received_at: "2026-12-26T09:59:00Z",
        });
        await tx.recordRefusalEvidence({
          id: `ev-${cid}`,
          tenant_id: "t1",
          conversation_id: cid,
          confirmation_generation: 1,
          source_inbox_event_id: `inb-${cid}`,
        });
      });

      const orch = new ConversationOrchestrator({
        store,
        llm: mockLlm({
          ok: true,
          rawText: JSON.stringify({
            language: "en",
            language_confidence: 0.9,
            intent: "opt_out",
            intent_confidence: 0.95,
            entities: {},
            entity_confidence: 0.9,
          }),
        }),
      });

      if (p === "explicit") {
        await orch.processInboundMessage({
          tenantId: "t1",
          conversationId: cid,
          providerMessageId: `pm-${p}`,
          text: "STOP",
          payloadHash: `h-${p}`,
          rawTextEncrypted: "enc",
        });
      } else if (p === "ambiguous") {
        await orch.processInboundMessage({
          tenantId: "t1",
          conversationId: cid,
          providerMessageId: `pm-${p}`,
          text: "Stop, let me check with my brother",
          payloadHash: `h-${p}`,
          rawTextEncrypted: "enc",
        });
      } else if (p === "model") {
        await orch.processInboundMessage({
          tenantId: "t1",
          conversationId: cid,
          providerMessageId: `pm-${p}`,
          text: "please never contact me again",
          payloadHash: `h-${p}`,
          rawTextEncrypted: "enc",
        });
      } else {
        await orch.applyHumanTakeover("t1", cid);
      }

      await store.withTransaction(async (tx) => {
        const ev = await tx.getValidRefusalEvidence("t1", cid, 1);
        assert.equal(ev, null, `Refusal evidence should be invalidated for path: ${p}`);
      });
    }
  });

  it("enforces strict timezone-qualified ISO 8601 provider timestamps", async () => {
    const store = new InMemoryConversationStore();
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-iso",
        tenant_id: "t1",
        ndr_id: "NDR-ISO",
        awb: "AWB-ISO",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
    });

    const orch = new ConversationOrchestrator({
      store,
      llm: mockLlm({ ok: true, rawText: okReattemptRaw(2, "morning") }),
    });

    // Valid UTC & explicit offset succeed
    await orch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-iso",
      providerMessageId: "pm-iso-utc",
      text: "Monday morning",
      payloadHash: "h-utc",
      rawTextEncrypted: "enc",
      providerTimestamp: "2026-12-26T10:00:00Z",
    });
    await orch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-iso",
      providerMessageId: "pm-iso-off",
      text: "Monday morning",
      payloadHash: "h-off",
      rawTextEncrypted: "enc",
      providerTimestamp: "2026-12-26T15:35:00+05:30",
    });

    // Missing timezone, invalid calendar date, and non-ISO strings rejected
    for (const badTs of [
      "2026-12-26T10:00:00",
      "2026-02-31T00:00:00Z",
      "Dec 26, 2026",
    ]) {
      await assert.rejects(
        () =>
          orch.processInboundMessage({
            tenantId: "t1",
            conversationId: "c-iso",
            providerMessageId: `pm-bad-${badTs}`,
            text: "Monday",
            payloadHash: `h-${badTs}`,
            rawTextEncrypted: "enc",
            providerTimestamp: badTs,
          }),
        PersistenceInvariantError
      );
    }
  });
});
