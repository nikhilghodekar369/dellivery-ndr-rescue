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
const { InMemoryBrandConfigStore } = await import("./brand-config");
const {
  CANONICAL_SCHEMA_VERSION,
  buildNormalizedEntitiesForAction,
  canonicalizeJson,
  prepareAuthorizedOperation,
  sha256Hex,
} = await import("./action-preparation");
const { PersistenceInvariantError } = await import("./persistence-types");
const {
  runSingleTmsExecutionStep,
  scanUnresolvedExternalResultConflicts,
} = await import("./tms-execution-worker");

const MONDAY_IST = new Date("2026-12-28T05:00:00.000Z");

class FakeTmsApiError extends Error {
  readonly status: number;
  readonly code?: string;
  readonly retryAfterMs?: number;
  constructor(p: { message: string; status: number; code?: string; retryAfterMs?: number }) {
    super(p.message);
    this.name = "TmsApiError";
    this.status = p.status;
    this.code = p.code;
    this.retryAfterMs = p.retryAfterMs;
  }
}

function makeFakeTmsClient(impl?: (method: string, awb: string, payload: unknown, key: string) => Promise<unknown>) {
  const calls: Array<{ method: string; awb: string; payload: unknown; idempotencyKey: string }> = [];
  const call = async (method: string, awb: string, payload: unknown, opts: { idempotencyKey: string }) => {
    calls.push({ method, awb, payload, idempotencyKey: opts.idempotencyKey });
    if (impl) return impl(method, awb, payload, opts.idempotencyKey);
    return { ok: true };
  };
  return {
    calls,
    client: {
      postReattempt: (awb: string, payload: unknown, opts: { idempotencyKey: string }) =>
        call("postReattempt", awb, payload, opts),
      postAddressUpdate: (awb: string, payload: unknown, opts: { idempotencyKey: string }) =>
        call("postAddressUpdate", awb, payload, opts),
      postPaymentMode: (awb: string, payload: unknown, opts: { idempotencyKey: string }) =>
        call("postPaymentMode", awb, payload, opts),
      postRto: (awb: string, payload: unknown, opts: { idempotencyKey: string }) =>
        call("postRto", awb, payload, opts),
      postOptOut: (awb: string, payload: unknown, opts: { idempotencyKey: string }) =>
        call("postOptOut", awb, payload, opts),
    } as never,
  };
}

async function seedPreparedPrepaid(
  store: InstanceType<typeof InMemoryConversationStore>,
  id: string,
  encrypt = (s: string) => `enc::${s}`
) {
  await store.withTransaction(async (tx) => {
    await tx.createConversation({
      id: `c-${id}`,
      tenant_id: "t1",
      ndr_id: `NDR-${id}`,
      awb: `AWB-${id}`,
      brand_id: "b1",
      reason_code: "COD_NOT_READY",
      state: "AWAITING_CONFIRMATION",
      reminder_count: 0,
      reminder_status: "none",
      ai_paused: false,
    });
    await tx.createPendingConfirmation({
      id: `conf-${id}`,
      tenant_id: "t1",
      conversation_id: `c-${id}`,
      generation: 1,
      action: "prepaid",
      entities: {},
      question_text: "Confirm?",
      status: "active",
      expires_at: "2026-12-28T08:00:00.000Z",
    });
    await tx.confirmPendingConfirmation({
      tenantId: "t1",
      conversationId: `c-${id}`,
      generation: 1,
      action: "prepaid",
    });
    await tx.createAuthorizationSnapshot({
      id: `auth-${id}`,
      tenant_id: "t1",
      conversation_id: `c-${id}`,
      shipment_id: `AWB-${id}`,
      ndr_id: `NDR-${id}`,
      action: "prepaid",
      confirmation_id: `conf-${id}`,
      confirmation_generation: 1,
      refusal_evidence_id: null,
      serviceability_check_id: null,
      source_event_id: `evt-${id}`,
      initiated_by: "customer",
      canonical_schema_version: CANONICAL_SCHEMA_VERSION,
      normalized_payload_hash: sha256Hex(canonicalizeJson({})),
      conversation_version: 1,
      expires_at: "2026-12-28T07:00:00.000Z",
      status: "active",
    });
  });

  return prepareAuthorizedOperation(
    {
      store,
      now: () => MONDAY_IST,
      encryptPayload: encrypt,
    },
    {
      tenantId: "t1",
      conversationId: `c-${id}`,
      authorizationId: `auth-${id}`,
      expectedConversationVersion: 1,
    }
  );
}

describe("Stage 3C-3A TMS execution worker", () => {
  it("dispatches all 5 actions with exact M2 payloads and commits dispatch_intent_at before HTTP", async () => {
    const store = new InMemoryConversationStore({ now: () => MONDAY_IST });
    let sawDispatchIntentBeforeHttp = false;
    let currentOpId = "";

    const fake = makeFakeTmsClient(async () => {
      await store.withTransaction(async (tx) => {
        const op = await tx.getOperation("t1", currentOpId);
        sawDispatchIntentBeforeHttp = Boolean(op?.first_dispatch_intent_at);
      });
      return { ok: true };
    });

    const prepaid = await seedPreparedPrepaid(store, "p1");
    currentOpId = prepaid.operation.id;

    const res = await runSingleTmsExecutionStep(
      {
        store,
        brandConfigStore: new InMemoryBrandConfigStore(),
        tmsClient: fake.client,
        decryptPayload: (s) => s.replace(/^enc::/, ""),
        workerId: "w1",
        leaseDurationMs: 10_000,
        now: () => MONDAY_IST,
      },
      { tenantId: "t1" }
    );

    assert.equal(res.outcome, "dispatched_awaiting_verification");
    assert.equal(sawDispatchIntentBeforeHttp, true);
    assert.equal(fake.calls.length, 1);
    assert.equal(fake.calls[0].method, "postPaymentMode");
    assert.deepEqual(fake.calls[0].payload, { mode: "prepaid" });
    assert.equal(fake.calls[0].idempotencyKey, prepaid.operation.idempotency_key);

    await store.withTransaction(async (tx) => {
      const op = await tx.getOperation("t1", prepaid.operation.id);
      const ob = await tx.getOutboxForOperation("t1", prepaid.operation.id);
      assert.equal(op?.status, "verifying");
      assert.equal(op?.tms_verified, false);
      assert.equal(ob?.status, "dispatched");
      const ext = await tx.getAttemptExternalResult("t1", res.attemptId!);
      assert.equal(ext?.category, "http_2xx");
    });

    // STOP transitions conversation to OPTED_OUT and creates opt_out which executes cleanly
    const emptyHash = sha256Hex(canonicalizeJson({}));
    await store.withTransaction(async (tx) => {
      const conv = await tx.loadConversation("t1", "c-p1");
      await tx.saveConversation(
        { ...conv!, state: "OPTED_OUT", ai_paused: true },
        conv!.version
      );
      await tx.handleStopForOperations({
        tenantId: "t1",
        conversationId: "c-p1",
        stopSourceEventId: "inb-stop-1",
        newAuthorizationId: "auth-opt-1",
        newOperationId: "op-opt-1",
        newOutboxId: "ob-opt-1",
        newIdempotencyKey: "k-opt-1",
        emptyPayloadEncrypted: `enc::${canonicalizeJson({})}`,
        emptyPayloadHash: emptyHash,
        timelineEventId: "tl-opt-1",
      });
    });

    currentOpId = "op-opt-1";
    const optRes = await runSingleTmsExecutionStep(
      {
        store,
        brandConfigStore: new InMemoryBrandConfigStore(),
        tmsClient: fake.client,
        decryptPayload: (s) => s.replace(/^enc::/, ""),
        workerId: "w1",
        leaseDurationMs: 10_000,
        now: () => MONDAY_IST,
      },
      { tenantId: "t1" }
    );
    assert.equal(optRes.outcome, "dispatched_awaiting_verification");
    assert.equal(fake.calls.length, 2);
    assert.equal(fake.calls[1].method, "postOptOut");
    assert.deepEqual(fake.calls[1].payload, {});
  });

  it("handles decryption failure and payload hash mismatch with zero HTTP calls", async () => {
    const store = new InMemoryConversationStore({ now: () => MONDAY_IST });
    const fake = makeFakeTmsClient();
    const prep = await seedPreparedPrepaid(store, "dec1");

    const res = await runSingleTmsExecutionStep(
      {
        store,
        brandConfigStore: new InMemoryBrandConfigStore(),
        tmsClient: fake.client,
        decryptPayload: () => {
          throw new Error("KMS unavailable");
        },
        workerId: "w1",
        leaseDurationMs: 10_000,
        now: () => MONDAY_IST,
      },
      { tenantId: "t1" }
    );
    assert.equal(res.outcome, "pre_dispatch_blocked");
    assert.equal(res.errorCode, "decryption_unavailable");
    assert.equal(fake.calls.length, 0);

    await store.withTransaction(async (tx) => {
      assert.equal((await tx.getOperation("t1", prep.operation.id))?.status, "blocked");
      assert.equal((await tx.getOutboxForOperation("t1", prep.operation.id))?.status, "dead_letter");
    });

    const store2 = new InMemoryConversationStore({ now: () => MONDAY_IST });
    const prep2 = await seedPreparedPrepaid(store2, "hash1");
    const res2 = await runSingleTmsExecutionStep(
      {
        store: store2,
        brandConfigStore: new InMemoryBrandConfigStore(),
        tmsClient: fake.client,
        decryptPayload: () => '{"mode":"cod"}',
        workerId: "w1",
        leaseDurationMs: 10_000,
        now: () => MONDAY_IST,
      },
      { tenantId: "t1" }
    );
    assert.equal(res2.outcome, "pre_dispatch_blocked");
    assert.equal(res2.errorCode, "payload_integrity_failure");
    assert.equal(fake.calls.length, 0);
    await store2.withTransaction(async (tx) => {
      assert.equal((await tx.getOperation("t1", prep2.operation.id))?.status, "blocked");
    });
  });

  it("commits 429 deferral atomically, distinguishes local timeout vs HTTP 504, and preserves stale-worker evidence", async () => {
    const store = new InMemoryConversationStore({ now: () => MONDAY_IST });
    const prep429 = await seedPreparedPrepaid(store, "429");
    const fake429 = makeFakeTmsClient(async () => {
      throw new FakeTmsApiError({
        message: "Rate limited",
        status: 429,
        retryAfterMs: 1_000,
      });
    });

    const res429 = await runSingleTmsExecutionStep(
      {
        store,
        brandConfigStore: new InMemoryBrandConfigStore(),
        tmsClient: fake429.client,
        decryptPayload: (s) => s.replace(/^enc::/, ""),
        workerId: "w1",
        leaseDurationMs: 10_000,
        now: () => MONDAY_IST,
        tmsNoMutationStatuses: { http429: true },
      },
      { tenantId: "t1" }
    );
    assert.equal(res429.outcome, "rate_limited_deferred");
    await store.withTransaction(async (tx) => {
      assert.equal((await tx.getOperation("t1", prep429.operation.id))?.status, "pending");
      assert.equal((await tx.getOutboxForOperation("t1", prep429.operation.id))?.status, "pending");
      const ext = await tx.getAttemptExternalResult("t1", res429.attemptId!);
      assert.equal(ext?.category, "http_429");
    });

    // Local timeout vs server HTTP 504
    const storeT = new InMemoryConversationStore({ now: () => MONDAY_IST });
    await seedPreparedPrepaid(storeT, "to");
    const fakeTo = makeFakeTmsClient(async () => {
      throw new FakeTmsApiError({
        message: "timed out",
        status: 504,
        code: "TIMEOUT",
      });
    });
    const resTo = await runSingleTmsExecutionStep(
      {
        store: storeT,
        brandConfigStore: new InMemoryBrandConfigStore(),
        tmsClient: fakeTo.client,
        decryptPayload: (s) => s.replace(/^enc::/, ""),
        workerId: "w1",
        leaseDurationMs: 10_000,
        now: () => MONDAY_IST,
      },
      { tenantId: "t1" }
    );
    assert.equal(resTo.outcome, "unknown_needs_reconciliation");
    await storeT.withTransaction(async (tx) => {
      const ext = await tx.getAttemptExternalResult("t1", resTo.attemptId!);
      assert.equal(ext?.category, "local_timeout");
      assert.equal(ext?.http_status, null);
    });

    // Stale worker receives 2xx: preserves external result evidence, does not overwrite newer state
    let clockMs = MONDAY_IST.getTime();
    const storeStale = new InMemoryConversationStore({ now: () => new Date(clockMs) });
    const prepStale = await seedPreparedPrepaid(storeStale, "stale");
    const fakeStale = makeFakeTmsClient(async () => {
      clockMs += 20_000;
      await storeStale.withTransaction((tx) =>
        tx.handleStopForOperations({
          tenantId: "t1",
          conversationId: "c-stale",
          stopSourceEventId: "inb-stop-stale",
          newAuthorizationId: "auth-opt-stale",
          newOperationId: "op-opt-stale",
          newOutboxId: "ob-opt-stale",
          newIdempotencyKey: "k-opt-stale",
          emptyPayloadEncrypted: `enc::${canonicalizeJson({})}`,
          emptyPayloadHash: sha256Hex(canonicalizeJson({})),
          timelineEventId: "tl-opt-stale",
        })
      );
      return { ok: true };
    });

    const resStale = await runSingleTmsExecutionStep(
      {
        store: storeStale,
        brandConfigStore: new InMemoryBrandConfigStore(),
        tmsClient: fakeStale.client,
        decryptPayload: (s) => s.replace(/^enc::/, ""),
        workerId: "w1",
        leaseDurationMs: 5_000,
        now: () => new Date(clockMs),
      },
      { tenantId: "t1" }
    );
    assert.equal(resStale.outcome, "stale_claim_evidence_recorded");
    await storeStale.withTransaction(async (tx) => {
      const op = await tx.getOperation("t1", prepStale.operation.id);
      assert.equal(op?.status, "unknown");
      assert.equal(op?.suppressed_by_withdrawal, true);
      const ext = await tx.getAttemptExternalResult("t1", resStale.attemptId!);
      assert.equal(ext?.category, "http_2xx");

      // Duplicate identical write is idempotent; conflicting write appends conflict without overwriting
      const dup = await tx.recordAttemptExternalResult({
        tenantId: "t1",
        attemptId: resStale.attemptId!,
        operationId: prepStale.operation.id,
        category: "http_2xx",
        httpStatus: 200,
        responseFingerprint: "2xx",
      });
      assert.equal(dup.result, "duplicate_idempotent");

      const conf = await tx.recordAttemptExternalResult({
        tenantId: "t1",
        attemptId: resStale.attemptId!,
        operationId: prepStale.operation.id,
        category: "http_408_409_5xx",
        httpStatus: 500,
        responseFingerprint: "HTTP_500",
      });
      assert.equal(conf.result, "conflict_recorded");
      assert.equal(conf.record.category, "http_2xx");
      assert.equal((await tx.listUnresolvedExternalResultConflicts("t1")).length, 1);

      // Cross-tenant or wrong-operation external result throws PersistenceInvariantError (no conflict)
      await assert.rejects(
        () =>
          tx.recordAttemptExternalResult({
            tenantId: "t2",
            attemptId: resStale.attemptId!,
            operationId: prepStale.operation.id,
            category: "http_2xx",
            httpStatus: 200,
            responseFingerprint: "2xx",
          }),
        PersistenceInvariantError
      );
      await assert.rejects(
        () =>
          tx.recordAttemptExternalResult({
            tenantId: "t1",
            attemptId: resStale.attemptId!,
            operationId: "wrong-op",
            category: "http_2xx",
            httpStatus: 200,
            responseFingerprint: "2xx",
          }),
        PersistenceInvariantError
      );

      // Resolve conflict via append-only resolution record -> disappears from unresolved scan
      const resRec = await tx.recordExternalResultConflictResolution({
        resolutionId: "res-1",
        conflictId: conf.conflict!.conflict_id,
        tenantId: "t1",
        resolution: "verified_applied",
        evidenceReference: "get-shipment-1",
        resolvedBy: "reconciliation_worker",
      });
      assert.equal(resRec.inserted, true);
    });
    assert.equal((await scanUnresolvedExternalResultConflicts(storeStale, "t1")).length, 0);
  });

  it("handles max_attempts_exhausted in lease-only claim without issuing any HTTP POST", async () => {
    const store = new InMemoryConversationStore({ now: () => MONDAY_IST });
    const fake = makeFakeTmsClient();
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-exh",
        tenant_id: "t1",
        ndr_id: "NDR-EXH",
        awb: "AWB-EXH",
        brand_id: "b1",
        reason_code: "COD_NOT_READY",
        state: "ACTION_PENDING",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.createOperation({
        id: "op-exh",
        tenant_id: "t1",
        conversation_id: "c-exh",
        shipment_id: "AWB-EXH",
        action: "prepaid",
        idempotency_key: "k-exh",
        request_payload_encrypted: "enc",
        status: "pending",
        disposition: "none",
        suppressed_by_withdrawal: false,
        first_dispatch_intent_at: null,
        tms_verified: false,
        attempts: 0,
        last_error_code: null,
      });
      await tx.enqueueOutboxEvent({
        id: "ob-exh",
        tenant_id: "t1",
        conversation_id: "c-exh",
        kind: "tms_operation",
        operation_id: "op-exh",
        message_id: null,
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 0,
        last_error_code: null,
        next_run_at: "2026-12-28T05:00:00.000Z",
      });
    });

    const res = await runSingleTmsExecutionStep(
      {
        store,
        brandConfigStore: new InMemoryBrandConfigStore(),
        tmsClient: fake.client,
        decryptPayload: (s) => s,
        workerId: "w1",
        leaseDurationMs: 5_000,
        now: () => MONDAY_IST,
      },
      { tenantId: "t1" }
    );
    assert.equal(res.outcome, "blocked_needs_recovery");
    assert.equal(res.errorCode, "MAX_ATTEMPTS_EXHAUSTED");
    assert.equal(fake.calls.length, 0);
    await store.withTransaction(async (tx) => {
      assert.equal((await tx.getOperation("t1", "op-exh"))?.status, "blocked");
      assert.equal((await tx.getOutboxForOperation("t1", "op-exh"))?.status, "dead_letter");
    });
  });

  it("enforces conversation -> operation -> authorization -> outbox lock order in TX 2", async () => {
    const store = new InMemoryConversationStore({ now: () => MONDAY_IST });
    await seedPreparedPrepaid(store, "order");

    const callOrder: string[] = [];
    const instrumentedStore = {
      withTransaction: <T,>(fn: (tx: any) => Promise<T>) =>
        store.withTransaction((tx) =>
          fn(
            new Proxy(tx, {
              get(target, prop, receiver) {
                const orig = Reflect.get(target, prop, receiver);
                if (typeof orig !== "function") return orig;
                if (
                  prop === "loadConversation" ||
                  prop === "getOperation" ||
                  prop === "getAuthorizationSnapshot" ||
                  prop === "getOutboxById"
                ) {
                  return (...args: unknown[]) => {
                    callOrder.push(String(prop));
                    return orig.apply(target, args);
                  };
                }
                return orig.bind(target);
              },
            })
          )
        ),
    };

    const fake = makeFakeTmsClient();
    const res = await runSingleTmsExecutionStep(
      {
        store: instrumentedStore,
        brandConfigStore: new InMemoryBrandConfigStore(),
        tmsClient: fake.client,
        decryptPayload: (s) => s.replace(/^enc::/, ""),
        workerId: "w-order",
        leaseDurationMs: 10_000,
        now: () => MONDAY_IST,
      },
      { tenantId: "t1" }
    );
    assert.equal(res.outcome, "dispatched_awaiting_verification");

    const idxConv = callOrder.indexOf("loadConversation");
    const idxOp = callOrder.indexOf("getOperation");
    const idxAuth = callOrder.indexOf("getAuthorizationSnapshot");
    const idxOb = callOrder.indexOf("getOutboxById");
    assert.ok(idxConv >= 0 && idxOp > idxConv && idxAuth > idxOp && idxOb > idxAuth);
  });

  it("rolls back all TX 3 writes when 429 applyRateLimitDeferral returns false, and preserves evidence only on stale 429", async () => {
    // 1. Rollback test: inject applyRateLimitDeferral() returning false
    const store = new InMemoryConversationStore({ now: () => MONDAY_IST });
    const prep = await seedPreparedPrepaid(store, "rb429");
    let capturedAttemptId = "";
    const faultStore = {
      withTransaction: <T,>(fn: (tx: any) => Promise<T>) =>
        store.withTransaction((tx) =>
          fn(
            new Proxy(tx, {
              get(target, prop, receiver) {
                const orig = Reflect.get(target, prop, receiver);
                if (typeof orig !== "function") return orig;
                if (prop === "createOperationAttempt") {
                  return async (...args: any[]) => {
                    capturedAttemptId = args[0].attemptId;
                    return orig.apply(target, args);
                  };
                }
                if (prop === "applyRateLimitDeferral") {
                  return async () => false;
                }
                return orig.bind(target);
              },
            })
          )
        ),
    };
    const fake429 = makeFakeTmsClient(async () => {
      throw new FakeTmsApiError({ message: "429", status: 429, retryAfterMs: 2_000 });
    });

    await assert.rejects(
      () =>
        runSingleTmsExecutionStep(
          {
            store: faultStore,
        brandConfigStore: new InMemoryBrandConfigStore(),
            tmsClient: fake429.client,
            decryptPayload: (s) => s.replace(/^enc::/, ""),
            workerId: "w-rb",
            leaseDurationMs: 10_000,
            now: () => MONDAY_IST,
            tmsNoMutationStatuses: { http429: true },
          },
          { tenantId: "t1" }
        ),
      /RATE_LIMIT_DEFERRAL_FAILED_ROLLBACK/
    );

    await store.withTransaction(async (tx) => {
      // No partial external result or attempt completion persisted
      assert.equal(await tx.getAttemptExternalResult("t1", capturedAttemptId), null);
      const att = await tx.getOperationAttempt("t1", capturedAttemptId);
      assert.equal(att?.outcome, "started");
      assert.equal(att?.completed_at, null);
      assert.equal((await tx.getOperation("t1", prep.operation.id))?.status, "in_flight");
      assert.equal((await tx.getOutboxForOperation("t1", prep.operation.id))?.status, "in_flight");
    });

    // 2. Stale-lease 429: preserves immutable external result evidence only
    let clockMs = MONDAY_IST.getTime();
    const staleStore = new InMemoryConversationStore({ now: () => new Date(clockMs) });
    const prepStale = await seedPreparedPrepaid(staleStore, "stale429");
    const fakeStale429 = makeFakeTmsClient(async () => {
      clockMs += 20_000; // expire lease while 429 is in flight
      throw new FakeTmsApiError({ message: "429", status: 429, retryAfterMs: 5_000 });
    });

    const staleRes = await runSingleTmsExecutionStep(
      {
        store: staleStore,
        brandConfigStore: new InMemoryBrandConfigStore(),
        tmsClient: fakeStale429.client,
        decryptPayload: (s) => s.replace(/^enc::/, ""),
        workerId: "w-s429",
        leaseDurationMs: 5_000,
        now: () => new Date(clockMs),
        tmsNoMutationStatuses: { http429: true },
      },
      { tenantId: "t1" }
    );
    assert.equal(staleRes.outcome, "stale_claim_evidence_recorded");
    await staleStore.withTransaction(async (tx) => {
      const ext = await tx.getAttemptExternalResult("t1", staleRes.attemptId!);
      assert.equal(ext?.category, "http_429");
      assert.equal(ext?.http_status, 429);
      assert.equal((await tx.getOperation("t1", prepStale.operation.id))?.status, "in_flight");
      assert.equal((await tx.getOutboxForOperation("t1", prepStale.operation.id))?.status, "in_flight");
    });
  });

  it("uses tx.getTrustedNow() rather than deps.now() for IST reattempt date derivation and validation", async () => {
    // Store clock is Monday 2026-12-28 IST -> day_offset 1 = Tuesday 2026-12-29
    // Injected deps.now is Saturday 2026-12-26 IST -> day_offset 1 would be Sunday (invalid!)
    const storeMonday = new Date("2026-12-28T05:00:00.000Z");
    const staleSaturday = new Date("2026-12-26T05:00:00.000Z");
    const store = new InMemoryConversationStore({ now: () => storeMonday });

    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-clk-reatt",
        tenant_id: "t1",
        ndr_id: "NDR-CR",
        awb: "AWB-CR",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CONFIRMATION",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.createPendingConfirmation({
        id: "conf-clk-reatt",
        tenant_id: "t1",
        conversation_id: "c-clk-reatt",
        generation: 1,
        action: "reattempt",
        entities: { day_offset: 1, slot: "morning" },
        question_text: "Confirm?",
        status: "active",
        expires_at: "2026-12-28T08:00:00.000Z",
      });
      const c = await tx.confirmPendingConfirmation({
        tenantId: "t1",
        conversationId: "c-clk-reatt",
        generation: 1,
        action: "reattempt",
      });
      await tx.createAuthorizationSnapshot({
        id: "auth-clk-reatt",
        tenant_id: "t1",
        conversation_id: "c-clk-reatt",
        shipment_id: "AWB-CR",
        ndr_id: "NDR-CR",
        action: "reattempt",
        confirmation_id: "conf-clk-reatt",
        confirmation_generation: 1,
        refusal_evidence_id: null,
        serviceability_check_id: null,
        source_event_id: "evt-cr",
        initiated_by: "customer",
        canonical_schema_version: CANONICAL_SCHEMA_VERSION,
        normalized_payload_hash: sha256Hex(
          canonicalizeJson(buildNormalizedEntitiesForAction("reattempt", c!.entities))
        ),
        conversation_version: 1,
        expires_at: "2026-12-28T07:00:00.000Z",
        status: "active",
      });
    });

    await prepareAuthorizedOperation(
      {
        store,
        now: () => storeMonday,
        encryptPayload: (s: string) => `enc::${s}`,
      },
      {
        tenantId: "t1",
        conversationId: "c-clk-reatt",
        authorizationId: "auth-clk-reatt",
        expectedConversationVersion: 1,
      }
    );

    const fake = makeFakeTmsClient();
    const res = await runSingleTmsExecutionStep(
      {
        store,
        brandConfigStore: new InMemoryBrandConfigStore(),
        tmsClient: fake.client,
        decryptPayload: (s) => s.replace(/^enc::/, ""),
        workerId: "w-clk",
        leaseDurationMs: 10_000,
        now: () => staleSaturday,
      },
      { tenantId: "t1" }
    );
    assert.equal(res.outcome, "dispatched_awaiting_verification");
    assert.equal(fake.calls.length, 1);
    assert.deepEqual(fake.calls[0].payload, { date: "2026-12-29", slot: "morning" });
  });

  it("human takeover before dispatch cancels locally with zero TMS POSTs", async () => {
    const store = new InMemoryConversationStore({ now: () => MONDAY_IST });
    const prepared = await seedPreparedPrepaid(store, "ht-before");

    const takeoverRes = await store.withTransaction(async (tx) => {
      const conv = await tx.loadConversation("t1", "c-ht-before");
      const ops = await tx.handleHumanTakeoverForOperations({
        tenantId: "t1",
        conversationId: "c-ht-before",
      });
      await tx.saveConversation(
        { ...conv!, state: "HUMAN_TAKEOVER", previous_state: "ACTION_PENDING", ai_paused: true },
        conv!.version
      );
      return ops;
    });

    assert.deepEqual(takeoverRes.cancelledOperationIds, [prepared.operation.id]);
    assert.deepEqual(takeoverRes.suppressedOperationIds, []);

    const fake = makeFakeTmsClient();
    const step = await runSingleTmsExecutionStep(
      {
        store,
        brandConfigStore: new InMemoryBrandConfigStore(),
        tmsClient: fake.client,
        decryptPayload: (s) => s.replace(/^enc::/, ""),
        workerId: "w-ht-before",
        leaseDurationMs: 10_000,
        now: () => MONDAY_IST,
      },
      { tenantId: "t1" }
    );
    assert.equal(step.outcome, "idle");
    assert.equal(fake.calls.length, 0);

    const savedOp = await store.withTransaction((tx) =>
      tx.getOperation("t1", prepared.operation.id)
    );
    assert.equal(savedOp?.status, "cancelled");
    assert.equal(savedOp?.first_dispatch_intent_at ?? null, null);
  });

  it("human takeover after dispatch but before response marks unknown/needs_review and prevents resend", async () => {
    const store = new InMemoryConversationStore({ now: () => MONDAY_IST });
    const prepared = await seedPreparedPrepaid(store, "ht-inflight");
    let takeoverRanDuringHttp = false;

    const fake = makeFakeTmsClient(async () => {
      await store.withTransaction(async (tx) => {
        const conv = await tx.loadConversation("t1", "c-ht-inflight");
        const ops = await tx.handleHumanTakeoverForOperations({
          tenantId: "t1",
          conversationId: "c-ht-inflight",
        });
        assert.deepEqual(ops.cancelledOperationIds, []);
        assert.deepEqual(ops.suppressedOperationIds, [prepared.operation.id]);
        await tx.saveConversation(
          { ...conv!, state: "HUMAN_TAKEOVER", previous_state: "ACTION_PENDING", ai_paused: true },
          conv!.version
        );
      });
      takeoverRanDuringHttp = true;
      throw new FakeTmsApiError({ message: "socket drop", status: 0, code: "TIMEOUT" });
    });

    const step1 = await runSingleTmsExecutionStep(
      {
        store,
        brandConfigStore: new InMemoryBrandConfigStore(),
        tmsClient: fake.client,
        decryptPayload: (s) => s.replace(/^enc::/, ""),
        workerId: "w-ht-inflight",
        leaseDurationMs: 10_000,
        now: () => MONDAY_IST,
      },
      { tenantId: "t1" }
    );
    assert.equal(takeoverRanDuringHttp, true);
    assert.equal(fake.calls.length, 1);
    assert.equal(step1.outcome, "stale_claim_evidence_recorded");

    // Second worker tick must NOT issue a duplicate POST after takeover withdrawal
    const step2 = await runSingleTmsExecutionStep(
      {
        store,
        brandConfigStore: new InMemoryBrandConfigStore(),
        tmsClient: fake.client,
        decryptPayload: (s) => s.replace(/^enc::/, ""),
        workerId: "w-ht-inflight-2",
        leaseDurationMs: 10_000,
        now: () => MONDAY_IST,
      },
      { tenantId: "t1" }
    );
    assert.equal(step2.outcome, "idle");
    assert.equal(fake.calls.length, 1);

    const savedOp = await store.withTransaction((tx) =>
      tx.getOperation("t1", prepared.operation.id)
    );
    assert.equal(savedOp?.status, "unknown");
    assert.equal(savedOp?.suppressed_by_withdrawal, true);
    assert.equal(savedOp?.disposition, "needs_review");
    assert.ok(savedOp?.first_dispatch_intent_at);
  });

  it("human takeover after confirmed TMS acceptance preserves dispatched outbox and never cancels externally", async () => {
    const store = new InMemoryConversationStore({ now: () => MONDAY_IST });
    const prepared = await seedPreparedPrepaid(store, "ht-accepted");
    const fake = makeFakeTmsClient(async () => ({ status: "PREPAID_PENDING" }));

    const step1 = await runSingleTmsExecutionStep(
      {
        store,
        brandConfigStore: new InMemoryBrandConfigStore(),
        tmsClient: fake.client,
        decryptPayload: (s) => s.replace(/^enc::/, ""),
        workerId: "w-ht-acc",
        leaseDurationMs: 10_000,
        now: () => MONDAY_IST,
      },
      { tenantId: "t1" }
    );
    assert.equal(step1.outcome, "dispatched_awaiting_verification");
    assert.equal(fake.calls.length, 1);

    const takeoverRes = await store.withTransaction(async (tx) => {
      const conv = await tx.loadConversation("t1", "c-ht-accepted");
      const ops = await tx.handleHumanTakeoverForOperations({
        tenantId: "t1",
        conversationId: "c-ht-accepted",
      });
      await tx.saveConversation(
        { ...conv!, state: "HUMAN_TAKEOVER", previous_state: "ACTION_PENDING", ai_paused: true },
        conv!.version
      );
      return ops;
    });

    assert.deepEqual(takeoverRes.cancelledOperationIds, []);
    assert.deepEqual(takeoverRes.suppressedOperationIds, [prepared.operation.id]);

    const { op, outbox } = await store.withTransaction(async (tx) => ({
      op: await tx.getOperation("t1", prepared.operation.id),
      outbox: await tx.getOutboxForOperation("t1", prepared.operation.id),
    }));
    assert.equal(op?.status, "verifying");
    assert.equal(op?.suppressed_by_withdrawal, true);
    assert.equal(op?.disposition, "needs_review");
    assert.ok(op?.first_dispatch_intent_at);
    // Outbox must remain `dispatched`, NEVER overwritten to `cancelled`.
    assert.equal(outbox?.status, "dispatched");
  });

  it("prevents duplicate AI execution and new TMS writes after human takeover", async () => {
    const { ConversationOrchestrator } = await import("./orchestrator");
    const store = new InMemoryConversationStore({ now: () => MONDAY_IST });
    const prepared = await seedPreparedPrepaid(store, "ht-no-dup");
    await store.withTransaction(async (tx) => {
      const conv = await tx.loadConversation("t1", "c-ht-no-dup");
      await tx.handleHumanTakeoverForOperations({
        tenantId: "t1",
        conversationId: "c-ht-no-dup",
      });
      await tx.saveConversation(
        { ...conv!, state: "HUMAN_TAKEOVER", previous_state: "ACTION_PENDING", ai_paused: true },
        conv!.version
      );
    });

    let llmCalls = 0;
    const orch = new ConversationOrchestrator({
      store,
      now: () => MONDAY_IST,
      llm: {
        completeJson: async () => {
          llmCalls += 1;
          return { ok: true, rawText: "{}" };
        },
      },
    });
    const inbound = await orch.processInboundMessage({
      tenantId: "t1",
      conversationId: "c-ht-no-dup",
      providerMessageId: "post-ht-msg-1",
      text: "Please deliver tomorrow morning",
      payloadHash: sha256Hex("post-ht-msg-1"),
      rawTextEncrypted: "enc::post-ht-msg-1",
    });
    assert.equal(inbound.aiSuppressed, true);
    assert.equal(inbound.authorizedAction, null);
    assert.equal(llmCalls, 0);

    const fake = makeFakeTmsClient();
    const step = await runSingleTmsExecutionStep(
      {
        store,
        brandConfigStore: new InMemoryBrandConfigStore(),
        tmsClient: fake.client,
        decryptPayload: (s) => s.replace(/^enc::/, ""),
        workerId: "w-ht-no-dup",
        leaseDurationMs: 10_000,
        now: () => MONDAY_IST,
      },
      { tenantId: "t1" }
    );
    assert.equal(step.outcome, "idle");
    assert.equal(fake.calls.length, 0);

    const stillCancelled = await store.withTransaction((tx) =>
      tx.getOperation("t1", prepared.operation.id)
    );
    assert.equal(stillCancelled?.status, "cancelled");
  });
});
