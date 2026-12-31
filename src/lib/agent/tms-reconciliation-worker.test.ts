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
  canonicalizeJson,
  prepareAuthorizedOperation,
  sha256Hex,
} = await import("./action-preparation");
const { runSingleTmsExecutionStep } = await import("./tms-execution-worker");
const {
  escalateExternalResultConflict,
  evaluateReadBackEvidence,
  reconcileUnresolvedExternalResultConflicts,
  runSingleReconciliationStep,
} = await import("./tms-reconciliation-worker");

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

async function seedDispatchedOperation(
  store: InstanceType<typeof InMemoryConversationStore>,
  id: string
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

  const prep = await prepareAuthorizedOperation(
    { store, now: () => MONDAY_IST, encryptPayload: (s) => `enc::${s}` },
    {
      tenantId: "t1",
      conversationId: `c-${id}`,
      authorizationId: `auth-${id}`,
      expectedConversationVersion: 1,
    }
  );

  // Run Stage 3C-3A worker returning 2xx -> must atomically enqueue reconciliation job
  await runSingleTmsExecutionStep(
    {
      store,
        brandConfigStore: new InMemoryBrandConfigStore(),
      tmsClient: {
        postPaymentMode: async () => ({ ok: true }),
      } as never,
      decryptPayload: (s) => s.replace(/^enc::/, ""),
      workerId: "exec-w1",
      leaseDurationMs: 10_000,
    },
    { tenantId: "t1" }
  );
  return prep;
}

describe("Stage 3C-3B read-only reconciliation worker", () => {
  it("fails closed on all 5 actions (never fabricates verified_applied or not_applied without correlation)", () => {
    const sample = {
      awb: "AWB-1",
      payment_mode: "prepaid",
      opted_out: true,
      status: "rto_requested",
      address: { line1: "12 MG", city: "Pune", pincode: "411001" },
      next_attempt: { date: "2026-12-29", slot: "morning" },
    };

    const pre = evaluateReadBackEvidence({ action: "prepaid", expectedAwb: "AWB-1", response: sample });
    assert.equal(pre.classification, "state_matches_unattributed");

    const opt = evaluateReadBackEvidence({ action: "opt_out", expectedAwb: "AWB-1", response: sample });
    assert.equal(opt.classification, "state_matches_unattributed");

    for (const action of ["address_update", "reattempt"] as const) {
      const ev = evaluateReadBackEvidence({ action, expectedAwb: "AWB-1", response: sample });
      assert.equal(ev.classification, "inconclusive");
    }
    const rtoSample = evaluateReadBackEvidence({ action: "rto", expectedAwb: "AWB-1", response: sample });
    assert.equal(rtoSample.classification, "state_matches_unattributed");

    // Live Wave 1 observed schemas parse to `state_matches_unattributed` (NEVER `verified_applied`).
    const reattLive = evaluateReadBackEvidence({
      action: "reattempt",
      expectedAwb: "AWB-1",
      response: {
        awb: "AWB-1",
        status: "REATTEMPT_SCHEDULED",
        next_attempt: { date: "2026-12-28", slot: "morning" },
      },
    });
    assert.equal(reattLive.classification, "state_matches_unattributed");
    assert.ok(reattLive.evidenceCodes.includes("REATTEMPT_SCHEDULED_NO_CORRELATION"));

    const prepLive = evaluateReadBackEvidence({
      action: "prepaid",
      expectedAwb: "AWB-1",
      response: {
        awb: "AWB-1",
        payment_mode: "PREPAID_PENDING",
        payment_link: "https://pay.dellivery.example/AWB-1",
      },
    });
    assert.equal(prepLive.classification, "state_matches_unattributed");
    assert.ok(prepLive.evidenceCodes.includes("PAYMENT_MODE_PREPAID_PENDING_NO_CORRELATION"));
    assert.ok(prepLive.evidenceCodes.includes("PAYMENT_LINK_PRESENT"));

    const addrLive = evaluateReadBackEvidence({
      action: "address_update",
      expectedAwb: "AWB-1",
      response: {
        awb: "AWB-1",
        address: { line1: "Flat 901", landmark: "Sandbox Park", city: "Hyderabad", pincode: "500034" },
      },
    });
    assert.equal(addrLive.classification, "state_matches_unattributed");
    assert.ok(addrLive.evidenceCodes.includes("ADDRESS_FIELDS_PRESENT_NO_CORRELATION"));

    const rtoLive = evaluateReadBackEvidence({
      action: "rto",
      expectedAwb: "AWB-1",
      response: { awb: "AWB-1", status: "RTO_INITIATED" },
    });
    assert.equal(rtoLive.classification, "state_matches_unattributed");
    assert.ok(rtoLive.evidenceCodes.includes("RTO_STATUS_NO_CORRELATION"));

    assert.equal(
      evaluateReadBackEvidence({ action: "prepaid", expectedAwb: "AWB-1", response: null }).classification,
      "inconclusive"
    );
    assert.equal(
      evaluateReadBackEvidence({ action: "prepaid", expectedAwb: "AWB-WRONG", response: sample }).classification,
      "inconclusive"
    );
  });

  it("enqueues job atomically in Stage 3A TX 3, never mutates TMS outbox, and preserves tms_verified=false", async () => {
    const store = new InMemoryConversationStore({ now: () => MONDAY_IST });
    const prep = await seedDispatchedOperation(store, "r1");

    await store.withTransaction(async (tx) => {
      const job = await tx.getReconciliationJobForOperation("t1", prep.operation.id);
      assert.ok(job);
      assert.equal(job!.status, "verification_pending");
      assert.equal(job!.generation, 1);

      // Duplicate enqueue does not reset or create a second active job
      const dup = await tx.enqueueReconciliationJob({
        id: "recon-dup",
        tenantId: "t1",
        conversationId: `c-r1`,
        operationId: prep.operation.id,
        sourceAttemptId: null,
        sourceKey: "other-key",
      });
      assert.equal(dup.inserted, false);
      assert.equal(dup.job.id, job!.id);
    });

    const res = await runSingleReconciliationStep(
      {
        store,
        tmsClient: {
          getShipment: async () => ({ awb: "AWB-r1", payment_mode: "prepaid" }),
        },
        workerId: "recon-w1",
        leaseDurationMs: 10_000,
        randomFn: () => 0.5,
      },
      { tenantId: "t1" }
    );
    assert.equal(res.outcome, "unknown_inconclusive");
    assert.equal(res.evidenceClassification, "state_matches_unattributed");

    await store.withTransaction(async (tx) => {
      const op = await tx.getOperation("t1", prep.operation.id);
      const ob = await tx.getOutboxForOperation("t1", prep.operation.id);
      // NEVER falsely marked succeeded/verified; NEVER rewrites Stage 3A outbox to sent!
      assert.equal(op?.status, "unknown");
      assert.equal(op?.tms_verified, false);
      assert.equal(ob?.status, "dispatched");
      assert.equal((await tx.listReadBackObservations("t1", prep.operation.id)).length, 1);
    });
  });

  it("handles 429 Retry-After, stale-worker observation preservation, and STOP continuation without POST", async () => {
    let clockMs = MONDAY_IST.getTime();
    const store = new InMemoryConversationStore({ now: () => new Date(clockMs) });
    const prep = await seedDispatchedOperation(store, "429");

    // 1. GET returns 429 with Retry-After -> rescheduled_pending (never shortened)
    const r429 = await runSingleReconciliationStep(
      {
        store,
        tmsClient: {
          getShipment: async () => {
            throw new FakeTmsApiError({ message: "429", status: 429, retryAfterMs: 45_000 });
          },
        },
        workerId: "recon-w1",
        leaseDurationMs: 10_000,
        randomFn: () => 0,
      },
      { tenantId: "t1" }
    );
    assert.equal(r429.outcome, "rescheduled_pending");

    await store.withTransaction(async (tx) => {
      const job = await tx.getReconciliationJobForOperation("t1", prep.operation.id);
      assert.equal(job?.status, "verification_pending");
      assert.equal(Date.parse(job!.next_run_at), clockMs + 45_000);
    });

    // 2. Advance past Retry-After; expire lease mid-GET -> stale observation still recorded
    clockMs += 50_000;
    const rStale = await runSingleReconciliationStep(
      {
        store,
        tmsClient: {
          getShipment: async () => {
            clockMs += 20_000; // expire lease while GET in flight
            return { awb: "AWB-429", payment_mode: "cod" };
          },
        },
        workerId: "recon-w2",
        leaseDurationMs: 5_000,
        randomFn: () => 0,
      },
      { tenantId: "t1" }
    );
    assert.equal(rStale.outcome, "stale_claim_observation_recorded");
    await store.withTransaction(async (tx) => {
      const obs = await tx.listReadBackObservations("t1", prep.operation.id);
      assert.equal(obs.length, 2);
      const job = await tx.getReconciliationJobForOperation("t1", prep.operation.id);
      assert.equal(job?.status, "verifying"); // stale worker did NOT overwrite job status
    });

    // 3. Reclaim after STOP -> continues read-only without clearing suppression flag
    await store.withTransaction((tx) =>
      tx.handleStopForOperations({
        tenantId: "t1",
        conversationId: "c-429",
        stopSourceEventId: "inb-stop-r",
        newAuthorizationId: "auth-opt-r",
        newOperationId: "op-opt-r",
        newOutboxId: "ob-opt-r",
        newIdempotencyKey: "k-opt-r",
        emptyPayloadEncrypted: "enc::{}",
        emptyPayloadHash: sha256Hex("{}"),
        timelineEventId: "tl-opt-r",
      })
    );
    const rAfterStop = await runSingleReconciliationStep(
      {
        store,
        tmsClient: {
          getShipment: async () => ({ awb: "AWB-429", payment_mode: "prepaid" }),
        },
        workerId: "recon-w3",
        leaseDurationMs: 10_000,
        randomFn: () => 0,
      },
      { tenantId: "t1" }
    );
    assert.equal(rAfterStop.outcome, "unknown_inconclusive");
    await store.withTransaction(async (tx) => {
      const op = await tx.getOperation("t1", prep.operation.id);
      assert.equal(op?.suppressed_by_withdrawal, true);
      assert.equal(op?.tms_verified, false);
    });
  });

  it("escalates exhausted read-back budget to needs_review without touching TMS outbox", async () => {
    const store = new InMemoryConversationStore({ now: () => MONDAY_IST });
    const prep = await seedDispatchedOperation(store, "exh");

    // Exhaust read_attempts_started via maxAttempts=1 job override
    await store.withTransaction(async (tx) => {
      const job = await tx.getReconciliationJobForOperation("t1", prep.operation.id);
      assert.ok(job);
    });

    let getCount = 0;
    const deps = {
      store,
      tmsClient: {
        getShipment: async () => {
          getCount += 1;
          throw new FakeTmsApiError({ message: "503", status: 503 });
        },
      },
      workerId: "recon-exh",
      leaseDurationMs: 10_000,
      baseDelayMs: 1,
      maxBackoffMs: 1,
      randomFn: () => 0,
    };

    for (let i = 0; i < 5; i++) {
      await runSingleReconciliationStep(deps, { tenantId: "t1" });
    }
    assert.equal(getCount, 5);
    await store.withTransaction(async (tx) => {
      const job = await tx.getReconciliationJobForOperation("t1", prep.operation.id);
      const op = await tx.getOperation("t1", prep.operation.id);
      const ob = await tx.getOutboxForOperation("t1", prep.operation.id);
      assert.equal(job?.status, "needs_review");
      assert.equal(op?.status, "unknown");
      assert.equal(op?.tms_verified, false);
      assert.equal(ob?.status, "dispatched");
    });
  });

  it("reconciles unresolved Stage 3C-3A conflicts idempotently without auto-resolving on unattributed GET", async () => {
    const store = new InMemoryConversationStore({ now: () => MONDAY_IST });
    const prep = await seedDispatchedOperation(store, "conf");

    let conflictId = "";
    await store.withTransaction(async (tx) => {
      const attempts = await tx.listOperationAttempts("t1", prep.operation.id);
      const conflictRes = await tx.recordAttemptExternalResult({
        tenantId: "t1",
        attemptId: attempts[0].attempt_id,
        operationId: prep.operation.id,
        category: "http_408_409_5xx",
        httpStatus: 500,
        responseFingerprint: "HTTP_500",
      });
      assert.equal(conflictRes.result, "conflict_recorded");
      conflictId = conflictRes.conflict!.conflict_id;
    });

    const scan1 = await reconcileUnresolvedExternalResultConflicts(
      { store },
      { tenantId: "t1" }
    );
    assert.equal(scan1.discovered, 1);
    assert.deepEqual(scan1.conflictIds, [conflictId]);

    // Running again is idempotent (no duplicate active job)
    const scan2 = await reconcileUnresolvedExternalResultConflicts(
      { store },
      { tenantId: "t1" }
    );
    assert.equal(scan2.enqueued, 0);

    // Explicit escalation resolves the conflict record out of unresolved list
    const esc = await escalateExternalResultConflict(
      { store },
      {
        tenantId: "t1",
        conflictId,
        evidenceReference: "manual-review-1",
        resolvedBy: "ops_user",
      }
    );
    assert.equal(esc.inserted, true);
    assert.equal(
      (await reconcileUnresolvedExternalResultConflicts({ store }, { tenantId: "t1" })).discovered,
      0
    );
  });

  it("enforces TX 3 global lock order, handles duplicate/conflicting observations, 401/403 vs 408, and keeps disposition='none' during retries", async () => {
    const store = new InMemoryConversationStore({ now: () => MONDAY_IST });
    const prep = await seedDispatchedOperation(store, "tx3");

    const tx3Order: string[] = [];
    let recordingTx3 = false;
    const instrumentedStore = {
      withTransaction: <T,>(fn: (tx: any) => Promise<T>) =>
        store.withTransaction((tx) =>
          fn(
            new Proxy(tx, {
              get(target, prop, receiver) {
                const orig = Reflect.get(target, prop, receiver);
                if (typeof orig !== "function") return orig;
                if (
                  recordingTx3 &&
                  (prop === "loadConversation" ||
                    prop === "getOperation" ||
                    prop === "getAuthorizationSnapshot" ||
                    prop === "getOutboxForOperation" ||
                    prop === "getReconciliationJob" ||
                    prop === "appendReadBackObservation")
                ) {
                  return (...args: unknown[]) => {
                    tx3Order.push(String(prop));
                    return orig.apply(target, args);
                  };
                }
                return orig.bind(target);
              },
            })
          )
        ),
    };

    const res = await runSingleReconciliationStep(
      {
        store: instrumentedStore,
        tmsClient: {
          getShipment: async () => {
            recordingTx3 = true;
            return { awb: "AWB-tx3", payment_mode: "prepaid" };
          },
        },
        workerId: "recon-ord",
        leaseDurationMs: 10_000,
        randomFn: () => 0,
      },
      { tenantId: "t1" }
    );
    assert.equal(res.outcome, "unknown_inconclusive");
    assert.deepEqual(tx3Order.slice(0, 6), [
      "loadConversation",
      "getOperation",
      "getAuthorizationSnapshot",
      "getOutboxForOperation",
      "getReconciliationJob",
      "appendReadBackObservation",
    ]);
    await store.withTransaction(async (tx) => {
      // Disposition stays "none" while automatic retries continue
      assert.equal((await tx.getOperation("t1", prep.operation.id))?.disposition, "none");
    });

    // Conflicting observation on same observationKey does NOT apply conflicting classification
    const storeConf = new InMemoryConversationStore({ now: () => MONDAY_IST });
    const prepConf = await seedDispatchedOperation(storeConf, "obsconf");
    const wrappedConf = {
      withTransaction: <T,>(fn: (tx: any) => Promise<T>) =>
        storeConf.withTransaction((tx) =>
          fn(
            new Proxy(tx, {
              get(target, prop, receiver) {
                const orig = Reflect.get(target, prop, receiver);
                if (typeof orig !== "function") return orig;
                if (prop === "appendReadBackObservation") {
                  return async (...args: any[]) => ({
                    result: "conflict" as const,
                    record: {
                      id: "orig-obs",
                      evidence_classification: "inconclusive" as const,
                    },
                  });
                }
                return orig.bind(target);
              },
            })
          )
        ),
    };
    const rConf = await runSingleReconciliationStep(
      {
        store: wrappedConf,
        tmsClient: {
          getShipment: async () => ({ awb: "AWB-obsconf", payment_mode: "prepaid" }),
        },
        workerId: "recon-oc",
        leaseDurationMs: 10_000,
        randomFn: () => 0,
      },
      { tenantId: "t1" }
    );
    assert.equal(rConf.outcome, "observation_conflict_escalated");
    await storeConf.withTransaction(async (tx) => {
      const job = await tx.getReconciliationJobForOperation("t1", prepConf.operation.id);
      assert.equal(job?.status, "needs_review");
      assert.equal(job?.last_error_code, "OBSERVATION_INTEGRITY_CONFLICT");
    });

    // HTTP 401/403 escalates immediately without pointless retries
    const storeAuth = new InMemoryConversationStore({ now: () => MONDAY_IST });
    await seedDispatchedOperation(storeAuth, "401");
    const r401 = await runSingleReconciliationStep(
      {
        store: storeAuth,
        tmsClient: {
          getShipment: async () => {
            throw new FakeTmsApiError({ message: "Unauthorized", status: 401 });
          },
        },
        workerId: "recon-401",
        leaseDurationMs: 10_000,
        randomFn: () => 0,
      },
      { tenantId: "t1" }
    );
    assert.equal(r401.outcome, "needs_review");
    assert.equal(r401.errorCode, "GET_AUTH_FAILED_401");

    // HTTP 408 is treated as transient retry
    const store408 = new InMemoryConversationStore({ now: () => MONDAY_IST });
    await seedDispatchedOperation(store408, "408");
    const r408 = await runSingleReconciliationStep(
      {
        store: store408,
        tmsClient: {
          getShipment: async () => {
            throw new FakeTmsApiError({ message: "Request Timeout", status: 408 });
          },
        },
        workerId: "recon-408",
        leaseDurationMs: 10_000,
        randomFn: () => 0,
      },
      { tenantId: "t1" }
    );
    assert.equal(r408.outcome, "rescheduled_pending");
  });

  it("fails closed with zero GET calls on authorization/outbox identity mismatch in TX 2", async () => {
    const store = new InMemoryConversationStore({ now: () => MONDAY_IST });
    const prep = await seedDispatchedOperation(store, "idm");
    let getCalled = false;

    const badAuthStore = {
      withTransaction: <T,>(fn: (tx: any) => Promise<T>) =>
        store.withTransaction((tx) =>
          fn(
            new Proxy(tx, {
              get(target, prop, receiver) {
                const orig = Reflect.get(target, prop, receiver);
                if (typeof orig !== "function") return orig;
                if (prop === "getAuthorizationSnapshot") {
                  return async (...args: any[]) => {
                    const real = await orig.apply(target, args);
                    return real ? { ...real, shipment_id: "AWB-WRONG" } : null;
                  };
                }
                return orig.bind(target);
              },
            })
          )
        ),
    };

    const res = await runSingleReconciliationStep(
      {
        store: badAuthStore,
        tmsClient: {
          getShipment: async () => {
            getCalled = true;
            return { awb: "AWB-idm" };
          },
        },
        workerId: "recon-idm",
        leaseDurationMs: 10_000,
      },
      { tenantId: "t1" }
    );
    assert.equal(res.outcome, "identity_mismatch_escalated");
    assert.equal(getCalled, false);
    await store.withTransaction(async (tx) => {
      const job = await tx.getReconciliationJobForOperation("t1", prep.operation.id);
      assert.equal(job?.status, "needs_review");
      assert.equal(job?.last_error_code, "RECONCILIATION_IDENTITY_MISMATCH");
    });
  });

  it("leaves both job and operation unchanged on CAS mismatch and escalates non-retryable 404 immediately", async () => {
    const store = new InMemoryConversationStore({ now: () => MONDAY_IST });
    const prep = await seedDispatchedOperation(store, "cas");

    await store.withTransaction(async (tx) => {
      const claimRes = await tx.claimReconciliationLeaseOnly({
        tenantId: "t1",
        workerId: "w-cas",
        leaseDurationMs: 10_000,
      });
      assert.equal(claimRes.status, "claimed");
      const jobBefore = await tx.getReconciliationJob("t1", claimRes.job.id);
      const opBefore = await tx.getOperation("t1", prep.operation.id);

      const applied = await tx.applyReconciliationResult({
        tenantId: "t1",
        jobId: claimRes.job.id,
        operationId: prep.operation.id,
        claim: { workerId: "w-cas", leaseToken: claimRes.job.lease_token },
        jobStatus: "needs_review",
        observationId: "obs-cas",
        errorCode: "SHOULD_NOT_APPLY",
        operationUpdate: {
          expectedStatus: "unknown", // actual is "verifying"
          expectedUpdatedAt: opBefore!.updated_at,
          status: "unknown",
          verificationStatus: "inconclusive",
          tmsVerified: false,
          disposition: "needs_review",
        },
      });
      assert.equal(applied, false);

      // Neither job nor operation was mutated
      const jobAfter = await tx.getReconciliationJob("t1", claimRes.job.id);
      const opAfter = await tx.getOperation("t1", prep.operation.id);
      assert.deepEqual(jobAfter, jobBefore);
      assert.deepEqual(opAfter, opBefore);
    });

    // Non-retryable HTTP 404 escalates immediately to needs_review without retrying
    const store404 = new InMemoryConversationStore({ now: () => MONDAY_IST });
    await seedDispatchedOperation(store404, "404");
    const r404 = await runSingleReconciliationStep(
      {
        store: store404,
        tmsClient: {
          getShipment: async () => {
            throw new FakeTmsApiError({ message: "Not found", status: 404 });
          },
        },
        workerId: "recon-404",
        leaseDurationMs: 10_000,
        randomFn: () => 0,
      },
      { tenantId: "t1" }
    );
    assert.equal(r404.outcome, "needs_review");
    assert.equal(r404.errorCode, "HTTP_404");
  });
});
