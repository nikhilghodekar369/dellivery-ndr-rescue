/**
 * Stage 3C-3B: Read-Only TMS Read-Back Verification & Reconciliation Worker.
 *
 * Non-negotiable invariants:
 * - Dependency interface exposes GET methods ONLY (`Pick<TmsClient, "getShipment">`).
 *   Structurally unable to invoke a business POST.
 * - Live sandbox capability audit (`docs/stage-3c-3b-tms-capability-audit.md`)
 *   confirmed NO operation correlation, NO source freshness/version, NO negative
 *   proof, and NO `address.landmark` field on `GET /v1/shipments/{awb}`.
 *   Therefore, the default capability profile fails closed:
 *     - matching current state without correlation -> `state_matches_unattributed`
 *     - missing/malformed/unconfirmed fields -> `inconclusive`
 *     - never returns false `verified_applied` or `not_applied`.
 * - Never rewrites Stage 3A TMS outbox status (`dispatched` / `unknown`).
 * - Never clears `suppressed_by_withdrawal`.
 * - Local `response_received_at` is kept distinct from TMS `source_updated_at`.
 */

import { randomUUID } from "node:crypto";

import type { TmsApiError, TmsClient } from "../tms/client";
import { canonicalizeJson, sha256Hex } from "./action-preparation";
import type {
  ConversationStore,
  EvidenceClassification,
  LeaseClaim,
  OperationRecord,
  ReadBackObservationRecord,
  ReconciliationStatus,
} from "./persistence-types";

export const DEFAULT_CAPABILITY_PROFILE_VERSION =
  "sandbox-wave1-2026-12-27-fail-closed-v2";

/** GET-only structural boundary: worker cannot call any POST method. */
export type ReadOnlyTmsClient = Pick<TmsClient, "getShipment">;

export interface ReconciliationDeps {
  store: ConversationStore;
  tmsClient: ReadOnlyTmsClient;
  workerId: string;
  leaseDurationMs: number;
  baseDelayMs?: number;
  maxBackoffMs?: number;
  /** Optional deterministic RNG [0, 1) for bounded full-jitter backoff tests. */
  randomFn?: () => number;
  idGen?: () => string;
  /** Optional encryption boundary for minimal evidence projections containing PII. */
  encryptProjection?: (json: string) => string;
}

export type ReconciliationStepOutcome =
  | "idle"
  | "budget_exhausted_needs_review"
  | "verified_applied"
  | "not_applied"
  | "preexisting_satisfied"
  | "rescheduled_pending"
  | "unknown_inconclusive"
  | "needs_review"
  | "duplicate_observation_ignored"
  | "observation_conflict_escalated"
  | "identity_mismatch_escalated"
  | "stale_claim_observation_recorded"
  | "stale_claim_ignored";

export interface ReconciliationStepResult {
  outcome: ReconciliationStepOutcome;
  jobId?: string;
  operationId?: string;
  observationId?: string;
  evidenceClassification?: EvidenceClassification;
  httpStatus?: number | null;
  errorCode?: string | null;
}

export interface EvaluatedReadBack {
  classification: EvidenceClassification;
  evidenceCodes: string[];
  sourceUpdatedAt: string | null;
  sourceVersion: string | null;
}

/**
 * Fail-closed evidence evaluator grounded in live read-only + Wave 1 sandbox audits.
 *
 * Wave 1 confirmed field presence on `GET /v1/shipments/{awb}`:
 * - `status: "REATTEMPT_SCHEDULED"` + `next_attempt: { date, slot }`
 * - `payment_mode: "PREPAID_PENDING"` + `payment_link`
 * - `address: { city, pincode, landmark }`
 * - `opted_out: boolean`
 * - `timeline: [{ at, event, detail }]`
 *
 * HOWEVER, live sandbox responses still omit:
 * - `idempotency_key` / `operation_id` / `request_id` correlation fields
 * - `source_version` / `event_sequence` / `updated_at` freshness fields
 * - documented negative-proof semantics
 *
 * Therefore, this evaluator accurately parses observed display fields into
 * `state_matches_unattributed` when they match expected state, and
 * `inconclusive` otherwise — NEVER fabricating `verified_applied` or `not_applied`.
 */
export function evaluateReadBackEvidence(params: {
  action: OperationRecord["action"];
  expectedAwb: string;
  response: unknown;
}): EvaluatedReadBack {
  if (
    params.response === null ||
    typeof params.response !== "object" ||
    Array.isArray(params.response)
  ) {
    return {
      classification: "inconclusive",
      evidenceCodes: ["MALFORMED_RESPONSE_NOT_OBJECT"],
      sourceUpdatedAt: null,
      sourceVersion: null,
    };
  }
  const body = params.response as Record<string, unknown>;
  if (typeof body.awb !== "string" || body.awb !== params.expectedAwb) {
    return {
      classification: "inconclusive",
      evidenceCodes: ["AWB_MISSING_OR_MISMATCH"],
      sourceUpdatedAt: null,
      sourceVersion: null,
    };
  }

  // No correlation / freshness / negative-proof fields confirmed in live sandbox.
  if (params.action === "opt_out") {
    if (typeof body.opted_out === "boolean" && body.opted_out === true) {
      return {
        classification: "state_matches_unattributed",
        evidenceCodes: ["OPTED_OUT_FLAG_TRUE_NO_CORRELATION"],
        sourceUpdatedAt: null,
        sourceVersion: null,
      };
    }
    return {
      classification: "inconclusive",
      evidenceCodes: ["OPT_OUT_UNCONFIRMED_NO_NEGATIVE_PROOF"],
      sourceUpdatedAt: null,
      sourceVersion: null,
    };
  }

  if (params.action === "prepaid") {
    if (typeof body.payment_mode === "string") {
      if (body.payment_mode === "prepaid") {
        return {
          classification: "state_matches_unattributed",
          evidenceCodes: ["PAYMENT_MODE_PREPAID_NO_CORRELATION"],
          sourceUpdatedAt: null,
          sourceVersion: null,
        };
      }
      if (body.payment_mode === "PREPAID_PENDING") {
        const codes = ["PAYMENT_MODE_PREPAID_PENDING_NO_CORRELATION"];
        if (typeof body.payment_link === "string" && body.payment_link.trim()) {
          codes.push("PAYMENT_LINK_PRESENT");
        }
        return {
          classification: "state_matches_unattributed",
          evidenceCodes: codes,
          sourceUpdatedAt: null,
          sourceVersion: null,
        };
      }
    }
    return {
      classification: "inconclusive",
      evidenceCodes: ["PAYMENT_MODE_UNCONFIRMED_NO_NEGATIVE_PROOF"],
      sourceUpdatedAt: null,
      sourceVersion: null,
    };
  }

  if (params.action === "address_update") {
    const addr =
      body.address && typeof body.address === "object" && !Array.isArray(body.address)
        ? (body.address as Record<string, unknown>)
        : null;
    if (
      addr &&
      typeof addr.pincode === "string" &&
      /^\d{6}$/.test(addr.pincode) &&
      typeof addr.landmark === "string" &&
      addr.landmark.trim().length > 0
    ) {
      return {
        classification: "state_matches_unattributed",
        evidenceCodes: ["ADDRESS_FIELDS_PRESENT_NO_CORRELATION"],
        sourceUpdatedAt: null,
        sourceVersion: null,
      };
    }
    return {
      classification: "inconclusive",
      evidenceCodes: ["ADDRESS_LANDMARK_ABSENT_AND_NO_CORRELATION"],
      sourceUpdatedAt: null,
      sourceVersion: null,
    };
  }

  if (params.action === "reattempt") {
    const na =
      body.next_attempt &&
      typeof body.next_attempt === "object" &&
      !Array.isArray(body.next_attempt)
        ? (body.next_attempt as Record<string, unknown>)
        : null;
    if (
      body.status === "REATTEMPT_SCHEDULED" &&
      na &&
      typeof na.date === "string" &&
      /^\d{4}-\d{2}-\d{2}$/.test(na.date) &&
      typeof na.slot === "string" &&
      na.slot.trim().length > 0
    ) {
      return {
        classification: "state_matches_unattributed",
        evidenceCodes: ["REATTEMPT_SCHEDULED_NO_CORRELATION"],
        sourceUpdatedAt: null,
        sourceVersion: null,
      };
    }
    return {
      classification: "inconclusive",
      evidenceCodes: ["NEXT_ATTEMPT_SCHEMA_UNCONFIRMED_AND_NO_CORRELATION"],
      sourceUpdatedAt: null,
      sourceVersion: null,
    };
  }

  if (
    typeof body.status === "string" &&
    /^RTO(?:_|$)/i.test(body.status.trim())
  ) {
    return {
      classification: "state_matches_unattributed",
      evidenceCodes: ["RTO_STATUS_NO_CORRELATION"],
      sourceUpdatedAt: null,
      sourceVersion: null,
    };
  }

  return {
    classification: "inconclusive",
    evidenceCodes: ["RTO_STATE_SEMANTICS_UNCONFIRMED_AND_NO_CORRELATION"],
    sourceUpdatedAt: null,
    sourceVersion: null,
  };
}

function computeFullJitterBackoffMs(params: {
  attemptIndex: number;
  baseDelayMs: number;
  maxBackoffMs: number;
  retryAfterMs?: number;
  randomFn: () => number;
}): number {
  const exp = Math.min(
    params.maxBackoffMs,
    params.baseDelayMs * 2 ** Math.max(0, params.attemptIndex)
  );
  const localDelay = Math.floor(params.randomFn() * exp);
  return Math.max(localDelay, params.retryAfterMs ?? 0);
}

function isTmsApiErrorLike(err: unknown): err is TmsApiError {
  return (
    err instanceof Error &&
    err.name === "TmsApiError" &&
    typeof (err as unknown as { status?: unknown }).status === "number"
  );
}

export async function runSingleReconciliationStep(
  deps: ReconciliationDeps,
  input: { tenantId: string; targetOperationId?: string }
): Promise<ReconciliationStepResult> {
  const idGen = deps.idGen ?? randomUUID;
  const randomFn = deps.randomFn ?? Math.random;
  const baseDelayMs = deps.baseDelayMs ?? 10_000;
  const maxBackoffMs = deps.maxBackoffMs ?? 300_000;

  // -------------------------------------------------------------------------
  // TX 1: Lease-only claim on reconciliation_job (never locks operation/outbox)
  // -------------------------------------------------------------------------
  const claimRes = await deps.store.withTransaction((tx) =>
    tx.claimReconciliationLeaseOnly({
      tenantId: input.tenantId,
      workerId: deps.workerId,
      leaseDurationMs: deps.leaseDurationMs,
      ...(input.targetOperationId ? { targetOperationId: input.targetOperationId } : {}),
    })
  );

  if (claimRes.status === "idle") {
    return { outcome: "idle" };
  }

  if (claimRes.status === "budget_exhausted") {
    // Separate TX 2 under global lock order: conv -> op -> auth -> outbox -> recon_job.
    // Revalidate exact job id, generation, needs_review status, and exhaustion reason.
    // Outbox is NEVER mutated by reconciliation.
    return deps.store.withTransaction(async (tx) => {
      const conv = await tx.loadConversation(
        input.tenantId,
        claimRes.conversationId
      );
      const op = await tx.getOperation(input.tenantId, claimRes.operationId);
      const auth = op?.authorization_id
        ? await tx.getAuthorizationSnapshot(input.tenantId, op.authorization_id)
        : null;
      void auth;
      const outbox = op
        ? await tx.getOutboxForOperation(input.tenantId, op.id)
        : null;
      void outbox;
      const lockedJob = await tx.getReconciliationJob(
        input.tenantId,
        claimRes.jobId
      );
      if (
        !conv ||
        !op ||
        !lockedJob ||
        lockedJob.id !== claimRes.jobId ||
        lockedJob.generation !== claimRes.generation ||
        lockedJob.operation_id !== op.id ||
        lockedJob.status !== "needs_review" ||
        lockedJob.last_error_code !== claimRes.reasonCode
      ) {
        return {
          outcome: "stale_claim_ignored" as const,
          jobId: claimRes.jobId,
          operationId: claimRes.operationId,
        };
      }
      if (op.status === "verifying" || op.status === "unknown") {
        await tx.updateOperationStatus({
          tenantId: input.tenantId,
          operationId: op.id,
          status: "unknown",
          tmsVerified: false,
          disposition: "needs_review",
          errorCode: "RECONCILIATION_BUDGET_EXHAUSTED",
          nextActionAt: null,
        });
      }
      return {
        outcome: "budget_exhausted_needs_review" as const,
        jobId: claimRes.jobId,
        operationId: claimRes.operationId,
        errorCode: "RECONCILIATION_BUDGET_EXHAUSTED",
      };
    });
  }

  const job = claimRes.job;
  const claim: LeaseClaim = {
    workerId: deps.workerId,
    leaseToken: job.lease_token,
  };

  // -------------------------------------------------------------------------
  // TX 2: Global lock order (conv -> op -> auth -> outbox -> recon_job)
  //       Validate historical identity, record read_attempts_started, commit before GET.
  // -------------------------------------------------------------------------
  const tx2 = await deps.store.withTransaction(async (tx) => {
    const trustedNow = await tx.getTrustedNow();
    const conv = await tx.loadConversation(job.tenant_id, job.conversation_id);
    const op = await tx.getOperation(job.tenant_id, job.operation_id);
    const auth = op?.authorization_id
      ? await tx.getAuthorizationSnapshot(job.tenant_id, op.authorization_id)
      : null;
    const outbox = op
      ? await tx.getOutboxForOperation(job.tenant_id, op.id)
      : null;
    const lockedJob = await tx.getReconciliationJob(job.tenant_id, job.id);

    if (
      !conv ||
      !op ||
      !lockedJob ||
      lockedJob.status !== "verifying" ||
      lockedJob.lease_owner !== claim.workerId ||
      lockedJob.lease_token !== claim.leaseToken ||
      lockedJob.lease_expires_at === null ||
      Date.parse(lockedJob.lease_expires_at) <= trustedNow.getTime()
    ) {
      return { kind: "stale" as const };
    }

    const expectedAwb = op.shipment_id ?? conv.awb;
    // Validate historical identity (do NOT require expired auth to remain active).
    const authInvalid =
      Boolean(op.authorization_id) &&
      (!auth ||
        auth.tenant_id !== job.tenant_id ||
        auth.conversation_id !== job.conversation_id ||
        auth.shipment_id !== expectedAwb ||
        auth.action !== op.action);
    const outboxInvalid =
      !outbox ||
      outbox.tenant_id !== job.tenant_id ||
      outbox.conversation_id !== job.conversation_id ||
      outbox.operation_id !== op.id;

    if (
      op.tenant_id !== job.tenant_id ||
      op.conversation_id !== job.conversation_id ||
      authInvalid ||
      outboxInvalid
    ) {
      const applied = await tx.applyReconciliationResult({
        tenantId: job.tenant_id,
        jobId: job.id,
        operationId: job.operation_id,
        claim,
        jobStatus: "needs_review",
        observationId: lockedJob.last_observation_id ?? `identity-mismatch:${job.id}`,
        errorCode: "RECONCILIATION_IDENTITY_MISMATCH",
        operationUpdate: {
          expectedStatus: op.status,
          expectedUpdatedAt: op.updated_at,
          status: "unknown",
          verificationStatus: "inconclusive",
          tmsVerified: false,
          disposition: "needs_review",
          nextActionAt: null,
        },
      });
      if (!applied) {
        throw new Error("RECONCILIATION_APPLY_FAILED_ROLLBACK");
      }
      return { kind: "identity_mismatch" as const };
    }

    const started = await tx.recordReadBackStart({
      tenantId: job.tenant_id,
      jobId: job.id,
      claim,
    });
    if (!started) return { kind: "stale" as const };

    return {
      kind: "ready" as const,
      awb: expectedAwb,
      action: op.action,
      expectedOpStatus: op.status,
      expectedOpUpdatedAt: op.updated_at,
      requestedAt: trustedNow.toISOString(),
      deadlineMs: Date.parse(lockedJob.deadline_at),
      readAttemptsStarted: lockedJob.read_attempts_started + 1,
      maxAttempts: lockedJob.max_attempts,
    };
  });

  if (tx2.kind === "stale") {
    return {
      outcome: "stale_claim_ignored",
      jobId: job.id,
      operationId: job.operation_id,
    };
  }
  if (tx2.kind === "identity_mismatch") {
    return {
      outcome: "identity_mismatch_escalated",
      jobId: job.id,
      operationId: job.operation_id,
      errorCode: "RECONCILIATION_IDENTITY_MISMATCH",
    };
  }

  // -------------------------------------------------------------------------
  // Stage B: GET only (NO DB transaction open; NO POST ever possible)
  // -------------------------------------------------------------------------
  let transportOutcome: ReadBackObservationRecord["transport_outcome"] = "http_2xx";
  let httpStatus: number | null = 200;
  let safeErrorCode: string | null = null;
  let retryAfterMs: number | undefined;
  let responseFingerprint = "";
  let evaluated: EvaluatedReadBack = {
    classification: "inconclusive",
    evidenceCodes: ["NO_RESPONSE"],
    sourceUpdatedAt: null,
    sourceVersion: null,
  };
  let isTransient = false;
  let isNonRetryable4xx = false;
  let isAuthFailure = false;
  let responseReceivedAt = new Date().toISOString();

  try {
    const response = await deps.tmsClient.getShipment(tx2.awb);
    responseReceivedAt = new Date().toISOString();
    responseFingerprint = sha256Hex(canonicalizeJson(response ?? null));
    evaluated = evaluateReadBackEvidence({
      action: tx2.action,
      expectedAwb: tx2.awb,
      response,
    });
    if (evaluated.evidenceCodes.includes("MALFORMED_RESPONSE_NOT_OBJECT")) {
      transportOutcome = "malformed";
    }
  } catch (err) {
    responseReceivedAt = new Date().toISOString();
    if (err instanceof SyntaxError) {
      transportOutcome = "parse_error";
      httpStatus = null;
      safeErrorCode = "GET_PARSE_ERROR";
      responseFingerprint = sha256Hex("GET_PARSE_ERROR");
    } else if (isTmsApiErrorLike(err)) {
      if (err.code === "TIMEOUT") {
        transportOutcome = "local_timeout";
        httpStatus = null;
        safeErrorCode = "TIMEOUT";
        isTransient = true;
      } else if (err.status === 429) {
        transportOutcome = "http_429";
        httpStatus = 429;
        safeErrorCode = "HTTP_429";
        retryAfterMs = err.retryAfterMs;
        isTransient = true;
      } else if (err.status === 408 || err.status >= 500) {
        transportOutcome = err.status === 408 ? "http_4xx" : "http_5xx";
        httpStatus = err.status;
        safeErrorCode = `HTTP_${err.status}`;
        isTransient = true;
      } else if (err.status === 401 || err.status === 403) {
        transportOutcome = "http_4xx";
        httpStatus = err.status;
        safeErrorCode = `GET_AUTH_FAILED_${err.status}`;
        isAuthFailure = true;
      } else {
        transportOutcome = "http_4xx";
        httpStatus = err.status;
        safeErrorCode = `HTTP_${err.status}`;
        isNonRetryable4xx = true;
      }
      responseFingerprint = sha256Hex(safeErrorCode);
    } else {
      transportOutcome = "network_error";
      httpStatus = null;
      safeErrorCode = "NETWORK_ERROR";
      responseFingerprint = sha256Hex("NETWORK_ERROR");
      isTransient = true;
    }
  }

  // -------------------------------------------------------------------------
  // TX 3: Global lock order (conv -> op -> auth -> outbox -> recon_job -> obs)
  //       Explicitly handle inserted / duplicate_idempotent / conflict.
  //       NEVER mutates Stage 3A TMS outbox or clears suppressed_by_withdrawal.
  // -------------------------------------------------------------------------
  const observationId = `obs-${idGen()}`;
  return deps.store.withTransaction(async (tx) => {
    const trustedNow = await tx.getTrustedNow();
    const trustedNowMs = trustedNow.getTime();
    const conv = await tx.loadConversation(job.tenant_id, job.conversation_id);
    const op = await tx.getOperation(job.tenant_id, job.operation_id);
    const auth = op?.authorization_id
      ? await tx.getAuthorizationSnapshot(job.tenant_id, op.authorization_id)
      : null;
    void auth;
    const outbox = op
      ? await tx.getOutboxForOperation(job.tenant_id, op.id)
      : null;
    void outbox;
    const lockedJob = await tx.getReconciliationJob(job.tenant_id, job.id);

    const obsRes = await tx.appendReadBackObservation({
      id: observationId,
      tenantId: job.tenant_id,
      jobId: job.id,
      jobGeneration: job.generation,
      operationId: job.operation_id,
      sourceAttemptId: job.source_attempt_id,
      observationKey: `obs:${job.id}:gen:${job.generation}:tok:${claim.leaseToken}`,
      requestedAt: tx2.requestedAt,
      responseReceivedAt,
      sourceUpdatedAt: evaluated.sourceUpdatedAt,
      sourceVersion: evaluated.sourceVersion,
      httpStatus,
      transportOutcome,
      safeErrorCode,
      responseFingerprint,
      capabilityProfileVersion: DEFAULT_CAPABILITY_PROFILE_VERSION,
      evidenceClassification: evaluated.classification,
      evidenceCodes: evaluated.evidenceCodes,
      encryptedEvidenceProjection: null,
    });

    if (obsRes.result === "duplicate_idempotent") {
      return {
        outcome: "duplicate_observation_ignored" as const,
        jobId: job.id,
        operationId: job.operation_id,
        observationId: obsRes.record.id,
        evidenceClassification: obsRes.record.evidence_classification,
        httpStatus,
        errorCode: safeErrorCode,
      };
    }

    const leaseValid =
      Boolean(conv) &&
      Boolean(op) &&
      Boolean(lockedJob) &&
      lockedJob!.status === "verifying" &&
      lockedJob!.lease_owner === claim.workerId &&
      lockedJob!.lease_token === claim.leaseToken &&
      lockedJob!.lease_expires_at !== null &&
      Date.parse(lockedJob!.lease_expires_at) > trustedNowMs;

    if (obsRes.result === "conflict") {
      // Preserve original immutable observation; escalate without applying conflicting classification.
      if (leaseValid) {
        const applied = await tx.applyReconciliationResult({
          tenantId: job.tenant_id,
          jobId: job.id,
          operationId: job.operation_id,
          claim,
          jobStatus: "needs_review",
          observationId: obsRes.record.id,
          errorCode: "OBSERVATION_INTEGRITY_CONFLICT",
          operationUpdate: {
            expectedStatus: tx2.expectedOpStatus,
            expectedUpdatedAt: tx2.expectedOpUpdatedAt,
            status: "unknown",
            verificationStatus: "inconclusive",
            tmsVerified: false,
            disposition: "needs_review",
            nextActionAt: null,
          },
        });
        if (!applied) {
          throw new Error("RECONCILIATION_APPLY_FAILED_ROLLBACK");
        }
      }
      return {
        outcome: "observation_conflict_escalated" as const,
        jobId: job.id,
        operationId: job.operation_id,
        observationId: obsRes.record.id,
        evidenceClassification: obsRes.record.evidence_classification,
        httpStatus,
        errorCode: "OBSERVATION_INTEGRITY_CONFLICT",
      };
    }

    if (!leaseValid) {
      return {
        outcome: "stale_claim_observation_recorded" as const,
        jobId: job.id,
        operationId: job.operation_id,
        observationId: obsRes.record.id,
        evidenceClassification: evaluated.classification,
        httpStatus,
        errorCode: safeErrorCode,
      };
    }

    // Decide next reconciliation status (fail-closed: never fabricate verified/not_applied)
    const budgetLeft = tx2.readAttemptsStarted < tx2.maxAttempts;
    const delayMs = computeFullJitterBackoffMs({
      attemptIndex: tx2.readAttemptsStarted - 1,
      baseDelayMs,
      maxBackoffMs,
      retryAfterMs,
      randomFn,
    });
    const nextRunMs = trustedNowMs + delayMs;
    const withinDeadline = nextRunMs < tx2.deadlineMs;

    let jobStatus: ReconciliationStatus;
    let stepOutcome: ReconciliationStepOutcome;
    let nextRunAt: string | null = null;
    let opUpdate:
      | Parameters<typeof tx.applyReconciliationResult>[0]["operationUpdate"]
      | undefined;

    if (isAuthFailure || isNonRetryable4xx) {
      // Do not waste repeated GETs on 401/403 or other non-retryable 4xx (e.g. 400/404) responses.
      jobStatus = "needs_review";
      stepOutcome = "needs_review";
      opUpdate = {
        expectedStatus: tx2.expectedOpStatus,
        expectedUpdatedAt: tx2.expectedOpUpdatedAt,
        status: "unknown",
        verificationStatus: "inconclusive",
        tmsVerified: false,
        disposition: "needs_review",
        nextActionAt: null,
      };
    } else if (isTransient && budgetLeft && withinDeadline) {
      jobStatus = "verification_pending";
      stepOutcome = "rescheduled_pending";
      nextRunAt = new Date(nextRunMs).toISOString();
    } else if (isTransient && !withinDeadline && retryAfterMs !== undefined) {
      jobStatus = "needs_review";
      stepOutcome = "needs_review";
      safeErrorCode = "RETRY_AFTER_EXCEEDS_DEADLINE";
      opUpdate = {
        expectedStatus: tx2.expectedOpStatus,
        expectedUpdatedAt: tx2.expectedOpUpdatedAt,
        status: "unknown",
        verificationStatus: "inconclusive",
        tmsVerified: false,
        disposition: "needs_review",
        nextActionAt: null,
      };
    } else if (!budgetLeft || !withinDeadline) {
      jobStatus = "needs_review";
      stepOutcome = "needs_review";
      safeErrorCode = safeErrorCode ?? "RECONCILIATION_MAX_ATTEMPTS";
      opUpdate = {
        expectedStatus: tx2.expectedOpStatus,
        expectedUpdatedAt: tx2.expectedOpUpdatedAt,
        status: "unknown",
        verificationStatus: "inconclusive",
        tmsVerified: false,
        disposition: "needs_review",
        nextActionAt: null,
      };
    } else {
      // Automatic retries continue: keep disposition="none" until final escalation.
      jobStatus = "unknown";
      stepOutcome = "unknown_inconclusive";
      nextRunAt = new Date(nextRunMs).toISOString();
      opUpdate = {
        expectedStatus: tx2.expectedOpStatus,
        expectedUpdatedAt: tx2.expectedOpUpdatedAt,
        status: "unknown",
        verificationStatus: "inconclusive",
        tmsVerified: false,
        disposition: "none",
      };
    }

    const applied = await tx.applyReconciliationResult({
      tenantId: job.tenant_id,
      jobId: job.id,
      operationId: job.operation_id,
      claim,
      jobStatus,
      observationId: obsRes.record.id,
      nextRunAt,
      errorCode: safeErrorCode,
      operationUpdate: opUpdate,
    });
    if (!applied) {
      throw new Error("RECONCILIATION_APPLY_FAILED_ROLLBACK");
    }

    return {
      outcome: stepOutcome,
      jobId: job.id,
      operationId: job.operation_id,
      observationId: obsRes.record.id,
      evidenceClassification: evaluated.classification,
      httpStatus,
      errorCode: safeErrorCode,
    };
  });
}

/**
 * Durable external-result conflict reconciliation workflow (Scenario 16).
 * Discovers unresolved Stage 3C-3A conflicts via `listUnresolvedExternalResultConflicts()`,
 * idempotently enqueues a read-only reconciliation job (`sourceKey = conflict:<conflictId>`),
 * and escalates cleanly via `recordExternalResultConflictResolution(..., "escalated")`
 * when explicitly requested without ever auto-resolving a conflict from an unattributed GET.
 */
export async function reconcileUnresolvedExternalResultConflicts(
  deps: { store: ConversationStore; idGen?: () => string },
  input: { tenantId: string }
): Promise<{ discovered: number; enqueued: number; conflictIds: string[] }> {
  const idGen = deps.idGen ?? randomUUID;
  return deps.store.withTransaction(async (tx) => {
    const conflicts = await tx.listUnresolvedExternalResultConflicts(
      input.tenantId
    );
    let enqueued = 0;
    for (const conflict of conflicts) {
      const op = await tx.getOperation(input.tenantId, conflict.operation_id);
      if (!op) continue;
      const res = await tx.enqueueReconciliationJob({
        id: `recon-conflict-${idGen()}`,
        tenantId: input.tenantId,
        conversationId: op.conversation_id,
        operationId: op.id,
        sourceAttemptId: conflict.attempt_id,
        sourceKey: `conflict:${conflict.conflict_id}`,
      });
      if (res.inserted) enqueued += 1;
    }
    return {
      discovered: conflicts.length,
      enqueued,
      conflictIds: conflicts.map((c) => c.conflict_id),
    };
  });
}

export async function escalateExternalResultConflict(
  deps: { store: ConversationStore; idGen?: () => string },
  input: {
    tenantId: string;
    conflictId: string;
    evidenceReference: string | null;
    resolvedBy: "reconciliation_worker" | "ops_user";
  }
) {
  const idGen = deps.idGen ?? randomUUID;
  return deps.store.withTransaction((tx) =>
    tx.recordExternalResultConflictResolution({
      resolutionId: `res-${idGen()}`,
      conflictId: input.conflictId,
      tenantId: input.tenantId,
      resolution: "escalated",
      evidenceReference: input.evidenceReference,
      resolvedBy: input.resolvedBy,
    })
  );
}

/**
 * Forward-compatible causal correlation capability profile (OFFLINE ONLY).
 *
 * NOT wired into the active sandbox adapter (`evaluateReadBackEvidence()` remains
 * fail-closed by default). A future TMS adapter may call this ONLY after the
 * provider contract guarantees correlation IDs, monotonic versions, and server
 * timestamps.
 */
export const CAUSAL_CORRELATION_PROFILE_VERSION =
  "causal-correlation-v1-offline-only";
export const DEFAULT_CAUSAL_CLOCK_SKEW_MS = 5 * 60 * 1000;

export interface CausalReadBackInput {
  action: OperationRecord["action"];
  expectedAwb: string;
  expectedOperationId: string;
  expectedIdempotencyKey: string;
  beforeVersion: number;
  dispatchIntentAt: string;
  /** Required server observation timestamp for upper-bound future clock-skew check. */
  observedAt: string;
  /** Maximum permitted future clock skew in ms (default: 5 minutes). */
  allowedClockSkewMs?: number;
  /** Result of comparing observed shipment fields against the intended action. */
  expectedStateMatched: boolean;
  response: unknown;
}

export function evaluateCausalReadBackEvidence(
  input: CausalReadBackInput
): EvaluatedReadBack {
  if (
    input.response === null ||
    typeof input.response !== "object" ||
    Array.isArray(input.response)
  ) {
    return {
      classification: "inconclusive",
      evidenceCodes: ["MALFORMED_RESPONSE_NOT_OBJECT"],
      sourceUpdatedAt: null,
      sourceVersion: null,
    };
  }
  const body = input.response as Record<string, unknown>;
  if (body.awb !== input.expectedAwb) {
    return {
      classification: "inconclusive",
      evidenceCodes: ["AWB_MISMATCH"],
      sourceUpdatedAt: null,
      sourceVersion: null,
    };
  }

  const rawOpId = typeof body.operation_id === "string" && body.operation_id.trim().length > 0
    ? body.operation_id.trim()
    : null;
  const rawIdemKey = typeof body.idempotency_key === "string" && body.idempotency_key.trim().length > 0
    ? body.idempotency_key.trim()
    : null;
  const rawUpdatedAt = typeof body.source_updated_at === "string" && body.source_updated_at.trim().length > 0
    ? body.source_updated_at.trim()
    : null;
  const rawVersion = typeof body.source_version === "number" && Number.isSafeInteger(body.source_version)
    ? body.source_version
    : null;
  const versionStr = rawVersion !== null ? String(rawVersion) : null;

  // Contradictory shipment state is never verified even if correlation/version match.
  if (!input.expectedStateMatched) {
    return {
      classification: "inconclusive",
      evidenceCodes: ["CONTRADICTORY_SHIPMENT_STATE"],
      sourceUpdatedAt: rawUpdatedAt,
      sourceVersion: versionStr,
    };
  }

  // No correlation fields present -> cannot attribute matching state to this operation.
  if (rawOpId === null && rawIdemKey === null) {
    return {
      classification: "state_matches_unattributed",
      evidenceCodes: ["NO_CORRELATION_FIELDS"],
      sourceUpdatedAt: rawUpdatedAt,
      sourceVersion: versionStr,
    };
  }

  // Any present correlation field that mismatches immediately rejects verification.
  if (rawOpId !== null && rawOpId !== input.expectedOperationId) {
    return {
      classification: "state_matches_unattributed",
      evidenceCodes: ["OPERATION_ID_MISMATCH"],
      sourceUpdatedAt: rawUpdatedAt,
      sourceVersion: versionStr,
    };
  }
  if (rawIdemKey !== null && rawIdemKey !== input.expectedIdempotencyKey) {
    return {
      classification: "state_matches_unattributed",
      evidenceCodes: ["IDEMPOTENCY_KEY_MISMATCH"],
      sourceUpdatedAt: rawUpdatedAt,
      sourceVersion: versionStr,
    };
  }

  // Freshness timestamp required and must be strictly newer than dispatch_intent_at.
  if (rawUpdatedAt === null) {
    return {
      classification: "inconclusive",
      evidenceCodes: ["MISSING_FRESHNESS_TIMESTAMP"],
      sourceUpdatedAt: null,
      sourceVersion: versionStr,
    };
  }
  const updatedMs = Date.parse(rawUpdatedAt);
  const dispatchMs = Date.parse(input.dispatchIntentAt);
  if (!Number.isFinite(updatedMs) || !Number.isFinite(dispatchMs) || updatedMs <= dispatchMs) {
    return {
      classification: "inconclusive",
      evidenceCodes: ["STALE_OR_INVALID_TIMESTAMP"],
      sourceUpdatedAt: rawUpdatedAt,
      sourceVersion: versionStr,
    };
  }
  if (typeof input.observedAt !== "string" || input.observedAt.trim().length === 0) {
    return {
      classification: "inconclusive",
      evidenceCodes: ["MISSING_OBSERVED_AT_TIMESTAMP"],
      sourceUpdatedAt: rawUpdatedAt,
      sourceVersion: versionStr,
    };
  }
  const observedMs = Date.parse(input.observedAt);
  const maxSkewMs = input.allowedClockSkewMs ?? DEFAULT_CAUSAL_CLOCK_SKEW_MS;
  if (
    !Number.isFinite(observedMs) ||
    !Number.isFinite(maxSkewMs) ||
    maxSkewMs < 0 ||
    updatedMs > observedMs + maxSkewMs
  ) {
    return {
      classification: "inconclusive",
      evidenceCodes: ["FUTURE_TIMESTAMP_EXCEEDS_SKEW"],
      sourceUpdatedAt: rawUpdatedAt,
      sourceVersion: versionStr,
    };
  }

  // Monotonic source_version required and must exceed pre-dispatch baseline.
  if (rawVersion === null) {
    return {
      classification: "inconclusive",
      evidenceCodes: ["MISSING_SOURCE_VERSION"],
      sourceUpdatedAt: rawUpdatedAt,
      sourceVersion: null,
    };
  }
  if (!Number.isSafeInteger(input.beforeVersion) || rawVersion <= input.beforeVersion) {
    return {
      classification: "inconclusive",
      evidenceCodes: ["SOURCE_VERSION_NOT_NEWER"],
      sourceUpdatedAt: rawUpdatedAt,
      sourceVersion: versionStr,
    };
  }

  return {
    classification: "verified_applied",
    evidenceCodes: ["CAUSAL_CORRELATION_AND_FRESHNESS_VERIFIED"],
    sourceUpdatedAt: rawUpdatedAt,
    sourceVersion: versionStr,
  };
}
