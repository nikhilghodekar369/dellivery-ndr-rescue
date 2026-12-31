/**
 * Stage 3C-3A: Durable TMS Execution Worker & Safe Dispatch Boundary.
 *
 * Implements the deadlock-free 3-transaction execution protocol:
 *   TX 1 (lease-only):   Lock & update ONLY the outbox row (`claimOutboxLeaseOnly`).
 *                        Exhausted events become `dead_letter` without touching `operation`.
 *   TX 2 (dispatch-intent): Global lock order (conversation -> operation -> authorization -> outbox).
 *                        Revalidate lease, withdrawal/opt_out provenance, prior-dispatch/429
 *                        retry eligibility, full payload integrity chain (reusing Stage 3C-2B
 *                        canonicalizer), create attempt, commit `dispatch_intent_at`.
 *   Stage B (no DB TX):  Execute M2 `TmsClient` POST using exact persisted `idempotency_key`.
 *   TX 3 (result/state): Always persist immutable `AttemptExternalResultRecord` first.
 *                        Stale claims preserve evidence without mutating op/outbox.
 *                        Valid claims commit outcome transitions atomically (including 429).
 *
 * Zero modifications to M2 (`src/lib/tms/*`) or Stage 3C-2B (`action-preparation.ts`).
 */

import { randomUUID } from "node:crypto";

import type { TmsClient, TmsApiError } from "../tms/client";
import {
  CANONICAL_SCHEMA_VERSION,
  buildNormalizedEntitiesForAction,
  canonicalizeJson,
  deriveIstDateString,
  sha256Hex,
  type CanonicalTmsPayload,
} from "./action-preparation";
import type { ConfirmableActionType } from "./extractor";
import type {
  ConversationStore,
  ExternalResultCategory,
  LeaseClaim,
  OperationAttemptEventType,
  OperationAttemptOutcome,
  OperationRecord,
  OutboxStatus,
} from "./persistence-types";
import {
  canTriggerRto,
  validateAddressUpdateEligibility,
  validateReattemptDate,
  validateSlot,
} from "./rules";
import type { DeliverySlot } from "./types";
import {
  InMemoryBrandConfigStore,
  isActionAllowedForBrand,
  type BrandConfigStore,
} from "./brand-config";

export interface TmsExecutionDeps {
  store: ConversationStore;
  /** M2 TmsClient configured with `maxRetries: 0` so the durable worker owns the retry budget. */
  tmsClient: TmsClient;
  /** AEAD decryption boundary; called ONLY after claim + pre-dispatch authorization checks pass. */
  decryptPayload: (encrypted: string) => string;
  workerId: string;
  leaseDurationMs: number;
  /** Trusted server clock ONLY for IST reattempt date-window validation; store clock owns expiry/leases. */
  now?: () => Date;
  /** Per-status no-mutation confirmations (all default to false -> conservative `unknown`). */
  tmsNoMutationStatuses?: {
    http400?: boolean;
    http404?: boolean;
    http422?: boolean;
    http429?: boolean;
    http401Or403?: boolean;
  };
  /** Optional tenant+brand policy store re-checked inside TX2 immediately before dispatch. */
  brandConfigStore?: BrandConfigStore;
  idGen?: () => string;
}

export interface TmsExecutionStepInput {
  /** Scopes outbox polling; execution always trusts `tenant_id` on the claimed record. */
  tenantId: string;
  /** Optional exact operation scope so synchronous callers only execute their own operation. */
  targetOperationId?: string;
}

export type TmsExecutionStepOutcome =
  | "idle"
  | "routed_to_reconciliation"
  | "dispatched_awaiting_verification"
  | "cancelled_before_dispatch"
  | "suppressed_before_dispatch"
  | "pre_dispatch_blocked"
  | "rate_limited_deferred"
  | "blocked_needs_recovery"
  | "failed_definitive"
  | "unknown_needs_reconciliation"
  | "stale_claim_evidence_recorded"
  | "stale_claim_ignored";

export interface TmsExecutionStepResult {
  outcome: TmsExecutionStepOutcome;
  operationId?: string;
  outboxId?: string;
  attemptId?: string;
  httpStatus?: number | null;
  errorCode?: string | null;
}

type Tx2Decision =
  | { kind: "stale_claim" }
  | {
      kind: "done";
      outcome: TmsExecutionStepOutcome;
      operationId: string;
      outboxId: string;
      attemptId?: string;
      errorCode?: string | null;
    }
  | {
      kind: "dispatch";
      tenantId: string;
      conversationId: string;
      operationId: string;
      outboxId: string;
      attemptId: string;
      claim: LeaseClaim;
      awb: string;
      action: OperationRecord["action"];
      idempotencyKey: string;
      payload: CanonicalTmsPayload | Record<string, never>;
    };

function isTmsApiErrorLike(err: unknown): err is TmsApiError {
  return (
    err instanceof Error &&
    err.name === "TmsApiError" &&
    typeof (err as unknown as { status?: unknown }).status === "number"
  );
}

function classifyTmsError(
  err: unknown,
  noMut: NonNullable<TmsExecutionDeps["tmsNoMutationStatuses"]>
): {
  category: ExternalResultCategory;
  httpStatus: number | null;
  retryAfterMs?: number;
  errorCode: string;
  attemptOutcome: OperationAttemptOutcome;
  attemptEventType: OperationAttemptEventType;
  target: "failed" | "blocked" | "rate_limited" | "unknown";
} {
  if (err instanceof SyntaxError) {
    return {
      category: "http_2xx_parse_error",
      httpStatus: null,
      errorCode: "HTTP_2XX_PARSE_ERROR",
      attemptOutcome: "unknown",
      attemptEventType: "ATTEMPT_UNKNOWN",
      target: "unknown",
    };
  }
  if (isTmsApiErrorLike(err)) {
    const status = err.status;
    // client.ts L313-L319: local timeout/abort sets status=504, code="TIMEOUT"
    if (err.code === "TIMEOUT") {
      return {
        category: "local_timeout",
        httpStatus: null,
        errorCode: "TIMEOUT",
        attemptOutcome: "timeout",
        attemptEventType: "ATTEMPT_UNKNOWN",
        target: "unknown",
      };
    }
    if (status === 429) {
      if (noMut.http429) {
        return {
          category: "http_429",
          httpStatus: 429,
          retryAfterMs: err.retryAfterMs,
          errorCode: "HTTP_429_NO_MUTATION",
          attemptOutcome: "rate_limited",
          attemptEventType: "ATTEMPT_RATE_LIMITED",
          target: "rate_limited",
        };
      }
      return {
        category: "http_429",
        httpStatus: 429,
        retryAfterMs: err.retryAfterMs,
        errorCode: "HTTP_429_UNCONFIRMED",
        attemptOutcome: "unknown",
        attemptEventType: "ATTEMPT_UNKNOWN",
        target: "unknown",
      };
    }
    if (status === 401 || status === 403) {
      if (noMut.http401Or403) {
        return {
          category: "http_401_403",
          httpStatus: status,
          errorCode: `HTTP_${status}_NO_MUTATION`,
          attemptOutcome: "blocked",
          attemptEventType: "ATTEMPT_BLOCKED",
          target: "blocked",
        };
      }
      return {
        category: "http_401_403",
        httpStatus: status,
        errorCode: `HTTP_${status}_UNCONFIRMED`,
        attemptOutcome: "unknown",
        attemptEventType: "ATTEMPT_UNKNOWN",
        target: "unknown",
      };
    }
    if (status === 400 || status === 404 || status === 422) {
      const confirmed =
        (status === 400 && Boolean(noMut.http400)) ||
        (status === 404 && Boolean(noMut.http404)) ||
        (status === 422 && Boolean(noMut.http422));
      if (confirmed) {
        return {
          category: "http_4xx",
          httpStatus: status,
          errorCode: `HTTP_${status}`,
          attemptOutcome: "rejected",
          attemptEventType: "ATTEMPT_HTTP_RESULT",
          target: "failed",
        };
      }
      return {
        category: "http_4xx",
        httpStatus: status,
        errorCode: `HTTP_${status}_UNCONFIRMED`,
        attemptOutcome: "unknown",
        attemptEventType: "ATTEMPT_UNKNOWN",
        target: "unknown",
      };
    }
    return {
      category: "http_408_409_5xx",
      httpStatus: status,
      errorCode: `HTTP_${status}`,
      attemptOutcome: "unknown",
      attemptEventType: "ATTEMPT_UNKNOWN",
      target: "unknown",
    };
  }
  return {
    category: "network_error",
    httpStatus: null,
    errorCode: "NETWORK_ERROR",
    attemptOutcome: "network_error",
    attemptEventType: "ATTEMPT_UNKNOWN",
    target: "unknown",
  };
}

export async function runSingleTmsExecutionStep(
  deps: TmsExecutionDeps,
  input: TmsExecutionStepInput
): Promise<TmsExecutionStepResult> {
  const idGen = deps.idGen ?? randomUUID;
  const noMut = deps.tmsNoMutationStatuses ?? {};

  // -------------------------------------------------------------------------
  // TX 1: Deadlock-free lease-only outbox claim (never touches operation row)
  // -------------------------------------------------------------------------
  const claimRes = await deps.store.withTransaction((tx) =>
    tx.claimOutboxLeaseOnly({
      tenantId: input.tenantId,
      workerId: deps.workerId,
      leaseDurationMs: deps.leaseDurationMs,
      ...(input.targetOperationId ? { targetOperationId: input.targetOperationId } : {}),
    })
  );

  if (claimRes.status === "idle") {
    return { outcome: "idle" };
  }

  // Handle exhausted outbox in a separate TX 2 using the global lock order.
  if (claimRes.status === "max_attempts_exhausted") {
    return deps.store.withTransaction(async (tx) => {
      const conv = await tx.loadConversation(
        input.tenantId,
        claimRes.conversationId
      );
      if (!conv) return { outcome: "stale_claim_ignored" as const };
      const op = await tx.getOperation(input.tenantId, claimRes.operationId);
      // Global lock order: conversation -> operation -> authorization -> outbox
      const auth =
        op?.authorization_id
          ? await tx.getAuthorizationSnapshot(input.tenantId, op.authorization_id)
          : null;
      void auth;
      const outbox = await tx.getOutboxById(input.tenantId, claimRes.outboxId);
      if (
        !op ||
        !outbox ||
        outbox.operation_id !== op.id ||
        outbox.status !== "dead_letter" ||
        outbox.last_error_code !== "MAX_ATTEMPTS_EXHAUSTED"
      ) {
        return { outcome: "stale_claim_ignored" as const };
      }
      if (
        op.status === "succeeded" ||
        op.status === "failed" ||
        op.status === "skipped" ||
        op.status === "cancelled"
      ) {
        return { outcome: "stale_claim_ignored" as const };
      }

      // Ambiguous/dispatched operations must become unknown/needs_review, never safely retryable blocked.
      const hasPriorDispatch = op.first_dispatch_intent_at !== null;
      const targetStatus = hasPriorDispatch ? "unknown" : "blocked";
      if (op.status === "pending") {
        await tx.updateOperationStatus({
          tenantId: input.tenantId,
          operationId: op.id,
          status: "in_flight",
          tmsVerified: false,
        });
      }
      if (op.status === "pending" || op.status === "in_flight") {
        await tx.updateOperationStatus({
          tenantId: input.tenantId,
          operationId: op.id,
          status: targetStatus,
          tmsVerified: false,
          disposition: "needs_review",
          errorCode: "MAX_ATTEMPTS_EXHAUSTED",
          nextActionAt: null,
        });
      }
      return {
        outcome: hasPriorDispatch
          ? ("unknown_needs_reconciliation" as const)
          : ("blocked_needs_recovery" as const),
        operationId: claimRes.operationId,
        outboxId: claimRes.outboxId,
        errorCode: "MAX_ATTEMPTS_EXHAUSTED",
      };
    });
  }

  const claimedOutbox = claimRes.outbox;
  const claim: LeaseClaim = {
    workerId: deps.workerId,
    leaseToken: claimedOutbox.lease_token,
  };
  const authTenantId = claimedOutbox.tenant_id;
  const conversationId = claimedOutbox.conversation_id;
  const operationId = claimedOutbox.operation_id;
  if (!operationId) {
    return { outcome: "stale_claim_ignored", outboxId: claimedOutbox.id };
  }

  // -------------------------------------------------------------------------
  // TX 2: Global lock order (conversation -> operation -> authorization -> outbox)
  //       Revalidate lease, withdrawal, prior-dispatch, payload integrity,
  //       create attempt, commit dispatch_intent_at BEFORE HTTP POST.
  // -------------------------------------------------------------------------
  const tx2: Tx2Decision = await deps.store.withTransaction(async (tx) => {
    const trustedNow = await tx.getTrustedNow();
    const trustedNowMs = trustedNow.getTime();
    // Global lock order: conversation -> operation -> authorization -> outbox
    const conv = await tx.loadConversation(authTenantId, conversationId);
    const op = await tx.getOperation(authTenantId, operationId);
    const auth =
      op?.authorization_id
        ? await tx.getAuthorizationSnapshot(authTenantId, op.authorization_id)
        : null;
    const outbox = await tx.getOutboxById(authTenantId, claimedOutbox.id);

    if (
      !conv ||
      !op ||
      !outbox ||
      outbox.operation_id !== op.id ||
      outbox.status !== "in_flight" ||
      outbox.lease_owner !== claim.workerId ||
      outbox.lease_token !== claim.leaseToken ||
      outbox.lease_expires_at === null ||
      Date.parse(outbox.lease_expires_at) <= trustedNowMs
    ) {
      return { kind: "stale_claim" };
    }

    const completeOutboxOrThrow = async (
      newStatus: OutboxStatus,
      errCode?: string | null
    ) => {
      const ok = await tx.completeOutboxEvent({
        tenantId: authTenantId,
        outboxId: outbox.id,
        claim,
        newStatus,
        errorCode: errCode,
      });
      if (!ok) {
        throw new Error("OUTBOX_COMPLETION_FAILED_ROLLBACK");
      }
    };

    const blockPreDispatch = async (
      errorClass: string,
      terminal: "blocked" | "failed"
    ): Promise<Tx2Decision> => {
      if (op.status === "pending") {
        await tx.updateOperationStatus({
          tenantId: authTenantId,
          operationId: op.id,
          status: "in_flight",
          tmsVerified: false,
        });
      }
      if (op.status === "in_flight" || op.status === "pending") {
        await tx.updateOperationStatus({
          tenantId: authTenantId,
          operationId: op.id,
          status: terminal,
          tmsVerified: false,
          disposition: terminal === "blocked" ? "needs_review" : "none",
          errorCode: errorClass,
          nextActionAt: null,
        });
      }
      await completeOutboxOrThrow(
        terminal === "blocked" ? "dead_letter" : "failed",
        errorClass
      );
      await tx.appendTimelineEvent({
        id: `tl:${op.id}:pre_dispatch:${errorClass}`,
        tenantId: authTenantId,
        conversationId,
        awb: conv.awb,
        eventType: "ACTION_FAILED",
        payload: {
          action: op.action,
          operation_id: op.id,
          idempotency_key: op.idempotency_key,
          tms_verified: false,
          error_code: errorClass,
        },
      });
      return {
        kind: "done",
        outcome: terminal === "blocked" ? "pre_dispatch_blocked" : "failed_definitive",
        operationId: op.id,
        outboxId: outbox.id,
        errorCode: errorClass,
      };
    };

    // Withdrawal & opt_out rules
    const isWithdrawn =
      Boolean(op.suppressed_by_withdrawal) ||
      conv.state === "OPTED_OUT" ||
      conv.state === "HUMAN_TAKEOVER" ||
      conv.ai_paused;

    if (op.action !== "opt_out" && isWithdrawn) {
      if (!op.first_dispatch_intent_at) {
        if (op.status === "pending" || op.status === "in_flight") {
          await tx.updateOperationStatus({
            tenantId: authTenantId,
            operationId: op.id,
            status: "cancelled",
            tmsVerified: false,
            errorCode: "WITHDRAWN_BEFORE_DISPATCH",
          });
        }
        await completeOutboxOrThrow("cancelled", "WITHDRAWN_BEFORE_DISPATCH");
        return {
          kind: "done",
          outcome: "cancelled_before_dispatch",
          operationId: op.id,
          outboxId: outbox.id,
          errorCode: "WITHDRAWN_BEFORE_DISPATCH",
        };
      }
      if (op.status === "pending" || op.status === "in_flight") {
        await tx.updateOperationStatus({
          tenantId: authTenantId,
          operationId: op.id,
          status: "unknown",
          tmsVerified: false,
          disposition: "needs_review",
          errorCode: "SUPPRESSED_BY_WITHDRAWAL",
        });
      }
      await completeOutboxOrThrow("unknown", "SUPPRESSED_BY_WITHDRAWAL");
      return {
        kind: "done",
        outcome: "suppressed_before_dispatch",
        operationId: op.id,
        outboxId: outbox.id,
        errorCode: "SUPPRESSED_BY_WITHDRAWAL",
      };
    }

    // Prior-dispatch reclaim rule: no blind second POST unless latest attempt is completed 429
    if (op.first_dispatch_intent_at) {
      const priorAttempts = await tx.listOperationAttempts(authTenantId, op.id);
      const latest = priorAttempts[priorAttempts.length - 1];
      const latestIsRateLimited429 =
        Boolean(latest) &&
        latest.outcome === "rate_limited" &&
        latest.http_status === 429 &&
        latest.completed_at !== null;
      if (!latestIsRateLimited429) {
        if (op.status === "pending" || op.status === "in_flight") {
          await tx.updateOperationStatus({
            tenantId: authTenantId,
            operationId: op.id,
            status: "unknown",
            tmsVerified: false,
            disposition: "needs_review",
            errorCode: "PRIOR_DISPATCH_NEEDS_RECONCILIATION",
          });
        }
        await completeOutboxOrThrow("unknown", "PRIOR_DISPATCH_NEEDS_RECONCILIATION");
        return {
          kind: "done",
          outcome: "routed_to_reconciliation",
          operationId: op.id,
          outboxId: outbox.id,
          errorCode: "PRIOR_DISPATCH_NEEDS_RECONCILIATION",
        };
      }
    }

    // Authorization check (already loaded in global lock order before outbox)
    if (!op.authorization_id) {
      return blockPreDispatch("authorization_invalid", "blocked");
    }
    if (
      !auth ||
      auth.tenant_id !== authTenantId ||
      auth.conversation_id !== conversationId ||
      auth.action !== op.action ||
      auth.status !== "consumed"
    ) {
      return blockPreDispatch("authorization_invalid", "blocked");
    }
    if (auth.canonical_schema_version !== CANONICAL_SCHEMA_VERSION) {
      return blockPreDispatch("payload_integrity_failure", "blocked");
    }

    // Build canonical payload from persisted records
    let canonicalPayload: CanonicalTmsPayload | Record<string, never>;
    if (op.action === "opt_out") {
      if (auth.expires_at !== null || conv.state !== "OPTED_OUT") {
        return blockPreDispatch("authorization_invalid", "blocked");
      }
      const emptyHash = sha256Hex(canonicalizeJson({}));
      if (
        auth.normalized_payload_hash !== emptyHash ||
        (op.normalized_payload_hash && op.normalized_payload_hash !== emptyHash)
      ) {
        return blockPreDispatch("payload_integrity_failure", "blocked");
      }
      canonicalPayload = {};
    } else {
      // Non-opt_out authorization expiry check against trusted store clock
      if (!auth.expires_at || Date.parse(auth.expires_at) <= trustedNowMs) {
        return blockPreDispatch("authorization_invalid", "blocked");
      }
      const action = op.action as ConfirmableActionType;
      if (!deps.brandConfigStore) {
        return blockPreDispatch("brand_policy_unavailable", "blocked");
      }
      let brandConfig;
      if (typeof tx.getBrandConfigLocked === "function") {
        brandConfig = await tx.getBrandConfigLocked(
          authTenantId,
          conv.brand_id
        );
      } else if (deps.brandConfigStore instanceof InMemoryBrandConfigStore) {
        brandConfig = await deps.brandConfigStore.getBrandConfig(
          authTenantId,
          conv.brand_id
        );
      } else {
        return blockPreDispatch("brand_policy_lock_unavailable", "blocked");
      }
      if (!isActionAllowedForBrand(brandConfig, action)) {
        return blockPreDispatch("brand_action_not_allowed", "blocked");
      }
      if (!auth.confirmation_id || auth.confirmation_generation === null) {
        return blockPreDispatch("authorization_invalid", "blocked");
      }
      const conf = await tx.getConfirmationByIdAndGeneration({
        tenantId: authTenantId,
        conversationId,
        confirmationId: auth.confirmation_id,
        generation: auth.confirmation_generation,
      });
      if (
        !conf ||
        conf.status !== "confirmed" ||
        conf.action !== action ||
        Date.parse(conf.expires_at) <= trustedNowMs
      ) {
        return blockPreDispatch("confirmation_expired", "blocked");
      }
      const normalized = buildNormalizedEntitiesForAction(action, conf.entities);
      const normHash = sha256Hex(canonicalizeJson(normalized));
      if (
        normHash !== auth.normalized_payload_hash ||
        (op.normalized_payload_hash && normHash !== op.normalized_payload_hash)
      ) {
        return blockPreDispatch("payload_integrity_failure", "blocked");
      }

      if (action === "reattempt") {
        const dayOffset = conf.entities.day_offset;
        const slot = conf.entities.slot;
        if (
          typeof dayOffset !== "number" ||
          typeof slot !== "string" ||
          !validateReattemptDate(dayOffset, trustedNow).valid ||
          !validateSlot(slot, trustedNow).valid
        ) {
          return blockPreDispatch("confirmation_expired", "blocked");
        }
        canonicalPayload = {
          date: deriveIstDateString(dayOffset, trustedNow),
          slot: slot as DeliverySlot,
        };
      } else if (action === "address_update") {
        if (!auth.serviceability_check_id) {
          return blockPreDispatch("serviceability_evidence_invalid", "blocked");
        }
        const svc = await tx.getServiceabilityCheck(
          authTenantId,
          auth.serviceability_check_id
        );
        if (
          !svc ||
          svc.tenant_id !== authTenantId ||
          svc.conversation_id !== conversationId ||
          svc.shipment_id !== auth.shipment_id ||
          svc.pincode !== conf.entities.pincode ||
          !svc.serviceable ||
          Date.parse(svc.expires_at) <= trustedNowMs
        ) {
          return blockPreDispatch("serviceability_evidence_invalid", "blocked");
        }
        const line1 = conf.entities.line1 ?? "";
        const landmark = conf.entities.landmark ?? "";
        const city = conf.entities.city ?? "";
        const pincode = conf.entities.pincode ?? "";
        if (
          !validateAddressUpdateEligibility({
            line1,
            landmark,
            city,
            pincode,
            serviceable: svc.serviceable,
            confirmation: { required: true, confirmed: true },
            now: trustedNow,
          }).valid
        ) {
          return blockPreDispatch("serviceability_evidence_invalid", "blocked");
        }
        canonicalPayload = { line1, landmark, city, pincode };
      } else if (action === "prepaid") {
        canonicalPayload = { mode: "prepaid" };
      } else if (action === "rto") {
        if (conv.reason_code !== "CUSTOMER_REFUSED" || !auth.refusal_evidence_id) {
          return blockPreDispatch("authorization_invalid", "blocked");
        }
        const ev = await tx.getValidRefusalEvidence(
          authTenantId,
          conversationId,
          auth.confirmation_generation
        );
        if (
          !ev ||
          ev.id !== auth.refusal_evidence_id ||
          !ev.explicit_refusal ||
          !canTriggerRto({
            explicitRefusal: ev.explicit_refusal,
            confirmation: { required: true, confirmed: true },
            now: trustedNow,
          }).valid
        ) {
          return blockPreDispatch("authorization_invalid", "blocked");
        }
        canonicalPayload = { reason: "CUSTOMER_REFUSED" };
      } else {
        return blockPreDispatch("unsupported_operation", "failed");
      }
    }

    // Decrypt and verify exact canonical bytes & SHA-256 hash
    const canonicalJson = canonicalizeJson(canonicalPayload);
    let decryptedJson: string;
    try {
      decryptedJson = deps.decryptPayload(op.request_payload_encrypted);
    } catch {
      return blockPreDispatch("decryption_unavailable", "blocked");
    }
    if (
      decryptedJson !== canonicalJson ||
      (op.request_payload_hash &&
        sha256Hex(decryptedJson) !== op.request_payload_hash)
    ) {
      return blockPreDispatch("payload_integrity_failure", "blocked");
    }

    // Atomically move operation pending -> in_flight under global lock order
    if (op.status === "pending") {
      await tx.updateOperationStatus({
        tenantId: authTenantId,
        operationId: op.id,
        status: "in_flight",
        tmsVerified: false,
      });
    } else if (op.status !== "in_flight") {
      return { kind: "stale_claim" };
    }

    const attemptId = `att-${idGen()}`;
    await tx.createOperationAttempt({
      attemptId,
      startEventId: `aevt:${attemptId}:start`,
      tenantId: authTenantId,
      operationId: op.id,
      outboxId: outbox.id,
      claim,
    });
    await tx.recordAttemptDispatchIntent({
      tenantId: authTenantId,
      attemptId,
      outboxId: outbox.id,
      claim,
      eventId: `aevt:${attemptId}:intent`,
    });

    return {
      kind: "dispatch",
      tenantId: authTenantId,
      conversationId,
      operationId: op.id,
      outboxId: outbox.id,
      attemptId,
      claim,
      awb: op.shipment_id ?? conv.awb,
      action: op.action,
      idempotencyKey: op.idempotency_key,
      payload: canonicalPayload,
    };
  });

  if (tx2.kind === "stale_claim") {
    return { outcome: "stale_claim_ignored", outboxId: claimedOutbox.id };
  }
  if (tx2.kind === "done") {
    return {
      outcome: tx2.outcome,
      operationId: tx2.operationId,
      outboxId: tx2.outboxId,
      attemptId: tx2.attemptId,
      errorCode: tx2.errorCode,
    };
  }

  // -------------------------------------------------------------------------
  // Stage B: External TMS HTTP POST (outside DB transaction)
  // -------------------------------------------------------------------------
  let extCategory: ExternalResultCategory = "http_2xx";
  let extHttpStatus: number | null = 200;
  let extFingerprint: string | null = "2xx";
  let attemptOutcome: OperationAttemptOutcome = "accepted";
  let attemptEventType: OperationAttemptEventType = "ATTEMPT_HTTP_RESULT";
  let target: "verifying" | "failed" | "blocked" | "rate_limited" | "unknown" =
    "verifying";
  let errorCode: string | null = null;
  let retryAfterMs: number | undefined;

  try {
    const writeOpts = { idempotencyKey: tx2.idempotencyKey };
    if (tx2.action === "reattempt") {
      await deps.tmsClient.postReattempt(tx2.awb, tx2.payload, writeOpts);
    } else if (tx2.action === "address_update") {
      await deps.tmsClient.postAddressUpdate(tx2.awb, tx2.payload, writeOpts);
    } else if (tx2.action === "prepaid") {
      await deps.tmsClient.postPaymentMode(tx2.awb, tx2.payload, writeOpts);
    } else if (tx2.action === "rto") {
      await deps.tmsClient.postRto(tx2.awb, tx2.payload, writeOpts);
    } else {
      await deps.tmsClient.postOptOut(tx2.awb, {}, writeOpts);
    }
  } catch (err) {
    const classified = classifyTmsError(err, noMut);
    extCategory = classified.category;
    extHttpStatus = classified.httpStatus;
    extFingerprint = classified.errorCode;
    attemptOutcome = classified.attemptOutcome;
    attemptEventType = classified.attemptEventType;
    target = classified.target;
    errorCode = classified.errorCode;
    retryAfterMs = classified.retryAfterMs;
  }

  // -------------------------------------------------------------------------
  // TX 3: Always persist immutable external result first.
  //       If claim is stale, leave op/outbox untouched.
  //       If valid, commit attempt completion, state transition & timeline atomically.
  // -------------------------------------------------------------------------
  return deps.store.withTransaction(async (tx) => {
    const trustedNowMs = (await tx.getTrustedNow()).getTime();
    const conv = await tx.loadConversation(tx2.tenantId, tx2.conversationId);
    const op = await tx.getOperation(tx2.tenantId, tx2.operationId);
    const outbox = await tx.getOutboxById(tx2.tenantId, tx2.outboxId);
    await tx.getOperationAttempt(tx2.tenantId, tx2.attemptId);

    const extRes = await tx.recordAttemptExternalResult({
      tenantId: tx2.tenantId,
      attemptId: tx2.attemptId,
      operationId: tx2.operationId,
      category: extCategory,
      httpStatus: extHttpStatus,
      responseFingerprint: extFingerprint,
    });

    if (extRes.result === "conflict_recorded") {
      return {
        outcome: "stale_claim_evidence_recorded" as const,
        operationId: tx2.operationId,
        outboxId: tx2.outboxId,
        attemptId: tx2.attemptId,
        httpStatus: extHttpStatus,
        errorCode: "EXTERNAL_RESULT_CONFLICT",
      };
    }

    const claimValid =
      Boolean(conv) &&
      Boolean(op) &&
      op!.status === "in_flight" &&
      Boolean(outbox) &&
      outbox!.operation_id === tx2.operationId &&
      outbox!.status === "in_flight" &&
      outbox!.lease_owner === tx2.claim.workerId &&
      outbox!.lease_token === tx2.claim.leaseToken &&
      outbox!.lease_expires_at !== null &&
      Date.parse(outbox!.lease_expires_at) > trustedNowMs;

    if (!claimValid) {
      return {
        outcome: "stale_claim_evidence_recorded" as const,
        operationId: tx2.operationId,
        outboxId: tx2.outboxId,
        attemptId: tx2.attemptId,
        httpStatus: extHttpStatus,
        errorCode,
      };
    }

    await tx.completeOperationAttempt({
      tenantId: tx2.tenantId,
      attemptId: tx2.attemptId,
      eventId: `aevt:${tx2.attemptId}:complete`,
      eventType: attemptEventType,
      outcome: attemptOutcome,
      httpStatus: extHttpStatus,
      errorCode,
    });

    if (target === "rate_limited") {
      const deferred = await tx.applyRateLimitDeferral({
        tenantId: tx2.tenantId,
        operationId: tx2.operationId,
        attemptId: tx2.attemptId,
        outboxId: tx2.outboxId,
        claim: tx2.claim,
        retryAfterMs: retryAfterMs ?? 60_000,
        errorCode,
      });
      if (!deferred) {
        throw new Error("RATE_LIMIT_DEFERRAL_FAILED_ROLLBACK");
      }
      return {
        outcome: "rate_limited_deferred" as const,
        operationId: tx2.operationId,
        outboxId: tx2.outboxId,
        attemptId: tx2.attemptId,
        httpStatus: 429,
        errorCode,
      };
    }

    const opStatus = target;
    const outboxStatus: OutboxStatus =
      target === "verifying"
        ? "dispatched"
        : target === "blocked"
          ? "dead_letter"
          : target === "failed"
            ? "failed"
            : "unknown";

    await tx.updateOperationStatus({
      tenantId: tx2.tenantId,
      operationId: tx2.operationId,
      status: opStatus,
      tmsVerified: false,
      disposition:
        target === "blocked" || target === "unknown" ? "needs_review" : "none",
      errorCode,
      ...(target === "blocked" || target === "unknown" || target === "failed"
        ? { nextActionAt: null }
        : {}),
    });
    const completed = await tx.completeOutboxEvent({
      tenantId: tx2.tenantId,
      outboxId: tx2.outboxId,
      claim: tx2.claim,
      newStatus: outboxStatus,
      errorCode,
    });
    if (!completed) {
      throw new Error("OUTBOX_COMPLETION_FAILED_ROLLBACK");
    }

    // Stage 3C-3B hook: atomically enqueue a read-only reconciliation job
    // for 2xx (verifying) and ambiguous (unknown) outcomes only.
    if (target === "verifying" || target === "unknown") {
      await tx.enqueueReconciliationJob({
        id: `recon-${idGen()}`,
        tenantId: tx2.tenantId,
        conversationId: tx2.conversationId,
        operationId: tx2.operationId,
        sourceAttemptId: tx2.attemptId,
        sourceKey: `operation:${tx2.operationId}:attempt:${tx2.attemptId}`,
      });
    }

    if (target === "failed" || target === "unknown") {
      await tx.appendTimelineEvent({
        id: `tl:${tx2.operationId}:attempt:${tx2.attemptId}:${target}`,
        tenantId: tx2.tenantId,
        conversationId: tx2.conversationId,
        awb: conv!.awb,
        eventType: target === "failed" ? "ACTION_FAILED" : "ACTION_UNKNOWN",
        payload: {
          action: op!.action,
          operation_id: tx2.operationId,
          idempotency_key: tx2.idempotencyKey,
          tms_verified: false,
          ...(errorCode ? { error_code: errorCode } : {}),
        },
      });
    }

    const outcome: TmsExecutionStepOutcome =
      target === "verifying"
        ? "dispatched_awaiting_verification"
        : target === "blocked"
          ? "blocked_needs_recovery"
          : target === "failed"
            ? "failed_definitive"
            : "unknown_needs_reconciliation";

    return {
      outcome,
      operationId: tx2.operationId,
      outboxId: tx2.outboxId,
      attemptId: tx2.attemptId,
      httpStatus: extHttpStatus,
      errorCode,
    };
  });
}

/**
 * Read-only conflict discovery hook for the follow-on Stage 3C-3C reconciliation
 * worker (zero POSTs). This function discovers unresolved conflicts that have no
 * resolution record yet; full reconciliation/escalation executes in Stage 3C-3C.
 */
export async function scanUnresolvedExternalResultConflicts(
  store: ConversationStore,
  tenantId: string
) {
  return store.withTransaction((tx) =>
    tx.listUnresolvedExternalResultConflicts(tenantId)
  );
}
