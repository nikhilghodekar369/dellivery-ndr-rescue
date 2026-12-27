/**
 * Stage 3C-2B: Action Authorization & Operation Preparation Service.
 *
 * Converts a persisted, customer-confirmed authorization snapshot into a durable,
 * prepared TMS operation (`status: "pending"`) using the frozen Stage 3C-2A
 * atomic persistence contracts.
 *
 * Strict boundaries:
 * - Reference-only input (never trusts caller-supplied AWB, action, entities, or payload).
 * - No TMS HTTP POST execution, no retries, no outbox/reconciliation workers.
 * - Prepaid switches payment mode only — never marks payment completed.
 */

import { createHash, randomUUID } from "node:crypto";

import type { ConfirmableActionType } from "./extractor";
import {
  PayloadIntegrityConflictError,
  PersistenceInvariantError,
  type ActionAuthorizationSnapshot,
  type ConversationStore,
  type OutboxEventRecord,
  type OperationRecord,
  type PendingConfirmationRecord,
  type PersistedConversation,
} from "./persistence-types";
import {
  canTriggerRto,
  validateAddressUpdateEligibility,
  validateReattemptDate,
  validateSlot,
} from "./rules";
import type { DeliverySlot, ExtractedEntities } from "./types";

export const CANONICAL_SCHEMA_VERSION = "tms-payload-v1";

const CONFIRMABLE_ACTIONS = new Set<string>([
  "reattempt",
  "address_update",
  "prepaid",
  "rto",
]);

export interface PrepareAuthorizedOperationInput {
  tenantId: string;
  conversationId: string;
  authorizationId: string;
  expectedConversationVersion: number;
}

export interface ActionPreparationDeps {
  store: ConversationStore;
  /** AEAD encryption boundary for canonical serialized TMS request payload bytes. */
  encryptPayload: (canonicalJson: string) => string;
  /** Trusted server clock ONLY for deterministic IST date-window validation; store clock is authoritative for expiry. */
  now?: () => Date;
  idGen?: () => string;
}

export interface PrepareAuthorizedOperationResult {
  authorization: ActionAuthorizationSnapshot;
  operation: OperationRecord;
  outbox: OutboxEventRecord;
  conversation: PersistedConversation;
  /** Always false in Stage 3C-2B (no external TMS HTTP execution). */
  dispatched: false;
}

export type CanonicalReattemptPayload = { date: string; slot: DeliverySlot };
export type CanonicalAddressPayload = {
  city: string;
  landmark: string;
  line1: string;
  pincode: string;
};
export type CanonicalPrepaidPayload = { mode: "prepaid" };
export type CanonicalRtoPayload = { reason: "CUSTOMER_REFUSED" };

export type CanonicalTmsPayload =
  | CanonicalReattemptPayload
  | CanonicalAddressPayload
  | CanonicalPrepaidPayload
  | CanonicalRtoPayload;

/**
 * Deterministic canonical JSON serializer: recursively sorts object keys
 * lexicographically so identical logical payloads always produce identical bytes.
 */
export function canonicalizeJson(value: unknown): string {
  const sort = (v: unknown): unknown => {
    if (Array.isArray(v)) return v.map(sort);
    if (v !== null && typeof v === "object") {
      const sorted: Record<string, unknown> = {};
      for (const key of Object.keys(v as Record<string, unknown>).sort()) {
        const val = (v as Record<string, unknown>)[key];
        if (val !== undefined) {
          sorted[key] = sort(val);
        }
      }
      return sorted;
    }
    return v;
  };
  return JSON.stringify(sort(value));
}

export function sha256Hex(input: string): string {
  return createHash("sha256").update(input, "utf8").digest("hex");
}

/**
 * Derives an IST (Asia/Kolkata) calendar date string `YYYY-MM-DD` for `dayOffset`
 * days ahead of the trusted server clock.
 */
export function deriveIstDateString(dayOffset: number, now: Date): string {
  const formatter = new Intl.DateTimeFormat("en-US", {
    timeZone: "Asia/Kolkata",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
  });
  const get = (d: Date, type: string) =>
    formatter.formatToParts(d).find((p) => p.type === type)?.value ?? "";
  const baseYear = Number(get(now, "year"));
  const baseMonth = Number(get(now, "month"));
  const baseDay = Number(get(now, "day"));
  const targetUtc = new Date(
    Date.UTC(baseYear, baseMonth - 1, baseDay + dayOffset, 6, 0, 0)
  );
  const y = get(targetUtc, "year");
  const m = get(targetUtc, "month");
  const d = get(targetUtc, "day");
  return `${y}-${m}-${d}`;
}

export function buildNormalizedEntitiesForAction(
  action: ConfirmableActionType,
  entities: ExtractedEntities
): Record<string, unknown> {
  if (action === "reattempt") {
    return {
      day_offset: entities.day_offset ?? null,
      slot: entities.slot ?? null,
    };
  }
  if (action === "address_update") {
    return {
      city: entities.city ?? null,
      landmark: entities.landmark ?? null,
      line1: entities.line1 ?? null,
      pincode: entities.pincode ?? null,
    };
  }
  return {};
}

export function deriveIdempotencyKey(authorizationId: string): string {
  return `op:${authorizationId}`;
}

export async function prepareAuthorizedOperation(
  deps: ActionPreparationDeps,
  input: PrepareAuthorizedOperationInput
): Promise<PrepareAuthorizedOperationResult> {
  const trustedNow = deps.now ?? (() => new Date());
  const idGen = deps.idGen ?? randomUUID;
  const now = trustedNow();

  return deps.store.withTransaction(async (tx) => {
    const conv = await tx.loadConversation(
      input.tenantId,
      input.conversationId
    );
    if (!conv) {
      throw new PersistenceInvariantError(
        "Referenced conversation does not exist for tenant"
      );
    }

    const auth = await tx.getAuthorizationSnapshot(
      input.tenantId,
      input.authorizationId
    );
    if (!auth || auth.conversation_id !== input.conversationId) {
      throw new PersistenceInvariantError(
        "Authorization snapshot not found for tenant/conversation"
      );
    }

    if (!CONFIRMABLE_ACTIONS.has(auth.action)) {
      throw new PersistenceInvariantError(
        `Action ${auth.action} is not eligible for confirmed operation preparation`
      );
    }
    const action = auth.action as ConfirmableActionType;

    if (auth.canonical_schema_version !== CANONICAL_SCHEMA_VERSION) {
      throw new PayloadIntegrityConflictError(
        `Unsupported canonical_schema_version: ${auth.canonical_schema_version}`
      );
    }

    if (!auth.confirmation_id || auth.confirmation_generation === null) {
      throw new PersistenceInvariantError(
        "Confirmed action requires confirmation_id and confirmation_generation"
      );
    }

    const conf = await tx.getConfirmationByIdAndGeneration({
      tenantId: input.tenantId,
      conversationId: input.conversationId,
      confirmationId: auth.confirmation_id,
      generation: auth.confirmation_generation,
    });
    if (
      !conf ||
      conf.tenant_id !== input.tenantId ||
      conf.conversation_id !== input.conversationId ||
      conf.id !== auth.confirmation_id ||
      conf.generation !== auth.confirmation_generation ||
      conf.action !== action
    ) {
      throw new PersistenceInvariantError(
        "Persisted confirmation does not match authorization"
      );
    }
    if (conf.status !== "confirmed") {
      throw new PersistenceInvariantError(
        `Confirmation status must be confirmed, got ${conf.status}`
      );
    }
    // Authoritative confirmation and authorization expiry checks run against the
    // store's trusted clock inside tx.createConfirmedOperationAtomic().

    // Recompute canonical normalized payload hash and verify against authorization snapshot
    const normalizedEntities = buildNormalizedEntitiesForAction(
      action,
      conf.entities
    );
    const recomputedNormalizedHash = sha256Hex(
      canonicalizeJson(normalizedEntities)
    );
    if (recomputedNormalizedHash !== auth.normalized_payload_hash) {
      throw new PayloadIntegrityConflictError(
        "Recomputed normalized payload hash does not match authorization snapshot"
      );
    }

    // Build exact M2 TMS request payload from persisted records only
    let tmsPayload: CanonicalTmsPayload;
    if (action === "reattempt") {
      const dayOffset = conf.entities.day_offset;
      const slot = conf.entities.slot;
      if (typeof dayOffset !== "number" || typeof slot !== "string") {
        throw new PersistenceInvariantError(
          "Reattempt requires confirmed day_offset and slot"
        );
      }
      const dateCheck = validateReattemptDate(dayOffset, now);
      if (!dateCheck.valid) {
        throw new PersistenceInvariantError(
          `Invalid reattempt date: ${dateCheck.errors.join(",")}`
        );
      }
      const slotCheck = validateSlot(slot, now);
      if (!slotCheck.valid) {
        throw new PersistenceInvariantError(
          `Invalid reattempt slot: ${slotCheck.errors.join(",")}`
        );
      }
      tmsPayload = {
        date: deriveIstDateString(dayOffset, now),
        slot: slot as DeliverySlot,
      };
    } else if (action === "address_update") {
      if (!auth.serviceability_check_id) {
        throw new PersistenceInvariantError(
          "address_update requires serviceability_check_id"
        );
      }
      const svc = await tx.getServiceabilityCheck(
        input.tenantId,
        auth.serviceability_check_id
      );
      if (
        !svc ||
        svc.tenant_id !== input.tenantId ||
        svc.conversation_id !== input.conversationId ||
        svc.shipment_id !== auth.shipment_id ||
        svc.pincode !== conf.entities.pincode ||
        !svc.serviceable
      ) {
        throw new PersistenceInvariantError(
          "Address serviceability check is missing, unserviceable, or mismatched"
        );
      }
      const line1 = conf.entities.line1 ?? "";
      const landmark = conf.entities.landmark ?? "";
      const city = conf.entities.city ?? "";
      const pincode = conf.entities.pincode ?? "";
      const addrCheck = validateAddressUpdateEligibility({
        line1,
        landmark,
        city,
        pincode,
        serviceable: svc.serviceable,
        confirmation: { required: true, confirmed: true },
        now,
      });
      if (!addrCheck.valid) {
        throw new PersistenceInvariantError(
          `Address update invalid: ${addrCheck.errors.join(",")}`
        );
      }
      tmsPayload = { line1, landmark, city, pincode };
    } else if (action === "prepaid") {
      // Switches payment mode only — never marks payment completed.
      tmsPayload = { mode: "prepaid" };
    } else {
      // action === "rto": requires BOTH explicit refusal evidence AND persisted confirmation
      if (conv.reason_code !== "CUSTOMER_REFUSED") {
        throw new PersistenceInvariantError(
          "RTO requires conversation reason_code CUSTOMER_REFUSED"
        );
      }
      if (!auth.refusal_evidence_id) {
        throw new PersistenceInvariantError("RTO requires refusal_evidence_id");
      }
      const ev = await tx.getValidRefusalEvidence(
        input.tenantId,
        input.conversationId,
        auth.confirmation_generation
      );
      if (
        !ev ||
        ev.id !== auth.refusal_evidence_id ||
        ev.tenant_id !== input.tenantId ||
        ev.conversation_id !== input.conversationId ||
        ev.confirmation_generation !== auth.confirmation_generation ||
        ev.status !== "valid" ||
        !ev.explicit_refusal
      ) {
        throw new PersistenceInvariantError(
          "RTO refusal evidence is missing or invalid"
        );
      }
      const rtoGate = canTriggerRto({
        explicitRefusal: ev.explicit_refusal,
        confirmation: { required: true, confirmed: true },
        now,
      });
      if (!rtoGate.valid) {
        throw new PersistenceInvariantError(
          `RTO gate rejected: ${rtoGate.errors.join(",")}`
        );
      }
      tmsPayload = { reason: "CUSTOMER_REFUSED" };
    }

    const canonicalRequestJson = canonicalizeJson(tmsPayload);
    const requestPayloadHash = sha256Hex(canonicalRequestJson);
    const requestPayloadEncrypted = deps.encryptPayload(canonicalRequestJson);
    const idempotencyKey = deriveIdempotencyKey(auth.id);

    // Delegate atomic consume + operation + outbox + timeline + version++ to Stage 3C-2A
    const created = await tx.createConfirmedOperationAtomic({
      tenantId: input.tenantId,
      conversationId: input.conversationId,
      authorizationId: auth.id,
      expectedConversationVersion: input.expectedConversationVersion,
      operationId: `op-${idGen()}`,
      outboxId: `ob-${idGen()}`,
      timelineEventId: `tl-${idGen()}`,
      idempotencyKey,
      requestPayloadEncrypted,
      requestPayloadHash,
    });

    return {
      ...created,
      dispatched: false,
    };
  });
}
