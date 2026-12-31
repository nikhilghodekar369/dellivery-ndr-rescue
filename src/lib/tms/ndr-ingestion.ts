/**
 * Gate 1: Shared, idempotent NDR ingestion boundary.
 *
 * Used by BOTH the durable background TMS NDR poller and (once contract
 * evidence exists) any future verified TMS webhook adapter.
 *
 * Separates ingestion from conversation orchestration:
 * - Validates tenant ownership, NDR identity, AWB, and reason code.
 * - Encrypts the canonical NDR payload outside DB transactions.
 * - Delegates idempotent persistence to `orchestrator.ingestNdrEvent()`.
 * - Never silently drops an NDR: returns one of 6 explicit outcomes.
 */

import { canonicalizeJson, sha256Hex } from "../agent/action-preparation";
import type { ConversationOrchestrator } from "../agent/orchestrator";
import type { NdrReasonCode } from "../agent/types";
import type { InboxSource } from "../agent/persistence-types";

export type NdrIngestionOutcomeKind =
  | "ingested"
  | "already_ingested"
  | "invalid_event"
  | "temporarily_failed"
  | "permanently_rejected"
  | "manual_investigation";

export interface NdrIngestionResult {
  outcome: NdrIngestionOutcomeKind;
  ndrId: string | null;
  awb: string | null;
  conversationId: string | null;
  errorCode: string | null;
}

export interface RawTmsNdrEvent {
  ndr_id?: unknown;
  awb?: unknown;
  brand?: unknown;
  brand_id?: unknown;
  reason_code?: unknown;
  reason?: unknown;
}

export interface NdrIngestionDeps {
  tenantId: string;
  source: Exclude<InboxSource, "customer_channel">;
  orchestrator: Pick<ConversationOrchestrator, "ingestNdrEvent">;
  encryptInboxPayload: (
    tenantId: string,
    recordId: string,
    plaintext: string
  ) => string;
}

export function normalizeTmsReasonCode(raw: string): NdrReasonCode | null {
  switch (raw.trim().toUpperCase()) {
    case "CUSTOMER_NOT_REACHABLE":
    case "CUSTOMER_UNAVAILABLE":
    case "PHONE_UNREACHABLE":
    case "UNAVAILABLE":
      return "CUSTOMER_NOT_REACHABLE";
    case "ADDRESS_ISSUE":
    case "INCORRECT_ADDRESS":
      return "ADDRESS_ISSUE";
    case "FUTURE_DELIVERY_REQUESTED":
      return "FUTURE_DELIVERY_REQUESTED";
    case "CUSTOMER_REFUSED":
      return "CUSTOMER_REFUSED";
    case "COD_NOT_READY":
      return "COD_NOT_READY";
    default:
      return null;
  }
}

export async function ingestNdrRecord(
  deps: NdrIngestionDeps,
  raw: RawTmsNdrEvent
): Promise<NdrIngestionResult> {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
    return {
      outcome: "invalid_event",
      ndrId: null,
      awb: null,
      conversationId: null,
      errorCode: "NDR_EVENT_NOT_OBJECT",
    };
  }

  const ndrId = typeof raw.ndr_id === "string" ? raw.ndr_id.trim() : "";
  const awb = typeof raw.awb === "string" ? raw.awb.trim() : "";
  if (!ndrId || !awb) {
    return {
      outcome: "invalid_event",
      ndrId: ndrId || null,
      awb: awb || null,
      conversationId: null,
      errorCode: "MISSING_NDR_ID_OR_AWB",
    };
  }

  const rawReason =
    typeof raw.reason_code === "string"
      ? raw.reason_code
      : typeof raw.reason === "string"
        ? raw.reason
        : "";
  const reasonCode = normalizeTmsReasonCode(rawReason);
  if (!reasonCode) {
    return {
      outcome: "permanently_rejected",
      ndrId,
      awb,
      conversationId: null,
      errorCode: "UNSUPPORTED_REASON_CODE",
    };
  }

  const brandIdRaw =
    typeof raw.brand_id === "string"
      ? raw.brand_id
      : typeof raw.brand === "string"
        ? raw.brand
        : "default";
  const brandId = brandIdRaw.trim() || "default";

  // Exclude transport `source` from canonical payload hash so identical NDR events
  // arriving via polling and webhook deduplicate cleanly instead of raising a false conflict.
  const canonicalPayload = canonicalizeJson({
    ndrId,
    awb,
    brandId,
    reasonCode,
  });
  const payloadHash = sha256Hex(canonicalPayload);
  const eventPayloadEncrypted = deps.encryptInboxPayload(
    deps.tenantId,
    `ndr:${ndrId}`,
    canonicalPayload
  );

  try {
    const res = await deps.orchestrator.ingestNdrEvent({
      tenantId: deps.tenantId,
      ndrId,
      awb,
      brandId,
      reasonCode,
      source: deps.source,
      payloadHash,
      eventPayloadEncrypted,
    });
    if (!res.conversationId) {
      return {
        outcome: "manual_investigation",
        ndrId,
        awb,
        conversationId: null,
        errorCode: "NO_CONVERSATION_ID_RETURNED",
      };
    }
    return {
      outcome: res.deduplicated ? "already_ingested" : "ingested",
      ndrId,
      awb,
      conversationId: res.conversationId,
      errorCode: null,
    };
  } catch (err) {
    const name = err instanceof Error ? err.name : "";
    if (name.includes("Conflict") || name.includes("Integrity")) {
      return {
        outcome: "manual_investigation",
        ndrId,
        awb,
        conversationId: null,
        errorCode: "NDR_INTEGRITY_CONFLICT",
      };
    }
    return {
      outcome: "temporarily_failed",
      ndrId,
      awb,
      conversationId: null,
      errorCode: "NDR_INGEST_TRANSIENT_ERROR",
    };
  }
}
