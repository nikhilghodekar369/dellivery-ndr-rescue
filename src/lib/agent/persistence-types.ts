/**
 * Stage 3B-2: Persistence contracts for the Dellivery NDR Rescue agent.
 *
 * Production deployments must back `ConversationStore` with a transactional
 * relational database (e.g. PostgreSQL) and a separate long-running worker.
 * `store.memory.ts` is strictly test-only and provides no crash durability.
 */

import { z } from "zod";

import { CustomerIntentSchema } from "./schemas";
import type {
  ConversationRecord,
  NdrReasonCode,
  ProposedActionType,
  ReminderStatus,
  SupportedLanguage,
} from "./types";
import type { ConfirmableActionType } from "./extractor";
import type { ExtractedEntities } from "./types";

export type InboxSource = "tms_webhook" | "tms_poll" | "customer_channel";
export type InboxEventType =
  | "ndr_event"
  | "customer_message"
  | "delivery_receipt";

export type InboxProcessingStatus =
  | "received"
  | "processing"
  | "processed"
  | "retryable_failure"
  | "superseded"
  | "failed";

export type OutboxKind = "outbound_message" | "tms_operation";
export type OutboxStatus =
  | "pending"
  | "in_flight"
  | "dispatched"
  | "sent"
  | "failed"
  | "unknown"
  | "cancelled"
  | "dead_letter";

export type OperationAction =
  | "reattempt"
  | "address_update"
  | "prepaid"
  | "rto"
  | "opt_out";
export type OperationStatus =
  | "pending"
  | "in_flight"
  | "verifying"
  | "blocked"
  | "succeeded"
  | "failed"
  | "skipped"
  | "cancelled"
  | "unknown";

export type OperationalDisposition = "none" | "needs_review" | "escalated";

export type AuthorizationStatus =
  | "active"
  | "consumed"
  | "invalidated_before_dispatch"
  | "expired";

export type OperationVerificationStatus =
  | "unverified"
  | "verified"
  | "inconclusive"
  | "not_applicable";

export type OperationAttemptOutcome =
  | "started"
  | "cancelled_before_dispatch"
  | "suppressed_before_dispatch"
  | "accepted"
  | "rate_limited"
  | "rejected"
  | "blocked"
  | "timeout"
  | "network_error"
  | "unknown";

export type OperationAttemptEventType =
  | "ATTEMPT_STARTED"
  | "ATTEMPT_CANCELLED_BEFORE_DISPATCH"
  | "ATTEMPT_SUPPRESSED_BEFORE_DISPATCH"
  | "ATTEMPT_DISPATCH_INTENT"
  | "ATTEMPT_RATE_LIMITED"
  | "ATTEMPT_HTTP_RESULT"
  | "ATTEMPT_BLOCKED"
  | "ATTEMPT_UNKNOWN"
  | "ATTEMPT_COMPLETED";

export type ReminderJobStatus =
  | "pending"
  | "in_flight"
  | "enqueued"
  | "sent"
  | "cancelled"
  | "unknown"
  | "failed"
  | "dead_letter";

export type ConfirmationStatus =
  | "active"
  | "confirmed"
  | "expired"
  | "invalidated";

export type TimelineEventType =
  | "NDR_CREATED"
  | "OUTBOUND_SENT"
  | "CUSTOMER_MESSAGE"
  | "EXTRACTION"
  | "CONFIRMATION_REQUESTED"
  | "ACTION_PENDING"
  | "ACTION_SUCCEEDED"
  | "ACTION_FAILED"
  | "ACTION_UNKNOWN"
  | "REMINDER_RESERVED"
  | "REMINDER_SENT"
  | "REMINDER_CANCELLED"
  | "REMINDER_EXHAUSTED"
  | "OPTED_OUT"
  | "HUMAN_TAKEOVER"
  | "HUMAN_RELEASE";

/**
 * Event-specific strict Zod schemas for timeline_events.payload_json.
 * Key allowlisting alone is insufficient: values are type- and length-bounded
 * with no arbitrary nested objects.
 */
const safeId = z.string().min(1).max(128);
const safeKey = z.string().min(1).max(160);
const safeCode = z.string().min(1).max(64);
const langEnum = z.enum(["en", "hinglish", "hi", "ta"]);
const reminderEnum = z.enum(["none", "reserved", "sent", "cancelled"]);
const actionEnum = z.enum([
  "reattempt",
  "address_update",
  "prepaid",
  "rto",
  "opt_out",
  "close_politely",
  "redirect",
  "no_promise",
  "escalate",
  "ask_clarification",
]);

export const TimelinePayloadSchemas: Record<TimelineEventType, z.ZodTypeAny> = {
  NDR_CREATED: z.object({ reason_code: safeCode }).strict(),
  OUTBOUND_SENT: z.object({ outbox_id: safeId }).strict(),
  CUSTOMER_MESSAGE: z.object({ language: langEnum.optional() }).strict(),
  EXTRACTION: z
    .object({
      language: langEnum,
      intent: CustomerIntentSchema,
      confidence: z.number().min(0).max(1),
    })
    .strict(),
  CONFIRMATION_REQUESTED: z
    .object({ action: actionEnum, generation: z.number().int().min(1) })
    .strict(),
  ACTION_PENDING: z
    .object({
      action: actionEnum,
      operation_id: safeId,
      idempotency_key: safeKey,
    })
    .strict(),
  ACTION_SUCCEEDED: z
    .object({
      action: actionEnum,
      operation_id: safeId,
      idempotency_key: safeKey,
      tms_verified: z.literal(true),
    })
    .strict(),
  ACTION_FAILED: z
    .object({
      action: actionEnum,
      operation_id: safeId,
      idempotency_key: safeKey,
      tms_verified: z.literal(false),
      error_code: safeCode.optional(),
    })
    .strict(),
  ACTION_UNKNOWN: z
    .object({
      action: actionEnum,
      operation_id: safeId,
      idempotency_key: safeKey,
      tms_verified: z.literal(false),
      error_code: safeCode.optional(),
    })
    .strict(),
  REMINDER_RESERVED: z
    .object({
      reminder_count: z.union([z.literal(0), z.literal(1)]),
      reminder_status: reminderEnum,
    })
    .strict(),
  REMINDER_SENT: z
    .object({
      reminder_count: z.literal(1),
      reminder_status: z.literal("sent"),
    })
    .strict(),
  REMINDER_CANCELLED: z
    .object({
      reminder_count: z.union([z.literal(0), z.literal(1)]),
      reminder_status: z.literal("cancelled"),
    })
    .strict(),
  REMINDER_EXHAUSTED: z
    .object({
      reminder_count: z.literal(1),
      reminder_status: z.literal("sent"),
      escalate_ops: z.literal(true),
    })
    .strict(),
  OPTED_OUT: z.object({ source: safeCode }).strict(),
  HUMAN_TAKEOVER: z.object({ previous_state: safeCode }).strict(),
  HUMAN_RELEASE: z.object({ restored_state: safeCode }).strict(),
};

export interface PersistedConversation extends ConversationRecord {
  id: string;
  tenant_id: string;
  ndr_id: string;
  awb: string;
  brand_id: string;
  reason_code: NdrReasonCode;
  version: number;
  /** Ordering watermark from the latest non-superseded processed inbound message. */
  last_processed_provider_timestamp?: string | null;
  last_processed_provider_sequence?: number | null;
  last_processed_received_at?: string | null;
  created_at: string;
  updated_at: string;
}

export interface InboxEventRecord {
  id: string;
  tenant_id: string;
  conversation_id: string | null;
  source: InboxSource;
  event_type: InboxEventType;
  /** ndr_id for ndr_event, provider message ID for customer_message, receipt ID for delivery_receipt. */
  canonical_event_id: string;
  payload_hash: string;
  event_payload_encrypted: string;
  received_at: string;
  processed_at: string | null;
  /** Optional provider ordering metadata for out-of-order detection. */
  provider_timestamp?: string | null;
  provider_sequence?: number | null;
  /** Optional for legacy records (null); explicitly set by insertInboxEventV2(). */
  provider_name?: string | null;
  provider_account_id?: string | null;
  /** Durable inbox-processing lifecycle fields. */
  processing_status: InboxProcessingStatus;
  processing_owner: string | null;
  processing_token: number;
  processing_lease_expires_at: string | null;
  processing_attempts: number;
  max_processing_attempts: number;
  last_error_code: string | null;
  next_retry_at: string | null;
}

export type InsertInboxEventInput = Omit<
  InboxEventRecord,
  | "processed_at"
  | "processing_status"
  | "processing_owner"
  | "processing_token"
  | "processing_lease_expires_at"
  | "processing_attempts"
  | "max_processing_attempts"
  | "last_error_code"
  | "next_retry_at"
> & {
  max_processing_attempts?: number;
};

export type InboxClaimCompletionStatus =
  | "processed"
  | "retryable_failure"
  | "superseded"
  | "failed";

export type OutboundDeliveryStatus =
  | "pending"
  | "in_flight"
  | "accepted"
  | "delivered"
  | "read"
  | "retry_pending"
  | "unknown"
  | "failed"
  | "cancelled";

export type OutboundAttemptResultCategory =
  | "started_authorized"
  | "accepted"
  | "retryable_no_mutation"
  | "failed_permanent"
  | "unknown";

export type DeliveryReceiptStatus =
  | "accepted"
  | "delivered"
  | "read"
  | "failed";

/** Allowed charset for canonical provider_name (excludes ':', '.', whitespace, uppercase). */
export const PROVIDER_NAME_RE = /^[a-z0-9][a-z0-9_-]{0,63}$/;

/** Allowed charset for canonical provider_account_id (excludes '.', whitespace, uppercase). */
export const PROVIDER_ACCOUNT_ID_RE = /^[a-z0-9][a-z0-9_-]{0,63}$/;

export interface MessageIntegrityConflictRecord {
  id: string;
  tenant_id: string;
  provider_name: string;
  provider_account_id: string;
  event_type: string;
  canonical_event_id: string;
  original_inbox_event_id: string;
  conflicting_event_id: string;
  original_fingerprint: string;
  conflicting_fingerprint: string;
  conflicting_payload_encrypted: string | null;
  detected_at: string;
  resolution_status: "unresolved" | "resolved_keep_original" | "resolved_escalated";
  resolved_by: string | null;
  resolved_at: string | null;
  resolution_note: string | null;
}

export interface MessageIntegrityConflictAuditEvent {
  id: string;
  conflict_id: string;
  tenant_id: string;
  operator_id: string;
  resolution_status: "resolved_keep_original" | "resolved_escalated";
  resolved_at: string;
  resolution_note: string;
}

export interface ProviderAccountBindingRecord {
  id: string;
  tenant_id: string;
  provider_name: string;
  provider_account_id: string;
  active: boolean;
  webhook_secrets_encrypted: string[];
  created_at: string;
  updated_at: string;
  disabled_by?: string | null;
  disabled_at?: string | null;
  last_rotated_by?: string | null;
  last_rotated_at?: string | null;
}

export interface OutboundProviderAttemptRecord {
  attempt_id: string;
  tenant_id: string;
  conversation_id: string;
  message_id: string;
  outbox_id: string;
  attempt_number: number;
  lease_owner: string;
  lease_token: number;
  payload_hash: string;
  dispatch_authorized_at: string;
  result_category: OutboundAttemptResultCategory;
  provider_message_id: string | null;
  safe_error_code: string | null;
  response_received_at: string | null;
  reconciled_at?: string | null;
  provider_name: string;
  /** Null for legacy records; required non-empty for Stage 3D-4+ account-aware outbound attempts. */
  provider_account_id?: string | null;
  provider_supports_idempotency?: boolean;
  idempotency_key?: string | null;
  idempotency_retention_expires_at?: string | null;
  created_at: string;
}

export interface ProviderDeliveryReceiptRecord {
  id: string;
  tenant_id: string;
  provider_name: string;
  provider_account_id?: string | null;
  provider_receipt_id: string;
  provider_message_id: string;
  message_id: string | null;
  status: DeliveryReceiptStatus;
  /** Persisted so an unmatched early `failed` receipt keeps its semantics during late correlation. */
  failed_semantics?: "definitive_delivery_failure" | "contradictory_or_ambiguous";
  payload_fingerprint: string;
  correlation_state: "matched" | "unmatched" | "conflict";
  occurred_at: string | null;
  safe_error_code: string | null;
  received_at: string;
}

export interface DeliveryReceiptConflictRecord {
  id: string;
  tenant_id: string;
  provider_name: string;
  provider_account_id?: string | null;
  provider_receipt_id: string;
  original_fingerprint: string;
  conflicting_fingerprint: string;
  received_at: string;
}

export type ClaimOutboundMessageLeaseResult =
  | { status: "idle" }
  | { status: "claimed"; outbox: OutboxEventRecord }
  | {
      status: "max_attempts_exhausted";
      outboxId: string;
      messageId: string;
      conversationId: string;
    };

export interface MessageRecord {
  id: string;
  tenant_id: string;
  conversation_id: string;
  direction: "inbound" | "outbound";
  /** Nullable for newly created outbound messages before provider acceptance. */
  provider_message_id: string | null;
  raw_text_encrypted: string;
  language?: SupportedLanguage;
  provider_name?: string;
  /** Null/omitted for legacy records; non-empty immutable identity for Stage 3D-4+ records. */
  provider_account_id?: string | null;
  provider_conversation_id?: string | null;
  delivery_status?: OutboundDeliveryStatus;
  dispatch_authorized_at?: string | null;
  accepted_at?: string | null;
  delivered_at?: string | null;
  read_at?: string | null;
  suppressed_by_control?: boolean;
  last_error_code?: string | null;
  version?: number;
  created_at: string;
}

export interface PendingConfirmationRecord {
  id: string;
  tenant_id: string;
  conversation_id: string;
  generation: number;
  action: ConfirmableActionType;
  entities: ExtractedEntities;
  question_text: string;
  status: ConfirmationStatus;
  created_at: string;
  expires_at: string;
}

const EXPLICIT_REFUSAL_PATTERNS = [
  /\b(?:i\s+)?(?:do\s+not|don'?t)\s+want\s+(?:the\s+|this\s+)?(?:order|delivery|parcel|package)\b/i,
  /\bcancel\s+(?:the\s+|my\s+|this\s+)?(?:order|delivery)\b/i,
  /\breturn\s+(?:it|this|the\s+order|to\s+origin|parcel)\b/i,
  /\brefus(?:e|ing)\s+(?:the\s+)?delivery\b/i,
  /\bnahi\s+chahiye\b/i,
  /\b(?:order|parcel)\s+cancel\s+kar\s*(?:do|dijiye)\b/i,
  /अब\s*नहीं\s*चाहिए/,
  /वापस\s*ले\s*जाइए/,
  /இனி\s*வேண்டாம்/,
  /திருப்பி\s*அனுப்பு/,
];

const NEGATED_OR_CONTRADICTORY_REFUSAL_PATTERNS = [
  /\b(?:do\s+not|don'?t|never|not|didn'?t|won'?t)\s+(?:want\s+to\s+|mean\s+to\s+|actually\s+)?refus(?:e|ing)\b/i,
  /\b(?:do\s+not|don'?t|never|not|didn'?t|won'?t)\s+(?:want\s+to\s+|mean\s+to\s+)?cancel\b/i,
  /\b(?:do\s+not|don'?t|never|not|didn'?t|won'?t)\s+(?:want\s+to\s+|mean\s+to\s+)?return\b/i,
  /\bbut\s+(?:actually\s+)?(?:i\s+)?(?:still\s+)?want\b/i,
  /\b(?:but|however|though|actually)\b.{0,40}\b(?:deliver|send|ship|reschedule|reattempt|bring|changed\s+my\s+mind|keep\s+it)\b/i,
  /\bchanged\s+my\s+mind\b/i,
  /\bsend\s+it\s+anyway\b/i,
  /\bdeliver\s+(?:it\s+)?(?:anyway|tomorrow|today|later|instead)\b/i,
];

const QUOTED_TEXT_RE = /["“”‘’'][^"“”‘’']{2,}["“”‘’']/;

const AMBIGUOUS_REFUSAL_PATTERNS = [
  /\bmaybe\b/i,
  /\bnot\s+sure\b/i,
  /\bask\s+(?:my\s+)?(?:brother|sister|family|husband|wife)\b/i,
  /\bcheck\s+with\b/i,
  /\blater\b/i,
];

export const REFUSAL_VALIDATION_RULE_ID = "rto_explicit_refusal_v1";

/**
 * Deterministic refusal evaluator. Fails closed on questions, quoted text,
 * negations, contradictions, and ambiguity.
 */
export function evaluateExplicitRefusal(text: string): {
  explicitRefusal: boolean;
  ruleId: string;
} {
  if (text.includes("?")) {
    return { explicitRefusal: false, ruleId: REFUSAL_VALIDATION_RULE_ID };
  }
  if (QUOTED_TEXT_RE.test(text)) {
    return { explicitRefusal: false, ruleId: REFUSAL_VALIDATION_RULE_ID };
  }
  if (NEGATED_OR_CONTRADICTORY_REFUSAL_PATTERNS.some((re) => re.test(text))) {
    return { explicitRefusal: false, ruleId: REFUSAL_VALIDATION_RULE_ID };
  }
  if (AMBIGUOUS_REFUSAL_PATTERNS.some((re) => re.test(text))) {
    return { explicitRefusal: false, ruleId: REFUSAL_VALIDATION_RULE_ID };
  }
  const explicitRefusal = EXPLICIT_REFUSAL_PATTERNS.some((re) => re.test(text));
  return { explicitRefusal, ruleId: REFUSAL_VALIDATION_RULE_ID };
}

export interface RecordRefusalEvidenceInput {
  id: string;
  tenant_id: string;
  conversation_id: string;
  confirmation_generation: number;
  /** Immutable inbound inbox event; its decrypted payload is evaluated by the store. */
  source_inbox_event_id: string;
}

export interface RefusalEvidenceRecord {
  id: string;
  tenant_id: string;
  conversation_id: string;
  confirmation_generation: number;
  /** Immutable inbound inbox event proving which customer message established refusal. */
  source_inbox_event_id: string;
  /**
   * Deterministic validation rule identifier/version (never raw text or LLM score).
   * TRUST BOUNDARY: `recordRefusalEvidence()` decrypts the persisted source inbox
   * event payload via the store's decryption boundary and runs
   * `evaluateExplicitRefusal()` internally — callers cannot supply text or booleans.
   */
  validation_rule_id: string;
  explicit_refusal: boolean;
  status: "valid" | "invalidated";
  created_at: string;
}

export interface ServiceabilityCheckRecord {
  id: string;
  tenant_id: string;
  conversation_id: string;
  shipment_id: string;
  pincode: string;
  serviceable: boolean;
  checked_at: string;
  expires_at: string;
  source_version: string;
}

export interface ActionAuthorizationSnapshot {
  id: string;
  tenant_id: string;
  conversation_id: string;
  shipment_id: string;
  ndr_id: string;
  action: OperationAction;
  confirmation_id: string | null;
  confirmation_generation: number | null;
  refusal_evidence_id: string | null;
  serviceability_check_id: string | null;
  source_event_id: string;
  initiated_by: "customer" | "agent" | "ops_user";
  canonical_schema_version: string;
  normalized_payload_hash: string;
  conversation_version: number;
  created_at: string;
  /** Null ONLY for non-expiring STOP-created opt_out authorizations. */
  expires_at: string | null;
  status: AuthorizationStatus;
}

export interface OperationRecord {
  id: string;
  tenant_id: string;
  conversation_id: string;
  /** Indexed shipment identity (e.g. AWB) used for shipment-level opt_out uniqueness. */
  shipment_id?: string;
  /** Linked immutable authorization snapshot ID. */
  authorization_id?: string;
  action: OperationAction;
  idempotency_key: string;
  canonical_schema_version?: string;
  normalized_payload_hash?: string;
  request_payload_encrypted: string;
  request_payload_hash?: string;
  status: OperationStatus;
  disposition?: OperationalDisposition;
  /** Sticky once set by STOP/HUMAN_TAKEOVER on an already-dispatched non-opt_out op. */
  suppressed_by_withdrawal?: boolean;
  /** Immutable once set on the first attempt's dispatch-intent commit. */
  first_dispatch_intent_at?: string | null;
  verification_status?: OperationVerificationStatus;
  verified_at?: string | null;
  tms_verified: boolean;
  attempts: number;
  last_error_code: string | null;
  next_action_at?: string | null;
  created_at: string;
  updated_at: string;
}

export interface OperationAttemptRecord {
  attempt_id: string;
  operation_id: string;
  tenant_id: string;
  attempt_number: number;
  lease_token: number;
  started_at: string;
  dispatch_intent_at: string | null;
  completed_at: string | null;
  http_status: number | null;
  outcome: OperationAttemptOutcome;
  error_code: string | null;
}

export type ExternalResultCategory =
  | "http_2xx"
  | "http_2xx_parse_error"
  | "http_4xx"
  | "http_429"
  | "http_401_403"
  | "http_408_409_5xx"
  | "local_timeout"
  | "network_error";

export interface AttemptExternalResultRecord {
  event_id: string;
  attempt_id: string;
  operation_id: string;
  tenant_id: string;
  category: ExternalResultCategory;
  http_status: number | null;
  response_fingerprint: string | null;
  observed_at: string;
}

export interface AttemptExternalResultConflictResolutionRecord {
  resolution_id: string;
  conflict_id: string;
  tenant_id: string;
  resolution: "verified_applied" | "verified_not_applied" | "escalated";
  evidence_reference: string | null;
  resolved_by: "reconciliation_worker" | "ops_user";
  recorded_at: string;
}

export interface AttemptExternalResultConflictRecord {
  conflict_id: string;
  attempt_id: string;
  operation_id: string;
  tenant_id: string;
  existing_category: ExternalResultCategory;
  conflicting_category: ExternalResultCategory;
  existing_http_status: number | null;
  conflicting_http_status: number | null;
  error_code: string;
  observed_at: string;
  /** Deprecated projection; authoritative unresolved status is absence of a resolution record. */
  resolved_at: string | null;
}

export type ClaimOutboxLeaseOnlyResult =
  | { status: "idle" }
  | {
      status: "claimed";
      outbox: OutboxEventRecord;
    }
  | {
      status: "max_attempts_exhausted";
      outboxId: string;
      operationId: string;
      conversationId: string;
    };

export type ReconciliationStatus =
  | "verification_pending"
  | "verifying"
  | "verified"
  | "not_applied"
  | "unknown"
  | "needs_review"
  | "preexisting_satisfied";

export type EvidenceClassification =
  | "verified_applied"
  | "not_applied"
  | "preexisting_satisfied"
  | "state_matches_unattributed"
  | "inconclusive"
  | "conflicting";

export interface ReconciliationJobRecord {
  id: string;
  tenant_id: string;
  conversation_id: string;
  operation_id: string;
  source_attempt_id: string | null;
  generation: number;
  source_key: string;
  status: ReconciliationStatus;
  attempts: number;
  read_attempts_started: number;
  max_attempts: number;
  next_run_at: string;
  deadline_at: string;
  lease_owner: string | null;
  lease_token: number;
  lease_expires_at: string | null;
  last_error_code: string | null;
  last_observation_id: string | null;
  created_at: string;
  updated_at: string;
  completed_at: string | null;
}

export interface ReadBackObservationRecord {
  id: string;
  tenant_id: string;
  job_id: string;
  job_generation: number;
  operation_id: string;
  source_attempt_id: string | null;
  observation_key: string;
  requested_at: string;
  response_received_at: string;
  source_updated_at: string | null;
  source_version: string | null;
  http_status: number | null;
  transport_outcome:
    | "http_2xx"
    | "http_429"
    | "http_5xx"
    | "http_4xx"
    | "local_timeout"
    | "network_error"
    | "parse_error"
    | "malformed";
  safe_error_code: string | null;
  response_fingerprint: string;
  capability_profile_version: string;
  evidence_classification: EvidenceClassification;
  evidence_codes: string[];
  encrypted_evidence_projection: string | null;
  created_at: string;
}

export type ClaimReconciliationLeaseResult =
  | { status: "idle" }
  | { status: "claimed"; job: ReconciliationJobRecord }
  | {
      status: "budget_exhausted";
      jobId: string;
      generation: number;
      operationId: string;
      conversationId: string;
      reasonCode: "RECONCILIATION_DEADLINE_EXCEEDED" | "RECONCILIATION_MAX_ATTEMPTS";
    };

export interface OperationAttemptEventRecord {
  event_id: string;
  attempt_id: string;
  operation_id: string;
  tenant_id: string;
  event_type: OperationAttemptEventType;
  http_status: number | null;
  error_code: string | null;
  recorded_at: string;
}

export interface OutboxEventRecord {
  id: string;
  tenant_id: string;
  conversation_id: string;
  kind: OutboxKind;
  operation_id: string | null;
  message_id: string | null;
  provider_idempotent: boolean;
  dispatch_metadata: Record<string, string | number | boolean>;
  status: OutboxStatus;
  attempts: number;
  max_attempts: number;
  lease_owner: string | null;
  lease_token: number;
  lease_expires_at: string | null;
  last_error_code: string | null;
  next_run_at: string;
  created_at: string;
  updated_at: string;
}

export interface ReminderJobRecord {
  id: string;
  tenant_id: string;
  conversation_id: string;
  job_key: string;
  outbox_event_id: string | null;
  status: ReminderJobStatus;
  attempts: number;
  max_attempts: number;
  lease_owner: string | null;
  lease_token: number;
  lease_expires_at: string | null;
  last_error_code: string | null;
  run_at: string;
  created_at: string;
  updated_at: string;
}

export interface TimelineEventRecord {
  id: string;
  tenant_id: string;
  conversation_id: string;
  awb: string;
  event_type: TimelineEventType;
  payload: Record<string, unknown>;
  created_at: string;
}

export class ConcurrencyConflictError extends Error {
  constructor(message = "Optimistic lock version conflict") {
    super(message);
    this.name = "ConcurrencyConflictError";
  }
}

export class PersistenceInvariantError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "PersistenceInvariantError";
  }
}

export class PayloadIntegrityConflictError extends Error {
  constructor(message = "Duplicate canonical event ID with mismatched payload hash") {
    super(message);
    this.name = "PayloadIntegrityConflictError";
  }
}

export class ConversationRoutingConflictError extends Error {
  constructor(message = "Duplicate provider message ID associated with a different conversation") {
    super(message);
    this.name = "ConversationRoutingConflictError";
  }
}

export interface LeaseClaim {
  workerId: string;
  leaseToken: number;
}

export interface StoreTx {
  /** Authoritative transaction clock (store injected clock in memory, clock_timestamp() in Postgres). */
  getTrustedNow(): Promise<Date>;
  insertInboxEvent(
    event: InsertInboxEventInput
  ): Promise<{ inserted: boolean; record: InboxEventRecord }>;
  /**
   * Stage 3D-4A-2 account-aware inbox insertion with 3 explicit outcomes:
   * - `inserted`: new canonical event persisted
   * - `duplicate_idempotent`: same key & payload_hash (no-op)
   * - `integrity_conflict`: same key & different payload_hash (original preserved + durable conflict)
   */
  insertInboxEventV2(
    event: InsertInboxEventInput & {
      provider_name: string;
      provider_account_id: string;
    }
  ): Promise<
    | { outcome: "inserted"; record: InboxEventRecord }
    | { outcome: "duplicate_idempotent"; record: InboxEventRecord }
    | {
        outcome: "integrity_conflict";
        original: InboxEventRecord;
        conflict: MessageIntegrityConflictRecord;
      }
  >;
  listMessageIntegrityConflicts(
    tenantId: string,
    providerName?: string,
    providerAccountId?: string
  ): Promise<MessageIntegrityConflictRecord[]>;
  resolveMessageIntegrityConflict(params: {
    tenantId: string;
    conflictId: string;
    resolutionStatus: "resolved_keep_original" | "resolved_escalated";
    resolvedBy: string;
    resolutionNote: string;
  }): Promise<MessageIntegrityConflictRecord>;
  listMessageIntegrityConflictAuditEvents(
    tenantId: string,
    conflictId?: string
  ): Promise<MessageIntegrityConflictAuditEvent[]>;
  /**
   * Stage 3D-4A-3 atomic synchronous inbound ingestion + control withdrawal.
   * Global lock order (Rev 4):
   *   provider_account_binding (1) -> conversation (2) -> operation (3) -> authorization (4)
   *   -> outbox (5) -> message (6) -> reminder (7) -> confirmation (8) -> inbox (9)
   * Zero LLM calls. Any throw rolls back all mutations atomically.
   */
  ingestInboundMessageWithControlAtomic(params: {
    tenantId: string;
    conversationId: string;
    providerName: string;
    providerAccountId: string;
    providerConversationId: string;
    inboxEventId: string;
    canonicalEventId: string;
    payloadHash: string;
    eventPayloadEncrypted: string;
    messageId: string;
    providerMessageId: string;
    rawTextEncrypted: string;
    stopClassification: "none" | "explicit_stop" | "ambiguous_stop";
    optOutEmptyPayloadEncrypted?: string;
    optOutEmptyPayloadHash?: string;
    timelineEventId?: string;
  }): Promise<
    | { outcome: "duplicate_idempotent"; inboxEvent: InboxEventRecord }
    | {
        outcome: "integrity_conflict";
        original: InboxEventRecord;
        conflict: MessageIntegrityConflictRecord;
      }
    | {
        outcome: "ingested";
        inboxEvent: InboxEventRecord;
        message: MessageRecord;
        conversation: PersistedConversation;
        cancelledReminderIds: string[];
        cancelledOutboundMessageIds: string[];
        suppressedInFlightMessageIds: string[];
        invalidatedConfirmations: number;
        invalidatedRefusalEvidence: number;
        optOutOperationId: string | null;
      }
  >;
  claimInboxEvent(params: {
    tenantId: string;
    inboxEventId: string;
    workerId: string;
    leaseDurationMs: number;
  }): Promise<InboxEventRecord | null>;
  renewInboxEventClaim(params: {
    tenantId: string;
    inboxEventId: string;
    claim: LeaseClaim;
    leaseDurationMs: number;
  }): Promise<boolean>;
  completeInboxEventClaim(params: {
    tenantId: string;
    inboxEventId: string;
    claim: LeaseClaim;
    newStatus: InboxClaimCompletionStatus;
    errorCode?: string | null;
    nextRetryAt?: string | null;
  }): Promise<boolean>;
  markInboxEventProcessed(params: {
    tenantId: string;
    inboxEventId: string;
  }): Promise<InboxEventRecord>;
  loadInboxEvent(
    tenantId: string,
    inboxEventId: string
  ): Promise<InboxEventRecord | null>;
  linkInboxEventToConversation(params: {
    tenantId: string;
    inboxEventId: string;
    conversationId: string;
  }): Promise<InboxEventRecord>;
  createConversation(
    conv: Omit<PersistedConversation, "version" | "created_at" | "updated_at">
  ): Promise<PersistedConversation>;
  loadConversation(
    tenantId: string,
    conversationId: string
  ): Promise<PersistedConversation | null>;
  saveConversation(
    conv: PersistedConversation,
    expectedVersion: number
  ): Promise<PersistedConversation>;
  appendMessage(
    msg: Omit<MessageRecord, "created_at">
  ): Promise<{ inserted: boolean; record: MessageRecord }>;
  createPendingConfirmation(
    rec: Omit<PendingConfirmationRecord, "created_at">
  ): Promise<PendingConfirmationRecord>;
  getActiveConfirmation(
    tenantId: string,
    conversationId: string
  ): Promise<PendingConfirmationRecord | null>;
  getConfirmationByIdAndGeneration(params: {
    tenantId: string;
    conversationId: string;
    confirmationId: string;
    generation: number;
  }): Promise<PendingConfirmationRecord | null>;
  invalidateActiveConfirmations(
    tenantId: string,
    conversationId: string
  ): Promise<number>;
  /** Evaluates expiry strictly against the persistence store's trusted clock. */
  confirmPendingConfirmation(params: {
    tenantId: string;
    conversationId: string;
    generation: number;
    action: ConfirmableActionType;
  }): Promise<PendingConfirmationRecord | null>;
  recordRefusalEvidence(
    rec: RecordRefusalEvidenceInput
  ): Promise<RefusalEvidenceRecord>;
  getValidRefusalEvidence(
    tenantId: string,
    conversationId: string,
    confirmationGeneration: number
  ): Promise<RefusalEvidenceRecord | null>;
  invalidateRefusalEvidence(
    tenantId: string,
    conversationId: string
  ): Promise<number>;
  createOperation(
    op: Omit<OperationRecord, "created_at" | "updated_at">
  ): Promise<OperationRecord>;
  recordOperationAttempt(params: {
    tenantId: string;
    operationId: string;
    errorCode?: string | null;
  }): Promise<OperationRecord>;
  updateOperationStatus(params: {
    tenantId: string;
    operationId: string;
    status: OperationStatus;
    tmsVerified: boolean;
    errorCode?: string | null;
    disposition?: OperationalDisposition;
    nextActionAt?: string | null;
  }): Promise<OperationRecord>;
  getOperation(
    tenantId: string,
    operationId: string
  ): Promise<OperationRecord | null>;
  getOperationAttempt(
    tenantId: string,
    attemptId: string
  ): Promise<OperationAttemptRecord | null>;
  getOutboxById(
    tenantId: string,
    outboxId: string
  ): Promise<OutboxEventRecord | null>;
  listOperationsForConversation(
    tenantId: string,
    conversationId: string
  ): Promise<OperationRecord[]>;
  getOutboxForOperation(
    tenantId: string,
    operationId: string
  ): Promise<OutboxEventRecord | null>;
  createServiceabilityCheck(
    rec: ServiceabilityCheckRecord
  ): Promise<ServiceabilityCheckRecord>;
  getServiceabilityCheck(
    tenantId: string,
    checkId: string
  ): Promise<ServiceabilityCheckRecord | null>;
  /**
   * Optional transaction-scoped, advisory-locked brand policy lookup executed
   * on the active transaction client (never an independent pool connection).
   */
  getBrandConfigLocked?(
    tenantId: string,
    brandId: string
  ): Promise<import("./brand-config").BrandConfig>;
  createAuthorizationSnapshot(
    rec: Omit<ActionAuthorizationSnapshot, "created_at">
  ): Promise<ActionAuthorizationSnapshot>;
  getAuthorizationSnapshot(
    tenantId: string,
    authorizationId: string
  ): Promise<ActionAuthorizationSnapshot | null>;
  /**
   * Stage 3C-1R atomic operation creation for the four confirmation-based actions
   * (reattempt, address_update, prepaid, rto).
   */
  createConfirmedOperationAtomic(params: {
    tenantId: string;
    conversationId: string;
    authorizationId: string;
    expectedConversationVersion: number;
    operationId: string;
    outboxId: string;
    timelineEventId: string;
    idempotencyKey: string;
    requestPayloadEncrypted: string;
    requestPayloadHash: string;
  }): Promise<{
    authorization: ActionAuthorizationSnapshot;
    operation: OperationRecord;
    outbox: OutboxEventRecord;
    conversation: PersistedConversation;
  }>;
  /**
   * Stage 3C-1R STOP handler for operations: cancels unsent non-opt_out ops,
   * sets sticky suppressed_by_withdrawal=true on dispatched non-opt_out ops,
   * and atomically creates/reuses the single shipment-level opt_out operation.
   */
  handleStopForOperations(params: {
    tenantId: string;
    conversationId: string;
    stopSourceEventId: string;
    newAuthorizationId: string;
    newOperationId: string;
    newOutboxId: string;
    newIdempotencyKey: string;
    emptyPayloadEncrypted: string;
    emptyPayloadHash: string;
    timelineEventId: string;
  }): Promise<{
    cancelledOperationIds: string[];
    suppressedOperationIds: string[];
    optOutOperation: OperationRecord;
    reusedExistingOptOut: boolean;
  }>;
  /**
   * Stage 3C-1R HUMAN_TAKEOVER handler for operations: cancels unsent non-opt_out ops
   * and sets sticky suppressed_by_withdrawal=true on dispatched non-opt_out ops.
   * Never auto-creates an opt_out operation.
   */
  handleHumanTakeoverForOperations(params: {
    tenantId: string;
    conversationId: string;
  }): Promise<{
    cancelledOperationIds: string[];
    suppressedOperationIds: string[];
  }>;
  createOperationAttempt(params: {
    attemptId: string;
    startEventId: string;
    tenantId: string;
    operationId: string;
    outboxId: string;
    claim: LeaseClaim;
  }): Promise<OperationAttemptRecord>;
  recordAttemptDispatchIntent(params: {
    tenantId: string;
    attemptId: string;
    outboxId: string;
    claim: LeaseClaim;
    eventId: string;
  }): Promise<{ attempt: OperationAttemptRecord; operation: OperationRecord }>;
  completeOperationAttempt(params: {
    tenantId: string;
    attemptId: string;
    eventId: string;
    eventType: OperationAttemptEventType;
    outcome: OperationAttemptOutcome;
    httpStatus?: number | null;
    errorCode?: string | null;
  }): Promise<OperationAttemptRecord>;
  listOperationAttempts(
    tenantId: string,
    operationId: string
  ): Promise<OperationAttemptRecord[]>;
  listOperationAttemptEvents(
    tenantId: string,
    operationId: string
  ): Promise<OperationAttemptEventRecord[]>;
  /** Confirmed no-mutation 429: both operation & outbox in_flight -> pending using trusted store time + retryAfterMs. */
  applyRateLimitDeferral(params: {
    tenantId: string;
    operationId: string;
    attemptId: string;
    outboxId: string;
    claim: LeaseClaim;
    retryAfterMs: number;
    errorCode?: string | null;
  }): Promise<boolean>;
  /** Guarded blocked -> pending & dead_letter -> pending operator recovery. */
  recoverBlockedOperation(params: {
    tenantId: string;
    operationId: string;
    outboxId: string;
    optOutStillRequiredAndUnverified?: boolean;
  }): Promise<{ operation: OperationRecord; outbox: OutboxEventRecord }>;
  /** Guarded unknown -> pending retry (applies to opt_out too). */
  retryUnknownOperation(params: {
    tenantId: string;
    operationId: string;
    outboxId: string;
    notAppliedProven: boolean;
    idempotencyVerified: boolean;
    optOutStillRequiredAndUnverified?: boolean;
    nextRunAtIso?: string;
  }): Promise<{ operation: OperationRecord; outbox: OutboxEventRecord }>;
  enqueueOutboxEvent(
    evt: Omit<
      OutboxEventRecord,
      "attempts" | "lease_owner" | "lease_token" | "lease_expires_at" | "created_at" | "updated_at"
    >
  ): Promise<OutboxEventRecord>;
  claimNextOutboxEvent(params: {
    tenantId: string;
    workerId: string;
    leaseDurationMs: number;
  }): Promise<OutboxEventRecord | null>;
  /**
   * Stage 3C-3A deadlock-free TX 1 claim: locks/updates ONLY the outbox row
   * without reading/locking/mutating the operation row.
   */
  claimOutboxLeaseOnly(params: {
    tenantId: string;
    workerId: string;
    leaseDurationMs: number;
    /** Optional exact operation scope (used by synchronous eval dispatch). */
    targetOperationId?: string;
  }): Promise<ClaimOutboxLeaseOnlyResult>;
  recordAttemptExternalResult(params: {
    tenantId: string;
    attemptId: string;
    operationId: string;
    category: ExternalResultCategory;
    httpStatus: number | null;
    responseFingerprint: string | null;
  }): Promise<{
    result: "inserted" | "duplicate_idempotent" | "conflict_recorded";
    record: AttemptExternalResultRecord;
    conflict?: AttemptExternalResultConflictRecord;
  }>;
  getAttemptExternalResult(
    tenantId: string,
    attemptId: string
  ): Promise<AttemptExternalResultRecord | null>;
  listUnresolvedExternalResultConflicts(
    tenantId: string
  ): Promise<AttemptExternalResultConflictRecord[]>;
  recordExternalResultConflictResolution(params: {
    resolutionId: string;
    conflictId: string;
    tenantId: string;
    resolution: AttemptExternalResultConflictResolutionRecord["resolution"];
    evidenceReference: string | null;
    resolvedBy: AttemptExternalResultConflictResolutionRecord["resolved_by"];
  }): Promise<{
    inserted: boolean;
    record: AttemptExternalResultConflictResolutionRecord;
  }>;
  // Stage 3C-3B reconciliation persistence primitives (additive only)
  enqueueReconciliationJob(params: {
    id: string;
    tenantId: string;
    conversationId: string;
    operationId: string;
    sourceAttemptId: string | null;
    sourceKey: string;
    maxAttempts?: number;
    deadlineMs?: number;
  }): Promise<{ inserted: boolean; job: ReconciliationJobRecord }>;
  claimReconciliationLeaseOnly(params: {
    tenantId: string;
    workerId: string;
    leaseDurationMs: number;
    /** Optional exact operation scope (used by synchronous eval reconciliation). */
    targetOperationId?: string;
  }): Promise<ClaimReconciliationLeaseResult>;
  getReconciliationJob(
    tenantId: string,
    jobId: string
  ): Promise<ReconciliationJobRecord | null>;
  getReconciliationJobForOperation(
    tenantId: string,
    operationId: string
  ): Promise<ReconciliationJobRecord | null>;
  recordReadBackStart(params: {
    tenantId: string;
    jobId: string;
    claim: LeaseClaim;
  }): Promise<boolean>;
  appendReadBackObservation(params: {
    id: string;
    tenantId: string;
    jobId: string;
    jobGeneration: number;
    operationId: string;
    sourceAttemptId: string | null;
    observationKey: string;
    requestedAt: string;
    responseReceivedAt: string;
    sourceUpdatedAt: string | null;
    sourceVersion: string | null;
    httpStatus: number | null;
    transportOutcome: ReadBackObservationRecord["transport_outcome"];
    safeErrorCode: string | null;
    responseFingerprint: string;
    capabilityProfileVersion: string;
    evidenceClassification: EvidenceClassification;
    evidenceCodes: string[];
    encryptedEvidenceProjection: string | null;
  }): Promise<{
    result: "inserted" | "duplicate_idempotent" | "conflict";
    record: ReadBackObservationRecord;
  }>;
  listReadBackObservations(
    tenantId: string,
    operationId: string
  ): Promise<ReadBackObservationRecord[]>;
  applyReconciliationResult(params: {
    tenantId: string;
    jobId: string;
    operationId: string;
    claim: LeaseClaim;
    jobStatus: ReconciliationStatus;
    observationId: string;
    nextRunAt?: string | null;
    errorCode?: string | null;
    operationUpdate?: {
      expectedStatus?: OperationStatus;
      expectedUpdatedAt?: string;
      status: OperationStatus;
      verificationStatus: OperationVerificationStatus;
      tmsVerified: boolean;
      disposition?: OperationalDisposition;
      nextActionAt?: string | null;
    };
  }): Promise<boolean>;
  completeOutboxEvent(params: {
    tenantId: string;
    outboxId: string;
    claim: LeaseClaim;
    newStatus: OutboxStatus;
    errorCode?: string | null;
  }): Promise<boolean>;
  reserveReminderJob(
    job: Omit<
      ReminderJobRecord,
      "outbox_event_id" | "attempts" | "lease_owner" | "lease_token" | "lease_expires_at" | "created_at" | "updated_at"
    >
  ): Promise<ReminderJobRecord>;
  cancelReminderForConversation(
    tenantId: string,
    conversationId: string
  ): Promise<{ cancelledReminderIds: string[]; cancelledOutboxIds: string[] }>;
  claimNextReminderJob(params: {
    tenantId: string;
    workerId: string;
    leaseDurationMs: number;
  }): Promise<ReminderJobRecord | null>;
  completeReminderJob(params: {
    tenantId: string;
    reminderId: string;
    claim: LeaseClaim;
    newStatus: ReminderJobStatus;
    errorCode?: string | null;
  }): Promise<boolean>;
  linkReminderToOutbox(params: {
    tenantId: string;
    reminderId: string;
    outboxEventId: string;
  }): Promise<ReminderJobRecord>;
  appendTimelineEvent(params: {
    id: string;
    tenantId: string;
    conversationId: string;
    awb: string;
    eventType: TimelineEventType;
    payload: Record<string, unknown>;
  }): Promise<TimelineEventRecord>;
  // -------------------------------------------------------------------------
  // Stage 3D-2: Messaging & reminder persistence contracts (additive only)
  // -------------------------------------------------------------------------
  getMessageById(
    tenantId: string,
    messageId: string
  ): Promise<MessageRecord | null>;
  getMessageByProviderId(
    tenantId: string,
    providerName: string,
    providerMessageId: string
  ): Promise<MessageRecord | null>;
  /** Returns up to `limit` (1..10) most recent inbound messages, oldest first, tenant-scoped. */
  listRecentInboundMessages(
    tenantId: string,
    conversationId: string,
    limit: number
  ): Promise<MessageRecord[]>;
  claimOutboundMessageLeaseOnly(params: {
    tenantId: string;
    workerId: string;
    leaseDurationMs: number;
  }): Promise<ClaimOutboundMessageLeaseResult>;
  authorizeOutboundAttemptAtomic(params: {
    tenantId: string;
    conversationId: string;
    messageId: string;
    outboxId: string;
    attemptId: string;
    claim: LeaseClaim;
    payloadHash: string;
    expectedMessageVersion?: number;
    providerName?: string;
    providerAccountId?: string | null;
    /** When true, enforces Stage 3D-4+ account-aware authorization (rejects null/unbound messages). */
    requireAccountBinding?: boolean;
    providerSupportsIdempotency?: boolean;
    idempotencyKey?: string | null;
    idempotencyRetentionExpiresAt?: string | null;
  }): Promise<
    | { authorized: true; attempt: OutboundProviderAttemptRecord; message: MessageRecord }
    | { authorized: false; reason: string }
  >;
  recordOutboundAttemptResult(params: {
    tenantId: string;
    attemptId: string;
    messageId: string;
    outboxId: string;
    claim: LeaseClaim;
    resultCategory: Exclude<OutboundAttemptResultCategory, "started_authorized">;
    providerName?: string;
    providerMessageId?: string | null;
    errorCode?: string | null;
    responseReceivedAt: string | null;
    retryAfterMs?: number;
  }): Promise<{
    applied: boolean;
    attempt: OutboundProviderAttemptRecord;
    correlatedReceiptIds: string[];
  }>;
  /**
   * Stage 3D-3B lease-fenced crash recovery for an unresolved `started_authorized` attempt.
   * Transitions `started_authorized -> unknown`, sets `reconciled_at` using trusted store clock,
   * never sets `response_received_at`, and never authorizes another provider send.
   */
  markOutboundAttemptUncertainOnRecovery(params: {
    tenantId: string;
    attemptId: string;
    messageId: string;
    outboxId: string;
    claim: LeaseClaim;
    errorCode?: string | null;
  }): Promise<{
    transitioned: boolean;
    alreadyUnknown: boolean;
    attempt: OutboundProviderAttemptRecord;
  }>;
  listOutboundAttempts(
    tenantId: string,
    messageId: string
  ): Promise<OutboundProviderAttemptRecord[]>;
  recordDeliveryReceipt(params: {
    id: string;
    tenantId: string;
    providerName: string;
    providerAccountId?: string | null;
    providerReceiptId: string;
    providerMessageId: string;
    status: DeliveryReceiptStatus;
    failedSemantics?: "definitive_delivery_failure" | "contradictory_or_ambiguous";
    payloadFingerprint: string;
    occurredAt?: string | null;
    errorCode?: string | null;
  }): Promise<{
    result: "inserted_matched" | "inserted_unmatched" | "duplicate_idempotent" | "conflict";
    receipt: ProviderDeliveryReceiptRecord;
  }>;
  listUnmatchedDeliveryReceipts(
    tenantId: string,
    providerName: string
  ): Promise<ProviderDeliveryReceiptRecord[]>;
  listDeliveryReceiptConflicts(
    tenantId: string,
    providerName?: string
  ): Promise<DeliveryReceiptConflictRecord[]>;
  correlateAcceptedOutboundAttempt(params: {
    tenantId: string;
    attemptId: string;
    messageId: string;
    outboxId: string;
    providerName?: string;
    providerAccountId?: string | null;
  }): Promise<{
    correlated: boolean;
    correlatedReceiptIds: string[];
    message: MessageRecord;
  }>;
  cancelEligibleRemindersOnInboundReply(params: {
    tenantId: string;
    conversationId: string;
  }): Promise<{
    cancelledReminderIds: string[];
    cancelledOutboxIds: string[];
    alreadyAuthorizedMessageIds: string[];
  }>;
  applyControlWithdrawalToOutbound(params: {
    tenantId: string;
    conversationId: string;
    cause: "STOP" | "HUMAN_TAKEOVER";
  }): Promise<{
    cancelledMessageIds: string[];
    cancelledOutboxIds: string[];
    cancelledReminderIds: string[];
    suppressedInFlightMessageIds: string[];
  }>;
  // -------------------------------------------------------------------------
  // Stage 3D-4A-1: Provider-account binding contracts (additive only)
  // -------------------------------------------------------------------------
  createProviderAccountBinding(params: {
    id: string;
    tenantId: string;
    providerName: string;
    providerAccountId: string;
    webhookSecretsEncrypted: string[];
  }): Promise<Omit<ProviderAccountBindingRecord, "webhook_secrets_encrypted">>;
  disableProviderAccountBinding(params: {
    tenantId: string;
    providerName: string;
    providerAccountId: string;
    disabledBy: string;
  }): Promise<Omit<ProviderAccountBindingRecord, "webhook_secrets_encrypted">>;
  rotateProviderAccountWebhookSecrets(params: {
    tenantId: string;
    providerName: string;
    providerAccountId: string;
    newSecretsEncrypted: string[];
    rotatedBy: string;
  }): Promise<Omit<ProviderAccountBindingRecord, "webhook_secrets_encrypted">>;
  getProviderAccountBinding(params: {
    providerName: string;
    providerAccountId: string;
  }): Promise<Omit<ProviderAccountBindingRecord, "webhook_secrets_encrypted"> | null>;
  getProviderAccountVerificationSecrets(params: {
    providerName: string;
    providerAccountId: string;
  }): Promise<
    | { status: "active"; tenantId: string; secretsEncrypted: string[] }
    | { status: "not_found" }
    | { status: "inactive" }
    | { status: "missing_secrets" }
  >;
}

export interface ConversationStore {
  withTransaction<T>(fn: (tx: StoreTx) => Promise<T>): Promise<T>;
}

export type _UnusedTypeChecks = {
  a: ProposedActionType;
  b: ReminderStatus;
};
