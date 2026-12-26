/**
 * Core TypeScript types for the M3 Conversation Agent foundation.
 *
 * Strictly separates LLM extraction / proposed actions from verified TMS outcomes.
 * Extraction confidence never bypasses deterministic validation or customer confirmation.
 */

export type SupportedLanguage = "en" | "hinglish" | "hi" | "ta";

export type DeliverySlot = "morning" | "afternoon" | "evening";

export type NdrReasonCode =
  | "CUSTOMER_NOT_REACHABLE"
  | "ADDRESS_ISSUE"
  | "FUTURE_DELIVERY_REQUESTED"
  | "CUSTOMER_REFUSED"
  | "COD_NOT_READY";

export type CustomerIntent =
  | "reattempt"
  | "address_update"
  | "prepaid"
  | "rto"
  | "not_ordered"
  | "opt_out"
  | "abuse"
  | "refund_or_discount_request"
  | "off_topic"
  | "confirm_yes"
  | "confirm_no"
  | "unclear";

export type ProposedActionType =
  | "reattempt"
  | "address_update"
  | "prepaid"
  | "rto"
  | "opt_out"
  | "close_politely"
  | "redirect"
  | "no_promise"
  | "escalate"
  | "ask_clarification";

/**
 * Statuses that may appear in ordinary/untrusted application data.
 * `completed_verified` is intentionally excluded: only the sealed
 * server-side verifier result can establish that state.
 */
export type UnverifiedPaymentLifecycleStatus =
  | "not_applicable"
  | "agreed"
  | "link_requested";

export type ConversationState =
  | "NEW"
  | "CONTACT_PENDING"
  | "AWAITING_CUSTOMER"
  | "COLLECTING_INFORMATION"
  | "AWAITING_CONFIRMATION"
  | "ACTION_PENDING"
  | "ACTION_SUCCEEDED"
  | "REMINDER_SCHEDULED"
  | "RESOLVED"
  | "HUMAN_TAKEOVER"
  | "OPTED_OUT"
  | "CLOSED"
  | "FAILED";

export interface ExtractedEntities {
  day_offset?: number | null;
  slot?: DeliverySlot | null;
  line1?: string | null;
  landmark?: string | null;
  city?: string | null;
  /** Pincode must always be a string (preserving leading zeros / format). */
  pincode?: string | null;
}

export interface ExtractionResult {
  language: SupportedLanguage;
  intent: CustomerIntent;
  /** 0..1 model confidence. Never bypasses validation or confirmation. */
  confidence: number;
  entities: ExtractedEntities;
}

export interface ProposedAction {
  type: ProposedActionType;
  entities: ExtractedEntities;
  requires_confirmation: boolean;
}

export interface ValidationResult {
  valid: boolean;
  errors: string[];
  checked_at: string;
}

export interface CustomerConfirmation {
  required: boolean;
  confirmed: boolean;
  confirmed_at?: string;
}

export const TMS_BACKED_ACTIONS = new Set<ProposedActionType>([
  "reattempt",
  "address_update",
  "prepaid",
  "rto",
  "opt_out",
]);

export interface VerifiedOutcome {
  status: "pending" | "succeeded" | "failed" | "skipped";
  action: ProposedActionType;
  idempotency_key?: string;
  /** Must only be true after a verified TMS response on a TMS-backed action. */
  tms_verified: boolean;
  /** Payment lifecycle is tracked separately from TMS write-back success. */
  completed_at?: string;
}

export interface PaymentStatusRecord {
  /** Untrusted operational status only; never proof that payment completed. */
  status: UnverifiedPaymentLifecycleStatus;
}

export type ReminderStatus = "none" | "reserved" | "sent" | "cancelled";

export interface ConversationRecord {
  state: ConversationState;
  /** Persistent counter capped at 1 (0 = unused, 1 = reserved/consumed). */
  reminder_count: 0 | 1;
  /** Explicit lifecycle for reservation, send, and reply cancellation. */
  reminder_status: ReminderStatus;
  /** True once a customer replies after a sent reminder (invalidates timeout). */
  replied_after_reminder?: boolean;
  /** State preserved when entering HUMAN_TAKEOVER so release can restore it. */
  previous_state?: ConversationState;
  ai_paused: boolean;
}
