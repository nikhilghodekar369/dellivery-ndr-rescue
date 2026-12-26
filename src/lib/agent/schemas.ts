/**
 * Zod validation schemas for M3 Conversation Agent payloads.
 *
 * Uses the real `zod` package with strict validation and no silent coercion.
 */

import { z } from "zod";

import type {
  ConversationRecord,
  CustomerConfirmation,
  ExtractedEntities,
  ExtractionResult,
  ProposedAction,
  ProposedActionType,
  SupportedLanguage,
  ValidationResult,
  VerifiedOutcome,
} from "./types";

const TMS_BACKED_ACTIONS = new Set<ProposedActionType>([
  "reattempt",
  "address_update",
  "prepaid",
  "rto",
  "opt_out",
]);

export const SupportedLanguageSchema = z.enum(["en", "hinglish", "hi", "ta"]);

export const DeliverySlotSchema = z.enum(["morning", "afternoon", "evening"]);

export const CustomerIntentSchema = z.enum([
  "reattempt",
  "address_update",
  "prepaid",
  "rto",
  "not_ordered",
  "opt_out",
  "abuse",
  "refund_or_discount_request",
  "off_topic",
  "confirm_yes",
  "confirm_no",
  "unclear",
]);

export const ProposedActionTypeSchema = z.enum([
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

/** Ordinary payload schema; intentionally cannot represent verified payment. */
export const UnverifiedPaymentLifecycleStatusSchema = z.enum([
  "not_applicable",
  "agreed",
  "link_requested",
]);

export const PaymentStatusRecordSchema = z.object({
  status: UnverifiedPaymentLifecycleStatusSchema,
}).strict();

export const PincodeSchema = z
  .string()
  .regex(/^\d{6}$/, "Pincode must be an exact 6-digit string");

export const ExtractedEntitiesSchema = z
  .object({
    day_offset: z.number().int().min(0).max(3).nullable().optional(),
    slot: DeliverySlotSchema.nullable().optional(),
    line1: z.string().nullable().optional(),
    landmark: z.string().nullable().optional(),
    city: z.string().nullable().optional(),
    pincode: PincodeSchema.nullable().optional(),
  })
  .strict();

export const ExtractionResultSchema = z
  .object({
    language: SupportedLanguageSchema,
    intent: CustomerIntentSchema,
    confidence: z.number().min(0).max(1),
    entities: ExtractedEntitiesSchema,
  })
  .strict();

export const ProposedActionSchema = z
  .object({
    type: ProposedActionTypeSchema,
    entities: ExtractedEntitiesSchema,
    requires_confirmation: z.boolean(),
  })
  .strict();

export const ValidationResultSchema = z
  .object({
    valid: z.boolean(),
    errors: z.array(z.string()),
    checked_at: z.string().min(1),
  })
  .strict();

export const CustomerConfirmationSchema = z
  .object({
    required: z.boolean(),
    confirmed: z.boolean(),
    confirmed_at: z.string().optional(),
  })
  .strict();

/**
 * NOTE: Schema validation enforces structure and consistency for TMS operation
 * outcomes only. It cannot prove provenance and intentionally does NOT
 * establish payment completion (which is tracked separately via the trusted
 * server-side payment verification boundary in `rules.ts`).
 */
export const VerifiedOutcomeSchema = z
  .object({
    status: z.enum(["pending", "succeeded", "failed", "skipped"]),
    action: ProposedActionTypeSchema,
    idempotency_key: z.string().min(1).optional(),
    tms_verified: z.boolean(),
    completed_at: z.string().min(1).optional(),
  })
  .strict()
  .superRefine((data, ctx) => {
    if (data.tms_verified && !TMS_BACKED_ACTIONS.has(data.action)) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        message: `Conversation-only action "${data.action}" cannot have tms_verified=true`,
        path: ["tms_verified"],
      });
    }
    if (data.status === "succeeded") {
      if (data.tms_verified !== true) {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          message: "Outcome cannot be succeeded unless tms_verified is true",
          path: ["tms_verified"],
        });
      }
      if (!data.idempotency_key) {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          message: "Succeeded outcome requires a non-empty idempotency_key",
          path: ["idempotency_key"],
        });
      }
    }
    if (
      (data.status === "pending" ||
        data.status === "failed" ||
        data.status === "skipped") &&
      data.tms_verified
    ) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        message: `Outcome with status "${data.status}" cannot have tms_verified=true`,
        path: ["tms_verified"],
      });
    }
  });

export function safeParseLanguage(value: unknown) {
  return SupportedLanguageSchema.safeParse(value) as z.ZodSafeParseResult<SupportedLanguage>;
}

export function safeParseSlot(value: unknown) {
  return DeliverySlotSchema.safeParse(value);
}

export function safeParsePincode(value: unknown) {
  return PincodeSchema.safeParse(value);
}

export function safeParseEntities(value: unknown) {
  return ExtractedEntitiesSchema.safeParse(value) as z.ZodSafeParseResult<ExtractedEntities>;
}

export function safeParseExtractionResult(value: unknown) {
  return ExtractionResultSchema.safeParse(value) as z.ZodSafeParseResult<ExtractionResult>;
}

export function safeParseProposedAction(value: unknown) {
  return ProposedActionSchema.safeParse(value) as z.ZodSafeParseResult<ProposedAction>;
}

export function safeParseValidationResult(value: unknown) {
  return ValidationResultSchema.safeParse(value) as z.ZodSafeParseResult<ValidationResult>;
}

export function safeParseCustomerConfirmation(value: unknown) {
  return CustomerConfirmationSchema.safeParse(value) as z.ZodSafeParseResult<CustomerConfirmation>;
}

export const ConversationStateSchema = z.enum([
  "NEW",
  "CONTACT_PENDING",
  "AWAITING_CUSTOMER",
  "COLLECTING_INFORMATION",
  "AWAITING_CONFIRMATION",
  "ACTION_PENDING",
  "ACTION_SUCCEEDED",
  "REMINDER_SCHEDULED",
  "RESOLVED",
  "HUMAN_TAKEOVER",
  "OPTED_OUT",
  "CLOSED",
  "FAILED",
]);

export const ReminderStatusSchema = z.enum([
  "none",
  "reserved",
  "sent",
  "cancelled",
]);

const TERMINAL_STATES_SET = new Set([
  "RESOLVED",
  "OPTED_OUT",
  "CLOSED",
  "FAILED",
]);

/**
 * Strict runtime validation schema for persisted ConversationRecord payloads.
 * Mirrors `validateConversationRecordConsistency()` invariants so DB-loaded
 * records cannot bypass TypeScript checks at runtime.
 */
export const ConversationRecordSchema = z
  .object({
    state: ConversationStateSchema,
    reminder_count: z.union([z.literal(0), z.literal(1)]),
    reminder_status: ReminderStatusSchema,
    replied_after_reminder: z.boolean().optional(),
    previous_state: ConversationStateSchema.optional(),
    ai_paused: z.boolean(),
  })
  .strict()
  .superRefine((record, ctx) => {
    if (
      (record.reminder_count === 0 && record.reminder_status !== "none") ||
      (record.reminder_count === 1 && record.reminder_status === "none")
    ) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        message: "REMINDER_COUNT_STATUS_MISMATCH",
        path: ["reminder_count"],
      });
    }
    if (record.state === "REMINDER_SCHEDULED") {
      if (record.reminder_status !== "reserved") {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          message: "REMINDER_SCHEDULED_NOT_RESERVED",
          path: ["reminder_status"],
        });
      }
      if (record.ai_paused) {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          message: "REMINDER_SCHEDULED_WITH_AI_PAUSED",
          path: ["ai_paused"],
        });
      }
      if (record.replied_after_reminder) {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          message: "REMINDER_SCHEDULED_WITH_REPLY_FLAG",
          path: ["replied_after_reminder"],
        });
      }
    }
    if (record.state === "ACTION_PENDING" && record.ai_paused) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        message: "ACTION_PENDING_WITH_AI_PAUSED",
        path: ["ai_paused"],
      });
    }
    if (record.state === "HUMAN_TAKEOVER") {
      if (!record.ai_paused) {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          message: "HUMAN_TAKEOVER_WITHOUT_AI_PAUSE",
          path: ["ai_paused"],
        });
      }
      if (record.reminder_status === "reserved") {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          message: "HUMAN_TAKEOVER_WITH_RESERVED_REMINDER",
          path: ["reminder_status"],
        });
      }
      if (
        !record.previous_state ||
        TERMINAL_STATES_SET.has(record.previous_state) ||
        record.previous_state === "REMINDER_SCHEDULED" ||
        record.previous_state === "HUMAN_TAKEOVER"
      ) {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          message: "HUMAN_TAKEOVER_INVALID_PREVIOUS_STATE",
          path: ["previous_state"],
        });
      }
    }
    if (record.state === "OPTED_OUT") {
      if (!record.ai_paused) {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          message: "OPTED_OUT_WITHOUT_AI_PAUSE",
          path: ["ai_paused"],
        });
      }
      if (record.reminder_status === "reserved") {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          message: "OPTED_OUT_WITH_RESERVED_REMINDER",
          path: ["reminder_status"],
        });
      }
    }
    if (
      record.reminder_status === "reserved" &&
      record.state !== "REMINDER_SCHEDULED"
    ) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        message: "RESERVED_REMINDER_OUTSIDE_REMINDER_SCHEDULED",
        path: ["reminder_status"],
      });
    }
    if (
      record.previous_state !== undefined &&
      record.state !== "HUMAN_TAKEOVER"
    ) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        message: "PREVIOUS_STATE_OUTSIDE_HUMAN_TAKEOVER",
        path: ["previous_state"],
      });
    }
    if (
      TERMINAL_STATES_SET.has(record.state) &&
      record.previous_state !== undefined
    ) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        message: "TERMINAL_STATE_WITH_PREVIOUS_STATE",
        path: ["previous_state"],
      });
    }
    if (record.replied_after_reminder && record.reminder_status !== "sent") {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        message: "REPLIED_AFTER_REMINDER_WITHOUT_SENT_STATUS",
        path: ["replied_after_reminder"],
      });
    }
  });

export function safeParseConversationRecord(value: unknown) {
  return ConversationRecordSchema.safeParse(
    value
  ) as z.ZodSafeParseResult<ConversationRecord>;
}

export function safeParseVerifiedOutcome(value: unknown) {
  return VerifiedOutcomeSchema.safeParse(value) as z.ZodSafeParseResult<VerifiedOutcome>;
}
