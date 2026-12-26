/**
 * Pure, deterministic state machine for M3 Conversation Agent.
 *
 * - Rejects invalid transitions.
 * - Terminal states (`RESOLVED`, `OPTED_OUT`, `CLOSED`, `FAILED`) reject further transitions.
 * - Global `STOP` and `HUMAN_TAKEOVER` supported from any non-terminal state.
 * - Enforces persistent reminder cap: `reminder_count` can never exceed 1.
 * - Does not cancel or roll back in-flight TMS requests (reconciliation lives in orchestrator).
 */

import type { ConversationRecord, ConversationState } from "./types";

export type StateEvent =
  | { type: "PREPARE_CONTACT" }
  | { type: "OUTBOUND_SENT" }
  | { type: "CUSTOMER_PARTIAL_INFO" }
  | { type: "READY_FOR_CONFIRMATION" }
  | { type: "CUSTOMER_CONFIRMED" }
  | { type: "CUSTOMER_REPLIED" }
  | { type: "SCHEDULE_REMINDER" }
  | { type: "SEND_REMINDER" }
  | { type: "REMINDER_EXHAUSTED" }
  | { type: "ACTION_VERIFIED_SUCCESS" }
  | { type: "ACTION_UNRECOVERABLE_FAILURE" }
  | { type: "MARK_RESOLVED" }
  | { type: "CLOSE_POLITELY" }
  | { type: "STOP" }
  | { type: "HUMAN_TAKEOVER" }
  | { type: "HUMAN_RELEASE" };

export const TERMINAL_STATES = new Set<ConversationState>([
  "RESOLVED",
  "OPTED_OUT",
  "CLOSED",
  "FAILED",
]);

export interface TransitionResult {
  allowed: boolean;
  record: ConversationRecord;
  reason?: string;
  /** Signals orchestrator to raise an ops escalation/alert (e.g., no reply after reminder). */
  escalate_ops?: boolean;
}

export function validateConversationRecordConsistency(
  record: ConversationRecord
): { valid: boolean; errors: string[] } {
  const errors: string[] = [];
  if (
    (record.reminder_count === 0 && record.reminder_status !== "none") ||
    (record.reminder_count === 1 && record.reminder_status === "none")
  ) {
    errors.push("REMINDER_COUNT_STATUS_MISMATCH");
  }
  if (record.state === "REMINDER_SCHEDULED") {
    if (record.reminder_status !== "reserved") {
      errors.push("REMINDER_SCHEDULED_NOT_RESERVED");
    }
    if (record.ai_paused) {
      errors.push("REMINDER_SCHEDULED_WITH_AI_PAUSED");
    }
    if (record.replied_after_reminder) {
      errors.push("REMINDER_SCHEDULED_WITH_REPLY_FLAG");
    }
  }
  if (record.state === "ACTION_PENDING" && record.ai_paused) {
    errors.push("ACTION_PENDING_WITH_AI_PAUSED");
  }
  if (record.state === "HUMAN_TAKEOVER") {
    if (!record.ai_paused) {
      errors.push("HUMAN_TAKEOVER_WITHOUT_AI_PAUSE");
    }
    if (record.reminder_status === "reserved") {
      errors.push("HUMAN_TAKEOVER_WITH_RESERVED_REMINDER");
    }
    if (
      !record.previous_state ||
      isTerminalState(record.previous_state) ||
      record.previous_state === "REMINDER_SCHEDULED" ||
      record.previous_state === "HUMAN_TAKEOVER"
    ) {
      errors.push("HUMAN_TAKEOVER_INVALID_PREVIOUS_STATE");
    }
  }
  if (record.state === "OPTED_OUT") {
    if (!record.ai_paused) {
      errors.push("OPTED_OUT_WITHOUT_AI_PAUSE");
    }
    if (record.reminder_status === "reserved") {
      errors.push("OPTED_OUT_WITH_RESERVED_REMINDER");
    }
  }
  if (
    record.reminder_status === "reserved" &&
    record.state !== "REMINDER_SCHEDULED"
  ) {
    errors.push("RESERVED_REMINDER_OUTSIDE_REMINDER_SCHEDULED");
  }
  if (
    record.previous_state !== undefined &&
    record.state !== "HUMAN_TAKEOVER"
  ) {
    errors.push("PREVIOUS_STATE_OUTSIDE_HUMAN_TAKEOVER");
  }
  if (isTerminalState(record.state) && record.previous_state !== undefined) {
    errors.push("TERMINAL_STATE_WITH_PREVIOUS_STATE");
  }
  if (record.replied_after_reminder && record.reminder_status !== "sent") {
    errors.push("REPLIED_AFTER_REMINDER_WITHOUT_SENT_STATUS");
  }
  return { valid: errors.length === 0, errors };
}

export function isTerminalState(state: ConversationState): boolean {
  return TERMINAL_STATES.has(state);
}

export function canAiRespond(record: ConversationRecord): boolean {
  return (
    !record.ai_paused &&
    record.state !== "HUMAN_TAKEOVER" &&
    !isTerminalState(record.state)
  );
}

export function transitionConversation(
  record: ConversationRecord,
  event: StateEvent
): TransitionResult {
  if (isTerminalState(record.state)) {
    return {
      allowed: false,
      record,
      reason: `Cannot transition from terminal state ${record.state}`,
    };
  }

  // Global STOP transition from any non-terminal state; cancels reserved reminder
  // and clears previous_state so terminal record consistency invariants hold.
  if (event.type === "STOP") {
    return {
      allowed: true,
      record: {
        ...record,
        state: "OPTED_OUT",
        previous_state: undefined,
        reminder_status:
          record.reminder_status === "reserved"
            ? "cancelled"
            : record.reminder_status,
        ai_paused: true,
      },
    };
  }

  // Global human takeover immediately pauses AI, cancels any reserved reminder,
  // and ensures release cannot restore REMINDER_SCHEDULED.
  if (event.type === "HUMAN_TAKEOVER") {
    const safePrevious =
      record.state === "HUMAN_TAKEOVER"
        ? record.previous_state
        : record.state === "REMINDER_SCHEDULED"
          ? "AWAITING_CUSTOMER"
          : record.state;
    return {
      allowed: true,
      record: {
        ...record,
        previous_state: safePrevious,
        state: "HUMAN_TAKEOVER",
        reminder_status:
          record.reminder_status === "reserved"
            ? "cancelled"
            : record.reminder_status,
        ai_paused: true,
      },
    };
  }

  switch (record.state) {
    case "NEW":
      if (event.type === "PREPARE_CONTACT") {
        return { allowed: true, record: { ...record, state: "CONTACT_PENDING" } };
      }
      break;

    case "CONTACT_PENDING":
      if (event.type === "OUTBOUND_SENT") {
        return { allowed: true, record: { ...record, state: "AWAITING_CUSTOMER" } };
      }
      break;

    case "AWAITING_CUSTOMER":
      if (event.type === "CUSTOMER_REPLIED") {
        return {
          allowed: true,
          record: {
            ...record,
            replied_after_reminder:
              record.reminder_status === "sent"
                ? true
                : record.replied_after_reminder,
          },
        };
      }
      if (event.type === "CUSTOMER_PARTIAL_INFO") {
        return {
          allowed: true,
          record: {
            ...record,
            state: "COLLECTING_INFORMATION",
            replied_after_reminder:
              record.reminder_status === "sent"
                ? true
                : record.replied_after_reminder,
          },
        };
      }
      if (event.type === "READY_FOR_CONFIRMATION") {
        return {
          allowed: true,
          record: {
            ...record,
            state: "AWAITING_CONFIRMATION",
            replied_after_reminder:
              record.reminder_status === "sent"
                ? true
                : record.replied_after_reminder,
          },
        };
      }
      if (event.type === "SCHEDULE_REMINDER") {
        if (record.reminder_count >= 1 || record.reminder_status !== "none") {
          return {
            allowed: false,
            record,
            reason: "Reminder limit (1) already reserved or consumed",
          };
        }
        return {
          allowed: true,
          record: {
            ...record,
            state: "REMINDER_SCHEDULED",
            reminder_count: 1,
            reminder_status: "reserved",
          },
        };
      }
      if (event.type === "REMINDER_EXHAUSTED") {
        if (
          record.reminder_status !== "sent" ||
          record.reminder_count !== 1 ||
          record.replied_after_reminder === true
        ) {
          return {
            allowed: false,
            record,
            reason:
              "REMINDER_EXHAUSTED requires sent reminder, count=1, and no subsequent customer reply",
          };
        }
        return {
          allowed: true,
          record: { ...record, state: "CLOSED" },
          escalate_ops: true,
        };
      }
      if (event.type === "CLOSE_POLITELY") {
        return { allowed: true, record: { ...record, state: "CLOSED" } };
      }
      break;

    case "COLLECTING_INFORMATION":
      if (event.type === "CUSTOMER_PARTIAL_INFO") {
        return { allowed: true, record };
      }
      if (event.type === "READY_FOR_CONFIRMATION") {
        return {
          allowed: true,
          record: { ...record, state: "AWAITING_CONFIRMATION" },
        };
      }
      if (event.type === "CLOSE_POLITELY") {
        return { allowed: true, record: { ...record, state: "CLOSED" } };
      }
      break;

    case "AWAITING_CONFIRMATION":
      if (event.type === "CUSTOMER_CONFIRMED") {
        return { allowed: true, record: { ...record, state: "ACTION_PENDING" } };
      }
      if (event.type === "CUSTOMER_PARTIAL_INFO") {
        return {
          allowed: true,
          record: { ...record, state: "COLLECTING_INFORMATION" },
        };
      }
      if (event.type === "CLOSE_POLITELY") {
        return { allowed: true, record: { ...record, state: "CLOSED" } };
      }
      break;

    case "REMINDER_SCHEDULED":
      if (event.type === "SEND_REMINDER") {
        if (record.reminder_status !== "reserved") {
          return {
            allowed: false,
            record,
            reason: "Reminder must be reserved and not already sent/cancelled",
          };
        }
        return {
          allowed: true,
          record: {
            ...record,
            state: "AWAITING_CUSTOMER",
            reminder_count: 1,
            reminder_status: "sent",
          },
        };
      }
      if (event.type === "CUSTOMER_REPLIED") {
        return {
          allowed: true,
          record: {
            ...record,
            state: "AWAITING_CUSTOMER",
            reminder_status: "cancelled",
          },
        };
      }
      break;

    case "ACTION_PENDING":
      if (event.type === "ACTION_VERIFIED_SUCCESS") {
        return {
          allowed: true,
          record: { ...record, state: "ACTION_SUCCEEDED" },
        };
      }
      if (event.type === "ACTION_UNRECOVERABLE_FAILURE") {
        return { allowed: true, record: { ...record, state: "FAILED" } };
      }
      break;

    case "ACTION_SUCCEEDED":
      if (event.type === "MARK_RESOLVED") {
        return { allowed: true, record: { ...record, state: "RESOLVED" } };
      }
      break;

    case "HUMAN_TAKEOVER":
      if (event.type === "HUMAN_RELEASE") {
        const restored = record.previous_state;
        if (!restored || isTerminalState(restored)) {
          return {
            allowed: false,
            record,
            reason: "Cannot release HUMAN_TAKEOVER to a missing or terminal state",
          };
        }
        return {
          allowed: true,
          record: {
            ...record,
            state: restored,
            previous_state: undefined,
            ai_paused: false,
          },
        };
      }
      return {
        allowed: false,
        record,
        reason: "AI transitions blocked while in HUMAN_TAKEOVER",
      };
  }

  return {
    allowed: false,
    record,
    reason: `Invalid transition: ${record.state} + ${event.type}`,
  };
}
