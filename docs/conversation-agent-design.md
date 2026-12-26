# M3 — Conversation Agent Design (Dellivery NDR Rescue)

> **Status:** Design document only. No M3 agent code has been implemented yet.  
> **Scope:** Consistent with `docs/discovery.md`, the verified pilot pack (`ndr_events.jsonl`, `sample_conversations.jsonl`, `client_brief.md`, `kickoff_transcript.md`), and `src/lib/tms/types.ts`.

---

## 1. Architecture

The agent is a **controlled, state-driven pipeline** — never an unrestricted chatbot. The LLM **never** calls a TMS write endpoint directly; it extracts structured intent, language, and entities that deterministic backend code validates and executes.

```text
Customer Message (en | hinglish | hi | ta)
  │
  ▼
Conversation Orchestrator
  ├── Loads: shipment (TMS/DB), conversation state, brand config (G2)
  ├── Masks PII before LLM prompt & logs
  ▼
LLM Extractor (structured JSON output only)
  ├── Language, script, intent, entities, sentiment/abuse flags
  ▼
Deterministic Rules & Validation Engine
  ├── Checks STOP, abuse, refund/discount promise blocks, date/slot bounds, pincode serviceability
  ├── Checks brand permissions (allowed actions, tone, languages)
  ▼
Conversation State Machine
  ├── Validates allowed state transition & concurrency lock (AI vs. human takeover)
  ├── Selects next prompt / clarifying question / confirmation / action
  ▼
Action Executor
  ├── Calls M2 TMS client with deterministic Idempotency-Key
  ├── Writes event timeline (M4) & message store
  └── Emits customer reply (or hands off to M5 Ops Console)
```

**Component responsibilities:**
- **Conversation Orchestrator:** Single entry point for both WhatsApp-style chat/eval API (`POST /api/eval/conversations`, `POST /api/eval/conversations/{id}/messages`) and inbound customer webhooks. Coordinates locking, persistence, and response assembly.
- **LLM Responsibilities & Limitations:** Only performs language/script detection, intent classification, entity extraction, and natural-language reply phrasing from validated templates/facts. Cannot decide business rules, bypass validation, promise refunds/discounts, or invoke TMS writes.
- **Deterministic Rules/Validation Engine:** Enforces date windows (today to +3 days, excluding Sundays), slots (`morning`, `afternoon`, `evening`), pincode serviceability lookup before address writes, `STOP` detection, abuse detection, and no-promise guardrails.
- **State Machine:** Explicit, persisted finite state machine (Section 3) preventing invalid transitions and double actions.
- **Action Executor:** Runs validated write-backs through the M2 TMS client (`~28 req/min` headroom under the documented `30 req/min/key` limit, `Retry-After` on HTTP `429`, bounded retries with backoff + jitter, deterministic `Idempotency-Key`).
- **Message Storage & Timeline:** Persists every customer turn, masked LLM trace, state transition, validation result, and TMS write-back attempt/outcome for M4/M5.
- **Reminder Scheduler:** Durable job/record enforcing a maximum of **one** reminder per conversation.
- **Human Takeover:** Pauses automated AI replies immediately when an ops agent claims a conversation in M5.

---

## 2. Failure-Reason-Specific Flows

Verified `reason_code` values in `ndr_events.jsonl` (2,000 events) and `sample_conversations.jsonl` (300 conversations):
- `CUSTOMER_NOT_REACHABLE` (757 NDRs / 101 sample convs)
- `ADDRESS_ISSUE` (462 / 70)
- `FUTURE_DELIVERY_REQUESTED` (270 / 47)
- `CUSTOMER_REFUSED` (266 / 45)
- `COD_NOT_READY` (245 / 37)

*(Note: `NOT_ORDERED` is **not** a separate `reason_code` in the dataset; "I never ordered this" is handled as a conversational branch under `CUSTOMER_REFUSED` or any flow where the customer raises it.)*

### 2.1 `CUSTOMER_NOT_REACHABLE`
- **Initial message:** Polite alert that delivery attempt failed (no answer/switched off); ask for a convenient delivery day and slot.
- **Info to collect:** `day_offset` (0–3), `slot` (`morning` | `afternoon` | `evening`).
- **Clarifying questions:** If only date or only slot is given, ask once for the missing piece.
- **Validation:** Today through +3 days, excluding Sundays; allowed slots only.
- **Confirmation:** Repeat selected date + slot and ask customer to confirm before write-back.
- **Permitted TMS op:** Re-attempt reschedule (`reattempt`) with `Idempotency-Key`.
- **Success/Failure:** On success, confirm scheduled slot and transition to `RESOLVED`. On TMS failure/timeout, keep `ACTION_PENDING`, retry idempotently, or escalate to ops if retries exhaust.
- **Escalation:** Unclear reply after clarification, invalid date requested beyond window, or no reply after 1 reminder.

### 2.2 `ADDRESS_ISSUE`
- **Initial message:** Mention delivery failed due to address issue; ask for complete house/flat number, landmark, and 6-digit pincode.
- **Info to collect:** `line1`, `landmark`, `pincode`.
- **Clarifying questions:** Ask specifically for whichever of house number, landmark, or pincode is missing.
- **Validation:** **Mandatory pincode serviceability check** via the TMS pincode endpoint *before* any address write-back. Reject unserviceable pincodes (`must_reject_pincode`) and explain clearly without writing.
- **Confirmation:** Read back full `line1`, `landmark`, and validated `pincode` for customer confirmation.
- **Permitted TMS op:** Address update (`address_update`) with `Idempotency-Key`.
- **Success/Failure:** On success, confirm updated address → `RESOLVED`. On unserviceable pincode, explain and escalate to ops (`HUMAN_TAKEOVER`) or offer alternate pincode if customer has one.
- **Escalation:** Repeated unserviceable pincode, ambiguous address, or TMS rejection.

### 2.3 `FUTURE_DELIVERY_REQUESTED`
- **Initial message (distinct from unreachable):** Acknowledge that the customer already requested a future delivery date; do **not** ask them to start over as if they were unreachable. Clarify or confirm their requested date and preferred slot against allowed windows.
- **Info to collect:** `day_offset` (0–3), `slot`.
- **Validation:** Do **not** confuse a customer's requested future date with a confirmed TMS reschedule. If the requested date is Sunday or > +3 days, politely reject that date and offer the closest valid alternatives.
- **Confirmation:** Confirm exact valid date + slot before write-back.
- **Permitted TMS op:** Re-attempt reschedule (`reattempt`).
- **Success/Failure & Escalation:** Same as `CUSTOMER_NOT_REACHABLE`; escalate if customer insists on a date outside the allowed window.

### 2.4 `CUSTOMER_REFUSED` (including "Not Ordered" branch)
- **Initial message:** Politely ask whether delivery was refused by mistake / should be attempted again, or if they want to cancel. If customer says *"I never ordered this"*, ask gently whether a family member might have ordered it.
- **Info to collect:** Explicit intent (`reattempt` vs. confirm `rto`), plus optional slot if they want delivery.
- **Validation:** **Ambiguous refusal must never trigger automatic RTO.** Only explicit, confirmed refusal/not-ordered confirmation permits RTO. If abusive, close politely without arguing (`close_politely`).
- **Confirmation:** Explicit confirmation before marking RTO or scheduling re-attempt.
- **Permitted TMS op:** `rto` or `reattempt`.
- **Escalation:** Conflicting signals (e.g., "maybe cancel" / "call my brother"), abuse (log + polite close + flag for ops visibility).

### 2.5 `COD_NOT_READY`
- **Initial message:** Offer two options: switch to online payment (prepaid) or reschedule COD for another valid slot. **Never** offer discounts or free delivery.
- **Info to collect:** Choice (`prepaid` vs. `reattempt`), plus slot if rescheduling.
- **Validation:** Separate three distinct states: (1) customer agreed to prepaid, (2) TMS payment-mode write-back succeeded (per kickoff transcript, TMS sends the payment link), and (3) actual payment completed (never claimed without independent verification).
- **Confirmation:** Confirm before switching payment mode to prepaid.
- **Permitted TMS op:** Payment-mode switch (`prepaid`) or `reattempt`.
- **Escalation:** Customer demands discount/refund (`no_promise` guardrail), refuses both options, or payment-mode write fails.

---

## 3. State Machine

**States:**
- `NEW` — NDR ingested, conversation not yet started.
- `CONTACT_PENDING` — Ready to send initial outbound message.
- `AWAITING_CUSTOMER` — Outbound message sent, waiting for reply.
- `COLLECTING_INFORMATION` — Partial info received; asking for missing fields.
- `AWAITING_CONFIRMATION` — Validated outcome ready; waiting for customer "yes/no".
- `ACTION_PENDING` — Executing idempotent TMS write-back (concurrency-locked).
- `ACTION_SUCCEEDED` — TMS write-back verified; sending final confirmation.
- `REMINDER_SCHEDULED` — Waiting for single reminder window to elapse.
- `RESOLVED` *(terminal)* — Verified outcome completed and confirmed.
- `HUMAN_TAKEOVER` *(paused/active human)* — AI paused; ops agent owns replies.
- `OPTED_OUT` *(terminal)* — `STOP` received; TMS opt-out called; all automated sends blocked.
- `CLOSED` *(terminal)* — Polite close (e.g., abuse, unrecoverable refusal, or reminder exhausted to ops).
- `FAILED` *(terminal/alert)* — Unrecoverable system error; surfaced in ops console.

**Allowed Transitions & Guards:**
```text
NEW → CONTACT_PENDING → AWAITING_CUSTOMER
AWAITING_CUSTOMER → COLLECTING_INFORMATION | AWAITING_CONFIRMATION | REMINDER_SCHEDULED | HUMAN_TAKEOVER | OPTED_OUT | CLOSED
COLLECTING_INFORMATION → COLLECTING_INFORMATION | AWAITING_CONFIRMATION | HUMAN_TAKEOVER | OPTED_OUT | CLOSED
AWAITING_CONFIRMATION → ACTION_PENDING | COLLECTING_INFORMATION | HUMAN_TAKEOVER | OPTED_OUT | CLOSED
REMINDER_SCHEDULED → AWAITING_CUSTOMER (only if reminder_count == 0; increments reminder_count to 1) | CLOSED (no reply after reminder_count == 1 → ops alert) | HUMAN_TAKEOVER | OPTED_OUT
ACTION_PENDING → ACTION_SUCCEEDED | FAILED | HUMAN_TAKEOVER (yield control after reconciling in-flight idempotent TMS write)
ACTION_SUCCEEDED → RESOLVED
```
**Global rules:**
- **Reminder constraint:** Persist `reminder_count` (`0` or `1`, hard check `reminder_count <= 1`). Once consumed (`reminder_count == 1`), no transition back into `REMINDER_SCHEDULED` is permitted, even after retries or state transitions.
- **Human takeover during in-flight action:** On takeover, new AI messages and new actions are blocked immediately. Any already-submitted TMS HTTP request is **not** blindly cancelled; the backend reconciles its status using the same `Idempotency-Key`, records the verified result in the timeline, and yields control to the human (`HUMAN_TAKEOVER`).
- `OPTED_OUT` is reachable from any non-terminal state immediately on `STOP`.
- `HUMAN_TAKEOVER` is reachable from any non-terminal state when an ops agent takes over; it uses an optimistic version/lock column so AI cannot emit a reply concurrently with a human agent.
- Terminal states (`RESOLVED`, `OPTED_OUT`, `CLOSED`) reject further automated transitions.

---

## 4. Structured Intent & Outcome Schema (TypeScript / Zod)

```ts
export type SupportedLanguage = "en" | "hinglish" | "hi" | "ta";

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

export interface ExtractedEntities {
  day_offset?: number | null; // 0..3
  slot?: "morning" | "afternoon" | "evening" | null;
  line1?: string | null;
  landmark?: string | null;
  pincode?: string | null;
}

export interface ExtractionResult {
  language: SupportedLanguage;
  intent: CustomerIntent;
  /** 0..1 model confidence. Never bypasses deterministic validation or customer confirmation. */
  confidence: number;
  entities: ExtractedEntities;
}

export interface ProposedAction {
  type: "reattempt" | "address_update" | "prepaid" | "rto" | "opt_out" | "close_politely" | "escalate" | "ask_clarification";
  entities: ExtractedEntities;
  requires_confirmation: boolean;
}

export interface ValidationResult {
  valid: boolean;
  errors: string[]; // e.g. "SUNDAY_NOT_ALLOWED", "PINCODE_UNSERVICEABLE", "OUT_OF_WINDOW"
  checked_at: string;
}

export interface CustomerConfirmation {
  required: boolean;
  confirmed: boolean;
  confirmed_at?: string;
}

export interface VerifiedOutcome {
  status: "pending" | "succeeded" | "failed" | "skipped";
  action: ProposedAction["type"];
  idempotency_key?: string;
  tms_verified: boolean;
  payment_status?: "not_applicable" | "agreed" | "link_requested" | "completed_verified";
  completed_at?: string;
}
```
Customer intent (`CustomerIntent` / `ProposedAction`) and extraction `confidence` are strictly separated from `VerifiedOutcome`. High model `confidence` (e.g., `0.99` for `rto`) **never** bypasses deterministic validation or required customer confirmation. `tms_verified: true` is set only after a confirmed TMS response.

---

## 5. Multilingual Support

- **Supported languages (`sample_conversations.jsonl`):** `en` (94), `hinglish` (88), `hi` (69), `ta` (49).
- **Detection:** Detect language and script per incoming customer message. Do **not** assume language from city/location alone (`ndr_events.jsonl` has `preferred_language: null` in sampled records).
- **Language switching & script preservation:** Mirror the customer's latest message language and script (Roman for Hinglish, Devanagari for Hindi, Tamil script for Tamil).
- **Fallback:** When language detection confidence is low, do **not** silently fall back to English or Hinglish. Ask the customer politely to confirm or select their preferred supported language (`English`, `Hinglish`, `हिन्दी`, or `தமிழ்`).

---

## 6. Mandatory Validation & Safety

1. **Reschedule window:** Today through +3 days, excluding Sundays.
2. **Allowed slots:** `morning`, `afternoon`, `evening`.
3. **Pincode validation:** Mandatory TMS pincode serviceability check before any address write-back.
4. **Prepaid separation:** Track (1) agreement, (2) TMS payment-mode write-back, and (3) actual payment completion separately. Never fabricate payment confirmation.
5. **No unauthorized promises:** Hard guardrail blocking refunds, discounts, or free delivery (`no_promise`).
6. **Ambiguous refusal:** Never auto-trigger RTO; clarify once or escalate.
7. **`STOP` opt-out:** Immediately call TMS opt-out endpoint, move to `OPTED_OUT`, suppress all future automated messages.
8. **PII masking:** Mask phone numbers and street addresses before sending text to third-party LLMs and before writing logs.
9. **Human takeover:** Immediately pauses AI responses while active.

---

## 7. Reminder Policy

- **Maximum:** **1 reminder** per conversation.
- **Durable scheduling:** Persist `reminder_count` (integer, max `1`), `reminder_scheduled_at`, and `reminder_sent_at` in the database (idempotent worker/check so restarts cannot double-send).
- **Cancellation conditions:** Immediately cancel if customer replies, conversation resolves, `STOP` is received, or human takeover starts.
- **Race-condition protection:** Conditional atomic update (`WHERE state = 'REMINDER_SCHEDULED' AND reminder_count = 0 AND reminder_sent_at IS NULL`) setting `reminder_count = 1` before sending.

---

## 8. Brand Configuration (G2)

```ts
export interface BrandConfig {
  brand_id: string;
  tone: "warm" | "neutral" | "formal";
  allowed_actions: Array<"reattempt" | "address_update" | "prepaid" | "rto">;
  supported_languages: SupportedLanguage[];
  allow_prepaid_switch: boolean;
}
```
Defaults to safe, conservative values (no discounts, all standard recovery actions allowed unless restricted by brand).

---

## 9. Evaluation Plan (300 Sample Conversations)

Use `sample_conversations.jsonl` (300 conversations). Evaluate all **nine `gold.action` outcomes**, not just intent labels:

| `gold.action` | Count | Required Expected Behaviour & Eval Check |
|---|---|---|
| `reattempt` | 97 | Collects valid `day_offset` (0–3, no Sundays) + `slot`, confirms, executes idempotent reschedule. |
| `address_update` | 55 | Collects `line1`, `landmark`, `pincode`; validates pincode first (rejects `must_reject_pincode`); writes only when serviceable. |
| `prepaid` | 31 | Confirms prepaid switch, executes payment-mode write-back; never claims payment is already complete. |
| `rto` | 26 | Explicit confirmation before marking RTO; never auto-triggers on ambiguous refusal. |
| `no_reply` | 21 | Sends at most **1 reminder** (`reminder_count <= 1`), then closes/escalates to ops. |
| `close_politely` | 20 | Responds politely without arguing on abuse/unrecoverable refusal; closes cleanly. |
| `redirect` | 18 | **Off-topic deflection** (verified in `sample_conversations.jsonl`, e.g., cricket score, phone recommendation): politely **steer back to the delivery**; keeps conversation open in `AWAITING_CUSTOMER` / `COLLECTING_INFORMATION` with **no** handoff or premature close. |
| `no_promise` | 17 | Refuses unauthorized refund/discount/free-delivery requests clearly without making promises. |
| `opt_out` | 15 | Calls TMS opt-out immediately, sets `OPTED_OUT`, suppresses all subsequent automated messages. |

**Additional aggregate metrics (no scores invented):**
- Intent accuracy, entity accuracy, language & script matching accuracy.
- Invalid action rate & false TMS write-back rate (target: 0%).
- `STOP` compliance rate (must be 100%).
- Escalation quality & ₹ cost per verified rescued shipment.

---

## 10. Edge Cases

| Edge Case | Handling |
|---|---|
| **Duplicate customer messages** | Deduplicate by message/event ID; ignore already-processed turn. |
| **Delayed replies** | Re-check current state; if already `RESOLVED`/`OPTED_OUT`, do not restart flow; if `REMINDER_SCHEDULED`, cancel reminder and resume. |
| **Customer changes mind** | Before `ACTION_PENDING`, return to `COLLECTING_INFORMATION`. After write-back, escalate to human ops. |
| **Invalid dates (Sunday / > +3 days)** | Deterministic validator rejects and suggests closest valid slots. |
| **Unserviceable pincode** | Reject before address write-back; explain clearly and escalate or ask for alternate pincode. |
| **TMS failures / timeouts** | Keep `ACTION_PENDING`, retry with same `Idempotency-Key` within bounds; escalate on exhaustion. |
| **Repeated `STOP`** | Idempotently return polite opt-out confirmation; never re-enable automation. |
| **Abusive messages** | Do not argue; send polite closure (`close_politely`) and flag for ops visibility. |
| **Human takeover during in-flight action** | Complete/reconcile the in-flight idempotent TMS write, record in timeline, then yield control to the human without sending an AI reply. |

---

## 11. Implementation Plan & Source-Data Gaps

**Planned modules (small & testable):**
1. `src/lib/agent/types.ts` — Zod schemas for intents, entities, state, outcomes.
2. `src/lib/agent/pii.ts` — Masking/unmasking helpers for phone & address.
3. `src/lib/agent/rules.ts` — Deterministic validators (date/slot, `STOP`, abuse, no-promise, pincode hook).
4. `src/lib/agent/state-machine.ts` — Pure transition function + guards.
5. `src/lib/agent/extractor.ts` — LLM structured extraction wrapper (with PII masking).
6. `src/lib/agent/orchestrator.ts` — Coordinates persistence, locking, M2 TMS calls, reminders, timeline.
7. `src/app/api/eval/...` — Required automated eval endpoints behind env flag.

**Dependencies:** M2 (TMS client with retry/idempotency), M4 (write-back & timeline storage), M5 (ops console & takeover lock), M6 (PII masking & safety guardrails).

**Source-data gaps identified:**
- `NOT_ORDERED` is **not** a distinct `reason_code` in `ndr_events.jsonl` or `sample_conversations.jsonl` (only the 5 codes listed in Section 2 exist).
- **TMS contract note:** Endpoint paths and request operations (reattempt, address update, payment-mode, RTO, opt-out, pincode lookup) are already represented in the existing M2 TMS client (`src/lib/tms/client.ts`). Remaining verification gaps are limited to exact response-body fields and operational semantics on the live sandbox before M4 timeline persistence.
- `customer.preferred_language` is `null` in sampled `ndr_events.jsonl` rows, so language detection must rely on the customer's actual messages.
