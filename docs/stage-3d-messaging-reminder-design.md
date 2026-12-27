# Stage 3D-1 — Durable Messaging & Reminder Worker Design (Corrected)

> **Status:** DESIGN / IMPLEMENTATION CONTRACT — implementation is not approved until this document and the companion provider contract and test matrix are accepted.
> **Frozen baseline:** commit `4227d04`, tag `stage-3c3b-approved`.
> **Scope:** Stage 3D-2 through 3D-5 only. Current persistence implementation is the test-only in-memory store. This stage must not claim production durability.
> **Protected areas:** Do not modify `src/lib/tms/*`, `src/lib/agent/action-preparation.ts`, or approved Stage 3C-3A/3B behaviour unless a concrete compile/runtime integration defect is demonstrated and separately approved.

---

## 0. Design principles and non-goals

1. The database is the source of truth for intent, leases, attempts, suppression, receipts, and reminder eligibility.
2. External provider calls never occur inside a database transaction.
3. No database transaction can atomically commit with an external provider. Therefore exactly-once external delivery is **not** a general guarantee.
4. A transactional outbox provides durable intent and at-least-once dispatch attempts; duplicate prevention requires a provider-specific idempotency guarantee or an idempotent receiving client.
5. Unknown external outcomes remain `unknown`; never convert uncertainty into success or a safe retry by assumption.
6. STOP and human takeover are serialized against dispatch authorization through the same conversation-first lock order. State exactly what this guarantees; do not claim that an already-authorized external request can be recalled.
7. The Stage 3D implementation should first extend the memory-store contracts and tests. PostgreSQL migrations/adapter and production deployment are separate work.

### Explicit non-goals

- No real WhatsApp/Twilio credentials required for the initial demo.
- No guarantee of exactly-once network delivery for arbitrary providers.
- No attempt to recall a provider-accepted message.
- No production PostgreSQL adapter in Stage 3D unless separately scoped.
- No modifications to TMS action execution or reconciliation semantics.

---

## 1. Baseline contracts to extend

The frozen baseline has:

- `MessageRecord.provider_message_id: string` (currently required; new outbound messages need it nullable until provider acceptance).
- `OutboxEventRecord.kind: "outbound_message" | "tms_operation"` and statuses `pending`, `in_flight`, `dispatched`, `sent`, `failed`, `unknown`, `cancelled`, `dead_letter`.
- `OutboxEventRecord.message_id` and `operation_id` nullable.
- `ReminderJobRecord` with `pending`, `in_flight`, `enqueued`, `sent`, `cancelled`, `failed` (verify exact enum in source before implementation).
- `InboxEventRecord` kinds include `customer_message` and `delivery_receipt`.
- `claimOutboxLeaseOnly()` is the Stage 3C TMS-specific isolated lease claim and MUST remain unchanged in semantics.
- `cancelReminderForConversation()` currently cancels pending/in-flight/enqueued reminder jobs and linked pending outbox events in the memory store.

Stage 3D must add a distinct `claimOutboundMessageLeaseOnly()` that claims only `kind === "outbound_message"`. It must not claim, mutate, or reinterpret TMS operation rows.

Do not copy these baseline facts into code assumptions without checking the exact interfaces and invariants in commit `4227d04`.

---

## 2. Message identity and lifecycle

### 2.1 Internal and provider identity

- `MessageRecord.id` is the immutable internal message identity and primary key.
- `provider_message_id` becomes nullable. It is populated only when the provider returns a stable ID or the web-chat adapter assigns its deterministic provider ID.
- Add `provider_name`, `provider_conversation_id` (nullable), `delivery_status`, timestamps, and safe error metadata as additive fields.
- Enforce uniqueness for non-null provider IDs using `(tenant_id, provider_name, provider_message_id)`.
- Never use a provider ID as the internal message ID.
- Never log recipient handles, phone numbers, raw text, authentication material, or unredacted provider payloads.

### 2.2 Delivery state machine

Use the following internal states (or a source-compatible equivalent with an explicit mapping):

| State | Meaning | Retry rule |
|---|---|---|
| `pending` | Durable outbound intent exists; no dispatch authorization committed | Claimable |
| `in_flight` | Worker owns a valid lease; dispatch not yet authorized | Lease may be reclaimed after expiry |
| `dispatch_authorized` | TX committed authorization to perform one provider attempt | Never assume no request occurred after crash |
| `accepted` | Provider acknowledged creation/acceptance and stable ID is persisted | Do not resend |
| `delivered` | Provider/client confirms delivery | Do not resend |
| `read` | Provider/client confirms read; only if supported | Do not resend |
| `retry_pending` | Provider-specific evidence proves the prior attempt had no mutation, and retry is allowed | Retry same stable idempotency key and identical payload within guarantee window |
| `unknown` | Provider may have accepted request; outcome cannot be safely determined | No automatic resend unless provider idempotency or authoritative lookup resolves ambiguity |
| `failed` | Terminal, known failure with no successful acceptance | No automatic retry |
| `cancelled` | Cancelled before dispatch authorization | No provider call |

`OutboxStatus.sent` is retained only as a compatibility projection meaning **provider accepted**, never delivered/read. `outbox.status = dispatched` means dispatch intent was recorded, not that the provider accepted the message. Define mappings in one place and test them.

### 2.3 Attempt records

Each provider attempt must have an immutable attempt record containing at least:

- internal attempt ID, tenant ID, conversation ID, message ID, outbox ID;
- provider name and adapter version;
- attempt number and lease token/generation;
- idempotency key and canonical payload hash (never plaintext message text);
- `dispatch_authorized_at` from trusted store clock;
- provider-call result category, HTTP/status code if available, safe error code;
- provider message ID if returned;
- `response_received_at` captured immediately after the provider promise resolves/rejects (separate from persistence timestamp);
- immutable event/observation ID and creation time.

Do not persist raw provider response bodies by default. If diagnostic payload retention is required, encrypt it and define retention.

---

## 3. Outbound delivery protocol

### 3.1 Lock order

All transactions that mutate a conversation and outbound message/outbox must use the same order:

`conversation → message → outbox → provider_attempt / delivery_receipt`

For reminder reservation/dispatch, use:

`conversation → reminder_job → message → outbox → provider_attempt`

If a transaction needs multiple messages/outbox rows, lock them in stable ascending primary-key order after the parent conversation lock. Never acquire conversation after outbox. TX 1 is the explicit exception: it locks/updates only the outbox row and never touches conversation/message/operation.

STOP and HUMAN_TAKEOVER handlers must follow the conversation-first order before changing message/outbox/reminder state. Do not create an alternate lock order in callback handlers.

### 3.2 Three-transaction dispatch

**TX 1 — claim only**

- `claimOutboundMessageLeaseOnly({tenantId, workerId, leaseDurationMs})` claims only due outbound-message outbox rows.
- It updates only the outbox lease fields and claim status; no conversation/message/operation locks or reads.
- Lease claims use trusted store time, positive finite duration, monotonically increasing fencing token, and expiry checks.

**TX 2 — authorize attempt**

- Lock conversation → message → outbox.
- Verify tenant/conversation/message/outbox linkage and `kind === outbound_message`.
- Verify lease owner/token and expiry against trusted store clock.
- Verify message is eligible, outbox pending/in-flight as allowed, payload hash stable, no prior dispatch authorization for a non-idempotent attempt, and no suppression.
- Suppression includes `OPTED_OUT`, `HUMAN_TAKEOVER`, `ai_paused`, terminal conversation, message cancellation, or any tenant/brand outbound policy block.
- If suppressed before authorization: atomically cancel message/outbox and linked eligible reminder; no provider call.
- Otherwise create immutable attempt and persist `dispatch_authorized_at`; set message/outbox state to dispatch-authorized/dispatched projection. Commit.

**The commit of TX 2 is the dispatch-authorization linearization point.** It means the application has irrevocably authorised this attempt to cross the external boundary. It does NOT prove bytes reached the provider and is NOT the provider-acceptance timestamp.

**Stage B — provider call outside transaction**

- Immediately after TX 2 commit, call `sendMessage()` with stable internal message ID and provider-specific idempotency key.
- Do not perform unrelated work between TX 2 and the call.
- Never hold a database transaction/row lock across the network call.
- A process crash after TX 2 but before/during the call is indistinguishable from a crash after provider acceptance unless provider idempotency/status lookup resolves it.

**TX 3 — persist result**

- Lock conversation → message → outbox → attempt/receipt records in the same order.
- Verify attempt identity and lease/fencing rules. A stale worker may append immutable attempt evidence but must not overwrite newer delivery state.
- `accepted`: persist provider ID, acceptance timestamp, delivery status accepted, and outbox `sent` projection.
- `retryable_no_mutation`: only if adapter/provider contract proves no message was created; check retry budget, idempotency retention, same payload hash/key, and suppression. Schedule `retry_pending` using trusted time + bounded backoff/jitter and provider Retry-After.
- `failed_permanent`: mark terminal failed; no retry.
- `unknown`: mark unknown; no blind retry.
- If STOP/takeover committed after TX 2, persist the actual provider result as evidence, but do not create follow-up AI messages or clear suppression.

### 3.3 STOP / HUMAN_TAKEOVER dispatch linearization (critical)

A database and a remote provider cannot participate in one atomic transaction. There is an unavoidable interval between committing dispatch authorization and the network request. Therefore the system must define a truthful ordering guarantee rather than claim impossible cancellation.

**Shared serialization rule:** TX 2 and STOP/HUMAN_TAKEOVER both lock the same conversation row first. STOP/TKO then lock affected messages/outbox/reminders in the prescribed order.

- If STOP commits before TX 2 obtains/validates the conversation lock, TX 2 sees `OPTED_OUT` and cancels; zero provider calls.
- If TX 2 commits dispatch authorization first, the attempt is considered **pre-STOP authorized / in flight**. STOP then commits suppression, cancels every not-yet-authorized message and pending reminder, and marks the authorized attempt `suppressed_after_authorization` (or equivalent). The worker may already be about to call the provider; the system cannot guarantee recall or prevent a request already authorized from reaching the provider after STOP's wall-clock timestamp.
- After STOP commits, no subsequent TX 2 may authorize another AI outbound message. A retry is a new dispatch authorization and is forbidden after STOP, even if the original attempt is unknown, unless the message is an explicitly permitted legally-required opt-out confirmation and that policy is separately defined. Default: do not send an extra confirmation unless product policy explicitly permits it.
- Same ordering applies to HUMAN_TAKEOVER, except a human-originated message is a separate actor/policy and must not be sent through the AI outbox path.
- STOP response/ops UI must distinguish `cancelled_before_dispatch` from `suppressed_after_authorization`; never claim the latter was prevented or recalled.

This is the strongest honest guarantee without holding a database lock over a network call or relying on provider-side cancellation. Do not hold a DB transaction open across `sendMessage()` as a workaround; network latency would create lock contention and failure hazards.

### 3.4 Recovery rules

- Lease expired before TX 2 / no dispatch authorization: safely reclaim and attempt.
- Dispatch authorization committed, provider idempotency unavailable: recover to `unknown`, never blind resend.
- Dispatch authorization committed, provider idempotency available and still within documented retention: retry only with the exact same key and identical canonical payload; provider must return/reveal original result or guarantee no duplicate creation.
- Idempotency retention expired: no retry based only on key reuse; move to unknown/manual review unless authoritative lookup resolves it.
- Provider status lookup returns a positive match for the same provider ID/key/payload: persist accepted/current receipt evidence.
- Provider lookup says not found: this is not automatically proof of non-acceptance unless provider docs guarantee authoritative, strongly consistent negative lookup for the relevant period. Otherwise remain unknown.

---

## 4. Provider capability and idempotency contract

The adapter must expose a structured capability descriptor, not only booleans. See `stage-3d-provider-contract.md` for exact interface and capability schema.

For each provider operation, document:

- key scope (account, sender, tenant, endpoint, etc.);
- key retention/expiry;
- payload equality rules and mismatch behaviour;
- response replay semantics and whether original provider ID is returned;
- whether idempotency covers timeout/network retry and regional failover;
- authoritative status lookup and consistency guarantees;
- which error responses prove no mutation;
- callback event IDs, timestamp/signature coverage and retry behaviour.

A provider's HTTP 429/5xx is **not automatically proof of no mutation**. Only classify as `retryable_no_mutation` if the provider's documented contract proves that the request was not accepted. Otherwise classify as unknown.

### Web-chat adapter guarantee

Implement the initial channel as a DB-backed web chat, not an unreliable fire-and-forget WebSocket send:

- The provider adapter's `sendMessage` transaction inserts/ensures a durable web-chat delivery row with a unique `(tenant_id, internal_message_id)` key and returns deterministic provider ID `webchat:<internal_message_id>`.
- Repeating the same key and same payload hash returns the same provider ID/result; same key with different payload hash is an integrity conflict and must not overwrite content.
- The browser receives messages through polling/SSE/WebSocket as a transport optimization; the DB delivery row remains source of truth.
- Client renders/upserts by immutable internal message ID, so reconnect/replay does not create duplicate visible messages.
- Client delivery acknowledgement is authenticated and idempotent; `delivered` means the authenticated client acknowledged receipt, not proof the human saw it. `read` remains unsupported unless an explicit read acknowledgement is implemented and clearly defined.
- This provides exactly-once **logical insertion** within the DB uniqueness boundary, not exactly-once network packets or human attention.

---

## 5. Delivery receipt ingestion and reconciliation

### 5.1 Durable receipt pipeline

1. Authenticate provider webhook against raw request bytes before parsing/tenant resolution.
2. Enforce request method, content type, body size, schema and timestamp policy.
3. Resolve provider account/credential to tenant through server-side configuration, never trust a tenant ID supplied by the payload alone.
4. Persist the raw/minimally parsed event securely as an inbox `delivery_receipt` event with unique `(tenant_id, provider_name, provider_receipt_id)` and payload fingerprint.
5. Duplicate same ID + same fingerprint: idempotent 2xx/no-op.
6. Same ID + different fingerprint: integrity conflict; preserve original and escalate, do not apply the conflicting payload.
7. Correlate by `(tenant_id, provider_name, provider_message_id)`; never globally search by provider ID.
8. If target message/provider ID is not yet known, retain as `unmatched` and enqueue durable correlation work. Do not discard or mark processed.
9. Re-run correlation when TX 3 persists provider ID and through a bounded scheduled scanner. Escalate permanently unmatched receipts after configurable recovery window; keep audit evidence.
10. Receipt application updates delivery evidence only. It never invokes the conversation orchestrator or resumes AI processing.

### 5.2 Receipt ordering and contradictions

Do not model receipt state as a simple numeric rank with `failed` treated as a terminal lower value. Keep immutable receipt events and derive current delivery projection using provider-specific transition rules.

Generic safe rules:

- `accepted` cannot downgrade `delivered` or `read`.
- `delivered` cannot downgrade `read`.
- Duplicate identical receipt is no-op.
- `failed`/`undelivered` after `delivered`/`read` is contradictory evidence: preserve both events, keep the strongest previously verified success projection, mark `receipt_conflict`/needs review; do not downgrade silently.
- `delivered` after `failed` may represent a late success or contradictory provider lifecycle. Preserve both; apply delivered only if provider-specific docs allow that transition and event chronology/identity support it; otherwise flag conflict. Never assume universal semantics.
- Provider occurrence timestamps are evidence, not trusted ordering by themselves. Use provider sequence/version if documented; otherwise preserve receipt arrival order and mark ambiguity.
- A callback's `occurredAt` never authorizes changing conversation state, opt-out or reminder eligibility.

---

## 6. Reminder worker

### 6.1 Uniqueness scope

The assignment has one NDR per conversation in the current model. Explicitly assert and test that invariant. The intended limit is **at most one reminder reservation per `(tenant_id, conversation_id)`**, and therefore per NDR only while conversation↔NDR is one-to-one. If that invariant changes, use `(tenant_id, ndr_id)` instead. Enforce with a database unique constraint, not only application checks. A uniqueness conflict returns the existing reservation and does not create another job.

### 6.2 Reminder lifecycle

- Orchestrator reserves the reminder atomically with the conversation state change and reminder_count increment.
- TX 1 claims reminder lease only.
- TX 2 locks conversation → reminder_job → message/outbox (stable ID order), validates lease, `run_at`, reminder count, no customer reply since scheduling, no STOP, no human takeover, no resolution/terminal state, and no prior reminder reservation/dispatch.
- If ineligible, atomically cancel reminder and linked pending message/outbox.
- If eligible, atomically create/link exactly one outbound message/outbox and mark reminder `enqueued`.
- Delivery worker performs the actual dispatch protocol; reminder worker never calls provider directly.
- Reminder `sent` means provider accepted; delivery status is taken from message delivery lifecycle.

### 6.3 Inbound reply cancellation

When a valid customer message is authenticated and durably accepted into inbox:

- In the same transaction or an immediately atomic follow-up with idempotent retry, lock conversation first and cancel pending/in-flight/enqueued reminders and linked messages/outbox that have not crossed dispatch authorization.
- Record `customer_reply_received_at` / conversation activity watermark so reminder TX 2 cannot rely solely on LLM processing state.
- This occurs before LLM extraction/orchestration.
- If a reminder already crossed dispatch authorization, mark it suppressed-after-authorization; do not claim recall.

### 6.4 STOP and human takeover

Use the same conversation-first lock ordering and dispatch boundary as outbound messages. STOP/takeover cancels reminder jobs not yet authorized and pending linked outbox rows. An already-authorized message is not recallable and must remain auditable. HUMAN_RELEASE never revives cancelled reminder jobs or old messages. A new reminder requires a new explicit eligibility decision and still must respect the max-one rule; by default no second reminder is allowed for that NDR.

---

## 7. Webhook security

- Verify signature over exact raw request bytes before JSON parsing or DB writes.
- Use provider-specific documented canonicalization and signature algorithm; never invent a generic signature scheme.
- Validate timestamp freshness only if timestamp is covered by authenticated signature; apply provider-documented tolerance and synchronized server clock.
- Persist event IDs durably for the full provider retry/redelivery horizon. A short in-memory replay cache is not sufficient.
- If provider supplies no authenticated timestamp/event ID, state the limitation and rely on durable dedupe + downstream idempotency; do not claim cryptographic replay prevention.
- Reject invalid signature with 401/403 and zero inbox writes.
- Enforce size limits, schema validation, rate limits, safe logs, and tenant mapping from trusted endpoint credentials.
- Web-chat requests use authenticated application sessions, CSRF/origin controls as applicable, per-session rate limiting and server-side conversation ownership checks; they do not pretend to be signed third-party webhooks.

---

## 8. Failure classification and retry policy

| Result | Default classification | Action |
|---|---|---|
| Explicit provider acceptance + ID | accepted | Persist; no resend |
| Provider-documented no-mutation rate limit | retryable_no_mutation | Respect Retry-After; same key/payload if idempotency contract requires |
| 5xx | unknown unless provider documents no-mutation | Idempotent retry only within guarantee window; otherwise unknown |
| Timeout / connection reset after dispatch authorization | unknown | No blind resend |
| Permanent recipient/content/auth 4xx | failed or needs_review according to provider contract | No retry; safe error code |
| Malformed/ambiguous provider response | unknown | Reconcile/lookup; no blind resend |
| Provider status lookup unavailable | unknown | bounded reconciliation, then operator review |

Backoff must use trusted store time, bounded exponential delay and full jitter. Honour Retry-After only when valid and bounded by policy. No unbounded retries.

---

## 9. Persistence and production boundary

Stage 3D-2 extends contracts and memory store only. Required invariants:

- nullable provider message ID;
- provider-scoped uniqueness for non-null IDs;
- immutable provider attempt records and payload hash;
- outbound-only lease claim;
- receipt inbox dedupe + payload-integrity conflict;
- unmatched receipt storage/correlation lifecycle;
- durable reminder uniqueness and cancellation states;
- transaction-scoped creation/linking of reminder, message and outbox;
- fencing token checks and trusted clock;
- no raw PII in provider metadata, errors or logs.

Memory-store transactions must model rollback on thrown errors and atomicity on returned validation failures; test all mutation paths. It is still process-local and not production durable.

A separate production stage must add PostgreSQL schema/migrations, real row locks, unique/partial indexes, worker deployment, encryption/KMS, retention, monitoring and load tests. Do not claim that memory-store tests establish PostgreSQL correctness.

---

## 10. Operations console observability

Display separate counts/statuses for:

- queued, dispatch-authorized, provider accepted, delivered, read, unknown, failed, cancelled;
- unmatched receipts and receipt conflicts;
- reminders pending, enqueued, accepted, delivered, cancelled, suppressed-after-authorization;
- STOP/takeover suppressions and any already-authorized sends;
- retry count, next retry time, provider error category, age of unknown state.

Never label queued/accepted as delivered. Provide an operator action to inspect/reconcile unknown sends; do not provide a “retry anyway” action without an explicit duplicate-risk warning and audited override.
