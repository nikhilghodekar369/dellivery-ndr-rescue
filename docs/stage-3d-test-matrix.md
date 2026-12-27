# Stage 3D-1 — Messaging & Reminder Acceptance Test Matrix (Corrected)

> **Status:** DESIGN / IMPLEMENTATION ACCEPTANCE CONTRACT. Frozen baseline `4227d04` (`stage-3c3b-approved`).
> All tests must assert persisted state across message, outbox, attempt, receipt inbox, reminder, conversation and timeline records. Do not accept function return values alone.

## A. Outbound dispatch, crash and recovery

| # | Scenario | Expected persisted outcome |
|---|---|---|
| 1 | Worker crashes before TX 2 dispatch authorization | No attempt authorization exists; lease expiry allows safe reclaim; message remains pending/eligible; later exactly one logical web-chat message or provider attempt according to adapter guarantee |
| 2 | Worker crashes after TX 2 commits, before provider call starts | Attempt is `unknown` for non-idempotent provider; do not assume request was not sent; no blind resend |
| 3 | Worker crashes during provider call / timeout after request may have left process | `unknown`; preserve attempt and payload hash; no blind resend without provider guarantee |
| 4 | Provider accepts, process crashes before TX 3 | Recover by provider idempotency/status lookup if documented; otherwise `unknown`; no duplicate send |
| 5 | Provider returns accepted with provider ID | Message accepted; provider ID persisted; outbox `sent` means accepted only |
| 6 | Provider proves no-mutation 429 with Retry-After | `retry_pending`; trusted clock + bounded Retry-After/backoff; same key and identical hash if idempotency required |
| 7 | Provider returns 5xx without documented no-mutation guarantee | `unknown`, not automatically retryable |
| 8 | Permanent documented no-mutation 4xx | `failed`/needs-review per classification; no retry |
| 9 | Idempotency key reused with identical payload within retention | Original provider result/ID returned; no duplicate logical message |
| 10 | Same idempotency key reused with different payload | Integrity conflict; reject; no mutation or second send |
| 11 | Idempotency retention window expired | No automatic retry; unknown/manual review unless authoritative lookup resolves |
| 12 | Provider status lookup returns authoritative positive match | Persist acceptance/current evidence; do not resend |
| 13 | Provider status lookup returns not-found but is eventual/undocumented | Remain unknown; no not-applied inference |
| 14 | Two workers compete for same outbound outbox | One valid lease; stale worker fenced; no concurrent dispatch authorization |
| 15 | Expired lease reclaimed | Fencing token increments; stale TX 2/TX 3 cannot overwrite current state |
| 16 | TMS operation exists alongside outbound message | Outbound claim only claims `outbound_message`; TMS outbox/operation unchanged |

## B. STOP / human takeover race

| # | Scenario | Expected persisted outcome |
|---|---|---|
| 17 | STOP commits before outbound TX 2 obtains conversation lock | TX 2 sees OPTED_OUT; message/outbox cancelled; zero provider calls |
| 18 | Outbound TX 2 commits dispatch authorization before STOP | STOP commits suppression; attempt marked pre-STOP-authorized/suppressed-after-authorization; provider result recorded honestly; no further AI sends/retries; no recall claim |
| 19 | STOP occurs during provider network call | Already-authorized attempt may complete; result/receipt evidence retained; no follow-up AI sends; suppression sticky |
| 20 | STOP after provider accepted but before TX 3 | TX 3 records acceptance evidence without clearing OPTED_OUT; no subsequent AI sends |
| 21 | Worker tries retry after STOP | Retry TX 2 denied; no new provider call, even if original attempt unknown |
| 22 | HUMAN_TAKEOVER before TX 2 | AI message cancelled; zero provider calls |
| 23 | HUMAN_TAKEOVER after dispatch authorization | Existing attempt remains auditable/possibly in flight; no new AI messages; human-originated messages use separate actor path |
| 24 | HUMAN_RELEASE after takeover | Old cancelled AI messages/reminders are not revived |

## C. Receipt correlation, integrity and ordering

| # | Scenario | Expected persisted outcome |
|---|---|---|
| 25 | Receipt arrives before TX 3 stores provider message ID | Authenticated receipt durably inserted as unmatched; correlation job queued; no event loss |
| 26 | TX 3 later stores provider ID | Unmatched receipt correlated by tenant/provider/provider ID and applied once |
| 27 | Receipt remains unmatched past recovery horizon | Mark needs_review; preserve inbox event and diagnostic; no unrelated message mutation |
| 28 | Duplicate receipt ID + same payload hash | Idempotent no-op; one receipt event/projection transition |
| 29 | Same receipt ID + different payload hash | Integrity conflict; preserve original; do not apply conflicting payload |
| 30 | `delivered` then stale `accepted`/`sent` | Keep delivered; record stale receipt evidence |
| 31 | `read` then `delivered` | Keep read; no downgrade |
| 32 | `delivered` then `failed`/`undelivered` | Contradiction; preserve both; no silent downgrade; needs review/conflict marker |
| 33 | `failed` then `delivered` | Apply only if provider-specific documented transition/sequence supports it; otherwise preserve both and escalate |
| 34 | Provider callback event IDs arrive out of order | Store immutable events; projection follows provider-specific sequence semantics, not blind arrival/time sorting |
| 35 | Provider ID collision across tenants | Tenant-scoped lookup; zero cross-tenant mutation |
| 36 | Receipt references unknown provider message ID | Persist unmatched; never correlate by phone, AWB, text or timestamp |

## D. Webhook and web-chat security

| # | Scenario | Expected persisted outcome |
|---|---|---|
| 37 | Invalid/missing external webhook signature | HTTP 401/403; zero inbox writes |
| 38 | Valid signature but stale authenticated timestamp | Reject per provider tolerance; zero side effects |
| 39 | Valid webhook replay / duplicate event ID | Durable dedupe; no duplicate side effect; success response for already accepted duplicate |
| 40 | Same event ID with different payload | Integrity conflict; preserve original; no conflicting processing |
| 41 | Oversized/malformed/schema-invalid payload | Reject safely; no inbox side effect |
| 42 | Tenant ID spoofed in payload | Ignore payload tenant; resolve from trusted provider account configuration |
| 43 | Web-chat unauthenticated/CSRF-invalid request | Reject; zero inbox/message mutation |
| 44 | Web-chat client retries same message ID + same body | One logical message; same result returned |
| 45 | Web-chat client reuses message ID with different body | Integrity conflict; no overwrite |
| 46 | Web-chat SSE/poll reconnect replays same message | Client upserts by internal message ID; no duplicate visible bubble; ack idempotent |

## E. Reminder lifecycle and races

| # | Scenario | Expected persisted outcome |
|---|---|---|
| 47 | Two concurrent reminder reservations for one conversation | Unique constraint allows one; loser returns existing reservation; reminder_count not incremented twice |
| 48 | Two conversations map to same NDR (if model permits) | Test must fail invariant or enforce NDR-scoped uniqueness; document one-to-one assumption explicitly |
| 49 | Reminder worker crashes before enqueue TX 2 | Lease expires; safe reclaim; no outbound message/outbox created twice |
| 50 | Reminder worker crashes after message/outbox atomic enqueue | Existing linked message/outbox reused; no second reminder/message creation |
| 51 | Customer reply durably accepted before reminder TX 2 | Reminder cancelled before LLM completes; no dispatch authorization |
| 52 | Customer reply arrives concurrently with reminder TX 2 | Conversation-first lock serializes; whichever commits first determines boundary; if reply accepted first, cancel; if reminder authorization first, mark suppressed-after-authorization and do not claim recall |
| 53 | STOP before reminder TX 2 | Reminder and linked pending outbox cancelled; no provider call |
| 54 | STOP after reminder dispatch authorization | Reminder marked suppressed-after-authorization; no further reminder/AI sends; evidence retained |
| 55 | HUMAN_TAKEOVER before reminder dispatch | Reminder cancelled; no AI provider call |
| 56 | HUMAN_RELEASE | Cancelled reminder remains cancelled; no revival |
| 57 | Reminder worker restarts after crash/expired lease | Fencing token prevents stale worker; max-one reservation preserved |
| 58 | Reminder already accepted/delivered | Customer reply/STOP does not falsely mark provider delivery recalled; UI shows actual status |
| 59 | Second reminder reservation attempted after first cancelled/sent | Rejected/returns original; max-one-per-NDR invariant remains |

## F. Store invariants and regression protection

| # | Scenario | Expected persisted outcome |
|---|---|---|
| 60 | Memory transaction callback throws after partial writes | Full rollback; no partial job/message/outbox/receipt state |
| 61 | Validation returns false after checking CAS | No mutation; callers check false and rollback/escalate appropriately |
| 62 | Outbound lease claim races TMS claim | Each worker claims only its own outbox kind; Stage 3C TMS tests unchanged |
| 63 | Stale outbound worker attempts TX 3 | Immutable evidence may append; no newer state overwritten |
| 64 | Raw PII injected into provider error/metadata | Schema/logging rejects or redacts; no raw PII persisted in ordinary metadata/logs |
| 65 | Provider callback attempts to restart orchestrator | No orchestrator invocation; receipt only changes delivery evidence |

## Acceptance gate

- All applicable scenarios above have automated persisted-state tests.
- Tests include deterministic barriers/hooks for race ordering; no timing-only flaky sleeps.
- Full existing Stage 3B/3C test suite remains green.
- `src/lib/tms/*` and `src/lib/agent/action-preparation.ts` have zero diff.
- No commit/tag/push until formal approval.
- Agent report includes exact test command, test count, typecheck result, protected diff check, and archive file list.
