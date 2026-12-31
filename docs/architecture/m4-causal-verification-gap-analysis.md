# M4 — Causal TMS Verification Gap Analysis & Correlation Design

**Baseline commit:** `3dfd2b2eb640753943772d077b8c42f9bce6d0b2`
**Investigation mode:** Read-only. Zero new TMS writes performed, zero reconciliation logic changed, zero historical operations marked `verified_applied`.

## 1. Current Fail-Closed Behaviour (Verified)

The reconciliation worker ([tms-reconciliation-worker.ts](file:///Users/nikhil/Projects/dellivery-ndr-rescue/src/lib/agent/tms-reconciliation-worker.ts)) enforces strict separation:
- **GET-only boundary:** `ReadOnlyTmsClient = Pick<TmsClient, "getShipment">` — structurally incapable of issuing POSTs.
- **No false verification:** HTTP `200` on `POST` **never** sets `verified_applied`. Matching fields on `GET /v1/shipments/{awb}` without causal correlation classify as **`state_matches_unattributed`**, keeping operation status `unknown` and `verifiedRescuedCount` honest (`0` verified rescues on the live Railway snapshot even when `1` operation was accepted with HTTP `200`).
- **3-TX execution protocol** ([tms-execution-worker.ts](file:///Users/nikhil/Projects/dellivery-ndr-rescue/src/lib/agent/tms-execution-worker.ts)): TX1 lease claim → TX2 revalidation + `dispatch_intent_at` commit → HTTP POST with exact persisted `Idempotency-Key` (`maxRetries: 0`) → TX3 immutable `external_results` persistence.

## 2. TMS Provider Capabilities Confirmed vs Missing

Based on official TMS sandbox docs (HTTP `200` read-only check on `d2fx6o52qv8n2b.cloudfront.net` and `em6eedf3kv.ap-south-1.awsapprunner.com`), [stage-3c-3b-tms-capability-audit.md](../stage-3c-3b-tms-capability-audit.md), and [stage-5c-wave1-results.md](../stage-5c-wave1-results.md):

| Capability | Status | Evidence |
| --- | --- | --- |
| Write-side `Idempotency-Key` header accepted | **Confirmed** | Official docs: *"Writes accept an Idempotency-Key header."* Wave 1 replay test returned identical `timeline: 2` with zero duplicate events. |
| `GET /v1/shipments/{awb}` read-back | **Confirmed** | Returns `awb`, `status`, `next_attempt`, `payment_mode`, `payment_link`, `address`, `opted_out`, `timeline[]`. |
| Operation ID returned / persisted in read-back | **Missing** | Absent from official docs and observed `GET /v1/shipments/{awb}` payloads. |
| Idempotency-Key read-back on shipment/timeline | **Missing** | Absent from official docs and observed responses. |
| Request / correlation ID header or body field | **Missing** | Not documented or observed in Wave 1 samples. |
| Mutation version / `event_sequence` / `source_updated_at` | **Missing** | `timeline[].at` observed, but monotonic sequence / server-guaranteed `updated_at` contract undocumented. |
| Timeline event IDs (`event_id`) | **Missing** | Observed timeline shape is `{ at, detail, event }` — no stable event ID. |
| Operation-specific status endpoint (e.g., `GET /v1/operations/{id}`) | **Missing** | Not present in official 13-line API specification. |
| Documented negative-proof (`not_applied`) semantics | **Missing** | Absent from official API spec. |

## 3. Target Causal Correlation Design (For When Provider Adds Support)

1. **Unique operation identity:** Already implemented locally (`operation_id` + deterministic `idempotency_key = op:auth:...`).
2. **Acknowledgement capture:** Persist provider-returned `provider_operation_id` / `request_id` (if added to POST responses) atomically in `external_results` during TX3.
3. **Read-back linkage:** Match `GET /v1/shipments/{awb}` `timeline[]` entries (or `GET /v1/operations/{id}`) strictly by exact `idempotency_key` OR `provider_operation_id` — never by field equality alone.
4. **Freshness verification:** Compare `source_version` / `event_sequence` (or documented `updated_at >= dispatch_intent_at`) against a **before-write snapshot** captured prior to dispatch.
5. **Duplicate handling:** Existing `Idempotency-Key` reuse prevents duplicate mutations on retry; idempotent read-back checks match the same `provider_operation_id` once.
6. **Ambiguous outcomes:** Dropped responses, missing correlation IDs, or out-of-window timestamps continue to remain `unknown` / `state_matches_unattributed` → routed to ops review.
7. **Zero false verified rescues:** `tms_verified = true` / `verified_applied` may only be set when steps 2, 3, **and** 4 all succeed.

## 4. Recommended Next Implementation & Required Tests

**Do NOT implement speculative correlation heuristics against the current sandbox API.** Two valid paths exist:
- **Path A (Preferred — provider contract change):** Request Dellivery TMS to echo `idempotency_key` / `operation_id` + monotonic `version` / `timeline[].event_id` on `GET /v1/shipments/{awb}` (or expose `GET /v1/operations/{idempotency_key}`). Then enable a new capability profile in `tms-reconciliation-worker.ts`.
- **Path B (Current sandbox reality — keep fail-closed):** Preserve `state_matches_unattributed` and `tms_verified: false` honestly, surfacing `submittedUnverifiedCount` separately from `verifiedRescuedCount` in the Ops Console (already live in M5).

**Required tests once Path A is available:**
- Matching state with **different** `idempotency_key` → stays `state_matches_unattributed` / `preexisting_satisfied`, **never** `verified_applied`.
- Matching state with exact `idempotency_key` + `source_version > before_version` → `verified_applied`.
- Missing `source_version` or `at < dispatch_intent_at` → stays `inconclusive` / `unknown`.
- Historical operations without correlation → never retroactively flipped to `verified_applied`.

## 5. Risks & External Dependencies

- **Hard external dependency:** Current Dellivery TMS sandbox lacks causal correlation fields; closing `verified_applied` requires a TMS API change rather than client-side code.
- **Submission framing:** Clearly explain this conservative fail-closed invariant during walkthroughs — refusing to fake `verified_applied` from HTTP `200` is a production reliability feature, not a bug.
