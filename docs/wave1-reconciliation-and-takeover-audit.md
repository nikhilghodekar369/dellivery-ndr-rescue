# Wave 1 Reconciliation & Human-Takeover Consistency Audit

- **Date:** `2026-12-27` (IST `21:39` / UTC `16:09`)
- **Mode:** Strictly read-only DB + read-only TMS `GET /v1/shipments/{awb}`. **Zero additional TMS writes issued.**
- **Baseline:** Branch `feat/runtime-integration-m5` (local PG `16.16` `dellivery_ndr_rescue`).

---

## 1. Priority 1 — Why All 3 Wave 1 Operations Remained `unknown` (`tms_verified=false`)

Every Wave 1 `POST` returned HTTP `200`, committed **exactly 1** `operation_attempts` row (`outcome = 'accepted'`), **1** `external_results` row (`category = 'http_2xx'`), and **1** `outbox_events` row (`status = 'dispatched'`).

| AWB | Action | Operation ID | Idempotency Key | `request_payload_hash` (prefix) | Attempt / Outbox | Recon Observation Code (`sandbox-audit-2026-12-27-fail-closed-v1`) | Live Read-Only `GET` Result (`2026-12-27T16:09Z`) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `DLV72A4100000` | `reattempt` | `op-d68b7515-9786-4a6e-85c3-3ab078e382ea` | `op:auth:eval:e1e5be0f-7e2e-448a-a898-7db270710ac9` | `0e72139c4205...` | `att-c2a3485b-...` `accepted (200)` / `dispatched` | `NEXT_ATTEMPT_SCHEMA_UNCONFIRMED_AND_NO_CORRELATION` | **HTTP 200:** `status: "REATTEMPT_SCHEDULED"`, `next_attempt: {"date":"2026-12-28","slot":"morning"}`, timeline `REATTEMPT_SCHEDULED` @ `15:51:49.648Z` |
| `DLV72A4100005` | `prepaid` | `op-b4ba0839-67e2-4f03-a942-8249e3a89fd6` | `op:auth:eval:8b46e768-c1c7-4315-b989-67220dd17578` | `cf7a8c38de7a...` | `att-f291877b-...` `accepted (200)` / `dispatched` | `PAYMENT_MODE_UNCONFIRMED_NO_NEGATIVE_PROOF` | **HTTP 200:** `payment_mode: "PREPAID_PENDING"`, `payment_link` present, timeline `PAYMENT_LINK_SENT` @ `15:51:49.879Z` |
| `DLV72A4100013` | `address_update` | `op-a2136359-dd1c-49e7-81d2-f914bfa48f74` | `op:auth:eval:69389980-ef89-48af-83cf-e1b14350c503` | `6c5503392d4c...` | `att-b8d3b007-...` `accepted (200)` / `dispatched` | `ADDRESS_LANDMARK_ABSENT_AND_NO_CORRELATION` | Transient **HTTP 500**, then **HTTP 200:** `city: "Hyderabad"`, `pincode: "500034"`, `address.landmark` **present (`true`)**, timeline `ADDRESS_UPDATED` @ `15:51:50.996Z` |

### Root-Cause Classification

1. **Outdated *field-presence* assumptions in `evaluateReadBackEvidence()` (minor):**
   - `GET /v1/shipments/{awb}` actually *does* return `next_attempt: { date, slot }`, `payment_mode: "PREPAID_PENDING"` + `payment_link`, `address.landmark`, and timestamped `timeline` entries (`at`, `event`, `detail`).
2. **Real, blocking TMS API limitation (why `tms_verified` MUST remain `false`):**
   - **Zero correlation fields:** `GET /v1/shipments/{awb}` keys are strictly `awb, brand, status, payment_mode, cod_amount, address, next_attempt, opted_out, timeline` (plus `payment_link` on prepaid-pending). There is **no** `idempotency_key`, `operation_id`, or `request_id`.
   - **Zero freshness/version fields:** There is **no** `source_version`, `event_sequence`, or `updated_at`.
   - **Sandbox instability observed live:** `DLV72A4100013` returned HTTP `500` on the first read-only probe and HTTP `200` on retry.
3. **Safety conclusion:**
   - **Do NOT weaken `evaluateReadBackEvidence()` to return `verified_applied`.**
   - Operations remain `status = "unknown"`, `verification_status = "inconclusive"`, `tms_verified = false` until Dellivery TMS exposes correlation/version proof or an operator reconciles directly against TMS.
   - Zero blind retries were sent.

---

## 2. Priority 2 — Human Takeover vs. External Acceptance (`DLV72A4100000`)

### Exact Observed Sequence
- `21:21:49.555+05:30` — `first_dispatch_intent_at` committed before HTTP `POST`.
- `21:21:49.585+05:30` — TMS returned HTTP `200`; `operation_attempts.outcome = 'accepted'`, `outbox_events.status = 'dispatched'`.
- `21:21:49.625+05:30` — Read-only reconciliation saw `REATTEMPT_SCHEDULED`, stayed `unknown` (`inconclusive`, `tms_verified = false`).
- `21:29:45.820+05:30` — Operator clicked **Take Over** → `withdrawExistingOperations()` saw `first_dispatch_intent_at IS NOT NULL`:
  - Kept `operations.status = 'unknown'` and `outbox_events.status = 'dispatched'` (**did NOT cancel them**).
  - Set `suppressed_by_withdrawal = true`, `disposition = 'needs_review'`.
  - Logged `HUMAN_TAKEOVER` (`{"previous_state":"ACTION_PENDING"}`).
- `2026-12-27T16:09Z` — Live read-only `GET /v1/shipments/DLV72A4100000` **still returns `status: "REATTEMPT_SCHEDULED"`** (`next_attempt: 2026-12-28 morning`).

### Defect Found & Fixed
- **Before:** `OperationsReadRepository.getCaseDetail()` omitted `first_dispatch_intent_at`, `disposition`, and `operation_attempts.outcome`, and `src/app/page.tsx` rendered `· withdrawn` — risking misleading an operator into thinking the TMS reattempt was cancelled.
- **After:**
  - `src/lib/ops/read-repository.ts`: queries `disposition`, `first_dispatch_intent_at`, `last_attempt_outcome`, and `last_attempt_http_status`; exports `describeOperationWithdrawal()` separating pre-dispatch local cancel vs post-dispatch unconfirmed vs TMS-accepted (`HTTP 200`).
  - `src/app/api/ops/cases/[id]/takeover/route.ts`: returns `externalActionWarning` when any operation had already started dispatch.
  - `src/app/page.tsx`: displays an amber warning card **`AI paused locally — NOT cancelled in TMS`** with the exact `externalStateNote` and `disposition` / `tms_attempt=accepted(200)`.
  - Regression tests added: 4 end-to-end takeover tests in `src/lib/agent/tms-execution-worker.test.ts` + `describeOperationWithdrawal()` assertions in `src/lib/ops/ops-console.test.ts` (`15/15` passing).

---

## 3. Wave 2 Status
- **Not executed.** `DLV72A4100006` (`rto`), `DLV72A4100007` (`opt_out`), and `DLV72A4100001` (proxy-drop `reattempt`) remain untouched pending explicit authorization.
