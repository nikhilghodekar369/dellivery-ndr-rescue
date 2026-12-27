# Stage 3C-3B — Verification & Regression Test Matrix

> **Status:** DESIGN ONLY — companion to [stage-3c-3b-reconciliation-design.md](file:///Users/nikhil/Projects/dellivery-ndr-rescue/docs/stage-3c-3b-reconciliation-design.md).
> **Frozen baseline:** `2496635` (tag `stage-3c3a-approved`, branch `main`).

---

## 1. Action-Specific Verification Predicates

No response field names are invented. Because M2 `TmsClient.getShipment(awb)` returns `TmsUnknownResponse`, every predicate must fail closed to `unknown` when authoritative schema fields are absent or unconfirmed.

| Action | Required Authoritative Evidence for `verified` | Must **NOT** Be Treated as `verified` | Must **NOT** Be Treated as `not_applied` |
|---|---|---|---|
| `reattempt` | TMS confirms requested `date` (`YYYY-MM-DD`) and `slot` (or authoritative reattempt event matching request). | HTTP 2xx alone; `delivery_completed` (separate outcome). | Shipment still showing NDR / stale cached status. |
| `address_update` | Read-back confirms all 4 fields (`line1`, `landmark`, `city`, `pincode`) match persisted snapshot. | HTTP 2xx alone; partial field match. | Read-back showing old address during eventual consistency. |
| `prepaid` | Payment mode confirmed as `prepaid`. | HTTP 2xx alone; **never** marks payment completed. | Shipment still showing `cod` during delayed visibility. |
| `rto` | TMS confirms shipment entered authoritative RTO-requested/initiated state. | HTTP 2xx alone; parcel physically returned (separate outcome). | Status unchanged immediately after POST. |
| `opt_out` | TMS confirms opt-out / do-not-contact flag or authoritative opt-out event. | HTTP 2xx alone. | Missing opt-out field in response. |

---

## 2. Regression Test Matrix (15+ Required Scenarios)

| # | Scenario | Expected Reconciliation Outcome | Expected Operation / Outbox State | Business POST Count |
|---|---|---|---|---|
| 1 | POST returned 2xx; GET confirms requested change | `verified` | `succeeded` (`tms_verified: true`) / `sent` + `ACTION_SUCCEEDED` | 1 (no extra POST) |
| 2 | POST returned 2xx; GET shows no change | `unknown` → retry or `needs_review` | `verifying` / `unknown` (never `not_applied` from stale read) | 1 |
| 3 | POST returned 2xx; 1st GET stale, 2nd GET confirms | `verification_pending` → `verified` | `succeeded` (`tms_verified: true`) / `sent` | 1 |
| 4 | POST timed out; GET confirms action applied | `verified` | `succeeded` (`tms_verified: true`) / `sent` | 1 |
| 5 | POST timed out; GET remains inconclusive | `unknown` → `needs_review` | `unknown` (`disposition: needs_review`) / `dead_letter` | 1 |
| 6 | GET returns 429 with `Retry-After` | `verification_pending` (deferred using trusted store clock + `retryAfterMs`) | Unchanged | 0 by reconciler |
| 7 | GET returns 5xx | `verification_pending` (backoff + jitter) | Unchanged | 0 by reconciler |
| 8 | GET has missing or malformed fields | `unknown` → `needs_review` after max attempts | `unknown` (`tms_verified: false`) | 0 by reconciler |
| 9 | Stale worker attempts to complete reconciliation job | Observation saved; job/op state untouched | Newer worker's state preserved | 0 |
| 10 | Two workers claim the same reconciliation job | Only 1 active lease granted (monotone `lease_token`) | Single active reconciler | 0 |
| 11 | `STOP` arrives during reconciliation | Read-only reconciliation continues; no cancellation of dispatched attempt | Sticky `suppressed_by_withdrawal: true`; no follow-up POST | 0 |
| 12 | `HUMAN_TAKEOVER` arrives during reconciliation | Read-only reconciliation continues; no new POST | Sticky `suppressed_by_withdrawal: true` | 0 |
| 13 | Older read-back arrives after newer `verified` result | Observation recorded; `verified` never downgraded | Remains `succeeded` (`tms_verified: true`) | 0 |
| 14 | Reconciliation reaches max attempts | `needs_review` | `unknown` (`disposition: needs_review`, `next_action_at: null`) | 0 |
| 15 | Action-specific verification for all 5 actions (`reattempt`, `address_update`, `prepaid`, `rto`, `opt_out`) | Exact predicate pass/fail/unknown; `prepaid` never sets payment completed; `reattempt` never sets delivery completed | Matches each action's authoritative evidence | 0 by reconciler |
| 16 | Unresolved Stage 3C-3A conflict consumed by reconciler | Appends `AttemptExternalResultConflictResolutionRecord`; disappears from `scanUnresolvedExternalResultConflicts()` | Original external result preserved immutable | 0 |
