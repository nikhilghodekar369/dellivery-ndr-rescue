# Stage 3C-3B — Implementation Notes

- **Baseline:** `2496635` (tag `stage-3c3a-approved`, branch `main`).
- **Persistence status:** **Memory/test-only** (`src/lib/agent/store.memory.ts`). No PostgreSQL/SQL adapter exists in this repository yet, so Stage 3C-3B is **not** production durable until a SQL adapter and migrations are implemented.
- **Protected files untouched:** `src/lib/tms/*` (M2) and `src/lib/agent/action-preparation.ts` (Stage 3C-2B) have zero diffs.
- **Exact Stage 3C-3A diff (`src/lib/agent/tms-execution-worker.ts`):** Added a single 13-line TX 3 hook calling `tx.enqueueReconciliationJob(...)` strictly when `target === "verifying" || target === "unknown"` after `updateOperationStatus()` and `completeOutboxEvent()` succeed. Zero changes to POST dispatch, idempotency, payload hash, authorization, lease fencing, or error classification.
- **Read-only TMS capability audit:** See [stage-3c-3b-tms-capability-audit.md](file:///Users/nikhil/Projects/dellivery-ndr-rescue/docs/stage-3c-3b-tms-capability-audit.md).
  - Predicates returning `verified_applied`: **None** (correlation, freshness, `address.landmark`, and documented state semantics are unavailable).
  - Predicates returning `not_applied`: **None**.
  - Current-state display matches (`opt_out`, `prepaid`) classify as `state_matches_unattributed` and fail closed to `unknown` / `needs_review`.
- **Outbox & suppression integrity:** Reconciliation never mutates Stage 3A `outbox` status (never sets it to `sent`) and never clears `suppressed_by_withdrawal`.
- **Structural GET-only boundary:** `ReadOnlyTmsClient = Pick<TmsClient, "getShipment">` prevents any business `POST` from being called by the reconciliation worker.
