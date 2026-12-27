# Stage 3C-3B — TMS Read-Back Verification & Reconciliation Design

> **Status:** DESIGN ONLY — no application code, tests, migrations, package files, or configuration modified; nothing committed, tagged, or pushed.
> **Frozen baseline:** `2496635` (tag `stage-3c3a-approved`, branch `main`).
> **Core rule:** Reconciliation is strictly **read-only**. It calls `GET /v1/shipments/{awb}` (via M2 `TmsClient.getShipment(awb)`) and **never** issues a business `POST`.

---

## 1. Objective & Core Distinctions

Reconciliation answers five questions for every dispatched or ambiguous TMS operation:
1. Did the TMS receive the request?
2. Did the TMS apply the requested change?
3. Is the resulting business state authoritatively verified?
4. If uncertain, when should we check again?
5. When must the operation be escalated to human review?

| Concept | Meaning |
|---|---|
| **HTTP 2xx** | Transport acceptance only — **never** sufficient for `succeeded` / `tms_verified: true`. |
| **Verified operation success** | Authoritative TMS read-back proves the exact requested state was applied (`operation.status = "succeeded"`, `tms_verified = true`). |
| **Unknown outcome** | Read-back is unavailable, delayed, incomplete, malformed, or lacks authoritative fields — reconcile with bounded backoff or escalate to `needs_review`. |
| **Operation vs. business outcome** | Scheduled `reattempt` ≠ delivered parcel; `prepaid` mode update ≠ payment completed; `rto` requested ≠ parcel returned to origin. |

---

## 2. Existing M2 Read-Back Contract (No Invented Fields)

Inspected from `src/lib/tms/client.ts` and `src/lib/tms/types.ts`:
- `TmsClient.getShipment(awb, options)` → `GET /v1/shipments/{awb}` → returns `TmsUnknownResponse` (`Record<string, unknown>`).
- `TmsClient.getNdrByAwb(awb, options)` → `GET /v1/ndr?awb={awb}` → returns `TmsUnknownResponse`.
- Because M2 intentionally uses `Record<string, unknown>` until the live sandbox response schema is captured, **this design invents zero response field names**. Every verification predicate must operate via explicit, typed schema parsers that return `{ verdict: "unknown", reason: "MISSING_OR_UNCONFIRMED_SCHEMA_FIELD" }` whenever expected authoritative evidence is absent or malformed.

---

## 3. Reconciliation State Machine

Exact reconciliation job enum (`ReconciliationStatus`):
`verification_pending | verifying | verified | not_applied | unknown | needs_review`

```mermaid
stateDiagram-v2
    [*] --> verification_pending : Dispatched (op=verifying) or ambiguous (op=unknown)
    verification_pending --> verifying : Worker claims reconciliation lease
    verifying --> verified : Authoritative GET proves exact change applied
    verifying --> not_applied : Authoritative GET proves change NOT applied (never from missing/stale fields)
    verifying --> verification_pending : Transient GET error (429 / 5xx / timeout / network) & attempts < max
    verifying --> unknown : Malformed / insufficient / inconclusive GET schema
    unknown --> verification_pending : Eventual-consistency grace window & attempts < max
    unknown --> needs_review : Max reconciliation attempts exhausted or conflicting evidence
    verifying --> needs_review : Max reconciliation attempts exhausted
    not_applied --> needs_review : Handed off to separate approved recovery policy (never auto-POST here)
    verified --> [*]
    needs_review --> [*]
```

### Strict transition rules
- `not_applied` requires **explicit authoritative evidence** proving the operation did not take effect — missing fields, unchanged cached fields, or HTTP errors never produce `not_applied`.
- An older read-back (`observed_at < existing.verified_at`) can **never** overwrite a newer `verified` result.
- Exhausting `max_attempts` transitions reconciliation to `needs_review` and keeps `operation.status` conservative (`unknown`, `disposition: "needs_review"`, `tms_verified: false`). It never converts `unknown` into `failed`.

---

## 4. End-to-End Sequence Diagram

```mermaid
sequenceDiagram
    participant W3A as Stage 3C-3A Worker
    participant DB as Transactional Store
    participant RW as Reconciliation Worker (3C-3B)
    participant TMS as M2 TmsClient (GET only)

    W3A->>DB: Commit operation=verifying/unknown + outbox=dispatched/unknown
    W3A->>DB: Enqueue reconciliation_job (verification_pending)
    RW->>DB: TX 1 — Claim reconciliation lease (job-only lock)
    DB-->>RW: Lease token + expiry (store trusted clock)
    RW->>DB: TX 2 — Global lock order (conv -> op -> auth -> outbox -> recon_job)
    DB-->>RW: Authorized AWB + expected payload snapshot + attempt history
    RW->>TMS: GET /v1/shipments/{awb} (maxRetries: 0, shared 28 req/min limiter)
    TMS-->>RW: Response / 429 / 5xx / timeout / network error
    RW->>DB: TX 3 — Persist immutable read-back observation + fenced state update
    alt Authoritative match
        DB->>DB: recon=verified, op=succeeded (tms_verified=true), outbox=sent, timeline ACTION_SUCCEEDED
    else Transient / eventual consistency
        DB->>DB: recon=verification_pending (next_run_at = trustedNow + backoff/Retry-After)
    else Inconclusive / max attempts / conflict
        DB->>DB: recon=needs_review, op=unknown (disposition=needs_review), timeline ACTION_UNKNOWN
    end
```

---

## 5. Durable Job Lifecycle, Leasing & Locking

- **Job creation:** Created atomically inside the same transaction that moves an operation to `verifying` (HTTP 2xx) or `unknown` (timeout / `408` / `409` / `5xx` / ambiguous `429`/`401`/`403` / `EXTERNAL_RESULT_CONFLICT`).
- **Uniqueness constraint (PostgreSQL):**
  `UNIQUE (tenant_id, operation_id)` on active reconciliation jobs so two workers never run duplicate concurrent reconciliations for the same operation.
- **Lock order (deadlock-free, matching Stage 3C-3A):**
  - TX 1: claim `reconciliation_job` row only (lease token + trusted-clock expiry).
  - TX 2 / TX 3: `conversation → operation → authorization → outbox → reconciliation_job → read_back_observations`.
- **Lease fencing & crash recovery:**
  - Expired `verifying` leases are reclaimed with a monotonically increasing `lease_token`.
  - A stale worker returning late persists its immutable read-back observation (evidence is never discarded) but **cannot** mutate `reconciliation_job`, `operation`, or `outbox`.
- **Duplicate / out-of-order read-backs:**
  - Duplicate identical observations are idempotent no-ops.
  - Observations with `observed_at` earlier than an existing `verified` observation are recorded for audit only and never downgrade state.

---

## 6. Retry, Backoff & Rate-Limit Policy

- **Read-only budget:** Owned by the durable reconciliation worker; `TmsClient` runs with `maxRetries: 0`.
- **Rate limit:** Uses M2's shared 28 req/min sliding-window limiter (respecting the 30 req/min/key TMS ceiling).
- **Backoff:** Bounded exponential backoff with jitter (`min(maxBackoff, base * 2^attempt) + jitter`), e.g. `base = 10s`, `maxBackoff = 5m`, `maxAttempts = 5`.
- **`HTTP 429`:** Respect `Retry-After` (`err.retryAfterMs`) against `tx.getTrustedNow()`; reschedule `verification_pending`.
- **`HTTP 5xx` / timeout / network error:** Record observation, reschedule `verification_pending` until `maxAttempts` exhausted, then escalate to `needs_review`.
- **Malformed / missing fields:** Record observation as inconclusive (`unknown`), allow bounded retries for eventual consistency, then escalate to `needs_review`.

---

## 7. STOP, Human Takeover & Conflicting Results

- **STOP / `HUMAN_TAKEOVER` during reconciliation:** Reconciliation is read-only and **continues** so the system learns what actually happened to the shipment. It never cancels an already-dispatched attempt and never issues a follow-up business `POST`.
- **Conflicting Stage 3C-3A external results:** Reconciliation consumes unresolved records from `scanUnresolvedExternalResultConflicts(store, tenantId)`. Once read-back authoritatively proves applied/not-applied (or an ops agent resolves it), it appends an immutable `AttemptExternalResultConflictResolutionRecord`.

---

## 8. Proposed Implementation Files & Additive Persistence Delta

| File | Change |
|---|---|
| `src/lib/agent/persistence-types.ts` | Additive only: `ReconciliationStatus`, `ReconciliationJobRecord`, `ReadBackObservationRecord`, and `StoreTx` methods (`enqueueReconciliationJob`, `claimReconciliationLeaseOnly`, `recordReadBackObservation`, `completeReconciliationJob`). |
| `src/lib/agent/store.memory.ts` | Additive only: in-memory maps + rollback snapshots + fenced lease transitions. |
| `src/lib/agent/tms-reconciliation-worker.ts` | New: `runSingleReconciliationStep()` + action-specific verification predicates (`verifyActionReadBack`). |
| `src/lib/agent/tms-reconciliation-worker.test.ts` | New: full 15+ scenario regression test suite. |
| `src/lib/agent/index.ts` | Export `./tms-reconciliation-worker`. |

*Protected files untouched: `src/lib/tms/*`, `src/lib/agent/action-preparation.ts`, `src/lib/agent/tms-execution-worker.ts`.*

---

## 9. Unresolved TMS Contract Questions

1. Exact JSON schema of `GET /v1/shipments/{awb}` for all 5 actions.
2. Whether `GET /v1/ndr?awb={awb}` exposes additional timeline/action fields not present on `GET /v1/shipments/{awb}`.
3. Eventual-consistency delay window between `POST` 2xx and `GET` visibility.
4. Whether the sandbox returns an authoritative `operation_id` / `request_id` / `idempotency_key` in `GET` read-back.
5. Whether `not_applied` can ever be proven authoritatively from `GET` alone.
