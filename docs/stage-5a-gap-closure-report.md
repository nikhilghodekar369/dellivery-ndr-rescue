# Stage 5A & 5B Consolidated Gap Closure & PostgreSQL Validation Report

- **Branch:** `feat/runtime-integration-m5` (uncommitted working tree)
- **`HEAD`:** `36d7834d523de9ba6d50a6f4c9f71bc6bb1f595d`
- **`main`:** `36d7834d523de9ba6d50a6f4c9f71bc6bb1f595d` (untouched)
- **`backup/pre-stage-4b-c2c3`:** `e6d61f2a8996ca8b42a9865d6fccfda59ae30ff4`
- **Database:** Local PostgreSQL `16.16 (Homebrew)` at `127.0.0.1:5432`, database `dellivery_ndr_rescue` (migrations `001`–`003` applied & idempotency verified; only `default | active` tenant remains after synthetic test cleanup).
- **Stage 5C / 5D / 5E / G1 status:** Live Dellivery TMS sandbox calls, live LLM conversations, and live Ops UI walkthrough have **NOT** been executed yet. G1 official 300-row `sample_conversations.jsonl` fixture is **missing** (not fabricated).

---

## 1. Real Bugs Caught & Fixed (Through Stage 5B)
1. **Address update schema gap (`migrations/003_stage5a_gap_closure.sql`):** added missing `serviceability_checks.source_version TEXT NOT NULL DEFAULT 'tms-pincode-v1'` and created tenant/brand-isolated `brand_configs` table with DB `CHECK` locks (`allow_discounts`/`allow_refunds`/`allow_free_delivery = FALSE`, JSON array checks, non-empty `supported_languages`).
2. **AEAD runtime mismatch (`src/lib/runtime/composition.ts`, `env.ts`, `.env.example`):** fixed `{ AEAD_ACTIVE_KEY_ID, AEAD_KEYS_JSON }` → `{ APP_ACTIVE_KEY_ID, APP_ENCRYPTION_KEYS }` and documented base64 32-byte keys (`openssl rand -base64 32`).
3. **STOP transaction discipline (`src/lib/agent/orchestrator.ts`):** moved AEAD encryption and all ID/idempotency-key generation into `prepareStopBundle()` strictly **before** retryable `withTransaction()` callbacks in both deterministic `STOP` and model-classified `opt_out` paths.
4. **Real PG bug #1 — `createAuthorizationSnapshot()` (`src/lib/agent/store.postgres.ts`):** previously omitted `confirmation_id`, `confirmation_generation`, `refusal_evidence_id`, and `serviceability_check_id` from its `INSERT INTO action_authorizations` column list while returning `...rec`. Fixed to persist and explicitly map all four columns.
5. **Real PG bug #2 & concurrency hardening — `createConfirmedOperationAtomic()` (`src/lib/agent/store.postgres.ts`):** added `FOR UPDATE` row locks on `pending_confirmations` (slot 8), `serviceability_checks`, and `refusal_evidence` strictly after slot 2 (`conversations`), slot 3 (`operations`), and slot 4 (`action_authorizations`), and moved `SELECT clock_timestamp() AS now` **after** acquiring those locks to verify confirmation status/expiry, serviceability (missing/expired/unserviceable/pincode/shipment/tenant mismatch), and refusal evidence (`status = 'valid'`, `explicit_refusal = TRUE`) atomically against the trusted DB clock.
6. **G1 CLI honesty (`scripts/run-eval-harness.mjs`):** removed misleading `--live-llm` header comment; explicitly labels output `offline-deterministic-baseline`, `officialBenchmark: false`, and `costBasis: "estimated_assumptions_not_actual_billing"`.
7. **Objective per-criterion tracker:** see [acceptance-matrix.md](./acceptance-matrix.md) for M1–M6, G1–G2, and B1–B3 graded independently.

---

## 2. Verified Evidence Summary (Unit/Mocked vs Real PostgreSQL 16.16)

| Verification Layer | Command / Script | Result | Scope |
| --- | --- | --- | --- |
| TypeScript + Route Typegen | `npx next typegen && npx tsc --noEmit` | PASS (exit `0`) | 0 errors |
| Diff hygiene | `git diff --check` | PASS (exit `0`) | Clean |
| Unit / In-Memory / Mocked-Pool Suite | `node --test <20 test files>` | **219/219 passed** (28 suites, 0 failed) | Deterministic rules, orchestrator, workers, webhook, AEAD, eval routes, brand config, shared pool, `PostgresConversationStore` `40001`/`40P01` retry (mocked pool) |
| Real PostgreSQL 16.16 — Init & Idempotency | `scripts/db-init.mjs --all --confirm-db=dellivery_ndr_rescue` (×2) | **PASS** | `001`–`003` applied on Run 1, skipped on Run 2; `28` public tables (`27` domain + `schema_migrations`), `71` indexes, `default` tenant active |
| Real PostgreSQL 16.16 — Stage 5A Suite | `scripts/verify-stage5a-postgres.mjs` ([output](./stage-5a-postgres-validation-output.txt)) | **8/8 passed** | `A-1` rollback, `B-1` tenant isolation/tx rollback, `C-1` concurrent STOP, `D-1` serviceability + auth snapshot, `D-2` RTO AEAD envelope, `E-1` G2 `brand_configs` + DB CHECKs, `E-2` M5 summary/queue, `F-1` AEAD/PII/shared pool |
| Real PostgreSQL 16.16 — Stage 5B Suite | `scripts/verify-stage5b-postgres.mjs` ([output](./stage-5b-postgres-validation-output.txt)) | **11/11 passed** | `C-2` dispatched STOP → `unknown` + suppressed, `C-3` stale worker fencing (no standalone lease-release method exists in `StoreTx`), `C-4` duplicate STOP same `canonical_event_id`, `C-5` human takeover cancels pending op + suppresses pending outbound message/outbox + blocks claims + no new outbound msg + zero `opt_out`, `M5-1` `getCaseDetail` tenant isolation/PII-masked transcript/timeline, `M5-2` all queue filters (`ESCAPE`, `state`, `opStatus`, `reason`) + summary, `D-3`–`D-6` invalid/expired/unserviceable/missing/mismatched serviceability, `D-7` deterministic `pg_blocking_pids` lock-wait proof for concurrent confirmation invalidation (`FOR UPDATE` + post-lock clock) |
| Real PostgreSQL 16.16 — v7 Targeting Suite | `scripts/verify-pg-targeting.mjs` ([output](./stage-4bd-pg-targeting-output.txt)) | **6/6 passed** (v7 baseline) | Targeted `claimOutboxLeaseOnly` / `claimReconciliationLeaseOnly` + concurrent claims |
| Production Webpack Build | `npx next build --webpack` | PASS (exit `0`) | All 9 routes built cleanly (`/` + 8 API routes) |
| Default Turbopack Build | `npm run build` | Sandbox-blocked | Loopback `connect EPERM 127.0.0.1:52895` |
| Live Dellivery TMS Sandbox (Stage 5C) | Planned in [stage-5c-tms-test-plan.md](./stage-5c-tms-test-plan.md) | **Not yet executed** | Awaiting explicit approval |
| Live Multilingual LLM (Stage 5D) | Planned in [stage-5d-llm-validation-plan.md](./stage-5d-llm-validation-plan.md) | **Not yet executed** | Requires local `LLM_API_KEY` + Stage 5D run |
| Live Ops Console UI Walkthrough (Stage 5E) | Browser + screenshots | **Not yet executed** | Scheduled after Stage 5C/5D |
| Official G1 300-row Benchmark | `sample_conversations.jsonl` | **Blocked** | Official fixture not present in workspace; 14-case synthetic smoke CLI only |

---

## 3. Single Consolidated Readiness Matrix

| Requirement | Status | Verified Locally (Unit / PG 16.16) | Outstanding Validation |
| --- | --- | --- | --- |
| **M1** — Discovery doc | Complete | `docs/discovery.md` present | Final 2-page check at submission |
| **M2** — TMS integration | Partial | Mocked HTTP contract (13/13) | Live Stage 5C auth, pagination, rate limit, `?awb=` check |
| **M3** — Multilingual agent | Partial | Mocked/in-memory multilingual outreach + extraction | Live Stage 5D LLM conversations (`en`/`hi`/`hinglish`/`ta`) |
| **M4** — TMS write-back & timeline | Partial | All 5 actions wired + real PG 16.16 checks (`D-1`..`D-6`, `C-1`..`C-4`) | Live Stage 5C writes & reconciliation read-back |
| **M5** — Operations Console | Partial | Unit + real PG 16.16 (`E-2`, `M5-1`, `M5-2`) + webpack build | Live Stage 5E UI walkthrough, screenshots & takeover demo |
| **M6** — Safety & compliance | Partial | PII masking, AEAD, pre-tx STOP, fencing, takeover, serviceability & refusal gates on real PG 16.16 | Live Stage 5C/5D end-to-end safety proof |
| **G1** — Evaluation harness | **Blocked** | Harness + CLI + 14 synthetic smoke cases (`35.71%` deterministic baseline; estimated cost only) | Official 300-row `sample_conversations.jsonl` + live AI run |
| **G2** — Per-brand config | **Complete** (DB layer) | Zod + `PostgresBrandConfigStore` + DB `CHECK`s + tenant isolation verified on real PG 16.16 (`E-1`) | End-to-end demo during Stage 5D |
| **Bonus** — Voice, HI/TA tuning, pincode UX | Not started | Tracked separately | After M1–M6 live acceptance |

---

## 4. Next Gate
Stop for independent review of Stage 5B archive. **No live TMS requests** until Stage 5C is explicitly approved.
