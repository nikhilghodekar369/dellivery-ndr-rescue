# Dellivery NDR Rescue Round 2

PostgreSQL-backed, safety-first Non-Delivery Report (NDR) rescue agent with multilingual outreach/extraction (`en`, `hi`, `hinglish`, `ta`), deterministic authorization gates, idempotent Dellivery TMS write-back, fail-closed reconciliation, and a cookie-authenticated M5 Operations Console.

> **Honesty & Status Notice:** See [docs/acceptance-matrix.md](./docs/acceptance-matrix.md) for the exact breakdown across **Implementation**, **Verification**, and **Demonstration**. Real TMS read-only probes (`M2.2`), **Wave 1** (`reattempt`, `payment-mode`, `address_update`), **Wave 2** (`rto`, `opt_out`, controlled-proxy dropped-response `reattempt`), live Railway `YES` confirmation (`DLV72A4100004`), Tamil/Hindi native-script replies, and abuse/`no_promise`/`redirect` flows have all been verified against the sandbox (`docs/stage-5c-wave1-results.md`, `docs/stage-5c-wave2-results.md`). **Still pending/blocked:** live third-party LLM validation (`Stage 5D`, Gemini returned temporary `503`), the official 300-row **G1** benchmark fixture, TMS operation-correlation IDs (so writes stay `state_matches_unattributed` / `tms_verified: false`), and Bonus voice fallback.

---

## Prerequisites (macOS)

- Node.js 22+ / npm
- PostgreSQL 16 (`brew install postgresql@16 && brew services start postgresql@16`)
- Access to the Dellivery TMS sandbox URL and API key (never committed)

## Clean Local Setup

1. **Install dependencies:**
   ```bash
   npm ci
   ```
2. **Create `.env.local` from `.env.example` (never commit `.env.local`):**
   ```bash
   cp .env.example .env.local
   ```
   Configure:
   - `DATABASE_URL` (e.g. `postgres://127.0.0.1:5432/dellivery_ndr_rescue`)
   - `AEAD_ACTIVE_KEY_ID` (e.g. `k1`) and `AEAD_KEYS_JSON` (base64-encoded 32-byte key JSON, e.g. generated via `node -e 'console.log(JSON.stringify({k1:require("crypto").randomBytes(32).toString("base64")}))'`)
   - `TMS_BASE_URL` and `TMS_API_KEY` (sandbox URL + Bearer key)
   - `OPS_API_TOKEN` and `OPS_SESSION_SECRET` (random operator login token & cookie HMAC secret; fail-closed if unset)
   - `EVAL_ENDPOINTS_ENABLED` (`false` in normal ops; `true` only when exposing eval endpoints)
   - Optional (Stage 5D live LLM): `LLM_BASE_URL` / `OPENAI_BASE_URL`, `LLM_API_KEY` / `OPENAI_API_KEY`, `LLM_MODEL` / `OPENAI_MODEL`
3. **Create database and apply all 5 migrations (idempotent):**
   ```bash
   createdb dellivery_ndr_rescue
   npm run db:init -- --all --confirm-db=dellivery_ndr_rescue
   ```
   Applies in order:
   - `migrations/001_initial_schema.sql`
   - `migrations/002_stage4bc2c3_persistence.sql`
   - `migrations/003_stage5a_gap_closure.sql`
   - `migrations/004_ndr_poll_runs.sql`
   - `migrations/005_ndr_poll_lease_fencing.sql`
   Running `db:init` a second time safely skips already-applied migrations.
4. **Typecheck, test, build, and run:**
   ```bash
   npx next typegen && npx tsc --noEmit
   find src -name '*.test.ts' | sort | xargs node --test
   npx next build --webpack
   npx next start -H 127.0.0.1 -p 3000
   ```
   *(Note: `npx next build --webpack` compiles Tailwind v4 via `@tailwindcss/turbopack` configured in `next.config.ts` and avoids sandbox loopback `EPERM` errors seen with Turbopack.)*

---

## API Contracts

### Evaluation Endpoints (`EVAL_ENDPOINTS_ENABLED=true` only)
- `POST /api/eval/conversations` — `{ awb, tms_api_key }` → `{ conversation_id, messages: [{ text }] }`
  - Uses fast O(1) `GET /v1/ndr?awb={awb}` first (avoiding ~86s 40-page scans at 28 req/min), with fallback to paginated `listAllNdrs()`; returns `404` if missing, `409` if ambiguous, `422` for unknown NDR reason code.
- `POST /api/eval/conversations/{id}/messages` — `{ text }` (optional `message_id`, `provider_message_id`, or `Idempotency-Key` header) → `{ messages: [{ text }] }`
  - Accepts the documented `{ "text": "..." }` contract directly by generating a server-side `eval:auto:<uuid>` ID when omitted (trade-off: transport-level duplicate HTTP retries are only deduplicated when a caller supplies an explicit ID/header; downstream single-use confirmation, `STOP` idempotency, and TMS `Idempotency-Key` guards remain enforced).
  - Enforces deterministic `STOP`, confirmation gate, pincode serviceability (`address_update`), explicit refusal evidence (`rto`), brand restrictions (`brand-config.ts`), exact-operation targeted dispatch/reconciliation, and never claims payment completed on `PREPAID_PENDING`.

### Operations Console APIs (cookie-only fail-closed auth; raw `Bearer` rejected)
- `POST /api/ops/session` — `{ token }` → sets signed `HttpOnly`, `SameSite=Strict` session cookie (`DELETE` logs out)
- `GET /api/ops/summary` — tenant-scoped business metrics (`contactedCount`, `resolvedCount`, `verifiedRescuedCount`, `submittedUnverifiedCount`, `rescuedRatePct`, `avgTimeToResolveMinutes` — strictly separating TMS-verified from unattributed outcomes) plus operational KPIs (`totalConversations`, `aiPausedCount`, `pendingOperations`, `unknownOperations`, `failedOperations`, `unresolvedConflicts`)
- `GET /api/ops/queue` — parameterized search + filters (`q`, `state`, `opStatus`, `reason`, `limit`)
- `GET /api/ops/cases/{id}` — tenant-scoped case details, server-side AEAD-decrypted & PII-masked transcripts, operations with `externalStateNote` (local pause vs TMS state), and chronological timeline
- `POST /api/ops/cases/{id}/takeover` — CSRF same-origin validated, atomic human takeover (protects `OPTED_OUT` and terminal states; preserves already-dispatched operations as `unknown`/`needs_review` and returns `externalActionWarning` without claiming TMS cancellation)

---

## Verification & Utility Scripts

- **Stage 5D LLM matrix dry-run (0 paid calls):**
  ```bash
  node scripts/run-stage5d-llm-matrix.mjs --dry-run
  ```
  *(Live mode requires explicit `--live --confirm-spend-inr=<cap>` plus LLM env vars.)*
- **G1 offline evaluation harness (requires fixture path):**
  ```bash
  node scripts/run-eval-harness.mjs --file <path/to/sample_conversations.jsonl>
  ```
- **Real PostgreSQL 16 verification suites** (local `dellivery_ndr_rescue`):
  - `node scripts/verify-stage5a-postgres.mjs`
  - `node scripts/verify-stage5b-postgres.mjs`
  - `node scripts/verify-g2-runtime-postgres.mjs`

---

## Known Limitations & External Dependencies

1. **TMS read-back lacks correlation & version fields:** `GET /v1/shipments/{awb}` returns no `idempotency_key`, `operation_id`, `request_id`, `source_version`, or `updated_at`. Reconciliation intentionally remains fail-closed (`status: "unknown"`, `tms_verified: false`) instead of fabricating `verified_applied`. See [docs/wave1-reconciliation-and-takeover-audit.md](./docs/wave1-reconciliation-and-takeover-audit.md).
2. **Sandbox instability:** Live sandbox returned transient HTTP `500` errors on paginated NDR page 2 and on a read-only `GET /v1/shipments/DLV72A4100013` before succeeding on retry.
3. **Human takeover cannot reverse external TMS actions:** Takeover pauses AI replies and unsent work locally; already-dispatched/accepted TMS actions stay `dispatched` / `unknown` with an explicit amber UI warning.
4. **Pending external dependencies / honest gaps:**
   - Stage 5D live multilingual LLM validation hit a temporary Gemini `503 UNAVAILABLE` spike (conservative deterministic fallback is active on outages, incl. safe `not_ordered` → `ambiguous: true`).
   - Official 300-row G1 `sample_conversations.jsonl` fixture is not present in the repo (`docs/g1-synthetic-baseline-report.json` is `officialBenchmark: false`).
   - Outbound voice fallback (B1) is not implemented (no telephony provider configured).
   - Long-term ingestion should move from synchronous AWB lookups to background incremental TMS sync.

---

## Key Documentation

- [ARCHITECTURE.md](./ARCHITECTURE.md) — system architecture, lock ordering, transaction discipline, trade-offs.
- [docs/discovery.md](./docs/discovery.md) — M1 discovery note.
- [docs/acceptance-matrix.md](./docs/acceptance-matrix.md) — M1–M6, G1–G2, Bonus acceptance tracker.
- [docs/wave1-reconciliation-and-takeover-audit.md](./docs/wave1-reconciliation-and-takeover-audit.md) — Wave 1 `unknown` & human-takeover root-cause audit.
- [docs/stage-5c-wave1-results.md](./docs/stage-5c-wave1-results.md) & [docs/stage-5c-wave1-output.txt](./docs/stage-5c-wave1-output.txt) — sanitized Wave 1 live sandbox log.
- [docs/stage-5d-llm-validation-plan.md](./docs/stage-5d-llm-validation-plan.md) — 17-case multilingual LLM test matrix.
- [docs/evaluation/g1-handler-path-wave1-report.md](./docs/evaluation/g1-handler-path-wave1-report.md) & [docs/evaluation/g1-handler-path-report.json](./docs/evaluation/g1-handler-path-report.json) — official 300-row offline handler-path G1 evaluation (`279/300` = `93.00%`, dual-mode `shipmentCity` provenance audit, `183/183` confirm-safe).
- [docs/security/wave2-security-and-ops-readiness.md](./docs/security/wave2-security-and-ops-readiness.md) — Wave 2 security, pool/TLS/backup, poller/G2 concurrency, and deployment/rollback readiness.
- [docs/submission-readiness-and-traceability.md](./docs/submission-readiness-and-traceability.md) — multi-dimension readiness dashboard, M1–M6/G1–G2/B1–B3 traceability matrix, voice-fallback feasibility, and commit plan.
- [docs/demo-script.md](./docs/demo-script.md) — 5-minute evaluator demo walkthrough.
- `docs/screenshots/` — Stage 5E live Chrome screenshots (`login`, `dashboard`, `filtered queue`, `case detail`, `human takeover`).

---

## Test Login & Evaluator Access

- **Operations Console:** Open `/` and sign in with the `OPS_API_TOKEN` configured in your hosting environment (cookie-only HMAC session signed by `OPS_SESSION_SECRET`; never committed or shared in Git).
- **Evaluation APIs:** Require `EVAL_ENDPOINTS_ENABLED=true` and accept the published `{ awb, tms_api_key }` and `{ text }` contracts directly.

## AI Usage Log

This repository was developed with AI-assisted coding (Antigravity) across architecture review, PostgreSQL persistence, reconciliation safeguards, tests, and documentation. Critical behaviors — authorization gates, idempotency, `STOP`/takeover precedence, AEAD encryption, PII masking, live TMS sandbox execution, and live Railway deployment — were verified through automated unit/integration tests (see [docs/submission-readiness-and-traceability.md](./docs/submission-readiness-and-traceability.md)), real PostgreSQL 16 concurrency suites (Gate 1 `10/10`, G2 `4/4`), and live browser/HTTP checks.

**Current honest gaps:** Live third-party LLM extraction (`Stage 5D`) remains blocked by provider availability/approval (offline official 300-row G1 handler-path eval runs deterministically at `279/300` = `93.00%` with `0` real TMS writes and `0` paid LLM calls); outbound voice fallback (B1) is not implemented; Railway `APP_PUBLIC_ORIGIN`, PostgreSQL TLS (`pg_stat_ssl`), and backups remain unconfigured/unverified; TMS read-back lacks correlation/version IDs so live writes honestly stay `state_matches_unattributed` / `tms_verified: false`.
