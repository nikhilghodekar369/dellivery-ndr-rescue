# Wave 2 — Security, Reliability & Operations Readiness Audit

**Audit mode:** Code-level audit + local PostgreSQL 16 concurrency runs. Zero Railway configuration changes, zero production secret reads, zero migrations applied, zero TMS writes, zero paid LLM calls.
**Baseline commit:** `492f3dc8fa87f2b3a94740d70c0d9f6ed0c359d8`

---

## 1. Security & Authorization Findings (Code-Level Verified)

| Control | Evidence | Status | Notes / Residual Risk |
| --- | --- | --- | --- |
| **Ops API authentication** (`summary`, `queue`, `cases/[id]`, `takeover`) | `src/lib/ops/auth.ts`, `src/app/api/ops/**/route.ts` | **Implemented and verified** | Cookie-only HMAC (`HttpOnly`, `SameSite=Strict`, prod `Secure`, `Cache-Control: no-store`). Raw `Bearer` rejected. Fails closed `503` if secrets unset. |
| **CSRF / Same-Origin** (`session` `POST`/`DELETE`, `takeover` `POST`) | `validateSameOrigin()` in `auth.ts` + `auth.test.ts` | **Implemented and verified** | Rejects missing `Origin` in prod; supports explicit `APP_PUBLIC_ORIGIN`. |
| **`APP_PUBLIC_ORIGIN` in Railway prod** | Read-only Railway check | **Blocked by external dependency** | **NOT CONFIGURED** among Railway service variables; forwarded-header fallback remains active. Exact action in Section 4. |
| **Login throttling** | `loginFailures` `Map` in `auth.ts` | **Partially implemented** | Single-instance in-memory throttle (5 failures/60s). Move to shared PG/Redis store before multi-instance scaling. |
| **Database pool lifecycle (`M6-B-03`)** | `src/lib/db/pool.ts`, `src/lib/runtime/composition.ts` | **Implemented and verified** | **Closed:** `getSharedDbPoolForConfig()` returns a process-shared singleton pool keyed by SHA-256 fingerprint (`ownsPool = false`). No per-request pool leak. |
| **PostgreSQL TLS (`M6-C`)** | `src/lib/db/pool.ts` | **Blocked by external dependency** | **Gap:** `createDbPool()` sets no `ssl` object. Railway uses `postgres-ssl:18` + public TCP proxy, which does not prove active connection encryption. Must verify via `pg_stat_ssl` in Railway before sign-off. |
| **AEAD encryption & key lifecycle** | `src/lib/crypto/aead.ts`, `m6-key-lifecycle-runbook.md` | **Implemented and verified** (code) / drill pending | AES-256-GCM, 12B random nonce, 16B tag, AAD `[tenantId, table, column, recordId]`. Key rotation drill not yet executed. |
| **Structured error logging (`M6-C-04`)** | `src/lib/runtime/logger.ts` | **Implemented and verified** | Strict `ALLOWED_ERROR_NAMES` allowlist; unknown names become `"UnknownError"`. Zero raw messages/stacks/PII logged. |
| **PII masking before LLM & Ops views** | `src/lib/agent/pii.ts`, `extractor.ts`, `read-repository.ts` | **Implemented and verified** *(regex limits noted)* | Covers Indian phones, standard address markers, 6-digit pincodes, known names. `extractor.ts` keeps matching standalone regexes for bare Node ESM test compatibility (zero runtime drift verified). Residual limit: regex heuristics cannot guarantee 100% recall on spelled-out numbers or unusual formats. |
| **Backups & restore drill** | Railway read-only check + `m6-backup-and-recovery-runbook.md` | **Blocked by external dependency** | **0 backups configured** on Railway (automated backups/PITR require Railway Pro plan). Zero restore drill executed. |
| **Local secret hygiene (`M6-A`)** | `.gitignore` (`AEAD_KEYS_JSON`, `OPS_API_TOKEN`, `OPS_SESSION_SECRET`) | **Implemented and verified** | Untracked and gitignored. |

---

## 2. Reliability & Multi-Brand Concurrency (M2, M5, G2)

| Area | Verification Run (This Session) | Result | Scaling / Design Notes |
| --- | --- | --- | --- |
| **Gate 1 durable poller & lease fencing** (`migrations/004`, `005`, `ndr-poller.ts`) | `node scripts/verify-gate1-poller-postgres.mjs` (local PG 16) | **10 / 10 PASS** | Monotonic `lease_token` fencing, expired-lease reject without reclaim (`PASS 9–10`), cross-source dedupe (`tms_poll` vs `tms_webhook`). |
| **G2 TX2 multi-brand concurrency** (`brand-config.ts`, `tms-execution-worker.ts`) | `node scripts/verify-g2-tx2-concurrency-postgres.mjs` (local PG 16) | **4 / 4 PASS** | `pg_advisory_xact_lock` serializes reads vs `upsertBrandConfig()` and missing-row races; cross-tenant isolation verified; `opt_out` always allowed; missing `brandConfigStore` fails closed. |
| **TMS rate limiter (`M2.1`)** | Code audit (`src/lib/tms/client.ts`) | **Partially implemented** | Process-wide `SlidingWindowRateLimiter` (28 req/min). **Distributed limitation:** if horizontally scaled beyond 1 replica, aggregate RPS can exceed 30 req/min. Requires shared Postgres advisory/token bucket or Redis limiter before multi-replica rollout. |
| **Worker retry ownership** | Code audit (`src/lib/runtime/composition.ts`) | **Implemented and verified** | `tmsWorkerClient` enforces `maxRetries: 0`; durable outbox/worker owns retries with `Idempotency-Key`. |
| **M5 Operations Console & takeover honesty** | `src/app/api/ops/cases/[id]/takeover/route.ts` | **Implemented and verified** | Cookie auth, CSRF check, `CONVERSATION_ID_RE`, terminal-state `409` protection, idempotent repeat takeover, explicit `externalActionWarning` when dispatch already started. |

---

## 3. PostgreSQL TLS Verification Plan (Requires Authorized Railway Access)

1. Confirm whether Railway service `DATABASE_URL` routes over private networking (`*.railway.internal`) or public proxy (`*.proxy.rlwy.net`) without printing credentials.
2. Execute read-only query inside Railway Postgres:
   ```sql
   SELECT count(*) AS total,
          count(*) FILTER (WHERE ssl) AS tls_count,
          count(*) FILTER (WHERE NOT ssl) AS plaintext_count,
          max(version) AS tls_version,
          max(cipher) AS tls_cipher
   FROM pg_stat_ssl JOIN pg_stat_activity USING (pid);
   ```
3. If public proxy or plaintext connections exist, enable `ssl: { rejectUnauthorized: true }` (or CA bundle) in `src/lib/db/pool.ts` and set `sslmode=verify-full` in `DATABASE_URL` after explicit approval.

---

## 4. Deployment & Rollback Readiness Checklist (Do Not Execute Without Approval)

**Pre-deploy (Railway changes requiring approval):**
1. Set `APP_PUBLIC_ORIGIN=https://dellivery-ndr-rescue-production-184ea1f5.up.railway.app` (no trailing slash).
2. Enable Railway Pro backups (or scheduled encrypted `pg_dump` to off-site KMS-encrypted storage) and execute one staging restore drill.
3. Verify `pg_stat_ssl` TLS status.
4. Confirm migrations `001`–`005` are applied cleanly (`npm run db:init -- --all --confirm-db=<db>` is idempotent).
5. Confirm `EVAL_ENDPOINTS_ENABLED` matches intended exposure and TMS webhooks remain disabled until contract verification closes.

**Rollback procedure:**
1. Application rollback: redeploy previous known-good Railway image (`1b0298d` or `492f3dc` — both additive & backward-compatible with migrations `001`–`005`).
2. Database safety: migrations `004` and `005` are strictly additive (`ndr_poll_runs`, `lease_token BIGINT`) — never drop columns during an incident rollback.
3. In-flight TMS safety: never truncate `operations`, `outbox`, or `ndr_poll_runs`; let reconciliation resolve `unknown` records fail-closed.
