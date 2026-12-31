# M6-B / M6-C — Operational Security Evidence Matrix

**Baseline commit:** `3dfd2b2eb640753943772d077b8c42f9bce6d0b2`
**Audit mode:** Read-only. Zero production environment variables modified, zero secrets read or printed, zero Railway migrations applied, zero TMS writes made.

## 1. Evidence Table

| Control | Evidence inspected | Status | Remaining verification |
| --- | --- | --- | --- |
| **M6-B: Explicit `APP_PUBLIC_ORIGIN` enforcement (code)** | [auth.ts](file:///Users/nikhil/Projects/dellivery-ndr-rescue/src/lib/ops/auth.ts) (`validateSameOrigin`), [auth.test.ts](file:///Users/nikhil/Projects/dellivery-ndr-rescue/src/lib/ops/auth.test.ts) (matching, mismatched + spoofed `x-forwarded-host`, malformed fail-closed) | **Verified** | Code-level verified only; see next row for production config. |
| **M6-B: `APP_PUBLIC_ORIGIN` set in Railway production** | Production env vars intentionally not read by agent | **Not verified** | Manual operator verification procedure in Section 2 below. |
| **M6-B: Cookie-only HMAC auth, `HttpOnly`, `SameSite=Strict`, prod `Secure`** | [auth.ts](file:///Users/nikhil/Projects/dellivery-ndr-rescue/src/lib/ops/auth.ts), [session/route.ts](file:///Users/nikhil/Projects/dellivery-ndr-rescue/src/app/api/ops/session/route.ts), `auth.test.ts` | **Verified** | Re-confirm `NODE_ENV=production` on Railway if deploying new environments. |
| **M6-B: Login throttling** | [auth.ts](file:///Users/nikhil/Projects/dellivery-ndr-rescue/src/lib/ops/auth.ts) (`loginFailures` in-memory `Map`) | **Partially verified** | Single-instance limitation only; requires shared store (Redis/PG) if horizontally scaled. |
| **M6-C: PostgreSQL TLS enforcement** | [pool.ts](file:///Users/nikhil/Projects/dellivery-ndr-rescue/src/lib/db/pool.ts) — `PoolConfig` sets `connectionString`, `max`, `statement_timeout`, `idleTimeoutMillis`, `connectionTimeoutMillis`. **Zero `ssl` / `rejectUnauthorized` options in application code.** | **Not verified** | TLS is **not enforced by application code**. Whether Railway enforces TLS depends on `DATABASE_URL` (`sslmode=require` / `verify-full`) and Railway private-network vs public-proxy routing; see Section 3. |
| **M6-C: Database backup encryption & retention** | No Railway backup policy configuration or restore test artifact exists in repository | **Not verified** | See [m6-backup-and-recovery-runbook.md](./m6-backup-and-recovery-runbook.md). |
| **M6-C: AEAD encryption & AAD binding** | [aead.ts](file:///Users/nikhil/Projects/dellivery-ndr-rescue/src/lib/crypto/aead.ts), [composition.ts](file:///Users/nikhil/Projects/dellivery-ndr-rescue/src/lib/runtime/composition.ts) — `aes-256-gcm`, 12B random nonce, 16B tag, 32B keys, AAD `[tenantId, table, column, recordId]`, envelope `v1:<keyId>:...` | **Verified** | Key rotation & historical restore drill not yet executed; see [m6-key-lifecycle-runbook.md](./m6-key-lifecycle-runbook.md). |
| **M6-C: Key env var name mapping (`APP_*` vs `AEAD_*`)** | [env.ts](file:///Users/nikhil/Projects/dellivery-ndr-rescue/src/lib/runtime/env.ts#L44-L47), [composition.ts](file:///Users/nikhil/Projects/dellivery-ndr-rescue/src/lib/runtime/composition.ts#L71-L76), `.env.example` | **Verified** | Code precedence: `APP_ACTIVE_KEY_ID` overrides `AEAD_ACTIVE_KEY_ID`; `APP_ENCRYPTION_KEYS` overrides `AEAD_KEYS_JSON`. Mapped cleanly into `loadAeadKeyringFromEnv()`. |
| **M6-C: Structured error logger allowlist (`M6-C-04`)** | [logger.ts](file:///Users/nikhil/Projects/dellivery-ndr-rescue/src/lib/runtime/logger.ts), [logger.test.ts](file:///Users/nikhil/Projects/dellivery-ndr-rescue/src/lib/runtime/logger.test.ts) | **Verified** | Strict `ALLOWED_ERROR_NAMES` allowlist; unknown names log as `"UnknownError"`. |
| **M6-C: PII masking before LLM & operator views** | [pii.ts](file:///Users/nikhil/Projects/dellivery-ndr-rescue/src/lib/agent/pii.ts), [extractor.ts](file:///Users/nikhil/Projects/dellivery-ndr-rescue/src/lib/agent/extractor.ts#L732), [read-repository.ts](file:///Users/nikhil/Projects/dellivery-ndr-rescue/src/lib/ops/read-repository.ts#L515) | **Partially verified** | Regex masking covers Indian phones, common address markers, 6-digit pincodes, and known names — **cannot guarantee 100% recall** on spelled-out numbers or unusual transliterations. |
| **M6-C: Encrypted vs plaintext DB columns** | `migrations/001_initial_schema.sql`, `003_stage5a_gap_closure.sql`, `004_ndr_poll_runs.sql` | **Verified** | See Section 4 table. |
| **M6-A: Local secret files ignored by Git** | `.gitignore` lines 38–40; verified via `git check-ignore -v` | **Verified** | `AEAD_KEYS_JSON`, `OPS_API_TOKEN`, `OPS_SESSION_SECRET` ignored and untracked. |

## 2. Manual Railway Operator Verification Procedure (`APP_PUBLIC_ORIGIN`)

An authorized Railway operator should verify (without posting secrets):
1. Open the Next.js service in Railway → **Variables**.
2. Confirm variable **`APP_PUBLIC_ORIGIN`** exists.
3. Confirm its exact value is:
   `https://dellivery-ndr-rescue-production-184ea1f5.up.railway.app`
4. Confirm there is **no trailing slash, no path, and no explicit port**.
5. Confirm the latest active deployment corresponds to `main` (`3dfd2b2` or later) and has restarted since setting the variable.

## 3. Manual PostgreSQL TLS Verification Procedure

Because [pool.ts](file:///Users/nikhil/Projects/dellivery-ndr-rescue/src/lib/db/pool.ts) does **not** pass an `ssl` object to `pg.Pool`, TLS is currently **not enforced in application code**:
1. Check whether `DATABASE_URL` in Railway uses Railway's private network (`*.railway.internal`) or public proxy (`*.proxy.rlwy.net`) — do **not** print the full URL or password.
2. Check whether `sslmode=require` or `sslmode=verify-full` is appended to `DATABASE_URL`.
3. From an authorized psql session inside Railway, run:
   `SELECT ssl, version, cipher FROM pg_stat_ssl WHERE pid = pg_backend_pid();`
4. If external/public routing is used without `sslmode=verify-full`, add explicit TLS config (`ssl: { rejectUnauthorized: true }`) in `pool.ts` or switch exclusively to Railway's private network and verify with `pg_stat_ssl`.

## 4. PII & Encryption Boundary Inventory

| Data Category | Table / Column | Storage | Before LLM | Ops Console View |
| --- | --- | --- | --- | --- |
| Inbound webhook secrets | `provider_account_bindings.webhook_secrets_encrypted` | **AEAD encrypted (`JSONB`)** | Never sent | Never exposed |
| Inbound event envelope | `inbox_events.event_payload_encrypted` | **AEAD encrypted (`TEXT`)** | Never sent raw | Not exposed |
| Customer/agent message text | `messages.raw_text_encrypted` | **AEAD encrypted (`TEXT`)** | Masked via `maskForExtractor()` | Decrypted & masked via `maskForLlmPrompt()` |
| Integrity conflict payload | `message_integrity_conflicts.conflicting_payload_encrypted` | **AEAD encrypted (`TEXT`)** | Never sent | Not exposed |
| Operation request payload | `operations.request_payload_encrypted` | **AEAD encrypted (`TEXT`)** | Never sent | Not exposed |
| Read-back evidence projection | `read_back_observations.encrypted_evidence_projection` | **AEAD encrypted (`TEXT`, nullable)** | Never sent | Not exposed |
| Operational metadata (`ndr_id`, `awb`, `brand_id`, `reason_code`, `state`, `pincode` in `serviceability_checks`, `operation_id`, `idempotency_key`) | `conversations`, `operations`, `timeline_events`, `serviceability_checks` | **Plaintext** (needed for indexing, filtering, tenant isolation, deduplication, auditability) | Only `reason_code`, IST date anchor, and structured flags sent | Shown to authenticated tenant-scoped operator |

**Residual masking limitation:** `maskForExtractor()` and `maskForLlmPrompt()` rely on regex heuristics ([pii.ts](file:///Users/nikhil/Projects/dellivery-ndr-rescue/src/lib/agent/pii.ts#L7-L10)). Spelled-out phone numbers (e.g., *"nine eight seven..."*), unusual transliterated names not in `knownCustomerNames`, or free-form addresses lacking standard markers (`flat`, `house`, `road`, `near`, etc.) may not be caught.
