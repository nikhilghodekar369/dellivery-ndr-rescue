# Stage 5C — Dellivery TMS Sandbox Validation Test Plan

> **Status:** PLAN ONLY — **NOT YET EXECUTED**. Requires explicit approval before making any live TMS requests.
> **Two-step authorization gate:** First run **read-only probes (#1–#3, #15 read checks)** and inspect disposable sandbox AWBs. Only authorize write tests (#7–#12, #14) separately after reviewing read-only results.
> **Sandbox Base URL:** `https://em6eedf3kv.ap-south-1.awsapprunner.com`
> **Safety:** Use sandbox tenant credentials from local `.env.local` only; never log keys/PII; no production data.

## Pre-Flight Gate
- `DATABASE_URL` points to localhost `dellivery_ndr_rescue` (`001`–`003` applied, `default` tenant active).
- `TMS_API_KEY` set locally in `.env.local` (never pasted in chat or archives).
- `TmsClient` process-wide cap active at **28 req/min** (under 30 req/min/key).

## Test Matrix (15 Required Areas)

| # | Test Area | Exact Endpoint | Request Payload / Params | Expected Response | Modifies Sandbox? | Cleanup / Recovery | Expected DB Changes | Pass / Fail Criteria |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | Auth & tenant credentials | `GET /v1/ndr?status=open&page=1&per_page=1` | `Authorization: Bearer <key>` (plus invalid-key negative probe) | `200` valid JSON / `401` or `403` invalid | No | None | None | Valid key returns `200`; invalid key fails closed without leaking secret |
| 2 | NDR retrieval & pagination | `GET /v1/ndr?status=open&page=1&per_page=50` (+ page 2) | `status=open`, `per_page=50`, follow `next_page` | `{ data[], page, per_page, total, next_page }` (confirmed) | No | None | None (read probe) | Exact page size respected; `next_page` advances or is `null` |
| 3 | Shipment lookup | `GET /v1/shipments/{awb}` | Valid sandbox AWB (plus nonexistent AWB) | `200` JSON (`awb`, `status`, `payment_mode`, `opted_out`, `address`, `timeline[]` observed unconfirmed) / `404` missing | No | None | None | Matches AWB; nonexistent AWB returns `404` cleanly |
| 4 | Rate limiting & HTTP `429` | `GET /v1/ndr?status=open&page=1&per_page=1` | Burst test (>30 req/min only if explicitly authorized; otherwise verify internal 28 req/min limiter) | `429` w/ `Retry-After` if server-triggered | No | Wait out `Retry-After` window | None | Limiter spaces calls ≤28 req/min; `429` triggers wait, never infinite loop |
| 5 | `Retry-After` parsing | Local proxy / unit + sandbox `429` if observed | Seconds and HTTP-date headers | Delayed retry respecting header | No | None | `operations.next_action_at` deferred if worker-triggered | Honors exact `Retry-After` delay; never drops idempotency key |
| 6 | `5xx` bounded retries | Controlled fault injection / sandbox `5xx` if returned | Same `Idempotency-Key` + byte-identical body | Retries ≤ `maxRetries` (3 on client; `0` on worker client so DB owns retries) | No | Escalates on exhaustion | `operation_attempts` incremented; `last_error_code` recorded | Bounded backoff+jitter; worker never auto-retries silently |
| 7 | Reattempt | `POST /v1/shipments/{awb}/reattempt` | `{ date: "YYYY-MM-DD" (IST 0..+3, no Sun), slot: "morning\|afternoon\|evening" }` + `Idempotency-Key: op:<authId>` | `2xx` (exact response fields to record) | **Yes** (fresh sandbox NDR) | Keep test AWB log; do not touch unrelated AWBs | `serviceability` N/A; `action_authorizations`, `operations`, `outbox_events`, `operation_attempts`, `timeline_events` | Authorized only after confirmation; valid IST date; read-back logged |
| 8 | Address update | `GET /v1/pincodes/{pincode}` then `POST /v1/shipments/{awb}/address` | `{ line1, landmark, city, pincode }` + `Idempotency-Key` | Pincode returns boolean `serviceable`; POST returns `2xx` (unconfirmed fields to record) | **Yes** (fresh sandbox NDR) | Record before/after address | `serviceability_checks` (`source_version`), `action_authorizations.serviceability_check_id`, `operations`, `timeline_events` | Unserviceable/invalid/error fails closed with 0 POSTs; valid writes once |
| 9 | Payment-mode update | `POST /v1/shipments/{awb}/payment-mode` | `{ mode: "prepaid" }` + `Idempotency-Key` | `2xx` (exact response fields to record) | **Yes** (COD sandbox NDR) | Note: mode switch only | `operations` (`action='prepaid'`), `timeline_events` | Never claims payment completed without independent payment verifier |
| 10 | RTO | `POST /v1/shipments/{awb}/rto` | `{ reason: "CUSTOMER_REFUSED" }` + `Idempotency-Key` | `2xx` (exact response fields to record) | **Yes** (`CUSTOMER_REFUSED` sandbox NDR) | Terminal sandbox action — use fresh synthetic NDR only | `refusal_evidence`, `action_authorizations.refusal_evidence_id`, `operations`, `timeline_events` | Blocked without explicit refusal + confirmation; executes once when authorized |
| 11 | Opt-out | `POST /v1/shipments/{awb}/opt-out` | `{}` + `Idempotency-Key` | `2xx` (exact response fields to record) | **Yes** (fresh sandbox NDR) | Terminal on test AWB only | `operations` (`action='opt_out'`), pending non-`opt_out` ops cancelled, `OPTED_OUT` timeline | Single shipment-level `opt_out`; pending actions suppressed; zero post-STOP writes |
| 12 | Idempotency | Replay #7 (`reattempt`) with identical `Idempotency-Key` + body | Exact byte-identical payload | Same outcome, no duplicate reattempt | Yes (same key) | Verify `GET /v1/shipments/{awb}` timeline | `external_results` duplicate handled; 1 logical op | Zero duplicate mutations on replay |
| 13 | Read-back & reconciliation | `GET /v1/shipments/{awb}` | After #7–#11 | Inspect exact returned fields & correlation IDs | No | Keep fail-closed until correlation proven | `reconciliation_jobs`, `read_back_observations` | Never sets `tms_verified=true` without correlation/freshness proof |
| 14 | Unknown outcome (forwarded, response dropped) | `POST /v1/shipments/{awb}/reattempt` routed through a controlled local loopback proxy (`127.0.0.1`) | Proxy forwards valid payload + `Idempotency-Key` to sandbox, waits for upstream `2xx` confirmation, then **destroys/withholds the client response socket** | Client sees socket drop/timeout after server already received & accepted request | **Yes** (single fresh sandbox NDR) | Run reconciliation read-back (`GET /v1/shipments/{awb}`); **never** mint a new `Idempotency-Key` or blindly resend `POST` | `operations.status='unknown'`, `disposition='needs_review'`, `reconciliation_jobs` active, `read_back_observations` recorded | Truthfully reports unknown/needs reconciliation; zero duplicate `POST`s with a new key; never claims success or definitive failure |
| 15 | API failure recovery | Invalid payload (`4xx`) + auth failure (`401`/`403`) | Deliberately malformed date on disposable test | `4xx` non-retryable | No | Fix payload only via new authorized request | `operations.status='failed'` or `'blocked'`, `last_error_code` set | No retry storm on `4xx`; clear operator-visible status in M5 |

## Explicit Undocumented Endpoint Verification Gate (`GET /v1/ndr?awb=...`)
Do **not** enable `?awb=` fast-path in `handlers.ts` until Stage 5C verifies all three live against the sandbox:
1. Existing single-NDR AWB returns strictly matching record(s) and `next_page: null`.
2. Nonexistent AWB returns `data: []` (not unfiltered page 1!).
3. Multi-NDR AWB returns all matching records for ambiguity `409` handling.
