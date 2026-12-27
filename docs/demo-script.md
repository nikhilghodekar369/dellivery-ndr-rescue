# Evaluator Demo Script — Dellivery NDR Rescue Round 2

This walkthrough takes ~5 minutes and clearly distinguishes **live sandbox evidence** from **local/mocked safety demonstrations**.

## Prerequisites
- Local PostgreSQL 16 running with `dellivery_ndr_rescue` migrated (`npm run db:init -- --all --confirm-db=dellivery_ndr_rescue`).
- Production app built (`npx next build --webpack`) and running on `http://127.0.0.1:3000` with `OPS_API_TOKEN`, `OPS_SESSION_SECRET`, `DATABASE_URL`, `AEAD_ACTIVE_KEY_ID`, `AEAD_KEYS_JSON` configured.

## Walkthrough Steps

1. **Operator Sign In (Cookie-Only Fail-Closed Auth)**
   - Open `http://127.0.0.1:3000`.
   - Note unauthenticated `/api/ops/summary` and `/api/ops/queue` return `401` (raw `Authorization: Bearer` tokens are rejected).
   - Sign in with `OPS_API_TOKEN` → establishes signed HttpOnly session cookie (`POST /api/ops/session [200]`).
   - Screenshot: `docs/screenshots/stage5e-01-login.png`.

2. **Dashboard Summary & Live Wave 1 Queue**
   - Point out the 6 live PostgreSQL-backed KPI cards (`Total Cases: 3`, `AI Paused: 1`, `Pending Ops: 0`, `Unknown Ops: 3`, `Failed Ops: 0`, `Conflicts: 0`).
   - Show all 3 Wave 1 AWBs executed against the live Dellivery sandbox (`DLV72A4100000` reattempt, `DLV72A4100005` COD → prepaid link, `DLV72A4100013` address update).
   - Emphasize why **HTTP 200 ≠ verified success**: without TMS correlation/version IDs, operations honestly remain `unknown` (`tms_verified: false`).
   - Screenshot: `docs/screenshots/stage5e-02-dashboard-queue.png`.

3. **Queue Filtering (Single Fetch Pair)**
   - Select `Op Status = unknown` and `Reason = ADDRESS_ISSUE`, click **Filter**.
   - Queue narrows strictly to `DLV72A4100013`. Click **Clear** to restore all 3 cases.
   - Screenshot: `docs/screenshots/stage5e-03-queue-filtered.png`.

4. **Case Detail — Address Update, Serviceability Gate & PII Masking**
   - Click **Inspect** on `DLV72A4100013`.
   - Show AEAD-decrypted transcripts masked server-side (`[ADDRESS_MASKED]` — zero raw street/pincode/phone PII).
   - Show DB evidence (`docs/stage-5c-wave1-results.md`): unserviceable `110001` was blocked with **0 POSTs**; serviceable `500034` was checked twice and linked via `serviceability_check_id`.
   - Screenshot: `docs/screenshots/stage5e-04-case-detail-address.png`.

5. **Prepaid Link Honesty (`DLV72A4100005`)**
   - Click **Inspect** on `DLV72A4100005`.
   - Point out live TMS read-back returned `payment_mode: "PREPAID_PENDING"` + `payment_link` (NOT paid); customer reply never claims payment completed.

6. **Human Takeover Consistency (`DLV72A4100000`)**
   - Click **Inspect** on `DLV72A4100000`.
   - Show `HUMAN_TAKEOVER`, `AI paused`, disabled `Take Over` button, `HUMAN_TAKEOVER` event timeline entry, and the amber warning box:
     **"AI paused locally — NOT cancelled in TMS"** — explaining TMS still holds `REATTEMPT_SCHEDULED (HTTP 200)`.
   - Screenshot: `docs/screenshots/stage5e-05-human-takeover.png` + corrected `1440×900` screenshot.

7. **Automated Safety & Offline Validation Evidence**
   - Show deterministic/PG16 tests covering STOP vs dispatch, takeover before/during/after dispatch, stale-worker fencing, and Stage 5D dry-run (`node scripts/run-stage5d-llm-matrix.mjs --dry-run` — zero paid calls).
   - State clearly what is **live vs mocked vs blocked**:
     - **Live sandbox:** read-only probes (`M2.2`) + Wave 1 writes (`reattempt`, `payment-mode`, `address_update`).
     - **Local PG16 verified:** concurrency, fencing, `STOP`, `HUMAN_TAKEOVER`, `G2.2b` brand config, `M5` Ops API & UI.
     - **Pending approval / blocked:** Wave 2 (`rto`, `opt_out`, proxy drop), Stage 5D live LLM (`LLM_API_KEY` + spend cap), G1 official 300-row benchmark fixture.
