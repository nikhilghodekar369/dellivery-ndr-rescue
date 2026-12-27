# Stage 5C Part B — Wave 1 Live Sandbox Execution Results

- **Date:** `2026-12-27` (UTC `15:51` / IST `21:21`)
- **Sandbox:** `https://em6eedf3kv.ap-south-1.awsapprunner.com`
- **Database:** Local PostgreSQL `16.16`, `dellivery_ndr_rescue` (`default` tenant)
- **LLM mode:** Deterministic stub DI provider (zero paid LLM calls incurred; strictly validating real TMS write-back + PostgreSQL persistence + reconciliation).
- **Zero PII / Zero secrets logged.** Full sanitized log: [stage-5c-wave1-output.txt](./stage-5c-wave1-output.txt).

## 1. Wave 1 Results Summary

| # | Action | AWB | Before (Read-Back) | Request Payload (`POST`) | HTTP / Latency | After (TMS Read-Back) | DB Operation Status (Fail-Closed) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | `reattempt` | `DLV72A4100000` | `NDR`, `next_attempt: null`, `timeline: 1` | `{"date":"2026-12-28","slot":"morning"}` *(IST validated live: Mon 2026-12-28)* | `200` / `25 ms` | `status: "REATTEMPT_SCHEDULED"`, `next_attempt: {"date":"2026-12-28","slot":"morning"}`, `timeline: 2` (`REATTEMPT_SCHEDULED`) | `status: "unknown"`, `verification_status: "inconclusive"`, `tms_verified: false` (`NEXT_ATTEMPT_SCHEMA_UNCONFIRMED_AND_NO_CORRELATION`) |
| 1b | **Idempotency replay** | `DLV72A4100000` | Same `Idempotency-Key: op:auth:eval:e1e5be0f-7e2e-448a-a898-7db270710ac9` | Byte-identical body | `200` / `21 ms` | **Identical**: `timeline: 2` (no duplicate event!) | 1 logical operation in PostgreSQL |
| 2 | `payment-mode` (`prepaid`) | `DLV72A4100005` | `NDR`, `payment_mode: "COD"`, `timeline: 1` | `{"mode":"prepaid"}` | `200` / `25 ms` | `payment_mode: "PREPAID_PENDING"`, `payment_link: "https://pay.dellivery.example/DLV72A4100005"`, `timeline: 2` (`PAYMENT_LINK_SENT`) | `status: "unknown"`, `verification_status: "inconclusive"`, `tms_verified: false` (`PAYMENT_MODE_UNCONFIRMED_NO_NEGATIVE_PROOF`); customer reply never claims payment completed |
| 3a | `address_update` (negative) | `DLV72A4100013` | `NDR`, `pincode: "500090"` | Unserviceable pin `110001` | **Blocked (`0` POSTs)** | Unchanged | `serviceability_checks`: `110001` → `serviceable: false`; zero confirmations created |
| 3b | `address_update` (positive) | `DLV72A4100013` | `NDR`, `city: "Hyderabad"`, `pincode: "500090"`, `timeline: 1` | `{"line1":"Flat 901 Synthetic Tower","landmark":"Sandbox Park","city":"Hyderabad","pincode":"500034"}` *(genuinely different pin `500090` → `500034`, `500001` rejected as unserviceable)* | `200` / `35 ms` | `city: "Hyderabad"`, `pincode: "500034"`, `landmark: "Sandbox Park"` (in POST resp), `timeline: 2` (`ADDRESS_UPDATED`) | `serviceability_checks`: `500034` checked twice (`serviceable: true`); `action_authorizations.serviceability_check_id` linked; `status: "unknown"`, `tms_verified: false` (`ADDRESS_LANDMARK_ABSENT_AND_NO_CORRELATION`) |

## 2. Newly Observed Live Sandbox Response Contracts
- `POST /v1/shipments/{awb}/reattempt` → `status: "REATTEMPT_SCHEDULED"`, `next_attempt: { date, slot }`, timeline event `"REATTEMPT_SCHEDULED"`.
- `POST /v1/shipments/{awb}/payment-mode` → `payment_mode: "PREPAID_PENDING"`, `payment_link: "https://pay.dellivery.example/{awb}"`, timeline event `"PAYMENT_LINK_SENT"`. *(Important: live sandbox uses `"PREPAID_PENDING"`, not `"prepaid"`, and explicitly distinguishes payment-link sent from payment completed!)*
- `POST /v1/shipments/{awb}/address` → echoes `address.landmark` in POST response; timeline event `"ADDRESS_UPDATED"`.
- **Fail-closed discipline preserved:** `tms-reconciliation-worker.ts` stayed fail-closed (`status: "unknown"`, `tms_verified: false`) rather than fabricating `verified_applied` against previously unconfirmed fields.

## 3. Isolation Verification — Wave 2 AWBs Untouched (Read-Only)
All three Wave 2 AWBs remained completely unmodified after Wave 1:
- `DLV72A4100006` (`CUSTOMER_REFUSED`, Pune `411083`): `status: "NDR"`, `opted_out: false`, `next_attempt: null`, `timeline: 1`.
- `DLV72A4100007` (`FUTURE_DELIVERY_REQUESTED`, Coimbatore `641080`): `status: "NDR"`, `opted_out: false`, `next_attempt: null`, `timeline: 1`.
- `DLV72A4100001` (`CUSTOMER_NOT_REACHABLE`, Delhi `110033`): `status: "NDR"`, `opted_out: false`, `next_attempt: null`, `timeline: 1`.

## 4. Next Gate
Stopping before **Wave 2** (`DLV72A4100006` RTO, `DLV72A4100007` opt-out, `DLV72A4100001` controlled-proxy dropped-response reattempt) pending review of these Wave 1 results.
