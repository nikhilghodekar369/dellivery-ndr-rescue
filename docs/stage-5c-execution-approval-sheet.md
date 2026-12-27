# Stage 5C Part B — Execution Approval Sheet (Zero Writes Executed Yet)

> **Authorization status:** **AWAITING EXPLICIT APPROVAL.** No `POST` / write calls have been sent to the Dellivery TMS sandbox.
> **Sandbox Base URL:** `https://em6eedf3kv.ap-south-1.awsapprunner.com`
> **Today (IST):** `Sun, 2026-12-27` (Sunday — **ineligible** for reattempt). Valid IST reattempt dates: **`Mon, 2026-12-28` (`offset=1`)**, `Tue, 2026-12-29` (`offset=2`), `Wed, 2026-12-30` (`offset=3`).

## 1. Read-Only Findings Resolved Before Writes
- **`total: 2000` clarified:** `GET /v1/ndr?page=1&per_page=1` (`2000`), `status=open` (`2000`), `status=closed` (`0`), `status=resolved` (`0`). All 2,000 seeded sandbox NDRs are currently `open`.
- **Transient HTTP `500` retry verification:** Earlier `GET /v1/ndr?status=open&page=2&per_page=50`, `GET /v1/shipments/DLV72A4100007`, and `GET /v1/shipments/DLV72A4100001` each hit a single HTTP `500` and succeeded (`200`, `19–84 ms`, `retryAfter: null`) on retry attempt 1 with zero side effects.
- **Pincode verification:** `500090` (`valid: true, serviceable: true`), `400013` (`valid: true, serviceable: true`), `110001` (`valid: true, serviceable: false` — real negative test candidate!), `99999` (`valid: false, serviceable: false`).

## 2. Dedicated One-AWB-Per-Operation Allocation (Verified Live — Zero PII)

| # | Operation | Dedicated AWB | NDR ID | Brand | Current State (Verified) | Payment / COD | Current City / Pin | Opted Out | Next Attempt | Timeline Len | Side Effects |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | `reattempt` (+ idempotency replay) | `DLV72A4100000` | `NDR72A400001` | Wakefit | `NDR` (`CUSTOMER_NOT_REACHABLE`) | `COD` / `₹399` | Mumbai / `400013` | `false` | `null` | `1` | Schedules next delivery attempt on `2026-12-28` (`morning`) |
| 2 | `payment-mode` (`prepaid`) | `DLV72A4100005` | `NDR72A400006` | Bewakoof | `NDR` (`COD_NOT_READY`) | `COD` / `₹549` | Jaipur / `302018` | `false` | `null` | `1` | Switches payment mode COD → `prepaid` (does **not** confirm payment completion) |
| 3 | `rto` | `DLV72A4100006` | `NDR72A400007` | Lenskart Lite | `NDR` (`CUSTOMER_REFUSED`) | `COD` / `₹649` | Pune / `411083` | `false` | `null` | `1` | Terminal return-to-origin on sandbox shipment |
| 4 | `opt_out` | `DLV72A4100007` | `NDR72A400008` | Lenskart Lite | `NDR` (`FUTURE_DELIVERY_REQUESTED`) | `COD` / `₹1649` | Coimbatore / `641080` | `false` | `null` | `1` | Marks shipment opted out; suppresses automated outreach |
| 5 | `address_update` | `DLV72A4100013` | `NDR72A400014` | Sugar Cosmetics | `NDR` (`ADDRESS_ISSUE`) | `COD` / `₹349` | Hyderabad / `500090` | `false` | `null` | `1` | Replaces delivery address with validated serviceable address (`500090`) |
| 6 | **Controlled-proxy unknown outcome** (`reattempt`) | `DLV72A4100001` | `NDR72A400002` | Plum | `NDR` (`CUSTOMER_NOT_REACHABLE`) | `COD` / `₹749` | Delhi / `110033` | `false` | `null` | `1` | Forwards valid `reattempt` to sandbox, waits for `2xx`, drops client response socket to test truthful `unknown` + read-back reconciliation |

> **No AWB is shared between two different operations.**

## 3. Detailed Write Test Cases (To Execute Only After Approval)

### Test 1 — Reattempt + Idempotency Replay (`DLV72A4100000`)
- **Endpoint:** `POST /v1/shipments/DLV72A4100000/reattempt`
- **Headers:** `Authorization: Bearer <redacted>`, `Idempotency-Key: op:<authId>`, `Content-Type: application/json`
- **Redacted Payload:** `{"date":"2026-12-28","slot":"morning"}`
- **Idempotency Test:** Replay exact same URL, headers (`Idempotency-Key`), and byte-identical JSON body once after initial `2xx`. Verify single operation & zero duplicate timeline entries.
- **Expected DB Changes:** `pending_confirmations` (`confirmed`), `action_authorizations` (`consumed`), `operations` (`action='reattempt'`), `outbox_events`, `operation_attempts`, `reconciliation_jobs`, `read_back_observations`, `timeline_events`.
- **Read-Back Verification:** `GET /v1/shipments/DLV72A4100000` (inspect `next_attempt`, `status`, `timeline[]`; record exact returned schema).
- **Failure / Recovery:** Transient `5xx`/`429` leaves `operations` recoverable under same `Idempotency-Key`; definitive `4xx` sets `failed`/`blocked`.

### Test 2 — Payment-Mode Change COD → Prepaid (`DLV72A4100005`)
- **Endpoint:** `POST /v1/shipments/DLV72A4100005/payment-mode`
- **Redacted Payload:** `{"mode":"prepaid"}` (`Idempotency-Key: op:<authId>`)
- **Expected DB Changes:** `operations` (`action='prepaid'`), `reconciliation_jobs`, `read_back_observations`, `timeline_events`.
- **Read-Back Verification:** `GET /v1/shipments/DLV72A4100005` — check `payment_mode` and `timeline[]`. Reply must **never** claim payment is completed.
- **Failure / Recovery:** Same bounded retry/reconciliation protocol; never mint new key on ambiguity.

### Test 3 — RTO (`DLV72A4100006`)
- **Endpoint:** `POST /v1/shipments/DLV72A4100006/rto`
- **Prerequisite:** Real AEAD-encrypted canonical inbox envelope with explicit refusal text (`CUSTOMER_REFUSED`) + persisted `refusal_evidence` + Turn 2 `YES` confirmation.
- **Redacted Payload:** `{"reason":"CUSTOMER_REFUSED"}` (`Idempotency-Key: op:<authId>`)
- **Expected DB Changes:** `refusal_evidence` (`valid`), `action_authorizations.refusal_evidence_id`, `operations` (`action='rto'`), `timeline_events`.
- **Read-Back Verification:** `GET /v1/shipments/DLV72A4100006` — check `status` and `timeline[]`.
- **Failure / Recovery:** Terminal action on sandbox AWB `DLV72A4100006` only; record outcome truthfully.

### Test 4 — Opt-Out / STOP (`DLV72A4100007`)
- **Endpoint:** `POST /v1/shipments/DLV72A4100007/opt-out`
- **Prerequisite:** Pre-tx `prepareStopBundle()` + pending automated op cancelled locally before dispatch.
- **Redacted Payload:** `{}` (`Idempotency-Key: op:auth:stop:<inboxEventId>`)
- **Expected DB Changes:** `conversations.state='OPTED_OUT'`, `ai_paused=TRUE`, pending op `cancelled`, single shipment-level `opt_out` op, `OPTED_OUT` timeline event.
- **Read-Back Verification:** `GET /v1/shipments/DLV72A4100007` — check `opted_out === true` and `timeline[]`.
- **Failure / Recovery:** Duplicate `STOP` reuses single `opt_out` op; zero follow-up messages permitted.

### Test 5 — Address Update (`DLV72A4100013`)
- **Pre-check:** Negative probe against `110001` (`serviceable: false` — must create **0** confirmations and **0** `POST`s!), then positive check against `500090` (`serviceable: true`).
- **Endpoint:** `POST /v1/shipments/DLV72A4100013/address`
- **Redacted Payload:** `{"line1":"<synthetic-test-flat>","landmark":"<synthetic-test-landmark>","city":"Hyderabad","pincode":"500090"}` (`Idempotency-Key: op:<authId>`)
- **Expected DB Changes:** `serviceability_checks` (`source_version`), `action_authorizations.serviceability_check_id`, `operations` (`action='address_update'`), `timeline_events`.
- **Read-Back Verification:** `GET /v1/shipments/DLV72A4100013` — inspect `address` (`city`, `pincode`, `line1`; note `landmark` absent in prior GET sample).
- **Failure / Recovery:** Fails closed on invalid/unserviceable pincode or TMS lookup error.

### Test 6 — Controlled-Proxy Unknown Outcome (`DLV72A4100001`)
- **Setup:** Start a disposable loopback proxy on `127.0.0.1` as `TMS_BASE_URL` for this isolated test run only.
- **Sequence:**
  1. Generate `Idempotency-Key: op:<authId>` and persist `dispatch_intent_at` in TX 2.
  2. Proxy forwards `POST /v1/shipments/DLV72A4100001/reattempt` (`{"date":"2026-12-28","slot":"afternoon"}`) verbatim to sandbox.
  3. Proxy awaits real upstream `2xx` (confirming sandbox applied/accepted it), logs status/latency, and **destroys the client response socket without replying**.
  4. Worker TX 3 records `operations.status = 'unknown'`, `disposition = 'needs_review'`, enqueues `reconciliation_jobs`.
  5. Reconciliation runs `GET /v1/shipments/DLV72A4100001` directly (not dropped) and records `read_back_observations`.
  6. **Assert:** `POST` count to upstream = **1** (no new `Idempotency-Key`, no blind retry); application truthfully reports `unknown` / `needs_review` (never fabricated success).

## 4. Approval Request
Reply **"Approved: execute Stage 5C Part B tests 1–6"** (or specify a subset) to run these six isolated sandbox tests and capture real request/response/DB/read-back evidence.
