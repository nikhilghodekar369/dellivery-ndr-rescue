# Stage 5C Part B — Wave 2 Live Sandbox Execution Results

- **Date:** `2026-12-27` (UTC `17:46`–`17:48`)
- **Sandbox:** `https://em6eedf3kv.ap-south-1.awsapprunner.com`
- **Database:** Local PostgreSQL `16.16`, `dellivery_ndr_rescue` (`default` tenant)
- **Read-back profile:** `sandbox-wave1-2026-12-27-fail-closed-v2` (parses all live observed fields while remaining fail-closed at `state_matches_unattributed`, `tms_verified: false`)
- **Full sanitized log:** [stage-5c-wave2-output.txt](./stage-5c-wave2-output.txt). **Zero paid LLM calls. Zero PII/secrets logged.**

## Wave 2 Results Summary

| # | Action | AWB | Key Test Gate | HTTP / Latency | TMS Read-Back | DB Operation & v2 Recon Classification |
| --- | --- | --- | --- | --- | --- | --- |
| 4 | `rto` | `DLV72A4100006` | Ambiguous `"Maybe return it? Not sure."` → **`0` POSTs**; explicit refusal persisted (`refusal_rows: 1`) → `"YES"` | `200` (`22 ms`) | `status: "RTO_CONFIRMED"`, `timeline: 2` (`RTO_CONFIRMED`) | `op-38f548a9-...`, `status: "unknown"`, `tms_verified: false`, `recon_class: "state_matches_unattributed"`, `["RTO_STATUS_NO_CORRELATION"]` |
| 5 | `opt_out` (`STOP`) | `DLV72A4100007` | Pre-STOP reattempt prompt suppressed → `STOP` → duplicate `STOP` blocked (**`OPT_POST_COUNT: 1`**) | `200` (`19 ms`) | `opted_out: true`, `timeline: 2` (`CUSTOMER_OPTED_OUT`) | `op:stop:ev:eval:fd25f26f...`, `status: "unknown"`, `tms_verified: false`, `recon_class: "state_matches_unattributed"`, `["OPTED_OUT_FLAG_TRUE_NO_CORRELATION"]` |
| 6 | **Proxy-drop `reattempt`** | `DLV72A4100001` | Local proxy forwarded POST #1, received upstream **`200`**, destroyed client socket → worker logged `network_error` → GET-only recon → **`upstreamPostCount: 1`** (0 resend!) | Upstream `200` (socket dropped) | `status: "REATTEMPT_SCHEDULED"`, `next_attempt: 2026-12-28 morning`, `timeline: 2` | `op-aaa929e4-...`, `attempt_outcome: "network_error"`, `status: "unknown"`, `tms_verified: false`, `recon_class: "state_matches_unattributed"`, `["REATTEMPT_SCHEDULED_NO_CORRELATION"]` |

## Additional Live Railway Proof (`DLV72A4100004`)
- Complete customer → `YES` confirmation → `POST /v1/shipments/DLV72A4100004/reattempt` executed live on `https://dellivery-ndr-rescue-production-184ea1f5.up.railway.app`:
  - `op-155892aa-4c02-47ba-9ac9-0b0382fd39ca` submitted cleanly; fail-closed reply: *"its final TMS outcome is not yet verified"*.
  - Read-only `GET /v1/shipments/DLV72A4100004`: `status: "REATTEMPT_SCHEDULED"`, `next_attempt: { "date": "2026-12-28", "slot": "morning" }`, `timeline: 2`.
