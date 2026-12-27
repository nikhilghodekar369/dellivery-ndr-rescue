# Stage 5C Part A — Live Read-Only TMS Sandbox Probe Results

- **Date:** 2026-12-27
- **Base URL:** `https://em6eedf3kv.ap-south-1.awsapprunner.com`
- **Mode:** Strictly read-only `GET` probes (0 `POST` / write calls, 0 tenant creation, 0 customer PII or secrets logged).

## Probe Outcomes

| Probe | Endpoint | HTTP Status | Latency | Verified Contract |
| --- | --- | --- | --- | --- |
| Invalid auth | `GET /v1/ndr?status=open&page=1&per_page=1` | `401` | `167 ms` | Returns `{ error }` |
| Unfiltered list | `GET /v1/ndr?page=1&per_page=5` | `200` | `49 ms` | `{ data[], page, per_page, total: 2000, next_page: 2 }` |
| Open NDR p1 | `GET /v1/ndr?status=open&page=1&per_page=50` | `200` | `20 ms` | `50` records, `total: 2000`, `next_page: 2` |
| Open NDR p2 | `GET /v1/ndr?status=open&page=2&per_page=50` | `500` | `18 ms` | Transient `5xx` observed live (confirms retry+backoff requirement) |
| AWB filter (exists) | `GET /v1/ndr?awb=DLV72A4100000` | `200` | `18 ms` | `dataLen: 1`, `allMatchAwb: true`, `next_page: null`, adds `status` field |
| AWB filter (missing) | `GET /v1/ndr?awb=NONEXISTENT-AWB-CHECK-000` | `200` | `18 ms` | `dataLen: 0`, `total: 0`, `next_page: null` |
| Shipment (exists) | `GET /v1/shipments/DLV72A4100000` | `200` | `17 ms` | `{ address: {city,line1,pincode}, awb, brand, cod_amount, next_attempt, opted_out, payment_mode, status, timeline[] }` (`landmark` absent) |
| Shipment (missing) | `GET /v1/shipments/NONEXISTENT-AWB-CHECK-000` | `404` | `15 ms` | Returns `{ error }` |
| Pincode (valid) | `GET /v1/pincodes/400013` | `200` | `39 ms` | `{ pincode: "400013", valid: true, serviceable: true }` |
| Pincode (invalid) | `GET /v1/pincodes/99999` | `200` | `15 ms` | `{ pincode: "99999", valid: false, serviceable: false }` |

## Discovered Candidate AWBs (Zero PII)

| Action / Reason | AWB | NDR ID | Brand | Payment | Pincode | Preferred Lang |
| --- | --- | --- | --- | --- | --- | --- |
| `CUSTOMER_NOT_REACHABLE` (`reattempt`) | `DLV72A4100000` | `NDR72A400001` | Wakefit | COD | `400013` | `null` |
| `COD_NOT_READY` (`prepaid`) | `DLV72A4100005` | `NDR72A400006` | Bewakoof | COD | `302018` | `hi` |
| `CUSTOMER_REFUSED` (`rto`) | `DLV72A4100006` | `NDR72A400007` | Lenskart Lite | COD | `411083` | `null` |
| `FUTURE_DELIVERY_REQUESTED` (`reattempt`) | `DLV72A4100007` | `NDR72A400008` | Lenskart Lite | COD | `641080` | `ta` |
| `ADDRESS_ISSUE` (`address_update`) | `DLV72A4100013` | `NDR72A400014` | Sugar Cosmetics | COD | `500090` | `en` |

## Adapter Compatibility Assessment
- `TmsClient.listNdrs()` / `getNdrByAwb()` / `getShipment()` / `checkPincodeServiceability()` match the live sandbox response contracts.
- `checkAndPersistServiceability()` strictly checks `typeof resp.serviceable === "boolean"`, which matches `{ pincode, valid, serviceable }` verbatim.
- `GET /v1/ndr?awb=` correctly returns exact match and empty `data: []` for unknown AWB (still needs multi-NDR check if desired before switching `handlers.ts` default).
- Transient `500` on `GET /v1/ndr?status=open&page=2&per_page=50` confirms `TmsClient` bounded retry/backoff is actively required on the live sandbox.
