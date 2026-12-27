# Stage 3C-3B — Read-Only TMS Capability Audit

> **Audit mode:** Strictly read-only `GET` requests via existing sandbox credentials in `.env.local` (no secrets, auth headers, customer names, phones, addresses, or item values printed or stored).
> **Timestamp:** 2026-12-27 (live sandbox).
> **Endpoints audited:**
> - `GET /v1/ndr?status=open&page=1&per_page=2` → **HTTP 200**
> - `GET /v1/ndr?awb=<redacted>` → **HTTP 200**
> - `GET /v1/shipments/<redacted>` → **HTTP 200**

---

## 1. Observed Sanitized Response Shapes

### `GET /v1/ndr?status=open&page=1&per_page=2`
- Top-level keys: `data` (array), `page` (number), `per_page` (number), `total` (number), `next_page` (number | null)
- Item keys: `ndr_id` (string), `awb` (string), `brand` (string), `reason_code` (string), `courier_remark` (string), `attempt_no` (number), `attempted_at` (string), `payment_mode` (string), `cod_amount` (number), `customer` (`{ name, phone, preferred_language: null }`), `address` (`{ line1, city, pincode }`), `items` (`[{ sku, name, qty }]`)

### `GET /v1/ndr?awb=<redacted>`
- Same shape as list response plus `data[].status` (string), `next_page` (null).

### `GET /v1/shipments/<redacted>`
```json
{
  "address": { "city": "string", "line1": "string", "pincode": "string" },
  "awb": "string",
  "brand": "string",
  "cod_amount": "number",
  "next_attempt": "null",
  "opted_out": "boolean",
  "payment_mode": "string",
  "status": "string",
  "timeline": [{ "at": "string", "detail": "string", "event": "string" }]
}
```

> **Note:** An observed sample key is **not** a documented API guarantee. No `idempotency_key`, `operation_id`, `request_id`, `source_version`, `event_sequence`, or `address.landmark` field was observed.

---

## 2. Capability Register (Per Action)

Allowed statuses: `documented | observed_unconfirmed | unavailable | not_tested`.

| Action | Exact current-state field | Operation / event correlation | Before-state availability | Source freshness / version | Negative proof (`not_applied`) | Eventual consistency guarantee |
|---|---|---|---|---|---|---|
| `reattempt` | `observed_unconfirmed` (`next_attempt` was `null`; non-null shape unobserved; `timeline[]` lacks schema) | `unavailable` | `not_tested` | `unavailable` | `unavailable` | `unavailable` |
| `address_update` | `observed_unconfirmed` (`address.line1`, `city`, `pincode`; **`landmark` absent** in sample) | `unavailable` | `not_tested` | `unavailable` | `unavailable` | `unavailable` |
| `prepaid` | `observed_unconfirmed` (`payment_mode: string`) | `unavailable` | `not_tested` | `unavailable` | `unavailable` | `unavailable` |
| `rto` | `observed_unconfirmed` (`status: string`; exact RTO state semantics undocumented) | `unavailable` | `not_tested` | `unavailable` | `unavailable` | `unavailable` |
| `opt_out` | `observed_unconfirmed` (`opted_out: boolean`) | `unavailable` | `not_tested` | `unavailable` | `unavailable` | `unavailable` |

---

## 3. Fail-Closed Implementation Decision

- **Predicates that can truly produce `verified_applied`:** **None** (until operation correlation, freshness, and exact documented field semantics are confirmed).
- **Predicates that can prove `not_applied`:** **None**.
- **Implemented behavior:** Every action evaluator parses the GET response defensively, classifies current-state matches without correlation as `state_matches_unattributed` (never `verified_applied`), and fails closed to `unknown` / `needs_review`. No `tms_verified: true` is ever fabricated from unconfirmed fields.
