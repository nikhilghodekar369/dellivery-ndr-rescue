# M6-D — TMS Inbound Webhook Contract & Boundary Audit

**Baseline commit:** `3dfd2b2eb640753943772d077b8c42f9bce6d0b2`
**Activation status:** **DISABLED** (`TMS_WEBHOOK_ENABLED` defaults to `false`; `rejectDisabledTmsWebhook()` returns HTTP `501` `TMS_WEBHOOK_NOT_ACTIVATED`).

## 1. Critical Architectural Distinction

The repository contains **two completely separate webhook concepts** that must not be confused:

| Component | Purpose | Status |
| --- | --- | --- |
| [webhook-ingress.ts](file:///Users/nikhil/Projects/dellivery-ndr-rescue/src/lib/agent/webhook-ingress.ts) | **Internal `web_chat` customer-channel ingress** (`x-provider-account-id`, `x-webhook-timestamp`, `x-webhook-signature`, HMAC-SHA256, 300s skew, 64 KB cap, AEAD secret decryption). | Implemented & unit-tested; **not** for Dellivery TMS or Meta/Twilio. |
| [ndr-webhook.ts](file:///Users/nikhil/Projects/dellivery-ndr-rescue/src/lib/tms/ndr-webhook.ts) | **Dellivery TMS inbound `ndr.created` webhook adapter.** | **Intentionally disabled (`501`)** pending provider contract evidence. |
| [ndr-poller.ts](file:///Users/nikhil/Projects/dellivery-ndr-rescue/src/lib/tms/ndr-poller.ts) + [ndr-ingestion.ts](file:///Users/nikhil/Projects/dellivery-ndr-rescue/src/lib/tms/ndr-ingestion.ts) | **Durable paginated NDR poller** (`GET /v1/ndr?status=open&page=N&per_page=50`) with monotonic `lease_token` fencing & DB-level expiry enforcement (`Gate 1` approved). | Implemented & PG16-verified locally; **migrations `004`/`005` not yet applied to Railway**. |
| [client.ts#L488](file:///Users/nikhil/Projects/dellivery-ndr-rescue/src/lib/tms/client.ts#L488) | `registerWebhook()` (`POST /v1/webhooks`). | Implemented & unit-tested; **not runtime-wired**. |

## 2. Official TMS Documentation Inspected (Read-Only)

Both `https://d2fx6o52qv8n2b.cloudfront.net/` and `https://em6eedf3kv.ap-south-1.awsapprunner.com/` returned HTTP `200` with the exact same 13-line plain-text spec. The **only** webhook line in that documentation is:

```text
POST /v1/webhooks {"url"}           receive ndr.created events
```

## 3. TMS Webhook Contract Checklist

| Contract Item | Provider Evidence | Status |
| --- | --- | --- |
| Event payload schema | Not documented | **Unknown (Blocker)** |
| Stable event ID / deduplication key | Not documented | **Unknown (Blocker)** |
| Signature algorithm (e.g., HMAC-SHA256) | Not documented | **Unknown (Blocker)** |
| Signature header name | Not documented | **Unknown (Blocker)** |
| Timestamp header / replay window | Not documented | **Unknown (Blocker)** |
| Signing secret provisioning / rotation | Not documented (`{"url"}` shows no secret field) | **Unknown (Blocker)** |
| Retry schedule & backoff | Not documented | **Unknown (Blocker)** |
| Duplicate delivery guarantees (at-least-once?) | Not documented | **Unknown (Blocker)** |
| Ordering guarantees | Not documented | **Unknown (Blocker)** |
| Expected success/failure HTTP status codes | Not documented | **Unknown (Blocker)** |
| Replay / redelivery API | Not documented | **Unknown (Blocker)** |
| Subscription list / delete / lifecycle API | Not documented | **Unknown (Blocker)** |

## 4. Activation Blockers & Safe Default

- **Do NOT activate** `TMS_WEBHOOK_ENABLED=true` and do **NOT** reuse `web_chat`'s HMAC headers/contract for TMS webhooks.
- **Safe active ingestion path:** Continue using the approved Gate 1 durable poller (`ndr-poller.ts` → `ingestNdrRecord()`), once migrations `004`/`005` are separately approved for Railway.
- **Unblock requirement:** Written provider specification answering all 12 checklist items above, followed by dedicated adapter + signature/replay tests before activation.
