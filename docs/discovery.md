# Discovery Document: Dellivery NDR Rescue Pilot

**Prepared for:** Ritu Malhotra (Head of Last-Mile Operations), Dellivery
**Scope:** 5-day Forward Deployed Engineer placement · India AI Open Round 2

---

## 1. Problem and Users

Dellivery ships for approximately **2,000 D2C brands** (distinct from the **2,000 NDR events** seeded in the TMS sandbox). About **18% of COD orders fail on the first delivery attempt** (NDR — Non-Delivery Report). Currently, a **40-person NDR desk in Gurugram** manually calls customers from a spreadsheet, achieving an approximate **35% reach rate**—often after the courier has already marked the shipment for return. Each Return-to-Origin (RTO) costs the brand **₹150–₹200** in two-way freight, and brands are leaving over RTO rates.

**Observed failure reasons:**
- Customer unreachable
- Address issue (often missing house number, landmark, or wrong/unserviceable pincode)
- Customer refused
- "Not ordered" (sometimes genuine, sometimes ordered by a family member)
- COD not ready

| User | Role & Primary Need |
|---|---|
| **End customer** | Receiving the COD shipment; needs fast, low-friction chat in their language (English, Hinglish, Hindi script, or Tamil) to reschedule, fix address, or switch to prepaid. |
| **Dellivery operations agent** | NDR desk staff who need to view active/escalated conversations, take over seamlessly, and reduce manual spreadsheet calling. |
| **Dellivery operations manager** | Needs live visibility into contact rate, rescues, RTO trends, time to resolve, and ₹ cost per rescued shipment. |
| **D2C brand operations team** | Needs lower RTO rates, accurate courier re-attempts, and strict enforcement of brand guardrails (no unauthorized refunds, discounts, or free-delivery promises). |

---

## 2. Current Process and Proposed Workflow

**Current manual process:** Courier logs failed attempt → shipment enters spreadsheet → Gurugram NDR desk calls manually → ~35% reach rate (frequently too late) → manual updates risk missed or double-booked re-attempts.

**Proposed workflow:**
```text
NDR event (webhook + paginated polling fallback at 50 events/page)
  → customer contact (within 30 min, WhatsApp-style chat)
  → identify failure reason & language
  → resolve issue (new slot / corrected address + pincode validation / prepaid switch)
  → customer confirmation (1 reminder if no reply, polite close on refusal/abuse)
  → idempotent TMS write-back (with full event timeline)
  → operations console visibility & human takeover
```

Ingestion is planned to combine **webhook reception** with **paginated polling fallback (50 events/page)** because the legacy TMS webhook drops events.

---

## 3. Scope (Requirements & Planned Capabilities)

*All items below represent pilot requirements or planned capabilities, not completed implementations.*

### Mandatory (Pilot)
- **M1 — Discovery document:** This evidence-based scoping, metric, and risk note (`docs/discovery.md`).
- **M2 — TMS integration:** Client with documented API limit of **30 requests/minute/key**; application is planned to target **~28 requests/minute** to leave headroom. Includes `Retry-After` handling for HTTP `429`, bounded retries with exponential backoff and jitter for transient failures (including HTTP `500`s and network errors), pagination (**50 events/page**), and `Idempotency-Key` headers on all writes to prevent double-booked re-attempts.
- **M3 — Multilingual conversational agent:** Failure-reason-aware flows supporting English, Hinglish (Roman), Hindi (Devanagari), and Tamil. Collects structured outcomes:
  - **Reschedule:** today to +3 days, excluding Sundays; slots: morning, afternoon, evening.
  - **Address correction:** house number, landmark, and pincode. **Mandatory pincode serviceability validation** via the TMS pincode endpoint before address write-back.
  - **Prepaid switch (COD not ready):** distinguishes (a) customer agreement to switch to prepaid, (b) successful TMS payment-mode write-back (per the kickoff transcript, the TMS sends the payment link), and (c) actual payment completion—never claiming payment is complete without independent verification.
  - Confirms outcome back to the customer, sends **one reminder** on silence, and closes politely on refusal or abuse.
- **M4 — TMS write-back and timeline:** Idempotent TMS updates (re-attempt scheduled, address updated, payment-mode switch, RTO confirmed, or opt-out) with a per-shipment event timeline.
- **M5 — Operations console:** Live shipment list with filters, full conversation view, human takeover toggle, and operational metrics.
- **M6 — Safety & compliance:** PII masking (phone numbers, addresses) in third-party AI prompts and logs, hard `STOP` opt-out calling the TMS opt-out endpoint, and strict guardrails against unauthorized refunds, discounts, or free-delivery promises.

### Good-to-Have
- **G1 — Eval harness:** Automated evaluation against the 300 `sample_conversations.jsonl` gold outcomes plus ₹ cost per rescued shipment tracking.
- **G2 — Per-brand configuration:** Configurable brand tone, allowed actions, and supported languages.

### Planned Enhancements (Bonus — Not Required for Core Pilot)
- Outbound voice call fallback for customers who do not reply to chat.
- Expanded native-script quality tuning for Hindi and Tamil replies.
- Additional pincode-validation robustness (edge-case handling and clear serviceability explanations in customer and operations interfaces).

---

## 4. Success Metrics

The **18% first-attempt COD failure rate** (share of COD shipments that fail attempt 1 and generate an NDR) is distinct from the **RTO rate** (share of dispatched COD shipments that are ultimately returned to origin).

| Metric | Formula & Denominator | Classification (Source) |
|---|---|---|
| **First-attempt COD failure rate** | `COD shipments with a failed first delivery attempt / Total COD shipments with a first delivery attempt` | Baseline: **~18%** (client brief) |
| **RTO rate** | `RTO shipments / Total dispatched COD shipments` | Baseline: **31%** on pilot brands · 4-week target: **< 24%** (client brief) |
| **Re-attempt success rate** | `Delivered on re-attempt / Total re-attempts scheduled` | Target: **> 70%** (client brief; baseline unconfirmed) |
| **Contact rate** | `Customers reached or replying / Total NDR events` | Manual baseline: **~35%** (client brief) · Pilot: measure |
| **Resolution rate** | `NDRs with confirmed outcome / Contacted NDRs` | Measure in pilot (no source target) |
| **Rescue rate** | `Shipments delivered after NDR / Total NDR events` | Measure in pilot (no source target) |
| **Median & p90 time to resolve** | `Timestamp(outcome confirmed) − Timestamp(NDR created)` | Target: **median < 2 hours** (client brief) · p90: measure |
| **Cost per verified rescued shipment** | `(LLM + messaging + infra cost) / Verified rescued shipments` | Finance-review guideline: **< ₹10** (kickoff transcript) |
| **TMS write-back success rate** | `Verified TMS writes / Attempted TMS writes` | Measure in pilot (no source target; zero duplicate re-attempts required) |

---

## 5. Non-Scope

- No unauthorized refunds, discounts, or free-delivery promises (preventing brand chargebacks).
- No fabricated payment confirmations (TMS link sent does not equal payment completed).
- No unsupported delivery guarantees outside allowed windows (today to +3 days, excluding Sundays).
- No automatic irreversible actions (e.g., RTO confirmation) on ambiguous customer intent.
- No collection of unnecessary personal information beyond house number, landmark, and pincode.

---

## 6. Risks and Mitigations

| Risk | Mitigation |
|---|---|
| **Dropped webhooks** | Combine webhook intake with paginated polling fallback (50 events/page). |
| **TMS downtime & rate limits** | Target ~28 req/min against 30 req/min/key limit; honor `Retry-After` on HTTP `429`; bounded retries with backoff + jitter on transient failures. |
| **Duplicate events & write-backs** | Deduplicate by NDR/event ID; send deterministic `Idempotency-Key` on every write call. |
| **Ambiguous customer messages** | Ask one clarifying question; escalate to human ops desk if still unclear. |
| **Incorrect language detection** | Mirror customer's latest message language/script; fall back cleanly to simple English/Hinglish. |
| **PII leakage** | Mask phone numbers and street addresses before LLM calls and in application logs. |
| **Incorrect reschedule dates** | Validate dates deterministically (today to +3 days, no Sundays, morning/afternoon/evening only). |
| **Customer opt-out** | Detect `STOP` immediately, call TMS opt-out endpoint, and block all further automated sends. |
| **Human escalation** | Send at most one reminder on silence, close politely on abuse, and surface in ops console for takeover. |
