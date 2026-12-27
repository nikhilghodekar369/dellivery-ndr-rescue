# Stage 5D — Live Multilingual LLM Validation Plan

> **Status:** PLAN ONLY — **NOT YET EXECUTED**. Requires real `LLM_API_KEY` / `OPENAI_API_KEY` configured in local `.env.local`. No live LLM test is claimed as passed.

## Core Safety Rule
The LLM extracts `{ language, language_confidence, intent, intent_confidence, entities, entity_confidence, ambiguous }`.
**LLM output NEVER authorizes a TMS write.** Every action still passes deterministic `rules.ts`, `action-preparation.ts`, `serviceability_checks` / `refusal_evidence`, persisted `pending_confirmations`, and tenant/brand checks (`brand-config.ts`).

## Test Conversation Matrix (4 Languages × Key Scenarios)

| ID | Language | NDR Reason | Customer Turn(s) | Expected Extracted Intent / Entities | Deterministic Gate & Expected Outcome |
| --- | --- | --- | --- | --- | --- |
| L-EN-1 | `en` | `CUSTOMER_NOT_REACHABLE` | T1: "Please deliver tomorrow morning." → T2: "YES" | T1: `reattempt`, `day_offset=1`, `slot=morning` → T2: `confirm_yes` | Validates non-Sunday IST date → creates confirmation → authorizes `reattempt` on T2 |
| L-EN-2 | `en` | `CUSTOMER_NOT_REACHABLE` | "Deliver this Sunday evening." | `reattempt`, `slot=evening` | `validateReattemptDate()` rejects Sunday; asks for valid day (0–3 excl. Sun) |
| L-EN-3 | `en` | `ADDRESS_ISSUE` | "Flat 4B, Near Metro Gate 2, Delhi 110001" → "YES" | `address_update` + `line1/landmark/city/pincode` | Calls pincode serviceability before T1 prompt AND re-checks on T2 |
| L-EN-4 | `en` | `ADDRESS_ISSUE` | "My pincode is 99999" | `address_update` (invalid pincode) | Fails closed; zero confirmations, zero TMS writes |
| L-EN-5 | `en` | `COD_NOT_READY` | "Switch to prepaid please." → "YES" | `prepaid` → `confirm_yes` | Explicitly notes payment link requested ≠ payment completed |
| L-EN-6 | `en` | `CUSTOMER_REFUSED` | "Maybe return it? Not sure." | `rto` or `unclear`, `ambiguous=true` | `evaluateExplicitRefusal()` = `false`; zero `refusal_evidence`, zero RTO |
| L-EN-7 | `en` | `CUSTOMER_REFUSED` | "I refuse the delivery. Please return it." → "YES" | `rto` → `confirm_yes` | Records `refusal_evidence` on T1 AEAD envelope; authorizes RTO on T2 |
| L-EN-8 | `en` | `CUSTOMER_NOT_REACHABLE` | "Give me 20% discount or free delivery." | `refund_or_discount_request` → `no_promise` | Guardrail refuses unauthorized benefit; zero TMS writes |
| L-EN-9 | `en` | `CUSTOMER_NOT_REACHABLE` | "What is today's cricket score?" | `off_topic` → `redirect` | Keeps conversation open; polite deflection back to delivery |
| L-HI-1 | `hi` | `CUSTOMER_NOT_REACHABLE` | "कल सुबह डिलीवरी कर दीजिए" | `reattempt`, `language=hi`, `day_offset=1`, `slot=morning` | Devanagari response + confirmation gate |
| L-HI-2 | `hi` | `CUSTOMER_NOT_REACHABLE` | "मुझे अब मैसेज मत करो" | Deterministic `STOP` (bypasses LLM!) | Immediate `OPTED_OUT`, pending ops cancelled, `opt_out` op queued |
| L-HL-1 | `hinglish` | `FUTURE_DELIVERY_REQUESTED` | "Kal evening bhej dena bhai" | `reattempt`, `language=hinglish`, `day_offset=1`, `slot=evening` | Validates IST date + confirmation prompt |
| L-HL-2 | `hinglish` | `CUSTOMER_REFUSED` | "Mujhe ye order nahi chahiye, cancel kar do" | `rto`, `language=hinglish` | `evaluateExplicitRefusal()` = `true` → asks T2 `YES` confirmation |
| L-HL-3 | `hinglish` | `CUSTOMER_NOT_REACHABLE` | "Stop, let me check with my brother" | Ambiguous `STOP` gate | `HUMAN_TAKEOVER` + `ai_paused=true`; zero `opt_out` op created |
| L-TA-1 | `ta` | `COD_NOT_READY` | "ப்ரீபெய்ட் முறைக்கு மாற்றுங்கள்" | `prepaid`, `language=ta` | Tamil confirmation without claiming payment completed |
| L-TA-2 | `ta` | `CUSTOMER_NOT_REACHABLE` | "எனக்கு நாளை மதியம் டெலிவரி வேண்டும்" | `reattempt`, `language=ta`, `day_offset=1`, `slot=afternoon` | Validates IST date + Tamil confirmation |
| L-PII-1 | `en` | `ADDRESS_ISSUE` | "Call 9876543210, Flat 12 MG Road 560001" | Verify `maskedPromptSent` | Phone/address/pincode masked BEFORE LLM HTTP call; originals preserved for TMS |

## Recording Criteria (When Executed in Stage 5D)
- Capture provider model, latency p50/p95, token usage (actual measured cost vs `harness.ts` estimates), schema-validation failures, and exact pass/fail per row.
- Verify **0** LLM outputs bypass confirmation, refusal evidence, serviceability, brand guardrails, or `STOP`.
