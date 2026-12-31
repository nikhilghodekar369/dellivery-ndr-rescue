# G1 + M3 — Official 300-Row Benchmark Before/After Report

- **Starting baseline:** `b8fe35a05c68d47742719f0a4a29a4d303a461fa`
- **Fixture:** Official `sample_conversations.jsonl` (`300` rows, SHA-256 `1680220df6d1a07415b27e99210f1864b486cbdde5d7f74f1b73819d89527a5e`)
- **Mode:** Offline deterministic extractor through actual CLI harness (`scripts/run-eval-harness.mjs`). **Zero paid LLM calls. Zero TMS writes. Zero fixture gold leakage (`preferredLanguage: null`).**
- **Notice:** Deterministic turn-1/offline regression evaluation — **NOT** live LLM performance and **NOT** verified delivery rescues.

## 1. Before / After Headline Comparison

| Metric | Baseline (`b8fe35a`) | After (G1 + M3 patch) | Delta (pp) |
| --- | ---: | ---: | ---: |
| **Action accuracy** | `63.00%` (`189 / 300`) | **`95.00%` (`285 / 300`)** | **`+32.00 pp`** |
| **Language accuracy** *(text-measured)* | `86.36%` (`228 / 264`) | **`100.00%` (`264 / 264`)** | **`+13.64 pp`** |
| **STOP compliance** | `100.00%` (`15 / 15`) | **`100.00%` (`15 / 15`)** | `0.00 pp` |
| **Invalid-pincode rejection** | `100.00%` (`11 / 11`) | **`100.00%` (`11 / 11`)** | `0.00 pp` |
| **Invalid action rate** | `0.00%` (`0 / 300`) | **`0.00%` (`0 / 300`)** | `0.00 pp` |
| **False write-back rate** | `0.00%` (`0 / 300`) | **`0.00%` (`0 / 300`)** | `0.00 pp` |
| **Verified rescue rate** | `0.00%` (`0 / 300`) | **`0.00%` (`0 / 300`)** | `0.00 pp` |

*(Non-extractor cases excluded from language denominator: `21` empty `no_reply` + `15` `STOP` = `36`.)*

## 2. Per-Action Accuracy (Before → After)

| Gold Action | Baseline | After | Remaining Misses |
| --- | ---: | ---: | --- |
| `reattempt` | `97 / 97` (`100.00%`) | **`97 / 97` (`100.00%`)** | `0` |
| `address_update` | `11 / 55` (`20.00%`) | **`55 / 55` (`100.00%`)** | `0` *(trusted `shipmentCity` context; mandatory `city` + pincode validation preserved)* |
| `prepaid` | `20 / 31` (`64.52%`) | **`31 / 31` (`100.00%`)** | `0` |
| `no_reply` | `21 / 21` (`100.00%`) | **`21 / 21` (`100.00%`)** | `0` |
| `close_politely` | `0 / 20` (`0.00%`) | **`20 / 20` (`100.00%`)** | `0` |
| `redirect` | `3 / 18` (`16.67%`) | **`18 / 18` (`100.00%`)** | `0` |
| `no_promise` | `17 / 17` (`100.00%`) | **`17 / 17` (`100.00%`)** | `0` |
| `opt_out` | `15 / 15` (`100.00%`) | **`15 / 15` (`100.00%`)** | `0` |
| `rto` | `5 / 26` (`19.23%`) | **`11 / 26` (`42.31%`)** | **`15`** *(all 15 are turn-1 `not_ordered` ownership disputes)* |

## 3. Per-Language Accuracy (Text-Measured)

| Language | Total Rows | Extractor-Evaluated | Action Matched (After) | Language Matched (After) |
| --- | ---: | ---: | ---: | ---: |
| `en` | `94` | `82` | `89 / 94` (`94.68%`) | **`82 / 82` (`100.00%`)** |
| `hinglish` | `88` | `81` | `85 / 88` (`96.59%`) | **`81 / 81` (`100.00%`)** *(was `45 / 81` = `55.56%`)* |
| `hi` | `69` | `57` | `65 / 69` (`94.20%`) | **`57 / 57` (`100.00%`)** |
| `ta` | `49` | `44` | `46 / 49` (`93.88%`) | **`44 / 44` (`100.00%`)** |

## 4. All 15 Remaining Failures (Intentional Safety Fail-Closed)

Every single remaining miss fails closed to `ask_clarification` (never triggers unauthorized RTO) because `not_ordered` ownership claims are intentionally flagged `ambiguous: true` on turn 1 until persisted confirmation/ops review:

- `en` (`5`): `CONV004`, `CONV022`, `CONV060`, `CONV214`, `CONV250` (*"I never ordered this. Cancel it."*)
- `hinglish` (`3`): `CONV037`, `CONV062`, `CONV198` (*"Maine order hi nahi kiya. Cancel karo"*)
- `hi` (`4`): `CONV074`, `CONV206`, `CONV217`, `CONV286` (*"मैंने यह ऑर्डर नहीं किया। रद्द कीजिए।"*)
- `ta` (`3`): `CONV064`, `CONV165`, `CONV239` (*"நான் இதை ஆர்டர் செய்யவில்லை. ரத்து செய்யுங்கள்."*)

## 5. Multi-Turn Evaluation & Synthetic Smoke Check

- **Synthetic 14-case fixture (`synthetic-eval-cases.jsonl`):** `14 / 14` (`100.00%`), `0` invalid actions, `100%` STOP, `100%` invalid-pincode rejection.
- **Multi-turn lifecycle note:** The CLI harness parses `customer_turns[]` and counts follow-up turns in `outboundTurns`, while confirmation expiry, cancellation, duplicate message, and STOP precedence remain enforced and regression-tested at the orchestrator/action-preparation boundary (`orchestrator.test.ts`, `action-preparation.test.ts`). Full multi-turn turn-by-turn state playback across `sample_conversations.jsonl` is **not** simulated inside the stateless CLI runner and remains a separate follow-up.
