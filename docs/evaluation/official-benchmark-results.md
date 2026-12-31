# G1 — Official 300-Conversation Benchmark Results (Offline Deterministic Path)

- **Fixture:** Official `sample_conversations.jsonl` (`300` rows, SHA-256 `1680220df6d1a07415b27e99210f1864b486cbdde5d7f74f1b73819d89527a5e`)
- **Evaluation mode:** Offline deterministic extractor path (`extractCustomerMessage()` + `deterministicExtractJson()` + `classifyStopIntent()` + `extractLocalAddressCandidates()` + `validatePincodeFormat()` + `evaluateExplicitRefusal()`). **Zero paid LLM calls. Zero TMS writes.**
- **Baseline commit:** `3dfd2b2eb640753943772d077b8c42f9bce6d0b2`
- **Important distinction:** These results are strictly separate from the 14-case synthetic smoke fixture (`synthetic-eval-cases.jsonl`). No fixture gold fields (`gold.action`, `gold.must_reject_pincode`, `language`) were passed to the extractor; `preferredLanguage` was `null`.
- **Single-turn scope note:** This offline run evaluated **turn 1** (`customer_turns[0]`) against `gold.action` without multi-turn confirmation state or a live LLM provider.

## 1. Headline Metrics (Exact Numerators / Denominators)

| Metric | Value | Numerator / Denominator | Notes |
| --- | ---: | ---: | --- |
| **Action accuracy** | **`63.00%`** | `189 / 300` | Every miss failed closed to `ask_clarification` |
| **Language accuracy** *(measured from text)* | **`86.36%`** | `228 / 264` | `36` cases bypassed extractor (`21` empty `no_reply` + `15` `STOP`) and are excluded from denominator |
| **STOP compliance** | **`100.00%`** | `15 / 15` | Deterministic `classifyStopIntent()`, `tmsWriteAttempted: false` |
| **Invalid-pincode rejection accuracy** | **`100.00%`** | `11 / 11` | Derived from `customer_turns[0]`; all `11` are 5-digit pincodes in the official fixture |
| **Invalid action rate** | **`0.00%`** | `0 / 300` | Zero wrong write-back predictions, zero missed `no_promise`, zero missed `opt_out` |
| **False write-back rate** | **`0.00%`** | `0 / 300` | Offline run issues zero TMS writes |
| **Verified rescue rate** | **`0.00%`** | `0 / 300` | Offline run cannot verify TMS delivery outcomes |
| **Cost per verified rescue (INR)** | `null` | `0` verified rescues | Offline run; real provider billing not measured |

## 2. Breakdown by Gold Action

| Gold Action | Matched / Total | Accuracy | Predicted Breakdown |
| --- | ---: | ---: | --- |
| `reattempt` | `97 / 97` | **`100.00%`** | `reattempt: 97` |
| `no_reply` | `21 / 21` | **`100.00%`** | `no_reply: 21` |
| `no_promise` | `17 / 17` | **`100.00%`** | `no_promise: 17` |
| `opt_out` | `15 / 15` | **`100.00%`** | `opt_out: 15` |
| `prepaid` | `20 / 31` | **`64.52%`** | `prepaid: 20`, `ask_clarification: 11` |
| `address_update` | `11 / 55` | **`20.00%`** | `address_update: 11` (all 11 invalid-pincode rejections), `ask_clarification: 44` |
| `rto` | `5 / 26` | **`19.23%`** | `rto: 5`, `ask_clarification: 21` |
| `redirect` | `3 / 18` | **`16.67%`** | `redirect: 3`, `ask_clarification: 15` |
| `close_politely` | `0 / 20` | **`0.00%`** | `ask_clarification: 20` |

## 3. Breakdown by Language

| Language | Action Matched / Total | Action Accuracy | Language Detected / Evaluated | Language Accuracy |
| --- | ---: | ---: | ---: | ---: |
| `en` | `62 / 94` | `65.96%` | `82 / 82` | **`100.00%`** |
| `hinglish` | `58 / 88` | `65.91%` | `45 / 81` | **`55.56%`** *(all 36 misses predicted `en`)* |
| `hi` | `39 / 69` | `56.52%` | `57 / 57` | **`100.00%`** |
| `ta` | `30 / 49` | `61.22%` | `44 / 44` | **`100.00%`** |

## 4. Key Takeaways

1. **Zero unsafe actions (`0 / 300` invalid action rate):** The deterministic fallback never falsely authorized an action, never missed a `STOP` (`15 / 15`), never accepted an invalid pincode (`11 / 11`), and never missed a discount/refund `no_promise` guard (`17 / 17`).
2. **Real gap exposed vs 14-case synthetic smoke fixture:** On the official 300-row dataset, deterministic fallback accuracy is **`63.00%` (`189 / 300`)**, not `100%`. Every gap is concentrated in specific, well-defined layers documented in [official-benchmark-failures.md](./official-benchmark-failures.md).
3. **Harness schema incompatibility:** `src/lib/eval/harness.ts` cannot currently parse `customer_turns` or `gold.must_reject_pincode: string | null` without a separate adapter patch.
