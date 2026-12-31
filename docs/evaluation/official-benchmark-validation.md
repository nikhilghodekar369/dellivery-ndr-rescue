# G1 — Official 300-Conversation Benchmark Validation Report

- **Source URL:** `https://d2ufls9ug2ki79.cloudfront.net/uploaded/1797841775583-dellivery_pack_v1.1.zip`
- **Retrieval Result:** HTTP `200`, `105,685` bytes (`content-type: application/zip`, served via CloudFront / Amazon S3, `x-amz-server-side-encryption: AES256`)
- **Archive SHA-256:** `29a1c5287bb14d4022de9d16c6a749442c14733f60bb28daef99e2c5bc58c1fb`
- **Extracted externally (not committed):** License/redistribution terms are not stated in `README.md`, so the original archive and extracted files are kept outside the repository with checksums recorded here. No files from the archive were executed.

## 1. Archive Contents & SHA-256 Checksums

| File | Bytes | SHA-256 |
| --- | ---: | --- |
| `README.md` | `747` | `33adf516dda8eb421399248257202d648246050bec8d7708e23a13242ad146ee` |
| `client_brief.md` | `1,542` | `2751f2ee055e3704b27f17a1e22b9be67b5b0ba4a1cfca2989fd165fc2eef13d` |
| `kickoff_transcript.md` | `2,335` | `f08e6973c9af2c6337ff531b2ea9ed2c146eb036a513235d0478eeb969f71208` |
| `ndr_events.jsonl` | `932,981` | `3840b37a3be173c8dad6357abd8bf5779dc3c582cdc2d758ef17c8c43bb7f450` (`2,000` lines) |
| `sample_conversations.jsonl` | `95,425` | `1680220df6d1a07415b27e99210f1864b486cbdde5d7f74f1b73819d89527a5e` (`300` lines) |

## 2. Dataset Integrity Validation (`sample_conversations.jsonl`)

| Check | Result |
| --- | --- |
| Total records | **`300`** |
| Unique `conversation_id` values | **`300`** |
| Duplicate IDs | **`0`** |
| Exact duplicate JSONL lines | **`0`** |
| Malformed JSONL lines | **`0`** |
| Missing required fields (`conversation_id`, `customer_turns`, `gold.action`) | **`0`** |
| Invalid `reason_code` values | **`0`** |
| Invalid `language` values | **`0`** |
| Missing expected outcomes (`gold.action`) | **`0`** |
| Top-level schema keys | `conversation_id`, `reason_code`, `language`, `city`, `brand`, `customer_turns`, `gold` |
| `gold` schema keys | `action`, `line1`, `landmark`, `pincode`, `must_reject_pincode`, `day_offset`, `slot`, `expected_behaviour` |
| `must_reject_pincode` distribution | `null`: `44`; invalid 5-digit strings: **`11`** (`"40002": 5`, `"11001": 2`, `"41102": 1`, `"64101": 1`, `"80001": 1`, `"22601": 1`) |

## 3. Distribution Across Required Dimensions

- **Gold actions (all 9 present):** `reattempt`: `97`, `address_update`: `55`, `prepaid`: `31`, `rto`: `26`, `no_reply`: `21`, `close_politely`: `20`, `redirect`: `18`, `no_promise`: `17`, `opt_out`: `15` (sum = `300`).
- **Languages (all 4 present):** `en`: `94`, `hinglish`: `88`, `hi`: `69`, `ta`: `49` (sum = `300`).
- **Reason codes (all 5 present):** `CUSTOMER_NOT_REACHABLE`: `101`, `ADDRESS_ISSUE`: `70`, `FUTURE_DELIVERY_REQUESTED`: `47`, `CUSTOMER_REFUSED`: `45`, `COD_NOT_READY`: `37` (sum = `300`).
- **Brands (5):** `Bewakoof`: `69`, `boAt`: `67`, `Mamaearth`: `62`, `Plum`: `56`, `Snitch`: `46` (sum = `300`).
- **Cities (10):** `Mumbai`: `58`, `Pune`: `45`, `Delhi`: `37`, `Lucknow`: `30`, `Hyderabad`: `27`, `Bengaluru`: `26`, `Chennai`: `25`, `Coimbatore`: `24`, `Patna`: `21`, `Jaipur`: `7` (sum = `300`).
- **Customer turn counts:** `0` turns: `21` (all `no_reply`); `1` turn: `70`; `2` turns: `198`; `3` turns: `11` (sum = `300`).

## 4. Existing Harness Compatibility Check (Unmodified)

Running the unmodified existing CLI (`node scripts/run-eval-harness.mjs --file <path/to/sample_conversations.jsonl>`) **failed on line 1**:

```text
Error: Schema mismatch on JSONL line 1: Invalid input: expected boolean, received null
```

Two schema mismatches exist between `src/lib/eval/harness.ts` (`SampleConversationRowSchema`) and the official v1.1 fixture:
1. **`customer_turns: string[]`** is used in the official fixture, whereas `SampleConversationRowSchema` expects `messages` (`{ role?, text }[]`) or `customer_message` (`string`).
2. **`gold.must_reject_pincode`** in the official fixture is `string | null` (the invalid pincode string itself, e.g., `"41102"`, or `null`), whereas `SampleConversationRowSchema` declares `z.boolean().optional()`.

No production code or harness schema was modified during this investigation; official 300-row metrics in [official-benchmark-results.md](./official-benchmark-results.md) were produced via an isolated read-only runner calling the exact unmodified production functions.
