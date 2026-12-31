# M6-C — AEAD Encryption Key Lifecycle Runbook

**Implementation inspected:** [aead.ts](file:///Users/nikhil/Projects/dellivery-ndr-rescue/src/lib/crypto/aead.ts), [env.ts](file:///Users/nikhil/Projects/dellivery-ndr-rescue/src/lib/runtime/env.ts), [composition.ts](file:///Users/nikhil/Projects/dellivery-ndr-rescue/src/lib/runtime/composition.ts).
**No keys were read, generated, rotated, or retired during this audit.**

## 1. Environment Variable Name Mapping (Verified in Source)

| Runtime Env Variable | Precedence | Passed to `loadAeadKeyringFromEnv()` as | Format |
| --- | --- | --- | --- |
| `APP_ACTIVE_KEY_ID` | **Primary** (checked first in `env.ts:45`) | `APP_ACTIVE_KEY_ID` | `[a-zA-Z0-9_-]{1,32}` |
| `AEAD_ACTIVE_KEY_ID` | **Fallback alias** (used if `APP_ACTIVE_KEY_ID` unset) | `APP_ACTIVE_KEY_ID` | `[a-zA-Z0-9_-]{1,32}` |
| `APP_ENCRYPTION_KEYS` | **Primary** (checked first in `env.ts:47`) | `APP_ENCRYPTION_KEYS` | JSON object `{ "<keyId>": "<base64-32-byte-key>" }` |
| `AEAD_KEYS_JSON` | **Fallback alias** (used if `APP_ENCRYPTION_KEYS` unset) | `APP_ENCRYPTION_KEYS` | JSON object `{ "<keyId>": "<base64-32-byte-key>" }` |

**Verdict:** These are **intentional fallback aliases**, not an accidental mismatch (`APP_*` takes precedence over `AEAD_*`). Operators MUST check **which** pair is set in Railway before rotating keys — updating `AEAD_*` while `APP_*` is still set will have **no effect**.

## 2. Envelope Format & Multi-Key Design

- **Algorithm:** `aes-256-gcm` (`32`-byte key, `12`-byte CSPRNG nonce via `crypto.randomBytes`, `16`-byte authentication tag).
- **Envelope string:** `v1:<keyId>:<base64-nonce-12B>:<base64-tag-16B>:<base64-ciphertext>`.
- **AAD binding:** `JSON.stringify([tenantId, table, column, recordId])` — prevents ciphertext transplant across tenants, tables, columns, or rows.
- **Encryption:** Always uses `keyring.activeKeyId`.
- **Decryption:** Reads `<keyId>` from the envelope header and looks it up in `keyring.keys`. Fails closed if missing or wrong length.

## 3. Rotation Procedure (Do Not Execute Without Approval)

1. Generate a new 32-byte base64 key offline (`openssl rand -base64 32`) — never paste into chat or Git.
2. Add the new entry (`k2`) to the active JSON keyring **while keeping all previous keys (`k1`, ...)** in place.
3. Deploy with the updated keyring and switch active key ID (`k1` → `k2`).
4. All **new** rows encrypt under `k2`; all **historical** rows encrypted under `k1` continue decrypting transparently because `k1` remains in the keyring.
5. Verify a smoke read of historical encrypted records and one new encrypted record.

## 4. Key Retirement Prerequisites

Do **not** remove an old `keyId` (e.g., `k1`) from the keyring until **all** of the following are verified:
1. A re-encryption job has migrated every row in `provider_account_bindings`, `inbox_events`, `messages`, `message_integrity_conflicts`, `operations`, and `read_back_observations` from `v1:k1:` to `v1:k2:`.
2. A SQL check confirms `0` rows match `LIKE 'v1:k1:%'` across all encrypted columns.
3. All retained database backups that still contain `v1:k1:` ciphertexts have either expired past retention **or** `k1` is archived in an independent offline secret manager/KMS for disaster recovery.

## 5. Recovery If Active Key Is Unavailable

- Without the exact 32-byte key matching an envelope's `<keyId>`, AES-256-GCM ciphertexts **cannot be decrypted** (there is no backdoor or recovery key).
- Immediate mitigation: restore the missing key entry from the operator's offline secret vault/KMS; rotate immediately to a new `keyId` afterward if compromise is suspected.
- **Status:** Rotation & recovery drill **not yet executed** (`Not verified`).
