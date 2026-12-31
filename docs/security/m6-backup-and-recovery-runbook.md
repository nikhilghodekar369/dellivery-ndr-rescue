# M6-C — Database Backup, Encryption & Recovery Runbook

**Status:** **Not verified** — no Railway backup configuration, retention policy, or restore-test artifact exists inside the repository. This document separates verified facts from unresolved provider/operator checks without inventing retention periods or recovery claims.

## 1. Current Verification Matrix

| Control | Current Status | Evidence / Unresolved Question |
| --- | --- | --- |
| **Who performs DB backups** | **Not verified** | Managed Railway PostgreSQL service is deployed, but automated backup schedule/enabling is not evidenced in repo. |
| **Backup encryption at rest** | **Not verified** | Must be confirmed directly in Railway PostgreSQL service settings and provider documentation. |
| **Backup encryption in transit** | **Not verified** | Application does not enforce TLS options in [pool.ts](file:///Users/nikhil/Projects/dellivery-ndr-rescue/src/lib/db/pool.ts); backup transfer encryption is provider-controlled. |
| **Retention policy** | **Not verified** | Not defined in repository or evidenced from Railway dashboard. |
| **Backup access controls** | **Not verified** | Access depends on Railway project/team IAM roles (MFA, least privilege not evidenced here). |
| **Restore procedure tested?** | **Not verified** | No completed restore-drill log exists for the Railway production database. |
| **RPO / RTO targets** | **Not verified** | Not formally established. |
| **Interaction with AEAD keys** | **Verified (design)** | Backups contain **AEAD ciphertexts** (`v1:<keyId>:...`). Restoring a backup into a fresh DB requires the exact keyring containing every `<keyId>` referenced by rows in that backup; backup alone without the keyring cannot decrypt customer messages or operation payloads. |

## 2. Recommended Restore Verification Drill (Requires Separate Approval)

1. Provision an isolated, disposable PostgreSQL 16 instance (never restore over production).
2. Restore the latest backup snapshot onto the isolated instance.
3. Verify schema version / applied migrations (`001`–`003`, or `001`–`005` once approved).
4. Record elapsed time (measured RTO) and row counts for core tables (`tenants`, `conversations`, `messages`, `operations`, `timeline_events`).
5. Confirm keyring compatibility by decrypting one non-sensitive canary record using the archived keyring version (do not print PII).
6. Destroy the disposable restored database after recording pass/fail evidence.

## 3. Operational Requirement Before Production Sign-Off

- Confirm Railway automated backups & retention settings directly in the dashboard.
- Store the AEAD keyring backup **separately** from database backups (e.g., encrypted password manager / KMS) so a backup dump alone does not expose plaintext PII, and a lost DB host does not lose keys.
- Run and record at least one restore drill on an isolated instance.
