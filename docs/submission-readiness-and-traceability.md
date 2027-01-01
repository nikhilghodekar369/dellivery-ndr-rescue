# Submission Readiness, Traceability Matrix & Wave Plan

**Baseline commit:** `492f3dc8fa87f2b3a94740d70c0d9f6ed0c359d8`
**Latest local verification:** see Section 5 (tests, `tsc`, ESLint, `next build --webpack`, PG16 suites).

---

## 1. Independent Readiness Dimensions (No Single Overall %)

| Dimension | Current Posture | Key Evidence / Remaining Gap |
| --- | --- | --- |
| **Functional completion** | Strong core | M1, M2 poller/client, M3 deterministic multilingual flow, M5 console, G2 multi-brand, B2 Hindi/Tamil, B3 pincode all built. Voice fallback (B1) not implemented. |
| **Evaluation accuracy** | **281 / 300 (93.67%)** raw multi-turn · **11 / 11 (100%)** invalid-PIN rejection | Zero evaluator shortcuts post-Wave B (`55/55` `address_update` incl. `11/11` multi-turn retries; `19/19` remaining non-matches are intentional safety gates; `0` silent misses; same-city fixture caveat noted). `costPerVerifiedRescueInr: null` offline. Live paid LLM eval (`Stage 5D`) still blocked. |
| **Security readiness** | Code strong / prod config open | Auth, CSRF, AEAD, logger allowlist, shared pool (`M6-B-03` closed), gitignored secrets verified. Standalone masking regexes remain in `extractor.ts` for bare Node ESM compatibility (consolidation deferred). Open on Railway: `APP_PUBLIC_ORIGIN`, `pg_stat_ssl`, Pro backups/restore drill. |
| **Infrastructure readiness** | Single-instance ready · **CI green** | GitHub Actions **passed** on both `pull_request` (`53090424179`) and `push` (`53090420140`) at `9389729`. Railway serving `492f3dc` (auto-deploy enabled on `main`). Multi-replica needs shared TMS rate limiter & login throttle. |
| **Integration readiness** | Sandbox partial | All 5 TMS writes tested earlier against sandbox; **causal read-back verification (`M4`) remains blocked** because sandbox `GET /v1/shipments/{awb}` lacks `operation_id` / `idempotency_key` / `source_version`. Offline causal profile (`1b0298d`) ready. Live WhatsApp/SMS webhook inactive. |
| **Demonstration readiness** | Ready (offline + console) | Live M5 console walkthrough completed; 5-minute demo script in [demo-script.md](./demo-script.md); dual-mode G1 handler-path JSON + report ready. |

---

## 2. Requirement-by-Requirement Traceability Matrix

Status labels used strictly:
- `Implemented and verified`
- `Implemented but not fully verified`
- `Partially implemented`
- `Blocked by external dependency`
- `Not implemented`

| ID | Requirement | Status | Evidence |
| --- | --- | --- | --- |
| **M1** | Discovery note (problem, RTO cost, users, metrics, risks) | **Implemented and verified** | [discovery.md](./discovery.md) |
| **M2.1** | TMS auth, 28 req/min cap, `429`/`5xx` retries, `Idempotency-Key` | **Implemented and verified** *(single-instance)* | `src/lib/tms/client.ts`, `client.test.ts` (multi-replica needs shared limiter) |
| **M2.2** | Durable NDR poller, pagination recovery, monotonic `lease_token` fencing | **Implemented and verified** | `ndr-poller.ts`, `migrations/004–005`, PG16 `10/10 PASS` |
| **M3.1** | Multilingual deterministic agent (`en`, `hi`, `hinglish`, `ta`), STOP, `no_promise`, `redirect`, `close_politely`, multi-turn address carry-over | **Implemented and verified** | `extractor.ts`, `address-draft.ts`, `orchestrator.ts`, `m32-regressions.test.ts`, `handler-path-wave1.test.ts`, `address-draft-multiturn.test.ts` |
| **M3.2** | Live third-party LLM multilingual extraction | **Blocked by external dependency** | `OpenAiCompatibleProvider` + `run-stage5d-llm-matrix.mjs` dry-run; live Gemini hit `503` spike; paid calls not authorized |
| **M4.1** | Action preparation, confirmation persistence, refusal/serviceability gates, execution worker | **Implemented and verified** | `action-preparation.ts`, `tms-execution-worker.ts`, G1 handler-path `194/194` confirm-safe & `209` mock dispatches |
| **M4.2** | Causal write-back verification (`verified_applied`) | **Blocked by external dependency** | Offline causal correlation profile merged (`1b0298d`); sandbox lacks correlation/version fields so live writes remain `state_matches_unattributed` |
| **M5** | Operations Console (auth, KPIs, queue, masked detail, human takeover) | **Implemented and verified** | `auth.ts`, `read-repository.ts`, `src/app/page.tsx`, live walkthrough approved at `313cbd1` |
| **M6** | Security, PII masking, AEAD, logging, TLS, backups | **Partially implemented** | Code controls verified (`M6-A`, `M6-B-03`, `M6-C-04`); Railway `APP_PUBLIC_ORIGIN`, `pg_stat_ssl`, backups & key-rotation drill remain open |
| **G1** | Representative 300-row evaluation harness & report | **Implemented but not fully verified** | Official fixture handler-path eval **`281/300` (`93.67%`)** offline (`55/55` `address_update`, `11/11` invalid-PIN rejection, `194/194` confirm-safe; same-city fixture caveat); live LLM eval still open |
| **G2** | Per-brand configuration & TX2 locked policy enforcement | **Implemented and verified** | `brand-config.ts`, `migrations/003`, PG16 concurrency `4/4 PASS`, approved at `a43b683` |
| **B1** | Outbound voice fallback | **Not implemented** | See feasibility summary in Section 3 |
| **B2** | Hindi & Tamil native-script support | **Implemented and verified** | Live Railway replies + G1 fixture (`hi: 65/69 = 94.20%`, `ta: 46/49 = 93.88%`) + `address-draft-multiturn.test.ts` |
| **B3** | Pincode serviceability validation & negative gate | **Implemented and verified** | Live `110001` rejection & `500034` acceptance + G1 (`11/11` invalid-PIN rejection) + `handler-path-wave1.test.ts` |

---

## 3. Bonus B1 — Voice Fallback Feasibility Analysis

- **Feasibility:** Safe to implement later behind the **exact same** `ConversationOrchestrator` + `prepareAuthorizedOperation()` + `tms-execution-worker` authorization boundary (no direct telephony-to-TMS writes).
- **Minimum architecture needed:** (1) Outbound consent check + STOP suppression check before dialing; (2) telephony webhook adapter (e.g., Exotel / Twilio) writing signed events into `inbox_events`; (3) STT transcript masked via `maskForLlmPrompt()` before extraction; (4) TTS playback of localized confirmation prompt (`en`/`hi`/`ta`); (5) keypad DTMF or spoken confirmation recorded against `pending_confirmations`.
- **Current status:** `Not implemented` — deferred because no telephony provider credentials or regulatory DLT/TRAI sender approval are configured.

---

## 4. Recommended Git Commit Plan (Do NOT Commit/Push Without Approval)

Keep unrelated local files untouched (`HANDOFF.md`, `dellivery-wave1-audit-and-submission-review.zip`, `stage-3c-3b-design.zip`, gitignored secret files).

1. **Commit 1 (Wave 1 eval + tests):** `scripts/run-eval-handler-path.mjs`, `src/lib/eval/handler-path-wave1.test.ts`, `docs/evaluation/g1-handler-path-report.json`, `docs/evaluation/g1-handler-path-wave1-report.md`
2. **Commit 2 (Wave 2–3 docs):** `docs/security/wave2-security-and-ops-readiness.md`, `docs/submission-readiness-and-traceability.md`, `README.md`
3. *(Optional follow-up PR, separate approval):* Fix the 3 Wave 1 defects (`detectTurnLanguage` shared helper, unkeyed 5-digit pincode extraction, multi-turn partial address carry-over) + consolidate `extractor.ts` masking onto `pii.ts`.

---

## 5. Estimated Time to Full Closure (Remaining External & Polish Work)

- **Code fixes (3 Wave 1 defects + `pii.ts` consolidation):** ~2–3 hours + review.
- **Railway production hardening (`APP_PUBLIC_ORIGIN`, `pg_stat_ssl`, Pro backups + restore drill):** ~1–2 hours with operator access.
- **Live LLM `Stage 5D` + official fixture LLM eval:** ~1–2 hours once provider key/spend cap is approved.
- **M4 causal verification closure:** depends on Dellivery TMS engineering exposing `operation_id` / `idempotency_key` / `source_version` on `GET /v1/shipments/{awb}`.
- **B1 voice fallback prototype:** ~1–2 days once telephony credentials are provisioned.
