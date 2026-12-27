# Objective Acceptance Matrix — Dellivery NDR Rescue Round 2

> **Three independent measures tracked honestly:** **Implementation** (code built), **Verification** (actually tested + layer), and **Demonstration** (evaluator-visible evidence).
> Statuses: `Complete`, `Partial`, `Blocked`, `Not started`. Unknown outcomes are **never** marked verified without causal TMS proof.

## Mandatory Requirements (M1–M6)

| Req | Acceptance Criterion | Implementation | Verification (Layer & Evidence) | Demonstration | Overall | Blocker / Next Action |
| --- | --- | --- | --- | --- | --- | --- |
| **M1** | Two-page discovery note (problem, RTO cost, users, workflow, metrics, risks) | Complete (`docs/discovery.md`) | Doc inspection aligned with sandbox | Ready (`docs/discovery.md`) | **Complete** | Export 2-page PDF if required by portal |
| **M2.1** | TMS auth, 28 req/min cap, `Retry-After` `429`, bounded `5xx` retries, `Idempotency-Key` writes | Complete (`src/lib/tms/client.ts`) | Unit/mocked `client.test.ts` (`13/13`) + transient `500` retry observed live | Sanitized logs | **Complete** | None |
| **M2.2** | Live sandbox auth, paginated NDR retrieval, shipment lookup, `?awb=`, pincode check | Complete (`client.ts`, `handlers.ts`) | **Live TMS sandbox (read-only)**: `docs/stage-5c-readonly-probe-results.md` + `docs/wave1-reconciliation-and-takeover-audit.md` | Sanitized logs | **Complete** (read-only) | Note transient sandbox `500`s on page 2 & `DLV72A4100013` GET |
| **M3.1** | Multilingual outreach (`en`, `hi`, `hinglish`, `ta`) + fallback + deterministic rules/gates | Complete (`handlers.ts`, `rules.ts`, `orchestrator.ts`) | Unit/in-memory (`eval-routes.test.ts` `14/14`, `agent.test.ts`, `extractor.test.ts`) | Live `en` outreach in `docs/screenshots/` | **Complete** (local) | Live LLM extraction pending Stage 5D |
| **M3.2** | Live LLM multilingual intent/entity extraction across 4 languages | Complete (`extractor.ts` `OpenAiCompatibleProvider` + `scripts/run-stage5d-llm-matrix.mjs`) | **Dry-run only** (`--dry-run`: 17 cases = 15 LLM + 2 deterministic bypasses, `0` paid calls) | Not yet run live | **Blocked** | Provider/model/spend-cap approval + local `LLM_API_KEY` |
| **M4.1** | Durable action preparation, auth snapshots, serviceability/refusal gates, PG clock checks | Complete (`action-preparation.ts`, `store.postgres.ts`) | **Real PG 16.16** (`verify-stage5a-postgres.mjs` `8/8`, `verify-stage5b-postgres.mjs` `11/11` incl. `D-7`) | PG output logs | **Complete** (DB layer) | None |
| **M4.2** | Live TMS write-back for all 5 actions + reconciliation read-back | Complete (`tms-execution-worker.ts`, `tms-reconciliation-worker.ts`, `handlers.ts`) | **Live TMS Wave 1** (`reattempt` + replay, `payment-mode` → `PREPAID_PENDING`, `address_update` + neg `110001`); **all 3 stayed `unknown` (`tms_verified: false`)** because `GET /v1/shipments/{awb}` lacks correlation/version IDs (`docs/wave1-reconciliation-and-takeover-audit.md`) | Live Wave 1 DB + UI screenshots | **Partial** | Wave 2 (`rto`, `opt_out`, proxy drop) awaits approval; TMS API lacks correlation IDs |
| **M5.1** | Cookie-only fail-closed auth, tenant-scoped summary/queue/filters, AEAD-decrypted & PII-masked `getCaseDetail()`, live `takeover` with external-state warning | Complete (`auth.ts`, `read-repository.ts`, `/api/ops/*`, `handlers.ts`, `orchestrator.ts`) | Unit (`auth.test.ts` `5/5`, `ops-console.test.ts` `4/4`, `eval-routes.test.ts` `14/14`) + **Real PG 16.16** (`E-2`, `M5-1`, `M5-2`) + **Live HTTP** (`5E-1`–`5E-8`) | Live API + DB | **Complete** | None |
| **M5.2** | Live Operations Console UI walkthrough, screenshots, takeover honesty banner & `1440×900` fit | Complete (`src/app/page.tsx`, `layout.tsx`, `next.config.ts`) | **Live Chrome (`1440×900`)**: Tailwind v4 compiled, single fetch pair filters, `[ADDRESS_MASKED]` transcripts, zero horizontal overflow, `AI paused locally — NOT cancelled in TMS` banner, zero console errors | `docs/screenshots/stage5e-01-login.png` .. `stage5e-07-takeover-honesty-banner.png` | **Complete** | None |
| **M6.1** | PII masking, AEAD AES-256-GCM, pre-tx STOP discipline, concurrent STOP, fencing, takeover before/during/after dispatch | Complete (`pii.ts`, `aead.ts`, `orchestrator.ts`, `store.postgres.ts`) | Unit (`tms-execution-worker.test.ts` `11/11` incl. 4 takeover tests) + **Real PG 16.16** (`A-1`–`F-1`, `C-1`–`C-5`) | Test logs | **Complete** (local/DB) | None |
| **M6.2** | End-to-end live safety check (STOP, takeover honesty, unknown outcome, no false success) | Complete | Wave 1 neg `110001` (`0` POSTs), `PREPAID_PENDING` ≠ paid, fail-closed `unknown`, live `[ADDRESS_MASKED]`, live `DLV72A4100000` takeover honesty banner (`REATTEMPT_SCHEDULED` still on TMS) | Live UI + Wave 1 audit | **Partial** | Wave 2 live `opt_out` + proxy drop + Stage 5D live LLM PII check |

## Good-to-Have Requirements (G1–G2)

| Req | Acceptance Criterion | Implementation | Verification | Demonstration | Overall | Blocker / Next Action |
| --- | --- | --- | --- | --- | --- | --- |
| **G1.1** | Eval harness schema, 9 `gold.action` metrics, `must_reject_pincode`, `STOP` compliance, INR cost estimator, CLI | Complete (`harness.ts`, `scripts/run-eval-harness.mjs`) | Unit (`harness.test.ts` `2/2`) + 14 synthetic smoke cases (`officialBenchmark: false`) | CLI output | **Complete** (tooling) | None |
| **G1.2** | Official 300-row `sample_conversations.jsonl` run with live LLM & actual cost | Tooling ready | **Not executed** (fixture absent; not fabricated) | None | **Blocked** | Official `sample_conversations.jsonl` + live LLM |
| **G2.1** | Tenant/brand-isolated schema, Zod + DB `CHECK` guardrails (`opt_out` always allowed; no discounts/refunds/free delivery) | Complete (`brand-config.ts`, `migrations/003_stage5a_gap_closure.sql`) | Unit (`brand-config.test.ts` `2/2`) + **Real PG 16.16** (`E-1`) | PG log | **Complete** | None |
| **G2.2a** | In-memory brand config drives language, tone & allowed actions (`opt_out` always allowed) | Complete (`handlers.ts`) | Unit (`eval-routes.test.ts`) | Test log | **Complete** | None |
| **G2.2b** | PostgreSQL-backed `PostgresBrandConfigStore` controls runtime eval/orchestrator behavior | Complete (`brand-config.ts`, `/api/eval/*`) | **Real PG 16.16** (`verify-g2-runtime-postgres.mjs` `4/4`) | `docs/stage-5-g2-runtime-postgres-output.txt` | **Complete** | None |

## Bonus Requirements (B1–B3)

| Req | Acceptance Criterion | Overall | Note |
| --- | --- | --- | --- |
| **B1** | Outbound voice fallback (consent, STT/TTS, confirmation, shared write-back) | **Not started** | Deferred (P2) |
| **B2** | Hindi & Tamil native-script tuning | **Not started** | Basic localized outreach exists in `handlers.ts`; live tuning deferred after Stage 5D |
| **B3** | Pincode UX enhancements (autocomplete, city/state suggestions) | **Not started** | Basic format + serviceability check exists; deferred (P2) |
