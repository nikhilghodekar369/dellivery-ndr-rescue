# Architecture — Dellivery NDR Rescue Round 2

```mermaid
flowchart LR
    TMS[Dellivery TMS API] <-->|Idempotency-Key + 429 Retry-After| Client[TmsClient]
    Eval["/api/eval/*"] --> Orch[ConversationOrchestrator]
    Eval --> Brand["BrandConfigStore (G2)"]
    Webhook["Webhook Ingress (HMAC)"] --> Store[PostgresConversationStore]
    Orch --> Ext["Extractor + OpenAiCompatibleProvider"]
    Orch --> Store
    Store <--> PG[(PostgreSQL 16+)]
    OpsUI[M5 Ops Console] -->|HttpOnly SameSite=Strict Cookie| OpsAPI["/api/ops/*"]
    OpsAPI --> Repo[OperationsReadRepository]
    OpsAPI --> Store
    Repo --> PG
    G1["G1 Eval Harness CLI"] --> Rules["rules.ts + harness.ts"]
```

## Key Design Decisions & Safety Invariants
- **Strict persistence-first architecture:** PostgreSQL (`store.postgres.ts`) with **28 tables** in `public` (27 domain tables across `001_initial_schema.sql` + `002_stage4bc2c3_persistence.sql` + `003_stage5a_gap_closure.sql`, plus `schema_migrations`), composite `(tenant_id, id)` foreign keys, optimistic concurrency (`version`), and Rev 4 canonical lock ordering (`1. provider_account_binding -> 2. conversation -> 3. operation -> 4. authorization -> 5. outbox -> 6. message -> 7. reminder -> 8. confirmation -> 9. inbox`). Real PostgreSQL 16.16 validation fixed `createAuthorizationSnapshot()` dropping `confirmation_id`, `confirmation_generation`, `refusal_evidence_id`, and `serviceability_check_id` on `INSERT`.
- **Transaction discipline (STOP & retries):** All AEAD encryption and ID/idempotency-key generation (`prepareStopBundle()`) occur strictly **before** entering retryable `withTransaction()` callbacks so `40001`/`40P01` retries reuse identical values without repeating crypto work.
- **Shared DB pool lifecycle:** `composition.ts` reuses a process-shared pool from `getSharedDbPoolForConfig()` (keyed by SHA-256 fingerprint, honoring `PG_POOL_MAX` and `PG_STATEMENT_TIMEOUT_MS`); per-request `services.close()` is a safe no-op, and `closeRuntimePool()` handles graceful shutdown.
- **Two-phase worker protocol & exact targeting:** TX1 claims leases via `SKIP LOCKED` filtered by `targetOperationId` when called synchronously by eval routes; TX2 re-checks permissions/STOP/takeover and persists `dispatch_intent_at` **before** calling TMS; external I/O runs outside DB transactions; TX3 persists results with lease-token fencing.
- **Authorization & evidence gates:**
  - `address_update`: requires TMS `checkPincodeServiceability()` returning strict boolean `serviceable: true`, persisted in `serviceability_checks`, linked via `serviceability_check_id`. Fails closed on invalid format, `false`, missing boolean, or TMS error.
  - `rto`: requires `CUSTOMER_REFUSED` reason code, canonical JSON inbox envelope (`{ canonicalEventId, plaintext }`) decrypted & re-evaluated by `evaluateExplicitRefusal()` inside `recordRefusalEvidence()`, plus confirmed Turn 2 `YES`.
  - `opt_out` / `STOP`: atomically withdraws/cancels unsent non-`opt_out` ops, sets sticky withdrawal suppression on dispatched ops, creates/reuses one shipment-level `opt_out` op via `handleStopForOperations()`, executes & reconciles via targeted workers, and never claims verified without correlation.
- **Per-brand configuration (G2):** Tenant- and brand-isolated `BrandConfigSchema` (`supportedLanguages`, `defaultLanguage`, `tone`, `allowedActions`, `reminderEnabled`) with immutable guardrails (`allowDiscounts`/`allowRefunds`/`allowFreeDelivery` locked to `false`; `opt_out` always allowed).
- **Safe structured error observability:** `src/lib/runtime/logger.ts` emits allowlisted JSON error entries (`scope`, `code`, `status`, `errorName`, `pgCode`, `httpStatus`, sanitized IDs) with zero secrets, raw messages, stack traces, or PII.
- **No LLM action authorization:** The LLM extracts language, intent, and entities only. Deterministic rules and persisted confirmation/refusal/serviceability evidence authorize actions.
- **AEAD encryption:** AES-256-GCM bound to `{ tenantId, table, column, recordId }` AAD for `inbox_events.event_payload_encrypted`, `messages.raw_text_encrypted`, and `operations.request_payload_encrypted`.
- **Fail-closed Ops auth & M5 console:** Cookie-only signed HMAC-SHA256 sessions (`OPS_SESSION_SECRET`), `SameSite=Strict`, `HttpOnly`, same-`Origin` CSRF validation, `Cache-Control: no-store`. Console exposes 6 summary cards (including Failed Ops), search/state/opStatus/reason filters, verified vs unverified/unknown/failed badges, masked transcripts, operations history, and chronological event timeline.

## NDR Lookup Performance & Rate-Limit Strategy (M2)
- `TmsClient` enforces a **process-local** sliding-window cap of **28 req/min** (headroom under the 30 req/min/key limit). **Known limitation:** this limiter is **not** a global credential-level rate limiter across multiple Node.js instances or tenants sharing one TMS API key — multiple instances can collectively exceed 28 req/min, and poller-vs-customer-operation contention remains possible until a shared PostgreSQL/Redis token bucket is introduced.
- **Confirmed contract:** `GET /v1/ndr?status=open&page=N&per_page=50`. Scanning 2,000 open NDRs requires 40 pages — at 28 req/min, a cold uncached full scan takes **~86 seconds** (plus any 429/5xx backoff), exceeding typical synchronous request timeouts.
- **Implemented fast-path:** `handlers.ts` calls O(1) `GET /v1/ndr?awb={awb}` (`tms.getNdrByAwb`) first, falling back to `listAllNdrs({ status: "open" })` only when `getNdrByAwb` is absent on a test mock.
- **Automated NDR ingestion (Gate 1):**
  1. Durable background polling worker (`src/lib/tms/ndr-poller.ts`, `migrations/004_ndr_poll_runs.sql`) tracks poll runs with single-active-run lease per tenant, crash recovery, bounded `maxPages`, and `28 req/min` rate-limit headroom.
  2. Both polling and any future verified webhook adapter share one idempotent boundary (`src/lib/tms/ndr-ingestion.ts` → `orchestrator.ingestNdrEvent()`), emitting 6 explicit outcomes (`ingested`, `already_ingested`, `invalid_event`, `temporarily_failed`, `permanently_rejected`, `manual_investigation`).
  3. Inbound TMS webhook adapter (`src/lib/tms/ndr-webhook.ts`) stays **intentionally disabled** (`501`) until Dellivery confirms payload schema, signing header, and retry semantics.

## Trade-offs & Known Limitations
- Login throttling and the `TmsClient` sliding-window limiter are process-local (in-memory); multi-replica deployments require Redis/shared rate limiting.
- `sample_conversations.jsonl` (300 official pilot rows) is not present in this repository; G1 provides the full harness + CLI + explicitly labeled 14-row synthetic smoke fixture.
- Default `npm run build` (Turbopack) hits loopback `EPERM` inside the restricted macOS sandbox; `npx next build --webpack` succeeds cleanly.
