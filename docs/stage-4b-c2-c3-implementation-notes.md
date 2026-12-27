# Stage 4B-C2/C3 PostgreSQL implementation notes

## Scope

This change fills the 38 PostgreSQL `StoreTx` methods that were previously wired to `notImplemented(...)` in `src/lib/agent/store.postgres.ts`.

### C2 — TMS operation attempts and reconciliation

- Operation-attempt creation, dispatch-intent persistence, completion, retrieval and event history.
- STOP / human-takeover withdrawal of existing operations, including attempt evidence and sticky suppression.
- Confirmed no-mutation HTTP 429 deferral.
- Guarded blocked-operation recovery and unknown-operation retry.
- Immutable external-result persistence, duplicate detection, conflict recording and conflict resolution.
- Reconciliation-job enqueue/deduplication, lease claim, read-back-start accounting, observation persistence and fenced result application.

### C3 — reminders and outbound messaging

- Reminder reservation, cancellation, lease claim, completion and outbox linking.
- Timeline-event validation and persistence.
- Outbound-message lease claim and provider-attempt authorization.
- Outbound provider-result persistence, crash-recovery uncertainty and accepted-attempt correlation with unmatched delivery receipts.
- Inbound-reply and control-withdrawal cancellation/suppression paths.

## Schema migration

`migrations/002_stage4bc2c3_persistence.sql` is additive relative to migration 001. It adds operation attempt numbering, structured attempt-event evidence, external-result conflict fields, reconciliation read-attempt accounting/deadlines/completion timestamps, read-back observation timestamps and operation verification timestamps. It also adds deduplication/claim indexes and adjusts shipment-level opt-out uniqueness to active/satisfied statuses.

The migration runner in `src/lib/db/migrate.ts` discovers and applies numbered SQL files in lexical order, so migration 002 is picked up after 001 without changing the runner.

## Concurrency and safety notes

- SQL mutations remain inside the caller's transaction; this adapter does not perform HTTP, provider or LLM calls.
- Lease validity checks use PostgreSQL `clock_timestamp()` rather than the application host clock.
- Claim paths use `FOR UPDATE SKIP LOCKED` where multiple workers compete.
- TMS operation attempt dispatch intent is persisted before the external request can be made by the worker.
- Stale outbound worker results preserve immutable attempt evidence but do not update message/outbox projections when the lease fence no longer matches.
- STOP and human-takeover withdrawal distinguish pre-dispatch cancellation from already-dispatched uncertainty and retain sticky suppression.
- Reconciliation result application checks the lease fence and optional operation compare-and-set values.

## Verification status

**Not yet verified against a live PostgreSQL server.** The current working environment has Node 22.16, no installed project dependencies, and no PostgreSQL client/server or Docker executable. An `npm ci` attempt timed out, and the new mocked test file cannot load until dependencies (including `zod`) are installed.

A TypeScript compiler invocation parsed the edited adapter without syntax diagnostics or adapter-level assignment errors, but it cannot complete a valid project typecheck while `pg`, Node type declarations and other project dependencies are absent. This is not a passing typecheck.

The added mocked tests in `src/lib/agent/store.postgres.c2c3.test.ts` cover selected C2/C3 mapping and lease-claim primitives. They are not a substitute for the full suite or PostgreSQL integration tests.

## Required local verification (Node 24)

From the project root on the user's Mac:

```bash
npm ci
node --experimental-strip-types --test
npx tsc --noEmit
npm run lint
npm run build
```

Then configure a disposable PostgreSQL database, apply migrations 001 and 002 through the existing migration runner, and run integration tests for tenant isolation, concurrent claims, stale lease fencing, STOP/HUMAN_TAKEOVER races, 429 deferral, external-result conflicts, reconciliation deduplication, reminder cancellation and outbound receipt correlation.

Do not push this change until those checks pass and the review is approved.
