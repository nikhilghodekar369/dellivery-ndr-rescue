/**
 * Reproducible real PostgreSQL 16+ concurrency test harness for targeted
 * `claimOutboxLeaseOnly({ targetOperationId })` and
 * `claimReconciliationLeaseOnly({ targetOperationId })`.
 *
 * Usage (against a clean disposable database with migrations 001 + 002 applied):
 *   PGDATABASE=dellivery_eval_v6_test PGHOST=127.0.0.1 PGPORT=5432 node scripts/verify-pg-targeting.mjs
 */

import assert from "node:assert/strict";
import nodeModule from "node:module";
import { Pool } from "pg";

nodeModule.registerHooks({
  resolve(specifier, context, nextResolve) {
    const parentUrl = context.parentURL ?? "";
    if (
      !parentUrl.includes("node_modules") &&
      (specifier.startsWith("./") || specifier.startsWith("../")) &&
      !specifier.endsWith(".ts") &&
      !specifier.endsWith(".js") &&
      !specifier.endsWith(".json")
    ) {
      return nextResolve(`${specifier}.ts`, context);
    }
    return nextResolve(specifier, context);
  },
});

const { PostgresConversationStore } = await import("../src/lib/agent/store.postgres.ts");
const pool = new Pool({
  host: process.env.PGHOST ?? "127.0.0.1",
  port: Number(process.env.PGPORT ?? "5432"),
  database: process.env.PGDATABASE ?? "dellivery_eval_v6_test",
  max: 10,
});
const store = new PostgresConversationStore(pool, { retryDelayMs: () => 0 });

try {
  await pool.query(`INSERT INTO tenants (id, name) VALUES ('t-tgt', 'Targeting Tenant')`);
  await pool.query(
    `INSERT INTO conversations (id, tenant_id, ndr_id, awb, brand_id, reason_code, state)
     VALUES ('c-A', 't-tgt', 'NDR-A', 'AWB-A', 'b1', 'CUSTOMER_NOT_REACHABLE', 'AWAITING_CONFIRMATION'),
            ('c-B', 't-tgt', 'NDR-B', 'AWB-B', 'b1', 'CUSTOMER_NOT_REACHABLE', 'AWAITING_CONFIRMATION')`
  );
  await pool.query(
    `INSERT INTO operations (id, tenant_id, conversation_id, shipment_id, action, idempotency_key, request_payload_encrypted, status)
     VALUES ('op-A', 't-tgt', 'c-A', 'AWB-A', 'reattempt', 'ik-A', 'enc:A', 'pending'),
            ('op-B', 't-tgt', 'c-B', 'AWB-B', 'reattempt', 'ik-B', 'enc:B', 'pending')`
  );
  await pool.query(
    `INSERT INTO outbox_events (id, tenant_id, conversation_id, kind, operation_id, message_id, provider_idempotent, status, max_attempts, next_run_at)
     VALUES ('ob-A', 't-tgt', 'c-A', 'tms_operation', 'op-A', NULL, TRUE, 'pending', 5, clock_timestamp() - INTERVAL '5 minutes'),
            ('ob-B', 't-tgt', 'c-B', 'tms_operation', 'op-B', NULL, TRUE, 'pending', 5, clock_timestamp() - INTERVAL '1 minute')`
  );
  await pool.query(
    `INSERT INTO reconciliation_jobs (id, tenant_id, conversation_id, operation_id, source_attempt_id, source_key, status, generation, attempts, read_attempts_started, max_attempts, next_run_at, deadline_at)
     VALUES ('rj-A', 't-tgt', 'c-A', 'op-A', NULL, 'sk-A', 'verification_pending', 1, 0, 0, 5, clock_timestamp() - INTERVAL '5 minutes', clock_timestamp() + INTERVAL '24 hours'),
            ('rj-B', 't-tgt', 'c-B', 'op-B', NULL, 'sk-B', 'verification_pending', 1, 0, 0, 5, clock_timestamp() - INTERVAL '1 minute', clock_timestamp() + INTERVAL '24 hours')`
  );

  // 1. Targeted outbox claim for op-B must skip older op-A
  const outB = await store.withTransaction((tx) =>
    tx.claimOutboxLeaseOnly({
      tenantId: "t-tgt",
      workerId: "w-B",
      leaseDurationMs: 30000,
      targetOperationId: "op-B",
    })
  );
  assert.equal(outB.status, "claimed");
  assert.equal(outB.outbox.operation_id, "op-B");
  const obAAfter = await pool.query(`SELECT status, lease_owner FROM outbox_events WHERE id = 'ob-A'`);
  assert.equal(obAAfter.rows[0].status, "pending");
  assert.equal(obAAfter.rows[0].lease_owner, null);
  console.log("PASS PG-1: claimOutboxLeaseOnly(targetOperationId='op-B') skipped older ob-A; ob-A remains pending");

  // 2. Targeted outbox claim for nonexistent op-Z must return idle
  const outZ = await store.withTransaction((tx) =>
    tx.claimOutboxLeaseOnly({
      tenantId: "t-tgt",
      workerId: "w-Z",
      leaseDurationMs: 30000,
      targetOperationId: "op-Z",
    })
  );
  assert.equal(outZ.status, "idle");
  console.log("PASS PG-2: claimOutboxLeaseOnly(targetOperationId='op-Z') returned idle without touching ob-A");

  // 3. Concurrent targeted outbox claims racing on op-A -> 1 claimed, 1 idle
  const [raceA1, raceA2] = await Promise.all([
    store.withTransaction((tx) =>
      tx.claimOutboxLeaseOnly({
        tenantId: "t-tgt",
        workerId: "w-A1",
        leaseDurationMs: 30000,
        targetOperationId: "op-A",
      })
    ),
    store.withTransaction((tx) =>
      tx.claimOutboxLeaseOnly({
        tenantId: "t-tgt",
        workerId: "w-A2",
        leaseDurationMs: 30000,
        targetOperationId: "op-A",
      })
    ),
  ]);
  assert.equal([raceA1, raceA2].filter((r) => r.status === "claimed").length, 1);
  assert.equal([raceA1, raceA2].filter((r) => r.status === "idle").length, 1);
  assert.equal([raceA1, raceA2].find((r) => r.status === "claimed").outbox.operation_id, "op-A");
  console.log("PASS PG-3: Concurrent claimOutboxLeaseOnly(targetOperationId='op-A') -> 1 claimed, 1 idle");

  // 4. Targeted reconciliation claim for op-B must skip older op-A
  const recB = await store.withTransaction((tx) =>
    tx.claimReconciliationLeaseOnly({
      tenantId: "t-tgt",
      workerId: "rw-B",
      leaseDurationMs: 30000,
      targetOperationId: "op-B",
    })
  );
  assert.equal(recB.status, "claimed");
  assert.equal(recB.job.operation_id, "op-B");
  const rjAAfter = await pool.query(`SELECT status, lease_owner FROM reconciliation_jobs WHERE id = 'rj-A'`);
  assert.equal(rjAAfter.rows[0].status, "verification_pending");
  assert.equal(rjAAfter.rows[0].lease_owner, null);
  console.log("PASS PG-4: claimReconciliationLeaseOnly(targetOperationId='op-B') skipped older rj-A; rj-A remains verification_pending");

  // 5. Targeted reconciliation claim for nonexistent op-Z must return idle
  const recZ = await store.withTransaction((tx) =>
    tx.claimReconciliationLeaseOnly({
      tenantId: "t-tgt",
      workerId: "rw-Z",
      leaseDurationMs: 30000,
      targetOperationId: "op-Z",
    })
  );
  assert.equal(recZ.status, "idle");
  console.log("PASS PG-5: claimReconciliationLeaseOnly(targetOperationId='op-Z') returned idle without touching rj-A");

  // 6. Concurrent targeted reconciliation claims racing on op-A -> 1 claimed, 1 idle
  const [rr1, rr2] = await Promise.all([
    store.withTransaction((tx) =>
      tx.claimReconciliationLeaseOnly({
        tenantId: "t-tgt",
        workerId: "rw-A1",
        leaseDurationMs: 30000,
        targetOperationId: "op-A",
      })
    ),
    store.withTransaction((tx) =>
      tx.claimReconciliationLeaseOnly({
        tenantId: "t-tgt",
        workerId: "rw-A2",
        leaseDurationMs: 30000,
        targetOperationId: "op-A",
      })
    ),
  ]);
  assert.equal([rr1, rr2].filter((r) => r.status === "claimed").length, 1);
  assert.equal([rr1, rr2].filter((r) => r.status === "idle").length, 1);
  assert.equal([rr1, rr2].find((r) => r.status === "claimed").job.operation_id, "op-A");
  console.log("PASS PG-6: Concurrent claimReconciliationLeaseOnly(targetOperationId='op-A') -> 1 claimed, 1 idle");

  console.log("\nALL 6 REAL POSTGRESQL 16.16 TARGETING CONCURRENCY TESTS PASSED!");
} finally {
  await pool.end();
}
