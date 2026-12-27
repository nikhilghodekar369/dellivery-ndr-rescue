import { describe, it } from "node:test";
import assert from "node:assert/strict";
import nodeModule from "node:module";
import type { Pool } from "pg";

(
  nodeModule as unknown as {
    registerHooks: (hooks: {
      resolve: (
        specifier: string,
        context: unknown,
        nextResolve: (specifier: string, context: unknown) => unknown
      ) => unknown;
    }) => void;
  }
).registerHooks({
  resolve(specifier: string, context: unknown, nextResolve: (s: string, c: unknown) => unknown) {
    const parentUrl = (context as { parentURL?: string }).parentURL ?? "";
    if (!parentUrl.includes("node_modules") && (specifier.startsWith("./") || specifier.startsWith("../")) && !/\.(ts|js|json)$/.test(specifier)) {
      return nextResolve(`${specifier}.ts`, context);
    }
    return nextResolve(specifier, context);
  },
});

const { PostgresConversationStore } = await import("./store.postgres");

function makeMockPool(handler: (sql: string, params: unknown[] | undefined) => { rows: unknown[]; rowCount?: number }) {
  const queries: Array<{ sql: string; params?: unknown[] }> = [];
  const client = {
    async query(sql: string, params?: unknown[]) {
      queries.push({ sql: sql.trim(), params });
      if (["BEGIN", "COMMIT", "ROLLBACK"].includes(sql)) return { rows: [], rowCount: 0 };
      return handler(sql, params);
    },
    release() {},
  };
  return { pool: { connect: async () => client } as unknown as Pool, queries };
}

const date = new Date("2026-12-27T10:00:00.000Z");

describe("Stage 4B-C2/C3 PostgreSQL adapter primitives (mocked SQL boundary)", () => {
  it("maps operation-attempt timestamps and scopes reads by tenant", async () => {
    const mock = makeMockPool((sql) => sql.includes("FROM operation_attempts") ? {
      rows: [{ attempt_id: "att-1", tenant_id: "t-1", operation_id: "op-1", attempt_number: 2, lease_token: 4, started_at: date, dispatch_intent_at: date, completed_at: null, http_status: null, outcome: "started", error_code: null }],
    } : { rows: [] });
    const store = new PostgresConversationStore(mock.pool);
    const attempt = await store.withTransaction((tx) => tx.getOperationAttempt("t-1", "att-1"));
    assert.equal(attempt?.attempt_number, 2);
    assert.equal(attempt?.dispatch_intent_at, date.toISOString());
    assert.match(mock.queries[1].sql, /tenant_id = \$1 AND attempt_id = \$2/);
    assert.deepEqual(mock.queries[1].params, ["t-1", "att-1"]);
  });

  it("claims a due reminder with a new fencing token using database time", async () => {
    const row = { id: "rem-1", tenant_id: "t-1", conversation_id: "c-1", job_key: "reminder:c-1", outbox_event_id: null, status: "in_flight", attempts: 1, max_attempts: 3, lease_owner: "worker-a", lease_token: 7, lease_expires_at: new Date("2026-12-27T10:05:00.000Z"), last_error_code: null, run_at: date, created_at: date, updated_at: date };
    const mock = makeMockPool((sql) => {
      if (sql.includes("FROM reminder_jobs") && sql.includes("SKIP LOCKED")) return { rows: [{ ...row, status: "pending", attempts: 0, lease_token: 6 }] };
      if (sql.includes("UPDATE reminder_jobs") && sql.includes("RETURNING *")) return { rows: [row] };
      return { rows: [] };
    });
    const store = new PostgresConversationStore(mock.pool);
    const claimed = await store.withTransaction((tx) => tx.claimNextReminderJob({ tenantId: "t-1", workerId: "worker-a", leaseDurationMs: 30_000 }));
    assert.equal(claimed?.lease_token, 7);
    assert.equal(claimed?.status, "in_flight");
    assert.match(mock.queries[1].sql, /FOR UPDATE SKIP LOCKED/);
    assert.match(mock.queries[1].sql, /clock_timestamp\(\)/);
  });

  it("claims reconciliation jobs without incrementing read attempts before read-back starts", async () => {
    const row = { id: "job-1", tenant_id: "t-1", conversation_id: "c-1", operation_id: "op-1", source_attempt_id: "att-1", source_key: "source-1", status: "verifying", generation: 1, attempts: 1, read_attempts_started: 0, max_attempts: 5, next_run_at: date, deadline_at: new Date("2026-12-28T10:00:00.000Z"), lease_owner: "worker-a", lease_token: 2, lease_expires_at: new Date("2026-12-27T10:05:00.000Z"), last_observation_id: null, last_error_code: null, created_at: date, updated_at: date, completed_at: null };
    const mock = makeMockPool((sql) => {
      if (sql.includes("FROM reconciliation_jobs") && sql.includes("SKIP LOCKED")) return { rows: [{ ...row, status: "verification_pending", deadline_exceeded: false, attempts: 0, lease_token: 1 }] };
      if (sql.includes("UPDATE reconciliation_jobs") && sql.includes("RETURNING *")) return { rows: [row] };
      return { rows: [] };
    });
    const store = new PostgresConversationStore(mock.pool);
    const result = await store.withTransaction((tx) => tx.claimReconciliationLeaseOnly({ tenantId: "t-1", workerId: "worker-a", leaseDurationMs: 30_000 }));
    assert.equal(result.status, "claimed");
    if (result.status === "claimed") assert.equal(result.job.read_attempts_started, 0);
    assert.match(mock.queries[1].sql, /FOR UPDATE SKIP LOCKED/);
  });

  it("maps outbound attempt evidence in attempt-number order", async () => {
    const mock = makeMockPool((sql) => sql.includes("FROM outbound_provider_attempts") ? {
      rows: [{ attempt_id: "out-1", tenant_id: "t-1", conversation_id: "c-1", message_id: "m-1", outbox_id: "ob-1", attempt_number: 1, lease_owner: "worker-a", lease_token: 1, payload_hash: "hash", dispatch_authorized_at: date, result_category: "unknown", provider_name: "whatsapp", provider_account_id: "wa-1", provider_message_id: null, safe_error_code: "TIMEOUT", response_received_at: null, reconciled_at: date, provider_supports_idempotency: true, idempotency_key: "idem-1", idempotency_retention_expires_at: new Date("2027-01-01T00:00:00.000Z"), created_at: date }],
    } : { rows: [] });
    const store = new PostgresConversationStore(mock.pool);
    const attempts = await store.withTransaction((tx) => tx.listOutboundAttempts("t-1", "m-1"));
    assert.equal(attempts[0].attempt_number, 1);
    assert.equal(attempts[0].dispatch_authorized_at, date.toISOString());
    assert.equal(attempts[0].reconciled_at, date.toISOString());
  });
});
