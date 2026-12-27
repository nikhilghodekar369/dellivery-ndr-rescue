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

const { PostgresConversationStore } = await import("./store.postgres");
const { PersistenceInvariantError } = await import("./persistence-types");

function makeMockPool(
  handler: (sql: string, params: unknown[] | undefined, callIdx: number) => { rows: unknown[] }
) {
  const queries: Array<{ sql: string; params: unknown[] | undefined }> = [];
  let released = 0;
  let connects = 0;
  let callIdx = 0;

  const client = {
    async query(sql: string, params?: unknown[]) {
      queries.push({ sql: sql.trim(), params });
      const idx = callIdx++;
      if (sql === "BEGIN" || sql === "COMMIT" || sql === "ROLLBACK") {
        return { rows: [] };
      }
      return handler(sql, params, idx);
    },
    release() {
      released += 1;
    },
  };

  const pool = {
    async connect() {
      connects += 1;
      return client;
    },
  } as unknown as Pool;

  return { pool, queries, getReleased: () => released, getConnects: () => connects };
}

const SAMPLE_ROW = {
  id: "b-1",
  tenant_id: "t-1",
  provider_name: "whatsapp",
  provider_account_id: "wa_acct-1",
  active: true,
  webhook_secrets_encrypted: ["enc:s1"],
  disabled_by: null,
  disabled_at: null,
  last_rotated_by: null,
  last_rotated_at: null,
  created_at: new Date("2026-12-27T10:00:00.000Z"),
  updated_at: new Date("2026-12-27T10:00:00.000Z"),
};

describe("Stage 4B-B1 PostgresConversationStore (mocked pool)", () => {
  it("commits transactions, reads clock_timestamp(), and releases client", async () => {
    const mock = makeMockPool((sql) => {
      if (sql.includes("clock_timestamp()")) {
        return { rows: [{ now: new Date("2026-12-27T10:00:00.000Z") }] };
      }
      return { rows: [] };
    });
    const store = new PostgresConversationStore(mock.pool, { retryDelayMs: () => 0 });
    const now = await store.withTransaction((tx) => tx.getTrustedNow());
    assert.equal(now.toISOString(), "2026-12-27T10:00:00.000Z");
    assert.deepEqual(
      mock.queries.map((q) => q.sql),
      ["BEGIN", "SELECT clock_timestamp() AS now", "COMMIT"]
    );
    assert.equal(mock.getConnects(), 1);
    assert.equal(mock.getReleased(), 1);
  });

  it("rolls back and releases client on error", async () => {
    const mock = makeMockPool(() => ({ rows: [] }));
    const store = new PostgresConversationStore(mock.pool, { retryDelayMs: () => 0 });
    await assert.rejects(
      () =>
        store.withTransaction(async () => {
          throw new Error("boom");
        }),
      /boom/
    );
    assert.deepEqual(
      mock.queries.map((q) => q.sql),
      ["BEGIN", "ROLLBACK"]
    );
    assert.equal(mock.getReleased(), 1);
  });

  it("retries ONLY 40001/40P01 and does not retry 23505", async () => {
    let attempts = 0;
    const mockRetry = makeMockPool(() => {
      attempts += 1;
      if (attempts === 1) {
        const err = Object.assign(new Error("serialization failure"), { code: "40001" });
        throw err;
      }
      return { rows: [{ now: new Date("2026-12-27T10:00:00.000Z") }] };
    });
    const storeRetry = new PostgresConversationStore(mockRetry.pool, { retryDelayMs: () => 0 });
    await storeRetry.withTransaction((tx) => tx.getTrustedNow());
    assert.equal(attempts, 2);
    assert.equal(mockRetry.getReleased(), 2);

    // 23505 unique violation must NOT retry
    let dupAttempts = 0;
    const mockDup = makeMockPool(() => {
      dupAttempts += 1;
      throw Object.assign(new Error("unique violation"), { code: "23505" });
    });
    const storeDup = new PostgresConversationStore(mockDup.pool, { retryDelayMs: () => 0 });
    await assert.rejects(
      () => storeDup.withTransaction((tx) => tx.getTrustedNow()),
      /unique violation/
    );
    assert.equal(dupAttempts, 1);
  });

  it("creates, queries metadata without secrets, rotates, and disables provider-account bindings", async () => {
    const mock = makeMockPool((sql) => {
      if (sql.includes("INSERT INTO provider_account_bindings")) {
        return { rows: [SAMPLE_ROW] };
      }
      if (sql.includes("FOR UPDATE") && sql.includes("disabled_by")) {
        return { rows: [SAMPLE_ROW] };
      }
      if (sql.includes("FOR UPDATE")) {
        return { rows: [{ id: "b-1", tenant_id: "t-1" }] };
      }
      if (sql.includes("SET active = FALSE")) {
        return {
          rows: [{ ...SAMPLE_ROW, active: false, disabled_by: "sec-admin", disabled_at: SAMPLE_ROW.updated_at }],
        };
      }
      if (sql.includes("SET webhook_secrets_encrypted")) {
        return {
          rows: [{ ...SAMPLE_ROW, last_rotated_by: "ops-admin", last_rotated_at: SAMPLE_ROW.updated_at }],
        };
      }
      if (sql.includes("webhook_secrets_encrypted")) {
        return { rows: [{ tenant_id: "t-1", active: true, webhook_secrets_encrypted: ["enc:s1"] }] };
      }
      return { rows: [SAMPLE_ROW] };
    });
    const store = new PostgresConversationStore(mock.pool, { retryDelayMs: () => 0 });

    await store.withTransaction(async (tx) => {
      const created = await tx.createProviderAccountBinding({
        id: "b-1",
        tenantId: "t-1",
        providerName: "whatsapp",
        providerAccountId: "wa_acct-1",
        webhookSecretsEncrypted: ["enc:s1"],
      });
      assert.equal(created.active, true);
      assert.equal("webhook_secrets_encrypted" in created, false);

      const secrets = await tx.getProviderAccountVerificationSecrets({
        providerName: "whatsapp",
        providerAccountId: "wa_acct-1",
      });
      assert.deepEqual(secrets, {
        status: "active",
        tenantId: "t-1",
        secretsEncrypted: ["enc:s1"],
      });

      const rotated = await tx.rotateProviderAccountWebhookSecrets({
        tenantId: "t-1",
        providerName: "whatsapp",
        providerAccountId: "wa_acct-1",
        newSecretsEncrypted: ["enc:s1", "enc:s2"],
        rotatedBy: "ops-admin",
      });
      assert.equal(rotated.last_rotated_by, "ops-admin");

      const disabled = await tx.disableProviderAccountBinding({
        tenantId: "t-1",
        providerName: "whatsapp",
        providerAccountId: "wa_acct-1",
        disabledBy: "sec-admin",
      });
      assert.equal(disabled.active, false);
      assert.equal(disabled.disabled_by, "sec-admin");

      // Invalid providerAccountId rejected before SQL
      await assert.rejects(
        () =>
          tx.createProviderAccountBinding({
            id: "b-bad",
            tenantId: "t-1",
            providerName: "whatsapp",
            providerAccountId: "BAD.ACCT",
            webhookSecretsEncrypted: ["enc:s1"],
          }),
        PersistenceInvariantError
      );
    });
  });

  it("returns not_found, inactive, missing_secrets, and rejects cross-tenant disable", async () => {
    const storeMissing = new PostgresConversationStore(makeMockPool(() => ({ rows: [] })).pool);
    await storeMissing.withTransaction(async (tx) => {
      assert.deepEqual(
        await tx.getProviderAccountVerificationSecrets({
          providerName: "whatsapp",
          providerAccountId: "missing_acct",
        }),
        { status: "not_found" }
      );
    });

    const storeInactive = new PostgresConversationStore(
      makeMockPool(() => ({
        rows: [{ tenant_id: "t-1", active: false, webhook_secrets_encrypted: ["enc:s1"] }],
      })).pool
    );
    await storeInactive.withTransaction(async (tx) => {
      assert.deepEqual(
        await tx.getProviderAccountVerificationSecrets({
          providerName: "whatsapp",
          providerAccountId: "wa_off",
        }),
        { status: "inactive" }
      );
      await assert.rejects(
        () =>
          tx.disableProviderAccountBinding({
            tenantId: "t-other",
            providerName: "whatsapp",
            providerAccountId: "wa_off",
            disabledBy: "attacker",
          }),
        PersistenceInvariantError
      );
    });

    const storeEmpty = new PostgresConversationStore(
      makeMockPool(() => ({
        rows: [{ tenant_id: "t-1", active: true, webhook_secrets_encrypted: [] }],
      })).pool
    );
    await storeEmpty.withTransaction(async (tx) => {
      assert.deepEqual(
        await tx.getProviderAccountVerificationSecrets({
          providerName: "whatsapp",
          providerAccountId: "wa_empty",
        }),
        { status: "missing_secrets" }
      );
    });
  });

  it("handles Stage 4B-B2 conversations, optimistic version conflict, and confirmations", async () => {
    const convRow = {
      id: "c-1",
      tenant_id: "t-1",
      ndr_id: "NDR-1",
      awb: "AWB-1",
      brand_id: "b-1",
      reason_code: "CUSTOMER_NOT_REACHABLE",
      state: "AWAITING_CUSTOMER",
      previous_state: null,
      reminder_count: 0,
      reminder_status: "none",
      ai_paused: false,
      version: 1,
      last_processed_provider_sequence: null,
      last_processed_received_at: null,
      created_at: new Date("2026-12-27T10:00:00.000Z"),
      updated_at: new Date("2026-12-27T10:00:00.000Z"),
    };
    const confRow = {
      id: "conf-1",
      tenant_id: "t-1",
      conversation_id: "c-1",
      generation: 1,
      action: "reattempt",
      question_text: "Confirm tomorrow morning?",
      entities: { day_offset: 1, slot: "morning" },
      status: "active",
      expires_at: new Date("2026-12-27T11:00:00.000Z"),
      created_at: new Date("2026-12-27T10:00:00.000Z"),
    };

    const mock = makeMockPool((sql) => {
      if (sql.includes("INSERT INTO conversations")) return { rows: [convRow] };
      if (sql.includes("SELECT * FROM conversations")) return { rows: [convRow] };
      if (sql.includes("UPDATE conversations")) return { rows: [] }; // simulate version conflict
      if (sql.includes("INSERT INTO pending_confirmations")) return { rows: [confRow] };
      if (sql.includes("UPDATE pending_confirmations") && sql.includes("'confirmed'")) {
        return { rows: [{ ...confRow, status: "confirmed" }] };
      }
      if (sql.includes("UPDATE pending_confirmations") && sql.includes("'invalidated'")) {
        return { rows: [{ id: "conf-1" }] };
      }
      if (sql.includes("FROM pending_confirmations")) return { rows: [confRow] };
      return { rows: [] };
    });

    const store = new PostgresConversationStore(mock.pool, { retryDelayMs: () => 0 });
    await store.withTransaction(async (tx) => {
      const created = await tx.createConversation({
        id: "c-1",
        tenant_id: "t-1",
        ndr_id: "NDR-1",
        awb: "AWB-1",
        brand_id: "b-1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      assert.equal(created.version, 1);

      const loaded = await tx.loadConversation("t-1", "c-1");
      assert.equal(loaded?.id, "c-1");

      await assert.rejects(
        () => tx.saveConversation(created, 99),
        (err: unknown) => err instanceof Error && err.name === "ConcurrencyConflictError"
      );

      const conf = await tx.createPendingConfirmation({
        id: "conf-1",
        tenant_id: "t-1",
        conversation_id: "c-1",
        generation: 1,
        action: "reattempt",
        question_text: "Confirm tomorrow morning?",
        entities: { day_offset: 1, slot: "morning" },
        status: "active",
        expires_at: "2026-12-27T11:00:00.000Z",
      });
      assert.equal(conf.status, "active");

      const active = await tx.getActiveConfirmation("t-1", "c-1");
      assert.equal(active?.id, "conf-1");

      const confirmed = await tx.confirmPendingConfirmation({
        tenantId: "t-1",
        conversationId: "c-1",
        generation: 1,
        action: "reattempt",
      });
      assert.equal(confirmed?.status, "confirmed");

      const invalidated = await tx.invalidateActiveConfirmations("t-1", "c-1");
      assert.equal(invalidated, 1);
    });
  });
});
