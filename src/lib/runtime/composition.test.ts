import { describe, it } from "node:test";
import assert from "node:assert/strict";
import nodeModule from "node:module";
import path from "node:path";
import { pathToFileURL } from "node:url";

const SRC_ROOT = path.resolve(process.cwd(), "src");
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
  resolve(specifier, context, nextResolve) {
    if (specifier.startsWith("@/")) {
      return { url: pathToFileURL(path.join(SRC_ROOT, `${specifier.slice(2)}.ts`)).href, shortCircuit: true };
    }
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

const { closeSharedDbPool, getSharedDbPoolForConfig } = await import("../db/pool");
const { createRuntimeServices, closeRuntimePool } = await import("./composition");
const { classifySafeErrorCode, logSafeError } = await import("./logger");
const { TmsApiError } = await import("../tms/client");
const { PersistenceInvariantError } = await import("../agent/persistence-types");

describe("Stage 5A runtime pool lifecycle & safe observability", () => {
  it("reuses one shared pool per config and does not close it on per-request services.close()", async () => {
    const baseEnv = {
      databaseUrl: "postgres://user:pass@127.0.0.1:5432/unused_pool_test",
      aeadActiveKeyId: "k1",
      aeadKeysJson: JSON.stringify({ k1: Buffer.alloc(32, 0x41).toString("base64") }),
      tmsBaseUrl: "https://example.invalid",
      tmsApiKey: "test-key",
      llmBaseUrl: null,
      llmApiKey: null,
      llmModel: null,
      defaultTenantId: "tenant-a",
      workerId: "w-1",
      workerPollIntervalMs: 2000,
      opsApiToken: null,
      opsSessionSecret: null,
    };

    const s1 = createRuntimeServices({ env: baseEnv });
    const s2 = createRuntimeServices({ env: { ...baseEnv, defaultTenantId: "tenant-b" } });
    assert.equal(s1.pool, s2.pool, "Different tenants on same DB config share the pool");
    assert.notEqual(s1.env.defaultTenantId, s2.env.defaultTenantId, "Tenant identity remains isolated");
    assert.equal(s1.keyring.activeKeyId, "k1");
    const ct = s1.encryptInboxPayload("tenant-a", "ev-1", '{"canonicalEventId":"m1","plaintext":"hi"}');
    assert.equal(
      s1.decryptInboxPayload({
        tenantId: "tenant-a",
        table: "inbox_events",
        column: "event_payload_encrypted",
        recordId: "ev-1",
        ciphertext: ct,
      }),
      '{"canonicalEventId":"m1","plaintext":"hi"}'
    );

    await s1.close();
    assert.equal(s2.pool.ended, false, "Per-request close() must not end the shared pool");

    const direct = getSharedDbPoolForConfig({
      connectionString: baseEnv.databaseUrl,
      max: 10,
      statementTimeoutMs: 10_000,
    });
    assert.equal(direct, s1.pool);

    const differentTimeout = getSharedDbPoolForConfig({
      connectionString: baseEnv.databaseUrl,
      max: 5,
      statementTimeoutMs: 5_000,
    });
    assert.notEqual(differentTimeout, s1.pool, "Distinct pool config uses a distinct pool entry");

    await closeRuntimePool();
    assert.equal(s1.pool.ended, true);
    assert.equal(differentTimeout.ended, true);
    await closeSharedDbPool();
  });

  it("classifies errors to safe codes and never logs secrets or raw error text", () => {
    assert.equal(
      classifySafeErrorCode(new Error("Missing required environment variable: DATABASE_URL"), "eval"),
      "EVAL_CONFIG_ERROR"
    );
    assert.equal(
      classifySafeErrorCode(new TmsApiError({ message: "boom", status: 503 }), "eval"),
      "EVAL_TMS_ERROR"
    );
    assert.equal(
      classifySafeErrorCode(new PersistenceInvariantError("secret-value-leak"), "eval"),
      "EVAL_INVARIANT_ERROR"
    );
    assert.equal(
      classifySafeErrorCode(Object.assign(new Error("ECONNREFUSED"), { code: "08006" }), "ops"),
      "OPS_DB_ERROR"
    );

    const originalError = console.error;
    const logged: string[] = [];
    console.error = (...args: unknown[]) => {
      logged.push(args.map(String).join(" "));
    };
    try {
      const entry = logSafeError({
        scope: "eval.message",
        code: "EVAL_TMS_ERROR",
        status: 502,
        err: new TmsApiError({
          message: "Authorization: Bearer super-secret-key phone=9876543210",
          status: 503,
        }),
        conversationId: "conv-123",
      });
      assert.equal(entry.code, "EVAL_TMS_ERROR");
      assert.equal(entry.httpStatus, 503);
      assert.equal(entry.conversationId, "conv-123");
      const raw = logged.join("\n");
      assert.equal(raw.includes("super-secret-key"), false);
      assert.equal(raw.includes("9876543210"), false);
      assert.equal(raw.includes("Authorization"), false);
    } finally {
      console.error = originalError;
    }
  });
});
