import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import nodeModule from "node:module";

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

const { encryptAead, decryptAead, loadAeadKeyringFromEnv } = await import("./aead");
const { resolveDbPoolConfig } = await import("../db/pool");

const KEY_1 = randomBytes(32);
const KEY_2 = randomBytes(32);

const CTX = {
  tenantId: "tenant-1",
  table: "messages",
  column: "raw_text_encrypted",
  recordId: "msg-1",
};

describe("Stage 4B-A AEAD encryption & DB config", () => {
  it("encrypts and decrypts round-trip with versioned envelope and random nonces", () => {
    const keyring = loadAeadKeyringFromEnv({
      APP_ACTIVE_KEY_ID: "k1",
      APP_ENCRYPTION_KEYS: JSON.stringify({ k1: KEY_1.toString("base64") }),
    });
    const env1 = encryptAead("sensitive address", CTX, keyring);
    const env2 = encryptAead("sensitive address", CTX, keyring);
    assert.ok(env1.startsWith("v1:k1:"));
    assert.notEqual(env1, env2); // fresh random nonce
    assert.equal(decryptAead(env1, CTX, keyring), "sensitive address");
    assert.equal(decryptAead(env2, CTX, keyring), "sensitive address");
  });

  it("rejects tampered ciphertext, tampered auth tag, wrong AAD, missing key, and malformed envelope", () => {
    const keyring = loadAeadKeyringFromEnv({
      APP_ACTIVE_KEY_ID: "k1",
      APP_ENCRYPTION_KEYS: JSON.stringify({ k1: KEY_1.toString("base64") }),
    });
    const env = encryptAead("secret", CTX, keyring);
    const parts = env.split(":");

    // Tampered ciphertext
    const badCt = [...parts];
    const ctBuf = Buffer.from(badCt[4], "base64");
    ctBuf[0] ^= 0xff;
    badCt[4] = ctBuf.toString("base64");
    assert.throws(() => decryptAead(badCt.join(":"), CTX, keyring));

    // Tampered auth tag
    const badTag = [...parts];
    const tagBuf = Buffer.from(badTag[3], "base64");
    tagBuf[0] ^= 0xff;
    badTag[3] = tagBuf.toString("base64");
    assert.throws(() => decryptAead(badTag.join(":"), CTX, keyring));

    // Wrong AAD (cross-tenant swap)
    assert.throws(() =>
      decryptAead(env, { ...CTX, tenantId: "tenant-2" }, keyring)
    );

    // Missing key
    const otherKeyring = loadAeadKeyringFromEnv({
      APP_ACTIVE_KEY_ID: "k2",
      APP_ENCRYPTION_KEYS: JSON.stringify({ k2: KEY_2.toString("base64") }),
    });
    assert.throws(() => decryptAead(env, CTX, otherKeyring));

    // Malformed envelopes
    assert.throws(() => decryptAead("not-an-envelope", CTX, keyring));
    assert.throws(() => decryptAead("v2:k1:a:b:c", CTX, keyring));
  });

  it("decrypts old-key ciphertexts after rotation and encrypts new data with active key", () => {
    const oldRing = loadAeadKeyringFromEnv({
      APP_ACTIVE_KEY_ID: "k1",
      APP_ENCRYPTION_KEYS: JSON.stringify({ k1: KEY_1.toString("base64") }),
    });
    const oldEnvelope = encryptAead("legacy payload", CTX, oldRing);

    const rotatedRing = loadAeadKeyringFromEnv({
      APP_ACTIVE_KEY_ID: "k2",
      APP_ENCRYPTION_KEYS: JSON.stringify({
        k1: KEY_1.toString("base64"),
        k2: KEY_2.toString("base64"),
      }),
    });
    assert.equal(decryptAead(oldEnvelope, CTX, rotatedRing), "legacy payload");
    const newEnvelope = encryptAead("new payload", CTX, rotatedRing);
    assert.ok(newEnvelope.startsWith("v1:k2:"));
    assert.equal(decryptAead(newEnvelope, CTX, rotatedRing), "new payload");
  });

  it("validates DB pool environment configuration safely", () => {
    assert.throws(() => resolveDbPoolConfig({}));
    const cfg = resolveDbPoolConfig({
      DATABASE_URL: "postgres://user:pass@localhost:5432/ndr",
      PG_POOL_MAX: "12",
      PG_STATEMENT_TIMEOUT_MS: "3000",
    });
    assert.equal(cfg.max, 12);
    assert.equal(cfg.statementTimeoutMs, 3000);
    assert.throws(() =>
      resolveDbPoolConfig({
        DATABASE_URL: "postgres://user:pass@localhost:5432/ndr",
        PG_POOL_MAX: "0",
      })
    );
  });
});
