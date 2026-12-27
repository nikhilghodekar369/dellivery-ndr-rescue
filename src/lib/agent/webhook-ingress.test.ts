import { createHmac } from "node:crypto";
import { describe, it } from "node:test";
import assert from "node:assert/strict";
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
    if (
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

import type { ConversationStore } from "./persistence-types";

const { InMemoryConversationStore } = await import("./store.memory");
const {
  authenticateWebChatWebhook,
  resolveWebhookTenantAndConversation,
  persistInboundWebhookEvent,
  handleInboundWebChatWebhook,
  CANONICAL_EMPTY_OPTOUT_SHA256,
  WEBHOOK_HEADERS,
  WEBHOOK_MAX_BODY_BYTES,
  WEBHOOK_PROVIDER_CONVERSATION_ID_MAX_BYTES,
} = await import("./webhook-ingress");

class TestStore {
  private bindings = new Map<string, { tenantId: string; active: boolean; secretsEncrypted: string[] }>();

  add(accountId: string, tenantId: string, secretsEncrypted: string[]): void {
    this.bindings.set(`web_chat:${accountId}`, { tenantId, active: true, secretsEncrypted: [...secretsEncrypted] });
  }

  disable(accountId: string): void {
    const binding = this.bindings.get(`web_chat:${accountId}`);
    if (binding) binding.active = false;
  }

  async withTransaction<T>(fn: (tx: { getProviderAccountVerificationSecrets: (params: { providerName: string; providerAccountId: string }) => Promise<unknown> }) => Promise<T>): Promise<T> {
    return fn({
      getProviderAccountVerificationSecrets: async ({ providerName, providerAccountId }) => {
        const binding = this.bindings.get(`${providerName}:${providerAccountId}`);
        if (!binding) return { status: "not_found" as const };
        if (!binding.active) return { status: "inactive" as const };
        if (binding.secretsEncrypted.length === 0) return { status: "missing_secrets" as const };
        return { status: "active" as const, tenantId: binding.tenantId, secretsEncrypted: [...binding.secretsEncrypted] };
      },
    });
  }
}

const NOW_SECONDS = 1_798_000_000;
const NOW_MS = NOW_SECONDS * 1000;
const ACCOUNT_ID = "web_a1";
const TENANT_ID = "tenant-auth-1";
const BODY = new TextEncoder().encode('{"event":"message.created","id":"evt-1"}');

function sign(secret: string, timestamp: string, accountId: string, body: Uint8Array): string {
  const prefix = new TextEncoder().encode(`${timestamp}.${accountId}.`);
  const signed = new Uint8Array(prefix.length + body.length);
  signed.set(prefix);
  signed.set(body, prefix.length);
  return createHmac("sha256", Buffer.from(secret, "utf8")).update(signed).digest("hex");
}

function makeRequest(options?: {
  body?: Uint8Array;
  timestamp?: string;
  accountId?: string;
  signature?: string;
  prefix?: boolean;
}): Request {
  const body = options?.body ?? BODY;
  const timestamp = options?.timestamp ?? String(NOW_SECONDS);
  const accountId = options?.accountId ?? ACCOUNT_ID;
  const signature = options?.signature ?? sign("secret-current", timestamp, accountId, body);
  return new Request("https://example.test/internal/webhook", {
    method: "POST",
    headers: {
      [WEBHOOK_HEADERS.providerAccountId]: accountId,
      [WEBHOOK_HEADERS.timestamp]: timestamp,
      [WEBHOOK_HEADERS.signature]: options?.prefix ? `sha256=${signature}` : signature,
    },
    body: Buffer.from(body),
  });
}

async function makeStore(secrets = ["enc-current", "enc-previous"]) {
  const store = new TestStore();
  store.add(ACCOUNT_ID, TENANT_ID, secrets);
  return store;
}

function deps(
  store: TestStore,
  overrides?: { decryptSecret?: (value: string) => string | Promise<string>; now?: () => number; bodyReadTimeoutMs?: number }
) {
  const plaintext: Record<string, string> = {
    "enc-current": "secret-current",
    "enc-previous": "secret-previous",
  };
  return {
    store: store as unknown as ConversationStore,
    decryptSecret: overrides?.decryptSecret ?? ((value: string) => plaintext[value] ?? ""),
    now: overrides?.now ?? (() => NOW_MS),
    bodyReadTimeoutMs: overrides?.bodyReadTimeoutMs,
  };
}

describe("Stage 3D-4B-1 webhook authentication", () => {
  it("accepts a valid raw-body HMAC and resolves tenant only from the active binding", async () => {
    const store = await makeStore();
    const result = await authenticateWebChatWebhook(makeRequest(), deps(store));
    assert.equal(result.ok, true);
    if (result.ok) {
      assert.equal(result.providerName, "web_chat");
      assert.equal(result.providerAccountId, ACCOUNT_ID);
      assert.equal(result.tenantId, TENANT_ID);
      assert.deepEqual(result.rawBody, BODY);
    }
  });

  it("accepts the previous active rotation secret", async () => {
    const store = await makeStore();
    const signature = sign("secret-previous", String(NOW_SECONDS), ACCOUNT_ID, BODY);
    const result = await authenticateWebChatWebhook(
      makeRequest({ signature }),
      deps(store)
    );
    assert.equal(result.ok, true);
  });

  it("accepts the explicit sha256= signature prefix", async () => {
    const store = await makeStore();
    const signature = sign("secret-current", String(NOW_SECONDS), ACCOUNT_ID, BODY);
    const result = await authenticateWebChatWebhook(
      makeRequest({ signature, prefix: true }),
      deps(store)
    );
    assert.equal(result.ok, true);
  });

  it("accepts timestamps exactly 300 seconds in the past and future", async () => {
    const store = await makeStore();
    for (const timestamp of [String(NOW_SECONDS - 300), String(NOW_SECONDS + 300)]) {
      const signature = sign("secret-current", timestamp, ACCOUNT_ID, BODY);
      const result = await authenticateWebChatWebhook(
        makeRequest({ timestamp, signature }),
        deps(store)
      );
      assert.equal(result.ok, true, `timestamp ${timestamp} should be within the inclusive window`);
    }
  });

  it("rejects non-canonical or unsafe timestamp values", async () => {
    const store = await makeStore();
    for (const timestamp of ["", "01", "+1", "1.0", "1e3", "9".repeat(40)]) {
      const result = await authenticateWebChatWebhook(
        makeRequest({ timestamp, signature: "0".repeat(64) }),
        deps(store)
      );
      assert.equal(result.ok, false);
      if (!result.ok) assert.equal(result.code, "INVALID_TIMESTAMP");
    }
  });

  it("rejects timestamps 301 seconds in the past or future", async () => {
    const store = await makeStore();
    for (const timestamp of [String(NOW_SECONDS - 301), String(NOW_SECONDS + 301)]) {
      const signature = sign("secret-current", timestamp, ACCOUNT_ID, BODY);
      const result = await authenticateWebChatWebhook(
        makeRequest({ timestamp, signature }),
        deps(store)
      );
      assert.deepEqual(result, { ok: false, httpStatus: 401, code: "STALE_TIMESTAMP" });
    }
  });

  it("rejects malformed, uppercase, wrong-length and non-hex signatures", async () => {
    const store = await makeStore();
    for (const signature of ["", "aabb", "g".repeat(64), "A".repeat(64), "sha256=" + "a".repeat(63)]) {
      const result = await authenticateWebChatWebhook(
        makeRequest({ signature }),
        deps(store)
      );
      assert.equal(result.ok, false);
      if (!result.ok) assert.equal(result.code, "INVALID_SIGNATURE_ENCODING");
    }
  });

  it("rejects a validly encoded but incorrect signature", async () => {
    const store = await makeStore();
    const result = await authenticateWebChatWebhook(
      makeRequest({ signature: "0".repeat(64) }),
      deps(store)
    );
    assert.deepEqual(result, { ok: false, httpStatus: 401, code: "SIGNATURE_INVALID" });
  });

  it("rejects missing headers and malformed account IDs", async () => {
    const store = await makeStore();
    const missing = new Request("https://example.test/webhook", { method: "POST", body: BODY });
    const missingResult = await authenticateWebChatWebhook(missing, deps(store));
    assert.equal(missingResult.ok, false);
    if (!missingResult.ok) assert.equal(missingResult.httpStatus, 401);

    const badAccount = await authenticateWebChatWebhook(
      makeRequest({ accountId: "../tenant", signature: "0".repeat(64) }),
      deps(store)
    );
    assert.equal(badAccount.ok, false);
  });

  it("accepts exactly 64 KB and rejects 64 KB plus one byte", async () => {
    const store = await makeStore();
    const exact = new Uint8Array(WEBHOOK_MAX_BODY_BYTES).fill(0x61);
    const exactTimestamp = String(NOW_SECONDS);
    const exactSignature = sign("secret-current", exactTimestamp, ACCOUNT_ID, exact);
    const exactResult = await authenticateWebChatWebhook(
      makeRequest({ body: exact, signature: exactSignature }),
      deps(store)
    );
    assert.equal(exactResult.ok, true);

    const tooLarge = new Uint8Array(WEBHOOK_MAX_BODY_BYTES + 1).fill(0x61);
    const tooLargeSignature = sign("secret-current", exactTimestamp, ACCOUNT_ID, tooLarge);
    const largeResult = await authenticateWebChatWebhook(
      makeRequest({ body: tooLarge, signature: tooLargeSignature }),
      deps(store)
    );
    assert.deepEqual(largeResult, { ok: false, httpStatus: 413, code: "BODY_TOO_LARGE" });
  });

  it("reads chunked streams without relying on Content-Length", async () => {
    const store = await makeStore();
    const chunks = [BODY.slice(0, 7), BODY.slice(7)];
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        for (const chunk of chunks) controller.enqueue(chunk);
        controller.close();
      },
    });
    const signature = sign("secret-current", String(NOW_SECONDS), ACCOUNT_ID, BODY);
    const request = new Request("https://example.test/webhook", {
      method: "POST",
      headers: {
        [WEBHOOK_HEADERS.providerAccountId]: ACCOUNT_ID,
        [WEBHOOK_HEADERS.timestamp]: String(NOW_SECONDS),
        [WEBHOOK_HEADERS.signature]: signature,
      },
      body: stream,
      // Node's Fetch Request requires duplex for a streaming request body.
      duplex: "half",
    } as RequestInit);
    const result = await authenticateWebChatWebhook(request, deps(store));
    assert.equal(result.ok, true);
  });

  it("rejects non-POST requests before reading or looking up secrets", async () => {
    const store = await makeStore();
    const valid = makeRequest();
    const request = new Request(valid.url, {
      method: "GET",
      headers: Object.fromEntries(valid.headers.entries()),
    });
    const result = await authenticateWebChatWebhook(request, deps(store));
    assert.deepEqual(result, { ok: false, httpStatus: 405, code: "METHOD_NOT_ALLOWED" });
  });

  it("enforces a whole-body read deadline against stalled streams", async () => {
    const store = await makeStore();
    const stream = new ReadableStream<Uint8Array>({ start() {} });
    const request = new Request("https://example.test/webhook", {
      method: "POST",
      headers: {
        [WEBHOOK_HEADERS.providerAccountId]: ACCOUNT_ID,
        [WEBHOOK_HEADERS.timestamp]: String(NOW_SECONDS),
        [WEBHOOK_HEADERS.signature]: "0".repeat(64),
      },
      body: stream,
      duplex: "half",
    } as RequestInit);
    const result = await authenticateWebChatWebhook(
      request,
      deps(store, { now: () => NOW_MS, bodyReadTimeoutMs: 5 })
    );
    assert.deepEqual(result, { ok: false, httpStatus: 408, code: "BODY_READ_TIMEOUT" });
  });

  it("fails closed when the request body stream errors", async () => {
    const store = await makeStore();
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.error(new Error("simulated socket read failure"));
      },
    });
    const request = new Request("https://example.test/webhook", {
      method: "POST",
      headers: {
        [WEBHOOK_HEADERS.providerAccountId]: ACCOUNT_ID,
        [WEBHOOK_HEADERS.timestamp]: String(NOW_SECONDS),
        [WEBHOOK_HEADERS.signature]: "0".repeat(64),
      },
      body: stream,
      duplex: "half",
    } as RequestInit);
    const result = await authenticateWebChatWebhook(request, deps(store));
    assert.deepEqual(result, { ok: false, httpStatus: 400, code: "BODY_READ_FAILED" });
  });

  it("returns 403 for unknown and inactive provider accounts", async () => {
    const store = new TestStore();
    const unknown = await authenticateWebChatWebhook(makeRequest(), deps(store));
    assert.deepEqual(unknown, { ok: false, httpStatus: 403, code: "ACCOUNT_NOT_FOUND" });

    const activeStore = await makeStore();
    activeStore.disable(ACCOUNT_ID);
    const inactive = await authenticateWebChatWebhook(makeRequest(), deps(activeStore));
    assert.deepEqual(inactive, { ok: false, httpStatus: 403, code: "ACCOUNT_INACTIVE" });
  });

  it("returns 500 when active binding has no configured secrets", async () => {
    const store = {
      withTransaction: async (fn: (tx: { getProviderAccountVerificationSecrets: () => Promise<unknown> }) => Promise<unknown>) =>
        fn({ getProviderAccountVerificationSecrets: async () => ({ status: "missing_secrets" }) }),
    } as unknown as TestStore;
    const result = await authenticateWebChatWebhook(makeRequest(), deps(store));
    assert.deepEqual(result, { ok: false, httpStatus: 500, code: "SECRETS_UNAVAILABLE" });
  });

  it("returns 500 when the trusted clock is invalid", async () => {
    const store = await makeStore();
    const result = await authenticateWebChatWebhook(
      makeRequest(),
      deps(store, { now: () => Number.NaN })
    );
    assert.deepEqual(result, { ok: false, httpStatus: 500, code: "CLOCK_UNAVAILABLE" });
  });

  it("returns 500 when the persistence secret lookup fails", async () => {
    const store = {
      withTransaction: async () => { throw new Error("database unavailable"); },
    } as unknown as TestStore;
    const result = await authenticateWebChatWebhook(makeRequest(), deps(store));
    assert.deepEqual(result, { ok: false, httpStatus: 500, code: "SECRETS_UNAVAILABLE" });
  });

  it("returns 500 when an active secret decrypts to an empty value", async () => {
    const store = await makeStore();
    const result = await authenticateWebChatWebhook(
      makeRequest(),
      deps(store, { decryptSecret: () => "" })
    );
    assert.deepEqual(result, { ok: false, httpStatus: 500, code: "SECRET_DECRYPTION_FAILED" });
  });

  it("returns 500 if any active rotation secret cannot be decrypted", async () => {
    const store = await makeStore();
    const result = await authenticateWebChatWebhook(
      makeRequest(),
      deps(store, { decryptSecret: () => { throw new Error("KMS unavailable"); } })
    );
    assert.deepEqual(result, { ok: false, httpStatus: 500, code: "SECRET_DECRYPTION_FAILED" });
  });

  it("does not trust a tenant identifier from the request body", async () => {
    const store = await makeStore();
    const body = new TextEncoder().encode('{"tenant_id":"attacker-tenant","message":"hello"}');
    const signature = sign("secret-current", String(NOW_SECONDS), ACCOUNT_ID, body);
    const result = await authenticateWebChatWebhook(
      makeRequest({ body, signature }),
      deps(store)
    );
    assert.equal(result.ok, true);
    if (result.ok) assert.equal(result.tenantId, TENANT_ID);
  });
});

describe("Stage 3D-4B-2 tenant routing and conversation binding", () => {
  it("routes a verified active account to its tenant-owned conversation", async () => {
    const store = new InMemoryConversationStore({ now: () => new Date(NOW_SECONDS * 1000) });
    await store.withTransaction(async (tx) => {
      await tx.createProviderAccountBinding({
        id: "b-route-1",
        tenantId: "tenant-a",
        providerName: "web_chat",
        providerAccountId: "acct_1",
        webhookSecretsEncrypted: ["enc:s1"],
      });
      await tx.createConversation({
        id: "conv-a-1",
        tenant_id: "tenant-a",
        ndr_id: "NDR-1",
        awb: "AWB-1",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
    });

    const res = await resolveWebhookTenantAndConversation(
      { providerName: "web_chat", providerAccountId: "acct_1", tenantId: "tenant-a" },
      "pconv-1",
      {
        store,
        resolveConversationId: async ({ tenantId, providerConversationId }) =>
          tenantId === "tenant-a" && providerConversationId === "pconv-1" ? "conv-a-1" : null,
      }
    );
    assert.equal(res.ok, true);
    if (res.ok) {
      assert.equal(res.tenantId, "tenant-a");
      assert.equal(res.conversationId, "conv-a-1");
    }
  });

  it("rejects account disabled after authentication (closes disable race)", async () => {
    const store = new InMemoryConversationStore({ now: () => new Date(NOW_SECONDS * 1000) });
    await store.withTransaction(async (tx) => {
      await tx.createProviderAccountBinding({
        id: "b-route-dis",
        tenantId: "tenant-a",
        providerName: "web_chat",
        providerAccountId: "acct_1",
        webhookSecretsEncrypted: ["enc:s1"],
      });
      await tx.disableProviderAccountBinding({
        tenantId: "tenant-a",
        providerName: "web_chat",
        providerAccountId: "acct_1",
        disabledBy: "sec-admin",
      });
    });

    const res = await resolveWebhookTenantAndConversation(
      { providerName: "web_chat", providerAccountId: "acct_1", tenantId: "tenant-a" },
      "pconv-1",
      { store, resolveConversationId: async () => "conv-a-1" }
    );
    assert.deepEqual(res, { ok: false, status: 403, errorCode: "ACCOUNT_INACTIVE" });
  });

  it("rechecks account activity after the external conversation resolver returns", async () => {
    const store = new InMemoryConversationStore({ now: () => new Date(NOW_SECONDS * 1000) });
    await store.withTransaction(async (tx) => {
      await tx.createProviderAccountBinding({
        id: "b-route-race",
        tenantId: "tenant-a",
        providerName: "web_chat",
        providerAccountId: "acct_1",
        webhookSecretsEncrypted: ["enc:s1"],
      });
      await tx.createConversation({
        id: "conv-race-1",
        tenant_id: "tenant-a",
        ndr_id: "NDR-RACE-1",
        awb: "AWB-RACE-1",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
    });

    const res = await resolveWebhookTenantAndConversation(
      { providerName: "web_chat", providerAccountId: "acct_1", tenantId: "tenant-a" },
      "pconv-race-1",
      {
        store,
        resolveConversationId: async () => {
          // Simulate a security administrator disabling the account while the
          // external provider-conversation lookup is in progress.
          await store.withTransaction((tx) => tx.disableProviderAccountBinding({
            tenantId: "tenant-a",
            providerName: "web_chat",
            providerAccountId: "acct_1",
            disabledBy: "sec-admin-race",
          }));
          return "conv-race-1";
        },
      }
    );
    assert.deepEqual(res, { ok: false, status: 403, errorCode: "ACCOUNT_INACTIVE" });
  });

  it("rejects malformed provider conversation IDs before invoking the resolver", async () => {
    const store = new InMemoryConversationStore({ now: () => new Date(NOW_SECONDS * 1000) });
    let resolverCalls = 0;
    const invalidIds = [
      "",
      "   ",
      " leading-space",
      "trailing-space ",
      "line\nbreak",
      "nul\u0000byte",
      "c1\u0085control",
      "unpaired-\ud800-surrogate",
      "x".repeat(WEBHOOK_PROVIDER_CONVERSATION_ID_MAX_BYTES + 1),
      "é".repeat(129), // 258 UTF-8 bytes, despite only 129 JS characters
    ];

    for (const providerConversationId of invalidIds) {
      const res = await resolveWebhookTenantAndConversation(
        { providerName: "web_chat", providerAccountId: "acct_1", tenantId: "tenant-a" },
        providerConversationId,
        {
          store,
          resolveConversationId: async () => {
            resolverCalls += 1;
            return "conv-1";
          },
        }
      );
      assert.deepEqual(res, { ok: false, status: 400, errorCode: "INVALID_CONVERSATION_ID" });
    }
    assert.equal(resolverCalls, 0);
  });

  it("accepts bounded non-ASCII opaque provider conversation IDs without normalization", async () => {
    const store = new InMemoryConversationStore({ now: () => new Date(NOW_SECONDS * 1000) });
    await store.withTransaction(async (tx) => {
      await tx.createProviderAccountBinding({
        id: "b-route-unicode",
        tenantId: "tenant-a",
        providerName: "web_chat",
        providerAccountId: "acct_1",
        webhookSecretsEncrypted: ["enc:s1"],
      });
      await tx.createConversation({
        id: "conv-unicode-1",
        tenant_id: "tenant-a",
        ndr_id: "NDR-UNICODE-1",
        awb: "AWB-UNICODE-1",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
    });
    const opaqueId = "é".repeat(WEBHOOK_PROVIDER_CONVERSATION_ID_MAX_BYTES / 2);
    assert.equal(new TextEncoder().encode(opaqueId).byteLength, WEBHOOK_PROVIDER_CONVERSATION_ID_MAX_BYTES);
    const res = await resolveWebhookTenantAndConversation(
      { providerName: "web_chat", providerAccountId: "acct_1", tenantId: "tenant-a" },
      opaqueId,
      { store, resolveConversationId: async ({ providerConversationId }) =>
        providerConversationId === opaqueId ? "conv-unicode-1" : null },
    );
    assert.equal(res.ok, true);
    if (res.ok) assert.equal(res.providerConversationId, opaqueId);
  });

  it("rejects tenant mismatch, unknown conversation, and cross-tenant conversation", async () => {
    const store = new InMemoryConversationStore({ now: () => new Date(NOW_SECONDS * 1000) });
    await store.withTransaction(async (tx) => {
      await tx.createProviderAccountBinding({
        id: "b-route-x",
        tenantId: "tenant-a",
        providerName: "web_chat",
        providerAccountId: "acct_1",
        webhookSecretsEncrypted: ["enc:s1"],
      });
      await tx.createConversation({
        id: "conv-b-1",
        tenant_id: "tenant-b",
        ndr_id: "NDR-B1",
        awb: "AWB-B1",
        brand_id: "b2",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
    });

    const mismatch = await resolveWebhookTenantAndConversation(
      { providerName: "web_chat", providerAccountId: "acct_1", tenantId: "tenant-b" },
      "pconv-1",
      { store, resolveConversationId: async () => "conv-b-1" }
    );
    assert.deepEqual(mismatch, { ok: false, status: 403, errorCode: "TENANT_MISMATCH" });

    const unknown = await resolveWebhookTenantAndConversation(
      { providerName: "web_chat", providerAccountId: "acct_1", tenantId: "tenant-a" },
      "pconv-unknown",
      { store, resolveConversationId: async () => null }
    );
    assert.deepEqual(unknown, { ok: false, status: 404, errorCode: "CONVERSATION_NOT_FOUND" });

    const xTenant = await resolveWebhookTenantAndConversation(
      { providerName: "web_chat", providerAccountId: "acct_1", tenantId: "tenant-a" },
      "pconv-b",
      { store, resolveConversationId: async () => "conv-b-1" }
    );
    assert.deepEqual(xTenant, { ok: false, status: 404, errorCode: "CONVERSATION_NOT_FOUND" });
  });
});

describe("Stage 3D-4B-3 inbound persistence and synchronous STOP handling", () => {
  it("persists ordinary inbound, deduplicates retries, and detects integrity conflicts", async () => {
    const store = new InMemoryConversationStore({ now: () => new Date(NOW_SECONDS * 1000) });
    await store.withTransaction(async (tx) => {
      await tx.createProviderAccountBinding({
        id: "b-4b3-1",
        tenantId: "tenant-a",
        providerName: "web_chat",
        providerAccountId: "acct_1",
        webhookSecretsEncrypted: ["enc:s1"],
      });
      await tx.createConversation({
        id: "conv-4b3-1",
        tenant_id: "tenant-a",
        ndr_id: "NDR-4B3",
        awb: "AWB-4B3",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
    });

    const routing = {
      ok: true as const,
      providerName: "web_chat",
      providerAccountId: "acct_1",
      tenantId: "tenant-a",
      providerConversationId: "pconv-4b3-1",
      conversationId: "conv-4b3-1",
    };
    const deps = {
      store,
      encryptPayload: (s: string) => `enc:${s}`,
      optOutEmptyPayloadEncrypted: "enc:{}",
      optOutEmptyPayloadHash: CANONICAL_EMPTY_OPTOUT_SHA256,
    };

    const first = await persistInboundWebhookEvent(
      routing,
      {
        inboxEventId: "ib-4b3-1",
        canonicalEventId: "ev-4b3-1",
        messageId: "m-4b3-1",
        providerMessageId: "pm-4b3-1",
        plaintext: "Please deliver tomorrow",
        stopClassification: "none",
      },
      deps
    );
    assert.equal(first.ok, true);
    if (first.ok) assert.equal(first.outcome, "ingested");

    // Duplicate retry -> idempotent 200
    const dup = await persistInboundWebhookEvent(
      routing,
      {
        inboxEventId: "ib-4b3-dup",
        canonicalEventId: "ev-4b3-1",
        messageId: "m-4b3-dup",
        providerMessageId: "pm-4b3-1",
        plaintext: "Please deliver tomorrow",
        stopClassification: "none",
      },
      deps
    );
    assert.deepEqual(dup, { ok: true, status: 200, outcome: "duplicate_idempotent" });

    // Conflicting content for same canonical event -> 409 INTEGRITY_CONFLICT
    const conflict = await persistInboundWebhookEvent(
      routing,
      {
        inboxEventId: "ib-4b3-conf",
        canonicalEventId: "ev-4b3-1",
        messageId: "m-4b3-conf",
        providerMessageId: "pm-4b3-1",
        plaintext: "TAMPERED TEXT",
        stopClassification: "none",
      },
      deps
    );
    assert.equal(conflict.ok, false);
    if (!conflict.ok) {
      assert.equal(conflict.status, 409);
      assert.equal(conflict.errorCode, "INTEGRITY_CONFLICT");
      assert.ok(conflict.conflictId);
    }
  });

  it("synchronously executes explicit STOP before returning 200 and rejects account disabled after routing", async () => {
    const store = new InMemoryConversationStore({ now: () => new Date(NOW_SECONDS * 1000) });
    await store.withTransaction(async (tx) => {
      await tx.createProviderAccountBinding({
        id: "b-4b3-stop",
        tenantId: "tenant-a",
        providerName: "web_chat",
        providerAccountId: "acct_stop",
        webhookSecretsEncrypted: ["enc:s1"],
      });
      await tx.createConversation({
        id: "conv-4b3-stop",
        tenant_id: "tenant-a",
        ndr_id: "NDR-4B3-S",
        awb: "AWB-4B3-S",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
    });

    const routing = {
      ok: true as const,
      providerName: "web_chat",
      providerAccountId: "acct_stop",
      tenantId: "tenant-a",
      providerConversationId: "pconv-stop",
      conversationId: "conv-4b3-stop",
    };
    const deps = {
      store,
      encryptPayload: (s: string) => `enc:${s}`,
      optOutEmptyPayloadEncrypted: "enc:{}",
      optOutEmptyPayloadHash: CANONICAL_EMPTY_OPTOUT_SHA256,
    };

    const stopRes = await persistInboundWebhookEvent(
      routing,
      {
        inboxEventId: "ib-4b3-stop",
        canonicalEventId: "ev-4b3-stop",
        messageId: "m-4b3-stop",
        providerMessageId: "pm-4b3-stop",
        plaintext: "STOP",
        stopClassification: "explicit_stop",
      },
      deps
    );
    assert.equal(stopRes.ok, true);
    if (stopRes.ok && stopRes.outcome === "ingested") {
      assert.equal(stopRes.conversationState, "OPTED_OUT");
      assert.ok(stopRes.optOutOperationId);
    }

    // Disable account AFTER routing -> persistence rejects with 403 ACCOUNT_REJECTED
    await store.withTransaction((tx) =>
      tx.disableProviderAccountBinding({
        tenantId: "tenant-a",
        providerName: "web_chat",
        providerAccountId: "acct_stop",
        disabledBy: "sec-admin",
      })
    );
    const afterDisable = await persistInboundWebhookEvent(
      routing,
      {
        inboxEventId: "ib-4b3-disabled",
        canonicalEventId: "ev-4b3-disabled",
        messageId: "m-4b3-disabled",
        providerMessageId: "pm-4b3-disabled",
        plaintext: "hello",
        stopClassification: "none",
      },
      deps
    );
    assert.deepEqual(afterDisable, {
      ok: false,
      status: 403,
      errorCode: "ACCOUNT_REJECTED",
    });
  });
  it("synchronously applies ambiguous STOP as HUMAN_TAKEOVER without opt-out", async () => {
    const store = new InMemoryConversationStore({ now: () => new Date(NOW_SECONDS * 1000) });
    await store.withTransaction(async (tx) => {
      await tx.createProviderAccountBinding({
        id: "b-4b3-amb",
        tenantId: "tenant-a",
        providerName: "web_chat",
        providerAccountId: "acct_amb",
        webhookSecretsEncrypted: ["enc:s1"],
      });
      await tx.createConversation({
        id: "conv-4b3-amb",
        tenant_id: "tenant-a",
        ndr_id: "NDR-4B3-A",
        awb: "AWB-4B3-A",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.reserveReminderJob({
        id: "rem-4b3-amb",
        tenant_id: "tenant-a",
        conversation_id: "conv-4b3-amb",
        job_key: "jk-4b3-amb",
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        run_at: new Date(NOW_SECONDS * 1000).toISOString(),
      });
      await tx.appendMessage({
        id: "m-out-4b3-amb",
        tenant_id: "tenant-a",
        conversation_id: "conv-4b3-amb",
        direction: "outbound",
        provider_message_id: null,
        provider_name: "web_chat",
        raw_text_encrypted: "enc:reminder",
      });
      await tx.enqueueOutboxEvent({
        id: "ob-out-4b3-amb",
        tenant_id: "tenant-a",
        conversation_id: "conv-4b3-amb",
        kind: "outbound_message",
        operation_id: null,
        message_id: "m-out-4b3-amb",
        provider_idempotent: false,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: new Date(NOW_SECONDS * 1000).toISOString(),
      });
      await tx.createOperation({
        id: "op-4b3-amb",
        tenant_id: "tenant-a",
        conversation_id: "conv-4b3-amb",
        shipment_id: "AWB-4B3-A",
        action: "prepaid",
        idempotency_key: "k-4b3-amb",
        request_payload_encrypted: "enc:op",
        status: "pending",
        tms_verified: false,
        attempts: 0,
        last_error_code: null,
      });
      await tx.enqueueOutboxEvent({
        id: "ob-tms-4b3-amb",
        tenant_id: "tenant-a",
        conversation_id: "conv-4b3-amb",
        kind: "tms_operation",
        operation_id: "op-4b3-amb",
        message_id: null,
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: new Date(NOW_SECONDS * 1000).toISOString(),
      });
    });

    const routing = {
      ok: true as const,
      providerName: "web_chat",
      providerAccountId: "acct_amb",
      tenantId: "tenant-a",
      providerConversationId: "pconv-amb",
      conversationId: "conv-4b3-amb",
    };
    const result = await persistInboundWebhookEvent(
      routing,
      {
        inboxEventId: "ib-4b3-amb",
        canonicalEventId: "ev-4b3-amb",
        messageId: "m-4b3-amb",
        providerMessageId: "pm-4b3-amb",
        plaintext: "I might want to stop this",
        stopClassification: "ambiguous_stop",
      },
      {
        store,
        encryptPayload: (value) => `enc:${value}`,
        optOutEmptyPayloadEncrypted: "enc:{}",
      }
    );

    assert.equal(result.ok, true);
    if (result.ok && result.outcome === "ingested") {
      assert.equal(result.status, 200);
      assert.equal(result.conversationState, "HUMAN_TAKEOVER");
      assert.equal(result.optOutOperationId, null);
      assert.deepEqual(result.cancelledReminderIds, ["rem-4b3-amb"]);
      assert.deepEqual(result.cancelledOutboundMessageIds, ["m-out-4b3-amb"]);
    } else {
      assert.fail("ambiguous STOP should be synchronously ingested");
    }

    await store.withTransaction(async (tx) => {
      const conversation = await tx.loadConversation("tenant-a", "conv-4b3-amb");
      assert.equal(conversation?.state, "HUMAN_TAKEOVER");
      assert.equal(conversation?.ai_paused, true);
      const operations = await tx.listOperationsForConversation("tenant-a", "conv-4b3-amb");
      assert.equal(operations.filter((operation) => operation.action === "opt_out").length, 0);
      assert.equal((await tx.getOperation("tenant-a", "op-4b3-amb"))?.status, "cancelled");
      assert.equal((await tx.getOutboxById("tenant-a", "ob-tms-4b3-amb"))?.status, "cancelled");
      assert.equal((await tx.getMessageById("tenant-a", "m-out-4b3-amb"))?.delivery_status, "cancelled");
      assert.equal((await tx.getOutboxById("tenant-a", "ob-out-4b3-amb"))?.status, "cancelled");
    });
  });

  it("defaults explicit STOP to the canonical empty hash and rejects invalid hash configuration before persistence", async () => {
    const store = new InMemoryConversationStore({ now: () => new Date(NOW_SECONDS * 1000) });
    await store.withTransaction(async (tx) => {
      await tx.createProviderAccountBinding({
        id: "b-4b3-default-hash",
        tenantId: "tenant-a",
        providerName: "web_chat",
        providerAccountId: "acct_hash",
        webhookSecretsEncrypted: ["enc:s1"],
      });
      await tx.createConversation({
        id: "conv-4b3-hash",
        tenant_id: "tenant-a",
        ndr_id: "NDR-4B3-H",
        awb: "AWB-4B3-H",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
    });

    const routing = {
      ok: true as const,
      providerName: "web_chat",
      providerAccountId: "acct_hash",
      tenantId: "tenant-a",
      providerConversationId: "pconv-hash",
      conversationId: "conv-4b3-hash",
    };
    const baseEvent = {
      canonicalEventId: "ev-4b3-hash",
      providerMessageId: "pm-4b3-hash",
      plaintext: "STOP",
      stopClassification: "explicit_stop" as const,
    };
    const baseDeps = {
      store,
      encryptPayload: (value: string) => `enc:${value}`,
      optOutEmptyPayloadEncrypted: "enc:{}",
    };

    const invalid = await persistInboundWebhookEvent(
      routing,
      { ...baseEvent, inboxEventId: "ib-4b3-invalid-hash", messageId: "m-4b3-invalid-hash" },
      { ...baseDeps, optOutEmptyPayloadHash: "not-canonical" }
    );
    assert.deepEqual(invalid, {
      ok: false,
      status: 500,
      errorCode: "PERSISTENCE_ERROR",
    });

    const validDefault = await persistInboundWebhookEvent(
      routing,
      { ...baseEvent, inboxEventId: "ib-4b3-default-hash", messageId: "m-4b3-default-hash" },
      baseDeps
    );
    assert.equal(validDefault.ok, true);
    if (validDefault.ok && validDefault.outcome === "ingested") {
      assert.equal(validDefault.conversationState, "OPTED_OUT");
      assert.ok(validDefault.optOutOperationId);
    } else {
      assert.fail("explicit STOP with omitted hash should use the canonical default");
    }
  });
});

describe("Stage 3D-4B-4 end-to-end inbound web-chat webhook handler", () => {
  async function seedStore() {
    const store = new InMemoryConversationStore({ now: () => new Date(NOW_SECONDS * 1000) });
    await store.withTransaction(async (tx) => {
      await tx.createProviderAccountBinding({
        id: "b-4b4-1",
        tenantId: TENANT_ID,
        providerName: "web_chat",
        providerAccountId: ACCOUNT_ID,
        webhookSecretsEncrypted: ["enc:secret-current"],
      });
      await tx.createConversation({
        id: "conv-4b4-1",
        tenant_id: TENANT_ID,
        ndr_id: "NDR-4B4",
        awb: "AWB-4B4",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
    });
    return store;
  }

  function makeSignedRequest(payload: unknown | Uint8Array, signatureOverride?: string) {
    const body =
      payload instanceof Uint8Array
        ? payload
        : new TextEncoder().encode(JSON.stringify(payload));
    const signature =
      signatureOverride ?? sign("secret-current", String(NOW_SECONDS), ACCOUNT_ID, body);
    return makeRequest({ body, signature });
  }

  function makeDeps(
    store: InstanceType<typeof InMemoryConversationStore>,
    resolveConversationId?: (p: {
      tenantId: string;
      providerName: string;
      providerAccountId: string;
      providerConversationId: string;
    }) => Promise<string | null>
  ) {
    return {
      store,
      now: () => NOW_SECONDS * 1000,
      decryptSecret: (s: string) => s.replace(/^enc:/, ""),
      encryptPayload: (s: string) => `enc:${s}`,
      optOutEmptyPayloadEncrypted: "enc:{}",
      optOutEmptyPayloadHash: CANONICAL_EMPTY_OPTOUT_SHA256,
      resolveConversationId:
        resolveConversationId ??
        (async ({ tenantId, providerConversationId }) =>
          tenantId === TENANT_ID && providerConversationId === "pconv-4b4-1"
            ? "conv-4b4-1"
            : null),
    };
  }

  it("synchronously commits explicit STOP (case/whitespace variant) before returning 200", async () => {
    const store = await seedStore();
    const res = await handleInboundWebChatWebhook(
      makeSignedRequest({
        providerConversationId: "pconv-4b4-1",
        inboxEventId: "ib-4b4-stop",
        canonicalEventId: "ev-4b4-stop",
        messageId: "m-4b4-stop",
        providerMessageId: "pm-4b4-stop",
        text: "   sToP   ",
      }),
      makeDeps(store)
    );
    assert.equal(res.status, 200);
    assert.equal(res.body.outcome, "ingested");
    assert.equal(res.body.conversationState, "OPTED_OUT");
    assert.ok(res.body.optOutOperationId);

    const conv = await store.withTransaction((tx) => tx.loadConversation(TENANT_ID, "conv-4b4-1"));
    assert.equal(conv?.state, "OPTED_OUT");
    assert.equal(conv?.ai_paused, true);

    const dup = await handleInboundWebChatWebhook(
      makeSignedRequest({
        providerConversationId: "pconv-4b4-1",
        inboxEventId: "ib-4b4-stop-dup",
        canonicalEventId: "ev-4b4-stop",
        messageId: "m-4b4-stop-dup",
        providerMessageId: "pm-4b4-stop",
        text: "   sToP   ",
      }),
      makeDeps(store)
    );
    assert.equal(dup.status, 200);
    assert.equal(dup.body.outcome, "duplicate_idempotent");
    const ops = await store.withTransaction((tx) =>
      tx.listOperationsForConversation(TENANT_ID, "conv-4b4-1")
    );
    assert.equal(ops.filter((o) => o.action === "opt_out").length, 1);
  });

  it("synchronously commits ambiguous STOP as HUMAN_TAKEOVER with zero opt_out ops", async () => {
    const store = await seedStore();
    const res = await handleInboundWebChatWebhook(
      makeSignedRequest({
        providerConversationId: "pconv-4b4-1",
        inboxEventId: "ib-4b4-amb",
        canonicalEventId: "ev-4b4-amb",
        messageId: "m-4b4-amb",
        providerMessageId: "pm-4b4-amb",
        text: "I might want to stop this",
      }),
      makeDeps(store)
    );
    assert.equal(res.status, 200);
    assert.equal(res.body.conversationState, "HUMAN_TAKEOVER");
    assert.equal(res.body.optOutOperationId, null);
    const ops = await store.withTransaction((tx) =>
      tx.listOperationsForConversation(TENANT_ID, "conv-4b4-1")
    );
    assert.equal(ops.length, 0);
  });

  it("rejects malformed JSON and invalid UTF-8 with 400 without calling resolver", async () => {
    const store = await seedStore();
    let resolverCalls = 0;
    const deps = makeDeps(store, async () => {
      resolverCalls += 1;
      return "conv-4b4-1";
    });

    const badJson = await handleInboundWebChatWebhook(
      makeSignedRequest(new TextEncoder().encode("{not-json")),
      deps
    );
    assert.equal(badJson.status, 400);
    assert.equal(badJson.body.errorCode, "INVALID_JSON");

    const badUtf8 = await handleInboundWebChatWebhook(
      makeSignedRequest(new Uint8Array([0xff, 0xfe, 0xfd])),
      deps
    );
    assert.equal(badUtf8.status, 400);
    assert.equal(badUtf8.body.errorCode, "INVALID_UTF8");
    assert.equal(resolverCalls, 0);
  });

  it("ignores body tenant_id spoofing, rejects invalid signature, and flags tampered content", async () => {
    const store = await seedStore();
    let resolverCalls = 0;
    const deps = makeDeps(store, async ({ tenantId }) => {
      resolverCalls += 1;
      assert.equal(tenantId, TENANT_ID);
      return "conv-4b4-1";
    });

    const badSig = await handleInboundWebChatWebhook(
      makeSignedRequest(
        {
          tenant_id: "attacker-tenant",
          providerConversationId: "pconv-4b4-1",
          inboxEventId: "ib-4b4-badsig",
          canonicalEventId: "ev-4b4-badsig",
          messageId: "m-4b4-badsig",
          providerMessageId: "pm-4b4-badsig",
          text: "hello",
        },
        "0".repeat(64)
      ),
      deps
    );
    assert.equal(badSig.status, 401);
    assert.equal(resolverCalls, 0);

    const spoofed = await handleInboundWebChatWebhook(
      makeSignedRequest({
        tenant_id: "attacker-tenant",
        providerConversationId: "pconv-4b4-1",
        inboxEventId: "ib-4b4-spoof",
        canonicalEventId: "ev-4b4-spoof",
        messageId: "m-4b4-spoof",
        providerMessageId: "pm-4b4-spoof",
        text: "hello tomorrow",
      }),
      deps
    );
    assert.equal(spoofed.status, 200);
    assert.equal(spoofed.body.outcome, "ingested");
    assert.equal(resolverCalls, 1);

    const tampered = await handleInboundWebChatWebhook(
      makeSignedRequest({
        providerConversationId: "pconv-4b4-1",
        inboxEventId: "ib-4b4-tamper",
        canonicalEventId: "ev-4b4-spoof",
        messageId: "m-4b4-tamper",
        providerMessageId: "pm-4b4-spoof",
        text: "TAMPERED",
      }),
      deps
    );
    assert.equal(tampered.status, 409);
    assert.equal(tampered.body.errorCode, "INTEGRITY_CONFLICT");
    assert.ok(tampered.body.conflictId);
  });

  it("handles ordinary message end-to-end, cancelling eligible unsent reminders", async () => {
    const store = await seedStore();
    await store.withTransaction(async (tx) => {
      await tx.appendMessage({
        id: "m-out-4b4-rem",
        tenant_id: TENANT_ID,
        conversation_id: "conv-4b4-1",
        direction: "outbound",
        provider_message_id: null,
        provider_name: "web_chat",
        provider_account_id: ACCOUNT_ID,
        raw_text_encrypted: "enc:reminder",
      });
      await tx.enqueueOutboxEvent({
        id: "ob-4b4-rem",
        tenant_id: TENANT_ID,
        conversation_id: "conv-4b4-1",
        kind: "outbound_message",
        operation_id: null,
        message_id: "m-out-4b4-rem",
        provider_idempotent: false,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: new Date(NOW_SECONDS * 1000).toISOString(),
      });
      await tx.reserveReminderJob({
        id: "rem-4b4-1",
        tenant_id: TENANT_ID,
        conversation_id: "conv-4b4-1",
        job_key: "jk-4b4-1",
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        run_at: new Date(NOW_SECONDS * 1000).toISOString(),
      });
      await tx.linkReminderToOutbox({
        tenantId: TENANT_ID,
        reminderId: "rem-4b4-1",
        outboxEventId: "ob-4b4-rem",
      });
    });

    const res = await handleInboundWebChatWebhook(
      makeSignedRequest({
        providerConversationId: "pconv-4b4-1",
        inboxEventId: "ib-4b4-ord",
        canonicalEventId: "ev-4b4-ord",
        messageId: "m-4b4-ord",
        providerMessageId: "pm-4b4-ord",
        text: "Please deliver tomorrow morning",
      }),
      makeDeps(store)
    );
    assert.equal(res.status, 200);
    assert.equal(res.body.outcome, "ingested");
    assert.equal(res.body.conversationState, "AWAITING_CUSTOMER");
    assert.deepEqual(res.body.cancelledReminderIds, ["rem-4b4-1"]);
    assert.equal(res.body.optOutOperationId, null);

    await store.withTransaction(async (tx) => {
      assert.ok(await tx.loadInboxEvent(TENANT_ID, "ib-4b4-ord"));
      assert.equal((await tx.getMessageById(TENANT_ID, "m-4b4-ord"))?.direction, "inbound");
      assert.equal((await tx.getMessageById(TENANT_ID, "m-out-4b4-rem"))?.delivery_status, "cancelled");
    });
  });

  it("rejects account disabled between routing and persistence with 403 ACCOUNT_REJECTED", async () => {
    const store = await seedStore();
    let disabled = false;
    const baseDeps = makeDeps(store);
    const deps = {
      ...baseDeps,
      encryptPayload: async (s: string) => {
        if (!disabled) {
          disabled = true;
          await store.withTransaction((tx) =>
            tx.disableProviderAccountBinding({
              tenantId: TENANT_ID,
              providerName: "web_chat",
              providerAccountId: ACCOUNT_ID,
              disabledBy: "sec-admin",
            })
          );
        }
        return `enc:${s}`;
      },
    };

    const res = await handleInboundWebChatWebhook(
      makeSignedRequest({
        providerConversationId: "pconv-4b4-1",
        inboxEventId: "ib-4b4-race",
        canonicalEventId: "ev-4b4-race",
        messageId: "m-4b4-race",
        providerMessageId: "pm-4b4-race",
        text: "hello after disable",
      }),
      deps
    );
    assert.equal(res.status, 403);
    assert.equal(res.body.errorCode, "ACCOUNT_REJECTED");

    await store.withTransaction(async (tx) => {
      assert.equal(await tx.loadInboxEvent(TENANT_ID, "ib-4b4-race"), null);
      assert.equal(await tx.getMessageById(TENANT_ID, "m-4b4-race"), null);
    });
  });

  it("rejects JSON-escaped unpaired high/low surrogates and accepts valid surrogate pairs", async () => {
    const store = await seedStore();
    let resolverCalls = 0;
    const deps = makeDeps(store, async () => {
      resolverCalls += 1;
      return "conv-4b4-1";
    });
    const rawHigh =
      '{"providerConversationId":"pconv-4b4-1","inboxEventId":"ib-sur-hi","canonicalEventId":"ev-sur-hi","messageId":"m-sur-hi","providerMessageId":"pm-sur-hi","text":"\\uD800"}';
    const resHigh = await handleInboundWebChatWebhook(
      makeSignedRequest(new TextEncoder().encode(rawHigh)),
      deps
    );
    assert.equal(resHigh.status, 400);
    assert.equal(resHigh.body.errorCode, "INVALID_EVENT");

    const rawLow =
      '{"providerConversationId":"pconv-4b4-1","inboxEventId":"ib-sur-lo","canonicalEventId":"ev-sur-lo","messageId":"m-sur-lo","providerMessageId":"pm-sur-lo","text":"\\uDC00"}';
    const resLow = await handleInboundWebChatWebhook(
      makeSignedRequest(new TextEncoder().encode(rawLow)),
      deps
    );
    assert.equal(resLow.status, 400);
    assert.equal(resLow.body.errorCode, "INVALID_EVENT");
    assert.equal(resolverCalls, 0);

    // Valid surrogate pair (emoji) must be accepted and processed normally
    const rawValid =
      '{"providerConversationId":"pconv-4b4-1","inboxEventId":"ib-sur-ok","canonicalEventId":"ev-sur-ok","messageId":"m-sur-ok","providerMessageId":"pm-sur-ok","text":"Deliver tomorrow \\uD83D\\uDE00"}';
    const resValid = await handleInboundWebChatWebhook(
      makeSignedRequest(new TextEncoder().encode(rawValid)),
      deps
    );
    assert.equal(resValid.status, 200);
    assert.equal(resValid.body.outcome, "ingested");
    assert.equal(resolverCalls, 1);
  });

  it("passes exact mandatory EncryptPayloadContext for both message and inbox_event records", async () => {
    const store = await seedStore();
    const captured: Array<{
      plaintext: string;
      context: { tenantId: string; table: string; column: string; recordId: string };
    }> = [];
    const baseDeps = makeDeps(store, async () => "conv-4b4-1");
    const deps = {
      ...baseDeps,
      encryptPayload: (
        plaintext: string,
        context: { tenantId: string; table: "inbox_events" | "messages"; column: "event_payload_encrypted" | "raw_text_encrypted"; recordId: string }
      ) => {
        captured.push({ plaintext, context });
        return `enc:${context.table}:${context.column}:${context.recordId}`;
      },
    };

    const raw = JSON.stringify({
      providerConversationId: "pconv-4b4-1",
      inboxEventId: "ib-unique-ctx-42",
      canonicalEventId: "ce-unique-ctx-42",
      messageId: "msg-unique-ctx-77",
      providerMessageId: "pm-unique-ctx-77",
      text: "Deliver tomorrow please",
    });
    const res = await handleInboundWebChatWebhook(
      makeSignedRequest(new TextEncoder().encode(raw)),
      deps
    );
    assert.equal(res.status, 200);
    assert.equal(res.body.outcome, "ingested");
    assert.equal(captured.length, 2);

    const msgCall = captured.find((c) => c.context.table === "messages");
    const inboxCall = captured.find((c) => c.context.table === "inbox_events");
    assert.ok(msgCall, "expected encryptPayload call for messages");
    assert.ok(inboxCall, "expected encryptPayload call for inbox_events");

    assert.deepEqual(msgCall.context, {
      tenantId: TENANT_ID,
      table: "messages",
      column: "raw_text_encrypted",
      recordId: "msg-unique-ctx-77",
    });
    assert.deepEqual(inboxCall.context, {
      tenantId: TENANT_ID,
      table: "inbox_events",
      column: "event_payload_encrypted",
      recordId: "ib-unique-ctx-42",
    });
  });
});
