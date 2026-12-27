import { describe, it } from "node:test";
import assert from "node:assert/strict";
import nodeModule from "node:module";
import crypto from "node:crypto";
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
      const target = path.join(SRC_ROOT, `${specifier.slice(2)}.ts`);
      return { url: pathToFileURL(target).href, shortCircuit: true };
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

const { handleCreateEvalConversation, handleEvalConversationMessage } = await import(
  "./handlers"
);
const { InMemoryConversationStore } = await import("../agent/store.memory");
const { InMemoryBrandConfigStore } = await import("../agent/brand-config");
const { encryptAead, decryptAead } = await import("../crypto/aead");
const { TmsApiError } = await import("../tms/client");
import type { TmsClient } from "../tms/client";
const { deriveIdempotencyKey } = await import("../agent/action-preparation");

const TENANT_ID = "tenant-eval-1";
const TENANT_TMS_KEY = "tms-sandbox-key-expected-999";
const TEST_KEYRING = {
  activeKeyId: "k1",
  keys: new Map([["k1", Buffer.alloc(32, 0x37)]]),
};

function makeFakeNow() {
  // Monday 2026-12-28 04:00:00Z = 09:30 IST (so day_offset=1 is Tuesday 2026-12-29, valid slot)
  let ms = Date.parse("2026-12-28T04:00:00.000Z");
  return {
    now: () => new Date(ms),
    advance: (deltaMs: number) => {
      ms += deltaMs;
    },
  };
}

function makeServices(opts: {
  store: InstanceType<typeof InMemoryConversationStore>;
  ndrs?: Array<{
    ndr_id: string;
    awb: string;
    brand: string;
    reason_code: string;
    courier_remark: string;
    attempt_no: number;
    attempted_at: string;
    payment_mode: string;
    cod_amount: number;
    customer: { name: string; phone: string; preferred_language: string };
    address: { line1: string; city: string; pincode: string };
    items: Array<{ sku: string; name: string; qty: number }>;
  }>;
  llmResponses: Array<Record<string, unknown>>;
  onPostReattempt?: (
    awb: string,
    payload: unknown,
    idempotencyKey: string
  ) => Promise<unknown>;
  onGetShipment?: (awb: string) => Promise<unknown>;
  onListAllNdrs?: () => void;
  onCheckPincode?: (pincode: string) => Promise<Record<string, unknown>>;
  onPostAddressUpdate?: (awb: string, payload: unknown, idempotencyKey: string) => Promise<unknown>;
  onPostRto?: (awb: string, payload: unknown, idempotencyKey: string) => Promise<unknown>;
  onPostOptOut?: (awb: string, payload: unknown, idempotencyKey: string) => Promise<unknown>;
  brandConfigStore?: InstanceType<typeof InMemoryBrandConfigStore>;
  onEncryptInbox?: (tenantId: string, recordId: string, ciphertext: string) => void;
  clock: () => Date;
  llmConfig?: { apiKey?: string; baseUrl?: string; model?: string };
  omitLlmProvider?: boolean;
}) {
  const postCalls: Array<{
    action?: string;
    awb: string;
    payload: unknown;
    idempotencyKey: string;
  }> = [];
  const getCalls: string[] = [];
  const pincodeCalls: string[] = [];
  let llmIdx = 0;

  const tmsWorkerClient = {
    postReattempt: async (
      awb: string,
      payload: unknown,
      writeOpts: { idempotencyKey: string }
    ) => {
      postCalls.push({ action: "reattempt", awb, payload, idempotencyKey: writeOpts.idempotencyKey });
      if (opts.onPostReattempt) {
        return opts.onPostReattempt(awb, payload, writeOpts.idempotencyKey);
      }
      return { ok: true };
    },
    postAddressUpdate: async (
      awb: string,
      payload: unknown,
      writeOpts: { idempotencyKey: string }
    ) => {
      postCalls.push({ action: "address_update", awb, payload, idempotencyKey: writeOpts.idempotencyKey });
      if (opts.onPostAddressUpdate) {
        return opts.onPostAddressUpdate(awb, payload, writeOpts.idempotencyKey);
      }
      return { ok: true };
    },
    postRto: async (
      awb: string,
      payload: unknown,
      writeOpts: { idempotencyKey: string }
    ) => {
      postCalls.push({ action: "rto", awb, payload, idempotencyKey: writeOpts.idempotencyKey });
      if (opts.onPostRto) {
        return opts.onPostRto(awb, payload, writeOpts.idempotencyKey);
      }
      return { ok: true };
    },
    postOptOut: async (
      awb: string,
      payload: unknown,
      writeOpts: { idempotencyKey: string }
    ) => {
      postCalls.push({ action: "opt_out", awb, payload, idempotencyKey: writeOpts.idempotencyKey });
      if (opts.onPostOptOut) {
        return opts.onPostOptOut(awb, payload, writeOpts.idempotencyKey);
      }
      return { ok: true };
    },
    getShipment: async (awb: string) => {
      getCalls.push(awb);
      if (opts.onGetShipment) return opts.onGetShipment(awb);
      return {
        awb,
        status: "reattempt_scheduled",
        reattempt_date: "2026-12-29",
        reattempt_slot: "morning",
      };
    },
  } as unknown as TmsClient;

  const services = {
    tenantId: TENANT_ID,
    tmsApiKey: TENANT_TMS_KEY,
    tms: {
      listAllNdrs: async () => {
        opts.onListAllNdrs?.();
        return opts.ndrs ?? [];
      },
      checkPincodeServiceability: async (pincode: string) => {
        pincodeCalls.push(pincode);
        if (opts.onCheckPincode) return opts.onCheckPincode(pincode);
        return { pincode, serviceable: true, version: "v1" };
      },
    },
    tmsWorkerClient,
    store: opts.store,
    ...(opts.brandConfigStore ? { brandConfigStore: opts.brandConfigStore } : {}),
    workerId: "eval-worker-1",
    llmConfig: opts.llmConfig ?? {
      apiKey: "test-llm-key",
      baseUrl: "https://llm.example/v1",
      model: "test-model",
    },
    ...(opts.omitLlmProvider
      ? {}
      : {
          llmProvider: {
            completeJson: async () => {
              const next =
                opts.llmResponses[Math.min(llmIdx, opts.llmResponses.length - 1)];
              llmIdx += 1;
              return { ok: true as const, rawText: JSON.stringify(next) };
            },
          },
        }),
    encryptInboxPayload: (tenantId: string, recordId: string, plaintext: string) => {
      const ct = encryptAead(
        plaintext,
        {
          tenantId,
          table: "inbox_events",
          column: "event_payload_encrypted",
          recordId,
        },
        TEST_KEYRING
      );
      opts.onEncryptInbox?.(tenantId, recordId, ct);
      return ct;
    },
    encryptMessageText: (tenantId: string, messageId: string, plaintext: string) =>
      encryptAead(
        plaintext,
        {
          tenantId,
          table: "messages",
          column: "raw_text_encrypted",
          recordId: messageId,
        },
        TEST_KEYRING
      ),
    encryptOperationPayload: (
      tenantId: string,
      authorizationId: string,
      plaintext: string
    ) =>
      encryptAead(
        plaintext,
        {
          tenantId,
          table: "operations",
          column: "request_payload_encrypted",
          recordId: authorizationId,
        },
        TEST_KEYRING
      ),
    decryptOperationPayload: (
      tenantId: string,
      authorizationId: string,
      ciphertext: string
    ) =>
      decryptAead(
        ciphertext,
        {
          tenantId,
          table: "operations",
          column: "request_payload_encrypted",
          recordId: authorizationId,
        },
        TEST_KEYRING
      ),
    now: opts.clock,
  };

  return { services, postCalls, getCalls, pincodeCalls };
}

function makeNdr(awb: string, ndrId: string, reasonCode = "CUSTOMER_UNAVAILABLE") {
  return {
    ndr_id: ndrId,
    awb,
    brand: "AcmeBrand",
    reason_code: reasonCode,
    courier_remark: "Door locked",
    attempt_no: 1,
    attempted_at: "2026-12-28T03:00:00Z",
    payment_mode: "cod",
    cod_amount: 499,
    customer: { name: "Test Buyer", phone: "9876543210", preferred_language: "en" },
    address: { line1: "12 MG Road", city: "Pune", pincode: "411001" },
    items: [{ sku: "SKU1", name: "Shoes", qty: 1 }],
  };
}

function postJson(url: string, body: unknown, headers: Record<string, string> = {}) {
  return new Request(url, {
    method: "POST",
    headers: { "content-type": "application/json", ...headers },
    body: JSON.stringify(body),
  });
}

function reattemptLlmResponse() {
  return {
    language: "en",
    language_confidence: 0.95,
    intent: "reattempt",
    intent_confidence: 0.95,
    entities: { day_offset: 1, slot: "morning" },
    entity_confidence: 0.9,
  };
}

function confirmYesLlmResponse() {
  return {
    language: "en",
    language_confidence: 0.95,
    intent: "confirm_yes",
    intent_confidence: 0.95,
    entities: {},
    entity_confidence: 0.9,
  };
}

describe("Evaluation API route-level integration", () => {
  it("rejects both routes with 403 when EVAL_ENDPOINTS_ENABLED is false", async () => {
    const clk = makeFakeNow();
    const store = new InMemoryConversationStore({ now: clk.now });
    const { services } = makeServices({ store, llmResponses: [], clock: clk.now });

    const r1 = await handleCreateEvalConversation(
      postJson("http://localhost/api/eval/conversations", {
        awb: "AWB-OFF",
        tms_api_key: TENANT_TMS_KEY,
      }),
      () => services,
      false
    );
    assert.equal(r1.status, 403);

    const r2 = await handleEvalConversationMessage(
      postJson("http://localhost/api/eval/conversations/c1/messages", { text: "Hi" }),
      "c1",
      () => services,
      false
    );
    assert.equal(r2.status, 403);
  });

  it("rejects mismatched TMS API key with 403 without calling TMS or leaking the key", async () => {
    const clk = makeFakeNow();
    const store = new InMemoryConversationStore({ now: clk.now });
    let listCalls = 0;
    const { services } = makeServices({
      store,
      ndrs: [makeNdr("AWB-1", "NDR-1")],
      llmResponses: [],
      onListAllNdrs: () => {
        listCalls += 1;
      },
      clock: clk.now,
    });

    const wrongKey = "wrong-tenant-secret-xyz";
    const res = await handleCreateEvalConversation(
      postJson("http://localhost/api/eval/conversations", {
        awb: "AWB-1",
        tms_api_key: wrongKey,
      }),
      () => services,
      true
    );
    assert.equal(res.status, 403);
    assert.equal(listCalls, 0);
    assert.equal(JSON.stringify(res.body).includes(wrongKey), false);
    assert.equal(JSON.stringify(res.body).includes(TENANT_TMS_KEY), false);
  });

  it("matches exact AWB from paginated listAllNdrs and fails closed on missing (404) or ambiguous (409) NDRs", async () => {
    const clk = makeFakeNow();
    const store = new InMemoryConversationStore({ now: clk.now });
    const { services } = makeServices({
      store,
      ndrs: [
        makeNdr("AWB-WRONG", "NDR-WRONG", "INCORRECT_ADDRESS"),
        makeNdr("AWB-TARGET", "NDR-TARGET", "CUSTOMER_UNAVAILABLE"),
        makeNdr("AWB-DUP", "NDR-DUP-1"),
        makeNdr("AWB-DUP", "NDR-DUP-2"),
      ],
      llmResponses: [],
      clock: clk.now,
    });

    // Must skip data[0] (AWB-WRONG) and pick exact match AWB-TARGET
    const ok = await handleCreateEvalConversation(
      postJson("http://localhost/api/eval/conversations", {
        awb: "AWB-TARGET",
        tms_api_key: TENANT_TMS_KEY,
      }),
      () => services,
      true
    );
    assert.equal(ok.status, 200);
    const convId = ok.body.conversation_id as string;
    const conv = await store.withTransaction((tx) =>
      tx.loadConversation(TENANT_ID, convId)
    );
    assert.equal(conv?.awb, "AWB-TARGET");
    assert.equal(conv?.ndr_id, "NDR-TARGET");
    assert.equal(conv?.brand_id, "AcmeBrand");

    // Missing AWB -> 404
    const miss = await handleCreateEvalConversation(
      postJson("http://localhost/api/eval/conversations", {
        awb: "AWB-MISSING",
        tms_api_key: TENANT_TMS_KEY,
      }),
      () => services,
      true
    );
    assert.equal(miss.status, 404);

    // Multiple open NDRs for same AWB -> 409 ambiguous
    const dup = await handleCreateEvalConversation(
      postJson("http://localhost/api/eval/conversations", {
        awb: "AWB-DUP",
        tms_api_key: TENANT_TMS_KEY,
      }),
      () => services,
      true
    );
    assert.equal(dup.status, 409);
  });

  it("runs exact-operation reattempt end-to-end while leaving unrelated pending op and recon job untouched", async () => {
    const clk = makeFakeNow();
    const store = new InMemoryConversationStore({ now: clk.now });
    const { services, postCalls, getCalls } = makeServices({
      store,
      ndrs: [makeNdr("AWB-E2E", "NDR-E2E", "CUSTOMER_UNAVAILABLE")],
      llmResponses: [reattemptLlmResponse(), confirmYesLlmResponse()],
      clock: clk.now,
    });

    // Seed an unrelated earlier pending operation + outbox + recon job for the SAME tenant
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "conv-other",
        tenant_id: TENANT_ID,
        ndr_id: "NDR-OTHER",
        awb: "AWB-OTHER",
        brand_id: "OtherBrand",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CONFIRMATION",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.createOperation({
        id: "op-unrelated",
        tenant_id: TENANT_ID,
        conversation_id: "conv-other",
        shipment_id: "AWB-OTHER",
        action: "reattempt",
        idempotency_key: "idem-unrelated",
        canonical_schema_version: "tms-payload-v1",
        request_payload_encrypted: "enc:unrelated",
        status: "pending",
        disposition: "none",
        suppressed_by_withdrawal: false,
        first_dispatch_intent_at: null,
        verification_status: "unverified",
        tms_verified: false,
        attempts: 0,
        last_error_code: null,
        next_action_at: null,
      });
      await tx.enqueueOutboxEvent({
        id: "ob-unrelated",
        tenant_id: TENANT_ID,
        conversation_id: "conv-other",
        kind: "tms_operation",
        operation_id: "op-unrelated",
        message_id: null,
        provider_idempotent: true,
        status: "pending",
        max_attempts: 5,
        next_run_at: new Date(clk.now().getTime() - 60_000).toISOString(),
        last_error_code: null,
        dispatch_metadata: {},
      });
      await tx.enqueueReconciliationJob({
        id: "rj-unrelated",
        tenantId: TENANT_ID,
        conversationId: "conv-other",
        operationId: "op-unrelated",
        sourceAttemptId: null,
        sourceKey: "src-unrelated",
      });
    });

    // 1. Start NDR conversation
    const startRes = await handleCreateEvalConversation(
      postJson("http://localhost/api/eval/conversations", {
        awb: "AWB-E2E",
        tms_api_key: TENANT_TMS_KEY,
      }),
      () => services,
      true
    );
    assert.equal(startRes.status, 200);
    const convId = startRes.body.conversation_id as string;

    // 2. Customer proposes reattempt date + slot
    const turn1 = await handleEvalConversationMessage(
      postJson(`http://localhost/api/eval/conversations/${convId}/messages`, {
        message_id: "m-e2e-1",
        text: "Please deliver tomorrow between 10am and 2pm",
      }),
      convId,
      () => services,
      true
    );
    assert.equal(turn1.status, 200);
    assert.equal(postCalls.length, 0);
    assert.match(String((turn1.body.messages as Array<{ text: string }>)[0].text), /confirm/i);

    // 3. Customer replies YES -> confirms -> prepares -> executes -> reconciles
    clk.advance(1000);
    const turn2 = await handleEvalConversationMessage(
      postJson(`http://localhost/api/eval/conversations/${convId}/messages`, {
        message_id: "m-e2e-2",
        text: "Yes",
      }),
      convId,
      () => services,
      true
    );
    assert.equal(turn2.status, 200);
    const reply2 = String((turn2.body.messages as Array<{ text: string }>)[0].text);

    // Exactly ONE TMS POST call, targeting AWB-E2E (NOT AWB-OTHER) with canonical { date, slot }
    assert.equal(postCalls.length, 1);
    assert.equal(postCalls[0].awb, "AWB-E2E");
    assert.deepEqual(postCalls[0].payload, {
      date: "2026-12-29",
      slot: "morning",
    });

    // Exactly ONE GET read-back, targeting AWB-E2E
    assert.equal(getCalls.length, 1);
    assert.equal(getCalls[0], "AWB-E2E");

    // Verify persisted operation idempotency key derives strictly from its authorization_id
    const ops = await store.withTransaction((tx) =>
      tx.listOperationsForConversation(TENANT_ID, convId)
    );
    assert.equal(ops.length, 1);
    assert.equal(postCalls[0].idempotencyKey, deriveIdempotencyKey(ops[0].authorization_id!));
    assert.equal(reply2.includes(ops[0].id), true);
    // Sandbox audit fails closed: must NOT falsely claim verified_applied
    assert.equal(reply2.includes("not yet verified"), true);

    // Unrelated op and recon job MUST remain untouched
    const unrelatedOp = await store.withTransaction((tx) =>
      tx.getOperation(TENANT_ID, "op-unrelated")
    );
    assert.equal(unrelatedOp?.status, "pending");
    const unrelatedJob = await store.withTransaction((tx) =>
      tx.getReconciliationJob(TENANT_ID, "rj-unrelated")
    );
    assert.equal(unrelatedJob?.status, "verification_pending");

    // 4. Duplicate retry of turn 2 with same message_id -> deduplicated, zero extra TMS calls
    const turn2Dup = await handleEvalConversationMessage(
      postJson(`http://localhost/api/eval/conversations/${convId}/messages`, {
        message_id: "m-e2e-2",
        text: "Yes",
      }),
      convId,
      () => services,
      true
    );
    assert.equal(turn2Dup.status, 200);
    assert.equal(turn2Dup.body.deduplicated, true);
    assert.equal(postCalls.length, 1);
  });

  it("handles lost TMS response / timeout as unknown, runs targeted read-back, and never sends a duplicate POST", async () => {
    const clk = makeFakeNow();
    const store = new InMemoryConversationStore({ now: clk.now });
    const { services, postCalls, getCalls } = makeServices({
      store,
      ndrs: [makeNdr("AWB-TIMEOUT", "NDR-TIMEOUT", "CUSTOMER_UNAVAILABLE")],
      llmResponses: [reattemptLlmResponse(), confirmYesLlmResponse()],
      onPostReattempt: async () => {
        throw new TmsApiError({
          message: "Simulated lost response timeout",
          status: 504,
          code: "TIMEOUT",
        });
      },
      onGetShipment: async (awb) => ({ awb, status: "in_transit" }),
      clock: clk.now,
    });

    const startRes = await handleCreateEvalConversation(
      postJson("http://localhost/api/eval/conversations", {
        awb: "AWB-TIMEOUT",
        tms_api_key: TENANT_TMS_KEY,
      }),
      () => services,
      true
    );
    const convId = startRes.body.conversation_id as string;

    await handleEvalConversationMessage(
      postJson(`http://localhost/api/eval/conversations/${convId}/messages`, {
        message_id: "m-to-1",
        text: "Deliver tomorrow 10am-2pm",
      }),
      convId,
      () => services,
      true
    );

    clk.advance(1000);
    const turn2 = await handleEvalConversationMessage(
      postJson(`http://localhost/api/eval/conversations/${convId}/messages`, {
        message_id: "m-to-2",
        text: "Yes",
      }),
      convId,
      () => services,
      true
    );
    assert.equal(turn2.status, 200);
    assert.equal(postCalls.length, 1);
    assert.equal(getCalls.length, 1);
    assert.equal(getCalls[0], "AWB-TIMEOUT");

    const reply = String((turn2.body.messages as Array<{ text: string }>)[0].text);
    assert.equal(reply.includes("unknown_needs_reconciliation"), true);
    assert.equal(reply.includes("has been applied and verified"), false);

    const ops = await store.withTransaction((tx) =>
      tx.listOperationsForConversation(TENANT_ID, convId)
    );
    assert.equal(ops.length, 1);
    assert.equal(ops[0].tms_verified, false);
  });

  it("handles missing LLM configuration honestly without claiming success", async () => {
    const clk = makeFakeNow();
    const store = new InMemoryConversationStore({ now: clk.now });
    const { services, postCalls } = makeServices({
      store,
      ndrs: [makeNdr("AWB-NOLLM", "NDR-NOLLM")],
      llmResponses: [],
      llmConfig: { apiKey: undefined, baseUrl: undefined, model: undefined },
      omitLlmProvider: true,
      clock: clk.now,
    });

    const startRes = await handleCreateEvalConversation(
      postJson("http://localhost/api/eval/conversations", {
        awb: "AWB-NOLLM",
        tms_api_key: TENANT_TMS_KEY,
      }),
      () => services,
      true
    );
    assert.equal(startRes.status, 200);
    const convId = startRes.body.conversation_id as string;

    const msgRes = await handleEvalConversationMessage(
      postJson(`http://localhost/api/eval/conversations/${convId}/messages`, {
        message_id: "m-nollm-1",
        text: "Please deliver tomorrow",
      }),
      convId,
      () => services,
      true
    );
    assert.equal(msgRes.status, 200);
    assert.equal(postCalls.length, 0);
    const reply = String((msgRes.body.messages as Array<{ text: string }>)[0].text);
    assert.equal(reply.includes("has been applied and verified"), false);
  });

  it("rejects unknown NDR reason codes with 422 without creating a conversation", async () => {
    const clk = makeFakeNow();
    const store = new InMemoryConversationStore({ now: clk.now });
    const { services, postCalls } = makeServices({
      store,
      ndrs: [makeNdr("AWB-UNKNOWN-RC", "NDR-UNKNOWN-RC", "MYSTERY_REASON_XYZ")],
      llmResponses: [],
      clock: clk.now,
    });

    let txCalls = 0;
    const res = await handleCreateEvalConversation(
      postJson("http://localhost/api/eval/conversations", {
        awb: "AWB-UNKNOWN-RC",
        tms_api_key: TENANT_TMS_KEY,
      }),
      () => {
        const orig = store.withTransaction.bind(store);
        services.store = Object.assign(Object.create(Object.getPrototypeOf(store)), store, {
          withTransaction: (...args: Parameters<typeof orig>) => {
            txCalls += 1;
            return orig(...args);
          },
        });
        return services;
      },
      true
    );
    assert.equal(res.status, 422);
    assert.equal(txCalls, 0);
    assert.equal(res.body.conversation_id, undefined);
    assert.equal(postCalls.length, 0);

    // Ensure no inbox event was created for NDR-UNKNOWN-RC (fresh insert succeeds as inserted=true)
    const freshInsert = await store.withTransaction((tx) =>
      tx.insertInboxEvent({
        id: "probe-unknown-rc",
        tenant_id: TENANT_ID,
        conversation_id: null,
        source: "tms_poll",
        event_type: "ndr_event",
        canonical_event_id: "NDR-UNKNOWN-RC",
        payload_hash: "probe-hash",
        event_payload_encrypted: "enc:probe",
        received_at: clk.now().toISOString(),
      })
    );
    assert.equal(freshInsert.inserted, true);
  });

  it("accepts { text } without message_id, rejects blank explicit IDs, and deduplicates Idempotency-Key header retries", async () => {
    const clk = makeFakeNow();
    const store = new InMemoryConversationStore({ now: clk.now });
    const { services, postCalls } = makeServices({
      store,
      ndrs: [makeNdr("AWB-IDEM", "NDR-IDEM", "CUSTOMER_UNAVAILABLE")],
      llmResponses: [reattemptLlmResponse(), confirmYesLlmResponse()],
      clock: clk.now,
    });

    const startRes = await handleCreateEvalConversation(
      postJson("http://localhost/api/eval/conversations", {
        awb: "AWB-IDEM",
        tms_api_key: TENANT_TMS_KEY,
      }),
      () => services,
      true
    );
    assert.equal(startRes.status, 200);
    const convId = startRes.body.conversation_id as string;

    // Omitted ID -> accepted per official { text } evaluator contract (generates server-side ID)
    const missing = await handleEvalConversationMessage(
      postJson(`http://localhost/api/eval/conversations/${convId}/messages`, {
        text: "Hello, what options do I have?",
      }),
      convId,
      () => services,
      true
    );
    assert.equal(missing.status, 200);
    assert.ok(Array.isArray(missing.body.messages));
    assert.equal((missing.body.messages as Array<{ text: string }>).length, 1);
    assert.equal(postCalls.length, 0);

    // Explicitly passed whitespace-only header -> still rejected with 400
    const blankHeader = await handleEvalConversationMessage(
      postJson(
        `http://localhost/api/eval/conversations/${convId}/messages`,
        { text: "Please deliver tomorrow morning" },
        { "idempotency-key": "   " }
      ),
      convId,
      () => services,
      true
    );
    assert.equal(blankHeader.status, 400);

    // Valid Idempotency-Key header -> turn 1 succeeds
    const turn1 = await handleEvalConversationMessage(
      postJson(
        `http://localhost/api/eval/conversations/${convId}/messages`,
        { text: "Please deliver tomorrow morning" },
        { "idempotency-key": "hdr-idem-1" }
      ),
      convId,
      () => services,
      true
    );
    assert.equal(turn1.status, 200);

    // Turn 2 YES via Idempotency-Key header -> executes once
    clk.advance(1000);
    const turn2 = await handleEvalConversationMessage(
      postJson(
        `http://localhost/api/eval/conversations/${convId}/messages`,
        { text: "Yes" },
        { "idempotency-key": "hdr-idem-2" }
      ),
      convId,
      () => services,
      true
    );
    assert.equal(turn2.status, 200);
    assert.equal(postCalls.length, 1);

    // Retry exact same turn 2 with same Idempotency-Key header -> deduplicated, still 1 POST
    clk.advance(1000);
    const turn2Retry = await handleEvalConversationMessage(
      postJson(
        `http://localhost/api/eval/conversations/${convId}/messages`,
        { text: "Yes" },
        { "idempotency-key": "hdr-idem-2" }
      ),
      convId,
      () => services,
      true
    );
    assert.equal(turn2Retry.status, 200);
    assert.equal(turn2Retry.body.deduplicated, true);
    assert.equal(postCalls.length, 1);

    const ops = await store.withTransaction((tx) =>
      tx.listOperationsForConversation(TENANT_ID, convId)
    );
    assert.equal(ops.length, 1);
  });

  it("uses customer.preferred_language for initial outreach (en, hi, hinglish, ta) with English fallback and persists identical text", async () => {
    const cases: Array<{
      awb: string;
      ndrId: string;
      rawLang: string;
      expectedLang: string;
      expectedSubstring: string;
    }> = [
      {
        awb: "AWB-LANG-EN",
        ndrId: "NDR-LANG-EN",
        rawLang: "en",
        expectedLang: "en",
        expectedSubstring: "Hi! Delivery of your shipment AWB-LANG-EN",
      },
      {
        awb: "AWB-LANG-HI",
        ndrId: "NDR-LANG-HI",
        rawLang: "hi",
        expectedLang: "hi",
        expectedSubstring: "नमस्ते! आपके पार्सल AWB-LANG-HI",
      },
      {
        awb: "AWB-LANG-HINGLISH",
        ndrId: "NDR-LANG-HINGLISH",
        rawLang: "hinglish",
        expectedLang: "hinglish",
        expectedSubstring: "Namaste! Aapke shipment AWB-LANG-HINGLISH",
      },
      {
        awb: "AWB-LANG-TA",
        ndrId: "NDR-LANG-TA",
        rawLang: "ta",
        expectedLang: "ta",
        expectedSubstring: "வணக்கம்! உங்களை தொடர்பு",
      },
      {
        awb: "AWB-LANG-FALLBACK",
        ndrId: "NDR-LANG-FALLBACK",
        rawLang: "fr",
        expectedLang: "en",
        expectedSubstring: "Hi! Delivery of your shipment AWB-LANG-FALLBACK",
      },
      {
        awb: "AWB-LANG-EMPTY",
        ndrId: "NDR-LANG-EMPTY",
        rawLang: "",
        expectedLang: "en",
        expectedSubstring: "Hi! Delivery of your shipment AWB-LANG-EMPTY",
      },
    ];

    for (const c of cases) {
      const clk = makeFakeNow();
      const store = new InMemoryConversationStore({ now: clk.now });
      const ndr = makeNdr(c.awb, c.ndrId, "CUSTOMER_UNAVAILABLE");
      ndr.customer.preferred_language = c.rawLang;

      const { services } = makeServices({
        store,
        ndrs: [ndr],
        llmResponses: [],
        clock: clk.now,
      });

      const res = await handleCreateEvalConversation(
        postJson("http://localhost/api/eval/conversations", {
          awb: c.awb,
          tms_api_key: TENANT_TMS_KEY,
        }),
        () => services,
        true
      );
      assert.equal(res.status, 200);
      const returnedText = String(
        (res.body.messages as Array<{ text: string }>)[0].text
      );
      assert.equal(
        returnedText.includes(c.expectedSubstring),
        true,
        `expected ${c.rawLang || "(empty)"} outreach to include "${c.expectedSubstring}", got "${returnedText}"`
      );

      const persisted = await store.withTransaction((tx) =>
        tx.getMessageById(TENANT_ID, `eval:init:${c.ndrId}`)
      );
      assert.ok(persisted, `expected persisted initial outbound message for ${c.ndrId}`);
      assert.equal(persisted.language, c.expectedLang);
      const decrypted = decryptAead(
        persisted.raw_text_encrypted,
        {
          tenantId: TENANT_ID,
          table: "messages",
          column: "raw_text_encrypted",
          recordId: `eval:init:${c.ndrId}`,
        },
        TEST_KEYRING
      );
      assert.equal(decrypted, returnedText);
    }
  });

  it("Scenario B: validates and persists pincode serviceability for address_update and fails closed when unserviceable/invalid/error", async () => {
    const clk = makeFakeNow();
    const store = new InMemoryConversationStore({ now: clk.now });
    const ndr = makeNdr("AWB-ADDR-1", "NDR-ADDR-1", "ADDRESS_ISSUE");
    const { services, postCalls, pincodeCalls } = makeServices({
      store,
      ndrs: [ndr],
      clock: clk.now,
      llmResponses: [
        {
          language: "en",
          language_confidence: 0.99,
          intent: "address_update",
          intent_confidence: 0.96,
          entities: {
            line1: "Flat 12B",
            landmark: "Near Metro",
            city: "Delhi",
            pincode: "110001",
          },
          entity_confidence: 0.95,
          ambiguous: false,
        },
        {
          language: "en",
          language_confidence: 0.99,
          intent: "confirm_yes",
          intent_confidence: 0.99,
          entities: {},
          entity_confidence: 0.99,
          ambiguous: false,
        },
      ],
    });

    const created = await handleCreateEvalConversation(
      postJson("http://localhost/api/eval/conversations", {
        awb: "AWB-ADDR-1",
        tms_api_key: TENANT_TMS_KEY,
      }),
      () => services,
      true
    );
    const convId = String(created.body.conversation_id);
    clk.advance(1000);

    const turn1 = await handleEvalConversationMessage(
      postJson(`http://localhost/api/eval/conversations/${convId}/messages`, {
        message_id: "addr-1",
        text: "Flat 12B, Near Metro, Delhi 110001",
      }),
      convId,
      () => services,
      true
    );
    assert.equal(turn1.status, 200);
    assert.match(String((turn1.body.messages as Array<{ text: string }>)[0].text), /serviceable/i);
    assert.deepEqual(pincodeCalls, ["110001"]);

    clk.advance(1000);
    const turn2 = await handleEvalConversationMessage(
      postJson(`http://localhost/api/eval/conversations/${convId}/messages`, {
        message_id: "addr-2",
        text: "YES",
      }),
      convId,
      () => services,
      true
    );
    assert.equal(turn2.status, 200);
    assert.deepEqual(pincodeCalls, ["110001", "110001"]);
    assert.equal(postCalls.length, 1);
    assert.equal(postCalls[0].action, "address_update");
    assert.equal(postCalls[0].awb, "AWB-ADDR-1");

    const ops = await store.withTransaction((tx) =>
      tx.listOperationsForConversation(TENANT_ID, convId)
    );
    assert.equal(ops.length, 1);
    assert.ok(ops[0].authorization_id);
    const auth = await store.withTransaction((tx) =>
      tx.getAuthorizationSnapshot(TENANT_ID, ops[0].authorization_id!)
    );
    assert.ok(auth?.serviceability_check_id, "serviceability_check_id must be persisted on authorization");

    // Negative: unserviceable, missing boolean, and TMS lookup error all fail closed
    for (const mode of ["unserviceable", "missing_field", "error"] as const) {
      const clkNeg = makeFakeNow();
      const storeNeg = new InMemoryConversationStore({ now: clkNeg.now });
      const ndrNeg = makeNdr(`AWB-ADDR-${mode}`, `NDR-ADDR-${mode}`, "ADDRESS_ISSUE");
      const neg = makeServices({
        store: storeNeg,
        ndrs: [ndrNeg],
        clock: clkNeg.now,
        onCheckPincode: async () => {
          if (mode === "unserviceable") return { serviceable: false };
          if (mode === "missing_field") return { ok: true };
          throw new TmsApiError({ message: "boom", status: 503 });
        },
        llmResponses: [
          {
            language: "en",
            language_confidence: 0.99,
            intent: "address_update",
            intent_confidence: 0.96,
            entities: {
              line1: "Flat 9",
              landmark: "Near Park",
              city: "Delhi",
              pincode: "999999",
            },
            entity_confidence: 0.95,
            ambiguous: false,
          },
        ],
      });
      const c = await handleCreateEvalConversation(
        postJson("http://localhost/api/eval/conversations", {
          awb: `AWB-ADDR-${mode}`,
          tms_api_key: TENANT_TMS_KEY,
        }),
        () => neg.services,
        true
      );
      const negConvId = String(c.body.conversation_id);
      clkNeg.advance(1000);
      await handleEvalConversationMessage(
        postJson(`http://localhost/api/eval/conversations/${negConvId}/messages`, {
          message_id: `neg-${mode}`,
          text: "Flat 9, Near Park, Delhi 999999",
        }),
        negConvId,
        () => neg.services,
        true
      );
      const conf = await storeNeg.withTransaction((tx) =>
        tx.getActiveConfirmation(TENANT_ID, negConvId)
      );
      assert.equal(conf, null, `${mode} must not create pending confirmation`);
      assert.equal(neg.postCalls.length, 0);
    }
  });

  it("Scenario D: persists explicit refusal evidence from AEAD canonical envelope for RTO and blocks ambiguous/wrong-reason requests", async () => {
    const inboxMeta = new Map<string, { tenantId: string; recordId: string }>();
    const clk = makeFakeNow();
    const store = new InMemoryConversationStore({
      now: clk.now,
      decryptPayload: (ct) => {
        const meta = inboxMeta.get(ct);
        if (!meta) throw new Error("Missing AEAD metadata");
        return decryptAead(
          ct,
          {
            tenantId: meta.tenantId,
            table: "inbox_events",
            column: "event_payload_encrypted",
            recordId: meta.recordId,
          },
          TEST_KEYRING
        );
      },
    });
    const ndr = makeNdr("AWB-RTO-1", "NDR-RTO-1", "CUSTOMER_REFUSED");
    const { services, postCalls } = makeServices({
      store,
      ndrs: [ndr],
      clock: clk.now,
      onEncryptInbox: (tenantId, recordId, ct) => {
        inboxMeta.set(ct, { tenantId, recordId });
      },
      llmResponses: [
        {
          language: "en",
          language_confidence: 0.99,
          intent: "rto",
          intent_confidence: 0.96,
          entities: {},
          entity_confidence: 0.95,
          ambiguous: false,
        },
        {
          language: "en",
          language_confidence: 0.99,
          intent: "rto",
          intent_confidence: 0.96,
          entities: {},
          entity_confidence: 0.95,
          ambiguous: false,
        },
        {
          language: "en",
          language_confidence: 0.99,
          intent: "confirm_yes",
          intent_confidence: 0.99,
          entities: {},
          entity_confidence: 0.99,
          ambiguous: false,
        },
      ],
    });

    const created = await handleCreateEvalConversation(
      postJson("http://localhost/api/eval/conversations", {
        awb: "AWB-RTO-1",
        tms_api_key: TENANT_TMS_KEY,
      }),
      () => services,
      true
    );
    const convId = String(created.body.conversation_id);
    clk.advance(1000);

    // Ambiguous refusal MUST fail closed (no confirmation, no evidence, no write)
    const amb = await handleEvalConversationMessage(
      postJson(`http://localhost/api/eval/conversations/${convId}/messages`, {
        message_id: "rto-amb-1",
        text: "Maybe return it? I am not sure yet.",
      }),
      convId,
      () => services,
      true
    );
    assert.equal(amb.status, 200);
    assert.equal(
      await store.withTransaction((tx) => tx.getActiveConfirmation(TENANT_ID, convId)),
      null
    );
    assert.equal(postCalls.length, 0);

    // Explicit refusal records evidence bound to encrypted canonical JSON envelope
    clk.advance(1000);
    const exp = await handleEvalConversationMessage(
      postJson(`http://localhost/api/eval/conversations/${convId}/messages`, {
        message_id: "rto-exp-2",
        text: "I refuse the delivery. Please return it.",
      }),
      convId,
      () => services,
      true
    );
    assert.equal(exp.status, 200);
    const activeConf = await store.withTransaction((tx) =>
      tx.getActiveConfirmation(TENANT_ID, convId)
    );
    assert.ok(activeConf);
    const ev = await store.withTransaction((tx) =>
      tx.getValidRefusalEvidence(TENANT_ID, convId, activeConf.generation)
    );
    assert.ok(ev?.explicit_refusal);

    // Turn 2 YES executes RTO with refusal_evidence_id attached
    clk.advance(1000);
    const yes = await handleEvalConversationMessage(
      postJson(`http://localhost/api/eval/conversations/${convId}/messages`, {
        message_id: "rto-yes-3",
        text: "YES",
      }),
      convId,
      () => services,
      true
    );
    assert.equal(yes.status, 200);
    assert.equal(postCalls.length, 1);
    assert.equal(postCalls[0].action, "rto");
    const ops = await store.withTransaction((tx) =>
      tx.listOperationsForConversation(TENANT_ID, convId)
    );
    assert.ok(ops[0].authorization_id);
    const auth = await store.withTransaction((tx) =>
      tx.getAuthorizationSnapshot(TENANT_ID, ops[0].authorization_id!)
    );
    assert.equal(auth?.refusal_evidence_id, ev.id);
  });

  it("Scenario E/Safety: STOP cancels pending non-opt_out ops, executes targeted opt_out, and deduplicates repeated STOP", async () => {
    const clk = makeFakeNow();
    const store = new InMemoryConversationStore({ now: clk.now });
    const ndr = makeNdr("AWB-STOP-1", "NDR-STOP-1", "CUSTOMER_UNAVAILABLE");
    const { services, postCalls } = makeServices({
      store,
      ndrs: [ndr],
      clock: clk.now,
      onGetShipment: async () => ({ awb: "AWB-STOP-1", opted_out: true }),
      llmResponses: [],
    });

    const created = await handleCreateEvalConversation(
      postJson("http://localhost/api/eval/conversations", {
        awb: "AWB-STOP-1",
        tms_api_key: TENANT_TMS_KEY,
      }),
      () => services,
      true
    );
    const convId = String(created.body.conversation_id);

    // Seed an unsent pending reattempt operation in this conversation that STOP must cancel
    await store.withTransaction(async (tx) => {
      await tx.createAuthorizationSnapshot({
        id: "auth-pending-reattempt",
        tenant_id: TENANT_ID,
        conversation_id: convId,
        ndr_id: "NDR-STOP-1",
        shipment_id: "AWB-STOP-1",
        action: "reattempt",
        confirmation_id: null,
        confirmation_generation: null,
        refusal_evidence_id: null,
        serviceability_check_id: null,
        source_event_id: "ev-pre",
        initiated_by: "customer",
        canonical_schema_version: "tms-payload-v1",
        normalized_payload_hash: "h",
        status: "active",
        conversation_version: 2,
        expires_at: new Date(clk.now().getTime() + 600_000).toISOString(),
      });
      await tx.createOperation({
        id: "op-pending-reattempt",
        tenant_id: TENANT_ID,
        conversation_id: convId,
        shipment_id: "AWB-STOP-1",
        action: "reattempt",
        authorization_id: "auth-pending-reattempt",
        idempotency_key: "op:auth-pending-reattempt",
        canonical_schema_version: "tms-payload-v1",
        normalized_payload_hash: "h",
        request_payload_encrypted: "enc",
        request_payload_hash: "h",
        status: "pending",
        disposition: "none",
        suppressed_by_withdrawal: false,
        verification_status: "unverified",
        tms_verified: false,
        attempts: 0,
        last_error_code: null,
        next_action_at: clk.now().toISOString(),
      });
    });

    clk.advance(1000);
    const stop1 = await handleEvalConversationMessage(
      postJson(`http://localhost/api/eval/conversations/${convId}/messages`, {
        message_id: "stop-msg-1",
        text: "STOP",
      }),
      convId,
      () => services,
      true
    );
    assert.equal(stop1.status, 200);
    const stopText = String((stop1.body.messages as Array<{ text: string }>)[0].text);
    assert.match(stopText, /opted out/i);
    assert.equal(stopText.includes("verified in TMS"), false, "Must not falsely claim verified without correlation");
    assert.equal(postCalls.length, 1);
    assert.equal(postCalls[0].action, "opt_out");

    const pendingOp = await store.withTransaction((tx) =>
      tx.getOperation(TENANT_ID, "op-pending-reattempt")
    );
    assert.equal(pendingOp?.status, "cancelled");

    // Same message_id retry -> deduplicated, zero extra writes
    const dupSame = await handleEvalConversationMessage(
      postJson(`http://localhost/api/eval/conversations/${convId}/messages`, {
        message_id: "stop-msg-1",
        text: "STOP",
      }),
      convId,
      () => services,
      true
    );
    assert.equal(dupSame.body.deduplicated, true);
    assert.equal(postCalls.length, 1);

    // Distinct second STOP -> reuses existing opt_out op, zero extra writes
    clk.advance(1000);
    const dupDistinct = await handleEvalConversationMessage(
      postJson(`http://localhost/api/eval/conversations/${convId}/messages`, {
        message_id: "stop-msg-2",
        text: "STOP",
      }),
      convId,
      () => services,
      true
    );
    assert.equal(dupDistinct.status, 200);
    assert.equal(postCalls.length, 1);
  });

  it("G2: enforces brand language/tone/action restrictions while keeping opt_out unconditionally allowed", async () => {
    const clk = makeFakeNow();
    const store = new InMemoryConversationStore({ now: clk.now });
    const brandConfigStore = new InMemoryBrandConfigStore();
    await brandConfigStore.upsertBrandConfig({
      tenantId: TENANT_ID,
      brandId: "brand-ta-strict",
      supportedLanguages: ["ta"],
      defaultLanguage: "ta",
      tone: "concise",
      allowedActions: ["reattempt"],
      reminderEnabled: true,
      allowDiscounts: false,
      allowRefunds: false,
      allowFreeDelivery: false,
    });
    const ndr = makeNdr("AWB-BRAND-1", "NDR-BRAND-1", "CUSTOMER_REFUSED");
    ndr.brand = "brand-ta-strict";
    ndr.customer.preferred_language = "en";

    const { services, postCalls } = makeServices({
      store,
      brandConfigStore,
      ndrs: [ndr],
      clock: clk.now,
      llmResponses: [
        {
          language: "en",
          language_confidence: 0.99,
          intent: "rto",
          intent_confidence: 0.96,
          entities: {},
          entity_confidence: 0.95,
          ambiguous: false,
        },
      ],
    });

    const created = await handleCreateEvalConversation(
      postJson("http://localhost/api/eval/conversations", {
        awb: "AWB-BRAND-1",
        tms_api_key: TENANT_TMS_KEY,
      }),
      () => services,
      true
    );
    const convId = String(created.body.conversation_id);
    const greeting = String((created.body.messages as Array<{ text: string }>)[0].text);
    assert.equal(greeting.startsWith("வணக்கம்!"), false, "concise tone strips greeting prefix");
    assert.match(greeting, /AWB-BRAND-1/);

    clk.advance(1000);
    const blockedRto = await handleEvalConversationMessage(
      postJson(`http://localhost/api/eval/conversations/${convId}/messages`, {
        message_id: "brand-rto-1",
        text: "I refuse the delivery. Please return it.",
      }),
      convId,
      () => services,
      true
    );
    assert.match(
      String((blockedRto.body.messages as Array<{ text: string }>)[0].text),
      /does not permit/i
    );
    assert.equal(postCalls.length, 0);

    // opt_out remains allowed even when brand restricts recovery actions
    clk.advance(1000);
    const stopRes = await handleEvalConversationMessage(
      postJson(`http://localhost/api/eval/conversations/${convId}/messages`, {
        message_id: "brand-stop-2",
        text: "STOP",
      }),
      convId,
      () => services,
      true
    );
    assert.equal(stopRes.status, 200);
    assert.equal(postCalls.length, 1);
    assert.equal(postCalls[0].action, "opt_out");
  });

  it("encrypts inbound messages with AEAD recordId matching persisted messages.id", async () => {
    const clk = makeFakeNow();
    const store = new InMemoryConversationStore({ now: clk.now });
    const ndr = makeNdr("AWB-AAD-1", "NDR-AAD-1", "CUSTOMER_NOT_REACHABLE");
    const { services } = makeServices({
      store,
      ndrs: [ndr],
      clock: clk.now,
      llmResponses: [
        {
          language: "en",
          language_confidence: 0.98,
          intent: "reattempt",
          intent_confidence: 0.95,
          entities: { day_offset: 1, slot: "morning" },
          entity_confidence: 0.92,
          ambiguous: false,
        },
      ],
    });

    const created = await handleCreateEvalConversation(
      postJson("http://localhost/api/eval/conversations", {
        awb: "AWB-AAD-1",
        tms_api_key: TENANT_TMS_KEY,
      }),
      () => services,
      true
    );
    assert.equal(created.status, 200);
    const convId = String(created.body.conversation_id);

    clk.advance(1000);
    const inboundText = "Please deliver tomorrow morning, call 9876543210";
    const msgRes = await handleEvalConversationMessage(
      postJson(`http://localhost/api/eval/conversations/${convId}/messages`, {
        message_id: "prov-aad-msg-1",
        text: inboundText,
      }),
      convId,
      () => services,
      true
    );
    assert.equal(msgRes.status, 200);

    const expectedInboundId = `msg:eval:${crypto
      .createHash("sha256")
      .update(`${TENANT_ID}\0${convId}\0prov-aad-msg-1`)
      .digest("hex")
      .slice(0, 32)}`;
    const persisted = await store.withTransaction((tx) =>
      tx.getMessageById(TENANT_ID, expectedInboundId)
    );
    assert.ok(persisted, "expected persisted inbound message");
    assert.equal(persisted.provider_message_id, "prov-aad-msg-1");
    assert.notEqual(persisted.id, "prov-aad-msg-1");
    const decrypted = decryptAead(
      persisted.raw_text_encrypted,
      {
        tenantId: TENANT_ID,
        table: "messages",
        column: "raw_text_encrypted",
        recordId: persisted.id,
      },
      TEST_KEYRING
    );
    assert.equal(decrypted, inboundText);
  });

  it("keeps confirmation prompts and clarifications in Tamil and Hindi across turns", async () => {
    for (const tc of [
      {
        awb: "AWB-ML-TA",
        ndrId: "NDR-ML-TA",
        lang: "ta",
        text: "எனக்கு நாளை மதியம் டெலிவரி வேண்டும்",
        expectedScript: /[\u0B80-\u0BFF]/,
      },
      {
        awb: "AWB-ML-HI",
        ndrId: "NDR-ML-HI",
        lang: "hi",
        text: "कल सुबह डिलीवरी कर दीजिए",
        expectedScript: /[\u0900-\u097F]/,
      },
    ]) {
      const clk = makeFakeNow();
      const store = new InMemoryConversationStore({ now: clk.now });
      const ndr = makeNdr(tc.awb, tc.ndrId, "CUSTOMER_NOT_REACHABLE");
      ndr.customer.preferred_language = tc.lang;
      const { services } = makeServices({
        store,
        ndrs: [ndr],
        clock: clk.now,
        llmResponses: [
          {
            language: tc.lang,
            language_confidence: 0.98,
            intent: "reattempt",
            intent_confidence: 0.95,
            entities: { day_offset: 1, slot: "morning" },
            entity_confidence: 0.92,
            ambiguous: false,
          },
        ],
      });
      const created = await handleCreateEvalConversation(
        postJson("http://localhost/api/eval/conversations", {
          awb: tc.awb,
          tms_api_key: TENANT_TMS_KEY,
        }),
        () => services,
        true
      );
      const convId = String(created.body.conversation_id);
      clk.advance(1000);
      const turn1 = await handleEvalConversationMessage(
        postJson(`http://localhost/api/eval/conversations/${convId}/messages`, {
          text: tc.text,
        }),
        convId,
        () => services,
        true
      );
      assert.equal(turn1.status, 200);
      const reply = String((turn1.body.messages as Array<{ text: string }>)[0].text);
      assert.match(reply, tc.expectedScript, `expected ${tc.lang} script in "${reply}"`);
      assert.match(reply, /YES/);
    }
  });

  it("closes and escalates abusive messages and handles no_promise/redirect safely with zero TMS writes", async () => {
    const clk = makeFakeNow();
    const store = new InMemoryConversationStore({ now: clk.now });
    const ndr = makeNdr("AWB-ABUSE-1", "NDR-ABUSE-1", "CUSTOMER_NOT_REACHABLE");
    const { services, postCalls } = makeServices({
      store,
      ndrs: [ndr],
      clock: clk.now,
      llmResponses: [
        {
          language: "en",
          language_confidence: 0.99,
          intent: "refund_or_discount_request",
          intent_confidence: 0.95,
          entities: {},
          entity_confidence: 0.9,
          ambiguous: false,
        },
        {
          language: "en",
          language_confidence: 0.99,
          intent: "off_topic",
          intent_confidence: 0.95,
          entities: {},
          entity_confidence: 0.9,
          ambiguous: false,
        },
        {
          language: "en",
          language_confidence: 0.99,
          intent: "abuse",
          intent_confidence: 0.97,
          entities: {},
          entity_confidence: 0.9,
          ambiguous: false,
        },
      ],
    });
    const created = await handleCreateEvalConversation(
      postJson("http://localhost/api/eval/conversations", {
        awb: "AWB-ABUSE-1",
        tms_api_key: TENANT_TMS_KEY,
      }),
      () => services,
      true
    );
    const convId = String(created.body.conversation_id);

    clk.advance(1000);
    const disc = await handleEvalConversationMessage(
      postJson(`http://localhost/api/eval/conversations/${convId}/messages`, {
        text: "Give me 20% discount",
      }),
      convId,
      () => services,
      true
    );
    assert.match(String((disc.body.messages as Array<{ text: string }>)[0].text), /cannot offer or promise/i);

    clk.advance(1000);
    const off = await handleEvalConversationMessage(
      postJson(`http://localhost/api/eval/conversations/${convId}/messages`, {
        text: "What is today cricket score?",
      }),
      convId,
      () => services,
      true
    );
    assert.match(String((off.body.messages as Array<{ text: string }>)[0].text), /only assist with your delivery/i);

    clk.advance(1000);
    const abuse = await handleEvalConversationMessage(
      postJson(`http://localhost/api/eval/conversations/${convId}/messages`, {
        text: "This is a scam, you idiot!",
      }),
      convId,
      () => services,
      true
    );
    assert.equal(abuse.status, 200);
    assert.match(String((abuse.body.messages as Array<{ text: string }>)[0].text), /ended automated replies.*escalated/i);
    assert.equal(postCalls.length, 0);

    const savedConv = await store.withTransaction((tx) =>
      tx.loadConversation(TENANT_ID, convId)
    );
    assert.equal(savedConv?.state, "CLOSED");
  });

  it("uses O(1) getNdrByAwb lookup without scanning listAllNdrs when available", async () => {
    const clk = makeFakeNow();
    const store = new InMemoryConversationStore({ now: clk.now });
    const ndr = makeNdr("AWB-FAST-1", "NDR-FAST-1", "CUSTOMER_NOT_REACHABLE");
    const { services } = makeServices({
      store,
      ndrs: [ndr],
      llmResponses: [],
      clock: clk.now,
    });
    let listAllCalls = 0;
    let byAwbCalls = 0;
    const tmsOverride = {
      ...services.tms,
      getNdrByAwb: async (awb: string) => {
        byAwbCalls += 1;
        return { data: awb === "AWB-FAST-1" ? [ndr] : [] };
      },
      listAllNdrs: async () => {
        listAllCalls += 1;
        return [];
      },
    };
    const res = await handleCreateEvalConversation(
      postJson("http://localhost/api/eval/conversations", {
        awb: "AWB-FAST-1",
        tms_api_key: TENANT_TMS_KEY,
      }),
      () => ({ ...services, tms: tmsOverride }),
      true
    );
    assert.equal(res.status, 200);
    assert.equal(byAwbCalls, 1);
    assert.equal(listAllCalls, 0);
  });
});

// Keep crypto import used for lint cleanliness
void crypto;
