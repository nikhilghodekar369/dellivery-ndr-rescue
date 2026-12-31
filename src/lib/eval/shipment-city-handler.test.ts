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
      return {
        url: pathToFileURL(path.join(SRC_ROOT, `${specifier.slice(2)}.ts`)).href,
        shortCircuit: true,
      };
    }
    const parentUrl = (context as { parentURL?: string }).parentURL ?? "";
    if (
      !parentUrl.includes("node_modules") &&
      (specifier.startsWith("./") || specifier.startsWith("../")) &&
      !specifier.endsWith(".ts")
    ) {
      return nextResolve(`${specifier}.ts`, context);
    }
    return nextResolve(specifier, context);
  },
});

const { handleEvalConversationMessage } = await import("./handlers");
const { InMemoryConversationStore } = await import("../agent/store.memory");
const { InMemoryBrandConfigStore } = await import("../agent/brand-config");
const { deterministicExtractJson } = await import("../agent/extractor");
const { sha256Hex } = await import("../agent/action-preparation");

const NOW = new Date("2026-12-28T06:00:00.000Z");

async function runHandlerCase(params: {
  id: string;
  text: string;
  getShipment?: (awb: string) => Promise<unknown>;
}) {
  const store = new InMemoryConversationStore({ now: () => NOW });
  const brandConfigStore = new InMemoryBrandConfigStore();
  const convId = `conv-${params.id}`;
  const awb = `AWB-${params.id}`;
  const shipmentCalls: string[] = [];

  await store.withTransaction(async (tx) => {
    await tx.createConversation({
      id: convId,
      tenant_id: "t1",
      ndr_id: `NDR-${params.id}`,
      awb,
      brand_id: "brand-1",
      reason_code: "ADDRESS_ISSUE",
      state: "AWAITING_CUSTOMER",
      reminder_count: 0,
      reminder_status: "none",
      ai_paused: false,
    });
  });

  const req = new Request(`http://localhost/api/eval/conversations/${convId}/messages`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ text: params.text, message_id: `msg-${params.id}` }),
  });

  const res = await handleEvalConversationMessage(
    req,
    convId,
    () => ({
      tenantId: "t1",
      tmsApiKey: "test-key",
      tms: {
        listAllNdrs: async () => [],
        checkPincodeServiceability: async (pin: string) => ({
          pincode: pin,
          serviceable: true,
        }),
        ...(params.getShipment
          ? {
              getShipment: async (reqAwb: string) => {
                shipmentCalls.push(reqAwb);
                return params.getShipment!(reqAwb);
              },
            }
          : {}),
      } as never,
      tmsWorkerClient: {} as never,
      store,
      brandConfigStore,
      workerId: "w-eval-test",
      llmConfig: {},
      llmProvider: {
        async completeJson(r) {
          return { ok: true, rawText: deterministicExtractJson(r.userPrompt) };
        },
      },
      now: () => NOW,
      encryptInboxPayload: (_t, _id, p) => `enc::${p}`,
      encryptMessageText: (_t, _id, p) => `enc::${p}`,
      encryptOperationPayload: (_t, _id, p) => `enc::${p}`,
      decryptOperationPayload: (_t, _id, c) => c.replace(/^enc::/, ""),
      close: async () => {},
    }),
    true
  );

  const ops = await store.withTransaction((tx) => tx.listOperationsForConversation("t1", convId));
  const activeConf = await store.withTransaction((tx) => tx.getActiveConfirmation("t1", convId));
  return { res, shipmentCalls, ops, activeConf, awb, payloadHash: sha256Hex(params.text) };
}

describe("handleEvalConversationMessage trusted shipmentCity integration", () => {
  it("1. forwards trusted TMS city for matching AWB and does not create operation before confirmation", async () => {
    const out = await runHandlerCase({
      id: "ok-city",
      text: "Address galat hai. B-17, Green Park Extension, near SBI ATM, pincode 400021",
      getShipment: async (awb) => ({ awb, address: { city: "Mumbai" } }),
    });
    assert.equal(out.res.status, 200);
    assert.deepEqual(out.shipmentCalls, [out.awb]);
    assert.equal(out.ops.length, 0);
    assert.equal(out.activeConf?.action, "address_update");
    assert.equal(out.activeConf?.entities.city, "Mumbai");
  });

  it("2. customer-provided city takes precedence over TMS shipment city", async () => {
    const out = await runHandlerCase({
      id: "cust-city",
      text: "Update address to Flat 12, Near Park, Pune 411001",
      getShipment: async (awb) => ({ awb, address: { city: "Mumbai" } }),
    });
    assert.equal(out.res.status, 200);
    assert.deepEqual(out.shipmentCalls, [out.awb]);
    assert.equal(out.ops.length, 0);
    assert.equal(out.activeConf?.action, "address_update");
    assert.equal(out.activeConf?.entities.city, "Pune");
  });

  it("3. rejects trusted city when TMS returns a mismatched AWB", async () => {
    const out = await runHandlerCase({
      id: "mismatch-awb",
      text: "Address galat hai. B-17, Green Park Extension, near SBI ATM, pincode 400021",
      getShipment: async () => ({ awb: "AWB-DIFFERENT", address: { city: "Mumbai" } }),
    });
    assert.equal(out.res.status, 200);
    assert.deepEqual(out.shipmentCalls, [out.awb]);
    assert.equal(out.ops.length, 0);
    assert.equal(out.activeConf, null);
  });

  it("4-5. fails closed on TMS network error and timeout", async () => {
    const netFail = await runHandlerCase({
      id: "net-err",
      text: "Address galat hai. B-17, Green Park Extension, near SBI ATM, pincode 400021",
      getShipment: async () => {
        throw new Error("ECONNRESET");
      },
    });
    assert.equal(netFail.res.status, 200);
    assert.equal(netFail.ops.length, 0);

    const timeoutFail = await runHandlerCase({
      id: "timeout-err",
      text: "Address galat hai. B-17, Green Park Extension, near SBI ATM, pincode 400021",
      getShipment: async () => {
        throw new DOMException("Timed out", "TimeoutError");
      },
    });
    assert.equal(timeoutFail.res.status, 200);
    assert.equal(timeoutFail.ops.length, 0);
  });

  it("6. makes zero getShipment() calls on non-address messages", async () => {
    const out = await runHandlerCase({
      id: "non-addr",
      text: "Please deliver tomorrow morning.",
      getShipment: async (awb) => ({ awb, address: { city: "Mumbai" } }),
    });
    assert.equal(out.res.status, 200);
    assert.deepEqual(out.shipmentCalls, []);
  });
});
