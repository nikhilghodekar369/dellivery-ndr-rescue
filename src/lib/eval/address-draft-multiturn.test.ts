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
const {
  deterministicExtractJson,
  extractLocalAddressCandidates,
  extractMalformedPincodeCandidate,
} = await import("../agent/extractor");
const { mergeAddressDraftFromHistory } = await import("../agent/address-draft");
const { validatePincodeFormat } = await import("../agent/rules");
const { transitionConversation } = await import("../agent/state-machine");

const BASE_NOW = new Date("2026-12-28T06:00:00.000Z");

function makeHarness(opts: {
  id: string;
  shipmentCity?: string | null;
  serviceablePins?: Record<string, boolean>;
  brandAllowedActions?: Array<"reattempt" | "address_update" | "prepaid" | "rto">;
}) {
  let currentNow = new Date(BASE_NOW.getTime());
  const store = new InMemoryConversationStore({
    now: () => currentNow,
    decryptPayload: (c) => c.replace(/^enc::/, ""),
  });
  const brandConfigStore = new InMemoryBrandConfigStore();
  const convId = `conv-${opts.id}`;
  const awb = `AWB-${opts.id}`;
  const dispatchCalls: string[] = [];

  const init = async () => {
    if (opts.brandAllowedActions) {
      await brandConfigStore.upsertBrandConfig({
        tenantId: "t1",
        brandId: "brand-1",
        defaultLanguage: "en",
        supportedLanguages: ["en", "hinglish", "hi", "ta"],
        tone: "warm",
        allowedActions: opts.brandAllowedActions,
        allowDiscounts: false,
        allowRefunds: false,
        allowFreeDelivery: false,
      });
    }
    await store.withTransaction((tx) =>
      tx.createConversation({
        id: convId,
        tenant_id: "t1",
        ndr_id: `NDR-${opts.id}`,
        awb,
        brand_id: "brand-1",
        reason_code: "ADDRESS_ISSUE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      })
    );
  };

  const servicesFactory = () => ({
    tenantId: "t1",
    tmsApiKey: "offline-key",
    tms: {
      listAllNdrs: async () => [],
      checkPincodeServiceability: async (pin: string) => ({
        pincode: pin,
        serviceable:
          opts.serviceablePins && pin in opts.serviceablePins
            ? opts.serviceablePins[pin]
            : validatePincodeFormat(pin, currentNow).valid,
      }),
      getShipment: async (reqAwb: string) => {
        if (opts.shipmentCity == null) throw new Error("SHIPMENT_NOT_FOUND");
        return { awb: reqAwb, address: { city: opts.shipmentCity } };
      },
    } as never,
    tmsWorkerClient: {
      postReattempt: async () => { dispatchCalls.push("reattempt"); throw new Error("OFFLINE"); },
      postAddressUpdate: async () => { dispatchCalls.push("address_update"); throw new Error("OFFLINE"); },
      postPaymentMode: async () => { dispatchCalls.push("prepaid"); throw new Error("OFFLINE"); },
      postRto: async () => { dispatchCalls.push("rto"); throw new Error("OFFLINE"); },
      postOptOut: async () => { dispatchCalls.push("opt_out"); throw new Error("OFFLINE"); },
      getShipment: async () => { throw new Error("OFFLINE"); },
    } as never,
    store,
    brandConfigStore,
    workerId: "w-draft-test",
    llmConfig: {},
    llmProvider: {
      async completeJson(r: { userPrompt: string }) {
        return { ok: true as const, rawText: deterministicExtractJson(r.userPrompt) };
      },
    },
    now: () => currentNow,
    encryptInboxPayload: (_t: string, _id: string, p: string) => `enc::${p}`,
    encryptMessageText: (_t: string, _id: string, p: string) => `enc::${p}`,
    decryptMessageText: (_t: string, _id: string, c: string) => c.replace(/^enc::/, ""),
    encryptOperationPayload: (_t: string, _id: string, p: string) => `enc::${p}`,
    decryptOperationPayload: (_t: string, _id: string, c: string) => c.replace(/^enc::/, ""),
    close: async () => {},
  });

  async function sendTurn(text: string, msgId: string) {
    currentNow = new Date(currentNow.getTime() + 60_000);
    const req = new Request(
      `http://localhost/api/eval/conversations/${convId}/messages`,
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ text, message_id: msgId }),
      }
    );
    const res = await handleEvalConversationMessage(
      req,
      convId,
      servicesFactory,
      true
    );
    const conv = await store.withTransaction((tx) =>
      tx.loadConversation("t1", convId)
    );
    const activeConf = await store.withTransaction((tx) =>
      tx.getActiveConfirmation("t1", convId)
    );
    const ops = await store.withTransaction((tx) =>
      tx.listOperationsForConversation("t1", convId)
    );
    return {
      status: res.status,
      replyText:
        ((res.body as { messages?: Array<{ text?: string }> })?.messages?.[0]
          ?.text as string | undefined) ?? "",
      conv,
      activeConf,
      ops,
    };
  }

  return { init, sendTurn, store, convId, dispatchCalls };
}

describe("M3 multi-turn address draft carry-over", () => {
  it("merges draft across invalid PIN -> valid PIN -> explicit confirmation (1 dispatch on T3)", async () => {
    const h = makeHarness({ id: "retry-ok", shipmentCity: "Pune" });
    await h.init();

    const t1 = await h.sendTurn(
      "Address galat hai. Flat 302, Shanti Apartments, Sector 21, SBI ATM ke paas, pincode 41102",
      "m1"
    );
    assert.ok(t1.replyText.includes("invalid"));
    assert.equal(t1.activeConf, null);
    assert.equal(h.dispatchCalls.length, 0);

    const t2 = await h.sendTurn("Sorry, 411021 hai", "m2");
    assert.equal(t2.activeConf?.action, "address_update");
    assert.equal(t2.activeConf?.entities.line1, "Flat 302, Shanti Apartments, Sector 21");
    assert.equal(t2.activeConf?.entities.landmark, "SBI ATM");
    assert.equal(t2.activeConf?.entities.city, "Pune");
    assert.equal(t2.activeConf?.entities.pincode, "411021");
    assert.equal(h.dispatchCalls.length, 0);

    const t3 = await h.sendTurn("Haan sahi hai", "m3");
    assert.equal(h.dispatchCalls.length, 1);
    assert.equal(h.dispatchCalls[0], "address_update");
    assert.equal(t3.ops.length, 1);
  });

  it("handles Hindi & Tamil invalid PIN -> corrected PIN -> confirm", async () => {
    const hi = makeHarness({ id: "retry-hi", shipmentCity: "Patna" });
    await hi.init();
    const ht1 = await hi.sendTurn(
      "पता गलत है। Plot 9, Lane 4, Shivaji Colony, Government school के पास, पिनकोड 80001",
      "m1"
    );
    assert.ok(ht1.replyText.includes("अमान्य"));
    const ht2 = await hi.sendTurn("माफ़ कीजिए, 800012 है", "m2");
    assert.equal(ht2.activeConf?.entities.pincode, "800012");
    assert.equal(ht2.activeConf?.entities.city, "Patna");
    await hi.sendTurn("हाँ, सही है", "m3");
    assert.deepEqual(hi.dispatchCalls, ["address_update"]);

    const ta = makeHarness({ id: "retry-ta", shipmentCity: "Coimbatore" });
    await ta.init();
    const tt1 = await ta.sendTurn(
      "முகவரி தவறு. Plot 9, Lane 4, Shivaji Colony, Government school அருகில், பின்கோடு 64101",
      "m1"
    );
    assert.ok(tt1.replyText.includes("தவறானது"));
    const tt2 = await ta.sendTurn("மன்னிக்கவும், 641012", "m2");
    assert.equal(tt2.activeConf?.entities.pincode, "641012");
    assert.equal(tt2.activeConf?.entities.city, "Coimbatore");
    await ta.sendTurn("ஆம், சரி", "m3");
    assert.deepEqual(ta.dispatchCalls, ["address_update"]);
  });

  it("rejects repeated invalid PIN and never falls back to older valid PIN", () => {
    const merged = mergeAddressDraftFromHistory({
      inboundTextsOldestFirst: [
        "Flat 12, Green Park, near SBI ATM, pincode 560038",
        "Sorry, pincode 56003",
      ],
      currentEntities: {},
      trustedShipmentCity: "Bengaluru",
      extractLocal: extractLocalAddressCandidates,
      extractMalformedPin: extractMalformedPincodeCandidate,
      isValidPinFormat: (pin) => validatePincodeFormat(pin, BASE_NOW).valid,
    });
    assert.equal(merged.malformedPin, "56003");
    assert.equal(merged.entities.pincode, null);
    assert.equal(merged.hasAllRequiredFields, false);
  });

  it("replaces street/city when customer updates them and rejects unserviceable corrected PIN", async () => {
    const unsvc = makeHarness({
      id: "retry-unsvc",
      shipmentCity: "Delhi",
      serviceablePins: { "110001": false },
    });
    await unsvc.init();
    await unsvc.sendTurn("Address galat hai. Flat 12, Green Park, near Metro, pincode 11001", "m1");
    const t2 = await unsvc.sendTurn("Sorry, 110001 hai", "m2");
    assert.equal(t2.activeConf, null);
    assert.equal(unsvc.dispatchCalls.length, 0);

    const changed = mergeAddressDraftFromHistory({
      inboundTextsOldestFirst: [
        "Update address to Flat 1, Near Old Park, Mumbai 400001",
        "New address in Pune: Flat 99, Near New Park, pincode 411021",
      ],
      currentEntities: {},
      trustedShipmentCity: "Mumbai",
      extractLocal: extractLocalAddressCandidates,
      extractMalformedPin: extractMalformedPincodeCandidate,
      isValidPinFormat: (pin) => validatePincodeFormat(pin, BASE_NOW).valid,
    });
    assert.equal(changed.entities.city, "Pune");
    assert.equal(changed.entities.line1, "Flat 99");
    assert.equal(changed.entities.pincode, "411021");
  });

  it("fails closed on missing TMS city, duplicate confirmation, STOP, takeover, brand restriction, and tenant isolation", async () => {
    // Missing TMS city
    const noCity = makeHarness({ id: "retry-nocity", shipmentCity: null });
    await noCity.init();
    await noCity.sendTurn("Address galat hai. Flat 12, Green Park, near SBI ATM, pincode 41102", "m1");
    const nt2 = await noCity.sendTurn("Sorry, 411021 hai", "m2");
    assert.equal(nt2.activeConf, null);
    assert.equal(noCity.dispatchCalls.length, 0);

    // Duplicate confirmation & duplicate inbound message ID
    const dup = makeHarness({ id: "retry-dup", shipmentCity: "Pune" });
    await dup.init();
    await dup.sendTurn("Address galat hai. Flat 12, Green Park, near SBI ATM, pincode 41102", "m1");
    await dup.sendTurn("Sorry, 411021 hai", "m2");
    await dup.sendTurn("Haan sahi hai", "m3");
    await dup.sendTurn("Haan sahi hai", "m3");
    await dup.sendTurn("Haan sahi hai", "m4");
    assert.deepEqual(dup.dispatchCalls, ["address_update"]);

    // STOP during address correction
    const stop = makeHarness({ id: "retry-stop", shipmentCity: "Pune" });
    await stop.init();
    await stop.sendTurn("Address galat hai. Flat 12, Green Park, near SBI ATM, pincode 41102", "m1");
    const st2 = await stop.sendTurn("STOP", "m2");
    assert.equal(st2.conv?.state, "OPTED_OUT");
    assert.deepEqual(stop.dispatchCalls, ["opt_out"]);

    // Human takeover during correction
    const ht = makeHarness({ id: "retry-ht", shipmentCity: "Pune" });
    await ht.init();
    await ht.sendTurn("Address galat hai. Flat 12, Green Park, near SBI ATM, pincode 41102", "m1");
    await ht.store.withTransaction(async (tx) => {
      const c = await tx.loadConversation("t1", ht.convId);
      assert.ok(c);
      const next = transitionConversation(c, { type: "HUMAN_TAKEOVER" });
      assert.equal(next.allowed, true);
      await tx.saveConversation({ ...c, ...next.record }, c.version);
    });
    const ht2 = await ht.sendTurn("Sorry, 411021 hai", "m2");
    assert.equal(ht2.conv?.state, "HUMAN_TAKEOVER");
    assert.equal(ht.dispatchCalls.length, 0);

    // G2 brand policy restriction blocks carry-over
    const brandBlock = makeHarness({
      id: "retry-brand-block",
      shipmentCity: "Pune",
      brandAllowedActions: [],
    });
    await brandBlock.init();
    await brandBlock.sendTurn("Address galat hai. Flat 12, Green Park, near SBI ATM, pincode 41102", "m1");
    const bb2 = await brandBlock.sendTurn("Sorry, 411021 hai", "m2");
    assert.equal(bb2.activeConf, null);
    assert.equal(brandBlock.dispatchCalls.length, 0);

    // Tenant isolation check on listRecentInboundMessages
    const otherTenantMsgs = await dup.store.withTransaction((tx) =>
      tx.listRecentInboundMessages("other-tenant", dup.convId, 5)
    );
    assert.equal(otherTenantMsgs.length, 0);
  });
});
