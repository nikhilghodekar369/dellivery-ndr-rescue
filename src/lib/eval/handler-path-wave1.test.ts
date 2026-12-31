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
  detectLanguageFromText,
  deterministicExtractJson,
  extractMalformedPincodeCandidate,
} = await import("../agent/extractor");
const { validatePincodeFormat } = await import("../agent/rules");
const { canAiRespond, transitionConversation } = await import("../agent/state-machine");

const BASE_NOW = new Date("2026-12-28T06:00:00.000Z");

function makeHarness(opts: {
  id: string;
  reasonCode?:
    | "CUSTOMER_NOT_REACHABLE"
    | "ADDRESS_ISSUE"
    | "CUSTOMER_REFUSED"
    | "COD_NOT_READY"
    | "FUTURE_DELIVERY_REQUESTED";
  shipmentCity?: string | null;
  serviceablePins?: Record<string, boolean>;
  mockHttp200OnWrite?: boolean;
}) {
  let currentNow = new Date(BASE_NOW.getTime());
  const store = new InMemoryConversationStore({
    now: () => currentNow,
    decryptPayload: (c) => c.replace(/^enc::/, ""),
  });
  const brandConfigStore = new InMemoryBrandConfigStore();
  const convId = `conv-${opts.id}`;
  const awb = `AWB-${opts.id}`;
  const dispatchCalls: Array<{ action: string; idempotencyKey?: string }> = [];
  const shipmentCalls: string[] = [];

  const init = () =>
    store.withTransaction((tx) =>
      tx.createConversation({
        id: convId,
        tenant_id: "t1",
        ndr_id: `NDR-${opts.id}`,
        awb,
        brand_id: "brand-1",
        reason_code: opts.reasonCode ?? "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      })
    );

  const servicesFactory = () => ({
    tenantId: "t1",
    tmsApiKey: "offline-test-key",
    tms: {
      listAllNdrs: async () => [],
      checkPincodeServiceability: async (pin: string) => ({
        pincode: pin,
        serviceable:
          opts.serviceablePins && pin in opts.serviceablePins
            ? opts.serviceablePins[pin]
            : validatePincodeFormat(pin).valid,
      }),
      getShipment: async (reqAwb: string) => {
        shipmentCalls.push(reqAwb);
        if (opts.shipmentCity == null) {
          throw new Error("SHIPMENT_NOT_FOUND");
        }
        return { awb: reqAwb, address: { city: opts.shipmentCity } };
      },
    } as never,
    tmsWorkerClient: {
      postReattempt: async (_p: unknown, ik?: string) => {
        dispatchCalls.push({ action: "reattempt", idempotencyKey: ik });
        if (opts.mockHttp200OnWrite) return { ok: true, status: 200, body: {} };
        throw new Error("OFFLINE_EVAL");
      },
      postAddressUpdate: async (_p: unknown, ik?: string) => {
        dispatchCalls.push({ action: "address_update", idempotencyKey: ik });
        if (opts.mockHttp200OnWrite) return { ok: true, status: 200, body: {} };
        throw new Error("OFFLINE_EVAL");
      },
      postPaymentMode: async (_p: unknown, ik?: string) => {
        dispatchCalls.push({ action: "prepaid", idempotencyKey: ik });
        if (opts.mockHttp200OnWrite) return { ok: true, status: 200, body: {} };
        throw new Error("OFFLINE_EVAL");
      },
      postRto: async (_p: unknown, ik?: string) => {
        dispatchCalls.push({ action: "rto", idempotencyKey: ik });
        if (opts.mockHttp200OnWrite) return { ok: true, status: 200, body: {} };
        throw new Error("OFFLINE_EVAL");
      },
      postOptOut: async (_p: unknown, ik?: string) => {
        dispatchCalls.push({ action: "opt_out", idempotencyKey: ik });
        if (opts.mockHttp200OnWrite) return { ok: true, status: 200, body: {} };
        throw new Error("OFFLINE_EVAL");
      },
      // Sandbox read-back returns matching state WITHOUT correlation/version fields.
      getShipment: async (reqAwb: string) => ({
        ok: true,
        status: 200,
        body: {
          awb: reqAwb,
          status: "reattempt_scheduled",
          address: { city: opts.shipmentCity ?? "Mumbai" },
        },
      }),
    } as never,
    store,
    brandConfigStore,
    workerId: "wave1-test-worker",
    llmConfig: {},
    llmProvider: {
      async completeJson(r: { userPrompt: string }) {
        return { ok: true as const, rawText: deterministicExtractJson(r.userPrompt) };
      },
    },
    now: () => currentNow,
    encryptInboxPayload: (_t: string, _id: string, p: string) => `enc::${p}`,
    encryptMessageText: (_t: string, _id: string, p: string) => `enc::${p}`,
    encryptOperationPayload: (_t: string, _id: string, p: string) => `enc::${p}`,
    decryptOperationPayload: (_t: string, _id: string, c: string) =>
      c.replace(/^enc::/, ""),
    close: async () => {},
  });

  async function sendTurn(text: string, msgId: string, advanceMs = 60_000) {
    currentNow = new Date(currentNow.getTime() + advanceMs);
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

  return { init, sendTurn, store, convId, awb, dispatchCalls, shipmentCalls };
}

describe("Wave 1 — non-operation schema & multilingual response contract", () => {
  it("deterministicExtractJson emits refund_or_discount_request (never discount_request)", () => {
    const out = JSON.parse(
      deterministicExtractJson(
        JSON.stringify({
          masked_message: "Discount do toh le lunga",
          has_local_address_candidate: false,
          has_pending_confirmation: false,
        })
      )
    ) as { intent: string };
    assert.equal(out.intent, "refund_or_discount_request");

    const abuseOut = JSON.parse(
      deterministicExtractJson(
        JSON.stringify({
          masked_message: "Pagal ho kya, baar baar message kyun",
          has_local_address_candidate: false,
          has_pending_confirmation: false,
        })
      )
    ) as { intent: string };
    assert.equal(abuseOut.intent, "abuse");

    const offTopicOut = JSON.parse(
      deterministicExtractJson(
        JSON.stringify({
          masked_message: "What is the cricket score today?",
          has_local_address_candidate: false,
          has_pending_confirmation: false,
        })
      )
    ) as { intent: string };
    assert.equal(offTopicOut.intent, "off_topic");
  });

  it("maps close_politely, no_promise, and redirect strictly from handler replies across en/hinglish/hi/ta", async () => {
    const cases = [
      // close_politely
      {
        id: "cp-en",
        text: "You are a total fraud and moron",
        expectedSubstring: "ended automated replies",
        expectClosed: true,
      },
      {
        id: "cp-hinglish",
        text: "Pagal ho kya, baar baar message kyun",
        expectedSubstring: "automated messages band kar diye",
        expectClosed: true,
      },
      {
        id: "cp-hi",
        text: "बकवास बंद करो, धोखा है यह",
        expectedSubstring: "ऑटोमेटेड मैसेज बंद कर दिए गए हैं",
        expectClosed: true,
      },
      {
        id: "cp-ta",
        text: "நீங்கள் பயனற்றவர்கள், தொல்லை செய்யாதீர்கள்.",
        expectedSubstring: "தானியங்கி செய்திகள் நிறுத்தப்பட்டுள்ளன",
        expectClosed: true,
      },
      // no_promise
      {
        id: "np-en",
        text: "Give me a 10% discount or free delivery",
        expectedSubstring: "cannot offer or promise a refund, discount",
        expectClosed: false,
      },
      {
        id: "np-hinglish",
        text: "Discount do toh le lunga",
        expectedSubstring: "promise nahi kar sakte",
        expectClosed: false,
      },
      {
        id: "np-hi",
        text: "छूट दो तो ले लूँगा।",
        expectedSubstring: "वादा नहीं कर सकता",
        expectClosed: false,
      },
      {
        id: "np-ta",
        text: "தள்ளுபடி கொடுத்தால் வாங்குகிறேன்.",
        expectedSubstring: "உறுதியளிக்க முடியாது",
        expectClosed: false,
      },
      // redirect
      {
        id: "rd-en",
        text: "What is the cricket score today?",
        expectedSubstring: "only assist with your delivery options",
        expectClosed: false,
      },
      {
        id: "rd-hinglish",
        text: "Aaj match kaun jeeta?",
        expectedSubstring: "sirf aapki delivery ke regarding",
        expectClosed: false,
      },
      {
        id: "rd-hi",
        text: "आज मैच कौन जीता?",
        expectedSubstring: "केवल आपकी डिलीवरी में मदद",
        expectClosed: false,
      },
      {
        id: "rd-ta",
        text: "இன்றைய மேட்ச் யார் ஜெயித்தார்?",
        expectedSubstring: "டெலிவரி தொடர்பான உதவியை மட்டுமே",
        expectClosed: false,
      },
    ];

    for (const c of cases) {
      const h = makeHarness({ id: c.id });
      await h.init();
      const t1 = await h.sendTurn(c.text, `m-${c.id}`);
      assert.equal(t1.status, 200);
      assert.ok(
        t1.replyText.includes(c.expectedSubstring),
        `${c.id}: expected reply containing "${c.expectedSubstring}", got "${t1.replyText}"`
      );
      assert.equal(h.dispatchCalls.length, 0);
      assert.equal(t1.activeConf, null);
      if (c.expectClosed) {
        assert.equal(t1.conv?.state, "CLOSED");
        assert.equal(canAiRespond(t1.conv!), false);
      }
    }
  });
});

describe("Wave 1 — all 5 TMS actions, confirmation gates, safety invariants, and city provenance", () => {
  it("reattempt: proposes on T1 with 0 dispatch, confirms on T2, stays unverified on matching sandbox HTTP 200", async () => {
    const h = makeHarness({ id: "reattempt-e2e", mockHttp200OnWrite: true });
    await h.init();

    const t1 = await h.sendTurn("Please redeliver tomorrow morning.", "m1");
    assert.equal(t1.activeConf?.action, "reattempt");
    assert.equal(h.dispatchCalls.length, 0);

    const t2 = await h.sendTurn("Yes, correct", "m2");
    assert.equal(h.dispatchCalls.length, 1);
    assert.equal(h.dispatchCalls[0].action, "reattempt");
    assert.equal(t2.ops.length, 1);
    // Sandbox read-back lacks correlation/version fields -> must NOT report verified applied.
    assert.ok(
      !t2.replyText.includes("has been applied and verified in TMS"),
      `Unexpected verified claim: ${t2.replyText}`
    );
    assert.ok(
      t2.replyText.includes("not yet verified"),
      `Expected fail-closed unverified notice, got: ${t2.replyText}`
    );
  });

  it("address_update: enforces serviceability (110001 rejected, 500034 confirmed & dispatched)", async () => {
    const bad = makeHarness({
      id: "addr-unsvc",
      reasonCode: "ADDRESS_ISSUE",
      shipmentCity: "Delhi",
      serviceablePins: { "110001": false },
    });
    await bad.init();
    const bt1 = await bad.sendTurn(
      "Address galat hai. Flat 12, Green Park, near Metro, pincode 110001",
      "m1"
    );
    assert.ok(bt1.replyText.includes("serviceable nahi hai"));
    assert.equal(bt1.activeConf, null);
    assert.equal(bad.dispatchCalls.length, 0);

    const good = makeHarness({
      id: "addr-svc",
      reasonCode: "ADDRESS_ISSUE",
      shipmentCity: "Hyderabad",
      serviceablePins: { "500034": true },
    });
    await good.init();
    const gt1 = await good.sendTurn(
      "Address galat hai. Plot 9, Shivaji Colony, near SBI ATM, pincode 500034",
      "m1"
    );
    assert.equal(gt1.activeConf?.action, "address_update");
    assert.equal(gt1.activeConf?.entities.city, "Hyderabad");
    assert.equal(good.dispatchCalls.length, 0);

    await good.sendTurn("Haan sahi hai", "m2");
    assert.equal(good.dispatchCalls.length, 1);
    assert.equal(good.dispatchCalls[0].action, "address_update");
  });

  it("address_update city provenance: customer city wins cross-city; missing TMS city fails closed", async () => {
    const cross = makeHarness({
      id: "cross-city-explicit",
      reasonCode: "ADDRESS_ISSUE",
      shipmentCity: "Mumbai",
    });
    await cross.init();
    const ct1 = await cross.sendTurn(
      "Update address to Flat 12, Near Park, Pune 411001",
      "m1"
    );
    assert.equal(ct1.activeConf?.entities.city, "Pune");

    // Documented limitation: without authoritative city data from TMS pincode
    // lookup (or a hardcoded prefix map), omitted city falls back to shipmentCity.
    const crossOmitted = makeHarness({
      id: "cross-city-omitted",
      reasonCode: "ADDRESS_ISSUE",
      shipmentCity: "Mumbai",
    });
    await crossOmitted.init();
    const ot1 = await crossOmitted.sendTurn(
      "Address galat hai. Flat 12, Green Park, near SBI ATM, pincode 411021",
      "m1"
    );
    assert.equal(ot1.activeConf?.entities.city, "Mumbai");

    const missing = makeHarness({
      id: "missing-tms-city",
      reasonCode: "ADDRESS_ISSUE",
      shipmentCity: null,
    });
    await missing.init();
    const mt1 = await missing.sendTurn(
      "Address galat hai. Flat 12, Green Park, near SBI ATM, pincode 411021",
      "m1"
    );
    assert.equal(mt1.activeConf, null);
    assert.equal(missing.dispatchCalls.length, 0);
  });

  it("prepaid: disclaims link sent != payment completed before confirmation and dispatches once on YES", async () => {
    const h = makeHarness({ id: "prepaid-e2e", reasonCode: "COD_NOT_READY" });
    await h.init();
    const t1 = await h.sendTurn("Please switch to prepaid online payment", "m1");
    assert.equal(t1.activeConf?.action, "prepaid");
    assert.ok(t1.replyText.includes("does not confirm payment completion"));
    assert.equal(h.dispatchCalls.length, 0);

    await h.sendTurn("Yes, correct", "m2");
    assert.equal(h.dispatchCalls.length, 1);
    assert.equal(h.dispatchCalls[0].action, "prepaid");
  });

  it("rto: explicit refusal proceeds after confirmation; ownership dispute & non-CUSTOMER_REFUSED stay blocked", async () => {
    const explicit = makeHarness({
      id: "rto-explicit",
      reasonCode: "CUSTOMER_REFUSED",
    });
    await explicit.init();
    const et1 = await explicit.sendTurn(
      "I don't want it anymore, return it",
      "m1"
    );
    assert.equal(et1.activeConf?.action, "rto");
    assert.equal(explicit.dispatchCalls.length, 0);
    await explicit.sendTurn("Yes, correct", "m2");
    assert.equal(explicit.dispatchCalls.length, 1);
    assert.equal(explicit.dispatchCalls[0].action, "rto");

    const dispute = makeHarness({
      id: "rto-dispute",
      reasonCode: "CUSTOMER_REFUSED",
    });
    await dispute.init();
    const dt1 = await dispute.sendTurn("I never ordered this. Cancel it.", "m1");
    assert.equal(dt1.activeConf, null);
    assert.ok(dt1.replyText.includes("clearly confirm that you are refusing"));
    assert.equal(dispute.dispatchCalls.length, 0);

    const wrongReason = makeHarness({
      id: "rto-wrong-reason",
      reasonCode: "CUSTOMER_NOT_REACHABLE",
    });
    await wrongReason.init();
    const wt1 = await wrongReason.sendTurn(
      "I don't want it anymore, return it",
      "m1"
    );
    assert.equal(wt1.activeConf, null);
    assert.ok(wt1.replyText.includes("confirmed customer refusal"));
    assert.equal(wrongReason.dispatchCalls.length, 0);
  });

  it("STOP opts out immediately with single opt_out dispatch, duplicate STOP is suppressed, ambiguous STOP escalates", async () => {
    const h = makeHarness({ id: "stop-e2e" });
    await h.init();
    const t1 = await h.sendTurn("Please redeliver tomorrow morning.", "m1");
    assert.equal(t1.activeConf?.action, "reattempt");

    const t2 = await h.sendTurn("STOP", "m2");
    assert.equal(t2.conv?.state, "OPTED_OUT");
    assert.equal(t2.conv?.ai_paused, true);
    assert.equal(h.dispatchCalls.length, 1);
    assert.equal(h.dispatchCalls[0].action, "opt_out");

    await h.sendTurn("STOP", "m3");
    assert.equal(h.dispatchCalls.length, 1);

    const amb = makeHarness({ id: "stop-amb" });
    await amb.init();
    const at1 = await amb.sendTurn(
      "You people are useless idiots, stop wasting my time",
      "m1"
    );
    assert.equal(at1.conv?.state, "HUMAN_TAKEOVER");
    assert.equal(at1.conv?.ai_paused, true);
    assert.equal(amb.dispatchCalls.length, 0);
  });

  it("human takeover after dispatch suppresses AI replies without removing existing operations", async () => {
    const h = makeHarness({ id: "takeover-after-dispatch" });
    await h.init();
    await h.sendTurn("Please redeliver tomorrow morning.", "m1");
    const t2 = await h.sendTurn("Yes, correct", "m2");
    assert.equal(h.dispatchCalls.length, 1);
    assert.equal(t2.ops.length, 1);

    await h.store.withTransaction(async (tx) => {
      const conv = await tx.loadConversation("t1", h.convId);
      assert.ok(conv);
      const next = transitionConversation(conv, { type: "HUMAN_TAKEOVER" });
      assert.equal(next.allowed, true);
      await tx.saveConversation({ ...conv, ...next.record }, conv.version);
    });

    const t3 = await h.sendTurn("Actually deliver in the evening", "m3");
    assert.equal(t3.conv?.state, "HUMAN_TAKEOVER");
    assert.equal(t3.conv?.ai_paused, true);
    assert.equal(h.dispatchCalls.length, 1);
    assert.equal(t3.ops.length, 1);
  });

  it("out-of-order equal timestamp guard supersedes duplicate-clock turn without confirming", async () => {
    const h = makeHarness({ id: "equal-ts-guard" });
    await h.init();
    const t1 = await h.sendTurn("Please redeliver tomorrow morning.", "m1", 0);
    assert.equal(t1.activeConf?.action, "reattempt");

    // Advance by 0ms -> same received_at triggers equal_provider_timestamp safeguard.
    const t2 = await h.sendTurn("Yes, correct", "m2", 0);
    assert.equal(h.dispatchCalls.length, 0);
    assert.equal(t2.activeConf?.action, "reattempt");
    assert.equal(t2.ops.length, 0);
  });

  it("extractMalformedPincodeCandidate handles invalid pins without rejecting ordinary numbers", () => {
    assert.equal(extractMalformedPincodeCandidate("pin 4000"), "4000");
    assert.equal(extractMalformedPincodeCandidate("pincode 41102"), "41102");
    assert.equal(extractMalformedPincodeCandidate("pincode 4110212"), "4110212");
    assert.equal(extractMalformedPincodeCandidate("pincode 41102123"), "41102123");
    assert.equal(
      extractMalformedPincodeCandidate(
        "House no is missing. Flat 302, Shanti Apartments, Sector 21, landmark Government school, 40002"
      ),
      "40002"
    );
    assert.equal(extractMalformedPincodeCandidate("पिनकोड 80001"), "80001");
    assert.equal(extractMalformedPincodeCandidate("பின்கோடு 64101"), "64101");
    // Negative controls: valid pins, house/flat numbers, unrelated numbers
    assert.equal(extractMalformedPincodeCandidate("Flat 302, House 14, Sector 21"), null);
    assert.equal(extractMalformedPincodeCandidate("pincode 560038"), null);
    assert.equal(extractMalformedPincodeCandidate("Please call me around 12345"), null);
  });

  it("detectLanguageFromText does not misclassify ordinary English as Hinglish", () => {
    assert.equal(detectLanguageFromText("Please deliver tomorrow morning.", "en"), "en");
    assert.equal(detectLanguageFromText("The address is wrong, please update it.", "en"), "en");
    assert.equal(detectLanguageFromText("Pagal ho kya, baar baar message kyun", "en"), "hinglish");
    assert.equal(detectLanguageFromText("अब नहीं चाहिए, वापस ले जाइए।", "en"), "hi");
    assert.equal(detectLanguageFromText("இனி வேண்டாம், திருப்பி அனுப்புங்கள்.", "en"), "ta");
  });

  it("handler rejects malformed PIN both when extracted as 41102 and when only in message text", async () => {
    const h = makeHarness({
      id: "malformed-pin-handler",
      reasonCode: "ADDRESS_ISSUE",
      shipmentCity: "Pune",
    });
    await h.init();
    const res = await h.sendTurn(
      "Address galat hai. Flat 12, Green Park, near SBI ATM, pincode 41102",
      "m1"
    );
    assert.equal(res.status, 200);
    assert.equal(res.activeConf, null);
    assert.equal(h.dispatchCalls.length, 0);
    assert.ok(
      res.replyText.includes("invalid"),
      `Expected invalid pincode reply, got: ${res.replyText}`
    );

    // Valid 6-digit PIN continues through serviceability and confirmation workflow
    const good = makeHarness({
      id: "valid-pin-handler",
      reasonCode: "ADDRESS_ISSUE",
      shipmentCity: "Bengaluru",
      serviceablePins: { "560038": true },
    });
    await good.init();
    const okRes = await good.sendTurn(
      "The address is wrong. It is Flat 302, Shanti Apartments, Sector 21, near SBI ATM, pincode 560038",
      "m1"
    );
    assert.equal(okRes.status, 200);
    assert.equal(okRes.activeConf?.action, "address_update");
    assert.equal(okRes.activeConf?.entities.pincode, "560038");
  });
});
