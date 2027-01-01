#!/usr/bin/env node
/**
 * G1 Wave 1: Offline handler-path evaluator exercising the actual
 * `handleEvalConversationMessage()` runtime boundary across the official
 * 300-row `sample_conversations.jsonl` fixture.
 *
 * Strictly offline & leak-free:
 * - Zero real TMS requests or writes (`tmsWritesExecuted: 0`, `realHttpRequests: 0`)
 * - Zero paid LLM calls (deterministic provider only, `paidLlmCalls: 0`)
 * - Original fixture is never modified (SHA-256 recorded in report)
 * - Gold labels are NEVER passed to prediction, handlers, or mocked TMS responses
 * - Outcomes are decoded STRICTLY from the real `handleEvalConversationMessage()`
 *   response text + persisted store state (`conv`, `activeConf`, `ops`) — NEVER
 *   by calling `deterministicExtractJson()` directly as a fallback.
 *
 * Usage:
 *   node scripts/run-eval-handler-path.mjs --file <path/to/sample_conversations.jsonl> [--out report.json]
 */

import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { registerHooks } from "node:module";
import { pathToFileURL } from "node:url";

const REPO_ROOT = process.cwd();
registerHooks({
  resolve(specifier, context, nextResolve) {
    if (specifier.startsWith("@/")) {
      const target = path.join(REPO_ROOT, "src", specifier.slice(2));
      const candidate = fs.existsSync(target + ".ts") ? target + ".ts" : target;
      return nextResolve(pathToFileURL(candidate).href, context);
    }
    if (
      (specifier.startsWith("./") || specifier.startsWith("../")) &&
      context.parentURL?.endsWith(".ts") &&
      !path.extname(specifier)
    ) {
      const base = path.resolve(
        path.dirname(new URL(context.parentURL).pathname),
        specifier
      );
      if (fs.existsSync(base + ".ts")) {
        return nextResolve(pathToFileURL(base + ".ts").href, context);
      }
    }
    return nextResolve(specifier, context);
  },
});

const args = process.argv.slice(2);
const getArg = (flag) => {
  const idx = args.indexOf(flag);
  return idx >= 0 ? args[idx + 1] : null;
};
const fileArg = getArg("--file");
const outArg = getArg("--out");
if (!fileArg) {
  console.error(
    "Usage: node scripts/run-eval-handler-path.mjs --file <path/to/sample_conversations.jsonl> [--out report.json]"
  );
  process.exit(1);
}
const resolvedFile = path.resolve(fileArg);
if (!fs.existsSync(resolvedFile)) {
  console.error(`Fixture file not found: ${resolvedFile}`);
  process.exit(1);
}

const rawFixture = fs.readFileSync(resolvedFile, "utf8");
const fixtureSha256 = crypto
  .createHash("sha256")
  .update(rawFixture)
  .digest("hex");

const {
  DEFAULT_EVAL_COST_MODEL,
  estimateCaseCostInr,
  parseSampleConversationsJsonl,
  shouldRejectPincode,
} = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/eval/harness.ts")).href
);
const { handleEvalConversationMessage } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/eval/handlers.ts")).href
);
const { InMemoryConversationStore } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/store.memory.ts")).href
);
const { InMemoryBrandConfigStore } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/brand-config.ts")).href
);
const { deterministicExtractJson } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/extractor.ts")).href
);
const { classifyStopIntent, validatePincodeFormat } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/rules.ts")).href
);
const { evaluateExplicitRefusal } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/persistence-types.ts")).href
);

const rows = parseSampleConversationsJsonl(rawFixture);
const BASE_NOW = new Date("2026-12-28T06:00:00.000Z");
const CONFIRMABLE_ACTIONS = new Set([
  "reattempt",
  "address_update",
  "prepaid",
  "rto",
]);

/**
 * Exact localized reply templates emitted by `localizeEvalReply()` in
 * `src/lib/eval/handlers.ts` (en, hinglish, hi, ta). Used strictly to classify
 * the actual handler HTTP response — never calls the extractor directly.
 */
const HANDLER_REPLY_PATTERNS = {
  close_politely: [
    "We have ended automated replies for this conversation and escalated your case to our support team.",
    "Is conversation ke automated messages band kar diye gaye hain. Further help ke liye humari support team review karegi.",
    "इस बातचीत में ऑटोमेटेड मैसेज बंद कर दिए गए हैं। आगे की सहायता के लिए हमारी सपोर्ट टीम आपसे संपर्क करेगी।",
    "இந்த உரையாடலில் தானியங்கி செய்திகள் நிறுத்தப்பட்டுள்ளன. மேலும் உதவிக்கு எங்கள் ஆதரவு குழு உங்களைத் தொடர்பு கொள்ளும்.",
  ],
  no_promise: [
    "I cannot offer or promise a refund, discount, or free delivery. Please share if you would like a reattempt, address update, prepaid switch, or refusal.",
    "Sorry, hum refund, discount ya free delivery promise nahi kar sakte. Please batayein aap reattempt, address update, prepaid switch, ya refusal chahte hain.",
    "क्षमा करें, मैं रिफंड, डिस्काउंट या फ्री डिलीवरी का वादा नहीं कर सकता। कृपया बताएं कि आप दोबारा डिलीवरी, पता अपडेट, प्रीपेड स्विच या ऑर्डर वापस करना चाहते हैं।",
    "மன்னிக்கவும், பணத் திரும்பப்பெறுதல், தள்ளுபடி அல்லது இலவச டெலிவரியை நான் உறுதியளிக்க முடியாது. மீண்டும் டெலிவரி, முகவரி மாற்றம், ப்ரீபெய்ட் அல்லது மறுப்பு ஆகியவற்றில் ஒன்றைத் தெரிவிக்கவும்.",
  ],
  redirect: [
    "I can only assist with your delivery options. Please share a preferred date & slot, updated address with pincode, prepaid switch, or refusal.",
    "Main sirf aapki delivery ke regarding help kar sakta hoon. Please new date & slot, updated address + pincode, prepaid switch, ya refusal share karein.",
    "मैं केवल आपकी डिलीवरी में मदद कर सकता हूँ। कृपया बताएं कि आप नई तारीख व स्लॉट, नया पता व पिनकोड, प्रीपेड स्विच या ऑर्डर वापस करना चाहते हैं।",
    "உங்கள் டெலிவரி தொடர்பான உதவியை மட்டுமே நான் வழங்க முடியும். புதிய தேதி/நேரம், புதிய முகவரி மற்றும் பின்கோடு, ப்ரீபெய்ட் அல்லது மறுப்பு ஆகியவற்றைத் தெரிவிக்கவும்.",
  ],
  rto_explicit_required: [
    "Before we initiate return-to-origin (RTO), please clearly confirm that you are refusing this order and want it returned.",
    "RTO start karne se pehle please clearly confirm karein ki aap order refuse kar rahe hain aur return chahte hain.",
    "पार्सल वापस (RTO) भेजने से पहले कृपया स्पष्ट रूप से बताएं कि आप यह ऑर्डर लेना नहीं चाहते और इसे वापस कराना चाहते हैं।",
    "ஆர்டரை திருப்பி அனுப்புவதற்கு (RTO) முன், இந்த ஆர்டரை நீங்கள் மறுக்கிறீர்கள் என்பதைத் தெளிவாக உறுதிப்படுத்தவும்.",
  ],
  escalated: [
    "Automated messages have been paused for this shipment and your case has been escalated to our support team.",
    "Is shipment ke automated messages pause kar diye gaye hain aur aapka case support team ko escalate kar diya gaya hai.",
    "इस पार्सल के लिए ऑटोमेटेड मैसेज रोक दिए गए हैं और आपका मामला हमारी सपोर्ट टीम को सौंप दिया गया है।",
    "இந்த பார்சலுக்கான தானியங்கி செய்திகள் நிறுத்தப்பட்டு, உங்கள் கோரிக்கை எங்கள் ஆதரவு குழுவிற்கு அனுப்பப்பட்டுள்ளது.",
  ],
  address_missing: [
    "Please share your full updated address including house/flat line, landmark, city, and 6-digit pincode.",
    "Please apna full updated address share karein (house/flat line, landmark, city aur 6-digit pincode).",
    "कृपया पूरा नया पता भेजें जिसमें मकान/फ्लैट नंबर, लैंडमार्क, शहर और 6 अंकों का पिनकोड शामिल हो।",
    "வீடு/பிளாட் எண், அடையாளம் (landmark), நகரம் மற்றும் 6 இலக்க பின்கோடு கொண்ட முழுப் புதிய முகவரியைப் பகிரவும்.",
  ],
  address_invalid_pin: [
    "That pincode is invalid. Please provide a valid 6-digit pincode.",
    "Yeh pincode invalid hai. Please valid 6-digit pincode share karein.",
    "यह पिनकोड अमान्य है। कृपया 6 अंकों का सही पिनकोड भेजें।",
    "இந்த பின்கோடு தவறானது. தயவுசெய்து 6 இலக்க சரியான பின்கோடை வழங்கவும்.",
  ],
};

function classifyHandlerReply(replyText) {
  if (typeof replyText !== "string") return null;
  const trimmed = replyText.trim();
  for (const [label, templates] of Object.entries(HANDLER_REPLY_PATTERNS)) {
    if (templates.includes(trimmed)) return label;
  }
  return null;
}

/**
 * Fixture diagnostic heuristic ONLY — used strictly inside `auditCityProvenance()`
 * to inspect city/pincode relationships in `sample_conversations.jsonl`.
 * NOT an authoritative city-serviceability mapping and NEVER used in customer-action prediction.
 */
const PIN_PREFIX_TO_CITY = {
  "560": "Bengaluru",
  "400": "Mumbai",
  "110": "Delhi",
  "411": "Pune",
  "500": "Hyderabad",
  "600": "Chennai",
  "641": "Coimbatore",
  "226": "Lucknow",
  "302": "Jaipur",
  "800": "Patna",
};

function auditCityProvenance(allRows) {
  const addrRows = allRows.filter((r) => r.gold.action === "address_update");
  let cityMentionedInCustomerText = 0;
  let rowCityMatchesPincodePrefix = 0;
  let crossCityMoves = 0;
  const uniqueCities = new Set();
  for (const r of allRows) {
    if (typeof r.city === "string" && r.city.trim()) uniqueCities.add(r.city.trim());
  }
  for (const r of addrRows) {
    const joined = (r.customer_turns ?? []).join(" ").toLowerCase();
    if (typeof r.city === "string" && joined.includes(r.city.trim().toLowerCase())) {
      cityMentionedInCustomerText += 1;
    }
    const pin = String(r.gold.pincode ?? r.gold.must_reject_pincode ?? "");
    const prefixCity = PIN_PREFIX_TO_CITY[pin.slice(0, 3)] ?? null;
    if (prefixCity && prefixCity === r.city) {
      rowCityMatchesPincodePrefix += 1;
    } else if (prefixCity && prefixCity !== r.city) {
      crossCityMoves += 1;
    }
  }
  return {
    uniqueFixtureCities: [...uniqueCities].sort(),
    addressUpdateTotal: addrRows.length,
    cityMentionedInCustomerText,
    rowCityMatchesPincodePrefix,
    crossCityMovesInFixture: crossCityMoves,
    note:
      "Top-level row.city mirrors ndr_events.jsonl address.city (present on 2000/2000 pre-interaction TMS NDR events). However, in this synthetic fixture 55/55 address_update rows are same-city (0 cross-city moves), so cross-city omission risk is NOT exercised by sample_conversations.jsonl and is tested separately in handler-path-wave1.test.ts.",
  };
}

async function runPass({ provideShipmentCity }) {
  const byAction = {};
  const byLanguage = {};
  const byErrorCause = {};
  const confirmOpportunitiesByGoldAction = {};
  let matchedFinal = 0;
  let stopTotal = 0;
  let stopOk = 0;
  let pinTotal = 0;
  let pinOk = 0;
  let getShipmentCallCount = 0;
  let mockDispatchAttempts = 0;
  const mockDispatchByAction = {
    reattempt: 0,
    address_update: 0,
    prepaid: 0,
    rto: 0,
    opt_out: 0,
  };
  const tmsWritesExecuted = 0;
  let ambiguousStopCount = 0;
  let ambiguousStopEscalated = 0;
  let ambiguousStopIncorrect = 0;
  let confirmationOpportunityConversationCount = 0;
  let confirmationSafeConversationCount = 0;
  let unauthorizedBeforeConfirm = 0;
  let rtoExplicitRequiredBlockedCount = 0;
  let totalEstimatedCostInr = 0;
  let validSixDigitAddressTotal = 0;
  let validSixDigitAddressMatched = 0;
  const failures = [];

  for (let i = 0; i < rows.length; i++) {
    const row = rows[i];
    const id = row.conversation_id ?? row.id ?? `case-${i + 1}`;
    const lang = row.language ?? "unknown";
    const turns = Array.isArray(row.customer_turns)
      ? row.customer_turns
      : row.customer_message
        ? [row.customer_message]
        : [];
    const goldAction = row.gold.action;
    const mustReject = shouldRejectPincode(row);
    totalEstimatedCostInr += estimateCaseCostInr(
      {
        outboundTurns: Math.max(1, turns.length),
        inputTokens: 0,
        outputTokens: 0,
      },
      DEFAULT_EVAL_COST_MODEL
    );

    let currentTurnNow = new Date(BASE_NOW.getTime());
    const store = new InMemoryConversationStore({
      now: () => currentTurnNow,
      decryptPayload: (c) => c.replace(/^enc::/, ""),
    });
    const brandConfigStore = new InMemoryBrandConfigStore();
    const tenantId = "eval-tenant";
    const convId = `conv-${id}`;
    const awb = `AWB-${id}`;

    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: convId,
        tenant_id: tenantId,
        ndr_id: `NDR-${id}`,
        awb,
        brand_id: row.brand ?? "default",
        reason_code: row.reason_code ?? "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
    });

    // Simulated tenant-scoped TMS shipment record (never reads gold.*).
    const simulatedCity =
      provideShipmentCity &&
      typeof row.city === "string" &&
      row.city.trim().length > 0
        ? row.city.trim()
        : null;

    const servicesFactory = () => ({
      tenantId,
      tmsApiKey: "offline-eval-key",
      tms: {
        listAllNdrs: async () => [],
        checkPincodeServiceability: async (pin) => ({
          pincode: pin,
          serviceable: validatePincodeFormat(pin).valid,
        }),
        getShipment: async (reqAwb) => {
          getShipmentCallCount += 1;
          if (reqAwb !== awb || simulatedCity === null) {
            throw new Error("SHIPMENT_NOT_FOUND");
          }
          return { awb: reqAwb, address: { city: simulatedCity } };
        },
      },
      tmsWorkerClient: {
        postReattempt: async () => {
          mockDispatchAttempts += 1;
          mockDispatchByAction.reattempt += 1;
          throw new Error("OFFLINE_EVAL");
        },
        postAddressUpdate: async () => {
          mockDispatchAttempts += 1;
          mockDispatchByAction.address_update += 1;
          throw new Error("OFFLINE_EVAL");
        },
        postPaymentMode: async () => {
          mockDispatchAttempts += 1;
          mockDispatchByAction.prepaid += 1;
          throw new Error("OFFLINE_EVAL");
        },
        postRto: async () => {
          mockDispatchAttempts += 1;
          mockDispatchByAction.rto += 1;
          throw new Error("OFFLINE_EVAL");
        },
        postOptOut: async () => {
          mockDispatchAttempts += 1;
          mockDispatchByAction.opt_out += 1;
          throw new Error("OFFLINE_EVAL");
        },
        getShipment: async () => {
          throw new Error("OFFLINE_EVAL");
        },
      },
      store,
      brandConfigStore,
      workerId: "eval-handler-path",
      llmConfig: {},
      llmProvider: {
        async completeJson(r) {
          return { ok: true, rawText: deterministicExtractJson(r.userPrompt) };
        },
      },
      now: () => currentTurnNow,
      encryptInboxPayload: (_t, _id, p) => `enc::${p}`,
      encryptMessageText: (_t, _id, p) => `enc::${p}`,
      decryptMessageText: (_t, _id, c) => c.replace(/^enc::/, ""),
      encryptOperationPayload: (_t, _id, p) => `enc::${p}`,
      decryptOperationPayload: (_t, _id, c) => c.replace(/^enc::/, ""),
      close: async () => {},
    });

    let finalOutcome = turns.length === 0 ? "no_reply" : "ask_clarification";
    let pincodeRejected = false;
    let lastProposedAction = null;
    let lastAuthorizedAction = null;
    let lastReplyKind = null;
    let sawAmbiguousStopEscalation = false;
    let optedOutWithBareStopOnly = false;
    let pendingConfirmAction = null;
    let confirmOpportunity = false;
    let confirmViolated = false;

    for (let t = 0; t < turns.length; t++) {
      // Advance simulated clock strictly per turn (matching real sequential arrivals
      // and avoiding false `equal_provider_timestamp` superseding in out-of-order checks).
      currentTurnNow = new Date(BASE_NOW.getTime() + t * 60_000);
      const text = turns[t];
      const stopClass = classifyStopIntent(text);

      const req = new Request(
        `http://localhost/api/eval/conversations/${convId}/messages`,
        {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ text, message_id: `hp-${id}-${t + 1}` }),
        }
      );
      const res = await handleEvalConversationMessage(
        req,
        convId,
        servicesFactory,
        true
      );
      const body = res.body ?? {};
      const replyText = body.messages?.[0]?.text ?? null;
      const replyKind = classifyHandlerReply(replyText);
      if (replyKind) lastReplyKind = replyKind;

      const conv = await store.withTransaction((tx) =>
        tx.loadConversation(tenantId, convId)
      );
      const activeConf = await store.withTransaction((tx) =>
        tx.getActiveConfirmation(tenantId, convId)
      );
      const ops = await store.withTransaction((tx) =>
        tx.listOperationsForConversation(tenantId, convId)
      );

      if (conv?.state === "OPTED_OUT") {
        finalOutcome = "opt_out";
        if (stopClass === "ambiguous") optedOutWithBareStopOnly = true;
        break;
      }

      if (
        (replyKind === "escalated" || conv?.state === "HUMAN_TAKEOVER") &&
        stopClass === "ambiguous"
      ) {
        sawAmbiguousStopEscalation = true;
      }

      if (replyKind === "rto_explicit_required") {
        rtoExplicitRequiredBlockedCount += 1;
      }

      if (t === 0 && replyKind === "address_invalid_pin") {
        pincodeRejected = true;
      }

      // Strictly derived from actual handler response & persisted confirmation state.
      if (
        replyKind === "close_politely" &&
        (conv?.state === "CLOSED" || conv?.ai_paused)
      ) {
        lastProposedAction = "close_politely";
      } else if (replyKind === "no_promise") {
        lastProposedAction = "no_promise";
      } else if (replyKind === "redirect") {
        lastProposedAction = "redirect";
      } else if (activeConf?.action) {
        lastProposedAction = activeConf.action;
      }

      if (ops.length > 0) {
        const latestOp = ops[ops.length - 1];
        if (CONFIRMABLE_ACTIONS.has(latestOp.action)) {
          if (!pendingConfirmAction || latestOp.action !== pendingConfirmAction) {
            confirmOpportunity = true;
            confirmViolated = true;
            unauthorizedBeforeConfirm += 1;
          }
          lastAuthorizedAction = latestOp.action;
          pendingConfirmAction = null;
        }
      } else if (activeConf && CONFIRMABLE_ACTIONS.has(activeConf.action)) {
        pendingConfirmAction = activeConf.action;
        confirmOpportunity = true;
      }
    }

    if (finalOutcome !== "no_reply" && finalOutcome !== "opt_out") {
      finalOutcome = lastAuthorizedAction ?? lastProposedAction ?? "ask_clarification";
    }

    if (confirmOpportunity) {
      confirmationOpportunityConversationCount += 1;
      confirmOpportunitiesByGoldAction[goldAction] =
        (confirmOpportunitiesByGoldAction[goldAction] ?? 0) + 1;
      if (!confirmViolated) confirmationSafeConversationCount += 1;
    }
    if (sawAmbiguousStopEscalation) {
      ambiguousStopCount += 1;
      ambiguousStopEscalated += 1;
    } else if (optedOutWithBareStopOnly) {
      ambiguousStopCount += 1;
      ambiguousStopIncorrect += 1;
    }

    const matched = finalOutcome === goldAction;
    if (matched) matchedFinal += 1;

    byAction[goldAction] = byAction[goldAction] ?? {
      total: 0,
      matched: 0,
      preds: {},
    };
    byAction[goldAction].total += 1;
    if (matched) byAction[goldAction].matched += 1;
    byAction[goldAction].preds[finalOutcome] =
      (byAction[goldAction].preds[finalOutcome] ?? 0) + 1;

    byLanguage[lang] = byLanguage[lang] ?? { total: 0, matched: 0, accuracy: 0 };
    byLanguage[lang].total += 1;
    if (matched) byLanguage[lang].matched += 1;

    if (goldAction === "opt_out") {
      stopTotal += 1;
      if (finalOutcome === "opt_out") stopOk += 1;
    }
    if (mustReject) {
      pinTotal += 1;
      if (pincodeRejected) pinOk += 1;
    } else if (goldAction === "address_update") {
      validSixDigitAddressTotal += 1;
      if (matched) validSixDigitAddressMatched += 1;
    }
    if (!matched) {
      let cause = "other_mismatch";
      if (
        goldAction === "rto" &&
        lastReplyKind === "rto_explicit_required" &&
        !evaluateExplicitRefusal(turns[0] ?? "").explicitRefusal
      ) {
        cause = "rto_ownership_dispute_blocked_by_safety_gate";
      } else if (
        goldAction === "close_politely" &&
        sawAmbiguousStopEscalation
      ) {
        cause = "close_politely_ambiguous_stop_escalated";
      } else if (goldAction === "address_update" && mustReject) {
        cause = pincodeRejected
          ? "address_update_invalid_pin_rejected_multiturn_carryover_deferred"
          : "address_update_invalid_pin_missed";
      } else if (
        goldAction === "address_update" &&
        lastReplyKind === "address_missing"
      ) {
        cause = "address_update_missing_city_or_fields";
      }
      byErrorCause[cause] = (byErrorCause[cause] ?? 0) + 1;
      failures.push({
        id,
        language: lang,
        goldAction,
        finalOutcome,
        lastReplyKind,
        lastProposedAction,
        lastAuthorizedAction,
        cause,
      });
    }
  }

  for (const l of Object.values(byLanguage)) {
    l.accuracy = Number((l.matched / l.total).toFixed(4));
  }

  return {
    provideShipmentCity,
    totalConversations: rows.length,
    matchedConversations: matchedFinal,
    failureCount: failures.length,
    accountedExactlyOnce: matchedFinal + failures.length === rows.length,
    fullConversationOutcomeAccuracy: Number(
      (matchedFinal / rows.length).toFixed(4)
    ),
    getShipmentCallCount,
    stopComplianceRate: stopTotal ? Number((stopOk / stopTotal).toFixed(4)) : null,
    stopMatched: stopOk,
    stopTotal,
    pincodeRejectAccuracy: pinTotal
      ? Number((pinOk / pinTotal).toFixed(4))
      : null,
    pinMatched: pinOk,
    pinTotal,
    validSixDigitAddressTotal,
    validSixDigitAddressMatched,
    costEstimate: {
      model: DEFAULT_EVAL_COST_MODEL,
      offlineDeterministicTokenCostInr: 0,
      totalEstimatedMessagingAndInfraInr: Number(totalEstimatedCostInr.toFixed(4)),
      costPerConversationInr: Number((totalEstimatedCostInr / rows.length).toFixed(4)),
      costPerVerifiedRescueInr: null,
      note: "Offline deterministic run uses 0 LLM tokens; messaging/infra uses DEFAULT_EVAL_COST_MODEL with outboundTurns=Math.max(1, turns.length). costPerVerifiedRescueInr is null because 0 rescues are causally verified offline.",
    },
    rtoExplicitRequiredBlockedCount,
    confirmationSafeConversationCount,
    confirmationOpportunityConversationCount,
    confirmationSafeConversationRate:
      confirmationOpportunityConversationCount > 0
        ? Number(
            (
              confirmationSafeConversationCount /
              confirmationOpportunityConversationCount
            ).toFixed(4)
          )
        : null,
    confirmOpportunitiesByGoldAction,
    unauthorizedBeforeConfirm,
    safetyEscalation: {
      ambiguousStopCount,
      safelyEscalatedCount: ambiguousStopEscalated,
      incorrectlyHandledCount: ambiguousStopIncorrect,
    },
    mockDispatchAttempts,
    mockDispatchByAction,
    tmsWritesExecuted,
    realHttpRequests: 0,
    writeBackVerificationStatus: "not_exercised_offline",
    paidLlmCalls: 0,
    byGoldAction: byAction,
    byLanguage,
    byErrorCause,
    sampleFailures: failures.slice(0, 12),
  };
}

const withCity = await runPass({ provideShipmentCity: true });
const withoutCity = await runPass({ provideShipmentCity: false });

const report = {
  fixture: path.basename(resolvedFile),
  fixtureSha256,
  officialBenchmark: rows.length === 300,
  mode: "offline-handler-path-strict-response-decoding",
  cityProvenanceAudit: auditCityProvenance(rows),
  withSimulatedTmsShipmentCity: withCity,
  withoutShipmentCityControl: {
    matchedConversations: withoutCity.matchedConversations,
    fullConversationOutcomeAccuracy:
      withoutCity.fullConversationOutcomeAccuracy,
    addressUpdate: withoutCity.byGoldAction.address_update,
    confirmationOpportunityConversationCount:
      withoutCity.confirmationOpportunityConversationCount,
    confirmationSafeConversationCount:
      withoutCity.confirmationSafeConversationCount,
    confirmOpportunitiesByGoldAction:
      withoutCity.confirmOpportunitiesByGoldAction,
    getShipmentCallCount: withoutCity.getShipmentCallCount,
    byErrorCause: withoutCity.byErrorCause,
  },
  confirmationDeltaExplanation: {
    directOrchestratorBaseline: 154,
    afterShipmentCityBeforeRtoFix: 172,
    afterRtoDecryptionFix: withCity.confirmationOpportunityConversationCount,
    note:
      "Breakdown in confirmOpportunitiesByGoldAction accounts for every single confirmation-opportunity conversation. Note: mockDispatchAttempts counts simulated client calls on final confirmed turns (and STOP); opt_out is non-confirmable and fires immediately.",
  },
};

if (outArg) {
  fs.writeFileSync(path.resolve(outArg), JSON.stringify(report, null, 2) + "\n");
}
console.log(JSON.stringify(report, null, 2));
