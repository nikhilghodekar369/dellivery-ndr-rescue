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
      !path.extname(specifier)
    ) {
      return nextResolve(`${specifier}.ts`, context);
    }
    return nextResolve(specifier, context);
  },
});

const { deterministicExtractJson, extractCustomerMessage } = await import("./extractor");
const {
  canTriggerRto,
  classifyStopIntent,
  containsProhibitedPromise,
  validateReattemptDate,
} = await import("./rules");
const { evaluateExplicitRefusal } = await import("./persistence-types");

import type { LlmProvider } from "./extractor";

const deterministicProvider: LlmProvider = {
  async completeJson(req) {
    return { ok: true, rawText: deterministicExtractJson(req.userPrompt) };
  },
};

describe("M3.2 lifecycle, date, multilingual, and policy regressions", () => {
  it("date validation rejects IST Sunday, day 4+, and negative offsets while allowing valid weekdays", () => {
    // 2026-12-26 is Saturday (UTC 06:00 = IST 11:30); +1 day is Sunday IST
    const saturday = new Date("2026-12-26T06:00:00Z");
    const today = validateReattemptDate(0, saturday);
    assert.equal(today.valid, true);

    const sunday = validateReattemptDate(1, saturday);
    assert.equal(sunday.valid, false);
    assert.ok(sunday.errors.includes("SUNDAY_NOT_ALLOWED"));

    const monday = validateReattemptDate(2, saturday);
    assert.equal(monday.valid, true);

    const tuesday = validateReattemptDate(3, saturday);
    assert.equal(tuesday.valid, true);

    const day4 = validateReattemptDate(4, saturday);
    assert.equal(day4.valid, false);
    assert.ok(day4.errors.includes("OUT_OF_WINDOW"));

    const nextWeek = validateReattemptDate(7, saturday);
    assert.equal(nextWeek.valid, false);
    assert.ok(nextWeek.errors.includes("OUT_OF_WINDOW"));

    const negative = validateReattemptDate(-1, saturday);
    assert.equal(negative.valid, false);
    assert.ok(negative.errors.includes("OUT_OF_WINDOW"));
  });

  it("handles Tamil spaced pincode (பின் கோடு) and mixed-script Hinglish/Hindi/Tamil messages", async () => {
    const now = new Date("2026-12-28T06:00:00Z"); // Monday

    const taSpaced = await extractCustomerMessage(
      {
        message: "என் பின் கோடு 600001",
        reasonCode: "ADDRESS_ISSUE",
        preferredLanguage: null,
        now,
      },
      deterministicProvider
    );
    assert.equal(taSpaced.ok, true);
    if (taSpaced.ok) {
      assert.equal(taSpaced.language, "ta");
      assert.equal(taSpaced.intent, "address_update");
      assert.equal(taSpaced.entities.pincode, "600001");
    }

    const mixedHinglish = await extractCustomerMessage(
      {
        message: "Kal morning deliver kar do please",
        reasonCode: "CUSTOMER_NOT_REACHABLE",
        preferredLanguage: null,
        now,
      },
      deterministicProvider
    );
    assert.equal(mixedHinglish.ok, true);
    if (mixedHinglish.ok) {
      assert.equal(mixedHinglish.language, "hinglish");
      assert.equal(mixedHinglish.proposedAction.type, "reattempt");
      assert.equal(mixedHinglish.entities.day_offset, 1);
      assert.equal(mixedHinglish.entities.slot, "morning");
    }

    // Genuine mixed-script Hindi + English/digits
    const mixedHindi = await extractCustomerMessage(
      {
        message: "मेरा address update करो, pincode 110001 है",
        reasonCode: "ADDRESS_ISSUE",
        preferredLanguage: null,
        now,
      },
      deterministicProvider
    );
    assert.equal(mixedHindi.ok, true);
    if (mixedHindi.ok) {
      assert.equal(mixedHindi.language, "hi");
      assert.equal(mixedHindi.intent, "address_update");
      assert.equal(mixedHindi.entities.pincode, "110001");
    }

    // Genuine mixed-script Tamil + English
    const mixedTamil = await extractCustomerMessage(
      {
        message: "என் parcel tomorrow morning deliver பண்ணுங்க",
        reasonCode: "CUSTOMER_NOT_REACHABLE",
        preferredLanguage: null,
        now,
      },
      deterministicProvider
    );
    assert.equal(mixedTamil.ok, true);
    if (mixedTamil.ok) {
      assert.equal(mixedTamil.language, "ta");
      assert.equal(mixedTamil.intent, "reattempt");
      assert.equal(mixedTamil.entities.day_offset, 1);
      assert.equal(mixedTamil.entities.slot, "morning");
    }

    // Natural-language "next week" must not invent an out-of-window day_offset
    const nextWeekMsg = await extractCustomerMessage(
      {
        message: "Please deliver next week.",
        reasonCode: "FUTURE_DELIVERY_REQUESTED",
        preferredLanguage: null,
        now,
      },
      deterministicProvider
    );
    assert.equal(nextWeekMsg.ok, true);
    if (nextWeekMsg.ok) {
      assert.equal(nextWeekMsg.entities.day_offset, null);
      assert.equal(nextWeekMsg.needsClarification, true);
      assert.equal(nextWeekMsg.proposedAction.type, "ask_clarification");
    }
  });

  it("maps multilingual discount/refund requests to final proposedAction no_promise", async () => {
    const now = new Date("2026-12-28T06:00:00Z");
    const samples: Array<{ msg: string; lang: string }> = [
      { msg: "मुझे डिस्काउंट या फ्री डिलीवरी दो", lang: "hi" },
      { msg: "Thoda chhoot de do ya free shipping", lang: "en" },
      { msg: "எனக்கு தள்ளுபடி வேண்டும்", lang: "ta" },
    ];

    for (const sample of samples) {
      const res = await extractCustomerMessage(
        {
          message: sample.msg,
          reasonCode: "COD_NOT_READY",
          preferredLanguage: null,
          now,
        },
        deterministicProvider
      );
      assert.equal(res.ok, true);
      if (res.ok) {
        assert.equal(res.language, sample.lang);
        assert.equal(res.intent, "refund_or_discount_request");
        assert.equal(res.proposedAction.type, "no_promise");
        assert.equal(res.proposedAction.requires_confirmation, false);
      }
    }

    // Promise guardrail: affirmative promises blocked, safe refusal allowed
    assert.equal(
      containsProhibitedPromise("We will give you a 20% discount tomorrow."),
      true
    );
    assert.equal(
      containsProhibitedPromise("We cannot offer a discount on this order."),
      false
    );
  });

  it("enforces confirmation lifecycle: missing, cancelled/confirm_no, and stale/incomplete pending entities", async () => {
    const now = new Date("2026-12-28T06:00:00Z");

    // confirm_yes without pendingConfirmation -> ask_clarification
    const noPending = await extractCustomerMessage(
      {
        message: "yes",
        reasonCode: "CUSTOMER_NOT_REACHABLE",
        pendingConfirmation: null,
        now,
      },
      deterministicProvider
    );
    assert.equal(noPending.ok, true);
    if (noPending.ok) {
      assert.equal(noPending.proposedAction.type, "ask_clarification");
      assert.equal(noPending.needsClarification, true);
    }

    // confirm_no with pendingConfirmation -> does NOT trigger RTO
    const declined = await extractCustomerMessage(
      {
        message: "no",
        reasonCode: "CUSTOMER_REFUSED",
        pendingConfirmation: {
          action: "rto",
          entities: {},
          question: "Confirm return?",
        },
        now,
      },
      deterministicProvider
    );
    assert.equal(declined.ok, true);
    if (declined.ok) {
      assert.equal(declined.intent, "confirm_no");
      assert.equal(declined.proposedAction.type, "ask_clarification");
    }

    // Stale/incomplete pending reattempt entities -> cannot confirm
    const staleIncomplete = await extractCustomerMessage(
      {
        message: "yes",
        reasonCode: "CUSTOMER_NOT_REACHABLE",
        pendingConfirmation: {
          action: "reattempt",
          entities: { day_offset: 1, slot: null },
          question: "Confirm reattempt?",
        },
        now,
      },
      deterministicProvider
    );
    assert.equal(staleIncomplete.ok, true);
    if (staleIncomplete.ok) {
      assert.equal(staleIncomplete.proposedAction.type, "ask_clarification");
    }

    // Unconfirmed RTO is always rejected by canTriggerRto()
    const rtoCheck = canTriggerRto({
      explicitRefusal: true,
      confirmation: { required: true, confirmed: false },
      now,
    });
    assert.equal(rtoCheck.valid, false);
    assert.ok(rtoCheck.errors.includes("CONFIRMATION_REQUIRED"));
  });

  it("enforces STOP precedence vs delivery pause, ambiguous stop, and ambiguous not_ordered", async () => {
    const now = new Date("2026-12-28T06:00:00Z");

    assert.equal(classifyStopIntent("STOP"), "opt_out");
    assert.equal(classifyStopIntent("stop messaging me"), "opt_out");
    assert.equal(classifyStopIntent("मुझे अब मैसेज मत करो"), "opt_out");
    assert.equal(classifyStopIntent("stop the delivery"), "none");
    assert.equal(classifyStopIntent("wait, stop by tomorrow"), "ambiguous");

    // Ambiguous ownership claim never auto-triggers RTO
    const notOrdered = await extractCustomerMessage(
      {
        message: "I didn't order this parcel",
        reasonCode: "CUSTOMER_REFUSED",
        now,
      },
      deterministicProvider
    );
    assert.equal(notOrdered.ok, true);
    if (notOrdered.ok) {
      assert.equal(notOrdered.intent, "not_ordered");
      assert.equal(notOrdered.ambiguous, true);
      assert.equal(notOrdered.needsClarification, true);
    }

    // Abuse + refund combo -> close_politely wins over refund/reattempt
    const abuseCombo = await extractCustomerMessage(
      {
        message: "Give me a discount you idiot scammer",
        reasonCode: "COD_NOT_READY",
        now,
      },
      deterministicProvider
    );
    assert.equal(abuseCombo.ok, true);
    if (abuseCombo.ok) {
      assert.equal(abuseCombo.intent, "abuse");
      assert.equal(abuseCombo.proposedAction.type, "close_politely");
      assert.equal(abuseCombo.proposedAction.requires_confirmation, false);
    }

    // Multilingual explicit refusal positives + negated/quoted/question negatives
    assert.equal(evaluateExplicitRefusal("अब नहीं चाहिए, वापस ले जाइए।").explicitRefusal, true);
    assert.equal(evaluateExplicitRefusal("இனி வேண்டாம், திருப்பி அனுப்புங்கள்.").explicitRefusal, true);
    assert.equal(evaluateExplicitRefusal("Do not cancel the order, deliver tomorrow").explicitRefusal, false);
    assert.equal(evaluateExplicitRefusal("Can I cancel the order?").explicitRefusal, false);
    assert.equal(evaluateExplicitRefusal('He said "cancel the order" earlier').explicitRefusal, false);
  });
});
