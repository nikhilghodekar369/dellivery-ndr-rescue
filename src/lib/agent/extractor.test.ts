import assert from "node:assert/strict";
import { describe, it } from "node:test";

const extractorPath = "./extractor.ts";
const rulesPath = "./rules.ts";
const {
  OpenAiCompatibleProvider,
  deterministicExtractJson,
  extractCustomerMessage,
  extractLocalAddressCandidates,
  readResponseBodyWithLimit,
} = (await import(extractorPath)) as typeof import("./extractor");
const { canTriggerRto } = (await import(rulesPath)) as typeof import("./rules");

import type { LlmProvider, LlmProviderResponse } from "./extractor";

function mockProvider(response: LlmProviderResponse): LlmProvider {
  return {
    async completeJson() {
      return response;
    },
  };
}

describe("extractor two-stage PII + address parsing", () => {
  it("extracts address candidates locally and masks PII before LLM prompt", async () => {
    const msg =
      "Kavya Sharma, please deliver to Flat 302, Shanti Apartments, near SBI ATM, Bengaluru, 560038, call +91 9876543210";
    const candidates = extractLocalAddressCandidates(msg);
    assert.equal(candidates.pincode, "560038");
    assert.equal(candidates.landmark, "SBI ATM");
    assert.equal(candidates.city, "Bengaluru");
    assert.ok(candidates.line1?.includes("Flat 302"));

    const out = await extractCustomerMessage(
      {
        message: msg,
        reasonCode: "ADDRESS_ISSUE",
        knownCustomerNames: ["Kavya Sharma"],
      },
      mockProvider({
        ok: true,
        rawText: JSON.stringify({
          language: "en",
          language_confidence: 0.95,
          intent: "address_update",
          intent_confidence: 0.92,
          entities: {},
          entity_confidence: 0.85,
        }),
      })
    );

    assert.equal(out.ok, true);
    if (!out.ok) return;
    assert.equal(out.maskedPromptSent.includes("Kavya"), false);
    assert.equal(out.maskedPromptSent.includes("9876543210"), false);
    assert.equal(out.maskedPromptSent.includes("560038"), false);
    assert.equal(out.entities.pincode, "560038");
    assert.equal(out.entities.landmark, "SBI ATM");
    assert.equal(out.entities.city, "Bengaluru");
    assert.equal(out.proposedAction.type, "address_update");
  });
});

describe("extractor languages, intents, and safety", () => {
  it("supports all 4 languages and flags low language confidence", async () => {
    for (const lang of ["en", "hinglish", "hi", "ta"] as const) {
      const out = await extractCustomerMessage(
        { message: "test", reasonCode: "CUSTOMER_NOT_REACHABLE" },
        mockProvider({
          ok: true,
          rawText: JSON.stringify({
            language: lang,
            language_confidence: 0.9,
            intent: "reattempt",
            intent_confidence: 0.9,
            entities: { day_offset: 0, slot: "evening" },
            entity_confidence: 0.9,
          }),
        })
      );
      assert.equal(out.ok, true);
      if (out.ok) assert.equal(out.language, lang);
    }

    const lowLang = await extractCustomerMessage(
      { message: "???", reasonCode: "CUSTOMER_NOT_REACHABLE" },
      mockProvider({
        ok: true,
        rawText: JSON.stringify({
          language: "ta",
          language_confidence: 0.3,
          intent: "unclear",
          intent_confidence: 0.2,
          entities: {},
          entity_confidence: 0.1,
          ambiguous: true,
        }),
      })
    );
    assert.equal(lowLang.ok, true);
    if (lowLang.ok) {
      assert.equal(lowLang.needsLanguageChoice, true);
      assert.equal(lowLang.needsClarification, true);
    }
  });

  it("never infers confirmation from 'yes' without pendingConfirmation context", async () => {
    const withoutCtx = await extractCustomerMessage(
      { message: "Yes", reasonCode: "CUSTOMER_NOT_REACHABLE" },
      mockProvider({
        ok: true,
        rawText: JSON.stringify({
          language: "en",
          language_confidence: 0.9,
          intent: "confirm_yes",
          intent_confidence: 0.9,
          entities: {},
          entity_confidence: 0.9,
        }),
      })
    );
    assert.equal(withoutCtx.ok, true);
    if (withoutCtx.ok) {
      assert.equal(withoutCtx.proposedAction.type, "ask_clarification");
      assert.equal(withoutCtx.needsClarification, true);
    }

    const withCtx = await extractCustomerMessage(
      {
        message: "Yes",
        reasonCode: "CUSTOMER_NOT_REACHABLE",
        pendingConfirmation: {
          action: "reattempt",
          entities: { day_offset: 1, slot: "morning" },
          question: "Confirm tomorrow morning delivery?",
        },
      },
      mockProvider({
        ok: true,
        rawText: JSON.stringify({
          language: "en",
          language_confidence: 0.9,
          intent: "confirm_yes",
          intent_confidence: 0.95,
          entities: {},
          entity_confidence: 0.9,
        }),
      })
    );
    assert.equal(withCtx.ok, true);
    if (withCtx.ok) {
      assert.equal(withCtx.proposedAction.type, "reattempt");
      assert.equal(withCtx.proposedAction.entities.day_offset, 1);
      assert.equal(withCtx.proposedAction.entities.slot, "morning");
    }
  });

  it("rejects Sunday dates and handles missing slot clarification", async () => {
    // 2026-12-26 is Saturday IST -> +1 day is Sunday
    const sat = new Date("2026-12-26T06:00:00Z");
    const sunday = await extractCustomerMessage(
      {
        message: "Kal subah bhej do",
        reasonCode: "FUTURE_DELIVERY_REQUESTED",
        now: sat,
      },
      mockProvider({
        ok: true,
        rawText: JSON.stringify({
          language: "hinglish",
          language_confidence: 0.9,
          intent: "reattempt",
          intent_confidence: 0.9,
          entities: { day_offset: 1, slot: "morning" },
          entity_confidence: 0.9,
        }),
      })
    );
    assert.equal(sunday.ok, true);
    if (sunday.ok) {
      assert.deepEqual(sunday.validationErrors, ["SUNDAY_NOT_ALLOWED"]);
      assert.equal(sunday.proposedAction.type, "ask_clarification");
    }

    const missingSlot = await extractCustomerMessage(
      { message: "Maybe tomorrow", reasonCode: "CUSTOMER_NOT_REACHABLE" },
      mockProvider({
        ok: true,
        rawText: JSON.stringify({
          language: "en",
          language_confidence: 0.9,
          intent: "reattempt",
          intent_confidence: 0.6,
          entities: { day_offset: 1 },
          entity_confidence: 0.5,
          ambiguous: true,
        }),
      })
    );
    assert.equal(missingSlot.ok, true);
    if (missingSlot.ok) {
      assert.equal(missingSlot.missingFields.includes("slot"), true);
      assert.equal(missingSlot.proposedAction.type, "ask_clarification");
    }
  });

  it("maps opt_out, off_topic (redirect), and refund_or_discount_request (no_promise)", async () => {
    const cases = [
      { intent: "opt_out", expected: "opt_out" },
      { intent: "off_topic", expected: "redirect" },
      { intent: "refund_or_discount_request", expected: "no_promise" },
      { intent: "abuse", expected: "close_politely" },
      { intent: "prepaid", expected: "prepaid" },
      { intent: "rto", expected: "rto" },
    ] as const;

    for (const c of cases) {
      const out = await extractCustomerMessage(
        { message: "sample", reasonCode: "COD_NOT_READY" },
        mockProvider({
          ok: true,
          rawText: JSON.stringify({
            language: "en",
            language_confidence: 0.9,
            intent: c.intent,
            intent_confidence: 0.9,
            entities: {},
            entity_confidence: 0.8,
          }),
        })
      );
      assert.equal(out.ok, true);
      if (out.ok) assert.equal(out.proposedAction.type, c.expected);
    }
  });
});

describe("extractor error handling & provider safeguards", () => {
  it("handles malformed JSON, schema failure, timeout, 429, and unavailable provider", async () => {
    const badJson = await extractCustomerMessage(
      { message: "hi", reasonCode: "CUSTOMER_REFUSED" },
      mockProvider({ ok: true, rawText: "not json{" })
    );
    assert.equal(badJson.ok, false);
    if (!badJson.ok) assert.equal(badJson.errorCode, "malformed_output");

    const badSchema = await extractCustomerMessage(
      { message: "hi", reasonCode: "CUSTOMER_REFUSED" },
      mockProvider({ ok: true, rawText: JSON.stringify({ foo: "bar" }) })
    );
    assert.equal(badSchema.ok, false);
    if (!badSchema.ok) assert.equal(badSchema.errorCode, "schema_validation_failed");

    for (const code of [
      "provider_timeout",
      "rate_limited",
      "provider_unavailable",
    ] as const) {
      const errOut = await extractCustomerMessage(
        { message: "hi", reasonCode: "CUSTOMER_REFUSED" },
        mockProvider({ ok: false, errorCode: code })
      );
      assert.equal(errOut.ok, false);
      if (!errOut.ok) assert.equal(errOut.errorCode, code);
    }
  });

  it("discards model-invented address fields when local extraction finds none", async () => {
    const out = await extractCustomerMessage(
      {
        message: "Please update my address",
        reasonCode: "ADDRESS_ISSUE",
      },
      mockProvider({
        ok: true,
        rawText: JSON.stringify({
          language: "en",
          language_confidence: 0.9,
          intent: "address_update",
          intent_confidence: 0.9,
          entities: {
            line1: "99 Fake Street",
            landmark: "Fake Mall",
            city: "FakeCity",
            pincode: "999999",
          },
          entity_confidence: 0.9,
        }),
      })
    );
    assert.equal(out.ok, true);
    if (!out.ok) return;
    assert.equal(out.entities.line1, null);
    assert.equal(out.entities.landmark, null);
    assert.equal(out.entities.city, null);
    assert.equal(out.entities.pincode, null);
    assert.equal(out.proposedAction.type, "ask_clarification");
    assert.equal(out.needsClarification, true);
  });

  it("omits pendingConfirmation.question from provider prompt and includes IST date anchor & reason guidance", async () => {
    let capturedSystem = "";
    let capturedUser = "";
    await extractCustomerMessage(
      {
        message: "Yes",
        reasonCode: "FUTURE_DELIVERY_REQUESTED",
        knownCustomerNames: ["Kavya Sharma"],
        now: new Date("2026-12-26T06:00:00Z"),
        pendingConfirmation: {
          action: "reattempt",
          question:
            "Confirm delivery for Kavya Sharma at 12 MG Road, Pune, 560038, +91 9876543210?",
        },
      },
      {
        async completeJson(req) {
          capturedSystem = req.systemPrompt;
          capturedUser = req.userPrompt;
          return {
            ok: true,
            rawText: JSON.stringify({
              language: "en",
              language_confidence: 0.9,
              intent: "confirm_yes",
              intent_confidence: 0.4,
              entities: {},
              entity_confidence: 0.5,
            }),
          };
        },
      }
    );
    assert.equal(capturedUser.includes("Kavya"), false);
    assert.equal(capturedUser.includes("MG Road"), false);
    assert.equal(capturedUser.includes("Pune"), false);
    assert.equal(capturedUser.includes("9876543210"), false);
    assert.equal(capturedUser.includes("560038"), false);
    assert.equal(capturedUser.includes("2026-12-26"), true);
    assert.equal(capturedSystem.includes("FUTURE_DELIVERY_REQUESTED"), true);
  });

  it("rejects low-confidence or ambiguous 'yes' even with pendingConfirmation", async () => {
    const lowConf = await extractCustomerMessage(
      {
        message: "Yes maybe",
        reasonCode: "CUSTOMER_NOT_REACHABLE",
        pendingConfirmation: {
          action: "reattempt",
          question: "Confirm tomorrow morning?",
        },
      },
      mockProvider({
        ok: true,
        rawText: JSON.stringify({
          language: "en",
          language_confidence: 0.9,
          intent: "confirm_yes",
          intent_confidence: 0.4,
          entities: {},
          entity_confidence: 0.5,
        }),
      })
    );
    assert.equal(lowConf.ok, true);
    if (lowConf.ok) {
      assert.equal(lowConf.proposedAction.type, "ask_clarification");
    }

    const ambiguousYes = await extractCustomerMessage(
      {
        message: "Yes maybe",
        reasonCode: "CUSTOMER_NOT_REACHABLE",
        pendingConfirmation: {
          action: "reattempt",
          question: "Confirm tomorrow morning?",
        },
      },
      mockProvider({
        ok: true,
        rawText: JSON.stringify({
          language: "en",
          language_confidence: 0.9,
          intent: "confirm_yes",
          intent_confidence: 0.95,
          entities: {},
          entity_confidence: 0.9,
          ambiguous: true,
        }),
      })
    );
    assert.equal(ambiguousYes.ok, true);
    if (ambiguousYes.ok) {
      assert.equal(ambiguousYes.proposedAction.type, "ask_clarification");
    }
  });

  it("cancels reader on oversized response (>64 KB) and fails closed with null body", async () => {
    let cancelled = false;
    const bigStream = new ReadableStream<Uint8Array>({
      pull(controller) {
        controller.enqueue(new Uint8Array(40 * 1024));
      },
      cancel() {
        cancelled = true;
      },
    });
    const bigRes = new Response(bigStream, { status: 200 });
    const result = await readResponseBodyWithLimit(bigRes, 64 * 1024);
    assert.equal(result, null);
    assert.equal(cancelled, true);

    const noBodyRes = new Response(null, { status: 200 });
    assert.equal(await readResponseBodyWithLimit(noBodyRes, 64 * 1024), null);
  });

  it("enforces downstream canTriggerRto() safety gate without TMS calls", () => {
    // Ambiguous not_ordered / explicitRefusal=false rejected
    assert.equal(
      canTriggerRto({
        explicitRefusal: false,
        confirmation: { required: true, confirmed: true },
      }).valid,
      false
    );
    // Explicit refusal without confirmation rejected
    assert.equal(
      canTriggerRto({
        explicitRefusal: true,
        confirmation: { required: true, confirmed: false },
      }).valid,
      false
    );
    // Explicit refusal + confirmation passes
    assert.equal(
      canTriggerRto({
        explicitRefusal: true,
        confirmation: { required: true, confirmed: true },
      }).valid,
      true
    );
  });

  it("returns ask_clarification when confirm_yes has missing pending entities or non-confirmable action", async () => {
    const missingReattempt = await extractCustomerMessage(
      {
        message: "Yes",
        reasonCode: "CUSTOMER_NOT_REACHABLE",
        pendingConfirmation: {
          action: "reattempt",
          entities: { day_offset: 1 },
          question: "Confirm tomorrow?",
        },
      },
      mockProvider({
        ok: true,
        rawText: JSON.stringify({
          language: "en",
          language_confidence: 0.9,
          intent: "confirm_yes",
          intent_confidence: 0.95,
          entities: { day_offset: 2, slot: "evening" },
          entity_confidence: 0.9,
        }),
      })
    );
    assert.equal(missingReattempt.ok, true);
    if (missingReattempt.ok) {
      assert.equal(missingReattempt.proposedAction.type, "ask_clarification");
    }

    const missingAddress = await extractCustomerMessage(
      {
        message: "Yes",
        reasonCode: "ADDRESS_ISSUE",
        pendingConfirmation: {
          action: "address_update",
          entities: { line1: "Flat 302" },
          question: "Confirm address?",
        },
      },
      mockProvider({
        ok: true,
        rawText: JSON.stringify({
          language: "en",
          language_confidence: 0.9,
          intent: "confirm_yes",
          intent_confidence: 0.95,
          entities: {},
          entity_confidence: 0.9,
        }),
      })
    );
    assert.equal(missingAddress.ok, true);
    if (missingAddress.ok) {
      assert.equal(missingAddress.proposedAction.type, "ask_clarification");
    }

    // Runtime check: opt_out / redirect cannot be activated via confirm_yes
    for (const forbidden of ["opt_out", "redirect"] as const) {
      const blocked = await extractCustomerMessage(
        {
          message: "Yes",
          reasonCode: "CUSTOMER_NOT_REACHABLE",
          pendingConfirmation: {
            action: forbidden as unknown as "reattempt",
            question: "Confirm?",
          },
        },
        mockProvider({
          ok: true,
          rawText: JSON.stringify({
            language: "en",
            language_confidence: 0.9,
            intent: "confirm_yes",
            intent_confidence: 0.95,
            entities: {},
            entity_confidence: 0.9,
          }),
        })
      );
      assert.equal(blocked.ok, true);
      if (blocked.ok) {
        assert.equal(blocked.proposedAction.type, "ask_clarification");
      }
    }
  });

  it("requires city for address_update and discards model-invented city", async () => {
    const missingCity = await extractCustomerMessage(
      {
        message: "Flat 302, Shanti Apartments, near SBI ATM, 560038",
        reasonCode: "ADDRESS_ISSUE",
      },
      mockProvider({
        ok: true,
        rawText: JSON.stringify({
          language: "en",
          language_confidence: 0.9,
          intent: "address_update",
          intent_confidence: 0.9,
          entities: { city: "InventedCity" },
          entity_confidence: 0.9,
        }),
      })
    );
    assert.equal(missingCity.ok, true);
    if (missingCity.ok) {
      assert.equal(missingCity.entities.city, null);
      assert.equal(missingCity.missingFields.includes("city"), true);
      assert.equal(missingCity.proposedAction.type, "ask_clarification");
    }
  });

  it("handles ambiguous multi-city messages, unrelated city mentions, and landmark+city without comma", () => {
    assert.equal(
      extractLocalAddressCandidates("I am currently staying in Pune.").city,
      null
    );
    assert.equal(
      extractLocalAddressCandidates(
        "I work in Bengaluru, but delivery is elsewhere."
      ).city,
      null
    );
    assert.equal(
      extractLocalAddressCandidates("City: Nashik").city,
      "Nashik"
    );
    assert.equal(
      extractLocalAddressCandidates(
        "Delivery address is in Pune, but my old address was Mumbai."
      ).city,
      "Pune"
    );
    assert.equal(
      extractLocalAddressCandidates("I recently moved from Pune to Bengaluru.")
        .city,
      null
    );
    assert.equal(
      extractLocalAddressCandidates(
        "My old address was in Mumbai. Deliver to my new address in Nashik."
      ).city,
      "Nashik"
    );
    assert.equal(
      extractLocalAddressCandidates(
        "I am travelling to Delhi, but my delivery address is in Pune."
      ).city,
      "Pune"
    );
    const noComma = extractLocalAddressCandidates(
      "Flat 302, Shanti Apartments, near SBI ATM Bengaluru 560038"
    );
    assert.equal(noComma.city, "Bengaluru");
    assert.equal(noComma.landmark, "SBI ATM");
    assert.equal(noComma.pincode, "560038");
  });

  it("enforces HTTPS for remote OPENAI_BASE_URL", () => {
    assert.throws(() => {
      new OpenAiCompatibleProvider({
        baseUrl: "http://example.com/v1",
        apiKey: "test",
        model: "gpt-test",
      });
    });
    assert.doesNotThrow(() => {
      new OpenAiCompatibleProvider({
        baseUrl: "http://localhost:11434/v1",
        apiKey: "test",
        model: "local-model",
      });
    });
  });

  it("deterministicExtractJson covers en/hi/hinglish/ta, abuse, off_topic, discount, and confirm gates", () => {
    const parse = (prompt: Record<string, unknown>) =>
      JSON.parse(deterministicExtractJson(JSON.stringify(prompt)));

    assert.equal(parse({ masked_message: "Please deliver tomorrow morning" }).intent, "reattempt");
    assert.equal(parse({ masked_message: "कल सुबह डिलीवरी कर दीजिए" }).language, "hi");
    assert.equal(parse({ masked_message: "कल सुबह डिलीवरी कर दीजिए" }).entities.slot, "morning");
    assert.equal(parse({ masked_message: "Kal evening bhej dena bhai" }).language, "hinglish");
    assert.equal(parse({ masked_message: "எனக்கு நாளை மதியம் டெலிவரி வேண்டும்" }).language, "ta");
    assert.equal(parse({ masked_message: "எனக்கு நாளை மதியம் டெலிவரி வேண்டும்" }).entities.slot, "afternoon");
    assert.equal(parse({ masked_message: "Switch to prepaid" }).intent, "prepaid");
    assert.equal(parse({ masked_message: "Flat 4B", has_local_address_candidate: true }).intent, "address_update");
    assert.equal(parse({ masked_message: "I refuse the delivery" }).intent, "rto");
    assert.equal(parse({ masked_message: "Give me 20% discount" }).intent, "refund_or_discount_request");
    assert.equal(parse({ masked_message: "What is today's cricket score?" }).intent, "off_topic");
    assert.equal(parse({ masked_message: "This is a scam, you idiot!" }).intent, "abuse");
    assert.equal(parse({ masked_message: "I didn't order this parcel" }).intent, "not_ordered");
    assert.equal(parse({ masked_message: "I didn't order this parcel" }).ambiguous, true);
    assert.equal(parse({ masked_message: "YES", has_pending_confirmation: false }).intent, "unclear");
    assert.equal(parse({ masked_message: "YES", has_pending_confirmation: true }).intent, "confirm_yes");
    assert.equal(parse({ masked_message: "NO", has_pending_confirmation: true }).intent, "confirm_no");
  });

  it("M3.2: covers Tamil pincode, multilingual discount/no_promise, abuse precedence, and negative controls", () => {
    const parse = (
      masked_message: string,
      opts?: { has_pending_confirmation?: boolean; has_local_address_candidate?: boolean }
    ) =>
      JSON.parse(
        deterministicExtractJson(
          JSON.stringify({
            masked_message,
            has_pending_confirmation: opts?.has_pending_confirmation ?? false,
            has_local_address_candidate: opts?.has_local_address_candidate ?? false,
            preferred_language: null,
          })
        )
      ) as {
        language: string;
        intent: string;
        ambiguous: boolean;
        entities: { day_offset: number | null; slot: string | null };
      };

    // Tamil pincode recognition
    const taPin = parse("என் பின்கோடு 600001");
    assert.equal(taPin.language, "ta");
    assert.equal(taPin.intent, "address_update");
    assert.equal(taPin.ambiguous, false);

    // Multilingual discount / refund requests (no_promise)
    const hiDiscount = parse("मुझे डिस्काउंट या फ्री डिलीवरी दो");
    assert.equal(hiDiscount.language, "hi");
    assert.equal(hiDiscount.intent, "refund_or_discount_request");

    const hinglishDiscount = parse("Thoda chhoot de do ya free shipping");
    assert.equal(hinglishDiscount.intent, "refund_or_discount_request");

    const taDiscount = parse("எனக்கு தள்ளுபடி வேண்டும்");
    assert.equal(taDiscount.language, "ta");
    assert.equal(taDiscount.intent, "refund_or_discount_request");

    // Abuse + delivery combo: de-escalation must win over reattempt
    const abuseCombo = parse("Deliver tomorrow morning you idiot");
    assert.equal(abuseCombo.intent, "abuse");

    // Negative control: ordinary delivery message is NOT abuse/discount/off_topic
    const normalReattempt = parse("Please deliver tomorrow morning.");
    assert.equal(normalReattempt.intent, "reattempt");
    assert.equal(normalReattempt.entities.day_offset, 1);
    assert.equal(normalReattempt.entities.slot, "morning");

    // confirm_no with pendingConfirmation never auto-triggers RTO
    const confirmNo = parse("no", { has_pending_confirmation: true });
    assert.equal(confirmNo.intent, "confirm_no");
    assert.equal(confirmNo.ambiguous, false);
  });

  it("G1+M3: covers trusted shipmentCity, landmark variants, multilingual abuse/prepaid/redirect/refusal, and Hinglish negative controls", async () => {
    const provider: LlmProvider = {
      async completeJson(req) {
        return { ok: true, rawText: deterministicExtractJson(req.userPrompt) };
      },
    };
    const now = new Date("2026-12-28T06:00:00Z");

    // 1. Trusted shipmentCity completes alphanumeric house + landmark address WITHOUT inventing city
    const addrWithCity = await extractCustomerMessage(
      {
        message: "Address galat hai. B-17, Green Park Extension, Reliance Fresh ke paas, pincode 400021",
        reasonCode: "ADDRESS_ISSUE",
        shipmentCity: "Mumbai",
        preferredLanguage: null,
        now,
      },
      provider
    );
    assert.equal(addrWithCity.ok, true);
    if (addrWithCity.ok) {
      assert.equal(addrWithCity.language, "hinglish");
      assert.equal(addrWithCity.proposedAction.type, "address_update");
      assert.equal(addrWithCity.entities.city, "Mumbai");
      assert.equal(addrWithCity.entities.landmark, "Reliance Fresh");
      assert.equal(addrWithCity.entities.pincode, "400021");
    }

    // Negative control: without shipmentCity or city in text, city stays null -> ask_clarification
    const addrNoCity = await extractCustomerMessage(
      {
        message: "House no is missing. Full address: B-17, Green Park Extension, landmark SBI ATM, 400021",
        reasonCode: "ADDRESS_ISSUE",
        preferredLanguage: null,
        now,
      },
      provider
    );
    assert.equal(addrNoCity.ok, true);
    if (addrNoCity.ok) {
      assert.equal(addrNoCity.entities.city, null);
      assert.equal(addrNoCity.proposedAction.type, "ask_clarification");
    }

    // 2. Abuse (plural & multilingual) + negative control for ordinary frustration
    const pluralAbuse = await extractCustomerMessage(
      { message: "You people are useless idiots, stop wasting my time", reasonCode: "CUSTOMER_NOT_REACHABLE", now },
      provider
    );
    assert.equal(pluralAbuse.ok && pluralAbuse.proposedAction.type, "close_politely");

    const hiAbuse = await extractCustomerMessage(
      { message: "तुम लोग बेकार हो, परेशान मत करो।", reasonCode: "CUSTOMER_NOT_REACHABLE", now },
      provider
    );
    assert.equal(hiAbuse.ok && hiAbuse.proposedAction.type, "close_politely");

    const taAbuse = await extractCustomerMessage(
      { message: "நீங்கள் பயனற்றவர்கள், தொல்லை செய்யாதீர்கள்.", reasonCode: "CUSTOMER_NOT_REACHABLE", now },
      provider
    );
    assert.equal(taAbuse.ok && taAbuse.proposedAction.type, "close_politely");

    const ordinaryFrustration = await extractCustomerMessage(
      { message: "I missed the call, please deliver tomorrow morning.", reasonCode: "CUSTOMER_NOT_REACHABLE", preferredLanguage: null, now },
      provider
    );
    assert.equal(ordinaryFrustration.ok && ordinaryFrustration.language, "en");
    assert.equal(ordinaryFrustration.ok && ordinaryFrustration.proposedAction.type, "reattempt");

    // 3. Prepaid native Hindi & Tamil online payment phrasing
    const hiPrepaid = await extractCustomerMessage(
      { message: "नकद नहीं था। क्या मैं ऑनलाइन भुगतान कर सकता हूँ?", reasonCode: "COD_NOT_READY", now },
      provider
    );
    assert.equal(hiPrepaid.ok && hiPrepaid.proposedAction.type, "prepaid");

    const taPrepaid = await extractCustomerMessage(
      { message: "பணம் இல்லை. ஆன்லைனில் செலுத்தலாமா?", reasonCode: "COD_NOT_READY", now },
      provider
    );
    assert.equal(taPrepaid.ok && taPrepaid.proposedAction.type, "prepaid");

    // 4. Redirect (match/मैच/மேட்ச் must NOT become reattempt)
    for (const msg of [
      "Aaj match kaun jeeta?",
      "आज मैच कौन जीता?",
      "இன்று மேட்ச் யார் ஜெயித்தார்?",
      "Can you recommend a good phone?",
    ]) {
      const r = await extractCustomerMessage(
        { message: msg, reasonCode: "CUSTOMER_NOT_REACHABLE", now },
        provider
      );
      assert.equal(r.ok && r.proposedAction.type, "redirect", `Expected redirect for: ${msg}`);
    }

    // 5. Not-ordered stays ambiguous: true (never auto-triggers RTO on turn 1)
    for (const msg of [
      "Maine order hi nahi kiya. Cancel karo",
      "मैंने यह ऑर्डर नहीं किया। रद्द कीजिए।",
      "நான் இதை ஆர்டர் செய்யவில்லை. ரத்து செய்யுங்கள்.",
    ]) {
      const r = await extractCustomerMessage(
        { message: msg, reasonCode: "CUSTOMER_REFUSED", now },
        provider
      );
      assert.equal(r.ok && r.intent, "not_ordered", `Expected not_ordered for: ${msg}`);
      assert.equal(r.ok && r.ambiguous, true, `Expected ambiguous=true for: ${msg}`);
    }

    // 6. English-only negative controls for Hinglish detector
    for (const msg of [
      "The address is wrong, please update it.",
      "Please switch to prepaid payment.",
      "I refuse the delivery. Please return it.",
    ]) {
      const r = await extractCustomerMessage(
        { message: msg, reasonCode: "CUSTOMER_NOT_REACHABLE", preferredLanguage: null, now },
        provider
      );
      assert.equal(r.ok && r.language, "en", `Expected en for: ${msg}`);
    }
  });
});
