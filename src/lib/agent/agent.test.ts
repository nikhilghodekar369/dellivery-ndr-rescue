import assert from "node:assert/strict";
import { describe, it } from "node:test";

const piiPath = "./pii.ts";
const rulesPath = "./rules.ts";
const schemasPath = "./schemas.ts";
const smPath = "./state-machine.ts";

const {
  maskCustomerSummary,
  maskForLlmPrompt,
  maskKnownNames,
  maskName,
  maskPhoneNumbers,
} = (await import(piiPath)) as typeof import("./pii");
const {
  canBypassValidationWithConfidence,
  canTriggerRto,
  classifyStopIntent,
  containsProhibitedPromise,
  isPaymentCompleted,
  isStopMessage,
  shouldAskLanguageChoice,
  validateAddressUpdateEligibility,
  validatePincodeFormat,
  validateReattemptDate,
  validateSlot,
  verifyPaymentFromTrustedProvider,
} = (await import(rulesPath)) as typeof import("./rules");
const {
  safeParseConversationRecord,
  safeParseExtractionResult,
  safeParsePincode,
  safeParseVerifiedOutcome,
  PaymentStatusRecordSchema,
} = (await import(schemasPath)) as typeof import("./schemas");
const {
  canAiRespond,
  isTerminalState,
  transitionConversation,
  validateConversationRecordConsistency,
} = (await import(smPath)) as typeof import("./state-machine");

describe("agent schemas", () => {
  it("accepts valid ExtractionResult and rejects invalid inputs", () => {
    const ok = safeParseExtractionResult({
      language: "hinglish",
      intent: "reattempt",
      confidence: 0.85,
      entities: { day_offset: 1, slot: "evening", pincode: "560038" },
    });
    assert.equal(ok.success, true);

    assert.equal(
      safeParseExtractionResult({
        language: "fr",
        intent: "reattempt",
        confidence: 0.5,
        entities: {},
      }).success,
      false
    );
    assert.equal(
      safeParseExtractionResult({
        language: "en",
        intent: "reattempt",
        confidence: 1.5,
        entities: {},
      }).success,
      false
    );
  });

  it("requires pincode to be a 6-digit string", () => {
    assert.equal(safeParsePincode("560038").success, true);
    assert.equal(safeParsePincode("001234").success, true);
    assert.equal(safeParsePincode(560038).success, false);
    assert.equal(safeParsePincode("56003").success, false);
  });

  it("enforces VerifiedOutcome consistency rules", () => {
    assert.equal(
      safeParseVerifiedOutcome({
        status: "succeeded",
        action: "reattempt",
        idempotency_key: "idem-1",
        tms_verified: true,
      }).success,
      true
    );
    assert.equal(
      safeParseVerifiedOutcome({
        status: "succeeded",
        action: "reattempt",
        tms_verified: false,
      }).success,
      false
    );
    assert.equal(
      safeParseVerifiedOutcome({
        status: "succeeded",
        action: "reattempt",
        tms_verified: true,
      }).success,
      false
    );
    assert.equal(
      safeParseVerifiedOutcome({
        status: "pending",
        action: "reattempt",
        tms_verified: true,
      }).success,
      false
    );
    assert.equal(
      safeParseVerifiedOutcome({
        status: "failed",
        action: "reattempt",
        tms_verified: true,
      }).success,
      false
    );
    assert.equal(
      safeParseVerifiedOutcome({
        status: "succeeded",
        action: "reattempt",
        idempotency_key: "idem-2",
        tms_verified: true,
        payment_status: "completed_verified",
      }).success,
      false
    );
    // TMS outcome is strictly separate from payment verification
    assert.equal(
      safeParseVerifiedOutcome({
        status: "succeeded",
        action: "prepaid",
        idempotency_key: "idem-pay-1",
        tms_verified: true,
      }).success,
      true
    );
    // Skipped outcome cannot claim tms_verified=true
    assert.equal(
      safeParseVerifiedOutcome({
        status: "skipped",
        action: "reattempt",
        idempotency_key: "idem-skip-1",
        tms_verified: true,
      }).success,
      false
    );
    // Rejects unknown/injected payment_status or payment_verification fields on VerifiedOutcome
    assert.equal(
      safeParseVerifiedOutcome({
        status: "succeeded",
        action: "prepaid",
        idempotency_key: "idem-pay-2",
        tms_verified: true,
        payment_status: "completed_verified",
      }).success,
      false
    );
  });
});

describe("agent pii masking", () => {
  it("masks Indian phone formats, known names, addresses, and preserves originals", () => {
    const phones = [
      "+91 9876543210",
      "91-9876543210",
      "09876543210",
      "98765 43210",
      "9876543210",
    ];
    for (const p of phones) {
      assert.equal(maskPhoneNumbers(`Call ${p}`), "Call [PHONE_MASKED]");
    }
    assert.equal(
      maskKnownNames("Hi Kavya Sharma, order ready", ["Kavya Sharma"]),
      "Hi [NAME_MASKED], order ready"
    );
    const maskedPrompt = maskForLlmPrompt(
      "Kavya Sharma lives at Flat 302, Shanti Apartments, 560038, +91 9876543210",
      ["Kavya Sharma"]
    );
    assert.equal(maskedPrompt.includes("Kavya"), false);
    assert.equal(maskedPrompt.includes("Shanti"), false);
    assert.equal(maskedPrompt.includes("560038"), false);
    assert.equal(maskedPrompt.includes("9876543210"), false);

    const original = {
      name: "Kavya Sharma",
      phone: "9167021521",
      line1: "Flat 302, Shanti Apartments",
      city: "Bengaluru",
      pincode: "560038",
    };
    const summaryDefault = maskCustomerSummary(original);
    assert.equal(summaryDefault.city, "Bengaluru");
    const summaryMaskedCity = maskCustomerSummary(original, { maskCity: true });
    assert.equal(summaryMaskedCity.city, "[CITY_MASKED]");
    assert.equal(original.phone, "9167021521");
    assert.equal(maskName("Kavya Sharma"), "K**** S****");
  });
});

describe("agent deterministic rules", () => {
  it("handles IST date window, Sundays, and year rollover", () => {
    const satIst = new Date("2026-12-26T06:00:00Z");
    assert.equal(validateReattemptDate(0, satIst).valid, true);
    assert.deepEqual(validateReattemptDate(1, satIst).errors, ["SUNDAY_NOT_ALLOWED"]);
    assert.deepEqual(validateReattemptDate(4, satIst).errors, ["OUT_OF_WINDOW"]);

    // 2026-12-30T19:00:00Z is 2026-12-31 00:30 IST; +1 day is 2027-01-01 (Friday)
    const nyeIst = new Date("2026-12-30T19:00:00Z");
    assert.equal(validateReattemptDate(1, nyeIst).valid, true);
  });

  it("validates address eligibility including required line1, landmark, and city", () => {
    assert.equal(
      validateAddressUpdateEligibility({
        line1: "",
        landmark: "SBI ATM",
        city: "Bengaluru",
        pincode: "560038",
        serviceable: true,
        confirmation: { required: true, confirmed: true },
      }).errors.includes("MISSING_ADDRESS_LINE"),
      true
    );
    assert.equal(
      validateAddressUpdateEligibility({
        line1: "Flat 302",
        landmark: "",
        city: "Bengaluru",
        pincode: "560038",
        serviceable: true,
        confirmation: { required: true, confirmed: true },
      }).errors.includes("MISSING_LANDMARK"),
      true
    );
    assert.equal(
      validateAddressUpdateEligibility({
        line1: "Flat 302",
        landmark: "SBI ATM",
        city: undefined as unknown as string,
        pincode: "560038",
        serviceable: true,
        confirmation: { required: true, confirmed: true },
      }).errors.includes("MISSING_CITY"),
      true
    );
    assert.equal(
      validateAddressUpdateEligibility({
        line1: "Flat 302",
        landmark: "SBI ATM",
        city: "   ",
        pincode: "560038",
        serviceable: true,
        confirmation: { required: true, confirmed: true },
      }).errors.includes("MISSING_CITY"),
      true
    );
    assert.equal(
      validateAddressUpdateEligibility({
        line1: "Flat 302",
        landmark: "SBI ATM",
        city: "Bengaluru",
        pincode: "560038",
        serviceable: false,
        confirmation: { required: true, confirmed: true },
      }).errors.includes("PINCODE_UNSERVICEABLE"),
      true
    );
    assert.equal(
      validateAddressUpdateEligibility({
        line1: "Flat 302",
        landmark: "SBI ATM",
        city: "Bengaluru",
        pincode: "560038",
        serviceable: true,
        confirmation: { required: true, confirmed: true },
      }).valid,
      true
    );
  });

  it("distinguishes safe refusals from prohibited promises and checks core rules", () => {
    assert.equal(
      containsProhibitedPromise("We cannot offer a refund, but we can arrange cashback."),
      true
    );
    assert.equal(
      containsProhibitedPromise("No refund has been issued yet, but we can process it tomorrow."),
      true
    );
    assert.equal(
      containsProhibitedPromise("We cannot give a discount, but you'll receive 10% off."),
      true
    );
    assert.equal(
      containsProhibitedPromise("Refunds are not normally available, but I guarantee yours."),
      true
    );
    assert.equal(
      containsProhibitedPromise("We cannot offer free delivery, but we will waive shipping charges."),
      true
    );
    assert.equal(
      containsProhibitedPromise("We cannot offer a refund or discount on this order."),
      false
    );
    assert.equal(
      containsProhibitedPromise("We are not authorised to promise cashback."),
      false
    );
    assert.equal(containsProhibitedPromise("Discount nahi de sakte."), false);
    // Same-clause conjunctions and punctuation must not let a refusal mask a promise.
    assert.equal(
      containsProhibitedPromise("We cannot offer a refund and we can arrange cashback."),
      true
    );
    assert.equal(
      containsProhibitedPromise("We cannot offer a discount and we can give you 10% off."),
      true
    );
    assert.equal(
      containsProhibitedPromise("We cannot offer a refund; actually, we can process it tomorrow."),
      true
    );
    assert.equal(
      containsProhibitedPromise("Discount nahi de sakte, lekin 10% off de denge."),
      true
    );
    assert.equal(
      containsProhibitedPromise("We cannot offer a refund or discount on this order."),
      false
    );
    assert.equal(
      PaymentStatusRecordSchema.safeParse({ status: "agreed" }).success,
      true
    );
    assert.equal(
      PaymentStatusRecordSchema.safeParse({ status: "completed_verified" }).success,
      false
    );
    assert.equal(
      PaymentStatusRecordSchema.safeParse({ status: "agreed", verification_ref: "fake" }).success,
      false
    );
    assert.equal(
      containsProhibitedPromise("We will give you a 10% discount."),
      true
    );
    assert.equal(
      containsProhibitedPromise("Your refund will be processed."),
      true
    );
    assert.equal(
      containsProhibitedPromise("You'll receive 10% off."),
      true
    );
    assert.equal(
      containsProhibitedPromise("We have applied a discount."),
      true
    );
    assert.equal(
      containsProhibitedPromise("I guarantee your refund."),
      true
    );
    assert.equal(
      containsProhibitedPromise("We can arrange cashback."),
      true
    );
    assert.equal(containsProhibitedPromise("Get 10% off now"), true);

    assert.equal(validateSlot("morning").valid, true);
    assert.equal(validateSlot("midnight").valid, false);
    assert.equal(validatePincodeFormat("400013").valid, true);
    assert.equal(validatePincodeFormat(400013).valid, false);
    // Forged plain objects can never pass the sealed payment verification boundary
    assert.equal(
      isPaymentCompleted({
        source: "trusted_payment_provider",
        ref: "fake-reference",
        verified_at: "not-even-a-date",
      }),
      false
    );
    assert.equal(verifyPaymentFromTrustedProvider({ ref: "fake" }), null);
    assert.equal(isPaymentCompleted("completed_verified"), false);
    assert.equal(
      canTriggerRto({
        explicitRefusal: false,
        confirmation: { required: true, confirmed: true },
      }).valid,
      false
    );
    assert.equal(isStopMessage("STOP"), true);
    assert.equal(isStopMessage("STOP please"), true);
    assert.equal(isStopMessage("Please stop sending messages."), true);
    assert.equal(isStopMessage("Don't send me any more messages."), true);
    assert.equal(isStopMessage("Do not WhatsApp me again."), true);
    assert.equal(isStopMessage("Stop contacting me."), true);
    assert.equal(isStopMessage("Stop messaging me"), true);
    assert.equal(isStopMessage("Don't contact me again"), true);
    assert.equal(isStopMessage("Do not send WhatsApp messages"), true);
    assert.equal(isStopMessage("Please unsubscribe me"), true);
    assert.equal(isStopMessage("मुझे अब मैसेज मत भेजो"), true);
    assert.equal(isStopMessage("मुझे दोबारा संपर्क मत करना"), true);
    assert.equal(isStopMessage("ab message mat bhejna"), true);
    assert.equal(isStopMessage("मुझे मैसेज मत करो"), true);
    assert.equal(isStopMessage("message mat karo"), true);
    // Delivery pause wording must NOT trigger opt-out
    assert.equal(isStopMessage("Stop the delivery until tomorrow."), false);
    assert.equal(isStopMessage("Stop the driver from coming today."), false);
    assert.equal(classifyStopIntent("Stop, I need to check with my family."), "ambiguous");
    assert.equal(isStopMessage("hello"), false);
    assert.equal(
      shouldAskLanguageChoice({ detectedLanguage: "ta", confidence: 0.3 }),
      true
    );
    assert.equal(canBypassValidationWithConfidence(1.0), false);
  });
});

describe("agent state machine", () => {
  const nonTerminal = [
    "NEW",
    "CONTACT_PENDING",
    "AWAITING_CUSTOMER",
    "COLLECTING_INFORMATION",
    "AWAITING_CONFIRMATION",
    "ACTION_PENDING",
    "ACTION_SUCCEEDED",
    "REMINDER_SCHEDULED",
    "HUMAN_TAKEOVER",
  ] as const;

  const terminal = ["RESOLVED", "OPTED_OUT", "CLOSED", "FAILED"] as const;

  it("allows STOP and HUMAN_TAKEOVER from every non-terminal state", () => {
    for (const s of nonTerminal) {
      const stopRes = transitionConversation(
        { state: s, reminder_count: 0, reminder_status: "none", ai_paused: false },
        { type: "STOP" }
      );
      assert.equal(stopRes.allowed, true);
      assert.equal(stopRes.record.state, "OPTED_OUT");

      const takeRes = transitionConversation(
        { state: s, reminder_count: 0, reminder_status: "none", ai_paused: false },
        { type: "HUMAN_TAKEOVER" }
      );
      assert.equal(takeRes.allowed, true);
      assert.equal(takeRes.record.state, "HUMAN_TAKEOVER");
      assert.equal(canAiRespond(takeRes.record), false);
    }
  });

  it("blocks all transitions out of terminal states", () => {
    for (const s of terminal) {
      assert.equal(isTerminalState(s), true);
      assert.equal(
        transitionConversation(
          { state: s, reminder_count: 0, reminder_status: "none", ai_paused: false },
          { type: "HUMAN_RELEASE" }
        ).allowed,
        false
      );
      assert.equal(
        transitionConversation(
          { state: s, reminder_count: 0, reminder_status: "none", ai_paused: false },
          { type: "STOP" }
        ).allowed,
        false
      );
    }
  });

  it("reserves reminder on schedule, cancels on reply, and blocks duplicates", () => {
    let rec = {
      state: "AWAITING_CUSTOMER" as const,
      reminder_count: 0 as const,
      reminder_status: "none" as const,
      ai_paused: false,
    };
    const scheduled = transitionConversation(rec, { type: "SCHEDULE_REMINDER" });
    assert.equal(scheduled.allowed, true);
    assert.equal(scheduled.record.reminder_count, 1);
    assert.equal(scheduled.record.reminder_status, "reserved");

    // Customer replies before reminder sends -> cancelled
    const replied = transitionConversation(scheduled.record, {
      type: "CUSTOMER_REPLIED",
    });
    assert.equal(replied.allowed, true);
    assert.equal(replied.record.reminder_status, "cancelled");

    // Cannot schedule a second reminder
    const second = transitionConversation(replied.record, {
      type: "SCHEDULE_REMINDER",
    });
    assert.equal(second.allowed, false);
  });

  it("supports full reminder lifecycle: schedule -> send -> no reply -> ops escalation", () => {
    const start = {
      state: "AWAITING_CUSTOMER" as const,
      reminder_count: 0 as const,
      reminder_status: "none" as const,
      ai_paused: false,
    };
    // Cannot exhaust before reminder is sent
    assert.equal(
      transitionConversation(start, { type: "REMINDER_EXHAUSTED" }).allowed,
      false
    );
    const sched = transitionConversation(start, { type: "SCHEDULE_REMINDER" });
    // Cannot exhaust while still reserved (not sent yet)
    assert.equal(
      transitionConversation(sched.record, { type: "REMINDER_EXHAUSTED" }).allowed,
      false
    );
    const sent = transitionConversation(sched.record, { type: "SEND_REMINDER" });
    assert.equal(sent.record.state, "AWAITING_CUSTOMER");
    assert.equal(sent.record.reminder_status, "sent");

    // Exhaustion is never valid after the conversation has moved beyond
    // AWAITING_CUSTOMER, even if a stale record still says the reminder was sent.
    const collecting = {
      ...sent.record,
      state: "COLLECTING_INFORMATION" as const,
      replied_after_reminder: false,
    };
    const awaitingConfirmation = {
      ...sent.record,
      state: "AWAITING_CONFIRMATION" as const,
      replied_after_reminder: false,
    };
    assert.equal(
      transitionConversation(collecting, { type: "REMINDER_EXHAUSTED" }).allowed,
      false
    );
    assert.equal(
      transitionConversation(awaitingConfirmation, { type: "REMINDER_EXHAUSTED" }).allowed,
      false
    );
    assert.equal(
      transitionConversation(
        { ...sent.record, state: "REMINDER_SCHEDULED" as const },
        { type: "REMINDER_EXHAUSTED" }
      ).allowed,
      false
    );

    // Reply after sent reminder invalidates timeout
    const replied = transitionConversation(sent.record, { type: "CUSTOMER_REPLIED" });
    assert.equal(replied.allowed, true);
    assert.equal(replied.record.replied_after_reminder, true);
    assert.equal(
      transitionConversation(replied.record, { type: "REMINDER_EXHAUSTED" }).allowed,
      false
    );

    const partialReply = transitionConversation(sent.record, {
      type: "CUSTOMER_PARTIAL_INFO",
    });
    assert.equal(partialReply.record.state, "COLLECTING_INFORMATION");
    assert.equal(partialReply.record.replied_after_reminder, true);
    assert.equal(
      transitionConversation(partialReply.record, { type: "REMINDER_EXHAUSTED" }).allowed,
      false
    );

    const confirmationReply = transitionConversation(sent.record, {
      type: "READY_FOR_CONFIRMATION",
    });
    assert.equal(confirmationReply.record.state, "AWAITING_CONFIRMATION");
    assert.equal(confirmationReply.record.replied_after_reminder, true);
    assert.equal(
      transitionConversation(confirmationReply.record, { type: "REMINDER_EXHAUSTED" }).allowed,
      false
    );

    const exhausted = transitionConversation(sent.record, {
      type: "REMINDER_EXHAUSTED",
    });
    assert.equal(exhausted.allowed, true);
    assert.equal(exhausted.record.state, "CLOSED");
    assert.equal(exhausted.escalate_ops, true);
  });

  it("validates conversation record consistency", () => {
    assert.equal(
      validateConversationRecordConsistency({
        state: "REMINDER_SCHEDULED",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: true,
      }).valid,
      false
    );
    assert.equal(
      validateConversationRecordConsistency({
        state: "HUMAN_TAKEOVER",
        reminder_count: 1,
        reminder_status: "reserved",
        ai_paused: false,
      }).valid,
      false
    );
    assert.equal(
      validateConversationRecordConsistency({
        state: "OPTED_OUT",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      }).valid,
      false
    );
    assert.equal(
      validateConversationRecordConsistency({
        state: "AWAITING_CUSTOMER",
        reminder_count: 1,
        reminder_status: "sent",
        replied_after_reminder: true,
        ai_paused: false,
      }).valid,
      true
    );
    assert.equal(
      validateConversationRecordConsistency({
        state: "AWAITING_CUSTOMER",
        reminder_count: 1,
        reminder_status: "none",
        ai_paused: false,
      }).valid,
      false
    );
    assert.equal(
      validateConversationRecordConsistency({
        state: "HUMAN_TAKEOVER",
        reminder_count: 1,
        reminder_status: "cancelled",
        ai_paused: true,
        previous_state: "HUMAN_TAKEOVER",
      }).valid,
      false
    );
  });

  it("cancels reserved reminder on HUMAN_TAKEOVER and STOP without resurrecting it", () => {
    const reserved = transitionConversation(
      {
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      },
      { type: "SCHEDULE_REMINDER" }
    ).record;

    const taken = transitionConversation(reserved, { type: "HUMAN_TAKEOVER" });
    assert.equal(taken.record.reminder_status, "cancelled");
    assert.equal(taken.record.reminder_count, 1);
    assert.equal(taken.record.previous_state, "AWAITING_CUSTOMER");

    const released = transitionConversation(taken.record, {
      type: "HUMAN_RELEASE",
    });
    assert.equal(released.record.state, "AWAITING_CUSTOMER");
    assert.equal(
      transitionConversation(released.record, { type: "SCHEDULE_REMINDER" })
        .allowed,
      false
    );

    const stopped = transitionConversation(reserved, { type: "STOP" });
    assert.equal(stopped.record.state, "OPTED_OUT");
    assert.equal(stopped.record.reminder_status, "cancelled");
  });

  it("clears previous_state on HUMAN_TAKEOVER -> STOP -> OPTED_OUT and blocks HUMAN_RELEASE", () => {
    const start = {
      state: "AWAITING_CUSTOMER" as const,
      reminder_count: 0 as const,
      reminder_status: "none" as const,
      ai_paused: false,
    };
    const taken = transitionConversation(start, { type: "HUMAN_TAKEOVER" });
    assert.equal(taken.allowed, true);
    assert.equal(taken.record.state, "HUMAN_TAKEOVER");
    assert.equal(taken.record.previous_state, "AWAITING_CUSTOMER");

    const stopped = transitionConversation(taken.record, { type: "STOP" });
    assert.equal(stopped.allowed, true);
    assert.equal(stopped.record.state, "OPTED_OUT");
    assert.equal(stopped.record.ai_paused, true);
    assert.equal(stopped.record.previous_state, undefined);
    assert.equal(validateConversationRecordConsistency(stopped.record).valid, true);
    assert.equal(safeParseConversationRecord(stopped.record).success, true);

    assert.equal(
      transitionConversation(stopped.record, { type: "HUMAN_RELEASE" }).allowed,
      false
    );
  });

  it("validates ConversationRecordSchema strictly at runtime", () => {
    assert.equal(
      safeParseConversationRecord({
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      }).success,
      true
    );
    // Reserved reminder outside REMINDER_SCHEDULED rejected
    assert.equal(
      safeParseConversationRecord({
        state: "AWAITING_CUSTOMER",
        reminder_count: 1,
        reminder_status: "reserved",
        ai_paused: false,
      }).success,
      false
    );
    assert.equal(
      validateConversationRecordConsistency({
        state: "AWAITING_CUSTOMER",
        reminder_count: 1,
        reminder_status: "reserved",
        ai_paused: false,
      }).valid,
      false
    );
    // previous_state outside HUMAN_TAKEOVER rejected
    assert.equal(
      safeParseConversationRecord({
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        previous_state: "CONTACT_PENDING",
        ai_paused: false,
      }).success,
      false
    );
    assert.equal(
      validateConversationRecordConsistency({
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        previous_state: "CONTACT_PENDING",
        ai_paused: false,
      }).valid,
      false
    );
    assert.equal(safeParseConversationRecord({ state: "AWAITING_CUSTOMER" }).success, false);
    assert.equal(
      safeParseConversationRecord({
        state: "UNKNOWN_STATE",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      }).success,
      false
    );
    assert.equal(
      safeParseConversationRecord({
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "pending",
        ai_paused: false,
      }).success,
      false
    );
    assert.equal(
      safeParseConversationRecord({
        state: "REMINDER_SCHEDULED",
        reminder_count: 2,
        reminder_status: "reserved",
        ai_paused: false,
      }).success,
      false
    );
    assert.equal(
      safeParseConversationRecord({
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: "false",
      }).success,
      false
    );
    assert.equal(
      safeParseConversationRecord({
        state: "AWAITING_CUSTOMER",
        reminder_count: 1,
        reminder_status: "none",
        ai_paused: false,
      }).success,
      false
    );
    assert.equal(
      safeParseConversationRecord({
        state: "HUMAN_TAKEOVER",
        reminder_count: 1,
        reminder_status: "cancelled",
        ai_paused: true,
        previous_state: "HUMAN_TAKEOVER",
      }).success,
      false
    );
  });

  it("supports HUMAN_RELEASE restoring prior state without overriding STOP", () => {
    const taken = transitionConversation(
      {
        state: "ACTION_PENDING",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      },
      { type: "HUMAN_TAKEOVER" }
    );
    assert.equal(taken.record.previous_state, "ACTION_PENDING");

    const released = transitionConversation(taken.record, {
      type: "HUMAN_RELEASE",
    });
    assert.equal(released.allowed, true);
    assert.equal(released.record.state, "ACTION_PENDING");
    assert.equal(released.record.ai_paused, false);
  });
});
