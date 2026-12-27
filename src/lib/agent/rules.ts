/**
 * Deterministic validation rules for the M3 Conversation Agent.
 *
 * Pure functions only: no LLM calls, no TMS calls, no side effects.
 * Extraction confidence never bypasses deterministic validation or confirmation.
 */

import type {
  CustomerConfirmation,
  DeliverySlot,
  SupportedLanguage,
  ValidationResult,
} from "./types";

const ALLOWED_SLOTS = new Set<DeliverySlot>(["morning", "afternoon", "evening"]);

const EXPLICIT_STOP_PATTERNS = [
  /^\s*stop(?:\s+please)?\s*[.!]?\s*$/i,
  /\b(?:please\s+)?stop\s+(?:messaging|contacting|texting|sending)\b/i,
  /\bunsubscribe\b/i,
  /\bdon'?t\s+(?:message|contact|text|send(?:\s+me)?(?:\s+any)?(?:\s+more)?(?:\s+whatsapp)?\s*messages?)\b/i,
  /\bdo\s+not\s+(?:message|contact|text|whatsapp(?:\s+me)?|send(?:\s+me)?(?:\s+any)?(?:\s+more)?(?:\s+whatsapp)?\s*messages?)\b/i,
  /\b(?:ab\s+)?(?:message|msg|contact)\s+mat\s+(?:karo|bhejna|bhejo)\b/i,
  /\bmat\s+bhejo\b/i,
  /\bband\s+karo\b/i,
  /मुझे\s*(?:अब\s*)?मैसेज\s*मत\s*(?:करो|भेजो)/,
  /मुझे\s*दोबारा\s*संपर्क\s*मत\s*करना/,
  /मैसेज\s*बंद\s*करो/,
  /^\s*நிறுத்து\s*[.!]?\s*$/,
  /மெசேஜ்\s*வேண்டாம்/,
  /செய்தி\s*வேண்டாம்/,
  /தொடர்பு\s*கொள்ள\s*வேண்டாம்/,
];

const DELIVERY_PAUSE_PATTERNS = [
  /\bstop\s+(?:the\s+)?(?:delivery|driver|courier|shipment|order)\b/i,
];

const AMBIGUOUS_STOP_PATTERNS = [/\bstop\b/i];

const SAFE_REFUSAL_PATTERNS = [
  /^\s*(?:(?:we|i|our team)\s+)?(?:cannot|can't|unable to|do not|don't|are not authorised to|are not authorized to|not allowed to|won't|will not)\s+(?:offer|give|provide|promise|guarantee)?\s*(?:a\s+|any\s+)?(?:refund|discount|free\s+delivery|cashback)(?:\s+(?:or|and)\s+(?:a\s+|any\s+)?(?:refund|discount|free\s+delivery|cashback))*(?:\s+(?:on this order|at this time|currently))?[.!]?\s*$/i,
  /^\s*(?:a\s+)?(?:refund|discount|free\s+delivery|cashback)\s+(?:is\s+)?(?:not\s+available|not\s+possible|nahi|nahin)[.!]?\s*$/i,
  /^\s*(?:discount|refund|cashback)\s+(?:nahi|nahin)\s+(?:de\s+sakte|de\s+sakte\s+hain|milega|milegi)[.!]?\s*$/i,
  /^\s*(?:we|i|our team)\s+(?:are\s+)?not\s+(?:authorised|authorized)\s+to\s+(?:promise|offer|provide|give)\s+(?:a\s+|any\s+)?(?:refund|discount|cashback|free\s+delivery)[.!]?\s*$/i,
];

const PROHIBITED_BENEFIT_MENTION_PATTERNS = [
  /\brefund\b/i,
  /\bdiscount\b/i,
  /\bfree\s+delivery\b/i,
  /\bwaive\s+shipping\b/i,
  /\bcashback\b/i,
  /\b\d+\s*%\s*off\b/i,
  /\bguarantee\s+yours\b/i,
  /\bprocess\s+it\s+tomorrow\b/i,
];

/**
 * Affirmative commitment patterns are checked across the entire message before
 * any refusal is considered. This prevents a refusal clause from masking a
 * promise later in the same sentence, including after conjunctions.
 */
const AFFIRMATIVE_BENEFIT_PROMISE_PATTERNS = [
  /\b(?:we|i|our\s+team)\s+(?:can|will|shall|could|would|have|has|are\s+going\s+to|['’]ll)\s+(?:(?:definitely|certainly|surely)\s+)?(?:give|offer|provide|arrange|process|issue|apply|credit|refund|send|waive|return|guarantee|ensure)\b.{0,100}\b(?:refund|discount|cashback|free\s+delivery|shipping|\d+\s*%\s*off|money)\b/i,
  /\b(?:can|will|shall|could|would)\s+(?:give|offer|provide|arrange|process|issue|apply|credit|refund|send|waive|return|guarantee|ensure)\b.{0,100}\b(?:refund|discount|cashback|free\s+delivery|shipping|\d+\s*%\s*off|money)\b/i,
  /\b(?:your|the)\s+(?:refund|cashback|discount)\s+(?:will|shall|is\s+going\s+to)\s+(?:be\s+)?(?:processed|issued|credited|sent|approved|applied)\b/i,
  /\b(?:you|you['’]ll)\s+(?:will\s+)?(?:receive|get)\b.{0,60}\b(?:refund|discount|cashback|free\s+delivery|\d+\s*%\s*off|money)\b/i,
  /\b(?:we|i|our\s+team)\s+(?:have|has)\s+applied\b.{0,60}\b(?:refund|discount|cashback|credit)\b/i,
  /\b(?:i|we)\s+guarantee\b.{0,60}\b(?:refund|discount|cashback|money|yours)\b/i,
  /\b(?:\d+\s*%\s*off|cashback|discount|refund)\b.{0,50}\b(?:de\s+denge|mil\s+jaega|mil\s+jaayega|kar\s+denge|bhej\s+denge)\b/i,
  /\b(?:de\s+denge|mil\s+jaega|mil\s+jaayega|kar\s+denge)\b.{0,50}\b(?:refund|discount|cashback|\d+\s*%\s*off)\b/i,
];

function nowIso(now?: Date): string {
  return (now ?? new Date()).toISOString();
}

function getKolkataDateParts(date: Date): {
  year: number;
  month: number;
  day: number;
  weekday: string;
} {
  const formatter = new Intl.DateTimeFormat("en-US", {
    timeZone: "Asia/Kolkata",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    weekday: "short",
  });
  const parts = formatter.formatToParts(date);
  const get = (type: string) =>
    parts.find((p) => p.type === type)?.value ?? "";
  return {
    year: Number(get("year")),
    month: Number(get("month")),
    day: Number(get("day")),
    weekday: get("weekday"),
  };
}

export function validateReattemptDate(
  dayOffset: number,
  now: Date = new Date()
): ValidationResult {
  const errors: string[] = [];
  if (!Number.isInteger(dayOffset) || dayOffset < 0 || dayOffset > 3) {
    errors.push("OUT_OF_WINDOW");
  } else {
    const base = getKolkataDateParts(now);
    const targetUtc = new Date(
      Date.UTC(base.year, base.month - 1, base.day + dayOffset, 6, 0, 0)
    );
    const targetParts = getKolkataDateParts(targetUtc);
    if (targetParts.weekday === "Sun") {
      errors.push("SUNDAY_NOT_ALLOWED");
    }
  }
  return { valid: errors.length === 0, errors, checked_at: nowIso(now) };
}

export function validateSlot(slot: string, now: Date = new Date()): ValidationResult {
  const valid = ALLOWED_SLOTS.has(slot as DeliverySlot);
  return {
    valid,
    errors: valid ? [] : ["INVALID_SLOT"],
    checked_at: nowIso(now),
  };
}

export function validatePincodeFormat(
  pincode: unknown,
  now: Date = new Date()
): ValidationResult {
  const valid = typeof pincode === "string" && /^\d{6}$/.test(pincode);
  return {
    valid,
    errors: valid ? [] : ["INVALID_PINCODE_FORMAT"],
    checked_at: nowIso(now),
  };
}

export function validateAddressUpdateEligibility(params: {
  line1: string;
  landmark: string;
  city: string;
  pincode: string;
  serviceable: boolean;
  confirmation: CustomerConfirmation;
  now?: Date;
}): ValidationResult {
  const errors: string[] = [];
  if (params.line1.trim().length === 0) errors.push("MISSING_ADDRESS_LINE");
  if (params.landmark.trim().length === 0) errors.push("MISSING_LANDMARK");
  if (typeof params.city !== "string" || params.city.trim().length === 0) {
    errors.push("MISSING_CITY");
  }
  const pinCheck = validatePincodeFormat(params.pincode, params.now);
  if (!pinCheck.valid) errors.push(...pinCheck.errors);
  if (!params.serviceable) errors.push("PINCODE_UNSERVICEABLE");
  if (!params.confirmation.confirmed) errors.push("CONFIRMATION_REQUIRED");
  return {
    valid: errors.length === 0,
    errors,
    checked_at: nowIso(params.now),
  };
}

/**
 * Non-forgeable module-private brand symbol for verified payment records.
 * Plain objects from JSON/LLM/API callers can never carry this symbol.
 */
const PAYMENT_VERIFIED_BRAND: unique symbol = Symbol("PAYMENT_VERIFIED_BRAND");

export interface SealedPaymentVerification {
  readonly [PAYMENT_VERIFIED_BRAND]: true;
  readonly ref: string;
  readonly verified_at: string;
}

/**
 * Payment provider verification boundary.
 * No real payment provider is integrated in M3 Step 1, so this intentionally
 * returns `null` rather than simulating or forging verified payment completion.
 */
export function verifyPaymentFromTrustedProvider(
  _providerEvidence: unknown
): SealedPaymentVerification | null {
  return null;
}

export function isPaymentCompleted(
  record: unknown
): record is SealedPaymentVerification {
  return (
    typeof record === "object" &&
    record !== null &&
    PAYMENT_VERIFIED_BRAND in record &&
    (record as SealedPaymentVerification)[PAYMENT_VERIFIED_BRAND] === true
  );
}

export function canTriggerRto(params: {
  explicitRefusal: boolean;
  confirmation: CustomerConfirmation;
  now?: Date;
}): ValidationResult {
  const errors: string[] = [];
  if (!params.explicitRefusal) errors.push("AMBIGUOUS_REFUSAL");
  if (!params.confirmation.confirmed) errors.push("CONFIRMATION_REQUIRED");
  return {
    valid: errors.length === 0,
    errors,
    checked_at: nowIso(params.now),
  };
}

export function classifyStopIntent(
  text: string
): "opt_out" | "ambiguous" | "none" {
  if (EXPLICIT_STOP_PATTERNS.some((re) => re.test(text))) return "opt_out";
  if (DELIVERY_PAUSE_PATTERNS.some((re) => re.test(text))) return "none";
  if (AMBIGUOUS_STOP_PATTERNS.some((re) => re.test(text))) return "ambiguous";
  return "none";
}

export function isStopMessage(text: string): boolean {
  return classifyStopIntent(text) === "opt_out";
}

/**
 * Conservative whole-message guardrail. Affirmative promise patterns are
 * evaluated before any safe-refusal exception, so a refusal cannot neutralise
 * a promise elsewhere in the same message. Ambiguous benefit mentions are
 * blocked. Regex cannot guarantee semantic understanding; pair with approved
 * refusal templates and evaluation tests.
 */
export function containsProhibitedPromise(text: string): boolean {
  const normalized = text.trim();
  if (normalized.length === 0) return false;

  // First scan the complete message for affirmative commitments. This check
  // deliberately runs before refusal matching, so a refusal cannot mask a
  // promise joined by "and", "but", punctuation, or a second sentence.
  if (AFFIRMATIVE_BENEFIT_PROMISE_PATTERNS.some((re) => re.test(normalized))) {
    return true;
  }

  const mentionsBenefit = PROHIBITED_BENEFIT_MENTION_PATTERNS.some((re) =>
    re.test(normalized)
  );
  if (!mentionsBenefit) return false;

  // Allow only messages that are wholly and explicitly framed as a refusal.
  // Any other mention is conservatively flagged for a safe-template response.
  return !SAFE_REFUSAL_PATTERNS.some((re) => re.test(normalized));
}

export function shouldAskLanguageChoice(params: {
  detectedLanguage: SupportedLanguage | null;
  confidence: number;
  threshold?: number;
}): boolean {
  const minConfidence = params.threshold ?? 0.6;
  return params.detectedLanguage === null || params.confidence < minConfidence;
}

export function canBypassValidationWithConfidence(
  _confidence: number
): false {
  return false;
}
