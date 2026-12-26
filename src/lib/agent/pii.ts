/**
 * PII masking helpers for LLM-facing prompts and application logs.
 *
 * Original customer data is never mutated — these helpers return new masked
 * strings/objects so authorized TMS write-backs keep intact data.
 *
 * Limitations:
 * Regex-based masking cannot guarantee 100% recall on arbitrary free-form text
 * (e.g. spelled-out phone numbers, unusual transliterated names, or partial
 * addresses without standard markers).
 */

const INDIAN_PHONE_REGEX =
  /(?:\+?91[\s-]?)?(?:0[\s-]?)?[6-9]\d{4}[\s-]?\d{5}\b/g;

const ADDRESS_LINE_MARKER_REGEX =
  /\b(?:flat|house|h\.?\s*no\.?|plot|sector|blk|block|apt|apartment|tower|floor|street|st\.?|road|rd\.?|lane|nagar|colony|vihar|enclave|opp\.?|near)\b(?:[^\n;.]{0,60})/gi;

const PINCODE_REGEX = /\b\d{6}\b/g;

export function maskPhoneNumbers(text: string): string {
  return text.replace(INDIAN_PHONE_REGEX, "[PHONE_MASKED]");
}

export function maskAddressPatterns(text: string): string {
  return text
    .replace(ADDRESS_LINE_MARKER_REGEX, "[ADDRESS_MASKED]")
    .replace(PINCODE_REGEX, "[PINCODE_MASKED]");
}

export function maskName(name: string): string {
  const trimmed = name.trim();
  if (trimmed.length === 0) return "";
  return trimmed
    .split(/\s+/)
    .map((part) =>
      part.length <= 1
        ? "*"
        : `${part[0]}${"*".repeat(Math.min(part.length - 1, 4))}`
    )
    .join(" ");
}

function escapeRegex(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

export function maskKnownNames(text: string, knownNames: string[] = []): string {
  let result = text;
  for (const name of knownNames) {
    const trimmed = name.trim();
    if (trimmed.length < 2) continue;
    const re = new RegExp(`\\b${escapeRegex(trimmed)}\\b`, "gi");
    result = result.replace(re, "[NAME_MASKED]");
  }
  return result;
}

export function maskForLlmPrompt(
  text: string,
  knownNames: string[] = []
): string {
  return maskAddressPatterns(
    maskPhoneNumbers(maskKnownNames(text, knownNames))
  );
}

export interface CustomerPiiInput {
  name: string;
  phone: string;
  line1: string;
  city?: string;
  pincode?: string;
}

/**
 * Masks customer PII for logs/LLM context without mutating the original object.
 * Data-minimization decision: `city` is preserved by default for operational
 * context unless `options.maskCity` is true.
 */
export function maskCustomerSummary(
  customer: CustomerPiiInput,
  options?: { maskCity?: boolean }
): {
  name: string;
  phone: string;
  line1: string;
  city?: string;
  pincode?: string;
} {
  return {
    name: maskName(customer.name),
    phone: "[PHONE_MASKED]",
    line1: "[ADDRESS_MASKED]",
    city: options?.maskCity && customer.city ? "[CITY_MASKED]" : customer.city,
    pincode: customer.pincode ? "[PINCODE_MASKED]" : undefined,
  };
}
