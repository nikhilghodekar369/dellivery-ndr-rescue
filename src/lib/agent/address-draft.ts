/**
 * Pure, tenant-agnostic multi-turn address draft merger for M3.
 *
 * Security & provenance rules:
 * - Operates strictly on decrypted inbound messages for ONE (tenant_id, conversation_id)
 *   passed by the server-side handler; never stores or logs plaintext addresses.
 * - Never infers city or serviceability from a hardcoded PIN-prefix map.
 * - Latest non-empty customer-provided field wins (replacing earlier draft values).
 * - If the newest turn contains a malformed PIN, clears `pincode` to null and
 *   surfaces `malformedPin` so an invalid PIN never falls back to an older valid PIN.
 * - Never authorizes an action or bypasses serviceability / customer confirmation.
 */

import type { ExtractedEntities } from "./types";

export interface AddressDraftCandidates {
  line1: string | null;
  landmark: string | null;
  city: string | null;
  pincode: string | null;
  malformedPin: string | null;
}

export interface MergedAddressDraft {
  entities: ExtractedEntities;
  malformedPin: string | null;
  hasAllRequiredFields: boolean;
  usedPriorTurnCarryOver: boolean;
}

/**
 * Merges ordered inbound message texts (oldest -> newest) using caller-supplied
 * extraction functions (keeps this module free of runtime relative imports so it
 * remains compatible with bare Node ESM test runners).
 */
export function mergeAddressDraftFromHistory(params: {
  inboundTextsOldestFirst: string[];
  currentEntities: ExtractedEntities;
  trustedShipmentCity: string | null;
  extractLocal: (text: string) => {
    line1: string | null;
    landmark: string | null;
    city: string | null;
    pincode: string | null;
  };
  extractMalformedPin: (text: string) => string | null;
  isValidPinFormat: (pin: string) => boolean;
}): MergedAddressDraft {
  let line1: string | null = null;
  let landmark: string | null = null;
  let customerCity: string | null = null;
  let pincode: string | null = null;
  let malformedPin: string | null = null;

  const history = params.inboundTextsOldestFirst;
  let carriedLine1 = false;
  let carriedLandmark = false;
  let carriedCity = false;

  for (let i = 0; i < history.length; i++) {
    const text = history[i];
    const isLatest = i === history.length - 1;
    const local = params.extractLocal(text);
    const badPin = params.extractMalformedPin(text);

    if (local.line1) {
      line1 = local.line1;
      if (!isLatest) carriedLine1 = true;
      else carriedLine1 = false;
    }
    if (local.landmark) {
      landmark = local.landmark;
      if (!isLatest) carriedLandmark = true;
      else carriedLandmark = false;
    }
    if (local.city) {
      customerCity = local.city;
      if (!isLatest) carriedCity = true;
      else carriedCity = false;
    }

    if (local.pincode && params.isValidPinFormat(local.pincode)) {
      pincode = local.pincode;
      malformedPin = null;
    } else if (badPin) {
      pincode = null;
      malformedPin = badPin;
    }
  }

  // Merge any validated current-turn entities from the extractor.
  if (params.currentEntities.line1?.trim()) {
    line1 = params.currentEntities.line1.trim();
    carriedLine1 = false;
  }
  if (params.currentEntities.landmark?.trim()) {
    landmark = params.currentEntities.landmark.trim();
    carriedLandmark = false;
  }
  if (params.currentEntities.city?.trim() && !customerCity) {
    // Preserve explicit customer city across turns; only adopt currentEntities.city
    // when no explicit customer city was captured.
    customerCity = params.currentEntities.city.trim();
    carriedCity = false;
  }
  const currentPin = params.currentEntities.pincode?.trim() ?? "";
  if (currentPin.length > 0) {
    if (params.isValidPinFormat(currentPin)) {
      pincode = currentPin;
      malformedPin = null;
    } else {
      pincode = null;
      malformedPin = currentPin;
    }
  }

  const trustedCity =
    typeof params.trustedShipmentCity === "string" &&
    params.trustedShipmentCity.trim().length > 0
      ? params.trustedShipmentCity.trim()
      : null;

  const finalCity = customerCity ?? (line1 ? trustedCity : null);
  const entities: ExtractedEntities = {
    day_offset: null,
    slot: null,
    line1,
    landmark,
    city: finalCity,
    pincode,
  };

  const hasAllRequiredFields = Boolean(
    line1?.trim() &&
      landmark?.trim() &&
      finalCity?.trim() &&
      pincode?.trim() &&
      !malformedPin
  );

  return {
    entities,
    malformedPin,
    hasAllRequiredFields,
    usedPriorTurnCarryOver: carriedLine1 || carriedLandmark || carriedCity,
  };
}
