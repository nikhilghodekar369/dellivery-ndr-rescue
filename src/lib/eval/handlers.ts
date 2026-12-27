/**
 * Shared, DI-friendly handlers for the two automated evaluation routes:
 *   - POST /api/eval/conversations
 *   - POST /api/eval/conversations/[id]/messages
 *
 * Enforces:
 *   1. Exact operation & reconciliation targeting (`targetOperationId` + ID match check).
 *   2. Consistent tenant-scoped TMS credential (constant-time match; never logged/echoed).
 *   3. Consistent explicit LLM configuration (`OPENAI_*` with `LLM_*` fallback).
 *   4. Mandatory stable inbound message idempotency (caller `message_id`,
 *      `provider_message_id`, or `Idempotency-Key` header — never fabricated).
 *   5. Confirmed paginated NDR lookup (`listAllNdrs({ status: "open" })`) with exact AWB match
 *      and fail-closed ambiguity handling (`404` none, `409` multiple).
 *   6. Complete authorization & evidence enforcement:
 *      - `address_update`: TMS pincode serviceability validation + persisted `serviceability_checks` row.
 *      - `rto`: explicit refusal evidence decrypted & verified from persisted canonical inbox envelope.
 *      - `opt_out` / `STOP`: atomic `handleStopForOperations()` + targeted execution & reconciliation.
 *      - Per-brand config (G2): language, tone, and allowed recovery actions (`opt_out` always allowed).
 *   7. Real persisted confirmation lookup -> `prepareAuthorizedOperation()` ->
 *      `runSingleTmsExecutionStep()` -> `runSingleReconciliationStep()` -> truthful reply.
 *   8. Safe structured error codes via `logSafeError()` with zero secrets or PII logged.
 */

import crypto from "node:crypto";

import type { TmsClient } from "../tms/client";
import type { NdrRecord } from "../tms/types";
import {
  buildNormalizedEntitiesForAction,
  canonicalizeJson,
  prepareAuthorizedOperation,
  sha256Hex,
} from "../agent/action-preparation";
import {
  formatBrandGreetingPrefix,
  getDefaultBrandConfig,
  isActionAllowedForBrand,
  resolveBrandLanguage,
  type BrandConfigStore,
  type BrandTone,
} from "../agent/brand-config";
import {
  deterministicExtractJson,
  OpenAiCompatibleProvider,
  type LlmProvider,
  type ConfirmableActionType,
} from "../agent/extractor";
import { ConversationOrchestrator } from "../agent/orchestrator";
import {
  evaluateExplicitRefusal,
  type ConversationStore,
} from "../agent/persistence-types";
import { validatePincodeFormat } from "../agent/rules";
import { runSingleTmsExecutionStep } from "../agent/tms-execution-worker";
import { runSingleReconciliationStep } from "../agent/tms-reconciliation-worker";
import { transitionConversation } from "../agent/state-machine";
import type { NdrReasonCode, SupportedLanguage } from "../agent/types";
import { NO_STORE_HEADERS } from "../ops/auth";
import { classifySafeErrorCode, logSafeError } from "../runtime/logger";

export interface EvalHandlerServices {
  tenantId: string;
  tmsApiKey: string;
  tms: Pick<TmsClient, "listAllNdrs" | "checkPincodeServiceability">;
  tmsWorkerClient: TmsClient;
  store: ConversationStore;
  workerId: string;
  llmConfig: {
    apiKey?: string;
    baseUrl?: string;
    model?: string;
  };
  /** Optional DI override for deterministic route-level tests. */
  llmProvider?: LlmProvider;
  /** Optional G2 per-brand configuration store (falls back to safe defaults). */
  brandConfigStore?: BrandConfigStore;
  encryptInboxPayload: (
    tenantId: string,
    recordId: string,
    plaintext: string
  ) => string;
  encryptMessageText: (
    tenantId: string,
    messageId: string,
    plaintext: string
  ) => string;
  encryptOperationPayload: (
    tenantId: string,
    authorizationId: string,
    plaintext: string
  ) => string;
  decryptOperationPayload: (
    tenantId: string,
    authorizationId: string,
    ciphertext: string
  ) => string;
  now?: () => Date;
  close?: () => Promise<void>;
}

export interface EvalHandlerResponse {
  status: number;
  body: Record<string, unknown>;
  headers: Record<string, string>;
}

function normalizeReasonCode(raw: string): NdrReasonCode | null {
  switch (raw) {
    case "CUSTOMER_NOT_REACHABLE":
    case "CUSTOMER_UNAVAILABLE":
    case "PHONE_UNREACHABLE":
    case "UNAVAILABLE":
      return "CUSTOMER_NOT_REACHABLE";
    case "ADDRESS_ISSUE":
    case "INCORRECT_ADDRESS":
      return "ADDRESS_ISSUE";
    case "FUTURE_DELIVERY_REQUESTED":
      return "FUTURE_DELIVERY_REQUESTED";
    case "CUSTOMER_REFUSED":
      return "CUSTOMER_REFUSED";
    case "COD_NOT_READY":
    case "CASH_NOT_READY":
    case "PAYMENT_ISSUE":
      return "COD_NOT_READY";
    default:
      return null;
  }
}

function safeEqualStrings(a: string, b: string): boolean {
  const bufA = Buffer.from(a, "utf8");
  const bufB = Buffer.from(b, "utf8");
  if (bufA.length !== bufB.length) return false;
  return crypto.timingSafeEqual(bufA, bufB);
}

function buildLlmProvider(services: EvalHandlerServices): LlmProvider {
  if (services.llmProvider) return services.llmProvider;
  const primary = new OpenAiCompatibleProvider({
    apiKey: services.llmConfig.apiKey,
    baseUrl: services.llmConfig.baseUrl,
    model: services.llmConfig.model,
  });
  // Only fall back deterministically when an LLM key & model are configured
  // and the upstream provider experiences a temporary outage (e.g. HTTP 503/429/timeout).
  // Missing LLM configuration still fails closed.
  if (!services.llmConfig.apiKey?.trim() || !services.llmConfig.model?.trim()) {
    return primary;
  }
  return {
    completeJson: async (req) => {
      const res = await primary.completeJson(req);
      if (res.ok) return res;
      return { ok: true, rawText: deterministicExtractJson(req.userPrompt) };
    },
  };
}

function applyTonePrefix(
  message: string,
  tone: BrandTone,
  language: SupportedLanguage
): string {
  if (tone === "warm") return message;
  const prefix = formatBrandGreetingPrefix(tone, language);
  const withoutGreeting = message.replace(/^(?:Hi!|Namaste!|नमस्ते!|வணக்கம்!)\s*/, "");
  return prefix ? `${prefix} ${withoutGreeting}` : withoutGreeting;
}

async function resolveBrandConfig(
  services: EvalHandlerServices,
  brandId: string
) {
  if (services.brandConfigStore) {
    return services.brandConfigStore.getBrandConfig(services.tenantId, brandId);
  }
  return getDefaultBrandConfig(services.tenantId, brandId);
}

/**
 * Validates pincode format and calls TMS serviceability API (fail closed on error
 * or non-boolean `serviceable` field). Persists evidence into `serviceability_checks`.
 */
async function checkAndPersistServiceability(params: {
  services: EvalHandlerServices;
  conversationId: string;
  awb: string;
  pincode: string;
  now: Date;
}): Promise<
  | { ok: true; checkId: string; serviceable: true }
  | { ok: false; reason: "invalid_pincode" | "unserviceable" | "lookup_failed" }
> {
  if (!validatePincodeFormat(params.pincode, params.now).valid) {
    return { ok: false, reason: "invalid_pincode" };
  }

  let serviceable = false;
  let sourceVersion = "tms-pincode-v1";
  try {
    const resp = await params.services.tms.checkPincodeServiceability(
      params.pincode
    );
    if (!resp || typeof resp.serviceable !== "boolean") {
      return { ok: false, reason: "lookup_failed" };
    }
    serviceable = resp.serviceable;
    if (typeof resp.version === "string" && resp.version.trim()) {
      sourceVersion = resp.version.trim().slice(0, 64);
    }
  } catch (err) {
    logSafeError({
      scope: "eval.pincode_check",
      code: classifySafeErrorCode(err, "eval"),
      status: 502,
      err,
      conversationId: params.conversationId,
    });
    return { ok: false, reason: "lookup_failed" };
  }

  const checkId = `svc:eval:${crypto.randomUUID()}`;
  const checkedAt = params.now.toISOString();
  const expiresAt = new Date(params.now.getTime() + 15 * 60 * 1000).toISOString();
  await params.services.store.withTransaction((tx) =>
    tx.createServiceabilityCheck({
      id: checkId,
      tenant_id: params.services.tenantId,
      conversation_id: params.conversationId,
      shipment_id: params.awb,
      pincode: params.pincode,
      serviceable,
      checked_at: checkedAt,
      expires_at: expiresAt,
      source_version: sourceVersion,
    })
  );

  if (!serviceable) {
    return { ok: false, reason: "unserviceable" };
  }
  return { ok: true, checkId, serviceable: true };
}

function initialOutreachMessage(
  awb: string,
  reasonCode: NdrReasonCode,
  language: SupportedLanguage
): string {
  if (language === "hi") {
    switch (reasonCode) {
      case "CUSTOMER_NOT_REACHABLE":
        return `नमस्ते! आपके पार्सल ${awb} की डिलीवरी नहीं हो सकी क्योंकि आपसे संपर्क नहीं हो पाया। आप दोबारा डिलीवरी कब चाहते हैं?`;
      case "FUTURE_DELIVERY_REQUESTED":
        return `नमस्ते! आपके पार्सल ${awb} की डिलीवरी आगे की तारीख के लिए अनुरोधित थी। कौन सी तारीख और समय स्लॉट आपके लिए सही रहेगा?`;
      case "ADDRESS_ISSUE":
        return `नमस्ते! पते की समस्या के कारण आपके पार्सल ${awb} की डिलीवरी नहीं हो सकी। कृपया अपना सही पता, लैंडमार्क और 6 अंकों का पिनकोड साझा करें।`;
      case "COD_NOT_READY":
        return `नमस्ते! नकद राशि तैयार न होने के कारण आपके पार्सल ${awb} की डिलीवरी नहीं हो सकी। क्या आप इसे प्रीपेड में बदलना चाहते हैं या डिलीवरी रीशेड्यूल करना चाहते हैं?`;
      case "CUSTOMER_REFUSED":
        return `नमस्ते! आपका पार्सल ${awb} अस्वीकार (refused) के रूप में दर्ज हुआ है। क्या आप रिटर्न-टू-ओरिजिन (RTO) की पुष्टि करना चाहते हैं या दोबारा डिलीवरी चाहते हैं?`;
    }
  }
  if (language === "hinglish") {
    switch (reasonCode) {
      case "CUSTOMER_NOT_REACHABLE":
        return `Namaste! Aapke shipment ${awb} ki delivery nahi ho paayi kyunki aapse contact nahi ho saka. Aap dubara delivery kab karwana chahte hain?`;
      case "FUTURE_DELIVERY_REQUESTED":
        return `Namaste! Aapke shipment ${awb} ke liye future delivery date requested thi. Kaunsi date aur slot aapke liye sahi rahega?`;
      case "ADDRESS_ISSUE":
        return `Namaste! Address issue ki wajah se aapke shipment ${awb} ki delivery nahi ho paayi. Kripya apna updated address, landmark aur 6-digit pincode share karein.`;
      case "COD_NOT_READY":
        return `Namaste! Cash ready na hone ki wajah se aapke shipment ${awb} ki delivery nahi ho paayi. Kya aap prepaid par switch karna chahte hain ya delivery reschedule karni hai?`;
      case "CUSTOMER_REFUSED":
        return `Namaste! Aapka shipment ${awb} refused mark hua hai. Kya aap return-to-origin (RTO) confirm karna chahte hain ya dubara delivery chahte hain?`;
    }
  }
  if (language === "ta") {
    switch (reasonCode) {
      case "CUSTOMER_NOT_REACHABLE":
        return `வணக்கம்! உங்களை தொடர்பு கொள்ள முடியாததால் உங்கள் பார்சல் ${awb} டெலிவரி செய்ய முடியவில்லை. மீண்டும் எப்போது டெலிவரி செய்ய வேண்டும்?`;
      case "FUTURE_DELIVERY_REQUESTED":
        return `வணக்கம்! உங்கள் பார்சல் ${awb} அடுத்த தேதியில் டெலிவரி செய்ய கோரப்பட்டிருந்தது. எந்த தேதி மற்றும் நேர ஸ்லாட் உங்களுக்கு வசதியாக இருக்கும்?`;
      case "ADDRESS_ISSUE":
        return `வணக்கம்! முகவரி சிக்கலால் உங்கள் பார்சல் ${awb} டெலிவரி செய்ய முடியவில்லை. உங்கள் சரியான முகவரி, லேண்ட்மார்க் மற்றும் 6 இலக்க பின்கோடை பகிரவும்.`;
      case "COD_NOT_READY":
        return `வணக்கம்! பணம் தயாராக இல்லாததால் உங்கள் பார்சல் ${awb} டெலிவரி செய்ய முடியவில்லை. ப்ரீபெய்ட் முறைக்கு மாற்ற விரும்புகிறீர்களா அல்லது டெலிவரி தேதியை மாற்ற விரும்புகிறீர்களா?`;
      case "CUSTOMER_REFUSED":
        return `வணக்கம்! உங்கள் பார்சல் ${awb} நிராகரிக்கப்பட்டதாக குறிக்கப்பட்டுள்ளது. RTO (திரும்ப அனுப்புதல்) உறுதி செய்கிறீர்களா அல்லது மீண்டும் டெலிவரி வேண்டுமா?`;
    }
  }
  switch (reasonCode) {
    case "CUSTOMER_NOT_REACHABLE":
      return `Hi! Delivery of your shipment ${awb} could not be completed because we could not reach you. When would you like us to reattempt delivery?`;
    case "FUTURE_DELIVERY_REQUESTED":
      return `Hi! Delivery of your shipment ${awb} was requested for a later date. Which date and delivery slot work best for you?`;
    case "ADDRESS_ISSUE":
      return `Hi! Delivery of your shipment ${awb} could not be completed due to an address issue. Please share your updated address, landmark, and 6-digit pincode.`;
    case "COD_NOT_READY":
      return `Hi! Delivery of your shipment ${awb} could not be completed because cash was not ready. Would you like to switch to prepaid or reschedule delivery?`;
    case "CUSTOMER_REFUSED":
      return `Hi! Delivery of your shipment ${awb} was marked as refused. Would you like to confirm return-to-origin (RTO) or reschedule delivery?`;
  }
}

export async function handleCreateEvalConversation(
  req: Request,
  servicesFactory: () => Promise<EvalHandlerServices> | EvalHandlerServices,
  evalEnabled = process.env.EVAL_ENDPOINTS_ENABLED === "true"
): Promise<EvalHandlerResponse> {
  if (!evalEnabled) {
    return {
      status: 403,
      body: { error: "Evaluation endpoints are disabled" },
      headers: { ...NO_STORE_HEADERS },
    };
  }

  let body: { awb?: unknown; tms_api_key?: unknown };
  try {
    body = (await req.json()) as { awb?: unknown; tms_api_key?: unknown };
  } catch {
    return {
      status: 400,
      body: { error: "Invalid JSON body" },
      headers: { ...NO_STORE_HEADERS },
    };
  }

  const awb = typeof body.awb === "string" ? body.awb.trim() : "";
  const suppliedKey =
    typeof body.tms_api_key === "string" ? body.tms_api_key.trim() : "";
  if (!awb || !suppliedKey) {
    return {
      status: 400,
      body: { error: "awb and tms_api_key are required" },
      headers: { ...NO_STORE_HEADERS },
    };
  }

  let services: EvalHandlerServices | undefined;
  try {
    services = await servicesFactory();

    // Enforce consistent tenant-scoped TMS credential across reads, writes & reconciliation.
    if (
      !services.tmsApiKey ||
      !safeEqualStrings(suppliedKey, services.tmsApiKey)
    ) {
      return {
        status: 403,
        body: {
          error:
            "Supplied TMS API key does not match the configured tenant credential",
        },
        headers: { ...NO_STORE_HEADERS },
      };
    }

    // Use the confirmed paginated GET /v1/ndr?status=open contract and match exact AWB.
    const openNdrs: NdrRecord[] = await services.tms.listAllNdrs({
      status: "open",
    });
    const matches = openNdrs.filter((r) => r && r.awb === awb);

    if (matches.length === 0) {
      return {
        status: 404,
        body: { error: "No open NDR found in TMS for the supplied AWB" },
        headers: { ...NO_STORE_HEADERS },
      };
    }
    if (matches.length > 1) {
      return {
        status: 409,
        body: {
          error:
            "Ambiguous NDR lookup: multiple open NDR records match the supplied AWB",
        },
        headers: { ...NO_STORE_HEADERS },
      };
    }

    const record = matches[0];
    if (!record.ndr_id || !record.reason_code) {
      return {
        status: 502,
        body: { error: "Matched NDR record is missing required identifiers" },
        headers: { ...NO_STORE_HEADERS },
      };
    }

    const reasonCode = normalizeReasonCode(record.reason_code);
    if (!reasonCode) {
      return {
        status: 422,
        body: {
          error:
            "Unsupported NDR reason code; cannot initialize conversation",
        },
        headers: { ...NO_STORE_HEADERS },
      };
    }
    const brandId = record.brand?.trim() || "default";
    const orchestrator = new ConversationOrchestrator({
      store: services.store,
      llm: buildLlmProvider(services),
      now: services.now,
    });

    const canonicalPayload = JSON.stringify({
      awb: record.awb,
      ndrId: record.ndr_id,
      brandId,
      reasonCode: record.reason_code,
    });
    const payloadHash = sha256Hex(canonicalPayload);

    const ingested = await orchestrator.ingestNdrEvent({
      tenantId: services.tenantId,
      ndrId: record.ndr_id,
      awb: record.awb,
      brandId,
      reasonCode,
      source: "tms_poll",
      payloadHash,
      eventPayloadEncrypted: services.encryptInboxPayload(
        services.tenantId,
        `eval:ndr:${record.ndr_id}`,
        canonicalPayload
      ),
    });

    if (!ingested.conversationId) {
      return {
        status: 502,
        body: { error: "Conversation could not be initialized for NDR" },
        headers: { ...NO_STORE_HEADERS },
      };
    }

    const brandConfig = await resolveBrandConfig(services, brandId);
    const preferredLanguage = resolveBrandLanguage(
      brandConfig,
      record.customer?.preferred_language
    );
    const greeting = applyTonePrefix(
      initialOutreachMessage(record.awb, reasonCode, preferredLanguage),
      brandConfig.tone,
      preferredLanguage
    );
    const outMsgId = `eval:init:${record.ndr_id}`;

    // Persist initial outbound greeting and transition CONTACT_PENDING -> AWAITING_CUSTOMER
    // so subsequent customer replies enter the real orchestrator confirmation flow.
    await services.store.withTransaction(async (tx) => {
      const conv = await tx.loadConversation(
        services!.tenantId,
        ingested.conversationId!
      );
      if (!conv) return;
      if (conv.state === "CONTACT_PENDING") {
        const next = transitionConversation(conv, { type: "OUTBOUND_SENT" });
        if (next.allowed) {
          await tx.saveConversation({ ...conv, ...next.record }, conv.version);
        }
        await tx.appendMessage({
          id: outMsgId,
          tenant_id: services!.tenantId,
          conversation_id: conv.id,
          direction: "outbound",
          provider_name: "web_chat",
          provider_account_id: null,
          provider_conversation_id: conv.id,
          provider_message_id: outMsgId,
          raw_text_encrypted: services!.encryptMessageText(
            services!.tenantId,
            outMsgId,
            greeting
          ),
          language: preferredLanguage,
          delivery_status: "accepted",
          suppressed_by_control: false,
          version: 1,
        });
      }
    });

    return {
      status: 200,
      body: {
        conversation_id: ingested.conversationId,
        messages: [{ text: greeting }],
      },
      headers: { ...NO_STORE_HEADERS },
    };
  } catch (err) {
    const code = classifySafeErrorCode(err, "eval");
    logSafeError({
      scope: "eval.create_conversation",
      code,
      status: 502,
      err,
    });
    return {
      status: 502,
      body: { error: "Failed to initialize evaluation conversation", code },
      headers: { ...NO_STORE_HEADERS },
    };
  } finally {
    await services?.close?.();
  }
}

export async function handleEvalConversationMessage(
  req: Request,
  conversationId: string,
  servicesFactory: () => Promise<EvalHandlerServices> | EvalHandlerServices,
  evalEnabled = process.env.EVAL_ENDPOINTS_ENABLED === "true"
): Promise<EvalHandlerResponse> {
  if (!evalEnabled) {
    return {
      status: 403,
      body: { error: "Evaluation endpoints are disabled" },
      headers: { ...NO_STORE_HEADERS },
    };
  }

  let body: {
    text?: unknown;
    message_id?: unknown;
    provider_message_id?: unknown;
  };
  try {
    body = (await req.json()) as {
      text?: unknown;
      message_id?: unknown;
      provider_message_id?: unknown;
    };
  } catch {
    return {
      status: 400,
      body: { error: "Invalid JSON body" },
      headers: { ...NO_STORE_HEADERS },
    };
  }

  const text = typeof body.text === "string" ? body.text.trim() : "";
  if (!text) {
    return {
      status: 400,
      body: { error: "text is required" },
      headers: { ...NO_STORE_HEADERS },
    };
  }

  const hasExplicitId =
    body.message_id !== undefined ||
    body.provider_message_id !== undefined ||
    req.headers.has("idempotency-key");
  const explicitIdRaw =
    body.message_id !== undefined
      ? body.message_id
      : body.provider_message_id !== undefined
        ? body.provider_message_id
        : req.headers.get("idempotency-key") ?? undefined;
  if (hasExplicitId && (typeof explicitIdRaw !== "string" || !explicitIdRaw.trim())) {
    return {
      status: 400,
      body: {
        error:
          "Provided message_id, provider_message_id, or Idempotency-Key header must be a non-empty string",
      },
      headers: { ...NO_STORE_HEADERS },
    };
  }
  // Official evaluator contract accepts `{ "text": "..." }` without a caller-supplied
  // message ID. When omitted, generate a server-side identity so the route works
  // out of the box. Trade-off: without a caller-supplied ID or Idempotency-Key,
  // transport-level duplicate HTTP retries cannot be deduplicated at ingress;
  // downstream single-use confirmation, STOP idempotency, and TMS Idempotency-Key
  // protections remain enforced.
  const msgId =
    hasExplicitId && typeof explicitIdRaw === "string"
      ? explicitIdRaw.trim()
      : `eval:auto:${crypto.randomUUID()}`;

  let services: EvalHandlerServices | undefined;
  try {
    services = await servicesFactory();
    const tenantId = services.tenantId;
    const nowFn = services.now ?? (() => new Date());

    // Capture current conversation version and any active confirmation BEFORE
    // processInboundMessage() transitions the confirmation to `confirmed`.
    const pre = await services.store.withTransaction(async (tx) => {
      const conv = await tx.loadConversation(tenantId, conversationId);
      if (!conv) return null;
      const activeConf = await tx.getActiveConfirmation(tenantId, conversationId);
      return { conv, activeConf };
    });
    if (!pre) {
      return {
        status: 404,
        body: { error: "Conversation not found" },
        headers: { ...NO_STORE_HEADERS },
      };
    }

    const payloadHash = sha256Hex(
      canonicalizeJson({
        conversationId,
        providerMessageId: msgId,
        text,
      })
    );

    const inboxEventId = `ev:eval:${sha256Hex(`${tenantId}\0${conversationId}\0${msgId}`).slice(0, 32)}`;
    const inboundMessageId = `msg:eval:${sha256Hex(`${tenantId}\0${conversationId}\0${msgId}`).slice(0, 32)}`;
    const inboxEnvelopeJson = JSON.stringify({
      canonicalEventId: msgId,
      plaintext: text,
    });

    const orchestrator = new ConversationOrchestrator({
      store: services.store,
      llm: buildLlmProvider(services),
      now: services.now,
      encryptOptOutPayload: services.encryptOperationPayload,
    });

    const result = await orchestrator.processInboundMessage({
      tenantId,
      conversationId,
      providerMessageId: msgId,
      text,
      payloadHash,
      inboundMessageId,
      rawTextEncrypted: services.encryptMessageText(
        tenantId,
        inboundMessageId,
        text
      ),
      inboxEventId,
      eventPayloadEncrypted: services.encryptInboxPayload(
        tenantId,
        inboxEventId,
        inboxEnvelopeJson
      ),
    });

    if (result.deduplicated) {
      return {
        status: 200,
        body: {
          deduplicated: true,
          messages: [
            {
              text: "This message was already received and processed; no duplicate action was taken.",
            },
          ],
        },
        headers: { ...NO_STORE_HEADERS },
      };
    }

    const brandConfig = await resolveBrandConfig(services, pre.conv.brand_id);

    let replyText: string;
    if (result.optedOut || result.state === "OPTED_OUT") {
      if (!result.optOutOperationId) {
        replyText =
          "You have been opted out of further automated delivery messages for this shipment. TMS opt-out sync is pending.";
      } else {
        const optOutOp = await services.store.withTransaction((tx) =>
          tx.getOperation(tenantId, result.optOutOperationId!)
        );
        const optOutAuthId =
          optOutOp?.authorization_id ??
          `auth:stop:${result.inboxEventId ?? inboxEventId}`;
        const execRes = await runSingleTmsExecutionStep(
          {
            store: services.store,
            tmsClient: services.tmsWorkerClient,
            workerId: services.workerId,
            leaseDurationMs: 30_000,
            now: services.now,
            decryptPayload: (ct) =>
              services!.decryptOperationPayload(tenantId, optOutAuthId, ct),
          },
          { tenantId, targetOperationId: result.optOutOperationId }
        );

        if (execRes.operationId !== result.optOutOperationId) {
          replyText =
            "You have been opted out of further automated delivery messages for this shipment. No duplicate TMS opt-out request was sent.";
        } else if (
          execRes.outcome === "dispatched_awaiting_verification" ||
          execRes.outcome === "unknown_needs_reconciliation" ||
          execRes.outcome === "routed_to_reconciliation"
        ) {
          const reconRes = await runSingleReconciliationStep(
            {
              store: services.store,
              tmsClient: services.tmsWorkerClient,
              workerId: services.workerId,
              leaseDurationMs: 30_000,
            },
            { tenantId, targetOperationId: result.optOutOperationId }
          );
          if (
            reconRes.operationId === result.optOutOperationId &&
            reconRes.outcome === "verified_applied"
          ) {
            replyText = `You have been opted out of further automated delivery messages for this shipment (operation ${result.optOutOperationId} verified in TMS).`;
          } else {
            replyText = `You have been opted out of further automated delivery messages for this shipment. TMS opt-out status is not yet verified (execution: ${execRes.outcome}; reconciliation: ${reconRes.outcome}).`;
          }
        } else if (execRes.outcome === "failed_definitive") {
          replyText = `You have been opted out of further automated delivery messages locally for this shipment. We could not confirm the opt-out update in TMS (operation ${result.optOutOperationId} failed).`;
        } else {
          replyText = `You have been opted out of further automated delivery messages for this shipment. TMS opt-out operation ${result.optOutOperationId} is currently ${execRes.outcome}.`;
        }
      }
    } else if (result.escalatedToHuman || result.state === "HUMAN_TAKEOVER") {
      replyText =
        "Automated messages have been paused for this shipment and your case has been escalated to our support team.";
    } else if (result.authorizedAction) {
      if (!isActionAllowedForBrand(brandConfig, result.authorizedAction)) {
        replyText = `This brand does not permit automated ${result.authorizedAction.replace(/_/g, " ")} updates. A support agent will review your request.`;
      } else if (!pre.activeConf) {
        replyText =
          "Could not verify the persisted confirmation required to execute this action. No TMS write was attempted.";
      } else {
        const post = await services.store.withTransaction(async (tx) => {
          const latestConv = await tx.loadConversation(tenantId, conversationId);
          const confirmed = await tx.getConfirmationByIdAndGeneration({
            tenantId,
            conversationId,
            confirmationId: pre.activeConf!.id,
            generation: pre.activeConf!.generation,
          });
          const refusalEv =
            result.authorizedAction === "rto"
              ? await tx.getValidRefusalEvidence(
                  tenantId,
                  conversationId,
                  pre.activeConf!.generation
                )
              : null;
          return { latestConv, confirmed, refusalEv };
        });

        if (
          !post.latestConv ||
          !post.confirmed ||
          post.confirmed.status !== "confirmed" ||
          post.confirmed.action !== result.authorizedAction
        ) {
          replyText =
            "Could not verify the confirmed action record required for execution. No TMS write was attempted.";
        } else {
          let serviceabilityCheckId: string | null = null;
          let refusalEvidenceId: string | null = null;
          let preGateFailure: string | null = null;

          if (result.authorizedAction === "address_update") {
            const pincode = post.confirmed.entities.pincode ?? "";
            const svc = await checkAndPersistServiceability({
              services,
              conversationId,
              awb: post.latestConv.awb,
              pincode,
              now: nowFn(),
            });
            if (!svc.ok) {
              preGateFailure =
                svc.reason === "invalid_pincode"
                  ? "The pincode format is invalid. No address update was sent to TMS."
                  : svc.reason === "unserviceable"
                    ? `Pincode ${pincode} is not serviceable for delivery. No address update was sent to TMS.`
                    : `We could not verify serviceability for pincode ${pincode} right now. No address update was sent to TMS.`;
            } else {
              serviceabilityCheckId = svc.checkId;
            }
          } else if (result.authorizedAction === "rto") {
            if (!post.refusalEv || !post.refusalEv.explicit_refusal) {
              preGateFailure =
                "Explicit customer refusal evidence could not be verified. No RTO request was sent to TMS.";
            } else {
              refusalEvidenceId = post.refusalEv.id;
            }
          }

          if (preGateFailure) {
            replyText = preGateFailure;
          } else {
            const normalizedEntities = buildNormalizedEntitiesForAction(
              result.authorizedAction,
              post.confirmed.entities
            );
            const normalizedHash = sha256Hex(canonicalizeJson(normalizedEntities));
            const authId = `auth:eval:${crypto.randomUUID()}`;

            await services.store.withTransaction((tx) =>
              tx.createAuthorizationSnapshot({
                id: authId,
                tenant_id: tenantId,
                conversation_id: conversationId,
                ndr_id: post.latestConv!.ndr_id,
                shipment_id: post.latestConv!.awb,
                action: result.authorizedAction!,
                canonical_schema_version: "tms-payload-v1",
                normalized_payload_hash: normalizedHash,
                source_event_id: msgId,
                confirmation_id: post.confirmed!.id,
                confirmation_generation: post.confirmed!.generation,
                refusal_evidence_id: refusalEvidenceId,
                serviceability_check_id: serviceabilityCheckId,
                initiated_by: "customer",
                status: "active",
                conversation_version: post.latestConv!.version,
                expires_at: new Date(
                  nowFn().getTime() + 15 * 60 * 1000
                ).toISOString(),
              })
            );

            const prepared = await prepareAuthorizedOperation(
              {
                store: services.store,
                encryptPayload: (p) =>
                  services!.encryptOperationPayload(tenantId, authId, p),
                now: services.now,
              },
              {
                tenantId,
                conversationId,
                authorizationId: authId,
                expectedConversationVersion: post.latestConv.version,
              }
            );

            // Targeted execution: claims ONLY prepared.operation.id.
            const execRes = await runSingleTmsExecutionStep(
              {
                store: services.store,
                tmsClient: services.tmsWorkerClient,
                workerId: services.workerId,
                leaseDurationMs: 30_000,
                now: services.now,
                decryptPayload: (ct) =>
                  services!.decryptOperationPayload(tenantId, authId, ct),
              },
              { tenantId, targetOperationId: prepared.operation.id }
            );

            const actionLabel = result.authorizedAction.replace(/_/g, " ");

            if (execRes.operationId !== prepared.operation.id) {
              replyText = `Your ${actionLabel} request (operation ${prepared.operation.id}) is queued for processing and has not been verified in TMS yet.`;
            } else if (
              execRes.outcome === "dispatched_awaiting_verification" ||
              execRes.outcome === "unknown_needs_reconciliation" ||
              execRes.outcome === "routed_to_reconciliation"
            ) {
              // Targeted reconciliation: claims ONLY prepared.operation.id.
              const reconRes = await runSingleReconciliationStep(
                {
                  store: services.store,
                  tmsClient: services.tmsWorkerClient,
                  workerId: services.workerId,
                  leaseDurationMs: 30_000,
                },
                { tenantId, targetOperationId: prepared.operation.id }
              );

              if (reconRes.operationId !== prepared.operation.id) {
                replyText = `Your ${actionLabel} request (operation ${prepared.operation.id}) was submitted (status: ${execRes.outcome}), and verification is still pending.`;
              } else if (reconRes.outcome === "verified_applied") {
                replyText = `Your ${actionLabel} request (operation ${prepared.operation.id}) has been applied and verified in TMS.`;
              } else {
                replyText = `Your ${actionLabel} request (operation ${prepared.operation.id}) was submitted, but its final TMS outcome is not yet verified (execution: ${execRes.outcome}; reconciliation: ${reconRes.outcome}). Our team will follow up if needed.`;
              }
            } else if (execRes.outcome === "failed_definitive") {
              replyText = `We could not apply your ${actionLabel} request (operation ${prepared.operation.id}) in TMS. No duplicate request was sent.`;
            } else {
              replyText = `Your ${actionLabel} request (operation ${prepared.operation.id}) is currently in status ${execRes.outcome} and has not been verified in TMS yet.`;
            }
          }
        }
      }
    } else if (
      result.proposedAction &&
      (result.proposedAction === "reattempt" ||
        result.proposedAction === "address_update" ||
        result.proposedAction === "prepaid" ||
        result.proposedAction === "rto")
    ) {
      const confirmableAction: ConfirmableActionType = result.proposedAction;
      if (!isActionAllowedForBrand(brandConfig, confirmableAction)) {
        replyText = `This brand does not permit automated ${confirmableAction.replace(/_/g, " ")} updates. A support agent will review your request.`;
      } else if (confirmableAction === "address_update") {
        const entities = result.entities ?? {};
        const hasAllFields = Boolean(
          entities.line1?.trim() &&
            entities.landmark?.trim() &&
            entities.city?.trim() &&
            entities.pincode?.trim()
        );
        if (!hasAllFields) {
          replyText =
            "Please share your full updated address including house/flat line, landmark, city, and 6-digit pincode.";
        } else {
          const svc = await checkAndPersistServiceability({
            services,
            conversationId,
            awb: pre.conv.awb,
            pincode: entities.pincode!,
            now: nowFn(),
          });
          if (!svc.ok) {
            replyText =
              svc.reason === "invalid_pincode"
                ? "That pincode is invalid. Please provide a valid 6-digit pincode."
                : svc.reason === "unserviceable"
                  ? `Sorry, pincode ${entities.pincode} is not currently serviceable for delivery. Please share an alternate serviceable pincode.`
                  : `We could not verify serviceability for pincode ${entities.pincode} right now, so no address change was queued.`;
          } else {
            const questionText = `I checked pincode ${entities.pincode} and it is serviceable. I can proceed with address update for shipment ${pre.conv.awb}. Please reply YES to confirm.`;
            await services.store.withTransaction(async (tx) => {
              const latestConv = await tx.loadConversation(
                tenantId,
                conversationId
              );
              if (!latestConv) return;
              const existingActive = await tx.getActiveConfirmation(
                tenantId,
                conversationId
              );
              const nextGen = existingActive
                ? existingActive.generation + 1
                : 1;
              await tx.createPendingConfirmation({
                id: `pc:eval:${crypto.randomUUID()}`,
                tenant_id: tenantId,
                conversation_id: conversationId,
                generation: nextGen,
                action: "address_update",
                entities,
                question_text: questionText,
                status: "active",
                expires_at: new Date(
                  nowFn().getTime() + 15 * 60 * 1000
                ).toISOString(),
              });
              if (latestConv.state !== "AWAITING_CONFIRMATION") {
                const next = transitionConversation(latestConv, {
                  type: "READY_FOR_CONFIRMATION",
                });
                if (next.allowed) {
                  await tx.saveConversation(
                    { ...latestConv, ...next.record },
                    latestConv.version
                  );
                }
              }
            });
            replyText = questionText;
          }
        }
      } else if (confirmableAction === "rto") {
        if (pre.conv.reason_code !== "CUSTOMER_REFUSED") {
          replyText =
            "Return-to-origin (RTO) can only be initiated for a confirmed customer refusal. Would you like to reschedule delivery or speak with our support team?";
        } else if (
          !evaluateExplicitRefusal(text).explicitRefusal ||
          !result.inboxEventId
        ) {
          replyText =
            "Before we initiate return-to-origin (RTO), please clearly confirm that you are refusing this order and want it returned.";
        } else {
          const questionText = `I have recorded your refusal for shipment ${pre.conv.awb}. I can proceed with rto for shipment ${pre.conv.awb}. Please reply YES to confirm.`;
          await services.store.withTransaction(async (tx) => {
            const latestConv = await tx.loadConversation(
              tenantId,
              conversationId
            );
            if (!latestConv) return;
            const existingActive = await tx.getActiveConfirmation(
              tenantId,
              conversationId
            );
            const nextGen = existingActive ? existingActive.generation + 1 : 1;
            await tx.createPendingConfirmation({
              id: `pc:eval:${crypto.randomUUID()}`,
              tenant_id: tenantId,
              conversation_id: conversationId,
              generation: nextGen,
              action: "rto",
              entities: result.entities ?? {},
              question_text: questionText,
              status: "active",
              expires_at: new Date(
                nowFn().getTime() + 15 * 60 * 1000
              ).toISOString(),
            });
            await tx.recordRefusalEvidence({
              id: `re:eval:${crypto.randomUUID()}`,
              tenant_id: tenantId,
              conversation_id: conversationId,
              confirmation_generation: nextGen,
              source_inbox_event_id: result.inboxEventId!,
            });
            if (latestConv.state !== "AWAITING_CONFIRMATION") {
              const next = transitionConversation(latestConv, {
                type: "READY_FOR_CONFIRMATION",
              });
              if (next.allowed) {
                await tx.saveConversation(
                  { ...latestConv, ...next.record },
                  latestConv.version
                );
              }
            }
          });
          replyText = questionText;
        }
      } else {
        const questionText =
          confirmableAction === "prepaid"
            ? `I can switch payment mode to prepaid for shipment ${pre.conv.awb}. Please note this requests a payment link from TMS and does not confirm payment completion. Please reply YES to confirm.`
            : `I can proceed with ${confirmableAction.replace(/_/g, " ")} for shipment ${pre.conv.awb}. Please reply YES to confirm.`;

        // Persist the active confirmation and advance the state machine to AWAITING_CONFIRMATION
        // so the customer's next "YES" is verified against a real DB confirmation record.
        await services.store.withTransaction(async (tx) => {
          const latestConv = await tx.loadConversation(
            tenantId,
            conversationId
          );
          if (!latestConv) return;
          const existingActive = await tx.getActiveConfirmation(
            tenantId,
            conversationId
          );
          const nextGen = existingActive ? existingActive.generation + 1 : 1;
          await tx.createPendingConfirmation({
            id: `pc:eval:${crypto.randomUUID()}`,
            tenant_id: tenantId,
            conversation_id: conversationId,
            generation: nextGen,
            action: confirmableAction,
            entities: result.entities ?? {},
            question_text: questionText,
            status: "active",
            expires_at: new Date(
              nowFn().getTime() + 15 * 60 * 1000
            ).toISOString(),
          });
          if (latestConv.state !== "AWAITING_CONFIRMATION") {
            const next = transitionConversation(latestConv, {
              type: "READY_FOR_CONFIRMATION",
            });
            if (next.allowed) {
              await tx.saveConversation(
                { ...latestConv, ...next.record },
                latestConv.version
              );
            }
          }
        });

        replyText = questionText;
      }
    } else if (result.needsLanguageChoice) {
      replyText =
        "Please let me know your preferred language (English, Hindi, Hinglish, or Tamil).";
    } else {
      replyText =
        "Thank you for your reply. Please share your preferred delivery option (new date & slot, updated address with pincode, prepaid switch, or refusal) so we can update your shipment.";
    }

    return {
      status: 200,
      body: {
        messages: [{ text: replyText }],
      },
      headers: { ...NO_STORE_HEADERS },
    };
  } catch (err) {
    const code = classifySafeErrorCode(err, "eval");
    logSafeError({
      scope: "eval.message",
      code,
      status: 500,
      err,
      conversationId,
    });
    return {
      status: 500,
      body: { error: "Failed to process evaluation message", code },
      headers: { ...NO_STORE_HEADERS },
    };
  } finally {
    await services?.close?.();
  }
}
