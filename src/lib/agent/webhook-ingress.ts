import { createHash, createHmac, timingSafeEqual } from "node:crypto";
import {
  ConversationRoutingConflictError,
  PersistenceInvariantError,
} from "./persistence-types";
import type { ConversationStore } from "./persistence-types";
import { classifyStopIntent } from "./rules";

/** Internal web-chat webhook authentication contract. Do not reuse for Meta/Twilio. */
export const WEB_CHAT_PROVIDER_NAME = "web_chat" as const;
export const WEBHOOK_MAX_BODY_BYTES = 64 * 1024;
export const WEBHOOK_CLOCK_SKEW_SECONDS = 300;
export const WEBHOOK_BODY_READ_TIMEOUT_MS = 10_000;
export const WEBHOOK_ACCOUNT_ID_RE = /^[a-z0-9][a-z0-9_-]{0,63}$/;

export const WEBHOOK_HEADERS = {
  providerAccountId: "x-provider-account-id",
  timestamp: "x-webhook-timestamp",
  signature: "x-webhook-signature",
} as const;

export type WebhookAuthenticationFailureCode =
  | "MISSING_OR_INVALID_HEADERS"
  | "INVALID_TIMESTAMP"
  | "STALE_TIMESTAMP"
  | "INVALID_SIGNATURE_ENCODING"
  | "BODY_TOO_LARGE"
  | "BODY_READ_FAILED"
  | "ACCOUNT_NOT_FOUND"
  | "ACCOUNT_INACTIVE"
  | "SECRETS_UNAVAILABLE"
  | "CLOCK_UNAVAILABLE"
  | "INVALID_SERVER_CONFIGURATION"
  | "METHOD_NOT_ALLOWED"
  | "BODY_READ_TIMEOUT"
  | "SECRET_DECRYPTION_FAILED"
  | "SIGNATURE_INVALID";

export type WebhookAuthenticationResult =
  | {
      ok: true;
      providerName: typeof WEB_CHAT_PROVIDER_NAME;
      providerAccountId: string;
      tenantId: string;
      timestampSeconds: number;
      rawBody: Uint8Array;
    }
  | {
      ok: false;
      httpStatus: 400 | 401 | 403 | 405 | 408 | 413 | 500;
      code: WebhookAuthenticationFailureCode;
    };

export interface WebhookAuthenticationDependencies {
  store: ConversationStore;
  /** Decrypt one persisted AEAD-encrypted webhook secret. Must throw on failure. */
  decryptSecret: (encryptedSecret: string) => Promise<string> | string;
  /** Trusted server clock in Unix milliseconds. */
  now?: () => number;
  /** Whole-body deadline to prevent slow-stream resource exhaustion. */
  bodyReadTimeoutMs?: number;
}

function failure(
  httpStatus: 400 | 401 | 403 | 405 | 408 | 413 | 500,
  code: WebhookAuthenticationFailureCode
): WebhookAuthenticationResult {
  return { ok: false, httpStatus, code };
}

function parseTimestamp(value: string | null): number | null {
  if (value === null || !/^(0|[1-9][0-9]*)$/.test(value)) return null;
  const parsed = Number(value);
  return Number.isSafeInteger(parsed) && parsed >= 0 ? parsed : null;
}

function parseSignature(value: string | null): Uint8Array | null {
  if (value === null) return null;
  const hex = value.startsWith("sha256=") ? value.slice(7) : value;
  // The internal contract is exactly 32 bytes encoded as lowercase hexadecimal.
  if (!/^[0-9a-f]{64}$/.test(hex)) return null;
  const bytes = Buffer.from(hex, "hex");
  return bytes.length === 32 ? new Uint8Array(bytes) : null;
}

async function readBodyBounded(
  request: Request,
  timeoutMs: number
): Promise<{ ok: true; body: Uint8Array } | { ok: false; tooLarge: boolean; timedOut?: boolean }> {
  if (request.body === null) return { ok: true, body: new Uint8Array(0) };

  let reader: ReadableStreamDefaultReader<Uint8Array> | undefined;
  let timeout: ReturnType<typeof setTimeout> | undefined;
  const timeoutToken = Symbol("body-read-timeout");
  try {
    reader = request.body.getReader();
    const timeoutPromise = new Promise<typeof timeoutToken>((resolve) => {
      timeout = setTimeout(() => resolve(timeoutToken), timeoutMs);
    });
    const chunks: Uint8Array[] = [];
    let total = 0;

    while (true) {
      const next = await Promise.race([reader.read(), timeoutPromise]);
      if (next === timeoutToken) {
        void reader.cancel("webhook body read deadline exceeded").catch(() => undefined);
        return { ok: false, tooLarge: false, timedOut: true };
      }
      const { done, value } = next;
      if (done) break;
      if (!(value instanceof Uint8Array)) return { ok: false, tooLarge: false };
      total += value.byteLength;
      if (total > WEBHOOK_MAX_BODY_BYTES) {
        try {
          await reader.cancel("webhook body exceeds 64 KB");
        } catch {
          // The size limit remains enforced even if the producer refuses cancellation.
        }
        return { ok: false, tooLarge: true };
      }
      chunks.push(value);
    }

    const body = new Uint8Array(total);
    let offset = 0;
    for (const chunk of chunks) {
      body.set(chunk, offset);
      offset += chunk.byteLength;
    }
    return { ok: true, body };
  } catch {
    return { ok: false, tooLarge: false };
  } finally {
    if (timeout !== undefined) clearTimeout(timeout);
    try {
      reader?.releaseLock();
    } catch {
      // A failed/cancelled stream may already have released its reader.
    }
  }
}

function signedBytes(timestamp: string, accountId: string, rawBody: Uint8Array): Uint8Array {
  const prefix = new TextEncoder().encode(`${timestamp}.${accountId}.`);
  const result = new Uint8Array(prefix.byteLength + rawBody.byteLength);
  result.set(prefix, 0);
  result.set(rawBody, prefix.byteLength);
  return result;
}

/**
 * Authenticate the internal web_chat webhook before any parsing or persistence.
 * No tenant identifier is accepted from the request; tenant ownership comes only
 * from the active provider-account binding returned by the persistence layer.
 */
export async function authenticateWebChatWebhook(
  request: Request,
  deps: WebhookAuthenticationDependencies
): Promise<WebhookAuthenticationResult> {
  if (request.method !== "POST") return failure(405, "METHOD_NOT_ALLOWED");

  const timeoutMs = deps.bodyReadTimeoutMs ?? WEBHOOK_BODY_READ_TIMEOUT_MS;
  if (!Number.isFinite(timeoutMs) || timeoutMs <= 0 || timeoutMs > 60_000) {
    return failure(500, "INVALID_SERVER_CONFIGURATION");
  }

  const accountId = request.headers.get(WEBHOOK_HEADERS.providerAccountId);
  const timestampHeader = request.headers.get(WEBHOOK_HEADERS.timestamp);
  const signature = parseSignature(request.headers.get(WEBHOOK_HEADERS.signature));

  if (
    accountId === null ||
    !WEBHOOK_ACCOUNT_ID_RE.test(accountId) ||
    timestampHeader === null ||
    signature === null
  ) {
    return failure(401, signature === null ? "INVALID_SIGNATURE_ENCODING" : "MISSING_OR_INVALID_HEADERS");
  }

  const timestampSeconds = parseTimestamp(timestampHeader);
  if (timestampSeconds === null) return failure(401, "INVALID_TIMESTAMP");

  let nowMs: number;
  try {
    nowMs = (deps.now ?? Date.now)();
  } catch {
    return failure(500, "CLOCK_UNAVAILABLE");
  }
  if (!Number.isFinite(nowMs) || nowMs < 0) return failure(500, "CLOCK_UNAVAILABLE");
  const nowSeconds = Math.floor(nowMs / 1000);
  if (Math.abs(nowSeconds - timestampSeconds) > WEBHOOK_CLOCK_SKEW_SECONDS) {
    return failure(401, "STALE_TIMESTAMP");
  }

  const bodyResult = await readBodyBounded(request, timeoutMs);
  if (!bodyResult.ok) {
    if (bodyResult.tooLarge) return failure(413, "BODY_TOO_LARGE");
    if (bodyResult.timedOut) return failure(408, "BODY_READ_TIMEOUT");
    return failure(400, "BODY_READ_FAILED");
  }

  let secretResult:
    | { status: "active"; tenantId: string; secretsEncrypted: string[] }
    | { status: "not_found" }
    | { status: "inactive" }
    | { status: "missing_secrets" };
  try {
    secretResult = await deps.store.withTransaction((tx) =>
      tx.getProviderAccountVerificationSecrets({
        providerName: WEB_CHAT_PROVIDER_NAME,
        providerAccountId: accountId,
      })
    );
  } catch {
    return failure(500, "SECRETS_UNAVAILABLE");
  }

  if (secretResult.status === "not_found") return failure(403, "ACCOUNT_NOT_FOUND");
  if (secretResult.status === "inactive") return failure(403, "ACCOUNT_INACTIVE");
  if (secretResult.status === "missing_secrets") return failure(500, "SECRETS_UNAVAILABLE");
  if (
    typeof secretResult.tenantId !== "string" ||
    !secretResult.tenantId.trim() ||
    !Array.isArray(secretResult.secretsEncrypted) ||
    secretResult.secretsEncrypted.length === 0 ||
    secretResult.secretsEncrypted.some((secret) => typeof secret !== "string" || !secret.trim())
  ) {
    return failure(500, "SECRETS_UNAVAILABLE");
  }

  const message = signedBytes(timestampHeader, accountId, bodyResult.body);
  let matched = false;
  try {
    // Decrypt every active rotation secret and compare every digest. A broken
    // secret in the active set fails closed rather than silently shrinking trust.
    for (const encryptedSecret of secretResult.secretsEncrypted) {
      const plaintextSecret = await deps.decryptSecret(encryptedSecret);
      if (typeof plaintextSecret !== "string" || plaintextSecret.length === 0) {
        return failure(500, "SECRET_DECRYPTION_FAILED");
      }
      const expected = createHmac("sha256", Buffer.from(plaintextSecret, "utf8")).update(message).digest();
      const equal = timingSafeEqual(expected, Buffer.from(signature));
      matched = matched || equal;
    }
  } catch {
    return failure(500, "SECRET_DECRYPTION_FAILED");
  }

  if (!matched) return failure(401, "SIGNATURE_INVALID");

  return {
    ok: true,
    providerName: WEB_CHAT_PROVIDER_NAME,
    providerAccountId: accountId,
    tenantId: secretResult.tenantId,
    timestampSeconds,
    rawBody: bodyResult.body,
  };
}

// ---------------------------------------------------------------------------
// Stage 3D-4B-2: Tenant routing & conversation binding (no persistence / STOP)
// ---------------------------------------------------------------------------

export interface ResolveWebhookRoutingDeps {
  store: ConversationStore;
  /**
   * Authoritative lookup from verified `(tenantId, providerName, providerAccountId, providerConversationId)`
   * to an existing internal `conversationId`, or `null` if unknown.
   * Must never auto-create or reassign conversations.
   */
  resolveConversationId: (params: {
    tenantId: string;
    providerName: string;
    providerAccountId: string;
    providerConversationId: string;
  }) => Promise<string | null>;
}

export interface WebhookRoutingSuccess {
  ok: true;
  providerName: string;
  providerAccountId: string;
  tenantId: string;
  providerConversationId: string;
  conversationId: string;
}

export interface WebhookRoutingFailure {
  ok: false;
  status: 400 | 403 | 404 | 500;
  errorCode:
    | "INVALID_CONVERSATION_ID"
    | "ACCOUNT_NOT_FOUND"
    | "ACCOUNT_INACTIVE"
    | "TENANT_MISMATCH"
    | "CONVERSATION_NOT_FOUND"
    | "ROUTING_ERROR";
}

export type WebhookRoutingResult = WebhookRoutingSuccess | WebhookRoutingFailure;

/**
 * Provider conversation identifiers are opaque, but must be safe bounded strings.
 * Keep the original value (do not normalize it) because it is part of the provider's
 * identity namespace. The 256-byte ceiling is an application resource bound, not a
 * provider-specific alphabet assumption.
 */
export const WEBHOOK_PROVIDER_CONVERSATION_ID_MAX_BYTES = 256;

function isWellFormedUnicode(value: string): boolean {
  for (let i = 0; i < value.length; i += 1) {
    const unit = value.charCodeAt(i);
    if (unit >= 0xd800 && unit <= 0xdbff) {
      const next = value.charCodeAt(i + 1);
      if (!(next >= 0xdc00 && next <= 0xdfff)) return false;
      i += 1;
    } else if (unit >= 0xdc00 && unit <= 0xdfff) {
      return false;
    }
  }
  return true;
}

function isValidProviderConversationId(value: unknown): value is string {
  if (typeof value !== "string" || value.length === 0) return false;
  if (value.trim() !== value || !isWellFormedUnicode(value)) return false;
  // Reject C0/C1 controls, including NUL, CR, LF and DEL. Other Unicode is
  // retained because provider identifiers are opaque and may be non-ASCII.
  if (/[\u0000-\u001f\u007f-\u009f]/u.test(value)) return false;
  return new TextEncoder().encode(value).byteLength <= WEBHOOK_PROVIDER_CONVERSATION_ID_MAX_BYTES;
}

export async function resolveWebhookTenantAndConversation(
  auth: {
    providerName: string;
    providerAccountId: string;
    tenantId: string;
  },
  providerConversationId: string,
  deps: ResolveWebhookRoutingDeps
): Promise<WebhookRoutingResult> {
  if (
    auth.providerName !== WEB_CHAT_PROVIDER_NAME ||
    !WEBHOOK_ACCOUNT_ID_RE.test(auth.providerAccountId) ||
    typeof auth.tenantId !== "string" ||
    !auth.tenantId.trim() ||
    !isValidProviderConversationId(providerConversationId)
  ) {
    return { ok: false, status: 400, errorCode: "INVALID_CONVERSATION_ID" };
  }

  try {
    // Resolve the provider's opaque conversation mapping outside the DB transaction.
    // This port may call another service; never hold database locks across that I/O.
    const conversationId = await deps.resolveConversationId({
      tenantId: auth.tenantId,
      providerName: auth.providerName,
      providerAccountId: auth.providerAccountId,
      providerConversationId,
    });
    if (
      typeof conversationId !== "string" ||
      !conversationId.trim() ||
      conversationId.trim() !== conversationId
    ) {
      return { ok: false, status: 404, errorCode: "CONVERSATION_NOT_FOUND" };
    }

    // This is a routing-time snapshot/recheck, not the final authorization boundary.
    // Stage 4B-3 MUST recheck active binding in the same transaction that persists
    // the inbox/message/receipt; otherwise disablement can race after this transaction.
    return await deps.store.withTransaction(async (tx) => {
      const binding = await tx.getProviderAccountBinding({
        providerName: auth.providerName,
        providerAccountId: auth.providerAccountId,
      });
      if (!binding) {
        return { ok: false, status: 403, errorCode: "ACCOUNT_NOT_FOUND" } as const;
      }
      if (!binding.active) {
        return { ok: false, status: 403, errorCode: "ACCOUNT_INACTIVE" } as const;
      }
      if (
        binding.tenant_id !== auth.tenantId ||
        binding.provider_name !== auth.providerName
      ) {
        return { ok: false, status: 403, errorCode: "TENANT_MISMATCH" } as const;
      }

      const conv = await tx.loadConversation(binding.tenant_id, conversationId);
      if (!conv || conv.tenant_id !== binding.tenant_id) {
        return { ok: false, status: 404, errorCode: "CONVERSATION_NOT_FOUND" } as const;
      }

      return {
        ok: true,
        providerName: auth.providerName,
        providerAccountId: auth.providerAccountId,
        tenantId: binding.tenant_id,
        providerConversationId,
        conversationId: conv.id,
      } as const;
    });
  } catch {
    return { ok: false, status: 500, errorCode: "ROUTING_ERROR" };
  }
}

// ---------------------------------------------------------------------------
// Stage 3D-4B-3: Inbound event persistence & synchronous STOP withdrawal
// ---------------------------------------------------------------------------

export const CANONICAL_EMPTY_OPTOUT_SHA256 =
  "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a"; // sha256("{}")

export interface EncryptPayloadContext {
  tenantId: string;
  table: "inbox_events" | "messages";
  column: "event_payload_encrypted" | "raw_text_encrypted";
  recordId: string;
}

export interface PersistInboundWebhookDeps {
  store: ConversationStore;
  encryptPayload: (
    plaintext: string,
    context?: EncryptPayloadContext
  ) => Promise<string> | string;
  /** Pre-encrypted canonical empty `{}` payload for explicit STOP opt_out operations. */
  optOutEmptyPayloadEncrypted: string;
  /** Must equal `sha256("{}")` (`CANONICAL_EMPTY_OPTOUT_SHA256`). */
  optOutEmptyPayloadHash?: string;
}

export interface InboundWebhookEventInput {
  inboxEventId: string;
  canonicalEventId: string;
  messageId: string;
  providerMessageId: string;
  plaintext: string;
  stopClassification: "none" | "explicit_stop" | "ambiguous_stop";
  timelineEventId?: string;
}

export type PersistInboundWebhookResult =
  | {
      ok: true;
      status: 200;
      outcome: "ingested";
      conversationState: string;
      optOutOperationId: string | null;
      cancelledReminderIds: string[];
      cancelledOutboundMessageIds: string[];
      suppressedInFlightMessageIds: string[];
    }
  | {
      ok: true;
      status: 200;
      outcome: "duplicate_idempotent";
    }
  | {
      ok: false;
      status: 409;
      errorCode: "INTEGRITY_CONFLICT" | "ROUTING_CONFLICT";
      conflictId?: string;
    }
  | {
      ok: false;
      status: 403 | 500;
      errorCode: "ACCOUNT_REJECTED" | "PERSISTENCE_ERROR";
    };

/**
 * Deterministic canonical semantic fingerprint (SHA-256).
 * Excludes non-semantic delivery metadata (retry counters, arrival timestamps, headers).
 */
export function computeInboundSemanticPayloadHash(params: {
  tenantId: string;
  providerName: string;
  providerAccountId: string;
  providerConversationId: string;
  canonicalEventId: string;
  providerMessageId: string;
  plaintext: string;
}): string {
  const canonical = JSON.stringify([
    params.tenantId,
    params.providerName,
    params.providerAccountId,
    params.providerConversationId,
    params.canonicalEventId,
    params.providerMessageId,
    params.plaintext,
  ]);
  return createHash("sha256").update(canonical, "utf8").digest("hex");
}

function isAccountBindingRejection(error: unknown): boolean {
  // The frozen persistence contract currently exposes these two account-binding
  // failures as PersistenceInvariantError (there is no dedicated error code).
  // Match the exact contract messages, not a broad regex over arbitrary errors.
  if (!(error instanceof PersistenceInvariantError)) return false;
  return (
    error.message ===
      "Provider account binding not found or tenant/provider mismatch" ||
    error.message === "Provider account binding is inactive"
  );
}

export async function persistInboundWebhookEvent(
  routing: WebhookRoutingSuccess,
  event: InboundWebhookEventInput,
  deps: PersistInboundWebhookDeps
): Promise<PersistInboundWebhookResult> {
  // Explicit STOP must always use the canonical empty payload hash. Validate
  // configuration before encryption or opening a transaction; never allow a
  // caller-provided value to weaken the frozen persistence invariant.
  if (event.stopClassification === "explicit_stop") {
    const configuredHash =
      deps.optOutEmptyPayloadHash ?? CANONICAL_EMPTY_OPTOUT_SHA256;
    if (
      configuredHash !== CANONICAL_EMPTY_OPTOUT_SHA256 ||
      typeof deps.optOutEmptyPayloadEncrypted !== "string" ||
      deps.optOutEmptyPayloadEncrypted.trim().length === 0
    ) {
      return { ok: false, status: 500, errorCode: "PERSISTENCE_ERROR" };
    }
  }

  // Encrypt and hash OUTSIDE the database transaction (never hold DB locks during crypto I/O)
  let eventPayloadEncrypted: string;
  let rawTextEncrypted: string;
  try {
    rawTextEncrypted = await deps.encryptPayload(event.plaintext, {
      tenantId: routing.tenantId,
      table: "messages",
      column: "raw_text_encrypted",
      recordId: event.messageId,
    });
    eventPayloadEncrypted = await deps.encryptPayload(
      JSON.stringify({
        canonicalEventId: event.canonicalEventId,
        providerMessageId: event.providerMessageId,
        providerConversationId: routing.providerConversationId,
        plaintext: event.plaintext,
      }),
      {
        tenantId: routing.tenantId,
        table: "inbox_events",
        column: "event_payload_encrypted",
        recordId: event.inboxEventId,
      }
    );
  } catch {
    return { ok: false, status: 500, errorCode: "PERSISTENCE_ERROR" };
  }

  const payloadHash = computeInboundSemanticPayloadHash({
    tenantId: routing.tenantId,
    providerName: routing.providerName,
    providerAccountId: routing.providerAccountId,
    providerConversationId: routing.providerConversationId,
    canonicalEventId: event.canonicalEventId,
    providerMessageId: event.providerMessageId,
    plaintext: event.plaintext,
  });

  try {
    // `ingestInboundMessageWithControlAtomic()` revalidates the active provider-account binding
    // and tenant/provider ownership INSIDE the same transaction that persists the event and
    // executes synchronous STOP / ambiguous STOP withdrawal.
    const txRes = await deps.store.withTransaction((tx) =>
      tx.ingestInboundMessageWithControlAtomic({
        tenantId: routing.tenantId,
        conversationId: routing.conversationId,
        providerName: routing.providerName,
        providerAccountId: routing.providerAccountId,
        providerConversationId: routing.providerConversationId,
        inboxEventId: event.inboxEventId,
        canonicalEventId: event.canonicalEventId,
        payloadHash,
        eventPayloadEncrypted,
        messageId: event.messageId,
        providerMessageId: event.providerMessageId,
        rawTextEncrypted,
        stopClassification: event.stopClassification,
        optOutEmptyPayloadEncrypted:
          event.stopClassification === "explicit_stop"
            ? deps.optOutEmptyPayloadEncrypted
            : undefined,
        optOutEmptyPayloadHash:
          event.stopClassification === "explicit_stop"
            ? CANONICAL_EMPTY_OPTOUT_SHA256
            : undefined,
        timelineEventId: event.timelineEventId,
      })
    );

    if (txRes.outcome === "duplicate_idempotent") {
      return { ok: true, status: 200, outcome: "duplicate_idempotent" };
    }
    if (txRes.outcome === "integrity_conflict") {
      return {
        ok: false,
        status: 409,
        errorCode: "INTEGRITY_CONFLICT",
        conflictId: txRes.conflict.id,
      };
    }
    return {
      ok: true,
      status: 200,
      outcome: "ingested",
      conversationState: txRes.conversation.state,
      optOutOperationId: txRes.optOutOperationId,
      cancelledReminderIds: txRes.cancelledReminderIds,
      cancelledOutboundMessageIds: txRes.cancelledOutboundMessageIds,
      suppressedInFlightMessageIds: txRes.suppressedInFlightMessageIds,
    };
  } catch (err) {
    if (err instanceof ConversationRoutingConflictError) {
      return { ok: false, status: 409, errorCode: "ROUTING_CONFLICT" };
    }
    if (isAccountBindingRejection(err)) {
      return { ok: false, status: 403, errorCode: "ACCOUNT_REJECTED" };
    }
    return { ok: false, status: 500, errorCode: "PERSISTENCE_ERROR" };
  }
}

// ---------------------------------------------------------------------------
// Stage 3D-4B-4: End-to-end deterministic web-chat webhook handler (no LLM)
// ---------------------------------------------------------------------------

export interface HandleInboundWebChatWebhookDeps
  extends WebhookAuthenticationDependencies,
    ResolveWebhookRoutingDeps,
    PersistInboundWebhookDeps {}

export interface HandleInboundWebChatWebhookResult {
  status: number;
  body: Record<string, unknown>;
}

const UTF8_FATAL_DECODER = new TextDecoder("utf-8", { fatal: true });

function mapStopClassification(
  plaintext: string
): "none" | "explicit_stop" | "ambiguous_stop" {
  const normalized = plaintext.trim().replace(/\s+/g, " ");
  const intent = classifyStopIntent(normalized);
  if (intent === "opt_out") return "explicit_stop";
  if (intent === "ambiguous") return "ambiguous_stop";
  return "none";
}

function isNonEmptyString(value: unknown): value is string {
  return typeof value === "string" && value.trim().length > 0;
}

/** Rejects unpaired UTF-16 surrogates (e.g. JSON-escaped `\uD800`) that collapse during UTF-8 encoding. */
function hasUnpairedSurrogate(value: string): boolean {
  for (let i = 0; i < value.length; i += 1) {
    const code = value.charCodeAt(i);
    if (code >= 0xd800 && code <= 0xdbff) {
      const next = i + 1 < value.length ? value.charCodeAt(i + 1) : 0;
      if (next >= 0xdc00 && next <= 0xdfff) {
        i += 1;
      } else {
        return true;
      }
    } else if (code >= 0xdc00 && code <= 0xdfff) {
      return true;
    }
  }
  return false;
}

/**
 * Pure, framework-agnostic end-to-end inbound web-chat webhook handler.
 *
 * Strict execution order:
 *   1. authenticateWebChatWebhook() (4B-1) — reads & verifies raw bytes
 *   2. Fatal UTF-8 decode + strict JSON parse & shape validation (ignores body tenant_id)
 *   3. resolveWebhookTenantAndConversation() (4B-2) — external resolver outside DB tx
 *   4. Deterministic classifyStopIntent() from ./rules (zero LLM calls)
 *   5. persistInboundWebhookEvent() (4B-3) — revalidates active binding + atomic STOP inside tx
 *   6. Safe HTTP status/body returned only after persistence commits
 */
export async function handleInboundWebChatWebhook(
  request: Request,
  deps: HandleInboundWebChatWebhookDeps
): Promise<HandleInboundWebChatWebhookResult> {
  // 1. Authenticate raw bytes
  const auth = await authenticateWebChatWebhook(request, deps);
  if (!auth.ok) {
    return { status: auth.httpStatus, body: { errorCode: auth.code } };
  }

  // 2. Fatal UTF-8 decode + strict JSON parse & shape validation
  let rawText: string;
  try {
    rawText = UTF8_FATAL_DECODER.decode(auth.rawBody);
  } catch {
    return { status: 400, body: { errorCode: "INVALID_UTF8" } };
  }

  let parsed: unknown;
  try {
    parsed = JSON.parse(rawText);
  } catch {
    return { status: 400, body: { errorCode: "INVALID_JSON" } };
  }

  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
    return { status: 400, body: { errorCode: "INVALID_EVENT" } };
  }

  const obj = parsed as Record<string, unknown>;
  const providerConversationId = obj.providerConversationId;
  const inboxEventId = obj.inboxEventId;
  const canonicalEventId = obj.canonicalEventId;
  const messageId = obj.messageId;
  const providerMessageId = obj.providerMessageId;
  const plaintext = obj.text;
  const timelineEventId = obj.timelineEventId;

  if (
    !isNonEmptyString(providerConversationId) ||
    !isNonEmptyString(inboxEventId) ||
    !isNonEmptyString(canonicalEventId) ||
    !isNonEmptyString(messageId) ||
    !isNonEmptyString(providerMessageId) ||
    typeof plaintext !== "string" ||
    !plaintext.trim() ||
    hasUnpairedSurrogate(plaintext) ||
    (timelineEventId !== undefined && !isNonEmptyString(timelineEventId))
  ) {
    return { status: 400, body: { errorCode: "INVALID_EVENT" } };
  }

  // 3. Resolve tenant & conversation (4B-2; ignores any body tenant_id / tenantId)
  const routing = await resolveWebhookTenantAndConversation(
    auth,
    providerConversationId,
    deps
  );
  if (!routing.ok) {
    return { status: routing.status, body: { errorCode: routing.errorCode } };
  }

  // 4. Deterministic STOP classification (zero LLM calls)
  const stopClassification = mapStopClassification(plaintext);

  // 5. Persist atomically with active account recheck & synchronous STOP withdrawal (4B-3)
  const persisted = await persistInboundWebhookEvent(
    routing,
    {
      inboxEventId,
      canonicalEventId,
      messageId,
      providerMessageId,
      plaintext,
      stopClassification,
      timelineEventId,
    },
    deps
  );

  // 6. Safe HTTP response (returned strictly after persistence completes)
  if (!persisted.ok) {
    const body: Record<string, unknown> = { errorCode: persisted.errorCode };
    if (persisted.errorCode === "INTEGRITY_CONFLICT" && persisted.conflictId) {
      body.conflictId = persisted.conflictId;
    }
    return { status: persisted.status, body };
  }

  if (persisted.outcome === "duplicate_idempotent") {
    return { status: 200, body: { outcome: "duplicate_idempotent" } };
  }

  return {
    status: 200,
    body: {
      outcome: "ingested",
      conversationState: persisted.conversationState,
      optOutOperationId: persisted.optOutOperationId,
      cancelledReminderIds: persisted.cancelledReminderIds,
      cancelledOutboundMessageIds: persisted.cancelledOutboundMessageIds,
      suppressedInFlightMessageIds: persisted.suppressedInFlightMessageIds,
    },
  };
}
