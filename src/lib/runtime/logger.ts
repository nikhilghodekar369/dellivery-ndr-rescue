/**
 * Safe structured error logging and error-code classification.
 *
 * Strictly allowlists non-PII, non-secret metadata only.
 * Never logs raw error messages, stack traces, credentials, headers,
 * cookies, plaintext customer messages, or decrypted payloads.
 */

export type SafeErrorCode =
  | "EVAL_CONFIG_ERROR"
  | "EVAL_TMS_ERROR"
  | "EVAL_DB_ERROR"
  | "EVAL_LLM_ERROR"
  | "EVAL_INVARIANT_ERROR"
  | "EVAL_UNEXPECTED_ERROR"
  | "OPS_CONFIG_ERROR"
  | "OPS_DB_ERROR"
  | "OPS_TAKEOVER_ERROR"
  | "OPS_CASE_DETAIL_ERROR";

export interface SafeErrorLogEntry {
  level: "error";
  ts: string;
  scope: string;
  code: SafeErrorCode;
  status: number;
  errorName: string;
  pgCode?: string;
  httpStatus?: number;
  conversationId?: string;
  operationId?: string;
}

const PG_CODE_RE = /^[0-9A-Z]{5}$/;
const SAFE_ID_RE = /^[A-Za-z0-9._:-]{1,128}$/;
const ALLOWED_ERROR_NAMES = new Set<string>([
  "Error",
  "TypeError",
  "RangeError",
  "SyntaxError",
  "ReferenceError",
  "URIError",
  "AbortError",
  "TimeoutError",
  "TmsApiError",
  "ExtractorError",
  "PersistenceInvariantError",
  "PayloadIntegrityConflictError",
  "ConversationRoutingConflictError",
  "ConcurrencyConflictError",
  "UnknownError",
]);

function sanitizeId(value: string | undefined): string | undefined {
  if (!value || !SAFE_ID_RE.test(value)) return undefined;
  return value;
}

function extractPgCode(err: unknown): string | undefined {
  if (!err || typeof err !== "object") return undefined;
  const candidate = (err as { code?: unknown }).code;
  if (typeof candidate === "string" && PG_CODE_RE.test(candidate)) {
    return candidate;
  }
  return undefined;
}

function extractHttpStatus(err: unknown): number | undefined {
  if (!err || typeof err !== "object") return undefined;
  const candidate = (err as { status?: unknown }).status;
  if (typeof candidate === "number" && Number.isInteger(candidate) && candidate >= 100 && candidate <= 599) {
    return candidate;
  }
  return undefined;
}

export function classifySafeErrorCode(
  err: unknown,
  domain: "eval" | "ops"
): SafeErrorCode {
  const name = err instanceof Error ? err.name : "";
  const msg = err instanceof Error ? err.message : "";
  const pgCode = extractPgCode(err);

  if (
    msg.includes("Missing required environment variable") ||
    msg.includes("AEAD_") ||
    msg.includes("APP_ACTIVE_KEY_ID") ||
    msg.includes("APP_ENCRYPTION_KEYS") ||
    msg.includes("WORKER_POLL_INTERVAL_MS") ||
    msg.includes("PG_POOL_MAX") ||
    msg.includes("PG_STATEMENT_TIMEOUT_MS") ||
    msg.includes("DATABASE_URL")
  ) {
    return domain === "eval" ? "EVAL_CONFIG_ERROR" : "OPS_CONFIG_ERROR";
  }

  if (
    name === "PersistenceInvariantError" ||
    name === "PayloadIntegrityConflictError" ||
    name === "ConversationRoutingConflictError" ||
    name === "ConcurrencyConflictError"
  ) {
    return domain === "eval" ? "EVAL_INVARIANT_ERROR" : "OPS_TAKEOVER_ERROR";
  }

  if (name === "TmsApiError") {
    return "EVAL_TMS_ERROR";
  }

  if (
    pgCode ||
    msg.includes("ECONNREFUSED") ||
    msg.includes("Connection terminated") ||
    msg.includes("timeout expired")
  ) {
    return domain === "eval" ? "EVAL_DB_ERROR" : "OPS_DB_ERROR";
  }

  if (
    domain === "eval" &&
    (msg.includes("LLM") || msg.includes("OpenAI") || name === "ExtractorError")
  ) {
    return "EVAL_LLM_ERROR";
  }

  return domain === "eval" ? "EVAL_UNEXPECTED_ERROR" : "OPS_DB_ERROR";
}

export function logSafeError(params: {
  scope: string;
  code: SafeErrorCode;
  status: number;
  err?: unknown;
  conversationId?: string;
  operationId?: string;
}): SafeErrorLogEntry {
  const errorName =
    params.err instanceof Error && ALLOWED_ERROR_NAMES.has(params.err.name)
      ? params.err.name
      : "UnknownError";
  const entry: SafeErrorLogEntry = {
    level: "error",
    ts: new Date().toISOString(),
    scope: params.scope,
    code: params.code,
    status: params.status,
    errorName,
  };
  const pgCode = extractPgCode(params.err);
  if (pgCode) entry.pgCode = pgCode;
  const httpStatus = extractHttpStatus(params.err);
  if (httpStatus !== undefined) entry.httpStatus = httpStatus;
  const conversationId = sanitizeId(params.conversationId);
  if (conversationId) entry.conversationId = conversationId;
  const operationId = sanitizeId(params.operationId);
  if (operationId) entry.operationId = operationId;

  console.error(JSON.stringify(entry));
  return entry;
}
