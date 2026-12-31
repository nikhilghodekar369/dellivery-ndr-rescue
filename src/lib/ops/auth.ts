/**
 * Fail-closed, cookie-only operator authentication for M5 Ops APIs.
 * - Uses SEPARATE OPS_SESSION_SECRET for HMAC-SHA256 signing (never OPS_API_TOKEN).
 * - Rejects raw Bearer tokens on browser-facing Ops routes.
 * - Enforces SameSite=Strict, HttpOnly, Secure-in-production cookies.
 * - Provides Origin validation for state-changing requests and bounded login throttling.
 */

import crypto from "node:crypto";

export const OPS_SESSION_COOKIE = "dellivery_ops_session";
const DEFAULT_TTL_SECONDS = 8 * 60 * 60;
const THROTTLE_WINDOW_MS = 60_000;
const THROTTLE_MAX_FAILURES = 5;
const loginFailures = new Map<string, number[]>();

export type OpsAuthResult =
  | { ok: true; via: "cookie" }
  | { ok: false; status: 401 | 503; error: string };

export const NO_STORE_HEADERS = { "Cache-Control": "no-store" } as const;

function safeEqualUtf8(a: string, b: string): boolean {
  const bufA = Buffer.from(a, "utf8");
  const bufB = Buffer.from(b, "utf8");
  if (bufA.length !== bufB.length) return false;
  return crypto.timingSafeEqual(bufA, bufB);
}

function signPayload(payloadB64: string, sessionSecret: string): string {
  return crypto
    .createHmac("sha256", sessionSecret)
    .update(payloadB64, "utf8")
    .digest("hex");
}

export function createOpsSessionCookieValue(
  sessionSecret: string,
  nowMs = Date.now(),
  ttlSeconds = DEFAULT_TTL_SECONDS
): string {
  const payload = JSON.stringify({
    sub: "ops",
    iat: Math.floor(nowMs / 1000),
    exp: Math.floor(nowMs / 1000) + ttlSeconds,
  });
  const payloadB64 = Buffer.from(payload, "utf8").toString("base64url");
  const sig = signPayload(payloadB64, sessionSecret);
  return `${payloadB64}.${sig}`;
}

export function verifyOpsSessionCookieValue(
  cookieValue: string,
  sessionSecret: string,
  nowMs = Date.now()
): boolean {
  const dot = cookieValue.indexOf(".");
  if (dot <= 0) return false;
  const payloadB64 = cookieValue.slice(0, dot);
  const sig = cookieValue.slice(dot + 1);
  if (!payloadB64 || !sig) return false;

  const expectedSig = signPayload(payloadB64, sessionSecret);
  if (!safeEqualUtf8(sig, expectedSig)) return false;

  try {
    const parsed = JSON.parse(
      Buffer.from(payloadB64, "base64url").toString("utf8")
    ) as { sub?: unknown; exp?: unknown };
    if (parsed.sub !== "ops" || typeof parsed.exp !== "number") return false;
    return parsed.exp > Math.floor(nowMs / 1000);
  } catch {
    return false;
  }
}

function parseCookieHeader(header: string | null, name: string): string | null {
  if (!header) return null;
  for (const part of header.split(";")) {
    const idx = part.indexOf("=");
    if (idx <= 0) continue;
    const key = part.slice(0, idx).trim();
    if (key === name) return part.slice(idx + 1).trim();
  }
  return null;
}

/**
 * Cookie-only auth check for protected Ops API routes.
 * Raw Authorization: Bearer <OPS_API_TOKEN> is intentionally NOT accepted.
 */
export function requireOpsAuth(
  req: Request,
  opsApiToken: string | null,
  opsSessionSecret: string | null,
  nowMs = Date.now()
): OpsAuthResult {
  if (!opsApiToken?.trim() || !opsSessionSecret?.trim()) {
    return {
      ok: false,
      status: 503,
      error: "Operator authentication is not configured.",
    };
  }
  const cookieVal = parseCookieHeader(req.headers.get("cookie"), OPS_SESSION_COOKIE);
  if (cookieVal && verifyOpsSessionCookieValue(cookieVal, opsSessionSecret, nowMs)) {
    return { ok: true, via: "cookie" };
  }
  return { ok: false, status: 401, error: "Unauthorized" };
}

export function verifyOpsTokenCandidate(
  candidate: string,
  opsApiToken: string | null,
  opsSessionSecret: string | null
): { ok: true } | { ok: false; status: 401 | 503; error: string } {
  if (!opsApiToken?.trim() || !opsSessionSecret?.trim()) {
    return {
      ok: false,
      status: 503,
      error: "Operator authentication is not configured.",
    };
  }
  if (!candidate || !safeEqualUtf8(candidate.trim(), opsApiToken.trim())) {
    return { ok: false, status: 401, error: "Invalid credentials" };
  }
  return { ok: true };
}

export function validateSameOrigin(req: Request): boolean {
  const origin = req.headers.get("origin");
  if (!origin) {
    return process.env.NODE_ENV !== "production";
  }
  try {
    const originUrl = new URL(origin);
    const configuredPublicOrigin = process.env.APP_PUBLIC_ORIGIN?.trim();
    if (configuredPublicOrigin) {
      return originUrl.origin === new URL(configuredPublicOrigin).origin;
    }
    const reqUrl = new URL(req.url);
    if (originUrl.origin === reqUrl.origin) return true;
    const hostHeader =
      req.headers.get("x-forwarded-host")?.split(",")[0]?.trim() ||
      req.headers.get("host")?.trim();
    const protoHeader =
      req.headers.get("x-forwarded-proto")?.split(",")[0]?.trim() ||
      reqUrl.protocol.replace(":", "");
    if (hostHeader && originUrl.origin === `${protoHeader}://${hostHeader}`) {
      return true;
    }
    return false;
  } catch {
    return false;
  }
}

export function isLoginThrottled(clientKey: string, nowMs = Date.now()): boolean {
  const arr = (loginFailures.get(clientKey) ?? []).filter(
    (ts) => nowMs - ts < THROTTLE_WINDOW_MS
  );
  if (arr.length === 0) {
    loginFailures.delete(clientKey);
    return false;
  }
  loginFailures.set(clientKey, arr);
  return arr.length >= THROTTLE_MAX_FAILURES;
}

export function recordLoginFailure(clientKey: string, nowMs = Date.now()): void {
  const arr = (loginFailures.get(clientKey) ?? []).filter(
    (ts) => nowMs - ts < THROTTLE_WINDOW_MS
  );
  arr.push(nowMs);
  loginFailures.set(clientKey, arr);
}

export function clearLoginFailures(clientKey: string): void {
  loginFailures.delete(clientKey);
}
