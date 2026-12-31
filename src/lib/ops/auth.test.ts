import { describe, it } from "node:test";
import assert from "node:assert/strict";
import nodeModule from "node:module";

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
    const parentUrl = (context as { parentURL?: string }).parentURL ?? "";
    if (
      !parentUrl.includes("node_modules") &&
      specifier.startsWith("./") &&
      !specifier.endsWith(".ts") &&
      !specifier.endsWith(".js")
    ) {
      return nextResolve(`${specifier}.ts`, context);
    }
    return nextResolve(specifier, context);
  },
});

const {
  OPS_SESSION_COOKIE,
  clearLoginFailures,
  createOpsSessionCookieValue,
  isLoginThrottled,
  recordLoginFailure,
  requireOpsAuth,
  validateSameOrigin,
  verifyOpsSessionCookieValue,
  verifyOpsTokenCandidate,
} = await import("./auth");

describe("M5 fail-closed cookie-only operator authentication", () => {
  const apiToken = "ops-api-token-secret-12345";
  const sessionSecret = "ops-separate-session-secret-67890";

  it("fails closed with 503 when OPS_API_TOKEN or OPS_SESSION_SECRET is missing", () => {
    const req = new Request("http://localhost/api/ops/summary");
    assert.equal(requireOpsAuth(req, null, sessionSecret).ok, false);
    assert.equal(requireOpsAuth(req, apiToken, null).ok, false);
    assert.equal(verifyOpsTokenCandidate(apiToken, apiToken, null).ok, false);
    const res = requireOpsAuth(req, null, null);
    assert.equal(res.ok, false);
    if (!res.ok) assert.equal(res.status, 503);
  });

  it("rejects raw Authorization: Bearer token on browser-facing Ops routes", () => {
    const bearerReq = new Request("http://localhost/api/ops/summary", {
      headers: { authorization: `Bearer ${apiToken}` },
    });
    const res = requireOpsAuth(bearerReq, apiToken, sessionSecret);
    assert.equal(res.ok, false);
    if (!res.ok) assert.equal(res.status, 401);
  });

  it("accepts valid cookie signed with OPS_SESSION_SECRET and rejects tampering/expiry/wrong key", () => {
    const now = 1_700_000_000_000;
    const cookie = createOpsSessionCookieValue(sessionSecret, now, 60);
    assert.equal(verifyOpsSessionCookieValue(cookie, sessionSecret, now + 30_000), true);
    assert.equal(verifyOpsSessionCookieValue(cookie, sessionSecret, now + 61_000), false);
    assert.equal(verifyOpsSessionCookieValue(`${cookie}x`, sessionSecret, now + 1_000), false);
    assert.equal(verifyOpsSessionCookieValue(cookie, apiToken, now + 1_000), false);

    const req = new Request("http://localhost/api/ops/summary", {
      headers: { cookie: `${OPS_SESSION_COOKIE}=${cookie}` },
    });
    assert.deepEqual(requireOpsAuth(req, apiToken, sessionSecret, now + 10_000), {
      ok: true,
      via: "cookie",
    });
  });

  it("validates same-origin headers for CSRF protection", () => {
    assert.equal(
      validateSameOrigin(
        new Request("http://localhost:3000/api/ops/session", {
          method: "POST",
          headers: { origin: "http://localhost:3000" },
        })
      ),
      true
    );
    assert.equal(
      validateSameOrigin(
        new Request("http://localhost:3000/api/ops/session", {
          method: "POST",
          headers: { origin: "https://evil.example" },
        })
      ),
      false
    );
  });

  it("throttles repeated failed logins and resets on clear", () => {
    const key = "127.0.0.1-test";
    const now = 1_700_000_000_000;
    clearLoginFailures(key);
    for (let i = 0; i < 4; i++) {
      recordLoginFailure(key, now + i);
      assert.equal(isLoginThrottled(key, now + i), false);
    }
    recordLoginFailure(key, now + 5);
    assert.equal(isLoginThrottled(key, now + 5), true);
    clearLoginFailures(key);
    assert.equal(isLoginThrottled(key, now + 6), false);
  });

  it("enforces explicit APP_PUBLIC_ORIGIN when configured (matching, mismatched, malformed)", () => {
    const prev = process.env.APP_PUBLIC_ORIGIN;
    try {
      process.env.APP_PUBLIC_ORIGIN = "https://ops.example.com";
      // Matching configured origin passes even if x-forwarded-host differs
      assert.equal(
        validateSameOrigin(
          new Request("http://internal:3000/api/ops/session", {
            method: "POST",
            headers: {
              origin: "https://ops.example.com",
              "x-forwarded-host": "spoofed.example.com",
              "x-forwarded-proto": "https",
            },
          })
        ),
        true
      );
      // Mismatched origin rejected even if it matches spoofed x-forwarded-host
      assert.equal(
        validateSameOrigin(
          new Request("http://internal:3000/api/ops/session", {
            method: "POST",
            headers: {
              origin: "https://spoofed.example.com",
              "x-forwarded-host": "spoofed.example.com",
              "x-forwarded-proto": "https",
            },
          })
        ),
        false
      );
      // Malformed configured origin fails closed
      process.env.APP_PUBLIC_ORIGIN = "not-a-valid-url";
      assert.equal(
        validateSameOrigin(
          new Request("http://localhost:3000/api/ops/session", {
            method: "POST",
            headers: { origin: "http://localhost:3000" },
          })
        ),
        false
      );
    } finally {
      if (prev === undefined) delete process.env.APP_PUBLIC_ORIGIN;
      else process.env.APP_PUBLIC_ORIGIN = prev;
    }
  });
});
