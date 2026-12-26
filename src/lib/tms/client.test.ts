import assert from "node:assert/strict";
import * as nodeModule from "node:module";
import { afterEach, beforeEach, describe, it } from "node:test";

type ResolveHook = (
  specifier: string,
  context: unknown,
  nextResolve: (specifier: string, context: unknown) => unknown
) => unknown;

const registerHooks = (
  nodeModule as unknown as {
    registerHooks?: (hooks: { resolve: ResolveHook }) => void;
  }
).registerHooks;

if (registerHooks) {
  registerHooks({
    resolve(specifier, context, nextResolve) {
      if (specifier === "@/lib/config/env") {
        return nextResolve(
          new URL("../config/env.ts", import.meta.url).href,
          context
        );
      }
      return nextResolve(specifier, context);
    },
  });
}

const clientModulePath = "./client.ts";
const { TmsClient } = (await import(
  clientModulePath
)) as typeof import("./client");

interface CapturedRequest {
  url: string;
  method: string;
  headers: Record<string, string>;
  body: string | undefined;
}

const BASE_URL = "https://tms.example.test";
const API_KEY = "test-api-key";
const originalFetch = globalThis.fetch;

let captured: CapturedRequest[] = [];
let mockResponses: Array<() => Response> = [];

function enqueueJsonResponse(status: number, body: unknown, headers?: Record<string, string>): void {
  mockResponses.push(() =>
    new Response(JSON.stringify(body), {
      status,
      headers: { "Content-Type": "application/json", ...headers },
    })
  );
}

beforeEach(() => {
  captured = [];
  mockResponses = [];
  globalThis.fetch = (async (input: string | URL | Request, init?: RequestInit) => {
    const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
    const rawHeaders = init?.headers;
    const headers: Record<string, string> = {};
    if (rawHeaders instanceof Headers) {
      rawHeaders.forEach((value, key) => {
        headers[key] = value;
      });
    } else if (Array.isArray(rawHeaders)) {
      for (const [key, value] of rawHeaders) {
        headers[key] = value;
      }
    } else if (rawHeaders) {
      Object.assign(headers, rawHeaders);
    }

    captured.push({
      url,
      method: init?.method ?? "GET",
      headers,
      body: typeof init?.body === "string" ? init.body : undefined,
    });

    const next = mockResponses.shift();
    if (!next) {
      return new Response("{}", {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    }
    return next();
  }) as typeof fetch;
});

afterEach(() => {
  globalThis.fetch = originalFetch;
});

describe("TmsClient endpoint contract", () => {
  const client = new TmsClient({
    baseUrl: BASE_URL,
    apiKey: API_KEY,
    maxRetries: 2,
    timeoutMs: 2_000,
  });

  const awb = "AWB/123 456";
  const encodedAwb = encodeURIComponent(awb);
  const pincode = "560 001";
  const encodedPincode = encodeURIComponent(pincode);

  it("1. GET /v1/ndr?awb={awb}", async () => {
    enqueueJsonResponse(200, { data: [] });
    await client.getNdrByAwb(awb);
    assert.equal(captured.length, 1);
    assert.equal(captured[0].method, "GET");
    assert.equal(captured[0].url, `${BASE_URL}/v1/ndr?awb=${encodeURIComponent(awb).replace(/%20/g, "+")}`);
    assert.equal(captured[0].headers["Authorization"], `Bearer ${API_KEY}`);
    assert.equal(captured[0].headers["Accept"], "application/json");
    assert.equal(captured[0].body, undefined);
  });

  it("2. GET /v1/shipments/{awb}", async () => {
    enqueueJsonResponse(200, { awb });
    await client.getShipment(awb);
    assert.equal(captured.length, 1);
    assert.equal(captured[0].method, "GET");
    assert.equal(captured[0].url, `${BASE_URL}/v1/shipments/${encodedAwb}`);
    assert.equal(captured[0].headers["Authorization"], `Bearer ${API_KEY}`);
    assert.equal(captured[0].body, undefined);
  });

  it("3. POST /v1/shipments/{awb}/reattempt", async () => {
    const payload = { date: "2026-12-28", slot: "morning" };
    enqueueJsonResponse(200, { ok: true });
    await client.postReattempt(awb, payload, { idempotencyKey: "idem-reattempt-1" });
    assert.equal(captured[0].method, "POST");
    assert.equal(captured[0].url, `${BASE_URL}/v1/shipments/${encodedAwb}/reattempt`);
    assert.equal(captured[0].headers["Authorization"], `Bearer ${API_KEY}`);
    assert.equal(captured[0].headers["Idempotency-Key"], "idem-reattempt-1");
    assert.equal(captured[0].headers["Content-Type"], "application/json");
    assert.equal(captured[0].body, JSON.stringify(payload));
  });

  it("4. POST /v1/shipments/{awb}/address", async () => {
    const payload = { line1: "12 MG Road", landmark: "Metro", pincode: "560001" };
    enqueueJsonResponse(200, { ok: true });
    await client.postAddressUpdate(awb, payload, { idempotencyKey: "idem-address-1" });
    assert.equal(captured[0].method, "POST");
    assert.equal(captured[0].url, `${BASE_URL}/v1/shipments/${encodedAwb}/address`);
    assert.equal(captured[0].headers["Idempotency-Key"], "idem-address-1");
    assert.equal(captured[0].body, JSON.stringify(payload));
  });

  it("5. POST /v1/shipments/{awb}/payment-mode", async () => {
    const payload = { payment_mode: "prepaid" };
    enqueueJsonResponse(200, { ok: true });
    await client.postPaymentMode(awb, payload, { idempotencyKey: "idem-pay-1" });
    assert.equal(captured[0].method, "POST");
    assert.equal(captured[0].url, `${BASE_URL}/v1/shipments/${encodedAwb}/payment-mode`);
    assert.equal(captured[0].headers["Idempotency-Key"], "idem-pay-1");
    assert.equal(captured[0].body, JSON.stringify(payload));
  });

  it("6. POST /v1/shipments/{awb}/rto", async () => {
    const payload = { reason: "customer_refused" };
    enqueueJsonResponse(200, { ok: true });
    await client.postRto(awb, payload, { idempotencyKey: "idem-rto-1" });
    assert.equal(captured[0].method, "POST");
    assert.equal(captured[0].url, `${BASE_URL}/v1/shipments/${encodedAwb}/rto`);
    assert.equal(captured[0].headers["Idempotency-Key"], "idem-rto-1");
    assert.equal(captured[0].body, JSON.stringify(payload));
  });

  it("7. POST /v1/shipments/{awb}/opt-out", async () => {
    const payload = { reason: "STOP" };
    enqueueJsonResponse(200, { ok: true });
    await client.postOptOut(awb, payload, { idempotencyKey: "idem-optout-1" });
    assert.equal(captured[0].method, "POST");
    assert.equal(captured[0].url, `${BASE_URL}/v1/shipments/${encodedAwb}/opt-out`);
    assert.equal(captured[0].headers["Idempotency-Key"], "idem-optout-1");
    assert.equal(captured[0].body, JSON.stringify(payload));
  });

  it("8. GET /v1/pincodes/{pincode}", async () => {
    enqueueJsonResponse(200, { serviceable: true });
    await client.checkPincodeServiceability(pincode);
    assert.equal(captured[0].method, "GET");
    assert.equal(captured[0].url, `${BASE_URL}/v1/pincodes/${encodedPincode}`);
    assert.equal(captured[0].headers["Authorization"], `Bearer ${API_KEY}`);
  });

  it("9. POST /v1/webhooks", async () => {
    const payload = { url: "https://app.example.test/api/webhooks/tms" };
    enqueueJsonResponse(200, { ok: true });
    await client.registerWebhook(payload, { idempotencyKey: "idem-webhook-1" });
    assert.equal(captured[0].method, "POST");
    assert.equal(captured[0].url, `${BASE_URL}/v1/webhooks`);
    assert.equal(captured[0].headers["Idempotency-Key"], "idem-webhook-1");
    assert.equal(captured[0].body, JSON.stringify(payload));
  });

  it("10. POST /v1/sandbox/ndr", async () => {
    const payload = { reason_code: "CUSTOMER_UNAVAILABLE" };
    enqueueJsonResponse(200, { ok: true });
    await client.createSandboxNdr(payload, { idempotencyKey: "idem-sandbox-1" });
    assert.equal(captured[0].method, "POST");
    assert.equal(captured[0].url, `${BASE_URL}/v1/sandbox/ndr`);
    assert.equal(captured[0].headers["Idempotency-Key"], "idem-sandbox-1");
    assert.equal(captured[0].body, JSON.stringify(payload));
  });

  it("rejects writes without an Idempotency-Key", async () => {
    await assert.rejects(
      () => client.postReattempt("AWB1", { slot: "morning" }, { idempotencyKey: "   " }),
      /Idempotency-Key/
    );
    assert.equal(captured.length, 0);
  });

  it("reuses exact Idempotency-Key and body across 5xx retries", async () => {
    const payload = { date: "2026-12-28", slot: "afternoon" };
    enqueueJsonResponse(500, { error: { code: "INTERNAL", message: "boom" } });
    enqueueJsonResponse(200, { ok: true });

    await client.postReattempt("AWB1", payload, { idempotencyKey: "idem-retry-1" });
    assert.equal(captured.length, 2);
    assert.equal(captured[0].headers["Idempotency-Key"], "idem-retry-1");
    assert.equal(captured[1].headers["Idempotency-Key"], "idem-retry-1");
    assert.equal(captured[0].body, JSON.stringify(payload));
    assert.equal(captured[1].body, JSON.stringify(payload));
  });

  it("paginates listAllNdrs using next_page", async () => {
    enqueueJsonResponse(200, {
      data: [{ ndr_id: "NDR-1", awb: "AWB-1" }],
      page: 1,
      per_page: 50,
      total: 2,
      next_page: 2,
    });
    enqueueJsonResponse(200, {
      data: [{ ndr_id: "NDR-2", awb: "AWB-2" }],
      page: 2,
      per_page: 50,
      total: 2,
      next_page: null,
    });

    const results = await client.listAllNdrs({ status: "open" });
    assert.equal(results.length, 2);
    assert.equal(captured.length, 2);
    assert.equal(captured[0].url, `${BASE_URL}/v1/ndr?status=open&page=1&per_page=50`);
    assert.equal(captured[1].url, `${BASE_URL}/v1/ndr?status=open&page=2&per_page=50`);
  });
});
