#!/usr/bin/env node
/**
 * Stage 5C Part B — Wave 2 Controlled Live Sandbox Execution.
 *
 * Strictly executes ONLY the 3 approved Wave 2 AWBs:
 *   4. DLV72A4100006 -> rto (ambiguous blocked -> explicit refusal evidence -> YES -> POST)
 *   5. DLV72A4100007 -> opt_out (reattempt prompt -> STOP -> POST -> duplicate STOP idempotent)
 *   6. DLV72A4100001 -> controlled-proxy dropped-response reattempt (upstream 2xx dropped -> unknown -> GET-only recon -> 0 resend)
 *
 * Uses a deterministic stub LLM provider (zero paid LLM calls).
 * Never logs Authorization headers, API keys, or customer PII.
 */

import assert from "node:assert/strict";
import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import path from "node:path";
import { registerHooks } from "node:module";
import { pathToFileURL } from "node:url";

const REPO_ROOT = process.cwd();
registerHooks({
  resolve(specifier, context, nextResolve) {
    if (specifier.startsWith("@/")) {
      const target = path.join(REPO_ROOT, "src", specifier.slice(2));
      return nextResolve(
        pathToFileURL(fs.existsSync(target + ".ts") ? target + ".ts" : target).href,
        context
      );
    }
    if (
      (specifier.startsWith("./") || specifier.startsWith("../")) &&
      context.parentURL?.endsWith(".ts") &&
      !specifier.endsWith(".ts") &&
      !specifier.endsWith(".js") &&
      !specifier.endsWith(".json")
    ) {
      const base = path.resolve(path.dirname(new URL(context.parentURL).pathname), specifier);
      if (fs.existsSync(base + ".ts")) {
        return nextResolve(pathToFileURL(base + ".ts").href, context);
      }
    }
    return nextResolve(specifier, context);
  },
});

const localEnv = {};
for (const line of fs.readFileSync(path.join(REPO_ROOT, ".env.local"), "utf8").split(/\r?\n/)) {
  const s = line.trim();
  if (!s || s.startsWith("#") || !s.includes("=")) continue;
  const idx = s.indexOf("=");
  localEnv[s.slice(0, idx).trim()] = s.slice(idx + 1).trim().replace(/^["']|["']$/g, "");
}

const TMS_BASE_URL = (localEnv.TMS_BASE_URL || "").replace(/\/+$/, "");
const TMS_API_KEY = localEnv.TMS_API_KEY || "";
const DATABASE_URL = process.env.DATABASE_URL?.trim() || "postgres://127.0.0.1:5432/dellivery_ndr_rescue";

if (!TMS_BASE_URL.includes("em6eedf3kv.ap-south-1.awsapprunner.com")) {
  console.error("Safety stop: unexpected TMS_BASE_URL");
  process.exit(1);
}
if (!TMS_API_KEY) {
  console.error("Safety stop: missing TMS_API_KEY");
  process.exit(1);
}

const ALLOWED_WRITE_PATHS = new Set([
  "/v1/shipments/DLV72A4100006/rto",
  "/v1/shipments/DLV72A4100007/opt-out",
  "/v1/shipments/DLV72A4100001/reattempt",
]);
const postCounts = new Map();
const realFetch = globalThis.fetch;
globalThis.fetch = async (input, init = {}) => {
  const urlStr = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
  const method = (init.method || "GET").toUpperCase();
  const parsed = new URL(urlStr);
  if (parsed.origin === new URL(TMS_BASE_URL).origin && method === "POST") {
    if (!ALLOWED_WRITE_PATHS.has(parsed.pathname)) {
      throw new Error(`Safety stop: blocked unauthorized POST to ${parsed.pathname}`);
    }
    postCounts.set(parsed.pathname, (postCounts.get(parsed.pathname) || 0) + 1);
  }
  const t0 = Date.now();
  const res = await realFetch(input, init);
  const ms = Date.now() - t0;
  if (parsed.origin === new URL(TMS_BASE_URL).origin && method === "POST") {
    const cloneText = await res.clone().text();
    let parsedResp = cloneText;
    try { parsedResp = JSON.parse(cloneText); } catch {}
    console.log("HTTP_WRITE", JSON.stringify({
      method,
      path: parsed.pathname,
      httpStatus: res.status,
      ms,
      responseBody: parsedResp,
    }));
  }
  return res;
};

const { createDbPool } = await import(pathToFileURL(path.join(REPO_ROOT, "src/lib/db/pool.ts")).href);
const { decryptAead, encryptAead, loadAeadKeyringFromEnv } = await import(pathToFileURL(path.join(REPO_ROOT, "src/lib/crypto/aead.ts")).href);
const { PostgresConversationStore } = await import(pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/store.postgres.ts")).href);
const { PostgresBrandConfigStore } = await import(pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/brand-config.ts")).href);
const { TmsClient } = await import(pathToFileURL(path.join(REPO_ROOT, "src/lib/tms/client.ts")).href);
const { handleCreateEvalConversation, handleEvalConversationMessage } = await import(pathToFileURL(path.join(REPO_ROOT, "src/lib/eval/handlers.ts")).href);
const { deriveIstDateString } = await import(pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/action-preparation.ts")).href);
const { validateReattemptDate } = await import(pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/rules.ts")).href);

const keyB64 = process.env.EPHEMERAL_AEAD_KEY_B64?.trim() || crypto.randomBytes(32).toString("base64");
const keyring = loadAeadKeyringFromEnv({
  APP_ACTIVE_KEY_ID: "k1",
  APP_ENCRYPTION_KEYS: JSON.stringify({ k1: keyB64 }),
});
const pool = createDbPool({ connectionString: DATABASE_URL, max: 6, statementTimeoutMs: 15_000 });
const store = new PostgresConversationStore(pool, {
  decryptPayload: (input) =>
    decryptAead(input.ciphertext, { tenantId: input.tenantId, table: input.table, column: input.column, recordId: input.recordId }, keyring),
});
const brandConfigStore = new PostgresBrandConfigStore(pool);
const tms = new TmsClient({ baseUrl: TMS_BASE_URL, apiKey: TMS_API_KEY, maxRetries: 3, timeoutMs: 10_000 });
const tmsWorkerClient = new TmsClient({ baseUrl: TMS_BASE_URL, apiKey: TMS_API_KEY, maxRetries: 0, timeoutMs: 10_000 });
const tenantId = "default";
const runTag = crypto.randomBytes(3).toString("hex");

function sanitizeShipment(s) {
  return {
    awb: s?.awb ?? null,
    status: s?.status ?? null,
    payment_mode: s?.payment_mode ?? null,
    opted_out: s?.opted_out ?? null,
    next_attempt: s?.next_attempt ?? null,
    timeline: Array.isArray(s?.timeline)
      ? s.timeline.map((ev) => ({ at: ev.at, event: ev.event, detail: ev.detail }))
      : null,
  };
}

function makeStubLlm(responses) {
  let i = 0;
  return {
    completeJson: async () => {
      const next = responses[Math.min(i, responses.length - 1)];
      i += 1;
      return { ok: true, rawText: JSON.stringify(next) };
    },
  };
}

function makeServices(exactNdrRecord, llmResponses, customWorkerClient = tmsWorkerClient) {
  return {
    tenantId,
    tmsApiKey: TMS_API_KEY,
    tms: {
      listAllNdrs: async () => [exactNdrRecord],
      checkPincodeServiceability: (pin) => tms.checkPincodeServiceability(pin),
    },
    tmsWorkerClient: customWorkerClient,
    store,
    brandConfigStore,
    workerId: `wave2-worker-${runTag}`,
    llmConfig: { apiKey: "stub-not-used" },
    llmProvider: makeStubLlm(llmResponses),
    encryptInboxPayload: (t, id, p) =>
      encryptAead(p, { tenantId: t, table: "inbox_events", column: "event_payload_encrypted", recordId: id }, keyring),
    encryptMessageText: (t, id, p) =>
      encryptAead(p, { tenantId: t, table: "messages", column: "raw_text_encrypted", recordId: id }, keyring),
    encryptOperationPayload: (t, id, p) =>
      encryptAead(p, { tenantId: t, table: "operations", column: "request_payload_encrypted", recordId: id }, keyring),
    decryptOperationPayload: (t, id, ct) =>
      decryptAead(ct, { tenantId: t, table: "operations", column: "request_payload_encrypted", recordId: id }, keyring),
  };
}

const postJson = (url, body) =>
  new Request(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });

async function getNdrRecord(awb) {
  const res = await tms.getNdrByAwb(awb);
  assert.ok(Array.isArray(res.data) && res.data.length === 1, `Expected 1 NDR for ${awb}`);
  return res.data[0];
}

const onlyTest6 = process.argv.includes("--only-test6");

// =========================================================================
// TEST 4: DLV72A4100006 -> RTO (ambiguous blocked -> explicit -> YES)
// =========================================================================
if (!onlyTest6) {
console.log("\n=== TEST 4: RTO (DLV72A4100006) ===");
const rtoAwb = "DLV72A4100006";
const rtoBefore = await tms.getShipment(rtoAwb);
console.log("RTO_BEFORE", JSON.stringify(sanitizeShipment(rtoBefore)));
const rtoNdr = await getNdrRecord(rtoAwb);
const rtoServices = makeServices(rtoNdr, [
  { language: "en", language_confidence: 0.99, intent: "rto", intent_confidence: 0.6, entities: {}, entity_confidence: 0.8, ambiguous: true },
  { language: "en", language_confidence: 0.99, intent: "rto", intent_confidence: 0.98, entities: {}, entity_confidence: 0.95, ambiguous: false },
  { language: "en", language_confidence: 0.99, intent: "confirm_yes", intent_confidence: 0.99, entities: {}, entity_confidence: 0.95, ambiguous: false },
]);
const rtoCreate = await handleCreateEvalConversation(
  postJson("http://localhost/api/eval/conversations", { awb: rtoAwb, tms_api_key: TMS_API_KEY }),
  () => rtoServices,
  true
);
const rtoConvId = rtoCreate.body.conversation_id;
console.log("RTO_CONV", rtoConvId, rtoCreate.status);

const rtoAmb = await handleEvalConversationMessage(
  postJson(`http://localhost/api/eval/conversations/${rtoConvId}/messages`, {
    message_id: `w2-rto-amb-${runTag}`,
    text: "Maybe return it? Not sure.",
  }),
  rtoConvId,
  () => rtoServices,
  true
);
console.log("RTO_AMBIGUOUS", rtoAmb.status, JSON.stringify(rtoAmb.body), "posts:", postCounts.get(`/v1/shipments/${rtoAwb}/rto`) || 0);
assert.equal(postCounts.get(`/v1/shipments/${rtoAwb}/rto`) || 0, 0);

const rtoExp = await handleEvalConversationMessage(
  postJson(`http://localhost/api/eval/conversations/${rtoConvId}/messages`, {
    message_id: `w2-rto-exp-${runTag}`,
    text: "I refuse the delivery. Please return it.",
  }),
  rtoConvId,
  () => rtoServices,
  true
);
console.log("RTO_EXPLICIT", rtoExp.status, JSON.stringify(rtoExp.body));
const rtoYes = await handleEvalConversationMessage(
  postJson(`http://localhost/api/eval/conversations/${rtoConvId}/messages`, {
    message_id: `w2-rto-yes-${runTag}`,
    text: "YES",
  }),
  rtoConvId,
  () => rtoServices,
  true
);
console.log("RTO_YES", rtoYes.status, JSON.stringify(rtoYes.body));
const rtoAfter = await tms.getShipment(rtoAwb);
console.log("RTO_AFTER", JSON.stringify(sanitizeShipment(rtoAfter)));
const rtoDb = await pool.query(
  `SELECT o.id, o.action, o.status, o.tms_verified, o.verification_status,
          (SELECT count(*)::int FROM refusal_evidence re WHERE re.conversation_id = o.conversation_id) AS refusal_rows,
          (SELECT evidence_classification FROM read_back_observations rb WHERE rb.operation_id = o.id ORDER BY created_at DESC LIMIT 1) AS recon_class,
          (SELECT evidence_codes FROM read_back_observations rb WHERE rb.operation_id = o.id ORDER BY created_at DESC LIMIT 1) AS recon_codes
   FROM operations o WHERE o.conversation_id = $1`,
  [rtoConvId]
);
console.log("RTO_DB", JSON.stringify(rtoDb.rows));

// =========================================================================
// TEST 5: DLV72A4100007 -> OPT_OUT / STOP (plus duplicate STOP idempotency)
// =========================================================================
console.log("\n=== TEST 5: OPT_OUT / STOP (DLV72A4100007) ===");
const optAwb = "DLV72A4100007";
const optBefore = await tms.getShipment(optAwb);
console.log("OPT_BEFORE", JSON.stringify(sanitizeShipment(optBefore)));
const optNdr = await getNdrRecord(optAwb);
const optServices = makeServices(optNdr, [
  { language: "en", language_confidence: 0.99, intent: "reattempt", intent_confidence: 0.95, entities: { day_offset: 1, slot: "morning" }, entity_confidence: 0.95, ambiguous: false },
]);
const optCreate = await handleCreateEvalConversation(
  postJson("http://localhost/api/eval/conversations", { awb: optAwb, tms_api_key: TMS_API_KEY }),
  () => optServices,
  true
);
const optConvId = optCreate.body.conversation_id;
console.log("OPT_CONV", optConvId, optCreate.status);

const optT1 = await handleEvalConversationMessage(
  postJson(`http://localhost/api/eval/conversations/${optConvId}/messages`, {
    message_id: `w2-opt-t1-${runTag}`,
    text: "Please deliver tomorrow morning",
  }),
  optConvId,
  () => optServices,
  true
);
console.log("OPT_PRE_STOP", optT1.status, JSON.stringify(optT1.body));

const optStop1 = await handleEvalConversationMessage(
  postJson(`http://localhost/api/eval/conversations/${optConvId}/messages`, {
    message_id: `w2-opt-stop1-${runTag}`,
    text: "STOP",
  }),
  optConvId,
  () => optServices,
  true
);
console.log("OPT_STOP_1", optStop1.status, JSON.stringify(optStop1.body));

const optStop2 = await handleEvalConversationMessage(
  postJson(`http://localhost/api/eval/conversations/${optConvId}/messages`, {
    message_id: `w2-opt-stop2-${runTag}`,
    text: "STOP",
  }),
  optConvId,
  () => optServices,
  true
);
console.log("OPT_STOP_2", optStop2.status, JSON.stringify(optStop2.body));
const optAfter = await tms.getShipment(optAwb);
console.log("OPT_AFTER", JSON.stringify(sanitizeShipment(optAfter)));
console.log("OPT_POST_COUNT", postCounts.get(`/v1/shipments/${optAwb}/opt-out`) || 0);
const optDb = await pool.query(
  `SELECT o.id, o.action, o.status, o.tms_verified,
          (SELECT evidence_classification FROM read_back_observations rb WHERE rb.operation_id = o.id ORDER BY created_at DESC LIMIT 1) AS recon_class,
          (SELECT evidence_codes FROM read_back_observations rb WHERE rb.operation_id = o.id ORDER BY created_at DESC LIMIT 1) AS recon_codes
   FROM operations o WHERE o.conversation_id = $1`,
  [optConvId]
);
console.log("OPT_DB", JSON.stringify(optDb.rows));
}

// =========================================================================
// TEST 6: DLV72A4100001 -> Controlled-proxy dropped-response reattempt
// =========================================================================
console.log("\n=== TEST 6: PROXY DROP REATTEMPT (DLV72A4100001) ===");
const dropAwb = "DLV72A4100001";
const dropBefore = await tms.getShipment(dropAwb);
console.log("DROP_BEFORE", JSON.stringify(sanitizeShipment(dropBefore)));
const dropNdr = await getNdrRecord(dropAwb);

let upstreamPostCount = 0;
let upstreamHttpStatus = null;
let droppedSocket = false;
const proxy = http.createServer((req, res) => {
  const chunks = [];
  req.on("data", (c) => chunks.push(c));
  req.on("end", async () => {
    const bodyBuf = Buffer.concat(chunks);
    const targetUrl = `${TMS_BASE_URL}${req.url}`;
    const isPostReattempt = req.method === "POST" && req.url === `/v1/shipments/${dropAwb}/reattempt`;
    if (isPostReattempt) upstreamPostCount += 1;
    try {
      const up = await realFetch(targetUrl, {
        method: req.method,
        headers: {
          "Content-Type": req.headers["content-type"] || "application/json",
          Authorization: req.headers.authorization || `Bearer ${TMS_API_KEY}`,
          ...(req.headers["idempotency-key"] ? { "Idempotency-Key": req.headers["idempotency-key"] } : {}),
        },
        body: req.method === "GET" || req.method === "HEAD" ? undefined : bodyBuf,
      });
      const upText = await up.text();
      if (isPostReattempt) {
        upstreamHttpStatus = up.status;
        droppedSocket = true;
        console.log("PROXY_UPSTREAM_2XX_RECEIVED_THEN_DROPPED", JSON.stringify({ path: req.url, upstreamHttpStatus, upstreamPostCount }));
        res.socket?.destroy();
        return;
      }
      res.writeHead(up.status, { "Content-Type": up.headers.get("content-type") || "application/json" });
      res.end(upText);
    } catch (err) {
      res.writeHead(502, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: String(err) }));
    }
  });
});

await new Promise((resolve) => proxy.listen(0, "127.0.0.1", resolve));
const proxyPort = proxy.address().port;
const proxyClient = new TmsClient({
  baseUrl: `http://127.0.0.1:${proxyPort}`,
  apiKey: TMS_API_KEY,
  maxRetries: 0,
  timeoutMs: 10_000,
});

const dayOffset = validateReattemptDate(1, new Date()).valid ? 1 : 2;
const targetDateIst = deriveIstDateString(dayOffset, new Date());
const dropServices = makeServices(
  dropNdr,
  [
    { language: "en", language_confidence: 0.99, intent: "reattempt", intent_confidence: 0.96, entities: { day_offset: dayOffset, slot: "morning" }, entity_confidence: 0.95, ambiguous: false },
    { language: "en", language_confidence: 0.99, intent: "confirm_yes", intent_confidence: 0.99, entities: {}, entity_confidence: 0.95, ambiguous: false },
  ],
  proxyClient
);

const dropCreate = await handleCreateEvalConversation(
  postJson("http://localhost/api/eval/conversations", { awb: dropAwb, tms_api_key: TMS_API_KEY }),
  () => dropServices,
  true
);
const dropConvId = dropCreate.body.conversation_id;
console.log("DROP_CONV", dropConvId, dropCreate.status, "targetDateIst:", targetDateIst);

await handleEvalConversationMessage(
  postJson(`http://localhost/api/eval/conversations/${dropConvId}/messages`, {
    message_id: `w2-drop-t1-${runTag}`,
    text: "Please deliver tomorrow morning",
  }),
  dropConvId,
  () => dropServices,
  true
);
const dropYes = await handleEvalConversationMessage(
  postJson(`http://localhost/api/eval/conversations/${dropConvId}/messages`, {
    message_id: `w2-drop-yes-${runTag}`,
    text: "YES",
  }),
  dropConvId,
  () => dropServices,
  true
);
console.log("DROP_YES", dropYes.status, JSON.stringify(dropYes.body));
const dropAfter = await tms.getShipment(dropAwb);
console.log("DROP_AFTER", JSON.stringify(sanitizeShipment(dropAfter)));
console.log("PROXY_ASSERT", JSON.stringify({ upstreamPostCount, upstreamHttpStatus, droppedSocket }));
assert.equal(upstreamPostCount, 1, "Must NEVER send a second POST after dropped response!");
assert.equal(droppedSocket, true);
assert.equal(upstreamHttpStatus, 200);

const dropDb = await pool.query(
  `SELECT o.id, o.action, o.status, o.tms_verified, o.verification_status,
          (SELECT outcome FROM operation_attempts oa WHERE oa.operation_id = o.id ORDER BY attempt_number DESC LIMIT 1) AS attempt_outcome,
          (SELECT evidence_classification FROM read_back_observations rb WHERE rb.operation_id = o.id ORDER BY created_at DESC LIMIT 1) AS recon_class,
          (SELECT evidence_codes FROM read_back_observations rb WHERE rb.operation_id = o.id ORDER BY created_at DESC LIMIT 1) AS recon_codes
   FROM operations o WHERE o.conversation_id = $1`,
  [dropConvId]
);
console.log("DROP_DB", JSON.stringify(dropDb.rows));

proxy.close();
await pool.end();
console.log("\n=== WAVE 2 COMPLETE ===");
