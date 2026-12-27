#!/usr/bin/env node
/**
 * Stage 5C Part B — Wave 1 Controlled Live Sandbox Execution.
 *
 * Strictly executes ONLY the 3 approved Wave 1 AWBs:
 *   1. DLV72A4100000 -> reattempt (2026-12-28 IST, morning) + exact idempotency replay
 *   2. DLV72A4100005 -> payment-mode (COD -> prepaid)
 *   3. DLV72A4100013 -> address_update (negative 110001 + positive different serviceable pincode)
 *
 * Does NOT touch Wave 2 AWBs (DLV72A4100006, DLV72A4100007, DLV72A4100001) — read-only check only.
 * Uses a deterministic stub LLM provider so zero paid LLM calls are incurred.
 * Never logs Authorization headers, API keys, or customer PII.
 */

import assert from "node:assert/strict";
import crypto from "node:crypto";
import fs from "node:fs";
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

// Load TMS_BASE_URL & TMS_API_KEY from .env.local without printing values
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
  console.error("Safety stop: unexpected TMS_BASE_URL (must be verified sandbox)");
  process.exit(1);
}
if (!TMS_API_KEY) {
  console.error("Safety stop: missing TMS_API_KEY in .env.local");
  process.exit(1);
}
const parsedDb = new URL(DATABASE_URL);
if (
  !["127.0.0.1", "localhost", "::1"].includes(parsedDb.hostname) ||
  parsedDb.pathname.replace(/^\/+/, "") !== "dellivery_ndr_rescue"
) {
  console.error("Safety stop: DATABASE_URL must target localhost dellivery_ndr_rescue");
  process.exit(1);
}

// Intercept fetch strictly to capture sanitized HTTP evidence (no secrets/PII)
const ALLOWED_WRITE_PATHS = new Set([
  "/v1/shipments/DLV72A4100000/reattempt",
  "/v1/shipments/DLV72A4100005/payment-mode",
  "/v1/shipments/DLV72A4100013/address",
]);
const httpLog = [];
const realFetch = globalThis.fetch;
globalThis.fetch = async (input, init = {}) => {
  const urlStr = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
  const method = (init.method || "GET").toUpperCase();
  const parsed = new URL(urlStr);
  if (parsed.origin === new URL(TMS_BASE_URL).origin && method === "POST") {
    if (!ALLOWED_WRITE_PATHS.has(parsed.pathname)) {
      throw new Error(`Safety stop: blocked unauthorized POST to ${parsed.pathname}`);
    }
  }
  const start = Date.now();
  const res = await realFetch(input, init);
  const ms = Date.now() - start;
  if (parsed.origin === new URL(TMS_BASE_URL).origin && method === "POST") {
    const cloneText = await res.clone().text();
    let parsedResp = cloneText;
    try { parsedResp = JSON.parse(cloneText); } catch {}
    const headersObj = init.headers instanceof Headers
      ? Object.fromEntries(init.headers.entries())
      : init.headers || {};
    const idemKey = headersObj["Idempotency-Key"] || headersObj["idempotency-key"] || null;
    const entry = {
      method,
      path: parsed.pathname,
      idempotencyKey: idemKey,
      requestBody: typeof init.body === "string" ? JSON.parse(init.body) : null,
      httpStatus: res.status,
      ms,
      retryAfter: res.headers.get("retry-after"),
      responseBody: parsedResp,
    };
    httpLog.push(entry);
    console.log("HTTP_WRITE", JSON.stringify(entry));
  }
  return res;
};

const { createDbPool } = await import(pathToFileURL(path.join(REPO_ROOT, "src/lib/db/pool.ts")).href);
const { encryptAead, decryptAead, loadAeadKeyringFromEnv } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/crypto/aead.ts")).href
);
const { PostgresConversationStore } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/store.postgres.ts")).href
);
const { PostgresBrandConfigStore } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/brand-config.ts")).href
);
const { TmsClient } = await import(pathToFileURL(path.join(REPO_ROOT, "src/lib/tms/client.ts")).href);
const { handleCreateEvalConversation, handleEvalConversationMessage } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/eval/handlers.ts")).href
);
const { validateReattemptDate } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/rules.ts")).href
);
const { deriveIstDateString } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/action-preparation.ts")).href
);

// Share ephemeral AEAD key via optional env so Stage 5E Next.js UI can decrypt Wave 1 messages cleanly
const keyB64 = process.env.EPHEMERAL_AEAD_KEY_B64?.trim() || crypto.randomBytes(32).toString("base64");
const keyring = loadAeadKeyringFromEnv({
  APP_ACTIVE_KEY_ID: "k1",
  APP_ENCRYPTION_KEYS: JSON.stringify({ k1: keyB64 }),
});

const pool = createDbPool({ connectionString: DATABASE_URL, max: 6, statementTimeoutMs: 15_000 });
const store = new PostgresConversationStore(pool, {
  decryptPayload: (input) =>
    decryptAead(
      input.ciphertext,
      { tenantId: input.tenantId, table: input.table, column: input.column, recordId: input.recordId },
      keyring
    ),
});
const brandConfigStore = new PostgresBrandConfigStore(pool);
const tms = new TmsClient({ baseUrl: TMS_BASE_URL, apiKey: TMS_API_KEY, maxRetries: 3, timeoutMs: 10_000 });
const tmsWorkerClient = new TmsClient({ baseUrl: TMS_BASE_URL, apiKey: TMS_API_KEY, maxRetries: 0, timeoutMs: 10_000 });
const tenantId = "default";
const runTag = crypto.randomBytes(3).toString("hex");

function sanitizeShipment(s) {
  return {
    awb: s?.awb ?? null,
    brand: s?.brand ?? null,
    status: s?.status ?? null,
    payment_mode: s?.payment_mode ?? null,
    cod_amount: s?.cod_amount ?? null,
    opted_out: s?.opted_out ?? null,
    next_attempt: s?.next_attempt ?? null,
    address: s?.address ? { city: s.address.city, pincode: s.address.pincode, line1ChangedCheck: Boolean(s.address.line1) } : null,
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

function makeServices(exactNdrRecord, llmResponses) {
  return {
    tenantId,
    tmsApiKey: TMS_API_KEY,
    tms: {
      // Use verified live GET /v1/ndr?awb={awb} strictly for the approved single AWB
      listAllNdrs: async () => [exactNdrRecord],
      checkPincodeServiceability: (pin) => tms.checkPincodeServiceability(pin),
    },
    tmsWorkerClient,
    store,
    brandConfigStore,
    workerId: `wave1-worker-${runTag}`,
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
  assert.ok(Array.isArray(res.data) && res.data.length === 1, `Expected exactly 1 NDR for ${awb}`);
  return res.data[0];
}

async function dumpDbState(convId) {
  const ops = await pool.query(
    `SELECT id, action, idempotency_key, status, disposition, verification_status, tms_verified, attempts, last_error_code FROM operations WHERE tenant_id=$1 AND conversation_id=$2 ORDER BY created_at ASC`,
    [tenantId, convId]
  );
  const auths = await pool.query(
    `SELECT id, action, status, confirmation_id, confirmation_generation, serviceability_check_id, refusal_evidence_id FROM action_authorizations WHERE tenant_id=$1 AND conversation_id=$2 ORDER BY created_at ASC`,
    [tenantId, convId]
  );
  const timeline = await pool.query(
    `SELECT event_type, payload, created_at FROM timeline_events WHERE tenant_id=$1 AND conversation_id=$2 ORDER BY created_at ASC, id ASC`,
    [tenantId, convId]
  );
  const svc = await pool.query(
    `SELECT id, pincode, serviceable, source_version FROM serviceability_checks WHERE tenant_id=$1 AND conversation_id=$2 ORDER BY checked_at ASC`,
    [tenantId, convId]
  );
  const recon = await pool.query(
    `SELECT id, operation_id, status, last_error_code FROM reconciliation_jobs WHERE tenant_id=$1 AND conversation_id=$2 ORDER BY created_at ASC`,
    [tenantId, convId]
  );
  const obs = await pool.query(
    `SELECT o.operation_id, o.http_status, o.evidence_classification, o.evidence_codes FROM read_back_observations o JOIN operations op ON op.tenant_id=o.tenant_id AND op.id=o.operation_id WHERE op.tenant_id=$1 AND op.conversation_id=$2 ORDER BY o.created_at ASC`,
    [tenantId, convId]
  );
  return {
    operations: ops.rows,
    authorizations: auths.rows,
    serviceabilityChecks: svc.rows,
    reconciliationJobs: recon.rows,
    readBackObservations: obs.rows,
    timeline: timeline.rows,
  };
}

try {
  // Ensure we don't leak duplicate conversations if re-run
  const summary = { executedAt: new Date().toISOString(), runTag, tests: {} };

  // =========================================================================
  // TEST 1: Reattempt on DLV72A4100000 (2026-12-28 IST, morning) + Replay
  // =========================================================================
  console.log("\n=== WAVE 1 TEST 1: REATTEMPT (DLV72A4100000) ===");
  const nowCheck = new Date();
  const dateCheck = validateReattemptDate(1, nowCheck);
  const targetDateIst = deriveIstDateString(1, nowCheck);
  assert.equal(dateCheck.valid, true, `IST offset=1 must be valid, got ${JSON.stringify(dateCheck)}`);
  assert.equal(targetDateIst, "2026-12-28", `Expected 2026-12-28 IST, got ${targetDateIst}`);
  console.log("IST_DATE_VALIDATED", JSON.stringify({ targetDateIst, valid: dateCheck.valid, checkedAt: dateCheck.checked_at }));

  const before1 = sanitizeShipment(await tms.getShipment("DLV72A4100000"));
  const ndr1 = await getNdrRecord("DLV72A4100000");
  const svc1 = makeServices(ndr1, [
    { language: "en", language_confidence: 0.99, intent: "reattempt", intent_confidence: 0.97, entities: { day_offset: 1, slot: "morning" }, entity_confidence: 0.96, ambiguous: false },
    { language: "en", language_confidence: 0.99, intent: "confirm_yes", intent_confidence: 0.99, entities: {}, entity_confidence: 0.99, ambiguous: false },
  ]);

  const c1 = await handleCreateEvalConversation(
    postJson("http://localhost/api/eval/conversations", { awb: "DLV72A4100000", tms_api_key: TMS_API_KEY }),
    () => svc1,
    true
  );
  assert.equal(c1.status, 200);
  const convId1 = String(c1.body.conversation_id);
  const t1_1 = await handleEvalConversationMessage(
    postJson(`http://localhost/api/eval/conversations/${convId1}/messages`, {
      message_id: `w1-reatt-1-${runTag}`,
      text: "Please deliver tomorrow morning.",
    }),
    convId1,
    () => svc1,
    true
  );
  assert.equal(t1_1.status, 200);
  const t1_2 = await handleEvalConversationMessage(
    postJson(`http://localhost/api/eval/conversations/${convId1}/messages`, {
      message_id: `w1-reatt-2-${runTag}`,
      text: "YES",
    }),
    convId1,
    () => svc1,
    true
  );
  assert.equal(t1_2.status, 200);
  const db1 = await dumpDbState(convId1);
  const after1 = sanitizeShipment(await tms.getShipment("DLV72A4100000"));

  // Exact idempotency replay using the original Idempotency-Key & exact byte-identical payload
  const reattWrite = httpLog.find((h) => h.path === "/v1/shipments/DLV72A4100000/reattempt");
  let replayRes = null;
  if (reattWrite) {
    replayRes = await tms.postReattempt(
      "DLV72A4100000",
      reattWrite.requestBody,
      { idempotencyKey: reattWrite.idempotencyKey }
    );
  }
  const after1Replay = sanitizeShipment(await tms.getShipment("DLV72A4100000"));
  summary.tests.reattempt = {
    conversationId: convId1,
    before: before1,
    turn1Reply: t1_1.body.messages,
    turn2Reply: t1_2.body.messages,
    db: db1,
    after: after1,
    idempotencyReplayResponse: replayRes,
    afterReplay: after1Replay,
  };
  console.log("TEST1_RESULT", JSON.stringify(summary.tests.reattempt));

  // =========================================================================
  // TEST 2: Payment-mode COD -> prepaid on DLV72A4100005
  // =========================================================================
  console.log("\n=== WAVE 1 TEST 2: PAYMENT MODE (DLV72A4100005) ===");
  const before2 = sanitizeShipment(await tms.getShipment("DLV72A4100005"));
  const ndr2 = await getNdrRecord("DLV72A4100005");
  const svc2 = makeServices(ndr2, [
    { language: "hi", language_confidence: 0.99, intent: "prepaid", intent_confidence: 0.98, entities: {}, entity_confidence: 0.98, ambiguous: false },
    { language: "en", language_confidence: 0.99, intent: "confirm_yes", intent_confidence: 0.99, entities: {}, entity_confidence: 0.99, ambiguous: false },
  ]);
  const c2 = await handleCreateEvalConversation(
    postJson("http://localhost/api/eval/conversations", { awb: "DLV72A4100005", tms_api_key: TMS_API_KEY }),
    () => svc2,
    true
  );
  assert.equal(c2.status, 200);
  const convId2 = String(c2.body.conversation_id);
  const t2_1 = await handleEvalConversationMessage(
    postJson(`http://localhost/api/eval/conversations/${convId2}/messages`, {
      message_id: `w1-prep-1-${runTag}`,
      text: "कृपया प्रीपेड में बदल दें।",
    }),
    convId2,
    () => svc2,
    true
  );
  assert.equal(t2_1.status, 200);
  const t2_2 = await handleEvalConversationMessage(
    postJson(`http://localhost/api/eval/conversations/${convId2}/messages`, {
      message_id: `w1-prep-2-${runTag}`,
      text: "YES",
    }),
    convId2,
    () => svc2,
    true
  );
  assert.equal(t2_2.status, 200);
  assert.equal(String(t2_2.body.messages[0].text).toLowerCase().includes("payment completed"), false);
  const db2 = await dumpDbState(convId2);
  const after2 = sanitizeShipment(await tms.getShipment("DLV72A4100005"));
  summary.tests.prepaid = {
    conversationId: convId2,
    before: before2,
    turn1Reply: t2_1.body.messages,
    turn2Reply: t2_2.body.messages,
    db: db2,
    after: after2,
  };
  console.log("TEST2_RESULT", JSON.stringify(summary.tests.prepaid));

  // =========================================================================
  // TEST 3: Address update on DLV72A4100013 (DIFFERENT serviceable pincode!)
  // =========================================================================
  console.log("\n=== WAVE 1 TEST 3: ADDRESS UPDATE (DLV72A4100013) ===");
  const before3 = sanitizeShipment(await tms.getShipment("DLV72A4100013"));
  const oldPin = before3.address?.pincode;
  // Find a genuinely DIFFERENT, valid, serviceable pincode (prefer Hyderabad-area first, else 400013)
  let chosenPin = null;
  let chosenCity = null;
  for (const cand of [
    { pin: "500001", city: "Hyderabad" },
    { pin: "500034", city: "Hyderabad" },
    { pin: "500081", city: "Hyderabad" },
    { pin: "400013", city: "Mumbai" },
  ]) {
    if (cand.pin === oldPin) continue;
    const chk = await tms.checkPincodeServiceability(cand.pin);
    console.log("PIN_CANDIDATE", JSON.stringify({ ...cand, response: chk }));
    if (chk.serviceable === true) {
      chosenPin = cand.pin;
      chosenCity = cand.city;
      break;
    }
  }
  assert.ok(chosenPin && chosenPin !== oldPin, "Must select a genuinely different serviceable pincode");

  const ndr3 = await getNdrRecord("DLV72A4100013");
  const svc3 = makeServices(ndr3, [
    // Negative turn: real valid-format unserviceable pincode 110001 -> must NOT confirm or POST
    {
      language: "en", language_confidence: 0.99, intent: "address_update", intent_confidence: 0.97,
      entities: { line1: "Flat 901 Test Tower", landmark: "Near Demo Gate", city: "New Delhi", pincode: "110001" },
      entity_confidence: 0.95, ambiguous: false,
    },
    // Positive turn: genuinely different serviceable pincode
    {
      language: "en", language_confidence: 0.99, intent: "address_update", intent_confidence: 0.97,
      entities: { line1: "Flat 901 Synthetic Tower", landmark: "Near Sandbox Park", city: chosenCity, pincode: chosenPin },
      entity_confidence: 0.96, ambiguous: false,
    },
    { language: "en", language_confidence: 0.99, intent: "confirm_yes", intent_confidence: 0.99, entities: {}, entity_confidence: 0.99, ambiguous: false },
  ]);
  const c3 = await handleCreateEvalConversation(
    postJson("http://localhost/api/eval/conversations", { awb: "DLV72A4100013", tms_api_key: TMS_API_KEY }),
    () => svc3,
    true
  );
  assert.equal(c3.status, 200);
  const convId3 = String(c3.body.conversation_id);
  const t3_neg = await handleEvalConversationMessage(
    postJson(`http://localhost/api/eval/conversations/${convId3}/messages`, {
      message_id: `w1-addr-neg-${runTag}`,
      text: "Flat 901 Test Tower, Near Demo Gate, New Delhi 110001",
    }),
    convId3,
    () => svc3,
    true
  );
  assert.match(String(t3_neg.body.messages[0].text), /not currently serviceable/i);
  const t3_pos = await handleEvalConversationMessage(
    postJson(`http://localhost/api/eval/conversations/${convId3}/messages`, {
      message_id: `w1-addr-pos-${runTag}`,
      text: `Flat 901 Synthetic Tower, Near Sandbox Park, ${chosenCity} ${chosenPin}`,
    }),
    convId3,
    () => svc3,
    true
  );
  assert.match(String(t3_pos.body.messages[0].text), /serviceable/i);
  const t3_yes = await handleEvalConversationMessage(
    postJson(`http://localhost/api/eval/conversations/${convId3}/messages`, {
      message_id: `w1-addr-yes-${runTag}`,
      text: "YES",
    }),
    convId3,
    () => svc3,
    true
  );
  assert.equal(t3_yes.status, 200);
  const db3 = await dumpDbState(convId3);
  const after3 = sanitizeShipment(await tms.getShipment("DLV72A4100013"));
  summary.tests.address_update = {
    conversationId: convId3,
    oldPincode: oldPin,
    newPincode: chosenPin,
    newCity: chosenCity,
    before: before3,
    negReply: t3_neg.body.messages,
    posReply: t3_pos.body.messages,
    yesReply: t3_yes.body.messages,
    db: db3,
    after: after3,
  };
  console.log("TEST3_RESULT", JSON.stringify(summary.tests.address_update));

  // =========================================================================
  // Verify Wave 2 AWBs are completely unaffected (read-only)
  // =========================================================================
  console.log("\n=== ISOLATION CHECK: WAVE 2 AWBs UNTOUCHED ===");
  const untouched = {};
  for (const awb of ["DLV72A4100006", "DLV72A4100007", "DLV72A4100001"]) {
    const s = sanitizeShipment(await tms.getShipment(awb));
    untouched[awb] = s;
    assert.equal(s.status, "NDR", `${awb} must remain NDR`);
    assert.equal(s.opted_out, false, `${awb} must remain opted_out=false`);
    assert.equal(s.next_attempt, null, `${awb} must remain next_attempt=null`);
  }
  console.log("WAVE2_UNTOUCHED", JSON.stringify(untouched));
  console.log("\nWAVE 1 COMPLETE — ALL 3 CONVERSATIONS PERSISTED IN dellivery_ndr_rescue FOR STAGE 5E UI WALKTHROUGH.");
} finally {
  await pool.end();
}
