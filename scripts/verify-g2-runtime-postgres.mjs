#!/usr/bin/env node
/**
 * G2.2b — Real PostgreSQL-backed Brand Configuration Runtime Validation.
 *
 * Uses `PostgresBrandConfigStore` + `PostgresConversationStore` inside the real
 * `handleCreateEvalConversation()` and `handleEvalConversationMessage()` handlers
 * against localhost `dellivery_ndr_rescue`.
 *
 * Zero live TMS calls, zero paid LLM calls (DI stub LLM + mock TMS).
 * Cleans up all synthetic `g2rt-*` tenants afterward.
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import crypto from "node:crypto";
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

const databaseUrl = process.env.DATABASE_URL?.trim();
if (!databaseUrl) {
  console.error("DATABASE_URL is required");
  process.exit(1);
}
const parsedUrl = new URL(databaseUrl);
if (
  !["127.0.0.1", "localhost", "::1"].includes(parsedUrl.hostname) ||
  parsedUrl.pathname.replace(/^\/+/, "") !== "dellivery_ndr_rescue"
) {
  console.error("Safety stop: must target localhost dellivery_ndr_rescue");
  process.exit(1);
}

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
const { handleCreateEvalConversation, handleEvalConversationMessage } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/eval/handlers.ts")).href
);

const runId = crypto.randomBytes(4).toString("hex");
const tenantA = `g2rt-a-${runId}`;
const tenantB = `g2rt-b-${runId}`;
const brandId = `brand-shared-${runId}`;
const tmsKey = "g2rt-mock-tms-key";

const keyring = loadAeadKeyringFromEnv({
  APP_ACTIVE_KEY_ID: "k1",
  APP_ENCRYPTION_KEYS: JSON.stringify({ k1: Buffer.alloc(32, 0x71).toString("base64") }),
});

const pool = createDbPool({ connectionString: databaseUrl, max: 4, statementTimeoutMs: 15_000 });
const store = new PostgresConversationStore(pool, {
  decryptPayload: (input) =>
    decryptAead(
      input.ciphertext,
      { tenantId: input.tenantId, table: input.table, column: input.column, recordId: input.recordId },
      keyring
    ),
});
const brandStore = new PostgresBrandConfigStore(pool);

function makeServices(tenantId, ndr, opts = {}) {
  const postCalls = [];
  return {
    postCalls,
    services: {
      tenantId,
      tmsApiKey: tmsKey,
      tms: {
        listAllNdrs: async () => [ndr],
        checkPincodeServiceability: async (pincode) => ({ pincode, valid: true, serviceable: true }),
      },
      tmsWorkerClient: {
        postReattempt: async (awb) => { postCalls.push({ action: "reattempt", awb }); return { ok: true }; },
        postAddressUpdate: async (awb) => { postCalls.push({ action: "address_update", awb }); return { ok: true }; },
        postPaymentMode: async (awb) => { postCalls.push({ action: "prepaid", awb }); return { ok: true }; },
        postRto: async (awb) => { postCalls.push({ action: "rto", awb }); return { ok: true }; },
        postOptOut: async (awb) => { postCalls.push({ action: "opt_out", awb }); return { ok: true }; },
        getShipment: async (awb) => ({ awb, opted_out: true }),
      },
      store,
      brandConfigStore: brandStore,
      workerId: `g2rt-worker-${runId}`,
      llmConfig: { apiKey: "unused-stub" },
      llmProvider: opts.llmProvider ?? {
        completeJson: async () => ({
          ok: true,
          rawText: JSON.stringify({
            language: "en",
            language_confidence: 0.99,
            intent: "rto",
            intent_confidence: 0.98,
            entities: {},
            entity_confidence: 0.98,
            ambiguous: false,
          }),
        }),
      },
      encryptInboxPayload: (t, id, p) =>
        encryptAead(p, { tenantId: t, table: "inbox_events", column: "event_payload_encrypted", recordId: id }, keyring),
      encryptMessageText: (t, id, p) =>
        encryptAead(p, { tenantId: t, table: "messages", column: "raw_text_encrypted", recordId: id }, keyring),
      encryptOperationPayload: (t, id, p) =>
        encryptAead(p, { tenantId: t, table: "operations", column: "request_payload_encrypted", recordId: id }, keyring),
      decryptOperationPayload: (t, id, ct) =>
        decryptAead(ct, { tenantId: t, table: "operations", column: "request_payload_encrypted", recordId: id }, keyring),
    },
  };
}

const postJson = (url, body) =>
  new Request(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });

async function cleanup() {
  const tables = [
    "timeline_events",
    "reminder_jobs",
    "read_back_observations",
    "reconciliation_jobs",
    "external_result_conflict_resolutions",
    "external_result_conflicts",
    "external_results",
    "operation_attempt_events",
    "operation_attempts",
    "outbox_events",
    "operations",
    "action_authorizations",
    "serviceability_checks",
    "refusal_evidence",
    "pending_confirmations",
    "delivery_receipt_conflicts",
    "delivery_receipts",
    "outbound_provider_attempts",
    "message_integrity_conflict_audits",
    "message_integrity_conflicts",
    "inbox_event_messages",
    "messages",
    "inbox_events",
    "conversations",
    "brand_configs",
    "provider_account_bindings",
  ];
  for (const t of tables) {
    await pool.query(`DELETE FROM ${t} WHERE tenant_id = ANY($1::text[])`, [[tenantA, tenantB]]);
  }
  await pool.query(`DELETE FROM tenants WHERE id = ANY($1::text[])`, [[tenantA, tenantB]]);
}

try {
  await pool.query(
    `INSERT INTO tenants (id, name, status) VALUES ($1, 'G2RT A', 'active'), ($2, 'G2RT B', 'active')`,
    [tenantA, tenantB]
  );

  // Two tenants sharing the SAME brand_id with DIFFERENT PostgreSQL-persisted rules
  await brandStore.upsertBrandConfig({
    tenantId: tenantA,
    brandId,
    supportedLanguages: ["ta"],
    defaultLanguage: "ta",
    tone: "concise",
    allowedActions: ["reattempt"],
    reminderEnabled: true,
    allowDiscounts: false,
    allowRefunds: false,
    allowFreeDelivery: false,
  });
  await brandStore.upsertBrandConfig({
    tenantId: tenantB,
    brandId,
    supportedLanguages: ["hi"],
    defaultLanguage: "hi",
    tone: "formal",
    allowedActions: ["reattempt", "rto"],
    reminderEnabled: true,
    allowDiscounts: false,
    allowRefunds: false,
    allowFreeDelivery: false,
  });

  const ndrA = {
    ndr_id: `NDR-G2A-${runId}`,
    awb: `AWB-G2A-${runId}`,
    brand: brandId,
    reason_code: "CUSTOMER_REFUSED",
    courier_remark: "refused",
    attempt_no: 1,
    attempted_at: new Date().toISOString(),
    payment_mode: "COD",
    cod_amount: 999,
    customer: { name: "Test A", phone: "9000000001", preferred_language: "en" },
    address: { line1: "Line 1", city: "Chennai", pincode: "600001" },
    items: [],
  };
  const ndrB = {
    ...ndrA,
    ndr_id: `NDR-G2B-${runId}`,
    awb: `AWB-G2B-${runId}`,
    customer: { name: "Test B", phone: "9000000002", preferred_language: "en" },
    address: { line1: "Line 2", city: "Delhi", pincode: "110001" },
  };

  // Tenant A: Postgres row forces Tamil + concise (strips வணக்கம்!) + blocks RTO + allows STOP
  const envA = makeServices(tenantA, ndrA);
  const cA = await handleCreateEvalConversation(
    postJson("http://localhost/api/eval/conversations", { awb: ndrA.awb, tms_api_key: tmsKey }),
    () => envA.services,
    true
  );
  assert.equal(cA.status, 200);
  const greetA = String(cA.body.messages[0].text);
  assert.equal(greetA.startsWith("வணக்கம்!"), false, "concise tone must strip Tamil greeting prefix");
  assert.match(greetA, /பார்சல்/);
  const initMsgA = await store.withTransaction((tx) => tx.getMessageById(tenantA, `eval:init:${ndrA.ndr_id}`));
  assert.equal(initMsgA?.language, "ta");
  console.log("PASS G2.2b-1: Tenant A outreach drove language=ta + tone=concise from PostgreSQL brand_configs");

  const rtoBlocked = await handleEvalConversationMessage(
    postJson(`http://localhost/api/eval/conversations/${cA.body.conversation_id}/messages`, {
      message_id: `g2a-rto-${runId}`,
      text: "I refuse the delivery. Please return it.",
    }),
    String(cA.body.conversation_id),
    () => envA.services,
    true
  );
  assert.match(String(rtoBlocked.body.messages[0].text), /does not permit/i);
  assert.equal(envA.postCalls.length, 0);
  console.log("PASS G2.2b-2: Tenant A blocked RTO via PostgreSQL brand_configs with 0 TMS writes");

  const stopAllowed = await handleEvalConversationMessage(
    postJson(`http://localhost/api/eval/conversations/${cA.body.conversation_id}/messages`, {
      message_id: `g2a-stop-${runId}`,
      text: "STOP",
    }),
    String(cA.body.conversation_id),
    () => envA.services,
    true
  );
  assert.equal(stopAllowed.status, 200);
  assert.equal(envA.postCalls.length, 1);
  assert.equal(envA.postCalls[0].action, "opt_out");
  console.log("PASS G2.2b-3: Tenant A opt_out bypassed brand action restriction and executed STOP against PG");

  // Tenant B: SAME brand_id uses its OWN isolated Postgres row (hi + formal नमस्कार! + rto allowed)
  const envB = makeServices(tenantB, ndrB);
  const cB = await handleCreateEvalConversation(
    postJson("http://localhost/api/eval/conversations", { awb: ndrB.awb, tms_api_key: tmsKey }),
    () => envB.services,
    true
  );
  assert.equal(cB.status, 200);
  const greetB = String(cB.body.messages[0].text);
  assert.equal(greetB.startsWith("नमस्कार!"), true, "formal tone must apply Hindi formal prefix");
  const initMsgB = await store.withTransaction((tx) => tx.getMessageById(tenantB, `eval:init:${ndrB.ndr_id}`));
  assert.equal(initMsgB?.language, "hi");

  const rtoAllowed = await handleEvalConversationMessage(
    postJson(`http://localhost/api/eval/conversations/${cB.body.conversation_id}/messages`, {
      message_id: `g2b-rto-${runId}`,
      text: "I refuse the delivery. Please return it.",
    }),
    String(cB.body.conversation_id),
    () => envB.services,
    true
  );
  assert.match(String(rtoAllowed.body.messages[0].text), /reply YES to confirm/i);
  const confB = await store.withTransaction((tx) => tx.getActiveConfirmation(tenantB, String(cB.body.conversation_id)));
  assert.equal(confB?.action, "rto");
  const refEvB = await store.withTransaction((tx) => tx.getValidRefusalEvidence(tenantB, String(cB.body.conversation_id), confB.generation));
  assert.equal(refEvB?.explicit_refusal, true);
  console.log("PASS G2.2b-4: Tenant B (same brand_id) stayed isolated in PG (hi + formal + RTO confirmation & refusal evidence persisted)");

  console.log("\nALL 4 REAL POSTGRESQL G2.2b RUNTIME CHECKS PASSED!");
} finally {
  await cleanup().catch(() => {});
  await pool.end();
}
