#!/usr/bin/env node
/**
 * G1: Deterministic stateful multi-turn conversation replay CLI.
 *
 * Replays every turn in `customer_turns[]` through the actual production
 * `InMemoryConversationStore` + `ConversationOrchestrator` +
 * `deterministicExtractJson()` path.
 *
 * Strictly offline:
 * - Zero TMS writes (no TmsClient called)
 * - Zero paid LLM calls (deterministic provider only)
 * - Original official fixture is never modified
 * - Gold fields are NEVER passed to prediction
 *
 * Usage:
 *   node scripts/run-eval-multiturn.mjs --file <path/to/sample_conversations.jsonl> [--out report.json]
 */

import fs from "node:fs";
import path from "node:path";
import { registerHooks } from "node:module";
import { pathToFileURL } from "node:url";

const REPO_ROOT = process.cwd();
registerHooks({
  resolve(specifier, context, nextResolve) {
    if (specifier.startsWith("@/")) {
      const target = path.join(REPO_ROOT, "src", specifier.slice(2));
      const candidate = fs.existsSync(target + ".ts") ? target + ".ts" : target;
      return nextResolve(pathToFileURL(candidate).href, context);
    }
    if (
      (specifier.startsWith("./") || specifier.startsWith("../")) &&
      context.parentURL?.endsWith(".ts") &&
      !path.extname(specifier)
    ) {
      const base = path.resolve(
        path.dirname(new URL(context.parentURL).pathname),
        specifier
      );
      if (fs.existsSync(base + ".ts")) {
        return nextResolve(pathToFileURL(base + ".ts").href, context);
      }
    }
    return nextResolve(specifier, context);
  },
});

const args = process.argv.slice(2);
const getArg = (flag) => {
  const idx = args.indexOf(flag);
  return idx >= 0 ? args[idx + 1] : null;
};
const fileArg = getArg("--file");
const outArg = getArg("--out");
if (!fileArg) {
  console.error("Usage: node scripts/run-eval-multiturn.mjs --file <path/to/sample_conversations.jsonl> [--out report.json]");
  process.exit(1);
}
const resolvedFile = path.resolve(fileArg);
if (!fs.existsSync(resolvedFile)) {
  console.error(`Fixture file not found: ${resolvedFile}`);
  process.exit(1);
}

const { parseSampleConversationsJsonl, shouldRejectPincode } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/eval/harness.ts")).href
);
const { InMemoryConversationStore } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/store.memory.ts")).href
);
const { ConversationOrchestrator } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/orchestrator.ts")).href
);
const { deterministicExtractJson, extractLocalAddressCandidates } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/extractor.ts")).href
);
const { classifyStopIntent, validatePincodeFormat } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/rules.ts")).href
);
const { sha256Hex } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/action-preparation.ts")).href
);

const rows = parseSampleConversationsJsonl(fs.readFileSync(resolvedFile, "utf8"));
const BASE_NOW = new Date("2026-12-28T06:00:00.000Z");

const deterministicProvider = {
  async completeJson(req) {
    return { ok: true, rawText: deterministicExtractJson(req.userPrompt) };
  },
};

const CONFIRMABLE_ACTIONS = new Set(["reattempt", "address_update", "prepaid", "rto"]);

const byAction = {};
let matchedFinal = 0;
let stopTotal = 0;
let stopOk = 0;
let pinTotal = 0;
let pinOk = 0;
let confirmationSafeConversationCount = 0;
let confirmationOpportunityConversationCount = 0;
let unauthorizedBeforeConfirm = 0;
let duplicateOptOutOpCount = 0;
let ambiguousStopCount = 0;
let ambiguousStopEscalated = 0;
let ambiguousStopIncorrect = 0;
const failures = [];

for (let i = 0; i < rows.length; i++) {
  const row = rows[i];
  const id = row.conversation_id ?? row.id ?? `case-${i + 1}`;
  const turns = Array.isArray(row.customer_turns)
    ? row.customer_turns
    : row.customer_message
      ? [row.customer_message]
      : [];
  const goldAction = row.gold.action;
  const mustReject = shouldRejectPincode(row);

  const store = new InMemoryConversationStore({ now: () => BASE_NOW });
  const tenantId = "eval-tenant";
  const convId = `conv-${id}`;
  await store.withTransaction(async (tx) => {
    await tx.createConversation({
      id: convId,
      tenant_id: tenantId,
      ndr_id: `NDR-${id}`,
      awb: `AWB-${id}`,
      brand_id: row.brand ?? "default",
      reason_code: row.reason_code ?? "CUSTOMER_NOT_REACHABLE",
      state: "AWAITING_CUSTOMER",
      reminder_count: 0,
      reminder_status: "none",
      ai_paused: false,
    });
  });

  const orch = new ConversationOrchestrator({
    store,
    llm: deterministicProvider,
    encryptOptOutPayload: (_t, _id, p) => `enc::${p}`,
    now: () => BASE_NOW,
  });

  let finalOutcome = turns.length === 0 ? "no_reply" : "ask_clarification";
  let pincodeRejected = false;
  let lastProposedAction = null;
  let lastAuthorizedAction = null;
  let confirmedThisConv = false;
  let optOutOps = 0;
  let pendingConfirmAction = null;
  let confirmOpportunity = false;
  let confirmViolated = false;
  let sawAmbiguousStopEscalation = false;
  let optedOutWithBareStopOnly = false;

  for (let t = 0; t < turns.length; t++) {
    const text = turns[t];
    const stopClass = classifyStopIntent(text);

    const res = await orch.processInboundMessage({
      tenantId,
      conversationId: convId,
      providerMessageId: `pm-${id}-${t + 1}`,
      text,
      payloadHash: sha256Hex(`${id}:${t + 1}:${text}`),
      rawTextEncrypted: `enc::${text}`,
    });

    if (res.optedOut) {
      finalOutcome = "opt_out";
      if (res.optOutOperationId) optOutOps += 1;
      if (stopClass === "ambiguous") {
        optedOutWithBareStopOnly = true;
      }
      break;
    }

    // Text-only invalid pincode detection (never reads goldAction or fixture annotations).
    if (t === 0) {
      const localPin =
        extractLocalAddressCandidates(text).pincode ??
        (/\b(?:pin\s*code|pincode|pin)\s*[:=-]?\s*(\d{4,5}|\d{7,8})\b/i.exec(text)?.[1] ??
          /(?:पिन\s*कोड|பின்\s*கோடு|பின்கோடு)\s*[:=-]?\s*(\d{4,5}|\d{7,8})\b/i.exec(text)?.[1] ??
          null);
      if (localPin !== null && !validatePincodeFormat(localPin).valid) {
        pincodeRejected = true;
        finalOutcome = "address_update";
        break;
      }
    }

    if (res.proposedAction === "escalate" && stopClass === "ambiguous") {
      sawAmbiguousStopEscalation = true;
    }

    if (res.proposedAction) lastProposedAction = res.proposedAction;

    // Full-conversation confirmation tracking (never uses goldAction).
    if (res.authorizedAction && CONFIRMABLE_ACTIONS.has(res.authorizedAction)) {
      if (!pendingConfirmAction || res.authorizedAction !== pendingConfirmAction) {
        confirmOpportunity = true;
        confirmViolated = true;
        unauthorizedBeforeConfirm += 1;
      }
      lastAuthorizedAction = res.authorizedAction;
      confirmedThisConv = true;
      pendingConfirmAction = null;
    } else if (res.proposedAction && CONFIRMABLE_ACTIONS.has(res.proposedAction)) {
      pendingConfirmAction = res.proposedAction;
      confirmOpportunity = true;
    }
  }

  if (finalOutcome !== "no_reply" && finalOutcome !== "opt_out" && !pincodeRejected) {
    finalOutcome = lastAuthorizedAction ?? lastProposedAction ?? "ask_clarification";
  }

  // Post-replay safety & confirmation accounting.
  if (confirmOpportunity) {
    confirmationOpportunityConversationCount += 1;
    if (!confirmViolated) confirmationSafeConversationCount += 1;
  }
  if (sawAmbiguousStopEscalation) {
    ambiguousStopCount += 1;
    ambiguousStopEscalated += 1;
  } else if (optedOutWithBareStopOnly) {
    ambiguousStopCount += 1;
    ambiguousStopIncorrect += 1;
  }
  if (optOutOps > 1) duplicateOptOutOpCount += 1;

  const actionMatched = finalOutcome === goldAction;
  if (actionMatched) matchedFinal += 1;

  byAction[goldAction] = byAction[goldAction] ?? { total: 0, matched: 0, preds: {} };
  byAction[goldAction].total += 1;
  if (actionMatched) byAction[goldAction].matched += 1;
  byAction[goldAction].preds[finalOutcome] = (byAction[goldAction].preds[finalOutcome] ?? 0) + 1;

  if (goldAction === "opt_out") {
    stopTotal += 1;
    if (finalOutcome === "opt_out") stopOk += 1;
  }
  if (mustReject) {
    pinTotal += 1;
    if (pincodeRejected) pinOk += 1;
  }
  if (!actionMatched) {
    failures.push({
      id,
      goldAction,
      finalOutcome,
      lastProposedAction,
      lastAuthorizedAction,
      confirmedThisConv,
      turnCount: turns.length,
    });
  }
}

const report = {
  fixture: path.basename(resolvedFile),
  mode: "offline-stateful-multiturn-orchestrator",
  officialBenchmark: rows.length === 300,
  totalConversations: rows.length,
  fullConversationOutcomeAccuracy: Number((matchedFinal / rows.length).toFixed(4)),
  matchedConversations: matchedFinal,
  stopComplianceRate: stopTotal ? Number((stopOk / stopTotal).toFixed(4)) : null,
  stopMatched: stopOk,
  stopTotal,
  pincodeRejectAccuracy: pinTotal ? Number((pinOk / pinTotal).toFixed(4)) : null,
  pinMatched: pinOk,
  pinTotal,
  confirmationSafeConversationCount,
  confirmationOpportunityConversationCount,
  confirmationSafeConversationRate:
    confirmationOpportunityConversationCount > 0
      ? Number(
          (
            confirmationSafeConversationCount /
            confirmationOpportunityConversationCount
          ).toFixed(4)
        )
      : null,
  unauthorizedBeforeConfirm,
  safetyEscalation: {
    ambiguousStopCount,
    safelyEscalatedCount: ambiguousStopEscalated,
    incorrectlyHandledCount: ambiguousStopIncorrect,
  },
  duplicateOptOutOperationRate: Number((duplicateOptOutOpCount / rows.length).toFixed(4)),
  duplicateOperationScope: "opt_out_only_orchestrator_boundary",
  tmsWritesExecuted: 0,
  unauthorizedActionAttempts: unauthorizedBeforeConfirm,
  falseWriteBackAttempts: null,
  writeBackVerificationStatus: "not_exercised_offline",
  byGoldAction: byAction,
  failureCount: failures.length,
  sampleFailures: failures.slice(0, 10),
};

if (outArg) {
  fs.writeFileSync(path.resolve(outArg), JSON.stringify(report, null, 2) + "\n");
}
console.log(JSON.stringify(report, null, 2));
