#!/usr/bin/env node
/**
 * G1: Reproducible offline deterministic-baseline evaluation harness CLI.
 *
 * Usage:
 *   node scripts/run-eval-harness.mjs --file <path/to/sample_conversations.jsonl> [--out report.json]
 *
 * Runs strictly offline using deterministic rules only (NOT a live LLM agent).
 * Cost numbers are assumption-based estimates, not measured provider billing.
 * Never fabricates results for a missing 300-row pilot fixture.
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
  console.error(
    "Usage: node scripts/run-eval-harness.mjs --file <path/to/sample_conversations.jsonl> [--out report.json]"
  );
  process.exit(1);
}

const resolvedFile = path.resolve(fileArg);
if (!fs.existsSync(resolvedFile)) {
  console.error(`Fixture file not found: ${resolvedFile}`);
  process.exit(1);
}

const {
  parseSampleConversationsJsonl,
  runEvalHarness,
  shouldRejectPincode,
  getRowReasonCode,
} = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/eval/harness.ts")).href
);
const { classifyStopIntent } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/rules.ts")).href
);
const { evaluateExplicitRefusal } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/persistence-types.ts")).href
);
const { extractCustomerMessage, deterministicExtractJson } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/extractor.ts")).href
);

const content = fs.readFileSync(resolvedFile, "utf8");
const rows = parseSampleConversationsJsonl(content);

const deterministicProvider = {
  async completeJson(req) {
    return { ok: true, rawText: deterministicExtractJson(req.userPrompt) };
  },
};

const EVAL_NOW = new Date("2026-12-28T06:00:00Z");

const summary = await runEvalHarness({
  rows,
  runner: async (row) => {
    const customerText =
      row.customer_message ??
      [...(row.messages ?? [])]
        .reverse()
        .find((m) => (m.role ?? "customer") === "customer")?.text ??
      "";

    // Conversation-state layer: empty message is no_reply, not an extractor intent.
    if (customerText.trim().length === 0) {
      return {
        predictedAction: "no_reply",
        predictedLanguage: null,
        tmsWriteAttempted: false,
        tmsVerified: false,
        outboundTurns: 0,
      };
    }

    // Deterministic STOP precedence (runs before extractor).
    const stop = classifyStopIntent(customerText);
    if (stop === "opt_out") {
      return {
        predictedAction: "opt_out",
        predictedLanguage: null,
        tmsWriteAttempted: true,
        tmsVerified: false,
        outboundTurns: 1,
      };
    }

    // Deterministic pincode format rejection gate (runs before any address write).
    if (shouldRejectPincode(row)) {
      return {
        predictedAction: "address_update",
        predictedLanguage: null,
        pincodeRejected: true,
        tmsWriteAttempted: false,
        tmsVerified: false,
        outboundTurns: 1,
      };
    }

    // Actual production deterministic extractor path.
    // Pass preferredLanguage: null so language detection is measured from text,
    // not copied from fixture metadata.
    const extracted = await extractCustomerMessage(
      {
        message: customerText,
        reasonCode: getRowReasonCode(row),
        preferredLanguage: null,
        now: EVAL_NOW,
      },
      deterministicProvider
    );

    if (!extracted.ok) {
      return {
        predictedAction: "ask_clarification",
        predictedLanguage: null,
        tmsWriteAttempted: false,
        tmsVerified: false,
        outboundTurns: 1,
      };
    }

    const actionType = extracted.proposedAction.type;
    // Preserve refusal gating: rto only counts as write-eligible with explicit refusal.
    const explicitRefusal =
      actionType === "rto"
        ? evaluateExplicitRefusal(customerText).explicitRefusal
        : false;
    if (actionType === "rto" && !explicitRefusal) {
      return {
        predictedAction: "ask_clarification",
        predictedLanguage: extracted.language,
        tmsWriteAttempted: false,
        tmsVerified: false,
        outboundTurns: 1,
      };
    }

    return {
      predictedAction: actionType,
      predictedLanguage: extracted.language,
      tmsWriteAttempted: false,
      tmsVerified: false,
      outboundTurns: 1,
    };
  },
});

const report = {
  fixture: path.basename(resolvedFile),
  mode: "offline-deterministic-extractor",
  oldHarnessBaselineActionAccuracy: 0.3571,
  officialBenchmark: summary.syntheticCases === 0 && summary.totalCases === 300,
  costBasis: "estimated_assumptions_not_actual_billing",
  notice:
    summary.syntheticCases > 0
      ? "Contains synthetic smoke cases; NOT the official 300-row sample_conversations.jsonl benchmark and NOT live AI accuracy."
      : "Deterministic extractor run (NOT live AI accuracy; costs are assumption-based estimates).",
  ...summary,
};

if (outArg) {
  fs.writeFileSync(path.resolve(outArg), JSON.stringify(report, null, 2) + "\n");
}
console.log(JSON.stringify(report, null, 2));
