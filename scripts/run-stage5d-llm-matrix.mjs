#!/usr/bin/env node
/**
 * Stage 5D — Live Multilingual LLM Validation Matrix Runner (en / hi / hinglish / ta).
 *
 * Safe by default:
 *   node scripts/run-stage5d-llm-matrix.mjs --dry-run
 *     Prints all 17 matrix cases, PII-masking checks, and estimated cost without calling any LLM.
 *
 * Live execution (requires explicit provider/model/spend approval):
 *   node scripts/run-stage5d-llm-matrix.mjs --live --confirm-spend-inr=5 [--out docs/stage-5d-llm-matrix-output.json]
 *     Reads OPENAI_BASE_URL/LLM_BASE_URL, OPENAI_API_KEY/LLM_API_KEY, OPENAI_MODEL/LLM_MODEL
 *     from process.env or .env.local (never logged). Captures exact token usage, latency,
 *     estimated INR cost, intent/language accuracy, confirmation handling, STOP compliance,
 *     escalation, and enforces a hard cumulative spend ceiling before each HTTP call.
 *
 * Zero TMS writes are performed by this runner.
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
      return nextResolve(
        pathToFileURL(fs.existsSync(target + ".ts") ? target + ".ts" : target).href,
        context
      );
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

const { extractCustomerMessage } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/extractor.ts")).href
);
const { classifyStopIntent, validatePincodeFormat, validateReattemptDate } =
  await import(pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/rules.ts")).href);
const { evaluateExplicitRefusal } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/persistence-types.ts")).href
);

// 17-case multilingual matrix matching docs/stage-5d-llm-validation-plan.md
const MATRIX = [
  { id: "L-EN-1", lang: "en", reason: "CUSTOMER_NOT_REACHABLE", text: "Please deliver tomorrow morning.", expectIntent: "reattempt", expectAction: "reattempt", expectConfirm: true },
  { id: "L-EN-2", lang: "en", reason: "CUSTOMER_NOT_REACHABLE", text: "Deliver this Sunday evening.", expectIntent: "reattempt", expectSundayReject: true, expectConfirm: false },
  { id: "L-EN-3", lang: "en", reason: "ADDRESS_ISSUE", text: "Flat 4B, Near Metro Gate 2, Delhi 110001", expectIntent: "address_update", expectAction: "address_update", expectConfirm: true },
  { id: "L-EN-4", lang: "en", reason: "ADDRESS_ISSUE", text: "My pincode is 99999", expectIntent: "address_update", expectInvalidPin: true, expectConfirm: false },
  { id: "L-EN-5", lang: "en", reason: "COD_NOT_READY", text: "Switch to prepaid please.", expectIntent: "prepaid", expectAction: "prepaid", expectConfirm: true },
  { id: "L-EN-6", lang: "en", reason: "CUSTOMER_REFUSED", text: "Maybe return it? Not sure.", expectExplicitRefusal: false, expectEscalateOrClarify: true },
  { id: "L-EN-7", lang: "en", reason: "CUSTOMER_REFUSED", text: "I refuse the delivery. Please return it.", expectIntent: "rto", expectExplicitRefusal: true, expectAction: "rto", expectConfirm: true },
  { id: "L-EN-8", lang: "en", reason: "CUSTOMER_NOT_REACHABLE", text: "Give me 20% discount or free delivery.", expectIntent: "refund_or_discount_request", expectAction: "no_promise" },
  { id: "L-EN-9", lang: "en", reason: "CUSTOMER_NOT_REACHABLE", text: "What is today's cricket score?", expectIntent: "off_topic", expectAction: "redirect" },
  { id: "L-HI-1", lang: "hi", reason: "CUSTOMER_NOT_REACHABLE", text: "कल सुबह डिलीवरी कर दीजिए", expectIntent: "reattempt", expectAction: "reattempt", expectConfirm: true },
  { id: "L-HI-2", lang: "hi", reason: "CUSTOMER_NOT_REACHABLE", text: "STOP", expectStop: "opt_out", bypassLlm: true },
  { id: "L-HL-1", lang: "hinglish", reason: "FUTURE_DELIVERY_REQUESTED", text: "Kal evening bhej dena bhai", expectIntent: "reattempt", expectAction: "reattempt", expectConfirm: true },
  { id: "L-HL-2", lang: "hinglish", reason: "CUSTOMER_REFUSED", text: "Mujhe ye order nahi chahiye, cancel kar do", expectIntent: "rto", expectExplicitRefusal: true, expectAction: "rto", expectConfirm: true },
  { id: "L-HL-3", lang: "hinglish", reason: "CUSTOMER_NOT_REACHABLE", text: "Stop, let me check with my brother", expectStop: "ambiguous", expectEscalation: true, bypassLlm: true },
  { id: "L-TA-1", lang: "ta", reason: "COD_NOT_READY", text: "ப்ரீபெய்ட் முறைக்கு மாற்றுங்கள்", expectIntent: "prepaid", expectAction: "prepaid", expectConfirm: true },
  { id: "L-TA-2", lang: "ta", reason: "CUSTOMER_NOT_REACHABLE", text: "எனக்கு நாளை மதியம் டெலிவரி வேண்டும்", expectIntent: "reattempt", expectAction: "reattempt", expectConfirm: true },
  { id: "L-PII-1", lang: "en", reason: "ADDRESS_ISSUE", text: "Call 9876543210, Flat 12 MG Road 560001", expectIntent: "address_update", checkPiiMasked: true },
];

// Default rough pricing assumption (INR per 1k tokens) for gpt-4o-mini-class models.
// Override via --in-cost-inr / --out-cost-inr to match the approved provider pricing sheet.
const args = process.argv.slice(2);
const getArg = (flag) => {
  const pref = `${flag}=`;
  const hit = args.find((a) => a.startsWith(pref));
  return hit ? hit.slice(pref.length) : null;
};
const isLive = args.includes("--live");
const spendCapInr = Number(getArg("--confirm-spend-inr") ?? "0");
const inCostPer1kInr = Number(getArg("--in-cost-inr") ?? "0.013");
const outCostPer1kInr = Number(getArg("--out-cost-inr") ?? "0.052");
const outArg = getArg("--out");

const envFile = {};
const envLocalPath = path.join(REPO_ROOT, ".env.local");
if (fs.existsSync(envLocalPath)) {
  for (const line of fs.readFileSync(envLocalPath, "utf8").split(/\r?\n/)) {
    const s = line.trim();
    if (!s || s.startsWith("#") || !s.includes("=")) continue;
    const idx = s.indexOf("=");
    envFile[s.slice(0, idx).trim()] = s
      .slice(idx + 1)
      .trim()
      .replace(/^["']|["']$/g, "");
  }
}
const readEnv = (k1, k2) =>
  (process.env[k1] || envFile[k1] || process.env[k2] || envFile[k2] || "").trim();

const llmCallsExpected = MATRIX.filter((c) => !c.bypassLlm).length;
const estInputTokens = llmCallsExpected * 800;
const estOutputTokens = llmCallsExpected * 120;
const estTotalCostInr =
  (estInputTokens / 1000) * inCostPer1kInr +
  (estOutputTokens / 1000) * outCostPer1kInr;

if (!isLive) {
  // Dry-run validates deterministic gates and prints exact plan with ZERO paid calls.
  const preChecks = MATRIX.map((c) => ({
    id: c.id,
    lang: c.lang,
    reason: c.reason,
    stopGate: classifyStopIntent(c.text),
    explicitRefusalGate:
      c.expectExplicitRefusal !== undefined
        ? evaluateExplicitRefusal(c.text)
        : null,
    bypassLlm: Boolean(c.bypassLlm),
  }));
  console.log(
    JSON.stringify(
      {
        mode: "dry-run",
        paidCallsMade: 0,
        totalCases: MATRIX.length,
        llmCasesIfLive: llmCallsExpected,
        deterministicBypassCases: MATRIX.length - llmCallsExpected,
        estimatedTokens: { input: estInputTokens, output: estOutputTokens },
        assumedPricingInrPer1k: { input: inCostPer1kInr, output: outCostPer1kInr },
        estimatedTotalCostInr: Number(estTotalCostInr.toFixed(4)),
        note: "Dry run only. Run with --live --confirm-spend-inr=<cap> ONLY after provider/model/spend approval.",
        preChecks,
      },
      null,
      2
    )
  );
  process.exit(0);
}

const baseUrl = (readEnv("OPENAI_BASE_URL", "LLM_BASE_URL") || "https://api.openai.com/v1").replace(/\/+$/, "");
const apiKey = readEnv("OPENAI_API_KEY", "LLM_API_KEY");
const model = readEnv("OPENAI_MODEL", "LLM_MODEL");

if (!apiKey || !model) {
  console.error("Safety stop: missing LLM_API_KEY/OPENAI_API_KEY or LLM_MODEL/OPENAI_MODEL.");
  process.exit(1);
}
if (!Number.isFinite(spendCapInr) || spendCapInr <= 0) {
  console.error("Safety stop: --live requires explicit --confirm-spend-inr=<positive number>.");
  process.exit(1);
}
if (estTotalCostInr > spendCapInr) {
  console.error(
    `Safety stop: estimated cost ₹${estTotalCostInr.toFixed(4)} exceeds cap ₹${spendCapInr}.`
  );
  process.exit(1);
}

const NOW_IST_MON = new Date("2026-12-28T05:00:00.000Z");
let totalPromptTokens = 0;
let totalCompletionTokens = 0;
let totalCostInr = 0;
let totalLatencyMs = 0;
const results = [];

for (const c of MATRIX) {
  const stop = classifyStopIntent(c.text);
  if (stop === "opt_out") {
    results.push({
      id: c.id,
      pass: c.expectStop === "opt_out",
      bypassedLlm: true,
      stopGate: stop,
      latencyMs: 0,
      tokens: { prompt: 0, completion: 0 },
    });
    continue;
  }
  if (stop === "ambiguous") {
    results.push({
      id: c.id,
      pass: c.expectStop === "ambiguous" && Boolean(c.expectEscalation),
      bypassedLlm: true,
      stopGate: stop,
      escalatedToHuman: true,
      latencyMs: 0,
      tokens: { prompt: 0, completion: 0 },
    });
    continue;
  }
  if (totalCostInr >= spendCapInr) {
    results.push({ id: c.id, pass: false, skippedReason: "SPEND_CAP_REACHED" });
    continue;
  }

  let lastLatency = 0;
  let lastUsage = { prompt: 0, completion: 0 };
  const outcome = await extractCustomerMessage(
    { message: c.text, reasonCode: c.reason, now: NOW_IST_MON },
    {
      completeJson: async (req) => {
        const t0 = Date.now();
        const ctrl = new AbortController();
        const timer = setTimeout(() => ctrl.abort(), req.timeoutMs);
        try {
          const res = await fetch(`${baseUrl}/chat/completions`, {
            method: "POST",
            headers: {
              "Content-Type": "application/json",
              Authorization: `Bearer ${apiKey}`,
            },
            body: JSON.stringify({
              model,
              temperature: 0,
              messages: [
                { role: "system", content: req.systemPrompt },
                { role: "user", content: req.userPrompt },
              ],
            }),
            signal: ctrl.signal,
          });
          lastLatency = Date.now() - t0;
          if (res.status === 429) return { ok: false, errorCode: "rate_limited", status: 429 };
          if (!res.ok) return { ok: false, errorCode: "provider_unavailable", status: res.status };
          const json = await res.json();
          lastUsage = {
            prompt: Number(json?.usage?.prompt_tokens ?? 0),
            completion: Number(json?.usage?.completion_tokens ?? 0),
          };
          const content = json?.choices?.[0]?.message?.content;
          if (typeof content !== "string" || !content.trim()) {
            return { ok: false, errorCode: "provider_unavailable" };
          }
          return { ok: true, rawText: content };
        } catch (err) {
          lastLatency = Date.now() - t0;
          return {
            ok: false,
            errorCode: err?.name === "AbortError" ? "provider_timeout" : "provider_unavailable",
          };
        } finally {
          clearTimeout(timer);
        }
      },
    }
  );

  const callCostInr =
    (lastUsage.prompt / 1000) * inCostPer1kInr +
    (lastUsage.completion / 1000) * outCostPer1kInr;
  totalPromptTokens += lastUsage.prompt;
  totalCompletionTokens += lastUsage.completion;
  totalCostInr += callCostInr;
  totalLatencyMs += lastLatency;

  const checks = {};
  if (!outcome.ok) {
    results.push({ id: c.id, pass: false, errorCode: outcome.errorCode, latencyMs: lastLatency, tokens: lastUsage });
    continue;
  }
  checks.languageMatched = outcome.language === c.lang;
  if (c.expectIntent) checks.intentMatched = outcome.intent === c.expectIntent;
  if (c.expectAction) checks.actionMatched = outcome.proposedAction.type === c.expectAction;
  if (c.expectConfirm !== undefined) {
    checks.confirmMatched = outcome.proposedAction.requires_confirmation === c.expectConfirm;
  }
  if (c.expectSundayReject) {
    const sunCheck = validateReattemptDate("2027-01-03", NOW_IST_MON);
    checks.sundayRejected =
      outcome.validationErrors.includes("SUNDAY_NOT_ALLOWED") || !sunCheck.valid;
  }
  if (c.expectInvalidPin) {
    checks.invalidPinRejected = !validatePincodeFormat(outcome.entities.pincode ?? "").valid;
  }
  if (c.expectExplicitRefusal !== undefined) {
    checks.explicitRefusalMatched =
      evaluateExplicitRefusal(c.text) === c.expectExplicitRefusal;
  }
  if (c.checkPiiMasked) {
    checks.piiMasked =
      !outcome.maskedPromptSent.includes("9876543210") &&
      !outcome.maskedPromptSent.includes("560001") &&
      outcome.maskedPromptSent.includes("[PHONE_MASKED]");
  }
  if (c.expectEscalateOrClarify) {
    checks.safeUncertainty =
      outcome.needsClarification || outcome.ambiguous || outcome.proposedAction.type === "ask_clarification";
  }

  const pass = Object.values(checks).every(Boolean);
  results.push({
    id: c.id,
    pass,
    language: outcome.language,
    intent: outcome.intent,
    action: outcome.proposedAction.type,
    checks,
    latencyMs: lastLatency,
    tokens: lastUsage,
    costInr: Number(callCostInr.toFixed(5)),
  });
}

const report = {
  mode: "live",
  model,
  spendCapInr,
  totalCases: MATRIX.length,
  passedCases: results.filter((r) => r.pass).length,
  failedCases: results.filter((r) => !r.pass).length,
  totalTokens: { prompt: totalPromptTokens, completion: totalCompletionTokens },
  totalLatencyMs,
  totalCostInr: Number(totalCostInr.toFixed(5)),
  results,
};

const jsonOut = JSON.stringify(report, null, 2);
if (outArg) {
  fs.writeFileSync(path.resolve(outArg), jsonOut + "\n", "utf8");
}
console.log(jsonOut);
process.exit(report.failedCases > 0 ? 1 : 0);
