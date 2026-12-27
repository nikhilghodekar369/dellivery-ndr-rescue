import { describe, it } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import nodeModule from "node:module";
import path from "node:path";
import { pathToFileURL } from "node:url";

const SRC_ROOT = path.resolve(process.cwd(), "src");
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
    if (specifier.startsWith("@/")) {
      return { url: pathToFileURL(path.join(SRC_ROOT, `${specifier.slice(2)}.ts`)).href, shortCircuit: true };
    }
    const parentUrl = (context as { parentURL?: string }).parentURL ?? "";
    if (
      !parentUrl.includes("node_modules") &&
      (specifier.startsWith("./") || specifier.startsWith("../")) &&
      !path.extname(specifier)
    ) {
      return nextResolve(`${specifier}.ts`, context);
    }
    return nextResolve(specifier, context);
  },
});

const {
  GOLD_ACTIONS,
  estimateCaseCostInr,
  parseSampleConversationsJsonl,
  runEvalHarness,
  shouldRejectPincode,
} = await import("./harness");

describe("G1 evaluation harness", () => {
  it("parses all 9 gold.action outcomes across 4 languages from synthetic JSONL smoke fixture", async () => {
    const fixturePath = path.join(
      process.cwd(),
      "src/lib/eval/fixtures/synthetic-eval-cases.jsonl"
    );
    const rows = parseSampleConversationsJsonl(fs.readFileSync(fixturePath, "utf8"));
    assert.equal(rows.length, 14);
    assert.ok(rows.every((r) => r.synthetic === true));

    const coveredActions = new Set(rows.map((r) => r.gold.action));
    for (const action of GOLD_ACTIONS) {
      assert.ok(coveredActions.has(action), `Missing gold action ${action}`);
    }

    const summary = await runEvalHarness({
      rows,
      runner: (row) => {
        if (shouldRejectPincode(row)) {
          return {
            predictedAction: "address_update",
            predictedLanguage: row.gold.language ?? "en",
            pincodeRejected: true,
            tmsWriteAttempted: false,
            tmsVerified: false,
            inputTokens: 200,
            outputTokens: 60,
            outboundTurns: 2,
          };
        }
        return {
          predictedAction: row.gold.action,
          predictedLanguage: row.gold.language ?? "en",
          tmsWriteAttempted: ["reattempt", "address_update", "prepaid", "rto", "opt_out"].includes(
            row.gold.action
          ),
          tmsVerified: ["reattempt", "address_update", "prepaid"].includes(
            row.gold.action
          ),
          inputTokens: 200,
          outputTokens: 60,
          outboundTurns: 2,
        };
      },
    });

    assert.equal(summary.totalCases, 14);
    assert.equal(summary.syntheticCases, 14);
    assert.equal(summary.actionAccuracy, 1);
    assert.equal(summary.languageAccuracy, 1);
    assert.equal(summary.stopComplianceRate, 1);
    assert.equal(summary.pincodeRejectAccuracy, 1);
    assert.equal(summary.falseWriteBackRate, 0);
    assert.equal(summary.invalidActionRate, 0);
    assert.ok(summary.verifiedRescueRate > 0);
    assert.ok(summary.costPerConversationInr > 0);
    assert.ok(summary.costPerVerifiedRescueInr !== null && summary.costPerVerifiedRescueInr > 0);
  });

  it("flags false write-backs, STOP violations, and malformed JSONL", async () => {
    assert.throws(() => parseSampleConversationsJsonl("{not-json"));
    assert.throws(() =>
      parseSampleConversationsJsonl(JSON.stringify({ gold: { action: "bogus" } }))
    );

    const rows = parseSampleConversationsJsonl(
      [
        JSON.stringify({
          id: "bad-stop",
          gold: { action: "opt_out", language: "en" },
        }),
        JSON.stringify({
          id: "bad-pin",
          pincode: "1234",
          must_reject_pincode: true,
          gold: { action: "address_update", must_reject_pincode: true },
        }),
      ].join("\n")
    );

    const summary = await runEvalHarness({
      rows,
      runner: (row) =>
        row.id === "bad-stop"
          ? { predictedAction: "reattempt", tmsWriteAttempted: true }
          : { predictedAction: "address_update", pincodeRejected: false, tmsWriteAttempted: true },
    });

    assert.equal(summary.stopComplianceRate, 0);
    assert.equal(summary.pincodeRejectAccuracy, 0);
    assert.equal(summary.falseWriteBackRate, 1);
    assert.equal(summary.invalidActionRate, 0.5);
    assert.equal(summary.costPerVerifiedRescueInr, null);
    assert.ok(
      estimateCaseCostInr({ inputTokens: 1000, outputTokens: 1000, outboundTurns: 1 }) > 0
    );
  });
});
