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

  it("CLI harness uses real deterministic extractor without fixture-label leakage", async () => {
    const { execFileSync } = await import("node:child_process");
    const os = await import("node:os");
    const tmpFile = path.join(os.tmpdir(), `dellivery-eval-test-${Date.now()}.jsonl`);
    const cases = [
      // Adversarial gold label: text is reattempt, gold says opt_out -> must NOT copy gold
      {
        id: "adv-gold-leak",
        synthetic: true,
        reason_code: "CUSTOMER_NOT_REACHABLE",
        language: "en",
        customer_message: "Please deliver tomorrow morning.",
        gold: { action: "opt_out", language: "ta" },
      },
      // Adversarial pincode annotation: text has valid 6-digit pincode, fixture marks must_reject_pincode
      {
        id: "adv-pin-leak",
        synthetic: true,
        reason_code: "ADDRESS_ISSUE",
        language: "en",
        customer_message: "Update address to Flat 12, Near Park, Delhi 110001",
        pincode: "99999",
        must_reject_pincode: true,
        gold: { action: "address_update", language: "en", must_reject_pincode: true },
      },
      // STOP must classify opt_out with tmsWriteAttempted=false (no false write-back)
      {
        id: "adv-stop",
        synthetic: true,
        reason_code: "CUSTOMER_NOT_REACHABLE",
        language: "en",
        customer_message: "STOP",
        gold: { action: "opt_out", language: "en" },
      },
      // Empty message handled at conversation-state layer as no_reply
      {
        id: "adv-empty",
        synthetic: true,
        reason_code: "CUSTOMER_NOT_REACHABLE",
        language: "en",
        customer_message: "",
        gold: { action: "no_reply", language: "en" },
      },
      // Ambiguous refusal / non-explicit RTO must NOT be authorized as rto
      {
        id: "adv-rto-ambiguous",
        synthetic: true,
        reason_code: "CUSTOMER_REFUSED",
        language: "en",
        customer_message: "I didn't order this.",
        gold: { action: "rto", language: "en" },
      },
      // Hindi invalid pincode must be detected from text and rejected without TMS write
      {
        id: "adv-hi-pin-invalid",
        synthetic: true,
        reason_code: "ADDRESS_ISSUE",
        language: "hi",
        customer_message: "मेरा पिनकोड 99999 है",
        gold: { action: "address_update", language: "hi", must_reject_pincode: true },
      },
      // Hindi valid pincode must NOT be falsely rejected
      {
        id: "adv-hi-pin-valid",
        synthetic: true,
        reason_code: "ADDRESS_ISSUE",
        language: "hi",
        customer_message: "मेरा पिनकोड 400001 है",
        gold: { action: "address_update", language: "hi" },
      },
    ];
    fs.writeFileSync(tmpFile, cases.map((c) => JSON.stringify(c)).join("\n") + "\n");
    try {
      const stdout = execFileSync(
        process.execPath,
        [path.join(process.cwd(), "scripts/run-eval-harness.mjs"), "--file", tmpFile],
        { encoding: "utf8" }
      );
      const report = JSON.parse(stdout) as {
        cases: Array<{
          id: string;
          predictedAction: string;
          predictedLanguage: string | null;
          pincodeRejectedCorrectly: boolean | null;
          tmsWriteAttempted: boolean;
          falseWriteBack: boolean;
        }>;
      };
      const byId = new Map(report.cases.map((c) => [c.id, c]));
      assert.equal(byId.get("adv-gold-leak")?.predictedAction, "reattempt");
      assert.equal(byId.get("adv-gold-leak")?.predictedLanguage, "en");
      assert.equal(byId.get("adv-pin-leak")?.pincodeRejectedCorrectly, false);
      assert.equal(byId.get("adv-stop")?.predictedAction, "opt_out");
      assert.equal(byId.get("adv-stop")?.tmsWriteAttempted, false);
      assert.equal(byId.get("adv-stop")?.falseWriteBack, false);
      assert.equal(byId.get("adv-empty")?.predictedAction, "no_reply");
      assert.equal(byId.get("adv-rto-ambiguous")?.predictedAction, "ask_clarification");
      assert.equal(byId.get("adv-hi-pin-invalid")?.predictedAction, "address_update");
      assert.equal(byId.get("adv-hi-pin-invalid")?.predictedLanguage, "hi");
      assert.equal(byId.get("adv-hi-pin-invalid")?.pincodeRejectedCorrectly, true);
      assert.equal(byId.get("adv-hi-pin-invalid")?.tmsWriteAttempted, false);
      assert.equal(byId.get("adv-hi-pin-valid")?.predictedLanguage, "hi");
      assert.equal(byId.get("adv-hi-pin-valid")?.pincodeRejectedCorrectly, null);
      assert.equal(byId.get("adv-hi-pin-valid")?.tmsWriteAttempted, false);
    } finally {
      if (fs.existsSync(tmpFile)) fs.unlinkSync(tmpFile);
    }
  });

  it("supports official v1.1 customer_turns and string/null must_reject_pincode without silent coercion", () => {
    const validOfficial = parseSampleConversationsJsonl(
      [
        JSON.stringify({
          conversation_id: "CONV001",
          reason_code: "ADDRESS_ISSUE",
          language: "en",
          city: "Bengaluru",
          brand: "Bewakoof",
          customer_turns: [
            "Flat 302, Shanti Apartments, near SBI ATM, pincode 560038",
            "Yes, correct",
          ],
          gold: {
            action: "address_update",
            line1: "Flat 302, Shanti Apartments",
            landmark: "SBI ATM",
            pincode: "560038",
            must_reject_pincode: null,
          },
        }),
        JSON.stringify({
          conversation_id: "CONV055",
          reason_code: "ADDRESS_ISSUE",
          language: "hinglish",
          city: "Pune",
          brand: "Snitch",
          customer_turns: ["Address galat hai, pin 41102"],
          gold: {
            action: "address_update",
            pincode: "41102",
            must_reject_pincode: "41102",
          },
        }),
      ].join("\n")
    );
    assert.equal(validOfficial.length, 2);
    assert.equal(shouldRejectPincode(validOfficial[0]), false);
    assert.equal(shouldRejectPincode(validOfficial[1]), true);

    // Invalid non-numeric string must_reject_pincode must throw rather than coerce
    assert.throws(() =>
      parseSampleConversationsJsonl(
        JSON.stringify({
          conversation_id: "BAD001",
          customer_turns: ["hi"],
          gold: { action: "address_update", must_reject_pincode: "yes-invalid" },
        })
      )
    );
  });

  it("estimates outboundTurns cost accurately for 0, 1, 2, and 3 customer turns", async () => {
    const { execFileSync } = await import("node:child_process");
    const os = await import("node:os");
    const tmpFile = path.join(os.tmpdir(), `dellivery-cost-test-${Date.now()}.jsonl`);
    const rows = [
      { id: "t0", reason_code: "CUSTOMER_NOT_REACHABLE", customer_turns: [], gold: { action: "no_reply" } },
      { id: "t1", reason_code: "CUSTOMER_NOT_REACHABLE", customer_turns: ["Please deliver tomorrow morning."], gold: { action: "reattempt" } },
      { id: "t2", reason_code: "CUSTOMER_NOT_REACHABLE", customer_turns: ["Please deliver tomorrow morning.", "Yes, correct"], gold: { action: "reattempt" } },
      { id: "t3", reason_code: "CUSTOMER_NOT_REACHABLE", customer_turns: ["Please deliver tomorrow morning.", "Actually evening", "Yes, correct"], gold: { action: "reattempt" } },
    ];
    fs.writeFileSync(tmpFile, rows.map((r) => JSON.stringify(r)).join("\n") + "\n");
    try {
      const stdout = execFileSync(
        process.execPath,
        [path.join(process.cwd(), "scripts/run-eval-harness.mjs"), "--file", tmpFile],
        { encoding: "utf8" }
      );
      const report = JSON.parse(stdout) as { cases: Array<{ id: string; costInr: number }> };
      const byId = new Map(report.cases.map((c) => [c.id, c.costInr]));
      // Default model: 0.25 infra + 0.35 * outboundTurns
      assert.equal(byId.get("t0"), 0.25);
      assert.equal(byId.get("t1"), 0.6);
      assert.equal(byId.get("t2"), 0.95);
      assert.equal(byId.get("t3"), 1.3);
    } finally {
      if (fs.existsSync(tmpFile)) fs.unlinkSync(tmpFile);
    }
  });
});
