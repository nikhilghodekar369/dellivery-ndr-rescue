import { describe, it } from "node:test";
import assert from "node:assert/strict";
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
      return {
        url: pathToFileURL(path.join(SRC_ROOT, `${specifier.slice(2)}.ts`)).href,
        shortCircuit: true,
      };
    }
    const parentUrl = (context as { parentURL?: string }).parentURL ?? "";
    if (
      !parentUrl.includes("node_modules") &&
      (specifier.startsWith("./") || specifier.startsWith("../")) &&
      !specifier.endsWith(".ts")
    ) {
      return nextResolve(`${specifier}.ts`, context);
    }
    return nextResolve(specifier, context);
  },
});

const {
  CAUSAL_CORRELATION_PROFILE_VERSION,
  evaluateCausalReadBackEvidence,
  evaluateReadBackEvidence,
} = await import("./tms-reconciliation-worker");

const BASE = {
  action: "reattempt" as const,
  expectedAwb: "AWB-100",
  expectedOperationId: "op-100",
  expectedIdempotencyKey: "op:auth:100",
  beforeVersion: 1,
  dispatchIntentAt: "2026-12-28T06:00:00.000Z",
  observedAt: "2026-12-28T06:00:10.000Z",
  expectedStateMatched: true,
};

describe("M4 Option A: forward-compatible causal correlation profile (offline only)", () => {
  it("1. verifies applied on exact idempotency_key + newer source_version + fresh timestamp", () => {
    assert.equal(CAUSAL_CORRELATION_PROFILE_VERSION, "causal-correlation-v1-offline-only");
    const res = evaluateCausalReadBackEvidence({
      ...BASE,
      response: {
        awb: "AWB-100",
        idempotency_key: "op:auth:100",
        source_version: 2,
        source_updated_at: "2026-12-28T06:00:05.000Z",
      },
    });
    assert.equal(res.classification, "verified_applied");
  });

  it("2. verifies applied on exact operation_id + newer source_version + fresh timestamp", () => {
    const res = evaluateCausalReadBackEvidence({
      ...BASE,
      response: {
        awb: "AWB-100",
        operation_id: "op-100",
        source_version: 2,
        source_updated_at: "2026-12-28T06:00:05.000Z",
      },
    });
    assert.equal(res.classification, "verified_applied");
  });

  it("3. classifies matching state without correlation as state_matches_unattributed", () => {
    const res = evaluateCausalReadBackEvidence({
      ...BASE,
      response: {
        awb: "AWB-100",
        source_version: 2,
        source_updated_at: "2026-12-28T06:00:05.000Z",
      },
    });
    assert.equal(res.classification, "state_matches_unattributed");
    assert.ok(res.evidenceCodes.includes("NO_CORRELATION_FIELDS"));
  });

  it("4-5. never verifies mismatched idempotency_key or mismatched operation_id", () => {
    const badIdem = evaluateCausalReadBackEvidence({
      ...BASE,
      response: {
        awb: "AWB-100",
        idempotency_key: "op:auth:OTHER",
        source_version: 2,
        source_updated_at: "2026-12-28T06:00:05.000Z",
      },
    });
    assert.equal(badIdem.classification, "state_matches_unattributed");
    assert.ok(badIdem.evidenceCodes.includes("IDEMPOTENCY_KEY_MISMATCH"));

    const badOp = evaluateCausalReadBackEvidence({
      ...BASE,
      response: {
        awb: "AWB-100",
        operation_id: "op-OTHER",
        source_version: 2,
        source_updated_at: "2026-12-28T06:00:05.000Z",
      },
    });
    assert.equal(badOp.classification, "state_matches_unattributed");
    assert.ok(badOp.evidenceCodes.includes("OPERATION_ID_MISMATCH"));
  });

  it("6-7. rejects stale or missing freshness timestamp as inconclusive", () => {
    const stale = evaluateCausalReadBackEvidence({
      ...BASE,
      response: {
        awb: "AWB-100",
        operation_id: "op-100",
        source_version: 2,
        source_updated_at: "2026-12-28T05:59:59.000Z",
      },
    });
    assert.equal(stale.classification, "inconclusive");
    assert.ok(stale.evidenceCodes.includes("STALE_OR_INVALID_TIMESTAMP"));

    const missing = evaluateCausalReadBackEvidence({
      ...BASE,
      response: {
        awb: "AWB-100",
        operation_id: "op-100",
        source_version: 2,
      },
    });
    assert.equal(missing.classification, "inconclusive");
    assert.ok(missing.evidenceCodes.includes("MISSING_FRESHNESS_TIMESTAMP"));
  });

  it("8-9. rejects missing or unchanged source_version as inconclusive", () => {
    const missingVer = evaluateCausalReadBackEvidence({
      ...BASE,
      response: {
        awb: "AWB-100",
        operation_id: "op-100",
        source_updated_at: "2026-12-28T06:00:05.000Z",
      },
    });
    assert.equal(missingVer.classification, "inconclusive");
    assert.ok(missingVer.evidenceCodes.includes("MISSING_SOURCE_VERSION"));

    const sameVer = evaluateCausalReadBackEvidence({
      ...BASE,
      response: {
        awb: "AWB-100",
        operation_id: "op-100",
        source_version: 1,
        source_updated_at: "2026-12-28T06:00:05.000Z",
      },
    });
    assert.equal(sameVer.classification, "inconclusive");
    assert.ok(sameVer.evidenceCodes.includes("SOURCE_VERSION_NOT_NEWER"));
  });

  it("10. rejects contradictory shipment state even with matching correlation and newer version", () => {
    const res = evaluateCausalReadBackEvidence({
      ...BASE,
      expectedStateMatched: false,
      response: {
        awb: "AWB-100",
        operation_id: "op-100",
        source_version: 2,
        source_updated_at: "2026-12-28T06:00:05.000Z",
      },
    });
    assert.equal(res.classification, "inconclusive");
    assert.ok(res.evidenceCodes.includes("CONTRADICTORY_SHIPMENT_STATE"));
  });

  it("11. active sandbox profile (evaluateReadBackEvidence) never reports verified_applied", () => {
    const res = evaluateReadBackEvidence({
      action: "reattempt",
      expectedAwb: "AWB-100",
      response: {
        awb: "AWB-100",
        status: "REATTEMPT_SCHEDULED",
        next_attempt: { date: "2026-12-29", slot: "morning" },
        operation_id: "op-100",
        idempotency_key: "op:auth:100",
        source_version: 2,
        source_updated_at: "2026-12-28T06:00:05.000Z",
      },
    });
    assert.notEqual(res.classification, "verified_applied");
    assert.equal(res.classification, "state_matches_unattributed");
  });

  it("12. rejects future timestamps beyond allowedClockSkewMs and accepts within tolerance", () => {
    const tooFuture = evaluateCausalReadBackEvidence({
      ...BASE,
      observedAt: "2026-12-28T06:00:10.000Z",
      allowedClockSkewMs: 5 * 60 * 1000,
      response: {
        awb: "AWB-100",
        operation_id: "op-100",
        source_version: 2,
        source_updated_at: "2026-12-28T06:10:00.000Z",
      },
    });
    assert.equal(tooFuture.classification, "inconclusive");
    assert.ok(tooFuture.evidenceCodes.includes("FUTURE_TIMESTAMP_EXCEEDS_SKEW"));

    const withinSkew = evaluateCausalReadBackEvidence({
      ...BASE,
      observedAt: "2026-12-28T06:00:10.000Z",
      allowedClockSkewMs: 5 * 60 * 1000,
      response: {
        awb: "AWB-100",
        operation_id: "op-100",
        source_version: 2,
        source_updated_at: "2026-12-28T06:02:00.000Z",
      },
    });
    assert.equal(withinSkew.classification, "verified_applied");
  });

  it("13. fails closed when observedAt is missing, invalid, or allowedClockSkewMs is negative", () => {
    const missingObserved = evaluateCausalReadBackEvidence({
      ...BASE,
      observedAt: "" as string,
      response: {
        awb: "AWB-100",
        operation_id: "op-100",
        source_version: 2,
        source_updated_at: "2026-12-28T06:00:05.000Z",
      },
    });
    assert.equal(missingObserved.classification, "inconclusive");
    assert.ok(missingObserved.evidenceCodes.includes("MISSING_OBSERVED_AT_TIMESTAMP"));

    const invalidSkew = evaluateCausalReadBackEvidence({
      ...BASE,
      allowedClockSkewMs: -1,
      response: {
        awb: "AWB-100",
        operation_id: "op-100",
        source_version: 2,
        source_updated_at: "2026-12-28T06:00:05.000Z",
      },
    });
    assert.equal(invalidSkew.classification, "inconclusive");
    assert.ok(invalidSkew.evidenceCodes.includes("FUTURE_TIMESTAMP_EXCEEDS_SKEW"));
  });

  it("14. rejects unsafe integer source_version or beforeVersion as inconclusive", () => {
    const unsafeSource = evaluateCausalReadBackEvidence({
      ...BASE,
      beforeVersion: 1,
      response: {
        awb: "AWB-100",
        operation_id: "op-100",
        source_version: Number.MAX_SAFE_INTEGER + 1,
        source_updated_at: "2026-12-28T06:00:05.000Z",
      },
    });
    assert.equal(unsafeSource.classification, "inconclusive");
    assert.ok(unsafeSource.evidenceCodes.includes("MISSING_SOURCE_VERSION"));

    const unsafeBefore = evaluateCausalReadBackEvidence({
      ...BASE,
      beforeVersion: Number.MAX_SAFE_INTEGER + 1,
      response: {
        awb: "AWB-100",
        operation_id: "op-100",
        source_version: Number.MAX_SAFE_INTEGER + 2,
        source_updated_at: "2026-12-28T06:00:05.000Z",
      },
    });
    assert.equal(unsafeBefore.classification, "inconclusive");
  });
});
