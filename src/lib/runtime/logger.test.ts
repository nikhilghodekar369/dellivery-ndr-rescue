import { describe, it } from "node:test";
import assert from "node:assert/strict";

const { logSafeError } = await import("./logger.ts" as string) as typeof import("./logger");

describe("M6-C-04 safe error logger allowlist", () => {
  it("replaces custom error names containing sensitive text with UnknownError", () => {
    const err = new Error("raw secret message");
    err.name = "Customer_9876543210_PII";

    const entry = logSafeError({
      scope: "ops.test",
      code: "OPS_DB_ERROR",
      status: 503,
      err,
    });

    assert.equal(entry.errorName, "UnknownError");
    assert.ok(!JSON.stringify(entry).includes("9876543210"));
    assert.ok(!JSON.stringify(entry).includes("raw secret message"));
  });

  it("preserves allowlisted standard and domain error names", () => {
    const err = new Error("not logged");
    err.name = "TmsApiError";

    const entry = logSafeError({
      scope: "eval.test",
      code: "EVAL_TMS_ERROR",
      status: 502,
      err,
    });

    assert.equal(entry.errorName, "TmsApiError");
  });
});
