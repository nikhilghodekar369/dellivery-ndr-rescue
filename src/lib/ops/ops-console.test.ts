import { describe, it } from "node:test";
import assert from "node:assert/strict";
import nodeModule from "node:module";
import path from "node:path";
import { pathToFileURL } from "node:url";
import type { Pool } from "pg";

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

const { describeOperationWithdrawal, OperationsReadRepository } = await import("./read-repository");

describe("M5 OperationsReadRepository", () => {
  it("returns failedOperations count and excludes resolved external conflicts", async () => {
    const queries: Array<{ sql: string; params: unknown[] }> = [];
    const mockPool = {
      query: async (sql: string, params: unknown[]) => {
        queries.push({ sql, params });
        if (sql.includes("FILTER (WHERE ai_paused")) {
          return { rows: [{ total: "4", paused: "1", contacted: "4", resolved: "1" }] };
        }
        if (sql.includes("GROUP BY state")) {
          return { rows: [{ state: "AWAITING_CUSTOMER", cnt: "3" }, { state: "FAILED", cnt: "1" }] };
        }
        if (sql.includes("FILTER (WHERE status = 'failed')")) {
          return { rows: [{ pending: "1", unknown: "1", failed: "2" }] };
        }
        if (sql.includes("verified_rescued")) {
          return {
            rows: [
              {
                verified_rescued: "1",
                submitted_unverified: "2",
                avg_resolve_minutes: "12.5",
              },
            ],
          };
        }
        return { rows: [{ cnt: "1" }] };
      },
    } as unknown as Pool;

    const repo = new OperationsReadRepository(mockPool);
    const summary = await repo.getSummary("tenant-1");

    assert.equal(summary.totalConversations, 4);
    assert.equal(summary.aiPausedCount, 1);
    assert.equal(summary.pendingOperations, 1);
    assert.equal(summary.unknownOperations, 1);
    assert.equal(summary.failedOperations, 2);
    assert.equal(summary.unresolvedConflicts, 1);
    assert.equal(summary.contactedCount, 4);
    assert.equal(summary.resolvedCount, 1);
    assert.equal(summary.verifiedRescuedCount, 1);
    assert.equal(summary.submittedUnverifiedCount, 2);
    assert.equal(summary.rescuedRatePct, 25);
    assert.equal(summary.avgTimeToResolveMinutes, 12.5);
    assert.ok(queries.every((q) => q.params[0] === "tenant-1"));
    assert.ok(queries.some((q) => q.sql.includes("NOT EXISTS")));
  });

  it("applies parameterized search (escaping LIKE wildcards) and enum filters", async () => {
    let capturedSql = "";
    let capturedParams: unknown[] = [];
    const mockPool = {
      query: async (sql: string, params: unknown[]) => {
        capturedSql = sql;
        capturedParams = params;
        return {
          rows: [
            {
              id: "conv-1",
              ndr_id: "ndr-1",
              awb: "AWB_100%",
              brand_id: "acme",
              reason_code: "ADDRESS_ISSUE",
              state: "ACTION_PENDING",
              ai_paused: false,
              reminder_status: "none",
              latest_op_status: "failed",
              latest_op_action: "address_update",
              latest_op_verified: false,
              updated_at: "2026-12-27T10:00:00.000Z",
            },
          ],
        };
      },
    } as unknown as Pool;

    const repo = new OperationsReadRepository(mockPool);
    const items = await repo.listQueue("tenant-1", {
      search: "AWB_100%",
      state: "ACTION_PENDING",
      operationStatus: "failed",
      reasonCode: "ADDRESS_ISSUE",
      limit: 25,
    });

    assert.equal(items.length, 1);
    assert.equal(items[0].latestOperationStatus, "failed");
    assert.equal(items[0].latestOperationVerified, false);
    assert.ok(capturedSql.includes("ESCAPE '\\'"));
    assert.deepEqual(capturedParams, [
      "tenant-1",
      "%AWB\\_100\\%%",
      "ACTION_PENDING",
      "ADDRESS_ISSUE",
      "failed",
      25,
    ]);
  });

  it("returns tenant-scoped case details with PII-masked messages, ops, and timeline", async () => {
    const mockPool = {
      query: async (sql: string, params: unknown[]) => {
        assert.equal(params[0], "tenant-1");
        if (sql.includes("FROM conversations")) {
          if (params[1] === "missing") return { rows: [] };
          return {
            rows: [
              {
                id: "conv-1",
                ndr_id: "ndr-1",
                awb: "AWB1",
                brand_id: "acme",
                reason_code: "ADDRESS_ISSUE",
                state: "HUMAN_TAKEOVER",
                ai_paused: true,
                reminder_count: 1,
                reminder_status: "cancelled",
                updated_at: "2026-12-27T10:00:00.000Z",
              },
            ],
          };
        }
        if (sql.includes("FROM messages")) {
          return {
            rows: [
              {
                id: "msg-1",
                direction: "inbound",
                language: "en",
                delivery_status: "received",
                suppressed_by_control: false,
                raw_text_encrypted: "cipher:Call me at 9876543210 Flat 42 Park Rd 110001",
                created_at: "2026-12-27T10:01:00.000Z",
              },
              {
                id: "msg-2",
                direction: "outbound",
                language: "en",
                delivery_status: "accepted",
                suppressed_by_control: true,
                raw_text_encrypted: "bad-cipher",
                created_at: "2026-12-27T10:02:00.000Z",
              },
            ],
          };
        }
        if (sql.includes("FROM operations")) {
          return {
            rows: [
              {
                id: "op-1",
                action: "address_update",
                status: "unknown",
                verification_status: "unverified",
                tms_verified: false,
                attempts: 1,
                last_error_code: "TIMEOUT",
                suppressed_by_withdrawal: true,
                created_at: "2026-12-27T10:03:00.000Z",
                updated_at: "2026-12-27T10:03:30.000Z",
              },
            ],
          };
        }
        return {
          rows: [
            {
              id: "tl-1",
              event_type: "HUMAN_TAKEOVER",
              payload: { previous_state: "ACTION_PENDING" },
              created_at: "2026-12-27T10:04:00.000Z",
            },
          ],
        };
      },
    } as unknown as Pool;

    const repo = new OperationsReadRepository(mockPool);
    assert.equal(await repo.getCaseDetail("tenant-1", "missing"), null);

    const detail = await repo.getCaseDetail(
      "tenant-1",
      "conv-1",
      ({ ciphertext }) => {
        if (!ciphertext.startsWith("cipher:")) throw new Error("bad key");
        return ciphertext.slice(7);
      }
    );
    assert.ok(detail);
    assert.equal(detail.messages[0].text.includes("9876543210"), false);
    assert.equal(detail.messages[0].text.includes("110001"), false);
    assert.equal(detail.messages[0].text.includes("[PHONE_MASKED]"), true);
    assert.equal(detail.messages[1].text, "[decryption unavailable]");
    assert.equal(detail.operations[0].status, "unknown");
    assert.equal(detail.operations[0].tmsVerified, false);
    assert.equal(detail.timeline[0].eventType, "HUMAN_TAKEOVER");
  });

  it("distinguishes local AI pause from external TMS cancellation across all takeover states", () => {
    const beforeDispatchCancelled = describeOperationWithdrawal({
      status: "cancelled",
      suppressedByWithdrawal: false,
      firstDispatchIntentAt: null,
      lastAttemptOutcome: null,
      lastAttemptHttpStatus: null,
    });
    assert.match(beforeDispatchCancelled ?? "", /never sent to TMS/i);

    const beforeDispatchSuppressed = describeOperationWithdrawal({
      status: "pending",
      suppressedByWithdrawal: true,
      firstDispatchIntentAt: null,
      lastAttemptOutcome: null,
      lastAttemptHttpStatus: null,
    });
    assert.match(beforeDispatchSuppressed ?? "", /before dispatch/i);
    assert.match(beforeDispatchSuppressed ?? "", /not sent to TMS/i);

    const afterDispatchUnconfirmed = describeOperationWithdrawal({
      status: "unknown",
      suppressedByWithdrawal: true,
      firstDispatchIntentAt: "2026-12-27T15:51:49.555Z",
      lastAttemptOutcome: "unknown_timeout",
      lastAttemptHttpStatus: null,
    });
    assert.match(afterDispatchUnconfirmed ?? "", /outcome is unconfirmed/i);
    assert.match(afterDispatchUnconfirmed ?? "", /Verify directly in TMS/i);

    const afterTmsAccepted = describeOperationWithdrawal({
      status: "unknown",
      suppressedByWithdrawal: true,
      firstDispatchIntentAt: "2026-12-27T15:51:49.555Z",
      lastAttemptOutcome: "accepted",
      lastAttemptHttpStatus: 200,
    });
    assert.match(afterTmsAccepted ?? "", /HTTP 200/);
    assert.match(afterTmsAccepted ?? "", /DID NOT cancel or reverse/i);
  });
});
