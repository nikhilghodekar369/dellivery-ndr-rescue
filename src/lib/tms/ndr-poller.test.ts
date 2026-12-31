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
      !path.extname(specifier)
    ) {
      return nextResolve(`${specifier}.ts`, context);
    }
    return nextResolve(specifier, context);
  },
});

const { ingestNdrRecord } = await import("./ndr-ingestion");
const { runNdrPollBatch, emptyPollCounts } = await import("./ndr-poller");
const { isTmsWebhookEnabled, rejectDisabledTmsWebhook } = await import("./ndr-webhook");

function makeInMemoryRunStore() {
  let run: {
    id: string;
    tenantId: string;
    mode: "incremental" | "full_reconciliation";
    status: "in_progress" | "completed" | "failed" | "needs_review";
    nextPage: number;
    perPage: number;
    pagesCompleted: number;
    leaseOwner: string | null;
    leaseToken: number;
    leaseExpiresAt: string | null;
    counts: ReturnType<typeof emptyPollCounts>;
    lastErrorCode: string | null;
  } | null = null;

  return {
    getRun: () => run,
    store: {
      acquireOrResumeRun: async (p: {
        tenantId: string;
        workerId: string;
        mode: "incremental" | "full_reconciliation";
        perPage: number;
        leaseDurationMs: number;
      }) => {
        if (run && run.status === "in_progress" && run.leaseOwner && run.leaseOwner !== p.workerId) {
          return null;
        }
        if (run && run.status === "in_progress") {
          run.leaseOwner = p.workerId;
          run.leaseToken += 1;
          return { ...run, counts: { ...run.counts } };
        }
        run = {
          id: "poll-test-1",
          tenantId: p.tenantId,
          mode: p.mode,
          status: "in_progress",
          nextPage: 1,
          perPage: p.perPage,
          pagesCompleted: 0,
          leaseOwner: p.workerId,
          leaseToken: 1,
          leaseExpiresAt: new Date(Date.now() + p.leaseDurationMs).toISOString(),
          counts: emptyPollCounts(),
          lastErrorCode: null,
        };
        return { ...run, counts: { ...run.counts } };
      },
      recordPageProgress: async (p: {
        workerId: string;
        leaseToken: number;
        nextPage: number;
        pagesCompleted: number;
        counts: ReturnType<typeof emptyPollCounts>;
      }) => {
        if (!run || run.status !== "in_progress" || run.leaseOwner !== p.workerId || run.leaseToken !== p.leaseToken) {
          return false;
        }
        run.nextPage = p.nextPage;
        run.pagesCompleted = p.pagesCompleted;
        run.counts = { ...p.counts };
        return true;
      },
      finishRun: async (p: {
        workerId: string;
        leaseToken: number;
        status: "completed" | "failed" | "needs_review";
        counts: ReturnType<typeof emptyPollCounts>;
        lastErrorCode: string | null;
      }) => {
        if (!run || run.status !== "in_progress" || run.leaseOwner !== p.workerId || run.leaseToken !== p.leaseToken) {
          return false;
        }
        run.status = p.status;
        run.counts = { ...p.counts };
        run.lastErrorCode = p.lastErrorCode;
        run.leaseOwner = null;
        run.leaseExpiresAt = null;
        return true;
      },
      verifyLeaseOwnership: async (p: {
        workerId: string;
        leaseToken: number;
      }) =>
        Boolean(
          run &&
            run.status === "in_progress" &&
            run.leaseOwner === p.workerId &&
            run.leaseToken === p.leaseToken
        ),
    },
  };
}

describe("Gate 1: Shared NDR ingestion boundary & durable poller", () => {
  it("classifies all 6 explicit ingestion outcomes without silently dropping NDRs", async () => {
    const seen = new Set<string>();
    const makeDeps = (throwErr?: Error) => ({
      tenantId: "t1",
      source: "tms_poll" as const,
      encryptInboxPayload: (_t: string, id: string, p: string) => `enc:${id}:${p}`,
      orchestrator: {
        ingestNdrEvent: async (input: { ndrId: string }) => {
          if (throwErr) throw throwErr;
          if (seen.has(input.ndrId)) {
            return { deduplicated: true, conversationId: `conv-${input.ndrId}`, state: "AWAITING_CUSTOMER" as const };
          }
          seen.add(input.ndrId);
          return { deduplicated: false, conversationId: `conv-${input.ndrId}`, state: "CONTACT_PENDING" as const };
        },
      },
    });

    assert.equal((await ingestNdrRecord(makeDeps(), { ndr_id: "N1", awb: "A1", reason_code: "ADDRESS_ISSUE" })).outcome, "ingested");
    assert.equal((await ingestNdrRecord(makeDeps(), { ndr_id: "N1", awb: "A1", reason_code: "ADDRESS_ISSUE" })).outcome, "already_ingested");
    assert.equal((await ingestNdrRecord(makeDeps(), { awb: "A2" })).outcome, "invalid_event");
    assert.equal((await ingestNdrRecord(makeDeps(), { ndr_id: "N3", awb: "A3", reason_code: "UNKNOWN_WEIRD" })).outcome, "permanently_rejected");
    assert.equal((await ingestNdrRecord(makeDeps(new Error("db reset")), { ndr_id: "N4", awb: "A4", reason_code: "COD_NOT_READY" })).outcome, "temporarily_failed");
    const conflictErr = new Error("conflict");
    conflictErr.name = "ConversationRoutingConflictError";
    assert.equal((await ingestNdrRecord(makeDeps(conflictErr), { ndr_id: "N5", awb: "A5", reason_code: "COD_NOT_READY" })).outcome, "manual_investigation");
  });

  it("handles shifting/duplicate pages, enforces single active lease, and resumes cleanly", async () => {
    const seen = new Set<string>();
    const runStore = makeInMemoryRunStore();
    const pages: Record<number, { data: unknown[]; next_page: number | null }> = {
      1: {
        data: [
          { ndr_id: "N1", awb: "A1", reason_code: "ADDRESS_ISSUE" },
          { ndr_id: "N2", awb: "A2", reason_code: "COD_NOT_READY" },
        ],
        next_page: 2,
      },
      2: {
        data: [
          // Duplicate shifted from page 1
          { ndr_id: "N2", awb: "A2", reason_code: "COD_NOT_READY" },
          { ndr_id: "N3", awb: "A3", reason_code: "CUSTOMER_REFUSED" },
        ],
        next_page: null,
      },
    };
    const ingestion = {
      tenantId: "t1",
      encryptInboxPayload: (_t: string, id: string, p: string) => `enc:${id}:${p}`,
      orchestrator: {
        ingestNdrEvent: async (input: { ndrId: string }) => {
          if (seen.has(input.ndrId)) {
            return { deduplicated: true, conversationId: `c-${input.ndrId}`, state: "AWAITING_CUSTOMER" as const };
          }
          seen.add(input.ndrId);
          return { deduplicated: false, conversationId: `c-${input.ndrId}`, state: "CONTACT_PENDING" as const };
        },
      },
    };
    const tms = {
      listNdrs: async (opts?: { page?: number }) => {
        const pg = opts?.page ?? 1;
        return {
          ...pages[pg],
          page: pg,
          per_page: 50,
          total: 3,
        } as never;
      },
    };

    // Pause after 1 page to simulate bounded run / crash recovery
    const p1 = await runNdrPollBatch({
      runStore: runStore.store,
      tms,
      ingestion,
      workerId: "worker-a",
      maxPages: 1,
    });
    assert.equal(p1.status, "paused_max_pages");
    assert.equal(p1.counts.ingested, 2);

    // Competing worker must be skipped while lease is held
    const blocked = await runNdrPollBatch({
      runStore: runStore.store,
      tms,
      ingestion,
      workerId: "worker-b",
      maxPages: 1,
    });
    assert.equal(blocked.status, "skipped_active_lease");

    // Same worker resumes page 2 and deduplicates shifted N2
    const p2 = await runNdrPollBatch({
      runStore: runStore.store,
      tms,
      ingestion,
      workerId: "worker-a",
      maxPages: 2,
    });
    assert.equal(p2.status, "completed");
    assert.equal(p2.counts.ingested, 3);
    assert.equal(p2.counts.already_ingested, 1);
    assert.equal(seen.size, 3);
  });

  it("keeps TMS inbound webhook adapter disabled by default", () => {
    assert.equal(isTmsWebhookEnabled({}), false);
    assert.equal(isTmsWebhookEnabled({ TMS_WEBHOOK_ENABLED: "false" }), false);
    assert.equal(isTmsWebhookEnabled({ TMS_WEBHOOK_ENABLED: "true" }), true);
    assert.equal(rejectDisabledTmsWebhook().status, 501);
  });

  it("aborts immediately with lease_lost when lease_token is superseded", async () => {
    const runStore = makeInMemoryRunStore();
    const res = await runNdrPollBatch({
      runStore: {
        ...runStore.store,
        recordPageProgress: async () => false,
      },
      tms: {
        listNdrs: async () => ({ data: [{ ndr_id: "N9", awb: "A9", reason_code: "ADDRESS_ISSUE" }], next_page: 2, page: 1, per_page: 50, total: 2 }) as never,
      },
      ingestion: {
        tenantId: "t1",
        encryptInboxPayload: (_t: string, id: string, p: string) => `enc:${id}:${p}`,
        orchestrator: {
          ingestNdrEvent: async () => ({ deduplicated: false, conversationId: "c-9", state: "CONTACT_PENDING" as const }),
        },
      },
      workerId: "worker-stale",
      maxPages: 5,
    });
    assert.equal(res.status, "lease_lost");
    assert.equal(res.lastErrorCode, "LEASE_FENCING_LOST");
    assert.equal(res.pagesProcessed, 1);
  });

  it("returns needs_review when any row requires manual investigation or temporarily fails", async () => {
    const runStore = makeInMemoryRunStore();
    const res = await runNdrPollBatch({
      runStore: runStore.store,
      tms: {
        listNdrs: async () => ({
          data: [{ ndr_id: "N-FAIL", awb: "A-FAIL", reason_code: "ADDRESS_ISSUE" }],
          next_page: null,
          page: 1,
          per_page: 50,
          total: 1,
        }) as never,
      },
      ingestion: {
        tenantId: "t1",
        encryptInboxPayload: (_t: string, id: string, p: string) => `enc:${id}:${p}`,
        orchestrator: {
          ingestNdrEvent: async () => {
            throw new Error("transient db failure");
          },
        },
      },
      workerId: "worker-review",
    });
    assert.equal(res.status, "needs_review");
    assert.equal(res.lastErrorCode, "PARTIAL_TEMPORARILY_FAILED");
    assert.equal(runStore.getRun()?.status, "needs_review");
  });

  it("aborts mid-page immediately when verifyLeaseOwnership returns false", async () => {
    const runStore = makeInMemoryRunStore();
    let ingestedCount = 0;
    let checks = 0;
    const res = await runNdrPollBatch({
      runStore: {
        ...runStore.store,
        verifyLeaseOwnership: async () => {
          checks += 1;
          return checks <= 1; // valid before row 0, lost before row 1
        },
      },
      tms: {
        listNdrs: async () => ({
          data: [
            { ndr_id: "N-1", awb: "A-1", reason_code: "ADDRESS_ISSUE" },
            { ndr_id: "N-2", awb: "A-2", reason_code: "ADDRESS_ISSUE" },
            { ndr_id: "N-3", awb: "A-3", reason_code: "ADDRESS_ISSUE" },
          ],
          next_page: null,
          page: 1,
          per_page: 50,
          total: 3,
        }) as never,
      },
      ingestion: {
        tenantId: "t1",
        encryptInboxPayload: (_t: string, id: string, p: string) => `enc:${id}:${p}`,
        orchestrator: {
          ingestNdrEvent: async () => {
            ingestedCount += 1;
            return { deduplicated: false, conversationId: `c-${ingestedCount}`, state: "CONTACT_PENDING" as const };
          },
        },
      },
      workerId: "worker-mid",
      leaseCheckEveryRows: 1,
    });
    assert.equal(res.status, "lease_lost");
    assert.equal(res.lastErrorCode, "LEASE_FENCING_LOST");
    assert.equal(ingestedCount, 1);
  });

  it("returns lease_lost instead of failed when exception-path finishRun loses ownership", async () => {
    const runStore = makeInMemoryRunStore();
    const res = await runNdrPollBatch({
      runStore: {
        ...runStore.store,
        finishRun: async () => false,
      },
      tms: {
        listNdrs: async () => {
          throw new Error("simulated network failure");
        },
      },
      ingestion: {
        tenantId: "t1",
        encryptInboxPayload: (_t: string, id: string, p: string) => `enc:${id}:${p}`,
        orchestrator: {
          ingestNdrEvent: async () => ({ deduplicated: false, conversationId: "c-1", state: "CONTACT_PENDING" as const }),
        },
      },
      workerId: "worker-exc",
    });
    assert.equal(res.status, "lease_lost");
    assert.equal(res.lastErrorCode, "LEASE_FENCING_LOST");
  });
});
