/**
 * Gate 1: Durable TMS NDR Polling Worker.
 *
 * Design principles:
 * - Never relies solely on `last_page` as an event cursor (datasets shift).
 * - Uses durable `ndr_poll_runs` rows with single-active-run lease per tenant
 *   to protect the shared 28 req/min TMS rate-limit budget.
 * - Supports crash recovery of incomplete poll runs with expired leases.
 * - Feeds every record through the shared idempotent `ingestNdrRecord()` boundary.
 * - Tracks all 6 explicit outcomes without logging secrets or customer PII.
 */

import crypto from "node:crypto";
import type { Pool } from "pg";
import type { TmsClient } from "./client";
import {
  ingestNdrRecord,
  type NdrIngestionDeps,
  type NdrIngestionOutcomeKind,
  type RawTmsNdrEvent,
} from "./ndr-ingestion";

export type PollRunMode = "incremental" | "full_reconciliation";
export type PollRunStatus =
  | "in_progress"
  | "completed"
  | "failed"
  | "needs_review";

export interface NdrPollRunRecord {
  id: string;
  tenantId: string;
  mode: PollRunMode;
  status: PollRunStatus;
  nextPage: number;
  perPage: number;
  pagesCompleted: number;
  leaseOwner: string | null;
  leaseToken: number;
  leaseExpiresAt: string | null;
  counts: Record<NdrIngestionOutcomeKind, number>;
  lastErrorCode: string | null;
}

export interface NdrPollRunStore {
  acquireOrResumeRun(params: {
    tenantId: string;
    workerId: string;
    mode: PollRunMode;
    perPage: number;
    leaseDurationMs: number;
  }): Promise<NdrPollRunRecord | null>;
  /** Returns true ONLY if (id, tenant_id, lease_owner, lease_token, status='in_progress', unexpired lease) matched (rowCount === 1). */
  recordPageProgress(params: {
    runId: string;
    tenantId: string;
    workerId: string;
    leaseToken: number;
    nextPage: number;
    pagesCompleted: number;
    counts: Record<NdrIngestionOutcomeKind, number>;
    leaseDurationMs: number;
  }): Promise<boolean>;
  /** Returns true ONLY if (id, tenant_id, lease_owner, lease_token, status='in_progress', unexpired lease) matched (rowCount === 1). */
  finishRun(params: {
    runId: string;
    tenantId: string;
    workerId: string;
    leaseToken: number;
    status: Exclude<PollRunStatus, "in_progress">;
    counts: Record<NdrIngestionOutcomeKind, number>;
    lastErrorCode: string | null;
  }): Promise<boolean>;
  /** Fast lease-ownership check before/during large-page processing (mandatory). */
  verifyLeaseOwnership(params: {
    runId: string;
    tenantId: string;
    workerId: string;
    leaseToken: number;
  }): Promise<boolean>;
}

export interface NdrPollerResult {
  status:
    | "skipped_active_lease"
    | "completed"
    | "needs_review"
    | "paused_max_pages"
    | "lease_lost"
    | "failed";
  runId: string | null;
  pagesProcessed: number;
  counts: Record<NdrIngestionOutcomeKind, number>;
  lastErrorCode: string | null;
}

export function emptyPollCounts(): Record<NdrIngestionOutcomeKind, number> {
  return {
    ingested: 0,
    already_ingested: 0,
    invalid_event: 0,
    temporarily_failed: 0,
    permanently_rejected: 0,
    manual_investigation: 0,
  };
}

function extractPageRows(resp: unknown): {
  rows: RawTmsNdrEvent[];
  nextPage: number | null;
} {
  if (!resp || typeof resp !== "object") {
    return { rows: [], nextPage: null };
  }
  const obj = resp as Record<string, unknown>;
  const rows = Array.isArray(obj.data)
    ? (obj.data as RawTmsNdrEvent[])
    : Array.isArray(obj.items)
      ? (obj.items as RawTmsNdrEvent[])
      : [];
  const rawNext = obj.next_page ?? obj.nextPage ?? null;
  const nextPage =
    typeof rawNext === "number" && Number.isInteger(rawNext) && rawNext > 0
      ? rawNext
      : null;
  return { rows, nextPage };
}

export class PostgresNdrPollRunStore implements NdrPollRunStore {
  private readonly pool: Pool;

  constructor(pool: Pool) {
    this.pool = pool;
  }

  async acquireOrResumeRun(params: {
    tenantId: string;
    workerId: string;
    mode: PollRunMode;
    perPage: number;
    leaseDurationMs: number;
  }): Promise<NdrPollRunRecord | null> {
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      // First attempt to reclaim an expired in_progress run for crash recovery,
      // monotonically incrementing lease_token so any stale lease holder is fenced out
      // even if it shares the same workerId.
      const reclaim = await client.query<{
        id: string;
        tenant_id: string;
        mode: PollRunMode;
        status: PollRunStatus;
        next_page: number;
        per_page: number;
        pages_completed: number;
        lease_owner: string | null;
        lease_token: string | number;
        lease_expires_at: Date | string | null;
        counts_json: Record<string, number> | null;
        last_error_code: string | null;
      }>(
        `UPDATE ndr_poll_runs
         SET lease_owner = $2,
             lease_token = lease_token + 1,
             lease_expires_at = clock_timestamp() + ($3::int * interval '1 millisecond'),
             updated_at = clock_timestamp()
         WHERE tenant_id = $1
           AND status = 'in_progress'
           AND (lease_expires_at IS NULL OR lease_expires_at <= clock_timestamp())
         RETURNING *`,
        [params.tenantId, params.workerId, params.leaseDurationMs]
      );
      if (reclaim.rows[0]) {
        await client.query("COMMIT");
        return mapPollRow(reclaim.rows[0]);
      }

      // Check if another active worker still holds the lease.
      const active = await client.query(
        `SELECT 1 FROM ndr_poll_runs
         WHERE tenant_id = $1 AND status = 'in_progress'`,
        [params.tenantId]
      );
      if (active.rows[0]) {
        await client.query("ROLLBACK");
        return null;
      }

      const id = `poll:${crypto.randomUUID()}`;
      const ins = await client.query<{
        id: string;
        tenant_id: string;
        mode: PollRunMode;
        status: PollRunStatus;
        next_page: number;
        per_page: number;
        pages_completed: number;
        lease_owner: string | null;
        lease_token: string | number;
        lease_expires_at: Date | string | null;
        counts_json: Record<string, number> | null;
        last_error_code: string | null;
      }>(
        `INSERT INTO ndr_poll_runs
           (id, tenant_id, mode, status, next_page, per_page, pages_completed, lease_owner, lease_token, lease_expires_at, counts_json)
         VALUES ($1, $2, $3, 'in_progress', 1, $4, 0, $5, 1, clock_timestamp() + ($6::int * interval '1 millisecond'), '{}'::jsonb)
         RETURNING *`,
        [
          id,
          params.tenantId,
          params.mode,
          params.perPage,
          params.workerId,
          params.leaseDurationMs,
        ]
      );
      await client.query("COMMIT");
      return mapPollRow(ins.rows[0]);
    } catch (err) {
      await client.query("ROLLBACK");
      // Unique index violation means another worker won the race cleanly.
      const code = (err as { code?: string })?.code;
      if (code === "23505") return null;
      throw err;
    } finally {
      client.release();
    }
  }

  async recordPageProgress(params: {
    runId: string;
    tenantId: string;
    workerId: string;
    leaseToken: number;
    nextPage: number;
    pagesCompleted: number;
    counts: Record<NdrIngestionOutcomeKind, number>;
    leaseDurationMs: number;
  }): Promise<boolean> {
    const res = await this.pool.query(
      `UPDATE ndr_poll_runs
       SET next_page = $5,
           pages_completed = $6,
           counts_json = $7::jsonb,
           lease_expires_at = clock_timestamp() + ($8::int * interval '1 millisecond'),
           updated_at = clock_timestamp()
       WHERE id = $1
         AND tenant_id = $2
         AND lease_owner = $3
         AND lease_token = $4
         AND status = 'in_progress'
         AND lease_expires_at > clock_timestamp()`,
      [
        params.runId,
        params.tenantId,
        params.workerId,
        params.leaseToken,
        params.nextPage,
        params.pagesCompleted,
        JSON.stringify(params.counts),
        params.leaseDurationMs,
      ]
    );
    return (res.rowCount ?? 0) === 1;
  }

  async finishRun(params: {
    runId: string;
    tenantId: string;
    workerId: string;
    leaseToken: number;
    status: Exclude<PollRunStatus, "in_progress">;
    counts: Record<NdrIngestionOutcomeKind, number>;
    lastErrorCode: string | null;
  }): Promise<boolean> {
    const res = await this.pool.query(
      `UPDATE ndr_poll_runs
       SET status = $5,
           counts_json = $6::jsonb,
           last_error_code = $7,
           lease_owner = NULL,
           lease_expires_at = NULL,
           completed_at = clock_timestamp(),
           updated_at = clock_timestamp()
       WHERE id = $1
         AND tenant_id = $2
         AND lease_owner = $3
         AND lease_token = $4
         AND status = 'in_progress'
         AND lease_expires_at > clock_timestamp()`,
      [
        params.runId,
        params.tenantId,
        params.workerId,
        params.leaseToken,
        params.status,
        JSON.stringify(params.counts),
        params.lastErrorCode,
      ]
    );
    return (res.rowCount ?? 0) === 1;
  }

  async verifyLeaseOwnership(params: {
    runId: string;
    tenantId: string;
    workerId: string;
    leaseToken: number;
  }): Promise<boolean> {
    const res = await this.pool.query(
      `SELECT 1 FROM ndr_poll_runs
       WHERE id = $1
         AND tenant_id = $2
         AND lease_owner = $3
         AND lease_token = $4
         AND status = 'in_progress'
         AND lease_expires_at > clock_timestamp()`,
      [params.runId, params.tenantId, params.workerId, params.leaseToken]
    );
    return (res.rowCount ?? 0) === 1;
  }
}

function mapPollRow(row: {
  id: string;
  tenant_id: string;
  mode: PollRunMode;
  status: PollRunStatus;
  next_page: number;
  per_page: number;
  pages_completed: number;
  lease_owner: string | null;
  lease_token: string | number;
  lease_expires_at: Date | string | null;
  counts_json: Record<string, number> | null;
  last_error_code: string | null;
}): NdrPollRunRecord {
  const base = emptyPollCounts();
  if (row.counts_json && typeof row.counts_json === "object") {
    for (const key of Object.keys(base) as NdrIngestionOutcomeKind[]) {
      const val = row.counts_json[key];
      if (typeof val === "number" && Number.isFinite(val)) base[key] = val;
    }
  }
  return {
    id: row.id,
    tenantId: row.tenant_id,
    mode: row.mode,
    status: row.status,
    nextPage: Number(row.next_page),
    perPage: Number(row.per_page),
    pagesCompleted: Number(row.pages_completed),
    leaseOwner: row.lease_owner,
    leaseToken: Number(row.lease_token),
    leaseExpiresAt:
      row.lease_expires_at instanceof Date
        ? row.lease_expires_at.toISOString()
        : row.lease_expires_at,
    counts: base,
    lastErrorCode: row.last_error_code,
  };
}

export async function runNdrPollBatch(deps: {
  runStore: NdrPollRunStore;
  tms: Pick<TmsClient, "listNdrs">;
  ingestion: Omit<NdrIngestionDeps, "source">;
  workerId: string;
  mode?: PollRunMode;
  perPage?: number;
  maxPages?: number;
  leaseDurationMs?: number;
  /** Re-verify lease ownership every N ingested rows during page processing (default 10). */
  leaseCheckEveryRows?: number;
}): Promise<NdrPollerResult> {
  const mode = deps.mode ?? "incremental";
  const perPage = Math.max(1, Math.min(200, deps.perPage ?? 50));
  const maxPages = Math.max(1, Math.min(100, deps.maxPages ?? 10));
  const leaseDurationMs = Math.max(5_000, deps.leaseDurationMs ?? 60_000);
  const leaseCheckEveryRows = Math.max(1, deps.leaseCheckEveryRows ?? 10);

  const run = await deps.runStore.acquireOrResumeRun({
    tenantId: deps.ingestion.tenantId,
    workerId: deps.workerId,
    mode,
    perPage,
    leaseDurationMs,
  });
  if (!run) {
    return {
      status: "skipped_active_lease",
      runId: null,
      pagesProcessed: 0,
      counts: emptyPollCounts(),
      lastErrorCode: null,
    };
  }

  let currentPage = run.nextPage;
  let pagesCompleted = run.pagesCompleted;
  let pagesProcessed = 0;
  const counts: Record<NdrIngestionOutcomeKind, number> = { ...run.counts };

  try {
    while (pagesProcessed < maxPages) {
      const resp = await deps.tms.listNdrs({
        status: "open",
        page: currentPage,
        per_page: run.perPage,
      });
      const { rows, nextPage } = extractPageRows(resp);

      const checkOwnership = (): Promise<boolean> =>
        deps.runStore.verifyLeaseOwnership({
          runId: run.id,
          tenantId: run.tenantId,
          workerId: deps.workerId,
          leaseToken: run.leaseToken,
        });

      if (!(await checkOwnership())) {
        return {
          status: "lease_lost",
          runId: run.id,
          pagesProcessed,
          counts,
          lastErrorCode: "LEASE_FENCING_LOST",
        };
      }

      for (let i = 0; i < rows.length; i++) {
        if (i > 0 && i % leaseCheckEveryRows === 0 && !(await checkOwnership())) {
          return {
            status: "lease_lost",
            runId: run.id,
            pagesProcessed,
            counts,
            lastErrorCode: "LEASE_FENCING_LOST",
          };
        }
        const res = await ingestNdrRecord(
          { ...deps.ingestion, source: "tms_poll" },
          rows[i]
        );
        counts[res.outcome] += 1;
      }

      pagesProcessed += 1;
      pagesCompleted += 1;

      if (nextPage === null || nextPage <= currentPage) {
        const finalStatus =
          counts.manual_investigation > 0 || counts.temporarily_failed > 0
            ? "needs_review"
            : "completed";
        const finalErrorCode =
          counts.temporarily_failed > 0
            ? "PARTIAL_TEMPORARILY_FAILED"
            : counts.manual_investigation > 0
              ? "PARTIAL_MANUAL_INVESTIGATION"
              : null;
        const finished = await deps.runStore.finishRun({
          runId: run.id,
          tenantId: run.tenantId,
          workerId: deps.workerId,
          leaseToken: run.leaseToken,
          status: finalStatus,
          counts,
          lastErrorCode: finalErrorCode,
        });
        if (!finished) {
          return {
            status: "lease_lost",
            runId: run.id,
            pagesProcessed,
            counts,
            lastErrorCode: "LEASE_FENCING_LOST",
          };
        }
        return {
          status: finalStatus,
          runId: run.id,
          pagesProcessed,
          counts,
          lastErrorCode: finalErrorCode,
        };
      }

      currentPage = nextPage;
      const updated = await deps.runStore.recordPageProgress({
        runId: run.id,
        tenantId: run.tenantId,
        workerId: deps.workerId,
        leaseToken: run.leaseToken,
        nextPage: currentPage,
        pagesCompleted,
        counts,
        leaseDurationMs,
      });
      if (!updated) {
        // Stale worker must abort immediately — never continue processing pages.
        return {
          status: "lease_lost",
          runId: run.id,
          pagesProcessed,
          counts,
          lastErrorCode: "LEASE_FENCING_LOST",
        };
      }
    }

    return {
      status: "paused_max_pages",
      runId: run.id,
      pagesProcessed,
      counts,
      lastErrorCode: null,
    };
  } catch (err) {
    const code =
      err instanceof Error && err.name === "TmsApiError"
        ? "TMS_POLL_HTTP_ERROR"
        : "TMS_POLL_UNEXPECTED_ERROR";
    const finished = await deps.runStore.finishRun({
      runId: run.id,
      tenantId: run.tenantId,
      workerId: deps.workerId,
      leaseToken: run.leaseToken,
      status: "failed",
      counts,
      lastErrorCode: code,
    });
    if (!finished) {
      return {
        status: "lease_lost",
        runId: run.id,
        pagesProcessed,
        counts,
        lastErrorCode: "LEASE_FENCING_LOST",
      };
    }
    return {
      status: "failed",
      runId: run.id,
      pagesProcessed,
      counts,
      lastErrorCode: code,
    };
  }
}
