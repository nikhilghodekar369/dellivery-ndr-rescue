/**
 * Tenant-scoped parameterized PostgreSQL read repository for the M5 Operations Dashboard.
 * Never returns raw PII, encryption keys, or raw ciphertext.
 * Transcript messages are decrypted server-side and PII-masked before returning.
 */

import type { Pool } from "pg";
import { maskForLlmPrompt } from "../agent/pii";

export const ALLOWED_CONVERSATION_STATES = new Set([
  "NEW",
  "CONTACT_PENDING",
  "AWAITING_CUSTOMER",
  "COLLECTING_INFORMATION",
  "AWAITING_CONFIRMATION",
  "ACTION_PENDING",
  "ACTION_SUCCEEDED",
  "REMINDER_SCHEDULED",
  "RESOLVED",
  "HUMAN_TAKEOVER",
  "OPTED_OUT",
  "CLOSED",
  "ESCALATED",
  "EXPIRED",
  "FAILED",
]);

export const ALLOWED_OPERATION_STATUSES = new Set([
  "pending",
  "in_flight",
  "verifying",
  "blocked",
  "succeeded",
  "failed",
  "skipped",
  "cancelled",
  "unknown",
]);

export const ALLOWED_REASON_CODES = new Set([
  "CUSTOMER_NOT_REACHABLE",
  "ADDRESS_ISSUE",
  "FUTURE_DELIVERY_REQUESTED",
  "CUSTOMER_REFUSED",
  "COD_NOT_READY",
]);

export interface OpsSummary {
  totalConversations: number;
  byState: Record<string, number>;
  aiPausedCount: number;
  pendingOperations: number;
  unknownOperations: number;
  failedOperations: number;
  unresolvedConflicts: number;
  /** Brief M5 business metrics (strictly separating verified vs unattributed). */
  contactedCount: number;
  resolvedCount: number;
  verifiedRescuedCount: number;
  submittedUnverifiedCount: number;
  rescuedRatePct: number | null;
  avgTimeToResolveMinutes: number | null;
}

export interface OpsQueueItem {
  id: string;
  ndrId: string;
  awb: string;
  brandId: string;
  reasonCode: string;
  state: string;
  aiPaused: boolean;
  reminderStatus: string;
  latestOperationStatus: string | null;
  latestOperationAction: string | null;
  latestOperationVerified: boolean;
  updatedAt: string;
}

export interface OpsQueueFilter {
  limit?: number;
  search?: string;
  state?: string;
  operationStatus?: string;
  reasonCode?: string;
}

export interface OpsCaseMessage {
  id: string;
  direction: string;
  language: string | null;
  deliveryStatus: string | null;
  suppressedByControl: boolean;
  text: string;
  createdAt: string;
}

export interface OpsCaseOperation {
  id: string;
  action: string;
  status: string;
  disposition: string;
  verificationStatus: string;
  tmsVerified: boolean;
  attempts: number;
  lastErrorCode: string | null;
  suppressedByWithdrawal: boolean;
  firstDispatchIntentAt: string | null;
  lastAttemptOutcome: string | null;
  lastAttemptHttpStatus: number | null;
  /** Explicit human-readable note separating local withdrawal from external TMS cancellation. */
  externalStateNote: string | null;
  createdAt: string;
  updatedAt: string;
}

/**
 * Produces an honest, non-misleading distinction between local AI withdrawal
 * and external TMS state. Never implies an accepted/dispatched TMS action was cancelled.
 */
export function describeOperationWithdrawal(op: {
  status: string;
  suppressedByWithdrawal: boolean;
  firstDispatchIntentAt: string | null;
  lastAttemptOutcome: string | null;
  lastAttemptHttpStatus: number | null;
}): string | null {
  if (!op.suppressedByWithdrawal) {
    if (op.status === "cancelled" && !op.firstDispatchIntentAt) {
      return "Cancelled locally before dispatch (never sent to TMS).";
    }
    return null;
  }
  if (!op.firstDispatchIntentAt) {
    return "AI execution paused locally before dispatch (not sent to TMS).";
  }
  if (op.lastAttemptOutcome === "accepted") {
    const httpPart =
      op.lastAttemptHttpStatus !== null ? ` (HTTP ${op.lastAttemptHttpStatus})` : "";
    return `AI retries paused locally only — TMS accepted the request${httpPart}. Human takeover did NOT cancel or reverse the TMS action.`;
  }
  return "AI retries paused locally after dispatch started — external TMS outcome is unconfirmed. Verify directly in TMS before taking further action.";
}

export interface OpsCaseTimelineEvent {
  id: string;
  eventType: string;
  payload: Record<string, unknown>;
  createdAt: string;
}

export interface OpsCaseDetail {
  conversation: {
    id: string;
    ndrId: string;
    awb: string;
    brandId: string;
    reasonCode: string;
    state: string;
    aiPaused: boolean;
    reminderCount: number;
    reminderStatus: string;
    updatedAt: string;
  };
  messages: OpsCaseMessage[];
  operations: OpsCaseOperation[];
  timeline: OpsCaseTimelineEvent[];
}

function escapeLikePattern(raw: string): string {
  return raw.replace(/[\\%_]/g, "\\$&");
}

function toIso(value: Date | string): string {
  return value instanceof Date ? value.toISOString() : String(value);
}

export class OperationsReadRepository {
  private readonly pool: Pool;

  constructor(pool: Pool) {
    this.pool = pool;
  }

  async getSummary(tenantId: string): Promise<OpsSummary> {
    const [convRes, stateRes, opRes, confRes, metricsRes] = await Promise.all([
      this.pool.query<{ total: string; paused: string; contacted?: string; resolved?: string }>(
        `SELECT COUNT(*)::text AS total,
                COUNT(*) FILTER (WHERE ai_paused = TRUE)::text AS paused,
                COUNT(*) FILTER (
                  WHERE state NOT IN ('NEW', 'CONTACT_PENDING')
                     OR EXISTS (
                       SELECT 1 FROM messages m
                       WHERE m.tenant_id = conversations.tenant_id
                         AND m.conversation_id = conversations.id
                         AND m.direction = 'outbound'
                     )
                )::text AS contacted,
                COUNT(*) FILTER (WHERE state IN ('RESOLVED', 'ACTION_SUCCEEDED'))::text AS resolved
         FROM conversations WHERE tenant_id = $1`,
        [tenantId]
      ),
      this.pool.query<{ state: string; cnt: string }>(
        `SELECT state, COUNT(*)::text AS cnt
         FROM conversations WHERE tenant_id = $1
         GROUP BY state`,
        [tenantId]
      ),
      this.pool.query<{ pending: string; unknown: string; failed: string }>(
        `SELECT COUNT(*) FILTER (WHERE status IN ('pending','in_flight','verifying'))::text AS pending,
                COUNT(*) FILTER (WHERE status = 'unknown')::text AS unknown,
                COUNT(*) FILTER (WHERE status = 'failed')::text AS failed
         FROM operations WHERE tenant_id = $1`,
        [tenantId]
      ),
      this.pool.query<{ cnt: string }>(
        `SELECT (
           (SELECT COUNT(*) FROM message_integrity_conflicts WHERE tenant_id = $1 AND resolution_status = 'unresolved')
           + (
               SELECT COUNT(*) FROM external_result_conflicts c
               WHERE c.tenant_id = $1
                 AND NOT EXISTS (
                   SELECT 1 FROM external_result_conflict_resolutions r
                   WHERE r.tenant_id = c.tenant_id AND r.conflict_id = c.id
                 )
             )
         )::text AS cnt`,
        [tenantId]
      ),
      this.pool.query<{
        verified_rescued?: string;
        submitted_unverified?: string;
        avg_resolve_minutes?: string | number | null;
      }>(
        `SELECT
           COUNT(DISTINCT o.conversation_id) FILTER (
             WHERE o.action IN ('reattempt', 'address_update', 'prepaid')
               AND o.tms_verified = TRUE
           )::text AS verified_rescued,
           COUNT(DISTINCT o.conversation_id) FILTER (
             WHERE o.action IN ('reattempt', 'address_update', 'prepaid')
               AND o.tms_verified = FALSE
               AND o.status IN ('unknown', 'verifying', 'succeeded')
           )::text AS submitted_unverified,
           ROUND(
             AVG(EXTRACT(EPOCH FROM (o.verified_at - c.created_at)) / 60.0)
               FILTER (
                 WHERE o.action IN ('reattempt', 'address_update', 'prepaid')
                   AND o.tms_verified = TRUE
                   AND o.verified_at IS NOT NULL
                   AND o.verified_at >= c.created_at
               )::numeric,
             1
           )::text AS avg_resolve_minutes
         FROM operations o
         INNER JOIN conversations c
           ON c.tenant_id = o.tenant_id AND c.id = o.conversation_id
         WHERE o.tenant_id = $1`,
        [tenantId]
      ),
    ]);

    const byState: Record<string, number> = {};
    for (const row of stateRes.rows) {
      byState[row.state] = Number(row.cnt);
    }

    const contactedCount = Number(convRes.rows[0]?.contacted ?? 0);
    const resolvedCount = Number(convRes.rows[0]?.resolved ?? 0);
    const verifiedRescuedCount = Number(metricsRes.rows[0]?.verified_rescued ?? 0);
    const submittedUnverifiedCount = Number(
      metricsRes.rows[0]?.submitted_unverified ?? 0
    );
    const rawAvg = metricsRes.rows[0]?.avg_resolve_minutes;
    const avgTimeToResolveMinutes =
      rawAvg !== null && rawAvg !== undefined && Number.isFinite(Number(rawAvg))
        ? Number(rawAvg)
        : null;
    const rescuedRatePct =
      contactedCount > 0
        ? Math.round((verifiedRescuedCount / contactedCount) * 1000) / 10
        : null;

    return {
      totalConversations: Number(convRes.rows[0]?.total ?? 0),
      byState,
      aiPausedCount: Number(convRes.rows[0]?.paused ?? 0),
      pendingOperations: Number(opRes.rows[0]?.pending ?? 0),
      unknownOperations: Number(opRes.rows[0]?.unknown ?? 0),
      failedOperations: Number(opRes.rows[0]?.failed ?? 0),
      unresolvedConflicts: Number(confRes.rows[0]?.cnt ?? 0),
      contactedCount,
      resolvedCount,
      verifiedRescuedCount,
      submittedUnverifiedCount,
      rescuedRatePct,
      avgTimeToResolveMinutes,
    };
  }

  async listQueue(
    tenantId: string,
    limitOrFilter: number | OpsQueueFilter = 50
  ): Promise<OpsQueueItem[]> {
    const filter: OpsQueueFilter =
      typeof limitOrFilter === "number"
        ? { limit: limitOrFilter }
        : limitOrFilter;
    const bounded = Math.max(1, Math.min(200, Math.floor(filter.limit ?? 50)));

    const where: string[] = ["c.tenant_id = $1"];
    const params: unknown[] = [tenantId];

    const search = filter.search?.trim();
    if (search) {
      params.push(`%${escapeLikePattern(search)}%`);
      const idx = params.length;
      where.push(
        `(c.awb ILIKE $${idx} ESCAPE '\\' OR c.ndr_id ILIKE $${idx} ESCAPE '\\' OR c.brand_id ILIKE $${idx} ESCAPE '\\')`
      );
    }

    if (filter.state && ALLOWED_CONVERSATION_STATES.has(filter.state)) {
      params.push(filter.state);
      where.push(`c.state = $${params.length}`);
    }

    if (filter.reasonCode && ALLOWED_REASON_CODES.has(filter.reasonCode)) {
      params.push(filter.reasonCode);
      where.push(`c.reason_code = $${params.length}`);
    }

    if (
      filter.operationStatus &&
      ALLOWED_OPERATION_STATUSES.has(filter.operationStatus)
    ) {
      params.push(filter.operationStatus);
      where.push(`op.status = $${params.length}`);
    }

    params.push(bounded);
    const limitIdx = params.length;

    const res = await this.pool.query<{
      id: string;
      ndr_id: string;
      awb: string;
      brand_id: string;
      reason_code: string;
      state: string;
      ai_paused: boolean;
      reminder_status: string;
      latest_op_status: string | null;
      latest_op_action: string | null;
      latest_op_verified: boolean | null;
      updated_at: Date | string;
    }>(
      `SELECT c.id, c.ndr_id, c.awb, c.brand_id, c.reason_code, c.state,
              c.ai_paused, c.reminder_status, c.updated_at,
              op.status AS latest_op_status,
              op.action AS latest_op_action,
              op.tms_verified AS latest_op_verified
       FROM conversations c
       LEFT JOIN LATERAL (
         SELECT status, action, tms_verified FROM operations
         WHERE tenant_id = c.tenant_id AND conversation_id = c.id
         ORDER BY created_at DESC, id DESC
         LIMIT 1
       ) op ON TRUE
       WHERE ${where.join(" AND ")}
       ORDER BY c.updated_at DESC, c.id DESC
       LIMIT $${limitIdx}`,
      params
    );

    return res.rows.map((r) => ({
      id: r.id,
      ndrId: r.ndr_id,
      awb: r.awb,
      brandId: r.brand_id,
      reasonCode: r.reason_code,
      state: r.state,
      aiPaused: r.ai_paused,
      reminderStatus: r.reminder_status,
      latestOperationStatus: r.latest_op_status,
      latestOperationAction: r.latest_op_action,
      latestOperationVerified: Boolean(r.latest_op_verified),
      updatedAt: toIso(r.updated_at),
    }));
  }

  async getCaseDetail(
    tenantId: string,
    conversationId: string,
    decryptMessageText?: (input: {
      tenantId: string;
      messageId: string;
      ciphertext: string;
    }) => string
  ): Promise<OpsCaseDetail | null> {
    const convRes = await this.pool.query<{
      id: string;
      ndr_id: string;
      awb: string;
      brand_id: string;
      reason_code: string;
      state: string;
      ai_paused: boolean;
      reminder_count: number;
      reminder_status: string;
      updated_at: Date | string;
    }>(
      `SELECT id, ndr_id, awb, brand_id, reason_code, state, ai_paused,
              reminder_count, reminder_status, updated_at
       FROM conversations
       WHERE tenant_id = $1 AND id = $2`,
      [tenantId, conversationId]
    );
    const conv = convRes.rows[0];
    if (!conv) return null;

    const [msgRes, opRes, tlRes] = await Promise.all([
      this.pool.query<{
        id: string;
        direction: string;
        language: string | null;
        delivery_status: string | null;
        suppressed_by_control: boolean;
        raw_text_encrypted: string | null;
        created_at: Date | string;
      }>(
        `SELECT id, direction, language, delivery_status, suppressed_by_control,
                raw_text_encrypted, created_at
         FROM messages
         WHERE tenant_id = $1 AND conversation_id = $2
         ORDER BY created_at ASC, id ASC
         LIMIT 200`,
        [tenantId, conversationId]
      ),
      this.pool.query<{
        id: string;
        action: string;
        status: string;
        disposition?: string | null;
        verification_status: string;
        tms_verified: boolean;
        attempts: number;
        last_error_code: string | null;
        suppressed_by_withdrawal: boolean;
        first_dispatch_intent_at?: Date | string | null;
        last_attempt_outcome?: string | null;
        last_attempt_http_status?: number | null;
        created_at: Date | string;
        updated_at: Date | string;
      }>(
        `SELECT o.id, o.action, o.status, o.disposition, o.verification_status, o.tms_verified,
                o.attempts, o.last_error_code, o.suppressed_by_withdrawal,
                o.first_dispatch_intent_at,
                (
                  SELECT a.outcome FROM operation_attempts a
                  WHERE a.tenant_id = o.tenant_id AND a.operation_id = o.id
                  ORDER BY a.attempt_number DESC
                  LIMIT 1
                ) AS last_attempt_outcome,
                (
                  SELECT a.http_status FROM operation_attempts a
                  WHERE a.tenant_id = o.tenant_id AND a.operation_id = o.id
                  ORDER BY a.attempt_number DESC
                  LIMIT 1
                ) AS last_attempt_http_status,
                o.created_at, o.updated_at
         FROM operations o
         WHERE o.tenant_id = $1 AND o.conversation_id = $2
         ORDER BY o.created_at DESC, o.id DESC
         LIMIT 50`,
        [tenantId, conversationId]
      ),
      this.pool.query<{
        id: string;
        event_type: string;
        payload: Record<string, unknown> | null;
        created_at: Date | string;
      }>(
        `SELECT id, event_type, payload, created_at
         FROM timeline_events
         WHERE tenant_id = $1 AND conversation_id = $2
         ORDER BY created_at ASC, id ASC
         LIMIT 200`,
        [tenantId, conversationId]
      ),
    ]);

    return {
      conversation: {
        id: conv.id,
        ndrId: conv.ndr_id,
        awb: conv.awb,
        brandId: conv.brand_id,
        reasonCode: conv.reason_code,
        state: conv.state,
        aiPaused: conv.ai_paused,
        reminderCount: Number(conv.reminder_count),
        reminderStatus: conv.reminder_status,
        updatedAt: toIso(conv.updated_at),
      },
      messages: msgRes.rows.map((m) => {
        let safeText = "[unavailable]";
        if (m.raw_text_encrypted && decryptMessageText) {
          try {
            const plain = decryptMessageText({
              tenantId,
              messageId: m.id,
              ciphertext: m.raw_text_encrypted,
            });
            safeText = maskForLlmPrompt(plain);
          } catch {
            safeText = "[decryption unavailable]";
          }
        }
        return {
          id: m.id,
          direction: m.direction,
          language: m.language,
          deliveryStatus: m.delivery_status,
          suppressedByControl: Boolean(m.suppressed_by_control),
          text: safeText,
          createdAt: toIso(m.created_at),
        };
      }),
      operations: opRes.rows.map((o) => {
        const suppressedByWithdrawal = Boolean(o.suppressed_by_withdrawal);
        const firstDispatchIntentAt = o.first_dispatch_intent_at
          ? toIso(o.first_dispatch_intent_at)
          : null;
        const lastAttemptOutcome = o.last_attempt_outcome ?? null;
        const lastAttemptHttpStatus =
          typeof o.last_attempt_http_status === "number"
            ? o.last_attempt_http_status
            : null;
        return {
          id: o.id,
          action: o.action,
          status: o.status,
          disposition: o.disposition ?? "none",
          verificationStatus: o.verification_status,
          tmsVerified: Boolean(o.tms_verified),
          attempts: Number(o.attempts),
          lastErrorCode: o.last_error_code,
          suppressedByWithdrawal,
          firstDispatchIntentAt,
          lastAttemptOutcome,
          lastAttemptHttpStatus,
          externalStateNote: describeOperationWithdrawal({
            status: o.status,
            suppressedByWithdrawal,
            firstDispatchIntentAt,
            lastAttemptOutcome,
            lastAttemptHttpStatus,
          }),
          createdAt: toIso(o.created_at),
          updatedAt: toIso(o.updated_at),
        };
      }),
      timeline: tlRes.rows.map((t) => ({
        id: t.id,
        eventType: t.event_type,
        payload:
          t.payload && typeof t.payload === "object" && !Array.isArray(t.payload)
            ? t.payload
            : {},
        createdAt: toIso(t.created_at),
      })),
    };
  }
}
