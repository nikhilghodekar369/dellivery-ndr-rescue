/**
 * Stage 4B-B1: PostgreSQL Persistence Adapter Foundation & Provider Account Bindings.
 *
 * Implements `ConversationStore` with:
 *   - Parameterized SQL queries via `pg.Pool`.
 *   - Dedicated client per transaction, guaranteed `client.release()` in `finally`.
 *   - Bounded retry ONLY for transient SQLSTATE `40001` (serialization_failure)
 *     and `40P01` (deadlock_detected).
 *   - Database `clock_timestamp()` for `getTrustedNow()`.
 *   - Global lock order (Rev 4): slot 1 (`provider_account_bindings`) acquired
 *     with `FOR UPDATE` on mutations.
 *
 * Stage 4B-C2/C3 implements the PostgreSQL persistence contract for operation
 * attempts, TMS reconciliation, reminders, timeline events, and outbound delivery.
 * SQL mutations remain transaction-scoped; external network/LLM I/O is performed
 * by workers outside this adapter.
 */

import type { Pool, PoolClient, QueryResultRow } from "pg";
import type { ConfirmableActionType } from "./extractor";
import {
  ConcurrencyConflictError,
  ConversationRoutingConflictError,
  PayloadIntegrityConflictError,
  PersistenceInvariantError,
  PROVIDER_ACCOUNT_ID_RE,
  PROVIDER_NAME_RE,
  TimelinePayloadSchemas,
  evaluateExplicitRefusal,
  type ConfirmationStatus,
  type ConversationStore,
  type ClaimReconciliationLeaseResult,
  type DeliveryReceiptConflictRecord,
  type DeliveryReceiptStatus,
  type ExternalResultCategory,
  type InboxEventRecord,
  type MessageIntegrityConflictAuditEvent,
  type MessageIntegrityConflictRecord,
  type MessageRecord,
  type OutboundProviderAttemptRecord,
  type OperationRecord,
  type OperationStatus,
  type ReadBackObservationRecord,
  type ReconciliationJobRecord,
  type PendingConfirmationRecord,
  type PersistedConversation,
  type ProviderAccountBindingRecord,
  type ProviderDeliveryReceiptRecord,
  type StoreTx,
} from "./persistence-types";

const RETRYABLE_SQLSTATES = new Set(["40001", "40P01"]);
const MAX_TX_RETRIES = 3;

export interface DecryptInboxPayloadInput {
  tenantId: string;
  table: "inbox_events";
  column: "event_payload_encrypted";
  recordId: string;
  ciphertext: string;
}

export interface PostgresStoreOptions {
  maxTxRetries?: number;
  retryDelayMs?: (attempt: number) => number;
  /**
   * Trusted AEAD decryption boundary used by `recordRefusalEvidence()` to inspect
   * persisted inbound message text with exact tenant/table/column/recordId AAD.
   * When omitted, `recordRefusalEvidence()` fails closed.
   */
  decryptPayload?: (input: DecryptInboxPayloadInput) => string;
}

interface ProviderAccountBindingRow extends QueryResultRow {
  id: string;
  tenant_id: string;
  provider_name: string;
  provider_account_id: string;
  active: boolean;
  webhook_secrets_encrypted: string[];
  disabled_by: string | null;
  disabled_at: Date | string | null;
  last_rotated_by: string | null;
  last_rotated_at: Date | string | null;
  created_at: Date | string;
  updated_at: Date | string;
}

function toIso(value: Date | string): string {
  return value instanceof Date ? value.toISOString() : new Date(value).toISOString();
}

function toIsoOrNull(value: Date | string | null | undefined): string | null {
  return value == null ? null : toIso(value);
}

interface ConversationRow extends QueryResultRow {
  id: string;
  tenant_id: string;
  ndr_id: string;
  awb: string;
  brand_id: string;
  reason_code: PersistedConversation["reason_code"];
  state: PersistedConversation["state"];
  previous_state: PersistedConversation["previous_state"];
  reminder_count: number;
  reminder_status: PersistedConversation["reminder_status"];
  ai_paused: boolean;
  version: number;
  last_processed_provider_sequence: string | number | null;
  last_processed_received_at: Date | string | null;
  created_at: Date | string;
  updated_at: Date | string;
}

interface ConfirmationRow extends QueryResultRow {
  id: string;
  tenant_id: string;
  conversation_id: string;
  generation: number;
  action: ConfirmableActionType;
  question_text: string;
  entities: Record<string, unknown>;
  status: ConfirmationStatus;
  expires_at: Date | string;
  created_at: Date | string;
}

function mapConversation(row: ConversationRow): PersistedConversation {
  return {
    id: row.id,
    tenant_id: row.tenant_id,
    ndr_id: row.ndr_id,
    awb: row.awb,
    brand_id: row.brand_id,
    reason_code: row.reason_code,
    state: row.state,
    previous_state: row.previous_state ?? undefined,
    reminder_count: row.reminder_count === 1 ? 1 : 0,
    reminder_status: row.reminder_status,
    ai_paused: row.ai_paused,
    version: row.version,
    last_processed_provider_sequence:
      row.last_processed_provider_sequence === null
        ? null
        : Number(row.last_processed_provider_sequence),
    last_processed_received_at: toIsoOrNull(row.last_processed_received_at),
    created_at: toIso(row.created_at),
    updated_at: toIso(row.updated_at),
  };
}

function mapConfirmation(row: ConfirmationRow): PendingConfirmationRecord {
  return {
    id: row.id,
    tenant_id: row.tenant_id,
    conversation_id: row.conversation_id,
    generation: row.generation,
    action: row.action,
    question_text: row.question_text,
    entities: row.entities,
    status: row.status,
    expires_at: toIso(row.expires_at),
    created_at: toIso(row.created_at),
  };
}

interface InboxEventRow extends QueryResultRow {
  id: string;
  tenant_id: string;
  conversation_id: string | null;
  source: InboxEventRecord["source"];
  event_type: InboxEventRecord["event_type"];
  canonical_event_id: string;
  provider_name: string | null;
  provider_account_id: string | null;
  payload_hash: string;
  event_payload_encrypted: string;
  provider_timestamp: Date | string | null;
  provider_sequence: string | number | null;
  received_at: Date | string;
  processed_at: Date | string | null;
  processing_status: InboxEventRecord["processing_status"];
  processing_owner: string | null;
  processing_token: number;
  processing_lease_expires_at: Date | string | null;
  processing_attempts: number;
  max_processing_attempts: number;
  last_error_code: string | null;
  next_retry_at: Date | string | null;
}

interface MessageRow extends QueryResultRow {
  id: string;
  tenant_id: string;
  conversation_id: string;
  direction: MessageRecord["direction"];
  provider_name: string | null;
  provider_account_id: string | null;
  provider_conversation_id: string | null;
  provider_message_id: string | null;
  raw_text_encrypted: string;
  language: MessageRecord["language"] | null;
  delivery_status: MessageRecord["delivery_status"] | null;
  dispatch_authorized_at: Date | string | null;
  accepted_at: Date | string | null;
  delivered_at: Date | string | null;
  read_at: Date | string | null;
  suppressed_by_control: boolean;
  last_error_code: string | null;
  version: number;
  created_at: Date | string;
}

interface MessageIntegrityConflictRow extends QueryResultRow {
  id: string;
  tenant_id: string;
  provider_name: string;
  provider_account_id: string;
  event_type: string;
  canonical_event_id: string;
  original_inbox_event_id: string;
  conflicting_event_id: string;
  original_fingerprint: string;
  conflicting_fingerprint: string;
  conflicting_payload_encrypted: string | null;
  detected_at: Date | string;
  resolution_status: MessageIntegrityConflictRecord["resolution_status"];
  resolved_by: string | null;
  resolved_at: Date | string | null;
  resolution_note: string | null;
}

interface MessageIntegrityConflictAuditRow extends QueryResultRow {
  id: string;
  conflict_id: string;
  tenant_id: string;
  operator_id: string;
  resolution_status: MessageIntegrityConflictAuditEvent["resolution_status"];
  resolved_at: Date | string;
  resolution_note: string;
}

function mapInboxEvent(row: InboxEventRow): InboxEventRecord {
  return {
    id: row.id,
    tenant_id: row.tenant_id,
    conversation_id: row.conversation_id,
    source: row.source,
    event_type: row.event_type,
    canonical_event_id: row.canonical_event_id,
    provider_name: row.provider_name,
    provider_account_id: row.provider_account_id,
    payload_hash: row.payload_hash,
    event_payload_encrypted: row.event_payload_encrypted,
    provider_timestamp: toIsoOrNull(row.provider_timestamp),
    provider_sequence:
      row.provider_sequence === null ? null : Number(row.provider_sequence),
    received_at: toIso(row.received_at),
    processed_at: toIsoOrNull(row.processed_at),
    processing_status: row.processing_status,
    processing_owner: row.processing_owner,
    processing_token: row.processing_token,
    processing_lease_expires_at: toIsoOrNull(row.processing_lease_expires_at),
    processing_attempts: row.processing_attempts,
    max_processing_attempts: row.max_processing_attempts,
    last_error_code: row.last_error_code,
    next_retry_at: toIsoOrNull(row.next_retry_at),
  };
}

function mapMessage(row: MessageRow): MessageRecord {
  return {
    id: row.id,
    tenant_id: row.tenant_id,
    conversation_id: row.conversation_id,
    direction: row.direction,
    provider_name: row.provider_name ?? undefined,
    provider_account_id: row.provider_account_id,
    provider_conversation_id: row.provider_conversation_id,
    provider_message_id: row.provider_message_id,
    raw_text_encrypted: row.raw_text_encrypted,
    language: row.language ?? undefined,
    delivery_status: row.delivery_status ?? undefined,
    dispatch_authorized_at: toIsoOrNull(row.dispatch_authorized_at),
    accepted_at: toIsoOrNull(row.accepted_at),
    delivered_at: toIsoOrNull(row.delivered_at),
    read_at: toIsoOrNull(row.read_at),
    suppressed_by_control: row.suppressed_by_control,
    last_error_code: row.last_error_code,
    version: row.version,
    created_at: toIso(row.created_at),
  };
}

function mapMessageIntegrityConflict(
  row: MessageIntegrityConflictRow
): MessageIntegrityConflictRecord {
  return {
    id: row.id,
    tenant_id: row.tenant_id,
    provider_name: row.provider_name,
    provider_account_id: row.provider_account_id,
    event_type: row.event_type,
    canonical_event_id: row.canonical_event_id,
    original_inbox_event_id: row.original_inbox_event_id,
    conflicting_event_id: row.conflicting_event_id,
    original_fingerprint: row.original_fingerprint,
    conflicting_fingerprint: row.conflicting_fingerprint,
    conflicting_payload_encrypted: row.conflicting_payload_encrypted,
    detected_at: toIso(row.detected_at),
    resolution_status: row.resolution_status,
    resolved_by: row.resolved_by,
    resolved_at: toIsoOrNull(row.resolved_at),
    resolution_note: row.resolution_note,
  };
}

function mapMessageIntegrityConflictAudit(
  row: MessageIntegrityConflictAuditRow
): MessageIntegrityConflictAuditEvent {
  return {
    id: row.id,
    conflict_id: row.conflict_id,
    tenant_id: row.tenant_id,
    operator_id: row.operator_id,
    resolution_status: row.resolution_status,
    resolved_at: toIso(row.resolved_at),
    resolution_note: row.resolution_note,
  };
}

interface DeliveryReceiptRow extends QueryResultRow {
  id: string;
  tenant_id: string;
  provider_name: string;
  provider_account_id: string | null;
  provider_receipt_id: string;
  provider_message_id: string;
  message_id: string | null;
  status: DeliveryReceiptStatus;
  failed_semantics: "definitive_delivery_failure" | "contradictory_or_ambiguous" | null;
  payload_fingerprint: string;
  correlation_state: "matched" | "unmatched" | "conflict";
  occurred_at: Date | string | null;
  safe_error_code: string | null;
  received_at: Date | string;
}

interface DeliveryReceiptConflictRow extends QueryResultRow {
  id: string;
  tenant_id: string;
  provider_name: string;
  provider_account_id: string | null;
  provider_receipt_id: string;
  original_fingerprint: string;
  conflicting_fingerprint: string;
  received_at: Date | string;
}

function mapDeliveryReceipt(row: DeliveryReceiptRow): ProviderDeliveryReceiptRecord {
  return {
    id: row.id,
    tenant_id: row.tenant_id,
    provider_name: row.provider_name,
    provider_account_id: row.provider_account_id,
    provider_receipt_id: row.provider_receipt_id,
    provider_message_id: row.provider_message_id,
    message_id: row.message_id,
    status: row.status,
    failed_semantics: row.failed_semantics ?? undefined,
    payload_fingerprint: row.payload_fingerprint,
    correlation_state: row.correlation_state,
    occurred_at: toIsoOrNull(row.occurred_at),
    safe_error_code: row.safe_error_code,
    received_at: toIso(row.received_at),
  };
}

function mapDeliveryReceiptConflict(
  row: DeliveryReceiptConflictRow
): DeliveryReceiptConflictRecord {
  return {
    id: row.id,
    tenant_id: row.tenant_id,
    provider_name: row.provider_name,
    provider_account_id: row.provider_account_id,
    provider_receipt_id: row.provider_receipt_id,
    original_fingerprint: row.original_fingerprint,
    conflicting_fingerprint: row.conflicting_fingerprint,
    received_at: toIso(row.received_at),
  };
}

const CANONICAL_EMPTY_OPTOUT_SHA256 =
  "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a";

function evaluateReceiptTransition(
  current: string,
  incoming: DeliveryReceiptStatus,
  failedSemantics: "definitive_delivery_failure" | "contradictory_or_ambiguous" | null | undefined
): "advance" | "preserve" | "conflict" {
  if (
    current === "pending" ||
    current === "retry_pending" ||
    current === "in_flight" ||
    current === "unknown"
  ) {
    return "advance";
  }
  if (current === "accepted") {
    if (incoming === "delivered" || incoming === "read") return "advance";
    if (incoming === "failed") {
      return failedSemantics === "definitive_delivery_failure" ? "advance" : "conflict";
    }
    return "preserve";
  }
  if (current === "delivered") {
    if (incoming === "read") return "advance";
    if (incoming === "failed") return "conflict";
    return "preserve";
  }
  if (current === "read") {
    return incoming === "failed" ? "conflict" : "preserve";
  }
  if (current === "failed") {
    return incoming === "accepted" || incoming === "delivered" || incoming === "read"
      ? "conflict"
      : "preserve";
  }
  return "preserve";
}

function mapBindingMeta(
  row: ProviderAccountBindingRow
): Omit<ProviderAccountBindingRecord, "webhook_secrets_encrypted"> {
  return {
    id: row.id,
    tenant_id: row.tenant_id,
    provider_name: row.provider_name,
    provider_account_id: row.provider_account_id,
    active: row.active,
    disabled_by: row.disabled_by,
    disabled_at: toIsoOrNull(row.disabled_at),
    last_rotated_by: row.last_rotated_by,
    last_rotated_at: toIsoOrNull(row.last_rotated_at),
    created_at: toIso(row.created_at),
    updated_at: toIso(row.updated_at),
  };
}

function getPgErrorCode(err: unknown): string | undefined {
  if (err && typeof err === "object" && "code" in err) {
    const code = (err as { code?: unknown }).code;
    return typeof code === "string" ? code : undefined;
  }
  return undefined;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function mapReconciliationJob(row: Record<string, unknown>): ReconciliationJobRecord {
  return {
    ...row,
    generation: Number(row.generation),
    attempts: Number(row.attempts),
    read_attempts_started: Number(row.read_attempts_started ?? 0),
    max_attempts: Number(row.max_attempts),
    lease_token: Number(row.lease_token),
    next_run_at: toIso(row.next_run_at as Date | string),
    deadline_at: toIso(row.deadline_at as Date | string),
    lease_expires_at: toIsoOrNull(row.lease_expires_at as Date | string | null),
    created_at: toIso(row.created_at as Date | string),
    updated_at: toIso(row.updated_at as Date | string),
    completed_at: toIsoOrNull(row.completed_at as Date | string | null),
  } as unknown as ReconciliationJobRecord;
}

function mapOperationRecord(row: Record<string, unknown>): OperationRecord {
  return {
    ...row,
    created_at: toIso(row.created_at as Date | string),
    updated_at: toIso(row.updated_at as Date | string),
    first_dispatch_intent_at: toIsoOrNull(row.first_dispatch_intent_at as Date | string | null),
    verified_at: toIsoOrNull(row.verified_at as Date | string | null),
    next_action_at: toIsoOrNull(row.next_action_at as Date | string | null),
    attempts: Number(row.attempts),
    tms_verified: Boolean(row.tms_verified),
  } as unknown as OperationRecord;
}

function mapOutboundAttempt(row: Record<string, unknown>): OutboundProviderAttemptRecord {
  return {
    ...row,
    attempt_number: Number(row.attempt_number),
    lease_token: Number(row.lease_token),
    dispatch_authorized_at: toIso(row.dispatch_authorized_at as Date | string),
    response_received_at: toIsoOrNull(row.response_received_at as Date | string | null),
    reconciled_at: toIsoOrNull(row.reconciled_at as Date | string | null),
    idempotency_retention_expires_at: toIsoOrNull(row.idempotency_retention_expires_at as Date | string | null),
    created_at: toIso(row.created_at as Date | string),
  } as unknown as OutboundProviderAttemptRecord;
}

function mapReadBackObservation(row: Record<string, unknown>): ReadBackObservationRecord {
  return {
    ...row,
    job_generation: Number(row.job_generation),
    http_status: row.http_status === null ? null : Number(row.http_status),
    evidence_codes: Array.isArray(row.evidence_codes) ? row.evidence_codes : [],
    requested_at: toIso(row.requested_at as Date | string),
    response_received_at: toIso(row.response_received_at as Date | string),
    source_updated_at: toIsoOrNull(row.source_updated_at as Date | string | null),
    created_at: toIso(row.created_at as Date | string),
  } as unknown as ReadBackObservationRecord;
}


export class PostgresConversationStore implements ConversationStore {
  private readonly pool: Pool;
  private readonly maxTxRetries: number;
  private readonly retryDelayMs: (attempt: number) => number;
  private readonly decryptPayload: ((input: DecryptInboxPayloadInput) => string) | undefined;

  constructor(pool: Pool, options?: PostgresStoreOptions) {
    this.pool = pool;
    this.maxTxRetries = options?.maxTxRetries ?? MAX_TX_RETRIES;
    this.retryDelayMs = options?.retryDelayMs ?? ((attempt) => 10 * 2 ** attempt);
    this.decryptPayload = options?.decryptPayload;
  }

  async withTransaction<T>(fn: (tx: StoreTx) => Promise<T>): Promise<T> {
    let lastError: unknown;
    for (let attempt = 0; attempt <= this.maxTxRetries; attempt += 1) {
      const client = await this.pool.connect();
      try {
        await client.query("BEGIN");
        const tx = this.createTx(client);
        const result = await fn(tx);
        await client.query("COMMIT");
        return result;
      } catch (err) {
        lastError = err;
        try {
          await client.query("ROLLBACK");
        } catch {
          // Swallow rollback error so the original error propagates cleanly.
        }
        const code = getPgErrorCode(err);
        if (code && RETRYABLE_SQLSTATES.has(code) && attempt < this.maxTxRetries) {
          const delay = this.retryDelayMs(attempt);
          if (delay > 0) await sleep(delay);
          continue;
        }
        throw err;
      } finally {
        client.release();
      }
    }
    throw lastError;
  }

  private createTx(client: PoolClient): StoreTx {
    const withdrawExistingOperations = async (tenantId: string, conversationId: string, includeShipmentOptOut = false) => {
      const convRes = await client.query<ConversationRow>(`SELECT * FROM conversations WHERE tenant_id = $1 AND id = $2 FOR UPDATE`, [tenantId, conversationId]);
      const conv = convRes.rows[0];
      if (!conv) throw new PersistenceInvariantError("Referenced conversation does not exist for tenant");
      const opsRes = await client.query<Record<string, unknown>>(
        `SELECT * FROM operations WHERE tenant_id = $1
         AND (conversation_id = $2 OR ($3::boolean AND action = 'opt_out' AND shipment_id = $4))
         ORDER BY id FOR UPDATE`, [tenantId, conversationId, includeShipmentOptOut, conv.awb]
      );
      const ops: Record<string, unknown>[] = opsRes.rows;
      const opIds = ops.map((op: Record<string, unknown>) => String(op.id));
      if (opIds.length) {
        const authIds = ops.map((op) => op.authorization_id).filter((id): id is string => typeof id === "string");
        if (authIds.length) await client.query(`SELECT id FROM action_authorizations WHERE tenant_id = $1 AND id = ANY($2::text[]) ORDER BY id FOR UPDATE`, [tenantId, authIds]);
        await client.query(`SELECT id FROM outbox_events WHERE tenant_id = $1 AND operation_id = ANY($2::text[]) ORDER BY id FOR UPDATE`, [tenantId, opIds]);
      }
      const attemptsRes = opIds.length ? await client.query<Record<string, unknown>>(
        `SELECT * FROM operation_attempts WHERE tenant_id = $1 AND operation_id = ANY($2::text[]) AND outcome = 'started' AND completed_at IS NULL ORDER BY operation_id ASC, attempt_number DESC FOR UPDATE`, [tenantId, opIds]
      ) : { rows: [] as Record<string, unknown>[] };
      const outboxRes = opIds.length ? await client.query<Record<string, unknown>>(`SELECT * FROM outbox_events WHERE tenant_id = $1 AND operation_id = ANY($2::text[]) ORDER BY id`, [tenantId, opIds]) : { rows: [] as Record<string, unknown>[] };
      const cancelledOperationIds: string[] = [];
      const suppressedOperationIds: string[] = [];
      const terminal = new Set(["succeeded", "failed", "skipped", "cancelled"]);
      for (const op of ops) {
        if (op.conversation_id !== conversationId || op.action === "opt_out" || terminal.has(String(op.status))) continue;
        const outbox = (outboxRes.rows as Record<string, unknown>[]).find((row: Record<string, unknown>) => row.operation_id === op.id);
        const attempt = (attemptsRes.rows as Record<string, unknown>[]).find((row: Record<string, unknown>) => row.operation_id === op.id);
        if (!op.first_dispatch_intent_at) {
          if (attempt && attempt.dispatch_intent_at === null) {
            const eventId = `withdrawal:${op.id}:${attempt.attempt_id}:ATTEMPT_CANCELLED_BEFORE_DISPATCH`;
            await client.query(`UPDATE operation_attempts SET outcome = 'cancelled_before_dispatch', completed_at = clock_timestamp(), error_code = 'WITHDRAWN_BEFORE_DISPATCH' WHERE tenant_id = $1 AND attempt_id = $2`, [tenantId, attempt.attempt_id]);
            await client.query(`INSERT INTO operation_attempt_events (id, tenant_id, operation_id, attempt_id, event_type, error_code, payload) VALUES ($1,$2,$3,$4,'ATTEMPT_CANCELLED_BEFORE_DISPATCH','WITHDRAWN_BEFORE_DISPATCH','{}'::jsonb) ON CONFLICT (id) DO NOTHING`, [eventId, tenantId, op.id, attempt.attempt_id]);
          }
          await client.query(`UPDATE operations SET status = 'cancelled', updated_at = clock_timestamp() WHERE tenant_id = $1 AND id = $2`, [tenantId, op.id]);
          if (op.authorization_id) await client.query(`UPDATE action_authorizations SET status = 'invalidated_before_dispatch' WHERE tenant_id = $1 AND id = $2`, [tenantId, op.authorization_id]);
          if (outbox && outbox.status !== "cancelled") await client.query(`UPDATE outbox_events SET status = 'cancelled', lease_owner = NULL, lease_expires_at = NULL, updated_at = clock_timestamp() WHERE tenant_id = $1 AND id = $2`, [tenantId, outbox.id]);
          cancelledOperationIds.push(String(op.id));
        } else {
          if (attempt && attempt.dispatch_intent_at === null) {
            const eventId = `withdrawal:${op.id}:${attempt.attempt_id}:ATTEMPT_SUPPRESSED_BEFORE_DISPATCH`;
            await client.query(`UPDATE operation_attempts SET outcome = 'suppressed_before_dispatch', completed_at = clock_timestamp(), error_code = 'SUPPRESSED_BY_WITHDRAWAL' WHERE tenant_id = $1 AND attempt_id = $2`, [tenantId, attempt.attempt_id]);
            await client.query(`INSERT INTO operation_attempt_events (id, tenant_id, operation_id, attempt_id, event_type, error_code, payload) VALUES ($1,$2,$3,$4,'ATTEMPT_SUPPRESSED_BEFORE_DISPATCH','SUPPRESSED_BY_WITHDRAWAL','{}'::jsonb) ON CONFLICT (id) DO NOTHING`, [eventId, tenantId, op.id, attempt.attempt_id]);
          }
          await client.query(`UPDATE operations SET suppressed_by_withdrawal = TRUE, disposition = 'needs_review', status = CASE WHEN status IN ('pending','in_flight','blocked') THEN 'unknown' ELSE status END, next_action_at = NULL, updated_at = clock_timestamp() WHERE tenant_id = $1 AND id = $2`, [tenantId, op.id]);
          if (outbox && ['pending','in_flight','dead_letter'].includes(String(outbox.status))) await client.query(`UPDATE outbox_events SET status = 'unknown', lease_owner = NULL, lease_expires_at = NULL, updated_at = clock_timestamp() WHERE tenant_id = $1 AND id = $2`, [tenantId, outbox.id]);
          suppressedOperationIds.push(String(op.id));
        }
      }
      return { conv, operations: ops, cancelledOperationIds, suppressedOperationIds };
    };
    return {
      getTrustedNow: async () => {
        const res = await client.query<{ now: Date | string }>(
          "SELECT clock_timestamp() AS now"
        );
        const raw = res.rows[0]?.now;
        if (!raw) throw new Error("Database clock_timestamp() returned no row");
        return raw instanceof Date ? raw : new Date(raw);
      },

      // ---------------------------------------------------------------------
      // Stage 4B-B1: Provider account bindings (slot 1 in Rev 4 lock order)
      // ---------------------------------------------------------------------
      createProviderAccountBinding: async ({
        id,
        tenantId,
        providerName,
        providerAccountId,
        webhookSecretsEncrypted,
      }) => {
        if (!id.trim()) {
          throw new PersistenceInvariantError("id is required for provider account binding");
        }
        if (!tenantId.trim()) {
          throw new PersistenceInvariantError("tenantId is required for provider account binding");
        }
        if (!PROVIDER_NAME_RE.test(providerName)) {
          throw new PersistenceInvariantError(
            "providerName must match /^[a-z0-9][a-z0-9_-]{0,63}$/"
          );
        }
        if (!PROVIDER_ACCOUNT_ID_RE.test(providerAccountId)) {
          throw new PersistenceInvariantError(
            "providerAccountId must match /^[a-z0-9][a-z0-9_-]{0,63}$/"
          );
        }
        try {
          const res = await client.query<ProviderAccountBindingRow>(
            `INSERT INTO provider_account_bindings (
               id, tenant_id, provider_name, provider_account_id, active, webhook_secrets_encrypted
             ) VALUES ($1, $2, $3, $4, TRUE, $5::jsonb)
             RETURNING id, tenant_id, provider_name, provider_account_id, active,
                       disabled_by, disabled_at, last_rotated_by, last_rotated_at,
                       created_at, updated_at`,
            [id, tenantId, providerName, providerAccountId, JSON.stringify(webhookSecretsEncrypted)]
          );
          return mapBindingMeta(res.rows[0]);
        } catch (err) {
          if (getPgErrorCode(err) === "23505") {
            throw new PersistenceInvariantError(
              "Provider account binding already exists and is immutable"
            );
          }
          if (getPgErrorCode(err) === "23503") {
            throw new PersistenceInvariantError("Tenant does not exist");
          }
          throw err;
        }
      },

      disableProviderAccountBinding: async ({
        tenantId,
        providerName,
        providerAccountId,
        disabledBy,
      }) => {
        if (!disabledBy.trim()) {
          throw new PersistenceInvariantError("disabledBy is required to disable a provider account");
        }
        const res = await client.query<ProviderAccountBindingRow>(
          `SELECT id, tenant_id, provider_name, provider_account_id, active,
                  disabled_by, disabled_at, last_rotated_by, last_rotated_at,
                  created_at, updated_at
           FROM provider_account_bindings
           WHERE provider_name = $1 AND provider_account_id = $2
           FOR UPDATE`,
          [providerName, providerAccountId]
        );
        const existing = res.rows[0];
        if (!existing || existing.tenant_id !== tenantId) {
          throw new PersistenceInvariantError("Provider account binding not found for tenant");
        }
        const updated = await client.query<ProviderAccountBindingRow>(
          `UPDATE provider_account_bindings
           SET active = FALSE,
               disabled_by = $3,
               disabled_at = clock_timestamp(),
               updated_at = clock_timestamp()
           WHERE provider_name = $1 AND provider_account_id = $2 AND tenant_id = $4
           RETURNING id, tenant_id, provider_name, provider_account_id, active,
                     disabled_by, disabled_at, last_rotated_by, last_rotated_at,
                     created_at, updated_at`,
          [providerName, providerAccountId, disabledBy, tenantId]
        );
        return mapBindingMeta(updated.rows[0]);
      },

      rotateProviderAccountWebhookSecrets: async ({
        tenantId,
        providerName,
        providerAccountId,
        newSecretsEncrypted,
        rotatedBy,
      }) => {
        if (!rotatedBy.trim()) {
          throw new PersistenceInvariantError("rotatedBy is required to rotate webhook secrets");
        }
        if (newSecretsEncrypted.length === 0 || newSecretsEncrypted.some((s) => !s.trim())) {
          throw new PersistenceInvariantError("newSecretsEncrypted must contain non-empty secrets");
        }
        const res = await client.query<ProviderAccountBindingRow>(
          `SELECT id, tenant_id
           FROM provider_account_bindings
           WHERE provider_name = $1 AND provider_account_id = $2
           FOR UPDATE`,
          [providerName, providerAccountId]
        );
        const existing = res.rows[0];
        if (!existing || existing.tenant_id !== tenantId) {
          throw new PersistenceInvariantError("Provider account binding not found for tenant");
        }
        const updated = await client.query<ProviderAccountBindingRow>(
          `UPDATE provider_account_bindings
           SET webhook_secrets_encrypted = $3::jsonb,
               last_rotated_by = $4,
               last_rotated_at = clock_timestamp(),
               updated_at = clock_timestamp()
           WHERE provider_name = $1 AND provider_account_id = $2 AND tenant_id = $5
           RETURNING id, tenant_id, provider_name, provider_account_id, active,
                     disabled_by, disabled_at, last_rotated_by, last_rotated_at,
                     created_at, updated_at`,
          [
            providerName,
            providerAccountId,
            JSON.stringify(newSecretsEncrypted),
            rotatedBy,
            tenantId,
          ]
        );
        return mapBindingMeta(updated.rows[0]);
      },

      getProviderAccountBinding: async ({ providerName, providerAccountId }) => {
        const res = await client.query<ProviderAccountBindingRow>(
          `SELECT id, tenant_id, provider_name, provider_account_id, active,
                  disabled_by, disabled_at, last_rotated_by, last_rotated_at,
                  created_at, updated_at
           FROM provider_account_bindings
           WHERE provider_name = $1 AND provider_account_id = $2`,
          [providerName, providerAccountId]
        );
        const row = res.rows[0];
        return row ? mapBindingMeta(row) : null;
      },

      getProviderAccountVerificationSecrets: async ({ providerName, providerAccountId }) => {
        const res = await client.query<ProviderAccountBindingRow>(
          `SELECT tenant_id, active, webhook_secrets_encrypted
           FROM provider_account_bindings
           WHERE provider_name = $1 AND provider_account_id = $2`,
          [providerName, providerAccountId]
        );
        const row = res.rows[0];
        if (!row) return { status: "not_found" as const };
        if (!row.active) return { status: "inactive" as const };
        const raw = Array.isArray(row.webhook_secrets_encrypted)
          ? row.webhook_secrets_encrypted
          : [];
        const usable = raw.filter((s): s is string => typeof s === "string" && s.trim().length > 0);
        if (usable.length === 0) return { status: "missing_secrets" as const };
        return {
          status: "active" as const,
          tenantId: row.tenant_id,
          secretsEncrypted: usable,
        };
      },

      // ---------------------------------------------------------------------
      // Stage 4B-B2: Conversations (slot 2) & Confirmations (slot 8)
      // ---------------------------------------------------------------------
      createConversation: async (conv) => {
        try {
          const res = await client.query<ConversationRow>(
            `INSERT INTO conversations (
               id, tenant_id, ndr_id, awb, brand_id, reason_code, state, previous_state,
               reminder_count, reminder_status, ai_paused, version,
               last_processed_provider_sequence, last_processed_received_at
             ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,1,$12,$13)
             RETURNING *`,
            [
              conv.id,
              conv.tenant_id,
              conv.ndr_id,
              conv.awb,
              conv.brand_id,
              conv.reason_code,
              conv.state,
              conv.previous_state ?? null,
              conv.reminder_count,
              conv.reminder_status,
              conv.ai_paused,
              conv.last_processed_provider_sequence ?? null,
              conv.last_processed_received_at ?? null,
            ]
          );
          return mapConversation(res.rows[0]);
        } catch (err) {
          if (getPgErrorCode(err) === "23505") {
            throw new PersistenceInvariantError("Duplicate conversation id or (tenant_id, ndr_id)");
          }
          if (getPgErrorCode(err) === "23503") {
            throw new PersistenceInvariantError("Tenant does not exist");
          }
          throw err;
        }
      },

      loadConversation: async (tenantId, conversationId) => {
        const res = await client.query<ConversationRow>(
          `SELECT * FROM conversations WHERE tenant_id = $1 AND id = $2`,
          [tenantId, conversationId]
        );
        return res.rows[0] ? mapConversation(res.rows[0]) : null;
      },

      saveConversation: async (conv, expectedVersion) => {
        const res = await client.query<ConversationRow>(
          `UPDATE conversations
           SET state = $3,
               previous_state = $4,
               reminder_count = $5,
               reminder_status = $6,
               ai_paused = $7,
               version = version + 1,
               last_processed_provider_sequence = $8,
               last_processed_received_at = $9,
               updated_at = clock_timestamp()
           WHERE tenant_id = $1 AND id = $2 AND version = $10
           RETURNING *`,
          [
            conv.tenant_id,
            conv.id,
            conv.state,
            conv.previous_state ?? null,
            conv.reminder_count,
            conv.reminder_status,
            conv.ai_paused,
            conv.last_processed_provider_sequence ?? null,
            conv.last_processed_received_at ?? null,
            expectedVersion,
          ]
        );
        if (!res.rows[0]) {
          throw new ConcurrencyConflictError(
            `Conversation ${conv.id} version conflict (expected ${expectedVersion})`
          );
        }
        return mapConversation(res.rows[0]);
      },

      createPendingConfirmation: async (rec) => {
        try {
          const res = await client.query<ConfirmationRow>(
            `INSERT INTO pending_confirmations (
               id, tenant_id, conversation_id, generation, action, question_text,
               entities, status, expires_at
             ) VALUES ($1,$2,$3,$4,$5,$6,$7::jsonb,$8,$9)
             RETURNING *`,
            [
              rec.id,
              rec.tenant_id,
              rec.conversation_id,
              rec.generation,
              rec.action,
              rec.question_text,
              JSON.stringify(rec.entities),
              rec.status,
              rec.expires_at,
            ]
          );
          return mapConfirmation(res.rows[0]);
        } catch (err) {
          if (getPgErrorCode(err) === "23505") {
            throw new PersistenceInvariantError(
              "Active confirmation already exists or duplicate confirmation id"
            );
          }
          if (getPgErrorCode(err) === "23503") {
            throw new PersistenceInvariantError("Conversation does not exist for tenant");
          }
          throw err;
        }
      },

      getActiveConfirmation: async (tenantId, conversationId) => {
        const res = await client.query<ConfirmationRow>(
          `SELECT * FROM pending_confirmations
           WHERE tenant_id = $1
             AND conversation_id = $2
             AND status = 'active'
             AND expires_at > clock_timestamp()
           LIMIT 1`,
          [tenantId, conversationId]
        );
        return res.rows[0] ? mapConfirmation(res.rows[0]) : null;
      },

      getConfirmationByIdAndGeneration: async ({
        tenantId,
        conversationId,
        confirmationId,
        generation,
      }) => {
        const res = await client.query<ConfirmationRow>(
          `SELECT * FROM pending_confirmations
           WHERE tenant_id = $1
             AND conversation_id = $2
             AND id = $3
             AND generation = $4`,
          [tenantId, conversationId, confirmationId, generation]
        );
        return res.rows[0] ? mapConfirmation(res.rows[0]) : null;
      },

      invalidateActiveConfirmations: async (tenantId, conversationId) => {
        const res = await client.query<{ id: string }>(
          `UPDATE pending_confirmations
           SET status = 'invalidated'
           WHERE tenant_id = $1 AND conversation_id = $2 AND status = 'active'
           RETURNING id`,
          [tenantId, conversationId]
        );
        return res.rows.length;
      },

      confirmPendingConfirmation: async ({
        tenantId,
        conversationId,
        generation,
        action,
      }) => {
        const res = await client.query<ConfirmationRow>(
          `UPDATE pending_confirmations
           SET status = 'confirmed'
           WHERE tenant_id = $1
             AND conversation_id = $2
             AND generation = $3
             AND action = $4
             AND status = 'active'
             AND expires_at > clock_timestamp()
           RETURNING *`,
          [tenantId, conversationId, generation, action]
        );
        return res.rows[0] ? mapConfirmation(res.rows[0]) : null;
      },

      // ---------------------------------------------------------------------
      // Stage 4B-B3: Inbox events (slot 9), messages (slot 6) & integrity conflicts
      // ---------------------------------------------------------------------
      insertInboxEvent: async (event) => {
        const ins = await client.query<InboxEventRow>(
          `INSERT INTO inbox_events (
             id, tenant_id, conversation_id, source, event_type, canonical_event_id,
             payload_hash, event_payload_encrypted, provider_timestamp, provider_sequence,
             received_at, processing_status
           ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'received')
           ON CONFLICT (tenant_id, event_type, canonical_event_id)
             WHERE provider_account_id IS NULL
           DO NOTHING
           RETURNING *`,
          [
            event.id,
            event.tenant_id,
            event.conversation_id,
            event.source,
            event.event_type,
            event.canonical_event_id,
            event.payload_hash,
            event.event_payload_encrypted,
            event.provider_timestamp ?? null,
            event.provider_sequence ?? null,
            event.received_at,
          ]
        );
        if (ins.rows[0]) {
          return { inserted: true, record: mapInboxEvent(ins.rows[0]) };
        }
        const existingRes = await client.query<InboxEventRow>(
          `SELECT * FROM inbox_events
           WHERE tenant_id = $1 AND event_type = $2 AND canonical_event_id = $3
             AND provider_account_id IS NULL`,
          [event.tenant_id, event.event_type, event.canonical_event_id]
        );
        const existing = existingRes.rows[0];
        if (!existing) {
          throw new PersistenceInvariantError("Inbox conflict lookup returned no row");
        }
        if (
          event.conversation_id !== null &&
          existing.conversation_id !== null &&
          existing.conversation_id !== event.conversation_id
        ) {
          throw new ConversationRoutingConflictError();
        }
        if (existing.payload_hash !== event.payload_hash) {
          throw new PayloadIntegrityConflictError();
        }
        return { inserted: false, record: mapInboxEvent(existing) };
      },

      insertInboxEventV2: async (event) => {
        if (
          !event.id.trim() ||
          !event.tenant_id.trim() ||
          !event.canonical_event_id.trim() ||
          !event.payload_hash.trim()
        ) {
          throw new PersistenceInvariantError(
            "id, tenant_id, canonical_event_id, and payload_hash must be non-empty"
          );
        }
        if (!PROVIDER_NAME_RE.test(event.provider_name)) {
          throw new PersistenceInvariantError("Invalid provider_name format");
        }
        if (!PROVIDER_ACCOUNT_ID_RE.test(event.provider_account_id)) {
          throw new PersistenceInvariantError("Invalid provider_account_id format");
        }
        // Slot 1: provider_account_binding check before dedupe/insert
        const bindingRes = await client.query<{ tenant_id: string; active: boolean }>(
          `SELECT tenant_id, active FROM provider_account_bindings
           WHERE provider_name = $1 AND provider_account_id = $2
           FOR UPDATE`,
          [event.provider_name, event.provider_account_id]
        );
        const binding = bindingRes.rows[0];
        if (!binding || binding.tenant_id !== event.tenant_id) {
          throw new PersistenceInvariantError(
            "Provider account binding not found or tenant/provider mismatch"
          );
        }
        if (!binding.active) {
          throw new PersistenceInvariantError("Provider account binding is inactive");
        }

        const ins = await client.query<InboxEventRow>(
          `INSERT INTO inbox_events (
             id, tenant_id, conversation_id, source, event_type, canonical_event_id,
             provider_name, provider_account_id, payload_hash, event_payload_encrypted,
             provider_timestamp, provider_sequence, received_at, processing_status
           ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,'received')
           ON CONFLICT (tenant_id, provider_name, provider_account_id, event_type, canonical_event_id)
             WHERE provider_account_id IS NOT NULL
           DO NOTHING
           RETURNING *`,
          [
            event.id,
            event.tenant_id,
            event.conversation_id,
            event.source,
            event.event_type,
            event.canonical_event_id,
            event.provider_name,
            event.provider_account_id,
            event.payload_hash,
            event.event_payload_encrypted,
            event.provider_timestamp ?? null,
            event.provider_sequence ?? null,
            event.received_at,
          ]
        );
        if (ins.rows[0]) {
          return { outcome: "inserted" as const, record: mapInboxEvent(ins.rows[0]) };
        }

        const existingRes = await client.query<InboxEventRow>(
          `SELECT * FROM inbox_events
           WHERE tenant_id = $1 AND provider_name = $2 AND provider_account_id = $3
             AND event_type = $4 AND canonical_event_id = $5`,
          [
            event.tenant_id,
            event.provider_name,
            event.provider_account_id,
            event.event_type,
            event.canonical_event_id,
          ]
        );
        const existing = existingRes.rows[0];
        if (!existing) {
          throw new PersistenceInvariantError("Inbox V2 conflict lookup returned no row");
        }
        if (existing.payload_hash === event.payload_hash) {
          return { outcome: "duplicate_idempotent" as const, record: mapInboxEvent(existing) };
        }

        const conflictId = `mic:${event.id}`;
        await client.query(
          `INSERT INTO message_integrity_conflicts (
             id, tenant_id, provider_name, provider_account_id, event_type,
             canonical_event_id, original_inbox_event_id, conflicting_event_id,
             original_fingerprint, conflicting_fingerprint, conflicting_payload_encrypted,
             resolution_status
           ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'unresolved')
           ON CONFLICT (tenant_id, provider_name, provider_account_id, event_type, canonical_event_id, conflicting_fingerprint)
           DO NOTHING`,
          [
            conflictId,
            event.tenant_id,
            event.provider_name,
            event.provider_account_id,
            event.event_type,
            event.canonical_event_id,
            existing.id,
            event.id,
            existing.payload_hash,
            event.payload_hash,
            event.event_payload_encrypted,
          ]
        );
        const confRes = await client.query<MessageIntegrityConflictRow>(
          `SELECT * FROM message_integrity_conflicts
           WHERE tenant_id = $1 AND provider_name = $2 AND provider_account_id = $3
             AND event_type = $4 AND canonical_event_id = $5 AND conflicting_fingerprint = $6`,
          [
            event.tenant_id,
            event.provider_name,
            event.provider_account_id,
            event.event_type,
            event.canonical_event_id,
            event.payload_hash,
          ]
        );
        return {
          outcome: "integrity_conflict" as const,
          original: mapInboxEvent(existing),
          conflict: mapMessageIntegrityConflict(confRes.rows[0]),
        };
      },

      listMessageIntegrityConflicts: async (tenantId, providerName, providerAccountId) => {
        const res = await client.query<MessageIntegrityConflictRow>(
          `SELECT * FROM message_integrity_conflicts
           WHERE tenant_id = $1
             AND ($2::text IS NULL OR provider_name = $2)
             AND ($3::text IS NULL OR provider_account_id = $3)
           ORDER BY detected_at ASC`,
          [tenantId, providerName ?? null, providerAccountId ?? null]
        );
        return res.rows.map(mapMessageIntegrityConflict);
      },

      resolveMessageIntegrityConflict: async ({
        tenantId,
        conflictId,
        resolutionStatus,
        resolvedBy,
        resolutionNote,
      }) => {
        if (!resolvedBy.trim() || !resolutionNote.trim()) {
          throw new PersistenceInvariantError(
            "resolvedBy and resolutionNote are required to resolve an integrity conflict"
          );
        }
        const upd = await client.query<MessageIntegrityConflictRow>(
          `UPDATE message_integrity_conflicts
           SET resolution_status = $3,
               resolved_by = $4,
               resolved_at = clock_timestamp(),
               resolution_note = $5
           WHERE tenant_id = $1 AND id = $2 AND resolution_status = 'unresolved'
           RETURNING *`,
          [tenantId, conflictId, resolutionStatus, resolvedBy, resolutionNote]
        );
        const rec = upd.rows[0];
        if (!rec) {
          throw new PersistenceInvariantError(
            "Message integrity conflict not found or already resolved"
          );
        }
        await client.query(
          `INSERT INTO message_integrity_conflict_audits (
             id, tenant_id, conflict_id, operator_id, resolution_status, resolved_at, resolution_note
           ) VALUES ($1,$2,$3,$4,$5,$6,$7)`,
          [
            `mica:${conflictId}`,
            tenantId,
            conflictId,
            resolvedBy,
            resolutionStatus,
            rec.resolved_at,
            resolutionNote,
          ]
        );
        return mapMessageIntegrityConflict(rec);
      },

      listMessageIntegrityConflictAuditEvents: async (tenantId, conflictId) => {
        const res = await client.query<MessageIntegrityConflictAuditRow>(
          `SELECT * FROM message_integrity_conflict_audits
           WHERE tenant_id = $1
             AND ($2::text IS NULL OR conflict_id = $2)
           ORDER BY resolved_at ASC`,
          [tenantId, conflictId ?? null]
        );
        return res.rows.map(mapMessageIntegrityConflictAudit);
      },

      claimInboxEvent: async ({ tenantId, inboxEventId, workerId, leaseDurationMs }) => {
        if (leaseDurationMs < 150) {
          throw new PersistenceInvariantError("leaseDurationMs must be at least 150ms");
        }
        const res = await client.query<InboxEventRow>(
          `UPDATE inbox_events
           SET processing_status = 'processing',
               processing_owner = $3,
               processing_token = processing_token + 1,
               processing_attempts = processing_attempts + 1,
               processing_lease_expires_at = clock_timestamp() + ($4::double precision * interval '1 millisecond')
           WHERE tenant_id = $1
             AND id = $2
             AND (
               (processing_status IN ('received', 'retry_scheduled') AND (next_retry_at IS NULL OR next_retry_at <= clock_timestamp()))
               OR (processing_status = 'processing' AND processing_lease_expires_at <= clock_timestamp())
             )
             AND processing_attempts < max_processing_attempts
           RETURNING *`,
          [tenantId, inboxEventId, workerId, leaseDurationMs]
        );
        return res.rows[0] ? mapInboxEvent(res.rows[0]) : null;
      },

      renewInboxEventClaim: async ({ tenantId, inboxEventId, claim, leaseDurationMs }) => {
        const res = await client.query<{ id: string }>(
          `UPDATE inbox_events
           SET processing_lease_expires_at = clock_timestamp() + ($5::double precision * interval '1 millisecond')
           WHERE tenant_id = $1
             AND id = $2
             AND processing_status = 'processing'
             AND processing_owner = $3
             AND processing_token = $4
             AND processing_lease_expires_at > clock_timestamp()
           RETURNING id`,
          [tenantId, inboxEventId, claim.workerId, claim.leaseToken, leaseDurationMs]
        );
        return res.rows.length > 0;
      },

      completeInboxEventClaim: async ({
        tenantId,
        inboxEventId,
        claim,
        newStatus,
        errorCode,
        nextRetryAt,
      }) => {
        const res = await client.query<{ id: string }>(
          `UPDATE inbox_events
           SET processing_status = $5,
               processing_owner = NULL,
               processing_lease_expires_at = NULL,
               last_error_code = $6,
               next_retry_at = $7,
               processed_at = CASE WHEN $5 = 'processed' THEN clock_timestamp() ELSE processed_at END
           WHERE tenant_id = $1
             AND id = $2
             AND processing_status = 'processing'
             AND processing_owner = $3
             AND processing_token = $4
             AND processing_lease_expires_at > clock_timestamp()
           RETURNING id`,
          [
            tenantId,
            inboxEventId,
            claim.workerId,
            claim.leaseToken,
            newStatus,
            errorCode ?? null,
            nextRetryAt ?? null,
          ]
        );
        return res.rows.length > 0;
      },

      markInboxEventProcessed: async ({ tenantId, inboxEventId }) => {
        const res = await client.query<InboxEventRow>(
          `UPDATE inbox_events
           SET processing_status = 'processed',
               processing_owner = NULL,
               processing_lease_expires_at = NULL,
               processed_at = COALESCE(processed_at, clock_timestamp())
           WHERE tenant_id = $1 AND id = $2
           RETURNING *`,
          [tenantId, inboxEventId]
        );
        if (!res.rows[0]) {
          throw new PersistenceInvariantError("Inbox event not found for tenant");
        }
        return mapInboxEvent(res.rows[0]);
      },

      loadInboxEvent: async (tenantId, inboxEventId) => {
        const res = await client.query<InboxEventRow>(
          `SELECT * FROM inbox_events WHERE tenant_id = $1 AND id = $2`,
          [tenantId, inboxEventId]
        );
        return res.rows[0] ? mapInboxEvent(res.rows[0]) : null;
      },

      linkInboxEventToConversation: async ({ tenantId, inboxEventId, conversationId }) => {
        const res = await client.query<InboxEventRow>(
          `UPDATE inbox_events
           SET conversation_id = $3
           WHERE tenant_id = $1 AND id = $2
             AND (conversation_id IS NULL OR conversation_id = $3)
           RETURNING *`,
          [tenantId, inboxEventId, conversationId]
        );
        if (!res.rows[0]) {
          throw new PersistenceInvariantError(
            "Inbox event not found or already linked to a different conversation"
          );
        }
        return mapInboxEvent(res.rows[0]);
      },

      appendMessage: async (msg) => {
        if (msg.direction === "inbound" && (!msg.provider_message_id || !msg.provider_message_id.trim())) {
          throw new PersistenceInvariantError("Inbound message requires non-null provider_message_id");
        }
        try {
          const res = await client.query<MessageRow>(
            `INSERT INTO messages (
               id, tenant_id, conversation_id, direction, provider_name, provider_account_id,
               provider_conversation_id, provider_message_id, raw_text_encrypted, language,
               delivery_status, dispatch_authorized_at, accepted_at, delivered_at, read_at,
               suppressed_by_control, last_error_code, version
             ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)
             RETURNING *`,
            [
              msg.id,
              msg.tenant_id,
              msg.conversation_id,
              msg.direction,
              msg.provider_name ?? null,
              msg.provider_account_id ?? null,
              msg.provider_conversation_id ?? null,
              msg.provider_message_id,
              msg.raw_text_encrypted,
              msg.language ?? null,
              msg.delivery_status ?? (msg.direction === "outbound" ? "pending" : null),
              msg.dispatch_authorized_at ?? null,
              msg.accepted_at ?? null,
              msg.delivered_at ?? null,
              msg.read_at ?? null,
              msg.suppressed_by_control ?? false,
              msg.last_error_code ?? null,
              msg.version ?? 1,
            ]
          );
          return { inserted: true, record: mapMessage(res.rows[0]) };
        } catch (err) {
          if (getPgErrorCode(err) === "23505") {
            const existing = await client.query<MessageRow>(
              `SELECT * FROM messages WHERE tenant_id = $1 AND id = $2`,
              [msg.tenant_id, msg.id]
            );
            if (existing.rows[0]) {
              return { inserted: false, record: mapMessage(existing.rows[0]) };
            }
            throw new PersistenceInvariantError("Duplicate provider message identity");
          }
          if (getPgErrorCode(err) === "23503") {
            throw new PersistenceInvariantError("Conversation does not exist for tenant");
          }
          throw err;
        }
      },

      getMessageById: async (tenantId, messageId) => {
        const res = await client.query<MessageRow>(
          `SELECT * FROM messages WHERE tenant_id = $1 AND id = $2`,
          [tenantId, messageId]
        );
        return res.rows[0] ? mapMessage(res.rows[0]) : null;
      },

      getMessageByProviderId: async (tenantId, providerName, providerMessageId) => {
        const res = await client.query<MessageRow>(
          `SELECT * FROM messages
           WHERE tenant_id = $1 AND provider_name = $2 AND provider_message_id = $3
           LIMIT 1`,
          [tenantId, providerName, providerMessageId]
        );
        return res.rows[0] ? mapMessage(res.rows[0]) : null;
      },

      listRecentInboundMessages: async (tenantId, conversationId, limit) => {
        const clamped = Math.max(1, Math.min(10, Math.floor(limit)));
        const res = await client.query<MessageRow>(
          `SELECT * FROM (
             SELECT * FROM messages
             WHERE tenant_id = $1 AND conversation_id = $2 AND direction = 'inbound'
             ORDER BY created_at DESC, id DESC
             LIMIT $3
           ) recent
           ORDER BY created_at ASC, id ASC`,
          [tenantId, conversationId, clamped]
        );
        return res.rows.map(mapMessage);
      },

      // ---------------------------------------------------------------------
      // Stage 4B-B4: Delivery receipts & atomic inbound/control ingestion
      // ---------------------------------------------------------------------
      recordDeliveryReceipt: async ({
        id,
        tenantId,
        providerName,
        providerAccountId,
        providerReceiptId,
        providerMessageId,
        status,
        failedSemantics,
        payloadFingerprint,
        occurredAt,
        errorCode,
      }) => {
        const acctId = providerAccountId ?? null;
        if (acctId !== null && !PROVIDER_ACCOUNT_ID_RE.test(acctId)) {
          throw new PersistenceInvariantError("Invalid providerAccountId format");
        }
        const effectiveFailedSemantics =
          status === "failed" ? failedSemantics ?? "contradictory_or_ambiguous" : null;

        const existingRes = await client.query<DeliveryReceiptRow>(
          `SELECT * FROM delivery_receipts
           WHERE tenant_id = $1
             AND provider_name = $2
             AND provider_account_id IS NOT DISTINCT FROM $3
             AND provider_receipt_id = $4`,
          [tenantId, providerName, acctId, providerReceiptId]
        );
        const existing = existingRes.rows[0];
        if (existing) {
          if (existing.payload_fingerprint === payloadFingerprint) {
            return { result: "duplicate_idempotent" as const, receipt: mapDeliveryReceipt(existing) };
          }
          await client.query(
            `INSERT INTO delivery_receipt_conflicts (
               id, tenant_id, provider_name, provider_account_id, provider_receipt_id,
               original_fingerprint, conflicting_fingerprint
             ) VALUES ($1,$2,$3,$4,$5,$6,$7)`,
            [
              `${id}:conflict`,
              tenantId,
              providerName,
              acctId,
              providerReceiptId,
              existing.payload_fingerprint,
              payloadFingerprint,
            ]
          );
          return { result: "conflict" as const, receipt: mapDeliveryReceipt(existing) };
        }

        const msgRes = await client.query<MessageRow>(
          `SELECT * FROM messages
           WHERE tenant_id = $1
             AND provider_name = $2
             AND provider_account_id IS NOT DISTINCT FROM $3
             AND provider_message_id = $4
           FOR UPDATE`,
          [tenantId, providerName, acctId, providerMessageId]
        );
        const matchedMsg = msgRes.rows[0];
        let correlationState: "matched" | "unmatched" | "conflict" = matchedMsg
          ? "matched"
          : "unmatched";
        let transition: "advance" | "preserve" | "conflict" = "preserve";

        if (matchedMsg) {
          transition = evaluateReceiptTransition(
            matchedMsg.delivery_status ?? "pending",
            status,
            effectiveFailedSemantics
          );
          if (transition === "conflict") {
            correlationState = "conflict";
          }
        }

        const ins = await client.query<DeliveryReceiptRow>(
          `INSERT INTO delivery_receipts (
             id, tenant_id, provider_name, provider_account_id, provider_receipt_id,
             provider_message_id, message_id, status, failed_semantics,
             payload_fingerprint, correlation_state, occurred_at, safe_error_code
           ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
           RETURNING *`,
          [
            id,
            tenantId,
            providerName,
            acctId,
            providerReceiptId,
            providerMessageId,
            matchedMsg?.id ?? null,
            status,
            effectiveFailedSemantics,
            payloadFingerprint,
            correlationState,
            occurredAt ?? null,
            errorCode ?? null,
          ]
        );
        const receipt = mapDeliveryReceipt(ins.rows[0]);

        if (!matchedMsg) {
          return { result: "inserted_unmatched" as const, receipt };
        }
        if (transition === "advance") {
          await client.query(
            `UPDATE messages
             SET delivery_status = $3,
                 accepted_at = CASE WHEN $3 = 'accepted' THEN COALESCE(accepted_at, COALESCE($4::timestamptz, clock_timestamp())) ELSE accepted_at END,
                 delivered_at = CASE WHEN $3 = 'delivered' THEN COALESCE($4::timestamptz, clock_timestamp()) ELSE delivered_at END,
                 read_at = CASE WHEN $3 = 'read' THEN COALESCE($4::timestamptz, clock_timestamp()) ELSE read_at END,
                 last_error_code = CASE WHEN $3 = 'failed' THEN $5 ELSE last_error_code END,
                 version = version + 1
             WHERE tenant_id = $1 AND id = $2`,
            [tenantId, matchedMsg.id, status, occurredAt ?? null, errorCode ?? null]
          );
          return { result: "inserted_matched" as const, receipt };
        }
        if (transition === "conflict") {
          await client.query(
            `INSERT INTO delivery_receipt_conflicts (
               id, tenant_id, provider_name, provider_account_id, provider_receipt_id,
               original_fingerprint, conflicting_fingerprint
             ) VALUES ($1,$2,$3,$4,$5,$6,$7)`,
            [
              `${id}:state_conflict`,
              tenantId,
              providerName,
              acctId,
              providerReceiptId,
              matchedMsg.delivery_status ?? "pending",
              status,
            ]
          );
          return { result: "conflict" as const, receipt };
        }
        return { result: "inserted_matched" as const, receipt };
      },

      listUnmatchedDeliveryReceipts: async (tenantId, providerName) => {
        const res = await client.query<DeliveryReceiptRow>(
          `SELECT * FROM delivery_receipts
           WHERE tenant_id = $1 AND provider_name = $2 AND correlation_state = 'unmatched'
           ORDER BY received_at ASC`,
          [tenantId, providerName]
        );
        return res.rows.map(mapDeliveryReceipt);
      },

      listDeliveryReceiptConflicts: async (tenantId, providerName) => {
        const res = await client.query<DeliveryReceiptConflictRow>(
          `SELECT * FROM delivery_receipt_conflicts
           WHERE tenant_id = $1 AND ($2::text IS NULL OR provider_name = $2)
           ORDER BY received_at ASC`,
          [tenantId, providerName ?? null]
        );
        return res.rows.map(mapDeliveryReceiptConflict);
      },

      ingestInboundMessageWithControlAtomic: async ({
        tenantId,
        conversationId,
        providerName,
        providerAccountId,
        providerConversationId,
        inboxEventId,
        canonicalEventId,
        payloadHash,
        eventPayloadEncrypted,
        messageId,
        providerMessageId,
        rawTextEncrypted,
        stopClassification,
        optOutEmptyPayloadEncrypted,
        optOutEmptyPayloadHash,
        timelineEventId,
      }) => {
        if (
          !tenantId.trim() ||
          !conversationId.trim() ||
          !providerConversationId.trim() ||
          !inboxEventId.trim() ||
          !canonicalEventId.trim() ||
          !payloadHash.trim() ||
          !messageId.trim() ||
          !providerMessageId.trim()
        ) {
          throw new PersistenceInvariantError("Required inbound ingestion identifiers are missing");
        }
        if (!PROVIDER_NAME_RE.test(providerName) || !PROVIDER_ACCOUNT_ID_RE.test(providerAccountId)) {
          throw new PersistenceInvariantError("Invalid providerName or providerAccountId");
        }
        if (stopClassification === "explicit_stop") {
          if (!optOutEmptyPayloadEncrypted?.trim() || !optOutEmptyPayloadHash?.trim()) {
            throw new PersistenceInvariantError(
              "optOutEmptyPayloadEncrypted and optOutEmptyPayloadHash are required for explicit_stop"
            );
          }
          if (optOutEmptyPayloadHash !== CANONICAL_EMPTY_OPTOUT_SHA256) {
            throw new PersistenceInvariantError("optOutEmptyPayloadHash must equal sha256('{}')");
          }
        }

        // Rev 4 lock slot 1: provider_account_binding
        const bindRes = await client.query<{ tenant_id: string; active: boolean }>(
          `SELECT tenant_id, active FROM provider_account_bindings
           WHERE provider_name = $1 AND provider_account_id = $2
           FOR UPDATE`,
          [providerName, providerAccountId]
        );
        const binding = bindRes.rows[0];
        if (!binding || binding.tenant_id !== tenantId) {
          throw new PersistenceInvariantError(
            "Provider account binding not found or tenant/provider mismatch"
          );
        }
        if (!binding.active) {
          throw new PersistenceInvariantError("Provider account binding is inactive");
        }

        // Rev 4 lock slot 2: conversation
        const convRes = await client.query<ConversationRow>(
          `SELECT * FROM conversations WHERE tenant_id = $1 AND id = $2 FOR UPDATE`,
          [tenantId, conversationId]
        );
        const conv = convRes.rows[0];
        if (!conv) {
          throw new PersistenceInvariantError("Conversation not found for tenant");
        }

        // Pre-lock affected existing rows in strict Rev 4 canonical order before any
        // slot 9 (inbox_events) read/write or dependent mutations:
        // 1. provider_account_binding (locked above)
        // 2. conversation (locked above)
        // 3. operation -> 4. authorization -> 5. outbox -> 6. message -> 7. reminder -> 8. confirmation -> 9. inbox
        const isStop =
          stopClassification === "explicit_stop" || stopClassification === "ambiguous_stop";
        if (isStop) {
          // Shipment-level advisory lock for explicit_stop serializes cross-conversation
          // opt_out uniqueness on (tenant_id, shipment_id) before slot-3 operations access.
          // Acquired strictly between slot 2 (conversation) and slot 3 (operation) with no
          // reverse lock-order dependency; preserves uq_opt_out_per_shipment constraint.
          if (stopClassification === "explicit_stop") {
            await client.query(
              `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
              [`opt_out:${tenantId}:${conv.awb}`]
            );
          }
          // Rev 4 lock slot 3: operation
          await client.query(
            `SELECT id FROM operations
             WHERE tenant_id = $1 AND conversation_id = $2
             ORDER BY id
             FOR UPDATE`,
            [tenantId, conversationId]
          );
          // Rev 4 lock slot 4: authorization
          await client.query(
            `SELECT id FROM action_authorizations
             WHERE tenant_id = $1 AND conversation_id = $2
             ORDER BY id
             FOR UPDATE`,
            [tenantId, conversationId]
          );
          // Operation-attempt rows are locked after their operation/auth/outbox parents.
        }
        // Rev 4 lock slot 5: outbox (all inbound replies can withdraw an unsent reminder).
        await client.query(
          `SELECT id FROM outbox_events WHERE tenant_id = $1 AND conversation_id = $2 ORDER BY id FOR UPDATE`,
          [tenantId, conversationId]
        );
        if (isStop) {
          await client.query(
            `SELECT a.attempt_id FROM operation_attempts a
             JOIN operations o ON o.tenant_id = a.tenant_id AND o.id = a.operation_id
             WHERE a.tenant_id = $1 AND o.conversation_id = $2
             ORDER BY a.operation_id, a.attempt_number DESC FOR UPDATE OF a`,
            [tenantId, conversationId]
          );
        }
        // Rev 4 lock slot 6: outbound messages.
        await client.query(
          `SELECT id FROM messages WHERE tenant_id = $1 AND conversation_id = $2 AND direction = 'outbound' ORDER BY id FOR UPDATE`,
          [tenantId, conversationId]
        );
        // Rev 4 lock slot 7: reminder (eligible unsent reminders cancelled on every inbound reply)
        await client.query(
          `SELECT id FROM reminder_jobs
           WHERE tenant_id = $1 AND conversation_id = $2
             AND status NOT IN ('cancelled', 'sent')
           ORDER BY id
           FOR UPDATE`,
          [tenantId, conversationId]
        );
        if (isStop) {
          // Rev 4 lock slot 8: confirmation (+ associated refusal_evidence)
          await client.query(
            `SELECT id FROM pending_confirmations
             WHERE tenant_id = $1 AND conversation_id = $2 AND status = 'active'
             ORDER BY id
             FOR UPDATE`,
            [tenantId, conversationId]
          );
          await client.query(
            `SELECT id FROM refusal_evidence
             WHERE tenant_id = $1 AND conversation_id = $2 AND status = 'valid'
             ORDER BY id
             FOR UPDATE`,
            [tenantId, conversationId]
          );
        }

        // Rev 4 lock slot 9: inbox deduplication check (all higher-priority rows already locked)
        const existingRes = await client.query<InboxEventRow>(
          `SELECT * FROM inbox_events
           WHERE tenant_id = $1 AND provider_name = $2 AND provider_account_id = $3
             AND event_type = 'customer_message' AND canonical_event_id = $4`,
          [tenantId, providerName, providerAccountId, canonicalEventId]
        );
        const existing = existingRes.rows[0];
        if (existing) {
          if (existing.conversation_id !== conversationId) {
            throw new ConversationRoutingConflictError(
              "Duplicate canonical event ID associated with a different conversation"
            );
          }
          if (existing.payload_hash === payloadHash) {
            const linkRes = await client.query<{ message_id: string }>(
              `SELECT message_id FROM inbox_event_messages
               WHERE tenant_id = $1 AND inbox_event_id = $2`,
              [tenantId, existing.id]
            );
            const linkedMsgId = linkRes.rows[0]?.message_id;
            if (!linkedMsgId) {
              throw new PersistenceInvariantError(
                "Missing inbox-to-message association for duplicate canonical event"
              );
            }
            const origMsgRes = await client.query<MessageRow>(
              `SELECT * FROM messages WHERE tenant_id = $1 AND id = $2`,
              [tenantId, linkedMsgId]
            );
            const origMsg = origMsgRes.rows[0];
            if (!origMsg) {
              throw new PersistenceInvariantError(
                "Missing inbox-to-message association for duplicate canonical event"
              );
            }
            if (
              origMsg.tenant_id !== tenantId ||
              origMsg.conversation_id !== conversationId ||
              origMsg.provider_name !== providerName ||
              (origMsg.provider_account_id ?? null) !== providerAccountId ||
              origMsg.provider_conversation_id !== providerConversationId ||
              origMsg.provider_message_id !== providerMessageId
            ) {
              throw new ConversationRoutingConflictError(
                "Duplicate canonical event ID with mismatched provider conversation or message identity"
              );
            }
            return { outcome: "duplicate_idempotent" as const, inboxEvent: mapInboxEvent(existing) };
          }
          const conflictId = `mic:${inboxEventId}`;
          await client.query(
            `INSERT INTO message_integrity_conflicts (
               id, tenant_id, provider_name, provider_account_id, event_type,
               canonical_event_id, original_inbox_event_id, conflicting_event_id,
               original_fingerprint, conflicting_fingerprint, conflicting_payload_encrypted,
               resolution_status
             ) VALUES ($1,$2,$3,$4,'customer_message',$5,$6,$7,$8,$9,$10,'unresolved')
             ON CONFLICT (tenant_id, provider_name, provider_account_id, event_type, canonical_event_id, conflicting_fingerprint)
             DO NOTHING`,
            [
              conflictId,
              tenantId,
              providerName,
              providerAccountId,
              canonicalEventId,
              existing.id,
              inboxEventId,
              existing.payload_hash,
              payloadHash,
              eventPayloadEncrypted,
            ]
          );
          const confRes = await client.query<MessageIntegrityConflictRow>(
            `SELECT * FROM message_integrity_conflicts
             WHERE tenant_id = $1 AND provider_name = $2 AND provider_account_id = $3
               AND event_type = 'customer_message' AND canonical_event_id = $4
               AND conflicting_fingerprint = $5`,
            [tenantId, providerName, providerAccountId, canonicalEventId, payloadHash]
          );
          return {
            outcome: "integrity_conflict" as const,
            original: mapInboxEvent(existing),
            conflict: mapMessageIntegrityConflict(confRes.rows[0]),
          };
        }

        // Insert inbox event, inbound message & explicit 1:1 association
        const ibRes = await client.query<InboxEventRow>(
          `INSERT INTO inbox_events (
             id, tenant_id, conversation_id, source, event_type, canonical_event_id,
             provider_name, provider_account_id, payload_hash, event_payload_encrypted,
             processing_status
           ) VALUES ($1,$2,$3,'customer_channel','customer_message',$4,$5,$6,$7,$8,'received')
           RETURNING *`,
          [
            inboxEventId,
            tenantId,
            conversationId,
            canonicalEventId,
            providerName,
            providerAccountId,
            payloadHash,
            eventPayloadEncrypted,
          ]
        );
        const msgRes = await client.query<MessageRow>(
          `INSERT INTO messages (
             id, tenant_id, conversation_id, direction, provider_name, provider_account_id,
             provider_conversation_id, provider_message_id, raw_text_encrypted
           ) VALUES ($1,$2,$3,'inbound',$4,$5,$6,$7,$8)
           RETURNING *`,
          [
            messageId,
            tenantId,
            conversationId,
            providerName,
            providerAccountId,
            providerConversationId,
            providerMessageId,
            rawTextEncrypted,
          ]
        );
        await client.query(
          `INSERT INTO inbox_event_messages (inbox_event_id, tenant_id, message_id)
           VALUES ($1,$2,$3)`,
          [inboxEventId, tenantId, messageId]
        );

        // Cancel eligible reminders only when their linked outbound message has not
        // crossed dispatch authorization. Keep already-authorized reminders intact,
        // but suppress their in-flight messages.
        const reminderCandidates = await client.query<Record<string, unknown>>(
          `SELECT r.id AS reminder_id, o.id AS outbox_id, o.status AS outbox_status,
                  m.id AS message_id, m.dispatch_authorized_at
           FROM reminder_jobs r
           LEFT JOIN outbox_events o ON o.tenant_id = r.tenant_id AND o.id = r.outbox_event_id
           LEFT JOIN messages m ON m.tenant_id = o.tenant_id AND m.id = o.message_id
           WHERE r.tenant_id = $1 AND r.conversation_id = $2 AND r.status NOT IN ('cancelled','sent')
           ORDER BY r.id`, [tenantId, conversationId]
        );
        const cancelledReminderIds: string[] = []; const cancelledOutboundMessageIds: string[] = []; const suppressedInFlightMessageIds: string[] = [];
        const cancelReminderOutboxIds: string[] = []; const cancelReminderMessageIds: string[] = []; const suppressReminderMessageIds: string[] = [];
        for (const candidate of reminderCandidates.rows) {
          if (candidate.dispatch_authorized_at) {
            if (candidate.message_id) { suppressReminderMessageIds.push(String(candidate.message_id)); suppressedInFlightMessageIds.push(String(candidate.message_id)); }
            continue;
          }
          cancelledReminderIds.push(String(candidate.reminder_id));
          if (candidate.outbox_id && !["cancelled", "sent"].includes(String(candidate.outbox_status))) cancelReminderOutboxIds.push(String(candidate.outbox_id));
          if (candidate.message_id) { cancelReminderMessageIds.push(String(candidate.message_id)); cancelledOutboundMessageIds.push(String(candidate.message_id)); }
        }
        if (cancelReminderOutboxIds.length) await client.query(`UPDATE outbox_events SET status = 'cancelled', lease_owner = NULL, lease_expires_at = NULL, updated_at = clock_timestamp() WHERE tenant_id = $1 AND id = ANY($2::text[])`, [tenantId, cancelReminderOutboxIds]);
        const suppressIds = [...new Set([...cancelReminderMessageIds, ...suppressReminderMessageIds])];
        if (suppressIds.length) await client.query(`UPDATE messages SET suppressed_by_control = TRUE, delivery_status = CASE WHEN id = ANY($3::text[]) THEN 'cancelled' ELSE delivery_status END, version = COALESCE(version,1) + 1 WHERE tenant_id = $1 AND id = ANY($2::text[])`, [tenantId, suppressIds, cancelReminderMessageIds]);
        if (cancelledReminderIds.length) await client.query(`UPDATE reminder_jobs SET status = 'cancelled', lease_owner = NULL, lease_expires_at = NULL, updated_at = clock_timestamp() WHERE tenant_id = $1 AND id = ANY($2::text[])`, [tenantId, cancelledReminderIds]);
        let invalidatedConfirmations = 0;
        let invalidatedRefusalEvidence = 0;
        let optOutOperationId: string | null = null;
        let finalConv = conv;

        if (stopClassification === "explicit_stop" || stopClassification === "ambiguous_stop") {
          const cancelOutRes = await client.query<{ id: string }>(
            `UPDATE messages
             SET delivery_status = 'cancelled', suppressed_by_control = TRUE, version = version + 1
             WHERE tenant_id = $1 AND conversation_id = $2 AND direction = 'outbound'
               AND dispatch_authorized_at IS NULL
               AND (delivery_status IS NULL OR delivery_status NOT IN ('accepted','delivered','read','cancelled','failed'))
             RETURNING id`,
            [tenantId, conversationId]
          );
          cancelledOutboundMessageIds.push(...cancelOutRes.rows.map((r) => r.id));

          const suppOutRes = await client.query<{ id: string }>(
            `UPDATE messages
             SET suppressed_by_control = TRUE, version = version + 1
             WHERE tenant_id = $1 AND conversation_id = $2 AND direction = 'outbound'
               AND dispatch_authorized_at IS NOT NULL
               AND (delivery_status IS NULL OR delivery_status NOT IN ('accepted','delivered','read','cancelled','failed'))
             RETURNING id`,
            [tenantId, conversationId]
          );
          suppressedInFlightMessageIds.push(...suppOutRes.rows.map((r) => r.id));

          const invConfRes = await client.query<{ id: string }>(
            `UPDATE pending_confirmations
             SET status = 'invalidated'
             WHERE tenant_id = $1 AND conversation_id = $2 AND status = 'active'
             RETURNING id`,
            [tenantId, conversationId]
          );
          invalidatedConfirmations = invConfRes.rows.length;

          const invEvRes = await client.query<{ id: string }>(
            `UPDATE refusal_evidence
             SET status = 'invalidated'
             WHERE tenant_id = $1 AND conversation_id = $2 AND status = 'valid'
             RETURNING id`,
            [tenantId, conversationId]
          );
          invalidatedRefusalEvidence = invEvRes.rows.length;

          // Withdraw operations using the same durable attempt semantics as the memory store.
          const incompleteAttempts = await client.query<Record<string, unknown>>(
            `SELECT a.*, o.first_dispatch_intent_at
             FROM operation_attempts a JOIN operations o ON o.tenant_id = a.tenant_id AND o.id = a.operation_id
             WHERE a.tenant_id = $1 AND o.conversation_id = $2 AND o.status NOT IN ('succeeded','failed','skipped','cancelled') AND a.outcome = 'started' AND a.completed_at IS NULL
             ORDER BY a.operation_id ASC, a.attempt_number DESC`, [tenantId, conversationId]
          );
          const handledAttemptOperations = new Set<string>();
          for (const attempt of incompleteAttempts.rows) {
            const opId = String(attempt.operation_id);
            if (handledAttemptOperations.has(opId)) continue;
            handledAttemptOperations.add(opId);
            if (attempt.dispatch_intent_at !== null) continue;
            const wasDispatched = attempt.first_dispatch_intent_at !== null;
            const outcome = wasDispatched ? 'suppressed_before_dispatch' : 'cancelled_before_dispatch';
            const eventType = wasDispatched ? 'ATTEMPT_SUPPRESSED_BEFORE_DISPATCH' : 'ATTEMPT_CANCELLED_BEFORE_DISPATCH';
            const error = wasDispatched ? 'SUPPRESSED_BY_WITHDRAWAL' : 'WITHDRAWN_BEFORE_DISPATCH';
            await client.query(`UPDATE operation_attempts SET outcome = $3, completed_at = clock_timestamp(), error_code = $4 WHERE tenant_id = $1 AND attempt_id = $2`, [tenantId, attempt.attempt_id, outcome, error]);
            await client.query(`INSERT INTO operation_attempt_events (id, tenant_id, operation_id, attempt_id, event_type, error_code, payload) VALUES ($1,$2,$3,$4,$5,$6,'{}'::jsonb) ON CONFLICT (id) DO NOTHING`, [`withdrawal:${opId}:${attempt.attempt_id}:${eventType}`, tenantId, opId, attempt.attempt_id, eventType, error]);
          }
          await client.query(
            `UPDATE action_authorizations a SET status = 'invalidated_before_dispatch'
             FROM operations o WHERE o.tenant_id = $1 AND o.conversation_id = $2 AND o.action <> 'opt_out'
               AND o.first_dispatch_intent_at IS NULL AND o.status NOT IN ('succeeded','failed','skipped','cancelled')
               AND a.tenant_id = o.tenant_id AND a.id = o.authorization_id`, [tenantId, conversationId]
          );
          await client.query(
            `UPDATE outbox_events e SET status = 'cancelled', lease_owner = NULL, lease_expires_at = NULL, updated_at = clock_timestamp()
             FROM operations o WHERE o.tenant_id = $1 AND o.conversation_id = $2 AND o.action <> 'opt_out'
               AND o.first_dispatch_intent_at IS NULL AND o.status NOT IN ('succeeded','failed','skipped','cancelled')
               AND e.tenant_id = o.tenant_id AND e.operation_id = o.id AND e.status <> 'cancelled'`, [tenantId, conversationId]
          );
          await client.query(
            `UPDATE outbox_events e SET status = 'unknown', lease_owner = NULL, lease_expires_at = NULL, updated_at = clock_timestamp()
             FROM operations o WHERE o.tenant_id = $1 AND o.conversation_id = $2 AND o.action <> 'opt_out'
               AND o.first_dispatch_intent_at IS NOT NULL AND o.status NOT IN ('succeeded','failed','skipped','cancelled')
               AND e.tenant_id = o.tenant_id AND e.operation_id = o.id AND e.status IN ('pending','in_flight','dead_letter')`, [tenantId, conversationId]
          );
          await client.query(
            `UPDATE operations SET status = 'cancelled', updated_at = clock_timestamp()
             WHERE tenant_id = $1 AND conversation_id = $2 AND action <> 'opt_out'
               AND first_dispatch_intent_at IS NULL AND status NOT IN ('succeeded','failed','skipped','cancelled')`, [tenantId, conversationId]
          );
          await client.query(
            `UPDATE operations SET status = CASE WHEN status IN ('pending','in_flight','blocked') THEN 'unknown' ELSE status END,
                 suppressed_by_withdrawal = TRUE, disposition = 'needs_review', next_action_at = NULL, updated_at = clock_timestamp()
             WHERE tenant_id = $1 AND conversation_id = $2 AND action <> 'opt_out'
               AND first_dispatch_intent_at IS NOT NULL AND status NOT IN ('succeeded','failed','skipped','cancelled')`, [tenantId, conversationId]
          );

          const nextState = stopClassification === "explicit_stop" ? "OPTED_OUT" : "HUMAN_TAKEOVER";
          const updConv = await client.query<ConversationRow>(
            `UPDATE conversations
             SET state = $3, ai_paused = TRUE, version = version + 1, updated_at = clock_timestamp()
             WHERE tenant_id = $1 AND id = $2
             RETURNING *`,
            [tenantId, conversationId, nextState]
          );
          finalConv = updConv.rows[0] ?? conv;

          if (stopClassification === "explicit_stop") {
            const existingOptOut = await client.query<{ id: string }>(
              `SELECT id FROM operations
               WHERE tenant_id = $1 AND shipment_id = $2 AND action = 'opt_out'
                 AND status IN ('pending','in_flight','verifying','blocked','unknown','succeeded','skipped')
               LIMIT 1`,
              [tenantId, conv.awb]
            );
            if (existingOptOut.rows[0]) {
              optOutOperationId = existingOptOut.rows[0].id;
            } else {
              const authId = `auth:optout:${inboxEventId}`;
              const opId = `op:optout:${inboxEventId}`;
              const obId = `ob:optout:${inboxEventId}`;
              const idemKey = `optout:${tenantId}:${conv.awb}`;
              await client.query(
                `INSERT INTO action_authorizations (
                   id, tenant_id, conversation_id, ndr_id, shipment_id, action, status,
                   source_event_id, initiated_by, canonical_schema_version,
                   normalized_payload_hash, conversation_version
                 ) VALUES ($1,$2,$3,$4,$5,'opt_out','consumed',$6,'customer','tms-payload-v1',$7,$8)`,
                [
                  authId,
                  tenantId,
                  conversationId,
                  conv.ndr_id,
                  conv.awb,
                  inboxEventId,
                  optOutEmptyPayloadHash,
                  finalConv.version,
                ]
              );
              const insOp = await client.query<{ id: string }>(
                `INSERT INTO operations (
                   id, tenant_id, conversation_id, shipment_id, action, authorization_id,
                   idempotency_key, request_payload_encrypted, request_payload_hash, status
                 ) VALUES ($1,$2,$3,$4,'opt_out',$5,$6,$7,$8,'pending')
                 ON CONFLICT (tenant_id, shipment_id) WHERE action = 'opt_out' AND status IN ('pending','in_flight','verifying','blocked','unknown','succeeded','skipped') DO NOTHING
                 RETURNING id`,
                [
                  opId,
                  tenantId,
                  conversationId,
                  conv.awb,
                  authId,
                  idemKey,
                  optOutEmptyPayloadEncrypted,
                  optOutEmptyPayloadHash,
                ]
              );
              if (!insOp.rows[0]) {
                const winner = await client.query<{ id: string }>(
                  `SELECT id FROM operations
                   WHERE tenant_id = $1 AND shipment_id = $2 AND action = 'opt_out'
                   LIMIT 1`,
                  [tenantId, conv.awb]
                );
                optOutOperationId = winner.rows[0]?.id ?? null;
              } else {
                await client.query(
                  `INSERT INTO outbox_events (
                     id, tenant_id, conversation_id, kind, operation_id, message_id,
                     provider_idempotent, status, max_attempts, next_run_at
                   ) VALUES ($1,$2,$3,'tms_operation',$4,NULL,TRUE,'pending',5,clock_timestamp())`,
                  [obId, tenantId, conversationId, opId]
                );
                if (timelineEventId) {
                  await client.query(
                    `INSERT INTO timeline_events (id, tenant_id, conversation_id, awb, event_type, payload)
                     VALUES ($1,$2,$3,$4,'ACTION_PENDING',$5::jsonb)`,
                    [
                      timelineEventId,
                      tenantId,
                      conversationId,
                      conv.awb,
                      JSON.stringify({ action: "opt_out", operation_id: opId, idempotency_key: idemKey }),
                    ]
                  );
                }
                optOutOperationId = opId;
              }
            }
          }
        }

        return {
          outcome: "ingested" as const,
          inboxEvent: mapInboxEvent(ibRes.rows[0]),
          message: mapMessage(msgRes.rows[0]),
          conversation: mapConversation(finalConv),
          cancelledReminderIds,
          cancelledOutboundMessageIds,
          suppressedInFlightMessageIds,
          invalidatedConfirmations,
          invalidatedRefusalEvidence,
          optOutOperationId,
        };
      },

      // ---------------------------------------------------------------------
      // Stage 4B-C1: Refusal evidence, serviceability, authorizations,
      // operations CRUD, and outbox_events enqueue/claim/complete
      // ---------------------------------------------------------------------
      recordRefusalEvidence: async (rec) => {
        const srcRes = await client.query<{
          id: string;
          conversation_id: string | null;
          event_type: string;
          canonical_event_id: string;
          event_payload_encrypted: string;
        }>(
          `SELECT id, conversation_id, event_type, canonical_event_id, event_payload_encrypted FROM inbox_events
           WHERE tenant_id = $1 AND id = $2`,
          [rec.tenant_id, rec.source_inbox_event_id]
        );
        const src = srcRes.rows[0];
        if (
          !src ||
          src.conversation_id !== rec.conversation_id ||
          src.event_type !== "customer_message"
        ) {
          throw new PersistenceInvariantError(
            "Refusal evidence source_inbox_event_id must be a customer_message in the same tenant and conversation"
          );
        }
        if (!this.decryptPayload) {
          throw new PersistenceInvariantError(
            "decryptPayload boundary is not configured; cannot verify refusal evidence"
          );
        }
        let decryptedPayload: string;
        try {
          decryptedPayload = this.decryptPayload({
            tenantId: rec.tenant_id,
            table: "inbox_events",
            column: "event_payload_encrypted",
            recordId: src.id,
            ciphertext: src.event_payload_encrypted,
          });
        } catch {
          throw new PersistenceInvariantError(
            "Failed to decrypt source inbox event payload for refusal evidence validation"
          );
        }
        // Unwrap the persisted inbound event JSON envelope strictly (fail closed on malformed JSON
        // or missing/non-string `plaintext`).
        let parsedEnvelope: unknown;
        try {
          parsedEnvelope = JSON.parse(decryptedPayload);
        } catch {
          throw new PersistenceInvariantError(
            "Decrypted source inbox event payload is not valid JSON"
          );
        }
        if (
          !parsedEnvelope ||
          typeof parsedEnvelope !== "object" ||
          Array.isArray(parsedEnvelope) ||
          typeof (parsedEnvelope as { plaintext?: unknown }).plaintext !== "string"
        ) {
          throw new PersistenceInvariantError(
            "Decrypted source inbox event payload must be a JSON object with a string plaintext field"
          );
        }
        const envObj = parsedEnvelope as {
          canonicalEventId?: unknown;
          plaintext: string;
        };
        if (envObj.canonicalEventId !== src.canonical_event_id) {
          throw new PersistenceInvariantError(
            "Decrypted source inbox event envelope canonicalEventId does not match persisted event"
          );
        }
        const actualMessageText = envObj.plaintext;
        const evaluation = evaluateExplicitRefusal(actualMessageText);
        if (!evaluation.explicitRefusal) {
          throw new PersistenceInvariantError(
            "Inbound customer message did not pass deterministic explicit refusal validation"
          );
        }
        try {
          const res = await client.query<Record<string, unknown>>(
            `INSERT INTO refusal_evidence (
               id, tenant_id, conversation_id, confirmation_generation,
               source_inbox_event_id, validation_rule_id, explicit_refusal, status
             ) VALUES ($1,$2,$3,$4,$5,$6,TRUE,'valid')
             RETURNING *`,
            [
              rec.id,
              rec.tenant_id,
              rec.conversation_id,
              rec.confirmation_generation,
              rec.source_inbox_event_id,
              evaluation.ruleId,
            ]
          );
          const row = res.rows[0];
          return {
            id: String(row.id),
            tenant_id: String(row.tenant_id),
            conversation_id: String(row.conversation_id),
            confirmation_generation: Number(row.confirmation_generation),
            source_inbox_event_id: String(row.source_inbox_event_id),
            validation_rule_id: String(row.validation_rule_id ?? evaluation.ruleId),
            explicit_refusal: Boolean(row.explicit_refusal),
            status: row.status as "valid" | "invalidated",
            created_at: toIso((row.created_at ?? new Date()) as string | Date),
          };
        } catch (err) {
          if (getPgErrorCode(err) === "23505") {
            throw new PersistenceInvariantError(
              "Valid refusal evidence already exists for this confirmation generation"
            );
          }
          throw err;
        }
      },

      getValidRefusalEvidence: async (tenantId, conversationId, confirmationGeneration) => {
        const res = await client.query<Record<string, unknown>>(
          `SELECT * FROM refusal_evidence
           WHERE tenant_id = $1 AND conversation_id = $2
             AND confirmation_generation = $3 AND status = 'valid'
           LIMIT 1`,
          [tenantId, conversationId, confirmationGeneration]
        );
        const row = res.rows[0];
        if (!row) return null;
        return {
          id: String(row.id),
          tenant_id: String(row.tenant_id),
          conversation_id: String(row.conversation_id),
          confirmation_generation: Number(row.confirmation_generation),
          source_inbox_event_id: String(row.source_inbox_event_id),
          validation_rule_id: String(row.validation_rule_id ?? "explicit_refusal_v1"),
          explicit_refusal: Boolean(row.explicit_refusal ?? true),
          status: row.status as "valid" | "invalidated",
          created_at: toIso((row.created_at ?? new Date()) as string | Date),
        };
      },

      invalidateRefusalEvidence: async (tenantId, conversationId) => {
        const res = await client.query(
          `UPDATE refusal_evidence
           SET status = 'invalidated'
           WHERE tenant_id = $1 AND conversation_id = $2 AND status = 'valid'`,
          [tenantId, conversationId]
        );
        return res.rowCount ?? 0;
      },

      createServiceabilityCheck: async (rec) => {
        const res = await client.query<Record<string, unknown>>(
          `INSERT INTO serviceability_checks (
             id, tenant_id, conversation_id, shipment_id, pincode, serviceable,
             checked_at, expires_at, source_version
           ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
           RETURNING *`,
          [
            rec.id,
            rec.tenant_id,
            rec.conversation_id,
            rec.shipment_id,
            rec.pincode,
            rec.serviceable,
            rec.checked_at,
            rec.expires_at,
            rec.source_version,
          ]
        );
        const row = res.rows[0];
        return {
          id: String(row.id),
          tenant_id: String(row.tenant_id),
          conversation_id: String(row.conversation_id),
          shipment_id: String(row.shipment_id),
          pincode: String(row.pincode),
          serviceable: Boolean(row.serviceable),
          checked_at: toIso(row.checked_at as string | Date),
          expires_at: toIso(row.expires_at as string | Date),
          source_version: String(row.source_version),
        };
      },

      getBrandConfigLocked: async (tenantId, brandId) => {
        const { PostgresBrandConfigStore } = await import("./brand-config");
        const helper = new PostgresBrandConfigStore(this.pool);
        return helper.getBrandConfigLocked(client, tenantId, brandId);
      },

      getServiceabilityCheck: async (tenantId, checkId) => {
        const res = await client.query<Record<string, unknown>>(
          `SELECT * FROM serviceability_checks WHERE tenant_id = $1 AND id = $2`,
          [tenantId, checkId]
        );
        const row = res.rows[0];
        if (!row) return null;
        return {
          id: String(row.id),
          tenant_id: String(row.tenant_id),
          conversation_id: String(row.conversation_id),
          shipment_id: String(row.shipment_id),
          pincode: String(row.pincode),
          serviceable: Boolean(row.serviceable),
          checked_at: toIso(row.checked_at as string | Date),
          expires_at: toIso(row.expires_at as string | Date),
          source_version: String(row.source_version),
        };
      },

      createAuthorizationSnapshot: async (rec) => {
        const res = await client.query<Record<string, unknown>>(
          `INSERT INTO action_authorizations (
             id, tenant_id, conversation_id, ndr_id, shipment_id, action, status,
             confirmation_id, confirmation_generation, refusal_evidence_id,
             serviceability_check_id, source_event_id, initiated_by,
             canonical_schema_version, normalized_payload_hash,
             conversation_version, expires_at
           ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)
           RETURNING *`,
          [
            rec.id,
            rec.tenant_id,
            rec.conversation_id,
            rec.ndr_id,
            rec.shipment_id,
            rec.action,
            rec.status,
            rec.confirmation_id ?? null,
            rec.confirmation_generation ?? null,
            rec.refusal_evidence_id ?? null,
            rec.serviceability_check_id ?? null,
            rec.source_event_id,
            rec.initiated_by,
            rec.canonical_schema_version,
            rec.normalized_payload_hash,
            rec.conversation_version,
            rec.expires_at ?? null,
          ]
        );
        const row = res.rows[0];
        return {
          ...rec,
          id: String(row.id),
          confirmation_id: row.confirmation_id === null ? null : String(row.confirmation_id),
          confirmation_generation:
            row.confirmation_generation === null
              ? null
              : Number(row.confirmation_generation),
          refusal_evidence_id:
            row.refusal_evidence_id === null
              ? null
              : String(row.refusal_evidence_id),
          serviceability_check_id:
            row.serviceability_check_id === null
              ? null
              : String(row.serviceability_check_id),
          created_at: toIso(row.created_at as string | Date),
        };
      },

      getAuthorizationSnapshot: async (tenantId, authorizationId) => {
        const res = await client.query<Record<string, unknown>>(
          `SELECT * FROM action_authorizations WHERE tenant_id = $1 AND id = $2`,
          [tenantId, authorizationId]
        );
        const row = res.rows[0];
        if (!row) return null;
        return {
          ...row,
          created_at: toIso(row.created_at as string | Date),
          expires_at: toIsoOrNull(row.expires_at as string | Date | null),
        } as unknown as Awaited<ReturnType<StoreTx["getAuthorizationSnapshot"]>>;
      },

      createOperation: async (op) => {
        // Rev 4 lock slot 2: conversation
        const convRes = await client.query<{ id: string }>(
          `SELECT id FROM conversations WHERE tenant_id = $1 AND id = $2 FOR UPDATE`,
          [op.tenant_id, op.conversation_id]
        );
        if (!convRes.rows[0]) {
          throw new PersistenceInvariantError("Conversation not found for tenant");
        }
        // Serialize shipment-level opt_out uniqueness and idempotency_key contention
        // strictly between slot 2 (conversation) and slot 3 (operation).
        if (op.action === "opt_out") {
          await client.query(
            `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
            [`opt_out:${op.tenant_id}:${op.shipment_id}`]
          );
        }
        await client.query(
          `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
          [`op_idem:${op.tenant_id}:${op.idempotency_key}`]
        );
        // Rev 4 lock slot 3: pre-lock existing operations for conversation
        await client.query(
          `SELECT id FROM operations
           WHERE tenant_id = $1 AND conversation_id = $2
           ORDER BY id
           FOR UPDATE`,
          [op.tenant_id, op.conversation_id]
        );
        try {
          const res = await client.query<Record<string, unknown>>(
            `INSERT INTO operations (
               id, tenant_id, conversation_id, shipment_id, action, authorization_id,
               idempotency_key, canonical_schema_version, normalized_payload_hash,
               request_payload_encrypted, request_payload_hash, status, disposition,
               suppressed_by_withdrawal, verification_status, tms_verified, attempts,
               last_error_code, next_action_at
             ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19)
             RETURNING *`,
            [
              op.id,
              op.tenant_id,
              op.conversation_id,
              op.shipment_id,
              op.action,
              op.authorization_id ?? null,
              op.idempotency_key,
              op.canonical_schema_version ?? null,
              op.normalized_payload_hash ?? null,
              op.request_payload_encrypted,
              op.request_payload_hash ?? null,
              op.status,
              op.disposition ?? "none",
              op.suppressed_by_withdrawal ?? false,
              op.verification_status ?? "unverified",
              op.tms_verified ?? false,
              op.attempts ?? 0,
              op.last_error_code ?? null,
              op.next_action_at ?? null,
            ]
          );
          return mapOperationRecord(res.rows[0]) as Awaited<ReturnType<StoreTx["createOperation"]>>;
        } catch (err) {
          if (getPgErrorCode(err) === "23505") {
            throw new PersistenceInvariantError("Duplicate operation identity or idempotency key");
          }
          throw err;
        }
      },

      getOperation: async (tenantId, operationId) => {
        const res = await client.query<Record<string, unknown>>(
          `SELECT * FROM operations WHERE tenant_id = $1 AND id = $2`,
          [tenantId, operationId]
        );
        const row = res.rows[0];
        if (!row) return null;
        return mapOperationRecord(row) as Awaited<ReturnType<StoreTx["getOperation"]>>;
      },

      listOperationsForConversation: async (tenantId, conversationId) => {
        const res = await client.query<Record<string, unknown>>(
          `SELECT * FROM operations
           WHERE tenant_id = $1 AND conversation_id = $2
           ORDER BY created_at ASC, id ASC`,
          [tenantId, conversationId]
        );
        return res.rows.map((row) => mapOperationRecord(row)) as unknown as Awaited<ReturnType<StoreTx["listOperationsForConversation"]>>;
      },

      updateOperationStatus: async ({
        tenantId,
        operationId,
        status,
        tmsVerified,
        errorCode,
        disposition,
        nextActionAt,
      }) => {
        if (status === "succeeded" && !tmsVerified) throw new PersistenceInvariantError("succeeded requires tms_verified=true");
        if (status !== "succeeded" && tmsVerified) throw new PersistenceInvariantError(`${status} cannot have tms_verified=true`);
        const currentRes = await client.query<{ status: OperationStatus }>(`SELECT status FROM operations WHERE tenant_id = $1 AND id = $2 FOR UPDATE`, [tenantId, operationId]);
        const currentStatus = currentRes.rows[0]?.status;
        if (!currentStatus) throw new PersistenceInvariantError("Operation not found for tenant");
        const allowedTransitions: Record<OperationStatus, Set<OperationStatus>> = {
          pending: new Set(["in_flight", "skipped", "cancelled", "failed"]),
          in_flight: new Set(["pending", "verifying", "blocked", "succeeded", "failed", "cancelled", "unknown"]),
          verifying: new Set(["succeeded", "unknown"]),
          blocked: new Set(["pending", "cancelled", "unknown"]),
          unknown: new Set(["succeeded", "pending", "unknown"]),
          succeeded: new Set(), failed: new Set(), skipped: new Set(), cancelled: new Set(),
        };
        if (!allowedTransitions[currentStatus as OperationStatus].has(status)) throw new PersistenceInvariantError(`Invalid operation transition: ${currentStatus} -> ${status}`);
        const res = await client.query<Record<string, unknown>>(
          `UPDATE operations
           SET status = $3,
               tms_verified = $4,
               verification_status = CASE WHEN $3 = 'succeeded' THEN 'verified' ELSE verification_status END,
               last_error_code = $5,
               disposition = COALESCE($6, disposition),
               next_action_at = CASE WHEN $7 THEN $8::timestamptz ELSE next_action_at END,
               verified_at = CASE WHEN $3 = 'succeeded' THEN clock_timestamp() ELSE verified_at END,
               updated_at = clock_timestamp()
           WHERE tenant_id = $1 AND id = $2
           RETURNING *`,
          [
            tenantId,
            operationId,
            status,
            tmsVerified,
            errorCode ?? null,
            disposition ?? null,
            nextActionAt !== undefined,
            nextActionAt ?? null,
          ]
        );
        const row = res.rows[0];
        if (!row) {
          throw new PersistenceInvariantError("Operation not found for tenant");
        }
        return mapOperationRecord(row) as Awaited<ReturnType<StoreTx["updateOperationStatus"]>>;
      },

      createConfirmedOperationAtomic: async ({
        tenantId,
        conversationId,
        authorizationId,
        expectedConversationVersion,
        operationId,
        outboxId,
        timelineEventId,
        idempotencyKey,
        requestPayloadEncrypted,
        requestPayloadHash,
      }) => {
        // Rev 4 lock slot 2: conversation
        const convRes = await client.query<ConversationRow>(
          `SELECT * FROM conversations WHERE tenant_id = $1 AND id = $2 FOR UPDATE`,
          [tenantId, conversationId]
        );
        const conv = convRes.rows[0];
        if (!conv) {
          throw new PersistenceInvariantError("Conversation not found for tenant");
        }
        if (conv.version !== expectedConversationVersion) {
          throw new PersistenceInvariantError(
            `Conversation version mismatch: expected ${expectedConversationVersion}, got ${conv.version}`
          );
        }

        // Serialize cross-conversation idempotency_key contention and pre-lock
        // slot-3 operations strictly BEFORE acquiring slot-4 authorization lock.
        await client.query(
          `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
          [`op_idem:${tenantId}:${idempotencyKey}`]
        );
        await client.query(
          `SELECT id FROM operations
           WHERE tenant_id = $1 AND conversation_id = $2
           ORDER BY id
           FOR UPDATE`,
          [tenantId, conversationId]
        );

        // Rev 4 lock slot 4: authorization
        const authRes = await client.query<Record<string, unknown>>(
          `SELECT * FROM action_authorizations
           WHERE tenant_id = $1 AND id = $2 AND conversation_id = $3
           FOR UPDATE`,
          [tenantId, authorizationId, conversationId]
        );
        const auth = authRes.rows[0];
        if (!auth) {
          throw new PersistenceInvariantError("Authorization snapshot not found for conversation");
        }
        if (auth.status !== "active") {
          throw new PersistenceInvariantError(
            `Authorization snapshot is not active (status=${String(auth.status)})`
          );
        }
        // Lock confirmation (slot 8) and evidence records (FOR UPDATE) strictly
        // AFTER slot 2 (conversation), slot 3 (operations), and slot 4 (authorization).
        // Evaluate the trusted PostgreSQL clock AFTER acquiring these locks so any
        // concurrent invalidation or expiry cannot race past the check.
        if (!auth.confirmation_id || auth.confirmation_generation === null) {
          throw new PersistenceInvariantError(
            "Confirmed action requires confirmation_id and confirmation_generation"
          );
        }
        const confRes = await client.query<Record<string, unknown>>(
          `SELECT * FROM pending_confirmations
           WHERE tenant_id = $1 AND id = $2 AND conversation_id = $3 AND generation = $4
           FOR UPDATE`,
          [tenantId, String(auth.confirmation_id), conversationId, Number(auth.confirmation_generation)]
        );
        const conf = confRes.rows[0];
        if (!conf || String(conf.action) !== String(auth.action) || String(conf.status) !== "confirmed") {
          throw new PersistenceInvariantError("Persisted confirmation does not match authorization");
        }

        let svc: Record<string, unknown> | undefined;
        if (String(auth.action) === "address_update") {
          if (!auth.serviceability_check_id) {
            throw new PersistenceInvariantError("address_update requires serviceability_check_id");
          }
          const svcRes = await client.query<Record<string, unknown>>(
            `SELECT * FROM serviceability_checks WHERE tenant_id = $1 AND id = $2 FOR UPDATE`,
            [tenantId, String(auth.serviceability_check_id)]
          );
          svc = svcRes.rows[0];
        }

        let ev: Record<string, unknown> | undefined;
        if (String(auth.action) === "rto") {
          if (!auth.refusal_evidence_id) {
            throw new PersistenceInvariantError("RTO requires refusal_evidence_id");
          }
          const evRes = await client.query<Record<string, unknown>>(
            `SELECT * FROM refusal_evidence
             WHERE tenant_id = $1 AND id = $2 AND conversation_id = $3 AND confirmation_generation = $4
             FOR UPDATE`,
            [tenantId, String(auth.refusal_evidence_id), conversationId, Number(auth.confirmation_generation)]
          );
          ev = evRes.rows[0];
        }

        // Read DB clock strictly after all row locks are acquired.
        const clockRes = await client.query<{ now: Date }>(`SELECT clock_timestamp() AS now`);
        const nowMs = new Date(clockRes.rows[0].now).getTime();
        if (auth.expires_at && new Date(auth.expires_at as string | Date).getTime() <= nowMs) {
          throw new PersistenceInvariantError("Authorization snapshot has expired");
        }
        if (conf.expires_at && new Date(conf.expires_at as string | Date).getTime() <= nowMs) {
          throw new PersistenceInvariantError("Confirmed action confirmation has expired");
        }

        if (String(auth.action) === "address_update") {
          const confEntities = (conf.entities && typeof conf.entities === "object" && !Array.isArray(conf.entities)
            ? conf.entities
            : {}) as Record<string, unknown>;
          if (
            !svc ||
            String(svc.tenant_id) !== tenantId ||
            String(svc.conversation_id) !== conversationId ||
            String(svc.shipment_id) !== String(auth.shipment_id) ||
            svc.serviceable !== true ||
            new Date(svc.expires_at as string | Date).getTime() <= nowMs ||
            String(svc.pincode) !== String(confEntities.pincode ?? "")
          ) {
            throw new PersistenceInvariantError(
              "Address serviceability check is missing, expired, unserviceable, or mismatched"
            );
          }
        } else if (String(auth.action) === "rto") {
          if (!ev || String(ev.status) !== "valid" || ev.explicit_refusal !== true) {
            throw new PersistenceInvariantError("RTO refusal evidence is missing or invalid");
          }
        }

        const updAuth = await client.query<Record<string, unknown>>(
          `UPDATE action_authorizations
           SET status = 'consumed'
           WHERE tenant_id = $1 AND id = $2 AND status = 'active'
           RETURNING *`,
          [tenantId, authorizationId]
        );
        const opRes = await client.query<Record<string, unknown>>(
          `INSERT INTO operations (
             id, tenant_id, conversation_id, shipment_id, action, authorization_id,
             idempotency_key, canonical_schema_version, normalized_payload_hash,
             request_payload_encrypted, request_payload_hash, status
           ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'pending')
           RETURNING *`,
          [
            operationId,
            tenantId,
            conversationId,
            String(auth.shipment_id),
            String(auth.action),
            authorizationId,
            idempotencyKey,
            auth.canonical_schema_version ?? null,
            auth.normalized_payload_hash ?? null,
            requestPayloadEncrypted,
            requestPayloadHash,
          ]
        );
        const obRes = await client.query<Record<string, unknown>>(
          `INSERT INTO outbox_events (
             id, tenant_id, conversation_id, kind, operation_id, message_id,
             provider_idempotent, status, max_attempts, next_run_at
           ) VALUES ($1,$2,$3,'tms_operation',$4,NULL,TRUE,'pending',5,clock_timestamp())
           RETURNING *`,
          [outboxId, tenantId, conversationId, operationId]
        );
        const updConv = await client.query<ConversationRow>(
          `UPDATE conversations
           SET version = version + 1, updated_at = clock_timestamp()
           WHERE tenant_id = $1 AND id = $2
           RETURNING *`,
          [tenantId, conversationId]
        );
        await client.query(
          `INSERT INTO timeline_events (id, tenant_id, conversation_id, awb, event_type, payload)
           VALUES ($1,$2,$3,$4,'ACTION_PENDING',$5::jsonb)`,
          [
            timelineEventId,
            tenantId,
            conversationId,
            String(auth.shipment_id),
            JSON.stringify({
              action: String(auth.action),
              operation_id: operationId,
              idempotency_key: idempotencyKey,
            }),
          ]
        );

        const opRow = opRes.rows[0];
        const obRow = obRes.rows[0];
        const authRow = updAuth.rows[0];
        return {
          authorization: {
            ...authRow,
            created_at: toIso(authRow.created_at as string | Date),
            expires_at: toIsoOrNull(authRow.expires_at as string | Date | null),
          },
          operation: mapOperationRecord(opRow),
          outbox: {
            ...obRow,
            lease_expires_at: toIsoOrNull(obRow.lease_expires_at as string | Date | null),
            next_run_at: toIso(obRow.next_run_at as string | Date),
            created_at: toIso(obRow.created_at as string | Date),
            updated_at: toIso(obRow.updated_at as string | Date),
          },
          conversation: mapConversation(updConv.rows[0]),
        } as unknown as Awaited<ReturnType<StoreTx["createConfirmedOperationAtomic"]>>;
      },

      enqueueOutboxEvent: async (evt) => {
        const res = await client.query<Record<string, unknown>>(
          `INSERT INTO outbox_events (
             id, tenant_id, conversation_id, kind, operation_id, message_id,
             provider_idempotent, status, max_attempts, next_run_at
           ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
           RETURNING *`,
          [
            evt.id,
            evt.tenant_id,
            evt.conversation_id,
            evt.kind,
            evt.operation_id ?? null,
            evt.message_id ?? null,
            evt.provider_idempotent ?? false,
            evt.status ?? "pending",
            evt.max_attempts ?? 5,
            evt.next_run_at,
          ]
        );
        const row = res.rows[0];
        return {
          ...row,
          lease_expires_at: toIsoOrNull(row.lease_expires_at as string | Date | null),
          next_run_at: toIso(row.next_run_at as string | Date),
          created_at: toIso(row.created_at as string | Date),
          updated_at: toIso(row.updated_at as string | Date),
        } as unknown as Awaited<ReturnType<StoreTx["enqueueOutboxEvent"]>>;
      },

      getOutboxById: async (tenantId, outboxId) => {
        const res = await client.query<Record<string, unknown>>(
          `SELECT * FROM outbox_events WHERE tenant_id = $1 AND id = $2`,
          [tenantId, outboxId]
        );
        const row = res.rows[0];
        if (!row) return null;
        return {
          ...row,
          lease_expires_at: toIsoOrNull(row.lease_expires_at as string | Date | null),
          next_run_at: toIso(row.next_run_at as string | Date),
          created_at: toIso(row.created_at as string | Date),
          updated_at: toIso(row.updated_at as string | Date),
        } as unknown as Awaited<ReturnType<StoreTx["getOutboxById"]>>;
      },

      getOutboxForOperation: async (tenantId, operationId) => {
        const res = await client.query<Record<string, unknown>>(
          `SELECT * FROM outbox_events
           WHERE tenant_id = $1 AND operation_id = $2
           LIMIT 1`,
          [tenantId, operationId]
        );
        const row = res.rows[0];
        if (!row) return null;
        return {
          ...row,
          lease_expires_at: toIsoOrNull(row.lease_expires_at as string | Date | null),
          next_run_at: toIso(row.next_run_at as string | Date),
          created_at: toIso(row.created_at as string | Date),
          updated_at: toIso(row.updated_at as string | Date),
        } as unknown as Awaited<ReturnType<StoreTx["getOutboxForOperation"]>>;
      },

      claimOutboxLeaseOnly: async ({ tenantId, workerId, leaseDurationMs, targetOperationId }) => {
        const candRes = await client.query<Record<string, unknown>>(
          `SELECT * FROM outbox_events
           WHERE tenant_id = $1
             AND kind = 'tms_operation'
             AND ($2::text IS NULL OR operation_id = $2)
             AND (
               (status = 'pending' AND next_run_at <= clock_timestamp())
               OR (status = 'in_flight' AND lease_expires_at IS NOT NULL AND lease_expires_at <= clock_timestamp())
             )
           ORDER BY next_run_at ASC, id ASC
           LIMIT 1
           FOR UPDATE SKIP LOCKED`,
          [tenantId, targetOperationId ?? null]
        );
        const cand = candRes.rows[0];
        if (!cand) {
          return { status: "idle" as const };
        }
        const attempts = Number(cand.attempts ?? 0);
        const maxAttempts = Number(cand.max_attempts ?? 5);
        if (attempts >= maxAttempts) {
          await client.query(
            `UPDATE outbox_events
             SET status = 'dead_letter', lease_owner = NULL, lease_expires_at = NULL,
                 updated_at = clock_timestamp()
             WHERE id = $1`,
            [String(cand.id)]
          );
          return {
            status: "max_attempts_exhausted" as const,
            outboxId: String(cand.id),
            operationId: String(cand.operation_id ?? ""),
            conversationId: String(cand.conversation_id),
          };
        }
        const updRes = await client.query<Record<string, unknown>>(
          `UPDATE outbox_events
           SET status = 'in_flight',
               lease_owner = $2,
               lease_token = lease_token + 1,
               lease_expires_at = clock_timestamp() + ($3 * INTERVAL '1 millisecond'),
               attempts = attempts + 1,
               updated_at = clock_timestamp()
           WHERE id = $1
           RETURNING *`,
          [String(cand.id), workerId, leaseDurationMs]
        );
        const row = updRes.rows[0];
        return {
          status: "claimed" as const,
          outbox: {
            ...row,
            lease_expires_at: toIsoOrNull(row.lease_expires_at as string | Date | null),
            next_run_at: toIso(row.next_run_at as string | Date),
            created_at: toIso(row.created_at as string | Date),
            updated_at: toIso(row.updated_at as string | Date),
          },
        } as unknown as Awaited<ReturnType<StoreTx["claimOutboxLeaseOnly"]>>;
      },

      claimNextOutboxEvent: async ({ tenantId, workerId, leaseDurationMs }) => {
        const candRes = await client.query<Record<string, unknown>>(
          `SELECT * FROM outbox_events
           WHERE tenant_id = $1
             AND (
               (status = 'pending' AND next_run_at <= clock_timestamp())
               OR (status = 'in_flight' AND lease_expires_at IS NOT NULL AND lease_expires_at <= clock_timestamp())
             )
           ORDER BY next_run_at ASC, id ASC
           LIMIT 1
           FOR UPDATE SKIP LOCKED`,
          [tenantId]
        );
        const cand = candRes.rows[0];
        if (!cand) return null;
        const updRes = await client.query<Record<string, unknown>>(
          `UPDATE outbox_events
           SET status = 'in_flight',
               lease_owner = $2,
               lease_token = lease_token + 1,
               lease_expires_at = clock_timestamp() + ($3 * INTERVAL '1 millisecond'),
               attempts = attempts + 1,
               updated_at = clock_timestamp()
           WHERE id = $1
           RETURNING *`,
          [String(cand.id), workerId, leaseDurationMs]
        );
        const row = updRes.rows[0];
        return {
          ...row,
          lease_expires_at: toIsoOrNull(row.lease_expires_at as string | Date | null),
          next_run_at: toIso(row.next_run_at as string | Date),
          created_at: toIso(row.created_at as string | Date),
          updated_at: toIso(row.updated_at as string | Date),
        } as unknown as Awaited<ReturnType<StoreTx["claimNextOutboxEvent"]>>;
      },

      completeOutboxEvent: async ({ tenantId, outboxId, claim, newStatus, errorCode }) => {
        const res = await client.query(
          `UPDATE outbox_events
           SET status = $5,
               lease_owner = NULL,
               lease_expires_at = NULL,
               last_error_code = COALESCE($6, last_error_code),
               updated_at = clock_timestamp()
           WHERE tenant_id = $1
             AND id = $2
             AND status = 'in_flight'
             AND lease_owner = $3
             AND lease_token = $4`,
          [tenantId, outboxId, claim.workerId, claim.leaseToken, newStatus, errorCode ?? null]
        );
        return (res.rowCount ?? 0) === 1;
      },

      // ---------------------------------------------------------------------
      // Remaining StoreTx methods — implemented in Stage 4B-C2 / 4B-C3
      // ---------------------------------------------------------------------
      recordOperationAttempt: async ({ tenantId, operationId, errorCode }) => {
        const res = await client.query<Record<string, unknown>>(
          `UPDATE operations
           SET attempts = attempts + 1,
               last_error_code = CASE WHEN $3::boolean THEN $4 ELSE last_error_code END,
               updated_at = clock_timestamp()
           WHERE tenant_id = $1 AND id = $2
             AND status NOT IN ('succeeded', 'failed', 'skipped')
           RETURNING *`,
          [tenantId, operationId, errorCode !== undefined, errorCode ?? null]
        );
        if (!res.rows[0]) {
          const exists = await client.query(
            `SELECT status FROM operations WHERE tenant_id = $1 AND id = $2`,
            [tenantId, operationId]
          );
          if (!exists.rows[0]) throw new PersistenceInvariantError("Operation not found for tenant");
          throw new PersistenceInvariantError(`Cannot record attempt on terminal operation status: ${String(exists.rows[0].status)}`);
        }
        return mapOperationRecord(res.rows[0]) as Awaited<ReturnType<StoreTx["recordOperationAttempt"]>>;
      },

      getOperationAttempt: async (tenantId, attemptId) => {
        const res = await client.query<Record<string, unknown>>(
          `SELECT * FROM operation_attempts WHERE tenant_id = $1 AND attempt_id = $2`,
          [tenantId, attemptId]
        );
        const row = res.rows[0];
        if (!row) return null;
        return {
          ...row,
          started_at: toIso(row.started_at as Date | string),
          dispatch_intent_at: toIsoOrNull(row.dispatch_intent_at as Date | string | null),
          completed_at: toIsoOrNull(row.completed_at as Date | string | null),
          attempt_number: Number(row.attempt_number),
          lease_token: Number(row.lease_token),
        } as unknown as Awaited<ReturnType<StoreTx["getOperationAttempt"]>>;
      },

      handleStopForOperations: async ({ tenantId, conversationId, stopSourceEventId, newAuthorizationId, newOperationId, newOutboxId, newIdempotencyKey, emptyPayloadEncrypted, emptyPayloadHash, timelineEventId }) => {
        const convPeek = await client.query<{ awb: string }>(`SELECT awb FROM conversations WHERE tenant_id = $1 AND id = $2 FOR UPDATE`, [tenantId, conversationId]);
        if (!convPeek.rows[0]) throw new PersistenceInvariantError("Referenced conversation does not exist for tenant");
        await client.query(`SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, [`opt_out:${tenantId}:${convPeek.rows[0].awb}`]);
        await client.query(`SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, [`op_idem:${tenantId}:${newIdempotencyKey}`]);
        const withdrawn = await withdrawExistingOperations(tenantId, conversationId, true);
        const existing = withdrawn.operations.find((op) => op.action === "opt_out" && ["pending", "in_flight", "verifying", "blocked", "unknown", "succeeded", "skipped"].includes(String(op.status)));
        if (existing) return { cancelledOperationIds: withdrawn.cancelledOperationIds, suppressedOperationIds: withdrawn.suppressedOperationIds, optOutOperation: mapOperationRecord(existing), reusedExistingOptOut: true };
        const conv = withdrawn.conv;
        try {
          await client.query(
            `INSERT INTO action_authorizations (id, tenant_id, conversation_id, ndr_id, shipment_id, action, status, source_event_id, initiated_by, canonical_schema_version, normalized_payload_hash, conversation_version)
             VALUES ($1,$2,$3,$4,$5,'opt_out','consumed',$6,'customer','tms-payload-v1',$7,$8)`,
            [newAuthorizationId, tenantId, conversationId, conv.ndr_id, conv.awb, stopSourceEventId, emptyPayloadHash, conv.version]
          );
          const opRes = await client.query<Record<string, unknown>>(
            `INSERT INTO operations (id, tenant_id, conversation_id, shipment_id, action, authorization_id, idempotency_key, canonical_schema_version, normalized_payload_hash, request_payload_encrypted, request_payload_hash, status, disposition, suppressed_by_withdrawal, verification_status, tms_verified, attempts, last_error_code, next_action_at)
             VALUES ($1,$2,$3,$4,'opt_out',$5,$6,'tms-payload-v1',$7,$8,$7,'pending','none',FALSE,'unverified',FALSE,0,NULL,clock_timestamp()) RETURNING *`,
            [newOperationId, tenantId, conversationId, conv.awb, newAuthorizationId, newIdempotencyKey, emptyPayloadHash, emptyPayloadEncrypted]
          );
          await client.query(
            `INSERT INTO outbox_events (id, tenant_id, conversation_id, kind, operation_id, provider_idempotent, dispatch_metadata, status, max_attempts, next_run_at)
             VALUES ($1,$2,$3,'tms_operation',$4,TRUE,'{}'::jsonb,'pending',3,clock_timestamp())`, [newOutboxId, tenantId, conversationId, newOperationId]
          );
          await client.query(
            `INSERT INTO timeline_events (id, tenant_id, conversation_id, awb, event_type, payload) VALUES ($1,$2,$3,$4,'ACTION_PENDING',$5::jsonb)`,
            [timelineEventId, tenantId, conversationId, conv.awb, JSON.stringify({ action: "opt_out", operation_id: newOperationId, idempotency_key: newIdempotencyKey })]
          );
          return { cancelledOperationIds: withdrawn.cancelledOperationIds, suppressedOperationIds: withdrawn.suppressedOperationIds, optOutOperation: mapOperationRecord(opRes.rows[0]), reusedExistingOptOut: false };
        } catch (err) {
          if (getPgErrorCode(err) === "23505") throw new PersistenceInvariantError("Duplicate opt_out operation or idempotency key");
          throw err;
        }
      },
      handleHumanTakeoverForOperations: async ({ tenantId, conversationId }) => {
        const withdrawn = await withdrawExistingOperations(tenantId, conversationId);
        return { cancelledOperationIds: withdrawn.cancelledOperationIds, suppressedOperationIds: withdrawn.suppressedOperationIds };
      },

      createOperationAttempt: async ({ attemptId, startEventId, tenantId, operationId, outboxId, claim }) => {
        // Rev 4 order: operation (3) before outbox (5); attempt/event rows follow their parents.
        const opRes = await client.query<Record<string, unknown>>(
          `SELECT * FROM operations WHERE tenant_id = $1 AND id = $2 FOR UPDATE`,
          [tenantId, operationId]
        );
        const op = opRes.rows[0];
        if (!op) throw new PersistenceInvariantError("Operation not found for tenant");
        if (op.status !== "in_flight") throw new PersistenceInvariantError(`Operation must be in_flight to start an attempt, got ${String(op.status)}`);
        if (op.suppressed_by_withdrawal === true && op.action !== "opt_out") throw new PersistenceInvariantError("Operation is suppressed by withdrawal");
        const outRes = await client.query<Record<string, unknown>>(
          `SELECT * FROM outbox_events WHERE tenant_id = $1 AND id = $2 AND operation_id = $3 AND lease_expires_at > clock_timestamp() FOR UPDATE`,
          [tenantId, outboxId, operationId]
        );
        const outbox = outRes.rows[0];
        if (!outbox || outbox.status !== "in_flight" || outbox.lease_owner !== claim.workerId || Number(outbox.lease_token) !== claim.leaseToken) {
          throw new PersistenceInvariantError("Outbox claim is not active");
        }
        const duplicate = await client.query(
          `SELECT 1 FROM operation_attempts WHERE tenant_id = $1 AND operation_id = $2 AND lease_token = $3`,
          [tenantId, operationId, claim.leaseToken]
        );
        if (duplicate.rows[0]) throw new PersistenceInvariantError("An operation attempt already exists for this outbox lease");
        const eventDuplicate = await client.query(`SELECT 1 FROM operation_attempt_events WHERE id = $1`, [startEventId]);
        if (eventDuplicate.rows[0]) throw new PersistenceInvariantError(`Duplicate attempt event_id: ${startEventId}`);
        const updated = await client.query<Record<string, unknown>>(
          `UPDATE operations SET attempts = attempts + 1, updated_at = clock_timestamp()
           WHERE tenant_id = $1 AND id = $2 RETURNING attempts`,
          [tenantId, operationId]
        );
        const attemptNumber = Number(updated.rows[0].attempts);
        const ins = await client.query<Record<string, unknown>>(
          `INSERT INTO operation_attempts
             (attempt_id, tenant_id, operation_id, outbox_id, lease_owner, lease_token, attempt_number, outcome)
           VALUES ($1,$2,$3,$4,$5,$6,$7,'started') RETURNING *`,
          [attemptId, tenantId, operationId, outboxId, claim.workerId, claim.leaseToken, attemptNumber]
        );
        await client.query(
          `INSERT INTO operation_attempt_events (id, tenant_id, operation_id, attempt_id, event_type, payload)
           VALUES ($1,$2,$3,$4,'ATTEMPT_STARTED','{}'::jsonb)`,
          [startEventId, tenantId, operationId, attemptId]
        );
        const row = ins.rows[0];
        return { ...row, started_at: toIso(row.started_at as Date | string), dispatch_intent_at: null, completed_at: null, attempt_number: attemptNumber, lease_token: claim.leaseToken } as unknown as Awaited<ReturnType<StoreTx["createOperationAttempt"]>>;
      },

      recordAttemptDispatchIntent: async ({ tenantId, attemptId, outboxId, claim, eventId }) => {
        const lookup = await client.query<Record<string, unknown>>(
          `SELECT operation_id FROM operation_attempts WHERE tenant_id = $1 AND attempt_id = $2`,
          [tenantId, attemptId]
        );
        const operationId = lookup.rows[0]?.operation_id;
        if (!operationId) throw new PersistenceInvariantError("Attempt not found for tenant");
        const opRes = await client.query<Record<string, unknown>>(
          `SELECT * FROM operations WHERE tenant_id = $1 AND id = $2 FOR UPDATE`, [tenantId, operationId]
        );
        const op = opRes.rows[0];
        if (!op) throw new PersistenceInvariantError("Operation not found for tenant");
        const outRes = await client.query<Record<string, unknown>>(
          `SELECT * FROM outbox_events WHERE tenant_id = $1 AND id = $2 AND operation_id = $3 AND lease_expires_at > clock_timestamp() FOR UPDATE`, [tenantId, outboxId, operationId]
        );
        const outbox = outRes.rows[0];
        if (!outbox || outbox.status !== "in_flight" || outbox.lease_owner !== claim.workerId || Number(outbox.lease_token) !== claim.leaseToken) throw new PersistenceInvariantError("Outbox claim is not active");
        if (op.status !== "in_flight") throw new PersistenceInvariantError(`Operation must be in_flight to record dispatch intent, got ${String(op.status)}`);
        if (op.suppressed_by_withdrawal === true && op.action !== "opt_out") throw new PersistenceInvariantError("Operation is suppressed by withdrawal");
        const attRes = await client.query<Record<string, unknown>>(
          `SELECT * FROM operation_attempts WHERE tenant_id = $1 AND attempt_id = $2 FOR UPDATE`, [tenantId, attemptId]
        );
        const att = attRes.rows[0];
        if (!att || Number(att.lease_token) !== claim.leaseToken || att.outbox_id !== outboxId) throw new PersistenceInvariantError("Attempt lease token does not match the active outbox claim");
        if (att.outcome !== "started" || att.completed_at !== null || att.dispatch_intent_at !== null) throw new PersistenceInvariantError("Dispatch intent requires an incomplete started attempt");
        const eventDuplicate = await client.query(`SELECT 1 FROM operation_attempt_events WHERE id = $1`, [eventId]);
        if (eventDuplicate.rows[0]) throw new PersistenceInvariantError(`Duplicate attempt event_id: ${eventId}`);
        const upd = await client.query<Record<string, unknown>>(
          `UPDATE operation_attempts SET dispatch_intent_at = clock_timestamp() WHERE tenant_id = $1 AND attempt_id = $2 RETURNING *`, [tenantId, attemptId]
        );
        const opUpd = await client.query<Record<string, unknown>>(
          `UPDATE operations SET first_dispatch_intent_at = COALESCE(first_dispatch_intent_at, clock_timestamp()), updated_at = clock_timestamp()
           WHERE tenant_id = $1 AND id = $2 RETURNING *`, [tenantId, operationId]
        );
        await client.query(
          `INSERT INTO operation_attempt_events (id, tenant_id, operation_id, attempt_id, event_type, payload)
           VALUES ($1,$2,$3,$4,'ATTEMPT_DISPATCH_INTENT','{}'::jsonb)`, [eventId, tenantId, operationId, attemptId]
        );
        const a = upd.rows[0]; const o = opUpd.rows[0];
        return {
          attempt: { ...a, started_at: toIso(a.started_at as Date | string), dispatch_intent_at: toIso(a.dispatch_intent_at as Date | string), completed_at: toIsoOrNull(a.completed_at as Date | string | null), attempt_number: Number(a.attempt_number), lease_token: Number(a.lease_token) },
          operation: mapOperationRecord(o),
        } as unknown as Awaited<ReturnType<StoreTx["recordAttemptDispatchIntent"]>>;
      },

      completeOperationAttempt: async ({ tenantId, attemptId, eventId, eventType, outcome, httpStatus, errorCode }) => {
        const allowed: Record<string, string[]> = {
          ATTEMPT_STARTED: ["started"],
          ATTEMPT_DISPATCH_INTENT: ["started"],
          ATTEMPT_CANCELLED_BEFORE_DISPATCH: ["cancelled_before_dispatch"],
          ATTEMPT_SUPPRESSED_BEFORE_DISPATCH: ["suppressed_before_dispatch"],
          ATTEMPT_RATE_LIMITED: ["rate_limited"],
          ATTEMPT_BLOCKED: ["blocked"],
          ATTEMPT_UNKNOWN: ["unknown", "timeout", "network_error"],
          ATTEMPT_HTTP_RESULT: ["accepted", "rejected", "rate_limited", "blocked", "unknown"],
          ATTEMPT_COMPLETED: ["accepted", "rejected", "blocked", "rate_limited", "timeout", "network_error", "unknown"],
        };
        if (!allowed[eventType]?.includes(outcome)) throw new PersistenceInvariantError(`Invalid event_type/outcome pair: ${eventType} / ${outcome}`);
        if (outcome === "rate_limited" && (httpStatus !== 429)) throw new PersistenceInvariantError("A rate_limited attempt must record HTTP status 429");
        const attemptLookup = await client.query<{ operation_id: string }>(`SELECT operation_id FROM operation_attempts WHERE tenant_id = $1 AND attempt_id = $2`, [tenantId, attemptId]);
        if (!attemptLookup.rows[0]) throw new PersistenceInvariantError("Attempt not found for tenant");
        await client.query(`SELECT id FROM operations WHERE tenant_id = $1 AND id = $2 FOR KEY SHARE`, [tenantId, attemptLookup.rows[0].operation_id]);
        const attRes = await client.query<Record<string, unknown>>(
          `SELECT * FROM operation_attempts WHERE tenant_id = $1 AND attempt_id = $2 FOR UPDATE`, [tenantId, attemptId]
        );
        const att = attRes.rows[0];
        if (!att) throw new PersistenceInvariantError("Attempt not found for tenant");
        if (att.outcome !== "started" || att.completed_at !== null) throw new PersistenceInvariantError(`Attempt ${attemptId} is already completed (${String(att.outcome)}) and immutable`);
        if (outcome === "rate_limited" && att.dispatch_intent_at === null) throw new PersistenceInvariantError("A rate_limited attempt requires a persisted dispatch intent");
        if (["cancelled_before_dispatch", "suppressed_before_dispatch"].includes(outcome) && att.dispatch_intent_at !== null) throw new PersistenceInvariantError("Cannot mark attempt aborted before dispatch after dispatch_intent_at is set");
        const dup = await client.query(`SELECT 1 FROM operation_attempt_events WHERE id = $1`, [eventId]);
        if (dup.rows[0]) throw new PersistenceInvariantError(`Duplicate attempt event_id: ${eventId}`);
        const upd = await client.query<Record<string, unknown>>(
          `UPDATE operation_attempts SET outcome = $3, http_status = $4, error_code = $5, completed_at = clock_timestamp()
           WHERE tenant_id = $1 AND attempt_id = $2 RETURNING *`, [tenantId, attemptId, outcome, httpStatus ?? null, errorCode ?? null]
        );
        const a = upd.rows[0];
        await client.query(
          `INSERT INTO operation_attempt_events (id, tenant_id, operation_id, attempt_id, event_type, http_status, error_code, payload)
           VALUES ($1,$2,$3,$4,$5,$6,$7,'{}'::jsonb)`,
          [eventId, tenantId, a.operation_id, attemptId, eventType, httpStatus ?? null, errorCode ?? null]
        );
        return { ...a, started_at: toIso(a.started_at as Date | string), dispatch_intent_at: toIsoOrNull(a.dispatch_intent_at as Date | string | null), completed_at: toIso(a.completed_at as Date | string), attempt_number: Number(a.attempt_number), lease_token: Number(a.lease_token) } as unknown as Awaited<ReturnType<StoreTx["completeOperationAttempt"]>>;
      },

      listOperationAttempts: async (tenantId, operationId) => {
        const res = await client.query<Record<string, unknown>>(
          `SELECT * FROM operation_attempts WHERE tenant_id = $1 AND operation_id = $2 ORDER BY attempt_number ASC`, [tenantId, operationId]
        );
        return res.rows.map((row) => ({ ...row, started_at: toIso(row.started_at as Date | string), dispatch_intent_at: toIsoOrNull(row.dispatch_intent_at as Date | string | null), completed_at: toIsoOrNull(row.completed_at as Date | string | null), attempt_number: Number(row.attempt_number), lease_token: Number(row.lease_token) })) as unknown as Awaited<ReturnType<StoreTx["listOperationAttempts"]>>;
      },

      listOperationAttemptEvents: async (tenantId, operationId) => {
        const res = await client.query<Record<string, unknown>>(
          `SELECT id AS event_id, tenant_id, operation_id, attempt_id, event_type, http_status, error_code, created_at AS recorded_at
           FROM operation_attempt_events WHERE tenant_id = $1 AND operation_id = $2 ORDER BY created_at ASC, id ASC`, [tenantId, operationId]
        );
        return res.rows.map((row) => ({ ...row, recorded_at: toIso(row.recorded_at as Date | string) })) as unknown as Awaited<ReturnType<StoreTx["listOperationAttemptEvents"]>>;
      },
      applyRateLimitDeferral: async ({ tenantId, operationId, attemptId, outboxId, claim, retryAfterMs, errorCode }) => {
        if (!Number.isFinite(retryAfterMs) || retryAfterMs < 0) return false;
        const opRes = await client.query<Record<string, unknown>>(
          `SELECT * FROM operations WHERE tenant_id = $1 AND id = $2 FOR UPDATE`, [tenantId, operationId]
        );
        const op = opRes.rows[0];
        if (!op || op.status !== "in_flight" || (op.suppressed_by_withdrawal === true && op.action !== "opt_out")) return false;
        const outRes = await client.query<Record<string, unknown>>(
          `SELECT * FROM outbox_events WHERE tenant_id = $1 AND id = $2 AND operation_id = $3 AND kind = 'tms_operation' AND lease_expires_at > clock_timestamp() FOR UPDATE`, [tenantId, outboxId, operationId]
        );
        const outbox = outRes.rows[0];
        if (!outbox || outbox.status !== "in_flight" || outbox.lease_owner !== claim.workerId || Number(outbox.lease_token) !== claim.leaseToken) return false;
        const attRes = await client.query<Record<string, unknown>>(
          `SELECT * FROM operation_attempts WHERE tenant_id = $1 AND attempt_id = $2 AND operation_id = $3 AND dispatch_intent_at <= completed_at AND completed_at <= clock_timestamp()`, [tenantId, attemptId, operationId]
        );
        const att = attRes.rows[0];
        if (!att || Number(att.lease_token) !== claim.leaseToken || Number(att.attempt_number) !== Number(op.attempts) || att.dispatch_intent_at === null || att.completed_at === null || att.outcome !== "rate_limited" || Number(att.http_status) !== 429 || !op.first_dispatch_intent_at) return false;
        const audit = await client.query(
          `SELECT 1 FROM operation_attempt_events WHERE tenant_id = $1 AND operation_id = $2 AND attempt_id = $3 AND event_type IN ('ATTEMPT_RATE_LIMITED','ATTEMPT_HTTP_RESULT') AND http_status = 429 LIMIT 1`, [tenantId, operationId, attemptId]
        );
        if (!audit.rows[0]) return false;
        const outUpd = await client.query(
          `UPDATE outbox_events SET status = 'pending', next_run_at = clock_timestamp() + ($4 * INTERVAL '1 millisecond'), lease_owner = NULL, lease_expires_at = NULL, last_error_code = COALESCE($5,'HTTP_429_NO_MUTATION'), updated_at = clock_timestamp()
           WHERE tenant_id = $1 AND id = $2 AND lease_owner = $3 AND lease_token = $6 AND lease_expires_at > clock_timestamp()`,
          [tenantId, outboxId, claim.workerId, retryAfterMs, errorCode ?? null, claim.leaseToken]
        );
        if ((outUpd.rowCount ?? 0) !== 1) return false;
        const upd = await client.query(
          `UPDATE operations SET status = 'pending', next_action_at = clock_timestamp() + ($3 * INTERVAL '1 millisecond'), last_error_code = COALESCE($4,'HTTP_429_NO_MUTATION'), updated_at = clock_timestamp()
           WHERE tenant_id = $1 AND id = $2 AND status = 'in_flight'`, [tenantId, operationId, retryAfterMs, errorCode ?? null]
        );
        return (upd.rowCount ?? 0) === 1;
      },

      recoverBlockedOperation: async ({ tenantId, operationId, outboxId, optOutStillRequiredAndUnverified }) => {
        const opRes = await client.query<Record<string, unknown>>(`SELECT * FROM operations WHERE tenant_id = $1 AND id = $2 FOR UPDATE`, [tenantId, operationId]);
        const op = opRes.rows[0];
        const outRes = await client.query<Record<string, unknown>>(`SELECT * FROM outbox_events WHERE tenant_id = $1 AND id = $2 AND operation_id = $3 FOR UPDATE`, [tenantId, outboxId, operationId]);
        const outbox = outRes.rows[0];
        if (!op || !outbox) throw new PersistenceInvariantError("Operation or outbox not found");
        if (op.status !== "blocked" || outbox.status !== "dead_letter") throw new PersistenceInvariantError(`Expected blocked/dead_letter, got ${String(op.status)}/${String(outbox.status)}`);
        if (op.action === "opt_out") {
          if (!optOutStillRequiredAndUnverified) throw new PersistenceInvariantError("opt_out recovery requires still-required and unverified guard");
        } else if (op.suppressed_by_withdrawal === true) throw new PersistenceInvariantError("Cannot recover non-opt_out operation suppressed by withdrawal");
        const opUpd = await client.query<Record<string, unknown>>(`UPDATE operations SET status = 'pending', updated_at = clock_timestamp() WHERE tenant_id = $1 AND id = $2 RETURNING *`, [tenantId, operationId]);
        const outUpd = await client.query<Record<string, unknown>>(`UPDATE outbox_events SET status = 'pending', lease_owner = NULL, lease_expires_at = NULL, next_run_at = clock_timestamp(), updated_at = clock_timestamp() WHERE tenant_id = $1 AND id = $2 RETURNING *`, [tenantId, outboxId]);
        const mapOutbox = (row: Record<string, unknown>) => ({ ...row, lease_expires_at: toIsoOrNull(row.lease_expires_at as Date | string | null), next_run_at: toIso(row.next_run_at as Date | string), created_at: toIso(row.created_at as Date | string), updated_at: toIso(row.updated_at as Date | string) });
        return { operation: mapOperationRecord(opUpd.rows[0]), outbox: mapOutbox(outUpd.rows[0]) } as unknown as Awaited<ReturnType<StoreTx["recoverBlockedOperation"]>>;
      },

      retryUnknownOperation: async ({ tenantId, operationId, outboxId, notAppliedProven, idempotencyVerified, optOutStillRequiredAndUnverified, nextRunAtIso }) => {
        const opRes = await client.query<Record<string, unknown>>(`SELECT * FROM operations WHERE tenant_id = $1 AND id = $2 FOR UPDATE`, [tenantId, operationId]);
        const op = opRes.rows[0];
        const outRes = await client.query<Record<string, unknown>>(`SELECT * FROM outbox_events WHERE tenant_id = $1 AND id = $2 AND operation_id = $3 FOR UPDATE`, [tenantId, outboxId, operationId]);
        const outbox = outRes.rows[0];
        if (!op || !outbox) throw new PersistenceInvariantError("Operation or outbox not found");
        if (op.status !== "unknown" || outbox.status !== "unknown") throw new PersistenceInvariantError(`Expected unknown/unknown, got ${String(op.status)}/${String(outbox.status)}`);
        if (!notAppliedProven || !idempotencyVerified) throw new PersistenceInvariantError("Retry from unknown requires proven non-application and verified TMS idempotency");
        if (op.action === "opt_out") {
          if (!optOutStillRequiredAndUnverified) throw new PersistenceInvariantError("opt_out retry from unknown requires still-required and unverified guard");
        } else if (op.suppressed_by_withdrawal === true) throw new PersistenceInvariantError("Cannot retry non-opt_out operation suppressed by withdrawal");
        const opUpd = await client.query<Record<string, unknown>>(`UPDATE operations SET status = 'pending', next_action_at = COALESCE($3::timestamptz, clock_timestamp()), updated_at = clock_timestamp() WHERE tenant_id = $1 AND id = $2 RETURNING *`, [tenantId, operationId, nextRunAtIso ?? null]);
        const outUpd = await client.query<Record<string, unknown>>(`UPDATE outbox_events SET status = 'pending', lease_owner = NULL, lease_expires_at = NULL, next_run_at = COALESCE($3::timestamptz, clock_timestamp()), updated_at = clock_timestamp() WHERE tenant_id = $1 AND id = $2 RETURNING *`, [tenantId, outboxId, nextRunAtIso ?? null]);
        const mapOutbox = (row: Record<string, unknown>) => ({ ...row, lease_expires_at: toIsoOrNull(row.lease_expires_at as Date | string | null), next_run_at: toIso(row.next_run_at as Date | string), created_at: toIso(row.created_at as Date | string), updated_at: toIso(row.updated_at as Date | string) });
        return { operation: mapOperationRecord(opUpd.rows[0]), outbox: mapOutbox(outUpd.rows[0]) } as unknown as Awaited<ReturnType<StoreTx["retryUnknownOperation"]>>;
      },
      recordAttemptExternalResult: async ({ tenantId, attemptId, operationId, category, httpStatus, responseFingerprint }) => {
        const attemptLookup = await client.query<{ operation_id: string }>(`SELECT operation_id FROM operation_attempts WHERE tenant_id = $1 AND attempt_id = $2`, [tenantId, attemptId]);
        if (!attemptLookup.rows[0]) throw new PersistenceInvariantError("Attempt not found for tenant");
        const owner = await client.query(`SELECT id FROM operations WHERE tenant_id = $1 AND id = $2 FOR KEY SHARE`, [tenantId, operationId]);
        if (!owner.rows[0] || attemptLookup.rows[0].operation_id !== operationId) throw new PersistenceInvariantError("Attempt does not belong to specified operation");
        const check = await client.query<Record<string, unknown>>(
          `SELECT attempt_id, operation_id, dispatch_intent_at FROM operation_attempts WHERE tenant_id = $1 AND attempt_id = $2 FOR KEY SHARE`, [tenantId, attemptId]
        );
        const attempt = check.rows[0];
        if (!attempt) throw new PersistenceInvariantError("Attempt not found for tenant");
        if (attempt.operation_id !== operationId) throw new PersistenceInvariantError("Attempt does not belong to specified operation");
        if (attempt.dispatch_intent_at === null) throw new PersistenceInvariantError("Cannot record external result before attempt dispatch intent is committed");
        const ins = await client.query<{ attempt_id: string; operation_id: string; tenant_id: string; category: ExternalResultCategory; http_status: number | null; response_fingerprint: string | null; recorded_at: Date | string }>(
          `INSERT INTO external_results (attempt_id, tenant_id, operation_id, category, http_status, response_fingerprint)
           VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (attempt_id) DO NOTHING RETURNING *`,
          [attemptId, tenantId, operationId, category, httpStatus, responseFingerprint]
        );
        if (ins.rows[0]) {
          const row = ins.rows[0];
          return { result: "inserted" as const, record: { event_id: `ext:${attemptId}`, attempt_id: attemptId, operation_id: operationId, tenant_id: tenantId, category: row.category, http_status: row.http_status === null ? null : Number(row.http_status), response_fingerprint: row.response_fingerprint, observed_at: toIso(row.recorded_at as Date | string) } };
        }
        const existingRes = await client.query<{ attempt_id: string; operation_id: string; tenant_id: string; category: ExternalResultCategory; http_status: number | null; response_fingerprint: string | null; recorded_at: Date | string }>(
          `SELECT * FROM external_results WHERE tenant_id = $1 AND attempt_id = $2`, [tenantId, attemptId]
        );
        const existing = existingRes.rows[0];
        if (!existing) throw new PersistenceInvariantError("External result insert raced without a visible original record");
        const record = { event_id: `ext:${attemptId}`, attempt_id: attemptId, operation_id: existing.operation_id, tenant_id: tenantId, category: existing.category, http_status: existing.http_status === null ? null : Number(existing.http_status), response_fingerprint: existing.response_fingerprint, observed_at: toIso(existing.recorded_at as Date | string) };
        if (existing.operation_id === operationId && existing.category === category && (existing.http_status === null ? null : Number(existing.http_status)) === httpStatus && existing.response_fingerprint === responseFingerprint) return { result: "duplicate_idempotent" as const, record };
        const conflictId = `conflict:${tenantId}:${attemptId}:${category}:${httpStatus ?? "null"}:${responseFingerprint ?? "null"}`;
        type ConflictRow = {
          id: string;
          attempt_id: string;
          operation_id: string;
          tenant_id: string;
          existing_category: ExternalResultCategory | null;
          conflicting_category: ExternalResultCategory | null;
          existing_http_status: number | null;
          conflicting_http_status: number | null;
          error_code: string;
          detected_at: Date | string;
        };
        const conflictIns = await client.query<ConflictRow>(
          `INSERT INTO external_result_conflicts (id, tenant_id, attempt_id, operation_id, original_fingerprint, conflicting_fingerprint, existing_category, conflicting_category, existing_http_status, conflicting_http_status, error_code)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,'EXTERNAL_RESULT_CONFLICT') ON CONFLICT (id) DO NOTHING RETURNING *`,
          [conflictId, tenantId, attemptId, operationId, existing.response_fingerprint, responseFingerprint, existing.category, category, existing.http_status, httpStatus]
        );
        const conflictRow = conflictIns.rows[0] ?? (await client.query<ConflictRow>(`SELECT * FROM external_result_conflicts WHERE tenant_id = $1 AND id = $2`, [tenantId, conflictId])).rows[0];
        if (!conflictRow || typeof conflictRow.id !== "string" || !conflictRow.id.trim()) {
          throw new PersistenceInvariantError("External result conflict insert raced without a visible conflict record");
        }
        const conflict = { conflict_id: conflictRow.id, attempt_id: conflictRow.attempt_id, operation_id: conflictRow.operation_id, tenant_id: conflictRow.tenant_id, existing_category: conflictRow.existing_category ?? existing.category, conflicting_category: conflictRow.conflicting_category ?? category, existing_http_status: conflictRow.existing_http_status === null ? null : Number(conflictRow.existing_http_status), conflicting_http_status: conflictRow.conflicting_http_status === null ? null : Number(conflictRow.conflicting_http_status), error_code: conflictRow.error_code, observed_at: toIso(conflictRow.detected_at), resolved_at: null };
        return { result: "conflict_recorded" as const, record, conflict };
      },

      getAttemptExternalResult: async (tenantId, attemptId) => {
        const res = await client.query<{ attempt_id: string; operation_id: string; tenant_id: string; category: ExternalResultCategory; http_status: number | null; response_fingerprint: string | null; recorded_at: Date | string }>(`SELECT * FROM external_results WHERE tenant_id = $1 AND attempt_id = $2`, [tenantId, attemptId]);
        const row = res.rows[0];
        return row ? { event_id: `ext:${attemptId}`, attempt_id: row.attempt_id, operation_id: row.operation_id, tenant_id: row.tenant_id, category: row.category, http_status: row.http_status === null ? null : Number(row.http_status), response_fingerprint: row.response_fingerprint, observed_at: toIso(row.recorded_at as Date | string) } : null;
      },

      listUnresolvedExternalResultConflicts: async (tenantId) => {
        const res = await client.query<Record<string, unknown>>(
          `SELECT c.* FROM external_result_conflicts c
           LEFT JOIN external_result_conflict_resolutions r ON r.tenant_id = c.tenant_id AND r.conflict_id = c.id
           WHERE c.tenant_id = $1 AND r.id IS NULL ORDER BY c.detected_at ASC, c.id ASC`, [tenantId]
        );
        return res.rows.map((row) => ({ conflict_id: String(row.id), attempt_id: String(row.attempt_id), operation_id: String(row.operation_id), tenant_id: String(row.tenant_id), existing_category: row.existing_category, conflicting_category: row.conflicting_category, existing_http_status: row.existing_http_status === null ? null : Number(row.existing_http_status), conflicting_http_status: row.conflicting_http_status === null ? null : Number(row.conflicting_http_status), error_code: String(row.error_code), observed_at: toIso(row.detected_at as Date | string), resolved_at: null })) as unknown as Awaited<ReturnType<StoreTx["listUnresolvedExternalResultConflicts"]>>;
      },

      recordExternalResultConflictResolution: async ({ resolutionId, conflictId, tenantId, resolution, evidenceReference, resolvedBy }) => {
        const conflict = await client.query(`SELECT id FROM external_result_conflicts WHERE tenant_id = $1 AND id = $2`, [tenantId, conflictId]);
        if (!conflict.rows[0]) throw new PersistenceInvariantError("Conflict record not found for tenant");
        const ins = await client.query<Record<string, unknown>>(
          `INSERT INTO external_result_conflict_resolutions (id, tenant_id, conflict_id, resolution, evidence_reference, resolved_by)
           VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (conflict_id) DO NOTHING RETURNING *`,
          [resolutionId, tenantId, conflictId, resolution, evidenceReference, resolvedBy]
        );
        const row = ins.rows[0] ?? (await client.query<Record<string, unknown>>(`SELECT * FROM external_result_conflict_resolutions WHERE tenant_id = $1 AND conflict_id = $2`, [tenantId, conflictId])).rows[0];
        return { inserted: Boolean(ins.rows[0]), record: { resolution_id: row.id, conflict_id: row.conflict_id, tenant_id: row.tenant_id, resolution: row.resolution, evidence_reference: row.evidence_reference, resolved_by: row.resolved_by, recorded_at: toIso(row.resolved_at as Date | string) } } as unknown as Awaited<ReturnType<StoreTx["recordExternalResultConflictResolution"]>>;
      },
      enqueueReconciliationJob: async ({ id, tenantId, conversationId, operationId, sourceAttemptId, sourceKey, maxAttempts = 5, deadlineMs = 24 * 60 * 60 * 1000 }) => {
        if (!Number.isInteger(maxAttempts) || maxAttempts < 1 || !Number.isFinite(deadlineMs) || deadlineMs <= 0) throw new PersistenceInvariantError("Invalid reconciliation retry budget");
        const conv = await client.query(`SELECT id FROM conversations WHERE tenant_id = $1 AND id = $2 FOR KEY SHARE`, [tenantId, conversationId]);
        if (!conv.rows[0]) throw new PersistenceInvariantError("Conversation not found for tenant");
        const op = await client.query(`SELECT id FROM operations WHERE tenant_id = $1 AND id = $2 AND conversation_id = $3 FOR KEY SHARE`, [tenantId, operationId, conversationId]);
        if (!op.rows[0]) throw new PersistenceInvariantError("Operation not found for tenant/conversation");
        if (sourceAttemptId) await client.query(`SELECT attempt_id FROM operation_attempts WHERE tenant_id = $1 AND attempt_id = $2 AND operation_id = $3 FOR KEY SHARE`, [tenantId, sourceAttemptId, operationId]);
        const source = await client.query<Record<string, unknown>>(`SELECT * FROM reconciliation_jobs WHERE tenant_id = $1 AND source_key = $2`, [tenantId, sourceKey]);
        if (source.rows[0]) return { inserted: false, job: mapReconciliationJob(source.rows[0]) };
        const active = await client.query<Record<string, unknown>>(
          `SELECT * FROM reconciliation_jobs WHERE tenant_id = $1 AND operation_id = $2 AND status IN ('verification_pending','verifying','unknown') ORDER BY generation DESC LIMIT 1`, [tenantId, operationId]
        );
        if (active.rows[0]) return { inserted: false, job: mapReconciliationJob(active.rows[0]) };
        const genRes = await client.query<{ generation: number | string }>(`SELECT COALESCE(MAX(generation),0) AS generation FROM reconciliation_jobs WHERE tenant_id = $1 AND operation_id = $2`, [tenantId, operationId]);
        try {
          const res = await client.query<Record<string, unknown>>(
            `INSERT INTO reconciliation_jobs (id, tenant_id, conversation_id, operation_id, source_attempt_id, source_key, status, generation, attempts, read_attempts_started, max_attempts, next_run_at, deadline_at)
             VALUES ($1,$2,$3,$4,$5,$6,'verification_pending',$7,0,0,$8,clock_timestamp(),clock_timestamp() + ($9 * INTERVAL '1 millisecond')) ON CONFLICT DO NOTHING RETURNING *`,
            [id, tenantId, conversationId, operationId, sourceAttemptId, sourceKey, Number(genRes.rows[0].generation) + 1, maxAttempts, deadlineMs]
          );
          if (res.rows[0]) return { inserted: true, job: mapReconciliationJob(res.rows[0]) };
          const existing = await client.query<Record<string, unknown>>(`SELECT * FROM reconciliation_jobs WHERE tenant_id = $1 AND (source_key = $2 OR (operation_id = $3 AND status IN ('verification_pending','verifying','unknown'))) ORDER BY generation DESC LIMIT 1`, [tenantId, sourceKey, operationId]);
          if (existing.rows[0]) return { inserted: false, job: mapReconciliationJob(existing.rows[0]) };
          throw new PersistenceInvariantError("Reconciliation job insert was skipped without a matching deduplication record");
        } catch (err) {
          throw err;
        }
      },

      claimReconciliationLeaseOnly: async ({ tenantId, workerId, leaseDurationMs, targetOperationId }) => {
        if (!Number.isFinite(leaseDurationMs) || leaseDurationMs <= 0) throw new PersistenceInvariantError("leaseDurationMs must be a positive finite number");
        const candRes = await client.query<Record<string, unknown>>(
          `SELECT *, (deadline_at <= clock_timestamp()) AS deadline_exceeded FROM reconciliation_jobs WHERE tenant_id = $1
           AND ($2::text IS NULL OR operation_id = $2) AND
           (((status IN ('verification_pending','unknown')) AND next_run_at <= clock_timestamp()) OR (status = 'verifying' AND lease_expires_at <= clock_timestamp()))
           ORDER BY next_run_at ASC, id ASC LIMIT 1 FOR UPDATE SKIP LOCKED`, [tenantId, targetOperationId ?? null]
        );
        const cand = candRes.rows[0];
        if (!cand) return { status: "idle" as const };
        const deadlineExceeded = cand.deadline_exceeded === true;
        if (Number(cand.read_attempts_started) >= Number(cand.max_attempts) || deadlineExceeded) {
          const reasonCode = deadlineExceeded ? "RECONCILIATION_DEADLINE_EXCEEDED" : "RECONCILIATION_MAX_ATTEMPTS";
          await client.query(`UPDATE reconciliation_jobs SET status = 'needs_review', last_error_code = $3, lease_owner = NULL, lease_expires_at = NULL, completed_at = clock_timestamp(), updated_at = clock_timestamp() WHERE tenant_id = $1 AND id = $2`, [tenantId, cand.id, reasonCode]);
          return { status: "budget_exhausted" as const, jobId: String(cand.id), generation: Number(cand.generation), operationId: String(cand.operation_id), conversationId: String(cand.conversation_id), reasonCode: reasonCode as ClaimReconciliationLeaseResult extends { status: "budget_exhausted"; reasonCode: infer R } ? R : never };
        }
        const upd = await client.query<Record<string, unknown>>(
          `UPDATE reconciliation_jobs SET status = 'verifying', attempts = attempts + 1, lease_owner = $3, lease_token = lease_token + 1,
           lease_expires_at = clock_timestamp() + ($4 * INTERVAL '1 millisecond'), updated_at = clock_timestamp()
           WHERE tenant_id = $1 AND id = $2 RETURNING *`, [tenantId, cand.id, workerId, leaseDurationMs]
        );
        return { status: "claimed" as const, job: mapReconciliationJob(upd.rows[0]) };
      },

      getReconciliationJob: async (tenantId, jobId) => {
        const res = await client.query<Record<string, unknown>>(`SELECT * FROM reconciliation_jobs WHERE tenant_id = $1 AND id = $2`, [tenantId, jobId]);
        return res.rows[0] ? mapReconciliationJob(res.rows[0]) : null;
      },

      getReconciliationJobForOperation: async (tenantId, operationId) => {
        const res = await client.query<Record<string, unknown>>(`SELECT * FROM reconciliation_jobs WHERE tenant_id = $1 AND operation_id = $2 ORDER BY generation DESC LIMIT 1`, [tenantId, operationId]);
        return res.rows[0] ? mapReconciliationJob(res.rows[0]) : null;
      },

      recordReadBackStart: async ({ tenantId, jobId, claim }) => {
        const res = await client.query(
          `UPDATE reconciliation_jobs SET read_attempts_started = read_attempts_started + 1, updated_at = clock_timestamp()
           WHERE tenant_id = $1 AND id = $2 AND status = 'verifying' AND lease_owner = $3 AND lease_token = $4 AND lease_expires_at > clock_timestamp() AND read_attempts_started < max_attempts AND deadline_at > clock_timestamp()`,
          [tenantId, jobId, claim.workerId, claim.leaseToken]
        );
        return (res.rowCount ?? 0) === 1;
      },

      appendReadBackObservation: async (params) => {
        await client.query(`SELECT id FROM operations WHERE tenant_id = $1 AND id = $2 FOR KEY SHARE`, [params.tenantId, params.operationId]);
        if (params.sourceAttemptId) await client.query(`SELECT attempt_id FROM operation_attempts WHERE tenant_id = $1 AND attempt_id = $2 AND operation_id = $3 FOR KEY SHARE`, [params.tenantId, params.sourceAttemptId, params.operationId]);
        const job = await client.query<Record<string, unknown>>(`SELECT * FROM reconciliation_jobs WHERE tenant_id = $1 AND id = $2 FOR KEY SHARE`, [params.tenantId, params.jobId]);
        if (!job.rows[0] || job.rows[0].operation_id !== params.operationId || Number(job.rows[0].generation) !== params.jobGeneration) throw new PersistenceInvariantError("Read-back observation does not match reconciliation job generation/operation");
        const ins = await client.query<Record<string, unknown>>(
          `INSERT INTO read_back_observations (id, tenant_id, job_id, job_generation, operation_id, source_attempt_id, observation_key, requested_at, response_received_at, source_updated_at, source_version, http_status, transport_outcome, safe_error_code, response_fingerprint, capability_profile_version, evidence_classification, evidence_codes, encrypted_evidence_projection)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18::jsonb,$19)
           ON CONFLICT (tenant_id, operation_id, observation_key) DO NOTHING RETURNING *`,
          [params.id, params.tenantId, params.jobId, params.jobGeneration, params.operationId, params.sourceAttemptId, params.observationKey, params.requestedAt, params.responseReceivedAt, params.sourceUpdatedAt, params.sourceVersion, params.httpStatus, params.transportOutcome, params.safeErrorCode, params.responseFingerprint, params.capabilityProfileVersion, params.evidenceClassification, JSON.stringify(params.evidenceCodes), params.encryptedEvidenceProjection]
        );
        if (ins.rows[0]) return { result: "inserted" as const, record: mapReadBackObservation(ins.rows[0]) };
        const existingRes = await client.query<Record<string, unknown>>(`SELECT * FROM read_back_observations WHERE tenant_id = $1 AND operation_id = $2 AND observation_key = $3`, [params.tenantId, params.operationId, params.observationKey]);
        const existing = existingRes.rows[0];
        if (!existing) throw new PersistenceInvariantError("Read-back observation conflict without existing record");
        const same = existing.job_id === params.jobId && Number(existing.job_generation) === params.jobGeneration && existing.source_attempt_id === params.sourceAttemptId && toIso(existing.requested_at as Date | string) === params.requestedAt && toIso(existing.response_received_at as Date | string) === params.responseReceivedAt && toIsoOrNull(existing.source_updated_at as Date | string | null) === params.sourceUpdatedAt && existing.source_version === params.sourceVersion && (existing.http_status === null ? null : Number(existing.http_status)) === params.httpStatus && existing.transport_outcome === params.transportOutcome && existing.safe_error_code === params.safeErrorCode && existing.response_fingerprint === params.responseFingerprint && existing.capability_profile_version === params.capabilityProfileVersion && existing.evidence_classification === params.evidenceClassification && JSON.stringify(existing.evidence_codes) === JSON.stringify(params.evidenceCodes) && existing.encrypted_evidence_projection === params.encryptedEvidenceProjection;
        return { result: same ? "duplicate_idempotent" as const : "conflict" as const, record: mapReadBackObservation(existing) };
      },

      listReadBackObservations: async (tenantId, operationId) => {
        const res = await client.query<Record<string, unknown>>(`SELECT * FROM read_back_observations WHERE tenant_id = $1 AND operation_id = $2 ORDER BY requested_at ASC, id ASC`, [tenantId, operationId]);
        return res.rows.map(mapReadBackObservation) as unknown as Awaited<ReturnType<StoreTx["listReadBackObservations"]>>;
      },

      applyReconciliationResult: async ({ tenantId, jobId, operationId, claim, jobStatus, observationId, nextRunAt, errorCode, operationUpdate }) => {
        if (operationUpdate?.tmsVerified && operationUpdate.verificationStatus !== "verified") throw new PersistenceInvariantError("tms_verified=true requires verification_status='verified'");
        const opRes = await client.query<Record<string, unknown>>(`SELECT * FROM operations WHERE tenant_id = $1 AND id = $2 FOR UPDATE`, [tenantId, operationId]);
        const op = opRes.rows[0];
        const jobRes = await client.query<Record<string, unknown>>(`SELECT * FROM reconciliation_jobs WHERE tenant_id = $1 AND id = $2 AND operation_id = $3 FOR UPDATE`, [tenantId, jobId, operationId]);
        const job = jobRes.rows[0];
        if (!op || !job || job.status !== "verifying" || job.lease_owner !== claim.workerId || Number(job.lease_token) !== claim.leaseToken || !job.lease_expires_at) return false;
        if (operationUpdate && ((operationUpdate.expectedStatus !== undefined && op.status !== operationUpdate.expectedStatus) || (operationUpdate.expectedUpdatedAt !== undefined && toIso(op.updated_at as Date | string) !== operationUpdate.expectedUpdatedAt))) return false;
        const terminal = ["verified", "not_applied", "preexisting_satisfied", "needs_review"].includes(jobStatus);
        const jobUpdate = await client.query(
          `UPDATE reconciliation_jobs SET status = $3, last_observation_id = $4, last_error_code = $5, lease_owner = NULL, lease_expires_at = NULL,
           next_run_at = COALESCE($6::timestamptz, next_run_at), completed_at = CASE WHEN $7 THEN clock_timestamp() ELSE completed_at END, updated_at = clock_timestamp()
           WHERE tenant_id = $1 AND id = $2 AND status = 'verifying' AND lease_owner = $8 AND lease_token = $9 AND lease_expires_at > clock_timestamp()`, [tenantId, jobId, jobStatus, observationId, errorCode ?? null, nextRunAt ?? null, terminal, claim.workerId, claim.leaseToken]
        );
        if ((jobUpdate.rowCount ?? 0) !== 1) return false;
        if (operationUpdate && !["succeeded", "failed", "skipped", "cancelled"].includes(String(op.status))) {
          await client.query(
            `UPDATE operations SET status = $3, verification_status = $4, tms_verified = $5,
             verified_at = CASE WHEN $5 THEN clock_timestamp() ELSE verified_at END,
             disposition = COALESCE($6, disposition), next_action_at = CASE WHEN $7 THEN $8::timestamptz ELSE next_action_at END, updated_at = clock_timestamp()
             WHERE tenant_id = $1 AND id = $2`,
            [tenantId, operationId, operationUpdate.status, operationUpdate.verificationStatus, operationUpdate.tmsVerified, operationUpdate.disposition ?? null, operationUpdate.nextActionAt !== undefined, operationUpdate.nextActionAt ?? null]
          );
        }
        return true;
      },
      reserveReminderJob: async (job) => {
        const conv = await client.query(`SELECT 1 FROM conversations WHERE tenant_id = $1 AND id = $2 FOR KEY SHARE`, [job.tenant_id, job.conversation_id]);
        if (!conv.rows[0]) throw new PersistenceInvariantError("Referenced conversation does not exist for tenant");
        if (job.status !== "pending") throw new PersistenceInvariantError("Reserved reminder job must start with status 'pending'");
        try {
          const res = await client.query<Record<string, unknown>>(
            `INSERT INTO reminder_jobs (id, tenant_id, conversation_id, job_key, status, max_attempts, run_at)
             VALUES ($1,$2,$3,$4,'pending',$5,$6) RETURNING *`,
            [job.id, job.tenant_id, job.conversation_id, job.job_key, job.max_attempts, job.run_at]
          );
          const row = res.rows[0];
          return { ...row, outbox_event_id: null, attempts: Number(row.attempts), max_attempts: Number(row.max_attempts), lease_token: Number(row.lease_token), lease_expires_at: null, run_at: toIso(row.run_at as Date | string), created_at: toIso(row.created_at as Date | string), updated_at: toIso(row.updated_at as Date | string) } as unknown as Awaited<ReturnType<StoreTx["reserveReminderJob"]>>;
        } catch (err) {
          if (getPgErrorCode(err) === "23505") throw new PersistenceInvariantError("Duplicate reminder job_key or id");
          throw err;
        }
      },

      cancelReminderForConversation: async (tenantId, conversationId) => {
        // Collect candidates without row locks, then mutate outbox (slot 5) before reminder (slot 7).
        const rows = await client.query<Record<string, unknown>>(
          `SELECT id, outbox_event_id FROM reminder_jobs WHERE tenant_id = $1 AND conversation_id = $2 AND status IN ('pending','in_flight','enqueued') ORDER BY id`, [tenantId, conversationId]
        );
        const ids = rows.rows.map((r) => String(r.id));
        const outboxIds = rows.rows.map((r) => r.outbox_event_id).filter((v): v is string => typeof v === "string");
        if (outboxIds.length) await client.query(`SELECT id FROM outbox_events WHERE tenant_id = $1 AND id = ANY($2::text[]) ORDER BY id FOR UPDATE`, [tenantId, outboxIds]);
        if (ids.length) await client.query(`SELECT id FROM reminder_jobs WHERE tenant_id = $1 AND id = ANY($2::text[]) ORDER BY id FOR UPDATE`, [tenantId, ids]);
        let cancelledOutboxIds: string[] = [];
        if (outboxIds.length) {
          const out = await client.query<{ id: string }>(`UPDATE outbox_events SET status = 'cancelled', lease_owner = NULL, lease_expires_at = NULL, updated_at = clock_timestamp() WHERE tenant_id = $1 AND id = ANY($2::text[]) AND status = 'pending' RETURNING id`, [tenantId, outboxIds]);
          cancelledOutboxIds = out.rows.map((r) => r.id);
        }
        let cancelledReminderIds: string[] = [];
        if (ids.length) {
          const rem = await client.query<{ id: string }>(`UPDATE reminder_jobs SET status = 'cancelled', lease_owner = NULL, lease_expires_at = NULL, updated_at = clock_timestamp() WHERE tenant_id = $1 AND id = ANY($2::text[]) AND status IN ('pending','in_flight','enqueued') RETURNING id`, [tenantId, ids]);
          cancelledReminderIds = rem.rows.map((r) => r.id);
        }
        return { cancelledReminderIds, cancelledOutboxIds };
      },

      claimNextReminderJob: async ({ tenantId, workerId, leaseDurationMs }) => {
        if (!Number.isFinite(leaseDurationMs) || leaseDurationMs <= 0) throw new PersistenceInvariantError("leaseDurationMs must be a positive finite number");
        for (;;) {
          const candRes = await client.query<Record<string, unknown>>(
            `SELECT * FROM reminder_jobs WHERE tenant_id = $1
             AND ((status = 'pending' AND run_at <= clock_timestamp()) OR (status = 'in_flight' AND lease_expires_at <= clock_timestamp()))
             ORDER BY run_at ASC, id ASC LIMIT 1 FOR UPDATE SKIP LOCKED`, [tenantId]
          );
          const cand = candRes.rows[0];
          if (!cand) return null;
          if (Number(cand.attempts) >= Number(cand.max_attempts)) {
            await client.query(`UPDATE reminder_jobs SET status = 'dead_letter', lease_owner = NULL, lease_expires_at = NULL, updated_at = clock_timestamp() WHERE tenant_id = $1 AND id = $2`, [tenantId, cand.id]);
            continue;
          }
          const upd = await client.query<Record<string, unknown>>(
            `UPDATE reminder_jobs SET status = 'in_flight', attempts = attempts + 1, lease_owner = $3, lease_token = lease_token + 1,
             lease_expires_at = clock_timestamp() + ($4 * INTERVAL '1 millisecond'), updated_at = clock_timestamp()
             WHERE tenant_id = $1 AND id = $2 RETURNING *`, [tenantId, cand.id, workerId, leaseDurationMs]
          );
          const row = upd.rows[0];
          return { ...row, outbox_event_id: row.outbox_event_id ?? null, attempts: Number(row.attempts), max_attempts: Number(row.max_attempts), lease_token: Number(row.lease_token), lease_expires_at: toIsoOrNull(row.lease_expires_at as Date | string | null), run_at: toIso(row.run_at as Date | string), created_at: toIso(row.created_at as Date | string), updated_at: toIso(row.updated_at as Date | string) } as unknown as Awaited<ReturnType<StoreTx["claimNextReminderJob"]>>;
        }
      },

      completeReminderJob: async ({ tenantId, reminderId, claim, newStatus, errorCode }) => {
        if (!["enqueued", "sent", "cancelled", "unknown", "failed", "dead_letter"].includes(newStatus)) return false;
        const remRes = await client.query<Record<string, unknown>>(`SELECT * FROM reminder_jobs WHERE tenant_id = $1 AND id = $2 FOR UPDATE`, [tenantId, reminderId]);
        const reminder = remRes.rows[0];
        if (!reminder || reminder.status !== "in_flight" || reminder.lease_owner !== claim.workerId || Number(reminder.lease_token) !== claim.leaseToken) return false;
        if (["enqueued", "sent"].includes(newStatus)) {
          if (!reminder.outbox_event_id) return false;
          const out = await client.query<Record<string, unknown>>(`SELECT * FROM outbox_events WHERE tenant_id = $1 AND id = $2`, [tenantId, reminder.outbox_event_id]);
          const evt = out.rows[0];
          if (!evt || evt.conversation_id !== reminder.conversation_id || evt.kind !== "outbound_message" || (newStatus === "sent" && evt.status !== "sent")) return false;
        }
        const upd = await client.query(
          `UPDATE reminder_jobs SET status = $5, last_error_code = $6, lease_owner = NULL, lease_expires_at = NULL, updated_at = clock_timestamp()
           WHERE tenant_id = $1 AND id = $2 AND status = 'in_flight' AND lease_owner = $3 AND lease_token = $4 AND lease_expires_at > clock_timestamp()`,
          [tenantId, reminderId, claim.workerId, claim.leaseToken, newStatus, errorCode ?? null]
        );
        return (upd.rowCount ?? 0) === 1;
      },

      linkReminderToOutbox: async ({ tenantId, reminderId, outboxEventId }) => {
        const reminderPeek = await client.query<Record<string, unknown>>(`SELECT * FROM reminder_jobs WHERE tenant_id = $1 AND id = $2`, [tenantId, reminderId]);
        const peek = reminderPeek.rows[0];
        if (!peek) throw new PersistenceInvariantError("Reminder not found for tenant");
        await client.query(`SELECT id FROM conversations WHERE tenant_id = $1 AND id = $2 FOR KEY SHARE`, [tenantId, peek.conversation_id]);
        await client.query(`SELECT id FROM outbox_events WHERE tenant_id = $1 AND id = $2 FOR KEY SHARE`, [tenantId, outboxEventId]);
        const remRes = await client.query<Record<string, unknown>>(`SELECT * FROM reminder_jobs WHERE tenant_id = $1 AND id = $2 FOR UPDATE`, [tenantId, reminderId]);
        const reminder = remRes.rows[0];
        if (reminder.outbox_event_id !== null && reminder.outbox_event_id !== outboxEventId) throw new PersistenceInvariantError("Reminder is already linked to a different outbox event");
        if (["unknown", "failed", "dead_letter", "cancelled"].includes(String(reminder.status))) throw new PersistenceInvariantError(`Cannot link outbox event to reminder in status: ${String(reminder.status)}`);
        const evtRes = await client.query<Record<string, unknown>>(`SELECT * FROM outbox_events WHERE tenant_id = $1 AND id = $2`, [tenantId, outboxEventId]);
        const evt = evtRes.rows[0];
        if (!evt || evt.conversation_id !== reminder.conversation_id || evt.kind !== "outbound_message") throw new PersistenceInvariantError("Reminder must link to an outbound_message outbox event in the same tenant and conversation");
        let upd;
        try {
          upd = await client.query<Record<string, unknown>>(
            `UPDATE reminder_jobs SET outbox_event_id = $3, status = CASE WHEN status = 'in_flight' THEN status ELSE 'enqueued' END, updated_at = clock_timestamp()
             WHERE tenant_id = $1 AND id = $2 RETURNING *`, [tenantId, reminderId, outboxEventId]
          );
        } catch (err) {
          if (getPgErrorCode(err) === "23505") throw new PersistenceInvariantError("Outbox event already linked to another reminder");
          throw err;
        }
        const row = upd.rows[0];
        return { ...row, outbox_event_id: row.outbox_event_id, attempts: Number(row.attempts), max_attempts: Number(row.max_attempts), lease_token: Number(row.lease_token), lease_expires_at: toIsoOrNull(row.lease_expires_at as Date | string | null), run_at: toIso(row.run_at as Date | string), created_at: toIso(row.created_at as Date | string), updated_at: toIso(row.updated_at as Date | string) } as unknown as Awaited<ReturnType<StoreTx["linkReminderToOutbox"]>>;
      },

      appendTimelineEvent: async ({ id, tenantId, conversationId, awb, eventType, payload }) => {
        const conv = await client.query(`SELECT 1 FROM conversations WHERE tenant_id = $1 AND id = $2 FOR KEY SHARE`, [tenantId, conversationId]);
        if (!conv.rows[0]) throw new PersistenceInvariantError("Referenced conversation does not exist for tenant");
        const schema = TimelinePayloadSchemas[eventType];
        const parsed = schema.safeParse(payload);
        if (!parsed.success) throw new PersistenceInvariantError(`Invalid timeline payload for ${eventType}`);
        try {
          const res = await client.query<Record<string, unknown>>(
            `INSERT INTO timeline_events (id, tenant_id, conversation_id, awb, event_type, payload)
             VALUES ($1,$2,$3,$4,$5,$6::jsonb) RETURNING *`,
            [id, tenantId, conversationId, awb, eventType, JSON.stringify(parsed.data)]
          );
          const row = res.rows[0];
          return { ...row, payload: row.payload, created_at: toIso(row.created_at as Date | string) } as unknown as Awaited<ReturnType<StoreTx["appendTimelineEvent"]>>;
        } catch (err) {
          if (getPgErrorCode(err) === "23505") throw new PersistenceInvariantError(`Duplicate timeline_event id: ${id}`);
          throw err;
        }
      },
      claimOutboundMessageLeaseOnly: async ({ tenantId, workerId, leaseDurationMs }) => {
        if (!Number.isFinite(leaseDurationMs) || leaseDurationMs <= 0) throw new PersistenceInvariantError("leaseDurationMs must be a positive finite number");
        const candRes = await client.query<Record<string, unknown>>(
          `SELECT * FROM outbox_events WHERE tenant_id = $1 AND kind = 'outbound_message'
           AND ((status = 'pending' AND next_run_at <= clock_timestamp()) OR (status = 'in_flight' AND lease_expires_at <= clock_timestamp()))
           ORDER BY next_run_at ASC, id ASC LIMIT 1 FOR UPDATE SKIP LOCKED`, [tenantId]
        );
        const cand = candRes.rows[0];
        if (!cand) return { status: "idle" as const };
        if (Number(cand.attempts) >= Number(cand.max_attempts)) {
          await client.query(`UPDATE outbox_events SET status = 'dead_letter', last_error_code = 'MAX_ATTEMPTS_EXHAUSTED', lease_owner = NULL, lease_expires_at = NULL, updated_at = clock_timestamp() WHERE tenant_id = $1 AND id = $2`, [tenantId, cand.id]);
          await client.query(`UPDATE messages SET delivery_status = CASE WHEN dispatch_authorized_at IS NOT NULL THEN 'unknown' ELSE 'failed' END, last_error_code = 'MAX_ATTEMPTS_EXHAUSTED', version = COALESCE(version,1) + 1 WHERE tenant_id = $1 AND id = $2 AND (delivery_status IS NULL OR delivery_status NOT IN ('accepted','delivered','read'))`, [tenantId, cand.message_id]);
          return { status: "max_attempts_exhausted" as const, outboxId: String(cand.id), messageId: String(cand.message_id ?? ""), conversationId: String(cand.conversation_id) };
        }
        const upd = await client.query<Record<string, unknown>>(
          `UPDATE outbox_events SET status = 'in_flight', lease_owner = $3, lease_token = lease_token + 1,
           lease_expires_at = clock_timestamp() + ($4 * INTERVAL '1 millisecond'), attempts = attempts + 1, updated_at = clock_timestamp()
           WHERE tenant_id = $1 AND id = $2 RETURNING *`, [tenantId, cand.id, workerId, leaseDurationMs]
        );
        const row = upd.rows[0];
        return { status: "claimed" as const, outbox: { ...row, lease_expires_at: toIsoOrNull(row.lease_expires_at as Date | string | null), next_run_at: toIso(row.next_run_at as Date | string), created_at: toIso(row.created_at as Date | string), updated_at: toIso(row.updated_at as Date | string), attempts: Number(row.attempts), max_attempts: Number(row.max_attempts), lease_token: Number(row.lease_token) } } as unknown as Awaited<ReturnType<StoreTx["claimOutboundMessageLeaseOnly"]>>;
      },
      authorizeOutboundAttemptAtomic: async ({ tenantId, conversationId, messageId, outboxId, attemptId, claim, payloadHash, expectedMessageVersion, providerName, providerAccountId, requireAccountBinding, providerSupportsIdempotency, idempotencyKey, idempotencyRetentionExpiresAt }) => {
        // Read immutable message routing first; then acquire Rev 4 locks in order:
        // provider binding (1) -> conversation (2) -> outbox (5) -> message (6).
        const peek = await client.query<Record<string, unknown>>(`SELECT provider_name, provider_account_id FROM messages WHERE tenant_id = $1 AND id = $2 AND conversation_id = $3`, [tenantId, messageId, conversationId]);
        const peekRow = peek.rows[0];
        if (!peekRow) return { authorized: false as const, reason: "MESSAGE_NOT_FOUND" };
        const accountId = (peekRow.provider_account_id as string | null) ?? null;
        const resolvedProvider = (peekRow.provider_name as string | null) ?? providerName ?? "default";
        if (requireAccountBinding && accountId === null) return { authorized: false as const, reason: "MISSING_PROVIDER_ACCOUNT_ID" };
        if (providerAccountId !== undefined && providerAccountId !== null) {
          if (!PROVIDER_ACCOUNT_ID_RE.test(providerAccountId)) return { authorized: false as const, reason: "INVALID_PROVIDER_ACCOUNT_ID" };
          if (accountId === null) return { authorized: false as const, reason: "MESSAGE_MISSING_PROVIDER_ACCOUNT" };
          if (accountId !== providerAccountId) return { authorized: false as const, reason: "PROVIDER_ACCOUNT_MISMATCH" };
        }
        if (accountId !== null) {
          if (!PROVIDER_ACCOUNT_ID_RE.test(accountId)) return { authorized: false as const, reason: "INVALID_PROVIDER_ACCOUNT_ID" };
          if (!PROVIDER_NAME_RE.test(resolvedProvider)) return { authorized: false as const, reason: "INVALID_PROVIDER_NAME" };
          if (!peekRow.provider_name && !providerName) return { authorized: false as const, reason: "INVALID_PROVIDER_NAME" };
          const binding = await client.query(`SELECT id FROM provider_account_bindings WHERE tenant_id = $1 AND provider_name = $2 AND provider_account_id = $3 AND active = TRUE FOR UPDATE`, [tenantId, resolvedProvider, accountId]);
          if (!binding.rows[0]) {
            const exists = await client.query(`SELECT active FROM provider_account_bindings WHERE tenant_id = $1 AND provider_name = $2 AND provider_account_id = $3`, [tenantId, resolvedProvider, accountId]);
            return { authorized: false as const, reason: exists.rows[0] ? "PROVIDER_ACCOUNT_DISABLED" : "PROVIDER_ACCOUNT_NOT_FOUND" };
          }
        }
        const convRes = await client.query<ConversationRow>(`SELECT * FROM conversations WHERE tenant_id = $1 AND id = $2 FOR UPDATE`, [tenantId, conversationId]);
        const conv = convRes.rows[0];
        if (!conv) return { authorized: false as const, reason: "CONVERSATION_NOT_FOUND" };
        const outRes = await client.query<Record<string, unknown>>(
          `SELECT * FROM outbox_events WHERE tenant_id = $1 AND id = $2 AND conversation_id = $3 AND kind = 'outbound_message' AND message_id = $4 AND status = 'in_flight' AND lease_owner = $5 AND lease_token = $6 AND lease_expires_at > clock_timestamp() FOR UPDATE`,
          [tenantId, outboxId, conversationId, messageId, claim.workerId, claim.leaseToken]
        );
        if (!outRes.rows[0]) return { authorized: false as const, reason: "STALE_OR_INVALID_LEASE" };
        const msgRes = await client.query<MessageRow>(`SELECT * FROM messages WHERE tenant_id = $1 AND id = $2 AND conversation_id = $3 AND direction = 'outbound' FOR UPDATE`, [tenantId, messageId, conversationId]);
        const msg = msgRes.rows[0];
        if (!msg) return { authorized: false as const, reason: "MESSAGE_NOT_FOUND" };
        if (expectedMessageVersion !== undefined && msg.version !== expectedMessageVersion) return { authorized: false as const, reason: "MESSAGE_VERSION_CONFLICT" };
        if (["OPTED_OUT", "HUMAN_TAKEOVER", "RESOLVED", "CLOSED", "FAILED"].includes(conv.state) || conv.ai_paused || msg.suppressed_by_control) return { authorized: false as const, reason: "SUPPRESSED_BY_CONTROL" };
        if (["accepted", "delivered", "read", "cancelled", "failed"].includes(String(msg.delivery_status))) return { authorized: false as const, reason: "MESSAGE_NOT_DISPATCHABLE" };
        if (msg.provider_name && providerName && providerName !== msg.provider_name) return { authorized: false as const, reason: "PROVIDER_MISMATCH" };
        const priorRes = await client.query<Record<string, unknown>>(`SELECT * FROM outbound_provider_attempts WHERE tenant_id = $1 AND message_id = $2 ORDER BY attempt_number ASC FOR UPDATE`, [tenantId, messageId]);
        const priorAttempts = priorRes.rows;
        if (priorAttempts.some((prior) => prior.result_category === "started_authorized")) return { authorized: false as const, reason: "UNRESOLVED_ATTEMPT_EXISTS" };
        if (priorAttempts.some((prior) => prior.result_category === "accepted")) return { authorized: false as const, reason: "ALREADY_ACCEPTED" };
        const last = priorAttempts[priorAttempts.length - 1];
        let persistedSupports = providerSupportsIdempotency ?? null;
        let persistedKey = idempotencyKey ?? null;
        let persistedRetention = idempotencyRetentionExpiresAt ?? null;
        if (last) {
          if (last.provider_name !== resolvedProvider) return { authorized: false as const, reason: "PROVIDER_MISMATCH" };
          if (last.payload_hash !== payloadHash) return { authorized: false as const, reason: "PAYLOAD_HASH_MISMATCH" };
          if (last.result_category !== "retryable_no_mutation") {
            if (last.provider_supports_idempotency !== true || providerSupportsIdempotency === false) return { authorized: false as const, reason: "PROVIDER_IDEMPOTENCY_UNSUPPORTED" };
            if (!last.idempotency_key || !idempotencyKey || last.idempotency_key !== idempotencyKey) return { authorized: false as const, reason: "IDEMPOTENCY_KEY_MISMATCH" };
            const valid = await client.query(`SELECT 1 WHERE $1::timestamptz > clock_timestamp()`, [last.idempotency_retention_expires_at]);
            if (!last.idempotency_retention_expires_at || !valid.rows[0]) return { authorized: false as const, reason: "IDEMPOTENCY_RETENTION_EXPIRED" };
            persistedSupports = true; persistedKey = String(last.idempotency_key); persistedRetention = toIso(last.idempotency_retention_expires_at as Date | string);
          }
        }
        const attemptNumber = Number(last?.attempt_number ?? 0) + 1;
        const ins = await client.query<Record<string, unknown>>(
          `INSERT INTO outbound_provider_attempts (attempt_id, tenant_id, conversation_id, message_id, outbox_id, attempt_number, lease_owner, lease_token, payload_hash, dispatch_authorized_at, result_category, provider_name, provider_account_id, provider_supports_idempotency, idempotency_key, idempotency_retention_expires_at)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,clock_timestamp(),'started_authorized',$10,$11,$12,$13,$14) RETURNING *`,
          [attemptId, tenantId, conversationId, messageId, outboxId, attemptNumber, claim.workerId, claim.leaseToken, payloadHash, resolvedProvider, accountId, persistedSupports, persistedKey, persistedRetention]
        );
        const updated = await client.query<MessageRow>(
          `UPDATE messages SET provider_name = COALESCE(provider_name,$3), dispatch_authorized_at = COALESCE(dispatch_authorized_at,clock_timestamp()), delivery_status = 'in_flight', version = COALESCE(version,1) + 1
           WHERE tenant_id = $1 AND id = $2 RETURNING *`, [tenantId, messageId, resolvedProvider]
        );
        return { authorized: true as const, attempt: mapOutboundAttempt(ins.rows[0]), message: mapMessage(updated.rows[0]) };
      },
      recordOutboundAttemptResult: async ({ tenantId, attemptId, messageId, outboxId, claim, resultCategory, providerName, providerMessageId, errorCode, responseReceivedAt, retryAfterMs }) => {
        const attemptRes = await client.query<Record<string, unknown>>(`SELECT * FROM outbound_provider_attempts WHERE tenant_id = $1 AND attempt_id = $2 AND message_id = $3 AND outbox_id = $4`, [tenantId, attemptId, messageId, outboxId]);
        const attempt = attemptRes.rows[0];
        if (!attempt) throw new PersistenceInvariantError("Outbound attempt not found for tenant/message/outbox");
        if (attempt.result_category !== "started_authorized") return { applied: false, attempt: mapOutboundAttempt(attempt), correlatedReceiptIds: [] };
        const outRes = await client.query<Record<string, unknown>>(`SELECT *, (lease_expires_at > clock_timestamp()) AS lease_valid FROM outbox_events WHERE tenant_id = $1 AND id = $2 AND message_id = $3 AND kind = 'outbound_message' FOR UPDATE`, [tenantId, outboxId, messageId]);
        const evt = outRes.rows[0];
        const msgRes = await client.query<MessageRow>(`SELECT * FROM messages WHERE tenant_id = $1 AND id = $2 FOR UPDATE`, [tenantId, messageId]);
        const msg = msgRes.rows[0];
        if (!evt || !msg) throw new PersistenceInvariantError("Message or outbox not found for tenant");
        const pName = providerName ?? String(attempt.provider_name);
        if (pName !== attempt.provider_name || (msg.provider_name && msg.provider_name !== pName)) throw new PersistenceInvariantError("Provider identity mismatch for outbound attempt result");
        const pAcct = (attempt.provider_account_id as string | null) ?? null;
        if ((msg.provider_account_id ?? null) !== pAcct || (pAcct !== null && !PROVIDER_ACCOUNT_ID_RE.test(pAcct))) throw new PersistenceInvariantError("Provider account identity mismatch for outbound attempt result");
        const resultRes = await client.query<Record<string, unknown>>(
          `UPDATE outbound_provider_attempts SET result_category = $3, provider_message_id = $4, safe_error_code = $5, response_received_at = $6
           WHERE tenant_id = $1 AND attempt_id = $2 AND result_category = 'started_authorized' RETURNING *`,
          [tenantId, attemptId, resultCategory, providerMessageId ?? null, errorCode ?? null, responseReceivedAt]
        );
        const persistedAttempt = resultRes.rows[0] ?? (await client.query<Record<string, unknown>>(`SELECT * FROM outbound_provider_attempts WHERE tenant_id = $1 AND attempt_id = $2`, [tenantId, attemptId])).rows[0];
        if (!resultRes.rows[0]) return { applied: false, attempt: mapOutboundAttempt(persistedAttempt), correlatedReceiptIds: [] };
        const leaseValid = evt.status === "in_flight" && evt.lease_owner === claim.workerId && Number(evt.lease_token) === claim.leaseToken && evt.lease_valid === true;
        if (!leaseValid) return { applied: false, attempt: mapOutboundAttempt(persistedAttempt), correlatedReceiptIds: [] };
        const correlatedReceiptIds: string[] = [];
        if (resultCategory === "accepted" && providerMessageId) {
          try {
            const update = await client.query<MessageRow>(
              `UPDATE messages SET provider_name = $3, provider_message_id = $4,
               delivery_status = CASE WHEN delivery_status IN ('delivered','read','failed') THEN delivery_status ELSE 'accepted' END,
               accepted_at = COALESCE(accepted_at,$5::timestamptz), version = COALESCE(version,1) + 1
               WHERE tenant_id = $1 AND id = $2 RETURNING *`, [tenantId, messageId, pName, providerMessageId, responseReceivedAt]
            );
            const receipts = await client.query<DeliveryReceiptRow>(
              `SELECT * FROM delivery_receipts WHERE tenant_id = $1 AND provider_name = $2 AND provider_account_id IS NOT DISTINCT FROM $3 AND provider_message_id = $4 AND correlation_state = 'unmatched' ORDER BY received_at ASC FOR UPDATE`, [tenantId, pName, pAcct, providerMessageId]
            );
            let currentStatus = update.rows[0].delivery_status ?? "accepted";
            for (const receipt of receipts.rows) {
              const transition = evaluateReceiptTransition(currentStatus, receipt.status, receipt.failed_semantics);
              if (transition === "advance") {
                currentStatus = receipt.status;
                await client.query(`UPDATE messages SET delivery_status = $3, accepted_at = CASE WHEN $3 = 'accepted' THEN COALESCE(accepted_at,$4::timestamptz,clock_timestamp()) ELSE accepted_at END, delivered_at = CASE WHEN $3 = 'delivered' THEN COALESCE($4::timestamptz,clock_timestamp()) ELSE delivered_at END, read_at = CASE WHEN $3 = 'read' THEN COALESCE($4::timestamptz,clock_timestamp()) ELSE read_at END, last_error_code = CASE WHEN $3 = 'failed' THEN $5 ELSE last_error_code END, version = COALESCE(version,1) + 1 WHERE tenant_id = $1 AND id = $2`, [tenantId, messageId, receipt.status, receipt.occurred_at, receipt.safe_error_code]);
                await client.query(`UPDATE delivery_receipts SET message_id = $3, correlation_state = 'matched' WHERE tenant_id = $1 AND id = $2`, [tenantId, receipt.id, messageId]);
              } else if (transition === "conflict") {
                await client.query(`UPDATE delivery_receipts SET message_id = $3, correlation_state = 'conflict' WHERE tenant_id = $1 AND id = $2`, [tenantId, receipt.id, messageId]);
                await client.query(`INSERT INTO delivery_receipt_conflicts (id, tenant_id, provider_name, provider_account_id, provider_receipt_id, original_fingerprint, conflicting_fingerprint) VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING`, [`${receipt.id}:state_conflict:${attemptId}`, tenantId, pName, pAcct, receipt.provider_receipt_id, currentStatus, receipt.status]);
              } else {
                await client.query(`UPDATE delivery_receipts SET message_id = $3, correlation_state = 'matched' WHERE tenant_id = $1 AND id = $2`, [tenantId, receipt.id, messageId]);
              }
              correlatedReceiptIds.push(receipt.id);
            }
            await client.query(`UPDATE outbox_events SET status = 'sent', lease_owner = NULL, lease_expires_at = NULL, updated_at = clock_timestamp() WHERE tenant_id = $1 AND id = $2`, [tenantId, outboxId]);
          } catch (err) {
            if (getPgErrorCode(err) === "23505") throw new PersistenceInvariantError("Duplicate provider message identity");
            throw err;
          }
        } else if (resultCategory === "retryable_no_mutation") {
          await client.query(`UPDATE messages SET delivery_status = 'retry_pending', last_error_code = $3, version = COALESCE(version,1) + 1 WHERE tenant_id = $1 AND id = $2`, [tenantId, messageId, errorCode ?? null]);
          await client.query(`UPDATE outbox_events SET status = 'pending', next_run_at = clock_timestamp() + ($3 * INTERVAL '1 millisecond'), lease_owner = NULL, lease_expires_at = NULL, last_error_code = $4, updated_at = clock_timestamp() WHERE tenant_id = $1 AND id = $2`, [tenantId, outboxId, retryAfterMs ?? 60_000, errorCode ?? null]);
        } else if (resultCategory === "failed_permanent") {
          await client.query(`UPDATE messages SET delivery_status = 'failed', last_error_code = $3, version = COALESCE(version,1) + 1 WHERE tenant_id = $1 AND id = $2`, [tenantId, messageId, errorCode ?? null]);
          await client.query(`UPDATE outbox_events SET status = 'failed', lease_owner = NULL, lease_expires_at = NULL, last_error_code = $3, updated_at = clock_timestamp() WHERE tenant_id = $1 AND id = $2`, [tenantId, outboxId, errorCode ?? null]);
        } else {
          await client.query(`UPDATE messages SET delivery_status = 'unknown', last_error_code = $3, version = COALESCE(version,1) + 1 WHERE tenant_id = $1 AND id = $2`, [tenantId, messageId, errorCode ?? null]);
          await client.query(`UPDATE outbox_events SET status = 'unknown', lease_owner = NULL, lease_expires_at = NULL, last_error_code = $3, updated_at = clock_timestamp() WHERE tenant_id = $1 AND id = $2`, [tenantId, outboxId, errorCode ?? null]);
        }
        return { applied: true, attempt: mapOutboundAttempt(persistedAttempt), correlatedReceiptIds };
      },
      markOutboundAttemptUncertainOnRecovery: async ({ tenantId, attemptId, messageId, outboxId, claim, errorCode }) => {
        const attRes = await client.query<Record<string, unknown>>(`SELECT * FROM outbound_provider_attempts WHERE tenant_id = $1 AND attempt_id = $2 AND message_id = $3 AND outbox_id = $4`, [tenantId, attemptId, messageId, outboxId]);
        const attempt = attRes.rows[0];
        if (!attempt) throw new PersistenceInvariantError("Outbound attempt not found for recovery");
        if (attempt.result_category === "unknown") return { transitioned: false, alreadyUnknown: true, attempt: mapOutboundAttempt(attempt) };
        if (attempt.result_category !== "started_authorized") return { transitioned: false, alreadyUnknown: false, attempt: mapOutboundAttempt(attempt) };
        const out = await client.query<Record<string, unknown>>(`SELECT * FROM outbox_events WHERE tenant_id = $1 AND id = $2 AND message_id = $3 AND kind = 'outbound_message' AND status = 'in_flight' AND lease_owner = $4 AND lease_token = $5 AND lease_expires_at > clock_timestamp() FOR UPDATE`, [tenantId, outboxId, messageId, claim.workerId, claim.leaseToken]);
        if (!out.rows[0]) return { transitioned: false, alreadyUnknown: false, attempt: mapOutboundAttempt(attempt) };
        const msgRes = await client.query<MessageRow>(`SELECT * FROM messages WHERE tenant_id = $1 AND id = $2 FOR UPDATE`, [tenantId, messageId]);
        if (!msgRes.rows[0]) throw new PersistenceInvariantError("Message or outbox not found for tenant");
        const upd = await client.query<Record<string, unknown>>(`UPDATE outbound_provider_attempts SET result_category = 'unknown', reconciled_at = clock_timestamp(), safe_error_code = $3 WHERE tenant_id = $1 AND attempt_id = $2 AND result_category = 'started_authorized' RETURNING *`, [tenantId, attemptId, errorCode ?? "CRASH_RECOVERY_UNCERTAIN"]);
        if (!upd.rows[0]) return { transitioned: false, alreadyUnknown: false, attempt: mapOutboundAttempt(attempt) };
        await client.query(`UPDATE messages SET delivery_status = 'unknown', last_error_code = $3, version = COALESCE(version,1) + 1 WHERE tenant_id = $1 AND id = $2`, [tenantId, messageId, errorCode ?? "CRASH_RECOVERY_UNCERTAIN"]);
        await client.query(`UPDATE outbox_events SET status = 'unknown', lease_owner = NULL, lease_expires_at = NULL, last_error_code = $3, updated_at = clock_timestamp() WHERE tenant_id = $1 AND id = $2`, [tenantId, outboxId, errorCode ?? "CRASH_RECOVERY_UNCERTAIN"]);
        return { transitioned: true, alreadyUnknown: false, attempt: mapOutboundAttempt(upd.rows[0]) };
      },
      listOutboundAttempts: async (tenantId, messageId) => {
        const res = await client.query<Record<string, unknown>>(`SELECT * FROM outbound_provider_attempts WHERE tenant_id = $1 AND message_id = $2 ORDER BY attempt_number ASC`, [tenantId, messageId]);
        return res.rows.map(mapOutboundAttempt) as unknown as Awaited<ReturnType<StoreTx["listOutboundAttempts"]>>;
      },
      correlateAcceptedOutboundAttempt: async ({ tenantId, attemptId, messageId, outboxId, providerName, providerAccountId }) => {
        const attRes = await client.query<Record<string, unknown>>(`SELECT * FROM outbound_provider_attempts WHERE tenant_id = $1 AND attempt_id = $2 AND message_id = $3 AND outbox_id = $4`, [tenantId, attemptId, messageId, outboxId]);
        const attempt = attRes.rows[0];
        if (!attempt) throw new PersistenceInvariantError("Outbound attempt not found for correlation");
        if (attempt.result_category !== "accepted" || !attempt.provider_message_id) throw new PersistenceInvariantError("Attempt must be accepted with provider_message_id");
        const outRes = await client.query<Record<string, unknown>>(`SELECT * FROM outbox_events WHERE tenant_id = $1 AND id = $2 AND message_id = $3 AND kind = 'outbound_message' FOR UPDATE`, [tenantId, outboxId, messageId]);
        const evt = outRes.rows[0];
        const msgRes = await client.query<MessageRow>(`SELECT * FROM messages WHERE tenant_id = $1 AND id = $2 FOR UPDATE`, [tenantId, messageId]);
        const msg = msgRes.rows[0];
        if (!evt || !msg) throw new PersistenceInvariantError("Message or outbox not found for tenant");
        const pName = providerName ?? String(attempt.provider_name);
        const pAcct = providerAccountId !== undefined ? providerAccountId : (attempt.provider_account_id as string | null) ?? null;
        if (pAcct !== null && !PROVIDER_ACCOUNT_ID_RE.test(pAcct)) throw new PersistenceInvariantError("Invalid provider account identity for outbound attempt correlation");
        if (pName !== attempt.provider_name || (msg.provider_name && msg.provider_name !== pName)) throw new PersistenceInvariantError("Provider identity mismatch for outbound attempt correlation");
        if ((attempt.provider_account_id ?? null) !== pAcct || (msg.provider_account_id ?? null) !== pAcct) throw new PersistenceInvariantError("Provider account identity mismatch for outbound attempt correlation");
        if (msg.provider_message_id !== null && msg.provider_message_id !== attempt.provider_message_id) throw new PersistenceInvariantError("Message already correlated to a different provider_message_id");
        try {
          const updated = await client.query<MessageRow>(
            `UPDATE messages SET provider_name = $3, provider_message_id = $4,
             delivery_status = CASE WHEN delivery_status IN ('delivered','read','failed') THEN delivery_status ELSE 'accepted' END,
             accepted_at = COALESCE(accepted_at,$5::timestamptz,clock_timestamp()), version = COALESCE(version,1) + 1
             WHERE tenant_id = $1 AND id = $2 RETURNING *`, [tenantId, messageId, pName, attempt.provider_message_id, attempt.response_received_at]
          );
          if (evt.status !== "sent") await client.query(`UPDATE outbox_events SET status = 'sent', lease_owner = NULL, lease_expires_at = NULL, updated_at = clock_timestamp() WHERE tenant_id = $1 AND id = $2`, [tenantId, outboxId]);
          const receiptRes = await client.query<DeliveryReceiptRow>(
            `SELECT * FROM delivery_receipts WHERE tenant_id = $1 AND provider_name = $2 AND provider_account_id IS NOT DISTINCT FROM $3 AND provider_message_id = $4 AND correlation_state = 'unmatched' ORDER BY received_at ASC FOR UPDATE`, [tenantId, pName, pAcct, attempt.provider_message_id]
          );
          const correlatedReceiptIds: string[] = [];
          let currentStatus = updated.rows[0].delivery_status ?? "accepted";
          for (const receipt of receiptRes.rows) {
            const transition = evaluateReceiptTransition(currentStatus, receipt.status, receipt.failed_semantics);
            if (transition === "advance") {
              currentStatus = receipt.status;
              await client.query(`UPDATE messages SET delivery_status = $3, accepted_at = CASE WHEN $3 = 'accepted' THEN COALESCE(accepted_at,$4::timestamptz,clock_timestamp()) ELSE accepted_at END, delivered_at = CASE WHEN $3 = 'delivered' THEN COALESCE($4::timestamptz,clock_timestamp()) ELSE delivered_at END, read_at = CASE WHEN $3 = 'read' THEN COALESCE($4::timestamptz,clock_timestamp()) ELSE read_at END, last_error_code = CASE WHEN $3 = 'failed' THEN $5 ELSE last_error_code END, version = COALESCE(version,1) + 1 WHERE tenant_id = $1 AND id = $2`, [tenantId, messageId, receipt.status, receipt.occurred_at, receipt.safe_error_code]);
              await client.query(`UPDATE delivery_receipts SET message_id = $3, correlation_state = 'matched' WHERE tenant_id = $1 AND id = $2`, [tenantId, receipt.id, messageId]);
            } else if (transition === "conflict") {
              await client.query(`UPDATE delivery_receipts SET message_id = $3, correlation_state = 'conflict' WHERE tenant_id = $1 AND id = $2`, [tenantId, receipt.id, messageId]);
              await client.query(`INSERT INTO delivery_receipt_conflicts (id, tenant_id, provider_name, provider_account_id, provider_receipt_id, original_fingerprint, conflicting_fingerprint) VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING`, [`${receipt.id}:state_conflict:${attemptId}`, tenantId, pName, pAcct, receipt.provider_receipt_id, currentStatus, receipt.status]);
            } else await client.query(`UPDATE delivery_receipts SET message_id = $3, correlation_state = 'matched' WHERE tenant_id = $1 AND id = $2`, [tenantId, receipt.id, messageId]);
            correlatedReceiptIds.push(receipt.id);
          }
          const finalMessage = await client.query<MessageRow>(`SELECT * FROM messages WHERE tenant_id = $1 AND id = $2`, [tenantId, messageId]);
          return { correlated: true, correlatedReceiptIds, message: mapMessage(finalMessage.rows[0]) };
        } catch (err) {
          if (getPgErrorCode(err) === "23505") throw new PersistenceInvariantError("Duplicate provider message identity");
          throw err;
        }
      },
      cancelEligibleRemindersOnInboundReply: async ({ tenantId, conversationId }) => {
        const conv = await client.query(`SELECT 1 FROM conversations WHERE tenant_id = $1 AND id = $2`, [tenantId, conversationId]);
        if (!conv.rows[0]) throw new PersistenceInvariantError("Referenced conversation does not exist for tenant");
        const rems = await client.query<Record<string, unknown>>(`SELECT * FROM reminder_jobs WHERE tenant_id = $1 AND conversation_id = $2 AND status NOT IN ('cancelled','sent') ORDER BY id`, [tenantId, conversationId]);
        const candidateOutboxIds = rems.rows.map((r) => r.outbox_event_id).filter((v): v is string => typeof v === "string");
        if (candidateOutboxIds.length) await client.query(`SELECT id FROM outbox_events WHERE tenant_id = $1 AND id = ANY($2::text[]) ORDER BY id FOR UPDATE`, [tenantId, candidateOutboxIds]);
        const candidateMessageIds = candidateOutboxIds.length ? await client.query<{ message_id: string }>(`SELECT message_id FROM outbox_events WHERE tenant_id = $1 AND id = ANY($2::text[]) AND message_id IS NOT NULL`, [tenantId, candidateOutboxIds]) : { rows: [] as { message_id: string }[] };
        const messageIds = candidateMessageIds.rows.map((r) => r.message_id);
        if (messageIds.length) await client.query(`SELECT id FROM messages WHERE tenant_id = $1 AND id = ANY($2::text[]) ORDER BY id FOR UPDATE`, [tenantId, messageIds]);
        if (rems.rows.length) await client.query(`SELECT id FROM reminder_jobs WHERE tenant_id = $1 AND conversation_id = $2 AND status NOT IN ('cancelled','sent') ORDER BY id FOR UPDATE`, [tenantId, conversationId]);
        const cancelledReminderIds: string[] = []; const cancelledOutboxIds: string[] = []; const alreadyAuthorizedMessageIds: string[] = [];
        const cancelOutboxIds: string[] = []; const cancelMessageIds: string[] = []; const suppressMessageIds: string[] = [];
        for (const rem of rems.rows) {
          if (!rem.outbox_event_id) { cancelledReminderIds.push(String(rem.id)); continue; }
          const out = await client.query<Record<string, unknown>>(`SELECT * FROM outbox_events WHERE tenant_id = $1 AND id = $2`, [tenantId, rem.outbox_event_id]);
          const evt = out.rows[0];
          const msgRes = evt?.message_id ? await client.query<Record<string, unknown>>(`SELECT * FROM messages WHERE tenant_id = $1 AND id = $2`, [tenantId, evt.message_id]) : { rows: [] as Record<string, unknown>[] };
          const msg = msgRes.rows[0];
          if (msg?.dispatch_authorized_at) { suppressMessageIds.push(String(msg.id)); alreadyAuthorizedMessageIds.push(String(msg.id)); continue; }
          cancelledReminderIds.push(String(rem.id));
          if (evt && evt.status !== "cancelled" && evt.status !== "sent") cancelOutboxIds.push(String(evt.id));
          if (msg) cancelMessageIds.push(String(msg.id));
        }
        // Rev 4 mutation order: outbox (5) -> message (6) -> reminder (7).
        if (cancelOutboxIds.length) {
          const out = await client.query<{ id: string }>(`UPDATE outbox_events SET status = 'cancelled', lease_owner = NULL, lease_expires_at = NULL, updated_at = clock_timestamp() WHERE tenant_id = $1 AND id = ANY($2::text[]) AND status NOT IN ('cancelled','sent') RETURNING id`, [tenantId, cancelOutboxIds]);
          cancelledOutboxIds.push(...out.rows.map((r) => r.id));
        }
        const allMessageIds = [...new Set([...cancelMessageIds, ...suppressMessageIds])];
        if (allMessageIds.length) await client.query(`UPDATE messages SET suppressed_by_control = TRUE, delivery_status = CASE WHEN id = ANY($3::text[]) THEN 'cancelled' ELSE delivery_status END, version = COALESCE(version,1) + 1 WHERE tenant_id = $1 AND id = ANY($2::text[])`, [tenantId, allMessageIds, cancelMessageIds]);
        if (cancelledReminderIds.length) await client.query(`UPDATE reminder_jobs SET status = 'cancelled', lease_owner = NULL, lease_expires_at = NULL, updated_at = clock_timestamp() WHERE tenant_id = $1 AND id = ANY($2::text[])`, [tenantId, cancelledReminderIds]);
        return { cancelledReminderIds, cancelledOutboxIds, alreadyAuthorizedMessageIds };
      },
      applyControlWithdrawalToOutbound: async ({ tenantId, conversationId }) => {
        const conv = await client.query(`SELECT 1 FROM conversations WHERE tenant_id = $1 AND id = $2`, [tenantId, conversationId]);
        if (!conv.rows[0]) throw new PersistenceInvariantError("Referenced conversation does not exist for tenant");
        await client.query(`SELECT id FROM outbox_events WHERE tenant_id = $1 AND conversation_id = $2 AND kind = 'outbound_message' ORDER BY id FOR UPDATE`, [tenantId, conversationId]);
        await client.query(`SELECT id FROM messages WHERE tenant_id = $1 AND conversation_id = $2 AND direction = 'outbound' ORDER BY id FOR UPDATE`, [tenantId, conversationId]);
        await client.query(`SELECT id FROM reminder_jobs WHERE tenant_id = $1 AND conversation_id = $2 AND status IN ('pending','in_flight','enqueued') ORDER BY id FOR UPDATE`, [tenantId, conversationId]);
        const messages = await client.query<Record<string, unknown>>(`SELECT * FROM messages WHERE tenant_id = $1 AND conversation_id = $2 AND direction = 'outbound' ORDER BY id`, [tenantId, conversationId]);
        const reminders = await client.query<Record<string, unknown>>(`SELECT * FROM reminder_jobs WHERE tenant_id = $1 AND conversation_id = $2 AND status IN ('pending','in_flight','enqueued') ORDER BY id`, [tenantId, conversationId]);
        const outboxByMessage = new Map<string, Record<string, unknown>>();
        for (const msg of messages.rows) {
          const out = await client.query<Record<string, unknown>>(`SELECT * FROM outbox_events WHERE tenant_id = $1 AND kind = 'outbound_message' AND message_id = $2`, [tenantId, msg.id]);
          if (out.rows[0]) outboxByMessage.set(String(msg.id), out.rows[0]);
        }
        const cancelledMessageIds: string[] = []; const cancelledOutboxIds: string[] = []; const cancelledReminderIds: string[] = []; const suppressedInFlightMessageIds: string[] = [];
        const unsentMessageIds: string[] = []; const dispatchedMessageIds: string[] = []; const unsentOutboxIds: string[] = [];
        for (const msg of messages.rows) {
          if (["accepted", "delivered", "read", "cancelled", "failed"].includes(String(msg.delivery_status))) continue;
          if (msg.dispatch_authorized_at) { dispatchedMessageIds.push(String(msg.id)); suppressedInFlightMessageIds.push(String(msg.id)); }
          else {
            unsentMessageIds.push(String(msg.id)); cancelledMessageIds.push(String(msg.id));
            const ob = outboxByMessage.get(String(msg.id));
            if (ob && ob.status !== "cancelled") unsentOutboxIds.push(String(ob.id));
          }
        }
        for (const rem of reminders.rows) {
          const linkedMsg = rem.outbox_event_id ? messages.rows.find((m) => outboxByMessage.get(String(m.id))?.id === rem.outbox_event_id) : undefined;
          if (!linkedMsg?.dispatch_authorized_at) cancelledReminderIds.push(String(rem.id));
        }
        // Rev 4 mutation order: outbox (5) -> message (6) -> reminder (7).
        if (unsentOutboxIds.length) {
          const out = await client.query<{ id: string }>(`UPDATE outbox_events SET status = 'cancelled', lease_owner = NULL, lease_expires_at = NULL, updated_at = clock_timestamp() WHERE tenant_id = $1 AND id = ANY($2::text[]) AND status <> 'cancelled' RETURNING id`, [tenantId, unsentOutboxIds]);
          cancelledOutboxIds.push(...out.rows.map((r) => r.id));
        }
        const allMessageIds = [...unsentMessageIds, ...dispatchedMessageIds];
        if (allMessageIds.length) await client.query(`UPDATE messages SET suppressed_by_control = TRUE, delivery_status = CASE WHEN id = ANY($3::text[]) THEN 'cancelled' ELSE delivery_status END, version = COALESCE(version,1) + 1 WHERE tenant_id = $1 AND id = ANY($2::text[])`, [tenantId, allMessageIds, unsentMessageIds]);
        if (cancelledReminderIds.length) await client.query(`UPDATE reminder_jobs SET status = 'cancelled', lease_owner = NULL, lease_expires_at = NULL, updated_at = clock_timestamp() WHERE tenant_id = $1 AND id = ANY($2::text[])`, [tenantId, cancelledReminderIds]);
        return { cancelledMessageIds, cancelledOutboxIds, cancelledReminderIds, suppressedInFlightMessageIds };
      },
    };
  }
}
