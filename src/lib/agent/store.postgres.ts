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
 * Stage 4B-B1 implements ONLY `getTrustedNow()` and the 5 provider-account
 * binding methods. Remaining `StoreTx` methods throw `NotImplementedError`
 * until Stages 4B-B2 through 4B-C.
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
  evaluateExplicitRefusal,
  type ConfirmationStatus,
  type ConversationStore,
  type DeliveryReceiptConflictRecord,
  type DeliveryReceiptStatus,
  type InboxEventRecord,
  type MessageIntegrityConflictAuditEvent,
  type MessageIntegrityConflictRecord,
  type MessageRecord,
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

function toIsoOrNull(value: Date | string | null): string | null {
  return value === null ? null : toIso(value);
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

function notImplemented(method: string): () => Promise<never> {
  return async () => {
    throw new Error(`StoreTx.${method} is not yet implemented in Stage 4B-B1`);
  };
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
          // Rev 4 lock slot 5: outbox
          await client.query(
            `SELECT id FROM outbox_events
             WHERE tenant_id = $1 AND conversation_id = $2
             ORDER BY id
             FOR UPDATE`,
            [tenantId, conversationId]
          );
          // Rev 4 lock slot 6: message (existing outbound rows subject to cancellation/suppression)
          await client.query(
            `SELECT id FROM messages
             WHERE tenant_id = $1 AND conversation_id = $2 AND direction = 'outbound'
             ORDER BY id
             FOR UPDATE`,
            [tenantId, conversationId]
          );
        }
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

        // Cancel eligible unsent reminders
        const remRes = await client.query<{ id: string }>(
          `UPDATE reminder_jobs
           SET status = 'cancelled', lease_owner = NULL, lease_expires_at = NULL, updated_at = clock_timestamp()
           WHERE tenant_id = $1 AND conversation_id = $2
             AND status NOT IN ('cancelled', 'sent')
           RETURNING id`,
          [tenantId, conversationId]
        );
        const cancelledReminderIds = remRes.rows.map((r) => r.id);

        const cancelledOutboundMessageIds: string[] = [];
        const suppressedInFlightMessageIds: string[] = [];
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

          // Withdraw undispatched TMS operations & suppress dispatched ones
          await client.query(
            `UPDATE operations
             SET status = 'cancelled', updated_at = clock_timestamp()
             WHERE tenant_id = $1 AND conversation_id = $2
               AND action <> 'opt_out'
               AND first_dispatch_intent_at IS NULL
               AND status IN ('pending', 'in_flight')`,
            [tenantId, conversationId]
          );
          await client.query(
            `UPDATE operations
             SET status = 'unknown', suppressed_by_withdrawal = TRUE,
                 disposition = 'needs_review', next_action_at = NULL,
                 updated_at = clock_timestamp()
             WHERE tenant_id = $1 AND conversation_id = $2
               AND action <> 'opt_out'
               AND first_dispatch_intent_at IS NOT NULL`,
            [tenantId, conversationId]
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
                 ON CONFLICT (tenant_id, shipment_id) WHERE action = 'opt_out' DO NOTHING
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
             source_event_id, initiated_by, canonical_schema_version,
             normalized_payload_hash, conversation_version, expires_at
           ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
           RETURNING *`,
          [
            rec.id,
            rec.tenant_id,
            rec.conversation_id,
            rec.ndr_id,
            rec.shipment_id,
            rec.action,
            rec.status,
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
          const row = res.rows[0];
          return {
            ...row,
            created_at: toIso(row.created_at as string | Date),
            updated_at: toIso(row.updated_at as string | Date),
            first_dispatch_intent_at: toIsoOrNull(row.first_dispatch_intent_at as string | Date | null),
            next_action_at: toIsoOrNull(row.next_action_at as string | Date | null),
          } as unknown as Awaited<ReturnType<StoreTx["createOperation"]>>;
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
        return {
          ...row,
          created_at: toIso(row.created_at as string | Date),
          updated_at: toIso(row.updated_at as string | Date),
          first_dispatch_intent_at: toIsoOrNull(row.first_dispatch_intent_at as string | Date | null),
          next_action_at: toIsoOrNull(row.next_action_at as string | Date | null),
        } as unknown as Awaited<ReturnType<StoreTx["getOperation"]>>;
      },

      listOperationsForConversation: async (tenantId, conversationId) => {
        const res = await client.query<Record<string, unknown>>(
          `SELECT * FROM operations
           WHERE tenant_id = $1 AND conversation_id = $2
           ORDER BY created_at ASC, id ASC`,
          [tenantId, conversationId]
        );
        return res.rows.map((row) => ({
          ...row,
          created_at: toIso(row.created_at as string | Date),
          updated_at: toIso(row.updated_at as string | Date),
          first_dispatch_intent_at: toIsoOrNull(row.first_dispatch_intent_at as string | Date | null),
          next_action_at: toIsoOrNull(row.next_action_at as string | Date | null),
        })) as unknown as Awaited<ReturnType<StoreTx["listOperationsForConversation"]>>;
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
        const res = await client.query<Record<string, unknown>>(
          `UPDATE operations
           SET status = $3,
               tms_verified = $4,
               last_error_code = $5,
               disposition = COALESCE($6, disposition),
               next_action_at = $7,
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
            nextActionAt ?? null,
          ]
        );
        const row = res.rows[0];
        if (!row) {
          throw new PersistenceInvariantError("Operation not found for tenant");
        }
        return {
          ...row,
          created_at: toIso(row.created_at as string | Date),
          updated_at: toIso(row.updated_at as string | Date),
          first_dispatch_intent_at: toIsoOrNull(row.first_dispatch_intent_at as string | Date | null),
          next_action_at: toIsoOrNull(row.next_action_at as string | Date | null),
        } as unknown as Awaited<ReturnType<StoreTx["updateOperationStatus"]>>;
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
        if (auth.expires_at) {
          const clockRes = await client.query<{ now: Date }>(`SELECT clock_timestamp() AS now`);
          const nowMs = new Date(clockRes.rows[0].now).getTime();
          if (new Date(auth.expires_at as string | Date).getTime() <= nowMs) {
            throw new PersistenceInvariantError("Authorization snapshot has expired");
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
          operation: {
            ...opRow,
            created_at: toIso(opRow.created_at as string | Date),
            updated_at: toIso(opRow.updated_at as string | Date),
            first_dispatch_intent_at: toIsoOrNull(opRow.first_dispatch_intent_at as string | Date | null),
            next_action_at: toIsoOrNull(opRow.next_action_at as string | Date | null),
          },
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

      claimOutboxLeaseOnly: async ({ tenantId, workerId, leaseDurationMs }) => {
        const candRes = await client.query<Record<string, unknown>>(
          `SELECT * FROM outbox_events
           WHERE tenant_id = $1
             AND kind = 'tms_operation'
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
      recordOperationAttempt: notImplemented("recordOperationAttempt"),
      getOperationAttempt: notImplemented("getOperationAttempt"),
      handleStopForOperations: notImplemented("handleStopForOperations"),
      handleHumanTakeoverForOperations: notImplemented("handleHumanTakeoverForOperations"),
      createOperationAttempt: notImplemented("createOperationAttempt"),
      recordAttemptDispatchIntent: notImplemented("recordAttemptDispatchIntent"),
      completeOperationAttempt: notImplemented("completeOperationAttempt"),
      listOperationAttempts: notImplemented("listOperationAttempts"),
      listOperationAttemptEvents: notImplemented("listOperationAttemptEvents"),
      applyRateLimitDeferral: notImplemented("applyRateLimitDeferral"),
      recoverBlockedOperation: notImplemented("recoverBlockedOperation"),
      retryUnknownOperation: notImplemented("retryUnknownOperation"),
      recordAttemptExternalResult: notImplemented("recordAttemptExternalResult"),
      getAttemptExternalResult: notImplemented("getAttemptExternalResult"),
      listUnresolvedExternalResultConflicts: notImplemented("listUnresolvedExternalResultConflicts"),
      recordExternalResultConflictResolution: notImplemented("recordExternalResultConflictResolution"),
      enqueueReconciliationJob: notImplemented("enqueueReconciliationJob"),
      claimReconciliationLeaseOnly: notImplemented("claimReconciliationLeaseOnly"),
      getReconciliationJob: notImplemented("getReconciliationJob"),
      getReconciliationJobForOperation: notImplemented("getReconciliationJobForOperation"),
      recordReadBackStart: notImplemented("recordReadBackStart"),
      appendReadBackObservation: notImplemented("appendReadBackObservation"),
      listReadBackObservations: notImplemented("listReadBackObservations"),
      applyReconciliationResult: notImplemented("applyReconciliationResult"),
      reserveReminderJob: notImplemented("reserveReminderJob"),
      cancelReminderForConversation: notImplemented("cancelReminderForConversation"),
      claimNextReminderJob: notImplemented("claimNextReminderJob"),
      completeReminderJob: notImplemented("completeReminderJob"),
      linkReminderToOutbox: notImplemented("linkReminderToOutbox"),
      appendTimelineEvent: notImplemented("appendTimelineEvent"),
      claimOutboundMessageLeaseOnly: notImplemented("claimOutboundMessageLeaseOnly"),
      authorizeOutboundAttemptAtomic: notImplemented("authorizeOutboundAttemptAtomic"),
      recordOutboundAttemptResult: notImplemented("recordOutboundAttemptResult"),
      markOutboundAttemptUncertainOnRecovery: notImplemented("markOutboundAttemptUncertainOnRecovery"),
      listOutboundAttempts: notImplemented("listOutboundAttempts"),
      correlateAcceptedOutboundAttempt: notImplemented("correlateAcceptedOutboundAttempt"),
      cancelEligibleRemindersOnInboundReply: notImplemented("cancelEligibleRemindersOnInboundReply"),
      applyControlWithdrawalToOutbound: notImplemented("applyControlWithdrawalToOutbound"),
    };
  }
}
