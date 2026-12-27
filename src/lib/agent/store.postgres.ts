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
  PersistenceInvariantError,
  PROVIDER_ACCOUNT_ID_RE,
  PROVIDER_NAME_RE,
  type ConfirmationStatus,
  type ConversationStore,
  type PendingConfirmationRecord,
  type PersistedConversation,
  type ProviderAccountBindingRecord,
  type StoreTx,
} from "./persistence-types";

const RETRYABLE_SQLSTATES = new Set(["40001", "40P01"]);
const MAX_TX_RETRIES = 3;

export interface PostgresStoreOptions {
  maxTxRetries?: number;
  retryDelayMs?: (attempt: number) => number;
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

  constructor(pool: Pool, options?: PostgresStoreOptions) {
    this.pool = pool;
    this.maxTxRetries = options?.maxTxRetries ?? MAX_TX_RETRIES;
    this.retryDelayMs = options?.retryDelayMs ?? ((attempt) => 10 * 2 ** attempt);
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
      // Remaining StoreTx methods — implemented in Stages 4B-B3 .. 4B-C
      // ---------------------------------------------------------------------
      insertInboxEvent: notImplemented("insertInboxEvent"),
      insertInboxEventV2: notImplemented("insertInboxEventV2"),
      listMessageIntegrityConflicts: notImplemented("listMessageIntegrityConflicts"),
      resolveMessageIntegrityConflict: notImplemented("resolveMessageIntegrityConflict"),
      listMessageIntegrityConflictAuditEvents: notImplemented("listMessageIntegrityConflictAuditEvents"),
      ingestInboundMessageWithControlAtomic: notImplemented("ingestInboundMessageWithControlAtomic"),
      claimInboxEvent: notImplemented("claimInboxEvent"),
      renewInboxEventClaim: notImplemented("renewInboxEventClaim"),
      completeInboxEventClaim: notImplemented("completeInboxEventClaim"),
      markInboxEventProcessed: notImplemented("markInboxEventProcessed"),
      loadInboxEvent: notImplemented("loadInboxEvent"),
      linkInboxEventToConversation: notImplemented("linkInboxEventToConversation"),
      appendMessage: notImplemented("appendMessage"),
      recordRefusalEvidence: notImplemented("recordRefusalEvidence"),
      getValidRefusalEvidence: notImplemented("getValidRefusalEvidence"),
      invalidateRefusalEvidence: notImplemented("invalidateRefusalEvidence"),
      createOperation: notImplemented("createOperation"),
      recordOperationAttempt: notImplemented("recordOperationAttempt"),
      updateOperationStatus: notImplemented("updateOperationStatus"),
      getOperation: notImplemented("getOperation"),
      getOperationAttempt: notImplemented("getOperationAttempt"),
      getOutboxById: notImplemented("getOutboxById"),
      listOperationsForConversation: notImplemented("listOperationsForConversation"),
      getOutboxForOperation: notImplemented("getOutboxForOperation"),
      createServiceabilityCheck: notImplemented("createServiceabilityCheck"),
      getServiceabilityCheck: notImplemented("getServiceabilityCheck"),
      createAuthorizationSnapshot: notImplemented("createAuthorizationSnapshot"),
      getAuthorizationSnapshot: notImplemented("getAuthorizationSnapshot"),
      createConfirmedOperationAtomic: notImplemented("createConfirmedOperationAtomic"),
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
      enqueueOutboxEvent: notImplemented("enqueueOutboxEvent"),
      claimNextOutboxEvent: notImplemented("claimNextOutboxEvent"),
      claimOutboxLeaseOnly: notImplemented("claimOutboxLeaseOnly"),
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
      completeOutboxEvent: notImplemented("completeOutboxEvent"),
      reserveReminderJob: notImplemented("reserveReminderJob"),
      cancelReminderForConversation: notImplemented("cancelReminderForConversation"),
      claimNextReminderJob: notImplemented("claimNextReminderJob"),
      completeReminderJob: notImplemented("completeReminderJob"),
      linkReminderToOutbox: notImplemented("linkReminderToOutbox"),
      appendTimelineEvent: notImplemented("appendTimelineEvent"),
      getMessageById: notImplemented("getMessageById"),
      getMessageByProviderId: notImplemented("getMessageByProviderId"),
      claimOutboundMessageLeaseOnly: notImplemented("claimOutboundMessageLeaseOnly"),
      authorizeOutboundAttemptAtomic: notImplemented("authorizeOutboundAttemptAtomic"),
      recordOutboundAttemptResult: notImplemented("recordOutboundAttemptResult"),
      markOutboundAttemptUncertainOnRecovery: notImplemented("markOutboundAttemptUncertainOnRecovery"),
      listOutboundAttempts: notImplemented("listOutboundAttempts"),
      recordDeliveryReceipt: notImplemented("recordDeliveryReceipt"),
      listUnmatchedDeliveryReceipts: notImplemented("listUnmatchedDeliveryReceipts"),
      listDeliveryReceiptConflicts: notImplemented("listDeliveryReceiptConflicts"),
      correlateAcceptedOutboundAttempt: notImplemented("correlateAcceptedOutboundAttempt"),
      cancelEligibleRemindersOnInboundReply: notImplemented("cancelEligibleRemindersOnInboundReply"),
      applyControlWithdrawalToOutbound: notImplemented("applyControlWithdrawalToOutbound"),
    };
  }
}
