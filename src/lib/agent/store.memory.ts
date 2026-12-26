/**
 * TEST-ONLY in-memory implementation of `ConversationStore`.
 *
 * Mirrors the PostgreSQL contract invariants (tenant scoping, canonical dedupe,
 * single active confirmation, optimistic locking, lease fencing, reminder-to-outbox
 * rules, and event-specific timeline Zod validation).
 *
 * Do NOT use in production: process memory provides no durability or
 * multi-process transaction isolation.
 */

import {
  ConcurrencyConflictError,
  ConversationRoutingConflictError,
  PayloadIntegrityConflictError,
  PersistenceInvariantError,
  TimelinePayloadSchemas,
  evaluateExplicitRefusal,
  type ConversationStore,
  type InboxClaimCompletionStatus,
  type InboxEventRecord,
  type InsertInboxEventInput,
  type LeaseClaim,
  type MessageRecord,
  type OperationRecord,
  type OperationStatus,
  type OutboxEventRecord,
  type OutboxStatus,
  type PendingConfirmationRecord,
  type PersistedConversation,
  type RefusalEvidenceRecord,
  type ReminderJobRecord,
  type ReminderJobStatus,
  type StoreTx,
  type TimelineEventRecord,
  type TimelineEventType,
} from "./persistence-types";

function clone<T>(value: T): T {
  return structuredClone(value);
}

export class InMemoryConversationStore implements ConversationStore {
  private conversations = new Map<string, PersistedConversation>();
  private inbox = new Map<string, InboxEventRecord>();
  private messages = new Map<string, MessageRecord>();
  private confirmations = new Map<string, PendingConfirmationRecord>();
  private refusalEvidence = new Map<string, RefusalEvidenceRecord>();
  private operations = new Map<string, OperationRecord>();
  private outbox = new Map<string, OutboxEventRecord>();
  private reminders = new Map<string, ReminderJobRecord>();
  private timeline: TimelineEventRecord[] = [];
  private txChain: Promise<void> = Promise.resolve();
  private nowFn: () => Date;
  private decryptPayload: (encrypted: string) => string;

  constructor(options?: {
    now?: () => Date;
    decryptPayload?: (encrypted: string) => string;
  }) {
    this.nowFn = options?.now ?? (() => new Date());
    this.decryptPayload = options?.decryptPayload ?? ((s) => s);
  }

  async withTransaction<T>(fn: (tx: StoreTx) => Promise<T>): Promise<T> {
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const prev = this.txChain;
    this.txChain = prev.then(() => gate);
    await prev;

    const snap = {
      conversations: clone(this.conversations),
      inbox: clone(this.inbox),
      messages: clone(this.messages),
      confirmations: clone(this.confirmations),
      refusalEvidence: clone(this.refusalEvidence),
      operations: clone(this.operations),
      outbox: clone(this.outbox),
      reminders: clone(this.reminders),
      timeline: clone(this.timeline),
    };
    const tx = this.createTx();
    try {
      return await fn(tx);
    } catch (err) {
      this.conversations = snap.conversations;
      this.inbox = snap.inbox;
      this.messages = snap.messages;
      this.confirmations = snap.confirmations;
      this.refusalEvidence = snap.refusalEvidence;
      this.operations = snap.operations;
      this.outbox = snap.outbox;
      this.reminders = snap.reminders;
      this.timeline = snap.timeline;
      throw err;
    } finally {
      release();
    }
  }

  private createTx(): StoreTx {
    const nowIso = () => this.nowFn().toISOString();

    const assertConversationForTenant = (
      tenantId: string,
      conversationId: string
    ) => {
      const conv = this.conversations.get(conversationId);
      if (!conv || conv.tenant_id !== tenantId) {
        throw new PersistenceInvariantError(
          "Referenced conversation does not exist for tenant"
        );
      }
    };

    const assertUniqueId = (map: Map<string, unknown>, id: string, label: string) => {
      if (map.has(id)) {
        throw new PersistenceInvariantError(`Duplicate ${label} id: ${id}`);
      }
    };

    const ALLOWED_OP_TRANSITIONS: Record<OperationStatus, Set<OperationStatus>> = {
      pending: new Set(["in_flight", "skipped", "failed"]),
      in_flight: new Set(["succeeded", "failed", "unknown"]),
      unknown: new Set(["succeeded", "failed", "in_flight"]),
      succeeded: new Set([]),
      failed: new Set([]),
      skipped: new Set([]),
    };

    const ALLOWED_OUTBOX_COMPLETIONS: Record<
      OutboxEventRecord["kind"],
      Set<OutboxStatus>
    > = {
      outbound_message: new Set([
        "sent",
        "failed",
        "unknown",
        "dead_letter",
        "cancelled",
      ]),
      tms_operation: new Set([
        "dispatched",
        "failed",
        "unknown",
        "dead_letter",
        "cancelled",
      ]),
    };

    const ALLOWED_REMINDER_COMPLETIONS = new Set<ReminderJobStatus>([
      "enqueued",
      "sent",
      "cancelled",
      "unknown",
      "failed",
      "dead_letter",
    ]);

    const assertOpInvariant = (status: OperationStatus, tmsVerified: boolean) => {
      if (status === "succeeded" && !tmsVerified) {
        throw new PersistenceInvariantError("succeeded requires tms_verified=true");
      }
      if (status !== "succeeded" && tmsVerified) {
        throw new PersistenceInvariantError(`${status} cannot have tms_verified=true`);
      }
    };

    return {
      insertInboxEvent: async (event: InsertInboxEventInput) => {
        if (event.conversation_id !== null) {
          assertConversationForTenant(event.tenant_id, event.conversation_id);
        }
        const maxAttempts = event.max_processing_attempts ?? 3;
        if (!Number.isInteger(maxAttempts) || maxAttempts <= 0) {
          throw new PersistenceInvariantError(
            "max_processing_attempts must be a positive integer"
          );
        }
        const dedupeKey = `${event.tenant_id}|${event.event_type}|${event.canonical_event_id}`;
        for (const existing of this.inbox.values()) {
          if (
            `${existing.tenant_id}|${existing.event_type}|${existing.canonical_event_id}` ===
            dedupeKey
          ) {
            if (existing.payload_hash !== event.payload_hash) {
              throw new PayloadIntegrityConflictError();
            }
            if (
              event.event_type === "customer_message" &&
              existing.conversation_id !== event.conversation_id
            ) {
              throw new ConversationRoutingConflictError();
            }
            return { inserted: false, record: clone(existing) };
          }
        }
        assertUniqueId(this.inbox, event.id, "inbox_event");
        const record: InboxEventRecord = {
          ...clone(event),
          // Authoritative ingestion timestamp owned by the persistence layer.
          received_at: nowIso(),
          processed_at: null,
          processing_status: "received",
          processing_owner: null,
          processing_token: 0,
          processing_lease_expires_at: null,
          processing_attempts: 0,
          max_processing_attempts: maxAttempts,
          last_error_code: null,
          next_retry_at: null,
        };
        this.inbox.set(record.id, record);
        return { inserted: true, record: clone(record) };
      },

      loadInboxEvent: async (tenantId, inboxEventId) => {
        const evt = this.inbox.get(inboxEventId);
        if (!evt || evt.tenant_id !== tenantId) return null;
        return clone(evt);
      },

      claimInboxEvent: async ({
        tenantId,
        inboxEventId,
        workerId,
        leaseDurationMs,
      }) => {
        if (!Number.isFinite(leaseDurationMs) || leaseDurationMs <= 0) {
          throw new PersistenceInvariantError(
            "leaseDurationMs must be a positive finite number"
          );
        }
        const evt = this.inbox.get(inboxEventId);
        if (!evt || evt.tenant_id !== tenantId) {
          throw new PersistenceInvariantError(
            "Inbox event not found for tenant"
          );
        }
        const trustedNowMs = this.nowFn().getTime();
        const trustedNowIso = new Date(trustedNowMs).toISOString();

        const isReceived = evt.processing_status === "received";
        const isRetryDue =
          evt.processing_status === "retryable_failure" &&
          (evt.next_retry_at === null ||
            Date.parse(evt.next_retry_at) <= trustedNowMs);
        const isExpiredLease =
          evt.processing_status === "processing" &&
          evt.processing_lease_expires_at !== null &&
          Date.parse(evt.processing_lease_expires_at) <= trustedNowMs;

        if (!isReceived && !isRetryDue && !isExpiredLease) {
          return null;
        }

        // Enforce durable per-conversation serialization: refuse to claim if
        // another inbox event for the same conversation holds a valid lease.
        if (evt.conversation_id !== null) {
          for (const other of this.inbox.values()) {
            if (other.id === evt.id) continue;
            if (
              other.tenant_id === tenantId &&
              other.conversation_id === evt.conversation_id &&
              other.processing_status === "processing" &&
              other.processing_lease_expires_at !== null &&
              Date.parse(other.processing_lease_expires_at) > trustedNowMs
            ) {
              return null;
            }
          }
        }

        if (evt.processing_attempts >= evt.max_processing_attempts) {
          evt.processing_status = "failed";
          evt.processing_owner = null;
          evt.processing_lease_expires_at = null;
          evt.next_retry_at = null;
          evt.last_error_code = evt.last_error_code ?? "max_attempts_exceeded";
          return null;
        }

        evt.processing_status = "processing";
        evt.processing_owner = workerId;
        evt.processing_token += 1;
        evt.processing_attempts += 1;
        evt.processing_lease_expires_at = new Date(
          trustedNowMs + leaseDurationMs
        ).toISOString();
        evt.next_retry_at = null;
        // Preserve previous last_error_code until completed or overwritten
        if (isReceived) {
          evt.last_error_code = null;
        }
        // Keep processed_at null while in flight
        if (!evt.processed_at) {
          evt.processed_at = null;
        }
        void trustedNowIso;
        return clone(evt);
      },

      renewInboxEventClaim: async ({
        tenantId,
        inboxEventId,
        claim,
        leaseDurationMs,
      }) => {
        if (!Number.isFinite(leaseDurationMs) || leaseDurationMs <= 0) {
          throw new PersistenceInvariantError(
            "leaseDurationMs must be a positive finite number"
          );
        }
        const evt = this.inbox.get(inboxEventId);
        if (!evt || evt.tenant_id !== tenantId) return false;
        if (evt.processing_status !== "processing") return false;
        if (evt.processing_owner !== claim.workerId) return false;
        if (evt.processing_token !== claim.leaseToken) return false;

        const trustedNowMs = this.nowFn().getTime();
        if (
          !evt.processing_lease_expires_at ||
          Date.parse(evt.processing_lease_expires_at) <= trustedNowMs
        ) {
          return false;
        }
        evt.processing_lease_expires_at = new Date(
          trustedNowMs + leaseDurationMs
        ).toISOString();
        return true;
      },

      completeInboxEventClaim: async ({
        tenantId,
        inboxEventId,
        claim,
        newStatus,
        errorCode,
        nextRetryAt,
      }: {
        tenantId: string;
        inboxEventId: string;
        claim: LeaseClaim;
        newStatus: InboxClaimCompletionStatus;
        errorCode?: string | null;
        nextRetryAt?: string | null;
      }) => {
        const evt = this.inbox.get(inboxEventId);
        if (!evt || evt.tenant_id !== tenantId) return false;
        if (evt.processing_status !== "processing") return false;
        if (evt.processing_owner !== claim.workerId) return false;
        if (evt.processing_token !== claim.leaseToken) return false;

        const trustedNowMs = this.nowFn().getTime();
        const trustedNowIso = new Date(trustedNowMs).toISOString();
        if (
          !evt.processing_lease_expires_at ||
          Date.parse(evt.processing_lease_expires_at) <= trustedNowMs
        ) {
          return false;
        }

        evt.processing_owner = null;
        evt.processing_lease_expires_at = null;
        evt.last_error_code = errorCode ?? null;

        if (
          newStatus === "retryable_failure" &&
          evt.processing_attempts >= evt.max_processing_attempts
        ) {
          evt.processing_status = "failed";
          evt.next_retry_at = null;
        } else {
          evt.processing_status = newStatus;
          if (newStatus === "processed") {
            if (evt.processed_at === null) {
              evt.processed_at = trustedNowIso;
            }
            evt.next_retry_at = null;
          } else if (newStatus === "retryable_failure") {
            evt.next_retry_at = nextRetryAt ?? trustedNowIso;
          } else {
            evt.next_retry_at = null;
          }
        }
        return true;
      },

      markInboxEventProcessed: async ({ tenantId, inboxEventId }) => {
        const evt = this.inbox.get(inboxEventId);
        if (!evt || evt.tenant_id !== tenantId) {
          throw new PersistenceInvariantError(
            "Inbox event not found for tenant"
          );
        }
        // Idempotent: preserve original processed_at if already processed.
        if (evt.processed_at === null) {
          evt.processed_at = nowIso();
        }
        evt.processing_status = "processed";
        evt.processing_owner = null;
        evt.processing_lease_expires_at = null;
        evt.next_retry_at = null;
        return clone(evt);
      },

      linkInboxEventToConversation: async ({
        tenantId,
        inboxEventId,
        conversationId,
      }) => {
        const evt = this.inbox.get(inboxEventId);
        if (!evt || evt.tenant_id !== tenantId) {
          throw new PersistenceInvariantError("Inbox event not found for tenant");
        }
        assertConversationForTenant(tenantId, conversationId);
        if (
          evt.conversation_id !== null &&
          evt.conversation_id !== conversationId
        ) {
          throw new PersistenceInvariantError(
            "Inbox event is already linked to a different conversation"
          );
        }
        evt.conversation_id = conversationId;
        return clone(evt);
      },

      createConversation: async (conv) => {
        assertUniqueId(this.conversations, conv.id, "conversation");
        for (const existing of this.conversations.values()) {
          if (
            existing.tenant_id === conv.tenant_id &&
            existing.ndr_id === conv.ndr_id
          ) {
            throw new PersistenceInvariantError("Duplicate (tenant_id, ndr_id)");
          }
        }
        const ts = nowIso();
        const record: PersistedConversation = {
          ...clone(conv),
          version: 1,
          created_at: ts,
          updated_at: ts,
        };
        this.conversations.set(record.id, record);
        return clone(record);
      },

      loadConversation: async (tenantId, conversationId) => {
        const conv = this.conversations.get(conversationId);
        if (!conv || conv.tenant_id !== tenantId) return null;
        return clone(conv);
      },

      saveConversation: async (conv, expectedVersion) => {
        const current = this.conversations.get(conv.id);
        if (!current || current.tenant_id !== conv.tenant_id) {
          throw new PersistenceInvariantError("Conversation not found for tenant");
        }
        if (current.version !== expectedVersion) {
          throw new ConcurrencyConflictError();
        }
        const updated: PersistedConversation = {
          ...clone(conv),
          version: current.version + 1,
          updated_at: nowIso(),
        };
        this.conversations.set(updated.id, updated);
        return clone(updated);
      },

      appendMessage: async (msg) => {
        assertConversationForTenant(msg.tenant_id, msg.conversation_id);
        assertUniqueId(this.messages, msg.id, "message");
        for (const existing of this.messages.values()) {
          if (
            existing.tenant_id === msg.tenant_id &&
            existing.direction === msg.direction &&
            existing.provider_message_id === msg.provider_message_id
          ) {
            if (existing.conversation_id !== msg.conversation_id) {
              throw new ConversationRoutingConflictError();
            }
            return { inserted: false, record: clone(existing) };
          }
        }
        const record: MessageRecord = { ...clone(msg), created_at: nowIso() };
        this.messages.set(record.id, record);
        return { inserted: true, record: clone(record) };
      },

      createPendingConfirmation: async (rec) => {
        assertConversationForTenant(rec.tenant_id, rec.conversation_id);
        assertUniqueId(this.confirmations, rec.id, "pending_confirmation");
        if (rec.status === "active") {
          for (const existing of this.confirmations.values()) {
            if (
              existing.tenant_id === rec.tenant_id &&
              existing.conversation_id === rec.conversation_id &&
              existing.status === "active"
            ) {
              throw new PersistenceInvariantError(
                "Only one active confirmation allowed per conversation"
              );
            }
          }
        }
        const record: PendingConfirmationRecord = {
          ...clone(rec),
          created_at: nowIso(),
        };
        this.confirmations.set(record.id, record);
        return clone(record);
      },

      getActiveConfirmation: async (tenantId, conversationId) => {
        const nowMs = this.nowFn().getTime();
        for (const c of this.confirmations.values()) {
          if (
            c.tenant_id === tenantId &&
            c.conversation_id === conversationId &&
            c.status === "active"
          ) {
            if (Date.parse(c.expires_at) <= nowMs) {
              c.status = "expired";
              return null;
            }
            return clone(c);
          }
        }
        return null;
      },

      invalidateActiveConfirmations: async (tenantId, conversationId) => {
        let count = 0;
        for (const c of this.confirmations.values()) {
          if (
            c.tenant_id === tenantId &&
            c.conversation_id === conversationId &&
            c.status === "active"
          ) {
            c.status = "invalidated";
            count += 1;
          }
        }
        return count;
      },

      confirmPendingConfirmation: async (params) => {
        const trustedNowMs = this.nowFn().getTime();
        for (const c of this.confirmations.values()) {
          if (
            c.tenant_id === params.tenantId &&
            c.conversation_id === params.conversationId &&
            c.generation === params.generation &&
            c.action === params.action &&
            c.status === "active"
          ) {
            if (Date.parse(c.expires_at) <= trustedNowMs) {
              c.status = "expired";
              return null;
            }
            c.status = "confirmed";
            return clone(c);
          }
        }
        return null;
      },

      recordRefusalEvidence: async (rec) => {
        assertConversationForTenant(rec.tenant_id, rec.conversation_id);
        assertUniqueId(this.refusalEvidence, rec.id, "refusal_evidence");
        const conv = this.conversations.get(rec.conversation_id);
        if (!conv || conv.reason_code !== "CUSTOMER_REFUSED") {
          throw new PersistenceInvariantError(
            "Refusal evidence is only valid for CUSTOMER_REFUSED conversations"
          );
        }
        const sourceEvt = this.inbox.get(rec.source_inbox_event_id);
        if (
          !sourceEvt ||
          sourceEvt.tenant_id !== rec.tenant_id ||
          sourceEvt.conversation_id !== rec.conversation_id ||
          sourceEvt.event_type !== "customer_message"
        ) {
          throw new PersistenceInvariantError(
            "Refusal evidence source_inbox_event_id must be a customer_message in the same tenant and conversation"
          );
        }
        // Obtain the ACTUAL inbound message text from the source inbox event
        // via the trusted decryption boundary — never accept caller-supplied text.
        const actualMessageText = this.decryptPayload(
          sourceEvt.event_payload_encrypted
        );
        const evaluation = evaluateExplicitRefusal(actualMessageText);
        if (!evaluation.explicitRefusal) {
          throw new PersistenceInvariantError(
            "Inbound customer message did not pass deterministic explicit refusal validation"
          );
        }
        let foundRtoConfirmation = false;
        for (const c of this.confirmations.values()) {
          if (
            c.tenant_id === rec.tenant_id &&
            c.conversation_id === rec.conversation_id &&
            c.generation === rec.confirmation_generation
          ) {
            if (c.status !== "active" || c.action !== "rto") {
              throw new PersistenceInvariantError(
                "Refusal evidence requires an active confirmation with action 'rto'"
              );
            }
            foundRtoConfirmation = true;
            break;
          }
        }
        if (!foundRtoConfirmation) {
          throw new PersistenceInvariantError(
            "Referenced RTO confirmation does not exist for tenant and conversation"
          );
        }
        // Enforce at most one authoritative refusal-evidence record per generation.
        for (const existing of this.refusalEvidence.values()) {
          if (
            existing.tenant_id === rec.tenant_id &&
            existing.conversation_id === rec.conversation_id &&
            existing.confirmation_generation === rec.confirmation_generation
          ) {
            throw new PersistenceInvariantError(
              "Conflicting or duplicate refusal evidence for this confirmation generation"
            );
          }
        }
        const record: RefusalEvidenceRecord = {
          id: rec.id,
          tenant_id: rec.tenant_id,
          conversation_id: rec.conversation_id,
          confirmation_generation: rec.confirmation_generation,
          source_inbox_event_id: rec.source_inbox_event_id,
          validation_rule_id: evaluation.ruleId,
          explicit_refusal: true,
          status: "valid",
          created_at: nowIso(),
        };
        this.refusalEvidence.set(record.id, record);
        return clone(record);
      },

      getValidRefusalEvidence: async (
        tenantId,
        conversationId,
        confirmationGeneration
      ) => {
        for (const ev of this.refusalEvidence.values()) {
          if (
            ev.tenant_id === tenantId &&
            ev.conversation_id === conversationId &&
            ev.confirmation_generation === confirmationGeneration &&
            ev.status === "valid"
          ) {
            return clone(ev);
          }
        }
        return null;
      },

      invalidateRefusalEvidence: async (tenantId, conversationId) => {
        let count = 0;
        for (const ev of this.refusalEvidence.values()) {
          if (
            ev.tenant_id === tenantId &&
            ev.conversation_id === conversationId &&
            ev.status === "valid"
          ) {
            ev.status = "invalidated";
            count += 1;
          }
        }
        return count;
      },

      createOperation: async (op) => {
        assertConversationForTenant(op.tenant_id, op.conversation_id);
        assertUniqueId(this.operations, op.id, "operation");
        assertOpInvariant(op.status, op.tms_verified);
        for (const existing of this.operations.values()) {
          if (existing.idempotency_key === op.idempotency_key) {
            throw new PersistenceInvariantError("Duplicate idempotency_key");
          }
        }
        const ts = nowIso();
        const record: OperationRecord = {
          ...clone(op),
          created_at: ts,
          updated_at: ts,
        };
        this.operations.set(record.id, record);
        return clone(record);
      },

      recordOperationAttempt: async ({ tenantId, operationId, errorCode }) => {
        const op = this.operations.get(operationId);
        if (!op || op.tenant_id !== tenantId) {
          throw new PersistenceInvariantError("Operation not found for tenant");
        }
        if (
          op.status === "succeeded" ||
          op.status === "failed" ||
          op.status === "skipped"
        ) {
          throw new PersistenceInvariantError(
            `Cannot record attempt on terminal operation status: ${op.status}`
          );
        }
        op.attempts += 1;
        if (errorCode !== undefined) {
          op.last_error_code = errorCode;
        }
        op.updated_at = nowIso();
        return clone(op);
      },

      updateOperationStatus: async ({
        tenantId,
        operationId,
        status,
        tmsVerified,
        errorCode,
      }: {
        tenantId: string;
        operationId: string;
        status: OperationStatus;
        tmsVerified: boolean;
        errorCode?: string | null;
      }) => {
        const op = this.operations.get(operationId);
        if (!op || op.tenant_id !== tenantId) {
          throw new PersistenceInvariantError("Operation not found for tenant");
        }
        assertOpInvariant(status, tmsVerified);
        if (!ALLOWED_OP_TRANSITIONS[op.status].has(status)) {
          throw new PersistenceInvariantError(
            `Invalid operation transition: ${op.status} -> ${status}`
          );
        }
        op.status = status;
        op.tms_verified = tmsVerified;
        op.last_error_code = errorCode ?? null;
        op.updated_at = nowIso();
        return clone(op);
      },

      enqueueOutboxEvent: async (evt) => {
        assertConversationForTenant(evt.tenant_id, evt.conversation_id);
        assertUniqueId(this.outbox, evt.id, "outbox_event");
        if (evt.kind === "tms_operation") {
          if (!evt.operation_id) {
            throw new PersistenceInvariantError(
              "tms_operation requires operation_id"
            );
          }
          if (evt.message_id !== null) {
            throw new PersistenceInvariantError(
              "tms_operation must not reference message_id"
            );
          }
          const op = this.operations.get(evt.operation_id);
          if (
            !op ||
            op.tenant_id !== evt.tenant_id ||
            op.conversation_id !== evt.conversation_id
          ) {
            throw new PersistenceInvariantError(
              "Outbox operation_id must reference an existing operation in the same tenant and conversation"
            );
          }
        }
        if (evt.kind === "outbound_message") {
          if (!evt.message_id) {
            throw new PersistenceInvariantError(
              "outbound_message requires message_id"
            );
          }
          if (evt.operation_id !== null) {
            throw new PersistenceInvariantError(
              "outbound_message must not reference operation_id"
            );
          }
          const msg = this.messages.get(evt.message_id);
          if (
            !msg ||
            msg.tenant_id !== evt.tenant_id ||
            msg.conversation_id !== evt.conversation_id
          ) {
            throw new PersistenceInvariantError(
              "Outbox message_id must reference an existing message in the same tenant and conversation"
            );
          }
        }
        if (evt.operation_id) {
          for (const existing of this.outbox.values()) {
            if (
              existing.tenant_id === evt.tenant_id &&
              existing.operation_id === evt.operation_id
            ) {
              throw new PersistenceInvariantError(
                "Only one outbox event allowed per operation"
              );
            }
          }
        }
        const ts = nowIso();
        const record: OutboxEventRecord = {
          ...clone(evt),
          attempts: 0,
          lease_owner: null,
          lease_token: 0,
          lease_expires_at: null,
          created_at: ts,
          updated_at: ts,
        };
        this.outbox.set(record.id, record);
        return clone(record);
      },

      claimNextOutboxEvent: async ({
        tenantId,
        workerId,
        leaseDurationMs,
      }) => {
        if (!Number.isFinite(leaseDurationMs) || leaseDurationMs <= 0) {
          throw new PersistenceInvariantError(
            "leaseDurationMs must be a positive finite number"
          );
        }
        const nowMs = this.nowFn().getTime();
        const nowStr = new Date(nowMs).toISOString();
        for (const evt of this.outbox.values()) {
          if (evt.tenant_id !== tenantId) continue;
          const isPendingDue =
            evt.status === "pending" && Date.parse(evt.next_run_at) <= nowMs;
          const isExpiredLease =
            evt.status === "in_flight" &&
            evt.lease_expires_at !== null &&
            Date.parse(evt.lease_expires_at) <= nowMs;

          if (!isPendingDue && !isExpiredLease) continue;

          // Never auto-resend an expired non-idempotent outbound message.
          if (
            isExpiredLease &&
            evt.kind === "outbound_message" &&
            !evt.provider_idempotent
          ) {
            evt.status = "unknown";
            evt.lease_owner = null;
            evt.lease_expires_at = null;
            evt.updated_at = nowStr;
            continue;
          }

          if (evt.attempts >= evt.max_attempts) {
            evt.status = "dead_letter";
            evt.lease_owner = null;
            evt.lease_expires_at = null;
            evt.updated_at = nowStr;
            continue;
          }

          evt.status = "in_flight";
          evt.attempts += 1;
          evt.lease_owner = workerId;
          evt.lease_token += 1;
          evt.lease_expires_at = new Date(nowMs + leaseDurationMs).toISOString();
          evt.updated_at = nowStr;
          return clone(evt);
        }
        return null;
      },

      completeOutboxEvent: async ({
        tenantId,
        outboxId,
        claim,
        newStatus,
        errorCode,
      }: {
        tenantId: string;
        outboxId: string;
        claim: LeaseClaim;
        newStatus: OutboxStatus;
        errorCode?: string | null;
      }) => {
        const evt = this.outbox.get(outboxId);
        if (!evt || evt.tenant_id !== tenantId) return false;
        if (evt.status !== "in_flight") return false;
        if (evt.lease_owner !== claim.workerId) return false;
        if (evt.lease_token !== claim.leaseToken) return false;
        // Enforce explicit event-kind-specific completion outcomes (no pending/in_flight/cross-kind).
        if (!ALLOWED_OUTBOX_COMPLETIONS[evt.kind].has(newStatus)) {
          return false;
        }
        const trustedNowMs = this.nowFn().getTime();
        const trustedNowIso = new Date(trustedNowMs).toISOString();
        if (
          !evt.lease_expires_at ||
          Date.parse(evt.lease_expires_at) <= trustedNowMs
        ) {
          return false;
        }
        evt.status = newStatus;
        evt.last_error_code = errorCode ?? null;
        evt.lease_owner = null;
        evt.lease_expires_at = null;
        evt.updated_at = trustedNowIso;
        return true;
      },

      reserveReminderJob: async (job) => {
        assertConversationForTenant(job.tenant_id, job.conversation_id);
        assertUniqueId(this.reminders, job.id, "reminder_job");
        if (job.status !== "pending") {
          throw new PersistenceInvariantError(
            "Reserved reminder job must start with status 'pending'"
          );
        }
        for (const existing of this.reminders.values()) {
          if (existing.job_key === job.job_key) {
            throw new PersistenceInvariantError("Duplicate reminder job_key");
          }
        }
        const ts = nowIso();
        const record: ReminderJobRecord = {
          ...clone(job),
          outbox_event_id: null,
          attempts: 0,
          lease_owner: null,
          lease_token: 0,
          lease_expires_at: null,
          created_at: ts,
          updated_at: ts,
        };
        this.reminders.set(record.id, record);
        return clone(record);
      },

      cancelReminderForConversation: async (tenantId, conversationId) => {
        const cancelledReminderIds: string[] = [];
        const cancelledOutboxIds: string[] = [];
        const ts = nowIso();
        for (const job of this.reminders.values()) {
          if (
            job.tenant_id === tenantId &&
            job.conversation_id === conversationId &&
            (job.status === "pending" ||
              job.status === "in_flight" ||
              job.status === "enqueued")
          ) {
            job.status = "cancelled";
            job.lease_owner = null;
            job.lease_expires_at = null;
            job.updated_at = ts;
            cancelledReminderIds.push(job.id);
            if (job.outbox_event_id) {
              const outboxEvt = this.outbox.get(job.outbox_event_id);
              if (
                outboxEvt &&
                outboxEvt.tenant_id === tenantId &&
                outboxEvt.status === "pending"
              ) {
                outboxEvt.status = "cancelled";
                outboxEvt.updated_at = ts;
                cancelledOutboxIds.push(outboxEvt.id);
              }
            }
          }
        }
        return { cancelledReminderIds, cancelledOutboxIds };
      },

      claimNextReminderJob: async ({ tenantId, workerId, leaseDurationMs }) => {
        if (!Number.isFinite(leaseDurationMs) || leaseDurationMs <= 0) {
          throw new PersistenceInvariantError(
            "leaseDurationMs must be a positive finite number"
          );
        }
        const trustedNowMs = this.nowFn().getTime();
        const trustedNowIso = new Date(trustedNowMs).toISOString();
        for (const job of this.reminders.values()) {
          if (job.tenant_id !== tenantId) continue;
          const isPendingDue =
            job.status === "pending" && Date.parse(job.run_at) <= trustedNowMs;
          const isExpiredLease =
            job.status === "in_flight" &&
            job.lease_expires_at !== null &&
            Date.parse(job.lease_expires_at) <= trustedNowMs;

          if (!isPendingDue && !isExpiredLease) continue;

          if (job.attempts >= job.max_attempts) {
            job.status = "dead_letter";
            job.lease_owner = null;
            job.lease_expires_at = null;
            job.updated_at = trustedNowIso;
            continue;
          }

          job.status = "in_flight";
          job.attempts += 1;
          job.lease_owner = workerId;
          job.lease_token += 1;
          job.lease_expires_at = new Date(
            trustedNowMs + leaseDurationMs
          ).toISOString();
          job.updated_at = trustedNowIso;
          return clone(job);
        }
        return null;
      },

      completeReminderJob: async ({
        tenantId,
        reminderId,
        claim,
        newStatus,
        errorCode,
      }: {
        tenantId: string;
        reminderId: string;
        claim: LeaseClaim;
        newStatus: ReminderJobStatus;
        errorCode?: string | null;
      }) => {
        const job = this.reminders.get(reminderId);
        if (!job || job.tenant_id !== tenantId) return false;
        if (job.status !== "in_flight") return false;
        if (job.lease_owner !== claim.workerId) return false;
        if (job.lease_token !== claim.leaseToken) return false;
        if (!ALLOWED_REMINDER_COMPLETIONS.has(newStatus)) return false;
        if (newStatus === "enqueued" || newStatus === "sent") {
          if (job.outbox_event_id === null) return false;
          const linkedEvt = this.outbox.get(job.outbox_event_id);
          if (
            !linkedEvt ||
            linkedEvt.tenant_id !== tenantId ||
            linkedEvt.conversation_id !== job.conversation_id ||
            linkedEvt.kind !== "outbound_message"
          ) {
            return false;
          }
          if (newStatus === "sent" && linkedEvt.status !== "sent") {
            return false;
          }
        }
        const trustedNowMs = this.nowFn().getTime();
        const trustedNowIso = new Date(trustedNowMs).toISOString();
        if (
          !job.lease_expires_at ||
          Date.parse(job.lease_expires_at) <= trustedNowMs
        ) {
          return false;
        }
        job.status = newStatus;
        job.last_error_code = errorCode ?? null;
        job.lease_owner = null;
        job.lease_expires_at = null;
        job.updated_at = trustedNowIso;
        return true;
      },

      linkReminderToOutbox: async ({ tenantId, reminderId, outboxEventId }) => {
        const reminder = this.reminders.get(reminderId);
        if (!reminder || reminder.tenant_id !== tenantId) {
          throw new PersistenceInvariantError("Reminder not found for tenant");
        }
        if (
          reminder.outbox_event_id !== null &&
          reminder.outbox_event_id !== outboxEventId
        ) {
          throw new PersistenceInvariantError(
            "Reminder is already linked to a different outbox event"
          );
        }
        if (
          reminder.status === "unknown" ||
          reminder.status === "failed" ||
          reminder.status === "dead_letter" ||
          reminder.status === "cancelled"
        ) {
          throw new PersistenceInvariantError(
            `Cannot link outbox event to reminder in status: ${reminder.status}`
          );
        }
        const evt = this.outbox.get(outboxEventId);
        if (
          !evt ||
          evt.tenant_id !== tenantId ||
          evt.conversation_id !== reminder.conversation_id ||
          evt.kind !== "outbound_message"
        ) {
          throw new PersistenceInvariantError(
            "Reminder must link to an outbound_message outbox event in the same tenant and conversation"
          );
        }
        for (const existing of this.reminders.values()) {
          if (
            existing.tenant_id === tenantId &&
            existing.outbox_event_id === outboxEventId &&
            existing.id !== reminderId
          ) {
            throw new PersistenceInvariantError(
              "Outbox event already linked to another reminder"
            );
          }
        }
        reminder.outbox_event_id = outboxEventId;
        if (reminder.status !== "in_flight") {
          reminder.status = "enqueued";
        }
        reminder.updated_at = nowIso();
        return clone(reminder);
      },

      appendTimelineEvent: async ({
        id,
        tenantId,
        conversationId,
        awb,
        eventType,
        payload,
      }: {
        id: string;
        tenantId: string;
        conversationId: string;
        awb: string;
        eventType: TimelineEventType;
        payload: Record<string, unknown>;
      }) => {
        assertConversationForTenant(tenantId, conversationId);
        if (this.timeline.some((existing) => existing.id === id)) {
          throw new PersistenceInvariantError(
            `Duplicate timeline_event id: ${id}`
          );
        }
        const schema = TimelinePayloadSchemas[eventType];
        const parsed = schema.safeParse(payload);
        if (!parsed.success) {
          throw new PersistenceInvariantError(
            `Invalid timeline payload for ${eventType}`
          );
        }
        const record: TimelineEventRecord = {
          id,
          tenant_id: tenantId,
          conversation_id: conversationId,
          awb,
          event_type: eventType,
          payload: clone(parsed.data as Record<string, unknown>),
          created_at: nowIso(),
        };
        this.timeline.push(record);
        return clone(record);
      },
    };
  }
}
