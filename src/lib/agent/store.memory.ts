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
  PROVIDER_ACCOUNT_ID_RE,
  PROVIDER_NAME_RE,
  TimelinePayloadSchemas,
  evaluateExplicitRefusal,
  type ActionAuthorizationSnapshot,
  type AttemptExternalResultConflictRecord,
  type AttemptExternalResultConflictResolutionRecord,
  type AttemptExternalResultRecord,
  type ClaimOutboxLeaseOnlyResult,
  type ClaimOutboundMessageLeaseResult,
  type ClaimReconciliationLeaseResult,
  type ConversationStore,
  type DeliveryReceiptStatus,
  type EvidenceClassification,
  type ExternalResultCategory,
  type OutboundDeliveryStatus,
  type OutboundProviderAttemptRecord,
  type MessageIntegrityConflictAuditEvent,
  type MessageIntegrityConflictRecord,
  type ProviderAccountBindingRecord,
  type ProviderDeliveryReceiptRecord,
  type DeliveryReceiptConflictRecord,
  type ReadBackObservationRecord,
  type ReconciliationJobRecord,
  type ReconciliationStatus,
  type InboxClaimCompletionStatus,
  type InboxEventRecord,
  type InsertInboxEventInput,
  type LeaseClaim,
  type MessageRecord,
  type OperationalDisposition,
  type OperationAttemptEventRecord,
  type OperationAttemptEventType,
  type OperationAttemptOutcome,
  type OperationAttemptRecord,
  type OperationRecord,
  type OperationStatus,
  type OutboxEventRecord,
  type OutboxStatus,
  type PendingConfirmationRecord,
  type PersistedConversation,
  type RefusalEvidenceRecord,
  type ReminderJobRecord,
  type ReminderJobStatus,
  type ServiceabilityCheckRecord,
  type StoreTx,
  type TimelineEventRecord,
  type TimelineEventType,
} from "./persistence-types";

function clone<T>(value: T): T {
  return structuredClone(value);
}

type ReceiptPrecedenceAction = "advance" | "preserve" | "conflict";

/**
 * The single delivery-receipt precedence policy used by direct receipt ingestion,
 * ordinary provider acceptance, and late accepted-attempt reconciliation.
 * Keep this deterministic and side-effect-free apart from the supplied message.
 */
function applyReceiptPrecedence(
  message: MessageRecord,
  receipt: ProviderDeliveryReceiptRecord
): ReceiptPrecedenceAction {
  const current = message.delivery_status ?? "pending";
  let action: ReceiptPrecedenceAction = "preserve";

  if (
    current === "pending" ||
    current === "retry_pending" ||
    current === "in_flight" ||
    current === "unknown"
  ) {
    action = "advance";
  } else if (current === "accepted") {
    if (receipt.status === "delivered" || receipt.status === "read") {
      action = "advance";
    } else if (receipt.status === "failed") {
      action = receipt.failed_semantics === "definitive_delivery_failure" ? "advance" : "conflict";
    }
  } else if (current === "delivered") {
    if (receipt.status === "read") action = "advance";
    else if (receipt.status === "failed") action = "conflict";
    // delivered -> accepted is intentionally a no-conflict preserve.
  } else if (current === "read") {
    if (receipt.status === "failed") action = "conflict";
    // read -> accepted is intentionally a no-conflict preserve.
  } else if (current === "failed") {
    if (receipt.status === "accepted" || receipt.status === "delivered" || receipt.status === "read") {
      action = "conflict";
    }
  }
  // cancelled and same-state receipts are preserved without conflict.

  if (action === "advance") {
    const timestamp = receipt.occurred_at ?? receipt.received_at;
    message.delivery_status = receipt.status;
    if (receipt.status === "accepted") message.accepted_at = message.accepted_at ?? timestamp;
    if (receipt.status === "delivered") message.delivered_at = timestamp;
    if (receipt.status === "read") message.read_at = timestamp;
    if (receipt.status === "failed") message.last_error_code = receipt.safe_error_code ?? null;
    message.version = (message.version ?? 1) + 1;
  }

  return action;
}

function addDeliveryReceiptStateConflict(
  conflicts: Map<string, DeliveryReceiptConflictRecord>,
  receipt: ProviderDeliveryReceiptRecord,
  previousStatus: OutboundDeliveryStatus,
  receivedAt: string
): void {
  const conflictId = `${receipt.id}:state_conflict:${conflicts.size + 1}`;
  conflicts.set(conflictId, {
    id: conflictId,
    tenant_id: receipt.tenant_id,
    provider_name: receipt.provider_name,
    provider_account_id: receipt.provider_account_id ?? null,
    provider_receipt_id: receipt.provider_receipt_id,
    original_fingerprint: previousStatus,
    conflicting_fingerprint: receipt.status,
    received_at: receivedAt,
  });
}

export class InMemoryConversationStore implements ConversationStore {
  private conversations = new Map<string, PersistedConversation>();
  private inbox = new Map<string, InboxEventRecord>();
  private messages = new Map<string, MessageRecord>();
  private confirmations = new Map<string, PendingConfirmationRecord>();
  private refusalEvidence = new Map<string, RefusalEvidenceRecord>();
  private operations = new Map<string, OperationRecord>();
  private authorizations = new Map<string, ActionAuthorizationSnapshot>();
  private serviceabilityChecks = new Map<string, ServiceabilityCheckRecord>();
  private operationAttempts = new Map<string, OperationAttemptRecord>();
  private operationAttemptEvents: OperationAttemptEventRecord[] = [];
  private attemptExternalResults = new Map<string, AttemptExternalResultRecord>();
  private externalResultConflicts = new Map<string, AttemptExternalResultConflictRecord>();
  private externalResultConflictResolutions = new Map<string, AttemptExternalResultConflictResolutionRecord>();
  private reconciliationJobs = new Map<string, ReconciliationJobRecord>();
  private readBackObservations = new Map<string, ReadBackObservationRecord>();
  private outboundAttempts = new Map<string, OutboundProviderAttemptRecord>();
  private deliveryReceipts = new Map<string, ProviderDeliveryReceiptRecord>();
  private deliveryReceiptConflicts = new Map<string, DeliveryReceiptConflictRecord>();
  private providerAccountBindings = new Map<string, ProviderAccountBindingRecord>();
  private messageIntegrityConflicts = new Map<string, MessageIntegrityConflictRecord>();
  private messageIntegrityConflictAuditEvents: MessageIntegrityConflictAuditEvent[] = [];
  private inboxV2Dedupe = new Map<string, string>();
  private inboxEventToMessageId = new Map<string, string>();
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
      authorizations: clone(this.authorizations),
      serviceabilityChecks: clone(this.serviceabilityChecks),
      operationAttempts: clone(this.operationAttempts),
      operationAttemptEvents: clone(this.operationAttemptEvents),
      attemptExternalResults: clone(this.attemptExternalResults),
      externalResultConflicts: clone(this.externalResultConflicts),
      externalResultConflictResolutions: clone(this.externalResultConflictResolutions),
      reconciliationJobs: clone(this.reconciliationJobs),
      readBackObservations: clone(this.readBackObservations),
      outboundAttempts: clone(this.outboundAttempts),
      deliveryReceipts: clone(this.deliveryReceipts),
      deliveryReceiptConflicts: clone(this.deliveryReceiptConflicts),
      providerAccountBindings: clone(this.providerAccountBindings),
      messageIntegrityConflicts: clone(this.messageIntegrityConflicts),
      messageIntegrityConflictAuditEvents: clone(this.messageIntegrityConflictAuditEvents),
      inboxV2Dedupe: clone(this.inboxV2Dedupe),
      inboxEventToMessageId: clone(this.inboxEventToMessageId),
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
      this.authorizations = snap.authorizations;
      this.serviceabilityChecks = snap.serviceabilityChecks;
      this.operationAttempts = snap.operationAttempts;
      this.operationAttemptEvents = snap.operationAttemptEvents;
      this.attemptExternalResults = snap.attemptExternalResults;
      this.externalResultConflicts = snap.externalResultConflicts;
      this.externalResultConflictResolutions = snap.externalResultConflictResolutions;
      this.reconciliationJobs = snap.reconciliationJobs;
      this.readBackObservations = snap.readBackObservations;
      this.outboundAttempts = snap.outboundAttempts;
      this.deliveryReceipts = snap.deliveryReceipts;
      this.deliveryReceiptConflicts = snap.deliveryReceiptConflicts;
      this.providerAccountBindings = snap.providerAccountBindings;
      this.messageIntegrityConflicts = snap.messageIntegrityConflicts;
      this.messageIntegrityConflictAuditEvents = snap.messageIntegrityConflictAuditEvents;
      this.inboxV2Dedupe = snap.inboxV2Dedupe;
      this.inboxEventToMessageId = snap.inboxEventToMessageId;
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
      pending: new Set(["in_flight", "skipped", "cancelled", "failed"]),
      in_flight: new Set([
        "pending",
        "verifying",
        "blocked",
        "succeeded",
        "failed",
        "cancelled",
        "unknown",
      ]),
      verifying: new Set(["succeeded", "unknown"]),
      blocked: new Set(["pending", "cancelled", "unknown"]),
      unknown: new Set(["succeeded", "pending", "unknown"]),
      succeeded: new Set([]),
      failed: new Set([]),
      skipped: new Set([]),
      cancelled: new Set([]),
    };

    const TERMINAL_OP_STATUSES = new Set<OperationStatus>([
      "succeeded",
      "failed",
      "skipped",
      "cancelled",
    ]);

    const OPT_OUT_ACTIVE_STATUSES = new Set<OperationStatus>([
      "pending",
      "in_flight",
      "verifying",
      "blocked",
      "unknown",
      "succeeded",
      "skipped",
    ]);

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

    const ALLOWED_ATTEMPT_EVENT_OUTCOMES: Record<
      OperationAttemptEventType,
      Set<OperationAttemptOutcome>
    > = {
      ATTEMPT_STARTED: new Set(["started"]),
      ATTEMPT_DISPATCH_INTENT: new Set(["started"]),
      ATTEMPT_CANCELLED_BEFORE_DISPATCH: new Set(["cancelled_before_dispatch"]),
      ATTEMPT_SUPPRESSED_BEFORE_DISPATCH: new Set(["suppressed_before_dispatch"]),
      ATTEMPT_RATE_LIMITED: new Set(["rate_limited"]),
      ATTEMPT_BLOCKED: new Set(["blocked"]),
      ATTEMPT_UNKNOWN: new Set(["unknown", "timeout", "network_error"]),
      ATTEMPT_HTTP_RESULT: new Set([
        "accepted",
        "rejected",
        "rate_limited",
        "blocked",
        "unknown",
      ]),
      ATTEMPT_COMPLETED: new Set([
        "accepted",
        "rejected",
        "blocked",
        "rate_limited",
        "timeout",
        "network_error",
        "unknown",
      ]),
    };

    const assertActiveOutboxClaim = (
      tenantId: string,
      operationId: string,
      outboxId: string,
      claim: LeaseClaim
    ): OutboxEventRecord => {
      const evt = this.outbox.get(outboxId);
      if (
        !evt ||
        evt.tenant_id !== tenantId ||
        evt.operation_id !== operationId
      ) {
        throw new PersistenceInvariantError(
          "Outbox event not found for tenant/operation"
        );
      }
      if (evt.status !== "in_flight") {
        throw new PersistenceInvariantError(
          `Outbox event must be in_flight, got ${evt.status}`
        );
      }
      const nowMs = this.nowFn().getTime();
      if (
        evt.lease_owner !== claim.workerId ||
        evt.lease_token !== claim.leaseToken ||
        evt.lease_expires_at === null ||
        Date.parse(evt.lease_expires_at) <= nowMs
      ) {
        throw new PersistenceInvariantError(
          "Stale, mismatched, or expired outbox lease claim"
        );
      }
      return evt;
    };

    const applyWithdrawalToOperation = (
      op: OperationRecord,
      outbox: OutboxEventRecord | undefined,
      ts: string
    ): "cancelled" | "suppressed" => {
      // Locate latest incomplete attempt (outcome === "started" && completed_at === null)
      let latestIncompleteAttempt: OperationAttemptRecord | undefined;
      for (const att of this.operationAttempts.values()) {
        if (
          att.tenant_id === op.tenant_id &&
          att.operation_id === op.id &&
          att.outcome === "started" &&
          att.completed_at === null
        ) {
          if (
            !latestIncompleteAttempt ||
            att.attempt_number > latestIncompleteAttempt.attempt_number
          ) {
            latestIncompleteAttempt = att;
          }
        }
      }

      if (!op.first_dispatch_intent_at) {
        if (
          latestIncompleteAttempt &&
          latestIncompleteAttempt.dispatch_intent_at === null
        ) {
          latestIncompleteAttempt.outcome = "cancelled_before_dispatch";
          latestIncompleteAttempt.completed_at = ts;
          latestIncompleteAttempt.error_code = "WITHDRAWN_BEFORE_DISPATCH";
          this.operationAttemptEvents.push({
            event_id: `withdrawal:${op.id}:${latestIncompleteAttempt.attempt_id}:ATTEMPT_CANCELLED_BEFORE_DISPATCH`,
            attempt_id: latestIncompleteAttempt.attempt_id,
            operation_id: op.id,
            tenant_id: op.tenant_id,
            event_type: "ATTEMPT_CANCELLED_BEFORE_DISPATCH",
            http_status: null,
            error_code: "WITHDRAWN_BEFORE_DISPATCH",
            recorded_at: ts,
          });
        }
        op.status = "cancelled";
        op.updated_at = ts;
        if (op.authorization_id) {
          const auth = this.authorizations.get(op.authorization_id);
          if (auth && auth.tenant_id === op.tenant_id) {
            auth.status = "invalidated_before_dispatch";
          }
        }
        if (outbox && outbox.status !== "cancelled") {
          outbox.status = "cancelled";
          outbox.lease_owner = null;
          outbox.lease_expires_at = null;
          outbox.updated_at = ts;
        }
        return "cancelled";
      }

      // Already dispatched: never cancel; suppress further POSTs & route to read-only unknown.
      if (
        latestIncompleteAttempt &&
        latestIncompleteAttempt.dispatch_intent_at === null
      ) {
        latestIncompleteAttempt.outcome = "suppressed_before_dispatch";
        latestIncompleteAttempt.completed_at = ts;
        latestIncompleteAttempt.error_code = "SUPPRESSED_BY_WITHDRAWAL";
        this.operationAttemptEvents.push({
          event_id: `withdrawal:${op.id}:${latestIncompleteAttempt.attempt_id}:ATTEMPT_SUPPRESSED_BEFORE_DISPATCH`,
          attempt_id: latestIncompleteAttempt.attempt_id,
          operation_id: op.id,
          tenant_id: op.tenant_id,
          event_type: "ATTEMPT_SUPPRESSED_BEFORE_DISPATCH",
          http_status: null,
          error_code: "SUPPRESSED_BY_WITHDRAWAL",
          recorded_at: ts,
        });
      }
      // If latestIncompleteAttempt already has dispatch_intent_at, leave it untouched for reconciliation.
      op.suppressed_by_withdrawal = true;
      op.disposition = "needs_review";
      if (
        op.status === "pending" ||
        op.status === "in_flight" ||
        op.status === "blocked"
      ) {
        op.status = "unknown";
      }
      op.next_action_at = null;
      op.updated_at = ts;

      if (
        outbox &&
        (outbox.status === "pending" ||
          outbox.status === "in_flight" ||
          outbox.status === "dead_letter")
      ) {
        outbox.status = "unknown";
        outbox.lease_owner = null;
        outbox.lease_expires_at = null;
        outbox.updated_at = ts;
      }
      return "suppressed";
    };

    const assertOpInvariant = (status: OperationStatus, tmsVerified: boolean) => {
      if (status === "succeeded" && !tmsVerified) {
        throw new PersistenceInvariantError("succeeded requires tms_verified=true");
      }
      if (status !== "succeeded" && tmsVerified) {
        throw new PersistenceInvariantError(`${status} cannot have tms_verified=true`);
      }
    };

    return {
      getTrustedNow: async () => new Date(this.nowFn().getTime()),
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
        if (msg.direction === "inbound" && !msg.provider_message_id) {
          throw new PersistenceInvariantError(
            "Inbound message requires a non-empty provider_message_id"
          );
        }
        if (msg.provider_message_id !== null) {
          const providerName = msg.provider_name ?? "default";
          for (const existing of this.messages.values()) {
            if (
              existing.tenant_id === msg.tenant_id &&
              existing.direction === msg.direction &&
              existing.provider_message_id === msg.provider_message_id &&
              (existing.provider_name ?? "default") === providerName
            ) {
              if (existing.conversation_id !== msg.conversation_id) {
                throw new ConversationRoutingConflictError();
              }
              return { inserted: false, record: clone(existing) };
            }
          }
        }
        const record: MessageRecord = {
          ...clone(msg),
          delivery_status:
            msg.delivery_status ?? (msg.direction === "outbound" ? "pending" : undefined),
          suppressed_by_control: msg.suppressed_by_control ?? false,
          version: msg.version ?? 1,
          created_at: nowIso(),
        };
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

      getConfirmationByIdAndGeneration: async ({
        tenantId,
        conversationId,
        confirmationId,
        generation,
      }) => {
        const rec = this.confirmations.get(confirmationId);
        if (
          !rec ||
          rec.tenant_id !== tenantId ||
          rec.conversation_id !== conversationId ||
          rec.generation !== generation
        ) {
          return null;
        }
        return clone(rec);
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
        // Supports canonical JSON envelopes `{ canonicalEventId, plaintext }` (matching Postgres)
        // as well as legacy raw plaintext used by earlier unit tests.
        const decryptedPayload = this.decryptPayload(
          sourceEvt.event_payload_encrypted
        );
        let actualMessageText = decryptedPayload;
        const trimmedPayload = decryptedPayload.trim();
        if (trimmedPayload.startsWith("{")) {
          let parsedEnvelope: unknown;
          try {
            parsedEnvelope = JSON.parse(trimmedPayload);
          } catch {
            throw new PersistenceInvariantError(
              "Decrypted source inbox event payload is not valid JSON"
            );
          }
          if (
            !parsedEnvelope ||
            typeof parsedEnvelope !== "object" ||
            Array.isArray(parsedEnvelope) ||
            typeof (parsedEnvelope as { plaintext?: unknown }).plaintext !==
              "string"
          ) {
            throw new PersistenceInvariantError(
              "Decrypted source inbox event payload must be a JSON object with a string plaintext field"
            );
          }
          const envObj = parsedEnvelope as {
            canonicalEventId?: unknown;
            plaintext: string;
          };
          if (envObj.canonicalEventId !== sourceEvt.canonical_event_id) {
            throw new PersistenceInvariantError(
              "Decrypted source inbox event envelope canonicalEventId does not match persisted event"
            );
          }
          actualMessageText = envObj.plaintext;
        }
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
        disposition,
        nextActionAt,
      }: {
        tenantId: string;
        operationId: string;
        status: OperationStatus;
        tmsVerified: boolean;
        errorCode?: string | null;
        disposition?: OperationalDisposition;
        nextActionAt?: string | null;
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
        if (disposition !== undefined) {
          op.disposition = disposition;
        }
        if (nextActionAt !== undefined) {
          op.next_action_at = nextActionAt;
        }
        if (status === "succeeded") {
          op.verification_status = "verified";
          op.verified_at = nowIso();
        }
        op.updated_at = nowIso();
        return clone(op);
      },

      getOperation: async (tenantId, operationId) => {
        const op = this.operations.get(operationId);
        if (!op || op.tenant_id !== tenantId) return null;
        return clone(op);
      },

      getOperationAttempt: async (tenantId, attemptId) => {
        const att = this.operationAttempts.get(attemptId);
        if (!att || att.tenant_id !== tenantId) return null;
        return clone(att);
      },

      getOutboxById: async (tenantId, outboxId) => {
        const evt = this.outbox.get(outboxId);
        if (!evt || evt.tenant_id !== tenantId) return null;
        return clone(evt);
      },

      listOperationsForConversation: async (tenantId, conversationId) => {
        const rows: OperationRecord[] = [];
        for (const op of this.operations.values()) {
          if (op.tenant_id === tenantId && op.conversation_id === conversationId) {
            rows.push(clone(op));
          }
        }
        return rows;
      },

      getOutboxForOperation: async (tenantId, operationId) => {
        for (const evt of this.outbox.values()) {
          if (evt.tenant_id === tenantId && evt.operation_id === operationId) {
            return clone(evt);
          }
        }
        return null;
      },

      createServiceabilityCheck: async (rec) => {
        assertConversationForTenant(rec.tenant_id, rec.conversation_id);
        assertUniqueId(this.serviceabilityChecks, rec.id, "serviceability_check");
        this.serviceabilityChecks.set(rec.id, clone(rec));
        return clone(rec);
      },

      getServiceabilityCheck: async (tenantId, checkId) => {
        const rec = this.serviceabilityChecks.get(checkId);
        if (!rec || rec.tenant_id !== tenantId) return null;
        return clone(rec);
      },

      createAuthorizationSnapshot: async (rec) => {
        assertConversationForTenant(rec.tenant_id, rec.conversation_id);
        assertUniqueId(this.authorizations, rec.id, "authorization");
        if (rec.action !== "opt_out" && rec.expires_at === null) {
          throw new PersistenceInvariantError(
            "Non-opt_out authorization must specify expires_at"
          );
        }
        const record: ActionAuthorizationSnapshot = {
          ...clone(rec),
          created_at: nowIso(),
        };
        this.authorizations.set(record.id, record);
        return clone(record);
      },

      getAuthorizationSnapshot: async (tenantId, authorizationId) => {
        const rec = this.authorizations.get(authorizationId);
        if (!rec || rec.tenant_id !== tenantId) return null;
        return clone(rec);
      },

      createConfirmedOperationAtomic: async (params) => {
        const {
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
        } = params;

        // 1. Lock & load conversation
        const conv = this.conversations.get(conversationId);
        if (!conv || conv.tenant_id !== tenantId) {
          throw new PersistenceInvariantError(
            "Referenced conversation does not exist for tenant"
          );
        }

        // 2. Load authorization
        const auth = this.authorizations.get(authorizationId);
        if (
          !auth ||
          auth.tenant_id !== tenantId ||
          auth.conversation_id !== conversationId
        ) {
          throw new PersistenceInvariantError(
            "Authorization snapshot not found for tenant/conversation"
          );
        }
        if (auth.action === "opt_out") {
          throw new PersistenceInvariantError(
            "Use handleStopForOperations() for opt_out operations"
          );
        }

        // 3. Strict conversation version check
        if (
          expectedConversationVersion !== conv.version ||
          auth.conversation_version !== expectedConversationVersion
        ) {
          throw new ConcurrencyConflictError(
            "Conversation version mismatch during atomic operation creation"
          );
        }

        // 4. Authorization active & unexpired (trusted store clock)
        if (auth.status !== "active") {
          throw new ConcurrencyConflictError(
            `Authorization is not active: ${auth.status}`
          );
        }
        const nowMs = this.nowFn().getTime();
        if (!auth.expires_at || Date.parse(auth.expires_at) <= nowMs) {
          auth.status = "expired";
          throw new PersistenceInvariantError("Authorization snapshot expired");
        }

        // 5. Conversation state gate (4 confirmation-based actions)
        if (
          conv.state === "RESOLVED" ||
          conv.state === "CLOSED" ||
          conv.state === "FAILED" ||
          conv.state === "OPTED_OUT" ||
          conv.state === "HUMAN_TAKEOVER" ||
          conv.ai_paused
        ) {
          throw new PersistenceInvariantError(
            `Conversation state ${conv.state} does not permit ${auth.action}`
          );
        }

        // 6. Persisted confirmation validation
        if (!auth.confirmation_id || auth.confirmation_generation === null) {
          throw new PersistenceInvariantError(
            "Confirmed action requires confirmation_id and confirmation_generation"
          );
        }
        const conf = this.confirmations.get(auth.confirmation_id);
        if (
          !conf ||
          conf.tenant_id !== tenantId ||
          conf.conversation_id !== conversationId ||
          conf.generation !== auth.confirmation_generation ||
          conf.action !== auth.action
        ) {
          throw new PersistenceInvariantError(
            "Persisted confirmation does not match authorization"
          );
        }
        if (conf.status !== "confirmed") {
          throw new PersistenceInvariantError(
            `Confirmation status must be confirmed, got ${conf.status}`
          );
        }
        if (Date.parse(conf.expires_at) <= nowMs) {
          throw new PersistenceInvariantError("Persisted confirmation expired");
        }

        // 7. Action-specific evidence validation
        if (auth.action === "rto") {
          if (conv.reason_code !== "CUSTOMER_REFUSED") {
            throw new PersistenceInvariantError(
              "RTO requires conversation reason_code CUSTOMER_REFUSED"
            );
          }
          if (!auth.refusal_evidence_id) {
            throw new PersistenceInvariantError(
              "RTO requires refusal_evidence_id"
            );
          }
          const ev = this.refusalEvidence.get(auth.refusal_evidence_id);
          if (
            !ev ||
            ev.tenant_id !== tenantId ||
            ev.conversation_id !== conversationId ||
            ev.confirmation_generation !== auth.confirmation_generation ||
            ev.status !== "valid" ||
            !ev.explicit_refusal
          ) {
            throw new PersistenceInvariantError(
              "RTO refusal evidence is missing or invalid"
            );
          }
        }

        if (auth.action === "address_update") {
          if (!auth.serviceability_check_id) {
            throw new PersistenceInvariantError(
              "address_update requires serviceability_check_id"
            );
          }
          const svc = this.serviceabilityChecks.get(auth.serviceability_check_id);
          if (
            !svc ||
            svc.tenant_id !== tenantId ||
            svc.conversation_id !== conversationId ||
            svc.shipment_id !== auth.shipment_id ||
            !svc.serviceable ||
            Date.parse(svc.expires_at) <= nowMs ||
            svc.pincode !== conf.entities.pincode
          ) {
            throw new PersistenceInvariantError(
              "Address serviceability check is missing, expired, unserviceable, or mismatched"
            );
          }
        }

        // 8. Tenant-scoped uniqueness constraints
        for (const existing of this.operations.values()) {
          if (
            existing.tenant_id === tenantId &&
            existing.authorization_id === authorizationId
          ) {
            throw new ConcurrencyConflictError(
              "Duplicate operation for authorization"
            );
          }
          if (
            existing.tenant_id === tenantId &&
            existing.idempotency_key === idempotencyKey
          ) {
            throw new PersistenceInvariantError("Duplicate idempotency_key");
          }
        }
        assertUniqueId(this.operations, operationId, "operation");
        assertUniqueId(this.outbox, outboxId, "outbox_event");

        // 9. Atomic consume + create op + enqueue outbox + timeline + version++
        const ts = nowIso();
        auth.status = "consumed";

        const opRecord: OperationRecord = {
          id: operationId,
          tenant_id: tenantId,
          conversation_id: conversationId,
          shipment_id: auth.shipment_id,
          authorization_id: auth.id,
          action: auth.action,
          idempotency_key: idempotencyKey,
          canonical_schema_version: auth.canonical_schema_version,
          normalized_payload_hash: auth.normalized_payload_hash,
          request_payload_encrypted: requestPayloadEncrypted,
          request_payload_hash: requestPayloadHash,
          status: "pending",
          disposition: "none",
          suppressed_by_withdrawal: false,
          first_dispatch_intent_at: null,
          verification_status: "unverified",
          verified_at: null,
          tms_verified: false,
          attempts: 0,
          last_error_code: null,
          next_action_at: ts,
          created_at: ts,
          updated_at: ts,
        };
        this.operations.set(opRecord.id, opRecord);

        const outboxRecord: OutboxEventRecord = {
          id: outboxId,
          tenant_id: tenantId,
          conversation_id: conversationId,
          kind: "tms_operation",
          operation_id: opRecord.id,
          message_id: null,
          provider_idempotent: true,
          dispatch_metadata: {},
          status: "pending",
          attempts: 0,
          max_attempts: 3,
          lease_owner: null,
          lease_token: 0,
          lease_expires_at: null,
          last_error_code: null,
          next_run_at: ts,
          created_at: ts,
          updated_at: ts,
        };
        this.outbox.set(outboxRecord.id, outboxRecord);

        const timelineRecord: TimelineEventRecord = {
          id: timelineEventId,
          tenant_id: tenantId,
          conversation_id: conversationId,
          awb: conv.awb,
          event_type: "ACTION_PENDING",
          payload: {
            action: auth.action,
            operation_id: opRecord.id,
            idempotency_key: idempotencyKey,
          },
          created_at: ts,
        };
        this.timeline.push(timelineRecord);

        conv.version += 1;
        conv.updated_at = ts;

        return {
          authorization: clone(auth),
          operation: clone(opRecord),
          outbox: clone(outboxRecord),
          conversation: clone(conv),
        };
      },

      handleStopForOperations: async (params) => {
        const {
          tenantId,
          conversationId,
          stopSourceEventId,
          newAuthorizationId,
          newOperationId,
          newOutboxId,
          newIdempotencyKey,
          emptyPayloadEncrypted,
          emptyPayloadHash,
          timelineEventId,
        } = params;
        const conv = this.conversations.get(conversationId);
        if (!conv || conv.tenant_id !== tenantId) {
          throw new PersistenceInvariantError(
            "Referenced conversation does not exist for tenant"
          );
        }

        const ts = nowIso();
        const cancelledOperationIds: string[] = [];
        const suppressedOperationIds: string[] = [];

        // Cancel or suppress all non-terminal non-opt_out ops in this conversation
        for (const op of this.operations.values()) {
          if (op.tenant_id !== tenantId || op.conversation_id !== conversationId) {
            continue;
          }
          if (op.action === "opt_out" || TERMINAL_OP_STATUSES.has(op.status)) {
            continue;
          }
          const outbox = [...this.outbox.values()].find(
            (e) => e.tenant_id === tenantId && e.operation_id === op.id
          );
          if (applyWithdrawalToOperation(op, outbox, ts) === "cancelled") {
            cancelledOperationIds.push(op.id);
          } else {
            suppressedOperationIds.push(op.id);
          }
        }

        // Reuse existing shipment-level opt_out operation if present (incl. skipped/unknown)
        for (const existing of this.operations.values()) {
          if (
            existing.tenant_id === tenantId &&
            existing.shipment_id === conv.awb &&
            existing.action === "opt_out" &&
            OPT_OUT_ACTIVE_STATUSES.has(existing.status)
          ) {
            return {
              cancelledOperationIds,
              suppressedOperationIds,
              optOutOperation: clone(existing),
              reusedExistingOptOut: true,
            };
          }
        }

        // Create non-expiring opt_out authorization and consume atomically
        assertUniqueId(this.authorizations, newAuthorizationId, "authorization");
        assertUniqueId(this.operations, newOperationId, "operation");
        assertUniqueId(this.outbox, newOutboxId, "outbox_event");
        for (const existing of this.operations.values()) {
          if (
            existing.tenant_id === tenantId &&
            existing.idempotency_key === newIdempotencyKey
          ) {
            throw new PersistenceInvariantError("Duplicate idempotency_key");
          }
        }

        const optOutAuth: ActionAuthorizationSnapshot = {
          id: newAuthorizationId,
          tenant_id: tenantId,
          conversation_id: conversationId,
          shipment_id: conv.awb,
          ndr_id: conv.ndr_id,
          action: "opt_out",
          confirmation_id: null,
          confirmation_generation: null,
          refusal_evidence_id: null,
          serviceability_check_id: null,
          source_event_id: stopSourceEventId,
          initiated_by: "customer",
          canonical_schema_version: "tms-payload-v1",
          normalized_payload_hash: emptyPayloadHash,
          conversation_version: conv.version,
          created_at: ts,
          expires_at: null,
          status: "consumed",
        };
        this.authorizations.set(optOutAuth.id, optOutAuth);

        const optOutOp: OperationRecord = {
          id: newOperationId,
          tenant_id: tenantId,
          conversation_id: conversationId,
          shipment_id: conv.awb,
          authorization_id: optOutAuth.id,
          action: "opt_out",
          idempotency_key: newIdempotencyKey,
          canonical_schema_version: "tms-payload-v1",
          normalized_payload_hash: emptyPayloadHash,
          request_payload_encrypted: emptyPayloadEncrypted,
          request_payload_hash: emptyPayloadHash,
          status: "pending",
          disposition: "none",
          suppressed_by_withdrawal: false,
          first_dispatch_intent_at: null,
          verification_status: "unverified",
          verified_at: null,
          tms_verified: false,
          attempts: 0,
          last_error_code: null,
          next_action_at: ts,
          created_at: ts,
          updated_at: ts,
        };
        this.operations.set(optOutOp.id, optOutOp);

        const optOutOutbox: OutboxEventRecord = {
          id: newOutboxId,
          tenant_id: tenantId,
          conversation_id: conversationId,
          kind: "tms_operation",
          operation_id: optOutOp.id,
          message_id: null,
          provider_idempotent: true,
          dispatch_metadata: {},
          status: "pending",
          attempts: 0,
          max_attempts: 3,
          lease_owner: null,
          lease_token: 0,
          lease_expires_at: null,
          last_error_code: null,
          next_run_at: ts,
          created_at: ts,
          updated_at: ts,
        };
        this.outbox.set(optOutOutbox.id, optOutOutbox);

        this.timeline.push({
          id: timelineEventId,
          tenant_id: tenantId,
          conversation_id: conversationId,
          awb: conv.awb,
          event_type: "ACTION_PENDING",
          payload: {
            action: "opt_out",
            operation_id: optOutOp.id,
            idempotency_key: newIdempotencyKey,
          },
          created_at: ts,
        });

        return {
          cancelledOperationIds,
          suppressedOperationIds,
          optOutOperation: clone(optOutOp),
          reusedExistingOptOut: false,
        };
      },

      handleHumanTakeoverForOperations: async ({ tenantId, conversationId }) => {
        assertConversationForTenant(tenantId, conversationId);
        const ts = nowIso();
        const cancelledOperationIds: string[] = [];
        const suppressedOperationIds: string[] = [];

        for (const op of this.operations.values()) {
          if (op.tenant_id !== tenantId || op.conversation_id !== conversationId) {
            continue;
          }
          if (op.action === "opt_out" || TERMINAL_OP_STATUSES.has(op.status)) {
            continue;
          }
          const outbox = [...this.outbox.values()].find(
            (e) => e.tenant_id === tenantId && e.operation_id === op.id
          );
          if (applyWithdrawalToOperation(op, outbox, ts) === "cancelled") {
            cancelledOperationIds.push(op.id);
          } else {
            suppressedOperationIds.push(op.id);
          }
        }

        return { cancelledOperationIds, suppressedOperationIds };
      },

      createOperationAttempt: async ({
        attemptId,
        startEventId,
        tenantId,
        operationId,
        outboxId,
        claim,
      }) => {
        const op = this.operations.get(operationId);
        if (!op || op.tenant_id !== tenantId) {
          throw new PersistenceInvariantError("Operation not found for tenant");
        }
        if (op.status !== "in_flight") {
          throw new PersistenceInvariantError(
            `Operation must be in_flight to start an attempt, got ${op.status}`
          );
        }
        if (op.suppressed_by_withdrawal && op.action !== "opt_out") {
          throw new PersistenceInvariantError(
            "Operation is suppressed by withdrawal"
          );
        }
        assertActiveOutboxClaim(tenantId, operationId, outboxId, claim);
        if (
          [...this.operationAttempts.values()].some(
            (existing) =>
              existing.tenant_id === tenantId &&
              existing.operation_id === operationId &&
              existing.lease_token === claim.leaseToken
          )
        ) {
          throw new PersistenceInvariantError(
            "An operation attempt already exists for this outbox lease"
          );
        }
        assertUniqueId(this.operationAttempts, attemptId, "operation_attempt");
        if (this.operationAttemptEvents.some((e) => e.event_id === startEventId)) {
          throw new PersistenceInvariantError(
            `Duplicate attempt event_id: ${startEventId}`
          );
        }
        const ts = nowIso();
        op.attempts += 1;
        op.updated_at = ts;

        const attempt: OperationAttemptRecord = {
          attempt_id: attemptId,
          operation_id: operationId,
          tenant_id: tenantId,
          attempt_number: op.attempts,
          lease_token: claim.leaseToken,
          started_at: ts,
          dispatch_intent_at: null,
          completed_at: null,
          http_status: null,
          outcome: "started",
          error_code: null,
        };
        this.operationAttempts.set(attempt.attempt_id, attempt);
        this.operationAttemptEvents.push({
          event_id: startEventId,
          attempt_id: attempt.attempt_id,
          operation_id: operationId,
          tenant_id: tenantId,
          event_type: "ATTEMPT_STARTED",
          http_status: null,
          error_code: null,
          recorded_at: ts,
        });
        return clone(attempt);
      },

      recordAttemptDispatchIntent: async ({
        tenantId,
        attemptId,
        outboxId,
        claim,
        eventId,
      }) => {
        const attempt = this.operationAttempts.get(attemptId);
        if (!attempt || attempt.tenant_id !== tenantId) {
          throw new PersistenceInvariantError("Attempt not found for tenant");
        }
        const op = this.operations.get(attempt.operation_id);
        if (!op || op.tenant_id !== tenantId) {
          throw new PersistenceInvariantError("Operation not found for tenant");
        }
        assertActiveOutboxClaim(tenantId, op.id, outboxId, claim);
        if (attempt.lease_token !== claim.leaseToken) {
          throw new PersistenceInvariantError(
            "Attempt lease token does not match the active outbox claim"
          );
        }
        if (op.status !== "in_flight") {
          throw new PersistenceInvariantError(
            `Operation must be in_flight to record dispatch intent, got ${op.status}`
          );
        }
        if (op.suppressed_by_withdrawal && op.action !== "opt_out") {
          throw new PersistenceInvariantError(
            "Operation is suppressed by withdrawal"
          );
        }
        if (attempt.outcome !== "started" || attempt.completed_at !== null) {
          throw new PersistenceInvariantError(
            "Dispatch intent requires an incomplete started attempt"
          );
        }
        if (attempt.dispatch_intent_at !== null) {
          throw new PersistenceInvariantError(
            "Dispatch intent already recorded for attempt"
          );
        }
        if (this.operationAttemptEvents.some((e) => e.event_id === eventId)) {
          throw new PersistenceInvariantError(
            `Duplicate attempt event_id: ${eventId}`
          );
        }
        const ts = nowIso();
        attempt.dispatch_intent_at = ts;
        if (!op.first_dispatch_intent_at) {
          op.first_dispatch_intent_at = ts;
        }
        op.updated_at = ts;
        this.operationAttemptEvents.push({
          event_id: eventId,
          attempt_id: attempt.attempt_id,
          operation_id: op.id,
          tenant_id: tenantId,
          event_type: "ATTEMPT_DISPATCH_INTENT",
          http_status: null,
          error_code: null,
          recorded_at: ts,
        });
        return { attempt: clone(attempt), operation: clone(op) };
      },

      completeOperationAttempt: async ({
        tenantId,
        attemptId,
        eventId,
        eventType,
        outcome,
        httpStatus,
        errorCode,
      }: {
        tenantId: string;
        attemptId: string;
        eventId: string;
        eventType: OperationAttemptEventType;
        outcome: OperationAttemptOutcome;
        httpStatus?: number | null;
        errorCode?: string | null;
      }) => {
        const attempt = this.operationAttempts.get(attemptId);
        if (!attempt || attempt.tenant_id !== tenantId) {
          throw new PersistenceInvariantError("Attempt not found for tenant");
        }
        if (attempt.outcome !== "started" || attempt.completed_at !== null) {
          throw new PersistenceInvariantError(
            `Attempt ${attemptId} is already completed (${attempt.outcome}) and immutable`
          );
        }
        const allowedOutcomes = ALLOWED_ATTEMPT_EVENT_OUTCOMES[eventType];
        if (!allowedOutcomes || !allowedOutcomes.has(outcome)) {
          throw new PersistenceInvariantError(
            `Invalid event_type/outcome pair: ${eventType} / ${outcome}`
          );
        }
        if (outcome === "rate_limited") {
          if (httpStatus !== 429) {
            throw new PersistenceInvariantError(
              "A rate_limited attempt must record HTTP status 429"
            );
          }
          if (attempt.dispatch_intent_at === null) {
            throw new PersistenceInvariantError(
              "A rate_limited attempt requires a persisted dispatch intent"
            );
          }
        }
        if (
          (outcome === "cancelled_before_dispatch" ||
            outcome === "suppressed_before_dispatch") &&
          attempt.dispatch_intent_at !== null
        ) {
          throw new PersistenceInvariantError(
            "Cannot mark attempt aborted before dispatch after dispatch_intent_at is set"
          );
        }
        if (this.operationAttemptEvents.some((e) => e.event_id === eventId)) {
          throw new PersistenceInvariantError(
            `Duplicate attempt event_id: ${eventId}`
          );
        }
        const ts = nowIso();
        attempt.outcome = outcome;
        attempt.http_status = httpStatus ?? null;
        attempt.error_code = errorCode ?? null;
        attempt.completed_at = ts;
        this.operationAttemptEvents.push({
          event_id: eventId,
          attempt_id: attempt.attempt_id,
          operation_id: attempt.operation_id,
          tenant_id: tenantId,
          event_type: eventType,
          http_status: attempt.http_status,
          error_code: attempt.error_code,
          recorded_at: ts,
        });
        return clone(attempt);
      },

      listOperationAttempts: async (tenantId, operationId) => {
        const rows: OperationAttemptRecord[] = [];
        for (const a of this.operationAttempts.values()) {
          if (a.tenant_id === tenantId && a.operation_id === operationId) {
            rows.push(clone(a));
          }
        }
        return rows.sort((a, b) => a.attempt_number - b.attempt_number);
      },

      listOperationAttemptEvents: async (tenantId, operationId) => {
        return clone(
          this.operationAttemptEvents.filter(
            (e) => e.tenant_id === tenantId && e.operation_id === operationId
          )
        );
      },

      applyRateLimitDeferral: async ({
        tenantId,
        operationId,
        attemptId,
        outboxId,
        claim,
        retryAfterMs,
        errorCode,
      }) => {
        if (!Number.isFinite(retryAfterMs) || retryAfterMs < 0) {
          return false;
        }
        const op = this.operations.get(operationId);
        const evt = this.outbox.get(outboxId);
        const attempt = this.operationAttempts.get(attemptId);
        if (!op || op.tenant_id !== tenantId || !evt || evt.tenant_id !== tenantId) {
          return false;
        }
        if (
          op.status !== "in_flight" ||
          evt.status !== "in_flight" ||
          evt.operation_id !== op.id ||
          evt.kind !== "tms_operation" ||
          (op.suppressed_by_withdrawal && op.action !== "opt_out")
        ) {
          return false;
        }
        const nowMs = this.nowFn().getTime();
        if (
          evt.lease_owner !== claim.workerId ||
          evt.lease_token !== claim.leaseToken ||
          evt.lease_expires_at === null ||
          Date.parse(evt.lease_expires_at) <= nowMs
        ) {
          return false;
        }

        // A deferral is valid only for the exact, latest attempt dispatched
        // under this lease and durably completed as HTTP 429.
        if (
          !attempt ||
          attempt.tenant_id !== tenantId ||
          attempt.operation_id !== operationId ||
          attempt.lease_token !== claim.leaseToken ||
          attempt.attempt_number !== op.attempts ||
          attempt.dispatch_intent_at === null ||
          attempt.completed_at === null ||
          attempt.outcome !== "rate_limited" ||
          attempt.http_status !== 429 ||
          !op.first_dispatch_intent_at
        ) {
          return false;
        }
        const rateLimitAudit = this.operationAttemptEvents.find(
          (event) =>
            event.tenant_id === tenantId &&
            event.operation_id === operationId &&
            event.attempt_id === attemptId &&
            (event.event_type === "ATTEMPT_RATE_LIMITED" ||
              event.event_type === "ATTEMPT_HTTP_RESULT") &&
            event.http_status === 429
        );
        if (!rateLimitAudit) return false;

        const dispatchMs = Date.parse(attempt.dispatch_intent_at);
        const completedMs = Date.parse(attempt.completed_at);
        if (
          !Number.isFinite(dispatchMs) ||
          !Number.isFinite(completedMs) ||
          dispatchMs > completedMs ||
          completedMs > nowMs
        ) {
          return false;
        }

        const ts = new Date(nowMs).toISOString();
        const nextRunAt = new Date(nowMs + retryAfterMs).toISOString();
        op.status = "pending";
        op.next_action_at = nextRunAt;
        op.last_error_code = errorCode ?? "HTTP_429_NO_MUTATION";
        op.updated_at = ts;

        evt.status = "pending";
        evt.next_run_at = nextRunAt;
        evt.lease_owner = null;
        evt.lease_expires_at = null;
        evt.last_error_code = errorCode ?? "HTTP_429_NO_MUTATION";
        evt.updated_at = ts;
        return true;
      },

      recoverBlockedOperation: async ({
        tenantId,
        operationId,
        outboxId,
        optOutStillRequiredAndUnverified,
      }) => {
        const op = this.operations.get(operationId);
        const evt = this.outbox.get(outboxId);
        if (!op || op.tenant_id !== tenantId || !evt || evt.tenant_id !== tenantId) {
          throw new PersistenceInvariantError("Operation or outbox not found");
        }
        if (evt.operation_id !== op.id) {
          throw new PersistenceInvariantError("Outbox does not belong to operation");
        }
        if (op.status !== "blocked" || evt.status !== "dead_letter") {
          throw new PersistenceInvariantError(
            `Expected blocked/dead_letter, got ${op.status}/${evt.status}`
          );
        }
        if (op.action === "opt_out") {
          if (!optOutStillRequiredAndUnverified) {
            throw new PersistenceInvariantError(
              "opt_out recovery requires still-required and unverified guard"
            );
          }
        } else if (op.suppressed_by_withdrawal) {
          throw new PersistenceInvariantError(
            "Cannot recover non-opt_out operation suppressed by withdrawal"
          );
        }
        const ts = nowIso();
        op.status = "pending";
        op.updated_at = ts;
        evt.status = "pending";
        evt.lease_owner = null;
        evt.lease_expires_at = null;
        evt.next_run_at = ts;
        evt.updated_at = ts;
        return { operation: clone(op), outbox: clone(evt) };
      },

      retryUnknownOperation: async ({
        tenantId,
        operationId,
        outboxId,
        notAppliedProven,
        idempotencyVerified,
        optOutStillRequiredAndUnverified,
        nextRunAtIso,
      }) => {
        const op = this.operations.get(operationId);
        const evt = this.outbox.get(outboxId);
        if (!op || op.tenant_id !== tenantId || !evt || evt.tenant_id !== tenantId) {
          throw new PersistenceInvariantError("Operation or outbox not found");
        }
        if (evt.operation_id !== op.id) {
          throw new PersistenceInvariantError("Outbox does not belong to operation");
        }
        if (op.status !== "unknown" || evt.status !== "unknown") {
          throw new PersistenceInvariantError(
            `Expected unknown/unknown, got ${op.status}/${evt.status}`
          );
        }
        if (!notAppliedProven || !idempotencyVerified) {
          throw new PersistenceInvariantError(
            "Retry from unknown requires proven non-application and verified TMS idempotency"
          );
        }
        if (op.action === "opt_out") {
          if (!optOutStillRequiredAndUnverified) {
            throw new PersistenceInvariantError(
              "opt_out retry from unknown requires still-required and unverified guard"
            );
          }
        } else if (op.suppressed_by_withdrawal) {
          throw new PersistenceInvariantError(
            "Cannot retry non-opt_out operation suppressed by withdrawal"
          );
        }
        const ts = nowIso();
        const runAt = nextRunAtIso ?? ts;
        op.status = "pending";
        op.next_action_at = runAt;
        op.updated_at = ts;
        evt.status = "pending";
        evt.lease_owner = null;
        evt.lease_expires_at = null;
        evt.next_run_at = runAt;
        evt.updated_at = ts;
        return { operation: clone(op), outbox: clone(evt) };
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

          // Synchronize linked TMS operation status atomically on claim / reclaim.
          let linkedOp: OperationRecord | undefined;
          if (evt.kind === "tms_operation") {
            if (!evt.operation_id) continue;
            linkedOp = this.operations.get(evt.operation_id);
            if (!linkedOp || linkedOp.tenant_id !== tenantId) continue;
            if (TERMINAL_OP_STATUSES.has(linkedOp.status)) continue;
            if (
              linkedOp.suppressed_by_withdrawal &&
              linkedOp.action !== "opt_out"
            ) {
              continue;
            }
            if (isPendingDue && linkedOp.status !== "pending") continue;
            if (isExpiredLease && linkedOp.status !== "in_flight") continue;
          }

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
            if (linkedOp) {
              linkedOp.status = "blocked";
              linkedOp.disposition = "needs_review";
              linkedOp.last_error_code = "MAX_ATTEMPTS_EXHAUSTED";
              linkedOp.next_action_at = null;
              linkedOp.updated_at = nowStr;
            }
            evt.status = "dead_letter";
            evt.last_error_code = "MAX_ATTEMPTS_EXHAUSTED";
            evt.lease_owner = null;
            evt.lease_expires_at = null;
            evt.updated_at = nowStr;
            continue;
          }

          if (linkedOp && isPendingDue) {
            linkedOp.status = "in_flight";
            linkedOp.updated_at = nowStr;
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

      claimOutboxLeaseOnly: async ({
        tenantId,
        workerId,
        leaseDurationMs,
        targetOperationId,
      }): Promise<ClaimOutboxLeaseOnlyResult> => {
        if (!Number.isFinite(leaseDurationMs) || leaseDurationMs <= 0) {
          throw new PersistenceInvariantError(
            "leaseDurationMs must be a positive finite number"
          );
        }
        const nowMs = this.nowFn().getTime();
        const nowStr = new Date(nowMs).toISOString();
        for (const evt of this.outbox.values()) {
          if (evt.tenant_id !== tenantId || evt.kind !== "tms_operation") continue;
          if (targetOperationId && evt.operation_id !== targetOperationId) continue;
          const isPendingDue =
            evt.status === "pending" && Date.parse(evt.next_run_at) <= nowMs;
          const isExpiredLease =
            evt.status === "in_flight" &&
            evt.lease_expires_at !== null &&
            Date.parse(evt.lease_expires_at) <= nowMs;

          if (!isPendingDue && !isExpiredLease) continue;

          if (evt.attempts >= evt.max_attempts) {
            // TX 1 updates ONLY the outbox row; never touches operation row.
            evt.status = "dead_letter";
            evt.last_error_code = "MAX_ATTEMPTS_EXHAUSTED";
            evt.lease_owner = null;
            evt.lease_expires_at = null;
            evt.updated_at = nowStr;
            const linkedMsg = evt.message_id ? this.messages.get(evt.message_id) : undefined;
            if (
              linkedMsg &&
              linkedMsg.tenant_id === tenantId &&
              linkedMsg.delivery_status !== "accepted" &&
              linkedMsg.delivery_status !== "delivered" &&
              linkedMsg.delivery_status !== "read"
            ) {
              linkedMsg.delivery_status = linkedMsg.dispatch_authorized_at ? "unknown" : "failed";
              linkedMsg.last_error_code = "MAX_ATTEMPTS_EXHAUSTED";
              linkedMsg.version = (linkedMsg.version ?? 1) + 1;
            }
            return {
              status: "max_attempts_exhausted",
              outboxId: evt.id,
              operationId: evt.operation_id ?? "",
              conversationId: evt.conversation_id,
            };
          }

          evt.status = "in_flight";
          evt.attempts += 1;
          evt.lease_owner = workerId;
          evt.lease_token += 1;
          evt.lease_expires_at = new Date(nowMs + leaseDurationMs).toISOString();
          evt.updated_at = nowStr;
          return { status: "claimed", outbox: clone(evt) };
        }
        return { status: "idle" };
      },

      recordAttemptExternalResult: async ({
        tenantId,
        attemptId,
        operationId,
        category,
        httpStatus,
        responseFingerprint,
      }: {
        tenantId: string;
        attemptId: string;
        operationId: string;
        category: ExternalResultCategory;
        httpStatus: number | null;
        responseFingerprint: string | null;
      }) => {
        // Validate attempt, tenant, operation ownership, and dispatch intent BEFORE insert/duplicate/conflict logic.
        const attempt = this.operationAttempts.get(attemptId);
        if (!attempt || attempt.tenant_id !== tenantId) {
          throw new PersistenceInvariantError("Attempt not found for tenant");
        }
        if (attempt.operation_id !== operationId) {
          throw new PersistenceInvariantError(
            "Attempt does not belong to specified operation"
          );
        }
        const op = this.operations.get(operationId);
        if (!op || op.tenant_id !== tenantId) {
          throw new PersistenceInvariantError("Operation not found for tenant");
        }
        if (attempt.dispatch_intent_at === null) {
          throw new PersistenceInvariantError(
            "Cannot record external result before attempt dispatch intent is committed"
          );
        }

        const key = `${tenantId}|${attemptId}`;
        const existing = this.attemptExternalResults.get(key);
        const ts = nowIso();
        if (existing) {
          if (
            existing.operation_id === operationId &&
            existing.category === category &&
            existing.http_status === httpStatus &&
            existing.response_fingerprint === responseFingerprint
          ) {
            return { result: "duplicate_idempotent" as const, record: clone(existing) };
          }
          // Conflicting write: preserve original immutable result and append idempotent conflict record.
          const conflictId = `conflict:${tenantId}:${attemptId}:${category}:${httpStatus ?? "null"}:${responseFingerprint ?? "null"}`;
          let conflict = this.externalResultConflicts.get(conflictId);
          if (!conflict) {
            conflict = {
              conflict_id: conflictId,
              attempt_id: attemptId,
              operation_id: existing.operation_id,
              tenant_id: tenantId,
              existing_category: existing.category,
              conflicting_category: category,
              existing_http_status: existing.http_status,
              conflicting_http_status: httpStatus,
              error_code: "EXTERNAL_RESULT_CONFLICT",
              observed_at: ts,
              resolved_at: null,
            };
            this.externalResultConflicts.set(conflictId, conflict);
          }
          return {
            result: "conflict_recorded" as const,
            record: clone(existing),
            conflict: clone(conflict),
          };
        }

        const record: AttemptExternalResultRecord = {
          event_id: `ext:${attemptId}`,
          attempt_id: attemptId,
          operation_id: operationId,
          tenant_id: tenantId,
          category,
          http_status: httpStatus,
          response_fingerprint: responseFingerprint,
          observed_at: ts,
        };
        this.attemptExternalResults.set(key, record);
        return { result: "inserted" as const, record: clone(record) };
      },

      getAttemptExternalResult: async (tenantId, attemptId) => {
        const rec = this.attemptExternalResults.get(`${tenantId}|${attemptId}`);
        return rec ? clone(rec) : null;
      },

      listUnresolvedExternalResultConflicts: async (tenantId) => {
        const resolved = new Set<string>();
        for (const r of this.externalResultConflictResolutions.values()) {
          if (r.tenant_id === tenantId) {
            resolved.add(r.conflict_id);
          }
        }
        const out: AttemptExternalResultConflictRecord[] = [];
        for (const c of this.externalResultConflicts.values()) {
          if (c.tenant_id === tenantId && !resolved.has(c.conflict_id)) {
            out.push(clone(c));
          }
        }
        return out;
      },

      recordExternalResultConflictResolution: async ({
        resolutionId,
        conflictId,
        tenantId,
        resolution,
        evidenceReference,
        resolvedBy,
      }) => {
        const conflict = this.externalResultConflicts.get(conflictId);
        if (!conflict || conflict.tenant_id !== tenantId) {
          throw new PersistenceInvariantError("Conflict record not found for tenant");
        }
        const key = `${tenantId}|${conflictId}`;
        const existing = this.externalResultConflictResolutions.get(key);
        if (existing) {
          return { inserted: false, record: clone(existing) };
        }
        const record: AttemptExternalResultConflictResolutionRecord = {
          resolution_id: resolutionId,
          conflict_id: conflictId,
          tenant_id: tenantId,
          resolution,
          evidence_reference: evidenceReference,
          resolved_by: resolvedBy,
          recorded_at: nowIso(),
        };
        this.externalResultConflictResolutions.set(key, record);
        return { inserted: true, record: clone(record) };
      },

      // -------------------------------------------------------------------
      // Stage 3C-3B reconciliation persistence primitives (additive only)
      // -------------------------------------------------------------------
      enqueueReconciliationJob: async ({
        id,
        tenantId,
        conversationId,
        operationId,
        sourceAttemptId,
        sourceKey,
        maxAttempts = 5,
        deadlineMs = 24 * 60 * 60 * 1000,
      }) => {
        // Dedupe by source_key
        for (const existing of this.reconciliationJobs.values()) {
          if (existing.tenant_id === tenantId && existing.source_key === sourceKey) {
            return { inserted: false, job: clone(existing) };
          }
        }
        // Dedupe by active job for same tenant + operation (do not reset attempts/lease/deadline)
        const ACTIVE = new Set<ReconciliationStatus>([
          "verification_pending",
          "verifying",
          "unknown",
        ]);
        let maxGen = 0;
        for (const existing of this.reconciliationJobs.values()) {
          if (existing.tenant_id === tenantId && existing.operation_id === operationId) {
            if (existing.generation > maxGen) maxGen = existing.generation;
            if (ACTIVE.has(existing.status)) {
              return { inserted: false, job: clone(existing) };
            }
          }
        }
        const nowMs = this.nowFn().getTime();
        const ts = new Date(nowMs).toISOString();
        const job: ReconciliationJobRecord = {
          id,
          tenant_id: tenantId,
          conversation_id: conversationId,
          operation_id: operationId,
          source_attempt_id: sourceAttemptId,
          generation: maxGen + 1,
          source_key: sourceKey,
          status: "verification_pending",
          attempts: 0,
          read_attempts_started: 0,
          max_attempts: maxAttempts,
          next_run_at: ts,
          deadline_at: new Date(nowMs + deadlineMs).toISOString(),
          lease_owner: null,
          lease_token: 0,
          lease_expires_at: null,
          last_error_code: null,
          last_observation_id: null,
          created_at: ts,
          updated_at: ts,
          completed_at: null,
        };
        this.reconciliationJobs.set(job.id, job);
        return { inserted: true, job: clone(job) };
      },

      claimReconciliationLeaseOnly: async ({
        tenantId,
        workerId,
        leaseDurationMs,
        targetOperationId,
      }): Promise<ClaimReconciliationLeaseResult> => {
        if (!Number.isFinite(leaseDurationMs) || leaseDurationMs <= 0) {
          throw new PersistenceInvariantError(
            "leaseDurationMs must be a positive finite number"
          );
        }
        const nowMs = this.nowFn().getTime();
        const nowStr = new Date(nowMs).toISOString();
        for (const job of this.reconciliationJobs.values()) {
          if (job.tenant_id !== tenantId) continue;
          if (targetOperationId && job.operation_id !== targetOperationId) continue;
          const isDue =
            (job.status === "verification_pending" || job.status === "unknown") &&
            Date.parse(job.next_run_at) <= nowMs;
          const isExpiredLease =
            job.status === "verifying" &&
            job.lease_expires_at !== null &&
            Date.parse(job.lease_expires_at) <= nowMs;

          if (!isDue && !isExpiredLease) continue;

          // Exhausted budget or deadline: TX 1 updates ONLY the job row.
          if (
            job.read_attempts_started >= job.max_attempts ||
            Date.parse(job.deadline_at) <= nowMs
          ) {
            const reasonCode =
              Date.parse(job.deadline_at) <= nowMs
                ? ("RECONCILIATION_DEADLINE_EXCEEDED" as const)
                : ("RECONCILIATION_MAX_ATTEMPTS" as const);
            job.status = "needs_review";
            job.last_error_code = reasonCode;
            job.lease_owner = null;
            job.lease_expires_at = null;
            job.completed_at = nowStr;
            job.updated_at = nowStr;
            return {
              status: "budget_exhausted",
              jobId: job.id,
              generation: job.generation,
              operationId: job.operation_id,
              conversationId: job.conversation_id,
              reasonCode,
            };
          }

          job.status = "verifying";
          job.attempts += 1;
          job.lease_owner = workerId;
          job.lease_token += 1;
          job.lease_expires_at = new Date(nowMs + leaseDurationMs).toISOString();
          job.updated_at = nowStr;
          return { status: "claimed", job: clone(job) };
        }
        return { status: "idle" };
      },

      getReconciliationJob: async (tenantId, jobId) => {
        const j = this.reconciliationJobs.get(jobId);
        return j && j.tenant_id === tenantId ? clone(j) : null;
      },

      getReconciliationJobForOperation: async (tenantId, operationId) => {
        let best: ReconciliationJobRecord | null = null;
        for (const j of this.reconciliationJobs.values()) {
          if (j.tenant_id === tenantId && j.operation_id === operationId) {
            if (!best || j.generation > best.generation) best = j;
          }
        }
        return best ? clone(best) : null;
      },

      recordReadBackStart: async ({ tenantId, jobId, claim }) => {
        const job = this.reconciliationJobs.get(jobId);
        const nowMs = this.nowFn().getTime();
        if (
          !job ||
          job.tenant_id !== tenantId ||
          job.status !== "verifying" ||
          job.lease_owner !== claim.workerId ||
          job.lease_token !== claim.leaseToken ||
          job.lease_expires_at === null ||
          Date.parse(job.lease_expires_at) <= nowMs
        ) {
          return false;
        }
        job.read_attempts_started += 1;
        job.updated_at = new Date(nowMs).toISOString();
        return true;
      },

      appendReadBackObservation: async (input) => {
        for (const existing of this.readBackObservations.values()) {
          if (
            existing.tenant_id === input.tenantId &&
            existing.observation_key === input.observationKey
          ) {
            if (existing.response_fingerprint === input.responseFingerprint) {
              return { result: "duplicate_idempotent" as const, record: clone(existing) };
            }
            return { result: "conflict" as const, record: clone(existing) };
          }
        }
        const record: ReadBackObservationRecord = {
          id: input.id,
          tenant_id: input.tenantId,
          job_id: input.jobId,
          job_generation: input.jobGeneration,
          operation_id: input.operationId,
          source_attempt_id: input.sourceAttemptId,
          observation_key: input.observationKey,
          requested_at: input.requestedAt,
          response_received_at: input.responseReceivedAt,
          source_updated_at: input.sourceUpdatedAt,
          source_version: input.sourceVersion,
          http_status: input.httpStatus,
          transport_outcome: input.transportOutcome,
          safe_error_code: input.safeErrorCode,
          response_fingerprint: input.responseFingerprint,
          capability_profile_version: input.capabilityProfileVersion,
          evidence_classification: input.evidenceClassification,
          evidence_codes: [...input.evidenceCodes],
          encrypted_evidence_projection: input.encryptedEvidenceProjection,
          created_at: nowIso(),
        };
        this.readBackObservations.set(record.id, record);
        return { result: "inserted" as const, record: clone(record) };
      },

      listReadBackObservations: async (tenantId, operationId) => {
        const out: ReadBackObservationRecord[] = [];
        for (const obs of this.readBackObservations.values()) {
          if (obs.tenant_id === tenantId && obs.operation_id === operationId) {
            out.push(clone(obs));
          }
        }
        return out;
      },

      applyReconciliationResult: async ({
        tenantId,
        jobId,
        operationId,
        claim,
        jobStatus,
        observationId,
        nextRunAt,
        errorCode,
        operationUpdate,
      }) => {
        const job = this.reconciliationJobs.get(jobId);
        const op = this.operations.get(operationId);
        const nowMs = this.nowFn().getTime();
        const ts = new Date(nowMs).toISOString();
        if (
          !job ||
          job.tenant_id !== tenantId ||
          job.operation_id !== operationId ||
          job.status !== "verifying" ||
          job.lease_owner !== claim.workerId ||
          job.lease_token !== claim.leaseToken ||
          job.lease_expires_at === null ||
          Date.parse(job.lease_expires_at) <= nowMs
        ) {
          return false;
        }
        if (!op || op.tenant_id !== tenantId) return false;

        // Validate operation CAS and invariants BEFORE mutating either job or operation.
        if (operationUpdate) {
          if (operationUpdate.tmsVerified && operationUpdate.verificationStatus !== "verified") {
            throw new PersistenceInvariantError(
              "tms_verified=true requires verification_status='verified'"
            );
          }
          if (
            (operationUpdate.expectedStatus !== undefined &&
              op.status !== operationUpdate.expectedStatus) ||
            (operationUpdate.expectedUpdatedAt !== undefined &&
              op.updated_at !== operationUpdate.expectedUpdatedAt)
          ) {
            return false;
          }
        }

        // Terminal states are never reopened by automated reconciliation.
        const isTerminal =
          jobStatus === "verified" ||
          jobStatus === "not_applied" ||
          jobStatus === "preexisting_satisfied" ||
          jobStatus === "needs_review";

        job.status = jobStatus;
        job.last_observation_id = observationId;
        job.last_error_code = errorCode ?? null;
        job.lease_owner = null;
        job.lease_expires_at = null;
        job.updated_at = ts;
        if (nextRunAt !== undefined && nextRunAt !== null) {
          job.next_run_at = nextRunAt;
        }
        if (isTerminal) {
          job.completed_at = ts;
        }

        // Update operation conservatively; NEVER touch this.outbox or clear suppressed_by_withdrawal.
        if (operationUpdate) {
          if (
            op.status !== "succeeded" &&
            op.status !== "failed" &&
            op.status !== "skipped" &&
            op.status !== "cancelled"
          ) {
            op.status = operationUpdate.status;
            op.verification_status = operationUpdate.verificationStatus;
            op.tms_verified = operationUpdate.tmsVerified;
            if (operationUpdate.tmsVerified) {
              op.verified_at = ts;
            }
            if (operationUpdate.disposition !== undefined) {
              op.disposition = operationUpdate.disposition;
            }
            if (operationUpdate.nextActionAt !== undefined) {
              op.next_action_at = operationUpdate.nextActionAt;
            }
            op.updated_at = ts;
          }
        }
        return true;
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

      // -------------------------------------------------------------------
      // Stage 3D-2: Messaging & reminder persistence extensions
      // -------------------------------------------------------------------
      getMessageById: async (tenantId, messageId) => {
        const msg = this.messages.get(messageId);
        return msg && msg.tenant_id === tenantId ? clone(msg) : null;
      },

      getMessageByProviderId: async (tenantId, providerName, providerMessageId) => {
        for (const msg of this.messages.values()) {
          if (
            msg.tenant_id === tenantId &&
            (msg.provider_name ?? "default") === providerName &&
            msg.provider_message_id === providerMessageId
          ) {
            return clone(msg);
          }
        }
        return null;
      },

      listRecentInboundMessages: async (tenantId, conversationId, limit) => {
        const clamped = Math.max(1, Math.min(10, Math.floor(limit)));
        const matches: MessageRecord[] = [];
        for (const msg of this.messages.values()) {
          if (
            msg.tenant_id === tenantId &&
            msg.conversation_id === conversationId &&
            msg.direction === "inbound"
          ) {
            matches.push(clone(msg));
          }
        }
        matches.sort((a, b) => {
          const cmp = a.created_at.localeCompare(b.created_at);
          return cmp !== 0 ? cmp : a.id.localeCompare(b.id);
        });
        return matches.slice(-clamped);
      },

      claimOutboundMessageLeaseOnly: async ({
        tenantId,
        workerId,
        leaseDurationMs,
      }): Promise<ClaimOutboundMessageLeaseResult> => {
        if (!Number.isFinite(leaseDurationMs) || leaseDurationMs <= 0) {
          throw new PersistenceInvariantError(
            "leaseDurationMs must be a positive finite number"
          );
        }
        const nowMs = this.nowFn().getTime();
        const nowStr = new Date(nowMs).toISOString();
        for (const evt of this.outbox.values()) {
          // Strictly outbound_message only — never touches tms_operation rows.
          if (evt.tenant_id !== tenantId || evt.kind !== "outbound_message") continue;
          const isPendingDue =
            evt.status === "pending" && Date.parse(evt.next_run_at) <= nowMs;
          const isExpiredLease =
            evt.status === "in_flight" &&
            evt.lease_expires_at !== null &&
            Date.parse(evt.lease_expires_at) <= nowMs;

          if (!isPendingDue && !isExpiredLease) continue;

          if (evt.attempts >= evt.max_attempts) {
            evt.status = "dead_letter";
            evt.last_error_code = "MAX_ATTEMPTS_EXHAUSTED";
            evt.lease_owner = null;
            evt.lease_expires_at = null;
            evt.updated_at = nowStr;
            const linkedMsg = evt.message_id ? this.messages.get(evt.message_id) : undefined;
            if (
              linkedMsg &&
              linkedMsg.tenant_id === tenantId &&
              linkedMsg.delivery_status !== "accepted" &&
              linkedMsg.delivery_status !== "delivered" &&
              linkedMsg.delivery_status !== "read"
            ) {
              linkedMsg.delivery_status = linkedMsg.dispatch_authorized_at ? "unknown" : "failed";
              linkedMsg.last_error_code = "MAX_ATTEMPTS_EXHAUSTED";
              linkedMsg.version = (linkedMsg.version ?? 1) + 1;
            }
            return {
              status: "max_attempts_exhausted",
              outboxId: evt.id,
              messageId: evt.message_id ?? "",
              conversationId: evt.conversation_id,
            };
          }

          evt.status = "in_flight";
          evt.attempts += 1;
          evt.lease_owner = workerId;
          evt.lease_token += 1;
          evt.lease_expires_at = new Date(nowMs + leaseDurationMs).toISOString();
          evt.updated_at = nowStr;
          return { status: "claimed", outbox: clone(evt) };
        }
        return { status: "idle" };
      },

      authorizeOutboundAttemptAtomic: async ({
        tenantId,
        conversationId,
        messageId,
        outboxId,
        attemptId,
        claim,
        payloadHash,
        expectedMessageVersion,
        providerName,
        providerAccountId,
        requireAccountBinding,
        providerSupportsIdempotency,
        idempotencyKey,
        idempotencyRetentionExpiresAt,
      }) => {
        // Global lock order (Stage 3D-4A Rev 4):
        // provider_account_binding (1) -> conversation (2) -> outbox (5) -> message (6)
        const nowMs = this.nowFn().getTime();
        const ts = new Date(nowMs).toISOString();
        const conv = this.conversations.get(conversationId);
        const msg = this.messages.get(messageId);
        const evt = this.outbox.get(outboxId);

        if (!conv || conv.tenant_id !== tenantId) {
          return { authorized: false as const, reason: "CONVERSATION_NOT_FOUND" };
        }
        if (
          !msg ||
          msg.tenant_id !== tenantId ||
          msg.conversation_id !== conversationId ||
          msg.direction !== "outbound"
        ) {
          return { authorized: false as const, reason: "MESSAGE_NOT_FOUND" };
        }

        // Enforce provider_account_id immutability and active binding.
        // Never silently bind a legacy message (msg.provider_account_id === null) from caller input.
        const msgAccountId = msg.provider_account_id ?? null;
        if (requireAccountBinding && msgAccountId === null) {
          return { authorized: false as const, reason: "MISSING_PROVIDER_ACCOUNT_ID" };
        }
        if (providerAccountId !== undefined && providerAccountId !== null) {
          if (!PROVIDER_ACCOUNT_ID_RE.test(providerAccountId)) {
            return { authorized: false as const, reason: "INVALID_PROVIDER_ACCOUNT_ID" };
          }
          if (msgAccountId === null) {
            return { authorized: false as const, reason: "MESSAGE_MISSING_PROVIDER_ACCOUNT" };
          }
          if (msgAccountId !== providerAccountId) {
            return { authorized: false as const, reason: "PROVIDER_ACCOUNT_MISMATCH" };
          }
        }
        const resolvedAccountId = msgAccountId;
        if (resolvedAccountId !== null) {
          if (!PROVIDER_ACCOUNT_ID_RE.test(resolvedAccountId)) {
            return { authorized: false as const, reason: "INVALID_PROVIDER_ACCOUNT_ID" };
          }
          const msgProv = msg.provider_name ?? providerName ?? "";
          if (!PROVIDER_NAME_RE.test(msgProv)) {
            return { authorized: false as const, reason: "INVALID_PROVIDER_NAME" };
          }
          const bindingKey = `${msgProv}:${resolvedAccountId}`;
          const binding = this.providerAccountBindings.get(bindingKey);
          if (!binding || binding.tenant_id !== tenantId || binding.provider_name !== msgProv) {
            return { authorized: false as const, reason: "PROVIDER_ACCOUNT_NOT_FOUND" };
          }
          if (!binding.active) {
            return { authorized: false as const, reason: "PROVIDER_ACCOUNT_DISABLED" };
          }
        }
        if (
          !evt ||
          evt.tenant_id !== tenantId ||
          evt.conversation_id !== conversationId ||
          evt.kind !== "outbound_message" ||
          evt.message_id !== messageId ||
          evt.status !== "in_flight" ||
          evt.lease_owner !== claim.workerId ||
          evt.lease_token !== claim.leaseToken ||
          evt.lease_expires_at === null ||
          Date.parse(evt.lease_expires_at) <= nowMs
        ) {
          return { authorized: false as const, reason: "STALE_OR_INVALID_LEASE" };
        }
        if (
          expectedMessageVersion !== undefined &&
          (msg.version ?? 1) !== expectedMessageVersion
        ) {
          return { authorized: false as const, reason: "MESSAGE_VERSION_CONFLICT" };
        }
        if (
          conv.state === "OPTED_OUT" ||
          conv.state === "HUMAN_TAKEOVER" ||
          conv.state === "RESOLVED" ||
          conv.state === "CLOSED" ||
          conv.state === "FAILED" ||
          conv.ai_paused ||
          msg.suppressed_by_control
        ) {
          return { authorized: false as const, reason: "SUPPRESSED_BY_CONTROL" };
        }
        if (
          msg.delivery_status === "accepted" ||
          msg.delivery_status === "delivered" ||
          msg.delivery_status === "read" ||
          msg.delivery_status === "cancelled" ||
          msg.delivery_status === "failed"
        ) {
          return { authorized: false as const, reason: "MESSAGE_NOT_DISPATCHABLE" };
        }

        const msgProvider = msg.provider_name ?? "default";
        const resolvedProvider = providerName ?? msgProvider;
        if (msg.provider_name && providerName && providerName !== msg.provider_name) {
          return { authorized: false as const, reason: "PROVIDER_MISMATCH" };
        }

        const existingAttempts: OutboundProviderAttemptRecord[] = [];
        for (const a of this.outboundAttempts.values()) {
          if (a.tenant_id === tenantId && a.message_id === messageId) {
            existingAttempts.push(a);
          }
        }
        existingAttempts.sort((a, b) => a.attempt_number - b.attempt_number);

        // Reject if any prior attempt is unresolved (started_authorized) or already accepted
        for (const a of existingAttempts) {
          if (a.result_category === "started_authorized") {
            return { authorized: false as const, reason: "UNRESOLVED_ATTEMPT_EXISTS" };
          }
          if (a.result_category === "accepted") {
            return { authorized: false as const, reason: "ALREADY_ACCEPTED" };
          }
        }

        const lastAttempt = existingAttempts[existingAttempts.length - 1];
        let persistedSupportsIdemp = providerSupportsIdempotency;
        let persistedKey = idempotencyKey ?? null;
        let persistedRetention = idempotencyRetentionExpiresAt ?? null;

        if (lastAttempt) {
          if (lastAttempt.provider_name !== resolvedProvider) {
            return { authorized: false as const, reason: "PROVIDER_MISMATCH" };
          }
          if (lastAttempt.payload_hash !== payloadHash) {
            return { authorized: false as const, reason: "PAYLOAD_HASH_MISMATCH" };
          }
          if (lastAttempt.result_category !== "retryable_no_mutation") {
            // Uncertain / prior-dispatched retry MUST reuse the LATEST uncertain attempt's immutable guarantees.
            // Earlier retryable_no_mutation attempts must never supply guarantees for a later uncertain attempt.
            if (
              lastAttempt.provider_supports_idempotency !== true ||
              providerSupportsIdempotency === false
            ) {
              return { authorized: false as const, reason: "PROVIDER_IDEMPOTENCY_UNSUPPORTED" };
            }
            const prevKey = lastAttempt.idempotency_key ?? null;
            const nextKey = idempotencyKey ?? null;
            if (!prevKey || !nextKey || prevKey !== nextKey) {
              return { authorized: false as const, reason: "IDEMPOTENCY_KEY_MISMATCH" };
            }
            const prevRet = lastAttempt.idempotency_retention_expires_at ?? null;
            if (!prevRet || !Number.isFinite(Date.parse(prevRet)) || Date.parse(prevRet) <= nowMs) {
              return { authorized: false as const, reason: "IDEMPOTENCY_RETENTION_EXPIRED" };
            }
            persistedSupportsIdemp = true;
            persistedKey = prevKey;
            persistedRetention = prevRet;
          }
        }

        const maxAtt = lastAttempt ? lastAttempt.attempt_number : 0;
        assertUniqueId(this.outboundAttempts, attemptId, "outbound_attempt");

        const attempt: OutboundProviderAttemptRecord = {
          attempt_id: attemptId,
          tenant_id: tenantId,
          conversation_id: conversationId,
          message_id: messageId,
          outbox_id: outboxId,
          attempt_number: maxAtt + 1,
          lease_owner: claim.workerId,
          lease_token: claim.leaseToken,
          payload_hash: payloadHash,
          dispatch_authorized_at: ts,
          result_category: "started_authorized",
          provider_message_id: null,
          safe_error_code: null,
          response_received_at: null,
          provider_name: resolvedProvider,
          provider_account_id: resolvedAccountId,
          provider_supports_idempotency: persistedSupportsIdemp,
          idempotency_key: persistedKey,
          idempotency_retention_expires_at: persistedRetention,
          created_at: ts,
        };
        this.outboundAttempts.set(attempt.attempt_id, attempt);
        msg.provider_name = msg.provider_name ?? resolvedProvider;
        msg.dispatch_authorized_at = msg.dispatch_authorized_at ?? ts;
        msg.delivery_status = "in_flight";
        msg.version = (msg.version ?? 1) + 1;
        return { authorized: true as const, attempt: clone(attempt), message: clone(msg) };
      },

      recordOutboundAttemptResult: async ({
        tenantId,
        attemptId,
        messageId,
        outboxId,
        claim,
        resultCategory,
        providerName,
        providerMessageId,
        errorCode,
        responseReceivedAt,
        retryAfterMs,
      }) => {
        const attempt = this.outboundAttempts.get(attemptId);
        if (
          !attempt ||
          attempt.tenant_id !== tenantId ||
          attempt.message_id !== messageId ||
          attempt.outbox_id !== outboxId
        ) {
          throw new PersistenceInvariantError("Outbound attempt not found for tenant/message/outbox");
        }
        if (attempt.result_category !== "started_authorized") {
          return { applied: false, attempt: clone(attempt), correlatedReceiptIds: [] };
        }
        const msg = this.messages.get(messageId);
        const evt = this.outbox.get(outboxId);
        if (!msg || !evt || msg.tenant_id !== tenantId || evt.tenant_id !== tenantId) {
          throw new PersistenceInvariantError("Message or outbox not found for tenant");
        }
        const nowMs = this.nowFn().getTime();
        const ts = new Date(nowMs).toISOString();
        const pName = providerName ?? attempt.provider_name;
        if (pName !== attempt.provider_name || (msg.provider_name && msg.provider_name !== pName)) {
          throw new PersistenceInvariantError("Provider identity mismatch for outbound attempt result");
        }
        const pAcct = attempt.provider_account_id ?? null;
        if (
          (msg.provider_account_id ?? null) !== pAcct ||
          (pAcct !== null && !PROVIDER_ACCOUNT_ID_RE.test(pAcct))
        ) {
          throw new PersistenceInvariantError("Provider account identity mismatch for outbound attempt result");
        }

        attempt.result_category = resultCategory;
        attempt.provider_message_id = providerMessageId ?? null;
        attempt.safe_error_code = errorCode ?? null;
        attempt.response_received_at = responseReceivedAt;

        const leaseValid =
          evt.status === "in_flight" &&
          evt.lease_owner === claim.workerId &&
          evt.lease_token === claim.leaseToken &&
          evt.lease_expires_at !== null &&
          Date.parse(evt.lease_expires_at) > nowMs;

        if (!leaseValid) {
          return { applied: false, attempt: clone(attempt), correlatedReceiptIds: [] };
        }

        const correlatedReceiptIds: string[] = [];
        if (resultCategory === "accepted" && providerMessageId) {
          for (const other of this.messages.values()) {
            if (
              other.id !== msg.id &&
              other.tenant_id === tenantId &&
              (other.provider_name ?? "default") === pName &&
              (other.provider_account_id ?? null) === pAcct &&
              other.provider_message_id === providerMessageId
            ) {
              throw new PersistenceInvariantError(
                "Duplicate (tenant_id, provider_name, provider_account_id, provider_message_id)"
              );
            }
          }
          msg.provider_name = pName;
          msg.provider_message_id = providerMessageId;
          if (
            msg.delivery_status !== "delivered" &&
            msg.delivery_status !== "read" &&
            msg.delivery_status !== "failed"
          ) {
            msg.delivery_status = "accepted";
          }
          msg.accepted_at = msg.accepted_at ?? responseReceivedAt;
          msg.version = (msg.version ?? 1) + 1;
          evt.status = "sent";
          evt.lease_owner = null;
          evt.lease_expires_at = null;
          evt.updated_at = ts;

          for (const rec of this.deliveryReceipts.values()) {
            if (
              rec.tenant_id === tenantId &&
              rec.provider_name === pName &&
              (rec.provider_account_id ?? null) === pAcct &&
              rec.provider_message_id === providerMessageId &&
              rec.correlation_state === "unmatched"
            ) {
              rec.message_id = msg.id;
              correlatedReceiptIds.push(rec.id);
              const previousStatus = msg.delivery_status ?? "pending";
              const action = applyReceiptPrecedence(msg, rec);
              if (action === "conflict") {
                rec.correlation_state = "conflict";
                addDeliveryReceiptStateConflict(
                  this.deliveryReceiptConflicts,
                  rec,
                  previousStatus,
                  ts
                );
              } else {
                rec.correlation_state = "matched";
              }
            }
          }
        } else if (resultCategory === "retryable_no_mutation") {
          msg.delivery_status = "retry_pending";
          msg.last_error_code = errorCode ?? null;
          msg.version = (msg.version ?? 1) + 1;
          evt.status = "pending";
          evt.next_run_at = new Date(nowMs + (retryAfterMs ?? 60_000)).toISOString();
          evt.lease_owner = null;
          evt.lease_expires_at = null;
          evt.last_error_code = errorCode ?? null;
          evt.updated_at = ts;
        } else if (resultCategory === "failed_permanent") {
          msg.delivery_status = "failed";
          msg.last_error_code = errorCode ?? null;
          msg.version = (msg.version ?? 1) + 1;
          evt.status = "failed";
          evt.lease_owner = null;
          evt.lease_expires_at = null;
          evt.last_error_code = errorCode ?? null;
          evt.updated_at = ts;
        } else {
          msg.delivery_status = "unknown";
          msg.last_error_code = errorCode ?? null;
          msg.version = (msg.version ?? 1) + 1;
          evt.status = "unknown";
          evt.lease_owner = null;
          evt.lease_expires_at = null;
          evt.last_error_code = errorCode ?? null;
          evt.updated_at = ts;
        }
        return { applied: true, attempt: clone(attempt), correlatedReceiptIds };
      },

      markOutboundAttemptUncertainOnRecovery: async ({
        tenantId,
        attemptId,
        messageId,
        outboxId,
        claim,
        errorCode,
      }) => {
        const attempt = this.outboundAttempts.get(attemptId);
        if (
          !attempt ||
          attempt.tenant_id !== tenantId ||
          attempt.message_id !== messageId ||
          attempt.outbox_id !== outboxId
        ) {
          throw new PersistenceInvariantError("Outbound attempt not found for recovery");
        }
        const msg = this.messages.get(messageId);
        const evt = this.outbox.get(outboxId);
        if (!msg || !evt || msg.tenant_id !== tenantId || evt.tenant_id !== tenantId) {
          throw new PersistenceInvariantError("Message or outbox not found for tenant");
        }
        // Idempotent if already marked unknown
        if (attempt.result_category === "unknown") {
          return { transitioned: false, alreadyUnknown: true, attempt: clone(attempt) };
        }
        // Only transition started_authorized -> unknown
        if (attempt.result_category !== "started_authorized") {
          return { transitioned: false, alreadyUnknown: false, attempt: clone(attempt) };
        }
        const nowMs = this.nowFn().getTime();
        const ts = new Date(nowMs).toISOString();
        const leaseValid =
          evt.status === "in_flight" &&
          evt.lease_owner === claim.workerId &&
          evt.lease_token === claim.leaseToken &&
          evt.lease_expires_at !== null &&
          Date.parse(evt.lease_expires_at) > nowMs;
        if (!leaseValid) {
          return { transitioned: false, alreadyUnknown: false, attempt: clone(attempt) };
        }

        // Transition started_authorized -> unknown using reconciled_at (NEVER response_received_at)
        attempt.result_category = "unknown";
        attempt.reconciled_at = ts;
        attempt.safe_error_code = errorCode ?? "CRASH_RECOVERY_UNCERTAIN";

        msg.delivery_status = "unknown";
        msg.last_error_code = errorCode ?? "CRASH_RECOVERY_UNCERTAIN";
        msg.version = (msg.version ?? 1) + 1;

        evt.status = "unknown";
        evt.lease_owner = null;
        evt.lease_expires_at = null;
        evt.last_error_code = errorCode ?? "CRASH_RECOVERY_UNCERTAIN";
        evt.updated_at = ts;

        return { transitioned: true, alreadyUnknown: false, attempt: clone(attempt) };
      },

      listOutboundAttempts: async (tenantId, messageId) => {
        const out: OutboundProviderAttemptRecord[] = [];
        for (const a of this.outboundAttempts.values()) {
          if (a.tenant_id === tenantId && a.message_id === messageId) out.push(clone(a));
        }
        return out.sort((a, b) => a.attempt_number - b.attempt_number);
      },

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
          throw new PersistenceInvariantError(
            "providerAccountId must match /^[a-z0-9][a-z0-9_-]{0,63}$/"
          );
        }
        if (
          failedSemantics !== undefined &&
          failedSemantics !== "definitive_delivery_failure" &&
          failedSemantics !== "contradictory_or_ambiguous"
        ) {
          throw new PersistenceInvariantError("Invalid failedSemantics value");
        }
        if (failedSemantics !== undefined && status !== "failed") {
          throw new PersistenceInvariantError("failedSemantics is only valid for failed delivery receipts");
        }
        const persistedFailedSemantics =
          status === "failed"
            ? failedSemantics ?? "contradictory_or_ambiguous"
            : undefined;
        for (const existing of this.deliveryReceipts.values()) {
          if (
            existing.tenant_id === tenantId &&
            existing.provider_name === providerName &&
            (existing.provider_account_id ?? null) === acctId &&
            existing.provider_receipt_id === providerReceiptId
          ) {
            const existingFailedSemantics =
              existing.status === "failed"
                ? existing.failed_semantics ?? "contradictory_or_ambiguous"
                : undefined;
            if (
              existing.payload_fingerprint === payloadFingerprint &&
              existing.provider_message_id === providerMessageId &&
              existing.status === status &&
              existingFailedSemantics === persistedFailedSemantics
            ) {
              return { result: "duplicate_idempotent" as const, receipt: clone(existing) };
            }
            const conflictId = `${id}:conflict:${this.deliveryReceiptConflicts.size + 1}`;
            this.deliveryReceiptConflicts.set(conflictId, {
              id: conflictId,
              tenant_id: tenantId,
              provider_name: providerName,
              provider_account_id: acctId,
              provider_receipt_id: providerReceiptId,
              original_fingerprint: existing.payload_fingerprint,
              conflicting_fingerprint: payloadFingerprint,
              received_at: nowIso(),
            });
            return { result: "conflict" as const, receipt: clone(existing) };
          }
        }
        const ts = nowIso();
        let matchedMsg: MessageRecord | undefined;
        for (const m of this.messages.values()) {
          if (
            m.tenant_id === tenantId &&
            (m.provider_name ?? "default") === providerName &&
            (m.provider_account_id ?? null) === acctId &&
            m.provider_message_id === providerMessageId
          ) {
            matchedMsg = m;
            break;
          }
        }
        const record: ProviderDeliveryReceiptRecord = {
          id,
          tenant_id: tenantId,
          provider_name: providerName,
          provider_account_id: acctId,
          provider_receipt_id: providerReceiptId,
          provider_message_id: providerMessageId,
          message_id: matchedMsg?.id ?? null,
          status,
          ...(persistedFailedSemantics ? { failed_semantics: persistedFailedSemantics } : {}),
          payload_fingerprint: payloadFingerprint,
          correlation_state: matchedMsg ? "matched" : "unmatched",
          occurred_at: occurredAt ?? null,
          safe_error_code: errorCode ?? null,
          received_at: ts,
        };
        this.deliveryReceipts.set(record.id, record);

        if (matchedMsg) {
          const previousStatus = matchedMsg.delivery_status ?? "pending";
          const action = applyReceiptPrecedence(matchedMsg, record);
          if (action === "conflict") {
            record.correlation_state = "conflict";
            addDeliveryReceiptStateConflict(
              this.deliveryReceiptConflicts,
              record,
              previousStatus,
              ts
            );
            return { result: "conflict" as const, receipt: clone(record) };
          }
          return { result: "inserted_matched" as const, receipt: clone(record) };
        }
        return { result: "inserted_unmatched" as const, receipt: clone(record) };
      },

      listUnmatchedDeliveryReceipts: async (tenantId, providerName) => {
        const out: ProviderDeliveryReceiptRecord[] = [];
        for (const r of this.deliveryReceipts.values()) {
          if (
            r.tenant_id === tenantId &&
            r.provider_name === providerName &&
            r.correlation_state === "unmatched"
          ) {
            out.push(clone(r));
          }
        }
        return out;
      },

      listDeliveryReceiptConflicts: async (tenantId, providerName) => {
        const out: DeliveryReceiptConflictRecord[] = [];
        for (const c of this.deliveryReceiptConflicts.values()) {
          if (
            c.tenant_id === tenantId &&
            (providerName === undefined || c.provider_name === providerName)
          ) {
            out.push(clone(c));
          }
        }
        return out;
      },

      correlateAcceptedOutboundAttempt: async (params) => {
        const {
          tenantId,
          attemptId,
          messageId,
          outboxId,
          providerName,
          providerAccountId,
        } = params;
        const attempt = this.outboundAttempts.get(attemptId);
        if (
          !attempt ||
          attempt.tenant_id !== tenantId ||
          attempt.message_id !== messageId ||
          attempt.outbox_id !== outboxId
        ) {
          throw new PersistenceInvariantError("Outbound attempt not found for correlation");
        }
        if (attempt.result_category !== "accepted" || !attempt.provider_message_id) {
          throw new PersistenceInvariantError("Attempt must be accepted with provider_message_id");
        }
        const msg = this.messages.get(messageId);
        const evt = this.outbox.get(outboxId);
        if (!msg || !evt || msg.tenant_id !== tenantId || evt.tenant_id !== tenantId) {
          throw new PersistenceInvariantError("Message or outbox not found for tenant");
        }
        const ts = nowIso();
        const pName = providerName ?? attempt.provider_name;
        // An omitted account means legacy callers inherit the persisted attempt account.
        // An explicitly supplied null is an actual identity and must not fall back.
        const pAcct = providerAccountId !== undefined
          ? providerAccountId
          : attempt.provider_account_id ?? null;
        if (pAcct !== null && !PROVIDER_ACCOUNT_ID_RE.test(pAcct)) {
          throw new PersistenceInvariantError("Invalid provider account identity for outbound attempt correlation");
        }
        if (pName !== attempt.provider_name || (msg.provider_name && msg.provider_name !== pName)) {
          throw new PersistenceInvariantError("Provider identity mismatch for outbound attempt correlation");
        }
        if (
          (attempt.provider_account_id ?? null) !== pAcct ||
          (msg.provider_account_id ?? null) !== pAcct
        ) {
          throw new PersistenceInvariantError("Provider account identity mismatch for outbound attempt correlation");
        }
        if (
          msg.provider_message_id !== null &&
          msg.provider_message_id !== attempt.provider_message_id
        ) {
          throw new PersistenceInvariantError(
            "Message already correlated to a different provider_message_id"
          );
        }
        for (const other of this.messages.values()) {
          if (
            other.id !== msg.id &&
            other.tenant_id === tenantId &&
            (other.provider_name ?? "default") === pName &&
            (other.provider_account_id ?? null) === pAcct &&
            other.provider_message_id === attempt.provider_message_id
          ) {
            throw new PersistenceInvariantError(
              "Duplicate (tenant_id, provider_name, provider_account_id, provider_message_id)"
            );
          }
        }
        const correlatedReceiptIds: string[] = [];

        msg.provider_name = pName;
        msg.provider_message_id = attempt.provider_message_id;
        if (msg.delivery_status !== "delivered" && msg.delivery_status !== "read" && msg.delivery_status !== "failed") {
          msg.delivery_status = "accepted";
        }
        msg.accepted_at = msg.accepted_at ?? attempt.response_received_at ?? ts;
        msg.version = (msg.version ?? 1) + 1;

        if (evt.status !== "sent") {
          evt.status = "sent";
          evt.lease_owner = null;
          evt.lease_expires_at = null;
          evt.updated_at = ts;
        }

        for (const rec of this.deliveryReceipts.values()) {
          if (
            rec.tenant_id === tenantId &&
            rec.provider_name === pName &&
            (rec.provider_account_id ?? null) === pAcct &&
            rec.provider_message_id === attempt.provider_message_id &&
            rec.correlation_state === "unmatched"
          ) {
            rec.message_id = msg.id;
            rec.correlation_state = "matched";
            correlatedReceiptIds.push(rec.id);
            const previousStatus = msg.delivery_status ?? "accepted";
            const action = applyReceiptPrecedence(msg, rec);
            if (action === "conflict") {
              rec.correlation_state = "conflict";
              addDeliveryReceiptStateConflict(
                this.deliveryReceiptConflicts,
                rec,
                previousStatus,
                ts
              );
            } else {
              rec.correlation_state = "matched";
            }
          }
        }
        return { correlated: true, correlatedReceiptIds, message: clone(msg) };
      },

      cancelEligibleRemindersOnInboundReply: async ({ tenantId, conversationId }) => {
        assertConversationForTenant(tenantId, conversationId);
        const ts = nowIso();
        const cancelledReminderIds: string[] = [];
        const cancelledOutboxIds: string[] = [];
        const alreadyAuthorizedMessageIds: string[] = [];

        for (const rem of this.reminders.values()) {
          if (rem.tenant_id !== tenantId || rem.conversation_id !== conversationId) continue;
          if (rem.status === "cancelled" || rem.status === "sent") continue;
          const outbox = rem.outbox_event_id ? this.outbox.get(rem.outbox_event_id) : undefined;
          const msg = outbox?.message_id ? this.messages.get(outbox.message_id) : undefined;

          if (msg?.dispatch_authorized_at) {
            msg.suppressed_by_control = true;
            alreadyAuthorizedMessageIds.push(msg.id);
            continue;
          }

          rem.status = "cancelled";
          rem.lease_owner = null;
          rem.lease_expires_at = null;
          rem.updated_at = ts;
          cancelledReminderIds.push(rem.id);

          if (outbox && outbox.status !== "cancelled" && outbox.status !== "sent") {
            outbox.status = "cancelled";
            outbox.lease_owner = null;
            outbox.lease_expires_at = null;
            outbox.updated_at = ts;
            cancelledOutboxIds.push(outbox.id);
          }
          if (msg && !msg.dispatch_authorized_at) {
            msg.delivery_status = "cancelled";
            msg.suppressed_by_control = true;
            msg.version = (msg.version ?? 1) + 1;
          }
        }
        return { cancelledReminderIds, cancelledOutboxIds, alreadyAuthorizedMessageIds };
      },

      applyControlWithdrawalToOutbound: async ({ tenantId, conversationId }) => {
        assertConversationForTenant(tenantId, conversationId);
        const ts = nowIso();
        const cancelledMessageIds: string[] = [];
        const cancelledOutboxIds: string[] = [];
        const cancelledReminderIds: string[] = [];
        const suppressedInFlightMessageIds: string[] = [];

        for (const rem of this.reminders.values()) {
          if (rem.tenant_id !== tenantId || rem.conversation_id !== conversationId) continue;
          if (rem.status === "pending" || rem.status === "in_flight" || rem.status === "enqueued") {
            const ob = rem.outbox_event_id ? this.outbox.get(rem.outbox_event_id) : undefined;
            const msg = ob?.message_id ? this.messages.get(ob.message_id) : undefined;
            if (!msg?.dispatch_authorized_at) {
              rem.status = "cancelled";
              rem.lease_owner = null;
              rem.lease_expires_at = null;
              rem.updated_at = ts;
              cancelledReminderIds.push(rem.id);
            }
          }
        }

        for (const msg of this.messages.values()) {
          if (
            msg.tenant_id !== tenantId ||
            msg.conversation_id !== conversationId ||
            msg.direction !== "outbound"
          ) {
            continue;
          }
          if (
            msg.delivery_status === "accepted" ||
            msg.delivery_status === "delivered" ||
            msg.delivery_status === "read" ||
            msg.delivery_status === "cancelled" ||
            msg.delivery_status === "failed"
          ) {
            continue;
          }
          msg.suppressed_by_control = true;
          const ob = [...this.outbox.values()].find(
            (e) => e.tenant_id === tenantId && e.kind === "outbound_message" && e.message_id === msg.id
          );
          if (!msg.dispatch_authorized_at) {
            msg.delivery_status = "cancelled";
            msg.version = (msg.version ?? 1) + 1;
            cancelledMessageIds.push(msg.id);
            if (ob && ob.status !== "cancelled") {
              ob.status = "cancelled";
              ob.lease_owner = null;
              ob.lease_expires_at = null;
              ob.updated_at = ts;
              cancelledOutboxIds.push(ob.id);
            }
          } else {
            msg.version = (msg.version ?? 1) + 1;
            suppressedInFlightMessageIds.push(msg.id);
          }
        }
        return {
          cancelledMessageIds,
          cancelledOutboxIds,
          cancelledReminderIds,
          suppressedInFlightMessageIds,
        };
      },

      // ---------------------------------------------------------------------
      // Stage 3D-4A-2: Account-aware inbox deduplication & integrity conflicts
      // ---------------------------------------------------------------------
      insertInboxEventV2: async (event) => {
        if (!event.id.trim()) {
          throw new PersistenceInvariantError("event.id must be non-empty");
        }
        if (!event.tenant_id.trim()) {
          throw new PersistenceInvariantError("tenant_id must be non-empty");
        }
        if (!event.canonical_event_id.trim()) {
          throw new PersistenceInvariantError("canonical_event_id must be non-empty");
        }
        if (!event.payload_hash.trim()) {
          throw new PersistenceInvariantError("payload_hash must be non-empty");
        }
        if (!PROVIDER_NAME_RE.test(event.provider_name)) {
          throw new PersistenceInvariantError(
            "provider_name must match /^[a-z0-9][a-z0-9_-]{0,63}$/"
          );
        }
        if (!PROVIDER_ACCOUNT_ID_RE.test(event.provider_account_id)) {
          throw new PersistenceInvariantError(
            "provider_account_id must match /^[a-z0-9][a-z0-9_-]{0,63}$/"
          );
        }
        const binding = this.providerAccountBindings.get(
          `${event.provider_name}:${event.provider_account_id}`
        );
        if (
          !binding ||
          binding.tenant_id !== event.tenant_id ||
          binding.provider_name !== event.provider_name ||
          binding.provider_account_id !== event.provider_account_id
        ) {
          throw new PersistenceInvariantError(
            "Provider account binding not found or tenant/provider mismatch"
          );
        }
        if (!binding.active) {
          throw new PersistenceInvariantError("Provider account binding is inactive");
        }
        if (event.conversation_id !== null) {
          assertConversationForTenant(event.tenant_id, event.conversation_id);
        }
        const dedupeKey = JSON.stringify([
          event.tenant_id,
          event.provider_name,
          event.provider_account_id,
          event.event_type,
          event.canonical_event_id,
        ]);
        const existingId = this.inboxV2Dedupe.get(dedupeKey);
        if (existingId) {
          const existing = this.inbox.get(existingId);
          if (!existing) {
            throw new PersistenceInvariantError("Inbox dedupe index points to missing record");
          }
          if (existing.payload_hash === event.payload_hash) {
            return { outcome: "duplicate_idempotent" as const, record: clone(existing) };
          }
          // Same canonical key with different payload hash -> durable conflict, never overwrite original
          for (const c of this.messageIntegrityConflicts.values()) {
            if (
              c.tenant_id === event.tenant_id &&
              c.provider_name === event.provider_name &&
              c.provider_account_id === event.provider_account_id &&
              c.event_type === event.event_type &&
              c.canonical_event_id === event.canonical_event_id &&
              c.conflicting_fingerprint === event.payload_hash
            ) {
              return {
                outcome: "integrity_conflict" as const,
                original: clone(existing),
                conflict: clone(c),
              };
            }
          }
          const conflictId = `mic:${event.id}:${this.messageIntegrityConflicts.size + 1}`;
          const conflict: MessageIntegrityConflictRecord = {
            id: conflictId,
            tenant_id: event.tenant_id,
            provider_name: event.provider_name,
            provider_account_id: event.provider_account_id,
            event_type: event.event_type,
            canonical_event_id: event.canonical_event_id,
            original_inbox_event_id: existing.id,
            conflicting_event_id: event.id,
            original_fingerprint: existing.payload_hash,
            conflicting_fingerprint: event.payload_hash,
            conflicting_payload_encrypted: event.event_payload_encrypted ?? null,
            detected_at: nowIso(),
            resolution_status: "unresolved",
            resolved_by: null,
            resolved_at: null,
            resolution_note: null,
          };
          this.messageIntegrityConflicts.set(conflict.id, conflict);
          return {
            outcome: "integrity_conflict" as const,
            original: clone(existing),
            conflict: clone(conflict),
          };
        }

        assertUniqueId(this.inbox, event.id, "inbox_event");
        const ts = nowIso();
        const rec: InboxEventRecord = {
          ...event,
          provider_name: event.provider_name,
          provider_account_id: event.provider_account_id,
          processing_owner: null,
          processing_token: 0,
          processing_lease_expires_at: null,
          processing_attempts: 0,
          max_processing_attempts: 3,
          next_retry_at: null,
          last_error_code: null,
          received_at: event.received_at ?? ts,
          processed_at: null,
          processing_status: "received",
        };
        this.inbox.set(rec.id, rec);
        this.inboxV2Dedupe.set(dedupeKey, rec.id);
        return { outcome: "inserted" as const, record: clone(rec) };
      },

      listMessageIntegrityConflicts: async (tenantId, providerName, providerAccountId) => {
        const out: MessageIntegrityConflictRecord[] = [];
        for (const c of this.messageIntegrityConflicts.values()) {
          if (
            c.tenant_id === tenantId &&
            (providerName === undefined || c.provider_name === providerName) &&
            (providerAccountId === undefined || c.provider_account_id === providerAccountId)
          ) {
            out.push(clone(c));
          }
        }
        return out;
      },

      resolveMessageIntegrityConflict: async ({
        tenantId,
        conflictId,
        resolutionStatus,
        resolvedBy,
        resolutionNote,
      }) => {
        if (!resolvedBy.trim()) {
          throw new PersistenceInvariantError("resolvedBy is required to resolve an integrity conflict");
        }
        if (!resolutionNote.trim()) {
          throw new PersistenceInvariantError("resolutionNote is required to resolve an integrity conflict");
        }
        const rec = this.messageIntegrityConflicts.get(conflictId);
        if (!rec || rec.tenant_id !== tenantId) {
          throw new PersistenceInvariantError("Message integrity conflict not found for tenant");
        }
        if (rec.resolution_status !== "unresolved") {
          throw new PersistenceInvariantError("Message integrity conflict is already resolved");
        }
        const ts = nowIso();
        rec.resolution_status = resolutionStatus;
        rec.resolved_by = resolvedBy;
        rec.resolved_at = ts;
        rec.resolution_note = resolutionNote;
        this.messageIntegrityConflictAuditEvents.push({
          id: `mica:${conflictId}:${this.messageIntegrityConflictAuditEvents.length + 1}`,
          conflict_id: conflictId,
          tenant_id: tenantId,
          operator_id: resolvedBy,
          resolution_status: resolutionStatus,
          resolved_at: ts,
          resolution_note: resolutionNote,
        });
        return clone(rec);
      },

      listMessageIntegrityConflictAuditEvents: async (tenantId, conflictId) => {
        return this.messageIntegrityConflictAuditEvents
          .filter(
            (e) =>
              e.tenant_id === tenantId &&
              (conflictId === undefined || e.conflict_id === conflictId)
          )
          .map((e) => clone(e));
      },

      // ---------------------------------------------------------------------
      // Stage 3D-4A-3: Atomic synchronous inbound ingestion + control withdrawal
      // Global lock order (Rev 4):
      //   1. provider_account_binding
      //   2. conversation
      //   3. operation
      //   4. authorization
      //   5. outbox
      //   6. message
      //   7. reminder
      //   8. confirmation
      //   9. inbox
      // In-memory store serializes via mutex; PostgreSQL MUST SELECT ... FOR UPDATE
      // in this exact slot order.
      // ---------------------------------------------------------------------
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
        if (!tenantId.trim() || !conversationId.trim()) {
          throw new PersistenceInvariantError("tenantId and conversationId are required");
        }
        if (!providerConversationId.trim()) {
          throw new PersistenceInvariantError("providerConversationId is required");
        }
        if (!inboxEventId.trim() || !canonicalEventId.trim() || !payloadHash.trim()) {
          throw new PersistenceInvariantError("inboxEventId, canonicalEventId, and payloadHash are required");
        }
        if (!messageId.trim() || !providerMessageId.trim()) {
          throw new PersistenceInvariantError("messageId and providerMessageId are required");
        }
        if (!PROVIDER_NAME_RE.test(providerName) || !PROVIDER_ACCOUNT_ID_RE.test(providerAccountId)) {
          throw new PersistenceInvariantError("Invalid providerName or providerAccountId");
        }
        if (stopClassification === "explicit_stop") {
          const expectedEmptyHash =
            "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a"; // sha256("{}")
          if (
            !optOutEmptyPayloadEncrypted?.trim() ||
            !optOutEmptyPayloadHash?.trim()
          ) {
            throw new PersistenceInvariantError(
              "optOutEmptyPayloadEncrypted and optOutEmptyPayloadHash are required for explicit_stop"
            );
          }
          if (optOutEmptyPayloadHash !== expectedEmptyHash) {
            throw new PersistenceInvariantError(
              "optOutEmptyPayloadHash must equal sha256('{}')"
            );
          }
        }

        // Phase A (slot 1): provider_account_binding
        const binding = this.providerAccountBindings.get(`${providerName}:${providerAccountId}`);
        if (
          !binding ||
          binding.tenant_id !== tenantId ||
          binding.provider_name !== providerName ||
          binding.provider_account_id !== providerAccountId
        ) {
          throw new PersistenceInvariantError("Provider account binding not found or tenant/provider mismatch");
        }
        if (!binding.active) {
          throw new PersistenceInvariantError("Provider account binding is inactive");
        }

        // Phase A (slot 2): conversation
        assertConversationForTenant(tenantId, conversationId);
        const conv = this.conversations.get(conversationId)!;

        // Phase A (slot 9 via serialized conversation lock): inbox uniqueness check
        const dedupeKey = JSON.stringify([
          tenantId,
          providerName,
          providerAccountId,
          "customer_message",
          canonicalEventId,
        ]);
        const existingInboxId = this.inboxV2Dedupe.get(dedupeKey);
        if (existingInboxId) {
          const existing = this.inbox.get(existingInboxId);
          if (!existing) {
            throw new PersistenceInvariantError("Inbox dedupe index points to missing record");
          }
          if (existing.conversation_id !== conversationId) {
            throw new ConversationRoutingConflictError(
              "Duplicate canonical event ID associated with a different conversation"
            );
          }
          if (existing.payload_hash === payloadHash) {
            const linkedMsgId = this.inboxEventToMessageId.get(existing.id);
            const origMsg = linkedMsgId ? this.messages.get(linkedMsgId) : undefined;
            if (!linkedMsgId || !origMsg) {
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
            return { outcome: "duplicate_idempotent" as const, inboxEvent: clone(existing) };
          }
          for (const c of this.messageIntegrityConflicts.values()) {
            if (
              c.tenant_id === tenantId &&
              c.provider_name === providerName &&
              c.provider_account_id === providerAccountId &&
              c.event_type === "customer_message" &&
              c.canonical_event_id === canonicalEventId &&
              c.conflicting_fingerprint === payloadHash
            ) {
              return {
                outcome: "integrity_conflict" as const,
                original: clone(existing),
                conflict: clone(c),
              };
            }
          }
          const conflict: MessageIntegrityConflictRecord = {
            id: `mic:${inboxEventId}:${this.messageIntegrityConflicts.size + 1}`,
            tenant_id: tenantId,
            provider_name: providerName,
            provider_account_id: providerAccountId,
            event_type: "customer_message",
            canonical_event_id: canonicalEventId,
            original_inbox_event_id: existing.id,
            conflicting_event_id: inboxEventId,
            original_fingerprint: existing.payload_hash,
            conflicting_fingerprint: payloadHash,
            conflicting_payload_encrypted: eventPayloadEncrypted,
            detected_at: nowIso(),
            resolution_status: "unresolved",
            resolved_by: null,
            resolved_at: null,
            resolution_note: null,
          };
          this.messageIntegrityConflicts.set(conflict.id, conflict);
          return {
            outcome: "integrity_conflict" as const,
            original: clone(existing),
            conflict: clone(conflict),
          };
        }

        // Phase B (mutations only after uniqueness & binding checks pass)
        assertUniqueId(this.inbox, inboxEventId, "inbox_event");
        assertUniqueId(this.messages, messageId, "message");
        for (const existingMsg of this.messages.values()) {
          if (
            existingMsg.tenant_id === tenantId &&
            existingMsg.provider_name === providerName &&
            (existingMsg.provider_account_id ?? null) === providerAccountId &&
            existingMsg.provider_message_id === providerMessageId
          ) {
            throw new PersistenceInvariantError(
              "Duplicate (tenant_id, provider_name, provider_account_id, provider_message_id)"
            );
          }
        }
        const ts = nowIso();

        const inboxEvent: InboxEventRecord = {
          id: inboxEventId,
          tenant_id: tenantId,
          conversation_id: conversationId,
          source: "customer_channel",
          event_type: "customer_message",
          canonical_event_id: canonicalEventId,
          payload_hash: payloadHash,
          event_payload_encrypted: eventPayloadEncrypted,
          received_at: ts,
          processed_at: null,
          provider_name: providerName,
          provider_account_id: providerAccountId,
          processing_status: "received",
          processing_owner: null,
          processing_token: 0,
          processing_lease_expires_at: null,
          processing_attempts: 0,
          max_processing_attempts: 3,
          last_error_code: null,
          next_retry_at: null,
        };
        this.inbox.set(inboxEvent.id, inboxEvent);
        this.inboxV2Dedupe.set(dedupeKey, inboxEvent.id);

        const message: MessageRecord = {
          id: messageId,
          tenant_id: tenantId,
          conversation_id: conversationId,
          direction: "inbound",
          provider_message_id: providerMessageId,
          provider_name: providerName,
          provider_account_id: providerAccountId,
          provider_conversation_id: providerConversationId,
          raw_text_encrypted: rawTextEncrypted,
          created_at: ts,
        };
        this.messages.set(message.id, message);
        this.inboxEventToMessageId.set(inboxEvent.id, message.id);

        const cancelledOutboundMessageIds: string[] = [];
        const suppressedInFlightMessageIds: string[] = [];
        // Cancel eligible unsent reminders immediately on every inbound customer message
        const cancelledReminderIds: string[] = [];
        for (const rem of this.reminders.values()) {
          if (rem.tenant_id !== tenantId || rem.conversation_id !== conversationId) continue;
          if (rem.status === "cancelled" || rem.status === "sent") continue;
          const ob = rem.outbox_event_id ? this.outbox.get(rem.outbox_event_id) : undefined;
          const outMsg = ob?.message_id ? this.messages.get(ob.message_id) : undefined;
          if (outMsg?.dispatch_authorized_at) {
            outMsg.suppressed_by_control = true;
            suppressedInFlightMessageIds.push(outMsg.id);
            continue;
          }
          rem.status = "cancelled";
          rem.lease_owner = null;
          rem.lease_expires_at = null;
          rem.updated_at = ts;
          cancelledReminderIds.push(rem.id);
          if (ob && ob.status !== "cancelled" && ob.status !== "sent") {
            ob.status = "cancelled";
            ob.lease_owner = null;
            ob.lease_expires_at = null;
            ob.updated_at = ts;
          }
          if (outMsg && !outMsg.dispatch_authorized_at) {
            outMsg.delivery_status = "cancelled";
            outMsg.suppressed_by_control = true;
            outMsg.version = (outMsg.version ?? 1) + 1;
            cancelledOutboundMessageIds.push(outMsg.id);
          }
        }

        let invalidatedConfirmations = 0;
        let invalidatedRefusalEvidence = 0;
        let optOutOperationId: string | null = null;

        if (stopClassification === "explicit_stop" || stopClassification === "ambiguous_stop") {
          // Suppress/cancel outbound messages
          for (const outMsg of this.messages.values()) {
            if (
              outMsg.tenant_id !== tenantId ||
              outMsg.conversation_id !== conversationId ||
              outMsg.direction !== "outbound"
            ) {
              continue;
            }
            if (
              outMsg.delivery_status === "accepted" ||
              outMsg.delivery_status === "delivered" ||
              outMsg.delivery_status === "read" ||
              outMsg.delivery_status === "cancelled" ||
              outMsg.delivery_status === "failed"
            ) {
              continue;
            }
            outMsg.suppressed_by_control = true;
            const ob = [...this.outbox.values()].find(
              (e) =>
                e.tenant_id === tenantId &&
                e.kind === "outbound_message" &&
                e.message_id === outMsg.id
            );
            if (!outMsg.dispatch_authorized_at) {
              outMsg.delivery_status = "cancelled";
              outMsg.version = (outMsg.version ?? 1) + 1;
              cancelledOutboundMessageIds.push(outMsg.id);
              if (ob && ob.status !== "cancelled") {
                ob.status = "cancelled";
                ob.lease_owner = null;
                ob.lease_expires_at = null;
                ob.updated_at = ts;
              }
            } else {
              outMsg.version = (outMsg.version ?? 1) + 1;
              suppressedInFlightMessageIds.push(outMsg.id);
            }
          }

          // Invalidate active confirmations & refusal evidence
          for (const conf of this.confirmations.values()) {
            if (
              conf.tenant_id === tenantId &&
              conf.conversation_id === conversationId &&
              conf.status === "active"
            ) {
              conf.status = "invalidated";
              invalidatedConfirmations += 1;
            }
          }
          for (const ev of this.refusalEvidence.values()) {
            if (
              ev.tenant_id === tenantId &&
              ev.conversation_id === conversationId &&
              ev.status === "valid"
            ) {
              ev.status = "invalidated";
              invalidatedRefusalEvidence += 1;
            }
          }

          // Reuse established Stage 3C applyWithdrawalToOperation() helper verbatim
          for (const op of this.operations.values()) {
            if (op.tenant_id !== tenantId || op.conversation_id !== conversationId) continue;
            if (op.action === "opt_out") continue;
            const ob = [...this.outbox.values()].find(
              (e) =>
                e.tenant_id === tenantId &&
                e.kind === "tms_operation" &&
                e.operation_id === op.id
            );
            applyWithdrawalToOperation(op, ob, ts);
          }

          if (stopClassification === "explicit_stop") {
            conv.state = "OPTED_OUT";
            conv.ai_paused = true;
            conv.version += 1;
            conv.updated_at = ts;
            // Create or reuse single shipment-level opt_out operation using server-derived IDs
            const existingOptOut = [...this.operations.values()].find(
              (o) =>
                o.tenant_id === tenantId &&
                o.shipment_id === conv.awb &&
                o.action === "opt_out"
            );
            if (existingOptOut) {
              optOutOperationId = existingOptOut.id;
            } else {
              const authId = `auth:optout:${inboxEventId}`;
              const opId = `op:optout:${inboxEventId}`;
              const obId = `ob:optout:${inboxEventId}`;
              const idemKey = `optout:${tenantId}:${conv.awb}`;
              this.authorizations.set(authId, {
                id: authId,
                tenant_id: tenantId,
                conversation_id: conversationId,
                ndr_id: conv.ndr_id,
                shipment_id: conv.awb,
                action: "opt_out",
                status: "consumed",
                source_event_id: inboxEventId,
                confirmation_id: null,
                confirmation_generation: null,
                refusal_evidence_id: null,
                serviceability_check_id: null,
                initiated_by: "customer",
                canonical_schema_version: "tms-payload-v1",
                normalized_payload_hash: optOutEmptyPayloadHash!,
                conversation_version: conv.version,
                expires_at: null,
                created_at: ts,
              });
              this.operations.set(opId, {
                id: opId,
                tenant_id: tenantId,
                conversation_id: conversationId,
                shipment_id: conv.awb,
                action: "opt_out",
                authorization_id: authId,
                idempotency_key: idemKey,
                request_payload_encrypted: optOutEmptyPayloadEncrypted!,
                request_payload_hash: optOutEmptyPayloadHash!,
                status: "pending",
                tms_verified: false,
                attempts: 0,
                last_error_code: null,
                created_at: ts,
                updated_at: ts,
              });
              this.outbox.set(obId, {
                id: obId,
                tenant_id: tenantId,
                conversation_id: conversationId,
                kind: "tms_operation",
                operation_id: opId,
                message_id: null,
                provider_idempotent: true,
                dispatch_metadata: {},
                status: "pending",
                attempts: 0,
                max_attempts: 5,
                lease_owner: null,
                lease_token: 0,
                lease_expires_at: null,
                last_error_code: null,
                next_run_at: ts,
                created_at: ts,
                updated_at: ts,
              });
              if (timelineEventId) {
                this.timeline.push({
                  id: timelineEventId,
                  tenant_id: tenantId,
                  conversation_id: conversationId,
                  awb: conv.awb,
                  event_type: "ACTION_PENDING",
                  payload: {
                    action: "opt_out",
                    operation_id: opId,
                    idempotency_key: idemKey,
                  },
                  created_at: ts,
                });
              }
              optOutOperationId = opId;
            }
          } else {
            // ambiguous_stop -> HUMAN_TAKEOVER (no opt_out operation created)
            conv.state = "HUMAN_TAKEOVER";
            conv.ai_paused = true;
            conv.version += 1;
            conv.updated_at = ts;
          }
        }

        return {
          outcome: "ingested" as const,
          inboxEvent: clone(inboxEvent),
          message: clone(message),
          conversation: clone(conv),
          cancelledReminderIds,
          cancelledOutboundMessageIds,
          suppressedInFlightMessageIds,
          invalidatedConfirmations,
          invalidatedRefusalEvidence,
          optOutOperationId,
        };
      },

      // ---------------------------------------------------------------------
      // Stage 3D-4A-1: Provider-account binding operations (no secrets leaked)
      // ---------------------------------------------------------------------
      createProviderAccountBinding: async ({
        id,
        tenantId,
        providerName,
        providerAccountId,
        webhookSecretsEncrypted,
      }) => {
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
        for (const existing of this.providerAccountBindings.values()) {
          if (existing.id === id) {
            throw new PersistenceInvariantError(`Duplicate provider_account_binding id: ${id}`);
          }
        }
        const key = `${providerName}:${providerAccountId}`;
        if (this.providerAccountBindings.has(key)) {
          throw new PersistenceInvariantError(
            "Provider account binding already exists and is immutable"
          );
        }
        const ts = nowIso();
        const rec: ProviderAccountBindingRecord = {
          id,
          tenant_id: tenantId,
          provider_name: providerName,
          provider_account_id: providerAccountId,
          active: true,
          webhook_secrets_encrypted: [...webhookSecretsEncrypted],
          created_at: ts,
          updated_at: ts,
          disabled_by: null,
          disabled_at: null,
          last_rotated_by: null,
          last_rotated_at: null,
        };
        this.providerAccountBindings.set(key, rec);
        const { webhook_secrets_encrypted: _hidden, ...meta } = rec;
        void _hidden;
        return clone(meta);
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
        const key = `${providerName}:${providerAccountId}`;
        const rec = this.providerAccountBindings.get(key);
        if (!rec || rec.tenant_id !== tenantId) {
          throw new PersistenceInvariantError("Provider account binding not found for tenant");
        }
        const ts = nowIso();
        rec.active = false;
        rec.disabled_by = disabledBy;
        rec.disabled_at = ts;
        rec.updated_at = ts;
        const { webhook_secrets_encrypted: _hidden, ...meta } = rec;
        void _hidden;
        return clone(meta);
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
        const key = `${providerName}:${providerAccountId}`;
        const rec = this.providerAccountBindings.get(key);
        if (!rec || rec.tenant_id !== tenantId) {
          throw new PersistenceInvariantError("Provider account binding not found for tenant");
        }
        const ts = nowIso();
        rec.webhook_secrets_encrypted = [...newSecretsEncrypted];
        rec.last_rotated_by = rotatedBy;
        rec.last_rotated_at = ts;
        rec.updated_at = ts;
        const { webhook_secrets_encrypted: _hidden, ...meta } = rec;
        void _hidden;
        return clone(meta);
      },

      getProviderAccountBinding: async ({ providerName, providerAccountId }) => {
        const rec = this.providerAccountBindings.get(`${providerName}:${providerAccountId}`);
        if (!rec) return null;
        const { webhook_secrets_encrypted: _hidden, ...meta } = rec;
        void _hidden;
        return clone(meta);
      },

      getProviderAccountVerificationSecrets: async ({ providerName, providerAccountId }) => {
        const rec = this.providerAccountBindings.get(`${providerName}:${providerAccountId}`);
        if (!rec) return { status: "not_found" as const };
        if (!rec.active) return { status: "inactive" as const };
        const usable = rec.webhook_secrets_encrypted.filter((s) => s.trim().length > 0);
        if (usable.length === 0) return { status: "missing_secrets" as const };
        return {
          status: "active" as const,
          tenantId: rec.tenant_id,
          secretsEncrypted: [...usable],
        };
      },
    };
  }
}
