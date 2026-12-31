/**
 * Stage 3B-3: Core Conversation Orchestrator.
 *
 * Uses a 3-stage execution model with durable inbox claims so LLM calls NEVER
 * hold a DB transaction open and failed/stale events remain recoverable:
 *   Stage A (short TX): Insert/inspect inbox event (payload-integrity checked),
 *                       handle already-processed/superseded/failed duplicates,
 *                       enforce deterministic STOP (bypasses conversation lock)
 *                       and takeover/terminal gates, acquire a durable fenced
 *                       inbox claim (enforcing per-conversation serialization
 *                       and reclaim of expired leases), detect out-of-order
 *                       messages, cancel reserved reminder / record reply,
 *                       bump conversation version, and read persisted active
 *                       confirmation.
 *   Stage B (outside TX): Call `extractCustomerMessage()` with PII-masked input
 *                         and only persisted confirmation context.
 *   Stage C (short TX): Re-check conversation version & state (explicitly
 *                       marking stale extractions as `superseded` when
 *                       non-AI-respondable or `retryable_failure` when still
 *                       active), atomically confirm persisted confirmation
 *                       using the persistence store's trusted clock (failing
 *                       closed on mismatch/expiry/replay), apply opt-out or
 *                       state transitions, advance ordering watermark, append
 *                       timeline, and finalize the fenced inbox claim. If the
 *                       claim is stale or expired, roll back atomically.
 *
 * Intentionally excludes TMS action execution (Stage 3C) and production
 * messaging / reminder workers (Stage 3D).
 */

import { createHash, randomUUID } from "node:crypto";

import type {
  ConversationRecord,
  ExtractedEntities,
  NdrReasonCode,
  ProposedActionType,
  SupportedLanguage,
} from "./types";
import type { ConfirmableActionType, LlmProvider } from "./extractor";
import { extractCustomerMessage } from "./extractor";
import { canTriggerRto, classifyStopIntent } from "./rules";
import {
  canAiRespond,
  transitionConversation,
  validateConversationRecordConsistency,
} from "./state-machine";
import { ConversationRecordSchema } from "./schemas";
import {
  ConversationRoutingConflictError,
  PersistenceInvariantError,
  evaluateExplicitRefusal,
  type ConversationStore,
  type InboxProcessingStatus,
  type InboxSource,
  type PendingConfirmationRecord,
  type PersistedConversation,
} from "./persistence-types";

const DEFAULT_INBOX_LEASE_MS = 30_000;
export const MIN_INBOX_LEASE_MS = 150;

export interface IngestNdrInput {
  tenantId: string;
  brandId: string;
  ndrId: string;
  awb: string;
  reasonCode: NdrReasonCode;
  source: Exclude<InboxSource, "customer_channel">;
  payloadHash: string;
  eventPayloadEncrypted: string;
}

export interface IngestNdrResult {
  deduplicated: boolean;
  conversationId: string | null;
  state: PersistedConversation["state"] | null;
}

/**
 * NOTE: `activeConfirmation` is intentionally NOT accepted from callers.
 * The orchestrator always loads and validates the persisted active confirmation.
 */
export interface InboundMessageInput {
  tenantId: string;
  conversationId: string;
  providerMessageId: string;
  text: string;
  payloadHash: string;
  rawTextEncrypted: string;
  /** Optional caller-supplied inbound message ID so AEAD ciphertext binds to messages.id. */
  inboundMessageId?: string;
  /** Optional caller-supplied inbox event ID so AEAD envelopes can bind to recordId. */
  inboxEventId?: string;
  /** Optional encrypted canonical inbox envelope (`{ canonicalEventId, plaintext }`). */
  eventPayloadEncrypted?: string;
  knownCustomerNames?: string[];
  preferredLanguage?: SupportedLanguage | null;
  /**
   * Optional trusted city from the authenticated TMS shipment record for this
   * conversation's AWB. Never populated from LLM output or untrusted input.
   */
  shipmentCity?: string | null;
  /** Optional provider ordering metadata for out-of-order detection. */
  providerTimestamp?: string | null;
  providerSequence?: number | null;
  /** Optional worker identity / lease override for deterministic testing. */
  workerId?: string;
  leaseDurationMs?: number;
}

export interface InboundMessageResult {
  deduplicated: boolean;
  stale: boolean;
  superseded: boolean;
  deferred: boolean;
  processingInProgress: boolean;
  inboxStatus: InboxProcessingStatus;
  state: PersistedConversation["state"];
  aiSuppressed: boolean;
  proposedAction: ProposedActionType | null;
  entities: ExtractedEntities | null;
  /** Populated ONLY after persisted confirmation (+ deterministic RTO gate) succeeds. */
  authorizedAction: ConfirmableActionType | null;
  authorizedEntities: ExtractedEntities | null;
  needsClarification: boolean;
  needsLanguageChoice: boolean;
  escalatedToHuman: boolean;
  optedOut: boolean;
  confirmationMatched: boolean;
  /** Persisted source inbox event ID for refusal-evidence linkage. */
  inboxEventId?: string;
  /** Shipment-level opt_out operation ID created or reused by STOP/opt_out. */
  optOutOperationId?: string;
  errorCode?: string;
}

export interface OrchestratorDeps {
  store: ConversationStore;
  llm: LlmProvider;
  now?: () => Date;
  idGen?: () => string;
  defaultLeaseDurationMs?: number;
  retryBackoffMs?: number;
  /**
   * Optional AEAD encryption callback for the canonical empty `{}` payload
   * persisted when STOP / model-classified opt_out calls `handleStopForOperations()`.
   */
  encryptOptOutPayload?: (
    tenantId: string,
    authorizationId: string,
    canonicalEmptyJson: string
  ) => string;
}

class StaleClaimRollbackError extends Error {
  constructor() {
    super("Inbox processing claim is stale or expired");
    this.name = "StaleClaimRollbackError";
  }
}

function toCoreRecord(conv: PersistedConversation): ConversationRecord {
  return {
    state: conv.state,
    reminder_count: conv.reminder_count,
    reminder_status: conv.reminder_status,
    ...(conv.replied_after_reminder !== undefined
      ? { replied_after_reminder: conv.replied_after_reminder }
      : {}),
    ...(conv.previous_state !== undefined
      ? { previous_state: conv.previous_state }
      : {}),
    ai_paused: conv.ai_paused,
  };
}

function assertValidConversation(conv: PersistedConversation): ConversationRecord {
  const core = toCoreRecord(conv);
  const schemaCheck = ConversationRecordSchema.safeParse(core);
  const consistency = validateConversationRecordConsistency(core);
  if (!schemaCheck.success || !consistency.valid) {
    throw new PersistenceInvariantError(
      `Corrupt conversation record: ${consistency.errors.join(",")}`
    );
  }
  return core;
}

const ISO_8601_TZ_RE =
  /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.\d{1,9})?(?:Z|[+-]\d{2}:\d{2})$/;

function isStrictIsoTimestamp(value: string): boolean {
  const m = ISO_8601_TZ_RE.exec(value);
  if (!m) return false;
  const parsedMs = Date.parse(value);
  if (!Number.isFinite(parsedMs)) return false;
  const year = Number(m[1]);
  const month = Number(m[2]);
  const day = Number(m[3]);
  const hour = Number(m[4]);
  const minute = Number(m[5]);
  const second = Number(m[6]);
  if (month < 1 || month > 12 || day < 1 || day > 31) return false;
  if (hour > 23 || minute > 59 || second > 59) return false;
  // Reject calendar rollovers such as 2026-02-31
  const utcCheck = new Date(Date.UTC(year, month - 1, day));
  return (
    utcCheck.getUTCFullYear() === year &&
    utcCheck.getUTCMonth() === month - 1 &&
    utcCheck.getUTCDate() === day
  );
}

export { evaluateExplicitRefusal };

function validateOrderingMetadata(input: {
  providerSequence?: number | null;
  providerTimestamp?: string | null;
}): void {
  if (input.providerSequence !== undefined && input.providerSequence !== null) {
    if (
      typeof input.providerSequence !== "number" ||
      !Number.isInteger(input.providerSequence) ||
      input.providerSequence < 0
    ) {
      throw new PersistenceInvariantError(
        "providerSequence must be a non-negative integer"
      );
    }
  }
  if (
    input.providerTimestamp !== undefined &&
    input.providerTimestamp !== null
  ) {
    if (
      typeof input.providerTimestamp !== "string" ||
      !isStrictIsoTimestamp(input.providerTimestamp)
    ) {
      throw new PersistenceInvariantError(
        "providerTimestamp must be a valid timezone-qualified ISO 8601 timestamp string"
      );
    }
  }
}

function checkMessageOrdering(
  input: {
    providerSequence?: number | null;
    providerTimestamp?: string | null;
    receivedAt: string;
  },
  conv: PersistedConversation
): {
  outOfOrder: boolean;
  reason?:
    | "out_of_order_message"
    | "equal_provider_sequence"
    | "equal_provider_timestamp";
} {
  if (
    input.providerSequence !== undefined &&
    input.providerSequence !== null &&
    conv.last_processed_provider_sequence !== undefined &&
    conv.last_processed_provider_sequence !== null
  ) {
    if (input.providerSequence < conv.last_processed_provider_sequence) {
      return { outOfOrder: true, reason: "out_of_order_message" };
    }
    if (input.providerSequence === conv.last_processed_provider_sequence) {
      return { outOfOrder: true, reason: "equal_provider_sequence" };
    }
    return { outOfOrder: false };
  }

  if (
    input.providerTimestamp !== undefined &&
    input.providerTimestamp !== null &&
    conv.last_processed_provider_timestamp !== undefined &&
    conv.last_processed_provider_timestamp !== null
  ) {
    const incomingMs = Date.parse(input.providerTimestamp);
    const lastMs = Date.parse(conv.last_processed_provider_timestamp);
    if (Number.isFinite(incomingMs) && Number.isFinite(lastMs)) {
      if (incomingMs < lastMs) {
        return { outOfOrder: true, reason: "out_of_order_message" };
      }
      if (incomingMs === lastMs) {
        return { outOfOrder: true, reason: "equal_provider_timestamp" };
      }
      return { outOfOrder: false };
    }
  }

  // Deterministic server-received ordering fallback when provider metadata is absent.
  if (
    conv.last_processed_received_at !== undefined &&
    conv.last_processed_received_at !== null
  ) {
    const incomingMs = Date.parse(input.receivedAt);
    const lastMs = Date.parse(conv.last_processed_received_at);
    if (Number.isFinite(incomingMs) && Number.isFinite(lastMs)) {
      if (incomingMs < lastMs) {
        return { outOfOrder: true, reason: "out_of_order_message" };
      }
      if (incomingMs === lastMs) {
        return { outOfOrder: true, reason: "equal_provider_timestamp" };
      }
      return { outOfOrder: false };
    }
  }

  return { outOfOrder: false };
}

function mergeOrderingWatermarks(
  conv: PersistedConversation,
  input: {
    providerSequence?: number | null;
    providerTimestamp?: string | null;
    receivedAt: string;
  }
): {
  changed: boolean;
  last_processed_provider_sequence?: number | null;
  last_processed_provider_timestamp?: string | null;
  last_processed_received_at?: string | null;
} {
  let changed = false;
  let nextSeq = conv.last_processed_provider_sequence;
  let nextTs = conv.last_processed_provider_timestamp;
  let nextReceived = conv.last_processed_received_at;

  if (input.providerSequence !== undefined && input.providerSequence !== null) {
    if (nextSeq === undefined || nextSeq === null || input.providerSequence > nextSeq) {
      nextSeq = input.providerSequence;
      changed = true;
    }
  }

  if (input.providerTimestamp !== undefined && input.providerTimestamp !== null) {
    const incomingMs = Date.parse(input.providerTimestamp);
    const currentMs = nextTs ? Date.parse(nextTs) : Number.NEGATIVE_INFINITY;
    if (
      Number.isFinite(incomingMs) &&
      (!Number.isFinite(currentMs) || incomingMs > currentMs)
    ) {
      nextTs = input.providerTimestamp;
      changed = true;
    }
  }

  const recMs = Date.parse(input.receivedAt);
  const currentRecMs = nextReceived
    ? Date.parse(nextReceived)
    : Number.NEGATIVE_INFINITY;
  if (
    Number.isFinite(recMs) &&
    (!Number.isFinite(currentRecMs) || recMs > currentRecMs)
  ) {
    nextReceived = input.receivedAt;
    changed = true;
  }

  return {
    changed,
    ...(nextSeq !== undefined ? { last_processed_provider_sequence: nextSeq } : {}),
    ...(nextTs !== undefined ? { last_processed_provider_timestamp: nextTs } : {}),
    ...(nextReceived !== undefined ? { last_processed_received_at: nextReceived } : {}),
  };
}

export class ConversationOrchestrator {
  private readonly store: ConversationStore;
  private readonly llm: LlmProvider;
  private readonly now: () => Date;
  private readonly idGen: () => string;
  private readonly defaultLeaseDurationMs: number;
  private readonly retryBackoffMs: number;
  private readonly encryptOptOutPayload?: OrchestratorDeps["encryptOptOutPayload"];

  private prepareStopBundle(tenantId: string, sourceEventKey: string) {
    const emptyJson = "{}";
    const authorizationId = `auth:stop:${sourceEventKey}`;
    return {
      optedOutTimelineEventId: this.idGen(),
      actionPendingTimelineEventId: this.idGen(),
      authorizationId,
      operationId: `op:stop:${sourceEventKey}`,
      outboxId: `ob:stop:${sourceEventKey}`,
      idempotencyKey: `op:${authorizationId}`,
      emptyPayloadHash: createHash("sha256").update(emptyJson, "utf8").digest("hex"),
      emptyPayloadEncrypted: this.encryptOptOutPayload
        ? this.encryptOptOutPayload(tenantId, authorizationId, emptyJson)
        : undefined,
    };
  }

  constructor(deps: OrchestratorDeps) {
    this.store = deps.store;
    this.llm = deps.llm;
    this.now = deps.now ?? (() => new Date());
    this.idGen = deps.idGen ?? (() => randomUUID());
    this.defaultLeaseDurationMs =
      deps.defaultLeaseDurationMs ?? DEFAULT_INBOX_LEASE_MS;
    this.retryBackoffMs = deps.retryBackoffMs ?? 0;
    this.encryptOptOutPayload = deps.encryptOptOutPayload;
  }

  async ingestNdrEvent(input: IngestNdrInput): Promise<IngestNdrResult> {
    return this.store.withTransaction(async (tx) => {
      const inbox = await tx.insertInboxEvent({
        id: this.idGen(),
        tenant_id: input.tenantId,
        conversation_id: null,
        source: input.source,
        event_type: "ndr_event",
        canonical_event_id: input.ndrId,
        payload_hash: input.payloadHash,
        event_payload_encrypted: input.eventPayloadEncrypted,
        received_at: this.now().toISOString(),
      });

      if (!inbox.inserted) {
        const existingConv = inbox.record.conversation_id
          ? await tx.loadConversation(input.tenantId, inbox.record.conversation_id)
          : null;
        return {
          deduplicated: true,
          conversationId: inbox.record.conversation_id,
          state: existingConv?.state ?? null,
        };
      }

      const convId = this.idGen();
      const created = await tx.createConversation({
        id: convId,
        tenant_id: input.tenantId,
        ndr_id: input.ndrId,
        awb: input.awb,
        brand_id: input.brandId,
        reason_code: input.reasonCode,
        state: "NEW",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });

      const step1 = transitionConversation(created, { type: "PREPARE_CONTACT" });
      if (!step1.allowed) {
        throw new PersistenceInvariantError(step1.reason ?? "Invalid transition");
      }
      const saved = await tx.saveConversation(
        { ...created, ...step1.record },
        created.version
      );

      await tx.linkInboxEventToConversation({
        tenantId: input.tenantId,
        inboxEventId: inbox.record.id,
        conversationId: saved.id,
      });

      await tx.appendTimelineEvent({
        id: this.idGen(),
        tenantId: input.tenantId,
        conversationId: saved.id,
        awb: saved.awb,
        eventType: "NDR_CREATED",
        payload: { reason_code: input.reasonCode },
      });

      await tx.markInboxEventProcessed({
        tenantId: input.tenantId,
        inboxEventId: inbox.record.id,
      });

      return {
        deduplicated: false,
        conversationId: saved.id,
        state: saved.state,
      };
    });
  }

  async processInboundMessage(
    input: InboundMessageInput
  ): Promise<InboundMessageResult> {
    validateOrderingMetadata({
      providerSequence: input.providerSequence,
      providerTimestamp: input.providerTimestamp,
    });
    const stopIntent = classifyStopIntent(input.text);
    const now = this.now();
    const workerId = input.workerId ?? `worker-${this.idGen()}`;
    const leaseDurationMs = input.leaseDurationMs ?? this.defaultLeaseDurationMs;
    if (!Number.isFinite(leaseDurationMs) || leaseDurationMs < MIN_INBOX_LEASE_MS) {
      throw new PersistenceInvariantError(
        `leaseDurationMs must be a finite number >= ${MIN_INBOX_LEASE_MS}`
      );
    }

    // Pre-generate IDs and encrypt any deterministic STOP payload OUTSIDE
    // the retryable transaction so 40001/40P01 retries reuse identical values
    // and never perform cryptographic work inside `withTransaction()`.
    const preparedInboxEventId = input.inboxEventId ?? this.idGen();
    const preparedInboundMessageId = input.inboundMessageId ?? this.idGen();
    const preparedStop =
      stopIntent === "opt_out"
        ? this.prepareStopBundle(input.tenantId, preparedInboxEventId)
        : null;

    // ---- Stage A: Short transaction (insert/inspect inbox, gates, durable claim) ----
    const stageA = await this.store.withTransaction(async (tx) => {
      const conv = await tx.loadConversation(
        input.tenantId,
        input.conversationId
      );
      if (!conv) {
        throw new PersistenceInvariantError("Conversation not found for tenant");
      }

      const coreRecord = assertValidConversation(conv);

      const inbox = await tx.insertInboxEvent({
        id: preparedInboxEventId,
        tenant_id: input.tenantId,
        conversation_id: conv.id,
        source: "customer_channel",
        event_type: "customer_message",
        canonical_event_id: input.providerMessageId,
        payload_hash: input.payloadHash,
        event_payload_encrypted:
          input.eventPayloadEncrypted ?? input.rawTextEncrypted,
        received_at: now.toISOString(),
        provider_timestamp: input.providerTimestamp ?? null,
        provider_sequence: input.providerSequence ?? null,
      });

      if (inbox.record.conversation_id !== conv.id) {
        throw new ConversationRoutingConflictError();
      }

      // Terminal duplicate handling: never re-run LLM or duplicate side effects
      if (!inbox.inserted) {
        const status = inbox.record.processing_status;
        if (status === "processed" || status === "superseded" || status === "failed") {
          return {
            done: true as const,
            result: {
              deduplicated: true,
              stale: status === "superseded",
              superseded: status === "superseded",
              deferred: false,
              processingInProgress: false,
              inboxStatus: status,
              state: conv.state,
              aiSuppressed: !canAiRespond(coreRecord),
              proposedAction: null,
              entities: null,
              authorizedAction: null,
              authorizedEntities: null,
              needsClarification: false,
              needsLanguageChoice: false,
              escalatedToHuman: false,
              optedOut: conv.state === "OPTED_OUT",
              confirmationMatched: false,
              ...(inbox.record.last_error_code
                ? { errorCode: inbox.record.last_error_code }
                : {}),
            } satisfies InboundMessageResult,
          };
        }
      }

      await tx.appendMessage({
        id: preparedInboundMessageId,
        tenant_id: input.tenantId,
        conversation_id: conv.id,
        direction: "inbound",
        provider_message_id: input.providerMessageId,
        raw_text_encrypted: input.rawTextEncrypted,
        language: input.preferredLanguage ?? undefined,
      });

      // 1. Deterministic hard STOP gate bypasses conversation claim locks
      //    so consent withdrawal takes effect immediately even while another
      //    message is mid-extraction.
      if (stopIntent === "opt_out") {
        const res = transitionConversation(coreRecord, { type: "STOP" });
        const nextConv = res.allowed
          ? await tx.saveConversation({ ...conv, ...res.record }, conv.version)
          : conv;
        await tx.cancelReminderForConversation(input.tenantId, conv.id);
        await tx.invalidateActiveConfirmations(input.tenantId, conv.id);
        await tx.invalidateRefusalEvidence(input.tenantId, conv.id);
        if (res.allowed) {
          await tx.appendTimelineEvent({
            id: preparedStop!.optedOutTimelineEventId,
            tenantId: input.tenantId,
            conversationId: conv.id,
            awb: conv.awb,
            eventType: "OPTED_OUT",
            payload: { source: "explicit_stop" },
          });
        }
        let optOutOperationId: string | undefined;
        if (preparedStop!.emptyPayloadEncrypted !== undefined) {
          const stopOpRes = await tx.handleStopForOperations({
            tenantId: input.tenantId,
            conversationId: conv.id,
            stopSourceEventId: inbox.record.id,
            newAuthorizationId: preparedStop!.authorizationId,
            newOperationId: preparedStop!.operationId,
            newOutboxId: preparedStop!.outboxId,
            newIdempotencyKey: preparedStop!.idempotencyKey,
            emptyPayloadEncrypted: preparedStop!.emptyPayloadEncrypted,
            emptyPayloadHash: preparedStop!.emptyPayloadHash,
            timelineEventId: preparedStop!.actionPendingTimelineEventId,
          });
          optOutOperationId = stopOpRes.optOutOperation.id;
        }
        await tx.markInboxEventProcessed({
          tenantId: input.tenantId,
          inboxEventId: inbox.record.id,
        });
        return {
          done: true as const,
          result: {
            deduplicated: false,
            stale: false,
            superseded: false,
            deferred: false,
            processingInProgress: false,
            inboxStatus: "processed",
            state: nextConv.state,
            aiSuppressed: true,
            proposedAction: "opt_out",
            entities: null,
            authorizedAction: null,
            authorizedEntities: null,
            needsClarification: false,
            needsLanguageChoice: false,
            escalatedToHuman: false,
            optedOut: nextConv.state === "OPTED_OUT",
            confirmationMatched: false,
            inboxEventId: inbox.record.id,
            ...(optOutOperationId ? { optOutOperationId } : {}),
          } satisfies InboundMessageResult,
        };
      }

      // 2. Ambiguous STOP pauses AI, cancels pending reminder & confirmation, escalates
      if (stopIntent === "ambiguous" && canAiRespond(coreRecord)) {
        const res = transitionConversation(coreRecord, {
          type: "HUMAN_TAKEOVER",
        });
        const nextConv = res.allowed
          ? await tx.saveConversation({ ...conv, ...res.record }, conv.version)
          : conv;
        await tx.cancelReminderForConversation(input.tenantId, conv.id);
        await tx.invalidateActiveConfirmations(input.tenantId, conv.id);
        await tx.invalidateRefusalEvidence(input.tenantId, conv.id);
        if (res.allowed) {
          await tx.appendTimelineEvent({
            id: this.idGen(),
            tenantId: input.tenantId,
            conversationId: conv.id,
            awb: conv.awb,
            eventType: "HUMAN_TAKEOVER",
            payload: { previous_state: conv.state },
          });
        }
        await tx.markInboxEventProcessed({
          tenantId: input.tenantId,
          inboxEventId: inbox.record.id,
        });
        return {
          done: true as const,
          result: {
            deduplicated: false,
            stale: false,
            superseded: false,
            deferred: false,
            processingInProgress: false,
            inboxStatus: "processed",
            state: nextConv.state,
            aiSuppressed: true,
            proposedAction: "escalate",
            entities: null,
            authorizedAction: null,
            authorizedEntities: null,
            needsClarification: false,
            needsLanguageChoice: false,
            escalatedToHuman: true,
            optedOut: false,
            confirmationMatched: false,
          } satisfies InboundMessageResult,
        };
      }

      // 3. Human takeover / terminal state gate
      if (!canAiRespond(coreRecord)) {
        await tx.appendTimelineEvent({
          id: this.idGen(),
          tenantId: input.tenantId,
          conversationId: conv.id,
          awb: conv.awb,
          eventType: "CUSTOMER_MESSAGE",
          payload: { language: input.preferredLanguage ?? undefined },
        });
        await tx.markInboxEventProcessed({
          tenantId: input.tenantId,
          inboxEventId: inbox.record.id,
        });
        return {
          done: true as const,
          result: {
            deduplicated: false,
            stale: false,
            superseded: false,
            deferred: false,
            processingInProgress: false,
            inboxStatus: "processed",
            state: conv.state,
            aiSuppressed: true,
            proposedAction: null,
            entities: null,
            authorizedAction: null,
            authorizedEntities: null,
            needsClarification: false,
            needsLanguageChoice: false,
            escalatedToHuman: conv.state === "HUMAN_TAKEOVER",
            optedOut: conv.state === "OPTED_OUT",
            confirmationMatched: false,
          } satisfies InboundMessageResult,
        };
      }

      // 4. Acquire durable fenced claim (handles received, due retryable_failure,
      //    expired claim reclaim, and per-conversation serialization)
      const claimed = await tx.claimInboxEvent({
        tenantId: input.tenantId,
        inboxEventId: inbox.record.id,
        workerId,
        leaseDurationMs,
      });

      if (!claimed) {
        const latestInbox = await tx.loadInboxEvent(
          input.tenantId,
          inbox.record.id
        );
        const latestStatus = latestInbox?.processing_status ?? "received";
        const isSameEventInFlight = latestStatus === "processing";
        const isFailedExhausted = latestStatus === "failed";
        const isRetryNotDue = latestStatus === "retryable_failure";
        const isConversationBusy = latestStatus === "received";

        return {
          done: true as const,
          result: {
            deduplicated: !inbox.inserted && !isConversationBusy,
            stale: false,
            superseded: false,
            deferred: isConversationBusy || isRetryNotDue,
            processingInProgress: isSameEventInFlight || isConversationBusy,
            inboxStatus: latestStatus,
            state: conv.state,
            aiSuppressed: true,
            proposedAction: null,
            entities: null,
            authorizedAction: null,
            authorizedEntities: null,
            needsClarification: false,
            needsLanguageChoice: false,
            escalatedToHuman: isFailedExhausted,
            optedOut: false,
            confirmationMatched: false,
            errorCode: isFailedExhausted
              ? latestInbox?.last_error_code ?? "max_attempts_exceeded"
              : isSameEventInFlight
                ? "already_processing"
                : isRetryNotDue
                  ? "retry_not_due"
                  : "conversation_busy",
          } satisfies InboundMessageResult,
        };
      }

      // 5. Out-of-order protection: never let an older message overwrite newer state
      const orderingInput = {
        providerSequence:
          input.providerSequence ?? claimed.provider_sequence ?? null,
        providerTimestamp:
          input.providerTimestamp ?? claimed.provider_timestamp ?? null,
        receivedAt: claimed.received_at,
      };
      const orderCheck = checkMessageOrdering(orderingInput, conv);
      if (orderCheck.outOfOrder) {
        await tx.appendTimelineEvent({
          id: this.idGen(),
          tenantId: input.tenantId,
          conversationId: conv.id,
          awb: conv.awb,
          eventType: "CUSTOMER_MESSAGE",
          payload: { language: input.preferredLanguage ?? undefined },
        });
        await tx.completeInboxEventClaim({
          tenantId: input.tenantId,
          inboxEventId: claimed.id,
          claim: { workerId, leaseToken: claimed.processing_token },
          newStatus: "superseded",
          errorCode: orderCheck.reason ?? "out_of_order_message",
        });
        return {
          done: true as const,
          result: {
            deduplicated: false,
            stale: true,
            superseded: true,
            deferred: false,
            processingInProgress: false,
            inboxStatus: "superseded",
            state: conv.state,
            aiSuppressed: true,
            proposedAction: null,
            entities: null,
            authorizedAction: null,
            authorizedEntities: null,
            needsClarification: false,
            needsLanguageChoice: false,
            escalatedToHuman: false,
            optedOut: false,
            confirmationMatched: false,
            errorCode: orderCheck.reason ?? "out_of_order_message",
          } satisfies InboundMessageResult,
        };
      }

      // 6. Cancel durable reminder on reply & advance version for concurrency control
      let working = coreRecord;
      if (
        working.state === "REMINDER_SCHEDULED" ||
        (working.state === "AWAITING_CUSTOMER" &&
          working.reminder_status === "sent")
      ) {
        const replyRes = transitionConversation(working, {
          type: "CUSTOMER_REPLIED",
        });
        if (replyRes.allowed) {
          working = replyRes.record;
        }
      }
      await tx.cancelReminderForConversation(input.tenantId, conv.id);

      const bumped = await tx.saveConversation(
        { ...conv, ...working },
        conv.version
      );
      const activeConfirmation: PendingConfirmationRecord | null =
        await tx.getActiveConfirmation(input.tenantId, conv.id);

      return {
        done: false as const,
        inboxEventId: claimed.id,
        processingToken: claimed.processing_token,
        capturedVersion: bumped.version,
        reasonCode: conv.reason_code,
        activeConfirmation,
        orderingInput,
      };
    });

    if (stageA.done) {
      return stageA.result;
    }

    // ---- Stage B: Run LLM extraction OUTSIDE any database transaction ----
    // Serialized heartbeat-based lease renewal (at most 1 renewal in flight,
    // stopped and awaited/drained before entering Stage C).
    const claim = { workerId, leaseToken: stageA.processingToken };
    let leaseLost = false;
    let heartbeatStopped = false;
    let heartbeatTimer: ReturnType<typeof setTimeout> | null = null;
    let activeRenewal: Promise<void> | null = null;
    const heartbeatIntervalMs = Math.max(50, Math.floor(leaseDurationMs / 3));

    const scheduleHeartbeat = (): void => {
      if (heartbeatStopped || leaseLost) return;
      heartbeatTimer = setTimeout(() => {
        heartbeatTimer = null;
        if (heartbeatStopped || leaseLost || activeRenewal) return;
        activeRenewal = this.store
          .withTransaction((tx) =>
            tx.renewInboxEventClaim({
              tenantId: input.tenantId,
              inboxEventId: stageA.inboxEventId,
              claim,
              leaseDurationMs,
            })
          )
          .then((renewed) => {
            if (!renewed) {
              leaseLost = true;
            }
          })
          .catch(() => {
            leaseLost = true;
          })
          .finally(() => {
            activeRenewal = null;
            if (!heartbeatStopped && !leaseLost) {
              scheduleHeartbeat();
            }
          });
      }, heartbeatIntervalMs);
    };
    scheduleHeartbeat();

    const pendingCtx = stageA.activeConfirmation
      ? {
          action: stageA.activeConfirmation.action as ConfirmableActionType,
          entities: stageA.activeConfirmation.entities,
          question: stageA.activeConfirmation.question_text,
        }
      : null;

    let extraction: Awaited<ReturnType<typeof extractCustomerMessage>>;
    try {
      extraction = await extractCustomerMessage(
        {
          message: input.text,
          reasonCode: stageA.reasonCode,
          knownCustomerNames: input.knownCustomerNames,
          preferredLanguage: input.preferredLanguage ?? null,
          shipmentCity: input.shipmentCity ?? null,
          now,
          pendingConfirmation: pendingCtx,
        },
        this.llm
      );
    } finally {
      heartbeatStopped = true;
      if (heartbeatTimer !== null) {
        clearTimeout(heartbeatTimer);
        heartbeatTimer = null;
      }
      if (activeRenewal !== null) {
        await activeRenewal;
      }
    }

    if (leaseLost) {
      const snapshot = await this.store.withTransaction(async (tx) => ({
        conv: await tx.loadConversation(input.tenantId, input.conversationId),
        inbox: await tx.loadInboxEvent(input.tenantId, stageA.inboxEventId),
      }));
      const latestState = snapshot.conv?.state ?? "AWAITING_CUSTOMER";
      const latestInboxStatus =
        snapshot.inbox?.processing_status ?? "processing";
      return {
        deduplicated: false,
        stale: true,
        superseded: latestInboxStatus === "superseded",
        deferred: false,
        processingInProgress: latestInboxStatus === "processing",
        inboxStatus: latestInboxStatus,
        state: latestState,
        aiSuppressed: true,
        proposedAction: null,
        entities: null,
        authorizedAction: null,
        authorizedEntities: null,
        needsClarification: false,
        needsLanguageChoice: false,
        escalatedToHuman: latestState === "HUMAN_TAKEOVER",
        optedOut: latestState === "OPTED_OUT",
        confirmationMatched: false,
        errorCode: "stale_processing_claim",
      };
    }

    // Pre-generate timeline IDs and encrypt any model-classified opt_out payload
    // OUTSIDE the retryable Stage C transaction.
    const preparedExtractionTimelineEventId = extraction.ok
      ? this.idGen()
      : null;
    const preparedModelStop =
      extraction.ok && extraction.proposedAction.type === "opt_out"
        ? this.prepareStopBundle(input.tenantId, stageA.inboxEventId)
        : null;

    // ---- Stage C: Short transaction (recheck claim, version, state; commit atomically) ----
    try {
      return await this.store.withTransaction(async (tx) => {
        const conv = await tx.loadConversation(
          input.tenantId,
          input.conversationId
        );
        if (!conv) {
          throw new PersistenceInvariantError("Conversation not found for tenant");
        }

        // If conversation changed while LLM call ran, explicitly finalize this
        // claim as superseded (non-AI-respondable) or retryable_failure (still active)
        // so it is never left indefinitely unprocessed.
        if (conv.version !== stageA.capturedVersion) {
          const currentCore = assertValidConversation(conv);
          const aiAllowed = canAiRespond(currentCore);
          const completionStatus = aiAllowed
            ? "retryable_failure"
            : "superseded";
          const errorCode = aiAllowed
            ? "stale_conversation_version"
            : "superseded_by_state_change";

          const completed = await tx.completeInboxEventClaim({
            tenantId: input.tenantId,
            inboxEventId: stageA.inboxEventId,
            claim,
            newStatus: completionStatus,
            errorCode,
            nextRetryAt: aiAllowed ? this.now().toISOString() : null,
          });
          if (!completed) {
            throw new StaleClaimRollbackError();
          }

          const latestInbox = await tx.loadInboxEvent(
            input.tenantId,
            stageA.inboxEventId
          );
          const finalStatus =
            latestInbox?.processing_status ?? completionStatus;

          return {
            deduplicated: false,
            stale: true,
            superseded: finalStatus === "superseded",
            deferred: false,
            processingInProgress: false,
            inboxStatus: finalStatus,
            state: conv.state,
            aiSuppressed: true,
            proposedAction: null,
            entities: null,
            authorizedAction: null,
            authorizedEntities: null,
            needsClarification: false,
            needsLanguageChoice: false,
            escalatedToHuman: finalStatus === "failed",
            optedOut: conv.state === "OPTED_OUT",
            confirmationMatched: false,
            errorCode,
          };
        }

        const working = assertValidConversation(conv);

        if (!canAiRespond(working)) {
          const completed = await tx.completeInboxEventClaim({
            tenantId: input.tenantId,
            inboxEventId: stageA.inboxEventId,
            claim,
            newStatus: "superseded",
            errorCode: "superseded_by_state_change",
          });
          if (!completed) {
            throw new StaleClaimRollbackError();
          }
          return {
            deduplicated: false,
            stale: true,
            superseded: true,
            deferred: false,
            processingInProgress: false,
            inboxStatus: "superseded",
            state: conv.state,
            aiSuppressed: true,
            proposedAction: null,
            entities: null,
            authorizedAction: null,
            authorizedEntities: null,
            needsClarification: false,
            needsLanguageChoice: false,
            escalatedToHuman: conv.state === "HUMAN_TAKEOVER",
            optedOut: conv.state === "OPTED_OUT",
            confirmationMatched: false,
            errorCode: "superseded_by_state_change",
          };
        }

        // Transient extractor error: record retryable_failure with explicit retry time
        if (!extraction.ok) {
          const isTransient =
            extraction.errorCode === "provider_timeout" ||
            extraction.errorCode === "rate_limited" ||
            extraction.errorCode === "provider_unavailable";
          const nextRetryAt = isTransient
            ? new Date(this.now().getTime() + this.retryBackoffMs).toISOString()
            : null;
          const completed = await tx.completeInboxEventClaim({
            tenantId: input.tenantId,
            inboxEventId: stageA.inboxEventId,
            claim,
            newStatus: isTransient ? "retryable_failure" : "processed",
            errorCode: extraction.errorCode,
            nextRetryAt,
          });
          if (!completed) {
            throw new StaleClaimRollbackError();
          }
          const latestInbox = await tx.loadInboxEvent(
            input.tenantId,
            stageA.inboxEventId
          );
          const finalStatus =
            latestInbox?.processing_status ??
            (isTransient ? "retryable_failure" : "processed");

          return {
            deduplicated: false,
            stale: false,
            superseded: false,
            deferred: finalStatus === "retryable_failure",
            processingInProgress: false,
            inboxStatus: finalStatus,
            state: conv.state,
            aiSuppressed: false,
            proposedAction: "ask_clarification",
            entities: null,
            authorizedAction: null,
            authorizedEntities: null,
            needsClarification: true,
            needsLanguageChoice: false,
            escalatedToHuman: extraction.escalate || finalStatus === "failed",
            optedOut: false,
            confirmationMatched: false,
            errorCode: extraction.errorCode,
          };
        }

        await tx.appendTimelineEvent({
          id: preparedExtractionTimelineEventId!,
          tenantId: input.tenantId,
          conversationId: conv.id,
          awb: conv.awb,
          eventType: "EXTRACTION",
          payload: {
            language: extraction.language,
            intent: extraction.intent,
            confidence: extraction.intentConfidence,
          },
        });

        // Model-classified opt-out matches deterministic STOP contract
        if (extraction.proposedAction.type === "opt_out") {
          const stopRes = transitionConversation(working, { type: "STOP" });
          const watermarks = mergeOrderingWatermarks(conv, stageA.orderingInput);
          const nextConv = stopRes.allowed
            ? await tx.saveConversation(
                {
                  ...conv,
                  ...stopRes.record,
                  ...(watermarks.last_processed_provider_sequence !== undefined
                    ? {
                        last_processed_provider_sequence:
                          watermarks.last_processed_provider_sequence,
                      }
                    : {}),
                  ...(watermarks.last_processed_provider_timestamp !== undefined
                    ? {
                        last_processed_provider_timestamp:
                          watermarks.last_processed_provider_timestamp,
                      }
                    : {}),
                  ...(watermarks.last_processed_received_at !== undefined
                    ? {
                        last_processed_received_at:
                          watermarks.last_processed_received_at,
                      }
                    : {}),
                },
                conv.version
              )
            : conv;
          await tx.cancelReminderForConversation(input.tenantId, conv.id);
          await tx.invalidateActiveConfirmations(input.tenantId, conv.id);
          await tx.invalidateRefusalEvidence(input.tenantId, conv.id);
          if (stopRes.allowed) {
            await tx.appendTimelineEvent({
              id: preparedModelStop!.optedOutTimelineEventId,
              tenantId: input.tenantId,
              conversationId: conv.id,
              awb: conv.awb,
              eventType: "OPTED_OUT",
              payload: { source: "model_intent" },
            });
          }
          let optOutOperationId: string | undefined;
          if (preparedModelStop!.emptyPayloadEncrypted !== undefined) {
            const stopOpRes = await tx.handleStopForOperations({
              tenantId: input.tenantId,
              conversationId: conv.id,
              stopSourceEventId: stageA.inboxEventId,
              newAuthorizationId: preparedModelStop!.authorizationId,
              newOperationId: preparedModelStop!.operationId,
              newOutboxId: preparedModelStop!.outboxId,
              newIdempotencyKey: preparedModelStop!.idempotencyKey,
              emptyPayloadEncrypted: preparedModelStop!.emptyPayloadEncrypted,
              emptyPayloadHash: preparedModelStop!.emptyPayloadHash,
              timelineEventId: preparedModelStop!.actionPendingTimelineEventId,
            });
            optOutOperationId = stopOpRes.optOutOperation.id;
          }
          const completed = await tx.completeInboxEventClaim({
            tenantId: input.tenantId,
            inboxEventId: stageA.inboxEventId,
            claim,
            newStatus: "processed",
          });
          if (!completed) {
            throw new StaleClaimRollbackError();
          }
          return {
            deduplicated: false,
            stale: false,
            superseded: false,
            deferred: false,
            processingInProgress: false,
            inboxStatus: "processed",
            state: nextConv.state,
            aiSuppressed: true,
            proposedAction: "opt_out",
            entities: null,
            authorizedAction: null,
            authorizedEntities: null,
            needsClarification: false,
            needsLanguageChoice: false,
            escalatedToHuman: false,
            optedOut: nextConv.state === "OPTED_OUT",
            confirmationMatched: false,
            inboxEventId: stageA.inboxEventId,
            ...(optOutOperationId ? { optOutOperationId } : {}),
          };
        }

        // Confirm against persisted active confirmation using store's trusted clock;
        // FAIL CLOSED if missing/expired/invalidated/mismatched/replayed.
        let confirmationMatched = false;
        let returnedAction: ProposedActionType | null =
          extraction.proposedAction.type;
        let returnedEntities: ExtractedEntities | null =
          extraction.proposedAction.entities;
        let authorizedAction: ConfirmableActionType | null = null;
        let authorizedEntities: ExtractedEntities | null = null;
        let needsClarification = extraction.needsClarification;
        let nextRes = { allowed: false, record: working };

        if (
          extraction.intent === "rto" &&
          stageA.activeConfirmation &&
          stageA.activeConfirmation.action === "rto" &&
          conv.reason_code === "CUSTOMER_REFUSED"
        ) {
          const evalRefusal = evaluateExplicitRefusal(input.text);
          if (evalRefusal.explicitRefusal) {
            const existingEvidence = await tx.getValidRefusalEvidence(
              input.tenantId,
              conv.id,
              stageA.activeConfirmation.generation
            );
            if (!existingEvidence) {
              await tx.recordRefusalEvidence({
                id: this.idGen(),
                tenant_id: input.tenantId,
                conversation_id: conv.id,
                confirmation_generation: stageA.activeConfirmation.generation,
                source_inbox_event_id: stageA.inboxEventId,
              });
            }
          }
        }

        if (extraction.intent === "confirm_yes") {
          if (!stageA.activeConfirmation || extraction.needsClarification) {
            returnedAction = "ask_clarification";
            returnedEntities = null;
            needsClarification = true;
          } else {
            const confirmed = await tx.confirmPendingConfirmation({
              tenantId: input.tenantId,
              conversationId: conv.id,
              generation: stageA.activeConfirmation.generation,
              action: stageA.activeConfirmation.action,
            });
            if (confirmed) {
              let rtoAllowed = true;
              if (confirmed.action === "rto") {
                const refusalEvidence = await tx.getValidRefusalEvidence(
                  input.tenantId,
                  conv.id,
                  confirmed.generation
                );
                rtoAllowed =
                  refusalEvidence !== null &&
                  refusalEvidence.explicit_refusal === true &&
                  canTriggerRto({
                    explicitRefusal: refusalEvidence.explicit_refusal,
                    confirmation: { required: true, confirmed: true },
                  }).valid;
              }
              if (rtoAllowed) {
                confirmationMatched = true;
                returnedAction = confirmed.action;
                returnedEntities = confirmed.entities;
                authorizedAction = confirmed.action;
                authorizedEntities = confirmed.entities;
                nextRes = transitionConversation(working, {
                  type: "CUSTOMER_CONFIRMED",
                });
              } else {
                returnedAction = "ask_clarification";
                returnedEntities = null;
                needsClarification = true;
              }
            } else {
              // Failed confirmation MUST NEVER return an executable action or entities
              returnedAction = "ask_clarification";
              returnedEntities = null;
              needsClarification = true;
            }
          }
        } else if (extraction.proposedAction.type === "close_politely") {
          nextRes = transitionConversation(working, { type: "CLOSE_POLITELY" });
        } else if (
          extraction.needsClarification &&
          working.state === "AWAITING_CUSTOMER"
        ) {
          nextRes = transitionConversation(working, {
            type: "CUSTOMER_PARTIAL_INFO",
          });
        }

        const watermarks = mergeOrderingWatermarks(conv, stageA.orderingInput);
        let finalConv = conv;
        if (nextRes.allowed || watermarks.changed) {
          finalConv = await tx.saveConversation(
            {
              ...conv,
              ...(nextRes.allowed ? nextRes.record : working),
              ...(watermarks.last_processed_provider_sequence !== undefined
                ? {
                    last_processed_provider_sequence:
                      watermarks.last_processed_provider_sequence,
                  }
                : {}),
              ...(watermarks.last_processed_provider_timestamp !== undefined
                ? {
                    last_processed_provider_timestamp:
                      watermarks.last_processed_provider_timestamp,
                  }
                : {}),
              ...(watermarks.last_processed_received_at !== undefined
                ? {
                    last_processed_received_at:
                      watermarks.last_processed_received_at,
                  }
                : {}),
            },
            conv.version
          );
        }

        const completed = await tx.completeInboxEventClaim({
          tenantId: input.tenantId,
          inboxEventId: stageA.inboxEventId,
          claim,
          newStatus: "processed",
        });
        if (!completed) {
          throw new StaleClaimRollbackError();
        }

        return {
          deduplicated: false,
          stale: false,
          superseded: false,
          deferred: false,
          processingInProgress: false,
          inboxStatus: "processed",
          state: finalConv.state,
          aiSuppressed: false,
          proposedAction: returnedAction,
          entities: returnedEntities,
          authorizedAction,
          authorizedEntities,
          needsClarification,
          needsLanguageChoice: extraction.needsLanguageChoice,
          escalatedToHuman: false,
          optedOut: finalConv.state === "OPTED_OUT",
          confirmationMatched,
          inboxEventId: stageA.inboxEventId,
        };
      });
    } catch (err) {
      if (err instanceof StaleClaimRollbackError) {
        const snapshot = await this.store.withTransaction(async (tx) => ({
          conv: await tx.loadConversation(input.tenantId, input.conversationId),
          inbox: await tx.loadInboxEvent(input.tenantId, stageA.inboxEventId),
        }));
        const latestState = snapshot.conv?.state ?? "AWAITING_CUSTOMER";
        const latestInboxStatus =
          snapshot.inbox?.processing_status ?? "processing";
        return {
          deduplicated: false,
          stale: true,
          superseded: latestInboxStatus === "superseded",
          deferred: false,
          processingInProgress: latestInboxStatus === "processing",
          inboxStatus: latestInboxStatus,
          state: latestState,
          aiSuppressed: true,
          proposedAction: null,
          entities: null,
          authorizedAction: null,
          authorizedEntities: null,
          needsClarification: false,
          needsLanguageChoice: false,
          escalatedToHuman: latestState === "HUMAN_TAKEOVER",
          optedOut: latestState === "OPTED_OUT",
          confirmationMatched: false,
          errorCode: "stale_processing_claim",
        };
      }
      throw err;
    }
  }

  async applyHumanTakeover(
    tenantId: string,
    conversationId: string
  ): Promise<PersistedConversation> {
    return this.store.withTransaction(async (tx) => {
      const conv = await tx.loadConversation(tenantId, conversationId);
      if (!conv) {
        throw new PersistenceInvariantError("Conversation not found for tenant");
      }
      const res = transitionConversation(conv, { type: "HUMAN_TAKEOVER" });
      if (!res.allowed) {
        throw new PersistenceInvariantError(res.reason ?? "Takeover blocked");
      }
      const saved = await tx.saveConversation(
        { ...conv, ...res.record },
        conv.version
      );
      await tx.cancelReminderForConversation(tenantId, conv.id);
      await tx.invalidateActiveConfirmations(tenantId, conv.id);
      await tx.invalidateRefusalEvidence(tenantId, conv.id);
      await tx.appendTimelineEvent({
        id: this.idGen(),
        tenantId,
        conversationId: conv.id,
        awb: conv.awb,
        eventType: "HUMAN_TAKEOVER",
        payload: { previous_state: conv.state },
      });
      return saved;
    });
  }

  async applyHumanRelease(
    tenantId: string,
    conversationId: string
  ): Promise<PersistedConversation> {
    return this.store.withTransaction(async (tx) => {
      const conv = await tx.loadConversation(tenantId, conversationId);
      if (!conv) {
        throw new PersistenceInvariantError("Conversation not found for tenant");
      }
      const res = transitionConversation(conv, { type: "HUMAN_RELEASE" });
      if (!res.allowed) {
        throw new PersistenceInvariantError(res.reason ?? "Release blocked");
      }
      const saved = await tx.saveConversation(
        { ...conv, ...res.record },
        conv.version
      );
      await tx.appendTimelineEvent({
        id: this.idGen(),
        tenantId,
        conversationId: conv.id,
        awb: conv.awb,
        eventType: "HUMAN_RELEASE",
        payload: { restored_state: saved.state },
      });
      return saved;
    });
  }
}
