/**
 * Stage 3D-3B: Outbound Messaging Delivery Worker.
 *
 * Strict 3-phase execution boundary:
 *   TX 1: `claimOutboundMessageLeaseOnly()` (outbound_message rows ONLY; never claims TMS ops)
 *   TX 2: inspect prior attempts -> recover unresolved `started_authorized` as `unknown`
 *         OR correlate stale `accepted` attempt WITHOUT sending again
 *         OR authorize new attempt via `authorizeOutboundAttemptAtomic()`
 *   HTTP: invoke `MessagingProviderAdapter.sendMessage()` OUTSIDE any database transaction
 *   TX 3: persist result via `recordOutboundAttemptResult()` (lease-fenced; stale -> evidence only)
 */

import { createHash } from "node:crypto";
import type { ConversationStore } from "./persistence-types";
import type { MessagingProviderAdapter, ProviderSendResult } from "./messaging-provider";

export interface OutboundDeliveryWorkerDeps {
  store: ConversationStore;
  provider: MessagingProviderAdapter;
  workerId: string;
  leaseDurationMs?: number;
  decryptMessage: (encryptedText: string) => string;
  now?: () => Date;
  generateAttemptId?: (messageId: string, attemptNumber: number) => string;
  generateIdempotencyKey?: (tenantId: string, messageId: string, attemptNumber: number) => string;
}

export type OutboundWorkerTickResult =
  | { status: "idle" }
  | { status: "max_attempts_exhausted"; outboxId: string; messageId: string }
  | { status: "recovered_uncertain"; outboxId: string; messageId: string; attemptId: string }
  | { status: "correlated_stale_accepted"; outboxId: string; messageId: string; attemptId: string; correlatedReceiptIds: string[] }
  | { status: "authorization_rejected"; outboxId: string; messageId: string; reason: string }
  | {
      status: "completed";
      outboxId: string;
      messageId: string;
      attemptId: string;
      applied: boolean;
      resultCategory: ProviderSendResult["category"];
      correlatedReceiptIds: string[];
    };

function sha256Hex(value: string): string {
  return createHash("sha256").update(value, "utf8").digest("hex");
}

export async function runOutboundDeliveryTick(
  tenantId: string,
  deps: OutboundDeliveryWorkerDeps
): Promise<OutboundWorkerTickResult> {
  const leaseDurationMs = deps.leaseDurationMs ?? 30_000;
  const now = deps.now ?? (() => new Date());
  const makeAttemptId =
    deps.generateAttemptId ?? ((msgId: string, num: number) => `att:${msgId}:${num}`);
  const makeIdempKey =
    deps.generateIdempotencyKey ??
    ((tid: string, msgId: string, num: number) => `idem:${tid}:${msgId}:${num}`);

  // ── TX 1: Claim outbound_message lease ONLY ────────────────────────────────
  const claimRes = await deps.store.withTransaction((tx) =>
    tx.claimOutboundMessageLeaseOnly({
      tenantId,
      workerId: deps.workerId,
      leaseDurationMs,
    })
  );

  if (claimRes.status === "idle") {
    return { status: "idle" };
  }
  if (claimRes.status === "max_attempts_exhausted") {
    return {
      status: "max_attempts_exhausted",
      outboxId: claimRes.outboxId,
      messageId: claimRes.messageId,
    };
  }

  const outbox = claimRes.outbox;
  const messageId = outbox.message_id;
  if (!messageId) {
    return {
      status: "authorization_rejected",
      outboxId: outbox.id,
      messageId: "",
      reason: "MISSING_MESSAGE_ID",
    };
  }
  const claim = { workerId: deps.workerId, leaseToken: outbox.lease_token };

  // ── TX 2: Inspect prior attempts, recover/correlate, or authorize dispatch ─
  const tx2 = await deps.store.withTransaction(async (tx) => {
    const msg = await tx.getMessageById(tenantId, messageId);
    if (!msg) {
      return { kind: "rejected" as const, reason: "MESSAGE_NOT_FOUND" };
    }

    const attempts = await tx.listOutboundAttempts(tenantId, messageId);
    const unresolved = attempts.find((a) => a.result_category === "started_authorized");
    if (unresolved) {
      await tx.markOutboundAttemptUncertainOnRecovery({
        tenantId,
        attemptId: unresolved.attempt_id,
        messageId,
        outboxId: outbox.id,
        claim,
        errorCode: "CRASH_RECOVERY_UNCERTAIN",
      });
      return { kind: "recovered" as const, attemptId: unresolved.attempt_id };
    }

    const accepted = attempts.find(
      (a) => a.result_category === "accepted" && Boolean(a.provider_message_id)
    );
    if (accepted) {
      const corr = await tx.correlateAcceptedOutboundAttempt({
        tenantId,
        attemptId: accepted.attempt_id,
        messageId,
        outboxId: outbox.id,
        providerName: accepted.provider_name,
      });
      return {
        kind: "correlated" as const,
        attemptId: accepted.attempt_id,
        correlatedReceiptIds: corr.correlatedReceiptIds,
      };
    }

    const plaintext = deps.decryptMessage(msg.raw_text_encrypted);
    const payloadHash = sha256Hex(
      JSON.stringify({
        tenantId,
        conversationId: outbox.conversation_id,
        messageId,
        providerName: deps.provider.capabilities.providerName,
        plaintext,
      })
    );

    const lastAttempt = attempts[attempts.length - 1];
    const nextAttemptNumber = (lastAttempt?.attempt_number ?? 0) + 1;
    const attemptId = makeAttemptId(messageId, nextAttemptNumber);

    const trustedNowMs = (await tx.getTrustedNow()).getTime();
    const supportsIdemp = deps.provider.capabilities.supportsIdempotency;
    const reuseUncertain =
      lastAttempt !== undefined && lastAttempt.result_category !== "retryable_no_mutation";

    const idempotencyKey = reuseUncertain
      ? lastAttempt.idempotency_key ?? null
      : supportsIdemp
      ? makeIdempKey(tenantId, messageId, nextAttemptNumber)
      : null;

    const idempotencyRetentionExpiresAt = reuseUncertain
      ? lastAttempt.idempotency_retention_expires_at ?? null
      : supportsIdemp && deps.provider.capabilities.idempotencyRetentionMs !== null
      ? new Date(trustedNowMs + deps.provider.capabilities.idempotencyRetentionMs).toISOString()
      : null;

    const auth = await tx.authorizeOutboundAttemptAtomic({
      tenantId,
      conversationId: outbox.conversation_id,
      messageId,
      outboxId: outbox.id,
      attemptId,
      claim,
      payloadHash,
      expectedMessageVersion: msg.version,
      providerName: deps.provider.capabilities.providerName,
      providerSupportsIdempotency: supportsIdemp,
      idempotencyKey,
      idempotencyRetentionExpiresAt,
    });

    if (!auth.authorized) {
      return { kind: "rejected" as const, reason: auth.reason };
    }

    return {
      kind: "authorized" as const,
      attemptId: auth.attempt.attempt_id,
      plaintext,
      payloadHash,
      idempotencyKey: auth.attempt.idempotency_key ?? null,
    };
  });

  if (tx2.kind === "recovered") {
    return {
      status: "recovered_uncertain",
      outboxId: outbox.id,
      messageId,
      attemptId: tx2.attemptId,
    };
  }
  if (tx2.kind === "correlated") {
    return {
      status: "correlated_stale_accepted",
      outboxId: outbox.id,
      messageId,
      attemptId: tx2.attemptId,
      correlatedReceiptIds: tx2.correlatedReceiptIds,
    };
  }
  if (tx2.kind === "rejected") {
    return {
      status: "authorization_rejected",
      outboxId: outbox.id,
      messageId,
      reason: tx2.reason,
    };
  }

  // ── Provider Call: OUTSIDE any database transaction ────────────────────────
  let sendResult: ProviderSendResult;
  try {
    sendResult = await deps.provider.sendMessage({
      tenantId,
      conversationId: outbox.conversation_id,
      messageId,
      plaintext: tx2.plaintext,
      payloadHash: tx2.payloadHash,
      idempotencyKey: tx2.idempotencyKey,
    });
  } catch (err) {
    sendResult = {
      category: "unknown",
      errorCode: err instanceof Error ? err.name || "PROVIDER_EXCEPTION" : "PROVIDER_EXCEPTION",
      responseReceivedAt: null,
    };
  }

  // Validate accepted responses before persistence so we never store contradictory state
  if (sendResult.category === "accepted") {
    const validProviderName =
      typeof sendResult.providerName === "string" &&
      sendResult.providerName.trim().length > 0 &&
      sendResult.providerName === deps.provider.capabilities.providerName;
    const validMsgId =
      typeof sendResult.providerMessageId === "string" &&
      sendResult.providerMessageId.trim().length > 0;
    const validTimestamp =
      typeof sendResult.responseReceivedAt === "string" &&
      Number.isFinite(Date.parse(sendResult.responseReceivedAt));
    if (!validProviderName || !validMsgId || !validTimestamp) {
      sendResult = {
        category: "unknown",
        errorCode: "MALFORMED_ACCEPTED_RESPONSE",
        responseReceivedAt: null,
      };
    }
  }

  // ── TX 3: Lease-fenced result persistence ──────────────────────────────────
  const tx3 = await deps.store.withTransaction((tx) =>
    tx.recordOutboundAttemptResult({
      tenantId,
      attemptId: tx2.attemptId,
      messageId,
      outboxId: outbox.id,
      claim,
      resultCategory: sendResult.category,
      providerName:
        sendResult.category === "accepted"
          ? sendResult.providerName
          : deps.provider.capabilities.providerName,
      providerMessageId:
        sendResult.category === "accepted" ? sendResult.providerMessageId : null,
      errorCode: sendResult.category === "accepted" ? null : sendResult.errorCode,
      responseReceivedAt: sendResult.responseReceivedAt,
      retryAfterMs:
        sendResult.category === "retryable_no_mutation" ? sendResult.retryAfterMs : undefined,
    })
  );

  return {
    status: "completed",
    outboxId: outbox.id,
    messageId,
    attemptId: tx2.attemptId,
    applied: tx3.applied,
    resultCategory: sendResult.category,
    correlatedReceiptIds: tx3.correlatedReceiptIds,
  };
}
