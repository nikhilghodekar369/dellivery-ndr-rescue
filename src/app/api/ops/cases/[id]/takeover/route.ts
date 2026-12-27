import crypto from "node:crypto";
import { NextResponse } from "next/server";
import { createRuntimeServices } from "@/lib/runtime/composition";
import {
  NO_STORE_HEADERS,
  requireOpsAuth,
  validateSameOrigin,
} from "@/lib/ops/auth";
import { classifySafeErrorCode, logSafeError } from "@/lib/runtime/logger";

const TERMINAL_STATES = new Set([
  "OPTED_OUT",
  "RESOLVED",
  "CLOSED",
  "ESCALATED",
  "EXPIRED",
  "FAILED",
]);
const CONVERSATION_ID_RE = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;

export async function POST(
  req: Request,
  context: { params: Promise<{ id: string }> }
) {
  if (!validateSameOrigin(req)) {
    return NextResponse.json(
      { error: "Cross-origin request rejected" },
      { status: 403, headers: NO_STORE_HEADERS }
    );
  }

  const auth = requireOpsAuth(
    req,
    process.env.OPS_API_TOKEN?.trim() || null,
    process.env.OPS_SESSION_SECRET?.trim() || null
  );
  if (!auth.ok) {
    return NextResponse.json(
      { error: auth.error },
      { status: auth.status, headers: NO_STORE_HEADERS }
    );
  }

  const { id: conversationId } = await context.params;
  if (!CONVERSATION_ID_RE.test(conversationId)) {
    return NextResponse.json(
      { error: "Invalid conversation ID" },
      { status: 400, headers: NO_STORE_HEADERS }
    );
  }

  let services;
  try {
    services = createRuntimeServices();
    const tenantId = services.env.defaultTenantId;

    const result = await services.store.withTransaction(async (tx) => {
      const conv = await tx.loadConversation(tenantId, conversationId);
      if (!conv) {
        return { kind: "not_found" as const };
      }
      if (TERMINAL_STATES.has(conv.state)) {
        return { kind: "terminal_protected" as const, state: conv.state };
      }
      // Repeated takeover is idempotent: no version bump or duplicate timeline event.
      if (conv.state === "HUMAN_TAKEOVER" && conv.ai_paused) {
        return {
          kind: "ok" as const,
          idempotent: true,
          conversation: conv,
        };
      }

      // Preserve exact state-machine invariant for previous_state.
      const safePrevious =
        conv.state === "HUMAN_TAKEOVER"
          ? conv.previous_state
          : conv.state === "REMINDER_SCHEDULED"
            ? "AWAITING_CUSTOMER"
            : conv.state;

      const opRes = await tx.handleHumanTakeoverForOperations({
        tenantId,
        conversationId,
      });
      const outboundRes = await tx.applyControlWithdrawalToOutbound({
        tenantId,
        conversationId,
        cause: "HUMAN_TAKEOVER",
      });
      const reminderRes = await tx.cancelReminderForConversation(
        tenantId,
        conversationId
      );
      const nextReminderStatus =
        conv.reminder_status === "reserved" ||
        reminderRes.cancelledReminderIds.length > 0
          ? "cancelled"
          : conv.reminder_status;

      const updatedConv = await tx.saveConversation(
        {
          ...conv,
          state: "HUMAN_TAKEOVER",
          previous_state: safePrevious,
          ai_paused: true,
          reminder_status: nextReminderStatus,
        },
        conv.version
      );

      await tx.appendTimelineEvent({
        id: `tl:ht:${crypto.randomUUID()}`,
        tenantId,
        conversationId,
        awb: conv.awb,
        eventType: "HUMAN_TAKEOVER",
        payload: {
          previous_state: safePrevious,
        },
      });

      return {
        kind: "ok" as const,
        conversation: updatedConv,
        operations: opRes,
        outbound: outboundRes,
        reminders: reminderRes,
        externalActionWarning:
          opRes.suppressedOperationIds.length > 0
            ? "One or more operations had already started dispatch to TMS. Human takeover paused future AI retries locally only and did NOT cancel or reverse any TMS action."
            : null,
      };
    });

    if (result.kind === "not_found") {
      return NextResponse.json(
        { error: "Conversation not found" },
        { status: 404, headers: NO_STORE_HEADERS }
      );
    }
    if (result.kind === "terminal_protected") {
      return NextResponse.json(
        { error: "Cannot take over a terminal or opted-out conversation" },
        { status: 409, headers: NO_STORE_HEADERS }
      );
    }

    return NextResponse.json(
      { ok: true, conversationId, ...result },
      { headers: NO_STORE_HEADERS }
    );
  } catch (err) {
    const code = classifySafeErrorCode(err, "ops");
    logSafeError({
      scope: "ops.takeover",
      code: code === "OPS_CONFIG_ERROR" ? code : "OPS_TAKEOVER_ERROR",
      status: 503,
      err,
      conversationId,
    });
    return NextResponse.json(
      { error: "Takeover operation failed", code },
      { status: 503, headers: NO_STORE_HEADERS }
    );
  } finally {
    await services?.close();
  }
}
