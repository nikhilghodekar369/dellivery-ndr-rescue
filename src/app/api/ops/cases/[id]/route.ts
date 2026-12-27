import { NextResponse } from "next/server";
import { createRuntimeServices } from "@/lib/runtime/composition";
import { decryptAead } from "@/lib/crypto/aead";
import { OperationsReadRepository } from "@/lib/ops/read-repository";
import { NO_STORE_HEADERS, requireOpsAuth } from "@/lib/ops/auth";
import { classifySafeErrorCode, logSafeError } from "@/lib/runtime/logger";

const CONVERSATION_ID_RE = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;

export async function GET(
  req: Request,
  context: { params: Promise<{ id: string }> }
) {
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

  try {
    const services = createRuntimeServices();
    const repo = new OperationsReadRepository(services.pool);
    const detail = await repo.getCaseDetail(
      services.env.defaultTenantId,
      conversationId,
      ({ tenantId, messageId, ciphertext }) =>
        decryptAead(
          ciphertext,
          {
            tenantId,
            table: "messages",
            column: "raw_text_encrypted",
            recordId: messageId,
          },
          services.keyring
        )
    );
    if (!detail) {
      return NextResponse.json(
        { error: "Conversation not found" },
        { status: 404, headers: NO_STORE_HEADERS }
      );
    }
    return NextResponse.json(
      { tenantId: services.env.defaultTenantId, ...detail },
      { headers: NO_STORE_HEADERS }
    );
  } catch (err) {
    const code = classifySafeErrorCode(err, "ops");
    logSafeError({
      scope: "ops.case_detail",
      code: code === "OPS_CONFIG_ERROR" ? code : "OPS_CASE_DETAIL_ERROR",
      status: 503,
      err,
      conversationId,
    });
    return NextResponse.json(
      { error: "Operations service unavailable", code },
      { status: 503, headers: NO_STORE_HEADERS }
    );
  }
}
