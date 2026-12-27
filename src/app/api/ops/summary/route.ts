import { NextResponse } from "next/server";
import { createRuntimeServices } from "@/lib/runtime/composition";
import { OperationsReadRepository } from "@/lib/ops/read-repository";
import { NO_STORE_HEADERS, requireOpsAuth } from "@/lib/ops/auth";
import { classifySafeErrorCode, logSafeError } from "@/lib/runtime/logger";

export async function GET(req: Request) {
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

  try {
    const services = createRuntimeServices();
    const repo = new OperationsReadRepository(services.pool);
    const summary = await repo.getSummary(services.env.defaultTenantId);
    return NextResponse.json(
      { tenantId: services.env.defaultTenantId, summary },
      { headers: NO_STORE_HEADERS }
    );
  } catch (err) {
    const code = classifySafeErrorCode(err, "ops");
    logSafeError({
      scope: "ops.summary",
      code,
      status: 503,
      err,
    });
    return NextResponse.json(
      { error: "Operations service unavailable", code },
      { status: 503, headers: NO_STORE_HEADERS }
    );
  }
}
