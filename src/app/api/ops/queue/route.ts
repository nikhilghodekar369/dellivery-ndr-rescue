import { NextResponse } from "next/server";
import { createRuntimeServices } from "@/lib/runtime/composition";
import {
  ALLOWED_CONVERSATION_STATES,
  ALLOWED_OPERATION_STATUSES,
  ALLOWED_REASON_CODES,
  OperationsReadRepository,
} from "@/lib/ops/read-repository";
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

  const url = new URL(req.url);
  const rawLimit = url.searchParams.get("limit") ?? "50";
  const parsedLimit = Number(rawLimit);
  if (!Number.isInteger(parsedLimit) || parsedLimit < 1 || parsedLimit > 200) {
    return NextResponse.json(
      { error: "Query parameter limit must be an integer between 1 and 200" },
      { status: 400, headers: NO_STORE_HEADERS }
    );
  }

  const search = url.searchParams.get("q")?.trim() || undefined;
  if (search && search.length > 128) {
    return NextResponse.json(
      { error: "Query parameter q must be at most 128 characters" },
      { status: 400, headers: NO_STORE_HEADERS }
    );
  }

  const state = url.searchParams.get("state")?.trim() || undefined;
  if (state && !ALLOWED_CONVERSATION_STATES.has(state)) {
    return NextResponse.json(
      { error: "Invalid state filter" },
      { status: 400, headers: NO_STORE_HEADERS }
    );
  }

  const operationStatus = url.searchParams.get("opStatus")?.trim() || undefined;
  if (operationStatus && !ALLOWED_OPERATION_STATUSES.has(operationStatus)) {
    return NextResponse.json(
      { error: "Invalid opStatus filter" },
      { status: 400, headers: NO_STORE_HEADERS }
    );
  }

  const reasonCode = url.searchParams.get("reason")?.trim() || undefined;
  if (reasonCode && !ALLOWED_REASON_CODES.has(reasonCode)) {
    return NextResponse.json(
      { error: "Invalid reason filter" },
      { status: 400, headers: NO_STORE_HEADERS }
    );
  }

  try {
    const services = createRuntimeServices();
    const repo = new OperationsReadRepository(services.pool);
    const items = await repo.listQueue(services.env.defaultTenantId, {
      limit: parsedLimit,
      search,
      state,
      operationStatus,
      reasonCode,
    });
    return NextResponse.json(
      { tenantId: services.env.defaultTenantId, items },
      { headers: NO_STORE_HEADERS }
    );
  } catch (err) {
    const code = classifySafeErrorCode(err, "ops");
    logSafeError({
      scope: "ops.queue",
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
