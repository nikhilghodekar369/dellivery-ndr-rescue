import { NextResponse } from "next/server";
import { createRuntimeServices } from "@/lib/runtime/composition";
import { PostgresBrandConfigStore } from "@/lib/agent/brand-config";
import {
  handleEvalConversationMessage,
  type EvalHandlerServices,
} from "@/lib/eval/handlers";

function buildServices(): EvalHandlerServices {
  const services = createRuntimeServices();
  return {
    tenantId: services.env.defaultTenantId,
    tmsApiKey: services.env.tmsApiKey,
    tms: services.tms,
    tmsWorkerClient: services.tmsWorkerClient,
    store: services.store,
    brandConfigStore: new PostgresBrandConfigStore(services.pool),
    workerId: services.env.workerId,
    llmConfig: {
      apiKey: services.env.llmApiKey ?? undefined,
      baseUrl: services.env.llmBaseUrl ?? undefined,
      model: services.env.llmModel ?? undefined,
    },
    encryptInboxPayload: services.encryptInboxPayload,
    encryptMessageText: services.encryptMessageText,
    decryptMessageText: services.decryptMessageText,
    encryptOperationPayload: services.encryptOperationPayload,
    decryptOperationPayload: services.decryptOperationPayload,
    close: services.close,
  };
}

export async function POST(
  req: Request,
  context: { params: Promise<{ id: string }> }
) {
  const { id: conversationId } = await context.params;
  const res = await handleEvalConversationMessage(
    req,
    conversationId,
    buildServices
  );
  return NextResponse.json(res.body, {
    status: res.status,
    headers: res.headers,
  });
}
