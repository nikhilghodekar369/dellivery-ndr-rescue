import { describe, it } from "node:test";
import assert from "node:assert/strict";
import nodeModule from "node:module";
import path from "node:path";
import { pathToFileURL } from "node:url";

const SRC_ROOT = path.resolve(process.cwd(), "src");
(
  nodeModule as unknown as {
    registerHooks: (hooks: {
      resolve: (
        specifier: string,
        context: unknown,
        nextResolve: (specifier: string, context: unknown) => unknown
      ) => unknown;
    }) => void;
  }
).registerHooks({
  resolve(specifier, context, nextResolve) {
    if (specifier.startsWith("@/")) {
      return {
        url: pathToFileURL(path.join(SRC_ROOT, `${specifier.slice(2)}.ts`)).href,
        shortCircuit: true,
      };
    }
    const parentUrl = (context as { parentURL?: string }).parentURL ?? "";
    if (
      !parentUrl.includes("node_modules") &&
      (specifier.startsWith("./") || specifier.startsWith("../")) &&
      !specifier.endsWith(".ts")
    ) {
      return nextResolve(`${specifier}.ts`, context);
    }
    return nextResolve(specifier, context);
  },
});

const { InMemoryConversationStore } = await import("./store.memory");
const { InMemoryBrandConfigStore } = await import("./brand-config");
const { ConversationOrchestrator } = await import("./orchestrator");
const { prepareAuthorizedOperation } = await import("./action-preparation");
const { runSingleTmsExecutionStep } = await import("./tms-execution-worker");
const { CANONICAL_SCHEMA_VERSION, canonicalizeJson, sha256Hex } = await import("./action-preparation");
import type { TmsClient } from "../tms/client";

const NOW = new Date("2026-12-28T06:00:00Z");
const EXPIRES = "2026-12-28T12:00:00Z";

function makeTmsClient() {
  const calls: string[] = [];
  const client = {
    async postReattempt(awb: string) {
      calls.push(`reattempt:${awb}`);
      return { ok: true };
    },
    async postAddressUpdate(awb: string) {
      calls.push(`address:${awb}`);
      return { ok: true };
    },
    async postPaymentMode(awb: string) {
      calls.push(`prepaid:${awb}`);
      return { ok: true };
    },
    async postRto(awb: string) {
      calls.push(`rto:${awb}`);
      return { ok: true };
    },
    async postOptOut(awb: string) {
      calls.push(`opt_out:${awb}`);
      return { ok: true };
    },
  } as unknown as TmsClient;
  return { client, calls };
}

async function seedPreparedOperation(params: {
  store: InstanceType<typeof InMemoryConversationStore>;
  tenantId: string;
  brandId: string;
  suffix: string;
  action: "reattempt" | "rto" | "prepaid";
}) {
  const { store, tenantId, brandId, suffix, action } = params;
  const convId = `c-${suffix}`;
  const entities = action === "reattempt" ? { day_offset: 1, slot: "morning" as const } : {};
  const normHash = sha256Hex(canonicalizeJson(entities));

  await store.withTransaction(async (tx) => {
    await tx.createConversation({
      id: convId,
      tenant_id: tenantId,
      ndr_id: `NDR-${suffix}`,
      awb: `AWB-${suffix}`,
      brand_id: brandId,
      reason_code: action === "rto" ? "CUSTOMER_REFUSED" : "CUSTOMER_NOT_REACHABLE",
      state: "AWAITING_CONFIRMATION",
      reminder_count: 0,
      reminder_status: "none",
      ai_paused: false,
    });
    await tx.createPendingConfirmation({
      id: `conf-${suffix}`,
      tenant_id: tenantId,
      conversation_id: convId,
      generation: 1,
      action,
      entities,
      question_text: "Confirm?",
      status: "confirmed",
      expires_at: EXPIRES,
    });
    const refusalId: string | null = null;
    await tx.createAuthorizationSnapshot({
      id: `auth-${suffix}`,
      tenant_id: tenantId,
      conversation_id: convId,
      conversation_version: 1,
      ndr_id: `NDR-${suffix}`,
      source_event_id: `ev-${suffix}`,
      initiated_by: "customer",
      shipment_id: `AWB-${suffix}`,
      action,
      confirmation_id: `conf-${suffix}`,
      confirmation_generation: 1,
      refusal_evidence_id: refusalId,
      serviceability_check_id: null,
      canonical_schema_version: CANONICAL_SCHEMA_VERSION,
      normalized_payload_hash: normHash,
      status: "active",
      expires_at: EXPIRES,
    });
  });

  const conv = await store.withTransaction((tx) => tx.loadConversation(tenantId, convId));
  return prepareAuthorizedOperation(
    {
      store,
      encryptPayload: (p) => `enc::${p}`,
      now: () => NOW,
    },
    {
      tenantId,
      conversationId: convId,
      authorizationId: `auth-${suffix}`,
      expectedConversationVersion: conv!.version,
    }
  );
}

describe("G2 TX2 brand policy defense-in-depth in tms-execution-worker", () => {
  it("permits reattempt when brand allows it and blocks prohibited RTO with zero TMS writes", async () => {
    const store = new InMemoryConversationStore({ now: () => NOW });
    const brandConfigStore = new InMemoryBrandConfigStore();
    await brandConfigStore.upsertBrandConfig({
      tenantId: "t1",
      brandId: "brand-a",
      supportedLanguages: ["en"],
      defaultLanguage: "en",
      tone: "concise",
      allowedActions: ["reattempt"],
    });

    const allowed = await seedPreparedOperation({
      store,
      tenantId: "t1",
      brandId: "brand-a",
      suffix: "allow-reatt",
      action: "reattempt",
    });
    const fake1 = makeTmsClient();
    const res1 = await runSingleTmsExecutionStep(
      {
        store,
        tmsClient: fake1.client,
        brandConfigStore,
        decryptPayload: (s) => s.replace(/^enc::/, ""),
        workerId: "w1",
        leaseDurationMs: 10_000,
        now: () => NOW,
      },
      { tenantId: "t1", targetOperationId: allowed.operation.id }
    );
    assert.equal(res1.outcome, "dispatched_awaiting_verification");
    assert.equal(fake1.calls.length, 1);

    // Operation created bypassing handler-level check -> worker blocks it in TX2
    const blocked = await seedPreparedOperation({
      store,
      tenantId: "t1",
      brandId: "brand-a",
      suffix: "block-prepaid",
      action: "prepaid",
    });
    const fake2 = makeTmsClient();
    const res2 = await runSingleTmsExecutionStep(
      {
        store,
        tmsClient: fake2.client,
        brandConfigStore,
        decryptPayload: (s) => s.replace(/^enc::/, ""),
        workerId: "w1",
        leaseDurationMs: 10_000,
        now: () => NOW,
      },
      { tenantId: "t1", targetOperationId: blocked.operation.id }
    );
    assert.equal(res2.outcome, "pre_dispatch_blocked");
    assert.equal(res2.errorCode, "brand_action_not_allowed");
    assert.equal(fake2.calls.length, 0);
  });

  it("blocks dispatch when brand policy changes after operation creation, and isolates same brandId across tenants", async () => {
    const store = new InMemoryConversationStore({ now: () => NOW });
    const brandConfigStore = new InMemoryBrandConfigStore();
    await brandConfigStore.upsertBrandConfig({
      tenantId: "t1",
      brandId: "shared-brand",
      supportedLanguages: ["en"],
      defaultLanguage: "en",
      tone: "warm",
      allowedActions: ["prepaid"],
    });
    await brandConfigStore.upsertBrandConfig({
      tenantId: "t2",
      brandId: "shared-brand",
      supportedLanguages: ["en"],
      defaultLanguage: "en",
      tone: "warm",
      allowedActions: ["prepaid"],
    });

    const opT1 = await seedPreparedOperation({
      store,
      tenantId: "t1",
      brandId: "shared-brand",
      suffix: "chg-t1",
      action: "prepaid",
    });
    const opT2 = await seedPreparedOperation({
      store,
      tenantId: "t2",
      brandId: "shared-brand",
      suffix: "chg-t2",
      action: "prepaid",
    });

    // Restrict ONLY t1 after both operations were created
    await brandConfigStore.upsertBrandConfig({
      tenantId: "t1",
      brandId: "shared-brand",
      supportedLanguages: ["en"],
      defaultLanguage: "en",
      tone: "warm",
      allowedActions: [],
    });

    const fakeT1 = makeTmsClient();
    const resT1 = await runSingleTmsExecutionStep(
      {
        store,
        tmsClient: fakeT1.client,
        brandConfigStore,
        decryptPayload: (s) => s.replace(/^enc::/, ""),
        workerId: "w1",
        leaseDurationMs: 10_000,
        now: () => NOW,
      },
      { tenantId: "t1", targetOperationId: opT1.operation.id }
    );
    assert.equal(resT1.outcome, "pre_dispatch_blocked");
    assert.equal(resT1.errorCode, "brand_action_not_allowed");
    assert.equal(fakeT1.calls.length, 0);

    // t2 with same brandId remains permitted
    const fakeT2 = makeTmsClient();
    const resT2 = await runSingleTmsExecutionStep(
      {
        store,
        tmsClient: fakeT2.client,
        brandConfigStore,
        decryptPayload: (s) => s.replace(/^enc::/, ""),
        workerId: "w1",
        leaseDurationMs: 10_000,
        now: () => NOW,
      },
      { tenantId: "t2", targetOperationId: opT2.operation.id }
    );
    assert.equal(resT2.outcome, "dispatched_awaiting_verification");
    assert.equal(fakeT2.calls.length, 1);
  });

  it("always permits opt_out (STOP) even when brand allowedActions is empty", async () => {
    const store = new InMemoryConversationStore({ now: () => NOW });
    const brandConfigStore = new InMemoryBrandConfigStore();
    await brandConfigStore.upsertBrandConfig({
      tenantId: "t1",
      brandId: "brand-strict",
      supportedLanguages: ["en"],
      defaultLanguage: "en",
      tone: "concise",
      allowedActions: [],
    });

    const convId = "c-optout-strict";
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: convId,
        tenant_id: "t1",
        ndr_id: "NDR-optout-strict",
        awb: "AWB-optout-strict",
        brand_id: "brand-strict",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
    });

    const orch = new ConversationOrchestrator({
      store,
      llm: {
        async completeJson() {
          throw new Error("LLM must not be called on deterministic STOP");
        },
      },
      encryptOptOutPayload: (_t, _id, p) => `enc::${p}`,
      now: () => NOW,
    });
    const stopRes = await orch.processInboundMessage({
      tenantId: "t1",
      conversationId: convId,
      providerMessageId: "pm-optout-strict",
      text: "STOP",
      payloadHash: sha256Hex("STOP"),
      rawTextEncrypted: "enc::STOP",
    });
    assert.equal(stopRes.optedOut, true);
    assert.ok(stopRes.optOutOperationId);

    const fake = makeTmsClient();
    const res = await runSingleTmsExecutionStep(
      {
        store,
        tmsClient: fake.client,
        brandConfigStore,
        decryptPayload: (s) => s.replace(/^enc::/, ""),
        workerId: "w1",
        leaseDurationMs: 10_000,
        now: () => NOW,
      },
      { tenantId: "t1", targetOperationId: stopRes.optOutOperationId }
    );
    assert.equal(res.outcome, "dispatched_awaiting_verification");
    assert.equal(fake.calls.length, 1);
  });

  it("fails closed with brand_policy_unavailable when brandConfigStore is omitted on non-opt_out action", async () => {
    const store = new InMemoryConversationStore({ now: () => NOW });
    const op = await seedPreparedOperation({
      store,
      tenantId: "t1",
      brandId: "brand-a",
      suffix: "missing-store",
      action: "reattempt",
    });

    const fake = makeTmsClient();
    const res = await runSingleTmsExecutionStep(
      {
        store,
        tmsClient: fake.client,
        decryptPayload: (s) => s.replace(/^enc::/, ""),
        workerId: "w1",
        leaseDurationMs: 10_000,
        now: () => NOW,
      },
      { tenantId: "t1", targetOperationId: op.operation.id }
    );
    assert.equal(res.outcome, "pre_dispatch_blocked");
    assert.equal(res.errorCode, "brand_policy_unavailable");
    assert.equal(fake.calls.length, 0);
  });
});
