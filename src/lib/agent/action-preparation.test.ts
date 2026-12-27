import { describe, it } from "node:test";
import assert from "node:assert/strict";
import nodeModule from "node:module";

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
  resolve(specifier: string, context: unknown, nextResolve: (s: string, c: unknown) => unknown) {
    if (
      (specifier.startsWith("./") || specifier.startsWith("../")) &&
      !specifier.endsWith(".ts") &&
      !specifier.endsWith(".js") &&
      !specifier.endsWith(".json")
    ) {
      return nextResolve(`${specifier}.ts`, context);
    }
    return nextResolve(specifier, context);
  },
});

const { InMemoryConversationStore } = await import("./store.memory");
const {
  ConcurrencyConflictError,
  PayloadIntegrityConflictError,
  PersistenceInvariantError,
} = await import("./persistence-types");
const {
  CANONICAL_SCHEMA_VERSION,
  buildNormalizedEntitiesForAction,
  canonicalizeJson,
  deriveIdempotencyKey,
  prepareAuthorizedOperation,
  sha256Hex,
} = await import("./action-preparation");

// 2026-12-28 is Monday IST (day_offset 0 = Mon, 1 = Tue)
const MONDAY_IST = new Date("2026-12-28T05:00:00.000Z");

describe("Stage 3C-2B action preparation", () => {
  it("prepares reattempt, address_update, prepaid, and rto with exact canonical M2 payloads", async () => {
    const store = new InMemoryConversationStore({ now: () => MONDAY_IST });
    const encrypt = (s: string) => `enc::${s}`;
    const deps = {
      store,
      now: () => MONDAY_IST,
      encryptPayload: encrypt,
    };

    // 1. reattempt
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-reatt",
        tenant_id: "t1",
        ndr_id: "NDR-1",
        awb: "AWB-1",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CONFIRMATION",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.createPendingConfirmation({
        id: "conf-reatt",
        tenant_id: "t1",
        conversation_id: "c-reatt",
        generation: 1,
        action: "reattempt",
        entities: { day_offset: 1, slot: "morning" },
        question_text: "Confirm?",
        status: "active",
        expires_at: "2026-12-28T08:00:00.000Z",
      });
      const c = await tx.confirmPendingConfirmation({
        tenantId: "t1",
        conversationId: "c-reatt",
        generation: 1,
        action: "reattempt",
      });
      await tx.createAuthorizationSnapshot({
        id: "auth-reatt",
        tenant_id: "t1",
        conversation_id: "c-reatt",
        shipment_id: "AWB-1",
        ndr_id: "NDR-1",
        action: "reattempt",
        confirmation_id: "conf-reatt",
        confirmation_generation: 1,
        refusal_evidence_id: null,
        serviceability_check_id: null,
        source_event_id: "evt-1",
        initiated_by: "customer",
        canonical_schema_version: CANONICAL_SCHEMA_VERSION,
        normalized_payload_hash: sha256Hex(
          canonicalizeJson(buildNormalizedEntitiesForAction("reattempt", c!.entities))
        ),
        conversation_version: 1,
        expires_at: "2026-12-28T07:00:00.000Z",
        status: "active",
      });
    });

    const r1 = await prepareAuthorizedOperation(deps, {
      tenantId: "t1",
      conversationId: "c-reatt",
      authorizationId: "auth-reatt",
      expectedConversationVersion: 1,
    });
    assert.equal(r1.dispatched, false);
    assert.equal(r1.operation.status, "pending");
    assert.equal(r1.outbox.status, "pending");
    assert.equal(r1.authorization.status, "consumed");
    assert.equal(r1.conversation.version, 2);
    assert.equal(r1.operation.idempotency_key, deriveIdempotencyKey("auth-reatt"));
    assert.equal(
      r1.operation.request_payload_encrypted,
      'enc::{"date":"2026-12-29","slot":"morning"}'
    );

    // 2. address_update
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-addr",
        tenant_id: "t1",
        ndr_id: "NDR-2",
        awb: "AWB-2",
        brand_id: "b1",
        reason_code: "ADDRESS_ISSUE",
        state: "AWAITING_CONFIRMATION",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.createPendingConfirmation({
        id: "conf-addr",
        tenant_id: "t1",
        conversation_id: "c-addr",
        generation: 1,
        action: "address_update",
        entities: {
          line1: "12 MG Road",
          landmark: "Near Park",
          city: "Pune",
          pincode: "411001",
        },
        question_text: "Confirm?",
        status: "active",
        expires_at: "2026-12-28T08:00:00.000Z",
      });
      const c = await tx.confirmPendingConfirmation({
        tenantId: "t1",
        conversationId: "c-addr",
        generation: 1,
        action: "address_update",
      });
      await tx.createServiceabilityCheck({
        id: "svc-ok",
        tenant_id: "t1",
        conversation_id: "c-addr",
        shipment_id: "AWB-2",
        pincode: "411001",
        serviceable: true,
        checked_at: "2026-12-28T04:55:00.000Z",
        expires_at: "2026-12-28T06:00:00.000Z",
        source_version: "v1",
      });
      await tx.createAuthorizationSnapshot({
        id: "auth-addr",
        tenant_id: "t1",
        conversation_id: "c-addr",
        shipment_id: "AWB-2",
        ndr_id: "NDR-2",
        action: "address_update",
        confirmation_id: "conf-addr",
        confirmation_generation: 1,
        refusal_evidence_id: null,
        serviceability_check_id: "svc-ok",
        source_event_id: "evt-2",
        initiated_by: "customer",
        canonical_schema_version: CANONICAL_SCHEMA_VERSION,
        normalized_payload_hash: sha256Hex(
          canonicalizeJson(buildNormalizedEntitiesForAction("address_update", c!.entities))
        ),
        conversation_version: 1,
        expires_at: "2026-12-28T07:00:00.000Z",
        status: "active",
      });
    });

    const r2 = await prepareAuthorizedOperation(deps, {
      tenantId: "t1",
      conversationId: "c-addr",
      authorizationId: "auth-addr",
      expectedConversationVersion: 1,
    });
    assert.equal(
      r2.operation.request_payload_encrypted,
      'enc::{"city":"Pune","landmark":"Near Park","line1":"12 MG Road","pincode":"411001"}'
    );

    // 3. prepaid (mode switch only, never marks payment completed)
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-pre",
        tenant_id: "t1",
        ndr_id: "NDR-3",
        awb: "AWB-3",
        brand_id: "b1",
        reason_code: "COD_NOT_READY",
        state: "AWAITING_CONFIRMATION",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.createPendingConfirmation({
        id: "conf-pre",
        tenant_id: "t1",
        conversation_id: "c-pre",
        generation: 1,
        action: "prepaid",
        entities: {},
        question_text: "Confirm?",
        status: "active",
        expires_at: "2026-12-28T08:00:00.000Z",
      });
      const c = await tx.confirmPendingConfirmation({
        tenantId: "t1",
        conversationId: "c-pre",
        generation: 1,
        action: "prepaid",
      });
      await tx.createAuthorizationSnapshot({
        id: "auth-pre",
        tenant_id: "t1",
        conversation_id: "c-pre",
        shipment_id: "AWB-3",
        ndr_id: "NDR-3",
        action: "prepaid",
        confirmation_id: "conf-pre",
        confirmation_generation: 1,
        refusal_evidence_id: null,
        serviceability_check_id: null,
        source_event_id: "evt-3",
        initiated_by: "customer",
        canonical_schema_version: CANONICAL_SCHEMA_VERSION,
        normalized_payload_hash: sha256Hex(canonicalizeJson({})),
        conversation_version: 1,
        expires_at: "2026-12-28T07:00:00.000Z",
        status: "active",
      });
    });

    const r3 = await prepareAuthorizedOperation(deps, {
      tenantId: "t1",
      conversationId: "c-pre",
      authorizationId: "auth-pre",
      expectedConversationVersion: 1,
    });
    assert.equal(r3.operation.request_payload_encrypted, 'enc::{"mode":"prepaid"}');
    assert.equal(r3.operation.tms_verified, false);

    // 4. rto (requires BOTH explicit refusal evidence AND persisted confirmation)
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-rto",
        tenant_id: "t1",
        ndr_id: "NDR-4",
        awb: "AWB-4",
        brand_id: "b1",
        reason_code: "CUSTOMER_REFUSED",
        state: "AWAITING_CONFIRMATION",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.insertInboxEvent({
        id: "inb-rto",
        tenant_id: "t1",
        conversation_id: "c-rto",
        source: "customer_channel",
        event_type: "customer_message",
        canonical_event_id: "msg-rto-1",
        payload_hash: "h-rto",
        event_payload_encrypted: "I refuse delivery.",
        received_at: "2026-12-28T04:50:00.000Z",
      });
      await tx.createPendingConfirmation({
        id: "conf-rto",
        tenant_id: "t1",
        conversation_id: "c-rto",
        generation: 1,
        action: "rto",
        entities: {},
        question_text: "Confirm RTO?",
        status: "active",
        expires_at: "2026-12-28T08:00:00.000Z",
      });
      await tx.recordRefusalEvidence({
        id: "ev-rto",
        tenant_id: "t1",
        conversation_id: "c-rto",
        confirmation_generation: 1,
        source_inbox_event_id: "inb-rto",
      });
      const c = await tx.confirmPendingConfirmation({
        tenantId: "t1",
        conversationId: "c-rto",
        generation: 1,
        action: "rto",
      });
      await tx.createAuthorizationSnapshot({
        id: "auth-rto",
        tenant_id: "t1",
        conversation_id: "c-rto",
        shipment_id: "AWB-4",
        ndr_id: "NDR-4",
        action: "rto",
        confirmation_id: "conf-rto",
        confirmation_generation: 1,
        refusal_evidence_id: "ev-rto",
        serviceability_check_id: null,
        source_event_id: "evt-4",
        initiated_by: "customer",
        canonical_schema_version: CANONICAL_SCHEMA_VERSION,
        normalized_payload_hash: sha256Hex(canonicalizeJson({})),
        conversation_version: 1,
        expires_at: "2026-12-28T07:00:00.000Z",
        status: "active",
      });
    });

    const r4 = await prepareAuthorizedOperation(deps, {
      tenantId: "t1",
      conversationId: "c-rto",
      authorizationId: "auth-rto",
      expectedConversationVersion: 1,
    });
    assert.equal(
      r4.operation.request_payload_encrypted,
      'enc::{"reason":"CUSTOMER_REFUSED"}'
    );
  });

  it("rejects Sunday reattempt, mismatched hash, and concurrent duplicate preparation", async () => {
    // 2026-12-26 is Saturday IST -> day_offset 1 is Sunday
    const SATURDAY_IST = new Date("2026-12-26T05:00:00.000Z");
    const store = new InMemoryConversationStore({ now: () => SATURDAY_IST });
    const deps = {
      store,
      now: () => SATURDAY_IST,
      encryptPayload: (s: string) => `enc::${s}`,
    };

    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-sun",
        tenant_id: "t1",
        ndr_id: "NDR-S",
        awb: "AWB-S",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CONFIRMATION",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.createPendingConfirmation({
        id: "conf-sun",
        tenant_id: "t1",
        conversation_id: "c-sun",
        generation: 1,
        action: "reattempt",
        entities: { day_offset: 1, slot: "morning" },
        question_text: "Confirm?",
        status: "active",
        expires_at: "2026-12-26T08:00:00.000Z",
      });
      const c = await tx.confirmPendingConfirmation({
        tenantId: "t1",
        conversationId: "c-sun",
        generation: 1,
        action: "reattempt",
      });
      await tx.createAuthorizationSnapshot({
        id: "auth-sun",
        tenant_id: "t1",
        conversation_id: "c-sun",
        shipment_id: "AWB-S",
        ndr_id: "NDR-S",
        action: "reattempt",
        confirmation_id: "conf-sun",
        confirmation_generation: 1,
        refusal_evidence_id: null,
        serviceability_check_id: null,
        source_event_id: "evt-s",
        initiated_by: "customer",
        canonical_schema_version: CANONICAL_SCHEMA_VERSION,
        normalized_payload_hash: sha256Hex(
          canonicalizeJson(buildNormalizedEntitiesForAction("reattempt", c!.entities))
        ),
        conversation_version: 1,
        expires_at: "2026-12-26T07:00:00.000Z",
        status: "active",
      });
      await tx.createAuthorizationSnapshot({
        id: "auth-tamper",
        tenant_id: "t1",
        conversation_id: "c-sun",
        shipment_id: "AWB-S",
        ndr_id: "NDR-S",
        action: "reattempt",
        confirmation_id: "conf-sun",
        confirmation_generation: 1,
        refusal_evidence_id: null,
        serviceability_check_id: null,
        source_event_id: "evt-t",
        initiated_by: "customer",
        canonical_schema_version: CANONICAL_SCHEMA_VERSION,
        normalized_payload_hash: "tampered-hash",
        conversation_version: 1,
        expires_at: "2026-12-26T07:00:00.000Z",
        status: "active",
      });
    });

    await assert.rejects(
      () =>
        prepareAuthorizedOperation(deps, {
          tenantId: "t1",
          conversationId: "c-sun",
          authorizationId: "auth-sun",
          expectedConversationVersion: 1,
        }),
      PersistenceInvariantError
    );

    await assert.rejects(
      () =>
        prepareAuthorizedOperation(deps, {
          tenantId: "t1",
          conversationId: "c-sun",
          authorizationId: "auth-tamper",
          expectedConversationVersion: 1,
        }),
      PayloadIntegrityConflictError
    );

    // Concurrent duplicate preparation on a valid Monday auth: exactly 1 succeeds
    const monStore = new InMemoryConversationStore({ now: () => MONDAY_IST });
    await monStore.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-conc",
        tenant_id: "t1",
        ndr_id: "NDR-C",
        awb: "AWB-C",
        brand_id: "b1",
        reason_code: "COD_NOT_READY",
        state: "AWAITING_CONFIRMATION",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.createPendingConfirmation({
        id: "conf-conc",
        tenant_id: "t1",
        conversation_id: "c-conc",
        generation: 1,
        action: "prepaid",
        entities: {},
        question_text: "Confirm?",
        status: "active",
        expires_at: "2026-12-28T08:00:00.000Z",
      });
      await tx.confirmPendingConfirmation({
        tenantId: "t1",
        conversationId: "c-conc",
        generation: 1,
        action: "prepaid",
      });
      await tx.createAuthorizationSnapshot({
        id: "auth-conc",
        tenant_id: "t1",
        conversation_id: "c-conc",
        shipment_id: "AWB-C",
        ndr_id: "NDR-C",
        action: "prepaid",
        confirmation_id: "conf-conc",
        confirmation_generation: 1,
        refusal_evidence_id: null,
        serviceability_check_id: null,
        source_event_id: "evt-c",
        initiated_by: "customer",
        canonical_schema_version: CANONICAL_SCHEMA_VERSION,
        normalized_payload_hash: sha256Hex(canonicalizeJson({})),
        conversation_version: 1,
        expires_at: "2026-12-28T07:00:00.000Z",
        status: "active",
      });
    });

    const monDeps = {
      store: monStore,
      now: () => MONDAY_IST,
      encryptPayload: (s: string) => `enc::${s}`,
    };
    const [a, b] = await Promise.allSettled([
      prepareAuthorizedOperation(monDeps, {
        tenantId: "t1",
        conversationId: "c-conc",
        authorizationId: "auth-conc",
        expectedConversationVersion: 1,
      }),
      prepareAuthorizedOperation(monDeps, {
        tenantId: "t1",
        conversationId: "c-conc",
        authorizationId: "auth-conc",
        expectedConversationVersion: 1,
      }),
    ]);
    assert.equal([a, b].filter((x) => x.status === "fulfilled").length, 1);
    const rejected = [a, b].find((x) => x.status === "rejected") as PromiseRejectedResult;
    assert.ok(rejected.reason instanceof ConcurrencyConflictError);
  });

  it("rejects all negative paths without creating operations or outbox events", async () => {
    const setupAndExpectReject = async (params: {
      reasonCode?: "CUSTOMER_NOT_REACHABLE" | "ADDRESS_ISSUE" | "CUSTOMER_REFUSED" | "COD_NOT_READY";
      state?: "AWAITING_CONFIRMATION" | "HUMAN_TAKEOVER" | "OPTED_OUT";
      aiPaused?: boolean;
      action: "reattempt" | "address_update" | "prepaid" | "rto" | "opt_out";
      entities?: Record<string, unknown>;
      svc?: { pincode: string; serviceable: boolean; expires_at: string } | null;
      refusal?: "missing" | "invalidated" | null;
      confExpiresAt?: string;
      authExpiresAt?: string | null;
    }) => {
      const store = new InMemoryConversationStore({ now: () => MONDAY_IST });
      const deps = {
        store,
        now: () => MONDAY_IST,
        encryptPayload: (s: string) => `enc::${s}`,
      };
      await store.withTransaction(async (tx) => {
        await tx.createConversation({
          id: "c-neg",
          tenant_id: "t1",
          ndr_id: "NDR-NEG",
          awb: "AWB-NEG",
          brand_id: "b1",
          reason_code: params.reasonCode ?? "CUSTOMER_NOT_REACHABLE",
          state: params.state ?? "AWAITING_CONFIRMATION",
          reminder_count: 0,
          reminder_status: "none",
          ai_paused: params.aiPaused ?? false,
        });
        let confId: string | null = null;
        let entities = params.entities ?? {};
        if (params.action !== "opt_out") {
          confId = "conf-neg";
          await tx.createPendingConfirmation({
            id: confId,
            tenant_id: "t1",
            conversation_id: "c-neg",
            generation: 1,
            action: params.action,
            entities,
            question_text: "Confirm?",
            status: "active",
            expires_at: params.confExpiresAt ?? "2026-12-28T08:00:00.000Z",
          });
        }
        let refId: string | null = null;
        if (params.refusal === "invalidated") {
          await tx.insertInboxEvent({
            id: "inb-neg",
            tenant_id: "t1",
            conversation_id: "c-neg",
            source: "customer_channel",
            event_type: "customer_message",
            canonical_event_id: "m-neg",
            payload_hash: "h-neg",
            event_payload_encrypted: "I refuse delivery.",
            received_at: "2026-12-28T04:50:00.000Z",
          });
          const ev = await tx.recordRefusalEvidence({
            id: "ev-neg",
            tenant_id: "t1",
            conversation_id: "c-neg",
            confirmation_generation: 1,
            source_inbox_event_id: "inb-neg",
          });
          refId = ev.id;
          await tx.invalidateRefusalEvidence("t1", "c-neg");
        }
        if (confId && Date.parse(params.confExpiresAt ?? "2026-12-28T08:00:00.000Z") > MONDAY_IST.getTime()) {
          await tx.confirmPendingConfirmation({
            tenantId: "t1",
            conversationId: "c-neg",
            generation: 1,
            action: params.action as "reattempt" | "address_update" | "prepaid" | "rto",
          });
        }
        let svcId: string | null = null;
        if (params.svc) {
          svcId = "svc-neg";
          await tx.createServiceabilityCheck({
            id: svcId,
            tenant_id: "t1",
            conversation_id: "c-neg",
            shipment_id: "AWB-NEG",
            pincode: params.svc.pincode,
            serviceable: params.svc.serviceable,
            checked_at: "2026-12-28T04:50:00.000Z",
            expires_at: params.svc.expires_at,
            source_version: "v1",
          });
        }
        await tx.createAuthorizationSnapshot({
          id: "auth-neg",
          tenant_id: "t1",
          conversation_id: "c-neg",
          shipment_id: "AWB-NEG",
          ndr_id: "NDR-NEG",
          action: params.action,
          confirmation_id: confId,
          confirmation_generation: confId ? 1 : null,
          refusal_evidence_id: refId,
          serviceability_check_id: svcId,
          source_event_id: "evt-neg",
          initiated_by: "customer",
          canonical_schema_version: CANONICAL_SCHEMA_VERSION,
          normalized_payload_hash: sha256Hex(
            canonicalizeJson(
              params.action === "opt_out"
                ? {}
                : buildNormalizedEntitiesForAction(params.action, entities)
            )
          ),
          conversation_version: 1,
          expires_at:
            params.action === "opt_out"
              ? null
              : (params.authExpiresAt ?? "2026-12-28T07:00:00.000Z"),
          status: "active",
        });
      });

      await assert.rejects(
        () =>
          prepareAuthorizedOperation(deps, {
            tenantId: "t1",
            conversationId: "c-neg",
            authorizationId: "auth-neg",
            expectedConversationVersion: 1,
          }),
        PersistenceInvariantError
      );

      await store.withTransaction(async (tx) => {
        assert.equal((await tx.listOperationsForConversation("t1", "c-neg")).length, 0);
        const auth = await tx.getAuthorizationSnapshot("t1", "auth-neg");
        assert.notEqual(auth?.status, "consumed");
      });
    };

    // Reattempt invalid slot & out-of-window day_offset
    await setupAndExpectReject({ action: "reattempt", entities: { day_offset: 1, slot: "midnight" } });
    await setupAndExpectReject({ action: "reattempt", entities: { day_offset: 4, slot: "morning" } });
    await setupAndExpectReject({ action: "reattempt", entities: { day_offset: -1, slot: "morning" } });

    // Address missing each required field
    const fullAddr = { line1: "12 MG Road", landmark: "Near Park", city: "Pune", pincode: "411001" };
    const validSvc = { pincode: "411001", serviceable: true, expires_at: "2026-12-28T06:00:00.000Z" };
    await setupAndExpectReject({ reasonCode: "ADDRESS_ISSUE", action: "address_update", entities: { ...fullAddr, line1: "" }, svc: validSvc });
    await setupAndExpectReject({ reasonCode: "ADDRESS_ISSUE", action: "address_update", entities: { ...fullAddr, landmark: "" }, svc: validSvc });
    await setupAndExpectReject({ reasonCode: "ADDRESS_ISSUE", action: "address_update", entities: { ...fullAddr, city: "" }, svc: validSvc });
    await setupAndExpectReject({ reasonCode: "ADDRESS_ISSUE", action: "address_update", entities: { ...fullAddr, pincode: "" }, svc: validSvc });

    // Address serviceability failures
    await setupAndExpectReject({ reasonCode: "ADDRESS_ISSUE", action: "address_update", entities: fullAddr, svc: { ...validSvc, pincode: "411002" } });
    await setupAndExpectReject({ reasonCode: "ADDRESS_ISSUE", action: "address_update", entities: fullAddr, svc: { ...validSvc, expires_at: "2026-12-28T04:00:00.000Z" } });
    await setupAndExpectReject({ reasonCode: "ADDRESS_ISSUE", action: "address_update", entities: fullAddr, svc: { ...validSvc, serviceable: false } });

    // RTO failures
    await setupAndExpectReject({ reasonCode: "CUSTOMER_REFUSED", action: "rto", refusal: "missing" });
    await setupAndExpectReject({ reasonCode: "CUSTOMER_REFUSED", action: "rto", refusal: "invalidated" });
    await setupAndExpectReject({ reasonCode: "CUSTOMER_NOT_REACHABLE", action: "rto", refusal: "missing" });

    // Expired confirmation & expired authorization
    await setupAndExpectReject({ action: "prepaid", confExpiresAt: "2026-12-28T04:00:00.000Z" });
    await setupAndExpectReject({ action: "prepaid", authExpiresAt: "2026-12-28T04:00:00.000Z" });

    // Conversation state gates & opt_out rejection
    await setupAndExpectReject({ action: "prepaid", state: "HUMAN_TAKEOVER" });
    await setupAndExpectReject({ action: "prepaid", state: "OPTED_OUT" });
    await setupAndExpectReject({ action: "prepaid", aiPaused: true });
    await setupAndExpectReject({ action: "opt_out" });
  });

  it("evaluates address serviceability expiry using the store clock, not the injected service clock", async () => {
    const storeTime = new Date("2026-12-28T05:00:00.000Z");
    const aheadServiceClock = new Date("2026-12-28T09:00:00.000Z"); // past svc.expires_at
    const store = new InMemoryConversationStore({ now: () => storeTime });
    const fullAddr = {
      line1: "12 MG Road",
      landmark: "Near Park",
      city: "Pune",
      pincode: "411001",
    };

    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-clk",
        tenant_id: "t1",
        ndr_id: "NDR-CLK",
        awb: "AWB-CLK",
        brand_id: "b1",
        reason_code: "ADDRESS_ISSUE",
        state: "AWAITING_CONFIRMATION",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.createPendingConfirmation({
        id: "conf-clk",
        tenant_id: "t1",
        conversation_id: "c-clk",
        generation: 1,
        action: "address_update",
        entities: fullAddr,
        question_text: "Confirm?",
        status: "active",
        expires_at: "2026-12-28T08:00:00.000Z",
      });
      await tx.confirmPendingConfirmation({
        tenantId: "t1",
        conversationId: "c-clk",
        generation: 1,
        action: "address_update",
      });
      await tx.createServiceabilityCheck({
        id: "svc-clk",
        tenant_id: "t1",
        conversation_id: "c-clk",
        shipment_id: "AWB-CLK",
        pincode: "411001",
        serviceable: true,
        checked_at: "2026-12-28T04:55:00.000Z",
        expires_at: "2026-12-28T06:00:00.000Z", // valid under storeTime, expired under aheadServiceClock
        source_version: "v1",
      });
      await tx.createAuthorizationSnapshot({
        id: "auth-clk",
        tenant_id: "t1",
        conversation_id: "c-clk",
        shipment_id: "AWB-CLK",
        ndr_id: "NDR-CLK",
        action: "address_update",
        confirmation_id: "conf-clk",
        confirmation_generation: 1,
        refusal_evidence_id: null,
        serviceability_check_id: "svc-clk",
        source_event_id: "evt-clk",
        initiated_by: "customer",
        canonical_schema_version: CANONICAL_SCHEMA_VERSION,
        normalized_payload_hash: sha256Hex(
          canonicalizeJson(buildNormalizedEntitiesForAction("address_update", fullAddr))
        ),
        conversation_version: 1,
        expires_at: "2026-12-28T07:00:00.000Z",
        status: "active",
      });
    });

    const res = await prepareAuthorizedOperation(
      {
        store,
        now: () => aheadServiceClock,
        encryptPayload: (s: string) => `enc::${s}`,
      },
      {
        tenantId: "t1",
        conversationId: "c-clk",
        authorizationId: "auth-clk",
        expectedConversationVersion: 1,
      }
    );
    assert.equal(res.operation.status, "pending");
    assert.equal(res.authorization.status, "consumed");
  });
});
