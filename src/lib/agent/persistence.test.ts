import assert from "node:assert/strict";
import * as nodeModule from "node:module";
import { describe, it } from "node:test";

type ResolveHook = (
  specifier: string,
  context: unknown,
  nextResolve: (specifier: string, context: unknown) => unknown
) => unknown;

const registerHooks = (
  nodeModule as unknown as {
    registerHooks?: (hooks: { resolve: ResolveHook }) => void;
  }
).registerHooks;

if (registerHooks) {
  registerHooks({
    resolve(specifier, context, nextResolve) {
      if (specifier === "./persistence-types") {
        return nextResolve(
          new URL("./persistence-types.ts", import.meta.url).href,
          context
        );
      }
      if (specifier === "./schemas") {
        return nextResolve(
          new URL("./schemas.ts", import.meta.url).href,
          context
        );
      }
      return nextResolve(specifier, context);
    },
  });
}

const memPath = "./store.memory.ts";
const typesPath = "./persistence-types.ts";

const { InMemoryConversationStore } = (await import(
  memPath
)) as typeof import("./store.memory");
const { ConcurrencyConflictError, PersistenceInvariantError } = (await import(
  typesPath
)) as typeof import("./persistence-types");

describe("persistence contract tests (in-memory)", () => {
  it("dedupes same NDR across webhook and polling while keeping distinct NDRs for same AWB", async () => {
    const store = new InMemoryConversationStore();
    await store.withTransaction(async (tx) => {
      const a = await tx.insertInboxEvent({
        id: "inb-1",
        tenant_id: "t1",
        conversation_id: null,
        source: "tms_webhook",
        event_type: "ndr_event",
        canonical_event_id: "NDR-1",
        payload_hash: "h1",
        event_payload_encrypted: "enc-payload-1",
        received_at: "2026-12-26T10:00:00Z",
      });
      const dupPoll = await tx.insertInboxEvent({
        id: "inb-2",
        tenant_id: "t1",
        conversation_id: null,
        source: "tms_poll",
        event_type: "ndr_event",
        canonical_event_id: "NDR-1",
        payload_hash: "h1",
        event_payload_encrypted: "enc-payload-1",
        received_at: "2026-12-26T10:01:00Z",
      });
      const secondNdrSameAwb = await tx.insertInboxEvent({
        id: "inb-3",
        tenant_id: "t1",
        conversation_id: null,
        source: "tms_webhook",
        event_type: "ndr_event",
        canonical_event_id: "NDR-2",
        payload_hash: "h2",
        event_payload_encrypted: "enc-payload-2",
        received_at: "2026-12-26T11:00:00Z",
      });

      assert.equal(a.inserted, true);
      assert.equal(a.record.event_payload_encrypted, "enc-payload-1");
      assert.equal(dupPoll.inserted, false);
      assert.equal(secondNdrSameAwb.inserted, true);
    });
  });

  it("enforces optimistic locking and single active confirmation", async () => {
    const store = new InMemoryConversationStore();
    await store.withTransaction(async (tx) => {
      const conv = await tx.createConversation({
        id: "c1",
        tenant_id: "t1",
        ndr_id: "NDR-1",
        awb: "AWB-1",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });

      await tx.saveConversation({ ...conv, state: "AWAITING_CONFIRMATION" }, 1);
      await assert.rejects(
        () => tx.saveConversation({ ...conv, state: "CLOSED" }, 1),
        ConcurrencyConflictError
      );

      await tx.createPendingConfirmation({
        id: "pc-1",
        tenant_id: "t1",
        conversation_id: "c1",
        generation: 1,
        action: "reattempt",
        entities: { day_offset: 1, slot: "morning" },
        question_text: "Confirm tomorrow morning?",
        status: "active",
        expires_at: "2026-12-27T10:00:00Z",
      });
      await assert.rejects(
        () =>
          tx.createPendingConfirmation({
            id: "pc-2",
            tenant_id: "t1",
            conversation_id: "c1",
            generation: 2,
            action: "reattempt",
            entities: { day_offset: 2, slot: "evening" },
            question_text: "Confirm day after?",
            status: "active",
            expires_at: "2026-12-27T10:00:00Z",
          }),
        PersistenceInvariantError
      );
    });
  });

  it("enforces lease fencing, expired-lease rejection, and non-idempotent UNKNOWN transition", async () => {
    let clockMs = Date.parse("2026-12-26T10:00:00Z");
    const store = new InMemoryConversationStore({ now: () => new Date(clockMs) });
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c1",
        tenant_id: "t1",
        ndr_id: "NDR-1",
        awb: "AWB-1",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.appendMessage({
        id: "m1",
        tenant_id: "t1",
        conversation_id: "c1",
        direction: "outbound",
        provider_message_id: "pm-1",
        raw_text_encrypted: "enc-msg",
      });
      await tx.enqueueOutboxEvent({
        id: "ob-1",
        tenant_id: "t1",
        conversation_id: "c1",
        kind: "outbound_message",
        operation_id: null,
        message_id: "m1",
        provider_idempotent: false,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: "2026-12-26T10:00:00Z",
      });

      // Cannot claim before next_run_at (future-due)
      clockMs = Date.parse("2026-12-26T09:59:59Z");
      assert.equal(
        await tx.claimNextOutboxEvent({
          tenantId: "t1",
          workerId: "wEarly",
          leaseDurationMs: 30_000,
        }),
        null
      );

      // Invalid leaseDurationMs rejected
      await assert.rejects(
        () =>
          tx.claimNextOutboxEvent({
            tenantId: "t1",
            workerId: "wBad",
            leaseDurationMs: 0,
          }),
        PersistenceInvariantError
      );

      clockMs = Date.parse("2026-12-26T10:00:00Z");
      const claimA = await tx.claimNextOutboxEvent({
        tenantId: "t1",
        workerId: "wA",
        leaseDurationMs: 30_000,
      });
      assert.ok(claimA);
      // Incompatible status for outbound_message rejected
      assert.equal(
        await tx.completeOutboxEvent({
          tenantId: "t1",
          outboxId: "ob-1",
          claim: { workerId: "wA", leaseToken: claimA.lease_token },
          newStatus: "dispatched",
        }),
        false
      );
      // Second worker cannot claim active lease
      clockMs = Date.parse("2026-12-26T10:00:10Z");
      const claimB = await tx.claimNextOutboxEvent({
        tenantId: "t1",
        workerId: "wB",
        leaseDurationMs: 30_000,
      });
      assert.equal(claimB, null);

      // Exactly at expiry fails (uses trusted store clock)
      clockMs = Date.parse("2026-12-26T10:00:30Z");
      const atExpiry = await tx.completeOutboxEvent({
        tenantId: "t1",
        outboxId: "ob-1",
        claim: { workerId: "wA", leaseToken: claimA.lease_token },
        newStatus: "sent",
      });
      assert.equal(atExpiry, false);

      // After expiry fails
      clockMs = Date.parse("2026-12-26T10:01:00Z");
      const lateComplete = await tx.completeOutboxEvent({
        tenantId: "t1",
        outboxId: "ob-1",
        claim: { workerId: "wA", leaseToken: claimA.lease_token },
        newStatus: "sent",
      });
      assert.equal(lateComplete, false);

      // Non-idempotent expired send transitions to unknown (not auto-resent)
      const reclaim = await tx.claimNextOutboxEvent({
        tenantId: "t1",
        workerId: "wC",
        leaseDurationMs: 30_000,
      });
      assert.equal(reclaim, null);
    });
  });

  it("isolates overlapping transactions so failed tx never erases committed tx", async () => {
    const store = new InMemoryConversationStore();
    const txA = store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-ok",
        tenant_id: "t1",
        ndr_id: "NDR-OK",
        awb: "AWB-OK",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
    });
    const txB = store
      .withTransaction(async () => {
        throw new Error("boom");
      })
      .catch(() => "rolled_back");

    await Promise.all([txA, txB]);
    await store.withTransaction(async (tx) => {
      const loaded = await tx.loadConversation("t1", "c-ok");
      assert.ok(loaded);
    });
  });

  it("rejects cross-tenant refs, invalid timeline intent, and invalid operation transitions", async () => {
    const store = new InMemoryConversationStore();
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-t1",
        tenant_id: "t1",
        ndr_id: "NDR-T1",
        awb: "AWB-T1",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await assert.rejects(
        () =>
          tx.appendMessage({
            id: "m-x",
            tenant_id: "t2",
            conversation_id: "c-t1",
            direction: "inbound",
            provider_message_id: "pm-x",
            raw_text_encrypted: "enc",
          }),
        PersistenceInvariantError
      );
      await assert.rejects(
        () =>
          tx.appendTimelineEvent({
            id: "tl-bad-intent",
            tenantId: "t1",
            conversationId: "c-t1",
            awb: "AWB-T1",
            eventType: "EXTRACTION",
            payload: {
              language: "en",
              intent: "not_a_real_intent",
              confidence: 0.9,
            },
          }),
        PersistenceInvariantError
      );
      await tx.createOperation({
        id: "op-1",
        tenant_id: "t1",
        conversation_id: "c-t1",
        action: "reattempt",
        idempotency_key: "op:op-1",
        request_payload_encrypted: "enc-req",
        status: "pending",
        tms_verified: false,
        attempts: 0,
        last_error_code: null,
      });
      await tx.updateOperationStatus({
        tenantId: "t1",
        operationId: "op-1",
        status: "in_flight",
        tmsVerified: false,
      });
      await assert.rejects(
        () =>
          tx.updateOperationStatus({
            tenantId: "t1",
            operationId: "op-1",
            status: "unknown",
            tmsVerified: true,
          }),
        PersistenceInvariantError
      );
      await tx.updateOperationStatus({
        tenantId: "t1",
        operationId: "op-1",
        status: "succeeded",
        tmsVerified: true,
      });
      await assert.rejects(
        () =>
          tx.updateOperationStatus({
            tenantId: "t1",
            operationId: "op-1",
            status: "pending",
            tmsVerified: false,
          }),
        PersistenceInvariantError
      );
    });
  });

  it("enforces reminder-to-outbox invariants and strict timeline Zod validation", async () => {
    const store = new InMemoryConversationStore();
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c1",
        tenant_id: "t1",
        ndr_id: "NDR-1",
        awb: "AWB-1",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "REMINDER_SCHEDULED",
        reminder_count: 1,
        reminder_status: "reserved",
        ai_paused: false,
      });
      await tx.appendMessage({
        id: "m1",
        tenant_id: "t1",
        conversation_id: "c1",
        direction: "outbound",
        provider_message_id: "pm-rem-1",
        raw_text_encrypted: "enc-rem",
      });
      await tx.enqueueOutboxEvent({
        id: "ob-rem-1",
        tenant_id: "t1",
        conversation_id: "c1",
        kind: "outbound_message",
        operation_id: null,
        message_id: "m1",
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: "2026-12-26T12:00:00Z",
      });
      await tx.reserveReminderJob({
        id: "rem-1",
        tenant_id: "t1",
        conversation_id: "c1",
        job_key: "reminder:t1:c1:1",
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        run_at: "2026-12-26T12:00:00Z",
      });

      const linked = await tx.linkReminderToOutbox({
        tenantId: "t1",
        reminderId: "rem-1",
        outboxEventId: "ob-rem-1",
      });
      assert.equal(linked.status, "enqueued");

      // Strict timeline rejects PII-bearing unapproved keys / wrong types
      await assert.rejects(
        () =>
          tx.appendTimelineEvent({
            id: "tl-1",
            tenantId: "t1",
            conversationId: "c1",
            awb: "AWB-1",
            eventType: "EXTRACTION",
            payload: {
              language: "en",
              intent: "reattempt",
              confidence: 0.9,
              phone: "9876543210",
            },
          }),
        PersistenceInvariantError
      );

      const okTl = await tx.appendTimelineEvent({
        id: "tl-2",
        tenantId: "t1",
        conversationId: "c1",
        awb: "AWB-1",
        eventType: "EXTRACTION",
        payload: { language: "en", intent: "reattempt", confidence: 0.9 },
      });
      assert.equal(okTl.event_type, "EXTRACTION");

      // Duplicate timeline event ID rejected
      await assert.rejects(
        () =>
          tx.appendTimelineEvent({
            id: "tl-2",
            tenantId: "t1",
            conversationId: "c1",
            awb: "AWB-1",
            eventType: "EXTRACTION",
            payload: { language: "en", intent: "reattempt", confidence: 0.9 },
          }),
        PersistenceInvariantError
      );
    });
  });

  it("validates outbox foreign keys and inbox non-null conversation_id", async () => {
    const store = new InMemoryConversationStore();
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c1",
        tenant_id: "t1",
        ndr_id: "NDR-1",
        awb: "AWB-1",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.createConversation({
        id: "c2",
        tenant_id: "t1",
        ndr_id: "NDR-2",
        awb: "AWB-2",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.createConversation({
        id: "c-t2",
        tenant_id: "t2",
        ndr_id: "NDR-T2",
        awb: "AWB-T2",
        brand_id: "b2",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CUSTOMER",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });

      // Inbox rejects nonexistent or cross-tenant non-null conversation_id
      await assert.rejects(
        () =>
          tx.insertInboxEvent({
            id: "inb-missing-conv",
            tenant_id: "t1",
            conversation_id: "does-not-exist",
            source: "customer_channel",
            event_type: "customer_message",
            canonical_event_id: "msg-missing",
            payload_hash: "h-miss",
            event_payload_encrypted: "enc",
            received_at: "2026-12-26T10:00:00Z",
          }),
        PersistenceInvariantError
      );
      await assert.rejects(
        () =>
          tx.insertInboxEvent({
            id: "inb-cross-tenant",
            tenant_id: "t1",
            conversation_id: "c-t2",
            source: "customer_channel",
            event_type: "customer_message",
            canonical_event_id: "msg-cross",
            payload_hash: "h-cross",
            event_payload_encrypted: "enc",
            received_at: "2026-12-26T10:00:00Z",
          }),
        PersistenceInvariantError
      );

      // Operations & messages in c2 and t2
      await tx.createOperation({
        id: "op-c2",
        tenant_id: "t1",
        conversation_id: "c2",
        action: "reattempt",
        idempotency_key: "op:op-c2",
        request_payload_encrypted: "enc",
        status: "pending",
        tms_verified: false,
        attempts: 0,
        last_error_code: null,
      });
      await tx.createOperation({
        id: "op-t2",
        tenant_id: "t2",
        conversation_id: "c-t2",
        action: "reattempt",
        idempotency_key: "op:op-t2",
        request_payload_encrypted: "enc",
        status: "pending",
        tms_verified: false,
        attempts: 0,
        last_error_code: null,
      });
      await tx.appendMessage({
        id: "m-c2",
        tenant_id: "t1",
        conversation_id: "c2",
        direction: "outbound",
        provider_message_id: "pm-c2",
        raw_text_encrypted: "enc",
      });
      await tx.appendMessage({
        id: "m-t2",
        tenant_id: "t2",
        conversation_id: "c-t2",
        direction: "outbound",
        provider_message_id: "pm-t2",
        raw_text_encrypted: "enc",
      });

      // tms_operation rejects missing, cross-tenant, and cross-conversation operation_id
      for (const badOpId of ["missing-op", "op-t2", "op-c2"]) {
        await assert.rejects(
          () =>
            tx.enqueueOutboxEvent({
              id: `ob-bad-op-${badOpId}`,
              tenant_id: "t1",
              conversation_id: "c1",
              kind: "tms_operation",
              operation_id: badOpId,
              message_id: null,
              provider_idempotent: true,
              dispatch_metadata: {},
              status: "pending",
              max_attempts: 3,
              last_error_code: null,
              next_run_at: "2026-12-26T10:00:00Z",
            }),
          PersistenceInvariantError
        );
      }

      // outbound_message rejects missing, cross-tenant, and cross-conversation message_id
      for (const badMsgId of ["missing-msg", "m-t2", "m-c2"]) {
        await assert.rejects(
          () =>
            tx.enqueueOutboxEvent({
              id: `ob-bad-msg-${badMsgId}`,
              tenant_id: "t1",
              conversation_id: "c1",
              kind: "outbound_message",
              operation_id: null,
              message_id: badMsgId,
              provider_idempotent: true,
              dispatch_metadata: {},
              status: "pending",
              max_attempts: 3,
              last_error_code: null,
              next_run_at: "2026-12-26T10:00:00Z",
            }),
          PersistenceInvariantError
        );
      }
    });
  });

  it("enforces explicit outbox completion transitions and rejects stale worker after reclaim", async () => {
    let clockMs = Date.parse("2026-12-26T10:00:00Z");
    const store = new InMemoryConversationStore({ now: () => new Date(clockMs) });
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c1",
        tenant_id: "t1",
        ndr_id: "NDR-1",
        awb: "AWB-1",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "ACTION_PENDING",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.createOperation({
        id: "op-1",
        tenant_id: "t1",
        conversation_id: "c1",
        action: "reattempt",
        idempotency_key: "op:op-1",
        request_payload_encrypted: "enc",
        status: "pending",
        tms_verified: false,
        attempts: 0,
        last_error_code: null,
      });
      await tx.enqueueOutboxEvent({
        id: "ob-tms-1",
        tenant_id: "t1",
        conversation_id: "c1",
        kind: "tms_operation",
        operation_id: "op-1",
        message_id: null,
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: "2026-12-26T10:00:00Z",
      });

      // Worker A claims event
      const claimA = await tx.claimNextOutboxEvent({
        tenantId: "t1",
        workerId: "wA",
        leaseDurationMs: 30_000,
      });
      assert.ok(claimA);

      // Invalid completion statuses rejected before expiry
      for (const badStatus of ["pending", "in_flight", "sent"] as const) {
        assert.equal(
          await tx.completeOutboxEvent({
            tenantId: "t1",
            outboxId: "ob-tms-1",
            claim: { workerId: "wA", leaseToken: claimA.lease_token },
            newStatus: badStatus,
          }),
          false
        );
      }

      // Lease expires -> Worker B reclaims with new token
      clockMs = Date.parse("2026-12-26T10:00:31Z");
      const claimB = await tx.claimNextOutboxEvent({
        tenantId: "t1",
        workerId: "wB",
        leaseDurationMs: 30_000,
      });
      assert.ok(claimB);
      assert.ok(claimB.lease_token > claimA.lease_token);

      // Stale Worker A rejected even while Worker B's lease is active
      assert.equal(
        await tx.completeOutboxEvent({
          tenantId: "t1",
          outboxId: "ob-tms-1",
          claim: { workerId: "wA", leaseToken: claimA.lease_token },
          newStatus: "dispatched",
        }),
        false
      );

      // Worker B completes validly before expiry
      clockMs = Date.parse("2026-12-26T10:00:45Z");
      assert.equal(
        await tx.completeOutboxEvent({
          tenantId: "t1",
          outboxId: "ob-tms-1",
          claim: { workerId: "wB", leaseToken: claimB.lease_token },
          newStatus: "dispatched",
        }),
        true
      );

      // Verify valid completion before expiry for outbound_message too (rejecting pending/in_flight/dispatched)
      await tx.appendMessage({
        id: "m-ok",
        tenant_id: "t1",
        conversation_id: "c1",
        direction: "outbound",
        provider_message_id: "pm-ok",
        raw_text_encrypted: "enc",
      });
      await tx.enqueueOutboxEvent({
        id: "ob-msg-ok",
        tenant_id: "t1",
        conversation_id: "c1",
        kind: "outbound_message",
        operation_id: null,
        message_id: "m-ok",
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: "2026-12-26T10:00:45Z",
      });
      const claimMsg = await tx.claimNextOutboxEvent({
        tenantId: "t1",
        workerId: "wM",
        leaseDurationMs: 30_000,
      });
      assert.ok(claimMsg);
      for (const badStatus of ["pending", "in_flight", "dispatched"] as const) {
        assert.equal(
          await tx.completeOutboxEvent({
            tenantId: "t1",
            outboxId: "ob-msg-ok",
            claim: { workerId: "wM", leaseToken: claimMsg.lease_token },
            newStatus: badStatus,
          }),
          false
        );
      }
      clockMs = Date.parse("2026-12-26T10:00:55Z");
      assert.equal(
        await tx.completeOutboxEvent({
          tenantId: "t1",
          outboxId: "ob-msg-ok",
          claim: { workerId: "wM", leaseToken: claimMsg.lease_token },
          newStatus: "sent",
        }),
        true
      );
    });
  });

  it("supports inbox processing idempotency and tenant isolation", async () => {
    let clockMs = Date.parse("2026-12-26T10:00:00Z");
    const store = new InMemoryConversationStore({ now: () => new Date(clockMs) });
    await store.withTransaction(async (tx) => {
      await tx.insertInboxEvent({
        id: "inb-proc-1",
        tenant_id: "t1",
        conversation_id: null,
        source: "tms_webhook",
        event_type: "ndr_event",
        canonical_event_id: "NDR-PROC-1",
        payload_hash: "h-p1",
        event_payload_encrypted: "enc-p1",
        received_at: "2026-12-26T10:00:00Z",
      });

      // Missing or cross-tenant rejected
      await assert.rejects(
        () => tx.markInboxEventProcessed({ tenantId: "t2", inboxEventId: "inb-proc-1" }),
        PersistenceInvariantError
      );
      await assert.rejects(
        () => tx.markInboxEventProcessed({ tenantId: "t1", inboxEventId: "missing" }),
        PersistenceInvariantError
      );

      // First mark sets processed_at; repeated mark preserves original timestamp
      clockMs = Date.parse("2026-12-26T10:02:00Z");
      const first = await tx.markInboxEventProcessed({
        tenantId: "t1",
        inboxEventId: "inb-proc-1",
      });
      assert.equal(first.processed_at, "2026-12-26T10:02:00.000Z");

      clockMs = Date.parse("2026-12-26T10:05:00Z");
      const second = await tx.markInboxEventProcessed({
        tenantId: "t1",
        inboxEventId: "inb-proc-1",
      });
      assert.equal(second.processed_at, "2026-12-26T10:02:00.000Z");
    });
  });

  it("tracks operation attempts atomically without altering idempotency key or status", async () => {
    const store = new InMemoryConversationStore();
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c1",
        tenant_id: "t1",
        ndr_id: "NDR-1",
        awb: "AWB-1",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "ACTION_PENDING",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      const op = await tx.createOperation({
        id: "op-att-1",
        tenant_id: "t1",
        conversation_id: "c1",
        action: "reattempt",
        idempotency_key: "op:op-att-1",
        request_payload_encrypted: "enc",
        status: "pending",
        tms_verified: false,
        attempts: 0,
        last_error_code: null,
      });

      // Cross-tenant rejected
      await assert.rejects(
        () => tx.recordOperationAttempt({ tenantId: "t2", operationId: op.id }),
        PersistenceInvariantError
      );

      // Status change alone does not increment attempts
      const inFlight = await tx.updateOperationStatus({
        tenantId: "t1",
        operationId: op.id,
        status: "in_flight",
        tmsVerified: false,
      });
      assert.equal(inFlight.attempts, 0);

      // Explicit attempt recording increments attempts while preserving id/key/status
      const att1 = await tx.recordOperationAttempt({
        tenantId: "t1",
        operationId: op.id,
        errorCode: "TIMEOUT",
      });
      assert.equal(att1.attempts, 1);
      assert.equal(att1.id, op.id);
      assert.equal(att1.idempotency_key, "op:op-att-1");
      assert.equal(att1.status, "in_flight");
      assert.equal(att1.tms_verified, false);
      assert.equal(att1.last_error_code, "TIMEOUT");

      // Terminal operation rejects further attempt recording
      await tx.updateOperationStatus({
        tenantId: "t1",
        operationId: op.id,
        status: "succeeded",
        tmsVerified: true,
      });
      await assert.rejects(
        () => tx.recordOperationAttempt({ tenantId: "t1", operationId: op.id }),
        PersistenceInvariantError
      );
    });
  });

  it("enforces reminder worker claim, lease fencing, expiry, and outbox-required completion", async () => {
    let clockMs = Date.parse("2026-12-26T12:00:00Z");
    const store = new InMemoryConversationStore({ now: () => new Date(clockMs) });
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c1",
        tenant_id: "t1",
        ndr_id: "NDR-1",
        awb: "AWB-1",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "REMINDER_SCHEDULED",
        reminder_count: 1,
        reminder_status: "reserved",
        ai_paused: false,
      });
      await tx.appendMessage({
        id: "m-rem",
        tenant_id: "t1",
        conversation_id: "c1",
        direction: "outbound",
        provider_message_id: "pm-rem",
        raw_text_encrypted: "enc",
      });
      await tx.enqueueOutboxEvent({
        id: "ob-rem",
        tenant_id: "t1",
        conversation_id: "c1",
        kind: "outbound_message",
        operation_id: null,
        message_id: "m-rem",
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: "2026-12-26T12:05:00Z",
      });
      await tx.reserveReminderJob({
        id: "rem-w1",
        tenant_id: "t1",
        conversation_id: "c1",
        job_key: "reminder:t1:c1:1",
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        run_at: "2026-12-26T12:05:00Z",
      });

      // Not due yet
      assert.equal(
        await tx.claimNextReminderJob({
          tenantId: "t1",
          workerId: "rA",
          leaseDurationMs: 30_000,
        }),
        null
      );

      // Due -> Worker A claims
      clockMs = Date.parse("2026-12-26T12:05:00Z");
      const claimA = await tx.claimNextReminderJob({
        tenantId: "t1",
        workerId: "rA",
        leaseDurationMs: 30_000,
      });
      assert.ok(claimA);
      assert.equal(claimA.attempts, 1);

      // Cannot complete as 'enqueued' without linking an outbox event
      assert.equal(
        await tx.completeReminderJob({
          tenantId: "t1",
          reminderId: "rem-w1",
          claim: { workerId: "rA", leaseToken: claimA.lease_token },
          newStatus: "enqueued",
        }),
        false
      );
      // Cannot complete as pending/in_flight
      assert.equal(
        await tx.completeReminderJob({
          tenantId: "t1",
          reminderId: "rem-w1",
          claim: { workerId: "rA", leaseToken: claimA.lease_token },
          newStatus: "pending",
        }),
        false
      );

      // Lease expires -> Worker B reclaims with higher token & attempts=2
      clockMs = Date.parse("2026-12-26T12:05:30Z");
      const claimB = await tx.claimNextReminderJob({
        tenantId: "t1",
        workerId: "rB",
        leaseDurationMs: 30_000,
      });
      assert.ok(claimB);
      assert.equal(claimB.attempts, 2);
      assert.ok(claimB.lease_token > claimA.lease_token);

      // Link outbox while in_flight -> stays in_flight for fenced completion
      const linked = await tx.linkReminderToOutbox({
        tenantId: "t1",
        reminderId: "rem-w1",
        outboxEventId: "ob-rem",
      });
      assert.equal(linked.status, "in_flight");

      // Cannot complete as 'sent' while linked outbox is still 'pending'
      assert.equal(
        await tx.completeReminderJob({
          tenantId: "t1",
          reminderId: "rem-w1",
          claim: { workerId: "rB", leaseToken: claimB.lease_token },
          newStatus: "sent",
        }),
        false
      );

      // Stale Worker A rejected
      assert.equal(
        await tx.completeReminderJob({
          tenantId: "t1",
          reminderId: "rem-w1",
          claim: { workerId: "rA", leaseToken: claimA.lease_token },
          newStatus: "enqueued",
        }),
        false
      );

      // Worker B completes validly before expiry
      clockMs = Date.parse("2026-12-26T12:05:45Z");
      assert.equal(
        await tx.completeReminderJob({
          tenantId: "t1",
          reminderId: "rem-w1",
          claim: { workerId: "rB", leaseToken: claimB.lease_token },
          newStatus: "enqueued",
        }),
        true
      );
    });
  });

  it("requires linked outbox status 'sent' before reminder can complete as 'sent'", async () => {
    const invalidStates = [
      "in_flight",
      "failed",
      "unknown",
      "cancelled",
      "dead_letter",
    ] as const;

    // Verify every invalid non-sent outbox state blocks reminder completion as 'sent'
    for (const badState of invalidStates) {
      let clockMs = Date.parse("2026-12-26T12:05:00Z");
      const store = new InMemoryConversationStore({ now: () => new Date(clockMs) });
      await store.withTransaction(async (tx) => {
        await tx.createConversation({
          id: "c1",
          tenant_id: "t1",
          ndr_id: "NDR-1",
          awb: "AWB-1",
          brand_id: "b1",
          reason_code: "CUSTOMER_NOT_REACHABLE",
          state: "REMINDER_SCHEDULED",
          reminder_count: 1,
          reminder_status: "reserved",
          ai_paused: false,
        });
        await tx.appendMessage({
          id: "m1",
          tenant_id: "t1",
          conversation_id: "c1",
          direction: "outbound",
          provider_message_id: "pm-1",
          raw_text_encrypted: "enc",
        });
        await tx.enqueueOutboxEvent({
          id: "ob-1",
          tenant_id: "t1",
          conversation_id: "c1",
          kind: "outbound_message",
          operation_id: null,
          message_id: "m1",
          provider_idempotent: true,
          dispatch_metadata: {},
          status: "pending",
          max_attempts: 3,
          last_error_code: null,
          next_run_at: "2026-12-26T12:05:00Z",
        });
        await tx.reserveReminderJob({
          id: "rem-1",
          tenant_id: "t1",
          conversation_id: "c1",
          job_key: "reminder:t1:c1:1",
          status: "pending",
          max_attempts: 3,
          last_error_code: null,
          run_at: "2026-12-26T12:05:00Z",
        });

        const remClaim = await tx.claimNextReminderJob({
          tenantId: "t1",
          workerId: "rW",
          leaseDurationMs: 30_000,
        });
        assert.ok(remClaim);
        await tx.linkReminderToOutbox({
          tenantId: "t1",
          reminderId: "rem-1",
          outboxEventId: "ob-1",
        });

        const obClaim = await tx.claimNextOutboxEvent({
          tenantId: "t1",
          workerId: "oW",
          leaseDurationMs: 30_000,
        });
        assert.ok(obClaim);
        if (badState !== "in_flight") {
          assert.equal(
            await tx.completeOutboxEvent({
              tenantId: "t1",
              outboxId: "ob-1",
              claim: { workerId: "oW", leaseToken: obClaim.lease_token },
              newStatus: badState,
            }),
            true
          );
        }

        clockMs = Date.parse("2026-12-26T12:05:10Z");
        assert.equal(
          await tx.completeReminderJob({
            tenantId: "t1",
            reminderId: "rem-1",
            claim: { workerId: "rW", leaseToken: remClaim.lease_token },
            newStatus: "sent",
          }),
          false
        );
      });
    }

    // Valid case: linked outbox has status 'sent' -> reminder can complete as 'sent'
    let clockMs = Date.parse("2026-12-26T12:05:00Z");
    const store = new InMemoryConversationStore({ now: () => new Date(clockMs) });
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c1",
        tenant_id: "t1",
        ndr_id: "NDR-1",
        awb: "AWB-1",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "REMINDER_SCHEDULED",
        reminder_count: 1,
        reminder_status: "reserved",
        ai_paused: false,
      });
      await tx.appendMessage({
        id: "m1",
        tenant_id: "t1",
        conversation_id: "c1",
        direction: "outbound",
        provider_message_id: "pm-1",
        raw_text_encrypted: "enc",
      });
      await tx.enqueueOutboxEvent({
        id: "ob-1",
        tenant_id: "t1",
        conversation_id: "c1",
        kind: "outbound_message",
        operation_id: null,
        message_id: "m1",
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: "2026-12-26T12:05:00Z",
      });
      await tx.reserveReminderJob({
        id: "rem-1",
        tenant_id: "t1",
        conversation_id: "c1",
        job_key: "reminder:t1:c1:1",
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        run_at: "2026-12-26T12:05:00Z",
      });

      const remClaim = await tx.claimNextReminderJob({
        tenantId: "t1",
        workerId: "rW",
        leaseDurationMs: 30_000,
      });
      assert.ok(remClaim);
      await tx.linkReminderToOutbox({
        tenantId: "t1",
        reminderId: "rem-1",
        outboxEventId: "ob-1",
      });

      const obClaim = await tx.claimNextOutboxEvent({
        tenantId: "t1",
        workerId: "oW",
        leaseDurationMs: 30_000,
      });
      assert.ok(obClaim);
      assert.equal(
        await tx.completeOutboxEvent({
          tenantId: "t1",
          outboxId: "ob-1",
          claim: { workerId: "oW", leaseToken: obClaim.lease_token },
          newStatus: "sent",
        }),
        true
      );

      clockMs = Date.parse("2026-12-26T12:05:10Z");
      assert.equal(
        await tx.completeReminderJob({
          tenantId: "t1",
          reminderId: "rem-1",
          claim: { workerId: "rW", leaseToken: remClaim.lease_token },
          newStatus: "sent",
        }),
        true
      );
    });
  });

  it("evaluates refusal evidence through the injected decryptPayload boundary without storing plaintext", async () => {
    const cipherMap = new Map<string, string>([
      ["cipher::explicit", "I refuse delivery."],
      ["cipher::negated", "I do not refuse delivery."],
    ]);
    const store = new InMemoryConversationStore({
      decryptPayload(encrypted) {
        const plain = cipherMap.get(encrypted);
        if (plain === undefined) {
          throw new Error("Decryption failed");
        }
        return plain;
      },
    });

    await store.withTransaction(async (tx) => {
      for (const [cid, cipher] of [
        ["c-enc-ok", "cipher::explicit"],
        ["c-enc-neg", "cipher::negated"],
        ["c-enc-bad", "cipher::corrupt"],
      ] as const) {
        await tx.createConversation({
          id: cid,
          tenant_id: "t1",
          ndr_id: `NDR-${cid}`,
          awb: `AWB-${cid}`,
          brand_id: "b1",
          reason_code: "CUSTOMER_REFUSED",
          state: "AWAITING_CONFIRMATION",
          reminder_count: 0,
          reminder_status: "none",
          ai_paused: false,
        });
        await tx.createPendingConfirmation({
          id: `pc-${cid}`,
          tenant_id: "t1",
          conversation_id: cid,
          generation: 1,
          action: "rto",
          entities: {},
          question_text: "Confirm RTO?",
          status: "active",
          expires_at: "2026-12-27T10:00:00Z",
        });
        await tx.insertInboxEvent({
          id: `inb-${cid}`,
          tenant_id: "t1",
          conversation_id: cid,
          source: "customer_channel",
          event_type: "customer_message",
          canonical_event_id: `pm-${cid}`,
          payload_hash: `h-${cid}`,
          event_payload_encrypted: cipher,
          received_at: "2026-12-26T10:00:00Z",
        });
      }

      // Opaque encrypted explicit refusal decrypts and creates valid evidence without plaintext
      const created = await tx.recordRefusalEvidence({
        id: "ev-enc-ok",
        tenant_id: "t1",
        conversation_id: "c-enc-ok",
        confirmation_generation: 1,
        source_inbox_event_id: "inb-c-enc-ok",
      });
      assert.equal(created.explicit_refusal, true);
      assert.equal(created.status, "valid");
      assert.equal(created.validation_rule_id, "rto_explicit_refusal_v1");
      assert.equal(
        JSON.stringify(created).includes("I refuse delivery"),
        false
      );

      // Encrypted negated refusal decrypts and is rejected
      await assert.rejects(
        () =>
          tx.recordRefusalEvidence({
            id: "ev-enc-neg",
            tenant_id: "t1",
            conversation_id: "c-enc-neg",
            confirmation_generation: 1,
            source_inbox_event_id: "inb-c-enc-neg",
          }),
        PersistenceInvariantError
      );
      assert.equal(
        await tx.getValidRefusalEvidence("t1", "c-enc-neg", 1),
        null
      );

      // Decryption failure creates no evidence and fails closed
      await assert.rejects(
        () =>
          tx.recordRefusalEvidence({
            id: "ev-enc-bad",
            tenant_id: "t1",
            conversation_id: "c-enc-bad",
            confirmation_generation: 1,
            source_inbox_event_id: "inb-c-enc-bad",
          }),
        /Decryption failed/
      );
      assert.equal(
        await tx.getValidRefusalEvidence("t1", "c-enc-bad", 1),
        null
      );
    });
  });

  // -------------------------------------------------------------------------
  // Stage 3C-2A: Persistence contracts & in-memory invariants
  // -------------------------------------------------------------------------
  it("enforces atomic confirmed operation creation, version checks, uniqueness, and concurrency", async () => {
    let clockMs = Date.parse("2026-12-26T10:00:00.000Z");
    const store = new InMemoryConversationStore({ now: () => new Date(clockMs) });

    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-3c-1",
        tenant_id: "t1",
        ndr_id: "NDR-3C-1",
        awb: "AWB-3C-1",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "AWAITING_CONFIRMATION",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.createPendingConfirmation({
        id: "conf-3c-1",
        tenant_id: "t1",
        conversation_id: "c-3c-1",
        generation: 1,
        action: "reattempt",
        entities: { day_offset: 1, slot: "morning" },
        question_text: "Confirm?",
        status: "active",
        expires_at: "2026-12-26T12:00:00.000Z",
      });
      await tx.confirmPendingConfirmation({
        tenantId: "t1",
        conversationId: "c-3c-1",
        generation: 1,
        action: "reattempt",
      });
      await tx.createAuthorizationSnapshot({
        id: "auth-3c-1",
        tenant_id: "t1",
        conversation_id: "c-3c-1",
        shipment_id: "AWB-3C-1",
        ndr_id: "NDR-3C-1",
        action: "reattempt",
        confirmation_id: "conf-3c-1",
        confirmation_generation: 1,
        refusal_evidence_id: null,
        serviceability_check_id: null,
        source_event_id: "evt-3c-1",
        initiated_by: "customer",
        canonical_schema_version: "tms-payload-v1",
        normalized_payload_hash: "nhash-1",
        conversation_version: 1,
        expires_at: "2026-12-26T11:00:00.000Z",
        status: "active",
      });
    });

    // Stale conversation version rejected
    await assert.rejects(
      () =>
        store.withTransaction((tx) =>
          tx.createConfirmedOperationAtomic({
            tenantId: "t1",
            conversationId: "c-3c-1",
            authorizationId: "auth-3c-1",
            expectedConversationVersion: 99,
            operationId: "op-stale",
            outboxId: "ob-stale",
            timelineEventId: "tl-stale",
            idempotencyKey: "k-stale",
            requestPayloadEncrypted: "enc",
            requestPayloadHash: "rhash-1",
          })
        ),
      ConcurrencyConflictError
    );

    // Concurrent creation for same authorization: exactly one succeeds
    const [r1, r2] = await Promise.allSettled([
      store.withTransaction((tx) =>
        tx.createConfirmedOperationAtomic({
          tenantId: "t1",
          conversationId: "c-3c-1",
          authorizationId: "auth-3c-1",
          expectedConversationVersion: 1,
          operationId: "op-3c-1a",
          outboxId: "ob-3c-1a",
          timelineEventId: "tl-3c-1a",
          idempotencyKey: "k-3c-1a",
          requestPayloadEncrypted: "enc",
          requestPayloadHash: "rhash-1",
        })
      ),
      store.withTransaction((tx) =>
        tx.createConfirmedOperationAtomic({
          tenantId: "t1",
          conversationId: "c-3c-1",
          authorizationId: "auth-3c-1",
          expectedConversationVersion: 1,
          operationId: "op-3c-1b",
          outboxId: "ob-3c-1b",
          timelineEventId: "tl-3c-1b",
          idempotencyKey: "k-3c-1b",
          requestPayloadEncrypted: "enc",
          requestPayloadHash: "rhash-1",
        })
      ),
    ]);
    const fulfilled = [r1, r2].filter((r) => r.status === "fulfilled");
    const rejected = [r1, r2].filter((r) => r.status === "rejected");
    assert.equal(fulfilled.length, 1);
    assert.equal(rejected.length, 1);

    await store.withTransaction(async (tx) => {
      const ops = await tx.listOperationsForConversation("t1", "c-3c-1");
      assert.equal(ops.length, 1);
      const auth = await tx.getAuthorizationSnapshot("t1", "auth-3c-1");
      assert.equal(auth?.status, "consumed");
      const conv = await tx.loadConversation("t1", "c-3c-1");
      assert.equal(conv?.version, 2);
    });
  });

  it("rejects expired confirmation, invalid serviceability, and invalid RTO refusal evidence", async () => {
    let clockMs = Date.parse("2026-12-26T10:00:00.000Z");
    const store = new InMemoryConversationStore({ now: () => new Date(clockMs) });

    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-addr",
        tenant_id: "t1",
        ndr_id: "NDR-A",
        awb: "AWB-A",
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
        question_text: "Confirm address?",
        status: "active",
        expires_at: "2026-12-26T12:00:00.000Z",
      });
      await tx.confirmPendingConfirmation({
        tenantId: "t1",
        conversationId: "c-addr",
        generation: 1,
        action: "address_update",
      });
      await tx.createServiceabilityCheck({
        id: "svc-bad",
        tenant_id: "t1",
        conversation_id: "c-addr",
        shipment_id: "AWB-A",
        pincode: "411002", // mismatch
        serviceable: true,
        checked_at: "2026-12-26T10:00:00.000Z",
        expires_at: "2026-12-26T11:00:00.000Z",
        source_version: "v1",
      });
      await tx.createAuthorizationSnapshot({
        id: "auth-addr",
        tenant_id: "t1",
        conversation_id: "c-addr",
        shipment_id: "AWB-A",
        ndr_id: "NDR-A",
        action: "address_update",
        confirmation_id: "conf-addr",
        confirmation_generation: 1,
        refusal_evidence_id: null,
        serviceability_check_id: "svc-bad",
        source_event_id: "evt-addr",
        initiated_by: "customer",
        canonical_schema_version: "tms-payload-v1",
        normalized_payload_hash: "nhash-addr",
        conversation_version: 1,
        expires_at: "2026-12-26T11:00:00.000Z",
        status: "active",
      });
    });

    await assert.rejects(
      () =>
        store.withTransaction((tx) =>
          tx.createConfirmedOperationAtomic({
            tenantId: "t1",
            conversationId: "c-addr",
            authorizationId: "auth-addr",
            expectedConversationVersion: 1,
            operationId: "op-addr",
            outboxId: "ob-addr",
            timelineEventId: "tl-addr",
            idempotencyKey: "k-addr",
            requestPayloadEncrypted: "enc",
            requestPayloadHash: "rhash-addr",
          })
        ),
      PersistenceInvariantError
    );

    // Advance past confirmation expiry
    clockMs = Date.parse("2026-12-26T10:55:00.000Z");
    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-rto-inv",
        tenant_id: "t1",
        ndr_id: "NDR-R",
        awb: "AWB-R",
        brand_id: "b1",
        reason_code: "CUSTOMER_REFUSED",
        state: "AWAITING_CONFIRMATION",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.createPendingConfirmation({
        id: "conf-rto-inv",
        tenant_id: "t1",
        conversation_id: "c-rto-inv",
        generation: 1,
        action: "rto",
        entities: {},
        question_text: "Confirm RTO?",
        status: "active",
        expires_at: "2026-12-26T12:00:00.000Z",
      });
      await tx.confirmPendingConfirmation({
        tenantId: "t1",
        conversationId: "c-rto-inv",
        generation: 1,
        action: "rto",
      });
      await tx.createAuthorizationSnapshot({
        id: "auth-rto-inv",
        tenant_id: "t1",
        conversation_id: "c-rto-inv",
        shipment_id: "AWB-R",
        ndr_id: "NDR-R",
        action: "rto",
        confirmation_id: "conf-rto-inv",
        confirmation_generation: 1,
        refusal_evidence_id: null,
        serviceability_check_id: null,
        source_event_id: "evt-rto",
        initiated_by: "customer",
        canonical_schema_version: "tms-payload-v1",
        normalized_payload_hash: "nhash-rto",
        conversation_version: 1,
        expires_at: "2026-12-26T11:30:00.000Z",
        status: "active",
      });
    });

    await assert.rejects(
      () =>
        store.withTransaction((tx) =>
          tx.createConfirmedOperationAtomic({
            tenantId: "t1",
            conversationId: "c-rto-inv",
            authorizationId: "auth-rto-inv",
            expectedConversationVersion: 1,
            operationId: "op-rto",
            outboxId: "ob-rto",
            timelineEventId: "tl-rto",
            idempotencyKey: "k-rto",
            requestPayloadEncrypted: "enc",
            requestPayloadHash: "rhash-rto",
          })
        ),
      PersistenceInvariantError
    );
  });

  it("handles STOP vs HUMAN_TAKEOVER, opt_out uniqueness/reuse, 429 deferral, blocked recovery, and unknown retry guards", async () => {
    const store = new InMemoryConversationStore({
      now: () => new Date("2026-12-26T10:00:00.000Z"),
    });

    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-stop",
        tenant_id: "t1",
        ndr_id: "NDR-S",
        awb: "AWB-S",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "ACTION_PENDING",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });

      // Unsent non-opt_out operation
      await tx.createOperation({
        id: "op-unsent",
        tenant_id: "t1",
        conversation_id: "c-stop",
        shipment_id: "AWB-S",
        action: "reattempt",
        idempotency_key: "k-unsent",
        request_payload_encrypted: "enc",
        status: "pending",
        disposition: "none",
        suppressed_by_withdrawal: false,
        first_dispatch_intent_at: null,
        tms_verified: false,
        attempts: 0,
        last_error_code: null,
      });
      await tx.enqueueOutboxEvent({
        id: "ob-unsent",
        tenant_id: "t1",
        conversation_id: "c-stop",
        kind: "tms_operation",
        operation_id: "op-unsent",
        message_id: null,
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: "2026-12-26T10:01:00.000Z",
      });

      // Already-dispatched non-opt_out operation
      await tx.createOperation({
        id: "op-disp",
        tenant_id: "t1",
        conversation_id: "c-stop",
        shipment_id: "AWB-S",
        action: "address_update",
        idempotency_key: "k-disp",
        request_payload_encrypted: "enc",
        status: "pending",
        disposition: "none",
        suppressed_by_withdrawal: false,
        first_dispatch_intent_at: null,
        tms_verified: false,
        attempts: 0,
        last_error_code: null,
      });
      await tx.enqueueOutboxEvent({
        id: "ob-disp",
        tenant_id: "t1",
        conversation_id: "c-stop",
        kind: "tms_operation",
        operation_id: "op-disp",
        message_id: null,
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: "2026-12-26T10:00:00.000Z",
      });
      const dispClaim = await tx.claimNextOutboxEvent({
        tenantId: "t1",
        workerId: "w-disp",
        leaseDurationMs: 10_000,
      });
      assert.equal(dispClaim?.id, "ob-disp");
      const att = await tx.createOperationAttempt({
        attemptId: "att-1",
        startEventId: "aevt-1",
        tenantId: "t1",
        operationId: "op-disp",
        outboxId: "ob-disp",
        claim: { workerId: "w-disp", leaseToken: dispClaim!.lease_token },
      });
      assert.equal(att.outcome, "started");
      const intentRes = await tx.recordAttemptDispatchIntent({
        tenantId: "t1",
        attemptId: "att-1",
        outboxId: "ob-disp",
        claim: { workerId: "w-disp", leaseToken: dispClaim!.lease_token },
        eventId: "aevt-2",
      });
      assert.ok(intentRes.operation.first_dispatch_intent_at);

      // HUMAN_TAKEOVER does NOT auto-create opt_out; suppresses dispatched in_flight -> unknown
      const ht = await tx.handleHumanTakeoverForOperations({
        tenantId: "t1",
        conversationId: "c-stop",
      });
      assert.deepEqual(ht.cancelledOperationIds, ["op-unsent"]);
      assert.deepEqual(ht.suppressedOperationIds, ["op-disp"]);
      assert.equal((await tx.listOperationsForConversation("t1", "c-stop")).length, 2);

      // Dispatched op is now sticky suppressed & moved to unknown/unknown (non-dispatchable)
      const dispAfterHt = await tx.getOperation("t1", "op-disp");
      assert.equal(dispAfterHt?.suppressed_by_withdrawal, true);
      assert.equal(dispAfterHt?.status, "unknown");
      assert.equal((await tx.getOutboxForOperation("t1", "op-disp"))?.status, "unknown");

      // Retry is denied while suppressed
      await assert.rejects(
        () =>
          tx.retryUnknownOperation({
            tenantId: "t1",
            operationId: "op-disp",
            outboxId: "ob-disp",
            notAppliedProven: true,
            idempotencyVerified: true,
          }),
        PersistenceInvariantError
      );

      // STOP creates one non-expiring opt_out operation & repeated STOP reuses it
      const stop1 = await tx.handleStopForOperations({
        tenantId: "t1",
        conversationId: "c-stop",
        stopSourceEventId: "inb-stop-1",
        newAuthorizationId: "auth-opt-1",
        newOperationId: "op-opt-1",
        newOutboxId: "ob-opt-1",
        newIdempotencyKey: "k-opt-1",
        emptyPayloadEncrypted: "enc-empty",
        emptyPayloadHash: "h-empty",
        timelineEventId: "tl-opt-1",
      });
      assert.equal(stop1.reusedExistingOptOut, false);
      const optAuth = await tx.getAuthorizationSnapshot("t1", "auth-opt-1");
      assert.equal(optAuth?.expires_at, null);
      assert.equal(optAuth?.status, "consumed");
      assert.equal(stop1.optOutOperation.authorization_id, "auth-opt-1");

      const stop2 = await tx.handleStopForOperations({
        tenantId: "t1",
        conversationId: "c-stop",
        stopSourceEventId: "inb-stop-2",
        newAuthorizationId: "auth-opt-2",
        newOperationId: "op-opt-2",
        newOutboxId: "ob-opt-2",
        newIdempotencyKey: "k-opt-2",
        emptyPayloadEncrypted: "enc-empty",
        emptyPayloadHash: "h-empty",
        timelineEventId: "tl-opt-2",
      });
      assert.equal(stop2.reusedExistingOptOut, true);
      assert.equal(stop2.optOutOperation.id, "op-opt-1");
      assert.equal(stop2.optOutOperation.idempotency_key, "k-opt-1");

      // Confirmed no-mutation 429 deferral: both op and outbox in_flight -> pending
      const claimed = await tx.claimNextOutboxEvent({
        tenantId: "t1",
        workerId: "w1",
        leaseDurationMs: 5000,
      });
      assert.equal(claimed?.id, "ob-opt-1");
      assert.equal((await tx.getOperation("t1", "op-opt-1"))?.status, "in_flight");
      await tx.createOperationAttempt({
        attemptId: "att-opt-1",
        startEventId: "ae-opt-start",
        tenantId: "t1",
        operationId: "op-opt-1",
        outboxId: "ob-opt-1",
        claim: { workerId: "w1", leaseToken: claimed!.lease_token },
      });
      await tx.recordAttemptDispatchIntent({
        tenantId: "t1",
        attemptId: "att-opt-1",
        outboxId: "ob-opt-1",
        claim: { workerId: "w1", leaseToken: claimed!.lease_token },
        eventId: "ae-opt-intent",
      });
      await tx.completeOperationAttempt({
        tenantId: "t1",
        attemptId: "att-opt-1",
        eventId: "ae-opt-rate-limited",
        eventType: "ATTEMPT_RATE_LIMITED",
        outcome: "rate_limited",
        httpStatus: 429,
        errorCode: "HTTP_429_NO_MUTATION",
      });
      const deferred = await tx.applyRateLimitDeferral({
        tenantId: "t1",
        operationId: "op-opt-1",
        attemptId: "att-opt-1",
        outboxId: "ob-opt-1",
        claim: { workerId: "w1", leaseToken: claimed!.lease_token },
        retryAfterIso: "2026-12-26T10:05:00.000Z",
      });
      assert.equal(deferred, true);
      assert.equal((await tx.getOperation("t1", "op-opt-1"))?.status, "pending");
      assert.equal((await tx.getOutboxForOperation("t1", "op-opt-1"))?.status, "pending");
    });
  });

  it("suppresses dispatched 429-deferred ops on STOP/takeover, enforces lease fencing, and keeps completed attempts immutable", async () => {
    let clockMs = Date.parse("2026-12-26T10:00:00.000Z");
    const store = new InMemoryConversationStore({ now: () => new Date(clockMs) });

    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-reg",
        tenant_id: "t1",
        ndr_id: "NDR-REG",
        awb: "AWB-REG",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "ACTION_PENDING",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });

      // Setup op-429: dispatched -> confirmed no-mutation 429 -> deferred pending -> STOP
      await tx.createOperation({
        id: "op-429",
        tenant_id: "t1",
        conversation_id: "c-reg",
        shipment_id: "AWB-REG",
        action: "reattempt",
        idempotency_key: "k-429",
        request_payload_encrypted: "enc-429",
        status: "pending",
        disposition: "none",
        suppressed_by_withdrawal: false,
        first_dispatch_intent_at: null,
        tms_verified: false,
        attempts: 0,
        last_error_code: null,
      });
      await tx.enqueueOutboxEvent({
        id: "ob-429",
        tenant_id: "t1",
        conversation_id: "c-reg",
        kind: "tms_operation",
        operation_id: "op-429",
        message_id: null,
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: "2026-12-26T10:00:00.000Z",
      });
      const claim1 = await tx.claimNextOutboxEvent({
        tenantId: "t1",
        workerId: "w1",
        leaseDurationMs: 5_000,
      });
      assert.equal(claim1?.id, "ob-429");

      // Lease fencing rejections on wrong tenant / wrong worker / stale token
      await assert.rejects(
        () =>
          tx.createOperationAttempt({
            attemptId: "att-bad-t",
            startEventId: "ae-bad-t",
            tenantId: "t2",
            operationId: "op-429",
            outboxId: "ob-429",
            claim: { workerId: "w1", leaseToken: claim1!.lease_token },
          }),
        PersistenceInvariantError
      );
      await assert.rejects(
        () =>
          tx.createOperationAttempt({
            attemptId: "att-bad-w",
            startEventId: "ae-bad-w",
            tenantId: "t1",
            operationId: "op-429",
            outboxId: "ob-429",
            claim: { workerId: "w-wrong", leaseToken: claim1!.lease_token },
          }),
        PersistenceInvariantError
      );
      await assert.rejects(
        () =>
          tx.createOperationAttempt({
            attemptId: "att-bad-tok",
            startEventId: "ae-bad-tok",
            tenantId: "t1",
            operationId: "op-429",
            outboxId: "ob-429",
            claim: { workerId: "w1", leaseToken: 999 },
          }),
        PersistenceInvariantError
      );

      // Valid attempt + dispatch intent
      await tx.createOperationAttempt({
        attemptId: "att-429-1",
        startEventId: "ae-429-1",
        tenantId: "t1",
        operationId: "op-429",
        outboxId: "ob-429",
        claim: { workerId: "w1", leaseToken: claim1!.lease_token },
      });
      await tx.recordAttemptDispatchIntent({
        tenantId: "t1",
        attemptId: "att-429-1",
        outboxId: "ob-429",
        claim: { workerId: "w1", leaseToken: claim1!.lease_token },
        eventId: "ae-429-intent",
      });

      // Invalid event_type/outcome pair rejected
      await assert.rejects(
        () =>
          tx.completeOperationAttempt({
            tenantId: "t1",
            attemptId: "att-429-1",
            eventId: "ae-invalid-pair",
            eventType: "ATTEMPT_RATE_LIMITED",
            outcome: "accepted",
          }),
        PersistenceInvariantError
      );

      // Complete as a confirmed no-mutation HTTP 429 and verify immutability.
      const done = await tx.completeOperationAttempt({
        tenantId: "t1",
        attemptId: "att-429-1",
        eventId: "ae-429-done",
        eventType: "ATTEMPT_RATE_LIMITED",
        outcome: "rate_limited",
        httpStatus: 429,
      });
      assert.equal(done.outcome, "rate_limited");
      await assert.rejects(
        () =>
          tx.completeOperationAttempt({
            tenantId: "t1",
            attemptId: "att-429-1",
            eventId: "ae-429-overwrite",
            eventType: "ATTEMPT_UNKNOWN",
            outcome: "unknown",
          }),
        PersistenceInvariantError
      );

      // Defer via the exact completed no-mutation 429 attempt -> both pending
      const deferred = await tx.applyRateLimitDeferral({
        tenantId: "t1",
        operationId: "op-429",
        attemptId: "att-429-1",
        outboxId: "ob-429",
        claim: { workerId: "w1", leaseToken: claim1!.lease_token },
        retryAfterIso: "2026-12-26T10:02:00.000Z",
      });
      assert.equal(deferred, true);

      // Non-in_flight outbox cannot create attempt
      await assert.rejects(
        () =>
          tx.createOperationAttempt({
            attemptId: "att-not-inflight",
            startEventId: "ae-not-inflight",
            tenantId: "t1",
            operationId: "op-429",
            outboxId: "ob-429",
            claim: { workerId: "w1", leaseToken: claim1!.lease_token },
          }),
        PersistenceInvariantError
      );

      // STOP arrives after prior dispatch + 429 deferral: MUST become unknown/unknown & suppressed
      const stopRes = await tx.handleStopForOperations({
        tenantId: "t1",
        conversationId: "c-reg",
        stopSourceEventId: "inb-stop-429",
        newAuthorizationId: "auth-opt-429",
        newOperationId: "op-opt-429",
        newOutboxId: "ob-opt-429",
        newIdempotencyKey: "k-opt-429",
        emptyPayloadEncrypted: "enc-empty",
        emptyPayloadHash: "h-empty",
        timelineEventId: "tl-opt-429",
      });
      assert.deepEqual(stopRes.suppressedOperationIds, ["op-429"]);
      assert.deepEqual(stopRes.cancelledOperationIds, []);

      const op429 = await tx.getOperation("t1", "op-429");
      const ob429 = await tx.getOutboxForOperation("t1", "op-429");
      assert.equal(op429?.status, "unknown");
      assert.equal(op429?.suppressed_by_withdrawal, true);
      assert.equal(op429?.idempotency_key, "k-429");
      assert.equal(ob429?.status, "unknown");

      // Advance past Retry-After and confirm suppressed op-429 is NOT claimable
      clockMs = Date.parse("2026-12-26T10:10:00.000Z");
      const nextClaim = await tx.claimNextOutboxEvent({
        tenantId: "t1",
        workerId: "w2",
        leaseDurationMs: 5_000,
      });
      assert.equal(nextClaim?.operation_id, "op-opt-429");
    });
  });


  it("only creates operation attempts while the operation is in_flight", async () => {
    const store = new InMemoryConversationStore({
      now: () => new Date("2026-12-26T10:00:00.000Z"),
    });

    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-attempt-state",
        tenant_id: "t1",
        ndr_id: "NDR-ATTEMPT-STATE",
        awb: "AWB-ATTEMPT-STATE",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "ACTION_PENDING",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });

      for (const status of ["pending", "blocked", "unknown"] as const) {
        const suffix = status.replaceAll("_", "-");
        await tx.createOperation({
          id: `op-${suffix}`,
          tenant_id: "t1",
          conversation_id: "c-attempt-state",
          shipment_id: `AWB-${suffix}`,
          action: "reattempt",
          idempotency_key: `k-${suffix}`,
          request_payload_encrypted: "enc",
          status,
          disposition: "none",
          suppressed_by_withdrawal: false,
          first_dispatch_intent_at: null,
          tms_verified: false,
          attempts: 0,
          last_error_code: null,
        });
        await tx.enqueueOutboxEvent({
          id: `ob-${suffix}`,
          tenant_id: "t1",
          conversation_id: "c-attempt-state",
          kind: "tms_operation",
          operation_id: `op-${suffix}`,
          message_id: null,
          provider_idempotent: true,
          dispatch_metadata: {},
          status: "pending",
          max_attempts: 3,
          last_error_code: null,
          next_run_at: "2026-12-26T10:00:00.000Z",
        });
      }

      // blocked and unknown operations cannot be claimed from a pending outbox;
      // claiming pending transitions BOTH op and outbox to in_flight.
      for (const status of ["blocked", "unknown"] as const) {
        const suffix = status.replaceAll("_", "-");
        const claim = await tx.claimNextOutboxEvent({
          tenantId: "t1",
          workerId: `worker-${suffix}`,
          leaseDurationMs: 10_000,
        });
        assert.equal(claim?.id, "ob-pending");
        assert.equal((await tx.getOperation("t1", "op-pending"))?.status, "in_flight");
        break;
      }
      assert.equal((await tx.getOutboxForOperation("t1", "op-blocked"))?.status, "pending");
      assert.equal((await tx.getOutboxForOperation("t1", "op-unknown"))?.status, "pending");
      // Direct attempt creation on blocked/unknown is rejected even with a fake claim
      for (const status of ["blocked", "unknown"] as const) {
        const suffix = status.replaceAll("_", "-");
        await assert.rejects(
          () =>
            tx.createOperationAttempt({
              attemptId: `attempt-${suffix}`,
              startEventId: `event-${suffix}`,
              tenantId: "t1",
              operationId: `op-${suffix}`,
              outboxId: `ob-${suffix}`,
              claim: {
                workerId: `worker-${suffix}`,
                leaseToken: 1,
              },
            }),
          PersistenceInvariantError
        );
        assert.equal((await tx.getOperation("t1", `op-${suffix}`))?.attempts, 0);
        assert.deepEqual(await tx.listOperationAttempts("t1", `op-${suffix}`), []);
        assert.deepEqual(await tx.listOperationAttemptEvents("t1", `op-${suffix}`), []);
      }
    });
  });

  it("requires an exact completed dispatched HTTP 429 attempt before rate-limit deferral", async () => {
    async function runCase(
      kind:
        | "missing_attempt"
        | "started"
        | "accepted"
        | "rate_limited_without_dispatch"
        | "valid_rate_limited"
    ): Promise<boolean> {
      const store = new InMemoryConversationStore({
        now: () => new Date("2026-12-26T10:00:00.000Z"),
      });
      return store.withTransaction(async (tx) => {
        await tx.createConversation({
          id: `c-429-${kind}`,
          tenant_id: "t1",
          ndr_id: `NDR-429-${kind}`,
          awb: `AWB-429-${kind}`,
          brand_id: "b1",
          reason_code: "CUSTOMER_NOT_REACHABLE",
          state: "ACTION_PENDING",
          reminder_count: 0,
          reminder_status: "none",
          ai_paused: false,
        });
        await tx.createOperation({
          id: `op-429-${kind}`,
          tenant_id: "t1",
          conversation_id: `c-429-${kind}`,
          shipment_id: `AWB-429-${kind}`,
          action: "reattempt",
          idempotency_key: `key-429-${kind}`,
          request_payload_encrypted: "enc",
          status: "pending",
          disposition: "none",
          suppressed_by_withdrawal: false,
          first_dispatch_intent_at: null,
          tms_verified: false,
          attempts: 0,
          last_error_code: null,
        });
        await tx.enqueueOutboxEvent({
          id: `ob-429-${kind}`,
          tenant_id: "t1",
          conversation_id: `c-429-${kind}`,
          kind: "tms_operation",
          operation_id: `op-429-${kind}`,
          message_id: null,
          provider_idempotent: true,
          dispatch_metadata: {},
          status: "pending",
          max_attempts: 3,
          last_error_code: null,
          next_run_at: "2026-12-26T10:00:00.000Z",
        });
        const claim = await tx.claimNextOutboxEvent({
          tenantId: "t1",
          workerId: "worker-429",
          leaseDurationMs: 10_000,
        });
        assert.equal(claim?.id, `ob-429-${kind}`);

        let attemptId = `missing-${kind}`;
        if (kind !== "missing_attempt") {
          attemptId = `attempt-429-${kind}`;
          await tx.createOperationAttempt({
            attemptId,
            startEventId: `start-429-${kind}`,
            tenantId: "t1",
            operationId: `op-429-${kind}`,
            outboxId: `ob-429-${kind}`,
            claim: { workerId: "worker-429", leaseToken: claim!.lease_token },
          });
        }
        if (kind === "accepted" || kind === "valid_rate_limited") {
          await tx.recordAttemptDispatchIntent({
            tenantId: "t1",
            attemptId,
            outboxId: `ob-429-${kind}`,
            claim: { workerId: "worker-429", leaseToken: claim!.lease_token },
            eventId: `intent-429-${kind}`,
          });
          await tx.completeOperationAttempt({
            tenantId: "t1",
            attemptId,
            eventId: `complete-429-${kind}`,
            eventType:
              kind === "valid_rate_limited"
                ? "ATTEMPT_RATE_LIMITED"
                : "ATTEMPT_HTTP_RESULT",
            outcome: kind === "valid_rate_limited" ? "rate_limited" : "accepted",
            httpStatus: kind === "valid_rate_limited" ? 429 : 200,
          });
        } else if (kind === "rate_limited_without_dispatch") {
          await assert.rejects(
            () =>
              tx.completeOperationAttempt({
                tenantId: "t1",
                attemptId,
                eventId: `wrong-status-429-${kind}`,
                eventType: "ATTEMPT_RATE_LIMITED",
                outcome: "rate_limited",
                httpStatus: 503,
              }),
            PersistenceInvariantError
          );
          await assert.rejects(
            () =>
              tx.completeOperationAttempt({
                tenantId: "t1",
                attemptId,
                eventId: `complete-429-${kind}`,
                eventType: "ATTEMPT_RATE_LIMITED",
                outcome: "rate_limited",
                httpStatus: 429,
              }),
            PersistenceInvariantError
          );
        }

        const deferred = await tx.applyRateLimitDeferral({
          tenantId: "t1",
          operationId: `op-429-${kind}`,
          attemptId,
          outboxId: `ob-429-${kind}`,
          claim: { workerId: "worker-429", leaseToken: claim!.lease_token },
          retryAfterIso: "2026-12-26T10:02:00.000Z",
        });
        if (!deferred) {
          assert.equal((await tx.getOperation("t1", `op-429-${kind}`))?.status, "in_flight");
          assert.equal((await tx.getOutboxForOperation("t1", `op-429-${kind}`))?.status, "in_flight");
        }
        return deferred;
      });
    }

    assert.equal(await runCase("missing_attempt"), false);
    assert.equal(await runCase("started"), false);
    assert.equal(await runCase("accepted"), false);
    assert.equal(await runCase("rate_limited_without_dispatch"), false);
    assert.equal(await runCase("valid_rate_limited"), true);

    // A rate-limited attempt from another operation/tenant cannot authorize this deferral.
    const store = new InMemoryConversationStore({
      now: () => new Date("2026-12-26T10:00:00.000Z"),
    });
    await store.withTransaction(async (tx) => {
      for (const [tenantId, suffix] of [["t1", "a"], ["t2", "b"], ["t1", "c"]] as const) {
        await tx.createConversation({
          id: `c-cross-${suffix}`,
          tenant_id: tenantId,
          ndr_id: `NDR-CROSS-${suffix}`,
          awb: `AWB-CROSS-${suffix}`,
          brand_id: "b1",
          reason_code: "CUSTOMER_NOT_REACHABLE",
          state: "ACTION_PENDING",
          reminder_count: 0,
          reminder_status: "none",
          ai_paused: false,
        });
        await tx.createOperation({
          id: `op-cross-${suffix}`,
          tenant_id: tenantId,
          conversation_id: `c-cross-${suffix}`,
          shipment_id: `AWB-CROSS-${suffix}`,
          action: "reattempt",
          idempotency_key: `key-cross-${suffix}`,
          request_payload_encrypted: "enc",
          status: "pending",
          disposition: "none",
          suppressed_by_withdrawal: false,
          first_dispatch_intent_at: null,
          tms_verified: false,
          attempts: 0,
          last_error_code: null,
        });
        await tx.enqueueOutboxEvent({
          id: `ob-cross-${suffix}`,
          tenant_id: tenantId,
          conversation_id: `c-cross-${suffix}`,
          kind: "tms_operation",
          operation_id: `op-cross-${suffix}`,
          message_id: null,
          provider_idempotent: true,
          dispatch_metadata: {},
          status: "pending",
          max_attempts: 3,
          last_error_code: null,
          next_run_at: "2026-12-26T10:00:00.000Z",
        });
      }
      const claimA = await tx.claimNextOutboxEvent({
        tenantId: "t1",
        workerId: "worker-a",
        leaseDurationMs: 10_000,
      });
      const claimB = await tx.claimNextOutboxEvent({
        tenantId: "t2",
        workerId: "worker-b",
        leaseDurationMs: 10_000,
      });
      const claimC = await tx.claimNextOutboxEvent({
        tenantId: "t1",
        workerId: "worker-c",
        leaseDurationMs: 10_000,
      });
      assert.equal(claimA?.id, "ob-cross-a");
      assert.equal(claimB?.id, "ob-cross-b");
      assert.equal(claimC?.id, "ob-cross-c");
      await tx.createOperationAttempt({
        attemptId: "attempt-cross-a",
        startEventId: "start-cross-a",
        tenantId: "t1",
        operationId: "op-cross-a",
        outboxId: "ob-cross-a",
        claim: { workerId: "worker-a", leaseToken: claimA!.lease_token },
      });
      await tx.recordAttemptDispatchIntent({
        tenantId: "t1",
        attemptId: "attempt-cross-a",
        outboxId: "ob-cross-a",
        claim: { workerId: "worker-a", leaseToken: claimA!.lease_token },
        eventId: "intent-cross-a",
      });
      await tx.completeOperationAttempt({
        tenantId: "t1",
        attemptId: "attempt-cross-a",
        eventId: "complete-cross-a",
        eventType: "ATTEMPT_RATE_LIMITED",
        outcome: "rate_limited",
        httpStatus: 429,
      });
      await tx.createOperationAttempt({
        attemptId: "attempt-cross-b",
        startEventId: "start-cross-b",
        tenantId: "t2",
        operationId: "op-cross-b",
        outboxId: "ob-cross-b",
        claim: { workerId: "worker-b", leaseToken: claimB!.lease_token },
      });
      await tx.recordAttemptDispatchIntent({
        tenantId: "t2",
        attemptId: "attempt-cross-b",
        outboxId: "ob-cross-b",
        claim: { workerId: "worker-b", leaseToken: claimB!.lease_token },
        eventId: "intent-cross-b",
      });
      await tx.completeOperationAttempt({
        tenantId: "t2",
        attemptId: "attempt-cross-b",
        eventId: "complete-cross-b",
        eventType: "ATTEMPT_RATE_LIMITED",
        outcome: "rate_limited",
        httpStatus: 429,
      });
      await tx.createOperationAttempt({
        attemptId: "attempt-cross-c",
        startEventId: "start-cross-c",
        tenantId: "t1",
        operationId: "op-cross-c",
        outboxId: "ob-cross-c",
        claim: { workerId: "worker-c", leaseToken: claimC!.lease_token },
      });
      await tx.recordAttemptDispatchIntent({
        tenantId: "t1",
        attemptId: "attempt-cross-c",
        outboxId: "ob-cross-c",
        claim: { workerId: "worker-c", leaseToken: claimC!.lease_token },
        eventId: "intent-cross-c",
      });
      await tx.completeOperationAttempt({
        tenantId: "t1",
        attemptId: "attempt-cross-c",
        eventId: "complete-cross-c",
        eventType: "ATTEMPT_RATE_LIMITED",
        outcome: "rate_limited",
        httpStatus: 429,
      });

      // Same-tenant wrong operation and cross-tenant attempt are both rejected.
      assert.equal(
        await tx.applyRateLimitDeferral({
          tenantId: "t1",
          operationId: "op-cross-a",
          attemptId: "attempt-cross-c",
          outboxId: "ob-cross-a",
          claim: { workerId: "worker-a", leaseToken: claimA!.lease_token },
          retryAfterIso: "2026-12-26T10:02:00.000Z",
        }),
        false
      );
      assert.equal(
        await tx.applyRateLimitDeferral({
          tenantId: "t1",
          operationId: "op-cross-a",
          attemptId: "attempt-cross-b",
          outboxId: "ob-cross-a",
          claim: { workerId: "worker-a", leaseToken: claimA!.lease_token },
          retryAfterIso: "2026-12-26T10:02:00.000Z",
        }),
        false
      );
      assert.equal((await tx.getOperation("t1", "op-cross-a"))?.status, "in_flight");
      assert.equal((await tx.getOutboxForOperation("t1", "op-cross-a"))?.status, "in_flight");
    });
  });


  it("does not let a reclaimed worker attach dispatch intent to an older lease attempt", async () => {
    let clockMs = Date.parse("2026-12-26T10:00:00.000Z");
    const store = new InMemoryConversationStore({ now: () => new Date(clockMs) });

    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-lease-reclaim",
        tenant_id: "t1",
        ndr_id: "NDR-LEASE-RECLAIM",
        awb: "AWB-LEASE-RECLAIM",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "ACTION_PENDING",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });
      await tx.createOperation({
        id: "op-lease-reclaim",
        tenant_id: "t1",
        conversation_id: "c-lease-reclaim",
        shipment_id: "AWB-LEASE-RECLAIM",
        action: "reattempt",
        idempotency_key: "key-lease-reclaim",
        request_payload_encrypted: "enc",
        status: "pending",
        disposition: "none",
        suppressed_by_withdrawal: false,
        first_dispatch_intent_at: null,
        tms_verified: false,
        attempts: 0,
        last_error_code: null,
      });
      await tx.enqueueOutboxEvent({
        id: "ob-lease-reclaim",
        tenant_id: "t1",
        conversation_id: "c-lease-reclaim",
        kind: "tms_operation",
        operation_id: "op-lease-reclaim",
        message_id: null,
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: "2026-12-26T10:00:00.000Z",
      });

      const firstClaim = await tx.claimNextOutboxEvent({
        tenantId: "t1",
        workerId: "worker-old",
        leaseDurationMs: 100,
      });
      assert.equal(firstClaim?.lease_token, 1);
      await tx.createOperationAttempt({
        attemptId: "attempt-old-lease",
        startEventId: "event-old-start",
        tenantId: "t1",
        operationId: "op-lease-reclaim",
        outboxId: "ob-lease-reclaim",
        claim: { workerId: "worker-old", leaseToken: firstClaim!.lease_token },
      });

      clockMs += 101;
      const reclaimedClaim = await tx.claimNextOutboxEvent({
        tenantId: "t1",
        workerId: "worker-new",
        leaseDurationMs: 10_000,
      });
      assert.equal(reclaimedClaim?.lease_token, 2);

      await assert.rejects(
        () =>
          tx.recordAttemptDispatchIntent({
            tenantId: "t1",
            attemptId: "attempt-old-lease",
            outboxId: "ob-lease-reclaim",
            claim: {
              workerId: "worker-new",
              leaseToken: reclaimedClaim!.lease_token,
            },
            eventId: "event-stale-intent",
          }),
        PersistenceInvariantError
      );
      assert.equal(
        (await tx.getOperation("t1", "op-lease-reclaim"))?.first_dispatch_intent_at,
        null
      );

      // One attempt per outbox lease: creating another under lease 2 is valid.
      const newAttempt = await tx.createOperationAttempt({
        attemptId: "attempt-new-lease",
        startEventId: "event-new-start",
        tenantId: "t1",
        operationId: "op-lease-reclaim",
        outboxId: "ob-lease-reclaim",
        claim: {
          workerId: "worker-new",
          leaseToken: reclaimedClaim!.lease_token,
        },
      });
      assert.equal(newAttempt.attempt_number, 2);
    });
  });

  it("atomically transitions pending TMS operation to in_flight on outbox claim and rejects inconsistent states", async () => {
    const store = new InMemoryConversationStore({
      now: () => new Date("2026-12-26T10:00:00.000Z"),
    });

    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-claim-sync",
        tenant_id: "t1",
        ndr_id: "NDR-CS",
        awb: "AWB-CS",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "ACTION_PENDING",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });

      // Normal pending -> pending flow
      await tx.createOperation({
        id: "op-cs-ok",
        tenant_id: "t1",
        conversation_id: "c-claim-sync",
        shipment_id: "AWB-CS",
        action: "reattempt",
        idempotency_key: "k-cs-ok",
        request_payload_encrypted: "enc",
        status: "pending",
        disposition: "none",
        suppressed_by_withdrawal: false,
        first_dispatch_intent_at: null,
        tms_verified: false,
        attempts: 0,
        last_error_code: null,
      });
      await tx.enqueueOutboxEvent({
        id: "ob-cs-ok",
        tenant_id: "t1",
        conversation_id: "c-claim-sync",
        kind: "tms_operation",
        operation_id: "op-cs-ok",
        message_id: null,
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: "2026-12-26T10:00:00.000Z",
      });

      // Inconsistent op (blocked) with pending outbox must NOT be claimed
      await tx.createOperation({
        id: "op-cs-bad",
        tenant_id: "t1",
        conversation_id: "c-claim-sync",
        shipment_id: "AWB-CS",
        action: "prepaid",
        idempotency_key: "k-cs-bad",
        request_payload_encrypted: "enc",
        status: "blocked",
        disposition: "none",
        suppressed_by_withdrawal: false,
        first_dispatch_intent_at: null,
        tms_verified: false,
        attempts: 0,
        last_error_code: null,
      });
      await tx.enqueueOutboxEvent({
        id: "ob-cs-bad",
        tenant_id: "t1",
        conversation_id: "c-claim-sync",
        kind: "tms_operation",
        operation_id: "op-cs-bad",
        message_id: null,
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 3,
        last_error_code: null,
        next_run_at: "2026-12-26T09:59:00.000Z",
      });

      const claimed = await tx.claimNextOutboxEvent({
        tenantId: "t1",
        workerId: "w-cs",
        leaseDurationMs: 10_000,
      });
      assert.equal(claimed?.id, "ob-cs-ok");
      assert.equal(claimed?.status, "in_flight");
      assert.equal((await tx.getOperation("t1", "op-cs-ok"))?.status, "in_flight");
      assert.equal((await tx.getOutboxForOperation("t1", "op-cs-bad"))?.status, "pending");

      // Now attempt creation & dispatch intent work end-to-end with the returned claim
      const att = await tx.createOperationAttempt({
        attemptId: "att-cs-1",
        startEventId: "ae-cs-1",
        tenantId: "t1",
        operationId: "op-cs-ok",
        outboxId: "ob-cs-ok",
        claim: { workerId: "w-cs", leaseToken: claimed!.lease_token },
      });
      assert.equal(att.outcome, "started");
      const intent = await tx.recordAttemptDispatchIntent({
        tenantId: "t1",
        attemptId: "att-cs-1",
        outboxId: "ob-cs-ok",
        claim: { workerId: "w-cs", leaseToken: claimed!.lease_token },
        eventId: "ae-cs-intent",
      });
      assert.ok(intent.attempt.dispatch_intent_at);
      assert.ok(intent.operation.first_dispatch_intent_at);
    });
  });

  it("completes unfinished attempts appropriately on STOP and HUMAN_TAKEOVER across all 3 dispatch situations", async () => {
    const runScenario = async (
      withdrawal: "STOP" | "HUMAN_TAKEOVER",
      mode: "before_first_dispatch" | "after_prev_dispatch_before_current" | "after_current_dispatch"
    ) => {
      const store = new InMemoryConversationStore({
        now: () => new Date("2026-12-26T10:00:00.000Z"),
      });
      await store.withTransaction(async (tx) => {
        await tx.createConversation({
          id: "c-wd",
          tenant_id: "t1",
          ndr_id: "NDR-WD",
          awb: "AWB-WD",
          brand_id: "b1",
          reason_code: "CUSTOMER_NOT_REACHABLE",
          state: "ACTION_PENDING",
          reminder_count: 0,
          reminder_status: "none",
          ai_paused: false,
        });
        await tx.createOperation({
          id: "op-wd",
          tenant_id: "t1",
          conversation_id: "c-wd",
          shipment_id: "AWB-WD",
          action: "reattempt",
          idempotency_key: "k-wd",
          request_payload_encrypted: "enc",
          status: "pending",
          disposition: "none",
          suppressed_by_withdrawal: false,
          first_dispatch_intent_at:
            mode === "after_prev_dispatch_before_current"
              ? "2026-12-26T09:50:00.000Z"
              : null,
          tms_verified: false,
          attempts: 0,
          last_error_code: null,
        });
        await tx.enqueueOutboxEvent({
          id: "ob-wd",
          tenant_id: "t1",
          conversation_id: "c-wd",
          kind: "tms_operation",
          operation_id: "op-wd",
          message_id: null,
          provider_idempotent: true,
          dispatch_metadata: {},
          status: "pending",
          max_attempts: 3,
          last_error_code: null,
          next_run_at: "2026-12-26T10:00:00.000Z",
        });

        const claim = await tx.claimNextOutboxEvent({
          tenantId: "t1",
          workerId: "w-wd",
          leaseDurationMs: 10_000,
        });
        assert.equal(claim?.id, "ob-wd");
        await tx.createOperationAttempt({
          attemptId: "att-wd",
          startEventId: "ae-wd-start",
          tenantId: "t1",
          operationId: "op-wd",
          outboxId: "ob-wd",
          claim: { workerId: "w-wd", leaseToken: claim!.lease_token },
        });
        if (mode === "after_current_dispatch") {
          await tx.recordAttemptDispatchIntent({
            tenantId: "t1",
            attemptId: "att-wd",
            outboxId: "ob-wd",
            claim: { workerId: "w-wd", leaseToken: claim!.lease_token },
            eventId: "ae-wd-intent",
          });
        }

        if (withdrawal === "STOP") {
          await tx.handleStopForOperations({
            tenantId: "t1",
            conversationId: "c-wd",
            stopSourceEventId: "inb-stop-wd",
            newAuthorizationId: "auth-opt-wd",
            newOperationId: "op-opt-wd",
            newOutboxId: "ob-opt-wd",
            newIdempotencyKey: "k-opt-wd",
            emptyPayloadEncrypted: "enc-empty",
            emptyPayloadHash: "h-empty",
            timelineEventId: "tl-opt-wd",
          });
        } else {
          await tx.handleHumanTakeoverForOperations({
            tenantId: "t1",
            conversationId: "c-wd",
          });
        }

        const op = await tx.getOperation("t1", "op-wd");
        const ob = await tx.getOutboxForOperation("t1", "op-wd");
        const attempts = await tx.listOperationAttempts("t1", "op-wd");
        const events = await tx.listOperationAttemptEvents("t1", "op-wd");

        if (mode === "before_first_dispatch") {
          assert.equal(op?.status, "cancelled");
          assert.equal(ob?.status, "cancelled");
          assert.equal(attempts[0].outcome, "cancelled_before_dispatch");
          assert.ok(attempts[0].completed_at);
          assert.ok(events.some((e) => e.event_type === "ATTEMPT_CANCELLED_BEFORE_DISPATCH"));
        } else if (mode === "after_prev_dispatch_before_current") {
          assert.equal(op?.status, "unknown");
          assert.equal(ob?.status, "unknown");
          assert.equal(op?.suppressed_by_withdrawal, true);
          assert.equal(attempts[0].outcome, "suppressed_before_dispatch");
          assert.ok(attempts[0].completed_at);
          assert.ok(events.some((e) => e.event_type === "ATTEMPT_SUPPRESSED_BEFORE_DISPATCH"));
        } else {
          assert.equal(op?.status, "unknown");
          assert.equal(ob?.status, "unknown");
          assert.equal(op?.suppressed_by_withdrawal, true);
          assert.equal(attempts[0].outcome, "started");
          assert.equal(attempts[0].completed_at, null);
        }
      });
    };

    for (const w of ["STOP", "HUMAN_TAKEOVER"] as const) {
      await runScenario(w, "before_first_dispatch");
      await runScenario(w, "after_prev_dispatch_before_current");
      await runScenario(w, "after_current_dispatch");
    }
  });

  it("transitions TMS operation to blocked on max-attempt dead-letter for pending and expired in_flight events", async () => {
    let clockMs = Date.parse("2026-12-26T10:00:00.000Z");
    const store = new InMemoryConversationStore({ now: () => new Date(clockMs) });

    await store.withTransaction(async (tx) => {
      await tx.createConversation({
        id: "c-max-att",
        tenant_id: "t1",
        ndr_id: "NDR-MA",
        awb: "AWB-MA",
        brand_id: "b1",
        reason_code: "CUSTOMER_NOT_REACHABLE",
        state: "ACTION_PENDING",
        reminder_count: 0,
        reminder_status: "none",
        ai_paused: false,
      });

      // Case 1: pending TMS operation with max_attempts: 0 (exhausted while pending)
      await tx.createOperation({
        id: "op-ma-pending",
        tenant_id: "t1",
        conversation_id: "c-max-att",
        shipment_id: "AWB-MA",
        action: "reattempt",
        idempotency_key: "k-ma-pending",
        request_payload_encrypted: "enc-ma-pending",
        status: "pending",
        disposition: "none",
        suppressed_by_withdrawal: false,
        first_dispatch_intent_at: null,
        tms_verified: false,
        attempts: 0,
        last_error_code: null,
      });
      await tx.enqueueOutboxEvent({
        id: "ob-ma-pending",
        tenant_id: "t1",
        conversation_id: "c-max-att",
        kind: "tms_operation",
        operation_id: "op-ma-pending",
        message_id: null,
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 0,
        last_error_code: null,
        next_run_at: "2026-12-26T10:00:00.000Z",
      });

      assert.equal(
        await tx.claimNextOutboxEvent({
          tenantId: "t1",
          workerId: "w-ma",
          leaseDurationMs: 5_000,
        }),
        null
      );
      const opPend = await tx.getOperation("t1", "op-ma-pending");
      const obPend = await tx.getOutboxForOperation("t1", "op-ma-pending");
      assert.equal(opPend?.status, "blocked");
      assert.equal(opPend?.disposition, "needs_review");
      assert.equal(opPend?.last_error_code, "MAX_ATTEMPTS_EXHAUSTED");
      assert.equal(opPend?.idempotency_key, "k-ma-pending");
      assert.equal(obPend?.status, "dead_letter");
      assert.equal(obPend?.lease_owner, null);
      assert.equal(obPend?.lease_expires_at, null);

      // Eligible for guarded blocked recovery
      const rec = await tx.recoverBlockedOperation({
        tenantId: "t1",
        operationId: "op-ma-pending",
        outboxId: "ob-ma-pending",
      });
      assert.equal(rec.operation.status, "pending");
      assert.equal(rec.outbox.status, "pending");

      // Case 2: expired in_flight TMS operation with max_attempts: 1
      await tx.createOperation({
        id: "op-ma-inflight",
        tenant_id: "t1",
        conversation_id: "c-max-att",
        shipment_id: "AWB-MA",
        action: "prepaid",
        idempotency_key: "k-ma-inflight",
        request_payload_encrypted: "enc-ma-inflight",
        status: "pending",
        disposition: "none",
        suppressed_by_withdrawal: false,
        first_dispatch_intent_at: null,
        tms_verified: false,
        attempts: 0,
        last_error_code: null,
      });
      await tx.enqueueOutboxEvent({
        id: "ob-ma-inflight",
        tenant_id: "t1",
        conversation_id: "c-max-att",
        kind: "tms_operation",
        operation_id: "op-ma-inflight",
        message_id: null,
        provider_idempotent: true,
        dispatch_metadata: {},
        status: "pending",
        max_attempts: 1,
        last_error_code: null,
        next_run_at: "2026-12-26T10:00:00.000Z",
      });
      const firstClaim = await tx.claimNextOutboxEvent({
        tenantId: "t1",
        workerId: "w-ma-1",
        leaseDurationMs: 1_000,
      });
      assert.equal(firstClaim?.id, "ob-ma-inflight");
      // Expire lease so reclaim hits max_attempts
      clockMs = Date.parse("2026-12-26T10:00:05.000Z");
      assert.equal(
        await tx.claimNextOutboxEvent({
          tenantId: "t1",
          workerId: "w-ma-2",
          leaseDurationMs: 5_000,
        }),
        null
      );
      const opInf = await tx.getOperation("t1", "op-ma-inflight");
      const obInf = await tx.getOutboxForOperation("t1", "op-ma-inflight");
      assert.equal(opInf?.status, "blocked");
      assert.equal(opInf?.disposition, "needs_review");
      assert.equal(obInf?.status, "dead_letter");
      assert.equal(obInf?.lease_owner, null);
      assert.equal(obInf?.lease_expires_at, null);
    });
  });
});
