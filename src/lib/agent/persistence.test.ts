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
});
