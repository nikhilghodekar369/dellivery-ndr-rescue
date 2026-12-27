# Stage 3D-1 — Provider Adapter, Idempotency & Webhook Contract (Corrected)

> **Status:** DESIGN / IMPLEMENTATION CONTRACT. Frozen application baseline `4227d04` (`stage-3c3b-approved`).
> Companion: `stage-3d-messaging-reminder-design.md`.

## 1. Adapter contract

The adapter must expose capabilities as structured guarantees, not booleans that hide retention and scope.

```ts
export type ProviderErrorClass =
  | "retryable_no_mutation"
  | "permanent_no_mutation"
  | "ambiguous"
  | "authentication_or_configuration";

export interface IdempotencyGuarantee {
  supported: boolean;
  scope: "account" | "sender" | "tenant" | "endpoint" | "unknown";
  retentionMs: number | null; // null means provider documents no expiry; never infer infinite retention
  sameKeySamePayloadReturnsOriginalResult: boolean;
  sameKeyDifferentPayloadRejected: boolean;
  coversTimeoutRetry: boolean;
  coversRegionalFailover: boolean | "undocumented";
  providerMessageIdReplay: "original_id" | "lookup_required" | "not_available";
  documentationUrl: string | null;
}

export interface ProviderCapabilities {
  outboundIdempotency: IdempotencyGuarantee;
  statusLookup: {
    supported: boolean;
    authoritativeNegativeLookup: boolean;
    consistency: "strong" | "eventual" | "undocumented" | "unsupported";
    documentationUrl: string | null;
  };
  deliveryReceipts: {
    supported: boolean;
    stableEventId: boolean;
    authenticatedTimestamp: boolean;
    signedRawBody: boolean;
    documentedRetryHorizonMs: number | null;
  };
  readReceipts: { supported: boolean; semantics: string | null };
}

export interface SendMessageInput {
  tenantId: string;
  conversationId: string;
  internalMessageId: string;
  idempotencyKey: string;
  canonicalPayloadHash: string;
  recipientRef: string; // opaque/encrypted handle; never log raw
  text: string;
  language: "en" | "hinglish" | "hi" | "ta";
}

export type SendMessageResult =
  | { status: "accepted"; providerMessageId: string; acceptedAt?: string }
  | { status: "retryable_no_mutation"; errorCode: string; retryAfterMs?: number }
  | { status: "failed_permanent"; errorCode: string }
  | { status: "unknown"; errorCode: string };

export interface ProviderReceipt {
  providerReceiptId: string;
  providerMessageId: string;
  status: "accepted" | "sent" | "delivered" | "read" | "failed" | "undelivered";
  occurredAt?: string;
  providerSequence?: number;
  errorCode?: string;
}

export interface MessagingProviderAdapter {
  readonly providerName: string;
  readonly capabilities: ProviderCapabilities;
  sendMessage(input: SendMessageInput): Promise<SendMessageResult>;
  verifyWebhook(rawBody: Uint8Array, headers: Record<string, string | undefined>): Promise<boolean>;
  parseInboundMessage(rawBody: Uint8Array): Promise<ParsedInboundMessage>;
  parseDeliveryReceipt(rawBody: Uint8Array): Promise<ProviderReceipt>;
  lookupMessageStatus?(providerMessageId: string): Promise<SendMessageResult | ProviderReceipt[]>;
}
```

This is a conceptual contract. Agent must adapt exact TS names to repo conventions, but may not weaken guarantees or silently omit fields.

## 2. Provider idempotency rules

A boolean `supportsOutboundIdempotency` is insufficient. For each concrete adapter, record:

1. Key scope (account/sender/tenant/endpoint).
2. Retention window and when it begins.
3. Whether identical key + identical payload returns the original result/provider ID.
4. Whether same key + different payload is rejected (required for safe reuse).
5. Whether timeouts and connection resets are covered.
6. Whether failover across regions preserves deduplication.
7. Whether the provider can look up a request by key or only by provider message ID.
8. Which HTTP errors are documented no-mutation responses.
9. Link to provider documentation and verification date.

Rules:
- Stable key is derived from internal message ID, scoped by provider/account as documented.
- Canonical payload hash is persisted before dispatch. Every retry must use identical key and identical payload hash.
- If payload changes, create a new internal message only through a new authorized business event; never reuse the old idempotency key.
- Retry only while provider retention is valid and only if timeout retries are covered.
- If retention expires, key reuse is not safe by assumption; move to `unknown`/operator review unless authoritative lookup resolves it.
- `429`/`5xx` do not automatically prove no mutation. Adapter may return `retryable_no_mutation` only when provider documentation guarantees the request was not created.
- Never claim generic exactly-once delivery. At most, claim provider-side duplicate suppression within documented scope/window.

## 3. Web-chat adapter: exact idempotency contract

The initial provider is the application's own DB-backed web-chat channel.

- Use unique constraint `(tenant_id, internal_message_id)` for logical provider message creation.
- Persist a canonical payload hash.
- First insert creates one durable web-chat delivery row and deterministic provider ID `webchat:<internal_message_id>` in the same DB transaction.
- Same key + same hash returns the same provider ID and existing result.
- Same key + different hash raises an integrity conflict; do not mutate/replace body.
- Client receives via polling/SSE/WebSocket but upserts UI by internal message ID; repeated transport frames do not create duplicate chat bubbles.
- Delivery acknowledgement endpoint is authenticated, tenant/conversation-bound, and idempotent. It may set `delivered` only after the client acknowledges the message was received by its app. This is not proof a human saw it.
- `read` is unsupported unless a separate explicit UI read acknowledgement is implemented; do not infer from WebSocket connection or browser focus.
- Status lookup reads the durable row and is authoritative within the app DB.

## 4. Receipt correlation and early callbacks

Receipt handler must never drop a valid receipt merely because the outbound provider ID has not yet been persisted.

1. Authenticate raw webhook bytes.
2. Parse minimal schema and resolve tenant from trusted provider account/configuration.
3. Insert durable inbox event with provider name, receipt ID, payload fingerprint, and encrypted/minimal payload.
4. Uniqueness `(tenant_id, provider_name, provider_receipt_id)`.
5. Same ID/same fingerprint → duplicate no-op, return success.
6. Same ID/different fingerprint → preserve original; create integrity conflict; do not apply new payload.
7. Attempt correlation by `(tenant_id, provider_name, provider_message_id)`.
8. If no message exists yet, mark receipt `unmatched`, enqueue a durable correlation job and return success after durable insert.
9. When outbound TX 3 writes provider ID, trigger correlation of unmatched receipts in a transaction or enqueue an idempotent correlation job.
10. Bounded scanner retries unmatched receipts with trusted clock/backoff. After configured horizon, mark `needs_review`; retain event and audit record.
11. Never correlate by provider ID alone across tenants. Never use AWB, phone number, text or timestamp as a substitute for exact provider message identity.
12. Receipt processing updates delivery projection only; it does not feed the conversation orchestrator.

If provider supplies an idempotency correlation token in the callback, use it only if the provider documents it and the adapter authenticates it. Do not invent such a field.

## 5. Receipt transition rules

Store immutable receipt events. A projection is derived under provider-specific transition rules.

| Current projection | Incoming receipt | Rule |
|---|---|---|
| pending/accepted | sent | advance to sent/accepted projection as provider semantics define |
| accepted/sent | delivered | advance to delivered |
| delivered | read | advance to read only if supported |
| delivered/read | accepted/sent | stale/duplicate; preserve stronger projection |
| delivered/read | failed/undelivered | contradictory; preserve success projection, append conflict and escalate |
| failed/undelivered | delivered | apply only if provider docs permit late delivery and receipt identity/sequence supports it; otherwise conflict/needs review |
| any | same receipt ID + same fingerprint | idempotent no-op |
| any | same receipt ID + different fingerprint | integrity conflict; preserve original event and projection |

Do not order solely by `occurredAt` unless the provider guarantees timestamp semantics. Prefer documented provider sequence/version. Otherwise retain arrival order and flag ambiguous contradictions.

## 6. Webhook security and replay resistance

- `verifyWebhook` receives exact raw bytes (`Uint8Array`), before JSON parse or DB writes.
- Adapter implements provider's documented signature algorithm and canonicalization; do not use a generic guessed HMAC format.
- Validate all signed components, including timestamp/event ID when provider signs them.
- If authenticated timestamp exists, enforce documented freshness tolerance with synchronized server clock.
- Persist event IDs for at least the provider's documented retry/redelivery horizon. A short in-memory cache is not sufficient.
- If provider has no authenticated timestamp or stable event ID, document that replay protection is limited; durable dedupe still prevents repeated side effects where canonical IDs exist.
- Reject invalid signature/auth with 401/403 and zero inbox writes.
- Enforce POST-only (where applicable), content type, body size, schema, rate limits and safe logs.
- Resolve tenant from trusted provider account credentials/endpoint configuration, not untrusted payload tenant ID.
- Cross-tenant provider ID collision must not mutate any record outside resolved tenant.

### Web chat is not an external webhook

Web-chat inbound messages use authenticated application sessions, CSRF/origin protections as appropriate, per-session/user rate limiting, server-side conversation ownership checks and a durable client-message idempotency key. Do not claim a provider webhook signature exists for this channel.

## 7. Twilio-specific note (future adapter only)

Twilio's official documentation describes asynchronous status callbacks and notes that callbacks may arrive out of order; it also documents statuses such as queued, sent, delivered, undelivered/failed and read for supporting channels. Therefore a Twilio adapter must preserve raw status events and apply monotonic/provider-specific projection rules, not assume callback arrival order. Do not claim Twilio outbound idempotency unless a specific supported API contract is verified; this packet does not assert that guarantee.

Official references:
- Twilio outbound status callbacks: https://www.twilio.com/docs/messaging/guides/outbound-message-status-in-status-callbacks
- Twilio callback tracking and out-of-order delivery note: https://www.twilio.com/docs/messaging/guides/track-outbound-message-status
- Twilio messaging webhooks: https://www.twilio.com/docs/usage/webhooks/messaging-webhooks

## 8. Parsed inbound message contract

Inbound customer message parsing must return:

- provider name, provider message ID, provider conversation ID;
- authenticated/resolved tenant ID from server-side context (not trusted payload);
- stable provider event/message ID for dedupe;
- text payload (encrypted at rest; not logged);
- provider timestamp and sequence only if documented;
- canonical payload fingerprint.

After durable inbox acceptance, cancel eligible reminders immediately before LLM extraction. Preserve existing orchestrator ordering and STOP behaviour.
