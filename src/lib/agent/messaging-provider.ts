/**
 * Stage 3D-3B: Provider-independent outbound messaging adapter contract
 * and deterministic `web_chat` reference adapter.
 *
 * Acceptance (`accepted`) only means the provider accepted the request for delivery —
 * it does NOT prove customer delivery or read status.
 */

export type ProviderSendResult =
  | {
      category: "accepted";
      providerName: string;
      providerMessageId: string;
      responseReceivedAt: string;
    }
  | {
      category: "retryable_no_mutation";
      errorCode: string;
      retryAfterMs?: number;
      responseReceivedAt: string;
    }
  | {
      category: "failed_permanent";
      errorCode: string;
      responseReceivedAt: string;
    }
  | {
      category: "unknown";
      errorCode: string;
      responseReceivedAt: string | null;
    };

export interface ProviderSendRequest {
  tenantId: string;
  conversationId: string;
  messageId: string;
  plaintext: string;
  payloadHash: string;
  idempotencyKey?: string | null;
}

export interface MessagingProviderCapabilities {
  readonly providerName: string;
  readonly supportsIdempotency: boolean;
  /** Retention window for provider idempotency keys in milliseconds (null if unsupported). */
  readonly idempotencyRetentionMs: number | null;
}

export interface MessagingProviderAdapter {
  readonly capabilities: MessagingProviderCapabilities;
  sendMessage(req: ProviderSendRequest): Promise<ProviderSendResult>;
}

/** Deterministic provider message ID for the `web_chat` channel. */
export function getWebChatProviderMessageId(internalMessageId: string): string {
  return `webchat:${internalMessageId}`;
}

/**
 * Deterministic `web_chat` adapter.
 *
 * Without an explicitly injected durable idempotency store, advertises
 * `supportsIdempotency: false` so uncertain attempts remain `unknown`
 * rather than being auto-retried after a process restart.
 *
 * Reuses `MessageRecord` as the single durable outbound row (no separate table).
 * Future PostgreSQL implementations MUST enforce uniqueness on
 * `(tenant_id, provider_name, provider_message_id)`.
 */
export function createWebChatProviderAdapter(params?: {
  now?: () => Date;
  onDeliver?: (entry: {
    tenantId: string;
    conversationId: string;
    messageId: string;
    providerMessageId: string;
    plaintext: string;
  }) => Promise<void> | void;
}): MessagingProviderAdapter {
  const now = params?.now ?? (() => new Date());

  return {
    capabilities: {
      providerName: "web_chat",
      supportsIdempotency: false,
      idempotencyRetentionMs: null,
    },
    async sendMessage(req) {
      const providerMessageId = getWebChatProviderMessageId(req.messageId);
      if (params?.onDeliver) {
        await params.onDeliver({
          tenantId: req.tenantId,
          conversationId: req.conversationId,
          messageId: req.messageId,
          providerMessageId,
          plaintext: req.plaintext,
        });
      }
      return {
        category: "accepted",
        providerName: "web_chat",
        providerMessageId,
        responseReceivedAt: now().toISOString(),
      };
    },
  };
}
