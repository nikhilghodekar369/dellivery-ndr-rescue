/**
 * Server-only composition root wiring PostgreSQL persistence, AEAD encryption,
 * TMS client, and ConversationOrchestrator.
 *
 * Uses PostgresConversationStore exclusively — never store.memory.ts.
 */

import type { Pool } from "pg";
import {
  closeSharedDbPool,
  getSharedDbPoolForConfig,
  resolveDbPoolConfig,
} from "../db/pool";
import {
  decryptAead,
  encryptAead,
  loadAeadKeyringFromEnv,
  type AeadKeyring,
} from "../crypto/aead";
import {
  PostgresConversationStore,
  type DecryptInboxPayloadInput,
} from "../agent/store.postgres";
import { TmsClient } from "../tms/client";
import { loadRuntimeEnv, type RuntimeEnv } from "./env";

export interface RuntimeServices {
  env: RuntimeEnv;
  pool: Pool;
  keyring: AeadKeyring;
  store: PostgresConversationStore;
  tms: TmsClient;
  /** Worker-scoped TMS client with `maxRetries: 0` so durable execution owns retries. */
  tmsWorkerClient: TmsClient;
  encryptInboxPayload: (
    tenantId: string,
    inboxEventId: string,
    plaintext: string
  ) => string;
  encryptMessageText: (
    tenantId: string,
    messageId: string,
    plaintext: string
  ) => string;
  decryptMessageText: (
    tenantId: string,
    messageId: string,
    ciphertext: string
  ) => string;
  encryptOperationPayload: (
    tenantId: string,
    authorizationId: string,
    plaintext: string
  ) => string;
  decryptOperationPayload: (
    tenantId: string,
    authorizationId: string,
    ciphertext: string
  ) => string;
  decryptInboxPayload: (input: DecryptInboxPayloadInput) => string;
  close: () => Promise<void>;
}

export interface CreateRuntimeOverrides {
  env?: RuntimeEnv;
  pool?: Pool;
  keyring?: AeadKeyring;
  tms?: TmsClient;
  tmsWorkerClient?: TmsClient;
}

export function createRuntimeServices(
  overrides?: CreateRuntimeOverrides
): RuntimeServices {
  const env = overrides?.env ?? loadRuntimeEnv();
  const keyring =
    overrides?.keyring ??
    loadAeadKeyringFromEnv({
      APP_ACTIVE_KEY_ID: env.aeadActiveKeyId,
      APP_ENCRYPTION_KEYS: env.aeadKeysJson,
    });
  const poolConfig = (() => {
    const base = resolveDbPoolConfig({
      DATABASE_URL: env.databaseUrl,
      PG_POOL_MAX: process.env.PG_POOL_MAX,
      PG_STATEMENT_TIMEOUT_MS: process.env.PG_STATEMENT_TIMEOUT_MS,
    });
    return {
      ...base,
      statementTimeoutMs: process.env.PG_STATEMENT_TIMEOUT_MS
        ? base.statementTimeoutMs
        : 10_000,
    };
  })();
  const pool = overrides?.pool ?? getSharedDbPoolForConfig(poolConfig);
  const ownsPool = false;

  const decryptInboxPayload = (input: DecryptInboxPayloadInput): string =>
    decryptAead(
      input.ciphertext,
      {
        tenantId: input.tenantId,
        table: input.table,
        column: input.column,
        recordId: input.recordId,
      },
      keyring
    );

  const encryptInboxPayload = (
    tenantId: string,
    inboxEventId: string,
    plaintext: string
  ): string =>
    encryptAead(
      plaintext,
      {
        tenantId,
        table: "inbox_events",
        column: "event_payload_encrypted",
        recordId: inboxEventId,
      },
      keyring
    );

  const encryptMessageText = (
    tenantId: string,
    messageId: string,
    plaintext: string
  ): string =>
    encryptAead(
      plaintext,
      {
        tenantId,
        table: "messages",
        column: "raw_text_encrypted",
        recordId: messageId,
      },
      keyring
    );

  const decryptMessageText = (
    tenantId: string,
    messageId: string,
    ciphertext: string
  ): string =>
    decryptAead(
      ciphertext,
      {
        tenantId,
        table: "messages",
        column: "raw_text_encrypted",
        recordId: messageId,
      },
      keyring
    );

  const encryptOperationPayload = (
    tenantId: string,
    authorizationId: string,
    plaintext: string
  ): string =>
    encryptAead(
      plaintext,
      {
        tenantId,
        table: "operations",
        column: "request_payload_encrypted",
        recordId: authorizationId,
      },
      keyring
    );

  const decryptOperationPayload = (
    tenantId: string,
    authorizationId: string,
    ciphertext: string
  ): string =>
    decryptAead(
      ciphertext,
      {
        tenantId,
        table: "operations",
        column: "request_payload_encrypted",
        recordId: authorizationId,
      },
      keyring
    );

  const store = new PostgresConversationStore(pool, {
    decryptPayload: decryptInboxPayload,
  });

  const tms =
    overrides?.tms ??
    new TmsClient({
      baseUrl: env.tmsBaseUrl,
      apiKey: env.tmsApiKey,
    });

  const tmsWorkerClient =
    overrides?.tmsWorkerClient ??
    new TmsClient({
      baseUrl: env.tmsBaseUrl,
      apiKey: env.tmsApiKey,
      maxRetries: 0,
    });

  return {
    env,
    pool,
    keyring,
    store,
    tms,
    tmsWorkerClient,
    encryptInboxPayload,
    encryptMessageText,
    decryptMessageText,
    encryptOperationPayload,
    decryptOperationPayload,
    decryptInboxPayload,
    close: async () => {
      if (ownsPool) {
        await pool.end();
      }
    },
  };
}

/** Graceful process shutdown hook for the shared runtime PostgreSQL pool. */
export async function closeRuntimePool(): Promise<void> {
  await closeSharedDbPool();
}
