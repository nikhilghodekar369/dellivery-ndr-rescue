/**
 * Server-only runtime environment validation for Dellivery NDR Rescue.
 * Never imports client code or logs secret values.
 */

export interface RuntimeEnv {
  databaseUrl: string;
  aeadActiveKeyId: string;
  aeadKeysJson: string;
  tmsBaseUrl: string;
  tmsApiKey: string;
  llmBaseUrl: string | null;
  llmApiKey: string | null;
  llmModel: string | null;
  defaultTenantId: string;
  workerId: string;
  workerPollIntervalMs: number;
  opsApiToken: string | null;
  opsSessionSecret: string | null;
}

function readOptional(name: string): string | null {
  const val = process.env[name]?.trim();
  return val && val.length > 0 ? val : null;
}

function readRequired(name: string): string {
  const val = readOptional(name);
  if (!val) {
    throw new Error(`Missing required environment variable: ${name}`);
  }
  return val;
}

export function loadRuntimeEnv(): RuntimeEnv {
  const pollRaw = process.env.WORKER_POLL_INTERVAL_MS?.trim();
  const workerPollIntervalMs = pollRaw ? Number(pollRaw) : 2000;
  if (!Number.isFinite(workerPollIntervalMs) || workerPollIntervalMs < 200) {
    throw new Error("WORKER_POLL_INTERVAL_MS must be a number >= 200");
  }

  return {
    databaseUrl: readRequired("DATABASE_URL"),
    aeadActiveKeyId:
      readOptional("APP_ACTIVE_KEY_ID") ?? readRequired("AEAD_ACTIVE_KEY_ID"),
    aeadKeysJson:
      readOptional("APP_ENCRYPTION_KEYS") ?? readRequired("AEAD_KEYS_JSON"),
    tmsBaseUrl: readRequired("TMS_BASE_URL"),
    tmsApiKey: readRequired("TMS_API_KEY"),
    llmBaseUrl: readOptional("OPENAI_BASE_URL") ?? readOptional("LLM_BASE_URL"),
    llmApiKey: readOptional("OPENAI_API_KEY") ?? readOptional("LLM_API_KEY"),
    llmModel: readOptional("OPENAI_MODEL") ?? readOptional("LLM_MODEL"),
    defaultTenantId: readOptional("DEFAULT_TENANT_ID") ?? "default",
    workerId: readOptional("WORKER_ID") ?? `worker-${process.pid}`,
    workerPollIntervalMs,
    opsApiToken: readOptional("OPS_API_TOKEN"),
    opsSessionSecret: readOptional("OPS_SESSION_SECRET"),
  };
}
