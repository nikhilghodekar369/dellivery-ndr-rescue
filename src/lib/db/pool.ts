/**
 * Stage 4B-A: Singleton PostgreSQL connection pool.
 *
 * Reads configuration from environment variables:
 *   - DATABASE_URL (required)
 *   - PG_POOL_MAX (optional integer, default 10, range 1..100)
 *   - PG_STATEMENT_TIMEOUT_MS (optional integer, default 5000, range 100..60000)
 *
 * Never logs DATABASE_URL or credentials.
 */

import { createHash } from "node:crypto";
import { Pool, type PoolConfig } from "pg";

export interface DbPoolConfig {
  connectionString: string;
  max: number;
  statementTimeoutMs: number;
}

export function resolveDbPoolConfig(
  env: Record<string, string | undefined> = process.env
): DbPoolConfig {
  const connectionString = env.DATABASE_URL?.trim();
  if (!connectionString) {
    throw new Error("DATABASE_URL is required to initialize the PostgreSQL pool");
  }

  const maxRaw = env.PG_POOL_MAX?.trim();
  const max = maxRaw ? Number(maxRaw) : 10;
  if (!Number.isInteger(max) || max < 1 || max > 100) {
    throw new Error("PG_POOL_MAX must be an integer between 1 and 100");
  }

  const timeoutRaw = env.PG_STATEMENT_TIMEOUT_MS?.trim();
  const statementTimeoutMs = timeoutRaw ? Number(timeoutRaw) : 5_000;
  if (!Number.isInteger(statementTimeoutMs) || statementTimeoutMs < 100 || statementTimeoutMs > 60_000) {
    throw new Error("PG_STATEMENT_TIMEOUT_MS must be an integer between 100 and 60000");
  }

  return { connectionString, max, statementTimeoutMs };
}

export function createDbPool(config: DbPoolConfig): Pool {
  const poolConfig: PoolConfig = {
    connectionString: config.connectionString,
    max: config.max,
    statement_timeout: config.statementTimeoutMs,
    idleTimeoutMillis: 30_000,
    connectionTimeoutMillis: 5_000,
  };
  const pool = new Pool(poolConfig);
  pool.on("error", () => {
    // Deliberately avoid logging raw error objects that may contain connection metadata.
  });
  return pool;
}

const GLOBAL_POOL_KEY = Symbol.for("dellivery.ndr.pg.pool");
const GLOBAL_POOL_MAP_KEY = Symbol.for("dellivery.ndr.pg.pools");
type GlobalWithPool = typeof globalThis & {
  [GLOBAL_POOL_KEY]?: Pool;
  [GLOBAL_POOL_MAP_KEY]?: Map<string, Pool>;
};

function poolFingerprint(config: DbPoolConfig): string {
  return createHash("sha256")
    .update(`${config.connectionString}\0${config.max}\0${config.statementTimeoutMs}`)
    .digest("hex");
}

/**
 * Returns a process-shared pool keyed by a SHA-256 fingerprint of its config
 * so identical runtime calls reuse one pool without exposing credentials.
 */
export function getSharedDbPoolForConfig(config: DbPoolConfig): Pool {
  const g = globalThis as GlobalWithPool;
  if (!g[GLOBAL_POOL_MAP_KEY]) {
    g[GLOBAL_POOL_MAP_KEY] = new Map<string, Pool>();
  }
  const key = poolFingerprint(config);
  let pool = g[GLOBAL_POOL_MAP_KEY].get(key);
  if (!pool) {
    pool = createDbPool(config);
    g[GLOBAL_POOL_MAP_KEY].set(key, pool);
  }
  return pool;
}

export function getSharedDbPool(): Pool {
  const g = globalThis as GlobalWithPool;
  if (!g[GLOBAL_POOL_KEY]) {
    g[GLOBAL_POOL_KEY] = getSharedDbPoolForConfig(resolveDbPoolConfig());
  }
  return g[GLOBAL_POOL_KEY];
}

export async function closeSharedDbPool(): Promise<void> {
  const g = globalThis as GlobalWithPool;
  const pools = new Set<Pool>();
  if (g[GLOBAL_POOL_KEY]) {
    pools.add(g[GLOBAL_POOL_KEY]);
    delete g[GLOBAL_POOL_KEY];
  }
  if (g[GLOBAL_POOL_MAP_KEY]) {
    for (const pool of g[GLOBAL_POOL_MAP_KEY].values()) {
      pools.add(pool);
    }
    g[GLOBAL_POOL_MAP_KEY].clear();
  }
  await Promise.all([...pools].map((p) => p.end()));
}
