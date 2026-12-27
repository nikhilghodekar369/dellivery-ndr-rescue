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
type GlobalWithPool = typeof globalThis & { [GLOBAL_POOL_KEY]?: Pool };

export function getSharedDbPool(): Pool {
  const g = globalThis as GlobalWithPool;
  if (!g[GLOBAL_POOL_KEY]) {
    g[GLOBAL_POOL_KEY] = createDbPool(resolveDbPoolConfig());
  }
  return g[GLOBAL_POOL_KEY];
}

export async function closeSharedDbPool(): Promise<void> {
  const g = globalThis as GlobalWithPool;
  const pool = g[GLOBAL_POOL_KEY];
  if (pool) {
    delete g[GLOBAL_POOL_KEY];
    await pool.end();
  }
}
