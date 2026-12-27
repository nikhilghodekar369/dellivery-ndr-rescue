/**
 * Stage 4B-A: Transactional, advisory-locked SQL migration runner.
 *
 * Uses a PostgreSQL session advisory lock to prevent concurrent runners from
 * applying the same migration simultaneously, and executes each SQL file inside
 * its own transaction tracked by `schema_migrations`.
 */

import { readdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import type { Pool } from "pg";

/** Fixed 64-bit advisory lock ID reserved for Dellivery schema migrations. */
const MIGRATION_ADVISORY_LOCK_ID = "841920411001";

export interface MigrationResult {
  applied: string[];
  skipped: string[];
}

export async function runMigrations(
  pool: Pool,
  migrationsDir: string = join(process.cwd(), "migrations")
): Promise<MigrationResult> {
  const client = await pool.connect();
  const applied: string[] = [];
  const skipped: string[] = [];

  try {
    await client.query("SELECT pg_advisory_lock($1::bigint)", [MIGRATION_ADVISORY_LOCK_ID]);

    await client.query(`
      CREATE TABLE IF NOT EXISTS schema_migrations (
        version TEXT PRIMARY KEY,
        applied_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
      );
    `);

    const files = (await readdir(migrationsDir))
      .filter((f) => f.endsWith(".sql"))
      .sort((a, b) => a.localeCompare(b));

    const existing = await client.query<{ version: string }>(
      "SELECT version FROM schema_migrations"
    );
    const appliedSet = new Set(existing.rows.map((r) => r.version));

    for (const file of files) {
      if (appliedSet.has(file)) {
        skipped.push(file);
        continue;
      }

      const sql = await readFile(join(migrationsDir, file), "utf8");
      await client.query("BEGIN");
      try {
        await client.query(sql);
        await client.query(
          "INSERT INTO schema_migrations (version) VALUES ($1)",
          [file]
        );
        await client.query("COMMIT");
        applied.push(file);
      } catch (err) {
        await client.query("ROLLBACK");
        throw new Error(
          `Migration ${file} failed: ${err instanceof Error ? err.message : "unknown error"}`
        );
      }
    }

    return { applied, skipped };
  } finally {
    try {
      await client.query("SELECT pg_advisory_unlock($1::bigint)", [MIGRATION_ADVISORY_LOCK_ID]);
    } catch {
      // Connection closing releases session advisory locks automatically.
    }
    client.release();
  }
}
