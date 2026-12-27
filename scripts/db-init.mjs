#!/usr/bin/env node
/**
 * Reproducible, safe-by-default PostgreSQL initialization CLI.
 *
 * Usage:
 *   node scripts/db-init.mjs --dry-run
 *   node scripts/db-init.mjs --migrate --confirm-db=dellivery_ndr_rescue
 *   node scripts/db-init.mjs --seed-tenant --confirm-db=dellivery_ndr_rescue
 *   node scripts/db-init.mjs --verify --confirm-db=dellivery_ndr_rescue
 *   node scripts/db-init.mjs --all --confirm-db=dellivery_ndr_rescue
 *
 * Safety rules:
 * - Defaults to `--dry-run` (zero DB connections or mutations).
 * - Never prints DATABASE_URL or credentials.
 * - Requires `--confirm-db=<dbName>` matching DATABASE_URL's target DB for any connection.
 * - Refuses non-local hosts unless `--allow-remote` is explicitly passed.
 * - Re-uses the repository's advisory-locked transactional migration runner (`runMigrations`).
 * - Runs migrations TWICE in `--migrate` / `--all` to verify idempotency.
 */

import fs from "node:fs";
import path from "node:path";
import { registerHooks } from "node:module";
import { pathToFileURL } from "node:url";

const REPO_ROOT = process.cwd();

registerHooks({
  resolve(specifier, context, nextResolve) {
    if (specifier.startsWith("@/")) {
      const target = path.join(REPO_ROOT, "src", specifier.slice(2));
      const candidate = fs.existsSync(target + ".ts") ? target + ".ts" : target;
      return nextResolve(pathToFileURL(candidate).href, context);
    }
    if (
      (specifier.startsWith("./") || specifier.startsWith("../")) &&
      context.parentURL?.endsWith(".ts") &&
      !path.extname(specifier)
    ) {
      const base = path.resolve(
        path.dirname(new URL(context.parentURL).pathname),
        specifier
      );
      if (fs.existsSync(base + ".ts")) {
        return nextResolve(pathToFileURL(base + ".ts").href, context);
      }
    }
    return nextResolve(specifier, context);
  },
});

const args = process.argv.slice(2);
const hasFlag = (f) => args.includes(f);
const getArgValue = (prefix) => {
  const hit = args.find((a) => a.startsWith(prefix));
  return hit ? hit.slice(prefix.length).trim() : null;
};

const runMigrate = hasFlag("--migrate") || hasFlag("--all");
const runSeed = hasFlag("--seed-tenant") || hasFlag("--all");
const runVerify = hasFlag("--verify") || hasFlag("--all");
const isDryRun = hasFlag("--dry-run") || (!runMigrate && !runSeed && !runVerify);
const confirmDb = getArgValue("--confirm-db=");
const allowRemote = hasFlag("--allow-remote");
const tenantId = (
  getArgValue("--tenant-id=") ||
  process.env.DEFAULT_TENANT_ID ||
  "default"
).trim();
const tenantName = (
  getArgValue("--tenant-name=") ||
  "Dellivery Sandbox Tenant"
).trim();

const EXPECTED_TABLES = [
  "tenants",
  "provider_account_bindings",
  "conversations",
  "inbox_events",
  "messages",
  "inbox_event_messages",
  "message_integrity_conflicts",
  "message_integrity_conflict_audits",
  "outbound_provider_attempts",
  "delivery_receipts",
  "delivery_receipt_conflicts",
  "pending_confirmations",
  "refusal_evidence",
  "serviceability_checks",
  "action_authorizations",
  "operations",
  "outbox_events",
  "operation_attempts",
  "operation_attempt_events",
  "external_results",
  "external_result_conflicts",
  "external_result_conflict_resolutions",
  "reconciliation_jobs",
  "read_back_observations",
  "reminder_jobs",
  "timeline_events",
  "brand_configs",
];

function parseTargetDb(databaseUrl) {
  const parsed = new URL(databaseUrl);
  const dbName = parsed.pathname.replace(/^\/+/, "");
  const isLocal =
    parsed.hostname === "127.0.0.1" ||
    parsed.hostname === "localhost" ||
    parsed.hostname === "::1";
  return { host: parsed.hostname, port: parsed.port || "5432", dbName, isLocal };
}

function listMigrationFiles() {
  const dir = path.join(REPO_ROOT, "migrations");
  return fs
    .readdirSync(dir)
    .filter((f) => f.endsWith(".sql"))
    .sort((a, b) => a.localeCompare(b));
}

async function main() {
  const migrations = listMigrationFiles();
  const plan = {
    mode: isDryRun ? "dry-run" : "execute",
    actions: [
      ...(runMigrate ? ["migrate (x2 idempotency check)"] : []),
      ...(runSeed ? [`seed-tenant (id=${tenantId})`] : []),
      ...(runVerify ? ["verify (schema_migrations, tables, indexes, tenant)"] : []),
    ],
    migrations,
    expectedTableCount: EXPECTED_TABLES.length,
    defaultTenantId: tenantId,
    databaseUrlConfigured: Boolean(process.env.DATABASE_URL?.trim()),
    recommendedCreateCommand:
      "createdb -h 127.0.0.1 -p 5432 dellivery_ndr_rescue",
  };

  if (isDryRun) {
    console.log(JSON.stringify({ ok: true, dryRun: true, plan }, null, 2));
    return;
  }

  const databaseUrl = process.env.DATABASE_URL?.trim();
  if (!databaseUrl) {
    console.error("DATABASE_URL is required (never pass credentials via CLI flags).");
    process.exit(1);
  }

  const target = parseTargetDb(databaseUrl);
  if (!target.dbName) {
    console.error("DATABASE_URL must specify a target database name.");
    process.exit(1);
  }
  if (!target.isLocal && !allowRemote) {
    console.error(
      `Refusing to run against non-local host (${target.host}) without --allow-remote.`
    );
    process.exit(1);
  }
  if (confirmDb !== target.dbName) {
    console.error(
      `Safety stop: pass --confirm-db=${target.dbName} to confirm the target database.`
    );
    process.exit(1);
  }
  if (!/^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/.test(tenantId)) {
    console.error("Invalid tenant ID format.");
    process.exit(1);
  }

  const { createDbPool } = await import(
    pathToFileURL(path.join(REPO_ROOT, "src/lib/db/pool.ts")).href
  );
  const { runMigrations } = await import(
    pathToFileURL(path.join(REPO_ROOT, "src/lib/db/migrate.ts")).href
  );

  const pool = createDbPool({
    connectionString: databaseUrl,
    max: 2,
    statementTimeoutMs: 15_000,
  });

  try {
    console.log(
      JSON.stringify({
        event: "db_init_start",
        targetDb: target.dbName,
        host: target.host,
        port: target.port,
      })
    );

    if (runMigrate) {
      const first = await runMigrations(pool);
      const second = await runMigrations(pool);
      if (second.applied.length > 0) {
        throw new Error("Migration idempotency check failed on second run.");
      }
      console.log(JSON.stringify({ event: "migrations_verified", first, second }));
    }

    if (runSeed) {
      await pool.query(
        `INSERT INTO tenants (id, name, status)
         VALUES ($1, $2, 'active')
         ON CONFLICT (id) DO NOTHING`,
        [tenantId, tenantName]
      );
      const check = await pool.query(
        `SELECT id, status FROM tenants WHERE id = $1`,
        [tenantId]
      );
      if (check.rows.length !== 1 || check.rows[0].status !== "active") {
        throw new Error(`Tenant '${tenantId}' is missing or not active.`);
      }
      console.log(
        JSON.stringify({
          event: "tenant_seeded",
          tenantId: check.rows[0].id,
          status: check.rows[0].status,
        })
      );
    }

    if (runVerify) {
      const migRes = await pool.query(
        `SELECT version FROM schema_migrations ORDER BY version`
      );
      const tblRes = await pool.query(
        `SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'`
      );
      const tableSet = new Set(tblRes.rows.map((r) => r.table_name));
      const missingTables = EXPECTED_TABLES.filter((t) => !tableSet.has(t));

      const colRes = await pool.query(
        `SELECT column_name FROM information_schema.columns
         WHERE table_schema = 'public' AND table_name = 'serviceability_checks' AND column_name = 'source_version'`
      );
      const hasSourceVersion = colRes.rows.length === 1;

      const idxRes = await pool.query(
        `SELECT COUNT(*)::int AS cnt FROM pg_indexes WHERE schemaname = 'public'`
      );
      const tenantRes = await pool.query(
        `SELECT id, status FROM tenants WHERE id = $1`,
        [tenantId]
      );

      const ok =
        missingTables.length === 0 &&
        hasSourceVersion &&
        migrations.every((m) => migRes.rows.some((r) => r.version === m)) &&
        tenantRes.rows.length === 1 &&
        tenantRes.rows[0].status === "active";

      console.log(
        JSON.stringify({
          event: "db_verify",
          ok,
          appliedMigrations: migRes.rows.map((r) => r.version),
          publicTables: tblRes.rows.length,
          missingTables,
          hasServiceabilitySourceVersion: hasSourceVersion,
          indexCount: idxRes.rows[0].cnt,
          tenantActive: tenantRes.rows[0]?.status === "active",
        })
      );
      if (!ok) process.exitCode = 1;
    }
  } finally {
    await pool.end();
  }
}

main().catch((err) => {
  console.error(
    JSON.stringify({
      event: "db_init_error",
      errorName: err instanceof Error ? err.name : "UnknownError",
    })
  );
  process.exit(1);
});
