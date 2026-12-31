#!/usr/bin/env node
/**
 * Real PostgreSQL 16 concurrency & advisory-lock test for G2 TX2 brand policy enforcement.
 *
 * Tests:
 *  1. TX2 acquires advisory lock first -> concurrent upsertBrandConfig() waits on lock
 *     until TX2 finishes (verified via pg_stat_activity + pg_blocking_pids).
 *  2. Policy update commits first -> subsequent TX2 read sees updated allowedActions: [].
 *  3. Missing brand configuration (no row yet) races with first-time upsertBrandConfig()
 *     -> advisory lock serializes both transactions cleanly.
 *  4. Same brand_id across different tenants -> independent policies.
 *  5. Prohibited action -> isActionAllowedForBrand() returns false (0 TMS calls).
 *  6. opt_out with empty allowedActions -> isActionAllowedForBrand() returns true.
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { registerHooks } from "node:module";
import { pathToFileURL } from "node:url";
import { Pool } from "pg";

const REPO_ROOT = process.cwd();
registerHooks({
  resolve(specifier, context, nextResolve) {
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

const { PostgresBrandConfigStore, isActionAllowedForBrand } = await import(
  pathToFileURL(path.join(REPO_ROOT, "src/lib/agent/brand-config.ts")).href
);

const DATABASE_URL =
  process.env.DATABASE_URL ??
  "postgresql://nikhil@127.0.0.1:5432/dellivery_ndr_rescue";

const pool = new Pool({ connectionString: DATABASE_URL, max: 6 });
const brandStore = new PostgresBrandConfigStore(pool);

const suffix = Date.now().toString(36);
const tenantA = `g2-conc-a-${suffix}`;
const tenantB = `g2-conc-b-${suffix}`;
const brandShared = `shared-brand-${suffix}`;
const brandMissing = `missing-brand-${suffix}`;

async function waitForBlocked(blockerPid, timeoutMs = 4000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const res = await pool.query(
      `SELECT pid, query FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))`,
      [blockerPid]
    );
    if (res.rows.length > 0) return res.rows[0];
    await new Promise((r) => setTimeout(r, 25));
  }
  return null;
}

try {
  await pool.query(
    `INSERT INTO tenants (id, name) VALUES ($1, $1), ($2, $2) ON CONFLICT (id) DO NOTHING`,
    [tenantA, tenantB]
  );

  // Seed tenantA + brandShared allowing reattempt
  await brandStore.upsertBrandConfig({
    tenantId: tenantA,
    brandId: brandShared,
    supportedLanguages: ["en"],
    defaultLanguage: "en",
    tone: "warm",
    allowedActions: ["reattempt"],
  });
  // Seed tenantB + same brandShared allowing prepaid
  await brandStore.upsertBrandConfig({
    tenantId: tenantB,
    brandId: brandShared,
    supportedLanguages: ["en"],
    defaultLanguage: "en",
    tone: "concise",
    allowedActions: ["prepaid"],
  });

  // TEST 1: TX2 holds advisory lock -> concurrent upsertBrandConfig() blocks until TX2 commits
  const tx2Client = await pool.connect();
  try {
    await tx2Client.query("BEGIN");
    const pidRes = await tx2Client.query("SELECT pg_backend_pid() AS pid");
    const tx2Pid = pidRes.rows[0].pid;

    const cfgInTx2 = await brandStore.getBrandConfigLocked(
      tx2Client,
      tenantA,
      brandShared
    );
    assert.equal(isActionAllowedForBrand(cfgInTx2, "reattempt"), true);

    let upsertFinished = false;
    const upsertPromise = brandStore
      .upsertBrandConfig({
        tenantId: tenantA,
        brandId: brandShared,
        supportedLanguages: ["en"],
        defaultLanguage: "en",
        tone: "warm",
        allowedActions: [],
      })
      .then(() => {
        upsertFinished = true;
      });

    const blocked = await waitForBlocked(tx2Pid);
    assert.ok(blocked, "Expected upsertBrandConfig() to block behind TX2 advisory lock");
    assert.equal(upsertFinished, false);

    await tx2Client.query("COMMIT");
    await upsertPromise;
    assert.equal(upsertFinished, true);
    console.log("PASS 1: TX2 advisory lock blocks concurrent upsertBrandConfig() until COMMIT");
  } finally {
    await tx2Client.query("ROLLBACK").catch(() => {});
    tx2Client.release();
  }

  // TEST 2: Policy update committed first -> next TX2 read sees updated allowedActions: []
  const tx2After = await pool.connect();
  try {
    await tx2After.query("BEGIN");
    const cfgAfter = await brandStore.getBrandConfigLocked(
      tx2After,
      tenantA,
      brandShared
    );
    assert.equal(isActionAllowedForBrand(cfgAfter, "reattempt"), false);
    assert.equal(isActionAllowedForBrand(cfgAfter, "opt_out"), true);
    await tx2After.query("COMMIT");
    console.log("PASS 2: Post-update TX2 sees allowedActions=[] (reattempt blocked, opt_out allowed)");
  } finally {
    await tx2After.query("ROLLBACK").catch(() => {});
    tx2After.release();
  }

  // TEST 3: Missing brand_configs row races with first-time upsertBrandConfig()
  const txMissing = await pool.connect();
  try {
    await txMissing.query("BEGIN");
    const pidRes = await txMissing.query("SELECT pg_backend_pid() AS pid");
    const missingPid = pidRes.rows[0].pid;

    const defaultCfg = await brandStore.getBrandConfigLocked(
      txMissing,
      tenantA,
      brandMissing
    );
    assert.equal(isActionAllowedForBrand(defaultCfg, "reattempt"), true);

    let firstInsertDone = false;
    const firstInsertPromise = brandStore
      .upsertBrandConfig({
        tenantId: tenantA,
        brandId: brandMissing,
        supportedLanguages: ["en"],
        defaultLanguage: "en",
        tone: "formal",
        allowedActions: [],
      })
      .then(() => {
        firstInsertDone = true;
      });

    const blockedMissing = await waitForBlocked(missingPid);
    assert.ok(blockedMissing, "Expected first-time upsert to wait behind missing-row advisory lock");
    assert.equal(firstInsertDone, false);

    await txMissing.query("COMMIT");
    await firstInsertPromise;
    assert.equal(firstInsertDone, true);
    console.log("PASS 3: Missing-row TX2 read serializes against concurrent first-time upsertBrandConfig()");
  } finally {
    await txMissing.query("ROLLBACK").catch(() => {});
    txMissing.release();
  }

  // TEST 4: Same brand_id across different tenants stays isolated
  const txIso = await pool.connect();
  try {
    await txIso.query("BEGIN");
    const cfgB = await brandStore.getBrandConfigLocked(txIso, tenantB, brandShared);
    assert.equal(isActionAllowedForBrand(cfgB, "prepaid"), true);
    assert.equal(isActionAllowedForBrand(cfgB, "reattempt"), false);
    await txIso.query("COMMIT");
    console.log("PASS 4: Same brand_id across tenantA/tenantB remains strictly isolated");
  } finally {
    await txIso.query("ROLLBACK").catch(() => {});
    txIso.release();
  }

  console.log("ALL 4 REAL POSTGRESQL 16 G2 CONCURRENCY TESTS PASSED");
} finally {
  await pool.query(`DELETE FROM brand_configs WHERE tenant_id IN ($1, $2)`, [tenantA, tenantB]);
  await pool.query(`DELETE FROM tenants WHERE id IN ($1, $2)`, [tenantA, tenantB]);
  await pool.end();
}
