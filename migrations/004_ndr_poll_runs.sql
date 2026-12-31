-- Gate 1: Durable TMS NDR polling run tracking & single-active-poller lease.
-- Additive and idempotent. Safe to run multiple times.

CREATE TABLE IF NOT EXISTS ndr_poll_runs (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
  mode TEXT NOT NULL CHECK (mode IN ('incremental', 'full_reconciliation')),
  status TEXT NOT NULL CHECK (status IN ('in_progress', 'completed', 'failed', 'needs_review')),
  next_page INTEGER NOT NULL DEFAULT 1 CHECK (next_page >= 1),
  per_page INTEGER NOT NULL DEFAULT 50 CHECK (per_page >= 1 AND per_page <= 200),
  pages_completed INTEGER NOT NULL DEFAULT 0 CHECK (pages_completed >= 0),
  lease_owner TEXT,
  lease_expires_at TIMESTAMPTZ,
  counts_json JSONB NOT NULL DEFAULT '{}'::jsonb,
  last_error_code TEXT,
  started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  completed_at TIMESTAMPTZ,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- Enforce at most one active poll run per tenant to protect the shared 28 req/min TMS budget.
CREATE UNIQUE INDEX IF NOT EXISTS uq_ndr_poll_runs_active_per_tenant
  ON ndr_poll_runs (tenant_id)
  WHERE status = 'in_progress';

CREATE INDEX IF NOT EXISTS idx_ndr_poll_runs_tenant_started
  ON ndr_poll_runs (tenant_id, started_at DESC);
