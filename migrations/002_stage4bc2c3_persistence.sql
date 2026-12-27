-- Stage 4B-C2/C3 additive persistence contract alignment.
-- Safe to apply to databases that have already applied 001_initial_schema.sql.

ALTER TABLE operation_attempts
  ADD COLUMN IF NOT EXISTS attempt_number INTEGER;

-- Backfill legacy rows deterministically per tenant/operation, preserving start order.
WITH ranked AS (
  SELECT attempt_id,
         ROW_NUMBER() OVER (
           PARTITION BY tenant_id, operation_id
           ORDER BY started_at ASC, attempt_id ASC
         ) AS rn
  FROM operation_attempts
  WHERE attempt_number IS NULL
)
UPDATE operation_attempts a
SET attempt_number = ranked.rn
FROM ranked
WHERE ranked.attempt_id = a.attempt_id;

ALTER TABLE operation_attempts
  ALTER COLUMN attempt_number SET NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS uq_operation_attempt_number
  ON operation_attempts (tenant_id, operation_id, attempt_number);

CREATE UNIQUE INDEX IF NOT EXISTS uq_operation_attempt_lease
  ON operation_attempts (tenant_id, operation_id, lease_token);

-- Preserve structured attempt evidence without changing the existing event envelope.
ALTER TABLE operation_attempt_events
  ADD COLUMN IF NOT EXISTS http_status INTEGER NULL,
  ADD COLUMN IF NOT EXISTS error_code TEXT NULL;

-- External-result conflicts retain both categorical and transport evidence.
ALTER TABLE external_result_conflicts
  ADD COLUMN IF NOT EXISTS existing_category TEXT NULL,
  ADD COLUMN IF NOT EXISTS conflicting_category TEXT NULL,
  ADD COLUMN IF NOT EXISTS existing_http_status INTEGER NULL,
  ADD COLUMN IF NOT EXISTS conflicting_http_status INTEGER NULL,
  ADD COLUMN IF NOT EXISTS error_code TEXT NOT NULL DEFAULT 'EXTERNAL_RESULT_CONFLICT';

-- Reconciliation worker budget distinguishes claimed runs from actual read-back starts.
ALTER TABLE reconciliation_jobs
  ADD COLUMN IF NOT EXISTS read_attempts_started INTEGER NOT NULL DEFAULT 0;

UPDATE reconciliation_jobs
SET deadline_at = created_at + INTERVAL '24 hours'
WHERE deadline_at IS NULL;

ALTER TABLE reconciliation_jobs
  ALTER COLUMN deadline_at SET NOT NULL;

ALTER TABLE read_back_observations
  ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp();

CREATE INDEX IF NOT EXISTS idx_reconciliation_claimable
  ON reconciliation_jobs (tenant_id, next_run_at, id)
  WHERE status IN ('verification_pending', 'unknown', 'verifying');

CREATE INDEX IF NOT EXISTS idx_reminder_claimable
  ON reminder_jobs (tenant_id, run_at, id)
  WHERE status IN ('pending', 'in_flight');

CREATE INDEX IF NOT EXISTS idx_operation_attempts_operation
  ON operation_attempts (tenant_id, operation_id, attempt_number);

CREATE INDEX IF NOT EXISTS idx_attempt_events_operation
  ON operation_attempt_events (tenant_id, operation_id, created_at, id);

-- One source key per tenant and at most one active reconciliation generation per operation.
CREATE UNIQUE INDEX IF NOT EXISTS uq_reconciliation_source_key
  ON reconciliation_jobs (tenant_id, source_key);

CREATE UNIQUE INDEX IF NOT EXISTS uq_reconciliation_active_operation
  ON reconciliation_jobs (tenant_id, operation_id)
  WHERE status IN ('verification_pending', 'verifying', 'unknown');

ALTER TABLE reconciliation_jobs
  ADD COLUMN IF NOT EXISTS completed_at TIMESTAMPTZ NULL;

CREATE UNIQUE INDEX IF NOT EXISTS uq_reminder_outbox_link
  ON reminder_jobs (tenant_id, outbox_event_id)
  WHERE outbox_event_id IS NOT NULL;


-- Match the in-memory contract: a shipment may receive a fresh opt_out only
-- after the prior opt_out reaches failed/cancelled; active/satisfied states remain unique.
DROP INDEX IF EXISTS uq_opt_out_per_shipment;
CREATE UNIQUE INDEX IF NOT EXISTS uq_opt_out_per_shipment
  ON operations (tenant_id, shipment_id)
  WHERE action = 'opt_out'
    AND status IN ('pending', 'in_flight', 'verifying', 'blocked', 'unknown', 'succeeded', 'skipped');

CREATE UNIQUE INDEX IF NOT EXISTS uq_reminder_job_key_global
  ON reminder_jobs (job_key);

ALTER TABLE operations
  ADD COLUMN IF NOT EXISTS verified_at TIMESTAMPTZ NULL;
