-- Gate 1 hardening: Monotonic lease_token fencing on ndr_poll_runs.
-- Does NOT modify migrations/004_ndr_poll_runs.sql. Additive and idempotent.

ALTER TABLE ndr_poll_runs
  ADD COLUMN IF NOT EXISTS lease_token BIGINT NOT NULL DEFAULT 1;

DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1
    FROM pg_constraint
    WHERE conname = 'ndr_poll_runs_lease_token_check'
      AND conrelid = 'ndr_poll_runs'::regclass
  ) THEN
    ALTER TABLE ndr_poll_runs
      ADD CONSTRAINT ndr_poll_runs_lease_token_check CHECK (lease_token >= 1);
  END IF;
END $$;
