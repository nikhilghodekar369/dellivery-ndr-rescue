-- Stage 4B-A: Initial PostgreSQL Schema for Dellivery NDR Rescue
--
-- Global lock order (Rev 4 — immutable):
--   1. provider_account_binding
--   2. conversation
--   3. operation
--   4. authorization
--   5. outbox
--   6. message
--   7. reminder
--   8. confirmation
--   9. inbox
--
-- Note: Tenants MUST be explicitly provisioned into `tenants`.
-- Never auto-create tenants from untrusted webhook payloads.

CREATE TABLE IF NOT EXISTS tenants (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'disabled')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  disabled_at TIMESTAMPTZ NULL
);

CREATE TABLE IF NOT EXISTS provider_account_bindings (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
  provider_name TEXT NOT NULL CHECK (provider_name ~ '^[a-z0-9][a-z0-9_-]{0,63}$'),
  provider_account_id TEXT NOT NULL CHECK (provider_account_id ~ '^[a-z0-9][a-z0-9_-]{0,63}$'),
  active BOOLEAN NOT NULL DEFAULT TRUE,
  webhook_secrets_encrypted JSONB NOT NULL,
  disabled_by TEXT NULL,
  disabled_at TIMESTAMPTZ NULL,
  last_rotated_by TEXT NULL,
  last_rotated_at TIMESTAMPTZ NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  UNIQUE (tenant_id, id),
  UNIQUE (provider_name, provider_account_id)
);

CREATE TABLE IF NOT EXISTS conversations (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
  ndr_id TEXT NOT NULL,
  awb TEXT NOT NULL,
  brand_id TEXT NOT NULL,
  reason_code TEXT NOT NULL,
  state TEXT NOT NULL,
  previous_state TEXT NULL,
  reminder_count INTEGER NOT NULL DEFAULT 0 CHECK (reminder_count >= 0 AND reminder_count <= 1),
  reminder_status TEXT NOT NULL DEFAULT 'none',
  ai_paused BOOLEAN NOT NULL DEFAULT FALSE,
  version INTEGER NOT NULL DEFAULT 1 CHECK (version >= 1),
  last_processed_provider_sequence BIGINT NULL,
  last_processed_received_at TIMESTAMPTZ NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  UNIQUE (tenant_id, id),
  UNIQUE (tenant_id, ndr_id)
);
CREATE INDEX IF NOT EXISTS idx_conversations_tenant_awb ON conversations (tenant_id, awb);
CREATE INDEX IF NOT EXISTS idx_conversations_tenant_state ON conversations (tenant_id, state);

CREATE TABLE IF NOT EXISTS inbox_events (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
  conversation_id TEXT NULL,
  source TEXT NOT NULL CHECK (source IN ('tms_webhook', 'tms_poll', 'customer_channel')),
  event_type TEXT NOT NULL CHECK (event_type IN ('ndr_event', 'customer_message', 'delivery_receipt')),
  canonical_event_id TEXT NOT NULL,
  provider_name TEXT NULL CHECK (provider_name IS NULL OR provider_name ~ '^[a-z0-9][a-z0-9_-]{0,63}$'),
  provider_account_id TEXT NULL CHECK (provider_account_id IS NULL OR provider_account_id ~ '^[a-z0-9][a-z0-9_-]{0,63}$'),
  payload_hash TEXT NOT NULL,
  event_payload_encrypted TEXT NOT NULL,
  provider_timestamp TIMESTAMPTZ NULL,
  provider_sequence BIGINT NULL,
  received_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  processed_at TIMESTAMPTZ NULL,
  processing_status TEXT NOT NULL DEFAULT 'received',
  processing_owner TEXT NULL,
  processing_token INTEGER NOT NULL DEFAULT 0,
  processing_lease_expires_at TIMESTAMPTZ NULL,
  processing_attempts INTEGER NOT NULL DEFAULT 0,
  max_processing_attempts INTEGER NOT NULL DEFAULT 3,
  last_error_code TEXT NULL,
  next_retry_at TIMESTAMPTZ NULL,
  UNIQUE (tenant_id, id),
  FOREIGN KEY (tenant_id, conversation_id) REFERENCES conversations(tenant_id, id) ON DELETE RESTRICT
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_inbox_events_v2
  ON inbox_events (tenant_id, provider_name, provider_account_id, event_type, canonical_event_id)
  WHERE provider_account_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS uq_inbox_events_legacy
  ON inbox_events (tenant_id, event_type, canonical_event_id)
  WHERE provider_account_id IS NULL;

CREATE TABLE IF NOT EXISTS messages (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
  conversation_id TEXT NOT NULL,
  direction TEXT NOT NULL CHECK (direction IN ('inbound', 'outbound')),
  provider_name TEXT NULL CHECK (provider_name IS NULL OR provider_name ~ '^[a-z0-9][a-z0-9_-]{0,63}$'),
  provider_account_id TEXT NULL CHECK (provider_account_id IS NULL OR provider_account_id ~ '^[a-z0-9][a-z0-9_-]{0,63}$'),
  provider_conversation_id TEXT NULL,
  provider_message_id TEXT NULL,
  raw_text_encrypted TEXT NOT NULL,
  language TEXT NULL,
  delivery_status TEXT NULL,
  dispatch_authorized_at TIMESTAMPTZ NULL,
  accepted_at TIMESTAMPTZ NULL,
  delivered_at TIMESTAMPTZ NULL,
  read_at TIMESTAMPTZ NULL,
  suppressed_by_control BOOLEAN NOT NULL DEFAULT FALSE,
  last_error_code TEXT NULL,
  version INTEGER NOT NULL DEFAULT 1 CHECK (version >= 1),
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  UNIQUE (tenant_id, id),
  FOREIGN KEY (tenant_id, conversation_id) REFERENCES conversations(tenant_id, id) ON DELETE RESTRICT,
  CHECK (direction = 'outbound' OR provider_message_id IS NOT NULL)
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_messages_provider_v2
  ON messages (tenant_id, provider_name, provider_account_id, provider_message_id)
  WHERE provider_message_id IS NOT NULL AND provider_account_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS inbox_event_messages (
  inbox_event_id TEXT PRIMARY KEY REFERENCES inbox_events(id) ON DELETE RESTRICT,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
  message_id TEXT NOT NULL UNIQUE,
  FOREIGN KEY (tenant_id, inbox_event_id) REFERENCES inbox_events(tenant_id, id) ON DELETE RESTRICT,
  FOREIGN KEY (tenant_id, message_id) REFERENCES messages(tenant_id, id) ON DELETE RESTRICT
);

CREATE TABLE IF NOT EXISTS message_integrity_conflicts (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
  provider_name TEXT NOT NULL,
  provider_account_id TEXT NOT NULL,
  event_type TEXT NOT NULL,
  canonical_event_id TEXT NOT NULL,
  original_inbox_event_id TEXT NOT NULL,
  conflicting_event_id TEXT NOT NULL,
  original_fingerprint TEXT NOT NULL,
  conflicting_fingerprint TEXT NOT NULL,
  conflicting_payload_encrypted TEXT NULL,
  detected_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  resolution_status TEXT NOT NULL DEFAULT 'unresolved' CHECK (resolution_status IN ('unresolved', 'resolved_keep_original', 'resolved_escalated')),
  resolved_by TEXT NULL,
  resolved_at TIMESTAMPTZ NULL,
  resolution_note TEXT NULL,
  UNIQUE (tenant_id, id),
  UNIQUE (tenant_id, provider_name, provider_account_id, event_type, canonical_event_id, conflicting_fingerprint),
  FOREIGN KEY (tenant_id, original_inbox_event_id) REFERENCES inbox_events(tenant_id, id) ON DELETE RESTRICT
);

CREATE TABLE IF NOT EXISTS message_integrity_conflict_audits (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
  conflict_id TEXT NOT NULL,
  operator_id TEXT NOT NULL,
  resolution_status TEXT NOT NULL CHECK (resolution_status IN ('resolved_keep_original', 'resolved_escalated')),
  resolved_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  resolution_note TEXT NOT NULL,
  FOREIGN KEY (tenant_id, conflict_id) REFERENCES message_integrity_conflicts(tenant_id, id) ON DELETE RESTRICT
);

CREATE TABLE IF NOT EXISTS outbound_provider_attempts (
  attempt_id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
  conversation_id TEXT NOT NULL,
  message_id TEXT NOT NULL,
  outbox_id TEXT NOT NULL,
  attempt_number INTEGER NOT NULL CHECK (attempt_number >= 1),
  lease_owner TEXT NOT NULL,
  lease_token INTEGER NOT NULL,
  payload_hash TEXT NOT NULL,
  dispatch_authorized_at TIMESTAMPTZ NOT NULL,
  result_category TEXT NOT NULL CHECK (result_category IN ('started_authorized', 'accepted', 'retryable_no_mutation', 'failed_permanent', 'unknown')),
  provider_name TEXT NOT NULL,
  provider_account_id TEXT NULL,
  provider_message_id TEXT NULL,
  safe_error_code TEXT NULL,
  response_received_at TIMESTAMPTZ NULL,
  reconciled_at TIMESTAMPTZ NULL,
  provider_supports_idempotency BOOLEAN NULL,
  idempotency_key TEXT NULL,
  idempotency_retention_expires_at TIMESTAMPTZ NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  UNIQUE (tenant_id, message_id, attempt_number),
  FOREIGN KEY (tenant_id, conversation_id) REFERENCES conversations(tenant_id, id) ON DELETE RESTRICT,
  FOREIGN KEY (tenant_id, message_id) REFERENCES messages(tenant_id, id) ON DELETE RESTRICT
);

CREATE TABLE IF NOT EXISTS delivery_receipts (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
  provider_name TEXT NOT NULL,
  provider_account_id TEXT NULL,
  provider_receipt_id TEXT NOT NULL,
  provider_message_id TEXT NOT NULL,
  message_id TEXT NULL,
  status TEXT NOT NULL CHECK (status IN ('accepted', 'delivered', 'read', 'failed')),
  failed_semantics TEXT NULL CHECK (failed_semantics IS NULL OR failed_semantics IN ('definitive_delivery_failure', 'contradictory_or_ambiguous')),
  payload_fingerprint TEXT NOT NULL,
  correlation_state TEXT NOT NULL CHECK (correlation_state IN ('matched', 'unmatched', 'conflict')),
  occurred_at TIMESTAMPTZ NULL,
  safe_error_code TEXT NULL,
  received_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  FOREIGN KEY (tenant_id, message_id) REFERENCES messages(tenant_id, id) ON DELETE RESTRICT
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_delivery_receipts_v2
  ON delivery_receipts (tenant_id, provider_name, provider_account_id, provider_receipt_id)
  WHERE provider_account_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS delivery_receipt_conflicts (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
  provider_name TEXT NOT NULL,
  provider_account_id TEXT NULL,
  provider_receipt_id TEXT NOT NULL,
  original_fingerprint TEXT NOT NULL,
  conflicting_fingerprint TEXT NOT NULL,
  received_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS pending_confirmations (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
  conversation_id TEXT NOT NULL,
  generation INTEGER NOT NULL CHECK (generation >= 1),
  action TEXT NOT NULL,
  question_text TEXT NOT NULL,
  entities JSONB NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('active', 'confirmed', 'invalidated', 'expired')),
  expires_at TIMESTAMPTZ NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  UNIQUE (tenant_id, id),
  FOREIGN KEY (tenant_id, conversation_id) REFERENCES conversations(tenant_id, id) ON DELETE RESTRICT
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_active_confirmation_per_conversation
  ON pending_confirmations (tenant_id, conversation_id)
  WHERE status = 'active';

CREATE TABLE IF NOT EXISTS refusal_evidence (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
  conversation_id TEXT NOT NULL,
  confirmation_generation INTEGER NOT NULL,
  source_inbox_event_id TEXT NOT NULL,
  validation_rule_id TEXT NOT NULL,
  explicit_refusal BOOLEAN NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('valid', 'invalidated')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  FOREIGN KEY (tenant_id, conversation_id) REFERENCES conversations(tenant_id, id) ON DELETE RESTRICT,
  FOREIGN KEY (tenant_id, source_inbox_event_id) REFERENCES inbox_events(tenant_id, id) ON DELETE RESTRICT,
  CHECK (status <> 'valid' OR explicit_refusal = TRUE)
);

CREATE TABLE IF NOT EXISTS serviceability_checks (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
  conversation_id TEXT NOT NULL,
  shipment_id TEXT NOT NULL,
  pincode TEXT NOT NULL CHECK (pincode ~ '^[0-9]{6}$'),
  serviceable BOOLEAN NOT NULL,
  checked_at TIMESTAMPTZ NOT NULL,
  expires_at TIMESTAMPTZ NOT NULL,
  FOREIGN KEY (tenant_id, conversation_id) REFERENCES conversations(tenant_id, id) ON DELETE RESTRICT
);

CREATE TABLE IF NOT EXISTS action_authorizations (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
  conversation_id TEXT NOT NULL,
  ndr_id TEXT NOT NULL,
  shipment_id TEXT NOT NULL,
  action TEXT NOT NULL,
  status TEXT NOT NULL,
  confirmation_id TEXT NULL,
  confirmation_generation INTEGER NULL,
  refusal_evidence_id TEXT NULL,
  serviceability_check_id TEXT NULL,
  source_event_id TEXT NULL,
  initiated_by TEXT NOT NULL,
  canonical_schema_version TEXT NOT NULL,
  normalized_payload_hash TEXT NOT NULL,
  conversation_version INTEGER NOT NULL,
  expires_at TIMESTAMPTZ NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  UNIQUE (tenant_id, id),
  FOREIGN KEY (tenant_id, conversation_id) REFERENCES conversations(tenant_id, id) ON DELETE RESTRICT
);

CREATE TABLE IF NOT EXISTS operations (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
  conversation_id TEXT NOT NULL,
  shipment_id TEXT NOT NULL,
  action TEXT NOT NULL,
  authorization_id TEXT NULL,
  idempotency_key TEXT NOT NULL,
  canonical_schema_version TEXT NULL,
  normalized_payload_hash TEXT NULL,
  request_payload_encrypted TEXT NOT NULL,
  request_payload_hash TEXT NULL,
  status TEXT NOT NULL,
  disposition TEXT NOT NULL DEFAULT 'none',
  suppressed_by_withdrawal BOOLEAN NOT NULL DEFAULT FALSE,
  first_dispatch_intent_at TIMESTAMPTZ NULL,
  verification_status TEXT NOT NULL DEFAULT 'unverified',
  tms_verified BOOLEAN NOT NULL DEFAULT FALSE,
  attempts INTEGER NOT NULL DEFAULT 0,
  last_error_code TEXT NULL,
  next_action_at TIMESTAMPTZ NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  UNIQUE (tenant_id, id),
  UNIQUE (tenant_id, idempotency_key),
  FOREIGN KEY (tenant_id, conversation_id) REFERENCES conversations(tenant_id, id) ON DELETE RESTRICT,
  FOREIGN KEY (tenant_id, authorization_id) REFERENCES action_authorizations(tenant_id, id) ON DELETE RESTRICT
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_opt_out_per_shipment
  ON operations (tenant_id, shipment_id)
  WHERE action = 'opt_out';

CREATE TABLE IF NOT EXISTS outbox_events (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
  conversation_id TEXT NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('tms_operation', 'outbound_message')),
  operation_id TEXT NULL,
  message_id TEXT NULL,
  provider_idempotent BOOLEAN NOT NULL DEFAULT FALSE,
  dispatch_metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
  status TEXT NOT NULL,
  attempts INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 3 CHECK (max_attempts >= 1),
  lease_owner TEXT NULL,
  lease_token INTEGER NOT NULL DEFAULT 0,
  lease_expires_at TIMESTAMPTZ NULL,
  last_error_code TEXT NULL,
  next_run_at TIMESTAMPTZ NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  UNIQUE (tenant_id, id),
  CHECK (
    (kind = 'tms_operation' AND operation_id IS NOT NULL AND message_id IS NULL) OR
    (kind = 'outbound_message' AND message_id IS NOT NULL AND operation_id IS NULL)
  ),
  FOREIGN KEY (tenant_id, conversation_id) REFERENCES conversations(tenant_id, id) ON DELETE RESTRICT,
  FOREIGN KEY (tenant_id, operation_id) REFERENCES operations(tenant_id, id) ON DELETE RESTRICT,
  FOREIGN KEY (tenant_id, message_id) REFERENCES messages(tenant_id, id) ON DELETE RESTRICT
);
CREATE INDEX IF NOT EXISTS idx_outbox_claimable
  ON outbox_events (kind, next_run_at)
  WHERE status IN ('pending', 'in_flight');

CREATE TABLE IF NOT EXISTS operation_attempts (
  attempt_id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
  operation_id TEXT NOT NULL,
  outbox_id TEXT NOT NULL,
  lease_owner TEXT NOT NULL,
  lease_token INTEGER NOT NULL,
  outcome TEXT NOT NULL,
  dispatch_intent_at TIMESTAMPTZ NULL,
  http_status INTEGER NULL,
  error_code TEXT NULL,
  started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  completed_at TIMESTAMPTZ NULL,
  UNIQUE (tenant_id, attempt_id),
  FOREIGN KEY (tenant_id, operation_id) REFERENCES operations(tenant_id, id) ON DELETE RESTRICT,
  FOREIGN KEY (tenant_id, outbox_id) REFERENCES outbox_events(tenant_id, id) ON DELETE RESTRICT
);

CREATE TABLE IF NOT EXISTS operation_attempt_events (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
  operation_id TEXT NOT NULL,
  attempt_id TEXT NOT NULL,
  event_type TEXT NOT NULL,
  payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  FOREIGN KEY (tenant_id, operation_id) REFERENCES operations(tenant_id, id) ON DELETE RESTRICT
);

CREATE TABLE IF NOT EXISTS external_results (
  attempt_id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
  operation_id TEXT NOT NULL,
  category TEXT NOT NULL,
  http_status INTEGER NULL,
  response_fingerprint TEXT NULL,
  recorded_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  FOREIGN KEY (tenant_id, operation_id) REFERENCES operations(tenant_id, id) ON DELETE RESTRICT
);

CREATE TABLE IF NOT EXISTS external_result_conflicts (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
  attempt_id TEXT NOT NULL,
  operation_id TEXT NOT NULL,
  original_fingerprint TEXT NULL,
  conflicting_fingerprint TEXT NULL,
  detected_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  UNIQUE (tenant_id, id),
  FOREIGN KEY (tenant_id, operation_id) REFERENCES operations(tenant_id, id) ON DELETE RESTRICT
);

CREATE TABLE IF NOT EXISTS external_result_conflict_resolutions (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
  conflict_id TEXT NOT NULL UNIQUE,
  resolution TEXT NOT NULL,
  evidence_reference TEXT NULL,
  resolved_by TEXT NOT NULL,
  resolved_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  FOREIGN KEY (tenant_id, conflict_id) REFERENCES external_result_conflicts(tenant_id, id) ON DELETE RESTRICT
);

CREATE TABLE IF NOT EXISTS reconciliation_jobs (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
  conversation_id TEXT NOT NULL,
  operation_id TEXT NOT NULL,
  source_attempt_id TEXT NULL,
  source_key TEXT NOT NULL,
  status TEXT NOT NULL,
  generation INTEGER NOT NULL DEFAULT 1,
  attempts INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 5,
  lease_owner TEXT NULL,
  lease_token INTEGER NOT NULL DEFAULT 0,
  lease_expires_at TIMESTAMPTZ NULL,
  last_observation_id TEXT NULL,
  last_error_code TEXT NULL,
  next_run_at TIMESTAMPTZ NOT NULL,
  deadline_at TIMESTAMPTZ NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  UNIQUE (tenant_id, id),
  UNIQUE (tenant_id, operation_id, source_key),
  FOREIGN KEY (tenant_id, conversation_id) REFERENCES conversations(tenant_id, id) ON DELETE RESTRICT,
  FOREIGN KEY (tenant_id, operation_id) REFERENCES operations(tenant_id, id) ON DELETE RESTRICT
);

CREATE TABLE IF NOT EXISTS read_back_observations (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
  job_id TEXT NOT NULL,
  job_generation INTEGER NOT NULL,
  operation_id TEXT NOT NULL,
  source_attempt_id TEXT NULL,
  observation_key TEXT NOT NULL,
  requested_at TIMESTAMPTZ NOT NULL,
  response_received_at TIMESTAMPTZ NOT NULL,
  source_updated_at TIMESTAMPTZ NULL,
  source_version TEXT NULL,
  http_status INTEGER NULL,
  transport_outcome TEXT NOT NULL,
  safe_error_code TEXT NULL,
  response_fingerprint TEXT NOT NULL,
  capability_profile_version TEXT NOT NULL,
  evidence_classification TEXT NOT NULL,
  evidence_codes JSONB NOT NULL DEFAULT '[]'::jsonb,
  encrypted_evidence_projection TEXT NULL,
  UNIQUE (tenant_id, operation_id, observation_key),
  FOREIGN KEY (tenant_id, job_id) REFERENCES reconciliation_jobs(tenant_id, id) ON DELETE RESTRICT,
  FOREIGN KEY (tenant_id, operation_id) REFERENCES operations(tenant_id, id) ON DELETE RESTRICT
);

CREATE TABLE IF NOT EXISTS reminder_jobs (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
  conversation_id TEXT NOT NULL,
  job_key TEXT NOT NULL,
  outbox_event_id TEXT NULL,
  status TEXT NOT NULL,
  attempts INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 3,
  lease_owner TEXT NULL,
  lease_token INTEGER NOT NULL DEFAULT 0,
  lease_expires_at TIMESTAMPTZ NULL,
  last_error_code TEXT NULL,
  run_at TIMESTAMPTZ NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  UNIQUE (tenant_id, conversation_id, job_key),
  FOREIGN KEY (tenant_id, conversation_id) REFERENCES conversations(tenant_id, id) ON DELETE RESTRICT,
  FOREIGN KEY (tenant_id, outbox_event_id) REFERENCES outbox_events(tenant_id, id) ON DELETE RESTRICT
);

CREATE TABLE IF NOT EXISTS timeline_events (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
  conversation_id TEXT NOT NULL,
  awb TEXT NOT NULL,
  event_type TEXT NOT NULL,
  payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  FOREIGN KEY (tenant_id, conversation_id) REFERENCES conversations(tenant_id, id) ON DELETE RESTRICT
);
CREATE INDEX IF NOT EXISTS idx_timeline_tenant_awb ON timeline_events (tenant_id, awb, created_at);
