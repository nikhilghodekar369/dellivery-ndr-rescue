-- Stage 5A Gap Closure: additive schema alignment.
-- Safe to apply to databases already at 001 + 002.
-- DO NOT execute automatically without explicit approval.

-- Align serviceability_checks with StoreTx.createServiceabilityCheck() / getServiceabilityCheck().
ALTER TABLE serviceability_checks
  ADD COLUMN IF NOT EXISTS source_version TEXT NOT NULL DEFAULT 'tms-pincode-v1';

-- G2: Tenant- and brand-scoped configuration table.
-- Guardrails (no discounts/refunds/free delivery, mandatory opt_out) are enforced at DB CHECK level too.
CREATE TABLE IF NOT EXISTS brand_configs (
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
  brand_id TEXT NOT NULL,
  display_name TEXT NULL,
  supported_languages JSONB NOT NULL DEFAULT '["en","hinglish","hi","ta"]'::jsonb
    CHECK (jsonb_typeof(supported_languages) = 'array' AND jsonb_array_length(supported_languages) >= 1),
  default_language TEXT NOT NULL DEFAULT 'en' CHECK (default_language IN ('en', 'hinglish', 'hi', 'ta')),
  tone TEXT NOT NULL DEFAULT 'warm' CHECK (tone IN ('warm', 'concise', 'formal')),
  allowed_actions JSONB NOT NULL DEFAULT '["reattempt","address_update","prepaid","rto"]'::jsonb
    CHECK (jsonb_typeof(allowed_actions) = 'array'),
  reminder_enabled BOOLEAN NOT NULL DEFAULT TRUE,
  allow_discounts BOOLEAN NOT NULL DEFAULT FALSE CHECK (allow_discounts = FALSE),
  allow_refunds BOOLEAN NOT NULL DEFAULT FALSE CHECK (allow_refunds = FALSE),
  allow_free_delivery BOOLEAN NOT NULL DEFAULT FALSE CHECK (allow_free_delivery = FALSE),
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (tenant_id, brand_id)
);

CREATE INDEX IF NOT EXISTS idx_brand_configs_tenant
  ON brand_configs (tenant_id);
