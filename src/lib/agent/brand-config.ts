/**
 * G2: Tenant- and brand-scoped configuration with immutable safety guardrails.
 *
 * Guarantees:
 * - Strict isolation by composite `(tenantId, brandId)`.
 * - `opt_out` is ALWAYS allowed and cannot be disabled by brand configuration.
 * - Unauthorized benefits (`discounts`, `refunds`, `freeDelivery`) are strictly locked to `false`.
 * - Default language must be included in `supportedLanguages`.
 */

import { z } from "zod";
import type { Pool } from "pg";
import type { ConfirmableActionType } from "./extractor";
import type { SupportedLanguage } from "./types";

export const BrandToneSchema = z.enum(["warm", "concise", "formal"]);
export type BrandTone = z.infer<typeof BrandToneSchema>;

export const SupportedLanguageSchema = z.enum(["en", "hinglish", "hi", "ta"]);
export const RecoveryActionSchema = z.enum([
  "reattempt",
  "address_update",
  "prepaid",
  "rto",
]);

export const BrandConfigSchema = z
  .object({
    tenantId: z.string().min(1).max(128),
    brandId: z.string().min(1).max(128),
    displayName: z.string().min(1).max(128).nullable().optional(),
    supportedLanguages: z
      .array(SupportedLanguageSchema)
      .min(1)
      .max(4)
      .refine((arr) => new Set(arr).size === arr.length, {
        message: "supportedLanguages must not contain duplicates",
      }),
    defaultLanguage: SupportedLanguageSchema,
    tone: BrandToneSchema,
    allowedActions: z
      .array(RecoveryActionSchema)
      .max(4)
      .refine((arr) => new Set(arr).size === arr.length, {
        message: "allowedActions must not contain duplicates",
      }),
    reminderEnabled: z.boolean().default(true),
    allowDiscounts: z.literal(false).default(false),
    allowRefunds: z.literal(false).default(false),
    allowFreeDelivery: z.literal(false).default(false),
  })
  .strict()
  .refine((cfg) => cfg.supportedLanguages.includes(cfg.defaultLanguage), {
    message: "defaultLanguage must be included in supportedLanguages",
    path: ["defaultLanguage"],
  });

export type BrandConfig = z.infer<typeof BrandConfigSchema>;

export function getDefaultBrandConfig(
  tenantId: string,
  brandId: string
): BrandConfig {
  return {
    tenantId,
    brandId,
    displayName: null,
    supportedLanguages: ["en", "hinglish", "hi", "ta"],
    defaultLanguage: "en",
    tone: "warm",
    allowedActions: ["reattempt", "address_update", "prepaid", "rto"],
    reminderEnabled: true,
    allowDiscounts: false,
    allowRefunds: false,
    allowFreeDelivery: false,
  };
}

export function validateBrandConfig(raw: unknown): BrandConfig {
  return BrandConfigSchema.parse(raw);
}

/**
 * Resolves the effective language for outreach under brand constraints.
 * Falls back to `config.defaultLanguage` if customer's preference is missing or unsupported by the brand.
 */
export function resolveBrandLanguage(
  config: BrandConfig,
  requested?: string | null
): SupportedLanguage {
  const normalized = typeof requested === "string" ? requested.trim().toLowerCase() : "";
  let candidate: SupportedLanguage | null = null;
  switch (normalized) {
    case "hi":
    case "hindi":
      candidate = "hi";
      break;
    case "hinglish":
    case "hi-en":
    case "en-hi":
    case "hi-latn":
      candidate = "hinglish";
      break;
    case "ta":
    case "tamil":
      candidate = "ta";
      break;
    case "en":
    case "english":
      candidate = "en";
      break;
    default:
      candidate = null;
  }
  if (candidate && config.supportedLanguages.includes(candidate)) {
    return candidate;
  }
  return config.defaultLanguage;
}

/**
 * `opt_out` is unconditionally allowed for regulatory/consent safety regardless of brand config.
 */
export function isActionAllowedForBrand(
  config: BrandConfig,
  action: ConfirmableActionType | "opt_out"
): boolean {
  if (action === "opt_out") return true;
  return config.allowedActions.includes(action);
}

export function formatBrandGreetingPrefix(
  tone: BrandTone,
  language: SupportedLanguage
): string {
  if (language === "hi") {
    return tone === "formal" ? "नमस्कार!" : tone === "concise" ? "" : "नमस्ते!";
  }
  if (language === "hinglish") {
    return tone === "formal" ? "Namaskar!" : tone === "concise" ? "" : "Namaste!";
  }
  if (language === "ta") {
    return tone === "concise" ? "" : "வணக்கம்!";
  }
  return tone === "formal" ? "Hello," : tone === "concise" ? "" : "Hi!";
}

export interface BrandConfigStore {
  getBrandConfig(tenantId: string, brandId: string): Promise<BrandConfig>;
  upsertBrandConfig(raw: unknown): Promise<BrandConfig>;
}

/**
 * Tenant- and brand-isolated in-memory config registry (for tests / standalone evaluation).
 */
export class InMemoryBrandConfigStore implements BrandConfigStore {
  private readonly records = new Map<string, BrandConfig>();

  private key(tenantId: string, brandId: string): string {
    return `${tenantId}\0${brandId}`;
  }

  async getBrandConfig(tenantId: string, brandId: string): Promise<BrandConfig> {
    const found = this.records.get(this.key(tenantId, brandId));
    return found ? structuredClone(found) : getDefaultBrandConfig(tenantId, brandId);
  }

  async upsertBrandConfig(raw: unknown): Promise<BrandConfig> {
    const parsed = validateBrandConfig(raw);
    this.records.set(this.key(parsed.tenantId, parsed.brandId), structuredClone(parsed));
    return structuredClone(parsed);
  }
}

/**
 * PostgreSQL-backed tenant- and brand-isolated config repository (`brand_configs`).
 */
export class PostgresBrandConfigStore implements BrandConfigStore {
  private readonly pool: Pool;

  constructor(pool: Pool) {
    this.pool = pool;
  }

  async getBrandConfig(tenantId: string, brandId: string): Promise<BrandConfig> {
    const res = await this.pool.query<{
      tenant_id: string;
      brand_id: string;
      display_name: string | null;
      supported_languages: unknown;
      default_language: string;
      tone: string;
      allowed_actions: unknown;
      reminder_enabled: boolean;
      allow_discounts: boolean;
      allow_refunds: boolean;
      allow_free_delivery: boolean;
    }>(
      `SELECT tenant_id, brand_id, display_name, supported_languages, default_language,
              tone, allowed_actions, reminder_enabled, allow_discounts, allow_refunds, allow_free_delivery
       FROM brand_configs
       WHERE tenant_id = $1 AND brand_id = $2`,
      [tenantId, brandId]
    );
    const row = res.rows[0];
    if (!row) return getDefaultBrandConfig(tenantId, brandId);
    return validateBrandConfig({
      tenantId: row.tenant_id,
      brandId: row.brand_id,
      displayName: row.display_name,
      supportedLanguages: row.supported_languages,
      defaultLanguage: row.default_language,
      tone: row.tone,
      allowedActions: row.allowed_actions,
      reminderEnabled: row.reminder_enabled,
      allowDiscounts: row.allow_discounts,
      allowRefunds: row.allow_refunds,
      allowFreeDelivery: row.allow_free_delivery,
    });
  }

  /**
   * Transaction-safe brand policy lookup for use inside an active DB transaction.
   * Acquires a transaction-scoped advisory lock for `(tenantId, brandId)` so
   * even missing-row/default-policy reads serialize against concurrent first-time
   * `upsertBrandConfig()` calls, then executes `SELECT ... FOR SHARE` on the
   * caller's transaction client.
   */
  async getBrandConfigLocked(
    client: Pick<Pool, "query">,
    tenantId: string,
    brandId: string
  ): Promise<BrandConfig> {
    await client.query(
      `SELECT pg_advisory_xact_lock(hashtext('brand_config'), hashtext($1 || ':' || $2))`,
      [tenantId, brandId]
    );
    const res = await client.query<{
      tenant_id: string;
      brand_id: string;
      display_name: string | null;
      supported_languages: unknown;
      default_language: string;
      tone: string;
      allowed_actions: unknown;
      reminder_enabled: boolean;
      allow_discounts: boolean;
      allow_refunds: boolean;
      allow_free_delivery: boolean;
    }>(
      `SELECT tenant_id, brand_id, display_name, supported_languages, default_language,
              tone, allowed_actions, reminder_enabled, allow_discounts, allow_refunds, allow_free_delivery
       FROM brand_configs
       WHERE tenant_id = $1 AND brand_id = $2
       FOR SHARE`,
      [tenantId, brandId]
    );
    const row = res.rows[0];
    if (!row) return getDefaultBrandConfig(tenantId, brandId);
    return validateBrandConfig({
      tenantId: row.tenant_id,
      brandId: row.brand_id,
      displayName: row.display_name,
      supportedLanguages: row.supported_languages,
      defaultLanguage: row.default_language,
      tone: row.tone,
      allowedActions: row.allowed_actions,
      reminderEnabled: row.reminder_enabled,
      allowDiscounts: row.allow_discounts,
      allowRefunds: row.allow_refunds,
      allowFreeDelivery: row.allow_free_delivery,
    });
  }

  async upsertBrandConfig(raw: unknown): Promise<BrandConfig> {
    const cfg = validateBrandConfig(raw);
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      await client.query(
        `SELECT pg_advisory_xact_lock(hashtext('brand_config'), hashtext($1 || ':' || $2))`,
        [cfg.tenantId, cfg.brandId]
      );
      const res = await client.query(
        `INSERT INTO brand_configs (
           tenant_id, brand_id, display_name, supported_languages, default_language,
           tone, allowed_actions, reminder_enabled, allow_discounts, allow_refunds, allow_free_delivery,
           updated_at
         ) VALUES ($1,$2,$3,$4::jsonb,$5,$6,$7::jsonb,$8,FALSE,FALSE,FALSE,clock_timestamp())
         ON CONFLICT (tenant_id, brand_id) DO UPDATE SET
           display_name = EXCLUDED.display_name,
           supported_languages = EXCLUDED.supported_languages,
           default_language = EXCLUDED.default_language,
           tone = EXCLUDED.tone,
           allowed_actions = EXCLUDED.allowed_actions,
           reminder_enabled = EXCLUDED.reminder_enabled,
           updated_at = clock_timestamp()
         RETURNING tenant_id`,
        [
          cfg.tenantId,
          cfg.brandId,
          cfg.displayName ?? null,
          JSON.stringify(cfg.supportedLanguages),
          cfg.defaultLanguage,
          cfg.tone,
          JSON.stringify(cfg.allowedActions),
          cfg.reminderEnabled,
        ]
      );
      if (!res.rows[0]) {
        throw new Error("Failed to persist brand configuration");
      }
      await client.query("COMMIT");
      return cfg;
    } catch (err) {
      await client.query("ROLLBACK").catch(() => {});
      throw err;
    } finally {
      client.release();
    }
  }
}
