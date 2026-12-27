/**
 * Stage 4B-A: Production AEAD encryption utility (AES-256-GCM via Node built-in crypto).
 *
 * Envelope format:
 *   v1:<keyId>:<base64-nonce-12B>:<base64-tag-16B>:<base64-ciphertext>
 *
 * AAD binds ciphertext to (tenantId, table, column, recordId) so ciphertexts
 * cannot be swapped across tenants, tables, columns, or rows.
 *
 * Never logs plaintext, keys, or envelopes.
 */

import { createCipheriv, createDecipheriv, randomBytes } from "node:crypto";

const ENVELOPE_VERSION = "v1";
const NONCE_BYTES = 12;
const TAG_BYTES = 16;
const KEY_BYTES = 32;
const KEY_ID_RE = /^[a-zA-Z0-9_-]{1,32}$/;

export interface AeadContext {
  tenantId: string;
  table: string;
  column: string;
  recordId: string;
}

export interface AeadKeyring {
  activeKeyId: string;
  keys: Map<string, Buffer>;
}

export function loadAeadKeyringFromEnv(
  env: Record<string, string | undefined> = process.env
): AeadKeyring {
  const activeKeyId = env.APP_ACTIVE_KEY_ID?.trim();
  const keysRaw = env.APP_ENCRYPTION_KEYS?.trim();
  if (!activeKeyId || !KEY_ID_RE.test(activeKeyId)) {
    throw new Error("APP_ACTIVE_KEY_ID must be a valid key identifier");
  }
  if (!keysRaw) {
    throw new Error("APP_ENCRYPTION_KEYS is required");
  }

  let parsed: unknown;
  try {
    parsed = JSON.parse(keysRaw);
  } catch {
    throw new Error("APP_ENCRYPTION_KEYS must be valid JSON");
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new Error("APP_ENCRYPTION_KEYS must be a JSON object mapping keyId -> base64 32-byte key");
  }

  const keys = new Map<string, Buffer>();
  for (const [keyId, b64] of Object.entries(parsed as Record<string, unknown>)) {
    if (!KEY_ID_RE.test(keyId)) {
      throw new Error("Invalid key identifier in APP_ENCRYPTION_KEYS");
    }
    if (typeof b64 !== "string" || !b64.trim()) {
      throw new Error(`Invalid key material for keyId ${keyId}`);
    }
    const buf = Buffer.from(b64, "base64");
    if (buf.length !== KEY_BYTES) {
      throw new Error(`Encryption key ${keyId} must decode to exactly ${KEY_BYTES} bytes`);
    }
    keys.set(keyId, buf);
  }

  if (!keys.has(activeKeyId)) {
    throw new Error("APP_ACTIVE_KEY_ID is not present in APP_ENCRYPTION_KEYS");
  }

  return { activeKeyId, keys };
}

function buildAad(ctx: AeadContext): Buffer {
  if (
    !ctx.tenantId.trim() ||
    !ctx.table.trim() ||
    !ctx.column.trim() ||
    !ctx.recordId.trim()
  ) {
    throw new Error("AEAD context requires non-empty tenantId, table, column, and recordId");
  }
  return Buffer.from(JSON.stringify([ctx.tenantId, ctx.table, ctx.column, ctx.recordId]), "utf8");
}

export function encryptAead(
  plaintext: string,
  ctx: AeadContext,
  keyring: AeadKeyring
): string {
  const key = keyring.keys.get(keyring.activeKeyId);
  if (!key || key.length !== KEY_BYTES) {
    throw new Error("Active AEAD key is missing or invalid");
  }
  const nonce = randomBytes(NONCE_BYTES);
  const cipher = createCipheriv("aes-256-gcm", key, nonce, { authTagLength: TAG_BYTES });
  cipher.setAAD(buildAad(ctx));
  const ciphertext = Buffer.concat([cipher.update(plaintext, "utf8"), cipher.final()]);
  const tag = cipher.getAuthTag();
  return `${ENVELOPE_VERSION}:${keyring.activeKeyId}:${nonce.toString("base64")}:${tag.toString("base64")}:${ciphertext.toString("base64")}`;
}

export function decryptAead(
  envelope: string,
  ctx: AeadContext,
  keyring: AeadKeyring
): string {
  if (typeof envelope !== "string") {
    throw new Error("Malformed AEAD envelope");
  }
  const parts = envelope.split(":");
  if (parts.length !== 5) {
    throw new Error("Malformed AEAD envelope");
  }
  const [version, keyId, nonceB64, tagB64, ciphertextB64] = parts;
  if (version !== ENVELOPE_VERSION || !KEY_ID_RE.test(keyId)) {
    throw new Error("Unsupported or malformed AEAD envelope header");
  }
  const key = keyring.keys.get(keyId);
  if (!key || key.length !== KEY_BYTES) {
    throw new Error(`Unknown AEAD keyId: ${keyId}`);
  }
  const nonce = Buffer.from(nonceB64, "base64");
  const tag = Buffer.from(tagB64, "base64");
  const ciphertext = Buffer.from(ciphertextB64, "base64");
  if (nonce.length !== NONCE_BYTES || tag.length !== TAG_BYTES) {
    throw new Error("Malformed AEAD nonce or authentication tag");
  }
  const decipher = createDecipheriv("aes-256-gcm", key, nonce, { authTagLength: TAG_BYTES });
  decipher.setAAD(buildAad(ctx));
  decipher.setAuthTag(tag);
  const plaintext = Buffer.concat([decipher.update(ciphertext), decipher.final()]);
  return plaintext.toString("utf8");
}
