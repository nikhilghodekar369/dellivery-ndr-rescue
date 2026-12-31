/**
 * Gate 1: TMS Webhook Ingestion Adapter (INTENTIONALLY DISABLED).
 *
 * Per architecture decision, inbound TMS webhook processing is NOT activated
 * until Dellivery provides confirmed contract evidence for:
 *   1. Event payload schema (create / update / close semantics)
 *   2. Webhook signing/authentication mechanism and replay header
 *   3. Retry and delivery guarantees
 *
 * When enabled in the future, it MUST delegate directly to the shared
 * idempotent `ingestNdrRecord()` boundary in `./ndr-ingestion.ts`.
 */

export function isTmsWebhookEnabled(
  env: Record<string, string | undefined> = process.env
): boolean {
  return env.TMS_WEBHOOK_ENABLED?.trim().toLowerCase() === "true";
}

export function rejectDisabledTmsWebhook(): {
  status: number;
  body: { error: string; code: string };
} {
  return {
    status: 501,
    body: {
      error:
        "TMS inbound webhook adapter is disabled pending confirmed payload, signing, and retry contract evidence. Use the durable NDR poller instead.",
      code: "TMS_WEBHOOK_NOT_ACTIVATED",
    },
  };
}
