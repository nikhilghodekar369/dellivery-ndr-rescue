/**
 * Server-side environment configuration for the Dellivery TMS API.
 * Never import this module from Client Components.
 */

export interface TmsEnvConfig {
  baseUrl: string;
  apiKey: string;
}

function assertServerSide(): void {
  if (typeof window !== "undefined") {
    throw new Error(
      "env.ts is server-only and cannot be imported in client-side code."
    );
  }
}

export function getTmsEnv(): TmsEnvConfig {
  assertServerSide();

  const rawBaseUrl = process.env.TMS_BASE_URL?.trim();
  const apiKey = process.env.TMS_API_KEY?.trim();

  if (!rawBaseUrl) {
    throw new Error("Missing required environment variable: TMS_BASE_URL");
  }

  let parsedUrl: URL;
  try {
    parsedUrl = new URL(rawBaseUrl);
  } catch {
    throw new Error("Invalid TMS_BASE_URL: must be a valid absolute URL");
  }

  if (parsedUrl.protocol !== "https:" && parsedUrl.protocol !== "http:") {
    throw new Error("Invalid TMS_BASE_URL: protocol must be http or https");
  }

  if (!apiKey) {
    throw new Error("Missing required environment variable: TMS_API_KEY");
  }

  return {
    baseUrl: rawBaseUrl.replace(/\/+$/, ""),
    apiKey,
  };
}
