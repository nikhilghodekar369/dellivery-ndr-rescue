/**
 * Server-side HTTP client for the Dellivery TMS API.
 * Never import this module from Client Components.
 */

import { getTmsEnv, type TmsEnvConfig } from "@/lib/config/env";
import type {
  NdrListParams,
  NdrListResponse,
  NdrRecord,
  TmsErrorBody,
  TmsRequestOptions,
  TmsUnknownPayload,
  TmsUnknownResponse,
  TmsWriteOptions,
} from "./types";

const MAX_REQUESTS_PER_MINUTE = 28;
const WINDOW_MS = 60_000;
const DEFAULT_TIMEOUT_MS = 10_000;
const DEFAULT_MAX_RETRIES = 3;
const BASE_BACKOFF_MS = 500;
const MAX_BACKOFF_MS = 8_000;

/**
 * Process-wide sliding-window rate limiter capped at 28 requests/minute.
 * Note: This limiter is scoped to a single Node.js process and is not globally
 * shared across multiple deployed instances.
 */
class SlidingWindowRateLimiter {
  private readonly timestamps: number[] = [];
  private queue: Promise<void> = Promise.resolve();
  private readonly maxRequests: number;
  private readonly windowMs: number;

  constructor(maxRequests: number, windowMs: number) {
    this.maxRequests = maxRequests;
    this.windowMs = windowMs;
  }

  acquire(): Promise<void> {
    const task = this.queue.then(async () => {
      while (true) {
        const now = Date.now();
        while (
          this.timestamps.length > 0 &&
          now - this.timestamps[0] >= this.windowMs
        ) {
          this.timestamps.shift();
        }

        if (this.timestamps.length < this.maxRequests) {
          this.timestamps.push(now);
          return;
        }

        const waitMs = Math.max(50, this.windowMs - (now - this.timestamps[0]));
        await sleep(waitMs);
      }
    });

    this.queue = task.catch(() => {
      // Keep the limiter chain usable even if a waiter rejects.
    });
    return task;
  }
}

const sharedRateLimiter = new SlidingWindowRateLimiter(
  MAX_REQUESTS_PER_MINUTE,
  WINDOW_MS
);

export class TmsApiError extends Error {
  readonly status: number;
  readonly code?: string;
  readonly retryAfterMs?: number;

  constructor(params: {
    message: string;
    status: number;
    code?: string;
    retryAfterMs?: number;
  }) {
    super(params.message);
    this.name = "TmsApiError";
    this.status = params.status;
    this.code = params.code;
    this.retryAfterMs = params.retryAfterMs;
  }
}

export interface TmsClientConfig {
  baseUrl?: string;
  apiKey?: string;
  timeoutMs?: number;
  maxRetries?: number;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function parseRetryAfterMs(headerValue: string | null): number | undefined {
  if (!headerValue) return undefined;

  const trimmed = headerValue.trim();
  const asSeconds = Number(trimmed);
  if (Number.isFinite(asSeconds) && asSeconds >= 0) {
    return Math.ceil(asSeconds * 1000);
  }

  const asDate = Date.parse(trimmed);
  if (!Number.isNaN(asDate)) {
    return Math.max(0, asDate - Date.now());
  }

  return undefined;
}

function computeBackoffMs(attempt: number): number {
  const exponential = Math.min(MAX_BACKOFF_MS, BASE_BACKOFF_MS * 2 ** attempt);
  const jitter = Math.floor(Math.random() * Math.max(1, exponential * 0.3));
  return exponential + jitter;
}

function isTransientStatus(status: number): boolean {
  return status >= 500 && status < 600;
}

function isTimeoutOrAbortError(error: unknown): boolean {
  return (
    error instanceof Error &&
    (error.name === "AbortError" || error.name === "TimeoutError")
  );
}

function buildSafeErrorMessage(
  method: string,
  path: string,
  status: number,
  body: TmsErrorBody | null
): string {
  const serverMessage = body?.error?.message ?? body?.message;
  const base = `TMS ${method} ${path} failed with HTTP ${status}`;
  return serverMessage ? `${base}: ${serverMessage}` : base;
}

function assertIdempotencyKey(options: TmsWriteOptions | undefined): string {
  const key = options?.idempotencyKey?.trim();
  if (!key) {
    throw new Error(
      "TMS write requests require a non-empty caller-supplied Idempotency-Key."
    );
  }
  return key;
}

export class TmsClient {
  private readonly env: TmsEnvConfig;
  private readonly defaultTimeoutMs: number;
  private readonly maxRetries: number;

  constructor(config: TmsClientConfig = {}) {
    if (typeof window !== "undefined") {
      throw new Error(
        "TmsClient is server-only and cannot be instantiated in client-side code."
      );
    }

    if (config.baseUrl && config.apiKey) {
      this.env = {
        baseUrl: config.baseUrl.replace(/\/+$/, ""),
        apiKey: config.apiKey.trim(),
      };
    } else {
      const defaults = getTmsEnv();
      this.env = {
        baseUrl: (config.baseUrl ?? defaults.baseUrl).replace(/\/+$/, ""),
        apiKey: (config.apiKey ?? defaults.apiKey).trim(),
      };
    }

    this.defaultTimeoutMs = config.timeoutMs ?? DEFAULT_TIMEOUT_MS;
    this.maxRetries = config.maxRetries ?? DEFAULT_MAX_RETRIES;
  }

  private async request<T>(params: {
    method: "GET" | "POST";
    path: string;
    query?: Record<string, string | number | undefined>;
    body?: TmsUnknownPayload;
    idempotencyKey?: string;
    timeoutMs?: number;
  }): Promise<T> {
    const { method, path, query, body, idempotencyKey, timeoutMs } = params;
    const isWrite = method === "POST";

    // Never allow a write request to auto-retry without an idempotency key.
    const canRetry = method === "GET" || Boolean(idempotencyKey);
    const maxAttempts = canRetry ? this.maxRetries + 1 : 1;

    const url = new URL(`${this.env.baseUrl}${path}`);
    if (query) {
      for (const [key, value] of Object.entries(query)) {
        if (value !== undefined) {
          url.searchParams.set(key, String(value));
        }
      }
    }

    // Serialize write payload once so every retry sends the exact same bytes.
    const serializedBody =
      isWrite && body !== undefined ? JSON.stringify(body) : undefined;

    const headers: Record<string, string> = {
      Accept: "application/json",
      Authorization: `Bearer ${this.env.apiKey}`,
    };
    if (serializedBody !== undefined) {
      headers["Content-Type"] = "application/json";
    }
    if (idempotencyKey) {
      headers["Idempotency-Key"] = idempotencyKey;
    }

    const effectiveTimeoutMs = timeoutMs ?? this.defaultTimeoutMs;
    let lastError: unknown;

    for (let attempt = 0; attempt < maxAttempts; attempt++) {
      await sharedRateLimiter.acquire();

      const controller = new AbortController();
      const timeoutId = setTimeout(
        () => controller.abort(),
        effectiveTimeoutMs
      );

      try {
        const response = await fetch(url.toString(), {
          method,
          headers,
          body: serializedBody,
          signal: controller.signal,
          cache: "no-store",
        });

        clearTimeout(timeoutId);

        if (response.ok) {
          const text = await response.text();
          if (!text) {
            return {} as T;
          }
          return JSON.parse(text) as T;
        }

        let errorBody: TmsErrorBody | null = null;
        try {
          errorBody = (await response.json()) as TmsErrorBody;
        } catch {
          errorBody = null;
        }

        const retryAfterMs = parseRetryAfterMs(
          response.headers.get("retry-after")
        );

        const apiError = new TmsApiError({
          message: buildSafeErrorMessage(
            method,
            path,
            response.status,
            errorBody
          ),
          status: response.status,
          code: errorBody?.error?.code,
          retryAfterMs,
        });

        const shouldRetryStatus =
          response.status === 429 || isTransientStatus(response.status);

        if (canRetry && shouldRetryStatus && attempt < maxAttempts - 1) {
          const delayMs =
            response.status === 429 && retryAfterMs !== undefined
              ? retryAfterMs
              : computeBackoffMs(attempt);
          lastError = apiError;
          await sleep(delayMs);
          continue;
        }

        throw apiError;
      } catch (error) {
        clearTimeout(timeoutId);

        if (error instanceof TmsApiError) {
          throw error;
        }

        const isRetryableNetwork =
          isTimeoutOrAbortError(error) || error instanceof TypeError;

        if (canRetry && isRetryableNetwork && attempt < maxAttempts - 1) {
          lastError = error;
          await sleep(computeBackoffMs(attempt));
          continue;
        }

        if (isTimeoutOrAbortError(error)) {
          throw new TmsApiError({
            message: `TMS ${method} ${path} timed out after ${effectiveTimeoutMs}ms`,
            status: 504,
            code: "TIMEOUT",
          });
        }

        throw error;
      }
    }

    throw lastError instanceof Error
      ? lastError
      : new Error(`TMS ${method} ${path} failed after retries`);
  }

  /** GET /v1/ndr */
  async listNdrs(
    params: NdrListParams = {},
    options?: TmsRequestOptions
  ): Promise<NdrListResponse> {
    return this.request<NdrListResponse>({
      method: "GET",
      path: "/v1/ndr",
      query: {
        status: params.status,
        page: params.page,
        per_page: params.per_page,
      },
      timeoutMs: options?.timeoutMs,
    });
  }

  /** Auto-paginates GET /v1/ndr using `next_page`. */
  async listAllNdrs(
    params: Omit<NdrListParams, "page"> = {},
    options?: TmsRequestOptions
  ): Promise<NdrRecord[]> {
    const records: NdrRecord[] = [];
    let page: number | null = 1;

    while (page !== null) {
      const response = await this.listNdrs(
        { ...params, page, per_page: params.per_page ?? 50 },
        options
      );
      records.push(...response.data);
      page = response.next_page;
    }

    return records;
  }

  /** GET /v1/ndr?awb={awb} */
  async getNdrByAwb(
    awb: string,
    options?: TmsRequestOptions
  ): Promise<TmsUnknownResponse> {
    return this.request<TmsUnknownResponse>({
      method: "GET",
      path: "/v1/ndr",
      query: { awb },
      timeoutMs: options?.timeoutMs,
    });
  }

  /** GET /v1/shipments/{awb} */
  async getShipment(
    awb: string,
    options?: TmsRequestOptions
  ): Promise<TmsUnknownResponse> {
    return this.request<TmsUnknownResponse>({
      method: "GET",
      path: `/v1/shipments/${encodeURIComponent(awb)}`,
      timeoutMs: options?.timeoutMs,
    });
  }

  /** GET /v1/pincodes/{pincode} */
  async checkPincodeServiceability(
    pincode: string,
    options?: TmsRequestOptions
  ): Promise<TmsUnknownResponse> {
    return this.request<TmsUnknownResponse>({
      method: "GET",
      path: `/v1/pincodes/${encodeURIComponent(pincode)}`,
      timeoutMs: options?.timeoutMs,
    });
  }

  /** POST /v1/shipments/{awb}/reattempt */
  async postReattempt(
    awb: string,
    payload: TmsUnknownPayload,
    writeOptions: TmsWriteOptions,
    requestOptions?: TmsRequestOptions
  ): Promise<TmsUnknownResponse> {
    const idempotencyKey = assertIdempotencyKey(writeOptions);
    return this.request<TmsUnknownResponse>({
      method: "POST",
      path: `/v1/shipments/${encodeURIComponent(awb)}/reattempt`,
      body: payload,
      idempotencyKey,
      timeoutMs: requestOptions?.timeoutMs,
    });
  }

  /** POST /v1/shipments/{awb}/address */
  async postAddressUpdate(
    awb: string,
    payload: TmsUnknownPayload,
    writeOptions: TmsWriteOptions,
    requestOptions?: TmsRequestOptions
  ): Promise<TmsUnknownResponse> {
    const idempotencyKey = assertIdempotencyKey(writeOptions);
    return this.request<TmsUnknownResponse>({
      method: "POST",
      path: `/v1/shipments/${encodeURIComponent(awb)}/address`,
      body: payload,
      idempotencyKey,
      timeoutMs: requestOptions?.timeoutMs,
    });
  }

  /** POST /v1/shipments/{awb}/payment-mode */
  async postPaymentMode(
    awb: string,
    payload: TmsUnknownPayload,
    writeOptions: TmsWriteOptions,
    requestOptions?: TmsRequestOptions
  ): Promise<TmsUnknownResponse> {
    const idempotencyKey = assertIdempotencyKey(writeOptions);
    return this.request<TmsUnknownResponse>({
      method: "POST",
      path: `/v1/shipments/${encodeURIComponent(awb)}/payment-mode`,
      body: payload,
      idempotencyKey,
      timeoutMs: requestOptions?.timeoutMs,
    });
  }

  /** POST /v1/shipments/{awb}/rto */
  async postRto(
    awb: string,
    payload: TmsUnknownPayload,
    writeOptions: TmsWriteOptions,
    requestOptions?: TmsRequestOptions
  ): Promise<TmsUnknownResponse> {
    const idempotencyKey = assertIdempotencyKey(writeOptions);
    return this.request<TmsUnknownResponse>({
      method: "POST",
      path: `/v1/shipments/${encodeURIComponent(awb)}/rto`,
      body: payload,
      idempotencyKey,
      timeoutMs: requestOptions?.timeoutMs,
    });
  }

  /** POST /v1/shipments/{awb}/opt-out */
  async postOptOut(
    awb: string,
    payload: TmsUnknownPayload,
    writeOptions: TmsWriteOptions,
    requestOptions?: TmsRequestOptions
  ): Promise<TmsUnknownResponse> {
    const idempotencyKey = assertIdempotencyKey(writeOptions);
    return this.request<TmsUnknownResponse>({
      method: "POST",
      path: `/v1/shipments/${encodeURIComponent(awb)}/opt-out`,
      body: payload,
      idempotencyKey,
      timeoutMs: requestOptions?.timeoutMs,
    });
  }

  /** POST /v1/webhooks */
  async registerWebhook(
    payload: TmsUnknownPayload,
    writeOptions: TmsWriteOptions,
    requestOptions?: TmsRequestOptions
  ): Promise<TmsUnknownResponse> {
    const idempotencyKey = assertIdempotencyKey(writeOptions);
    return this.request<TmsUnknownResponse>({
      method: "POST",
      path: "/v1/webhooks",
      body: payload,
      idempotencyKey,
      timeoutMs: requestOptions?.timeoutMs,
    });
  }

  /** POST /v1/sandbox/ndr */
  async createSandboxNdr(
    payload: TmsUnknownPayload,
    writeOptions: TmsWriteOptions,
    requestOptions?: TmsRequestOptions
  ): Promise<TmsUnknownResponse> {
    const idempotencyKey = assertIdempotencyKey(writeOptions);
    return this.request<TmsUnknownResponse>({
      method: "POST",
      path: "/v1/sandbox/ndr",
      body: payload,
      idempotencyKey,
      timeoutMs: requestOptions?.timeoutMs,
    });
  }
}

let defaultClient: TmsClient | null = null;

export function getTmsClient(): TmsClient {
  if (!defaultClient) {
    defaultClient = new TmsClient();
  }
  return defaultClient;
}
