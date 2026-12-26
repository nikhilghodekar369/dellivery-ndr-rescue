/**
 * TypeScript types for the Dellivery TMS API.
 *
 * Confirmed schema: GET /v1/ndr?status=open&page=1&per_page=1
 * Unconfirmed endpoints use conservative unknown-record types to avoid
 * inventing undocumented fields.
 */

export interface NdrCustomer {
  name: string;
  phone: string;
  preferred_language: string;
}

export interface NdrAddress {
  line1: string;
  city: string;
  pincode: string;
}

export interface NdrItem {
  sku: string;
  name: string;
  qty: number;
}

export interface NdrRecord {
  ndr_id: string;
  awb: string;
  brand: string;
  reason_code: string;
  courier_remark: string;
  attempt_no: number;
  attempted_at: string;
  payment_mode: string;
  cod_amount: number;
  customer: NdrCustomer;
  address: NdrAddress;
  items: NdrItem[];
}

export interface PaginatedResponse<T> {
  data: T[];
  page: number;
  per_page: number;
  total: number;
  next_page: number | null;
}

export type NdrListResponse = PaginatedResponse<NdrRecord>;

export interface NdrListParams {
  status?: string;
  page?: number;
  per_page?: number;
}

export interface TmsErrorDetail {
  code?: string;
  message?: string;
}

export interface TmsErrorBody {
  error?: TmsErrorDetail;
  message?: string;
}

export interface TmsWriteOptions {
  /**
   * Required caller-supplied idempotency key. Reused verbatim across retries
   * with the exact same serialized payload.
   */
  idempotencyKey: string;
}

export interface TmsRequestOptions {
  timeoutMs?: number;
}

export type TmsUnknownResponse = Record<string, unknown>;
export type TmsUnknownPayload = Record<string, unknown>;
