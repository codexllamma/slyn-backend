/**
 * Typed Next.js / TypeScript client for slyn-sync OMS <-> Marketplace Sync API.
 * Designed for use in https://slynn.vercel.app (Server Actions, Route Handlers, or client hooks).
 */

export interface SlynSyncClientConfig {
  baseUrl: string;
  apiKey: string;
  timeoutMs?: number;
  maxRetries?: number;
  baseBackoffMs?: number;
  fetchImpl?: typeof fetch;
}

export interface HealthResponse {
  status: string;
  shadow_mode: boolean;
  meesho_session_valid: boolean;
  last_sync_at: number;
}

export interface ChannelStatusView {
  marketplace_stock: number;
  last_pushed_stock: number;
  last_pushed_at: number;
  channel_updated_at: number;
  sync_status: "PENDING" | "SYNCED" | "DRIFT" | "SHADOW" | string;
}

export interface InventoryItem {
  product_id: string;
  norm_sku: string;
  stock: number;
  updated_at: number;
  channels: Record<string, ChannelStatusView>;
}

export interface InventoryListResponse {
  items: InventoryItem[];
}

export interface AdjustInventoryRequest {
  product_id: string;
  delta?: number;
  set_stock?: number;
  reason?: string;
  /** Auto-populated with crypto.randomUUID() if omitted so retries remain idempotent. */
  idempotency_key?: string;
}

export interface AdjustInventoryResponse {
  product_id: string;
  stock: number;
  replayed: boolean;
}

export interface MapListingRequest {
  product_id: string;
  norm_sku: string;
  initial_stock: number;
  channel?: "MEESHO" | "FLIPKART";
  catalog_id: number;
  external_product_id: number;
  variation_id: number;
  style_id?: string;
  sku_id?: string;
  variation_label: string;
  fsn?: string;
  external_listing_id?: string;
  location_id?: string;
}

export interface MapListingResponse {
  status: string;
}

export interface BootstrapMappedItem {
  product_id: string;
  norm_sku: string;
  stock: number;
  catalog_id: number;
  external_product_id: number;
  variation_id: number;
}

export interface BootstrapResponse {
  total_seen: number;
  created: number;
  skipped: number;
  items: BootstrapMappedItem[];
}

export interface SyncSummary {
  orders_processed: number;
  pushed_count: number;
  drift_detected: number;
  shadow_mode: boolean;
  warnings?: string[];
}

export interface AuditLogRow {
  id: number;
  ts: number;
  channel: string;
  event_type: string;
  product_id: string;
  details_json: string;
}

export interface ChannelOrderRow {
  channel: string;
  order_item_id: string;
  product_id: string;
  qty: number;
  status: "PLACED" | "SHIPPED" | "CANCELLED" | "RETURN_IN_TRANSIT" | "RETURN_DELIVERED" | string;
  order_created_at: number;
  status_updated_at: number;
  deducted_at?: number;
  restocked_at?: number;
}

export interface AuditResponse {
  audit_logs: AuditLogRow[];
  orders: ChannelOrderRow[];
}

export interface UpdateSessionRequest {
  cookie_header?: string;
  cookies?: Array<{ name: string; value: string }>;
}

export interface UpdateSessionResponse {
  meesho_session_valid: boolean;
  error?: string;
}

export interface ChannelHealthRow {
  channel?: string;
  status: "ACTIVE" | "SESSION_EXPIRED" | "DEGRADED" | string;
  last_error: string;
  last_verified_at: number;
  updated_at?: number;
}

export interface SystemStatusResponse {
  channels: Record<string, ChannelHealthRow>;
  pending_retry_count: number;
  last_sync_at: number;
  shadow_mode: boolean;
}

export interface ReconnectResponse {
  status: string;
  channel?: string;
  retried_outbox_count: number;
  sync_summary?: SyncSummary;
  error?: string;
}

export interface LinkMultiChannelRequest {
  product_id: string;
  norm_sku: string;
  initial_stock: number;
  meesho?: {
    catalog_id: number;
    external_product_id: number;
    variation_id: number;
    style_id?: string;
    sku_id?: string;
    variation_label: string;
  };
  flipkart?: {
    sku_id: string;
    fsn: string;
    external_listing_id?: string;
    location_id?: string;
  };
}

export class SlynSyncError extends Error {
  public readonly status: number;
  public readonly body: unknown;

  constructor(message: string, status: number, body?: unknown) {
    super(message);
    this.name = "SlynSyncError";
    this.status = status;
    this.body = body;
  }
}

function generateIdempotencyKey(): string {
  if (typeof globalThis.crypto !== "undefined" && typeof globalThis.crypto.randomUUID === "function") {
    return globalThis.crypto.randomUUID();
  }
  return `slyn-${Date.now()}-${Math.random().toString(36).slice(2, 12)}`;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function isRetryableStatus(status: number): boolean {
  return status === 408 || status === 429 || (status >= 500 && status <= 599);
}

export function createSlynSyncClient(config: SlynSyncClientConfig) {
  const baseUrl = config.baseUrl.replace(/\/+$/, "");
  const timeoutMs = config.timeoutMs ?? 10_000;
  const maxRetries = config.maxRetries ?? 3;
  const baseBackoffMs = config.baseBackoffMs ?? 250;
  const fetchFn = config.fetchImpl ?? fetch;

  async function request<T>(
    path: string,
    options: { method?: "GET" | "POST" | "PUT"; body?: unknown; auth?: boolean } = {}
  ): Promise<T> {
    const method = options.method ?? "GET";
    const requireAuth = options.auth ?? true;
    const url = `${baseUrl}${path}`;

    let lastError: unknown;
    for (let attempt = 0; attempt <= maxRetries; attempt++) {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), timeoutMs);

      try {
        const headers: Record<string, string> = {
          Accept: "application/json",
        };
        if (options.body !== undefined) {
          headers["Content-Type"] = "application/json";
        }
        if (requireAuth) {
          headers["X-API-Key"] = config.apiKey;
        }

        const response = await fetchFn(url, {
          method,
          headers,
          body: options.body !== undefined ? JSON.stringify(options.body) : undefined,
          signal: controller.signal,
        });

        clearTimeout(timer);

        const rawText = await response.text();
        let parsed: unknown = undefined;
        if (rawText) {
          try {
            parsed = JSON.parse(rawText);
          } catch {
            parsed = rawText;
          }
        }

        if (!response.ok) {
          const err = new SlynSyncError(
            `slyn-sync ${method} ${path} failed with HTTP ${response.status}`,
            response.status,
            parsed
          );
          if (isRetryableStatus(response.status) && attempt < maxRetries) {
            lastError = err;
            await sleep(baseBackoffMs * Math.pow(2, attempt));
            continue;
          }
          throw err;
        }

        return parsed as T;
      } catch (err) {
        clearTimeout(timer);
        if (err instanceof SlynSyncError && !isRetryableStatus(err.status)) {
          throw err;
        }
        lastError = err;
        if (attempt < maxRetries) {
          await sleep(baseBackoffMs * Math.pow(2, attempt));
          continue;
        }
      }
    }

    throw lastError instanceof Error ? lastError : new Error(String(lastError));
  }

  return {
    getHealth(): Promise<HealthResponse> {
      return request<HealthResponse>("/health", { method: "GET", auth: false });
    },

    getInventory(): Promise<InventoryListResponse> {
      return request<InventoryListResponse>("/api/v1/inventory", { method: "GET" });
    },

    adjustInventory(req: AdjustInventoryRequest): Promise<AdjustInventoryResponse> {
      const payload: AdjustInventoryRequest = {
        ...req,
        idempotency_key: req.idempotency_key ?? generateIdempotencyKey(),
      };
      return request<AdjustInventoryResponse>("/api/v1/inventory/adjust", {
        method: "POST",
        body: payload,
      });
    },

    mapListing(req: MapListingRequest): Promise<MapListingResponse> {
      return request<MapListingResponse>("/api/v1/listings/map", {
        method: "POST",
        body: req,
      });
    },

    bootstrapMeeshoCatalog(): Promise<BootstrapResponse> {
      return request<BootstrapResponse>("/api/v1/channels/meesho/bootstrap", {
        method: "POST",
      });
    },

    triggerSync(): Promise<SyncSummary> {
      return request<SyncSummary>("/api/v1/sync", { method: "POST" });
    },

    getAuditLog(): Promise<AuditResponse> {
      return request<AuditResponse>("/api/v1/audit", { method: "GET" });
    },

    updateMeeshoSession(req: UpdateSessionRequest): Promise<UpdateSessionResponse> {
      return request<UpdateSessionResponse>("/api/v1/channels/meesho/session", {
        method: "POST",
        body: req,
      });
    },

    getSyncStatus(): Promise<SystemStatusResponse> {
      return request<SystemStatusResponse>("/api/v1/status", { method: "GET" });
    },

    autoReconnectChannel(channel: "MEESHO" | "FLIPKART" | string): Promise<ReconnectResponse> {
      return request<ReconnectResponse>(`/api/v1/sessions/${encodeURIComponent(channel.toLowerCase())}/auto-reconnect`, {
        method: "POST",
      });
    },

    reconnectChannelManual(
      channel: "MEESHO" | "FLIPKART" | string,
      cookieHeader: string,
      retrigger = true
    ): Promise<ReconnectResponse> {
      return request<ReconnectResponse>(`/api/v1/sessions/${encodeURIComponent(channel.toLowerCase())}`, {
        method: "POST",
        body: { cookie_header: cookieHeader, retrigger },
      });
    },

    retriggerAllSync(): Promise<ReconnectResponse> {
      return request<ReconnectResponse>("/api/v1/recovery/retrigger-all", {
        method: "POST",
      });
    },

    linkMultiChannelListing(req: LinkMultiChannelRequest): Promise<{ status: string }> {
      return request<{ status: string }>("/api/v1/listings/link", {
        method: "POST",
        body: req,
      });
    },
  };
}

export type SlynSyncClient = ReturnType<typeof createSlynSyncClient>;

/**
 * Convenience default client configured from Next.js environment variables
 * (SLYN_SYNC_BASE_URL / NEXT_PUBLIC_SLYN_SYNC_URL and SLYN_SYNC_API_KEY).
 */
function getDefaultClient(): SlynSyncClient {
  const baseUrl =
    process.env.SLYN_SYNC_BASE_URL ||
    process.env.NEXT_PUBLIC_SLYN_SYNC_URL ||
    "http://127.0.0.1:8085";
  const apiKey = process.env.SLYN_SYNC_API_KEY || "";
  return createSlynSyncClient({ baseUrl, apiKey });
}

export const getHealth = () => getDefaultClient().getHealth();
export const getInventory = () => getDefaultClient().getInventory();
export const adjustInventory = (req: AdjustInventoryRequest) => getDefaultClient().adjustInventory(req);
export const mapListing = (req: MapListingRequest) => getDefaultClient().mapListing(req);
export const bootstrapMeeshoCatalog = () => getDefaultClient().bootstrapMeeshoCatalog();
export const triggerSync = () => getDefaultClient().triggerSync();
export const getAuditLog = () => getDefaultClient().getAuditLog();
export const updateMeeshoSession = (req: UpdateSessionRequest) => getDefaultClient().updateMeeshoSession(req);
export const getSyncStatus = () => getDefaultClient().getSyncStatus();
export const autoReconnectChannel = (channel: "MEESHO" | "FLIPKART" | string) =>
  getDefaultClient().autoReconnectChannel(channel);
export const reconnectChannelManual = (
  channel: "MEESHO" | "FLIPKART" | string,
  cookieHeader: string,
  retrigger = true
) => getDefaultClient().reconnectChannelManual(channel, cookieHeader, retrigger);
export const retriggerAllSync = () => getDefaultClient().retriggerAllSync();
export const linkMultiChannelListing = (req: LinkMultiChannelRequest) =>
  getDefaultClient().linkMultiChannelListing(req);
