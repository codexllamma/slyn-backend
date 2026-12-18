"use server";

import {
  createSlynSyncClient,
  type AdjustInventoryResponse,
  type BootstrapResponse,
  type InventoryItem,
  type LinkMultiChannelRequest,
  type ReconnectResponse,
  type SyncSummary,
  type SystemStatusResponse,
} from "./slynSyncClient";

function getServerClient() {
  const baseUrl = process.env.SLYN_SYNC_URL || process.env.SLYN_SYNC_BASE_URL;
  const apiKey = process.env.SLYN_SYNC_API_KEY;

  if (!baseUrl) {
    throw new Error("SLYN_SYNC_URL is not configured in server environment variables.");
  }
  if (!apiKey) {
    throw new Error("SLYN_SYNC_API_KEY is not configured in server environment variables.");
  }

  return createSlynSyncClient({
    baseUrl,
    apiKey,
    timeoutMs: 12_000,
    maxRetries: 3,
  });
}

/**
 * Records an offline POS sale (deducts qty from master_inventory and queues debounced marketplace push).
 */
export async function recordOfflineSale(
  productId: string,
  qty: number,
  idempotencyKey?: string
): Promise<AdjustInventoryResponse> {
  if (!productId || !Number.isInteger(qty) || qty <= 0) {
    throw new Error("recordOfflineSale requires a valid productId and positive integer qty.");
  }
  const client = getServerClient();
  return client.adjustInventory({
    product_id: productId,
    delta: -qty,
    reason: "offline_pos_sale",
    idempotency_key: idempotencyKey,
  });
}

/**
 * Applies a manual stock delta (positive restock or negative shrinkage/sale) from the OMS UI.
 */
export async function adjustStockManual(
  productId: string,
  delta: number,
  reason = "oms_manual_adjust",
  idempotencyKey?: string
): Promise<AdjustInventoryResponse> {
  if (!productId || !Number.isInteger(delta) || delta === 0) {
    throw new Error("adjustStockManual requires a valid productId and non-zero integer delta.");
  }
  const client = getServerClient();
  return client.adjustInventory({
    product_id: productId,
    delta,
    reason,
    idempotency_key: idempotencyKey,
  });
}

/**
 * Triggers an immediate serialized sync tick across all registered marketplace drivers.
 */
export async function syncNow(): Promise<SyncSummary> {
  const client = getServerClient();
  return client.triggerSync();
}

/**
 * One-click auto-bootstrap of unmapped live Meesho catalog variations into slyn-sync.
 */
export async function bootstrapCatalog(): Promise<BootstrapResponse> {
  const client = getServerClient();
  return client.bootstrapMeeshoCatalog();
}

/**
 * Fetches master inventory and per-channel sync status snapshots for the OMS dashboard.
 */
export async function fetchSyncedInventory(): Promise<InventoryItem[]> {
  const client = getServerClient();
  const res = await client.getInventory();
  return res.items ?? [];
}

/**
 * Fetches per-channel session health and queued outbox retry count.
 */
export async function getSyncStatus(): Promise<SystemStatusResponse> {
  const client = getServerClient();
  return client.getSyncStatus();
}

/**
 * Tier 2 one-click recovery: triggers Playwright relogin, verifies session, and drains queued outbox pushes.
 */
export async function autoReconnectChannel(
  channel: "MEESHO" | "FLIPKART" | string
): Promise<ReconnectResponse> {
  const client = getServerClient();
  return client.autoReconnectChannel(channel);
}

/**
 * Tier 3 manual cookie override: hot-reloads pasted Cookie header and optionally retriggers queued syncs.
 */
export async function reconnectChannelManual(
  channel: "MEESHO" | "FLIPKART" | string,
  cookieHeader: string,
  retrigger = true
): Promise<ReconnectResponse> {
  const client = getServerClient();
  return client.reconnectChannelManual(channel, cookieHeader, retrigger);
}

/**
 * Resets all FAILED/DEAD_LETTER outbox rows to PENDING and runs an immediate sync tick.
 */
export async function retriggerAllSync(): Promise<ReconnectResponse> {
  const client = getServerClient();
  return client.retriggerAllSync();
}

/**
 * Maps a single OMS product_id to both Meesho and/or Flipkart listings for cross-channel fan-out.
 */
export async function linkMultiChannelListing(
  req: LinkMultiChannelRequest
): Promise<{ status: string }> {
  const client = getServerClient();
  return client.linkMultiChannelListing(req);
}
