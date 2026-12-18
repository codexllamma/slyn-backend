# Slyn Sync (`slyn-sync`) — Locked API & Schema Contracts

> Source of truth extracted from `slyn_sync_master_plan_contracts.md` (Sections 3, 4, 5).

## 1. Meesho Seller Panel HTTP Contracts (`supplier.meesho.com`)

### Identity
- `supplier_id`: `3668114`
- `identifier`: `"nyxd7"`
- `user_id`: `"cbd69638-e8ed-4675-8794-bf20adec7b0a"`
- `supplier_name`: `"HIÈR"`

### Common Headers
All Meesho requests send:
- `accept: application/json, text/plain, */*`
- `accept-language: en-US,en;q=0.9,en-IN;q=0.8`
- `browser-id: NnkgKyAyM2ggKyAxNm9vMDE2b21vbw==`
- `client-type: d-web`
- `origin: https://supplier.meesho.com`

Endpoint-specific headers:
- `/api/container/*`: `identifier: login`, `client-package-version: 1.2.0`, `content-type: application/json;charset=UTF-8`
- `/api/services/catalogManagement/*`: `identifier: nyxd7`, `client-version: v1`, `content-type: application/json;charset=UTF-8`
- `/api/fulfillment/*`: `identifier: nyxd7`, `client-package-version: 1.0.9`, `content-type: application/json`

### Endpoints
1. `POST {BASE_URL}/api/container/user/v2-login`
2. `POST {BASE_URL}/api/container/supplier/fetch-registration-status` (body: `[]`; healthy iff HTTP 200 and `decodedToken.valid == 1`)
3. `POST {BASE_URL}/api/services/catalogManagement/fetchAllStockV2Catalogs` (paginate `offset += limit` until `len(catalogs) < limit`; composite key `(catalog.id, product.id, product.variation_id)`)
4. `POST {BASE_URL}/api/services/catalogManagement/updateStock` (**CRITICAL:** `variation.inventory` MUST be a JSON string e.g. `"4"`; `catalog_id`, `product_id`, `variation_id`, `supplier_id` are integers; pace with `MEESHO_PUSH_DELAY_MS`)
5. `POST {BASE_URL}/api/fulfillment/orders` (`status: 1, type: "pending"` and `status: 5, type: "cancelled"`; paginate via `cursor`; `sub_order_num` is canonical `order_item_id`; parse `created_iso` with `"2006-01-02T15:04:05-0700"` fallback `time.RFC3339`; NEVER join on `subOrders[].product_id`, always join via `(LOWER(sku_id)=LOWER(product_sku) OR LOWER(style_id)=LOWER(product_sku)) AND LOWER(variation_label)=LOWER(variation)`)
6. `POST {BASE_URL}/api/fulfillment/returnRto/fetchReturnClaims` (always `"screenType": "returns"`, never `"claims"`; poll `"intransit"` -> `RETURN_IN_TRANSIT` and `"delivered"` [tolerate `"completed"`] -> `RETURN_DELIVERED`)

## 2. OMS ↔ `slyn-sync` REST API Contract

- Auth: `X-API-Key: <OMS_API_KEY>` required on all `/api/v1/*` routes; `GET /health` is public.
- CORS: `https://slynn.vercel.app` (plus `http://localhost:3000` when `DEV_MODE=true`), methods `GET, POST, PUT, OPTIONS`, headers `Content-Type, X-API-Key`.

| Method & Path | Purpose |
| :--- | :--- |
| `GET /health` | Liveness, `shadow_mode`, `meesho_session_valid`, `last_sync_at` |
| `GET /api/v1/inventory` | Master inventory + per-channel snapshot status |
| `POST /api/v1/inventory/adjust` | Atomic delta / set_stock adjustment + async push trigger |
| `POST /api/v1/sync` | Serialized immediate sync tick |
| `GET /api/v1/channels/meesho/catalog` | Live Meesho catalog variation rows |
| `POST /api/v1/listings/map` | Bind OMS `product_id` to Meesho listing tuple |
| `POST /api/v1/channels/meesho/session` | Hot-reload cookies (`cookie_header` or JSON cookie array) |
| `GET /api/v1/audit` | Latest 100 `sync_audit_log` + `channel_orders` rows |

## 3. SQLite WAL Ledger & Invariants

- Driver: `modernc.org/sqlite`, `CGO_ENABLED=0`, `db.SetMaxOpenConns(1)`, Unix ms timestamps (`int64`).
- Tables: `master_inventory`, `channel_listings`, `channel_snapshot`, `channel_orders`, `sync_audit_log`.
- Invariants:
  1. Launch watermark: ignore deductions where `order_created_at < system_launch_at`.
  2. Deduplicated deduction (`PLACED`/`SHIPPED`/`RETURN_IN_TRANSIT`): deduct once iff `deducted_at IS NULL`.
  3. In-transit return hold: `RETURN_IN_TRANSIT` never restocks.
  4. Deduplicated restock (`CANCELLED`/`RETURN_DELIVERED`): restock once iff `deducted_at IS NOT NULL AND restocked_at IS NULL AND status_updated_at >= order_created_at`.
  5. Outbound push selection: `last_pushed_at == 0 || updated_at > last_pushed_at || stock != last_pushed_stock || sync_status == 'DRIFT'`.
  6. Shadow & Canary guards: `SHADOW_MODE=true` logs exact payload and sets `SHADOW` with zero `updateStock` HTTP calls; `CANARY_SKUS` restricts live writes to allowlist.
  7. 10-minute drift grace window: flag `DRIFT` only when `last_pushed_at > 0 && now_ms - last_pushed_at >= 600000 && live_stock != master_stock`.
