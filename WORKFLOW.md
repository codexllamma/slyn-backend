# Slyn Sync (`slyn-sync`) — Build & Engineering Workflow Log

> Live engineering record maintained during implementation from `slyn_sync_master_plan_contracts.md` (Section 7).
> Purpose: Preserve complete architectural context, file inventory, invariants, design decisions, and verification outcomes.

---

## Architecture Overview

`slyn-sync` is a zero-CGO Go 1.26+ two-way inventory and order synchronization service bridging the Slyn OMS (`https://slynn.vercel.app`) and marketplace channels (Meesho V1 active, Flipkart V2 stubbed behind `ChannelDriver`).

```text
OMS (slynn.vercel.app)
   │  REST + X-API-Key + CORS
   ▼
internal/api (net/http 1.22+ method router)
   │
   ├──► internal/ledger (SQLite WAL, modernc.org/sqlite, MaxOpenConns=1)
   │       ├── master_inventory
   │       ├── channel_listings
   │       ├── channel_snapshot
   │       ├── channel_orders
   │       └── sync_audit_log
   │
   └──► internal/engine (mutex-serialized RunTick, 4m poll, 20m heartbeat)
           │
           └──► internal/drivers.ChannelDriver
                   ├── internal/drivers/meesho (live HTTP + cookie persistence + refresh hook)
                   └── internal/drivers/flipkart (V2 compile-safe stub)

Local Test Twin:
internal/mock (MeeshoTwin) + cmd/meesho-twin (:9090 + /twin/* chaos API)
```

---

## Complete File Inventory

| File | Phase | Responsibility |
| :--- | :--- | :--- |
| [go.mod](file:///C:/shivam/code/slyn-backend/go.mod) | Phase 0 | Go module `slyn-sync` with `modernc.org/sqlite` v1.64.0 (zero-CGO) |
| [CONTRACTS.md](file:///C:/shivam/code/slyn-backend/CONTRACTS.md) | Phase 0 | Locked Meesho, OMS API, and SQLite state-machine contracts |
| [internal/config/config.go](file:///C:/shivam/code/slyn-backend/internal/config/config.go) | Phase 0 | Typed env var loader (`PORT`, `DB_PATH`, `SHADOW_MODE`, `CANARY_SKUS`, `MEESHO_*`, etc.) |
| [internal/ledger/ledger.go](file:///C:/shivam/code/slyn-backend/internal/ledger/ledger.go) | Phase 1 | SQLite WAL 4-table ledger + audit log, `Clock` interface, all 7 invariants |
| [internal/drivers/driver.go](file:///C:/shivam/code/slyn-backend/internal/drivers/driver.go) | Phase 3 | Channel-agnostic `ChannelDriver` interface & DTOs |
| [internal/drivers/meesho/client.go](file:///C:/shivam/code/slyn-backend/internal/drivers/meesho/client.go) | Phase 3 | Live Meesho HTTP client, exact headers, pagination, string-inventory `updateStock`, cookie persistence/hot-reload, 401/403 `SESSION_REFRESH_CMD` retry |
| [internal/drivers/meesho/exec_windows.go](file:///C:/shivam/code/slyn-backend/internal/drivers/meesho/exec_windows.go) | Phase 3 | Windows `SESSION_REFRESH_CMD` runner (`cmd.exe /C` via `SysProcAttr.CmdLine`) |
| [internal/drivers/meesho/exec_unix.go](file:///C:/shivam/code/slyn-backend/internal/drivers/meesho/exec_unix.go) | Phase 3 | Unix `SESSION_REFRESH_CMD` runner (`sh -c`) |
| [internal/drivers/flipkart/stub.go](file:///C:/shivam/code/slyn-backend/internal/drivers/flipkart/stub.go) | Phase 3 | V2 compile-safe Flipkart stub returning `ErrNotImplemented` |
| [internal/mock/meesho_twin.go](file:///C:/shivam/code/slyn-backend/internal/mock/meesho_twin.go) | Phase 2 | Full in-memory + HTTP Meesho mimic server with strict header/cookie/string-inventory checks and chaos controls |
| [cmd/meesho-twin/main.go](file:///C:/shivam/code/slyn-backend/cmd/meesho-twin/main.go) | Phase 2 | Standalone `:9090` twin binary with `/twin/*` chaos endpoints |
| [internal/engine/engine.go](file:///C:/shivam/code/slyn-backend/internal/engine/engine.go) | Phase 3 / Hardening | Multi-channel (`[]drivers.ChannelDriver`) mutex-guarded `RunTick`, `PushOnly`, debounced `SchedulePush` coalescing, background 4m sync + 20m heartbeat, `SHADOW_MODE` & `CANARY_SKUS` guards |
| [internal/engine/alerts.go](file:///C:/shivam/code/slyn-backend/internal/engine/alerts.go) | Hardening (Part 3) | Deduplicated `ALERT_WEBHOOK_URL` JSON POST alerter (max 1 alert per 30m per alert type: `SESSION_EXPIRED`, `CONSECUTIVE_TICK_FAILURES`, `DRIFT_DETECTED`) |
| [internal/api/server.go](file:///C:/shivam/code/slyn-backend/internal/api/server.go) | Phase 3 / Hardening | OMS REST API (`/health`, `/api/v1/*`, `/api/v1/channels/meesho/bootstrap`), CORS, `X-API-Key` auth, idempotent adjust + debounced push |
| [cmd/server/main.go](file:///C:/shivam/code/slyn-backend/cmd/server/main.go) | Phase 3 | Production server entrypoint with multi-channel driver wiring and graceful `SIGINT`/`SIGTERM` shutdown |
| [internal/engine/engine_test.go](file:///C:/shivam/code/slyn-backend/internal/engine/engine_test.go) | Phase 2 / Hardening | All 7 core invariant tests + multi-page pagination/clamping + debounced coalescing/idempotency + multi-channel/alert deduplication tests |
| [internal/api/server_test.go](file:///C:/shivam/code/slyn-backend/internal/api/server_test.go) | Phase 2/3 / Hardening | OMS API auth, CORS preflight, cookie hot-swap, bootstrap, idempotent adjust replay, and twin wire-rejection tests |
| [e2e/e2e_docker_test.go](file:///C:/shivam/code/slyn-backend/e2e/e2e_docker_test.go) | Hardening (Part 2) | Build-tagged (`//go:build e2e`) black-box Docker Compose E2E suite including container restart WAL persistence |
| [integrations/nextjs/slynSyncClient.ts](file:///C:/shivam/code/slyn-backend/integrations/nextjs/slynSyncClient.ts) | Hardening (Part 1) | Typed Next.js client for `slynn.vercel.app` with auto `crypto.randomUUID()` idempotency keys, timeout, and exponential backoff retries |
| [integrations/nextjs/actions.ts](file:///C:/shivam/code/slyn-backend/integrations/nextjs/actions.ts) | Go-Live Prep | Next.js `"use server"` actions (`recordOfflineSale`, `adjustStockManual`, `syncNow`, `bootstrapCatalog`, `fetchSyncedInventory`) |
| [integrations/nextjs/README_INTEGRATION.md](file:///C:/shivam/code/slyn-backend/integrations/nextjs/README_INTEGRATION.md) | Go-Live Prep | Drop-in instructions and Vercel environment variable checklist |
| [deploy/docker-compose.live-local.yml](file:///C:/shivam/code/slyn-backend/deploy/docker-compose.live-local.yml) | Go-Live Prep | Local live-Meesho Docker Compose stack bound to `127.0.0.1:8085` with `./data:/data` and `.env` |
| [deploy/bootstrap_oracle.sh](file:///C:/shivam/code/slyn-backend/deploy/bootstrap_oracle.sh) | Go-Live Prep | Idempotent Oracle Ampere A1 (`linux/arm64`) VM bootstrap (`10001:10001` permissions, `.env`, Caddy + firewall instructions) |
| [scripts/gate2_shadow.ps1](file:///C:/shivam/code/slyn-backend/scripts/gate2_shadow.ps1) | Go-Live Prep | Windows PowerShell Gate 2 Shadow Mode launcher, cookie hot-loader, bootstrapper, and summary reporter |
| [scripts/gate2_shadow.sh](file:///C:/shivam/code/slyn-backend/scripts/gate2_shadow.sh) | Go-Live Prep | Linux/macOS Bash Gate 2 Shadow Mode launcher, cookie hot-loader, bootstrapper, and summary reporter |
| [scripts/gate3_canary.ps1](file:///C:/shivam/code/slyn-backend/scripts/gate3_canary.ps1) | Go-Live Prep | Windows PowerShell Gate 3 single-SKU canary toggle and controlled `+1`/`-1` live push verifier |
| [scripts/gate3_canary.sh](file:///C:/shivam/code/slyn-backend/scripts/gate3_canary.sh) | Go-Live Prep | Linux/macOS Bash Gate 3 single-SKU canary toggle and controlled `+1`/`-1` live push verifier |
| [Dockerfile](file:///C:/shivam/code/slyn-backend/Dockerfile) | Phase 4 | Multi-stage `CGO_ENABLED=0` build (`golang:1.26-alpine` -> `alpine:3.20`, non-root user, `/data`, `:8085`) |
| [Dockerfile.twin](file:///C:/shivam/code/slyn-backend/Dockerfile.twin) | Phase 4 | Multi-stage `CGO_ENABLED=0` build for `meesho-twin` (`:9090`) |
| [docker-compose.local.yml](file:///C:/shivam/code/slyn-backend/docker-compose.local.yml) | Phase 4 | Local Docker bridge stack running `meesho-twin` + `slyn-sync` together |
| [deploy/docker-compose.prod.yml](file:///C:/shivam/code/slyn-backend/deploy/docker-compose.prod.yml) | Phase 4 | Oracle Ampere A1 (`linux/arm64`) compose bound to `127.0.0.1:8085` |
| [deploy/Caddyfile.example](file:///C:/shivam/code/slyn-backend/deploy/Caddyfile.example) | Phase 4 | Caddy HTTPS reverse proxy to `127.0.0.1:8085` |
| [deploy/scripts/refresh_meesho_session.mjs](file:///C:/shivam/code/slyn-backend/deploy/scripts/refresh_meesho_session.mjs) | Phase 4 | Playwright `launchPersistentContext` cookie refresher for `supplier.meesho.com` |
| [.github/workflows/deploy.yml](file:///C:/shivam/code/slyn-backend/.github/workflows/deploy.yml) | Phase 4 | CI test gate -> multi-arch GHCR push -> `workflow_dispatch`-only Oracle SSH deploy |
| [.env.example](file:///C:/shivam/code/slyn-backend/.env.example) | Phase 4 | Production/local environment variable template |
| [.gitignore](file:///C:/shivam/code/slyn-backend/.gitignore) | Phase 4 | Ignores binaries, SQLite WAL files, cookies, and `.env` |
| [README.md](file:///C:/shivam/code/slyn-backend/README.md) | Phase 4 | Local Docker testing, chaos endpoint usage, and Oracle deploy guide |

---

## Implemented State-Machine & Wire Invariants

1. **String Inventory Wire Fidelity (`updateStock`):** `BuildUpdateStockPayload` serializes `variation.inventory` as a JSON string (`"4"`), while `catalog_id`, `product_id`, `variation_id`, and `supplier_id` remain integers. `MeeshoTwin.handleUpdateStock` explicitly rejects numeric `variation.inventory` with `400 Bad Request`.
2. **Order Resolution Rule:** `Ledger.ResolveMeeshoListing` never joins on `subOrders[].product_id` (alphanumeric fulfillment hash); it resolves strictly via `(LOWER(sku_id)=LOWER(product_sku) OR LOWER(style_id)=LOWER(product_sku)) AND LOWER(variation_label)=LOWER(variation)`.
3. **Timestamp Parsing:** `parseMeeshoTimestamp` parses `"2006-01-02T15:04:05-0700"` with `time.RFC3339` fallback.
4. **Return Safety:** `PollReturns` always passes `"screenType": "returns"` (never `"claims"`), tolerates `"delivered"` and `"completed"` for `RETURN_DELIVERED`, and keeps stock deducted on `RETURN_IN_TRANSIT`.
5. **Single-Writer SQLite WAL:** `modernc.org/sqlite` opened with `journal_mode(WAL)`, `busy_timeout(5000)`, `foreign_keys(ON)`, and `db.SetMaxOpenConns(1)`.
6. **Idempotent Deductions & Restocks:** `deducted_at` / `restocked_at` + `systemLaunchAtMs` watermark prevent double-deduction, double-restock, pre-launch deductions, and unseen-cancel stock inflation.
7. **10-Minute Drift Grace Window & Self-Healing:** `VerifyLiveSnapshot` flags `DRIFT` only when `last_pushed_at > 0 && nowMs - last_pushed_at >= 600000 && liveStock != masterStock`; the next `RunTick` overwrites marketplace stock back to SQLite's authoritative value.
8. **Shadow & Canary Guards:** `SHADOW_MODE=true` logs exact `updateStock` JSON payloads and sets `sync_status='SHADOW'` without issuing HTTP `POST /updateStock`; `CANARY_SKUS` gates live writes to the allowlist.

---

## Morning Verification Report (Overnight Hardening, Multi-Channel & Black-Box Docker Pass)

### Hardened Features Implemented (Strictly Local / Dockerized)
1. **Webhook Retry Idempotency (`POST /api/v1/inventory/adjust`):**
   - Added SQLite table `inventory_adjustments(idempotency_key TEXT PRIMARY KEY, product_id TEXT, delta INTEGER, set_stock INTEGER, created_at INTEGER)` in [internal/ledger/ledger.go](file:///C:/shivam/code/slyn-backend/internal/ledger/ledger.go).
   - Replaying the same `idempotency_key` returns `200 OK` with the current stock and `"replayed": true` without re-applying the delta or triggering redundant outbound pushes.
2. **One-Click Catalog Auto-Bootstrap (`POST /api/v1/channels/meesho/bootstrap`):**
   - Protected by `X-API-Key`; fetches live variations via `FetchLiveCatalog()`, generates deterministic `meesho:<catalog_id>:<product_id>:<variation_id>` IDs for unmapped items, and bulk-seeds `master_inventory`, `channel_listings`, and `channel_snapshot` in one atomic SQLite transaction while safely skipping already-mapped listings.
3. **Debounced Outbound Push Coalescing:**
   - Replaced per-request goroutine spawning in `POST /api/v1/inventory/adjust` with `Engine.SchedulePush()` (`200ms` default debounce window, cancelled cleanly on `Engine.Stop()`), coalescing rapid POS scan bursts into a single serialized outbound push.
4. **Pagination & Stock Floor Boundary Coverage:**
   - Added `TestMultiPageOrderPaginationAndStockFloorClamping` verifying 125 orders across 3 cursor pages (`limit=50`) with zero duplicates/drops and clamping stock strictly at `0` under excess deductions.
5. **Typed Next.js Client:**
   - Created [integrations/nextjs/slynSyncClient.ts](file:///C:/shivam/code/slyn-backend/integrations/nextjs/slynSyncClient.ts) exporting `createSlynSyncClient`, `adjustInventory`, `mapListing`, `bootstrapMeeshoCatalog`, `triggerSync`, `getInventory`, `getAuditLog`, `updateMeeshoSession`, and `getHealth` with automatic `crypto.randomUUID()` idempotency keys, `AbortController` timeouts, and exponential backoff retries.
6. **Multi-Channel Engine Loop & Deduplicated Webhook Alerts (Part 3):**
   - Refactored `engine.New` to accept `[]drivers.ChannelDriver` so `RunTick`, `PushOnly`, and background session heartbeats iterate across all registered channels (ready for V2 Flipkart drop-in).
   - Added `ALERT_WEBHOOK_URL` config and [internal/engine/alerts.go](file:///C:/shivam/code/slyn-backend/internal/engine/alerts.go) sending deduplicated JSON POST alerts (max 1 per 30 mins per alert type) on `SESSION_EXPIRED` (`401`/`403` after failed auto-refresh), `CONSECUTIVE_TICK_FAILURES` (3+ consecutive tick failures), and `DRIFT_DETECTED`.

### Exact Linux `-race` Test Gate Output (via Docker `golang:1.26-bookworm`)
> Note: Used `golang:1.26-bookworm` because `go.mod` uses `go 1.26.0` (required by `modernc.org/sqlite v1.64.0`). Executed via WSL2 Ubuntu Linux `dockerd` (`docker run --rm -v /mnt/c/shivam/code/slyn-backend:/app -w /app golang:1.26-bookworm go test -race -v -count=1 ./...`).

```text
=== RUN   TestOMSAPIAuthCORSAndSessionHotSwap
--- PASS: TestOMSAPIAuthCORSAndSessionHotSwap (64.75s)
PASS
ok  	slyn-sync/internal/api	65.779s
=== RUN   TestIdempotentOrderReplay
--- PASS: TestIdempotentOrderReplay (64.90s)
=== RUN   TestReturnLifecycle
--- PASS: TestReturnLifecycle (0.32s)
=== RUN   TestCancellationRestockAndUnseenCancel
--- PASS: TestCancellationRestockAndUnseenCancel (0.23s)
=== RUN   TestConcurrentOfflineAndOnlineSale
--- PASS: TestConcurrentOfflineAndOnlineSale (0.17s)
=== RUN   TestOutageRecovery
--- PASS: TestOutageRecovery (0.52s)
=== RUN   TestManualUIDriftSelfHealing
--- PASS: TestManualUIDriftSelfHealing (0.44s)
=== RUN   TestSessionExpiryAutoRecoveryAndShadowCanary
--- PASS: TestSessionExpiryAutoRecoveryAndShadowCanary (0.32s)
=== RUN   TestMultiPageOrderPaginationAndStockFloorClamping
--- PASS: TestMultiPageOrderPaginationAndStockFloorClamping (12.16s)
=== RUN   TestDebouncedPushCoalescingAndIdempotentAdjust
--- PASS: TestDebouncedPushCoalescingAndIdempotentAdjust (0.38s)
=== RUN   TestMultiChannelLoopAndDeduplicatedAlerts
--- PASS: TestMultiChannelLoopAndDeduplicatedAlerts (0.40s)
PASS
ok  	slyn-sync/internal/engine	80.870s
```
- **Exit Code:** `0` (zero race conditions, zero warnings).

### Exact Docker Compose Black-Box E2E Results (`e2e/e2e_docker_test.go`)
- Built both `slyn-sync` (`Dockerfile`) and `meesho-twin` (`Dockerfile.twin`) images cleanly and started `docker-compose.local.yml`.
- Verified over real HTTP against `127.0.0.1:8085` and `127.0.0.1:9090`:
  - Health checks on both containers + Meesho session hot-swap
  - One-click `POST /api/v1/channels/meesho/bootstrap` (initial create + idempotent skip on re-run)
  - Simulated Meesho order spawn + `POST /api/v1/sync` stock deduction in SQLite and `MeeshoTwin`
  - `POST /api/v1/inventory/adjust` with `idempotency_key` (deducts once on initial call, no-op on 3 replays, debounced push reflected in `MeeshoTwin`)
  - Container persistence: `docker compose -f docker-compose.local.yml restart slyn-sync`, waited for `/health`, confirmed SQLite WAL stock, `channel_orders` idempotency, and `inventory_adjustments` idempotency all survived restart with zero double-deductions
  - Clean teardown via `docker compose -f docker-compose.local.yml down -v`

```text
=== RUN   TestBlackBoxDockerStackE2E
--- PASS: TestBlackBoxDockerStackE2E (1.54s)
PASS
ok  	slyn-sync/e2e	1.547s
```
- **Exit Code:** `0`.

### Single Command to Start the Local Stack
```bash
docker compose -f docker-compose.local.yml up --build
```

---

## Go-Live Runbook (Exact 4 Commands)

1. **Gate 2 — Live Meesho Shadow Mode (read-only, zero live `updateStock` writes):**
   ```powershell
   # Ensure .env has OMS_API_KEY and MEESHO_COOKIE_HEADER set
   .\scripts\gate2_shadow.ps1          # Linux/macOS: ./scripts/gate2_shadow.sh
   ```
2. **Gate 3 — Controlled Single-SKU Live Canary (`+1` / `-1` verification):**
   ```powershell
   .\scripts\gate3_canary.ps1 "<sku_or_product_id>"   # Linux/macOS: ./scripts/gate3_canary.sh "<sku_or_product_id>"
   ```
3. **Oracle Cloud Ampere A1 (`linux/arm64`) VM One-Shot Bootstrap (run on the Oracle VM):**
   ```bash
   sudo ./deploy/bootstrap_oracle.sh
   ```
4. **Deploy to Oracle VM (manual GitHub Actions trigger after Caddy & `.env` are configured):**
   ```bash
   gh workflow run "CI & Oracle ARM64 Deploy" --ref main
   ```
