# Slyn Sync (`slyn-sync`)

Two-way inventory and order synchronization daemon in Go (`1.26`, `CGO_ENABLED=0`, `modernc.org/sqlite` WAL) bridging the Slyn OMS (`https://slynn.vercel.app`) and marketplace channels (`MEESHO` V1 active, `FLIPKART` V2 stubbed).

## Quick Start — Local Docker Testing (`slyn-sync` + `meesho-twin`)

1. Start both `meesho-twin` (`:9090`) and `slyn-sync` (`:8085`) on a shared Docker bridge network:
   ```bash
   docker compose -f docker-compose.local.yml up --build
   ```

2. Verify health:
   ```bash
   curl -fsS http://127.0.0.1:9090/health
   curl -fsS http://127.0.0.1:8085/health
   ```

3. Inspect `meesho-twin` seeded state and push its active session cookie into `slyn-sync`:
   ```bash
   curl -s http://127.0.0.1:9090/twin/state
   ```
   Copy `active_session_id` from `/twin/state` and register it with `slyn-sync`:
   ```bash
   curl -X POST http://127.0.0.1:8085/api/v1/channels/meesho/session \
     -H "X-API-Key: local-dev-oms-key" \
     -H "Content-Type: application/json" \
     -d '{"cookie_header":"connect.sid=twin-sid-initial-001; current_az_identifier=nyxd7; s_id=3668114"}'
   ```

4. Map a listing and trigger an immediate sync:
   ```bash
   curl -X POST http://127.0.0.1:8085/api/v1/listings/map \
     -H "X-API-Key: local-dev-oms-key" \
     -H "Content-Type: application/json" \
     -d '{"product_id":"p1","norm_sku":"white-corduroy-s","initial_stock":10,"channel":"MEESHO","catalog_id":614352999,"external_product_id":1153613647,"variation_id":3,"style_id":"Y5e_udQU","sku_id":"WHITE-CORDUROY-S","variation_label":"S"}'

   curl -X POST http://127.0.0.1:8085/api/v1/sync \
     -H "X-API-Key: local-dev-oms-key"
   ```

5. Exercise chaos scenarios against `meesho-twin`:
   - Spawn order: `POST http://127.0.0.1:9090/twin/orders/spawn`
   - Cancel order: `POST http://127.0.0.1:9090/twin/orders/cancel`
   - Return in-transit: `POST http://127.0.0.1:9090/twin/returns/intransit`
   - Return delivered: `POST http://127.0.0.1:9090/twin/returns/deliver`
   - Manual UI drift: `POST http://127.0.0.1:9090/twin/drift`
   - Simulated outage: `POST http://127.0.0.1:9090/twin/outage`
   - Session expiry: `POST http://127.0.0.1:9090/twin/expire-session`

## Running Tests Locally

```bash
go vet ./...
go test -race -v ./...
CGO_ENABLED=0 go build ./cmd/server
CGO_ENABLED=0 go build ./cmd/meesho-twin
```

## Production Deployment (Oracle Cloud Ampere A1 `linux/arm64`)

1. Copy `deploy/docker-compose.prod.yml` and `.env.example` (as `.env`) to `/opt/slyn-sync/` on the Oracle VM.
2. Configure Caddy using `deploy/Caddyfile.example` to reverse-proxy HTTPS to `127.0.0.1:8085`.
3. Configure GitHub Secrets (`ORACLE_HOST`, `ORACLE_USER`, `ORACLE_SSH_KEY`).
4. Trigger **CI & Oracle ARM64 Deploy** manually via `workflow_dispatch` in GitHub Actions only after local Docker verification passes.
