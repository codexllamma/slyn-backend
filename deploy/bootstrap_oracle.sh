#!/usr/bin/env bash
set -euo pipefail

# Idempotent Oracle Cloud Ampere A1 (linux/arm64) bootstrap script for slyn-sync.
# Usage: sudo ./deploy/bootstrap_oracle.sh

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
TARGET_DIR="/opt/slyn-sync"
DATA_DIR="${TARGET_DIR}/data"
ENV_FILE="${TARGET_DIR}/.env"
COMPOSE_SRC="${SCRIPT_DIR}/docker-compose.prod.yml"
COMPOSE_DST="${TARGET_DIR}/docker-compose.prod.yml"

echo "==> Creating ${DATA_DIR} with non-root container UID:GID 10001:10001..."
mkdir -p "${DATA_DIR}"
chown -R 10001:10001 "${DATA_DIR}"
chmod 750 "${DATA_DIR}"

if [[ -f "${COMPOSE_SRC}" ]]; then
  echo "==> Copying ${COMPOSE_SRC} -> ${COMPOSE_DST}..."
  cp "${COMPOSE_SRC}" "${COMPOSE_DST}"
else
  echo "WARNING: ${COMPOSE_SRC} not found next to script; ensure ${COMPOSE_DST} is placed manually." >&2
fi

if [[ ! -f "${ENV_FILE}" ]]; then
  echo "==> Generating initial ${ENV_FILE}..."
  GENERATED_KEY="$(openssl rand -hex 24 2>/dev/null || tr -dc 'a-f0-9' </dev/urandom | head -c 48)"
  NOW_MS="$(( $(date +%s) * 1000 ))"
  if [[ -f "${REPO_ROOT}/.env.example" ]]; then
    cp "${REPO_ROOT}/.env.example" "${ENV_FILE}"
    sed -i -E "s|^OMS_API_KEY=.*|OMS_API_KEY=${GENERATED_KEY}|" "${ENV_FILE}"
    sed -i -E "s|^SYSTEM_LAUNCH_AT_MS=.*|SYSTEM_LAUNCH_AT_MS=${NOW_MS}|" "${ENV_FILE}"
  else
    cat > "${ENV_FILE}" <<EOF
PORT=8085
DB_PATH=/data/slyn.db
COOKIE_FILE=/data/meesho_cookies.json
OMS_API_KEY=${GENERATED_KEY}
ALLOWED_ORIGINS=https://slynn.vercel.app
DEV_MODE=false
SHADOW_MODE=true
CANARY_SKUS=
POLL_INTERVAL=4m
SYSTEM_LAUNCH_AT_MS=${NOW_MS}
MEESHO_BASE_URL=https://supplier.meesho.com
MEESHO_SUPPLIER_ID=3668114
MEESHO_IDENTIFIER=nyxd7
MEESHO_SUPPLIER_NAME=HIÈR
MEESHO_PUSH_DELAY_MS=350
MEESHO_COOKIE_HEADER=
SESSION_REFRESH_CMD=
ALERT_WEBHOOK_URL=
EOF
  fi
  chmod 600 "${ENV_FILE}"
  echo "==> Created ${ENV_FILE} with generated OMS_API_KEY and SYSTEM_LAUNCH_AT_MS=${NOW_MS}."
else
  echo "==> Existing ${ENV_FILE} preserved (no changes made)."
fi

cat <<'EOF'

====================================================================
NEXT STEPS ON ORACLE CLOUD AMPERE A1 VM
====================================================================

1. Append the following block to /etc/caddy/Caddyfile (replace sync.yourdomain.com):

sync.yourdomain.com {
	encode gzip

	reverse_proxy 127.0.0.1:8085 {
		header_up Host {host}
		header_up X-Real-IP {remote_host}
		header_up X-Forwarded-For {remote_host}
		header_up X-Forwarded-Proto {scheme}
	}

	header {
		Strict-Transport-Security "max-age=31536000; includeSubDomains"
		X-Content-Type-Options "nosniff"
	}
}

Then reload Caddy:
  sudo caddy validate --config /etc/caddy/Caddyfile && sudo systemctl reload caddy

2. Firewall check (keep port 8085 loopback-only; allow only 80/443 publicly):
   - Docker Compose binds strictly to 127.0.0.1:8085:8085 so port 8085 is NOT exposed externally.
   - Verify with iptables / UFW:
       sudo iptables -L INPUT -n --line-numbers | grep -E '80|443|8085' || true
       sudo ufw status verbose 2>/dev/null || true
   - Confirm 8085 is only bound on loopback once running:
       ss -tlnp | grep 8085   # Expected: 127.0.0.1:8085

3. Deploy from GitHub Actions:
   Trigger "CI & Oracle ARM64 Deploy" via workflow_dispatch (manual trigger).
   Verify health:
       curl -fsS http://127.0.0.1:8085/health
====================================================================
EOF
