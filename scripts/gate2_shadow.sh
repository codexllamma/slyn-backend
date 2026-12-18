#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
ENV_FILE="${ENV_FILE:-${REPO_ROOT}/.env}"
COMPOSE_FILE="${REPO_ROOT}/deploy/docker-compose.live-local.yml"
BASE_URL="${SLYN_SYNC_URL:-http://127.0.0.1:8085}"

if [[ ! -f "${ENV_FILE}" ]]; then
  echo "ERROR: Missing ${ENV_FILE}. Copy .env.example to .env and set OMS_API_KEY and MEESHO_COOKIE_HEADER." >&2
  exit 1
fi

set -a
# shellcheck disable=SC1090
source "${ENV_FILE}"
set +a

if [[ -z "${OMS_API_KEY:-}" ]]; then
  echo "ERROR: OMS_API_KEY must be set in ${ENV_FILE}." >&2
  exit 1
fi
if [[ -z "${MEESHO_COOKIE_HEADER:-}" ]]; then
  echo "ERROR: MEESHO_COOKIE_HEADER must be set in ${ENV_FILE}." >&2
  exit 1
fi

upsert_env() {
  local key="$1"
  local val="$2"
  if grep -qE "^[[:space:]]*${key}=" "${ENV_FILE}"; then
    sed -i.bak -E "s|^[[:space:]]*${key}=.*|${key}=${val}|" "${ENV_FILE}" && rm -f "${ENV_FILE}.bak"
  else
    printf '\n%s=%s\n' "${key}" "${val}" >> "${ENV_FILE}"
  fi
}

if [[ -z "${SYSTEM_LAUNCH_AT_MS:-}" || "${SYSTEM_LAUNCH_AT_MS}" == "0" ]]; then
  SYSTEM_LAUNCH_AT_MS="$(( $(date +%s) * 1000 ))"
  echo "Setting SYSTEM_LAUNCH_AT_MS=${SYSTEM_LAUNCH_AT_MS} in ${ENV_FILE} to ignore historical orders."
  upsert_env "SYSTEM_LAUNCH_AT_MS" "${SYSTEM_LAUNCH_AT_MS}"
fi

upsert_env "MEESHO_BASE_URL" "https://supplier.meesho.com"
upsert_env "SHADOW_MODE" "true"

mkdir -p "${REPO_ROOT}/data"

echo "Starting slyn-sync in Gate 2 Shadow Mode..."
docker compose -f "${COMPOSE_FILE}" up --build -d --force-recreate

echo "Waiting for ${BASE_URL}/health..."
for _ in $(seq 1 30); do
  if curl -fsS "${BASE_URL}/health" >/dev/null 2>&1; then
    break
  fi
  sleep 1
done

curl -fsS "${BASE_URL}/health" >/dev/null

echo "Hot-loading MEESHO_COOKIE_HEADER..."
SESSION_PAYLOAD="$(python3 -c 'import json,os; print(json.dumps({"cookie_header": os.environ["MEESHO_COOKIE_HEADER"]}))' 2>/dev/null || printf '{"cookie_header":"%s"}' "${MEESHO_COOKIE_HEADER//\"/\\\"}")"
curl -fsS -X POST "${BASE_URL}/api/v1/channels/meesho/session" \
  -H "X-API-Key: ${OMS_API_KEY}" \
  -H "Content-Type: application/json" \
  -d "${SESSION_PAYLOAD}"
echo ""

echo "Running one-click Meesho catalog bootstrap..."
BOOT_JSON="$(curl -fsS -X POST "${BASE_URL}/api/v1/channels/meesho/bootstrap" -H "X-API-Key: ${OMS_API_KEY}")"
echo "${BOOT_JSON}"

echo "Triggering immediate shadow sync tick..."
SYNC_JSON="$(curl -fsS -X POST "${BASE_URL}/api/v1/sync" -H "X-API-Key: ${OMS_API_KEY}")"

HEALTH_JSON="$(curl -fsS "${BASE_URL}/health")"
INV_JSON="$(curl -fsS "${BASE_URL}/api/v1/inventory" -H "X-API-Key: ${OMS_API_KEY}")"
AUDIT_JSON="$(curl -fsS "${BASE_URL}/api/v1/audit" -H "X-API-Key: ${OMS_API_KEY}")"

echo ""
echo "================ GATE 2 SHADOW MODE SUMMARY ================"
echo "Health:    ${HEALTH_JSON}"
echo "Sync Tick: ${SYNC_JSON}"
if command -v jq >/dev/null 2>&1; then
  echo "Mapped SKUs: $(echo "${INV_JSON}" | jq '.items | length')"
  echo "Shadow Push Logs: $(echo "${AUDIT_JSON}" | jq '[.audit_logs[] | select(.event_type == "SHADOW_PUSH")] | length')"
  echo "${AUDIT_JSON}" | jq -r '[.audit_logs[] | select(.event_type == "SHADOW_PUSH")] | .[:5][] | "  [\(.ts)] product=\(.product_id) details=\(.details_json)"'
else
  echo "Inventory: ${INV_JSON}"
  echo "Audit:     ${AUDIT_JSON}"
fi
echo "============================================================"
