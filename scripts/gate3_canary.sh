#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 || -z "$1" ]]; then
  echo "Usage: $0 <canary_sku_or_product_id>" >&2
  exit 1
fi

TARGET_SKU="$1"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
ENV_FILE="${ENV_FILE:-${REPO_ROOT}/.env}"
COMPOSE_FILE="${REPO_ROOT}/deploy/docker-compose.live-local.yml"
BASE_URL="${SLYN_SYNC_URL:-http://127.0.0.1:8085}"

if [[ ! -f "${ENV_FILE}" ]]; then
  echo "ERROR: Missing ${ENV_FILE}. Run scripts/gate2_shadow.sh first." >&2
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

upsert_env() {
  local key="$1"
  local val="$2"
  if grep -qE "^[[:space:]]*${key}=" "${ENV_FILE}"; then
    sed -i.bak -E "s|^[[:space:]]*${key}=.*|${key}=${val}|" "${ENV_FILE}" && rm -f "${ENV_FILE}.bak"
  else
    printf '\n%s=%s\n' "${key}" "${val}" >> "${ENV_FILE}"
  fi
}

echo "Updating ${ENV_FILE} -> SHADOW_MODE=false, CANARY_SKUS=${TARGET_SKU}"
upsert_env "SHADOW_MODE" "false"
upsert_env "CANARY_SKUS" "${TARGET_SKU}"

echo "Recreating slyn-sync container with Gate 3 canary settings..."
docker compose -f "${COMPOSE_FILE}" up -d --force-recreate

for _ in $(seq 1 30); do
  if curl -fsS "${BASE_URL}/health" >/dev/null 2>&1; then
    break
  fi
  sleep 1
done
curl -fsS "${BASE_URL}/health" >/dev/null

INV_JSON="$(curl -fsS "${BASE_URL}/api/v1/inventory" -H "X-API-Key: ${OMS_API_KEY}")"
PRODUCT_ID="$(python3 -c '
import json, sys
target = sys.argv[1].lower()
items = json.loads(sys.argv[2]).get("items", [])
for it in items:
    if it.get("product_id", "").lower() == target or it.get("norm_sku", "").lower() == target:
        print(it["product_id"])
        sys.exit(0)
sys.exit(1)
' "${TARGET_SKU}" "${INV_JSON}")" || {
  echo "ERROR: Target '${TARGET_SKU}' not found in /api/v1/inventory. Run Gate 2 bootstrap first." >&2
  exit 1
}

TS_MS="$(( $(date +%s) * 1000 ))"

echo "Executing controlled +1 canary adjustment on ${PRODUCT_ID}..."
curl -fsS -X POST "${BASE_URL}/api/v1/inventory/adjust" \
  -H "X-API-Key: ${OMS_API_KEY}" \
  -H "Content-Type: application/json" \
  -d "{\"product_id\":\"${PRODUCT_ID}\",\"delta\":1,\"reason\":\"gate3_canary_plus1\",\"idempotency_key\":\"canary-plus-${TS_MS}\"}"
echo ""

sleep 1
curl -fsS -X POST "${BASE_URL}/api/v1/sync" -H "X-API-Key: ${OMS_API_KEY}" >/dev/null

echo "Executing controlled -1 canary rollback adjustment on ${PRODUCT_ID}..."
curl -fsS -X POST "${BASE_URL}/api/v1/inventory/adjust" \
  -H "X-API-Key: ${OMS_API_KEY}" \
  -H "Content-Type: application/json" \
  -d "{\"product_id\":\"${PRODUCT_ID}\",\"delta\":-1,\"reason\":\"gate3_canary_minus1\",\"idempotency_key\":\"canary-minus-${TS_MS}\"}"
echo ""

sleep 1
SYNC_JSON="$(curl -fsS -X POST "${BASE_URL}/api/v1/sync" -H "X-API-Key: ${OMS_API_KEY}")"
AUDIT_JSON="$(curl -fsS "${BASE_URL}/api/v1/audit" -H "X-API-Key: ${OMS_API_KEY}")"

PUSH_COUNT="$(python3 -c '
import json, sys
pid = sys.argv[1]
ts = int(sys.argv[2])
logs = json.loads(sys.argv[3]).get("audit_logs", [])
matched = [r for r in logs if r.get("event_type") == "STOCK_PUSHED" and r.get("product_id") == pid and int(r.get("ts", 0)) >= ts]
print(len(matched))
' "${PRODUCT_ID}" "${TS_MS}" "${AUDIT_JSON}")"

if [[ "${PUSH_COUNT}" -lt 1 ]]; then
  echo "ERROR: Canary verification FAILED: no STOCK_PUSHED audit event found for ${PRODUCT_ID}." >&2
  exit 1
fi

echo ""
echo "================ GATE 3 CANARY VERIFIED ================"
echo "Canary Product: ${PRODUCT_ID}"
echo "Sync Summary:   ${SYNC_JSON}"
echo "Live Push Logs: ${PUSH_COUNT} STOCK_PUSHED event(s) confirmed"
echo "========================================================"
