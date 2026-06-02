#!/usr/bin/env bash
set -euo pipefail

if [ -f .env ]; then
  set -a
  # shellcheck disable=SC1091
  . ./.env
  set +a
fi

API_URL="${API_URL:-http://localhost:9925}"
HDB_ADMIN_USERNAME="${HDB_ADMIN_USERNAME:-admin}"
HDB_ADMIN_PASSWORD="${HDB_ADMIN_PASSWORD:-admin}"

curl -sS -u "${HDB_ADMIN_USERNAME}:${HDB_ADMIN_PASSWORD}" \
  -H "Content-Type: application/json" \
  -X POST "${API_URL}" \
  -d '{"operation":"cluster_get_routes"}'

printf "\n"
