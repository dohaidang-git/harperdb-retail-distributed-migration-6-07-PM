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
CLUSTERING_PORT="${CLUSTERING_PORT:-9932}"

if [ -z "${NODE_1_HOST:-}" ] || [ -z "${NODE_3_HOST:-}" ]; then
  echo "Missing NODE_1_HOST or NODE_3_HOST in .env"
  exit 1
fi

payload=$(cat <<JSON
{
  "operation": "cluster_set_routes",
  "server": "hub",
  "routes": [
    {
      "host": "${NODE_1_HOST}",
      "port": ${CLUSTERING_PORT}
    },
    {
      "host": "${NODE_3_HOST}",
      "port": ${CLUSTERING_PORT}
    }
  ]
}
JSON
)

curl -sS -u "${HDB_ADMIN_USERNAME}:${HDB_ADMIN_PASSWORD}" \
  -H "Content-Type: application/json" \
  -X POST "${API_URL}" \
  -d "${payload}"

printf "\n"
