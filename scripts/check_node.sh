#!/usr/bin/env bash
set -euo pipefail

if [ -f .env ]; then
  set -a
  # shellcheck disable=SC1091
  . ./.env
  set +a
fi

LOCAL_URL="${LOCAL_URL:-http://localhost:9925/health}"
TAILSCALE_URL="${TAILSCALE_URL:-http://${MACHINE_2_HOST:-localhost}:9925/health}"

echo "Local health:"
curl -sS "${LOCAL_URL}"
printf "\n"

echo "Tailscale health:"
curl -sS "${TAILSCALE_URL}"
printf "\n"
