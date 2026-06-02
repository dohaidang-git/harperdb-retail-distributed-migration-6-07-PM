#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

export SELF_NODE=node3
export NODE1_URL=http://100.121.239.36:9925
export NODE2_URL=http://100.102.38.113:9925
export NODE3_URL=http://localhost:9925
export HDB_ADMIN_USERNAME="${HDB_ADMIN_USERNAME:-admin}"
export HDB_ADMIN_PASSWORD="${HDB_ADMIN_PASSWORD:-admin}"

python3 scripts/python_replication_agent.py --interval "${REPLICATION_INTERVAL:-10}"
