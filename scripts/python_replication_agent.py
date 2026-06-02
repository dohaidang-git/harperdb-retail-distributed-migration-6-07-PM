#!/usr/bin/env python3
"""
Application-level replication agent for the HarperDB distributed demo.

This is not HarperDB native replication. It is a Python sync service that:
  - reads selected shared tables from all reachable nodes,
  - resolves conflicts by (version, updated_at, origin_node),
  - upserts the winning record to the other nodes.

Replicated tables:
  - university.departments
  - university.lecturers
  - university.courses
  - university.courses_reviews
"""

from __future__ import annotations

import argparse
import os
import time
from datetime import datetime, timezone
from typing import Any

import requests


AUTH = (
    os.getenv("HDB_ADMIN_USERNAME", "admin"),
    os.getenv("HDB_ADMIN_PASSWORD", "admin"),
)
SCHEMA = os.getenv("HDB_SCHEMA", "university")
NODE_ORDER = ["node1", "node2", "node3"]
INTERNAL_FIELDS = {"__createdtime__", "__updatedtime__"}

NODES = {
    "node1": os.getenv("NODE1_URL", "http://100.121.239.36:9925"),
    "node2": os.getenv("NODE2_URL", "http://100.102.38.113:9925"),
    "node3": os.getenv("NODE3_URL", "http://100.98.185.100:9925"),
}

REPLICATED_TABLES = {
    "departments": "department_id",
    "lecturers": "lecturer_id",
    "courses": "course_id",
    "courses_reviews": "review_id",
}


def utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def hdb_operation(node_name: str, payload: dict[str, Any], timeout: int = 10) -> Any:
    response = requests.post(NODES[node_name], json=payload, auth=AUTH, timeout=timeout)
    if response.status_code >= 400:
        raise RuntimeError(f"{node_name} HTTP {response.status_code}: {response.text}")

    try:
        data = response.json()
    except ValueError:
        return response.text

    if isinstance(data, dict) and data.get("error"):
        raise RuntimeError(f"{node_name}: {data}")
    return data


def fetch_table(node_name: str, table: str) -> list[dict[str, Any]]:
    sql = f"SELECT * FROM {SCHEMA}.{table}"
    data = hdb_operation(node_name, {"operation": "sql", "sql": sql}, timeout=20)
    if not isinstance(data, list):
        raise RuntimeError(f"{node_name}.{table}: expected list, got {type(data).__name__}")
    return data


def clean_record(record: dict[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in record.items() if key not in INTERNAL_FIELDS}


def normalize_record(record: dict[str, Any], source_node: str) -> dict[str, Any]:
    normalized = clean_record(record)
    normalized.setdefault("origin_node", source_node)
    normalized.setdefault("version", 1)
    normalized.setdefault("updated_at", "1970-01-01T00:00:00Z")
    return normalized


def winner_key(record: dict[str, Any]) -> tuple[int, str, int]:
    version = int(record.get("version") or 0)
    updated_at = str(record.get("updated_at") or "")
    origin_node = str(record.get("origin_node") or "")
    try:
        node_rank = NODE_ORDER.index(origin_node)
    except ValueError:
        node_rank = len(NODE_ORDER)
    return version, updated_at, -node_rank


def is_same_version(left: dict[str, Any] | None, right: dict[str, Any]) -> bool:
    if left is None:
        return False
    return (
        str(left.get("version")) == str(right.get("version"))
        and str(left.get("updated_at")) == str(right.get("updated_at"))
        and str(left.get("origin_node")) == str(right.get("origin_node"))
    )


def upsert_records(node_name: str, table: str, records: list[dict[str, Any]]) -> None:
    if not records:
        return
    hdb_operation(
        node_name,
        {
            "operation": "upsert",
            "schema": SCHEMA,
            "table": table,
            "records": records,
        },
        timeout=30,
    )


def sync_table(table: str, hash_attr: str, dry_run: bool = False) -> dict[str, Any]:
    records_by_node: dict[str, dict[str, dict[str, Any]]] = {}
    errors: list[dict[str, str]] = []

    for node_name in NODE_ORDER:
        try:
            rows = fetch_table(node_name, table)
            records_by_node[node_name] = {
                str(row[hash_attr]): normalize_record(row, node_name)
                for row in rows
                if hash_attr in row
            }
        except Exception as exc:  # noqa: BLE001 - agent must continue syncing reachable nodes.
            errors.append({"node": node_name, "table": table, "error": str(exc)})

    winners: dict[str, dict[str, Any]] = {}
    for node_records in records_by_node.values():
        for record_id, record in node_records.items():
            current = winners.get(record_id)
            if current is None or winner_key(record) > winner_key(current):
                winners[record_id] = record

    changes: dict[str, int] = {}
    for node_name, node_records in records_by_node.items():
        to_upsert = [
            record
            for record_id, record in winners.items()
            if not is_same_version(node_records.get(record_id), record)
        ]
        changes[node_name] = len(to_upsert)
        if to_upsert and not dry_run:
            for start in range(0, len(to_upsert), 100):
                upsert_records(node_name, table, to_upsert[start : start + 100])

    return {
        "table": table,
        "known_records": len(winners),
        "changes": changes,
        "errors": errors,
    }


def run_once(dry_run: bool = False) -> list[dict[str, Any]]:
    results = []
    for table, hash_attr in REPLICATED_TABLES.items():
        results.append(sync_table(table, hash_attr, dry_run=dry_run))
    return results


def print_results(results: list[dict[str, Any]]) -> None:
    print(f"\n[{utc_now()}] Replication cycle")
    for result in results:
        print(f"- {result['table']}: known={result['known_records']}, changes={result['changes']}")
        for error in result["errors"]:
            print(f"  ERROR {error['node']}: {error['error']}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true", help="Run one sync cycle and exit.")
    parser.add_argument("--dry-run", action="store_true", help="Show planned changes without writing.")
    parser.add_argument("--interval", type=int, default=10, help="Seconds between sync cycles.")
    args = parser.parse_args()

    print("Python application-level replication agent")
    print(f"schema={SCHEMA}")
    print(f"nodes={NODES}")
    print(f"replicated_tables={REPLICATED_TABLES}")

    while True:
        results = run_once(dry_run=args.dry_run)
        print_results(results)
        if args.once:
            break
        time.sleep(args.interval)


if __name__ == "__main__":
    main()
