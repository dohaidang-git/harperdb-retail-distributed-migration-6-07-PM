#!/usr/bin/env python3
"""
CRUD helpers for the HarperDB 3-node distributed demo.

This module implements application-level CRUD conventions:
  - replicated reference tables use Python replication agent,
  - local transactional tables stay on their owning node,
  - deletes are soft deletes using is_deleted=true,
  - updates increment version and updated_at for conflict resolution.
"""

from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timezone
from typing import Any

import requests


AUTH = (
    os.getenv("HDB_ADMIN_USERNAME", "admin"),
    os.getenv("HDB_ADMIN_PASSWORD", "admin"),
)
SCHEMA = os.getenv("HDB_SCHEMA", "university")

NODES = {
    "node1": os.getenv("NODE1_URL", "http://100.121.239.36:9925"),
    "node2": os.getenv("NODE2_URL", "http://100.102.38.113:9925"),
    "node3": os.getenv("NODE3_URL", "http://100.98.185.100:9925"),
}

TABLE_HASH_ATTRIBUTES = {
    "departments": "department_id",
    "lecturers": "lecturer_id",
    "courses": "course_id",
    "courses_reviews": "review_id",
    "students": "student_id",
    "enrollments": "enrollment_id",
}

REPLICATED_TABLES = {"departments", "lecturers", "courses", "courses_reviews"}
LOCAL_TABLES = {"students", "enrollments"}
INTERNAL_FIELDS = {"__createdtime__", "__updatedtime__"}


def utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def hdb_operation(node_name: str, payload: dict[str, Any], timeout: int = 15) -> Any:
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


def health(node_name: str) -> str:
    response = requests.get(f"{NODES[node_name].rstrip('/')}/health", timeout=5)
    response.raise_for_status()
    return response.text.strip()


def clean_record(record: dict[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in record.items() if key not in INTERNAL_FIELDS}


def table_hash_attr(table: str) -> str:
    try:
        return TABLE_HASH_ATTRIBUTES[table]
    except KeyError as exc:
        raise ValueError(f"Unknown table: {table}") from exc


def read_by_id(node_name: str, table: str, record_id: str) -> dict[str, Any] | None:
    hash_attr = table_hash_attr(table)
    data = hdb_operation(
        node_name,
        {
            "operation": "search_by_id",
            "schema": SCHEMA,
            "table": table,
            "hash_values": [record_id],
            "get_attributes": ["*"],
        },
    )

    if not data:
        return None
    if isinstance(data, list):
        for record in data:
            if str(record.get(hash_attr)) == str(record_id):
                return clean_record(record)
    return None


def list_records(node_name: str, table: str, limit: int = 100, active_only: bool = True) -> list[dict[str, Any]]:
    sql = f"SELECT * FROM {SCHEMA}.{table} LIMIT {limit}"
    data = hdb_operation(node_name, {"operation": "sql", "sql": sql}, timeout=20)
    if not isinstance(data, list):
        raise RuntimeError(f"{node_name}.{table}: expected list, got {type(data).__name__}")

    records = [clean_record(record) for record in data]
    if active_only:
        records = [record for record in records if not bool(record.get("is_deleted"))]
    return records


def next_version(existing: dict[str, Any] | None) -> int:
    if not existing:
        return 1
    return int(existing.get("version") or 0) + 1


def upsert_record(node_name: str, table: str, record: dict[str, Any]) -> dict[str, Any]:
    hash_attr = table_hash_attr(table)
    if hash_attr not in record:
        raise ValueError(f"Missing primary key {hash_attr} for {table}")

    existing = read_by_id(node_name, table, str(record[hash_attr]))
    now = utc_now()
    merged = clean_record(existing or {})
    merged.update(record)
    merged.setdefault("origin_node", node_name)
    merged["version"] = int(record.get("version") or next_version(existing))
    merged["updated_at"] = str(record.get("updated_at") or now)
    merged.setdefault("is_deleted", False)

    hdb_operation(
        node_name,
        {
            "operation": "upsert",
            "schema": SCHEMA,
            "table": table,
            "records": [merged],
        },
    )
    return merged


def soft_delete_record(node_name: str, table: str, record_id: str) -> dict[str, Any]:
    hash_attr = table_hash_attr(table)
    existing = read_by_id(node_name, table, record_id)
    if not existing:
        existing = {
            hash_attr: record_id,
            "origin_node": node_name,
        }

    existing["is_deleted"] = True
    existing["version"] = next_version(existing)
    existing["updated_at"] = utc_now()
    existing.setdefault("origin_node", node_name)

    hdb_operation(
        node_name,
        {
            "operation": "upsert",
            "schema": SCHEMA,
            "table": table,
            "records": [existing],
        },
    )
    return existing


def read_all_nodes(table: str, record_id: str | None = None, active_only: bool = True) -> dict[str, Any]:
    results: dict[str, Any] = {}
    for node_name in NODES:
        try:
            if record_id:
                record = read_by_id(node_name, table, record_id)
                if active_only and record and bool(record.get("is_deleted")):
                    record = None
                results[node_name] = record
            else:
                results[node_name] = list_records(node_name, table, active_only=active_only)
        except Exception as exc:  # noqa: BLE001 - demo should continue showing per-node errors.
            results[node_name] = {"error": str(exc)}
    return results


def ensure_replication_tables(node_name: str) -> None:
    hdb_operation(
        node_name,
        {"operation": "create_schema", "schema": SCHEMA},
        timeout=15,
    )


def print_json(data: Any) -> None:
    print(json.dumps(data, indent=2, ensure_ascii=False))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["health", "read", "upsert", "soft-delete"])
    parser.add_argument("--node", default="node2", choices=list(NODES))
    parser.add_argument("--table")
    parser.add_argument("--id")
    parser.add_argument("--record-json")
    args = parser.parse_args()

    if args.action == "health":
        print_json({node: health(node) for node in NODES})
        return

    if not args.table:
        raise SystemExit("--table is required")

    if args.action == "read":
        if args.id:
            print_json(read_all_nodes(args.table, args.id, active_only=False))
        else:
            print_json(read_all_nodes(args.table, active_only=True))
        return

    if args.action == "upsert":
        if not args.record_json:
            raise SystemExit("--record-json is required")
        print_json(upsert_record(args.node, args.table, json.loads(args.record_json)))
        return

    if args.action == "soft-delete":
        if not args.id:
            raise SystemExit("--id is required")
        print_json(soft_delete_record(args.node, args.table, args.id))


if __name__ == "__main__":
    main()
