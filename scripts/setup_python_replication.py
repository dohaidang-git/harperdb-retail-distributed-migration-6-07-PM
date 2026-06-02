#!/usr/bin/env python3
"""
Prepare HarperDB nodes for Python-based application-level replication.

This creates the shared schema/tables if missing and can seed one sample
courses_reviews record for the current node.
"""

from __future__ import annotations

import argparse
import os
from datetime import datetime, timezone
from typing import Any

import requests


AUTH = (
    os.getenv("HDB_ADMIN_USERNAME", "admin"),
    os.getenv("HDB_ADMIN_PASSWORD", "admin"),
)
SCHEMA = os.getenv("HDB_SCHEMA", "university")
SELF_NODE = os.getenv("SELF_NODE", "node2")
NODES = {
    "node1": os.getenv("NODE1_URL", "http://100.121.239.36:9925"),
    "node2": os.getenv("NODE2_URL", "http://100.102.38.113:9925"),
    "node3": os.getenv("NODE3_URL", "http://100.98.185.100:9925"),
}

TABLES = {
    "departments": "department_id",
    "lecturers": "lecturer_id",
    "courses": "course_id",
    "courses_reviews": "review_id",
}


def utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def hdb_operation(node_name: str, payload: dict[str, Any], tolerate_exists: bool = False) -> Any:
    response = requests.post(NODES[node_name], json=payload, auth=AUTH, timeout=15)
    if response.status_code >= 400:
        if tolerate_exists and "already exists" in response.text.lower():
            return {"message": response.text}
        raise RuntimeError(f"{node_name} HTTP {response.status_code}: {response.text}")

    try:
        data = response.json()
    except ValueError:
        return response.text

    if isinstance(data, dict) and data.get("error"):
        error = str(data["error"])
        if tolerate_exists and "already exists" in error.lower():
            return data
        raise RuntimeError(f"{node_name}: {data}")
    return data


def ensure_schema_and_tables(node_name: str) -> None:
    hdb_operation(
        node_name,
        {"operation": "create_schema", "schema": SCHEMA},
        tolerate_exists=True,
    )
    for table, hash_attr in TABLES.items():
        hdb_operation(
            node_name,
            {
                "operation": "create_table",
                "schema": SCHEMA,
                "table": table,
                "hash_attribute": hash_attr,
            },
            tolerate_exists=True,
        )


def seed_review(node_name: str) -> None:
    node_suffix = node_name.replace("node", "N")
    record = {
        "review_id": f"REV_{node_suffix}_SETUP_001",
        "course_id": "C_REPL_TEST_001",
        "student_id": f"S_{node_suffix}_SETUP_001",
        "rating": 5,
        "comments": f"Seed review created on {node_name}",
        "submission_date": utc_now(),
        "helpful_count": 0,
        "origin_node": node_name,
        "version": 1,
        "updated_at": utc_now(),
    }
    hdb_operation(
        node_name,
        {
            "operation": "upsert",
            "schema": SCHEMA,
            "table": "courses_reviews",
            "records": [record],
        },
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--all-nodes", action="store_true", help="Prepare every reachable node.")
    parser.add_argument("--local-only", action="store_true", help="Prepare only SELF_NODE.")
    parser.add_argument("--seed-review", action="store_true", help="Insert one sample courses_reviews row on SELF_NODE.")
    args = parser.parse_args()

    target_nodes = [SELF_NODE] if args.local_only or not args.all_nodes else list(NODES)

    print("Preparing Python replication tables")
    print(f"schema={SCHEMA}")
    print(f"self_node={SELF_NODE}")
    print(f"target_nodes={target_nodes}")

    for node_name in target_nodes:
        try:
            ensure_schema_and_tables(node_name)
            print(f"OK: prepared {node_name}")
        except Exception as exc:  # noqa: BLE001 - setup should show all node failures.
            print(f"ERROR: {node_name}: {exc}")

    if args.seed_review:
        seed_review(SELF_NODE)
        print(f"OK: seeded courses_reviews on {SELF_NODE}")


if __name__ == "__main__":
    main()
