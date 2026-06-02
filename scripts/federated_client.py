#!/usr/bin/env python3
"""
Federated query client for two independent HarperDB nodes.

The client queries Node 1 and Node 2 separately, then merges rows in Python.
This is application-level federation, not HarperDB replication.
"""

from __future__ import annotations

import argparse
import os
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any

import requests


DEFAULT_NODES = [
    {
        "name": "node1",
        "url": os.getenv("NODE1_URL", "http://100.121.239.36:9925"),
        "username": os.getenv("NODE1_USER", "admin"),
        "password": os.getenv("NODE1_PASSWORD", "admin"),
    },
    {
        "name": "node2",
        "url": os.getenv("NODE2_URL", "http://localhost:9925"),
        "username": os.getenv("NODE2_USER", "admin"),
        "password": os.getenv("NODE2_PASSWORD", "admin"),
    },
]


def hdb_sql(node: dict[str, str], sql: str) -> list[dict[str, Any]]:
    response = requests.post(
        node["url"],
        json={"operation": "sql", "sql": sql},
        auth=(node["username"], node["password"]),
        timeout=10,
    )
    response.raise_for_status()
    data = response.json()
    if isinstance(data, dict) and data.get("error"):
        raise RuntimeError(data)
    if not isinstance(data, list):
        raise RuntimeError(f"Unexpected HarperDB response from {node['name']}: {data}")
    return data


def federated_query(sql: str) -> tuple[list[dict[str, Any]], list[dict[str, str]]]:
    rows: list[dict[str, Any]] = []
    errors: list[dict[str, str]] = []

    with ThreadPoolExecutor(max_workers=len(DEFAULT_NODES)) as executor:
        futures = {executor.submit(hdb_sql, node, sql): node for node in DEFAULT_NODES}
        for future in as_completed(futures):
            node = futures[future]
            try:
                for row in future.result():
                    row["_source_node"] = node["name"]
                    rows.append(row)
            except Exception as exc:  # noqa: BLE001 - CLI should show all node failures.
                errors.append({"node": node["name"], "error": str(exc)})

    return rows, errors


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--sql",
        default="SELECT student_id, name, major, year FROM university.students LIMIT 10",
        help="SQL query to run on both nodes.",
    )
    args = parser.parse_args()

    rows, errors = federated_query(args.sql)

    print("Federated rows:")
    for row in rows:
        print(row)

    print(f"\nTotal merged rows: {len(rows)}")

    if errors:
        print("\nNode errors:")
        for error in errors:
            print(error)


if __name__ == "__main__":
    main()
