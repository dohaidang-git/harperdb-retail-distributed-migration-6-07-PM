#!/usr/bin/env python3
"""
Reset Node 2 data for the two-node federated HarperDB demo.

This matches cluster.md:
  - departments: 30
  - lecturers: 35
  - students: 40
  - courses: 25
  - enrollments: 45

Run with --yes because this drops and recreates schema "university".
"""

from __future__ import annotations

import argparse
import os
import random
from typing import Any

import requests


BASE_URL = os.getenv("HDB_URL", "http://localhost:9925")
AUTH = (
    os.getenv("HDB_ADMIN_USERNAME", "admin"),
    os.getenv("HDB_ADMIN_PASSWORD", "admin"),
)
SCHEMA = os.getenv("HDB_SCHEMA", "university")

FIRST_NAMES = ["Tran", "Le", "Dang", "Vu", "Phan"]
LAST_NAMES = ["Tuan", "Anh", "Hoa", "Linh", "Khoa"]
DEPARTMENTS = ["Data Science", "Cybersecurity", "Network", "Cloud", "AI"]
COURSES = ["Advanced ML", "Kubernetes", "Docker", "Terraform", "Big Data"]


def hdb(payload: dict[str, Any], tolerate_missing: bool = False) -> Any:
    response = requests.post(BASE_URL, json=payload, auth=AUTH, timeout=60)
    if response.status_code >= 400:
        if tolerate_missing and ("does not exist" in response.text.lower() or "not found" in response.text.lower()):
            return {"message": response.text}
        raise RuntimeError(f"HarperDB HTTP {response.status_code}: {response.text}\nPayload: {payload}")

    try:
        data = response.json()
    except ValueError:
        return response.text

    if isinstance(data, dict) and data.get("error"):
        lower_error = str(data["error"]).lower()
        if tolerate_missing and ("does not exist" in lower_error or "not found" in lower_error):
            return data
        raise RuntimeError(data)

    return data


def reset_schema() -> None:
    print(f"Dropping schema if exists: {SCHEMA}")
    hdb({"operation": "drop_schema", "schema": SCHEMA}, tolerate_missing=True)

    print(f"Creating schema: {SCHEMA}")
    hdb({"operation": "create_schema", "schema": SCHEMA})

    for table, hash_attribute in [
        ("departments", "department_id"),
        ("lecturers", "lecturer_id"),
        ("students", "student_id"),
        ("courses", "course_id"),
        ("enrollments", "enrollment_id"),
    ]:
        hdb(
            {
                "operation": "create_table",
                "schema": SCHEMA,
                "table": table,
                "hash_attribute": hash_attribute,
            }
        )


def insert_departments() -> None:
    records = [
        {
            "department_id": f"D2{i + 1:03d}",
            "department_name": f"{DEPARTMENTS[i % len(DEPARTMENTS)]} - Node2",
            "node_id": "node2",
            "branch_id": "B2",
        }
        for i in range(30)
    ]
    hdb({"operation": "insert", "schema": SCHEMA, "table": "departments", "records": records})
    print("Inserted 30 departments")


def insert_lecturers() -> None:
    records = []
    for i in range(35):
        records.append(
            {
                "lecturer_id": f"L2{i + 1:03d}",
                "name": f"Prof. {random.choice(FIRST_NAMES)} {random.choice(LAST_NAMES)} (N2)",
                "email": f"lecturer2_{i + 1}@university.edu",
                "department_id": f"D2{random.randint(1, 30):03d}",
                "node_id": "node2",
            }
        )
    hdb({"operation": "insert", "schema": SCHEMA, "table": "lecturers", "records": records})
    print("Inserted 35 lecturers")


def insert_students() -> None:
    records = []
    for i in range(40):
        records.append(
            {
                "student_id": f"S2{i + 1:04d}",
                "name": f"{random.choice(FIRST_NAMES)} {random.choice(LAST_NAMES)} (N2)",
                "email": f"student2_{i + 1}@student.edu",
                "major": random.choice(DEPARTMENTS),
                "year": random.randint(1, 4),
                "department_id": f"D2{random.randint(1, 30):03d}",
                "node_id": "node2",
                "branch_id": "B2",
            }
        )
    hdb({"operation": "insert", "schema": SCHEMA, "table": "students", "records": records})
    print("Inserted 40 students")


def insert_courses() -> None:
    records = []
    for i in range(25):
        records.append(
            {
                "course_id": f"C2{i + 1:03d}",
                "course_name": f"{COURSES[i % len(COURSES)]} (N2)",
                "credits": random.randint(2, 4),
                "lecturer_id": f"L2{random.randint(1, 35):03d}",
                "department_id": f"D2{random.randint(1, 30):03d}",
                "node_id": "node2",
            }
        )
    hdb({"operation": "insert", "schema": SCHEMA, "table": "courses", "records": records})
    print("Inserted 25 courses")


def insert_enrollments() -> None:
    records = []
    for i in range(45):
        records.append(
            {
                "enrollment_id": f"E2{i + 1:04d}",
                "student_id": f"S2{random.randint(1, 40):04d}",
                "course_id": f"C2{random.randint(1, 25):03d}",
                "semester": random.choice(["2024A", "2024B", "2025A", "2025B", "2026A"]),
                "grade": round(random.uniform(5.0, 10.0), 1),
                "status": random.choice(["completed", "in-progress", "pending"]),
                "node_id": "node2",
            }
        )
    hdb({"operation": "insert", "schema": SCHEMA, "table": "enrollments", "records": records})
    print("Inserted 45 enrollments")


def print_counts() -> None:
    metadata = hdb({"operation": "describe_all"})
    print("\nNode 2 record counts:")
    for table in ["departments", "lecturers", "students", "courses", "enrollments"]:
        print(f"  {table}: {metadata[SCHEMA][table]['record_count']}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--yes", action="store_true", help="Confirm dropping and recreating schema university.")
    args = parser.parse_args()

    if not args.yes:
        raise SystemExit("Refusing to drop schema without --yes")

    random.seed(20260525)
    reset_schema()
    insert_departments()
    insert_lecturers()
    insert_students()
    insert_courses()
    insert_enrollments()
    print_counts()


if __name__ == "__main__":
    main()
