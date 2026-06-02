#!/usr/bin/env python3
"""
Create a small university dataset in HarperDB and verify joins between tables.

Default connection matches this project's Docker setup:
  URL:  http://localhost:9925
  User: admin
  Pass: admin
"""

from __future__ import annotations

import os
import random
from pathlib import Path
from typing import Any

import requests


PROJECT_ROOT = Path(__file__).resolve().parents[1]
BASE_URL = os.getenv("HDB_URL", "http://localhost:9925")
USERNAME = os.getenv("HDB_ADMIN_USERNAME", "admin")
PASSWORD = os.getenv("HDB_ADMIN_PASSWORD", "admin")
AUTH = (USERNAME, PASSWORD)
SCHEMA = os.getenv("HDB_SCHEMA", "university_demo")


def load_env() -> None:
    env_path = PROJECT_ROOT / ".env"
    if not env_path.exists():
        return

    for line in env_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key, value)


def hdb(payload: dict[str, Any], tolerate_exists: bool = False) -> Any:
    response = requests.post(BASE_URL, json=payload, auth=AUTH, timeout=30)
    if response.status_code >= 400:
        if tolerate_exists and "already exists" in response.text.lower():
            try:
                return response.json()
            except ValueError:
                return response.text
        raise RuntimeError(
            f"HarperDB HTTP {response.status_code}: {response.text}\nPayload: {payload}"
        )

    try:
        data = response.json()
    except ValueError:
        return response.text

    if isinstance(data, dict) and data.get("error"):
        message = str(data.get("error"))
        if tolerate_exists and "already exists" in message.lower():
            return data
        raise RuntimeError(data)

    return data


def create_schema_and_tables() -> None:
    print(f"Preparing schema: {SCHEMA}")
    hdb({"operation": "create_schema", "schema": SCHEMA}, tolerate_exists=True)

    tables = {
        "students": "student_id",
        "courses": "course_id",
        "enrollments": "enrollment_id",
    }

    for table, hash_attribute in tables.items():
        hdb(
            {
                "operation": "create_table",
                "schema": SCHEMA,
                "table": table,
                "hash_attribute": hash_attribute,
            },
            tolerate_exists=True,
        )


def upsert_students() -> None:
    students = [
        {"student_id": "S0001", "name": "Nguyen Van An", "email": "an@student.edu", "major": "Software Engineering", "year": 3},
        {"student_id": "S0002", "name": "Tran Thi Binh", "email": "binh@student.edu", "major": "Data Science", "year": 2},
        {"student_id": "S0003", "name": "Pham Minh Chau", "email": "chau@student.edu", "major": "Cybersecurity", "year": 4},
        {"student_id": "S0004", "name": "Hoang Duc Dat", "email": "dat@student.edu", "major": "Computer Science", "year": 1},
        {"student_id": "S0005", "name": "Vo Linh Giang", "email": "giang@student.edu", "major": "Information Technology", "year": 3},
        {"student_id": "S0006", "name": "Dang Khoa Huy", "email": "huy@student.edu", "major": "Software Engineering", "year": 2},
        {"student_id": "S0007", "name": "Bui Thanh Lam", "email": "lam@student.edu", "major": "Cloud Computing", "year": 4},
        {"student_id": "S0008", "name": "Vu Minh Ngoc", "email": "ngoc@student.edu", "major": "Artificial Intelligence", "year": 1},
        {"student_id": "S0009", "name": "Ngo Hai Phong", "email": "phong@student.edu", "major": "Data Science", "year": 3},
        {"student_id": "S0010", "name": "Ly Thanh Son", "email": "son@student.edu", "major": "Network Administration", "year": 2},
    ]

    hdb({"operation": "upsert", "schema": SCHEMA, "table": "students", "records": students})
    print(f"Inserted/updated {len(students)} students")


def upsert_courses() -> None:
    courses = [
        {"course_id": "C001", "course_name": "NoSQL Database", "credits": 3, "lecturer": "Dr. Nguyen Van"},
        {"course_id": "C002", "course_name": "Distributed Systems", "credits": 4, "lecturer": "Dr. Tran Minh"},
        {"course_id": "C003", "course_name": "Data Engineering", "credits": 3, "lecturer": "Dr. Pham Thanh"},
        {"course_id": "C004", "course_name": "Machine Learning", "credits": 4, "lecturer": "Dr. Hoang Duc"},
        {"course_id": "C005", "course_name": "Cloud Computing", "credits": 3, "lecturer": "Dr. Vo Linh"},
        {"course_id": "C006", "course_name": "Cybersecurity", "credits": 3, "lecturer": "Dr. Dang Khoa"},
    ]

    hdb({"operation": "upsert", "schema": SCHEMA, "table": "courses", "records": courses})
    print(f"Inserted/updated {len(courses)} courses")


def upsert_enrollments() -> None:
    random.seed(20260525)
    semesters = ["2025A", "2025B", "2026A"]
    statuses = ["completed", "in-progress", "pending"]
    enrollments = []

    for index in range(1, 41):
        student_id = f"S{random.randint(1, 10):04d}"
        course_id = f"C{random.randint(1, 6):03d}"
        enrollments.append(
            {
                "enrollment_id": f"E{index:04d}",
                "student_id": student_id,
                "course_id": course_id,
                "semester": random.choice(semesters),
                "grade": round(random.uniform(5.0, 10.0), 1),
                "status": random.choice(statuses),
            }
        )

    hdb({"operation": "upsert", "schema": SCHEMA, "table": "enrollments", "records": enrollments})
    print(f"Inserted/updated {len(enrollments)} enrollments")


def run_two_table_join() -> None:
    sql = (
        "SELECT s.student_id, s.name, s.major, e.course_id, e.semester, "
        f"e.grade, e.status FROM {SCHEMA}.students AS s "
        f"INNER JOIN {SCHEMA}.enrollments AS e ON s.student_id = e.student_id "
        "WHERE e.semester = '2026A' ORDER BY e.grade DESC LIMIT 10"
    )

    result = hdb({"operation": "sql", "sql": sql})
    print("\nQuery join 2 bang: students + enrollments")
    print(result)


def run_three_table_join() -> None:
    sql = (
        "SELECT s.name AS student_name, c.course_name, c.credits, e.semester, "
        f"e.grade FROM {SCHEMA}.enrollments AS e "
        f"INNER JOIN {SCHEMA}.students AS s ON e.student_id = s.student_id "
        f"INNER JOIN {SCHEMA}.courses AS c ON e.course_id = c.course_id "
        "ORDER BY e.grade DESC LIMIT 10"
    )

    result = hdb({"operation": "sql", "sql": sql})
    print("\nQuery join 3 bang: students + enrollments + courses")
    print(result)


def main() -> None:
    load_env()
    global BASE_URL, USERNAME, PASSWORD, AUTH, SCHEMA
    BASE_URL = os.getenv("HDB_URL", BASE_URL)
    USERNAME = os.getenv("HDB_ADMIN_USERNAME", USERNAME)
    PASSWORD = os.getenv("HDB_ADMIN_PASSWORD", PASSWORD)
    AUTH = (USERNAME, PASSWORD)
    SCHEMA = os.getenv("HDB_SCHEMA", SCHEMA)

    create_schema_and_tables()
    upsert_students()
    upsert_courses()
    upsert_enrollments()
    run_two_table_join()
    run_three_table_join()


if __name__ == "__main__":
    main()
