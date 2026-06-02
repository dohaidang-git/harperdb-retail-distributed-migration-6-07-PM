#!/usr/bin/env python3
"""
Reset and seed the full university schema used for HarperDB query demos.

Tables:
  - departments
  - lecturers
  - students
  - courses
  - enrollments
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
SCHEMA = os.getenv("HDB_SCHEMA", "university")

FIRST_NAMES = ["Nguyen", "Tran", "Pham", "Hoang", "Vo", "Dang", "Bui", "Vu", "Ngo", "Ly"]
LAST_NAMES = ["Van", "Thi", "Minh", "Thanh", "Duc", "Hung", "Linh", "Khoa", "Long", "Hai"]
DEPARTMENTS = [
    "Information Technology",
    "Computer Science",
    "Software Engineering",
    "Electronics",
    "Electrical Engineering",
    "Mechanical Engineering",
    "Civil Engineering",
    "Chemical Engineering",
    "Business Administration",
    "Accounting",
    "Economics",
    "Marketing",
    "Finance",
    "Psychology",
    "Biology",
    "Chemistry",
    "Physics",
    "Mathematics",
    "English",
    "History",
]
COURSES = [
    "NoSQL Database",
    "Web Development",
    "Mobile Development",
    "Cloud Computing",
    "Machine Learning",
    "Artificial Intelligence",
    "Data Science",
    "Cybersecurity",
    "Network Administration",
    "System Design",
    "Microservices",
    "DevOps",
    "Frontend Development",
    "Backend Development",
    "Full Stack Development",
    "Database Design",
    "API Development",
    "Testing",
    "Deployment",
    "Architecture",
]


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


def hdb(payload: dict[str, Any], tolerate_missing: bool = False) -> Any:
    response = requests.post(BASE_URL, json=payload, auth=AUTH, timeout=60)
    text = response.text

    if response.status_code >= 400:
        lower_text = text.lower()
        if tolerate_missing and ("does not exist" in lower_text or "not found" in lower_text):
            return {"message": text}
        raise RuntimeError(f"HarperDB HTTP {response.status_code}: {text}\nPayload: {payload}")

    try:
        data = response.json()
    except ValueError:
        return text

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

    tables = {
        "departments": "department_id",
        "lecturers": "lecturer_id",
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
            }
        )
    print("Created 5 tables")


def insert_departments() -> None:
    records = []
    for index in range(100):
        base_name = DEPARTMENTS[index % len(DEPARTMENTS)]
        records.append(
            {
                "department_id": f"D{index + 1:03d}",
                "department_name": base_name if index < len(DEPARTMENTS) else f"{base_name} {index // len(DEPARTMENTS) + 1}",
                "branch_id": f"B{index % 3 + 1}",
            }
        )

    hdb({"operation": "insert", "schema": SCHEMA, "table": "departments", "records": records})
    print(f"Inserted {len(records)} departments")


def insert_lecturers() -> None:
    records = []
    for index in range(150):
        first = random.choice(FIRST_NAMES)
        last = random.choice(LAST_NAMES)
        records.append(
            {
                "lecturer_id": f"L{index + 1:03d}",
                "name": f"Dr. {first} {last}",
                "email": f"lecturer{index + 1}@university.edu",
                "department_id": f"D{random.randint(1, 100):03d}",
            }
        )

    hdb({"operation": "insert", "schema": SCHEMA, "table": "lecturers", "records": records})
    print(f"Inserted {len(records)} lecturers")


def insert_students() -> None:
    records = []
    for index in range(300):
        first = random.choice(FIRST_NAMES)
        last = random.choice(LAST_NAMES)
        records.append(
            {
                "student_id": f"S{index + 1:04d}",
                "name": f"{first} {last}",
                "email": f"student{index + 1}@student.edu",
                "major": random.choice(DEPARTMENTS),
                "year": random.randint(1, 4),
                "department_id": f"D{random.randint(1, 100):03d}",
                "branch_id": f"B{index % 3 + 1}",
            }
        )

    hdb({"operation": "insert", "schema": SCHEMA, "table": "students", "records": records})
    print(f"Inserted {len(records)} students")


def insert_courses() -> None:
    records = []
    for index in range(200):
        records.append(
            {
                "course_id": f"C{index + 1:03d}",
                "course_name": COURSES[index % len(COURSES)],
                "credits": random.randint(2, 4),
                "lecturer_id": f"L{random.randint(1, 150):03d}",
                "department_id": f"D{random.randint(1, 100):03d}",
            }
        )

    hdb({"operation": "insert", "schema": SCHEMA, "table": "courses", "records": records})
    print(f"Inserted {len(records)} courses")


def insert_enrollments() -> None:
    records = []
    semesters = ["2024A", "2024B", "2025A", "2025B", "2026A", "2026B"]
    statuses = ["completed", "in-progress", "pending"]

    for index in range(300):
        student_number = random.randint(1, 300)
        course_number = random.randint(1, 200)
        records.append(
            {
                "enrollment_id": f"E{index + 1:04d}",
                "student_id": f"S{student_number:04d}",
                "course_id": f"C{course_number:03d}",
                "semester": random.choice(semesters),
                "grade": round(random.uniform(5.0, 10.0), 1),
                "status": random.choice(statuses),
            }
        )

    hdb({"operation": "insert", "schema": SCHEMA, "table": "enrollments", "records": records})
    print(f"Inserted {len(records)} enrollments")


def print_counts() -> None:
    print("\nRow counts:")
    metadata = hdb({"operation": "describe_all"})
    for table in ["departments", "lecturers", "students", "courses", "enrollments"]:
        print(f"  {table}: {metadata[SCHEMA][table]['record_count']}")


def run_join_checks() -> None:
    two_table_sql = (
        "SELECT s.student_id, s.name, e.course_id, e.semester, e.grade, e.status "
        f"FROM {SCHEMA}.students AS s "
        f"INNER JOIN {SCHEMA}.enrollments AS e ON s.student_id = e.student_id "
        "ORDER BY e.grade DESC LIMIT 10"
    )
    print("\nJoin 2 tables: students + enrollments")
    print(hdb({"operation": "sql", "sql": two_table_sql}))

    three_table_sql = (
        "SELECT s.name AS student_name, c.course_name, e.semester, e.grade "
        f"FROM {SCHEMA}.enrollments AS e "
        f"INNER JOIN {SCHEMA}.students AS s ON e.student_id = s.student_id "
        f"INNER JOIN {SCHEMA}.courses AS c ON e.course_id = c.course_id "
        "ORDER BY e.grade DESC LIMIT 10"
    )
    print("\nJoin 3 tables: students + enrollments + courses")
    print(hdb({"operation": "sql", "sql": three_table_sql}))


def main() -> None:
    load_env()
    global BASE_URL, USERNAME, PASSWORD, AUTH, SCHEMA
    BASE_URL = os.getenv("HDB_URL", BASE_URL)
    USERNAME = os.getenv("HDB_ADMIN_USERNAME", USERNAME)
    PASSWORD = os.getenv("HDB_ADMIN_PASSWORD", PASSWORD)
    AUTH = (USERNAME, PASSWORD)
    SCHEMA = os.getenv("HDB_SCHEMA", SCHEMA)

    random.seed(20260525)
    reset_schema()
    insert_departments()
    insert_lecturers()
    insert_students()
    insert_courses()
    insert_enrollments()
    print_counts()
    run_join_checks()


if __name__ == "__main__":
    main()
