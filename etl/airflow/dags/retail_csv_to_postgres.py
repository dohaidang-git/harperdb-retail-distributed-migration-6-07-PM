"""
Airflow DAG 1: import Retail Data Warehouse CSV files into PostgreSQL.

Purpose:
- Create relational schema `retail_dw`.
- Import 12 CSV files from the retail dataset into PostgreSQL.
- Validate row counts after import.

Required Airflow Python packages:
- apache-airflow
- psycopg2-binary

Expected CSV directory inside the Airflow container:
- /opt/airflow/project/data/raw/retail_dw

Override with env:
- RETAIL_CSV_DIR
- POSTGRES_HOST, POSTGRES_PORT, POSTGRES_DB, POSTGRES_USER, POSTGRES_PASSWORD
- RETAIL_TRUNCATE_BEFORE_LOAD=true|false
"""

from __future__ import annotations

import csv
import os
from datetime import datetime
from pathlib import Path

import psycopg2
from airflow.decorators import dag, task


SCHEMA = "retail_dw"

CSV_DIR = Path(
    os.getenv(
        "RETAIL_CSV_DIR",
        "/opt/airflow/project/data/raw/retail_dw",
    )
)

TABLES_IN_LOAD_ORDER = [
    "categories",
    "customers",
    "stores",
    "suppliers",
    "promotions",
    "employees",
    "products",
    "orders",
    "order_items",
    "payments",
    "shipments",
    "returns",
]

DDL = [
    f"CREATE SCHEMA IF NOT EXISTS {SCHEMA};",
    f"""
    CREATE TABLE IF NOT EXISTS {SCHEMA}.categories (
        category_id INTEGER PRIMARY KEY,
        category_name TEXT NOT NULL
    );
    """,
    f"""
    CREATE TABLE IF NOT EXISTS {SCHEMA}.customers (
        customer_id INTEGER PRIMARY KEY,
        city TEXT NOT NULL,
        signup_date DATE NOT NULL
    );
    """,
    f"""
    CREATE TABLE IF NOT EXISTS {SCHEMA}.stores (
        store_id INTEGER PRIMARY KEY,
        city TEXT NOT NULL
    );
    """,
    f"""
    CREATE TABLE IF NOT EXISTS {SCHEMA}.suppliers (
        supplier_id INTEGER PRIMARY KEY,
        country TEXT NOT NULL
    );
    """,
    f"""
    CREATE TABLE IF NOT EXISTS {SCHEMA}.promotions (
        promotion_id INTEGER PRIMARY KEY,
        discount NUMERIC(12, 2) NOT NULL
    );
    """,
    f"""
    CREATE TABLE IF NOT EXISTS {SCHEMA}.employees (
        employee_id INTEGER PRIMARY KEY,
        store_id INTEGER NOT NULL REFERENCES {SCHEMA}.stores(store_id),
        salary NUMERIC(12, 2) NOT NULL
    );
    """,
    f"""
    CREATE TABLE IF NOT EXISTS {SCHEMA}.products (
        product_id INTEGER PRIMARY KEY,
        category_id INTEGER NOT NULL REFERENCES {SCHEMA}.categories(category_id),
        supplier_id INTEGER NOT NULL REFERENCES {SCHEMA}.suppliers(supplier_id),
        price NUMERIC(12, 2) NOT NULL
    );
    """,
    f"""
    CREATE TABLE IF NOT EXISTS {SCHEMA}.orders (
        order_id INTEGER PRIMARY KEY,
        customer_id INTEGER NOT NULL REFERENCES {SCHEMA}.customers(customer_id),
        store_id INTEGER NOT NULL REFERENCES {SCHEMA}.stores(store_id),
        order_date DATE NOT NULL,
        promotion_id INTEGER NOT NULL REFERENCES {SCHEMA}.promotions(promotion_id)
    );
    """,
    f"""
    CREATE TABLE IF NOT EXISTS {SCHEMA}.order_items (
        order_item_id INTEGER PRIMARY KEY,
        order_id INTEGER NOT NULL REFERENCES {SCHEMA}.orders(order_id),
        product_id INTEGER NOT NULL REFERENCES {SCHEMA}.products(product_id),
        qty INTEGER NOT NULL,
        price NUMERIC(12, 2) NOT NULL
    );
    """,
    f"""
    CREATE TABLE IF NOT EXISTS {SCHEMA}.payments (
        payment_id INTEGER PRIMARY KEY,
        order_id INTEGER NOT NULL REFERENCES {SCHEMA}.orders(order_id),
        amount NUMERIC(12, 2) NOT NULL
    );
    """,
    f"""
    CREATE TABLE IF NOT EXISTS {SCHEMA}.shipments (
        shipment_id INTEGER PRIMARY KEY,
        order_id INTEGER NOT NULL REFERENCES {SCHEMA}.orders(order_id),
        status TEXT NOT NULL
    );
    """,
    f"""
    CREATE TABLE IF NOT EXISTS {SCHEMA}.returns (
        return_id INTEGER PRIMARY KEY,
        order_item_id INTEGER NOT NULL REFERENCES {SCHEMA}.order_items(order_item_id),
        refund NUMERIC(12, 2) NOT NULL
    );
    """,
    f"CREATE INDEX IF NOT EXISTS idx_orders_customer_id ON {SCHEMA}.orders(customer_id);",
    f"CREATE INDEX IF NOT EXISTS idx_orders_store_id ON {SCHEMA}.orders(store_id);",
    f"CREATE INDEX IF NOT EXISTS idx_order_items_order_id ON {SCHEMA}.order_items(order_id);",
    f"CREATE INDEX IF NOT EXISTS idx_order_items_product_id ON {SCHEMA}.order_items(product_id);",
    f"CREATE INDEX IF NOT EXISTS idx_payments_order_id ON {SCHEMA}.payments(order_id);",
    f"CREATE INDEX IF NOT EXISTS idx_shipments_order_id ON {SCHEMA}.shipments(order_id);",
    f"CREATE INDEX IF NOT EXISTS idx_returns_order_item_id ON {SCHEMA}.returns(order_item_id);",
]


def postgres_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "retail_dw"),
        user=os.getenv("POSTGRES_USER", "retail_user"),
        password=os.getenv("POSTGRES_PASSWORD", "retail_password"),
    )


def csv_record_count(csv_path: Path) -> int:
    with csv_path.open(newline="") as file:
        return max(sum(1 for _ in file) - 1, 0)


@dag(
    dag_id="retail_01_csv_to_postgres",
    description="Create PostgreSQL retail_dw schema and import 12 retail CSV files.",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["retail", "postgres", "migration"],
)
def retail_csv_to_postgres():
    @task
    def create_schema_and_tables() -> None:
        with postgres_connection() as conn:
            with conn.cursor() as cur:
                for statement in DDL:
                    cur.execute(statement)

    @task
    def import_csv_files() -> dict[str, int]:
        if not CSV_DIR.exists():
            raise FileNotFoundError(f"CSV directory does not exist: {CSV_DIR}")

        loaded_counts: dict[str, int] = {}
        truncate_before_load = os.getenv("RETAIL_TRUNCATE_BEFORE_LOAD", "true").lower() == "true"

        with postgres_connection() as conn:
            with conn.cursor() as cur:
                if truncate_before_load:
                    table_names = ", ".join(f"{SCHEMA}.{table}" for table in reversed(TABLES_IN_LOAD_ORDER))
                    cur.execute(f"TRUNCATE TABLE {table_names} RESTART IDENTITY CASCADE;")

                for table in TABLES_IN_LOAD_ORDER:
                    csv_path = CSV_DIR / f"{table}.csv"
                    if not csv_path.exists():
                        raise FileNotFoundError(f"Missing CSV file: {csv_path}")

                    with csv_path.open(newline="") as file:
                        reader = csv.reader(file)
                        columns = next(reader)

                    quoted_columns = ", ".join(columns)
                    copy_sql = (
                        f"COPY {SCHEMA}.{table} ({quoted_columns}) "
                        "FROM STDIN WITH (FORMAT CSV, HEADER TRUE)"
                    )

                    with csv_path.open("r", newline="") as file:
                        cur.copy_expert(copy_sql, file)

                    loaded_counts[table] = csv_record_count(csv_path)

        return loaded_counts

    @task
    def validate_postgres_counts(expected_counts: dict[str, int]) -> dict[str, dict[str, int | str]]:
        results: dict[str, dict[str, int | str]] = {}

        with postgres_connection() as conn:
            with conn.cursor() as cur:
                for table, expected in expected_counts.items():
                    cur.execute(f"SELECT COUNT(*) FROM {SCHEMA}.{table};")
                    actual = int(cur.fetchone()[0])
                    status = "OK" if actual == expected else "MISMATCH"
                    results[table] = {
                        "expected": expected,
                        "actual": actual,
                        "status": status,
                    }
                    if status != "OK":
                        raise ValueError(f"Count mismatch for {table}: expected={expected}, actual={actual}")

        return results

    create = create_schema_and_tables()
    loaded = import_csv_files()
    create >> loaded
    validate_postgres_counts(loaded)


retail_csv_to_postgres()
