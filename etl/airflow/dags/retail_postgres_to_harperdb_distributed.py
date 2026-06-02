"""
Airflow DAG 2: migrate PostgreSQL retail data into distributed HarperDB nodes.

Purpose:
- Read normalized relational data from PostgreSQL schema `retail_dw`.
- Transform data into denormalized NoSQL-style HarperDB records.
- Replicate reference tables to all nodes.
- Shard transactional order documents across 3 HarperDB nodes by store city region.

Required Airflow Python packages:
- apache-airflow
- psycopg2-binary
- requests

Default HarperDB nodes:
- node1: http://100.121.239.36:9925
- node2: http://100.102.38.113:9925
- node3: http://100.98.185.100:9925

Override with env:
- HDB_NODE1_URL, HDB_NODE2_URL, HDB_NODE3_URL
- HDB_ADMIN_USERNAME, HDB_ADMIN_PASSWORD
- HDB_RETAIL_SCHEMA
- HDB_BATCH_SIZE
- HDB_CLEANUP_RETAIL_ORDERS_BEFORE_LOAD
- POSTGRES_HOST, POSTGRES_PORT, POSTGRES_DB, POSTGRES_USER, POSTGRES_PASSWORD

Region sharding policy:
- Delhi -> north -> node1
- Mumbai, Pune -> west -> node2
- Bangalore -> south -> node3
"""

from __future__ import annotations

import os
from collections import defaultdict
from datetime import date, datetime
from decimal import Decimal
from typing import Any

import psycopg2
import psycopg2.extras
import requests
from airflow.decorators import dag, task


PG_SCHEMA = "retail_dw"
HDB_SCHEMA = os.getenv("HDB_RETAIL_SCHEMA", "retail_migration")
BATCH_SIZE = int(os.getenv("HDB_BATCH_SIZE", "1000"))
CLEANUP_RETAIL_ORDERS_BEFORE_LOAD = (
    os.getenv("HDB_CLEANUP_RETAIL_ORDERS_BEFORE_LOAD", "false").lower() == "true"
)

HDB_NODES = [
    {
        "name": "node1",
        "url": os.getenv("HDB_NODE1_URL", "http://100.121.239.36:9925"),
    },
    {
        "name": "node2",
        "url": os.getenv("HDB_NODE2_URL", "http://100.102.38.113:9925"),
    },
    {
        "name": "node3",
        "url": os.getenv("HDB_NODE3_URL", "http://100.98.185.100:9925"),
    },
]

HDB_AUTH = (
    os.getenv("HDB_ADMIN_USERNAME", "admin"),
    os.getenv("HDB_ADMIN_PASSWORD", "admin"),
)

HDB_TABLES = {
    "retail_products": "product_id",
    "retail_stores": "store_id",
    "retail_orders": "order_id",
    "retail_shard_map": "store_id",
    "retail_order_move_log": "move_id",
    "migration_benchmark_results": "benchmark_id",
}


def postgres_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "retail_dw"),
        user=os.getenv("POSTGRES_USER", "retail_user"),
        password=os.getenv("POSTGRES_PASSWORD", "retail_password"),
    )


def normalize_value(value: Any) -> Any:
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, list):
        return [normalize_value(item) for item in value]
    if isinstance(value, dict):
        return {key: normalize_value(item) for key, item in value.items()}
    return value


def normalize_record(record: dict[str, Any]) -> dict[str, Any]:
    return {key: normalize_value(value) for key, value in record.items()}


def hdb_operation(node: dict[str, str], payload: dict[str, Any], timeout: int = 120) -> Any:
    response = requests.post(node["url"], json=payload, auth=HDB_AUTH, timeout=timeout)
    try:
        data = response.json()
    except ValueError:
        response.raise_for_status()
        return response.text

    if response.status_code >= 400:
        raise RuntimeError(f"HarperDB HTTP {response.status_code} on {node['name']}: {data}")
    if isinstance(data, dict) and data.get("error"):
        raise RuntimeError(f"HarperDB error on {node['name']}: {data}")
    return data


def hdb_operation_ignore_exists(node: dict[str, str], payload: dict[str, Any]) -> None:
    try:
        hdb_operation(node, payload)
    except RuntimeError as exc:
        message = str(exc).lower()
        if "already exists" not in message and "exists" not in message:
            raise


def hdb_upsert_batch(node: dict[str, str], table: str, records: list[dict[str, Any]]) -> None:
    if not records:
        return
    hdb_operation(
        node,
        {
            "operation": "upsert",
            "schema": HDB_SCHEMA,
            "table": table,
            "records": records,
        },
    )


def hdb_delete_batch(node: dict[str, str], table: str, hash_values: list[Any]) -> None:
    if not hash_values:
        return
    hdb_operation(
        node,
        {
            "operation": "delete",
            "schema": HDB_SCHEMA,
            "table": table,
            "hash_values": hash_values,
        },
    )


REGION_NODE_MAP = {
    "north": "node1",
    "west": "node2",
    "south": "node3",
}

CITY_REGION_MAP = {
    "Delhi": "north",
    "Mumbai": "west",
    "Pune": "west",
    "Bangalore": "south",
}


def region_for_city(city: str) -> str:
    try:
        return CITY_REGION_MAP[city]
    except KeyError as exc:
        known_cities = ", ".join(sorted(CITY_REGION_MAP))
        raise ValueError(f"No region mapping for city={city!r}. Known cities: {known_cities}") from exc


def target_node_for_region(region: str) -> dict[str, str]:
    target_node_name = REGION_NODE_MAP[region]
    for node in HDB_NODES:
        if node["name"] == target_node_name:
            return node
    raise ValueError(f"No HarperDB node configured for region={region!r}, node={target_node_name!r}")


def chunked(values: list[Any], size: int):
    for index in range(0, len(values), size):
        yield values[index : index + size]


def flush_node_batches(table: str, batches: dict[str, list[dict[str, Any]]]) -> None:
    nodes_by_name = {node["name"]: node for node in HDB_NODES}
    for node_name, records in batches.items():
        hdb_upsert_batch(nodes_by_name[node_name], table, records)
        records.clear()


@dag(
    dag_id="retail_02_postgres_to_harperdb_distributed",
    description="Transform PostgreSQL retail data and distribute NoSQL documents to HarperDB nodes.",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["retail", "postgres", "harperdb", "distributed"],
)
def retail_postgres_to_harperdb_distributed():
    @task
    def create_harperdb_schema_and_tables() -> None:
        for node in HDB_NODES:
            hdb_operation_ignore_exists(
                node,
                {
                    "operation": "create_schema",
                    "schema": HDB_SCHEMA,
                },
            )
            for table, hash_attribute in HDB_TABLES.items():
                hdb_operation_ignore_exists(
                    node,
                    {
                        "operation": "create_table",
                        "schema": HDB_SCHEMA,
                        "table": table,
                        "hash_attribute": hash_attribute,
                    },
                )

    @task
    def validate_region_mapping() -> dict[str, Any]:
        configured_nodes = {node["name"] for node in HDB_NODES}
        mapped_nodes = set(REGION_NODE_MAP.values())
        missing_nodes = sorted(mapped_nodes - configured_nodes)
        if missing_nodes:
            raise ValueError(f"REGION_NODE_MAP references missing HDB nodes: {missing_nodes}")

        sql = f"""
            SELECT
                city,
                COUNT(*)::INTEGER AS store_count
            FROM {PG_SCHEMA}.stores
            GROUP BY city
            ORDER BY city;
        """

        mapping_summary = []
        unmapped_cities = []
        with postgres_connection() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(sql)
                for row in cur:
                    city = row["city"]
                    if city not in CITY_REGION_MAP:
                        unmapped_cities.append(city)
                        continue
                    region = region_for_city(city)
                    node = target_node_for_region(region)
                    mapping_summary.append(
                        {
                            "city": city,
                            "store_count": row["store_count"],
                            "region": region,
                            "owner_node": node["name"],
                        }
                    )

        if unmapped_cities:
            raise ValueError(f"Missing region mapping for cities: {sorted(unmapped_cities)}")

        return {
            "status": "OK",
            "cleanup_before_load": CLEANUP_RETAIL_ORDERS_BEFORE_LOAD,
            "mapping": mapping_summary,
        }

    @task
    def cleanup_orphan_orders() -> dict[str, Any]:
        if not CLEANUP_RETAIL_ORDERS_BEFORE_LOAD:
            return {
                "status": "SKIPPED",
                "reason": "Set HDB_CLEANUP_RETAIL_ORDERS_BEFORE_LOAD=true to hard-delete existing retail_orders before reload.",
            }

        sql = f"SELECT order_id FROM {PG_SCHEMA}.orders ORDER BY order_id;"
        deleted_by_node = {node["name"]: 0 for node in HDB_NODES}

        with postgres_connection() as conn:
            with conn.cursor(name="retail_cleanup_order_cursor") as cur:
                cur.itersize = BATCH_SIZE
                cur.execute(sql)

                batch: list[int] = []
                for row in cur:
                    batch.append(int(row[0]))
                    if len(batch) >= BATCH_SIZE:
                        for node in HDB_NODES:
                            hdb_delete_batch(node, "retail_orders", batch)
                            deleted_by_node[node["name"]] += len(batch)
                        batch.clear()

                if batch:
                    for node in HDB_NODES:
                        hdb_delete_batch(node, "retail_orders", batch)
                        deleted_by_node[node["name"]] += len(batch)

        return {
            "status": "HARD_DELETE_ATTEMPTED",
            "table": "retail_orders",
            "deleted_hash_values_by_node": deleted_by_node,
        }

    @task
    def replicate_reference_products() -> int:
        sql = f"""
            SELECT
                p.product_id,
                p.category_id,
                c.category_name,
                p.supplier_id,
                s.country AS supplier_country,
                p.price
            FROM {PG_SCHEMA}.products p
            JOIN {PG_SCHEMA}.categories c ON c.category_id = p.category_id
            JOIN {PG_SCHEMA}.suppliers s ON s.supplier_id = p.supplier_id
            ORDER BY p.product_id;
        """

        count = 0
        with postgres_connection() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(sql)
                while rows := cur.fetchmany(BATCH_SIZE):
                    records = [normalize_record(dict(row)) for row in rows]
                    for node in HDB_NODES:
                        hdb_upsert_batch(node, "retail_products", records)
                    count += len(records)
        return count

    @task
    def replicate_reference_stores() -> int:
        sql = f"""
            SELECT
                s.store_id,
                s.city,
                COUNT(e.employee_id)::INTEGER AS employee_count,
                COALESCE(AVG(e.salary), 0) AS average_salary
            FROM {PG_SCHEMA}.stores s
            LEFT JOIN {PG_SCHEMA}.employees e ON e.store_id = s.store_id
            GROUP BY s.store_id, s.city
            ORDER BY s.store_id;
        """

        count = 0
        shard_map_records: list[dict[str, Any]] = []
        with postgres_connection() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(sql)
                while rows := cur.fetchmany(BATCH_SIZE):
                    records = []
                    for row in rows:
                        record = normalize_record(dict(row))
                        region = region_for_city(record["city"])
                        node = target_node_for_region(region)
                        record["region"] = region
                        record["owner_node"] = node["name"]
                        record["shard_key"] = region
                        records.append(record)
                        shard_map_records.append(
                            {
                                "store_id": record["store_id"],
                                "city": record["city"],
                                "region": region,
                                "owner_node": node["name"],
                                "shard_key": region,
                            }
                        )

                    for node in HDB_NODES:
                        hdb_upsert_batch(node, "retail_stores", records)
                    count += len(records)

        for node in HDB_NODES:
            hdb_upsert_batch(node, "retail_shard_map", shard_map_records)
        return count

    @task
    def distribute_order_documents() -> dict[str, int]:
        sql = f"""
            SELECT
                o.order_id,
                o.customer_id,
                c.city AS customer_city,
                c.signup_date,
                o.store_id,
                s.city AS store_city,
                o.order_date,
                o.promotion_id,
                promo.discount,
                COALESCE(pay.amount, 0) AS payment_amount,
                ship.status AS shipment_status,
                COALESCE(
                    json_agg(
                        json_build_object(
                            'order_item_id', oi.order_item_id,
                            'product_id', p.product_id,
                            'category_id', p.category_id,
                            'category_name', cat.category_name,
                            'supplier_id', p.supplier_id,
                            'supplier_country', sup.country,
                            'qty', oi.qty,
                            'unit_price', oi.price,
                            'line_total', oi.qty * oi.price,
                            'return_id', r.return_id,
                            'refund', r.refund
                        )
                        ORDER BY oi.order_item_id
                    ) FILTER (WHERE oi.order_item_id IS NOT NULL),
                    '[]'::json
                ) AS items
            FROM {PG_SCHEMA}.orders o
            JOIN {PG_SCHEMA}.customers c ON c.customer_id = o.customer_id
            JOIN {PG_SCHEMA}.stores s ON s.store_id = o.store_id
            JOIN {PG_SCHEMA}.promotions promo ON promo.promotion_id = o.promotion_id
            LEFT JOIN {PG_SCHEMA}.payments pay ON pay.order_id = o.order_id
            LEFT JOIN {PG_SCHEMA}.shipments ship ON ship.order_id = o.order_id
            LEFT JOIN {PG_SCHEMA}.order_items oi ON oi.order_id = o.order_id
            LEFT JOIN {PG_SCHEMA}.products p ON p.product_id = oi.product_id
            LEFT JOIN {PG_SCHEMA}.categories cat ON cat.category_id = p.category_id
            LEFT JOIN {PG_SCHEMA}.suppliers sup ON sup.supplier_id = p.supplier_id
            LEFT JOIN {PG_SCHEMA}.returns r ON r.order_item_id = oi.order_item_id
            GROUP BY
                o.order_id,
                o.customer_id,
                c.city,
                c.signup_date,
                o.store_id,
                s.city,
                o.order_date,
                o.promotion_id,
                promo.discount,
                pay.amount,
                ship.status
            ORDER BY o.order_id;
        """

        counts_by_node = {node["name"]: 0 for node in HDB_NODES}
        batches: dict[str, list[dict[str, Any]]] = defaultdict(list)

        with postgres_connection() as conn:
            with conn.cursor(name="retail_order_document_cursor", cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.itersize = BATCH_SIZE
                cur.execute(sql)

                for row in cur:
                    record = normalize_record(dict(row))
                    region = region_for_city(record["store_city"])
                    node = target_node_for_region(region)
                    record["region"] = region
                    record["owner_node"] = node["name"]
                    record["shard_key"] = region
                    record["shard_strategy"] = "city_region"
                    record["migration_loaded_at"] = datetime.utcnow().isoformat()

                    batches[node["name"]].append(record)
                    counts_by_node[node["name"]] += 1

                    if len(batches[node["name"]]) >= BATCH_SIZE:
                        hdb_upsert_batch(node, "retail_orders", batches[node["name"]])
                        batches[node["name"]].clear()

        flush_node_batches("retail_orders", batches)
        return counts_by_node

    create = create_harperdb_schema_and_tables()
    validated = validate_region_mapping()
    cleanup = cleanup_orphan_orders()
    products = replicate_reference_products()
    stores = replicate_reference_stores()
    orders = distribute_order_documents()

    create >> validated >> cleanup >> [products, stores] >> orders


retail_postgres_to_harperdb_distributed()
