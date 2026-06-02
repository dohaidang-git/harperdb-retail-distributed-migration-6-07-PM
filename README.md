# HarperDB NoSQL Distributed Retail Project

Course project for a distributed NoSQL database system using HarperDB, PostgreSQL, Apache Airflow, Docker, and Python notebooks. The project demonstrates an RDBMS-to-NoSQL migration pipeline, region-based sharding across three HarperDB nodes, selective replication of reference data, distributed validation, CRUD/resharding scenarios, and business-oriented retail analytics queries.

## Project Scope

The system models a retail data platform with the following flow:

```text
Retail CSV Dataset
        |
        | Airflow DAG 1
        v
PostgreSQL relational schema: retail_dw
        |
        | Airflow DAG 2
        v
HarperDB NoSQL schema: retail_migration
        |
        +-- node1: north  - Delhi
        +-- node2: west   - Mumbai, Pune
        +-- node3: south  - Bangalore
```

The project intentionally separates the relational source model from the NoSQL target model. PostgreSQL stores normalized tables, while HarperDB stores denormalized documents and distributed reference tables.

## Main Features

- Import a 12-table retail dataset into PostgreSQL using Airflow.
- Convert normalized relational data into denormalized NoSQL documents.
- Distribute `retail_orders` across three HarperDB nodes by region.
- Replicate reference tables such as `retail_products`, `retail_stores`, and `retail_shard_map`.
- Validate data consistency across reachable HarperDB nodes.
- Demonstrate CRUD, hard delete, and region-based resharding.
- Run business-oriented retail queries on HarperDB data.
- Provide notebooks and reports for course demonstration and documentation.

## Architecture

### Components

| Component | Role |
|---|---|
| Docker Compose | Local service orchestration. |
| HarperDB 4.7.15 | NoSQL database engine for each node. |
| PostgreSQL 16 | Relational source database for migration. |
| Apache Airflow 2.10.5 | ETL orchestration. |
| Python notebooks | Validation, CRUD, resharding, native replication experiments, and analytics. |
| Tailscale IPs | Private networking between the three machines. |

### Node Mapping

| Node | Tailscale IP | Region | Store cities |
|---|---|---|---|
| node1 | `100.121.239.36` | `north` | Delhi |
| node2 | `100.102.38.113` | `west` | Mumbai, Pune |
| node3 | `100.98.185.100` | `south` | Bangalore |

Node 2 is the main development machine in the current setup.

## Repository Structure

```text
.
├── docker-compose.yml
├── docker-compose.local-3nodes.yml
├── docs/
│   ├── DATABASE_AND_DAG_FLOW.md
│   ├── DATASET_SELECTION.md
│   ├── DOCKER_SETUP.md
│   ├── AIRFLOW_DOCKER_SETUP.md
│   ├── PYTHON_REPLICATION_SETUP.md
│   └── distributed_design_replication_clustering.html
├── etl/
│   └── airflow/
│       └── dags/
│           ├── retail_csv_to_postgres.py
│           └── retail_postgres_to_harperdb_distributed.py
├── notebooks/
│   ├── postgres_retail_validation_queries.ipynb
│   ├── retail_distributed_data_validation.ipynb
│   ├── retail_distributed_data_validation_v2_timeout.ipynb
│   ├── retail_distributed_crud_resharding_demo.ipynb
│   ├── retail_distributed_crud_resharding_demo_v2_timeout.ipynb
│   ├── retail_harperdb_business_queries.ipynb
│   └── harperdb_native_replication_setup_v3_debug.ipynb
├── scripts/
│   ├── distributed_crud.py
│   ├── federated_client.py
│   ├── python_replication_agent.py
│   └── setup_python_replication.py
├── reports/
├── packages/
└── README.md
```

## Database Design

### PostgreSQL Source Schema

PostgreSQL stores the source data in schema:

```text
retail_dw
```

Main relational tables:

```text
categories
customers
stores
suppliers
promotions
employees
products
orders
order_items
payments
shipments
returns
```

The PostgreSQL model is normalized. Order details require joins across multiple tables such as `orders`, `customers`, `stores`, `order_items`, `products`, `categories`, `suppliers`, `payments`, `shipments`, and `returns`.

### HarperDB Target Schema

HarperDB stores transformed data in schema:

```text
retail_migration
```

Main HarperDB tables:

| Table | Hash attribute | Storage strategy |
|---|---|---|
| `retail_products` | `product_id` | Replicated reference table |
| `retail_stores` | `store_id` | Replicated reference table |
| `retail_shard_map` | `store_id` | Replicated reference table |
| `retail_orders` | `order_id` | Sharded by region |
| `retail_order_move_log` | `move_id` | Replicated operation log |
| `migration_benchmark_results` | `benchmark_id` | Benchmark output table |

`retail_orders` is denormalized. Each order document includes customer data, store data, payment information, shipment status, region metadata, and an `items` array containing order item details.

## Dataset

Recommended dataset:

```text
Retail Data Warehouse - 12 Table 1M+ Rows Dataset
```

Dataset documentation is available in:

```text
docs/DATASET_SELECTION.md
```

Expected CSV location for Airflow:

```text
data/raw/retail_dw/
```

Expected CSV files:

```text
categories.csv
customers.csv
stores.csv
suppliers.csv
promotions.csv
employees.csv
products.csv
orders.csv
order_items.csv
payments.csv
shipments.csv
returns.csv
```

Large raw datasets should not be committed to GitHub unless required by the course submission rules. Prefer documenting the Kaggle source and placing downloaded files locally.

## Quick Start

### 1. Configure environment

Create or update `.env` from the example file:

```bash
cp .env.machine2.example .env
```

Important variables:

```env
HDB_ADMIN_USERNAME=admin
HDB_ADMIN_PASSWORD=admin
HDB_NODE1_URL=http://100.121.239.36:9925
HDB_NODE2_URL=http://100.102.38.113:9925
HDB_NODE3_URL=http://100.98.185.100:9925
POSTGRES_DB=retail_dw
POSTGRES_USER=retail_user
POSTGRES_PASSWORD=retail_password
HDB_CLEANUP_RETAIL_ORDERS_BEFORE_LOAD=false
```

For public GitHub repositories, do not commit real credentials. The default values above are for local course demonstration only.

### 2. Start services

```bash
docker compose up -d
```

Check containers:

```bash
docker compose ps
```

Airflow UI:

```text
http://localhost:8080
```

Default Airflow login:

```text
admin / admin
```

### 3. Place retail CSV files

Place the 12 CSV files under:

```text
data/raw/retail_dw/
```

This folder is mounted into Airflow as:

```text
/opt/airflow/project/data/raw/retail_dw
```

### 4. Run Airflow DAG 1

Run:

```text
retail_01_csv_to_postgres
```

Purpose:

```text
CSV files -> PostgreSQL schema retail_dw
```

The DAG creates relational tables, loads CSV files, and validates row counts.

### 5. Validate PostgreSQL

Open:

```text
notebooks/postgres_retail_validation_queries.ipynb
```

This notebook checks table counts, schema metadata, joins, orphan foreign keys, and PostgreSQL query performance.

### 6. Run Airflow DAG 2

Run:

```text
retail_02_postgres_to_harperdb_distributed
```

Purpose:

```text
PostgreSQL retail_dw -> HarperDB retail_migration on 3 nodes
```

The DAG:

- creates HarperDB schema and tables;
- validates city-to-region mapping;
- optionally cleans old `retail_orders`;
- replicates reference tables to all nodes;
- denormalizes and shards order documents by region.

### 7. Validate HarperDB distribution

Recommended notebook:

```text
notebooks/retail_distributed_data_validation_v2_timeout.ipynb
```

The V2 notebook includes short timeouts and offline-node detection. If one node is down, the notebook reports partial validation instead of waiting for a long timeout.

### 8. Run CRUD and resharding demo

Recommended notebook:

```text
notebooks/retail_distributed_crud_resharding_demo_v2_timeout.ipynb
```

The notebook demonstrates:

- insert by region;
- update with unchanged region;
- update with changed region;
- insert into new node and delete from old node;
- hard delete;
- move log replication.

### 9. Run business queries

Open:

```text
notebooks/retail_harperdb_business_queries.ipynb
```

This notebook contains retail analytics queries such as:

- revenue by region;
- revenue by city;
- shipment status analysis;
- discount analysis;
- top orders;
- category revenue from nested `items`;
- supplier country contribution;
- basket size;
- refund/return analysis.

## Airflow DAG Details

### DAG 1: `retail_01_csv_to_postgres`

File:

```text
etl/airflow/dags/retail_csv_to_postgres.py
```

Task flow:

```text
create_schema_and_tables
        |
        v
import_csv_files
        |
        v
validate_postgres_counts
```

Failure behavior:

- missing CSV directory fails the DAG;
- missing CSV file fails the DAG;
- row count mismatch fails the DAG.

### DAG 2: `retail_02_postgres_to_harperdb_distributed`

File:

```text
etl/airflow/dags/retail_postgres_to_harperdb_distributed.py
```

Task flow:

```text
create_harperdb_schema_and_tables
        |
        v
validate_region_mapping
        |
        v
cleanup_orphan_orders
        |
        +-----------------------------+
        |                             |
        v                             v
replicate_reference_products   replicate_reference_stores
        |                             |
        +--------------+--------------+
                       |
                       v
          distribute_order_documents
```

Failure behavior:

- unmapped city fails the DAG;
- HarperDB HTTP error fails the current task;
- unreachable node fails the current task;
- already-existing schema/table errors are ignored intentionally;
- Airflow does not rollback HarperDB records already written before a task fails.

## Reload and Upsert Behavior

DAG 2 uses HarperDB `upsert`.

If a record with the same hash key already exists:

```text
same key + new content -> old document is updated
```

For example:

```text
retail_orders.hash_attribute = order_id
```

If a new document has the same `order_id`, HarperDB updates that existing document on the node receiving the upsert.

Important limitation:

```text
If an order changes region, DAG 2 does not perform incremental resharding automatically.
```

Safe options:

- Use `HDB_CLEANUP_RETAIL_ORDERS_BEFORE_LOAD=true` before a full reload.
- Use the CRUD/resharding notebook for per-record resharding demos.
- Add an incremental resharding task if production-like synchronization is required.

Do not keep two different records with the same `order_id` in `retail_orders`. If history is required, introduce a separate table such as `retail_order_versions` with a physical key like `order_version_id`.

## Replication Notes

The stable implementation in this project uses application-level replication for reference tables: Python/Airflow writes the same reference data to all target nodes.

Native HarperDB replication experiments are kept in:

```text
notebooks/harperdb_native_replication_setup_v3_debug.ipynb
```

These experiments are useful for learning HarperDB clustering, but the main migration pipeline does not depend on successful native replication. This avoids overclaiming distributed transaction or global consistency behavior.

## Handling Offline Nodes

If one HarperDB node is offline:

- local queries on available nodes can still run;
- full validation across three nodes is not possible;
- global order counts are partial;
- reference table replication cannot be fully verified;
- `retail_orders` for the offline region are unavailable unless a replica strategy is added.

Use the V2 notebooks with timeout support:

```text
notebooks/retail_distributed_data_validation_v2_timeout.ipynb
notebooks/retail_distributed_crud_resharding_demo_v2_timeout.ipynb
```

## Useful Commands

Start services:

```bash
docker compose up -d
```

Check services:

```bash
docker compose ps
```

View Airflow scheduler logs:

```bash
docker compose logs --tail=100 airflow-scheduler
```

View HarperDB node 2 logs:

```bash
docker compose logs --tail=100 harperdb-node-2
```

Restart Airflow after changing `.env`:

```bash
docker compose up -d airflow-scheduler airflow-webserver
```

Check HarperDB API:

```bash
curl -u admin:admin http://100.102.38.113:9925
```

Search one record by id:

```bash
curl -sS -u admin:admin http://100.102.38.113:9925 \
  -H "Content-Type: application/json" \
  -d '{
    "operation": "search_by_id",
    "schema": "retail_migration",
    "table": "retail_orders",
    "hash_values": [1],
    "get_attributes": ["*"]
  }'
```

## Documentation

Recommended reading order:

1. `docs/DATABASE_AND_DAG_FLOW.md`
2. `docs/DATASET_SELECTION.md`
3. `docs/DOCKER_SETUP.md`
4. `docs/AIRFLOW_DOCKER_SETUP.md`
5. `reports/NHOM14_BTL2_SCREENSHOT_GUIDE.md`
6. `reports/NHOM14_BTL2_REVISED_REPORT.docx`

## Known Limitations

- The project demonstrates distributed data placement, but it is not a full distributed transaction system.
- `retail_orders` is sharded by region and does not have automatic failover.
- Airflow stops on task errors, but HarperDB writes already completed before the error are not rolled back.
- DAG 2 does not currently perform incremental delete detection for records removed from PostgreSQL.
- DAG 2 does not automatically move old order records if a shard key changes unless cleanup or explicit resharding logic is used.
- Native HarperDB replication is experimental in this repository; the main working path uses application-level writes for reference data.
- Benchmark results should be generated locally before making final performance claims.

## Suggested Future Improvements

- Add Airflow preflight health check task for all HarperDB nodes before loading.
- Add retries, retry delay, and execution timeout to Airflow tasks.
- Add `max_active_runs=1` to migration DAGs to avoid concurrent writes.
- Add post-load validation as an Airflow DAG task instead of only notebooks.
- Add migration run logs with `dag_run_id`, record counts, node status, and timestamps.
- Add incremental resharding for changed `store_city` or `region`.
- Add `retail_order_versions` if historical versions of the same business order must be preserved.

## Academic Use

This repository is designed for a university course project. The implementation focuses on showing the system design, migration process, distributed data placement, validation workflow, and practical trade-offs. It should not be presented as a production-ready distributed database platform without additional consistency, failover, monitoring, security, and operational hardening.
