# Airflow + PostgreSQL Setup

Setup này dùng để chạy DAG 1: `retail_01_csv_to_postgres`.

## Services

- `postgres`: PostgreSQL đích để chứa dataset retail schema `retail_dw`.
- `airflow-db`: PostgreSQL metadata riêng cho Airflow.
- `airflow-init`: init Airflow database và tạo user admin.
- `airflow-webserver`: Airflow UI tại `http://localhost:8080`.
- `airflow-scheduler`: scheduler để chạy DAG.

## Login Airflow

```text
URL: http://localhost:8080
Username: admin
Password: admin
```

## Chạy DAG 1

```bash
cd /home/dohaidang/HarperDB_NoSQL_Distributed_Project

docker compose up -d postgres airflow-db
docker compose up airflow-init
docker compose up -d airflow-webserver airflow-scheduler
```

Mở UI:

```text
http://localhost:8080
```

Unpause và trigger DAG:

```text
retail_01_csv_to_postgres
```

Hoặc chạy bằng terminal:

```bash
docker compose exec airflow-scheduler airflow dags trigger retail_01_csv_to_postgres
docker compose exec airflow-scheduler airflow dags list-runs -d retail_01_csv_to_postgres
```

## Kiểm Tra PostgreSQL Sau Khi Import

```bash
docker compose exec postgres psql -U retail_user -d retail_dw -c "\dt retail_dw.*"
docker compose exec postgres psql -U retail_user -d retail_dw -c "SELECT COUNT(*) FROM retail_dw.order_items;"
docker compose exec postgres psql -U retail_user -d retail_dw -c "SELECT COUNT(*) FROM retail_dw.orders;"
```

Expected:

- `order_items`: 600000
- `orders`: 300000
- Tổng 12 bảng: hơn 1.5M records.

## Lưu Ý

- DAG 1 chỉ import CSV vào PostgreSQL.
- DAG 2 mới làm phần migrate PostgreSQL sang HarperDB distributed nodes.
- Nếu đổi password PostgreSQL, cập nhật `.env` và restart Airflow.
