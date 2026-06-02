# Airflow Migration DAGs

Thư mục này chứa 2 DAG tách đúng theo yêu cầu:

1. `retail_csv_to_postgres.py`
   - Tạo schema `retail_dw` trong PostgreSQL.
   - Tạo 12 bảng quan hệ.
   - Import CSV từ dataset retail vào PostgreSQL.
   - Validate số dòng sau import.

2. `retail_postgres_to_harperdb_distributed.py`
   - Đọc dữ liệu từ PostgreSQL.
   - Transform sang NoSQL denormalized documents.
   - Replicate reference data sang cả 3 HarperDB node.
   - Shard `retail_orders` sang 3 node theo region của store city.

## Biến Môi Trường Cần Có

PostgreSQL:

```bash
POSTGRES_HOST=postgres
POSTGRES_PORT=5432
POSTGRES_DB=retail_dw
POSTGRES_USER=retail_user
POSTGRES_PASSWORD=retail_password
RETAIL_CSV_DIR=/opt/airflow/project/data/raw/retail_dw
```

HarperDB:

```bash
HDB_NODE1_URL=http://100.121.239.36:9925
HDB_NODE2_URL=http://100.102.38.113:9925
HDB_NODE3_URL=http://100.98.185.100:9925
HDB_ADMIN_USERNAME=admin
HDB_ADMIN_PASSWORD=admin
HDB_RETAIL_SCHEMA=retail_migration
HDB_BATCH_SIZE=1000
HDB_CLEANUP_RETAIL_ORDERS_BEFORE_LOAD=false
```

## Thứ Tự Chạy

Chạy theo thứ tự:

```text
retail_01_csv_to_postgres
        |
        v
retail_02_postgres_to_harperdb_distributed
```

Không chạy DAG 2 trước DAG 1, vì DAG 2 cần dữ liệu đã nằm trong PostgreSQL.

## Mô Hình Phân Tán

Reference data được replicate sang cả 3 node:

- `retail_products`
- `retail_stores`

Transactional data được shard theo region của `store_city`:

- `retail_orders`

Mapping hiện tại:

```text
Delhi -> north -> node1
Mumbai -> west -> node2
Pune -> west -> node2
Bangalore -> south -> node3
```

DAG cũng tạo bảng `retail_shard_map` trong HarperDB để mô tả `store_id`, `city`, `region`, `owner_node`, `shard_key`. Điều này giúp demo rõ chiến lược phân mảnh và là nền tảng cho resharding khi update làm đổi region.

## DAG 2 Safety Tasks

DAG 2 có thêm các task an toàn trước khi load:

- `validate_region_mapping`: kiểm tra toàn bộ `stores.city` trong PostgreSQL đều có mapping city -> region -> node.
- `cleanup_orphan_orders`: mặc định bỏ qua. Nếu bật `HDB_CLEANUP_RETAIL_ORDERS_BEFORE_LOAD=true`, task sẽ hard delete các `order_id` hiện có trong `retail_orders` trên cả 3 node trước khi load lại để tránh dữ liệu sai shard/duplicate sau khi đổi chính sách sharding.
- `retail_order_move_log`: bảng HarperDB dùng để ghi log khi demo reshard/update/delete ở tầng ứng dụng.

Không bật cleanup nếu bạn chưa chắc muốn xóa dữ liệu `retail_orders` hiện có trên các HarperDB node.
