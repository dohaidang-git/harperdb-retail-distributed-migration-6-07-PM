# Project Action Plan - HarperDB Distributed + RDBMS to NoSQL Migration

File này là checklist tổng hợp cho đồ án. Mục tiêu là nhìn vào một file này để biết project đang có gì, còn thiếu gì, và nên tổ chức tiếp như thế nào.

## 1. Mục Tiêu Đồ Án

Project có 2 phần chính:

1. **HarperDB NoSQL Distributed Database**
   - Chạy HarperDB trên nhiều máy.
   - Có dữ liệu phân tán theo node.
   - Có federated query ở tầng Python.
   - Có CRUD và replication chọn lọc bằng Python.

2. **Bonus: RDBMS to NoSQL Migration**
   - Dùng dataset retail 12 bảng, hơn 1M records.
   - Import dữ liệu vào PostgreSQL làm nguồn RDBMS.
   - Dùng Airflow hoặc Python ETL để migrate sang HarperDB.
   - So sánh query PostgreSQL vs HarperDB.
   - Viết báo cáo ưu/nhược điểm khi chuyển từ RDBMS sang NoSQL.

## 2. Tình Trạng Hiện Tại

### Đã Có

- Dataset retail đã nằm ở `data/raw/retail_dw`.
- Dataset có đủ 12 bảng CSV.
- Tổng dữ liệu thực tế là hơn 1.5M records.
- Đã kiểm tra primary key không trùng, không null.
- Đã kiểm tra foreign key cơ bản hợp lệ.
- Đã có Docker Compose cho HarperDB.
- Đã có script kiểm tra cluster/node/route.
- Đã có Python replication agent.
- Đã có notebook demo CRUD + replication.
- Đã có notebook federated query 2 node.
- Đã có tài liệu setup Docker và Python replication.

### Còn Thiếu

- PostgreSQL service cho phần migration đã được thêm vào Docker Compose.
- SQL DDL tạo 12 bảng retail trong PostgreSQL.
- Script import CSV vào PostgreSQL.
- Airflow DAG 1 đã có file, còn cần chạy thật với PostgreSQL.
- Airflow DAG 2 đã có file, còn cần chạy thật với HarperDB 3 node.
- Model HarperDB NoSQL cho retail dataset.
- Benchmark query PostgreSQL vs HarperDB.
- Báo cáo kỹ thuật cho Requirement 4.
- Kịch bản video demo.

## 3. Cấu Trúc Project Đề Xuất

Nên giữ project theo cấu trúc sau:

```text
HarperDB_NoSQL_Distributed_Project/
├── README.md
├── docker-compose.yml
├── docker-compose.local-3nodes.yml
├── .env
├── .env.machine2.example
├── data/
│   ├── raw/
│   │   └── retail_dw/
│   └── processed/
├── docs/
│   ├── DATASET_SELECTION.md
│   ├── DOCKER_SETUP.md
│   ├── PYTHON_REPLICATION_SETUP.md
│   ├── NOTEBOOK_CHANGELOG.md
│   ├── cluster.md
│   └── distributed_design_replication_clustering.html
├── notebooks/
│   ├── federated_queries_2_nodes.ipynb
│   └── distributed_crud_replication_demo.ipynb
├── scripts/
│   ├── check_node.sh
│   ├── check_routes.sh
│   ├── check_cluster.sh
│   ├── configure_cluster.sh
│   ├── distributed_crud.py
│   ├── python_replication_agent.py
│   ├── setup_python_replication.py
│   └── ...
├── sql/
│   └── postgres/
├── etl/
│   ├── airflow/
│   │   └── dags/
│   └── python/
├── benchmarks/
├── reports/
└── packages/
```

Lý do chia như vậy:

- `data/`: chỉ chứa dữ liệu, tránh để CSV lẫn với code.
- `docs/`: chứa tài liệu báo cáo, hướng dẫn setup, checklist.
- `notebooks/`: chứa demo để chạy thủ công trong Jupyter.
- `scripts/`: chứa code chạy thật.
- `sql/postgres/`: chứa DDL, index, query benchmark của PostgreSQL.
- `etl/`: chứa pipeline migration.
- `benchmarks/`: chứa script đo hiệu năng và kết quả.
- `reports/`: chứa báo cáo cuối cùng và outline video demo.
- `packages/`: chứa file nén gửi sang máy khác.

## 4. Checklist Chi Tiết

### A. HarperDB Distributed Core

- [x] Có Docker Compose cho HarperDB node hiện tại.
- [x] Có `.env` chứa IP node 1, node 2, node 3.
- [x] Có script kiểm tra node.
- [x] Có script kiểm tra cluster route/status.
- [ ] Chạy lại health check trên cả 3 máy trước demo.
- [ ] Ghi lại ảnh/log `cluster_status`.
- [ ] Viết giải thích rõ: native clustering không phải trọng tâm chính nếu connection không ổn định.

### B. Python CRUD + Replication

- [x] Có `python_replication_agent.py`.
- [x] Có `distributed_crud.py`.
- [x] Có script setup replication cho node 1, node 2, node 3.
- [x] Có script chạy replication agent cho node 1, node 2, node 3.
- [x] Có bảng `courses_reviews`.
- [x] Có notebook demo CRUD + replication.
- [ ] Chạy demo insert từ node 2 và kiểm tra node 1/node 3 nhận dữ liệu.
- [ ] Chạy demo update từ node 1 và kiểm tra node 2/node 3 nhận bản mới.
- [ ] Chạy demo soft delete từ node 3 và kiểm tra tombstone replicate.
- [ ] Nếu cần hard delete, bổ sung delete log hoặc tombstone + garbage collection.

### C. Federated Query

- [x] Có notebook federated query 2 node.
- [x] Có join ở tầng Python.
- [ ] Chuẩn bị câu giải thích trong báo cáo: HarperDB hiện tại không đóng vai trò distributed SQL optimizer.
- [ ] Thêm benchmark thời gian query node đơn và query liên node nếu muốn tăng điểm.

### D. Retail Dataset

- [x] Chọn dataset không dùng Olist.
- [x] Dataset có hơn 1M records.
- [x] Dataset có 12 bảng quan hệ.
- [x] Dataset đã giải nén vào project.
- [x] Kiểm tra khóa chính.
- [x] Kiểm tra khóa ngoại.
- [x] Ghi nhận thống kê số dòng từng bảng từ PostgreSQL sau import.

### E. PostgreSQL Source Database

- [x] Thêm PostgreSQL vào Docker Compose.
- [x] Tạo Airflow DAG import CSV vào PostgreSQL: `etl/airflow/dags/retail_csv_to_postgres.py`.
- [ ] Tách DDL ra file `sql/postgres/01_create_schema.sql` nếu muốn chạy ngoài Airflow.
- [x] DAG đã chứa logic tạo 12 bảng: `customers`, `stores`, `employees`, `categories`, `suppliers`, `products`, `promotions`, `orders`, `order_items`, `payments`, `shipments`, `returns`.
- [ ] Tạo primary key cho 12 bảng.
- [ ] Tạo foreign key cho các quan hệ chính.
- [ ] Tạo index cho các cột join lớn như `order_id`, `customer_id`, `store_id`, `product_id`.
- [x] Import CSV vào PostgreSQL bằng Airflow DAG 1.

### F. ETL Migration

- [x] Chọn ETL tool: Airflow.
- [x] Tạo Airflow DAG migrate PostgreSQL sang HarperDB: `etl/airflow/dags/retail_postgres_to_harperdb_distributed.py`.
- [x] DAG đã có bước extract từ PostgreSQL.
- [x] DAG đã có bước transform sang mô hình NoSQL denormalized.
- [x] DAG đã có bước load vào HarperDB.
- [x] Chạy DAG 1 thật trong Airflow và import thành công vào PostgreSQL.
- [ ] Chạy DAG 2 thật sau khi sẵn sàng migrate sang HarperDB 3 node.
- [ ] Ghi log số record migrate thành công.
- [ ] Ghi log thời gian migration.

### G. HarperDB NoSQL Model Cho Retail

Không nên copy nguyên 12 bảng sang HarperDB rồi gọi là NoSQL. Nên tạo các bảng denormalized:

- [ ] `retail_orders`: document đơn hàng gồm order, customer summary, items, payment, shipment, return.
- [ ] `retail_products`: product + category + supplier.
- [ ] `retail_customers`: customer profile + order summary.
- [ ] `retail_stores`: store + employee summary.
- [ ] `migration_benchmark_results`: lưu kết quả benchmark.

### H. Phân Tán 3 Máy Cho Retail

- [x] Chuyển DAG 2 sang region-based sharding theo `store_city`.
- [x] Node 1 giữ region `north` với city `Delhi`.
- [x] Node 2 giữ region `west` với city `Mumbai`, `Pune`.
- [x] Node 3 giữ region `south` với city `Bangalore`.
- [x] DAG 2 replicate reference data `retail_products`, `retail_stores`, `retail_shard_map` sang cả 3 node.
- [ ] Không replicate toàn bộ transactional data nếu muốn mô hình phân tán có ý nghĩa.

### I. Benchmark

Nên benchmark các query sau trên cả PostgreSQL và HarperDB:

- [ ] Query chi tiết đơn hàng theo `order_id`.
- [ ] Query doanh thu theo store.
- [ ] Query top product theo doanh thu.
- [ ] Query return/refund theo category.
- [ ] Query customer purchase history.

Kết quả cần ghi:

- [ ] Query name.
- [ ] Database engine.
- [ ] Thời gian chạy.
- [ ] Số dòng trả về.
- [ ] Ghi chú model dữ liệu.

### J. Báo Cáo Và Video

- [ ] Mô tả dataset.
- [ ] Mô tả relational schema PostgreSQL.
- [ ] Mô tả NoSQL schema HarperDB.
- [ ] Mô tả ETL flow.
- [ ] Mô tả chiến lược phân tán 3 node.
- [ ] Mô tả replication/federated query.
- [ ] So sánh ưu điểm RDBMS vs NoSQL.
- [ ] So sánh nhược điểm RDBMS vs NoSQL.
- [ ] Chèn bảng benchmark.
- [ ] Quay video demo migration và query comparison.

## 5. Thứ Tự Làm Tiếp Theo

Ưu tiên làm theo thứ tự này:

1. Tạo PostgreSQL service trong Docker Compose.
2. Viết SQL DDL cho 12 bảng retail.
3. Import CSV vào PostgreSQL.
4. Viết 3-5 query benchmark trên PostgreSQL.
5. Viết ETL migrate sang HarperDB model denormalized.
6. Viết query tương đương trên HarperDB.
7. Đo thời gian và lưu kết quả benchmark.
8. Cập nhật báo cáo và video demo.

## 6. Lưu Ý Khi Trình Bày

- Không gọi Python replication là native HarperDB replication.
- Không gọi Python join là native distributed SQL.
- Nên nói rõ hệ thống đạt mô hình distributed ở tầng ứng dụng: sharding, selective replication, federated read, conflict resolution đơn giản.
- PostgreSQL là nguồn RDBMS bắt buộc nên có để Requirement 4 thuyết phục.
- Airflow tốt hơn cho điểm bonus vì đúng yêu cầu ETL tool, nhưng Python ETL vẫn có thể dùng nếu giải thích là lightweight ETL.

## Update - Region Based Sharding

- DAG 2 đã chuyển sang region-based sharding.
- Mapping hiện tại: Delhi -> north/node1, Mumbai + Pune -> west/node2, Bangalore -> south/node3.
- `retail_orders` sẽ có metadata `region`, `owner_node`, `shard_key`, `shard_strategy`.
- `retail_shard_map` được replicate sang cả 3 node để mô tả store ownership.
- DAG 2 đã có `validate_region_mapping`.
- DAG 2 đã có `cleanup_orphan_orders` tùy chọn qua `HDB_CLEANUP_RETAIL_ORDERS_BEFORE_LOAD`.
- DAG 2 đã tạo thêm bảng `retail_order_move_log`.
- Đã tạo notebook demo CRUD/replication/resharding cho retail dataset.
- Chưa trigger DAG 2 thật sau thay đổi này.
- Đã tạo notebook validation kiểm tra dữ liệu có mặt/replicate/shard đúng trên cả 3 node: `notebooks/retail_distributed_data_validation.ipynb`.
