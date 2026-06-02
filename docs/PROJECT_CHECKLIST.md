# Project Checklist

Checklist này dùng để theo dõi các phần cần hoàn thiện cho đồ án HarperDB NoSQL phân tán và bonus RDBMS to NoSQL Migration.

## 1. HarperDB Distributed Core

- [x] Chuẩn bị Docker Compose cho HarperDB node 2.
- [x] Cấu hình node identity cho máy 2.
- [x] Ghi nhận IP Tailscale của 3 máy.
- [x] Tạo script kiểm tra node, route và cluster status.
- [x] Kiểm tra native clustering không có connection ổn định trong môi trường hiện tại.
- [x] Chuyển hướng sang federated query và application-level replication bằng Python.
- [ ] Chạy lại health check trên cả 3 máy trước buổi demo.
- [ ] Ghi màn hình phần `cluster_status` để chứng minh clustering config đã bật, đồng thời giải thích giới hạn native cluster.

## 2. Python CRUD + Replication

- [x] Tạo Python replication agent cho 3 node.
- [x] Chọn nhóm bảng replicated: `departments`, `lecturers`, `courses`, `courses_reviews`.
- [x] Chọn nhóm bảng local/sharded: `students`, `enrollments`.
- [x] Tạo script setup schema/table cho replication.
- [x] Tạo script chạy agent riêng cho node 1, node 2, node 3.
- [x] Tạo notebook demo CRUD và replication.
- [x] Hỗ trợ soft delete bằng tombstone record.
- [ ] Nếu muốn hard delete, cần bổ sung delete log hoặc tombstone + garbage collection.
- [ ] Chạy demo insert/update/soft-delete trên 2 hoặc 3 máy thật.
- [ ] Chụp log replication agent khi record được đồng bộ sang node khác.

## 3. Federated Query

- [x] Tạo notebook query node 1 và node 2.
- [x] Phát hiện HarperDB SQL engine hiện tại không hỗ trợ một số câu `SELECT`/`JOIN` như kỳ vọng.
- [x] Chuyển phần join liên node sang Python application-level join.
- [ ] Chuẩn bị giải thích rõ: đây là federated query ở tầng ứng dụng, không phải distributed SQL engine native.
- [ ] Thêm benchmark thời gian query local node vs federated query nếu cần tăng chất lượng báo cáo.

## 4. Dataset Retail 1M+ Cho Migration

- [x] Chọn dataset không dùng Olist.
- [x] Tải và giải nén dataset vào `data/raw/retail_dw`.
- [x] Kiểm tra đủ 12 file CSV.
- [x] Kiểm tra tổng số record lớn hơn 1M.
- [x] Kiểm tra primary key không null, không trùng.
- [x] Kiểm tra foreign key cơ bản đều hợp lệ.
- [ ] Tạo PostgreSQL schema cho 12 bảng.
- [ ] Import CSV vào PostgreSQL.
- [ ] Tạo index cho các khóa join chính.
- [ ] Viết query benchmark trên PostgreSQL.

## 5. RDBMS to NoSQL Migration Bonus

- [ ] Tạo Docker Compose service cho PostgreSQL.
- [ ] Tạo Docker Compose service cho Airflow hoặc chọn Python ETL thay thế nếu muốn nhẹ hơn.
- [ ] Tạo ETL extract từ PostgreSQL.
- [ ] Tạo transform từ mô hình quan hệ sang mô hình NoSQL denormalized.
- [ ] Load dữ liệu vào HarperDB schema `retail_migration`.
- [ ] Chia dữ liệu đơn hàng theo 3 node bằng `store_id` hoặc `region`.
- [ ] Replicate bảng reference như `products`, `categories`, `suppliers`, `stores`, `promotions`.
- [ ] Giữ bảng transactional như `orders`, `order_items`, `payments`, `shipments`, `returns` theo shard/local node.
- [ ] Lưu kết quả benchmark vào bảng hoặc file report.

## 6. Báo Cáo Và Video Demo

- [ ] Viết báo cáo migration process.
- [ ] So sánh ưu điểm khi chuyển sang NoSQL: scale-out theo chi nhánh, document read nhanh hơn cho order detail, linh hoạt schema.
- [ ] So sánh nhược điểm: mất foreign key native, phải tự xử lý consistency/replication, join phức tạp hơn.
- [ ] Demo PostgreSQL query quan hệ.
- [ ] Demo Airflow/Python ETL chạy migration.
- [ ] Demo HarperDB query sau migration.
- [ ] Demo benchmark PostgreSQL vs HarperDB.
- [ ] Demo replication hoặc federated query giữa các node.

## 7. Cấu Trúc Project Mục Tiêu

```text
HarperDB_NoSQL_Distributed_Project/
├── README.md
├── docker-compose.yml
├── docker-compose.local-3nodes.yml
├── .env
├── .env.machine2.example
├── data/
│   ├── processed/
│   └── raw/
│       └── retail_dw/
├── docs/
│   ├── PROJECT_CHECKLIST.md
│   ├── DATASET_SELECTION.md
│   ├── DOCKER_SETUP.md
│   ├── PYTHON_REPLICATION_SETUP.md
│   ├── NOTEBOOK_CHANGELOG.md
│   ├── cluster.md
│   ├── distributed_design_replication_clustering.html
│   └── IS211_Oracle_Assignment_Nhom15.docx
├── notebooks/
│   ├── federated_queries_2_nodes.ipynb
│   └── distributed_crud_replication_demo.ipynb
├── packages/
│   └── harperdb_python_replication_package_*.tar.gz
├── sql/
│   └── postgres/
├── etl/
│   ├── airflow/
│   │   └── dags/
│   └── python/
├── benchmarks/
├── reports/
└── scripts/
    ├── check_node.sh
    ├── check_routes.sh
    ├── check_cluster.sh
    ├── configure_cluster.sh
    ├── distributed_crud.py
    ├── python_replication_agent.py
    ├── setup_python_replication.py
    └── ...
```

## 8. Lưu Ý Kỹ Thuật

- Không nên gọi phần Python replication là native HarperDB replication.
- Không nên nói Python federated join là distributed SQL optimizer.
- Nếu báo cáo yêu cầu "cơ sở dữ liệu phân tán", cần mô tả rõ project đang đạt ở tầng ứng dụng: data partitioning, selective replication, federated read, conflict resolution đơn giản.
- Với bonus migration, nên có PostgreSQL làm nguồn RDBMS. Nếu chỉ import CSV thẳng vào HarperDB thì phần "RDBMS to NoSQL Migration" sẽ yếu.
