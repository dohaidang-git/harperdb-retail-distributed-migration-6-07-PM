# Dataset Selection cho HarperDB Distributed + RDBMS to NoSQL Migration

## Kết Luận Nhanh

Dataset chính nên dùng cho yêu cầu tiếp theo:

**Retail Data Warehouse - 12 Table 1M+ Rows Dataset**

Link: https://www.kaggle.com/datasets/datarspectrum/retail-data-warehouse-12-table-1m-rows-dataset/data

Lý do chọn:

- Có hơn 1 triệu dòng, phù hợp yêu cầu dữ liệu lớn hơn Olist.
- Có 12 bảng quan hệ, phù hợp yêu cầu RDBMS to NoSQL migration.
- Chủ đề retail/e-commerce khớp với project HarperDB hiện tại.
- Có đủ bảng để demo PostgreSQL join phức tạp, NoSQL denormalization, ETL, phân mảnh dữ liệu 3 node và selective replication.
- Có thể chia dữ liệu theo `store_id`, `region`, hoặc nhóm cửa hàng để chạy trên 3 máy.

Không dùng Olist vì Olist chỉ khoảng 100k orders, tốt cho demo quan hệ nhưng chưa đủ mạnh nếu yêu cầu nhóm muốn dữ liệu khoảng 1M dòng cho 3 máy.

## Dataset Structure

Dataset gồm 12 bảng:

| Table | Vai trò | Phân loại |
|---|---|---|
| `customers` | Thông tin khách hàng | Local hoặc denormalized |
| `stores` | Cửa hàng/chi nhánh | Replicated reference |
| `employees` | Nhân viên theo cửa hàng | Replicated hoặc branch-local |
| `categories` | Danh mục sản phẩm | Replicated reference |
| `suppliers` | Nhà cung cấp | Replicated reference |
| `products` | Sản phẩm | Replicated reference |
| `promotions` | Khuyến mãi | Replicated reference |
| `orders` | Đơn hàng | Sharded/local |
| `order_items` | Chi tiết dòng hàng | Sharded/local |
| `payments` | Thanh toán | Sharded/local |
| `shipments` | Vận chuyển | Sharded/local |
| `returns` | Trả hàng | Sharded/local |

## Kiến Trúc Đề Xuất Cho Requirement 4

Yêu cầu là **RDBMS to NoSQL Migration**, vì vậy nên có PostgreSQL làm nguồn RDBMS trước khi ETL sang HarperDB.

Pipeline:

```text
Kaggle CSV files
        |
        v
PostgreSQL relational database
        |
        v
Airflow DAG / Python ETL
        |
        v
HarperDB NoSQL distributed model
        |
        v
Benchmark PostgreSQL vs HarperDB
```

Nếu bỏ PostgreSQL và nạp CSV thẳng vào HarperDB thì phần "RDBMS to NoSQL Migration" sẽ yếu, vì không có hệ RDBMS nguồn để so sánh.

## PostgreSQL Relational Model

PostgreSQL giữ mô hình quan hệ gần dataset gốc:

```text
customers(customer_id, ...)
stores(store_id, ...)
employees(employee_id, store_id, ...)
categories(category_id, ...)
suppliers(supplier_id, ...)
products(product_id, category_id, supplier_id, ...)
promotions(promotion_id, ...)
orders(order_id, customer_id, store_id, employee_id, promotion_id, ...)
order_items(order_item_id, order_id, product_id, quantity, unit_price, ...)
payments(payment_id, order_id, payment_method, amount, ...)
shipments(shipment_id, order_id, shipment_status, ...)
returns(return_id, order_id, order_item_id, return_reason, ...)
```

Quan hệ chính:

```text
orders.customer_id -> customers.customer_id
orders.store_id -> stores.store_id
orders.employee_id -> employees.employee_id
order_items.order_id -> orders.order_id
order_items.product_id -> products.product_id
products.category_id -> categories.category_id
products.supplier_id -> suppliers.supplier_id
payments.order_id -> orders.order_id
shipments.order_id -> orders.order_id
returns.order_id -> orders.order_id
returns.order_item_id -> order_items.order_item_id
```

## HarperDB NoSQL Model

Không nên copy nguyên 12 bảng sang HarperDB rồi gọi là NoSQL. Cần chuyển sang mô hình denormalized/document-oriented.

Schema đề xuất:

```text
schema: retail_migration
```

Tables:

| HarperDB table | Primary key | Nguồn dữ liệu | Mục tiêu |
|---|---|---|---|
| `retail_orders` | `order_id` | orders + customers + order_items + products + payments + shipments + returns | Document đơn hàng đã denormalize |
| `retail_products` | `product_id` | products + categories + suppliers + promotions | Product catalog dùng chung |
| `retail_customers` | `customer_id` | customers + summary từ orders | Customer profile |
| `retail_stores` | `store_id` | stores + employees summary | Store metadata |
| `migration_benchmark_results` | `benchmark_id` | benchmark output | Lưu kết quả đo |

Document quan trọng nhất:

```json
{
  "order_id": "O10001",
  "order_date": "2026-01-15",
  "status": "delivered",
  "branch_id": "branch_2",
  "store": {
    "store_id": "S002",
    "store_name": "Store 2",
    "region": "South"
  },
  "customer": {
    "customer_id": "C501",
    "name": "Customer Name",
    "segment": "Retail"
  },
  "items": [
    {
      "product_id": "P123",
      "product_name": "Product Name",
      "category": "Beverages",
      "supplier": "Supplier A",
      "quantity": 2,
      "unit_price": 15.5,
      "line_total": 31.0
    }
  ],
  "payment": {
    "payment_method": "credit_card",
    "amount": 31.0
  },
  "shipment": {
    "shipment_status": "delivered",
    "shipping_date": "2026-01-16"
  },
  "returns": [],
  "order_total": 31.0,
  "created_at": "2026-05-26T00:00:00Z",
  "updated_at": "2026-05-26T00:00:00Z",
  "is_deleted": false
}
```

Lý do thiết kế:

- PostgreSQL cần join nhiều bảng để lấy order detail.
- HarperDB chỉ cần đọc một document theo `order_id`.
- Đây là điểm chính để chứng minh lợi ích NoSQL cho read-heavy/order-detail workload.

## Chia Dữ Liệu Cho 3 Máy HarperDB

Mỗi máy đại diện cho một chi nhánh/khu vực:

```text
Node 1: 100.121.239.36 = branch_1
Node 2: 100.102.38.113 = branch_2
Node 3: 100.98.185.100 = branch_3
```

Quy tắc chia dữ liệu:

```text
branch_id = store_id % 3
```

Hoặc tốt hơn:

1. Đếm số order theo `store_id`.
2. Sắp xếp store theo số order giảm dần.
3. Phân bổ store luân phiên vào 3 branch để cân bằng số dòng.

Phân loại dữ liệu:

```text
Sharded/local:
- retail_orders
- retail_customers nếu customer gắn với branch chính

Replicated:
- retail_products
- retail_stores
- categories/suppliers/promotions nếu giữ dạng reference table
```

Trong project hiện tại, phần Python replication có thể áp dụng cho dữ liệu reference:

```text
retail_products
retail_stores
categories
suppliers
promotions
```

Order và transaction data nên giữ local theo branch, sau đó dùng Python federated query để tổng hợp.

## Airflow DAG Đề Xuất

Tên DAG:

```text
retail_rdbms_to_harperdb_migration
```

Các task:

```text
1. check_source_files
2. create_postgres_schema
3. load_csv_to_postgres
4. validate_postgres_counts
5. transform_orders_denormalized
6. transform_products_denormalized
7. split_orders_by_branch
8. load_branch_1_to_harperdb
9. load_branch_2_to_harperdb
10. load_branch_3_to_harperdb
11. load_replicated_reference_data
12. run_postgres_benchmark
13. run_harperdb_benchmark
14. export_benchmark_report
```

Nếu nhóm không đủ thời gian setup Airflow UI, có thể dùng Python ETL script và giải thích là "another ETL tool". Tuy nhiên, để ăn điểm bonus, Airflow vẫn là lựa chọn tốt hơn.

## Benchmark Query Đề Xuất

### Query 1: Order detail lookup

PostgreSQL:

```sql
SELECT
    o.order_id,
    o.order_date,
    c.customer_id,
    c.customer_name,
    s.store_id,
    p.product_id,
    p.product_name,
    cat.category_name,
    oi.quantity,
    oi.unit_price,
    pay.payment_method,
    ship.shipment_status
FROM orders o
JOIN customers c ON o.customer_id = c.customer_id
JOIN stores s ON o.store_id = s.store_id
JOIN order_items oi ON o.order_id = oi.order_id
JOIN products p ON oi.product_id = p.product_id
JOIN categories cat ON p.category_id = cat.category_id
LEFT JOIN payments pay ON o.order_id = pay.order_id
LEFT JOIN shipments ship ON o.order_id = ship.order_id
WHERE o.order_id = :order_id;
```

HarperDB:

```json
{
  "operation": "search_by_id",
  "schema": "retail_migration",
  "table": "retail_orders",
  "hash_values": [":order_id"],
  "get_attributes": ["*"]
}
```

Kỳ vọng:

- HarperDB nhanh hơn do không join.
- PostgreSQL vẫn rất mạnh nếu có index, nhưng query phức tạp hơn.

### Query 2: Revenue by branch/store

PostgreSQL:

```sql
SELECT
    s.store_id,
    s.region,
    SUM(oi.quantity * oi.unit_price) AS revenue
FROM orders o
JOIN stores s ON o.store_id = s.store_id
JOIN order_items oi ON o.order_id = oi.order_id
GROUP BY s.store_id, s.region
ORDER BY revenue DESC;
```

HarperDB:

- Query `retail_orders` theo từng node.
- Python aggregate `order_total` theo `store.store_id`.

Kỳ vọng:

- PostgreSQL có thể tốt hơn cho aggregate lớn.
- HarperDB phù hợp nếu đã precompute `order_total` và chia dữ liệu theo branch.

### Query 3: Top products by revenue

PostgreSQL:

```sql
SELECT
    p.product_id,
    p.product_name,
    SUM(oi.quantity * oi.unit_price) AS revenue
FROM order_items oi
JOIN products p ON oi.product_id = p.product_id
GROUP BY p.product_id, p.product_name
ORDER BY revenue DESC
LIMIT 10;
```

HarperDB:

- Scan `retail_orders.items`.
- Python aggregate revenue by product.
- Hoặc tạo thêm table `retail_order_items_denormalized` để benchmark công bằng hơn.

Kỳ vọng:

- PostgreSQL mạnh hơn nếu aggregate raw order_items lớn.
- HarperDB mạnh hơn nếu workload là document lookup hoặc pre-aggregated read.

## Technical Report Outline

Report nên có cấu trúc:

```text
1. Dataset overview
2. PostgreSQL relational schema
3. NoSQL design in HarperDB
4. Airflow ETL architecture
5. Relational-to-NoSQL mapping
6. Distributed deployment on 3 HarperDB nodes
7. Replication strategy for reference data
8. Benchmark methodology
9. Query comparison results
10. Advantages and disadvantages
11. Lessons learned
```

## Ưu Điểm Khi Chuyển Sang NoSQL

- Đọc chi tiết order nhanh hơn vì giảm join.
- Document `retail_orders` gần với use case API thực tế.
- Dễ phân mảnh dữ liệu theo chi nhánh/store.
- Dễ kết hợp với federated query qua Python.
- Dễ replicate reference data bằng application-level sync.

## Nhược Điểm Khi Chuyển Sang NoSQL

- Dữ liệu bị denormalize nên có duplicate.
- Update thông tin product/customer có thể phải đồng bộ nhiều document.
- Aggregate lớn có thể kém PostgreSQL nếu không precompute.
- Không có SQL optimizer toàn cục.
- Consistency phải thiết kế ở tầng application nếu dùng Python replication.

## Dataset Dự Phòng

Nếu dataset 12 bảng không tải được hoặc không phù hợp:

1. **Synthetic E-Commerce Relational Dataset**
   - Link: https://www.kaggle.com/datasets/naelaqel/synthetic-e-commerce-relational-dataset
   - Phù hợp nếu cần dữ liệu synthetic có quan hệ rõ.

2. **Global Online Orders**
   - Link: https://www.kaggle.com/datasets/javierspdatabase/global-online-orders
   - Có 8 bảng, nhẹ hơn, dễ demo.

3. **Dunnhumby / The Complete Journey**
   - Link: https://www.kaggle.com/datasets/frtgnn/dunnhumby-the-complete-journey
   - Có dữ liệu grocery retail nhiều bảng, phù hợp nếu muốn campaign/coupon.

## Khuyến Nghị Cuối

Chọn **Retail Data Warehouse - 12 Table 1M+ Rows Dataset** làm dataset chính cho requirement RDBMS to NoSQL Migration.

Thiết kế nên trình bày như sau:

```text
PostgreSQL lưu mô hình quan hệ 12 bảng.
Airflow điều phối ETL.
ETL chuyển dữ liệu quan hệ sang HarperDB NoSQL denormalized documents.
3 HarperDB nodes lưu dữ liệu phân mảnh theo branch/store.
Python replication đồng bộ reference data.
Notebook benchmark so sánh query PostgreSQL và HarperDB.
```
