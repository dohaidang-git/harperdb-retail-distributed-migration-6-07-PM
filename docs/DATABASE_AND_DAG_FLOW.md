# Mô Tả Cơ Sở Dữ Liệu Và Luồng Airflow DAG

Tài liệu này mô tả mô hình cơ sở dữ liệu và luồng xử lý dữ liệu trong project HarperDB NoSQL Distributed. Nội dung tập trung vào yêu cầu RDBMS to NoSQL Migration: dữ liệu retail ban đầu được nạp vào PostgreSQL dưới dạng cơ sở dữ liệu quan hệ, sau đó được chuyển đổi sang mô hình NoSQL trên HarperDB và phân tán sang 3 node theo khu vực.

## 1. Tổng Quan Luồng Dữ Liệu

Hệ thống được xây dựng nhằm mô phỏng quá trình chuyển đổi từ cơ sở dữ liệu quan hệ sang cơ sở dữ liệu NoSQL phân tán. Dữ liệu đầu vào là bộ Retail Data Warehouse gồm nhiều bảng quan hệ như khách hàng, cửa hàng, đơn hàng, sản phẩm, thanh toán và vận chuyển. Thay vì nạp trực tiếp vào HarperDB, project sử dụng PostgreSQL làm tầng RDBMS trung gian để đáp ứng đúng yêu cầu migration từ RDBMS sang NoSQL.

Luồng tổng thể của hệ thống như sau:

```text
Kaggle Retail CSV Dataset
        |
        | DAG 1: retail_01_csv_to_postgres
        v
PostgreSQL schema: retail_dw
        |
        | DAG 2: retail_02_postgres_to_harperdb_distributed
        v
HarperDB schema: retail_migration
        |
        +--> Node 1: north  - Delhi
        +--> Node 2: west   - Mumbai, Pune
        +--> Node 3: south  - Bangalore
```

Trong luồng này, PostgreSQL đóng vai trò lưu trữ dữ liệu chuẩn hóa theo mô hình quan hệ. HarperDB đóng vai trò lưu trữ dữ liệu NoSQL sau khi đã được biến đổi sang dạng document và phân tán theo region. Apache Airflow chịu trách nhiệm điều phối hai giai đoạn ETL.

## 2. Cơ Sở Dữ Liệu Nguồn Trên PostgreSQL

### 2.1. Vai trò của PostgreSQL

PostgreSQL được dùng làm hệ quản trị cơ sở dữ liệu quan hệ nguồn. Việc đưa dữ liệu vào PostgreSQL trước khi chuyển sang HarperDB giúp project thể hiện rõ quá trình RDBMS to NoSQL Migration. Đây là bước quan trọng vì nếu nạp CSV trực tiếp vào HarperDB thì hệ thống chỉ là import dữ liệu vào NoSQL, chưa thể hiện đầy đủ quá trình chuyển đổi từ mô hình quan hệ.

Trong PostgreSQL, dữ liệu được lưu trong schema:

```text
retail_dw
```

Schema này giữ cấu trúc gần với dataset gốc, trong đó mỗi thực thể nghiệp vụ được biểu diễn bằng một bảng riêng. Các bảng được liên kết với nhau thông qua khóa chính, khóa ngoại và index.

### 2.2. Danh sách bảng trong PostgreSQL

| Bảng | Khóa chính | Vai trò |
|---|---|---|
| `categories` | `category_id` | Lưu danh mục sản phẩm. |
| `customers` | `customer_id` | Lưu thông tin khách hàng và thành phố của khách hàng. |
| `stores` | `store_id` | Lưu thông tin cửa hàng, dùng làm cơ sở xác định region. |
| `suppliers` | `supplier_id` | Lưu thông tin nhà cung cấp. |
| `promotions` | `promotion_id` | Lưu thông tin khuyến mãi. |
| `employees` | `employee_id` | Lưu nhân viên theo cửa hàng. |
| `products` | `product_id` | Lưu sản phẩm, liên kết với danh mục và nhà cung cấp. |
| `orders` | `order_id` | Lưu đơn hàng chính. |
| `order_items` | `order_item_id` | Lưu các dòng sản phẩm trong từng đơn hàng. |
| `payments` | `payment_id` | Lưu thông tin thanh toán của đơn hàng. |
| `shipments` | `shipment_id` | Lưu trạng thái vận chuyển. |
| `returns` | `return_id` | Lưu thông tin hoàn trả và hoàn tiền. |

Các bảng trong PostgreSQL được thiết kế theo hướng chuẩn hóa. Ví dụ, bảng `orders` không chứa trực tiếp toàn bộ thông tin sản phẩm trong đơn hàng mà chỉ lưu các khóa tham chiếu như `customer_id`, `store_id` và `promotion_id`. Khi cần xem chi tiết đơn hàng, hệ thống phải join nhiều bảng như `orders`, `customers`, `stores`, `order_items`, `products`, `categories`, `suppliers`, `payments`, `shipments` và `returns`.

### 2.3. Các quan hệ chính

Các quan hệ quan trọng trong schema `retail_dw` gồm:

```text
employees.store_id      -> stores.store_id
products.category_id    -> categories.category_id
products.supplier_id    -> suppliers.supplier_id
orders.customer_id      -> customers.customer_id
orders.store_id         -> stores.store_id
orders.promotion_id     -> promotions.promotion_id
order_items.order_id    -> orders.order_id
order_items.product_id  -> products.product_id
payments.order_id       -> orders.order_id
shipments.order_id      -> orders.order_id
returns.order_item_id   -> order_items.order_item_id
```

Các quan hệ này giúp đảm bảo tính toàn vẹn dữ liệu ở tầng RDBMS. Đồng thời, chúng cũng là cơ sở để DAG 2 thực hiện phép join và chuyển đổi dữ liệu sang mô hình NoSQL.

## 3. Cơ Sở Dữ Liệu Đích Trên HarperDB

### 3.1. Vai trò của HarperDB

HarperDB được sử dụng làm tầng NoSQL đích sau quá trình migration. Trong project này, HarperDB không lưu lại nguyên trạng 12 bảng quan hệ như PostgreSQL. Thay vào đó, dữ liệu được chuyển đổi theo hướng denormalized, nghĩa là nhiều thông tin liên quan được gom vào cùng một document để giảm nhu cầu join khi truy vấn.

Schema HarperDB được sử dụng là:

```text
retail_migration
```

Schema này được tạo trên cả 3 node HarperDB. Tuy nhiên, không phải bảng nào cũng có cùng chiến lược lưu trữ. Một số bảng được replicate sang cả 3 node, trong khi bảng đơn hàng được shard theo region.

### 3.2. Danh sách bảng trong HarperDB

| Bảng HarperDB | Hash attribute | Chiến lược lưu trữ | Nguồn dữ liệu |
|---|---|---|---|
| `retail_products` | `product_id` | Replicated | `products`, `categories`, `suppliers` |
| `retail_stores` | `store_id` | Replicated | `stores`, `employees` |
| `retail_shard_map` | `store_id` | Replicated | Sinh từ `stores` và mapping region |
| `retail_orders` | `order_id` | Sharded | `orders` và các bảng liên quan |
| `retail_order_move_log` | `move_id` | Replicated | Sinh từ notebook CRUD/resharding |
| `migration_benchmark_results` | `benchmark_id` | Replicated hoặc dùng cục bộ | Kết quả benchmark nếu có |

### 3.3. Bảng replicated

Các bảng replicated là các bảng được ghi sang tất cả node HarperDB. Trong project hiện tại, nhóm bảng này gồm `retail_products`, `retail_stores`, `retail_shard_map` và `retail_order_move_log`.

Mục đích của replication là giúp mỗi node có đủ dữ liệu tham chiếu để xử lý truy vấn cục bộ. Ví dụ, một order nằm ở node2 vẫn cần thông tin sản phẩm, cửa hàng và mapping region để kiểm tra hoặc hiển thị dữ liệu. Nếu các bảng tham chiếu chỉ nằm ở một node, truy vấn trên các node khác sẽ phải gọi chéo mạng nhiều hơn.

Replication trong project này được thực hiện ở tầng ứng dụng thông qua Airflow/Python. Điều này có nghĩa là code chủ động gửi cùng một tập record sang từng HarperDB node. Đây không phải là native replication tự động của HarperDB cluster.

### 3.4. Bảng sharded

Bảng `retail_orders` là bảng dữ liệu giao dịch chính và được chia shard theo region của cửa hàng. Mỗi order chỉ nên nằm trên node sở hữu region tương ứng.

Mapping hiện tại:

| Thành phố cửa hàng | Region | Node sở hữu |
|---|---|---|
| `Delhi` | `north` | `node1` |
| `Mumbai` | `west` | `node2` |
| `Pune` | `west` | `node2` |
| `Bangalore` | `south` | `node3` |

Với cách chia này, dữ liệu giao dịch được phân tán theo khu vực địa lý. Đây là mô hình phù hợp với bài toán nhiều chi nhánh, trong đó mỗi node có thể đại diện cho một vùng hoặc một nhóm cửa hàng.

### 3.5. Document `retail_orders`

Trong PostgreSQL, thông tin chi tiết của một đơn hàng nằm rải rác ở nhiều bảng. Khi chuyển sang HarperDB, DAG 2 gom các dữ liệu này thành một document trong bảng `retail_orders`.

Cấu trúc logic của một document order gồm:

```json
{
  "order_id": 1,
  "customer_id": 45308,
  "customer_city": "Pune",
  "signup_date": "2019-06-24",
  "store_id": 33,
  "store_city": "Pune",
  "order_date": "2021-08-26",
  "promotion_id": 24,
  "discount": 5,
  "payment_amount": 1462,
  "shipment_status": "delivered",
  "region": "west",
  "owner_node": "node2",
  "shard_key": "west",
  "shard_strategy": "city_region",
  "items": [
    {
      "order_item_id": 56735,
      "product_id": 18,
      "category_id": 7,
      "category_name": "Cat_7",
      "supplier_id": 42,
      "supplier_country": "China",
      "qty": 1,
      "unit_price": 715,
      "line_total": 715,
      "return_id": null,
      "refund": null
    }
  ]
}
```

Trường `items` là một mảng lồng nhau chứa các dòng sản phẩm thuộc cùng một đơn hàng. Thiết kế này giúp HarperDB đọc chi tiết đơn hàng mà không cần join nhiều bảng như PostgreSQL. Đây là điểm thể hiện rõ sự khác biệt giữa mô hình quan hệ và mô hình document trong NoSQL.

## 4. DAG 1: `retail_01_csv_to_postgres`

### 4.1. Mục đích

DAG `retail_01_csv_to_postgres` có nhiệm vụ đưa dữ liệu từ các file CSV của dataset vào PostgreSQL. DAG này tạo schema `retail_dw`, tạo 12 bảng quan hệ, import dữ liệu theo đúng thứ tự phụ thuộc khóa ngoại và kiểm tra số dòng sau khi nạp.

DAG này là giai đoạn đầu của pipeline:

```text
CSV files -> PostgreSQL retail_dw
```

### 4.2. Thứ tự load bảng

Các bảng được nạp theo thứ tự:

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

Thứ tự này được lựa chọn để đảm bảo các bảng cha được nạp trước bảng con. Ví dụ, `stores` phải tồn tại trước `employees` và `orders`; `products` phải tồn tại trước `order_items`; `orders` phải tồn tại trước `payments` và `shipments`.

### 4.3. Các task chính

Task `create_schema_and_tables` tạo schema `retail_dw`, tạo bảng, khóa chính, khóa ngoại và index. Đây là bước chuẩn bị cấu trúc dữ liệu quan hệ trước khi nạp dữ liệu.

Task `import_csv_files` đọc từng file CSV trong thư mục cấu hình bởi biến môi trường `RETAIL_CSV_DIR`. Dữ liệu được nạp vào PostgreSQL bằng lệnh `COPY ... FROM STDIN`, phù hợp với dữ liệu lớn vì nhanh hơn insert từng dòng.

Task `validate_postgres_counts` kiểm tra số dòng thực tế trong PostgreSQL so với số dòng đọc từ CSV. Nếu có bảng bị lệch số lượng, DAG sẽ báo lỗi. Bước này giúp phát hiện sớm lỗi thiếu file, sai định dạng hoặc import không đầy đủ.

### 4.4. Luồng task

Luồng task của DAG 1:

```text
create_schema_and_tables
        |
        v
import_csv_files
        |
        v
validate_postgres_counts
```

Sau khi DAG 1 chạy thành công, PostgreSQL có đầy đủ dữ liệu quan hệ để phục vụ bước migration sang HarperDB.

## 5. DAG 2: `retail_02_postgres_to_harperdb_distributed`

### 5.1. Mục đích

DAG `retail_02_postgres_to_harperdb_distributed` có nhiệm vụ đọc dữ liệu từ PostgreSQL, chuyển đổi sang mô hình NoSQL và ghi vào 3 node HarperDB. DAG này đồng thời thực hiện hai chiến lược lưu trữ: replication cho bảng tham chiếu và sharding cho bảng đơn hàng.

DAG này là giai đoạn thứ hai của pipeline:

```text
PostgreSQL retail_dw -> HarperDB retail_migration trên 3 node
```

### 5.2. Node HarperDB đích

DAG 2 cấu hình 3 node HarperDB:

```text
node1: http://100.121.239.36:9925
node2: http://100.102.38.113:9925
node3: http://100.98.185.100:9925
```

Các địa chỉ này là IP Tailscale của 3 máy. Việc sử dụng Tailscale giúp các máy có thể kết nối với nhau qua mạng riêng ảo, thuận tiện cho demo hệ thống phân tán trong môi trường sinh viên.

### 5.3. Các task chính

Task `create_harperdb_schema_and_tables` tạo schema `retail_migration` và các bảng HarperDB trên cả 3 node. Bước này đảm bảo mọi node đều có cấu trúc bảng cần thiết trước khi ghi dữ liệu.

Task `validate_region_mapping` kiểm tra mapping giữa thành phố, region và node. Nếu dataset xuất hiện thành phố chưa được cấu hình trong `CITY_REGION_MAP`, DAG sẽ dừng để tránh ghi dữ liệu vào sai shard.

Task `cleanup_orphan_orders` là bước cleanup tùy chọn. Nếu biến `HDB_CLEANUP_RETAIL_ORDERS_BEFORE_LOAD=true`, DAG sẽ xóa các order cũ trên các node trước khi load lại. Mặc định biến này là `false` để tránh hard delete ngoài ý muốn.

Task `replicate_reference_products` đọc dữ liệu từ `products`, `categories` và `suppliers` trong PostgreSQL, sau đó ghi bảng `retail_products` sang cả 3 node HarperDB.

Task `replicate_reference_stores` đọc dữ liệu từ `stores` và `employees`, tính thêm `region`, `owner_node`, `shard_key`, sau đó ghi `retail_stores` và `retail_shard_map` sang cả 3 node.

Task `distribute_order_documents` join nhiều bảng trong PostgreSQL để tạo document order. Sau đó task xác định region dựa trên `store_city`, tìm node sở hữu region đó và upsert document vào đúng node.

### 5.4. Luồng task

Luồng task của DAG 2:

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

Thứ tự này có ý nghĩa kỹ thuật rõ ràng. Hệ thống phải tạo schema và bảng trước, sau đó kiểm tra mapping region để tránh dữ liệu sai vùng. Tiếp theo, các bảng tham chiếu được replicate trước khi đơn hàng được phân phối. Điều này giúp mỗi node có sẵn dữ liệu phụ trợ khi đọc hoặc kiểm tra order.

## 6. Chuyển Đổi Từ RDBMS Sang NoSQL

### 6.1. Dữ liệu quan hệ ban đầu

Trong PostgreSQL, một order chi tiết cần truy vấn qua nhiều bảng:

```text
orders
customers
stores
promotions
payments
shipments
order_items
products
categories
suppliers
returns
```

Cách lưu này phù hợp với RDBMS vì giảm trùng lặp dữ liệu và đảm bảo tính toàn vẹn thông qua khóa ngoại. Tuy nhiên, khi cần đọc chi tiết đơn hàng với đầy đủ sản phẩm, thanh toán và vận chuyển, truy vấn phải thực hiện nhiều phép join.

### 6.2. Dữ liệu NoSQL sau chuyển đổi

Khi chuyển sang HarperDB, thông tin order được gom lại thành document. Thay vì lưu `order_items` ở bảng riêng, các dòng sản phẩm được đưa vào mảng `items` bên trong document order.

Quá trình chuyển đổi có thể hiểu như sau:

```text
PostgreSQL:
orders + order_items + products + categories + suppliers + payments + shipments + returns

        |
        | join + json_agg
        v

HarperDB:
retail_orders {
    order metadata,
    customer info,
    store info,
    payment info,
    shipment info,
    items: [...]
}
```

Thiết kế này phù hợp với các truy vấn đọc chi tiết đơn hàng vì hệ thống chỉ cần lấy một document theo `order_id`. Đổi lại, dữ liệu có thể bị trùng lặp một phần, ví dụ `category_name` hoặc `supplier_country` có thể xuất hiện trong nhiều order item. Đây là đánh đổi thường gặp khi chuyển từ mô hình quan hệ sang mô hình NoSQL.

## 7. Dữ Liệu Nào Được Chuyển Sang Đâu

### 7.1. Từ CSV sang PostgreSQL

| File CSV | Bảng PostgreSQL |
|---|---|
| `categories.csv` | `retail_dw.categories` |
| `customers.csv` | `retail_dw.customers` |
| `stores.csv` | `retail_dw.stores` |
| `suppliers.csv` | `retail_dw.suppliers` |
| `promotions.csv` | `retail_dw.promotions` |
| `employees.csv` | `retail_dw.employees` |
| `products.csv` | `retail_dw.products` |
| `orders.csv` | `retail_dw.orders` |
| `order_items.csv` | `retail_dw.order_items` |
| `payments.csv` | `retail_dw.payments` |
| `shipments.csv` | `retail_dw.shipments` |
| `returns.csv` | `retail_dw.returns` |

### 7.2. Từ PostgreSQL sang HarperDB

| Nguồn PostgreSQL | Đích HarperDB | Cách chuyển |
|---|---|---|
| `products`, `categories`, `suppliers` | `retail_products` | Join để bổ sung category và supplier, sau đó replicate sang 3 node. |
| `stores`, `employees` | `retail_stores` | Tổng hợp số nhân viên, lương trung bình, thêm region và owner node, sau đó replicate sang 3 node. |
| `stores` + mapping region | `retail_shard_map` | Sinh bảng map store -> region -> owner_node, replicate sang 3 node. |
| `orders` và các bảng liên quan | `retail_orders` | Join và denormalize thành document, sau đó shard theo `store_city`. |
| Notebook CRUD/resharding | `retail_order_move_log` | Ghi log di chuyển hoặc xóa order, replicate sang 3 node. |

### 7.3. Phân phối `retail_orders`

| Điều kiện | Node ghi dữ liệu |
|---|---|
| `store_city = Delhi` | `node1` |
| `store_city = Mumbai` | `node2` |
| `store_city = Pune` | `node2` |
| `store_city = Bangalore` | `node3` |

Trường `owner_node` được ghi vào từng order để phục vụ validation. Nếu một order nằm ở node khác với `owner_node`, dữ liệu đó được xem là sai shard.

## 8. Kiểm Tra Sau Khi Chạy DAG

Sau khi chạy DAG 1, notebook `notebooks/postgres_retail_validation_queries.ipynb` được dùng để kiểm tra dữ liệu PostgreSQL. Các kiểm tra chính gồm kết nối database, danh sách bảng, số dòng từng bảng, query join nhiều bảng và `EXPLAIN ANALYZE`.

Sau khi chạy DAG 2, notebook `notebooks/retail_distributed_data_validation.ipynb` được dùng để kiểm tra dữ liệu trên 3 node HarperDB. Các kiểm tra chính gồm health check, schema/table, count dữ liệu trên từng node, replication bảng tham chiếu, tổng số order trên 3 node, order sai shard và sample order trên từng node.

Notebook `notebooks/retail_distributed_crud_resharding_demo.ipynb` được dùng cho kịch bản thêm, sửa, xóa và resharding. Trong đó, khi một order đổi `store_city` sang region khác, logic Python sẽ insert document vào node mới và delete document khỏi node cũ.

## 9. Giới Hạn Kỹ Thuật Hiện Tại

Project hiện tại thể hiện cơ chế phân tán ở tầng ứng dụng. Airflow và Python chịu trách nhiệm điều phối replication, sharding, validation và resharding. HarperDB đóng vai trò NoSQL engine trên từng node.

Do đó, cần diễn đạt chính xác trong báo cáo:

```text
Hệ thống có phân tán dữ liệu theo node và có replication ở tầng ứng dụng.
```

Không nên viết:

```text
HarperDB tự động đảm bảo distributed transaction, global query optimizer hoặc consistency protocol giữa 3 node.
```

Các giới hạn hiện tại gồm:

- Replication được thực hiện bằng Airflow/Python, không phải native replication tự động toàn hệ thống.
- `retail_orders` được shard theo region, nên truy vấn toàn cục cần tổng hợp kết quả từ nhiều node.
- Nếu sửa dữ liệu trực tiếp trên HarperDB UI, hệ thống không tự động reshard record sang node khác.
- Benchmark PostgreSQL và HarperDB cần được chạy và ghi nhận kết quả đầy đủ nếu muốn so sánh hiệu năng chính thức.

## 10. Tóm Tắt Vai Trò Của Từng Thành Phần

| Thành phần | Vai trò |
|---|---|
| Kaggle CSV Dataset | Nguồn dữ liệu retail ban đầu. |
| PostgreSQL | Lưu dữ liệu quan hệ nguồn trong schema `retail_dw`. |
| Airflow DAG 1 | Tạo schema PostgreSQL, import 12 CSV và validate số dòng. |
| Airflow DAG 2 | Đọc PostgreSQL, chuyển đổi sang NoSQL, replicate bảng tham chiếu và shard order. |
| HarperDB node1 | Lưu order region `north`, cụ thể là Delhi. |
| HarperDB node2 | Lưu order region `west`, gồm Mumbai và Pune. |
| HarperDB node3 | Lưu order region `south`, cụ thể là Bangalore. |
| Validation notebook | Kiểm tra dữ liệu sau migration và phân tán. |
| CRUD/resharding notebook | Demo thêm, sửa, xóa và di chuyển order giữa các node. |

## 11. Tóm Tắt Ngắn Gọn Để Đưa Vào Báo Cáo

Hệ thống sử dụng PostgreSQL làm nguồn dữ liệu quan hệ và HarperDB làm cơ sở dữ liệu NoSQL đích. DAG `retail_01_csv_to_postgres` nạp 12 bảng CSV vào schema `retail_dw`, đồng thời kiểm tra số dòng sau khi import. DAG `retail_02_postgres_to_harperdb_distributed` đọc dữ liệu từ PostgreSQL, chuyển đổi các bảng quan hệ thành các document NoSQL và ghi vào schema `retail_migration` trên 3 node HarperDB.

Các bảng tham chiếu như `retail_products`, `retail_stores` và `retail_shard_map` được replicate sang tất cả node để hỗ trợ truy vấn cục bộ. Bảng `retail_orders` được shard theo region của cửa hàng: Delhi thuộc node1, Mumbai và Pune thuộc node2, Bangalore thuộc node3. Cách thiết kế này giúp hệ thống thể hiện được quá trình migration từ RDBMS sang NoSQL, đồng thời mô phỏng mô hình cơ sở dữ liệu phân tán theo khu vực.
