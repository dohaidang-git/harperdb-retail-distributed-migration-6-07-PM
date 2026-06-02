# HarperDB 4.7.15 Docker setup cho máy 2

## Vai trò máy này

```text
Máy 1: 100.121.239.36
Máy 2: 100.102.38.113 = máy hiện tại = hdb-node-tai
Máy 3: 100.98.185.100
```

Máy này chạy image:

```text
harperdb/harperdb:4.7.15
```

Ghi chú: tag `4.7.32` đã thử nhưng container restart do lỗi `nats-server dependency is either missing or the wrong version`, nên project chuyển sang `4.7.15` để phù hợp mục tiêu clustering 4.x.

## Chạy Node 2

```bash
cd /home/dohaidang/HarperDB_NoSQL_Distributed_Project
docker compose up -d
```

Kiểm tra:

```bash
docker compose ps
bash scripts/check_node.sh
```

Kết quả đúng:

```text
HarperDB is running.
```

hoặc:

```text
Harper is running.
```

## Cấu hình cluster routes

Sau khi máy 1 và máy 3 cũng chạy HarperDB 4.x với clustering enabled, chạy trên máy 2:

```bash
bash scripts/configure_cluster.sh
bash scripts/check_routes.sh
bash scripts/check_cluster.sh
```

`configure_cluster.sh` dùng operation HarperDB 4.x:

```json
{
  "operation": "cluster_set_routes",
  "server": "hub",
  "routes": [
    {
      "host": "100.121.239.36",
      "port": 9932
    },
    {
      "host": "100.98.185.100",
      "port": 9932
    }
  ]
}
```

## Thông tin gửi cho máy 1 và máy 3

```text
Node name: hdb-node-tai
Tailscale IP: 100.102.38.113
Operations API: http://100.102.38.113:9925
Clustering port: 9932
Admin username: admin
Admin password: admin
Clustering user: cluster_admin
Clustering password: cluster_admin
```

## Lưu ý

- Ba máy phải cùng dùng HarperDB 4.x nếu muốn làm theo cơ chế `CLUSTERING_*`.
- Port `9925`, `9926`, `9932` phải truy cập được qua Tailscale.
- `cluster_set_routes` chỉ cấu hình đường kết nối. Để replicate dữ liệu table, cần dùng thêm `add_node` với `subscriptions` sau khi tạo schema/table.
