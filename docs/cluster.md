# Federated NoSQL Distributed Architecture with HarperDB

## Muc tieu hien tai

Do an dang di theo mo hinh 2 may doc lap:

- Node 1: may A, Tailscale IP `100.121.239.36`
- Node 2: may B, Tailscale IP `100.102.38.113`, may hien tai
- Ca 2 node chay HarperDB rieng, cung schema `university`
- Python Federated Client gui query song song toi 2 node va merge ket qua o tang application

Day la mo hinh **federated query**, khong phai replication vat ly cua HarperDB. Neu bao cao can noi replication, can ghi ro: "phien ban federated hien tai chua replication du lieu, moi node so huu du lieu rieng".

## Kien truc

```text
                  Python Federated Client
                         |
          +--------------+--------------+
          |                             |
          v                             v
  +-------------------+         +-------------------+
  | Node 1            |         | Node 2            |
  | 100.121.239.36    |         | 100.102.38.113    |
  | HarperDB :9925    |         | HarperDB :9925    |
  | schema university |         | schema university |
  | du lieu Node 1    |         | du lieu Node 2    |
  +-------------------+         +-------------------+
```

## Trang thai may 2

Container dang dung trong project:

```text
container: harperdb-node-2
image: harperdb/harperdb:4.7.15
hostname: hdb-node-tai
admin: admin / admin
local API: http://localhost:9925
tailscale API: http://100.102.38.113:9925
```

Kiem tra:

```bash
cd /home/dohaidang/HarperDB_NoSQL_Distributed_Project
docker compose ps
bash scripts/check_node.sh
```

Ket qua dung:

```text
HarperDB is running.
```

## Luu y ve clustering

Project hien tai van bat `CLUSTERING_ENABLED=true` trong Docker de co the mo rong sang replication/clustering sau nay. Tuy nhien, neu lam theo file nay thi khong can dung HarperDB cluster routes de truy van.

Khong can chay:

```bash
bash scripts/configure_cluster.sh
```

Neu da chay truoc do thi khong anh huong den federated query, vi Python client van query truc tiep qua Operations API `9925`.

## Setup du lieu doc lap cho Node 2

Script Node 2 nam trong project:

```bash
scripts/reset_node2_independent.py
```

Script nay se xoa va tao lai schema `university`, nen chi chay khi muon reset Node 2 theo dung demo 2 may:

```bash
cd /home/dohaidang/HarperDB_NoSQL_Distributed_Project
python3 scripts/reset_node2_independent.py --yes
```

Sau khi chay, Node 2 co:

```text
departments: 30
lecturers: 35
students: 40
courses: 25
enrollments: 45
```

## Yeu cau tren Node 1

Node 1 can chay HarperDB va mo API qua Tailscale:

```text
http://100.121.239.36:9925
admin / admin
schema: university
```

Kiem tra tu may 2:

```bash
curl -sS http://100.121.239.36:9925/health
```

Neu timeout hoac khong ket noi duoc, can kiem tra:

- HarperDB tren Node 1 da chay chua
- Port `9925` da expose chua
- Tailscale giua 2 may da online chua
- Firewall tren Node 1 co chan port `9925` khong

## Federated Client

Client nam trong project:

```bash
scripts/federated_client.py
```

Chay query mac dinh tren ca 2 node:

```bash
cd /home/dohaidang/HarperDB_NoSQL_Distributed_Project
python3 scripts/federated_client.py
```

Chay query tuy chinh:

```bash
python3 scripts/federated_client.py \
  --sql "SELECT student_id, name, major, year FROM university.students LIMIT 10"
```

Moi row tra ve se co them cot:

```text
_source_node
```

Cot nay cho biet record den tu `node1` hay `node2`.

## Diem phu hop voi do an

- Phu hop neu de tai chap nhan mo hinh truy van phan tan o tang application.
- The hien duoc 2 chi nhanh doc lap, moi chi nhanh co HarperDB rieng.
- The hien duoc truy van phan tan bang Python: query song song, merge ket qua, gan nhan nguon du lieu.
- De demo them/sua/xoa: thuc hien CRUD tren tung node, sau do chay federated client de thay ket qua hop nhat.

## Diem chua phai replication

- Du lieu khong tu dong dong bo giua Node 1 va Node 2.
- Khi Node 1 mat ket noi, client chi lay duoc du lieu Node 2 va bao loi Node 1.
- Neu de bai yeu cau replication that, can bo sung HarperDB clustering subscriptions/add_node thay vi chi federated query.

## Quy trinh demo de xuat

1. Tren Node 1: chay HarperDB va tao du lieu doc lap cua chi nhanh 1.
2. Tren Node 2: chay `docker compose up -d`.
3. Tren Node 2: chay `python3 scripts/reset_node2_independent.py --yes` neu can reset du lieu dung demo.
4. Tren Node 2: kiem tra Node 1 bang `curl -sS http://100.121.239.36:9925/health`.
5. Tren Node 2: chay `python3 scripts/federated_client.py`.
6. Bao cao ket qua merge, so sanh `_source_node`, va giai thich day la federated query.
