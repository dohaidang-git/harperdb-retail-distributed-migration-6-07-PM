# Python-Based Replication Setup

## Muc tieu

Bo script nay tao replication o tang ung dung bang Python cho 3 HarperDB nodes.

Day khong phai HarperDB native replication. Day la **Python application-level replication**:

- Python doc du lieu tu cac node qua Operations API `9925`.
- Python so sanh record theo primary key.
- Python chon ban moi nhat theo `version`, `updated_at`, `origin_node`.
- Python `upsert` record chien thang sang cac node con lai.

## Nodes

```text
Node 1: 100.121.239.36
Node 2: 100.102.38.113
Node 3: 100.98.185.100
```

## Bang duoc replication

Chi replicate bang dung chung:

```text
university.departments
university.lecturers
university.courses
university.courses_reviews
```

Khong replicate bang local theo chi nhanh:

```text
university.students
university.enrollments
```

Ly do: `students` va `enrollments` la du lieu nghiep vu theo chi nhanh. Khi can bao cao tong hop, dung federated query Python de query ca 3 node.

## Bang moi: courses_reviews

Script setup se tao bang:

```text
schema: university
table: courses_reviews
hash_attribute: review_id
```

Fields goi y:

```text
review_id
course_id
student_id
rating
comments
submission_date
helpful_count
origin_node
version
updated_at
```

## Copy project sang 3 may

Moi may can co cac file trong thu muc project:

```text
scripts/setup_python_replication.py
scripts/python_replication_agent.py
scripts/setup_replication_node1.sh
scripts/setup_replication_node2.sh
scripts/setup_replication_node3.sh
scripts/run_replication_node1.sh
scripts/run_replication_node2.sh
scripts/run_replication_node3.sh
```

## Chay tren may 1

```bash
cd /home/dohaidang/HarperDB_NoSQL_Distributed_Project
bash scripts/setup_replication_node1.sh
bash scripts/run_replication_node1.sh
```

## Chay tren may 2

```bash
cd /home/dohaidang/HarperDB_NoSQL_Distributed_Project
bash scripts/setup_replication_node2.sh
bash scripts/run_replication_node2.sh
```

## Chay tren may 3

```bash
cd /home/dohaidang/HarperDB_NoSQL_Distributed_Project
bash scripts/setup_replication_node3.sh
bash scripts/run_replication_node3.sh
```

## Chay thu mot lan, khong daemon

Neu chi muon test mot vong sync:

```bash
SELF_NODE=node2 \
NODE1_URL=http://100.121.239.36:9925 \
NODE2_URL=http://localhost:9925 \
NODE3_URL=http://100.98.185.100:9925 \
python3 scripts/python_replication_agent.py --once
```

Dry-run, khong ghi du lieu:

```bash
SELF_NODE=node2 \
NODE1_URL=http://100.121.239.36:9925 \
NODE2_URL=http://localhost:9925 \
NODE3_URL=http://100.98.185.100:9925 \
python3 scripts/python_replication_agent.py --once --dry-run
```

## Cach test replication

1. Chay setup tren ca 3 may.
2. Chay `run_replication_node*.sh` tren it nhat 1 may. Tot nhat chay tren ca 3 may de tang kha nang song sot neu mot may tat script.
3. Insert hoac upsert mot `courses_reviews` record tren bat ky node.
4. Cho 10-15 giay.
5. Search record do tren 2 node con lai.

Vi du insert tren Node 2:

```bash
curl -sS -u admin:admin http://localhost:9925 \
  -H "Content-Type: application/json" \
  -d '{
    "operation": "upsert",
    "schema": "university",
    "table": "courses_reviews",
    "records": [
      {
        "review_id": "REV_MANUAL_NODE2_001",
        "course_id": "C_REPL_TEST_001",
        "student_id": "S_NODE2_001",
        "rating": 5,
        "comments": "Manual review created on Node 2",
        "submission_date": "2026-05-25",
        "helpful_count": 1,
        "origin_node": "node2",
        "version": 1,
        "updated_at": "2026-05-25T12:00:00Z"
      }
    ]
  }'
```

Search tren node khac:

```bash
curl -sS -u admin:admin http://100.121.239.36:9925 \
  -H "Content-Type: application/json" \
  -d '{
    "operation": "search_by_id",
    "schema": "university",
    "table": "courses_reviews",
    "hash_values": ["REV_MANUAL_NODE2_001"]
  }'
```

## Conflict rule

Neu cung mot primary key ton tai tren nhieu node:

1. `version` lon hon thang.
2. Neu `version` bang nhau, `updated_at` moi hon thang.
3. Neu van bang nhau, uu tien theo thu tu node co dinh: `node1`, `node2`, `node3`.

Muốn update mot record, tang `version` va cap nhat `updated_at`.

## Gioi han

- Script dung SQL don bang `SELECT * FROM schema.table`; khong dung SQL join.
- Delete vat ly chua duoc replicate. Neu can delete, dung soft delete bang field `is_deleted=true`, tang `version`, cap nhat `updated_at`.
- Khong co distributed transaction.
- Day la eventual consistency: du lieu can vai giay de dong bo.

## Notebook CRUD va replication

Notebook demo day du:

```text
distributed_crud_replication_demo.ipynb
```

Notebook gom cac kich ban:

```text
1. Health check 3 node
2. Setup schema va cac bang replicated
3. CREATE tren Node 2 va replicate sang Node 1/Node 3
4. READ record tren ca 3 node
5. UPDATE tren Node 1 va replicate nguoc lai Node 2/Node 3
6. SOFT DELETE tren Node 3 va replicate tombstone
7. Test students la bang local-only, khong replicate
8. Dry-run de kiem tra trang thai dong bo
```

Module CRUD dung trong notebook:

```text
scripts/distributed_crud.py
```

Quy uoc CRUD:

- `upsert_record`: create/update record, tu dong gan `origin_node`, `version`, `updated_at`.
- `read_by_id`: doc mot record theo primary key.
- `read_all_nodes`: doc record tren ca 3 node.
- `soft_delete_record`: khong xoa vat ly, chi gan `is_deleted=true`, tang `version`.

Voi replication Python, khong nen hard delete vi node khac co the sync nguoc record cu tro lai. Soft delete giup tombstone duoc dong bo an toan.
