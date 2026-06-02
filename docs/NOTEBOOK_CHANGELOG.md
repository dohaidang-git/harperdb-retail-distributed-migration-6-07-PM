# Notebook Changelog

File theo doi thay doi cho notebook `federated_queries_2_nodes.ipynb`.

## 2026-05-25 - Distributed CRUD replication notebook

### Added

- Tao notebook moi `distributed_crud_replication_demo.ipynb`.
- Them demo health check 3 HarperDB nodes.
- Them demo setup schema va bang replication khong xoa du lieu.
- Them demo CREATE tren Node 2 va Python replication sang Node 1/Node 3.
- Them demo READ record tren ca 3 node.
- Them demo UPDATE tren Node 1 va replicate nguoc lai Node 2/Node 3.
- Them demo SOFT DELETE tren Node 3 va replicate tombstone `is_deleted=true`.
- Them demo bang local-only `students` khong bi replicate.
- Them dry-run cell de kiem tra trang thai dong bo.
- Them module `scripts/distributed_crud.py` lam helper CRUD chuan cho notebook.

### Changed

- Mo rong tai lieu `PYTHON_REPLICATION_SETUP.md` voi phan notebook CRUD va quy uoc soft delete.

### Removed

- Khong xoa noi dung nao.

### Validation

- Da kiem tra notebook la JSON hop le.
- Da kiem tra cu phap Python cua tung code cell bang `ast.parse`.
- Da kiem tra cu phap Python cua `scripts/distributed_crud.py` bang `py_compile`.
- Chua execute notebook de tranh ghi du lieu khi nguoi dung chua san sang.

## 2026-05-25 - Join fallback fix

### Added

- Them helper `fetch_table_on_node` de lay tung bang rieng tu mot node.
- Them helper `application_join_on_node` de join `students + enrollments + courses` bang Python trong mot node.
- Them helper `application_join_all_nodes` de chay Python join tren Node 1 va Node 2 song song.
- Them fallback cho cell join Node 1: neu SQL join loi HTTP 500 thi tu dong dung Python join.
- Them fallback cho cell join Node 2: neu SQL join loi HTTP 500 thi tu dong dung Python join.
- Them fallback cho federated join: neu bat ky node nao loi SQL join thi tu dong dung application-level federated join.

### Changed

- Sua `hdb_sql` va `hdb_operation` de hien response body cua HarperDB khi gap HTTP 400/500, giup debug loi SQL ro hon.
- Cell application-level join cuoi notebook chuyen sang dung helper chung `application_join_all_nodes`.

### Removed

- Khong xoa cell nao; chi thay logic join de on dinh hon.

### Validation

- Da kiem tra notebook la JSON hop le.
- Da kiem tra cu phap Python cua tung code cell bang `ast.parse`.
- Chua execute notebook; nguoi dung se tu chay tren moi truong Node 1/Node 2.

## 2026-05-25 - Initial version

### Added

- Tao notebook demo federated query cho 2 HarperDB nodes.
- Them cell cau hinh `Node 1` va `Node 2`.
- Them helper functions: `hdb_sql`, `hdb_operation`, `run_on_all_nodes`, `show_rows`.
- Them cell kiem tra health cua ca 2 node.
- Them cell kiem tra schema va record count bang `describe_all`.
- Them query rieng Node 1: `students`.
- Them query rieng Node 2: `students`.
- Them federated query chay song song tren 2 node va merge ket qua.
- Them join SQL tren Node 1: `students + enrollments + courses`.
- Them join SQL tren Node 2: `students + enrollments + courses`.
- Them federated join: chay join tren ca 2 node roi merge ket qua.
- Them application-level join bang Python sau khi lay du lieu tu ca 2 node.
- Them cell tong ket so dong join theo `_source_node`.

### Changed

- Khong dung file tam trong `/tmp`; notebook duoc dat truc tiep trong project.
- Cau hinh node co the override bang bien moi truong `NODE1_URL`, `NODE2_URL`, `NODE1_USER`, `NODE2_USER`.

### Removed

- Chua xoa noi dung nao trong lan tao dau tien.

### Validation

- Da kiem tra notebook la JSON hop le.
- Da kiem tra cu phap Python cua tung code cell bang `ast.parse`.
- Chua execute notebook de tranh thay doi du lieu hoac phu thuoc trang thai Node 1/Node 2 luc chay.
