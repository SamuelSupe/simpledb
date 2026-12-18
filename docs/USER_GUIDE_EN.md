# SimpleDB User Guide

[中文版](USER_GUIDE.md) | **English**

> **SimpleDB v2.0** is a cloud-native, multi-tenant distributed OLTP SQL database written in Rust (Edition 2024). It uses object storage (S3, GCS, Azure Blob, OSS, R2, local filesystem, or in-memory via Apache OpenDAL) as its durable storage layer, and natively supports **horizontal table partitioning (`HASH` / `KEY` / `RANGE`), cross-cell Percolator 2PC & 1-RTT Async Commit ACID transactions, global secondary/unique indexes, and transparent distributed SQL**, alongside read-write splitting, millisecond etcd v3 / object-store lease auto-failover, JSONB inverted indexes, PITR, live cross-cell tenant migration, and zero-dependency multi-language SDKs.

---

## Table of Contents

1. [Architecture & Core Concepts](#1-architecture--core-concepts)
2. [Prerequisites & Building from Source](#2-prerequisites--building-from-source)
3. [Quick Start (30-Second Local Cluster)](#3-quick-start-30-second-local-cluster)
4. [Cluster Deployment & High Availability (HA / etcd / mTLS)](#4-cluster-deployment--high-availability-ha--etcd--mtls)
5. [SQL Capabilities & Advanced Features](#5-sql-capabilities--advanced-features)
6. [HTTP/JSON Protocol & API Reference](#6-httpjson-protocol--api-reference)
7. [CLI Tools, Backup/Restore, PITR & Live Migration](#7-cli-tools-backuprestore-pitr--live-migration)
8. [Multi-Language SDKs & ORM Adapters](#8-multi-language-sdks--orm-adapters)
9. [Observability, Security, Benchmarking & Troubleshooting](#9-observability-security-benchmarking--troubleshooting)
10. [Distributed Partitioning, Cross-Shard 2PC & Global SQL (v2.0)](#10-distributed-partitioning-cross-shard-2pc--global-sql-v20)

---

## 1. Architecture & Core Concepts

```mermaid
flowchart LR
    Client["App / SDK / simpledb-cli"] -->|HTTP/1.1 & HTTP/2 + TLS/mTLS| Router["simpledb router\nR/W Split / RYW / Multi-Cell"]
    Router -->|Writes & Transactions| Primary["simpledb primary\nMVCC / WAL / Compaction"]
    Router -->|Reads + Min-LSN| Replica1["simpledb replica 1\nRead-Only + L1/L2 Cache"]
    Router -->|Reads + Min-LSN| Replica2["simpledb replica 2\nRead-Only + L1/L2 Cache"]
    Primary -->|SSE Durable WAL Stream| Replica1
    Primary -->|SSE Durable WAL Stream| Replica2
    Primary -->|WAL / SSTable / Manifest| S3["Object Storage\n(S3 / file:// / memory://)"]
    Replica1 -->|SSTable / WAL Fetch| S3
    Replica2 -->|SSTable / WAL Fetch| S3
    Primary <-->|Lease / Epoch / Manifest CAS| Coord["Coordinator\n(ObjectStore or etcd v3)"]
    Replica1 -.->|Watch Election & Hot Promote| Coord
    Router -.->|Watch Topology Switch| Coord
```

### Node Roles

| Component | Responsibility |
|---|---|
| **`simpledb primary`** | Handles writes, MVCC transactions, row-level locking & deadlock detection, group commit, WAL persistence, MemTable flushes, compaction, and SSE replication streaming. |
| **`simpledb replica`** | Read-only replica receiving durable WAL segments from Primary over SSE and reading SSTables from object storage with L1/L2 caching. With `--auto-promote`, automatically claims leadership and hot-promotes in place when the Primary fails. |
| **`simpledb router`** | Stateless proxy supporting dynamic hot-reload topologies, causal read-write splitting (`X-DB-Min-LSN` / `X-DB-As-Of-LSN`), and multi-cell tenant routing. |
| **`simpledb standalone`** | Single-process development/testing cluster running 1 Primary + N Replicas + 1 Router in one command. |
| **Coordinator** | Supports zero-dependency `object-store` coordination or `etcd` (`full` linearizable metadata + leases, or `lease-only` for leases/failover only) for millisecond Watch-driven failover and strict epoch fencing. |

### Storage URI Schemes (`--storage`)

| URI Format | Description | Environment Variables |
|---|---|---|
| `memory://` | In-memory storage (development & micro-benchmarks) | None |
| `file:///path/to/dir` | Local object storage requires file and directory `fsync`. If the parent directory fails to sync after an atomic write, the operation returns a storage error even if the file is visible. | None |
| `s3://bucket/prefix` | AWS S3 or S3-compatible object storage (MinIO / R2) | `AWS_REGION` (default `us-east-1`), `AWS_ENDPOINT_URL`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `S3_VIRTUAL_HOST_STYLE=1` |

---

## 2. Prerequisites & Building from Source

### Requirements

- **Rust toolchain** supporting Rust Edition 2024 (latest stable recommended)
- **Protocol Buffers compiler (`protoc`)**: required when building with the default `etcd` feature (`brew install protobuf` on macOS, `apt install protobuf-compiler` on Ubuntu/Debian)

### Build Release Binaries

```bash
git clone https://github.com/SamuelSupe/simpledb.git
cd simpledb

# Build server (simpledb) and interactive CLI (simpledb-cli)
cargo build --release --bin simpledb --bin simpledb-cli

# Inspect compiled binaries
ls -lh target/release/simpledb target/release/simpledb-cli
```

To verify storage builds without etcd dependencies:

```bash
cargo check -p simpledb-storage --no-default-features
```

---

## 3. Quick Start (30-Second Local Cluster)

### Step 1: Launch an All-in-One Cluster (`standalone`)

```bash
./target/release/simpledb standalone \
  --listen 127.0.0.1:8000 \
  --storage file:///tmp/simpledb-demo \
  --replicas 2
```

This starts 1 Primary, 2 Replicas, and 1 Router listening on `127.0.0.1:8000` in a single process.

> Note: Running `standalone` with `--storage memory://` requires `--replicas 0` (in-memory stores are not shared across nodes); use a shared storage URI such as `file:///...` or `s3://...` for multi-replica clusters. When combining `--config` with `--ha-enabled`, `--auto-promote`, or `--lease-ttl-ms`, CLI flags merge field-by-field onto the config file's `ha` section without discarding other settings.

### Step 2: Connect via Interactive CLI

In another terminal:

```bash
./target/release/simpledb-cli repl --url http://127.0.0.1:8000
```

Run SQL statements or built-in REPL commands (`\begin`, `\commit`, `\rollback`, `\tenant <slug>`, `\health`, `\quit`):

```sql
CREATE TABLE users (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  name VARCHAR(64) NOT NULL,
  profile JSON NOT NULL
);

CREATE INDEX idx_profile ON users (profile) USING INVERTED;

INSERT INTO users (name, profile) VALUES
  ('Alice', '{"city":"Shanghai","tier":"vip","tags":["rust","oltp"]}'),
  ('Bob',   '{"city":"Tokyo","tier":"pro","tags":["go","cloud"]}');

-- Automatically sends X-DB-Min-LSN and causally routes reads to a caught-up Replica
SELECT id, name, profile->>'$.city' AS city
FROM users
WHERE profile->>'$.city' = 'Shanghai';
```

Run a one-shot SQL command:

```bash
./target/release/simpledb-cli exec \
  --url http://127.0.0.1:8000 \
  "SELECT COUNT(*) AS total FROM users"
```

Open the interactive OpenAPI 3.1 documentation in your browser at `http://127.0.0.1:8000/v1/docs`.

---

## 4. Cluster Deployment & High Availability (HA / etcd / mTLS)

### 4.1 Multi-Node Cluster (Primary + Replicas + Router)

```bash
# 1. Start Primary (port 8080)
./target/release/simpledb primary \
  --listen 127.0.0.1:8080 \
  --cell-id cell-1 \
  --storage file:///tmp/simpledb-cluster \
  --cache-dir /tmp/simpledb-cache-p \
  --group-commit-ms 5 \
  --auth-enabled \
  --admin-token my-secret-admin-token

# 2. Start Replica 1 (port 8081)
./target/release/simpledb replica \
  --listen 127.0.0.1:8081 \
  --cell-id cell-1 \
  --storage file:///tmp/simpledb-cluster \
  --cache-dir /tmp/simpledb-cache-r1 \
  --primary-url http://127.0.0.1:8080 \
  --auth-enabled \
  --admin-token my-secret-admin-token

# 3. Start Router (port 8000, unified entry point)
./target/release/simpledb router \
  --listen 127.0.0.1:8000 \
  --cell-id cell-1 \
  --primary http://127.0.0.1:8080 \
  --replicas http://127.0.0.1:8081 \
  --admin-token my-secret-admin-token
```

> **Using S3**: Replace `--storage` with `s3://my-bucket/simpledb/cell-1` and export `AWS_REGION`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` (plus `AWS_ENDPOINT_URL` for MinIO/R2).

### 4.2 Automatic Leader Election & Failover (HA)

SimpleDB supports two HA coordinator backends:

#### Option A: etcd v3 Millisecond Watch HA (Recommended for Production)

Supports `--etcd-mode full` (linearizable Manifests, WAL index, epoch fencing, and leases in etcd) and `--etcd-mode lease-only` (leases/election in etcd, metadata on object storage).

The examples use synchronous object persistence. See the [three-voter WAL prototype](#three-voter-wal-prototype) for the opt-in majority commit mode and its recovery limits.

```bash
# 1. Start Primary (HA + etcd full mode)
./target/release/simpledb primary \
  --listen 127.0.0.1:8080 \
  --cell-id cell-1 \
  --storage s3://my-bucket/cell-1 \
  --coord-backend etcd \
  --etcd-endpoints http://127.0.0.1:2379 \
  --etcd-prefix /simpledb \
  --etcd-mode full \
  --ha-enabled \
  --node-id node-a \
  --advertise-url http://127.0.0.1:8080 \
  --lease-ttl-ms 3000 \
  --router-url http://127.0.0.1:8000 \
  --router-admin-token my-secret-admin-token \
  --admin-token my-secret-admin-token

# 2. Start Standby Replica (--auto-promote enables hot in-place promotion)
./target/release/simpledb replica \
  --listen 127.0.0.1:8081 \
  --cell-id cell-1 \
  --storage s3://my-bucket/cell-1 \
  --primary-url http://127.0.0.1:8080 \
  --coord-backend etcd \
  --etcd-endpoints http://127.0.0.1:2379 \
  --etcd-prefix /simpledb \
  --etcd-mode full \
  --ha-enabled \
  --auto-promote \
  --node-id node-b \
  --advertise-url http://127.0.0.1:8081 \
  --lease-ttl-ms 3000 \
  --router-url http://127.0.0.1:8000 \
  --router-admin-token my-secret-admin-token \
  --admin-token my-secret-admin-token

# 3. Start Router (Watches etcd to switch primary traffic automatically)
./target/release/simpledb router \
  --listen 127.0.0.1:8000 \
  --cell-id cell-1 \
  --primary http://127.0.0.1:8080 \
  --replicas http://127.0.0.1:8081 \
  --coord-backend etcd \
  --etcd-endpoints http://127.0.0.1:2379 \
  --etcd-prefix /simpledb \
  --admin-token my-secret-admin-token
```

etcd authentication & TLS flags:
- `--etcd-endpoints` (env `SIMPLEDB_ETCD_ENDPOINTS`, comma-separated)
- `--etcd-username`, `--etcd-password` (env `SIMPLEDB_ETCD_PASSWORD`)
- `--etcd-ca-cert`, `--etcd-client-cert`, `--etcd-client-key`

#### Option B: Zero-Coordinator ObjectStore Lease HA

No external etcd required: keep default `--coord-backend object-store`, enable `--ha-enabled` on Primary and `--ha-enabled --auto-promote` on Standby Replicas, and pass `--ha-storage <same storage URI>` to Router for clock-skew-safe lease election via conditional object writes.

### 4.3 Lossless Migration from ObjectStore to etcd (`coord-bootstrap`)

Migrate an existing object-store deployment to etcd with **zero blob copies** during a brief write pause:

```bash
./target/release/simpledb coord-bootstrap \
  --storage s3://my-bucket/cell-1 \
  --cell-id cell-1 \
  --coord-backend etcd \
  --etcd-endpoints http://127.0.0.1:2379 \
  --etcd-prefix /simpledb
```

Pass `--force` to safely clear an existing etcd prefix before re-bootstrapping idempotently.

### 4.4 TLS 1.3 & Mutual TLS (mTLS)

All nodes natively support `rustls` TLS 1.3 and mutual client certificate verification:

- **Server listener flags** (`primary`, `replica`, `router`, `standalone`):
  - `--tls-cert /path/to/server.crt`
  - `--tls-key /path/to/server.key`
  - `--tls-client-ca /path/to/ca.crt` (enforces client certificate verification when set)
- **Upstream / client TLS flags** (`replica` → Primary, `router` → upstreams, `simpledb-cli` → Router):
  - `--tls-ca /path/to/ca.crt`
  - `--tls-client-cert /path/to/client.crt`
  - `--tls-client-key /path/to/client.key`

### 4.5 Kubernetes Deployment (`s3-only` & `s3-etcd`)

The repository ships with a multi-stage [Dockerfile](../Dockerfile) and two production Kustomize overlays under [deploy/k8s/](../deploy/k8s/README.md):

- **Pure S3 (zero external coordinator)**: `kubectl apply -k deploy/k8s/overlays/s3-only`
- **S3 + etcd v3 (millisecond watch HA, recommended for production)**: `kubectl apply -k deploy/k8s/overlays/s3-etcd`

Nodes handle `SIGTERM` / `SIGINT` gracefully (`SIMPLEDB_SHUTDOWN_DRAIN_MS`), bind sensitive/Downward-API parameters via `SIMPLEDB_*` environment variables, support AWS EKS IRSA credential chains, and run symmetrically as an auto-promoting `StatefulSet` behind stateless `Router` pods. See [deploy/k8s/README.md](../deploy/k8s/README.md) for configuration, MinIO local evaluation, rolling upgrades, and lossless `coord-bootstrap` migration.

---

## 5. SQL Capabilities & Advanced Features

SimpleDB implements MySQL-dialect SQL with full OLTP relational and semi-structured capabilities:

### 5.1 Tables, Foreign Key Cascades, `CHECK` Constraints & Collations

```sql
CREATE TABLE departments (
  id BIGINT PRIMARY KEY,
  code VARCHAR(32) COLLATE utf8mb4_general_ci UNIQUE NOT NULL
);

CREATE TABLE employees (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  dept_id BIGINT NOT NULL,
  email VARCHAR(128) COLLATE utf8mb4_unicode_ci UNIQUE NOT NULL,
  salary DECIMAL(12, 2) NOT NULL CHECK (salary > 0),
  FOREIGN KEY (dept_id) REFERENCES departments(id) ON DELETE CASCADE ON UPDATE RESTRICT
);
```

- Supports `CHECK` constraints and recursive foreign keys (`RESTRICT`, `NO ACTION`, `CASCADE`, `SET NULL`).
- Supports `utf8mb4_bin`, `utf8mb4_general_ci`, `utf8mb4_unicode_ci`, and expression-level `COLLATE`.

New tables use the MySQL 5.7 `utf8mb4_general_ci` default for text and ENUM columns. Equality, unique keys and ordering use these weights. Specify `COLLATE utf8mb4_bin` for case-sensitive identifiers. Existing table metadata retains its stored collation. Use `ORDER BY CONVERT(fileName USING gbk), id` for Chinese lists with a stable tie-breaker. MySQL TINY, MEDIUM and LONG text and binary large-object declarations map to SimpleDB TEXT and BLOB storage types.

`ENUM('refused','completed')` reads as text and sorts in declaration order. Strict mode rejects unknown members. Exact `DECIMAL(p,s)` supports up to 38 digits. Send money over HTTP as a string or a typed decimal parameter to preserve its precision. Unsigned integer columns support their full declared ranges, including `18446744073709551615` for `BIGINT UNSIGNED`.

`ON UPDATE CURRENT_TIMESTAMP(6)` refreshes a temporal column when another value changes, unless the statement explicitly assigns that column. `UTC_TIMESTAMP(6)` uses microsecond precision. Column positions in `ALTER TABLE ... ADD/MODIFY/CHANGE COLUMN ... FIRST/AFTER` also apply to existing rows. For multi-row inserts, `last_insert_id` identifies the first generated ID.

#### MySQL connection charset, index changes and table definitions

Starting with v1.9.2, HTTP connections accept `SET NAMES` for the fixed `utf8mb4` charset. Both `SET NAMES utf8mb4` and `SET NAMES 'utf8mb4'` work without an explicit SQL session. Other character sets raise an error. The three connection variables below are also available through `SHOW VARIABLES`.

```sql
SET NAMES 'utf8mb4';
SELECT @@character_set_client, @@character_set_connection, @@character_set_results;
CREATE TABLE settings (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  scope VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
  `key` VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
  label CHAR(12),
  body LONGTEXT,
  UNIQUE KEY scoped_key(scope, `key`),
  KEY old_label(label)
) AUTO_INCREMENT=123;
INSERT INTO settings(scope, `key`, label, body) VALUES ('app','abc','zh','中文🧩');
ALTER TABLE settings DROP INDEX old_label, ADD INDEX by_key(`key`, scope);
SHOW INDEX FROM settings;
SHOW CREATE TABLE settings;
```

- Use `DROP INDEX`, `ADD INDEX` and `ADD UNIQUE INDEX` separately or together in one `ALTER TABLE`. The engine holds an exclusive schema lock while backfilling from existing rows. A failed operation rolls back the entire statement. Allow time and transaction space for large backfills.
- Equality and unique keys under `utf8mb4_bin` ignore trailing ASCII spaces (U+0020) and preserve case distinctions. In the same scope, `'abc '` finds `'abc'` and a duplicate insert fails with 1062. Inserting `'ABC'` succeeds. `LIKE` matches the original text. Use `BINARY` for byte comparisons.
- `SHOW CREATE TABLE` preserves declarations such as `CHAR(n)` and `LONGTEXT` for new or redeclared columns. They still use VARCHAR and TEXT storage internally. The first insert above receives 123 and the primary then reports `AUTO_INCREMENT=124`. Historical snapshots and restarts use the next value beyond the persisted reservation, so gaps are possible. CLI dumps restore the snapshot sequence watermark separately.

**Upgrading from v1.9.1 or earlier**. Upgrade all nodes before creating or modifying tables with the new collation. Existing binary indexes retain their original trailing-space semantics. Generated DDL uses `utf8mb4_0900_bin` for these columns so distinct old keys survive a restore. To adopt `utf8mb4_bin`, redefine non-primary columns as below, keeping the actual lengths, nullability, defaults and other attributes.

```sql
ALTER TABLE settings
  MODIFY COLUMN scope VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
  MODIFY COLUMN `key` VARCHAR(64) COLLATE utf8mb4_bin NOT NULL;
```

If trailing spaces are the only difference between unique keys, the migration fails with 1062 and leaves the original table intact. Resolve those conflicts before retrying. For primary keys, create a table with the new definition and migrate the rows. Earlier versions discarded some type aliases and ignored initial sequence values. Use the original DDL to redeclare those types with `MODIFY COLUMN` and raise the sequence with `ALTER TABLE ... AUTO_INCREMENT = N` as needed.

### 5.2 Binary JSONB, Inverted & Wildcard Array Indexes, and JSON Schema Validation

```sql
CREATE TABLE events (
  id BIGINT PRIMARY KEY,
  payload JSON NOT NULL CHECK (
    JSON_SCHEMA_VALID(
      '{"type":"object","required":["city","score"],"properties":{"city":{"type":"string"},"score":{"type":"integer","minimum":0}}}',
      payload
    )
  )
);

-- Unified JSON inverted index (indexes scalar & wildcard array paths; accelerates covering FastPlan queries)
CREATE INDEX idx_ev_inv ON events (payload) USING INVERTED;

-- Scalar equality lookup & extraction
SELECT id, payload->>'$.city'
FROM events
WHERE payload->>'$.city' = 'Shanghai'
LIMIT 10;

-- Wildcard array range/equality predicates & JSON_OVERLAPS
SELECT id FROM events
WHERE payload->'$.items[*].price' >= 100 AND payload->'$.items[*].price' <= 200;

SELECT id FROM events
WHERE JSON_OVERLAPS(payload->'$.tags', '["rust","oltp"]');

-- Detailed JSON Schema validation report
SELECT JSON_SCHEMA_VALIDATION_REPORT('{"type":"object","required":["id"]}', '{}');
```

### 5.3 Online Non-Blocking `CREATE INDEX`

`CREATE INDEX` executes a linearizable 3-stage online backfill (`WriteOnly` dual-write → batched `Shared`-locked backfill → `Ready`) without blocking normal OLTP traffic. Pass HTTP header `X-DB-Async-DDL: true` to return immediately and track backfill status via `GET /v1/admin/jobs/indexes`.

### 5.4 CTEs, Window Functions, Subqueries, Views, Triggers & `EXPLAIN`

```sql
-- Recursive CTE
WITH RECURSIVE seq(n) AS (
  SELECT 1
  UNION ALL
  SELECT n + 1 FROM seq WHERE n < 5
)
SELECT * FROM seq;

-- Window functions (ROW_NUMBER, RANK, DENSE_RANK, NTILE, LAG, LEAD, FIRST_VALUE, LAST_VALUE, framed aggregates)
SELECT id, dept_id, salary,
       RANK() OVER (PARTITION BY dept_id ORDER BY salary DESC) AS dept_rank,
       SUM(salary) OVER (PARTITION BY dept_id ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS moving_sum
FROM employees;

-- Views & Triggers
CREATE OR REPLACE VIEW high_earners AS
  SELECT id, email, salary FROM employees WHERE salary >= 20000;

CREATE TRIGGER trg_audit_emp AFTER INSERT ON employees
FOR EACH ROW
  INSERT INTO audit_log (msg) VALUES (NEW.email);

-- Query execution plans (tabular and JSON)
EXPLAIN SELECT * FROM employees WHERE dept_id = 1;
EXPLAIN FORMAT=JSON SELECT * FROM employees WHERE dept_id = 1;
```

### 5.5 Interactive MVCC Transactions, Spill-to-Disk & Nested `SAVEPOINT`

Interactive transactions support `RepeatableRead` (default) and `StrictSnapshot`, automatically spill oversized write buffers to temporary disk files, and support nested named savepoints:

```sql
-- Acquire tx_id via POST /v1/tx/begin, then send X-Tx-Id on each statement:
INSERT INTO accounts (id, bal) VALUES (1, 1000);
SAVEPOINT sp1;
UPDATE accounts SET bal = bal - 200 WHERE id = 1;
ROLLBACK TO SAVEPOINT sp1;
RELEASE SAVEPOINT sp1;
-- Commit via POST /v1/tx/commit
```

Ordinary table and index DDL in an interactive transaction commits prior work before executing the DDL. This ends the transaction token even if the DDL fails during execution. Begin a new transaction for subsequent work. The explicit atomic `/v1/tx/batch` endpoint retains its all-or-nothing contract.

For cross-request locks, call `POST /v1/sessions`, then pass the returned UUID in `X-DB-Session-ID` on each SQL request. `GET_LOCK('publish',0)` returns 1 on acquisition and 0 when another session of the same tenant owns it. Each successful acquisition requires a matching `RELEASE_LOCK('publish')`. Commit and rollback preserve locks. `DELETE /v1/sessions/{id}` releases them all. Sessions expire after one idle hour and must be reopened after primary failover. Session SQL mode defaults to strict. Use `SET SESSION sql_mode=''` to enable the empty error member for invalid ENUM assignments.

#### MySQL backup restore, table cleanup and monitoring

Upgrade both the server and `simpledb-cli` to v1.9.1 or later before restoring SQL backups that use table locks.

`SELECT VERSION()` returns the same product and build version string as `SHOW VARIABLES LIKE 'version'`.

`TRUNCATE [TABLE] logs` empties a single table, preserves its columns, constraints, indexes and triggers, and skips row DELETE triggers. It works on empty tables and restarts generated IDs at 1. It requires DDL privileges and rejects tables referenced by other tables' foreign keys. Interactive transactions follow the DDL commit rules above. An atomic batch can roll back a truncate. Cleanup scans the old data in pages and deletes it in one transaction. Allow time and transaction space for large tables.

Load a compatible SQL backup into an empty database with the updated CLI. For example, save the following statements as `backup.sql`.

```sql
CREATE TABLE logs (id BIGINT PRIMARY KEY, msg TEXT, doc TEXT, payload BLOB);
LOCK TABLES `logs` WRITE;
INSERT INTO logs VALUES (1, _utf8mb4 X'E4B8AD', _utf8mb4 0x7B7D, X'00FF'),
                        (2, _utf8mb4 X'', NULL, NULL);
UNLOCK TABLES;
```

```sh
simpledb-cli load --url http://127.0.0.1:8000 --database default --format sql --input backup.sql
```

- `_utf8mb4` decodes strict UTF-8 and rejects invalid bytes. The other text introducers are `_utf8`, `_utf8mb3` and `_ascii`. Bare hex and `_binary` preserve raw bytes. Empty strings remain distinct from SQL NULL.
- The loader flushes pending batches before lock commands and uses one SQL session across batches. It closes the session on success or failure. Errors stop the load and earlier committed batches remain. Restore into a separate database and verify it before switching traffic.
- For direct HTTP restores, send `LOCK TABLES` and `UNLOCK TABLES` as individual `/v1/query` requests outside interactive transactions and atomic batches. Send the same `X-DB-Session-ID` on every request and close the session even after errors. Reacquire locks before retrying a failed write.
- Lock multiple tables in the current database with one statement. READ permits shared reads and prevents writes. WRITE allows the owner to read and write and excludes other sessions. Both require SELECT, and WRITE also requires INSERT. Acquisition waits for outstanding writers. Conflicting accesses then fail with 1205. A new set replaces the previous one. Unlock, SQL execution failure, session close and idle expiry release table locks. Locks are local to the primary. Existing snapshot reads can finish, replicas do not inherit locks, and failover requires a new session. Direct affected traffic to the same primary during restore.

`SHOW TABLE STATUS [LIKE 'logs']` scans visible keys in pages, including the current transaction's changes. Logical encoded sizes exclude historical versions, WAL, compression and file overhead. Use LIKE to narrow large scans. If a table exceeds `max_scan_rows`, all four metrics below are SQL NULL. Timeouts and storage errors fail the query.

| Field | Meaning |
|---|---|
| `Rows` | Visible row count |
| `Data_length` | Row and external BLOB key and value bytes, including primary keys |
| `Index_length` | Secondary and inverted index key and value bytes |
| `Avg_row_length` | Integer division of data length by row count, or zero for an empty table |

Compute total logical size as `Data_length + Index_length`. A NULL operand means the total is unknown.

### 5.6 CBO Table Statistics, Merge Join, Subquery Unnesting & MySQL Parity (v1.3)

```sql
-- 1. Collect table/column histograms, NDV & MCV stats (also triggered automatically in the background)
ANALYZE TABLE employees;
EXPLAIN FORMAT=JSON SELECT * FROM employees WHERE dept_id = 1 AND salary > 20000;

-- 2. Automatic correlated subquery unnesting (EXISTS / NOT EXISTS / IN / NOT IN / scalar aggregates)
SELECT e.name,
       (SELECT COUNT(*) FROM orders o WHERE o.emp_id = e.id) AS order_cnt
FROM employees e
WHERE EXISTS (SELECT 1 FROM departments d WHERE d.id = e.dept_id AND d.active = 1);

-- 3. Multi-table UPDATE ... JOIN / DELETE ... JOIN & DML RETURNING
UPDATE employees e JOIN bonus b ON e.id = b.emp_id SET e.salary = e.salary + b.delta WHERE b.approved = 1;
DELETE e FROM employees e JOIN terminated_ids t ON e.id = t.emp_id;
INSERT INTO employees (id, email, salary) VALUES (99, 'new@corp.io', 18000) RETURNING id, email;

-- 4. Extended Online ALTER TABLE (including monotonic AUTO_INCREMENT) & RENAME TABLE
ALTER TABLE employees MODIFY COLUMN email VARCHAR(255) NOT NULL;
ALTER TABLE employees CHANGE COLUMN salary base_salary BIGINT NOT NULL DEFAULT 0;
ALTER TABLE employees AUTO_INCREMENT = 1001;
ALTER TABLE employees RENAME INDEX idx_dept TO idx_dept_v2;
ALTER TABLE employees RENAME TO staff;

-- 5. INFORMATION_SCHEMA, SHOW views & SQL Prepared Statements
SELECT TABLE_NAME, TABLE_ROWS FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'default';
SHOW INDEX FROM staff;
SHOW TABLE STATUS LIKE 'st%';
DESCRIBE staff;

PREPARE find_staff FROM 'SELECT id, email FROM staff WHERE id = ?';
EXECUTE find_staff USING 99;
DEALLOCATE PREPARE find_staff;

-- 6. Statement-level timeout hint (also supported via X-DB-Timeout-Ms header or timeout_ms field)
SELECT /*+ MAX_EXECUTION_TIME(2000) */ COUNT(*) FROM staff;
```

---

## 6. HTTP/JSON Protocol & API Reference

### 6.1 Core HTTP Headers

| Header | Direction | Description |
|---|---|---|
| `Authorization: Bearer <token>` | Request | Tenant API Key on data routes; `--admin-token` on `/v1/admin/*` and `/v1/router/*`. |
| `X-DB-Tenant` | Request | Tenant slug (default: `default`; lowercase ASCII `[a-z0-9_-]`, max 64 chars). |
| `X-DB-Database` | Request | Target database name (default: `default`). |
| `X-Tx-Id` | Request | Interactive transaction ID (always routed to Primary). |
| `Idempotency-Key` | Request | Idempotency key for writes/commits; identical retries replay the cached response, mismatched payloads return `409`. |
| `X-DB-Min-LSN` | Request | Causal Read-Your-Writes floor; Router sends reads to a caught-up Replica or safely falls back to Primary. |
| `X-DB-As-Of-LSN` | Request | Historical time-travel snapshot LSN (with historical schema consistency). |
| `X-DB-Read-Preference` | Request | `auto` (default), `primary`, or `replica` (returns `503` if no healthy caught-up replica exists). |
| `X-DB-Durability` | Request | `sync` (default, waits for WAL persistence) or `async` (acknowledges in memory and persists serially in the background). |
| `X-DB-Async-DDL` | Request | Set to `true` to run `CREATE INDEX` backfill asynchronously. |
| `X-DB-Timeout-Ms` | Request | Request timeout in ms. The body also accepts `timeout_ms`. A `/*+ MAX_EXECUTION_TIME(N) */` hint can shorten the limit for one statement. |
| `traceparent` / `X-DB-Trace-Id` | Req / Resp | W3C Trace Context propagation and returned trace ID. |
| `X-DB-LSN` / `X-DB-Node-Role` / `X-DB-Execution-Ms` | Response | Executed LSN, serving node role (`primary`/`replica`), and execution time in ms. |
| `X-DB-Tenant-Suspended` | Response | Set to `1` on `403 TenantSuspended` responses so multi-cell Routers selectively trigger cross-cell topology sync and redirect (ordinary RBAC/ReadOnly `403`s omit this header). |

Simple single-table lookups, updates and deletes without bound parameters can share a plan when only the trailing integer equality value changes. For example, `SELECT n FROM slots WHERE id=1` and `SELECT n FROM slots WHERE id=22` can use one plan. The parser must identify the lookup value. Each execution binds its own value and retains tenant, database and schema version checks. This also applies to individual statements within a transaction batch. Explicit parameters and prepared statements use their existing interfaces.

For a single-column update by primary key, the engine can patch decoded inline cells without rebuilding unchanged index keys. This requires a complete inline row, no generated or JSON columns, and only B-tree secondary indexes that do not depend on the target. Schema changes, including new indexes, invalidate the decision. Row locking, conflict checks, casts, nullability checks and rollback still apply.

An ordered, non-locking primary or secondary index scan with a pushed-down limit initially requests at most the number of keys needed for the result, including the offset. If filtering removes rows, the scan continues past the last key in the same snapshot. Scan and memory limits apply across all pages.

The optimizer uses the row count from existing table statistics. It estimates cardinality from memtables and SSTs only when statistics are unavailable. For an open-ended range beyond a sampled histogram, the optimizer uses at least the weight of one sample when estimating selectivity. This reduces the likelihood of a large scan as new data arrives.

A `SELECT` with simple integer comparisons may also reuse a parsed statement. For example, `WHERE n=4 AND id>=2 ORDER BY id LIMIT 1` binds both integers on each call and preserves the ordering and limit. Reuse requires the parse tree to confirm that all replacements are right-hand operands of column comparisons in `WHERE`. Quoted text, comments and other numeric types use the regular parser.

For routing, SELECT and WITH statements use one token scan for locking reads, LAST_INSERT_ID and writes in a common table expression. Ordinary comments may occur between locking keywords. Quoted text and qualified column names after a dot do not act as locking keywords.

After finding a visible version, point lookups skip L0 files with no newer timestamps. This applies to tombstones as well. Older snapshots continue to see their original values.

An ordinary autocommit `SELECT` on the Primary can complete at the newest readable snapshot while a later synchronous commit persists. `X-DB-LSN` identifies the snapshot the query used. A request carrying `X-DB-Min-LSN` must read at or above that floor. `X-DB-As-Of-LSN` still selects an exact snapshot. Set `storage.readable_snapshots=false` to restore reads that choose the latest applied snapshot and then wait for persistence.

The Primary checks the WAL queue before assigning a commit LSN. The defaults permit 1,024 pending transactions, approximately 64 MiB globally and 32 MiB per tenant. New writes receive a retryable `503` when the oldest pending write exceeds one second. Set `storage.wal_max_pending_transactions`, `wal_max_pending_bytes`, `wal_max_pending_tenant_bytes`, and `wal_max_pending_age_ms` to change these limits. An age limit of `0` skips the age check. A large transaction may consume the entire applicable byte budget and remains atomic. An asynchronous acknowledgment retains its budget until persistence finishes. Adaptive batching measures the collection interval from the previous synchronous dispatch, so the first write after an idle period can leave immediately. Waiting for an outstanding WAL is bounded by `group_commit_interval_ms`, up to 5 ms. Set `storage.adaptive_group_commit=false` to restore the fixed synchronous batching wait.

Before prewrite, commit, rollback, lock resolution or generation loading, a distributed Cell waits for WAL progress if the oldest entry has used half of its age budget. The wait is capped at the smaller of the configured age limit and one second. It runs before the RPC acquires schema or row locks, reserves no WAL capacity and does not replay SQL. Primary fencing and all admission checks still apply. Sustained overload can still return 503. Disabling the age limit also disables this wait. A distributed read can encounter a pending transaction lock. If resolving it returns a transient busy error, the Router retries the read at the same snapshot up to twice within the existing read retry budget. Persistent overload can still return 503.

`simpledb_wal_admission_rejected_oldest_age_total` counts requests rejected for the age of the oldest pending write while the transaction, global byte and tenant byte budgets still have room. It is a subset of `simpledb_wal_admission_rejected_total`. Several consecutive slow syncs can push the oldest transaction past its age limit even with few pending writes. Compare `simpledb_wal_oldest_pending_us`, `simpledb_wal_pending_transactions` and `simpledb_durable_lsn` when investigating these stalls.

### Prototype append WAL on a private local volume

Stop writes, copy the complete data volume and mount the copy exclusively on one Primary. Set `{"storage":{"local_append_wal":true}}` in the node JSON and run `simpledb primary --config node.json --storage file:///data`. The first open converts the WAL directory on the copy. Use object-store coordination. Keep older binaries, Replicas and HA nodes off this private mount.

One frame holds each synchronous batch, with its original WAL segment, sequence, epoch, checksums and completion marker. The commit coordinator acknowledges the batch after the active file's data sync succeeds. Once the file reaches 2,048 frames or 8 MiB, the next append links it into the sealed directory and syncs that directory before atomically replacing the active file and syncing the volume directory. A large transaction may exceed the soft limit. On Linux the active file is opened with O_DSYNC. A vectored write covers the header, payload and completion marker, and the writer waits for all bytes before confirming the batch. Other platforms explicitly sync the completed frame. Ordinary writes create no per-frame legacy files. GC can remove a fully eligible sealed file directly. Partial GC and offline export first materialize its legacy segments.

In private local append mode the adaptive sequencer drains requests that arrived during the preceding sync before dispatch. Small groups can collect until the configured deadline. Once eight transactions are ready, the sequencer dispatches without waiting for the timer.

Startup validates sealed files and the active journal and rebuilds a per-frame offset index. Recovery may truncate an incomplete final frame in the active file. A corrupt complete frame, a truncated sealed file or a conflict with valid history stops recovery. Startup scanning and index memory grow with retained history. Local volumes containing etcd epoch-indexed history cannot be imported.

Offline PITR can read a stopped append volume directly. Before switching to the legacy write path or v1.8.0, stop the Primary and run `simpledb wal-export --storage file:///data` with the new binary on the private mount. Hand the volume to the older binary after the command succeeds. An interrupted conversion can be retried.


`/v1/metrics` exposes the readable LSN, WAL pending transactions and bytes, oldest pending age, and cumulative time spent in the commit queue, encoding, persistence, and waiting for visibility. Cumulative fields ending in `_us_total` use microseconds.

### Three-voter WAL prototype

`storage.replicated_wal` defaults to `false`. The default mode confirms synchronous transactions after shared object persistence and index publication. The prototype supports either the existing etcd Raft log or [dedicated WAL voters](#dedicated-wal-voters). The following configuration uses three etcd voting members on reliable persistent volumes. The database processes remain one primary and two followers. Upgrade every node, PITR tool and bootstrap tool before enabling it. Configure etcd full and apply the following settings to all database nodes. The primary checks membership on open and promotion. Keep cluster membership fixed during the experiment.

```json
{
  "storage": {
    "replicated_wal": true,
    "local_append_wal": false,
    "wal_upload_concurrency": 1,
    "group_commit_interval_ms": 2
  }
}
```

For small batches, a single etcd transaction checks the writer epoch and stores the WAL payload, index and head. Successful quorum commits advance the durable position and release synchronous waiters in order. Batches over 64 KiB, fence markers and new batches when archival lags by at least 2,048 sequence numbers take the synchronous object path. This bound covers live pending payloads. Allow additional etcd space for historical revisions, indexes and fragmentation. Monitor quota, compaction, disk sync latency and quorum health.

Replicated mode starts one dedicated WAL thread per primary. It establishes the initial connection to the preferred log member, collects batches, submits them in order and confirms them. SQL requests, archival and lease keepalives stay on the original runtime. A new primary checks voting membership before writing. Failure to start the thread or verify membership prevents the primary from opening.

The primary probes the configured etcd endpoints for up to 400 ms. If a member reports that it leads the verified cluster, the primary prefers it for small proposals with a 500 ms RPC timeout. An unsuccessful probe or a failed direct request falls back to the original endpoint pool. The archiver retries discovery at most once every two seconds, outside the foreground commit path. During failover the endpoint pool may replay the same conditional transaction twice within the original RPC budget, after 300 ms without a reply. For slow proposals the primary independently checks the epoch and slot with linearizable reads starting at approximately 40, 150 and 350 ms. Only a matching epoch, sequence, maximum timestamp and digest allow the ordered acknowledgment, subject to the primary’s lease check. An absent slot or a failed read still requires the proposal result or a safe retry.

Adaptive batching targets 32 transactions. While the previous quorum commit is in flight it waits for up to ten collection intervals, capped at 20 ms. This overlaps the preceding commit. If that commit completes earlier, the queue is rechecked immediately. If the previous batch size plus the number of ready requests reaches 24, it allows one more interval, capped at 2 ms. If at least two requests are ready after the previous commit and the batch is below target, the worker compares the arrival rate during the extra wait with the rate between the last dispatch and the start of that wait. It counts at most the remaining slots or the previous batch size, whichever is smaller, and uses actual elapsed time. Each rate ratio is capped at 2 and contributes 25% of the new moving average. Below 0.75 it skips seven eligible waits before sampling again. From 0.75 up to 1 it skips three. For groups below the threshold of 24 the worker drains the queue immediately if at least two requests are ready after waiting for the last commit, or if the last batch had at most one request and the interval has elapsed. Other small groups get up to 400 µs of extra collection time. Timer resolution and scheduling affect the actual delay. Byte limits, tenant limits and acknowledgment order still apply.

The archiver waits 150 ms at low volume or 750 ms after archiving at least 12 batches to reduce small objects. The next scan starts immediately if there is a known backlog or if a nonempty archive took at least 750 ms. This catches arrivals during a slow upload. Each `.wpack` contains up to 240 consecutive segments from one epoch and at most 4 MiB. After upload, each transaction switches up to 60 index entries and removes their pending data, guarded by epoch and key revisions. On interruption, subsequent pages remain available from the quorum log. These intervals do not bound archive lag or recovery time. Promotion, catch-up and coordinator-aware PITR can read committed payloads before archival. Object-only recovery depends on existing checkpoints and contiguous archived history. Losing all log volumes can lose recently acknowledged writes. Older binaries cannot read the pack format.

In etcd full mode, replicas watch the WAL and manifest heads individually. This avoids delivering historical index updates during archival and pruning. Reconnection triggers a sync. With replicated WAL and a poll interval of 50 ms or less, the replica coalesces watch events until the next poll while pushes advance. With longer intervals, an advance can only satisfy one notification. If a poll sees only WAL lag and the stream has made progress, the replica gives it up to 4 ms to reach the observed sequence before falling back to a pull. Periodic polls still check both heads at the configured interval. In configurations that prefer streaming replication, the background poll reads both heads without holding the apply lock. It skips the pull when local progress has caught up. Explicit synchronization still uses the full check. A change to file layout or snapshot pins without a checkpoint advance reuses the active memtable. With replicated WAL enabled, replicas prune large memtables and release old tables on the blocking pool. WAL application remains serialized with the switch and preserves newer versions and tombstones.

In this mode each memtable also has a key filter using at most 128 KiB. Only definite misses bypass the skip list. All possible matches still use the usual MVCC lookup.

The primary uses a blocking thread pool to build SSTs from frozen memtables, reclaim those tables and finish compacted SSTs. Merges yield periodically even on cache hits. After a successful SST upload during flush or compaction, the primary adds the compressed blocks to L1. It verifies and decodes them on first use. Encoded and decoded blocks share the existing `storage.block_cache_bytes` budget. Decoded blocks with 16 to 4,096 entries and an estimated size up to 512 KiB can build an in-memory lookup table on the first cached point read. The budget reserves up to four bytes per entry for its slots. A hit still requires exact key and snapshot checks. Collisions and historical versions fall back to sorted lookup. The table is never serialized into the SST. Cache misses still use persistent storage. Once a compaction is published, the primary evicts cached input blocks using each file’s block index. Readers holding a prior snapshot can still reload the original file. The cache plays no role in commit acknowledgment or recovery.

Startup, promotion and replica catch-up coalesce up to 60 consecutive frames from the same archive into one range read. Sequence and digest checks still apply to each frame.

Reclamation still requires a checkpoint and the configured grace period. Each delete transaction checks the epoch and removes up to 1,024 etcd WAL index keys. Background removal of pruned WAL objects starts groups of up to eight objects at least 500 ms apart. Manual garbage collection bypasses this pacing.

With `RUST_LOG=simpledb_wal_timing=debug`, `wal_raft_leader` identifies the preferred member. The `direct` field of `wal_replicated_txn` indicates a response from the preferred endpoint. A successful linearizable readback sets `reconciled=true`. `wal_archived` includes the sequence range, remaining count at scan time, read and packing time (`read_us`), upload time (`put_us`) and index publication time (`publish_us`). `wal_receivers_gone` reports the number of missing waiters (`dropped`) when persistence completes. Use client records to count successful responses. Inspect the etcd prefix `<prefix>/<cell_id>/replicated/pending/` to check the backlog. To return to default mode from a deployment without `wal_voters`, pause writes, wait for an empty prefix, stop the old primary and disable the option on all nodes. After fencing the old epoch, the new primary drains residual pending data before allowing synchronous object writes. Failure to drain prevents open. Keep binaries with pack support.

#### Dedicated WAL voters

To remove the per-batch etcd transaction from foreground commits, run three `wal-voter` processes for one cell and configure `storage.wal_voters` on all database nodes. This prototype requires HA leases and full coordination with three etcd voters. etcd still elects the primary, allocates writer epochs and holds the index. Put one database, etcd member and voter in each of three independent failure domains.

Run the command below on each voter with an exclusive, persistent directory that supports file locking, sync and atomic rename. Put its address in the server certificate SAN. Use a private network and mutual TLS with a client CA dedicated to trusted database processes in this cell. Merge the JSON fragment into the existing HA and object store settings.

```sh
simpledb wal-voter --listen 0.0.0.0:7273 --directory /data/wal-voter \
  --tls-cert /pki/server.crt --tls-key /pki/server.key --tls-client-ca /pki/client-ca.crt
```

```json
{
  "storage": {
    "replicated_wal": true,
    "local_append_wal": false,
    "wal_upload_concurrency": 1,
    "wal_voters": {
      "endpoints": ["w1:7273", "w2:7273", "w3:7273"],
      "tls": {
        "ca_cert_path": "/pki/server-ca.crt",
        "client_cert_path": "/pki/db.crt",
        "client_key_path": "/pki/db.key"
      }
    }
  }
}
```

Stop older writers and start all three voters before the databases. The first open pins three distinct volume identities in endpoint order. Keep that order. Never clone a volume, substitute a blank directory or reattach a stale snapshot. This prototype has no online membership replacement. Subsequent promotions require durable promises from at least two original volumes. The new primary indexes the contiguous tail of the previous active epoch before opening for writes. Preserve these volumes even after an interrupted promotion.

Small batches go to all three logs in parallel. Each voter syncs to disk before replying. The primary checks its lease and acknowledges a continuous prefix in order after at least two durable copies. At 256 unindexed batches the writer waits for index publication. Batches larger than 64 KiB, control records and writes crossing the archive backlog limit still use synchronous objects. A timed-out or disconnected request can appear after recovery. Reconcile by transaction ID or use idempotent writes.

With adaptive batching and at least two outstanding groups, the primary collects requests until at most one previous group remains outstanding. Reaching 256 transactions, a control item or a deadline can end collection earlier. The budget is ten collection intervals capped at 20 ms. With fewer outstanding groups and fewer than eight transactions in both the current and previous groups, collection lasts at most one interval from the previous dispatch, capped at 2 ms. The first request after an idle period incurs no extra wait. Scheduling can delay processing. Byte and tenant limits still apply.

The dedicated port uses mutual TLS. When both ends negotiate `simpledb-wal/2`, each connection allows up to four outstanding append requests with at most 256 WAL entries in total, each at most 64 KiB. A voter immediately persists the first group. Contiguous frames already waiting can share a sync and one reply for the last durable sequence. Epoch promises always persist separately. On reconnect the primary checks the epoch and volume identity and resends from the last confirmed or indexed prefix. Upgrade existing dedicated voters one at a time before upgrading the databases. If either end supports only the previous protocol, the connection uses one request per reply. The journal format and client HTTP APIs are unchanged.

The primary logs the negotiated `window` in `WAL replication stream`. Voters report `wal_voter_sync` every 256 durable append groups. The cumulative `syncs` count includes `rotations` groups persisted by checkpoint replacement. The `frames`, `entries` and `txns` counters count persisted requests, WAL entries and transaction records since process start, including any replays.

The background publisher processes the confirmed prefix when the durable sequence advances by 120 batches or the roughly 250 ms PITR barrier is due. It uploads a pack in the existing archive format, then publishes final references to etcd in pages. A failed upload, no success within 60 ms or entries beyond the pack limit use the existing pending path. Drains, a full voter queue and takeover recovery can still index payloads in etcd without waiting for that upload.

When the indexed tail spans at least 1,024 sequence numbers from the archive cursor, the publisher temporarily sends payloads and pending references to etcd and leaves uploads to the archiver. Once all pending entries from a scan are archived, the cursor can advance over already archived packs up to the position after the pre-scan indexed tail. Writes 2,048 or more sequence numbers ahead of the cursor still use synchronous object storage.

`voters=true` on `wal_replicated_txn` identifies dedicated voter acknowledgments. `wal_voter_pack` reports upload time and outcome. `published_pack=true` on `wal_voter_index` indicates direct publication of final archive references for that page. To measure backlog, compare `meta/wal/head.max_ts` with the primary durable LSN and inspect `replicated/pending/`. Coordinator-aware PITR waits for an index covering the request or a completed handoff, and fails on timeout. Object-only recovery may omit newly acknowledged writes, particularly after loss of all log volumes.

Multiple index entries can share one etcd revision. Archival replaces the head only if it still points to the exact pending entry at the end of the page. If an older archiver moved the head back to a page boundary, the next primary verifies the contiguous entries from the same creation revision and writer epoch, then restores the tail after obtaining majority promises. Gaps, inconsistent identities or different creation revisions prevent takeover. Preserve the index and head for recovery.

To switch back, pause writes and stop the database processes. Keep the voters running and the `wal_voters` settings intact. Set `replicated_wal` to `false`. Start one compatible primary and verify a successful open, absence of `replicated/active` and an empty `replicated/pending/` prefix. Only then remove `wal_voters` and stop the log processes. Current binaries refuse promotion without the configured voters while an active record exists. Older binaries lack this check. Do not downgrade directly.

#### Partitioned tables in 2.0

All Routers running with `--distributed` must use the same default Cell, placements, catalog and clock configuration. Without etcd, the default Cell persists the catalog, distributed table IDs and clock window through its synchronous WAL. With etcd, Routers watch the catalog and use etcd for TSO election, access leases, snapshot pins and GC. Lease acquisition also checks the cached version. Watches resynchronize on disconnect. During a default Cell outage an existing Router can use a healthy partition when the request needs no data, authentication or replay record from the unavailable Cell. Startup binding checks, DDL and GC can still depend on it. Without etcd, the default Cell coordinates access and snapshot registration.

| Operation | Client behavior |
|---|---|
| Partitioned reads | Use `POST /v1/query`. Preserve the exact decimal value of `X-DB-Global-Ts` and pass it as `X-DB-Min-Global-Ts` for subsequent reads. An unsatisfied minimum returns 503. An expired snapshot returns 409. |
| Local tables and DDL | Local tables use Cell LSNs. Distributed DDL returns `X-DB-Catalog-Version`. Legacy numeric fields remain present. Keep global timestamps and catalog versions out of the local `X-DB-Min-LSN` watermark. |
| Interactive transactions | A `gtx:` session stays on the originating Router. Mixing local and partitioned tables is unsupported. A split or global index change to a referenced table causes a 409. Restart the transaction. Uncommitted sessions do not survive Router exit. |
| Write retries | Supply `Idempotency-Key` for autocommit DML, `/v1/tx/batch` and `/v1/tx/commit`. Retry as the same tenant and principal with identical path, database, transaction ID and request bytes. A replay returns the original commit timestamp and affected counts with `X-Idempotency-Replayed: true`. Reusing a key for another request returns 409. Keep the same key while the outcome is unknown. Distributed decision records currently have no automatic expiry. |
| Unsupported paths | Partitioned tables return 400 on `/v1/query/batch`, `/v1/query/stream`, prepared execution, `UNION ALL` and single-Cell logical dump. Creating a dump session fails if the selected scope contains a visible partitioned table. |

**Commit recovery**  Eligible single-table transactions can still use Async Commit. The normal path can acknowledge after prewrite and clock advancement. Coordinators and lock recovery confirm a durable decision on the primary lock's Cell before finalizing other Cells. An unknown decision leaves secondary locks for recovery. A 503 does not establish rollback.

After a Router restarts, a cross-Cell batch returns a retryable 503 until all required routes are registered. GC retains primary decisions needed for recovery. Reads resolve outstanding secondary locks from committed transactions at the original snapshot. Sustained contention can still return 408.

**Contended batches**  For multi-Cell point writes, the Router first checks the durable decision for a supplied idempotency key. A match returns the original result after payload verification. On a miss or an in-flight decision, the Router queues at the Cell of a deterministically selected row and checks the decision again at a fresh snapshot before writing. Keyed batches commit the decision and data together. Eligible cross-Cell keyed batches can use Async Commit. With Async Commit disabled or strict disaster recovery enabled, they use classic 2PC. Eligible unkeyed Async Commit batches queue only after contention is detected. Each batch queues at just one row. MVCC and the commit protocol still handle conflicts on other rows, Cell restarts and expired or unavailable turns. A conflict can still return 409.

**Replay placement**  New catalogs hash the principal and idempotency key into 4,096 buckets. The first assignment prefers the first write target. The persisted owner remains the same across Routers, repartitioning and conflicting payloads. Separate owner and data Cells require 2PC. Restore an offline owner before retrying. Existing catalogs keep their decisions on the default Cell to prevent duplicate execution after upgrade.

**Access registration**  Standalone local statements forward after a catalog version check. With etcd, bursts of current reads and writes on one Router can share a registration for up to 10 ms. Active requests retain it until completion. Historical snapshots, interactive transactions and copy-phase leases have independent lifetimes.

**Upgrade note**  The internal RPC format changed. Upgrade all Cells first, then switch all Routers together. Update every Router before restoring a large catalog. Startup refuses to adopt legacy partitioned tables without a catalog binding. Verify table names, IDs and placements across all Cells, check for overlapping IDs and migrate any legacy data before enabling the new catalog. This upgrade cannot automatically separate data that was already written under a shared ID.

**Transaction scope and SQL**  Set `X-DB-Distributed-Tx` to `true` or `false` on `POST /v1/tx/begin` to force distributed or local scope. If omitted and the tenant has partitioned tables, the first query or write binds the session. Distributed `repeatable_read` and `strict_snapshot` use the BEGIN timestamp. Each `read_committed` statement takes a fresh snapshot. All three see their own writes. Auto-bound local sessions start their local snapshot at first access. The distributed write set is limited to 200,000 logical keys and 64 MiB of keys and values. A replay record and data on the same Cell share one synchronous WAL commit. Other placements use 2PC.

Use `EXPLAIN DISTRIBUTED` to inspect local and global B-tree equality lookups. Global lookups fetch base rows at the same timestamp and recheck predicates. Earlier snapshots, overlays and partial keys may require scans. Cells perform projections, filters, partial aggregates and local Top-K. Routers merge results and apply global offsets. Partitioned writes reject UPDATE or DELETE with ORDER BY or LIMIT, REPLACE and ON DUPLICATE KEY UPDATE. Drop partitioned tables before DROP DATABASE or SCHEMA. A mixed local and distributed JOIN uses independent current snapshots. Historical mixed JOINs are rejected. Before upgrading, check for duplicates under the new column comparison rules and rebuild affected nonbinary primary keys, placements and indexes.

**Partitioned JOINs**  Cells execute eligible joins locally when both inputs are colocated on the join key. Other equijoins can use broadcasts, batched primary-key lookups or Router hash joins. Cells return the required columns and can evaluate simple comparisons qualified to one input. Right-side WHERE predicates on a LEFT JOIN run after null extension. For Cells with pending transaction writes, the Router merges the writes before applying filters and projections.

In multi-table queries, colocated and broadcast joins without fused aggregation and scans with runtime filters can produce large intermediate results. For a colocated inner join, a Cell estimates the output size from the filtered build row count and both scan ranges. It can request paging before scanning the probe side if the estimate exceeds the remaining query memory. During execution, workers reserve memory for each row against the shared query budget. A failed query reservation or an oversized intermediate row set also triggers paging. If any Cell requests paging, the Router discards all outputs from that attempt, reads the required inputs in pages at the original snapshot and joins them in partitions, spilling to temporary files as needed. The original deadline and memory quota still apply. Timeouts and tenant or node memory errors propagate to the caller.

For a scalar aggregate correlated on a single signed integer column, the Router can send distinct keys from a small in-memory outer join result to all relevant Cells. It merges the partial aggregates before joining them back to the outer rows. Duplicate outer rows survive and missing groups yield NULL. AVG uses the global sum and non-null count.

Within a statement snapshot, the Router can reuse a small joined batch for a correlated aggregate when a unique key preserves complete detail groups. It can also carry an exact SUM from HAVING through subsequent joins. For composite primary keys, filtering the group input by a unique key set before looking up matching rows requires a comparison that excludes missing groups. Eligible inner joins can propagate selective keys and narrow intermediate rows or join and aggregate on colocated Cells. These rewrites are skipped with pending transaction writes.

For paired EXISTS and NOT EXISTS on the same detail table, a Cell can read complete groups in one pass when the leading primary key column determines the partition. It checks all competing members before filtering the target members and preserves the number of qualifying detail rows. Both keys must be non-null signed integers and the outer and anti-join predicates must match. During a rolling upgrade, update all Cells before starting a Router that can send `PeerGroups` tasks.

Long forward scans can read adjacent cold blocks from one SST in a single range request. The prefetch window holds at most eight blocks and each combined request is limited to 512 KiB. A cache hit, a skippable block or the scan boundary ends a range. Each consumed block retains its own CRC check and decompression. Point reads and reverse scans retain single-block reads. Large MVCC lookup batches can resolve up to eight write records concurrently after a single lock check, using the same snapshot and returning results in input key order.

The separate two-table `RouterHashShuffleJoin` builds a hash table on the right and probes it one left page at a time. When the estimated projected right input exceeds 8 MiB, the Router partitions both inputs by join key into 16 buckets in local temporary files and joins one bucket at a time. Allow space in the Router temporary directory. Temporary files are capped at 1 GiB per query and each right bucket at an estimated 64 MiB. Skewed keys can exceed the bucket limit even when other buckets are empty. Output rows and DISTINCT state remain subject to memory limits.

#### Partition operations and global point-in-time restore

Use Router admin credentials for these POST endpoints. Keep archives outside the cluster. Prepare a separate empty destination with the same tenant name and Cell IDs.

| Endpoint | Request and result |
|---|---|
| `/v1/router/distributed/rebalance` | `{"tenant":"default","dry_run":true}` previews candidates per table. Set `dry_run` to `false` to perform at most one move per pass. |
| `/v1/router/distributed/backup` | `{"tenant":"default"}` exports partitioned tables across databases, global indexes and retained committed versions. The response is a binary archive with a SHA-256 checksum. The inclusive restore window is in `X-DB-PITR-From` and `X-DB-PITR-Through`. |
| `/v1/router/distributed/restore` | Send the raw archive and optionally a decimal global timestamp in `X-DB-As-Of-LSN`. Defaults to the end of the window. Existing distributed tables or conflicting local names are rejected. Restore allocates new IDs, rebuilds local indexes and publishes the catalog atomically. |

```sh
curl -fsS -D snapshot.headers -o snapshot.sdb -H "Authorization: Bearer $ROUTER_ADMIN" -H 'Content-Type: application/json' -d '{"tenant":"default"}' "$ROUTER/v1/router/distributed/backup"
curl -fsS -X POST -H "Authorization: Bearer $TARGET_ADMIN" -H 'Content-Type: application/octet-stream' -H "X-DB-As-Of-LSN: $GLOBAL_TS" --upload-file snapshot.sdb "$TARGET_ROUTER/v1/router/distributed/restore"
```

- Set the same `--pitr-retention-secs` on every Router. Zero keeps the existing GC schedule with no guaranteed history window. A restore point must follow the GC floor and the last catalog change. Missing catalog history restricts restore to the end of the archive. Local tables, accounts, replay decisions, topology and open transactions are excluded. Use fresh timestamps after restore.
- Backup takes an exclusive catalog lease to fix the upper bound of the snapshot. This preparation step has a 90-second timeout. The Router then reads history in pages under a shared lease, allowing concurrent reads and writes. Retry the backup if the catalog changes or the snapshot expires during the lease transition. Restore verifies the whole archive and requested timestamp before taking an exclusive lease, loading batches and publishing all tables together. With etcd, the Router stages large catalogs in batches and makes all tables visible in a single catalog version change.
- The Router retains the `SDB2PIT1` format and SHA-256 checksum and can read earlier archives. It handles archives larger than 64 MiB and archives with more than 100 tables. Each individual record and internal RPC must still fit within 64 MiB. For backup and restore, reserve temporary disk space on the Router for at least one full archive per concurrent operation. Allow time for collection, checksumming and transfer when configuring client or proxy timeouts. Import only trusted archives. The checksum detects corruption.
- `--rebalance-interval-secs` defaults to zero. A positive value enables periodic balancing based on encoded row bytes per partition within each table. Each move must reduce load variance across Cells. Explicit partition groups are skipped. Dry runs gather partition byte counts. Split and balance rebuild the entire table and local indexes in pages under a new physical ID. Cells copy unchanged rows locally. Only moving rows pass through the Router. Balance checks the benefit again at the copy snapshot. Only the previous generation is reclaimed after publication. Reads before cutover return 409.

#### Recovery of interrupted distributed DDL

Partitioned CREATE and DROP, global index backfill, split, balance and archive restore share a durable job journal. Staging uses separate physical IDs. The catalog version and PITR boundary commit together before Cells apply schema changes or remove old data.

- While split, rebalance or global index backfill copies data, ordinary nontransactional queries can read the original table. Reads and writes on unrelated tables continue. Writing a migrating table or global index, or accessing it in an interactive transaction, can return 409. The same write restrictions apply to batches and transactions staged before the copy began. Before publishing the catalog, the owner stops admission and waits for outstanding requests. Historical queries and other DDL may need a retry. After a bootstrap Cell restart, recovery may have to wait for the leases of requests admitted during copying to expire.
- A registered job has a 12-second owner lease renewed every 3 seconds. Surviving Routers check every 2 seconds and on admission. With exclusive access, a Router removes unpublished staging data or finishes applying a committed change to every participating Cell. Admission resumes after all Cells acknowledge. Requests before job registration retain their original leases. Unavailable Cells and slow cleanup may extend recovery.
- After a timeout or disconnection, inspect the catalog, partitions and indexes before retrying. If recovery stalls, check etcd quorum and restore connectivity to the original Cell IDs, including the bootstrap Cell. Recovery retries automatically. Do not delete journal entries, leases or physical prefixes. Older interrupted operations without a journal require manual verification.
- Routers select an etcd endpoint that completes a linearizable read. Loss of quorum may return HTTP 503. Reuse the original idempotency key for uncertain DML outcomes. Cell metrics at `/v1/metrics` include `simpledb_dist_pending_locks` and `simpledb_dist_gc_safepoint`. See the [preproduction drills](PREPRODUCTION.md).

### 6.2 Data-Plane Endpoints

| Method & Path | Description |
|---|---|
| `POST /v1/query` | Execute one parameterized statement or a semicolon-separated SQL script and return results in order |
| `POST /v1/query/batch` | 1-RTT pipelined query batch (read-only batches route to Replicas): `{"queries": [{"sql": "...", "params": [...]}]}` |
| `POST /v1/query/stream` | True streaming NDJSON query response (first line = column metadata, subsequent lines = row JSON arrays) |
| `POST /v1/dump/sessions` · `.../scan` · `DELETE /v1/dump/sessions/{id}` | Pinned-snapshot, primary-key/`_rowid` budgeted paginated logical dump sessions: pins a durable LSN via `pin_snapshot`, enforces per-batch memory budgets under the default 64 MiB query quota, and auto-reclaims pins on close or idle TTL expiration (routed to Primary by Router) |
| `POST / GET /v1/prepare` · `DELETE /v1/prepare/{stmt_id}` | Create, list, and deallocate server-side prepared statements (automatically routed to Primary by Router) |
| `POST /v1/execute` | Execute a cached prepared statement by `stmt_id` with bound `params` |
| `GET /v1/auth/oidc/config` · `GET /v1/auth/me` | Public OIDC discovery config for Studio PKCE SSO & authenticated principal / RBAC roles inspection |
| `POST /v1/tx/begin` | Begin interactive transaction: `{"isolation": "repeatable_read", "read_only": false}` → returns `tx_id` |
| `POST /v1/tx/commit` | Commit interactive transaction: `{"tx_id": "..."}` (supports `Idempotency-Key`) |
| `POST /v1/tx/rollback` | Roll back interactive transaction: `{"tx_id": "..."}` |
| `POST /v1/tx/batch` | 1-RTT atomic multi-statement transaction: `{"statements": [{"sql": "...", "params": [...]}]}` (supports `Idempotency-Key`) |
| `GET /v1/health` / `GET /v1/ready` | Node health, `visible_lsn`, and `writer_epoch` (returns `503` when fenced/demoted) |
| `GET /v1/metrics` | Prometheus text exposition metrics |
| `GET /v1/openapi.json` / `GET /v1/docs` | OpenAPI 3.1 specification and interactive API docs |

#### Multiple statements in one request

With distributed routing enabled in 2.0, scripts can use local tables only. The Router rejects scripts containing partitioned table operations before executing the first statement. Submit those statements individually or use `/v1/tx/batch` for supported distributed DML.

Starting with v1.9.3, pass a semicolon-separated string in `sql`. Upgrade database nodes, routers and the client SDK before using this feature. Starting with an empty database, the three `POST /v1/query` calls below create and populate a table, replace an index, then fetch a page and its total count. Semicolons in strings, quoted identifiers and comments stay inside the statement.

```python
from simpledb_sdk import SimpleDbClient

db = SimpleDbClient("http://127.0.0.1:8000")
db.query('''CREATE TABLE test_multi_sql (
    seq INT PRIMARY KEY, scriptSetId VARCHAR(64), KEY SCRIPT_TASK_ID (scriptSetId)
);
INSERT INTO test_multi_sql VALUES (1, 'a;b'), (2, 'b'), (3, 'c');''')
db.query('''ALTER TABLE test_multi_sql DROP INDEX SCRIPT_TASK_ID;
ALTER TABLE test_multi_sql ADD INDEX SCRIPT_SET_ID (scriptSetId);''')
page, count = db.query('''SELECT seq, scriptSetId FROM test_multi_sql ORDER BY seq LIMIT 2 OFFSET 0;
SELECT COUNT('*') AS `totalCount` FROM test_multi_sql;''').results
assert page.rows == [[1, "a;b"], [2, "b"]]
assert count.columns[0]["name"] == "totalCount" and count.rows == [[3]]
```

- Single statements still return top-level `columns` and `rows`. Scripts leave those two arrays empty and return one entry per statement in `results`, including DDL and DML acknowledgements. The top level reports the sum of `rows_affected`, the highest `lsn` and the last non-null `last_insert_id`. Python DB-API cursors advance with `cursor.nextset()`.
- All statements share one parameter array. Each `?` consumes the next positional parameter across the script and `$1` always refers to the first parameter. `USE` changes the database for subsequent statements. A request accepts up to 4096 nonempty statements, shares one timeout and result memory budget, and counts each statement towards the quota.
- Execution stops at the first error. The response preserves the error code and SQLSTATE and includes a one-based `error.statement_index`. In autocommit mode earlier writes remain committed. Retrying the same request with the same `Idempotency-Key` skips writes with saved commit records and reruns reads.
- Each query normally takes its own snapshot. For a consistent page and count, use a repeatable-read transaction. `X-Tx-ID` reuses an existing transaction and DDL still implicitly commits it. Use `/v1/tx/batch` for atomic DML.
- Send transaction control and prepared commands separately. Streaming, preparation and individual batch entries still accept one statement each. Table locks require a shared `X-DB-Session-ID`.

#### `curl` Examples

```bash
# Single idempotent write
curl -sS -X POST http://127.0.0.1:8000/v1/query \
  -H 'Content-Type: application/json' \
  -H 'X-DB-Tenant: default' \
  -H 'Idempotency-Key: order-create-001' \
  -d '{"sql":"INSERT INTO users (name, profile) VALUES (?, ?)","params":["Carol","{\"city\":\"Beijing\"}"]}'

# 1-RTT atomic transfer transaction
curl -sS -X POST http://127.0.0.1:8000/v1/tx/batch \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: transfer-001' \
  -d '{
    "statements": [
      {"sql":"UPDATE accounts SET bal = bal - ? WHERE id = ?","params":[100, 1]},
      {"sql":"UPDATE accounts SET bal = bal + ? WHERE id = ?","params":[100, 2]}
    ]
  }'
```

### 6.3 Admin, Diagnostics & Router Control-Plane Endpoints

Requires `Authorization: Bearer <admin-token>` when `--admin-token` is configured.

#### Multi-Tenant & API Key Management

| Method & Path | Description |
|---|---|
| `GET /v1/admin/tenants` | List all tenants with exact restart-safe storage usage |
| `POST /v1/admin/tenants` | Create a tenant and return its initial API key: `{"slug": "acme", "quota": {...}}` |
| `GET / PATCH / DELETE /v1/admin/tenants/{slug}` | Inspect, update status/quota, or safely delete a tenant (freezes writes & aborts active txns) |
| `POST /v1/admin/tenants/{slug}/keys` | Issue a scoped API key: `{"role": "read_write", "rbac_roles": ["app_dml"], "grants": [...]}` |
| `DELETE /v1/admin/tenants/{slug}/keys/{key_id}` | Revoke an API key |
| `GET / POST /v1/admin/tenants/{slug}/roles` · `DELETE .../roles/{role}` | Manage custom per-tenant DB/table RBAC roles (`select`/`insert`/`update`/`delete`/`ddl`/`admin` separation) |
| `POST /v1/admin/compact` | Trigger manual LSM compaction |

#### Real-Time Diagnostics & Jobs

| Method & Path | Description |
|---|---|
| `GET /v1/admin/diagnostics/slow-queries?limit=100` | Inspect recent slow queries |
| `PATCH /v1/admin/diagnostics/config` | Update slow-query threshold dynamically: `{"slow_query_threshold_ms": 50}` |
| `GET /v1/admin/diagnostics/locks` | Live lock table snapshot |
| `GET /v1/admin/diagnostics/deadlocks` | Recent deadlock cycles |
| `GET /v1/admin/diagnostics/txns` | Active interactive transactions |
| `POST /v1/admin/diagnostics/txns/{tx_id}/kill` | Force-kill a blocking transaction and wake waiters |
| `GET /v1/admin/diagnostics/audit` | Structured security and admin audit log |
| `GET /v1/admin/jobs/indexes` | Online `CREATE INDEX` backfill job status |

#### Router Hot-Reload Topology Control Plane (Target the Router Port)

| Method & Path | Payload & Description |
|---|---|
| `GET /v1/router/topology` | View all cells, Primary/Replica health, and tenant bindings |
| `POST /v1/router/cells` | Register or update a cell: `{"cell_id":"cell-2","primary_url":"http://...","replica_urls":["http://..."]}` |
| `PUT /v1/router/cells/{cell_id}/primary` | Switch cell primary (monotonic `term` guard prevents stale flips): `{"primary_url":"http://...","term":2}` |
| `POST / DELETE /v1/router/cells/{cell_id}/replicas` | Add or remove replicas with zero downtime: `{"url":"http://127.0.0.1:8082"}` |
| `PUT /v1/router/tenants/{slug}/cell` | Atomically rebind a tenant to another cell: `{"cell_id":"cell-2"}` |

---

## 7. CLI Tools, Backup/Restore, PITR & Live Migration

### 7.1 Logical Snapshot Dump & Idempotent Load (`simpledb-cli`)

`simpledb-cli dump` uses server-side pinned-snapshot dump sessions (`/v1/dump/sessions`) for consistent, memory-bounded logical backups:

- **Pinned Durable Snapshot**: Selects a durable LSN on startup (or validates an explicit `--as-of-lsn`, failing immediately if already pruned by compaction) and pins it via `pin_snapshot` until completion or idle timeout (default 60s, configurable via `SIMPLEDB_DUMP_SESSION_IDLE_TTL_SECS`). Table DDLs, row data (`TEXT`, `BLOB`, and off-page `JSON`), persisted `AUTO_INCREMENT` high watermarks, foreign keys, views, and triggers are all read from that exact LSN, unaffected by concurrent writes or compaction.
- **Staged Logical Restore (Cyclic FKs & Sequence Watermarks)**: Emits backups in four stages — FK-free `CREATE TABLE` (preserving PKs, UNIQUE keys, and indexes) → row data (`INSERT`) → `ALTER TABLE ... AUTO_INCREMENT = N` sequence watermarks → deferred `ALTER TABLE ... ADD CONSTRAINT ... FOREIGN KEY ...` → views and triggers (supported in both SQL and JSONL). Self-referencing and cross-table cyclic FKs restore cleanly, large-table FK validation uses column-pruned batched scans under the default 64 MiB quota, and monotonic sync-persisted `AUTO_INCREMENT` watermarks prevent reusing previously deleted IDs.
- **Primary-Key / `_rowid` Budgeted Pagination**: Bounds rows and bytes directly at the storage scan layer and resumes strictly after the last emitted storage key (handling single PK, composite PK, and implicit `_rowid` tables). Per-batch memory budgets cover scanning, decoding, and serialization so large tables export safely under the default 64 MiB query memory quota without raising peak memory; oversized single rows report the exact table name and PK/`_rowid`.
- **Atomic Backup Publication**: Streams output into a hidden temporary file in the same directory, flushes and `sync_all`s after all pages succeed, and atomically `rename`s onto `--output`. Any read failure, pruned snapshot, or disk-full error removes the temp file, releases the server-side pin, preserves any existing backup file, and exits non-zero.

```bash
# Export to SQL (optional --as-of-lsn <LSN> for historical snapshots)
./target/release/simpledb-cli dump \
  --url http://127.0.0.1:8000 \
  --tenant acme \
  --api-key "$SIMPLEDB_API_KEY" \
  --format sql \
  --output backup.sql

# Export to JSONL
./target/release/simpledb-cli dump \
  --url http://127.0.0.1:8000 \
  --format jsonl \
  --output backup.jsonl

# Idempotent batched import (--format auto detects sql or jsonl)
./target/release/simpledb-cli load \
  --url http://127.0.0.1:8000 \
  --tenant acme-restored \
  --api-key "$TARGET_API_KEY" \
  --input backup.sql \
  --batch-size 100
```

### 7.2 Offline Point-in-Time Recovery (`simpledb pitr`)

Non-destructively restores a cluster to a fresh target storage URI by exact LSN or RFC 3339 timestamp (supports both etcd-coordinated and offline S3-only recovery):

```bash
# Restore by RFC 3339 timestamp
./target/release/simpledb pitr \
  --source s3://my-bucket/cell-1 \
  --target s3://my-bucket/cell-1-restored \
  --cell-id cell-1 \
  --to-time 2026-12-07T10:30:00Z

# Restore by LSN (add --coord-backend etcd --etcd-endpoints ... when using etcd)
./target/release/simpledb pitr \
  --source file:///tmp/simpledb-cluster \
  --target file:///tmp/simpledb-restored \
  --to-lsn 1250
```

### 7.3 Online Tenant Snapshot Clone (`POST /v1/admin/pitr/clone`)

Clone a tenant at any retained historical `as_of_lsn` into a new tenant inside a running cluster (pins the snapshot against GC and returns a fresh API key):

```bash
curl -sS -X POST http://127.0.0.1:8080/v1/admin/pitr/clone \
  -H 'Authorization: Bearer my-secret-admin-token' \
  -H 'Content-Type: application/json' \
  -d '{"source_tenant":"acme","target_tenant":"acme-staging","as_of_lsn":1200}'
```

### 7.4 Live Multi-Cell Tenant Migration (`POST /v1/admin/migrations`)

Copies a tenant snapshot + tombstone-preserving deltas to a target cell, briefly freezes source writes during final cutover, atomically updates Router bindings, and rolls back automatically on failure:

```bash
# Start live migration
curl -sS -X POST http://127.0.0.1:8080/v1/admin/migrations \
  -H 'Authorization: Bearer my-secret-admin-token' \
  -H 'Content-Type: application/json' \
  -d '{
    "tenant_slug": "acme",
    "target_cell_id": "cell-2",
    "target_primary_url": "http://127.0.0.1:9080",
    "router_url": "http://127.0.0.1:8000",
    "target_admin_token": "target-admin-token",
    "router_admin_token": "my-secret-admin-token"
  }'

# Check migration job status
curl -sS http://127.0.0.1:8080/v1/admin/migrations/<job_id> \
  -H 'Authorization: Bearer my-secret-admin-token'
```

---

## 8. Multi-Language SDKs & ORM Adapters

Every official SDK has **zero third-party runtime dependencies** and includes automatic session-level `X-DB-Min-LSN` RYW tracking, UUID v4 `Idempotency-Key` retries, interactive transactions + `SAVEPOINT`, streaming queries, and native TLS/mTLS.

### 8.1 Rust SDK (`crates/simpledb-sdk`)

```rust
use simpledb_common::Datum;
use simpledb_sdk::{SimpleDbClient, TxOptions};

let db = SimpleDbClient::builder("http://127.0.0.1:8000")
    .tenant("acme")
    .api_key("smdb_rw_...")
    .build()?;

db.query("INSERT INTO orders (id, amount) VALUES (?, ?)", &[Datum::Int64(1), Datum::Int64(500)]).await?;
// Automatically sends X-DB-Min-LSN for causal RYW reads on Replicas
let res = db.query("SELECT * FROM orders WHERE id = ?", &[Datum::Int64(1)]).await?;

// Closure transaction with automatic retry on deadlocks/conflicts & RAII rollback on Drop
db.transaction(TxOptions::default(), |tx| async move {
    tx.query("UPDATE accounts SET bal = bal - ? WHERE id = ?", &[Datum::Int64(100), Datum::Int64(1)]).await?;
    tx.query("UPDATE accounts SET bal = bal + ? WHERE id = ?", &[Datum::Int64(100), Datum::Int64(2)]).await?;
    Ok(())
}).await?;
```

### 8.2 TypeScript / Edge SDK + Drizzle / Prisma (`sdks/typescript`)

Works out of the box in Node 22/24+, Deno, Bun, and Cloudflare Workers:

```ts
import { SimpleDbClient } from "@simpledb/sdk";

const db = new SimpleDbClient({
  url: "https://127.0.0.1:8000",
  tenant: "acme",
  apiKey: process.env.SIMPLEDB_API_KEY,
});

await db.query("INSERT INTO orders (id, amount) VALUES (?, ?)", [1, 500]);
const res = await db.query("SELECT * FROM orders WHERE id = ?", [1]);

await db.withTransaction(async (tx) => {
  await tx.query("UPDATE accounts SET bal = bal - ? WHERE id = ?", [100, 1]);
  await tx.query("UPDATE accounts SET bal = bal + ? WHERE id = ?", [100, 2]);
});
```

- **Drizzle Adapter**: [`sdks/typescript/src/adapters/drizzle.ts`](../sdks/typescript/src/adapters/drizzle.ts)
- **Prisma DriverAdapter**: [`sdks/typescript/src/adapters/prisma.ts`](../sdks/typescript/src/adapters/prisma.ts)

### 8.3 Python SDK + DB-API 2.0 / SQLAlchemy (`sdks/python`)

Pure Python 3.9+ standard library:

```python
from simpledb_sdk import SimpleDbClient

db = SimpleDbClient(
    "https://127.0.0.1:8000",
    tenant="acme",
    api_key="smdb_rw_...",
    tls_ca_file="/etc/simpledb/ca.crt",
)

db.query("INSERT INTO orders (id, amount) VALUES (?, ?)", [1, 500])
res = db.query("SELECT * FROM orders WHERE id = ?", [1])

with db.transaction() as tx:
    tx.query("UPDATE accounts SET bal = bal - ? WHERE id = ?", [100, 1])
    tx.query("UPDATE accounts SET bal = bal + ? WHERE id = ?", [100, 2])
```

- **PEP 249 DB-API 2.0**: [`sdks/python/simpledb_sdk/dbapi.py`](../sdks/python/simpledb_sdk/dbapi.py)
- **SQLAlchemy Dialect**: [`sdks/python/simpledb_sdk/sqlalchemy_dialect.py`](../sdks/python/simpledb_sdk/sqlalchemy_dialect.py)

After installing the Python SDK and SQLAlchemy 2.x, use `create_engine("simpledb+http://127.0.0.1:8000/default", pool_pre_ping=True)`. Each physical connection owns one SQL session. Explicitly release named locks before returning the connection to the pool.

### 8.4 Go SDK (`sdks/go`)

```go
client, err := simpledb.NewClient(simpledb.Config{
    URL:            "https://127.0.0.1:8000",
    Tenant:         "acme",
    APIKey:         "smdb_rw_...",
    CACertPath:     "/etc/simpledb/ca.crt",
    ClientCertPath: "/etc/simpledb/client.crt",
    ClientKeyPath:  "/etc/simpledb/client.key",
})
res, err := client.Query(ctx, "SELECT * FROM users WHERE id = ?", []any{1}, nil)
```

### 8.5 Java SDK (`sdks/java`, JDK 17+)

```bash
cd sdks/java
javac -d build src/main/java/io/simpledb/sdk/*.java src/test/java/io/simpledb/sdk/*.java
SIMPLEDB_URL=http://127.0.0.1:8000 java -cp build io.simpledb.sdk.SimpleDbClientTest
```

---

## 9. Observability, Security, Benchmarking & Troubleshooting

### 9.1 External Audit Sinks & OpenTelemetry Distributed Tracing

Enable concurrent non-blocking audit log shipping (S3 JSONL, HMAC-SHA256 Webhook, OTLP `/v1/logs`) and OTLP `/v1/traces` (`router` also supports `--otlp-traces-endpoint`):

```bash
./target/release/simpledb primary \
  --listen 127.0.0.1:8080 \
  --storage s3://my-bucket/cell-1 \
  --slow-query-ms 50 \
  --audit-storage s3://my-bucket/audit-logs \
  --audit-webhook https://siem.example.com/hook \
  --audit-webhook-secret my-hmac-secret \
  --otlp-logs-endpoint http://127.0.0.1:4318/v1/logs \
  --otlp-traces-endpoint http://127.0.0.1:4318/v1/traces
```

- Webhook deliveries include an RFC 2104 HMAC-SHA256 signature in `X-SimpleDB-Signature`.
- Incoming W3C `traceparent` headers propagate across Router → Primary/Replica spans and return `X-DB-Trace-Id`.

### 9.2 Prometheus Metrics

#### Shared object and coordinator timing

In etcd full mode, promotion, replica catch-up and recovery page through WAL and manifest indexes at a pinned etcd revision. A temporarily unavailable endpoint triggers bounded retries of the same page. If etcd has compacted the revision, the reader restarts the scan once.

In etcd full mode, `storage.wal_upload_concurrency` defaults to 1. Values from 2 to 4 cap concurrent PUTs and let later WAL uploads progress while an earlier index transaction waits for etcd. Indexes commit in sequence before the durable watermark advances and synchronous waiters receive confirmation. Control requests wait for preceding batches. With adaptive batching and parallel uploads, if two or more batches are outstanding, a new batch can wait up to two collection intervals (at most 5 ms) for the previous batch to persist before draining ready requests. Replicas with parallel uploads configured allow 4 ms for pushed WAL to arrive after a watch notification. Polling still reconciles missed events.

Background GC runs separately from memtable flushes. In etcd full mode, each WAL sweep lists the object directory once. The minimum interval after a sweep follows `gc_grace_period_secs`, clamped to 30–300 seconds for scheduling only. Object retention still uses the configured grace period. Manual GC scans immediately. GC retains unindexed current-epoch tail objects until the index covers their sequence or the epoch ends. The etcd full index identifies published batches in the active tail. Use a verified committed LSN for object-only offline PITR of this tail.

When the backend supports batch deletes, GC removes up to 64 old WAL objects per request after successful index pruning. Failed groups fall back to individual deletes. With `simpledb_wal_timing=debug`, the events `gc_wal_list`, `gc_wal_delete` and `gc_cycle` report elapsed milliseconds for WAL enumeration, deletion and the entire background cycle.

Enable `simpledb_lease_timing=debug` to log renewal scheduling delay, remaining budget, RPC duration and outcome (`lease_renewal`), as well as the etcd keepalive latency and returned TTL (`lease_keepalive`). With the default 3-second TTL, the etcd primary schedules leader renewals every 250 ms and sets the keepalive interval to at most 300 ms. The earlier of the two safety deadlines remains binding. A late keepalive response cannot extend an expired deadline.

If a keepalive is still pending after 350 ms, the client also opens a new stream. The first valid reply wins. Opening a stream verifies a positive TTL and a matching lease ID without exposing the TTL value. The keeper credits only a one-second lower bound and asks for the exact TTL after 50 ms. If a leader renewal takes longer than 350 ms, keep the original request pending while retrying (`lease_retry`) within the same safety deadline. At most two requests are outstanding at the client. The first transaction result wins. A retry never moves the fence and the new deadline is measured from the original send time. Each update checks ownership, term and the previous lease, preventing a late request from rolling back the sequence. Loss of quorum still fences the node at the original deadline.

An etcd-leased primary checks both the keepalive and leader renewal deadlines before submitting WAL and after persistence returns. Storage reads the live monotonic deadlines for the bound lease directly. Stopping, revoking or replacing its keeper permanently invalidates the old binding. This includes timestamp markers for streamed transactions and the final manifest update for tenant deletion. A late response cannot acknowledge the write or revive the primary even if its timer ran late. An in-flight request can still commit on the quorum. After a timeout or fencing error, reconcile by business ID or use idempotent retries.

Set `RUST_LOG=simpledb_wal_timing=debug` to correlate ordinary synchronous batches by `wal_seq`. Durations are in microseconds and cover collection, oldest admission to ordering, encoding, memtable apply, persistence worker queueing, object PUT, etcd index transaction, and server notification. Collection overlaps admission to ordering. PUT and index timings are part of persistence time. Retries emit additional attempt events. Measure client round-trip time at the client.

Scrape `GET /v1/metrics` on any node. Key metrics include:
- `simpledb_tenant_queries_total`, `simpledb_tenant_writes_total`, `simpledb_tenant_rate_limited_total`, `simpledb_tenant_approx_storage_bytes`, `simpledb_tenant_memory_bytes_in_use`
- `simpledb_slow_queries_total`, `simpledb_deadlocks_total`, `simpledb_held_locks`, `simpledb_auth_failures_total`
- `simpledb_visible_lsn`, `simpledb_writer_epoch`, `simpledb_active_txns`
- `simpledb_block_cache_hits_l1_total`, `simpledb_block_cache_hits_l2_total`, `simpledb_block_cache_misses_total`
- `simpledb_audit_exported_total`, `simpledb_audit_dropped_total`

### 9.3 Multi-Cloud Object Storage, QoS Governance & Fine-Grained RBAC / OIDC SSO (v1.3)

#### 1. Native Multi-Cloud Object Storage URIs (Apache OpenDAL 0.59)
In addition to `memory://`, `file:///path`, and `s3://bucket/prefix`, v1.3.0 natively supports:
- **Google Cloud Storage**: `gs://my-bucket/cell-1` (`GOOGLE_APPLICATION_CREDENTIALS`, `GCS_ENDPOINT`, or `?credential_path=...`)
- **Azure Blob Storage**: `azblob://my-container/cell-1` (`AZURE_STORAGE_ACCOUNT_NAME`, `AZURE_STORAGE_ACCOUNT_KEY`, `AZURE_STORAGE_SAS_TOKEN`)
- **Alibaba Cloud OSS**: `oss://my-bucket/cell-1?endpoint=https://oss-cn-hangzhou.aliyuncs.com` (`OSS_ACCESS_KEY_ID`, `OSS_ACCESS_KEY_SECRET`)
- **Cloudflare R2**: `r2://my-bucket/cell-1?account_id=<id>` (`CLOUDFLARE_ACCOUNT_ID`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`)

#### 2. Multi-Tenant QoS & Compaction I/O Throttling
- **Memory & Timeout Quotas**: Configure `max_query_memory_bytes` (default 64 MiB), `max_tenant_memory_bytes` (default 256 MiB), and `max_query_timeout_ms` (default 30s) in `TenantQuota` to isolate tenants from runaway queries.
- **Compaction I/O Rate Limit**: Pass `--compaction-io-limit-bps 67108864` (or `SIMPLEDB_COMPACTION_IO_LIMIT_BPS` / `storage.compaction_io_limit_bytes_per_sec`) to throttle background compaction I/O and protect online P99 latency.

#### 3. Fine-Grained DB/Table RBAC & OIDC/JWT SSO
- Enable `oidc` in `simpledb.json` (supports `HS256`, `RS256`, and `ES256` with automatic OIDC Discovery & JWKS caching).
- Define custom roles with `POST /v1/admin/tenants/{slug}/roles` separating read-only (`select`), DML (`select`/`insert`/`update`/`delete`), and DDL (`ddl`) privileges per database/table wildcard pattern; bind them to API keys or map them from JWT `roles` claims.
- Open **SimpleDB Studio (`/ui`)** Connection Settings to switch between **API Key** and **OIDC SSO / JWT** authentication with built-in Web Crypto PKCE S256 login.

### 9.4 Built-In Benchmarks

#### 1. In-Process Engine Micro-Benchmark (Point SELECT, L1 SST, JSON Inverted, Async UPDATE, Window, FK, JSON Schema, Spill-to-Disk, Uncorrelated IN)

```bash
./target/release/simpledb bench-inproc --rows 500 --iters 50000
```

#### 2. End-to-End HTTP Cluster Benchmark (`point-read`, `point-write`, `oltp-rw`, `oltp-batch`, `bank-transfer`, `json-oltp`)

```bash
# Mixed 80/20 OLTP read/write workload (32 concurrent workers, 10s)
./target/release/simpledb-cli bench \
  --url http://127.0.0.1:8000 \
  --workload oltp-rw \
  --concurrency 32 \
  --duration-secs 10 \
  --durability sync

# Pipelined batch read benchmark (100 ops per HTTP RTT)
./target/release/simpledb-cli bench \
  --url http://127.0.0.1:8000 \
  --workload oltp-batch \
  --concurrency 32 \
  --duration-secs 10 \
  --batch-size 100
```

### 9.5 Troubleshooting FAQ

| Symptom | Resolution |
|---|---|
| `Could not find protoc` during `cargo build` | Install `protobuf` (`brew install protobuf` on macOS, `apt install protobuf-compiler` on Debian/Ubuntu) or set `PROTOC=/path/to/protoc`. |
| Writes return `503 WriterFenced` / `/v1/health` returns `503` | The node lost its HA lease or was fenced by a newer `term`/`writer_epoch`. Check `GET /v1/router/topology` and route writes to the newly promoted Primary. |
| `401 Unauthorized` with `--auth-enabled` | Create a tenant via `POST /v1/admin/tenants` to obtain a tenant API key (`Authorization: Bearer <key>`), and use `--admin-token` for `/v1/admin/*` and `/v1/router/*`. |
| `503` with `X-DB-Read-Preference: replica` | No healthy replica has caught up to `X-DB-Min-LSN`. Use the default `auto` preference to fall back to Primary safely, or inspect replica health/lag. |

---

## 10. Distributed Partitioning, Cross-Shard 2PC & Global SQL (v2.0)

SimpleDB v2.0 preserves full zero-migration compatibility for single-cell unpartitioned tables while adding native multi-cell horizontal table partitioning, cross-shard Percolator 2PC / 1-RTT Async Commit transactions, and transparent global SQL via **`simpledb router --distributed`** and **`simpledb-tso`**.

### 10.1 Launching a Multi-Cell Distributed Cluster

1. Start three independent Cell primaries (in production, pair with etcd v3 coordination and auto-promoting replicas):

```bash
for i in 1 2 3; do
  ./target/release/simpledb primary \
    --listen 127.0.0.1:$((8080 + i)) \
    --cell-id cell-$i \
    --storage file:///tmp/smdb-dist/cell-$i \
    --admin-token dist-secret &
done
```

2. Start a stateless distributed Router (optionally enabling `--async-commit`, `--rebalance-interval-secs`, `--pitr-retention-secs`, or an external `--tso-endpoint`):

```bash
./target/release/simpledb router \
  --listen 127.0.0.1:8000 \
  --cell-id cell-1 \
  --primary http://127.0.0.1:8081 \
  --admin-token dist-secret \
  --distributed \
  --async-commit \
  --pitr-retention-secs 300
```

3. Register the remaining Cells dynamically without restart:

```bash
curl -s -X POST http://127.0.0.1:8000/v1/router/cells \
  -H 'Authorization: Bearer dist-secret' -H 'Content-Type: application/json' \
  -d '{"cell_id":"cell-2","primary_url":"http://127.0.0.1:8082","replica_urls":[]}'

curl -s -X POST http://127.0.0.1:8000/v1/router/cells \
  -H 'Authorization: Bearer dist-secret' -H 'Content-Type: application/json' \
  -d '{"cell_id":"cell-3","primary_url":"http://127.0.0.1:8083","replica_urls":[]}'
```

> For production HA, pair with a 3-node etcd v3 cluster (`--coord-backend etcd --etcd-endpoints ...`) and 2+ stateless Routers, or run a dedicated `simpledb tso` oracle. See [`docs/PREPRODUCTION.md`](PREPRODUCTION.md) for the multi-process chaos and fault-injection drill guide.

### 10.2 Partitioned Table DDL, Online Splits & Global Unique Indexes

```sql
-- 1. Create HASH or RANGE partitioned tables (supports PARTITION GROUP colocation)
CREATE TABLE accounts (
  id BIGINT PRIMARY KEY,
  email VARCHAR(128) NOT NULL,
  balance BIGINT NOT NULL
) PARTITION BY HASH(id) PARTITIONS 12;

CREATE TABLE orders (
  id BIGINT PRIMARY KEY,
  region VARCHAR(32) NOT NULL,
  amount DECIMAL(18, 2) NOT NULL
) PARTITION BY RANGE(id) (
  PARTITION p0 VALUES LESS THAN (1000000),
  PARTITION p1 VALUES LESS THAN MAXVALUE
);

-- 2. Create a global unique secondary index (online backfill + atomic 2PC maintenance)
CREATE GLOBAL UNIQUE INDEX uq_accounts_email ON accounts (email);

-- 3. Inspect partition placement & distributed execution plans
SHOW PARTITIONS FROM accounts;
EXPLAIN DISTRIBUTED SELECT region, COUNT(*), SUM(amount) FROM orders GROUP BY region ORDER BY SUM(amount) DESC LIMIT 10;

-- 4. Online partition split across Cells (generation-based migration with zero-copy clipped SSTs)
ALTER TABLE orders SPLIT PARTITION p0 AT (500000)
  INTO (PARTITION p0_left, PARTITION p0_right ON CELL 'cell-3');
```

### 10.3 Cross-Shard 2PC / Async Commit & Transparent Global SQL

Use `EXPLAIN DISTRIBUTED` to inspect multi-table plans. For comma-separated inner joins, the planner can extract column equalities from WHERE and choose a join order. It can group a correlated scalar `MIN`, `AVG` or `SUM` by its equality keys and left join the result. Correlated `EXISTS` and `NOT EXISTS` also support `<>` comparisons between inner and outer columns alongside equality keys.

The general relational plan reads batches of filtered, projected rows from Cells. Allow space in the Router's local temporary directory for join and aggregation data. Each partitioned execution context limits temporary files to 1 GiB in total. A skewed partition or a large final sort can still exceed the query memory quota.

- **Atomic Batch Transactions (`/v1/tx/batch`)**: Single-cell batches take the **1PC fast path**; multi-cell batches execute **1-RTT Async Commit** or **classic 2PC** with cross-router `Idempotency-Key` replay and automatic orphan lock TTL recovery.
- **Interactive Global Transactions (`POST /v1/tx/begin` → `gtx:`)**: Supports `repeatable_read`, `strict_snapshot`, and `read_committed` (multi-statement `READ COMMITTED` tracks the earliest per-key `conflict_ts` to eliminate spurious cross-key conflicts while still detecting same-key lost updates).
- **Causal Distributed Replica Reads**: Write responses return `X-DB-Global-Ts`; subsequent reads with `X-DB-Min-LSN` and `X-DB-Read-Preference: replica|replica_prefer` serve directly from replicas once `SafeTs` advances.
- **Rebalancing & Global Distributed PITR**:
  - Preview or run partition moves: `POST /v1/router/distributed/rebalance` (`{"tenant":"default","dry_run":true|false}`);
  - Archive and point-in-time restore across all participating Cells: `POST /v1/router/distributed/backup` and `POST /v1/router/distributed/restore` (with `X-DB-As-Of-LSN`).
