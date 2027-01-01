# SimpleDB User Guide

[中文版](USER_GUIDE.md) | **English**

> **SimpleDB** is a cloud-native, multi-tenant OLTP SQL and JSONB database written in Rust (Edition 2024) with **zero external coordinators (no etcd)**. One unified binary supports both **Single-Node (`standalone` / `primary`)** and **Native Multi-Raft Distributed (`server` / `cluster`)** deployments. It uses object storage (S3, GCS, Azure Blob, OSS, R2, local filesystem, or in-memory via Apache OpenDAL) as its durable storage and disaster-recovery layer, and natively supports horizontal table partitioning (`HASH` / `KEY` / `RANGE` / `RANGE COLUMNS` / `LIST`), cross-shard Percolator 2PC & Async Commit ACID transactions, distributed row locking, partition co-located `LOCAL` secondary indexes, transparent distributed SQL, JSONB inverted indexes, PITR, and zero-dependency multi-language SDKs.

---

## Table of Contents

1. [Architecture & Core Concepts](#1-architecture--core-concepts)
2. [Prerequisites & Building from Source](#2-prerequisites--building-from-source)
3. [Quick Start (30-Second Local Server)](#3-quick-start-30-second-local-server)
4. [Single-Node & Multi-Raft Deployment (TLS / mTLS / Kubernetes)](#4-single-node--multi-raft-deployment-tls--mtls--kubernetes)
5. [SQL Capabilities & Advanced Features](#5-sql-capabilities--advanced-features)
6. [HTTP/JSON Protocol & API Reference](#6-httpjson-protocol--api-reference)
7. [CLI Tools, Backup/Restore, PITR & Multi-Raft DR](#7-cli-tools-backuprestore-pitr--multi-raft-dr)
8. [Multi-Language SDKs & ORM Adapters](#8-multi-language-sdks--orm-adapters)
9. [Observability, Security, Benchmarking & Troubleshooting](#9-observability-security-benchmarking--troubleshooting)
10. [Multi-Raft Distributed Partitioning, Cross-Shard 2PC & Global SQL](#10-multi-raft-distributed-partitioning-cross-shard-2pc--global-sql)
11. [SimpleDB Studio (Console UI)](#11-simpledb-studio)

---

## 1. Architecture & Core Concepts

SimpleDB ships one unified `simpledb` binary supporting two deployment modes with zero external coordinator dependencies:

```mermaid
flowchart LR
    Client["App / SDK / simpledb-cli / Studio"] -->|HTTP/2 + TLS/mTLS| Single["Single-Node Mode\nsimpledb standalone / primary\nSQL · MVCC · LSM"]
    Client -->|HTTP/2 + TLS/mTLS| Raft["Native Multi-Raft Cluster\nsimpledb server × N\nMeta Raft + Data Raft + 2PC"]
    Single -->|WAL / SST v4.1 PAX / Manifest| S3["Object Storage / LocalFS\n(S3 / GCS / Azure / OSS / R2 / file:// / memory://)"]
    Raft -->|SST v4.1 PAX / S3 Recovery Root & Archives| S3
```

### Node Roles

| Command / Component | Responsibility |
|---|---|
| **`simpledb standalone`** | All-in-one single-node server directly over `memory://`, `file://`, or cloud object storage with full SQL, MVCC transactions, RBAC/OIDC, and embedded Studio UI (`/ui`). |
| **`simpledb primary`** | Production single-node server with full `--config simpledb.json` support, L2 NVMe/disk block cache, external audit sinks, OTel tracing, and TLS/mTLS. |
| **`simpledb server`** | Native Multi-Raft fused node running SQL execution, distributed query planning, Percolator 2PC coordination, the Meta Raft group (catalog, TSO, placement, GC floor, membership), and Data Raft groups (local Raft Engine WAL + S3 backup). |
| **`simpledb cluster`** | Multi-Raft operational CLI covering spec validation (`validate-native`), live cluster inspection (`native-status`), membership management (`membership`), MVCC GC (`gc-native`), archive inspection (`inspect-archive`), retirement (`retire-native`), and full S3 cluster restore (`restore-native`). |
| **`simpledb-mysql-proxy` / `simpledb mysql-proxy`** | Stateless MySQL wire-protocol v10 proxy reporting unified version `8.4.4-SimpleDB-...`, supporting standard `mysql` CLI, `mysqldump --single-transaction` & drivers, AST/Binder `COM_STMT_PREPARE` column metadata & RBAC/table validation, `COM_STMT_FETCH` server-side cursors, `COM_CHANGE_USER`, atomic streaming `LOAD DATA LOCAL INFILE` (`SET`/`@var`/`PARTITION`), 64 MiB `SDQ1` binary uploads with `SDB3`/`SDM2` binary responses, enriched `ColumnDefinition41`, `caching_sha2_password`/TLS/RSA-OAEP, Native Multi-Raft `/v1/identity` generation pinning (`--require-native`), and `/health`/`/ready`/`/metrics` admin endpoints. |
| **`simpledb pitr` / `wal-export`** | Offline streaming point-in-time recovery (by LSN or RFC 3339 timestamp) and local append-WAL export for single-node volumes. |

### Storage URI Schemes (`--storage`)

| URI Format | Description | Environment Variables |
|---|---|---|
| `memory://` | In-memory storage (development & micro-benchmarks) | None |
| `file:///path/to/dir` | Local object storage requiring file and directory `fsync`. If the parent directory fails to sync after an atomic write, the operation returns a storage error even if the file is visible. | None |
| `s3://bucket/prefix` | AWS S3 or S3-compatible object storage (MinIO / R2) | `AWS_REGION` (default `us-east-1`), `AWS_ENDPOINT_URL`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `S3_VIRTUAL_HOST_STYLE=1` |
| `gs://bucket/prefix` (or `gcs://`) | Google Cloud Storage | `GOOGLE_APPLICATION_CREDENTIALS`, `GCS_CREDENTIAL_PATH`, `GCS_ENDPOINT`, `STORAGE_EMULATOR_HOST` |
| `azblob://container/prefix` | Azure Blob Storage | `AZURE_STORAGE_ACCOUNT_NAME`, `AZURE_STORAGE_ACCOUNT_KEY`, `AZURE_STORAGE_SAS_TOKEN`, `AZURE_STORAGE_ENDPOINT` |
| `oss://bucket/prefix` | Alibaba Cloud OSS | `OSS_ENDPOINT`, `OSS_ACCESS_KEY_ID`, `OSS_ACCESS_KEY_SECRET`, `OSS_SECURITY_TOKEN` |
| `r2://bucket/prefix` | Cloudflare R2 | `CLOUDFLARE_ACCOUNT_ID` (or `R2_ACCOUNT_ID`), `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`, `R2_ENDPOINT` |

---

## 2. Prerequisites & Building from Source

### Requirements

- **Rust toolchain** supporting Rust Edition 2024 (`rustc >= 1.85`, latest stable recommended).
- **Build tools**: `protobuf-compiler`, `libprotobuf-dev`, `cmake`, and a standard C toolchain (required to compile `raft-proto` and `aws-lc-rs`). **Zero external runtime coordinators (no etcd)** are required.

### Build Release Binaries

```bash
git clone https://github.com/SamuelSupe/simpledb.git
cd simpledb

# Build unified server (simpledb), interactive CLI (simpledb-cli), and MySQL wire-protocol proxy (simpledb-mysql-proxy)
cargo build --release --locked --bin simpledb --bin simpledb-cli --bin simpledb-mysql-proxy

# Inspect compiled binaries
ls -lh target/release/simpledb target/release/simpledb-cli target/release/simpledb-mysql-proxy
```

---

## 3. Quick Start (30-Second Local Server)

### Step 1: Launch a Single-Node Server (`standalone`)

```bash
./target/release/simpledb standalone \
  --listen 127.0.0.1:8000 \
  --storage file:///tmp/simpledb-demo
```

This starts a single-node server listening on `127.0.0.1:8000` with embedded SimpleDB Studio (`http://127.0.0.1:8000/ui`) and OpenAPI 3.1 docs (`http://127.0.0.1:8000/v1/docs`). Use `--storage memory://` for an ephemeral in-memory instance.

To try SQL in a browser, follow the [Studio console guide](#11-simpledb-studio) and run a query in a new tab without creating any tables. For the command line, continue to the next step.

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

-- Automatically sends X-DB-Min-LSN for causal Read-Your-Writes consistency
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

## 4. Single-Node & Multi-Raft Deployment (TLS / mTLS / Kubernetes)

### 4.1 Production Single-Node Deployment (`simpledb primary`)

```bash
./target/release/simpledb primary \
  --listen 127.0.0.1:8080 \
  --cell-id node-1 \
  --storage file:///var/lib/simpledb/data \
  --cache-dir /var/cache/simpledb/l2 \
  --group-commit-ms 5 \
  --auth-enabled \
  --admin-token my-secret-admin-token
```

> **Using S3**: Replace `--storage` with `s3://my-bucket/simpledb/node-1` and export `AWS_REGION`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` (plus `AWS_ENDPOINT_URL` for MinIO/R2). You can also load a complete JSON config via `--config simpledb.json` and override individual fields with CLI flags.

### 4.2 Native Multi-Raft Distributed Cluster (1 / 3 / 5 Voters)

High availability and horizontal scaling are provided natively by Multi-Raft clusters (configurable **1, 3, or 5** persistent voters per Meta and Data group, defaulting to 3 voters, zero external etcd):

```bash
# 1. Generate or validate the cluster specification offline (--voters supports 1, 3, or 5; see deploy/native/cluster.example.json)
./target/release/simpledb cluster init-native --voters 3 --streams 3 --dr-root s3://my-bucket/native --output /etc/simpledb/cluster.json
./target/release/simpledb cluster validate-native --file /etc/simpledb/cluster.json --voters 3

# 2. Generate a random 32-byte internal peer HMAC key
head -c 32 /dev/urandom > /etc/simpledb/peer.key

# 3. Bootstrap each node with its private durable volume (--bootstrap on first bring-up only)
./target/release/simpledb server \
  --file /etc/simpledb/cluster.json \
  --node-id 1 \
  --store /var/lib/simpledb/node-1 \
  --peer-key /etc/simpledb/peer.key \
  --bootstrap

# 4. Inspect live Raft terms, leaders, applied indices, and S3 protection watermarks
./target/release/simpledb cluster native-status \
  --file /etc/simpledb/cluster.json \
  --node-id 1 \
  --peer-key /etc/simpledb/peer.key
```

Multi-Raft clusters support two S3 disaster-recovery modes (`dr.mode` in the cluster spec):
- **`balanced`** (default): acknowledges writes after Raft majority persistence and archives asynchronously to S3;
- **`strict`**: waits for S3 recovery-root durability before acknowledging writes, guaranteeing RPO=0 even on total local-volume loss.

See [NATIVE_CLUSTER.md](NATIVE_CLUSTER.md) for full Multi-Raft bootstrap, recovery boundaries, membership changes, and S3 rebuild procedures.

### 4.3 TLS 1.3 & Mutual TLS (mTLS)

Both single-node and Multi-Raft servers natively support `rustls` TLS 1.3 and mutual client certificate verification:

- **Single-node SQL listener flags** (`standalone`, `primary`):
  - `--tls-cert /path/to/server.crt`
  - `--tls-key /path/to/server.key`
  - `--tls-client-ca /path/to/ca.crt` (enforces client certificate verification when set)
- **Multi-Raft node TLS configs** (`server`, `cluster`):
  - `--sql-tls /run/secrets/sql-tls.json` (client SQL HTTPS/mTLS config)
  - `--peer-tls /run/secrets/peer.json` (internal Raft & RPC mTLS; required for non-loopback production clusters)
- **Client CLI TLS flags** (`simpledb-cli`):
  - `--tls-ca /path/to/ca.crt`, `--tls-client-cert /path/to/client.crt`, `--tls-client-key /path/to/client.key`

### 4.4 Kubernetes Deployment (Native Multi-Raft)

The repository ships with a multi-stage [Dockerfile](../Dockerfile) and production Multi-Raft StatefulSet manifests plus the `native_ops.py` orchestration CLI under [deploy/native/k8s/](../deploy/native/k8s/). See [NATIVE_OPERATIONS.md](NATIVE_OPERATIONS.md) for physical host inventory anti-affinity, PKI Secrets, scaling, and controlled zero-downtime rolling upgrades.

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

- Supports `CHECK` constraints (including `NOT ENFORCED`) and recursive foreign keys (`RESTRICT`, `NO ACTION`, `CASCADE`, `SET NULL`), with session-scoped `SET FOREIGN_KEY_CHECKS=0` and automatic non-unique child B-tree index creation for FK columns (`ON DELETE/UPDATE SET DEFAULT` and cross-shard FKs are explicitly rejected).
- **Character Sets & Collations**:
  - New tables default to `utf8mb4_general_ci` (`PAD SPACE`, case- and accent-insensitive) for text and ENUM columns; existing table metadata retains its stored collation.
  - Authentic **CLDR 30.0.3 / MySQL 8.4** multi-level **UCA 9.0.0** engine: `utf8mb4_0900_ai_ci` (accent- and case-insensitive, `NO PAD`, e.g. `'e' = 'é'`, `'ß' = 'ss'`, `'a' <> 'a '`), plus `utf8mb4_0900_as_ci`, `utf8mb4_0900_as_cs`, and `utf8mb4_0900_bin` (`NO PAD`).
  - `utf8mb4_unicode_ci` / `utf8mb4_unicode_520_ci` (UCA primary accent+case-insensitive, `PAD SPACE`), `utf8mb4_bin` (case-sensitive, `PAD SPACE`), distinct `utf8mb3` collations (`utf8mb3_general_ci` / `utf8mb3_bin` / `utf8mb3_unicode_ci` / `utf8mb3_unicode_520_ci`), `gbk_chinese_ci` / `gbk_bin` (Chinese ordering, also via `ORDER BY CONVERT(fileName USING gbk), id`), official MySQL 8.4 `latin1_swedish_ci` / `latin1_general_ci` / `latin1_general_cs` / `latin1_bin`, `ascii_general_ci` / `ascii_bin`, and `binary`.
  - Strict `COLLATE` & `CHARACTER SET` validation: unknown collation names raise **errno `1273 (HY000)`** (no silent fallback) and incompatible explicit collation mixes raise **errno `1267 (HY000)`**; table/column `DEFAULT CHARSET` is validated against `COLLATE`. Internal storage remains UTF-8.
- **Extended Data Types**:
  - Exact `DECIMAL(p, s)` supports up to **65 digits** of precision and scale up to **30** (`DECIMAL(65, 30)`), and bare `DECIMAL`/`NUMERIC`/`DEC`/`FIXED` defaults to **`DECIMAL(10, 0)`** per MySQL 8.0/8.4; send money over HTTP as a string or typed decimal parameter to preserve precision.
  - `TIME(fsp)` uses signed microsecond numeric storage (strictly capped at `±838:59:59.000000`, supporting `'D HH:MM:SS[.fsp]'`, half-up rounding, and `TIME_TRUNCATE_FRACTIONAL`) with order-preserving numeric index keys; `TIMESTAMP(fsp)` converts via session `time_zone` (full ~597 IANA time zones via `chrono-tz` with historical DST, `Etc/GMT±N`, `UTC±H`/`GMT±H`, and host `SYSTEM`) whereas `DATETIME(fsp)` remains timezone-naive; `DATE` accepts flexible formats (`YYYYMMDD`, `YYYY/MM/DD`) within `1000-01-01..=9999-12-31`.
  - Supports `MEDIUMINT [UNSIGNED]` (24-bit bounds), `BINARY(N)` (`0x00` right-padded), `VARBINARY(N)`, `FLOAT`/`DOUBLE`/`DECIMAL UNSIGNED`, `*ZEROFILL`, MySQL `TINY`/`MEDIUM`/`LONG` `TEXT`/`BLOB` declarations, and full unsigned integer ranges (`BIGINT UNSIGNED` up to `18446744073709551615`), while rejecting non-finite `NaN`/`Infinity` on `FLOAT`/`DOUBLE`.
  - `ENUM('refused','completed')` reads as text and sorts/indexes by declaration rank; strict mode rejects unknown members. `JSONB` preserves exact `u64 > i64::MAX` integers.

`ON UPDATE CURRENT_TIMESTAMP(6)` (as well as `NOW()`/`LOCALTIME`/`LOCALTIMESTAMP`) refreshes a temporal column when another value changes, unless explicitly assigned. `UTC_TIMESTAMP(6)` uses microsecond precision. Column positions in `ALTER TABLE ... ADD/MODIFY/CHANGE COLUMN ... FIRST/AFTER` also apply to existing rows. For multi-row inserts, `last_insert_id` identifies the first generated ID; inserting explicit `0` into an `AUTO_INCREMENT` column generates the next ID unless `NO_AUTO_VALUE_ON_ZERO` is enabled.

#### MySQL connection charset, index changes and table definitions

Both the HTTP SQL engine and MySQL Proxy share aligned `SET NAMES` behavior: they accept `utf8mb4`, `utf8`, `utf8mb3`, `latin1`, `ascii`, `binary`, and `gbk` (plus `DEFAULT`), with optional `COLLATE <collation>` (strictly validated for unknown collation errno `1273` and charset compatibility); unknown character sets return errno `1115`. The three connection variables below are also available through `SHOW VARIABLES`.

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

For single-node unpartitioned tables, `CREATE INDEX` executes a linearizable 3-stage online backfill (`WriteOnly` dual-write → batched `Shared`-locked backfill → `Ready`) without blocking normal OLTP traffic. Pass HTTP header `X-DB-Async-DDL: true` to return immediately and track backfill status via `GET /v1/admin/jobs/indexes`. On Multi-Raft partitioned tables, synchronous `CREATE INDEX` builds partition co-located `LOCAL` secondary indexes via transactional `Change::Rewrite` backfill (the single-node async backfill path is not used); the legacy `CREATE GLOBAL [UNIQUE] INDEX` syntax is not implemented in Native Multi-Raft (returns `ERR 1235`).

### 5.4 CTEs, Window Functions, Subqueries, Views, Triggers & `EXPLAIN`

```sql
-- Recursive CTE
WITH RECURSIVE seq(n) AS (
  SELECT 1
  UNION ALL
  SELECT n + 1 FROM seq WHERE n < 5
)
SELECT * FROM seq;

-- Window functions (ROW_NUMBER, RANK, DENSE_RANK, NTILE, LAG, LEAD, FIRST_VALUE, LAST_VALUE, temporal RANGE BETWEEN INTERVAL frames, and STD*/VAR*/BIT_*/JSON_*AGG window aggregates)
SELECT id, dept_id, salary,
       RANK() OVER (PARTITION BY dept_id ORDER BY salary DESC) AS dept_rank,
       SUM(salary) OVER (PARTITION BY dept_id ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS moving_sum
FROM employees;

-- LATERAL derived tables & MySQL 8.0 JSON_TABLE (FOR ORDINALITY, PATH, EXISTS PATH, NESTED PATH, ON EMPTY/ON ERROR)
SELECT jt.ord, jt.tag
FROM JSON_TABLE('["rust","oltp"]', '$[*]' COLUMNS (
  ord FOR ORDINALITY,
  tag VARCHAR(32) PATH '$'
)) AS jt;

-- Views & Triggers (triggers support IF / ELSEIF / ELSE / END IF and SIGNAL SQLSTATE)
CREATE OR REPLACE VIEW high_earners AS
  SELECT id, email, salary FROM employees WHERE salary >= 20000;

CREATE TRIGGER trg_audit_emp BEFORE INSERT ON employees
FOR EACH ROW
BEGIN
  IF NEW.salary <= 0 THEN
    SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'salary must be positive';
  END IF;
  INSERT INTO audit_log (msg) VALUES (NEW.email);
END;

-- Standard 12-column MySQL EXPLAIN (including EXPLAIN INSERT/UPDATE/DELETE, FORMAT=JSON, and FORMAT=TREE)
EXPLAIN SELECT * FROM employees WHERE dept_id = 1;
EXPLAIN FORMAT=JSON SELECT * FROM employees WHERE dept_id = 1;
```

### 5.5 Interactive MVCC Transactions, Locking Semantics & Nested `SAVEPOINT`

Interactive transactions support `ReadCommitted`, `RepeatableRead` (default), and `StrictSnapshot`, automatically spill oversized write buffers to temporary disk files, and support nested named savepoints (under autocommit, `SAVEPOINT` / `RELEASE SAVEPOINT` act as MySQL-compatible no-ops):

- **`SERIALIZABLE` Explicitly Rejected & `STRICT-SNAPSHOT` Reporting**: `StrictSnapshot` reports and accepts **`STRICT-SNAPSHOT`** in `@@transaction_isolation` / `SHOW VARIABLES` (never disguised as `SERIALIZABLE`); `SET TRANSACTION ISOLATION LEVEL SERIALIZABLE` fails explicitly with **`ERR 1235 (42000)`** rather than silently downgrading to Snapshot Isolation (which would permit write skew).
- **Distributed Row Locking & Per-Key Conflict Baselines**: Both single-node and Native Multi-Raft paths support `SELECT ... FOR UPDATE`, `FOR SHARE`, `LOCK IN SHARE MODE`, `NOWAIT`, and `SKIP LOCKED` (coordinated cluster-wide by each key's **Data Raft group Leader** on Multi-Raft over `cluster.net` — cluster-key HMAC + anti-replay + certificate-pinned mTLS, never exposed on the public SQL HTTP listener — with `LeaderAuthority` quorum `read_index` and lease fencing, monotonic `lock_seq` anti-reorder, RAII release guards, remote-first acquisition, a 60s default lease capped at 300s with `ttl / 3` background renewal, immediate lost-lease transaction fencing/abort, fail-closed partition key routing, and session-scoped `SET innodb_lock_wait_timeout`, default 5s). Multi-Raft commit `Plan`s carry per-key conflict baselines so cross-node `READ COMMITTED` and `REPEATABLE READ + FOR UPDATE` validate against the exact observed/locked version without spurious `ERR 1020` aborts.
- **`REPEATABLE READ` First-Committer-Wins (`1020`) vs InnoDB Current Read**: Under `REPEATABLE READ`, plain non-locking `SELECT` reads the transaction start snapshot while explicit locking reads observe the latest committed version. Un-locked concurrent `UPDATE`/`DELETE` on a row committed after `start_ts` follows MVCC Snapshot Isolation first-committer-wins and aborts with **`ERR 1020 (40001)`** (unlike InnoDB's implicit locking current read and gap locks). For hot-row read-modify-write patterns, issue `SELECT ... FOR UPDATE` first or use `READ COMMITTED`, and retry on `1020` alongside `1213`/`1205`.
- **InnoDB-Compatible Full-Transaction Deadlock Rollback**: When a deadlock (`ERR 1213`) occurs inside an interactive transaction (over HTTP or MySQL Proxy), SimpleDB immediately rolls back and terminates the entire transaction (clearing `SERVER_STATUS_IN_TRANS`) so prior uncommitted writes can never commit accidentally.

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

`CREATE TEMPORARY TABLE` and `DROP TEMPORARY TABLE` leave the transaction open. Rolling back the transaction preserves these changes to table definitions. `CREATE TEMPORARY TABLE ... AS SELECT` can read the transaction's pending writes. Temporary-table `INSERT`, `REPLACE`, `UPDATE` and `DELETE` support rollback and savepoints. Undo records count toward session and tenant memory limits. When using HTTP, keep the same transaction ID within the session. A separate transaction that reads or writes the same temporary table's rows before the writer finishes receives error 1205.

`CREATE TABLE ... LIKE` uses the session's temporary table when it shadows a persistent source. Temporary tables enforce primary and unique keys. When different keys conflict with different rows, `REPLACE` deletes all conflicting rows before inserting one row. `INSERT ... ON DUPLICATE KEY UPDATE` updates the matching row and checks the resulting constraints. With `AUTO_INCREMENT=42`, the first generated ID is 42. Deleting a row or rolling back a successful statement does not reclaim allocated IDs. `TRUNCATE TABLE` resets the next ID to 1. Exhausting the sequence returns error 1264.

A temporary table takes precedence over a persistent table of the same name in the same database. This applies to Native queries, `SHOW INDEX`, `SHOW PARTITIONS`, and both sources and targets of `UPDATE ... JOIN ... ON` and `DELETE ... JOIN ... ON`. Existing views continue to read their persistent base tables. A new persistent view cannot reference a temporary table.

If a trigger on a persistent table modifies a temporary table used by the same joined update or delete, the whole statement rolls back with error 1235. A single statement also cannot modify the same temporary table through multiple target aliases.

Temporary tables support atomic `ALTER TABLE` as well as `CREATE INDEX`, `DROP INDEX`, and `RENAME INDEX` (enforcing uniqueness on existing rows and rolling back atomically on failure). Trigger creation and explicit `ANALYZE TABLE` remain unsupported on temporary tables (returning error 1235 while leaving any persistent table intact). The separate `RENAME TABLE` statement operates on the persistent table, as in MySQL. If a `/v1/tx/batch` request fails after truncating a temporary table, rollback restores the rows and undoes the sequence reset. IDs allocated by successful statements before the first truncate remain consumed.

For cross-request advisory locks, call `POST /v1/sessions` and pass the returned UUID in `X-DB-Session-ID` on each SQL request (automatically bound to the connection when using MySQL Proxy). `GET_LOCK(name, timeout)` supports `timeout = 0` (non-blocking), `timeout > 0` (async wait until acquired or timed out), and negative timeouts (capped at 300s), alongside `IS_FREE_LOCK(name)`, `IS_USED_LOCK(name)`, `RELEASE_LOCK(name)`, and `RELEASE_ALL_LOCKS()`. Reentrant acquisitions require matching `RELEASE_LOCK` calls. Commit and rollback preserve locks; `DELETE /v1/sessions/{id}` or disconnecting from the proxy releases all session locks. Named advisory locks are scoped to the serving node's session state; sessions expire after one idle hour and must be reopened after node failover. Session SQL mode defaults to strict; use `SET SESSION sql_mode=''` to enable the empty error member for invalid ENUM assignments.

#### MySQL backup restore, table cleanup and monitoring

Upgrade both the server and `simpledb-cli` to v1.9.1 or later before restoring SQL backups that use table locks.

`SELECT VERSION()` (including `SELECT VERSION() FROM tbl` and `FROM DUAL`), `SHOW VARIABLES LIKE 'version'`, and HTTP `/v1/query` all return the unified `8.4.4-SimpleDB-<version>` string across both MySQL Proxy and the SQL engine.

`TRUNCATE [TABLE] logs` empties a single table, preserves its columns, constraints, indexes and triggers, and skips row DELETE triggers. It works on empty tables and restarts generated IDs at 1. It requires DDL privileges and rejects tables referenced by other tables' foreign keys while `FOREIGN_KEY_CHECKS=1`. Interactive transactions follow the DDL commit rules above. An atomic batch can roll back a truncate. Cleanup scans the old data in pages and deletes it in one transaction. Allow time and transaction space for large tables.

Load a compatible SQL backup into an empty database with `simpledb-cli load`, or dump and restore via `simpledb-mysql-proxy` using `mysqldump --single-transaction` and `mysql`. Executing `UNLOCK TABLES` when no table locks are held is a no-op that preserves the active snapshot transaction (enabling `mysqldump --single-transaction` + `SAVEPOINT`). For example, save the following statements as `backup.sql`.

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
- Lock multiple tables in the current database with one statement. READ permits shared reads and prevents writes. WRITE allows the owner to read and write and excludes other sessions. Both require SELECT, and WRITE also requires INSERT. Acquisition waits for outstanding writers. Conflicting accesses then fail with 1205. A new set replaces the previous one. Unlock, SQL execution failure, session close and idle expiry release table locks. Locks are local to the serving node. Existing snapshot reads can finish, and failover or switching nodes requires a new session. Direct affected traffic to the same node during restore.

`SHOW TABLE STATUS [LIKE 'logs' | WHERE ...]` returns the standard 18-column MySQL 8.0/8.4 schema and scans visible keys in pages, including the current transaction's changes. Logical encoded sizes exclude historical versions, WAL, compression and file overhead. Use `LIKE` or `WHERE` to narrow large scans. If a table exceeds `max_scan_rows`, all four metrics below are SQL NULL. Timeouts and storage errors fail the query.

| Field | Meaning |
|---|---|
| `Rows` | Visible row count |
| `Data_length` | Row and external BLOB key and value bytes, including primary keys |
| `Index_length` | Secondary and inverted index key and value bytes |
| `Avg_row_length` | Integer division of data length by row count, or zero for an empty table |

Compute total logical size as `Data_length + Index_length`. A NULL operand means the total is unknown.

### 5.6 CBO Table Statistics, Merge Join, Subquery Unnesting & MySQL Parity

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

-- 4. Extended Online ALTER TABLE (ALGORITHM/LOCK/CONVERT TO CHARSET/INVISIBLE INDEX/AUTO_INCREMENT up or down to MAX+1) & RENAME TABLE
ALTER TABLE employees MODIFY COLUMN email VARCHAR(255) NOT NULL;
ALTER TABLE employees CHANGE COLUMN salary base_salary BIGINT NOT NULL DEFAULT 0;
ALTER TABLE employees AUTO_INCREMENT = 1001;
ALTER TABLE employees ALTER INDEX idx_dept INVISIBLE;
ALTER TABLE employees RENAME INDEX idx_dept TO idx_dept_v2;
ALTER TABLE employees RENAME TO staff;

-- 5. INFORMATION_SCHEMA, SHOW views & session-scoped SQL Prepared Statements (with @user_var)
SELECT TABLE_NAME, TABLE_ROWS FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'default';
SHOW INDEX FROM staff;
SHOW TABLE STATUS LIKE 'st%';
SHOW FULL COLUMNS FROM staff;
DESCRIBE staff;

SET @target_id = 99;
PREPARE find_staff FROM 'SELECT id, email FROM staff WHERE id = ?';
EXECUTE find_staff USING @target_id;
DEALLOCATE PREPARE find_staff;

-- 6. Statement-level timeout hint (also supported via X-DB-Timeout-Ms header or timeout_ms field) & index hints
SELECT /*+ MAX_EXECUTION_TIME(2000) */ COUNT(*) FROM staff USE INDEX (idx_dept_v2);
```

### 5.7 MySQL 8.0 / 8.4 Compatibility Matrix

SimpleDB reports unified version `8.4.4-SimpleDB-<version>` and provides MySQL 8.0/8.4 compatibility across the SQL dialect, metadata catalog, and MySQL v10 wire-protocol proxy:

#### 1. SQL Dialect, Expression Coercion & DDL Parity
- **MySQL 8.0/8.4 Coercion & Evaluation**: Numeric comparison between strings and numbers (`'123' = 123` is `1`, `'0' < 100` is `1`); MySQL boolean evaluation on strings; `||` defaults to logical 3VL `OR` (concatenation when `PIPES_AS_CONCAT` or `ANSI` is set in `sql_mode`); `1 / 0`, `1 % 0`, and `1 DIV 0` return `NULL` by default (honoring `ERROR_FOR_DIVISION_BY_ZERO` with strict mode) with exact `DECIMAL` division honoring `div_precision_increment` (default 4); `UPDATE` and `INSERT ... ON DUPLICATE KEY UPDATE` (including `AS new(...)` aliases and comma-join multi-table `UPDATE`) evaluate `SET` clauses **left-to-right**; unsupported options and safe compatibility no-ops emit honest `Note(1235)` warnings and sessions honor `lock_wait_timeout`.
- **Casts, Defaults & Virtual `DUAL`**: Full `CONVERT(expr, type)` and `CONVERT(expr USING charset)`, `CAST(str AS CHAR(N))` truncation, `DEFAULT` and `DEFAULT(col)` in DML (`VALUES(DEFAULT)`, `SET col = DEFAULT`, `INSERT INTO t () VALUES ()`), and the virtual `DUAL` table (`SELECT ... FROM DUAL`).
- **DDL Enhancements**: `ALTER TABLE` supports `ALGORITHM=`, `LOCK=`, table options (`ENGINE`/`COMMENT`/`CHARSET`/`COLLATE`), `CONVERT TO CHARACTER SET`, `ALTER INDEX ... VISIBLE|INVISIBLE`, `DISABLE/ENABLE KEYS`, `ADD/DROP/TRUNCATE PARTITION`, and atomic `ALTER TABLE` + index DDL on `TEMPORARY TABLE`. Partitioning supports `HASH`, `KEY`, `RANGE` (`YEAR()`, `TO_DAYS()`, `UNIX_TIMESTAMP()`), multi-column `RANGE COLUMNS`, `LIST` / `LIST COLUMNS` (unified `MAX_PARTITIONS = 8192` per table), and partitioned `AUTO_INCREMENT`.
- **Advanced Queries & Built-in Functions**: `LATERAL` derived tables, `JSON_TABLE`, `JOIN ... USING`, row-constructor scalar subqueries, `USE`/`FORCE`/`IGNORE INDEX`, `ONLY_FULL_GROUP_BY` (with `ANY_VALUE()`), temporal `RANGE BETWEEN INTERVAL` window frames, triggers with `IF`/`ELSEIF`/`ELSE` and clean MySQL `SIGNAL SQLSTATE` (stored and rendered as standard `SIGNAL SQLSTATE` across `SHOW CREATE TRIGGER`, `SHOW TRIGGERS`, `INFORMATION_SCHEMA.TRIGGERS`, and `mysqldump`), plus expanded built-ins: `TIMESTAMPADD`, `CONVERT_TZ`, `TO_DAYS`/`FROM_DAYS`/`TO_SECONDS`, `ADDTIME`/`SUBTIME`/`TIMEDIFF`, `YEARWEEK`/`WEEKOFYEAR`/`DAYNAME`/`MONTHNAME`/`MAKEDATE`/`MAKETIME`/`TIME_FORMAT`, `IS_UUID`/`UUID_TO_BIN`/`BIN_TO_UUID`, `AES_ENCRYPT`/`AES_DECRYPT`/`RANDOM_BYTES`, `BIT_AND`/`BIT_OR`/`BIT_XOR`, `JSON_ARRAY_INSERT`/`JSON_STORAGE_SIZE`, `FORMAT`/`MID`/`INSERT`/`OCTET_LENGTH`/`BIT_LENGTH`/`BIN`/`OCT`/`CONV`/`COT`/`BIT_COUNT`, `INET_ATON`/`INET_NTOA`/`INET6_ATON`/`INET6_NTOA`/`IS_IPV4`/`IS_IPV6`/`IS_IPV4_COMPAT`/`IS_IPV4_MAPPED`, `CHARSET`/`COLLATION`/`COERCIBILITY`, `USER`/`CURRENT_USER`/`CONNECTION_ID`/`ROW_COUNT`, and `GET_LOCK`/`IS_FREE_LOCK`/`IS_USED_LOCK`/`RELEASE_ALL_LOCKS`.

#### 2. `INFORMATION_SCHEMA` & Exact MySQL 8.0/8.4 `SHOW` Schemas
- **24 Standard MySQL 8.0/8.4 `INFORMATION_SCHEMA` Tables (plus SimpleDB's `STATEMENT_STATS`, 25 total)**:
  - 19 populated tables: `TABLES` (21 cols), `COLUMNS` (22 cols), `STATISTICS` (18 cols), `TABLE_CONSTRAINTS` (7 cols), `KEY_COLUMN_USAGE` (12 cols), `REFERENTIAL_CONSTRAINTS` (11 cols), `SCHEMATA` (6 cols, incl. `information_schema`), `VIEWS` (10 cols), `TRIGGERS` (22 cols), `ENGINES` (6 cols), `CHECK_CONSTRAINTS` (4 cols), `PROCESSLIST` (8 cols), `PARTITIONS` (25 cols), `CHARACTER_SETS` (4 cols), `COLLATIONS` (7 cols), `COLLATION_CHARACTER_SET_APPLICABILITY` (2 cols), `USER_PRIVILEGES` (4 cols), `SCHEMA_PRIVILEGES` (5 cols), `TABLE_PRIVILEGES` (6 cols);
  - 5 empty compatibility-schema tables (0 rows with standard MySQL 8.0 columns so drivers, GUIs, and `mysqldump` never hit `1146`): `ROUTINES`, `PARAMETERS`, `EVENTS`, `FILES`, `COLUMN_STATISTICS`;
  - Plus SimpleDB's SQL digest table `INFORMATION_SCHEMA.STATEMENT_STATS`.
- **Exact MySQL 8.0/8.4 `SHOW` Schemas**: `SHOW FULL COLUMNS` (9 cols), `SHOW INDEX` (15 cols, with `WHERE`), `SHOW TABLE STATUS` (18 cols, with `LIKE`/`WHERE`), `SHOW COLLATION` (7 cols with standard MySQL `Id` and `Pad_attribute`), `SHOW CHARACTER SET` / `SHOW CHARSET` (4 cols), `SHOW CREATE VIEW` (4 cols), `SHOW TRIGGERS` (11 cols, with `WHERE`), `SHOW CREATE TRIGGER` (7 cols), `SHOW PROCESSLIST` (8 cols), `SHOW DATABASES` (incl. `information_schema`), `SHOW GRANTS`, `SHOW WARNINGS` / `SHOW ERRORS` / `SHOW COUNT(*) WARNINGS|ERRORS`, `SHOW PROCEDURE|FUNCTION STATUS` (11 cols, 0 rows), `SHOW EVENTS` (15 cols, 0 rows), `SHOW VARIABLES`, and `SHOW STATUS`.

#### 3. MySQL Wire-Protocol v10 Proxy (`simpledb-mysql-proxy`)
- **Prepared Statements & Metadata**: `COM_STMT_PREPARE` invokes upstream `/v1/prepare` backed by the real AST + Schema Binder, validating table/column existence (`1146`), `BindBudget` column/view expansion caps, and RBAC privileges at prepare time while returning real `num_columns`, enriched `ColumnDefinition41` packets (`table`, `org_table`, `org_name`, `NOT_NULL`/`PRI_KEY`/`AUTO_INCREMENT`/`ENUM`/`BINARY` flags, and collation ID), and an AST-derived `route_template` (paired with multi-type/composite `/v1/topology/routes` hints so prepared statements route directly to the owning partition Raft leader); supports `COM_STMT_FETCH` server-side read-only cursors (backed by `/v1/query/stream`, bounded by default to 16 open cursors/conn, 64 MiB/conn and 256 MiB global buffer caps, and a dedicated 120s `cursor_idle_timeout_secs`) and `COM_CHANGE_USER`.
- **Bulk Data & Dumps**: Supports streaming `LOAD DATA LOCAL INFILE` (wrapping multi-chunk inserts under `autocommit=1` in a single atomic transaction with incremental per-batch parsing, `net_read_timeout`, and `transaction_read_only` enforcement, plus `SET` clauses, `@user_var` targets, and `PARTITION (...)` support); uploads binary BLOB parameters up to 64 MiB over compact `SDQ1` binary framing without 2× hex inflation (bounding params `<= 65,536` and `CELL_WIDE_DECIMAL <= 512` bytes / 65 digits) alongside `SDB3`/`SDM2` binary response framing (cleanly returning `1153/08S01` on oversize payloads); supports `mysqldump --single-transaction` end-to-end alongside Native `/v1/dump/sessions` (including partitioned tables and clean `SIGNAL SQLSTATE` triggers).
- **Session & Transaction Fidelity**: Honors `CLIENT_FOUND_ROWS` (distinguishing rows matched vs rows changed); aligns `NO_BACKSLASH_ESCAPES` lexing/splitting across proxy and server and enforces `COM_PROCESS_KILL` / `KILL` RBAC and cross-tenant isolation; forwards `SET FOREIGN_KEY_CHECKS=0`, strictly validated `SET time_zone` (full ~597 IANA time zones via `chrono-tz` with historical DST, `Etc/GMT±N`, `UTC±H`/`GMT±H`, and `SYSTEM`; errno `1298` on invalid zones; converts `TIMESTAMP` while keeping `DATETIME` naive), `SET innodb_lock_wait_timeout`, `SET group_concat_max_len`, and upstream-evaluated `@user_var` (capped at 256 variables and an `8 MiB` per-session quota accounted to `TenantMemRegistry`); accepts `SET unique_checks=0|1` as a safe compatibility no-op emitting a `Note` warning (unique constraints remain safely enforced on LSM while allowing unmodified `mysqldump` restores), `SET information_schema_stats_expiry`, and `LOCK TABLES ... READ LOCAL`; rejects `SET GLOBAL` (`1227`) and unknown system variables (`1193`); propagates real `warning_count` + `SHOW WARNINGS`; syntax-validates DDL before implicit commit so `1064` DDL never commits prior DML.

### 5.8 Cloud-Native Boundaries & Intentional Non-Goals

To preserve the simplicity, horizontal scalability, and multi-tenant security boundaries of SimpleDB's Multi-Raft + object-storage LSM + OIDC/RBAC architecture, the following legacy MySQL features are **intentionally not supported**, with cloud-native alternatives provided instead:

| Intentionally Unsupported Feature | Architectural Reason / Behavior | Cloud-Native Alternative in SimpleDB |
|---|---|---|
| **MySQL Wire Binlog Replication** (`COM_BINLOG_DUMP*`, GTID replication, `SHOW MASTER/REPLICA STATUS`) | Requires a single global physical binlog stream incompatible with partitioned Multi-Raft + S3 LSM | High availability via **Native Multi-Raft**; disaster recovery via **S3 `balanced`/`strict` archiving & `restore-native`** |
| **InnoDB Gap Locks / Next-Key Locks** | Distributed range gap locking severely degrades Multi-Raft + LSM write throughput and scalability | MVCC snapshot reads + Data-group Raft Leader coordinated point row locks (`FOR UPDATE`/`FOR SHARE`/`NOWAIT`/`SKIP LOCKED`) |
| **`SERIALIZABLE` Isolation Level** | Explicitly rejected with **`ERR 1235`** — never silently downgraded to Snapshot Isolation | Use `REPEATABLE READ` (default), `READ COMMITTED`, or `StrictSnapshot` |
| **Stored Procedures, Stored Functions & Events** (`CREATE PROCEDURE`/`FUNCTION`/`EVENT`, `CALL`) | Stateful procedural VM conflicts with stateless cloud-native compute and multi-tenant isolation (`I_S`/`SHOW` expose 0-row compat views) | Application-layer workflows / Kubernetes CronJobs + triggers (`IF`/`ELSEIF`/`ELSE` + `SIGNAL`) and built-in SQL functions |
| **Server-Side Local File Access & DoS Functions** (non-`LOCAL` `LOAD DATA INFILE`, `INTO OUTFILE`, `LOAD_FILE()`, `BENCHMARK()`) | Severe multi-tenant privilege-escalation and CPU DoS surface | Client-side **`LOAD DATA LOCAL INFILE`**, object storage (OpenDAL), or `simpledb-cli dump/load` |
| **External `XA` Transactions & `FLUSH TABLES WITH READ LOCK` (FTWRL)** | Long-held external 2PC locks and global write freezes violate Multi-Raft leases and multi-tenant SLAs | Built-in cross-shard **Percolator 2PC / Async Commit**, application Outbox/Saga, MVCC consistent snapshots, and `/v1/dump/sessions` |
| **Writable `mysql.*` System Tables & `'user'@'host'` Host ACLs** | Legacy single-host privilege model mismatches multi-tenant zero-trust control planes | Multi-tenant **REST API Keys + DB/Table RBAC + OIDC/JWT SSO** (read-only `SHOW GRANTS` & `I_S.*_PRIVILEGES` in SQL) |
| **Full `performance_schema` & `sys` Schemas** | Heavyweight InnoDB-specific internals | **Prometheus `/v1/metrics`**, **OpenTelemetry Tracing**, `/v1/admin/diagnostics/*`, and `INFORMATION_SCHEMA.STATEMENT_STATS` |
| **`SPATIAL`/`GEOMETRY` Types, `SUBPARTITION`, Cross-Shard FKs, Zero Dates (`0000-00-00`) & Non-UTF-8 On-Disk Encodings** | High maintenance/distributed-consistency overhead or deprecated in MySQL 8.4 strict mode | Single-level `HASH`/`KEY`/`RANGE`/`RANGE COLUMNS`/`LIST` partitioning, single-shard/unpartitioned FKs, valid `DATE` (`1000-01-01..=9999-12-31`), and unified UTF-8 storage |

---

## 6. HTTP/JSON Protocol & API Reference

### 6.1 Core HTTP Headers

| Header | Direction | Description |
|---|---|---|
| `Authorization: Bearer <token>` | Request | Tenant API Key on data routes; `--admin-token` on `/v1/admin/*`. |
| `X-DB-Tenant` | Request | Tenant slug (default: `default`; lowercase ASCII `[a-z0-9_-]`, max 64 chars). |
| `X-DB-Database` | Request | Target database name (default: `default`). |
| `X-Tx-Id` | Request | Interactive transaction ID. |
| `Idempotency-Key` | Request | Identical writes and commits can replay the original result while the receipt is valid. The query and batch transaction endpoints reject a different payload under the same key with HTTP `400` when validating the receipt. |
| `X-DB-Min-LSN` | Request | Causal Read-Your-Writes floor. |
| `X-DB-As-Of-LSN` | Request | Historical time-travel snapshot LSN (with historical schema consistency). |
| `X-DB-Cluster-UUID` / `X-DB-Generation` | Req / Resp | Multi-Raft cluster identity and generation binding (`GET /v1/identity`; mismatch returns `409 GENERATION_MISMATCH`). |
| `X-SimpleDB-Tx-Id` | Req / Resp | Transaction receipt ID resolvable via `GET /v1/tx/status/{tx_id}`. Use a distinct ID for each independent commit. |
| `X-DB-Durability` | Request | `sync` (default, waits for WAL/Raft persistence) or `async` (acknowledges in memory and persists serially in the background). |
| `X-DB-Async-DDL` | Request | Set to `true` to run `CREATE INDEX` backfill asynchronously. |
| `X-DB-Timeout-Ms` | Request | Request timeout in ms. The body also accepts `timeout_ms`. A `/*+ MAX_EXECUTION_TIME(N) */` hint can shorten the limit for one statement. |
| `traceparent` / `X-DB-Trace-Id` | Req / Resp | W3C Trace Context propagation and returned trace ID. |
| `Accept: application/vnd.simpledb.bin-v3` / `application/vnd.simpledb.multi-v2` | Request | Optional compact binary response negotiation: `SDB3` (`bin-v3`) for single-statement `/v1/query` and `/v1/execute` results, and `SDM2` (`multi-v2`) for multi-statement `/v1/query` and `/v1/tx/batch` results, losslessly encoding `rows_changed`, arbitrary-size `warnings`, and `tx_committed_implicitly` in the body (backward-compatible with `application/x-simpledb-bin`; errors fall back to JSON; used automatically by `simpledb-mysql-proxy`). |
| `X-SimpleDB-Error-Kind` | Response | Machine-readable error classification tag mirroring structured JSON `error.kind` in `ErrorBody` (e.g., `payload_too_large`, `deadlock`, `write_conflict`, `generation_mismatch`). |
| `X-DB-No-Receipt` | Request | When set to `1` without an explicit `X-Client-Tx-Id` or `Idempotency-Key`, skips synthetic transaction receipt writes to cut write amplification on non-idempotent traffic (enabled automatically by `simpledb-mysql-proxy` on Native clusters; omit if you need `/v1/tx/status/{tx_id}` reconciliation). |
| `X-DB-LSN` / `X-DB-Node-Role` / `X-DB-Execution-Ms` | Response | Executed LSN, serving node role, and execution time in ms. |

Request body limits are configurable via `ServerOptions.max_query_body_bytes` (default `72 MiB`, applied uniformly across `/v1/query`, `/v1/query/batch`, `/v1/query/stream`, `/v1/prepare`, `/v1/execute`, and `/v1/tx/batch`) and `ServerOptions.max_compressed_body_bytes` (default `16 MiB`), with `POST /v1/sessions` capped at `4 KiB`; oversize requests return HTTP `413` (`errno 1153`, `error.kind = "payload_too_large"`). Tenant concurrency quotas, `ReadOnly` write rejections, and global/tenant ingress memory budgets (`IngressMemGuard`) are enforced before/during body decompression and buffering. Forwarded proxy headers `x-db-client-host` (validated `<= 255` bytes) and `x-db-conn-id` are honored only for trusted callers (`CallerTrust`: mTLS client cert, signed internal route, loopback, tenant admin, or `SIMPLEDB_TRUSTED_PROXY_IPS`).

The ID returned by autocommit writes, prepared writes, batch transactions and read-write commits resolves to the original commit even when the statement matched zero rows. A replay carries `X-Idempotency-Replayed: true` and the recorded transaction ID. A different ID on the retry creates no additional commit. Replays omit the ID header for older receipts that did not record it.

Transaction status receipts expire five minutes after creation. If a commit outcome is unknown, check the original `X-SimpleDB-Tx-Id` promptly. A `committed` response includes the `commit_lsn`. An `expired` receipt has passed its retention window. A `not_found` response means no receipt was visible at lookup time. Neither of the latter states establishes a rollback. Check the original idempotency key and application data before submitting another write.

For single-node online index creation, a synchronous receipt identifies the commit that made the index `Ready`. An asynchronous receipt identifies the commit that accepted the job. Check `GET /v1/admin/jobs/indexes` for the outcome of the background build.

Simple single-table lookups, updates and deletes without bound parameters can share a plan when only the trailing integer equality value changes. For example, `SELECT n FROM slots WHERE id=1` and `SELECT n FROM slots WHERE id=22` can use one plan. The parser must identify the lookup value. Each execution binds its own value and retains tenant, database and schema version checks. This also applies to individual statements within a transaction batch. Explicit parameters and prepared statements use their existing interfaces.

For a single-column update by primary key, the engine can patch decoded inline cells without rebuilding unchanged index keys. This requires a complete inline row, no generated or JSON columns, and only B-tree secondary indexes that do not depend on the target. Schema changes, including new indexes, invalidate the decision. Row locking, conflict checks, casts, nullability checks and rollback still apply.

An ordered, non-locking primary or secondary index scan with a pushed-down limit initially requests at most the number of keys needed for the result, including the offset. If filtering removes rows, the scan continues past the last key in the same snapshot. Scan and memory limits apply across all pages.

The optimizer uses the row count from existing table statistics. It estimates cardinality from memtables and SSTs only when statistics are unavailable. For an open-ended range beyond a sampled histogram, the optimizer uses at least the weight of one sample when estimating selectivity. This reduces the likelihood of a large scan as new data arrives.

A `SELECT` with simple integer comparisons may also reuse a parsed statement. For example, `WHERE n=4 AND id>=2 ORDER BY id LIMIT 1` binds both integers on each call and preserves the ordering and limit. Reuse requires the parse tree to confirm that all replacements are right-hand operands of column comparisons in `WHERE`. Quoted text, comments and other numeric types use the regular parser.

For routing, SELECT and WITH statements use one token scan for locking reads, LAST_INSERT_ID and writes in a common table expression. Ordinary comments may occur between locking keywords. Quoted text and qualified column names after a dot do not act as locking keywords.

After finding a visible version, point lookups skip L0 files with no newer timestamps. This applies to tombstones as well. Older snapshots continue to see their original values.

An ordinary autocommit `SELECT` on the Primary can complete at the newest readable snapshot while a later synchronous commit persists. `X-DB-LSN` identifies the snapshot the query used. A request carrying `X-DB-Min-LSN` must read at or above that floor. `X-DB-As-Of-LSN` still selects an exact snapshot. Set `storage.readable_snapshots=false` to restore reads that choose the latest applied snapshot and then wait for persistence.

The Primary checks the WAL queue before assigning a commit LSN. The defaults permit 1,024 pending transactions, approximately 64 MiB globally and 32 MiB per tenant. New writes receive a retryable `503` when the oldest pending write exceeds one second. Set `storage.wal_max_pending_transactions`, `wal_max_pending_bytes`, `wal_max_pending_tenant_bytes`, and `wal_max_pending_age_ms` to change these limits. An age limit of `0` skips the age check. A large transaction may consume the entire applicable byte budget and remains atomic. An asynchronous acknowledgment retains its budget until persistence finishes. Adaptive batching measures the collection interval from the previous synchronous dispatch, so the first write after an idle period can leave immediately. Waiting for an outstanding WAL is bounded by `group_commit_interval_ms`, up to 5 ms. Set `storage.adaptive_group_commit=false` to restore the fixed synchronous batching wait.

In Native Multi-Raft clusters, each data Raft group enforces its own bounded pending-request and byte admission limits and returns retryable errors during leadership transfer, overload, or transient lock contention; uncertain writes are reconciled via `POST /v1/recovery/lookup` or `GET /v1/tx/status/{tx_id}`. Persistent overload returns `503`.

`simpledb_wal_admission_rejected_oldest_age_total` counts requests rejected for the age of the oldest pending write while the transaction, global byte and tenant byte budgets still have room. It is a subset of `simpledb_wal_admission_rejected_total`. Several consecutive slow syncs can push the oldest transaction past its age limit even with few pending writes. Compare `simpledb_wal_oldest_pending_us`, `simpledb_wal_pending_transactions` and `simpledb_durable_lsn` when investigating these stalls.

### Append WAL on a Private Local Volume (Single-Node)

Stop writes, copy the complete data volume, and mount the copy exclusively on one single-node Primary. Set `{"storage":{"local_append_wal":true}}` in the node JSON and run `simpledb primary --config node.json --storage file:///data`. The first open converts the WAL directory on the copy and requires exclusive access to the local volume.

One frame holds each synchronous batch, with its original WAL segment, sequence, epoch, checksums, and completion marker. The commit coordinator acknowledges the batch after the active file's data sync succeeds. Once the file reaches 2,048 frames or 8 MiB, the next append links it into the sealed directory and syncs that directory before atomically replacing the active file and syncing the volume directory. On Linux, the active file is opened with `O_DSYNC`. Startup validates sealed files and the active journal and may truncate an incomplete final frame in the active file; any corrupt complete frame stops recovery.

Offline PITR can read a stopped append volume directly, or run `simpledb wal-export --storage file:///data` to export standard object-store WAL segments.

`/v1/metrics` exposes the readable LSN, WAL pending transactions and bytes, oldest pending age, and cumulative time spent in the commit queue, encoding, persistence, and waiting for visibility (`_us_total` in microseconds).

### 6.2 Data-Plane Endpoints

| Method & Path | Description |
|---|---|
| `POST /v1/query` | Execute one parameterized statement or a semicolon-separated SQL script and return results in order |
| `POST /v1/query/batch` | 1-RTT pipelined query batch: `{"queries": [{"sql": "...", "params": [...]}]}` |
| `POST /v1/query/stream` | True streaming NDJSON query response (first line = column metadata, subsequent lines = row JSON arrays) |
| `POST /v1/dump/sessions` · `.../scan` · `DELETE /v1/dump/sessions/{id}` | Pinned-snapshot, primary-key/`_rowid` budgeted paginated logical dump sessions: pins a durable LSN via `pin_snapshot`, enforces per-batch memory budgets under the default 64 MiB query quota, and auto-reclaims pins on close or idle TTL expiration |
| `POST / GET /v1/prepare` · `DELETE /v1/prepare/{stmt_id}` | Create (backed by AST + Schema Binder with prepare-time schema and RBAC checks plus optional AST `route_template`), list, and deallocate server-side prepared statements |
| `POST /v1/execute` | Execute a cached prepared statement by `stmt_id` with bound `params` |
| `GET /v1/topology/routes` | RBAC-filtered multi-type and composite partition-leader routing hints for Native Multi-Raft clients and `simpledb-mysql-proxy` |
| `GET /v1/identity` | Discover Multi-Raft cluster identity (`cluster_uuid` and `generation`) |
| `POST /v1/recovery/lookup` | Reconcile a committed query or transaction receipt across failovers or cluster generations by source identity, scope, key, and digest without advancing session watermarks |
| `GET /v1/tx/status/{tx_id}` | Reconcile commit status and `commit_lsn` for an atomic transaction receipt |
| `GET /v1/auth/oidc/config` · `GET /v1/auth/me` | Public OIDC discovery config for Studio PKCE SSO & authenticated principal / RBAC roles inspection |
| `POST /v1/tx/begin` | Begin interactive transaction: `{"isolation": "repeatable_read", "read_only": false}` → returns `tx_id` |
| `POST /v1/tx/commit` | Commit interactive transaction: `{"tx_id": "..."}` (supports `Idempotency-Key`) |
| `POST /v1/tx/rollback` | Roll back interactive transaction: `{"tx_id": "..."}` |
| `POST /v1/tx/batch` | 1-RTT atomic multi-statement transaction: `{"statements": [{"sql": "...", "params": [...]}]}` (supports `Idempotency-Key`) |
| `GET /v1/health` / `GET /v1/ready` | Node health, `visible_lsn`, and `writer_epoch` (returns `503` when fenced/not ready) |
| `GET /v1/metrics` | Prometheus text exposition metrics |
| `GET /v1/openapi.json` / `GET /v1/docs` | OpenAPI 3.1 specification and interactive API docs |

#### Multiple statements in one request

In Multi-Raft deployments, submit partitioned-table statements individually or use `/v1/tx/batch` for atomic distributed DML; single-node tables support semicolon-separated multi-statement scripts in one `POST /v1/query`. The three calls below create and populate a table, replace an index, then fetch a page and its total count. Semicolons in strings, quoted identifiers and comments stay inside the statement.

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
- Execution stops at the first error. The response preserves the error code and SQLSTATE and includes a one-based `error.statement_index`. In autocommit mode earlier writes remain committed. Resuming an incomplete script with the same request and `Idempotency-Key` skips writes with saved commit records and reruns reads. A complete script receipt replays the original rows, each statement's LSN and the original top-level LSN.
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

### 6.3 Admin & Diagnostics Endpoints

Requires `Authorization: Bearer <admin-token>` when `--admin-token` is configured.

#### Multi-Tenant & API Key Management

| Method & Path | Description |
|---|---|
| `GET /v1/admin/tenants` | List all tenants with exact restart-safe storage usage |
| `POST /v1/admin/tenants` | Create a tenant and return its initial API key: `{"slug": "acme", "quota": {...}}` |
| `GET / PATCH / DELETE /v1/admin/tenants/{slug}` | Inspect, update status/quota, or safely delete a tenant (supported on both Single-Node and Native Multi-Raft; forbids deleting the built-in `default` tenant; on Multi-Raft executes cluster-wide `FenceTenant`, atomic Meta catalog purge + `security_epoch` advance, cross-shard `Action::DropTenant` replication, and compaction space reclamation) |
| `POST /v1/admin/tenants/{slug}/keys` | Issue a scoped API key: `{"role": "read_write", "rbac_roles": ["app_dml"], "grants": [...]}` |
| `DELETE /v1/admin/tenants/{slug}/keys/{key_id}` | Revoke an API key |
| `GET / POST /v1/admin/tenants/{slug}/roles` · `DELETE .../roles/{role}` | Manage custom per-tenant DB/table RBAC roles (`select`/`insert`/`update`/`delete`/`ddl`/`admin` separation) |
| `POST /v1/admin/compact` | Trigger manual LSM compaction |

#### Real-Time Diagnostics & Jobs

| Method & Path | Description |
|---|---|
| `GET /v1/admin/diagnostics/slow-queries?limit=100` | Inspect recent slow queries |
| `PATCH /v1/admin/diagnostics/config` | Update slow-query threshold dynamically: `{"slow_query_threshold_ms": 50}` |
| `GET / PATCH /v1/admin/diagnostics/log-level` | Read or update the process log filter. A sample PATCH body is `{"filter":"info,simpledb_server=debug"}` |
| `GET /v1/admin/diagnostics/statements?tenant=default&sort=total_ms&limit=50` | Inspect calls, errors and latency by SQL digest. Omit `tenant` to include all tenants |
| `POST /v1/admin/diagnostics/statements/reset` | Clear SQL digest statistics for all tenants on this node. The response includes the number of entries `cleared` |
| `GET /v1/admin/diagnostics/queries?tenant=default` | List active queries and their `query_id` values on this node. Omit `tenant` to include all tenants |
| `POST /v1/admin/diagnostics/queries/{query_id}/kill` | Request cooperative cancellation on the node that listed the query. A `killed` value of `false` means no active query matched |
| `GET /v1/admin/cluster/status` | Inspect local node status, including cache and RPC statistics in Multi-Raft mode |
| `GET /v1/admin/cluster/overview` | Inspect node reachability and a directory summary, or local status in single-node mode |
| `GET /v1/admin/diagnostics/locks` | Live lock table snapshot |
| `GET /v1/admin/diagnostics/deadlocks` | Recent deadlock cycles |
| `GET /v1/admin/diagnostics/txns` | Active interactive transactions |
| `POST /v1/admin/diagnostics/txns/{tx_id}/kill` | Force-kill a blocking transaction and wake waiters |
| `GET /v1/admin/diagnostics/audit` | Structured security and admin audit log |
| `GET /v1/admin/jobs/indexes` | Online `CREATE INDEX` backfill job status |

In Multi-Raft mode, include `X-DB-Cluster-UUID` and `X-DB-Generation` on admin requests. In SQL, use `SHOW FULL PROCESSLIST` or `information_schema.processlist` to list active queries for the current tenant. Use `KILL QUERY <id>` to request cancellation of a query you can manage. Query `information_schema.statement_stats` for the current tenant's SQL digest statistics. Since v2.5.2, non-tenant-admin principals (those without wildcard `*.*` `Admin` grants) are strictly scoped to their own principal in `PROCESSLIST`, `KILL QUERY`, and `SHOW STATUS`, and to authorized databases in `statement_stats`; slow-query logs and `/v1/admin/diagnostics/slow-queries` normalize SQL literals to prevent leaking credentials or PII.

---

## 7. CLI Tools, Backup/Restore, PITR & Multi-Raft DR

### 7.1 Logical Snapshot Dump & Idempotent Load (`simpledb-cli`)

`simpledb-cli dump` targets single-node endpoints (and does not accept `dump --native`); Native Multi-Raft nodes expose `/v1/dump/sessions` (supporting partitioned tables and preserving `PARTITION BY` DDL), and `mysqldump --single-transaction` works via `simpledb-mysql-proxy`. For full-cluster Multi-Raft disaster recovery and generation rebuilds, use [native S3 archiving and recovery](NATIVE_CLUSTER.md).

**Resuming a load** requires the same file contents, tenant, target database and `--batch-size`. Each DDL statement and data batch commits separately. An error leaves earlier commits in place. The CLI reports new writes separately from replayed receipts. Receipts describe the original request and do not verify the current data. Dropping a table or recreating a database under the same name can still leave matching receipts. For an independent restore, use a fresh database name and verify the schema and rows.

Each JSONL line holds a `meta`, `ddl` or `row` record. Row records require matching `columns`, `column_types` and `values` arrays. Encode binary data as an even number of hexadecimal digits, using `""` for empty bytes and `null` for SQL NULL. The CLI reports the line number and stops on malformed records.

`simpledb-cli dump` uses server-side pinned-snapshot dump sessions (`/v1/dump/sessions`) for consistent, memory-bounded logical backups:

- **Pinned Durable Snapshot**: Selects a durable LSN on startup (or validates an explicit `--as-of-lsn`, failing immediately if already pruned by compaction) and pins it via `pin_snapshot` until completion, idle timeout (default 60s, configurable via `SIMPLEDB_DUMP_SESSION_IDLE_TTL_SECS`), or the non-renewable hard lifetime cap (default 3600s, configurable via `SIMPLEDB_DUMP_SESSION_MAX_LIFETIME_SECS`, preventing indefinite GC pinning). Table DDLs, row data (`TEXT`, `BLOB`, and off-page `JSON`), persisted `AUTO_INCREMENT` high watermarks, foreign keys, views, and triggers are all read from that exact LSN, unaffected by concurrent writes or compaction.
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

### 7.2 Offline Point-in-Time Recovery (`simpledb pitr`, Single-Node)

Non-destructively restores a single-node object-store volume to a fresh target URI by exact LSN or RFC 3339 timestamp:

```bash
# Restore by RFC 3339 timestamp
./target/release/simpledb pitr \
  --source s3://my-bucket/node-1 \
  --target s3://my-bucket/node-1-restored \
  --to-time 2026-12-07T10:30:00Z

# Restore by LSN
./target/release/simpledb pitr \
  --source file:///tmp/simpledb-data \
  --target file:///tmp/simpledb-restored \
  --to-lsn 1250
```

### 7.3 Online Tenant Snapshot Clone (`POST /v1/admin/pitr/clone`)

Clone a tenant at any retained historical `as_of_lsn` into a new tenant inside a running instance (pins the snapshot against GC and returns a fresh API key):

```bash
curl -sS -X POST http://127.0.0.1:8080/v1/admin/pitr/clone \
  -H 'Authorization: Bearer my-secret-admin-token' \
  -H 'Content-Type: application/json' \
  -d '{"source_tenant":"acme","target_tenant":"acme-staging","as_of_lsn":1200}'
```

### 7.4 Multi-Raft S3 Verification, Retirement & Rebuild

Multi-Raft disaster-recovery validation, MVCC history GC, and full cluster rebuilds use `simpledb cluster` subcommands (see [NATIVE_CLUSTER.md](NATIVE_CLUSTER.md)):

```bash
# Verify S3 baseline integrity offline
./target/release/simpledb cluster verify-native-base --file cluster.json

# Inspect archive chain and history watermarks directly from the source S3 prefix
./target/release/simpledb cluster inspect-archive --source s3://my-bucket/native-cluster

# Rebuild a fresh Multi-Raft cluster generation directly from an isolated S3 source (no surviving local disks required)
./target/release/simpledb cluster restore-native \
  --source s3://my-bucket/native-cluster \
  --target new-cluster.json \
  --job-id "$(uuidgen)" \
  --isolation isolation.json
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
// Automatically sends X-DB-Min-LSN for causal Read-Your-Writes consistency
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

Enable concurrent non-blocking audit log shipping (S3 JSONL, HMAC-SHA256 Webhook, OTLP `/v1/logs`) and OTLP `/v1/traces` on `simpledb primary`:

```bash
./target/release/simpledb primary \
  --listen 127.0.0.1:8080 \
  --storage s3://my-bucket/node-1 \
  --slow-query-ms 50 \
  --audit-storage s3://my-bucket/audit-logs \
  --audit-webhook https://siem.example.com/hook \
  --audit-webhook-secret my-hmac-secret \
  --otlp-logs-endpoint http://127.0.0.1:4318/v1/logs \
  --otlp-traces-endpoint http://127.0.0.1:4318/v1/traces
```

- Webhook deliveries include an RFC 2104 HMAC-SHA256 signature in `X-SimpleDB-Signature`.
- Incoming W3C `traceparent` headers propagate across server spans and return `X-DB-Trace-Id`.

### 9.2 Prometheus Metrics

Scrape `GET /v1/metrics` on the application port without cluster generation headers. Use `--metrics-bind 127.0.0.1:9100` to serve `/metrics`, `/health` and `/ready` on a separate HTTP port. If you set `SIMPLEDB_METRICS_AUTH_TOKEN` or `--metrics-auth-token`, include `Authorization: Bearer <metrics-token>` on metrics requests to either port. When `auth_enabled` or OIDC is active and `metrics_auth_token` is unset, `/v1/metrics` fails closed and requires `admin_token` or an OIDC admin JWT.

- The `simpledb_http_request_duration_seconds` histogram groups HTTP latency by route. The `simpledb_sql_query_duration_seconds` histogram groups SQL latency by read, write and DDL operations.
- `simpledb_tenant_queries_total`, `simpledb_tenant_writes_total`, `simpledb_tenant_rate_limited_total`, `simpledb_tenant_approx_storage_bytes`, `simpledb_tenant_memory_bytes_in_use`
- `simpledb_slow_queries_total`, `simpledb_deadlocks_total`, `simpledb_held_locks`, `simpledb_auth_failures_total`
- `simpledb_visible_lsn`, `simpledb_writer_epoch`, `simpledb_active_txns`
- `simpledb_block_cache_hits_l1_total`, `simpledb_block_cache_hits_l2_total`, `simpledb_block_cache_misses_total`
- `simpledb_audit_exported_total`, `simpledb_audit_dropped_total`

### 9.3 Multi-Cloud Object Storage, QoS Governance & Fine-Grained RBAC / OIDC SSO

#### 1. Native Multi-Cloud Object Storage URIs (Apache OpenDAL 0.59)
In addition to `memory://`, `file:///path`, and `s3://bucket/prefix`, SimpleDB natively supports:
- **Google Cloud Storage**: `gs://my-bucket/node-1` (`GOOGLE_APPLICATION_CREDENTIALS`, `GCS_ENDPOINT`, or `?credential_path=...`)
- **Azure Blob Storage**: `azblob://my-container/node-1` (`AZURE_STORAGE_ACCOUNT_NAME`, `AZURE_STORAGE_ACCOUNT_KEY`, `AZURE_STORAGE_SAS_TOKEN`)
- **Alibaba Cloud OSS**: `oss://my-bucket/node-1?endpoint=https://oss-cn-hangzhou.aliyuncs.com` (`OSS_ACCESS_KEY_ID`, `OSS_ACCESS_KEY_SECRET`)
- **Cloudflare R2**: `r2://my-bucket/node-1?account_id=<id>` (`CLOUDFLARE_ACCOUNT_ID`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`)

#### 2. Multi-Tenant QoS & Compaction I/O Throttling
- **Memory & Timeout Quotas**: Configure `max_query_memory_bytes` (default 64 MiB), `max_tenant_memory_bytes` (default 256 MiB), and `max_query_timeout_ms` (default 30s) in `TenantQuota` to isolate tenants from runaway queries.
- **Compaction I/O Rate Limit**: Pass `--compaction-io-limit-bps 67108864` (or `SIMPLEDB_COMPACTION_IO_LIMIT_BPS` / `storage.compaction_io_limit_bytes_per_sec`) to throttle background compaction I/O and protect online P99 latency.

#### 3. Fine-Grained DB/Table RBAC & OIDC/JWT SSO
- Enable `oidc` in `simpledb.json` (supports `HS256`, `RS256`, and `ES256` with automatic OIDC Discovery & JWKS caching). Since v2.5.2, OIDC requires a configured `audience` or `client_id` plus a non-empty `sub` claim, verifies discovery `issuer` equality, uses a redirect-free external HTTP client without internal cluster mTLS credentials, and blocks link-local, cloud-metadata (`169.254.0.0/16`), and private-network SSRF targets.
- Define custom roles with `POST /v1/admin/tenants/{slug}/roles` separating read-only (`select`), DML (`select`/`insert`/`update`/`delete`), and DDL (`ddl`) privileges per database/table wildcard pattern; bind them to API keys or map them from JWT `roles` claims. Across Native Multi-Raft nodes, API key revocations, deleted custom OIDC roles (fail-closed with no default fallback), tenant suspensions (including in-flight interactive `/v1/tx/commit`), and RBAC downgrades take effect immediately; `INFORMATION_SCHEMA.STATEMENT_STATS` is restricted to tenant admins, and `SHOW STATUS` and `KILL`/`KILL QUERY` are strictly tenant-isolated.
- Triggers authorize all referenced tables at `CREATE TRIGGER` time (including ODKU, `REPLACE`, multi-table writes, and `IF`/`ELSEIF` conditions) and run under the strict privilege intersection `invoker ∩ definer` to prevent stored intra-tenant privilege escalation; caller-supplied `X-SimpleDB-Tx-Id` receipts are scoped per authenticated principal; `x-db-client-host` / `x-db-conn-id` overrides require trusted callers (`CallerTrust` / `SIMPLEDB_TRUSTED_PROXY_IPS`).
- HTTP CORS defaults to same-origin (no wildcard `Access-Control-Allow-Origin: *`); set `SIMPLEDB_CORS_ALLOWED_ORIGINS` to a comma-separated allowlist (or `*`) when cross-origin browser access is explicitly required. `/ui` and `/v1/docs` emit `Content-Security-Policy`, `X-Frame-Options: DENY`, and `Referrer-Policy: no-referrer`.
- Open **SimpleDB Studio (`/ui`)** Connection Settings to switch between **API Key** and **OIDC SSO / JWT** authentication with built-in Web Crypto PKCE S256 login.

### 9.4 Built-In Benchmarks

See the [SimpleDB v2.5.3, OceanBase and TiDB benchmark report](BENCHMARK_V2.5.3_EN.md) for three-node load, read, write, transfer and aggregation results. The report uses a common Go client. The commands below test SimpleDB on its own.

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
| Writes return `503 WriterFenced` / `/v1/health` returns `503` | The node was fenced or its Raft group is electing a new leader. Inspect group leaders, terms, and `fault` state with `simpledb cluster native-status`, and reconcile uncertain writes via `GET /v1/tx/status/{tx_id}`. |
| `401 Unauthorized` with `--auth-enabled` | Create a tenant via `POST /v1/admin/tenants` to obtain a tenant API key (`Authorization: Bearer <key>`), and use `--admin-token` for `/v1/admin/*`. |
| `409 GENERATION_MISMATCH` on Multi-Raft requests | The cluster underwent an S3 restore or generation change. Call `GET /v1/identity` to obtain the new `cluster_uuid` and `generation` before opening a fresh connection. |

### 9.6 Investigate slow queries in Studio

Select your tenant and database in the [Studio console](#11-simpledb-studio) and run these statements individually. The first lists queries running for the current tenant. The second ranks the ten SQL templates with the highest cumulative execution time on this node.

```sql
SHOW FULL PROCESSLIST;

SELECT template_sql, calls, errors, total_ms, p95_ms, last_trace_id
FROM information_schema.statement_stats
ORDER BY total_ms DESC
LIMIT 10;
```

Compare `calls` with `p95_ms` to distinguish frequent calls from slow individual executions. If tracing is enabled, use `last_trace_id` to find the most recent call in your tracing system. For an active query, inspect its ID and state in the process list. An administrator can check `GET /v1/admin/diagnostics/queries` on the node that listed it.

If you ran the Studio sample script, inspect how the database reads the `events` table. **`EXPLAIN ANALYZE` executes the query.** Check `scan_visible_rows` for visible rows scanned, `zonemap_blocks_skipped` for blocks skipped and `peak_mem_bytes` for peak memory usage in bytes.

```sql
EXPLAIN ANALYZE SELECT * FROM events WHERE id >= 1;
```

---

## 10. Multi-Raft Distributed Partitioning, Cross-Shard 2PC & Global SQL

SimpleDB's Native Multi-Raft cluster (`simpledb server`) natively delivers horizontal table partitioning, cross-shard Percolator 2PC / Async Commit transactions, and transparent global SQL inside every fused cluster node — clients can send SQL to any ready node.

### 10.1 Launching a 3-Node Multi-Raft Cluster

1. Validate the cluster spec and generate a shared 32-byte peer HMAC key:

```bash
./target/release/simpledb cluster validate-native --file deploy/native/cluster.example.json
head -c 32 /dev/urandom > /tmp/peer.key
```

2. Bootstrap three nodes on private durable volumes (`--bootstrap` on first initialization only):

```bash
for i in 1 2 3; do
  ./target/release/simpledb server \
    --file deploy/native/cluster.example.json \
    --node-id $i \
    --store /tmp/smdb-raft/node-$i \
    --peer-key /tmp/peer.key \
    --bootstrap &
done
```

3. Verify Raft group leadership and S3 base protection status:

```bash
./target/release/simpledb cluster native-status \
  --file deploy/native/cluster.example.json \
  --node-id 1 \
  --peer-key /tmp/peer.key
```

See [NATIVE_CLUSTER.md](NATIVE_CLUSTER.md) and [NATIVE_OPERATIONS.md](NATIVE_OPERATIONS.md) for `balanced` vs `strict` S3 DR modes, mTLS, membership changes, scaling, and disaster recovery.

### 10.2 Partitioned Table DDL, Partition Management & Distributed Plans

```sql
-- 1. HASH / KEY / RANGE / multi-column RANGE COLUMNS / LIST partitioned tables (supports partitioned AUTO_INCREMENT & PARTITION GROUP colocation)
CREATE TABLE accounts (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  email VARCHAR(128) NOT NULL,
  balance BIGINT NOT NULL
) PARTITION BY HASH(id) PARTITIONS 12;

CREATE TABLE orders (
  id BIGINT NOT NULL,
  region VARCHAR(32) NOT NULL,
  order_date DATE NOT NULL,
  amount DECIMAL(18, 2) NOT NULL,
  PRIMARY KEY (id, order_date)
) PARTITION BY RANGE(YEAR(order_date)) (
  PARTITION p2025 VALUES LESS THAN (2026),
  PARTITION p2026 VALUES LESS THAN (2027)
);

CREATE TABLE regional_events (
  region VARCHAR(16) NOT NULL,
  id BIGINT NOT NULL,
  payload JSON,
  PRIMARY KEY (region, id)
) PARTITION BY LIST COLUMNS(region) (
  PARTITION p_east VALUES IN ('cn-east', 'ap-east'),
  PARTITION p_west VALUES IN ('us-west', 'eu-west')
);

-- 2. Create a partition co-located LOCAL secondary index (routed alongside base rows; safe under concurrent traffic)
CREATE INDEX idx_orders_region ON orders (region);

-- 3. Manage partition lifecycle online (ADD / TRUNCATE / DROP PARTITION)
ALTER TABLE orders ADD PARTITION (PARTITION p2027 VALUES LESS THAN (2028));
ALTER TABLE orders TRUNCATE PARTITION p2025;
ALTER TABLE orders DROP PARTITION p2025;

-- 4. Inspect partition placement, PARTITION BY-preserving DDL & distributed execution plans
SHOW PARTITIONS FROM accounts;
SHOW CREATE TABLE orders;
EXPLAIN DISTRIBUTED SELECT region, COUNT(*), SUM(amount) FROM orders GROUP BY region ORDER BY SUM(amount) DESC LIMIT 10;
```

> [!NOTE]
> **Unimplemented Legacy Partition Commands in Native Multi-Raft**: `CREATE GLOBAL [UNIQUE] INDEX` and `SPLIT PARTITION` are **not implemented** in Native Multi-Raft (executing them returns `ERR 1235 Unsupported`). Use partition co-located `LOCAL` secondary indexes (or include the partition key in unique constraints) and `ALTER TABLE ... ADD/DROP/TRUNCATE PARTITION` instead. `EXPLAIN DISTRIBUTED` is fully wired in Native Multi-Raft and displays pushdown, passthrough, or fallback execution plans.

### 10.3 Cross-Shard 2PC / Async Commit, Distributed Locking & Transparent Global SQL

- **Isolation Levels, Distributed Row Locking & Deadlock Semantics**: Single-node and distributed paths share `ReadCommitted`, `RepeatableRead` (default), and `StrictSnapshot` (reported as `STRICT-SNAPSHOT`), and **explicitly reject `SERIALIZABLE` (`ERR 1235`)**. Locking reads (`SELECT ... FOR UPDATE`, `FOR SHARE`, `LOCK IN SHARE MODE`, `NOWAIT`, `SKIP LOCKED`) are coordinated cluster-wide by each key's **Data Raft group Leader** over `cluster.net` (HMAC + anti-replay + certificate-pinned mTLS, with `LeaderAuthority` quorum `read_index` and lease fencing, monotonic `lock_seq` anti-reorder, RAII release guards, remote-first acquisition, 60s default lease capped at 300s with `ttl / 3` background renewal, immediate lost-lease transaction abort, fail-closed partition key routing, honoring `innodb_lock_wait_timeout`). Multi-Raft commit `Plan`s carry per-key conflict baselines so cross-node `READ COMMITTED` and `REPEATABLE READ + FOR UPDATE` validate accurately. Interactive deadlocks (`ERR 1213`) trigger InnoDB-compatible full-transaction rollback; un-locked concurrent writes to the same row under `REPEATABLE READ` follow MVCC first-committer-wins (`ERR 1020`) without InnoDB gap locks.
- **Atomic Batch Transactions (`/v1/tx/batch`)**: Single-shard batches take the **1PC fast path**; multi-shard batches execute **Percolator 2PC / Async Commit** with atomic `X-SimpleDB-Tx-Id` receipts, `Idempotency-Key` replay, and automatic orphan lock recovery.
- **Interactive Global Transactions (`POST /v1/tx/begin`)**: Supports `repeatable_read`, `strict_snapshot`, and `read_committed`, with zero-decode in-place row patching on non-indexed PK updates and batched background 2PC secondary completion.
- **Co-Located `LOCAL` Indexes, Generalized OLAP Optimizer & Wide-Table HTAP**: Non-unique and partition-key-covering `UNIQUE` B-tree secondary indexes plus JSON `Inverted` indexes co-locate with their owning base rows on the same partition shard (eliminating 2PC on bulk loads and single-partition DML, unlocking business-table `FastWrite`/`FastBatchInsert` and raw-byte `patch_encoded_row`, with single-shard sequential short-circuit scans on Range-partitioned equality lookups). The distributed OLAP optimizer is fully generalized with online SST row-count estimation, general scalar subquery decorrelation & outer-to-inner simplification, DP join ordering, CSE scan/agg reuse, `RuntimeFilter` chain pushdown, composable `CompoundPlan`, eager join partial aggregation, generalized `PeerGroups`, disk-spilling partitioned hash joins (bounded by query memory quotas and a 1 GiB temp-file cap), and two-stage partial aggregation (including `BIT_AND`/`BIT_OR`/`BIT_XOR`). Wide-table SST v4.1 PAX v2 scales to **1,024 columns** with **64-column** `BlockZoneMap` pruning and vectorized `Float64`, division, and multi-column (`> 4`) `GROUP BY`. Complex partitioned read shapes not yet pushed down automatically execute via a QoS-bounded `SqlEngine`-over-`Store` unified fallback.
- **High-Throughput Batch Ingestion**: Multi-row `INSERT` batches pack into `FastBatchWave` Raft entries with single-lock SST-range existence pruning and atomic leader-side uniqueness checks, including tables with `STORED` JSON generated columns, co-located secondary B-tree indexes, and batch-prewarmed JSON inverted indexes.
- **History GC, Logical Dumps & S3 Disaster Recovery**: Advance MVCC history watermarks via `simpledb cluster gc-native`, export logical snapshots via `/v1/dump/sessions` (including partitioned tables) or `mysqldump --single-transaction`, and validate or rebuild clusters from S3 via `verify-native-base`, `inspect-archive`, and `restore-native`.

---

## 11. SimpleDB Studio

SimpleDB Studio is the built-in web console (Console UI). Start the server and open [http://127.0.0.1:8000/ui](http://127.0.0.1:8000/ui). For another instance, append `/ui` to its HTTP or HTTPS address. No separate frontend deployment is required. If Studio opens in Chinese, click **EN** at the top right.

### 11.1 Run your first query

Click **+** in the editor tab bar and paste the following SQL into the blank tab. Place the cursor inside the statement and click the yellow **Run** button. The grid below the editor should show one row with `5` in the `total` column.

```sql
SELECT 2 + 3 AS total;
```

The first tab opens with a sample script. **Use Run all on that script only in a test database.** It creates the `events` table and an index, inserts four rows, then selects records for `Shanghai`. Each subsequent run inserts another four rows.

### 11.2 Connect and sign in

1. Click the connection name in the top bar to open **Connection Settings**. Leave the endpoint blank to use the node serving Studio. Both the tenant and database initially use `default`. Switch databases in the top bar.
2. Leave the API key blank for a local instance with authentication disabled. Otherwise, enter an API key or select **OIDC SSO / JWT** to sign in or paste a JWT. Omit the `Bearer` prefix when entering a token.
3. Click **Test Connection**, then **Save**. The test checks node health through `/v1/health`. It does not verify table access. If you are connected but a table is missing, check the tenant, database and permissions of the current identity, then refresh **Schema**.

By default, credentials last only for the current browser tab's session. Enabling persistence also saves them in `localStorage`. Studio stores editor tabs, including SQL and parameter values, query history and custom snippets in the browser. Avoid entering sensitive data on shared devices.

### 11.3 Browse the schema and reuse SQL

- In **Schema**, filter by table, column or index name. Expand a table to inspect its columns and indexes. Hover over a table to view its DDL, insert its name or click **Preview 100 rows** to run `SELECT … LIMIT 100` in a new tab.
- In **History**, search by SQL text, star queries or load them into the editor. Check the target database and active transaction before running a query again.
- In **Snippets**, open a built-in template or save SQL for reuse. In an empty database, loading the sample script replaces the current tab's contents. Save your draft first.

### 11.4 Choose a run mode and bind parameters

| Action | What runs |
| --- | --- |
| Run / Run Selection | The selected SQL, or the statement at the cursor if nothing is selected. |
| Run all | Every statement in the current tab, in order. In autocommit mode, an error leaves earlier committed writes in place. |
| Run menu → Run All (Atomic Tx) | Multiple statements in one transaction. Use this for writes that must succeed together. Unavailable during an interactive transaction or Time Travel. |
| Run menu → Stream (NDJSON) | The selection or current statement, with rows displayed as they arrive. The browser retains received rows, so use `LIMIT` for large tables. |

To try bound parameters, enter this query in a new tab. Click **Params → Raw JSON Array**. Replace the entire default value `[]` with `[2, 3]`, then click **Run**. Studio binds the two values to the `?` placeholders in order. The result is again `5`.

```sql
SELECT ? + ? AS total;
```

You can also set the type and value of each parameter in the form. Multi-statement batches and **Explain** do not use values from the parameter panel. Run parameterized statements individually and substitute sample literals when inspecting a plan.

### 11.5 Inspect results, query plans and exports

After running a script, switch between individual results in the results pane. The status bar shows connection health, LSN and query timings. Click **Explain** to inspect the access path, chosen index and raw EXPLAIN JSON.

- Click a column header to cycle through ascending, descending and original order. Filtering applies only to the returned rows. The selected cell follows its record when sorting. Filtering out the record closes the inspector.
- Click a cell for details. In the sample table's `payload` column, search the JSON tree for a key or value and insert a path expression into the editor.
- **Export** uses the **filtered rows in their current order**. Download CSV, JSON, JSONL or SQL INSERT statements, or copy TSV or a Markdown table. Clear the filter to export every row returned by the query. A preview is still limited to 100 rows.

### 11.6 Transactions, savepoints and Time Travel

To review changes before committing, choose an isolation level, set **Read-Only** as needed and click **Begin Tx**. In narrow windows, open **Transaction settings** to see these options. **All editor tabs on the same Studio page share the active transaction.**

1. Run a write and check the result with `SELECT`. Create a savepoint before making further edits. Roll back to that savepoint to undo only the later changes.
2. Click **Commit** to keep your changes or **Rollback** to discard the transaction. DDL on regular tables or indexes commits earlier writes first. A subsequent rollback cannot undo those writes.
3. To compare historical data, finish the transaction and open **Time Travel** in the top bar. Enter a retained LSN and click **Apply**, or select a recent session LSN directly. When the read-only snapshot banner appears, rerun the query. Click **Exit Time Travel** and rerun it to see current data.

### 11.7 Shortcuts and troubleshooting

Press `Ctrl+Enter` to run the current statement or selection, `Ctrl+Shift+Enter` to run the entire tab and `Ctrl+E` to explain a query. On macOS, use `⌘` instead of `Ctrl` for these three shortcuts. Use `Shift+Alt+F` to format SQL and `Esc` to close menus and dialogs. The top right has the shortcut list, language switch and light/dark theme toggle. Drag a divider or focus it and press the arrow keys to resize a pane.

- **Did my write succeed after I clicked Stop or lost the connection?** Stopping the wait for a response does not establish that the write rolled back. Check the data before retrying. If you have the transaction receipt ID, look it up with `GET /v1/tx/status/{tx_id}`.
- **What should I do if Studio reports “Cluster identity changed”?** Record any pending request keys before clicking **Reconnect** and authenticating again. The transaction status endpoint requires a transaction receipt ID. Do not pass a pending request key as the ID.
