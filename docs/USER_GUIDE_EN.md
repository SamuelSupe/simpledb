# SimpleDB User Guide

[中文版](USER_GUIDE.md) | **English**

> **SimpleDB** is a cloud-native, multi-tenant OLTP SQL database written in Rust (Edition 2024). It uses object storage (S3, local filesystem, or in-memory via Apache OpenDAL) as its durable storage layer, and supports read-write splitting, millisecond etcd v3 or object-store lease auto-failover, MVCC transactions, JSONB inverted & wildcard array indexes, point-in-time recovery (PITR), live multi-cell tenant migration, and zero-dependency multi-language SDKs.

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
| `file:///path/to/dir` | Local filesystem object storage | None |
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
| `X-DB-Timeout-Ms` | Request | Per-request SQL execution timeout in ms (also supported via `timeout_ms` or `/*+ MAX_EXECUTION_TIME(N) */`). |
| `traceparent` / `X-DB-Trace-Id` | Req / Resp | W3C Trace Context propagation and returned trace ID. |
| `X-DB-LSN` / `X-DB-Node-Role` / `X-DB-Execution-Ms` | Response | Executed LSN, serving node role (`primary`/`replica`), and execution time in ms. |
| `X-DB-Tenant-Suspended` | Response | Set to `1` on `403 TenantSuspended` responses so multi-cell Routers selectively trigger cross-cell topology sync and redirect (ordinary RBAC/ReadOnly `403`s omit this header). |

An ordinary autocommit `SELECT` on the Primary can complete at the newest readable snapshot while a later synchronous commit persists. `X-DB-LSN` identifies the snapshot the query used. A request carrying `X-DB-Min-LSN` must read at or above that floor. `X-DB-As-Of-LSN` still selects an exact snapshot. Set `storage.readable_snapshots=false` to restore reads that choose the latest applied snapshot and then wait for persistence.

The Primary checks the WAL queue before assigning a commit LSN. The defaults permit 1,024 pending transactions, approximately 64 MiB globally and 32 MiB per tenant. New writes receive a retryable `503` when the oldest pending write exceeds one second. Set `storage.wal_max_pending_transactions`, `wal_max_pending_bytes`, `wal_max_pending_tenant_bytes`, and `wal_max_pending_age_ms` to change these limits. An age limit of `0` skips the age check. A large transaction may consume the entire applicable byte budget and remains atomic. An asynchronous acknowledgment retains its budget until persistence finishes. Adaptive batching measures the collection interval from the previous synchronous dispatch, so the first write after an idle period can leave immediately. Waiting for an outstanding WAL is bounded by `group_commit_interval_ms`, up to 5 ms. Set `storage.adaptive_group_commit=false` to restore the fixed synchronous batching wait.

`simpledb_wal_admission_rejected_oldest_age_total` counts requests rejected for the age of the oldest pending write while the transaction, global byte and tenant byte budgets still have room. It is a subset of `simpledb_wal_admission_rejected_total`. Several consecutive slow syncs can push the oldest transaction past its age limit even with few pending writes. Compare `simpledb_wal_oldest_pending_us`, `simpledb_wal_pending_transactions` and `simpledb_durable_lsn` when investigating these stalls.

### Prototype append WAL on a private local volume

Stop writes, copy the complete data volume and mount the copy exclusively on one Primary. Set `{"storage":{"local_append_wal":true}}` in the node JSON and run `simpledb primary --config node.json --storage file:///data`. The first open converts the WAL directory on the copy. Use object-store coordination. Keep older binaries, Replicas and HA nodes off this private mount.

One frame holds each synchronous batch, with its original WAL segment, sequence, epoch, checksums and completion marker. The commit coordinator acknowledges the batch after the active file's data sync succeeds. Once the file reaches 2,048 frames or 8 MiB, the next append links it into the sealed directory and syncs that directory before atomically replacing the active file and syncing the volume directory. A large transaction may exceed the soft limit. On Linux the active file is opened with O_DSYNC. A vectored write covers the header, payload and completion marker, and the writer waits for all bytes before confirming the batch. Other platforms explicitly sync the completed frame. Ordinary writes create no per-frame legacy files. GC can remove a fully eligible sealed file directly. Partial GC and offline export first materialize its legacy segments.

In private local append mode the adaptive sequencer drains requests that arrived during the preceding sync before dispatch. Small groups can collect until the configured deadline. Once eight transactions are ready, the sequencer dispatches without waiting for the timer.

Startup validates sealed files and the active journal and rebuilds a per-frame offset index. Recovery may truncate an incomplete final frame in the active file. A corrupt complete frame, a truncated sealed file or a conflict with valid history stops recovery. Startup scanning and index memory grow with retained history. Local volumes containing etcd epoch-indexed history cannot be imported.

Offline PITR can read a stopped append volume directly. Before switching to the legacy write path or v1.8.0, stop the Primary and run `simpledb wal-export --storage file:///data` with the new binary on the private mount. Hand the volume to the older binary after the command succeeds. An interrupted conversion can be retried.


`/v1/metrics` exposes the readable LSN, WAL pending transactions and bytes, oldest pending age, and cumulative time spent in the commit queue, encoding, persistence, and waiting for visibility. Cumulative fields ending in `_us_total` use microseconds.

### 6.2 Data-Plane Endpoints

| Method & Path | Description |
|---|---|
| `POST /v1/query` | Single parameterized query: `{"sql": "SELECT * FROM t WHERE id = ?", "params": [1]}` |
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
