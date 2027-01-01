<div align="center">

# 🦀 SimpleDB

### Cloud-Native, Multi-Tenant OLTP SQL & JSON Database — Single-Node or Native Multi-Raft

*Written in Rust (Edition 2024) · Zero External Coordinators (No etcd) · Multi-Cloud Object-Storage LSM · Native Multi-Raft Consensus · Horizontal Partitioning & Percolator 2PC/Async Commit · True CBO MySQL-Dialect SQL · RBAC & OIDC SSO · Embedded Studio UI*

[![Release](https://img.shields.io/badge/release-v2.6.0-blue?style=flat-square&logo=github)](https://github.com/SamuelSupe/simpledb/releases/tag/v2.6.0)
[![CI](https://img.shields.io/github/actions/workflow/status/SamuelSupe/simpledb/ci.yml?style=flat-square&logo=githubactions&label=CI)](https://github.com/SamuelSupe/simpledb/actions/workflows/ci.yml)
[![Rust](https://img.shields.io/badge/Rust-Edition%202024-orange?style=flat-square&logo=rust)](https://www.rust-lang.org/)
[![Storage](https://img.shields.io/badge/Storage-S3%20%7C%20GCS%20%7C%20Azure%20%7C%20OSS%20%7C%20R2%20(OpenDAL)-2ea44f?style=flat-square)](https://opendal.apache.org/)
[![Protocol](https://img.shields.io/badge/Protocol-HTTP%2F2%20%7C%20MySQL%20v10%20Proxy%20%2B%20TLS%201.3-6f42c1?style=flat-square)](docs/openapi.json)
[![Consensus](https://img.shields.io/badge/Mode-Single--Node%20%7C%20Native%20Multi--Raft-0969da?style=flat-square)](docs/NATIVE_CLUSTER.md)
[![License](https://img.shields.io/badge/License-Apache--2.0-lightgrey?style=flat-square)](https://www.apache.org/licenses/LICENSE-2.0)

[**English User Guide**](docs/USER_GUIDE_EN.md) · [**中文使用文档**](docs/USER_GUIDE.md) · [**Multi-Raft Architecture**](docs/NATIVE_CLUSTER.md) · [**Kubernetes Operations**](docs/NATIVE_OPERATIONS.md) · [**Changelog**](CHANGELOG.md) · [**OpenAPI 3.1 Spec**](docs/openapi.json) · [**SimpleDB Studio UI**](ui/)

</div>

---

**SimpleDB** is a cloud-native, multi-tenant MySQL-compatible OLTP SQL & JSONB database built from the ground up in Rust. One unified `simpledb` binary supports two clean deployment modes with **zero external coordinator dependencies (no etcd, no separate router or TSO daemon)**:

1. **Single-Node Mode (`simpledb standalone` / `simpledb primary`)** — Direct single-process server backed by `memory://`, `file://`, or multi-cloud object storage (`s3://`, `gs://`, `azblob://`, `oss://`, `r2://`) via [Apache OpenDAL](https://opendal.apache.org/), with full MVCC ACID transactions, SQL Workbench (**SimpleDB Studio** at `/ui`), logical `dump`/`load`, and offline streaming PITR.
2. **Native Multi-Raft Mode (`simpledb server` + `simpledb cluster`)** — Distributed N-node peer-to-peer cluster where each node runs a fused server hosting Meta and Data Raft groups (configurable **1, 3, or 5** persistent voters per group on `raft-rs` + pluggable `WalBackend` / Raft Engine), providing horizontal table partitioning (`HASH` / `KEY` / `RANGE` / `RANGE COLUMNS` / `LIST`), cross-shard Percolator 2PC & 1-RTT Async Commit, Data-group Raft Leader coordinated distributed row locking, Native tenant deletion & cross-shard space reclamation, transparent distributed SQL, online membership changes & rolling upgrades, and S3 disaster recovery (`balanced` async backup or `strict` zero-loss S3 protection).

---

## ✨ Highlights

**New in [v2.6.0](https://github.com/SamuelSupe/simpledb/releases/tag/v2.6.0)** · [Architectural generalization, 1/3/5-voter Raft, Native tenant drop & wide-table HTAP](CHANGELOG.md#260---2027-01-01) · [Three-node benchmarks](https://samuelsupe.github.io/simpledb/en/docs/benchmark.html) · [Multi-Raft architecture](https://samuelsupe.github.io/simpledb/en/docs/cluster.html#part-12)

<table>
  <tr>
    <td width="50%" valign="top">
      <h3>🧱 Multi-Cloud LSM Storage &amp; SST v4.1 PAX</h3>
      <ul>
        <li><b>Native Multi-Cloud Object Storage (OpenDAL 0.59)</b>: <code>s3://</code> (AWS S3 / MinIO), <code>gs://</code> (GCS), <code>azblob://</code> (Azure Blob), <code>oss://</code> (Alibaba OSS), <code>r2://</code> (Cloudflare R2), <code>file://</code>, and <code>memory://</code>.</li>
        <li><b>Multi-Level Leveled Compaction</b> (<code>L0 → L4</code>) with <b>Compaction I/O Rate Limiting</b> (<code>CompactionIoLimiter</code>), wide-table SST v4.1 PAX v2 columnar blocks (up to <b>1,024 columns</b>) with <b>64-column</b> <code>BlockZoneMap</code> pruning, vectorized <code>Float64</code> / division / multi-key <code>GROUP BY</code>, and bottommost tombstone, dropped-tenant &amp; idempotency GC.</li>
        <li><b>Block-Streaming K-Way Merge (Fwd &amp; Rev)</b> with lazy block Range-Gets, <code>O(LIMIT)</code> early stop, and <b>O(1)-memory streaming PITR</b>.</li>
        <li><b>Early Lock Release (ELR) &amp; Pipelined Group Commit</b> with strict <code>X-DB-Durable-LSN</code> watermarks and tiered L1 + sharded L2 disk cache.</li>
      </ul>
    </td>
    <td width="50%" valign="top">
      <h3>🔒 Native Multi-Raft &amp; Cross-Shard Percolator 2PC</h3>
      <ul>
        <li><b>Zero External Coordinator &amp; Configurable 1/3/5 Voters</b>: Native Meta Raft group (catalog, placement, TSO windows, GC floor, membership) + Data Raft groups (pluggable <code>WalBackend</code>, adaptive <code>fsync</code> EWMA batching, LSM engines) with <b>1, 3, or 5</b> configurable voters per group (<code>init-native --voters</code>), Meta <code>security_epoch</code> lease + 2-phase push invalidation (0-RTT <code>allow_lazy</code> for Auth/OIDC, all tenants &amp; non-Meta nodes), and Native Multi-Raft tenant deletion &amp; cross-shard space reclamation.</li>
        <li><b>Isolation, Distributed Locking &amp; Deadlock Semantics</b>: <code>ReadCommitted</code>, <code>RepeatableRead</code> (default), and <code>StrictSnapshot</code> (reported as <code>STRICT-SNAPSHOT</code>, never disguised as <code>SERIALIZABLE</code>, which is explicitly rejected with <code>ERR 1235</code>) with unified per-key conflict baselines across single-node and cross-node paths, Data-group Raft Leader coordinated row locking over internal-only peer RPC with automatic lease renewal and fail-closed routing (<code>FOR UPDATE</code> / <code>FOR SHARE</code> / <code>LOCK IN SHARE MODE</code> / <code>NOWAIT</code> / <code>SKIP LOCKED</code>), and InnoDB-compatible full-transaction rollback on deadlock (<code>ERR 1213</code>).</li>
        <li><b>Cross-Shard 2PC &amp; 1PC Fast Path</b>: Monotonic HLC Global TSO (<code>simpledb-tso</code>), single-shard 1PC (including <code>Mode::Strict</code> <code>FastWriteOp</code>), <code>FastBatchWave</code> &amp; hot-key folded <code>sync::Lane</code>-aligned wave batching, 2 KiB WAL batch compression, leader-lease lock-free point reads, cross-shard Percolator 2PC / Async Commit with batched <code>Decide</code>/<code>Complete</code> waves, O(1) bucket-tagged UUIDv4 receipts (<code>GET /v1/tx/status/{tx_id}</code> &amp; <code>POST /v1/recovery/lookup</code>), and orphan lock recovery.</li>
        <li><b>S3 Disaster Recovery (<code>balanced</code> &amp; <code>strict</code>)</b>: Verifiable S3 baselines, incremental archive chains, and full cluster rebuild from S3 alone without surviving local disks.</li>
      </ul>
    </td>
  </tr>
  <tr>
    <td width="50%" valign="top">
      <h3>⚡ True CBO, Distributed SQL &amp; JSONB Engine</h3>
      <ul>
        <li><b>Transparent Global SQL, Co-Located Indexes &amp; General OLAP Optimizer</b>: <code>HASH</code>/<code>KEY</code>/<code>RANGE</code>/multi-column <code>RANGE COLUMNS</code>/<code>LIST</code> partitioning (up to 8,192 partitions per table) with partitioned <code>AUTO_INCREMENT</code> and <code>ADD</code>/<code>DROP</code>/<code>TRUNCATE PARTITION</code>, partition pruning, co-located <code>LOCAL</code> non-unique &amp; <code>UNIQUE</code> B-tree and JSON <code>Inverted</code> indexes with business-table <code>FastWrite</code> / raw-byte <code>patch_encoded_row</code>, batched <code>IN (...)</code> point-read pushdown, generalized distributed OLAP optimizer (online SST row-count estimation, DP join ordering, CSE scan/agg reuse, <code>RuntimeFilter</code> chain pushdown, scalar decorrelation, composable <code>CompoundPlan</code>, two-stage aggregations &amp; eager partial agg), unified read fallback, and <code>EXPLAIN DISTRIBUTED</code>.</li>
        <li><b>Table Statistics &amp; True CBO</b>: <code>ANALYZE TABLE</code> + background auto-sampling (NDV, MCV, 32-bucket histograms), cost-based multi-index selection, index hints (<code>USE</code>/<code>FORCE</code>/<code>IGNORE INDEX</code>) &amp; <code>INVISIBLE</code> indexes, covering index scans, and <b>Hash Join / Merge Join / INLJ</b> selection.</li>
        <li><b>MySQL 8.0 / 8.4 SQL &amp; Metadata Parity</b>: Unified <code>8.4.4-SimpleDB-...</code> version, CLDR 30.0.3 / MySQL 8.4 multi-level UCA 9.0.0 (<code>utf8mb4_0900_ai_ci</code>/<code>as_ci</code>/<code>as_cs</code>), distinct <code>utf8mb3_*</code> &amp; official <code>latin1_*</code> collations (default <code>utf8mb4_general_ci</code>) with strict <code>COLLATE</code> validation, full ~597 IANA time zones (<code>chrono-tz</code>) with historical DST &amp; host <code>SYSTEM</code>, <code>DECIMAL(65,30)</code> &amp; numeric <code>TIME(fsp)</code>, MySQL coercion &amp; left-to-right <code>UPDATE</code>/<code>ODKU</code>, <code>LATERAL</code> &amp; <code>JSON_TABLE</code>, correlated subquery unnesting, clean MySQL <code>SIGNAL SQLSTATE</code> triggers with <code>IF</code>/<code>ELSEIF</code>, <b>24 standard MySQL 8.0/8.4 <code>INFORMATION_SCHEMA</code> tables</b> (plus <code>statement_stats</code>), exact MySQL 8.0 <code>SHOW</code> schemas, and AST/Schema-Binder Prepared Statements with RBAC checks.</li>
        <li><b>Semi-Structured JSONB &amp; Compiled Fast Paths</b>: Compiled OLTP point paths, covering JSON inverted &amp; multi-valued indexes, compiled JSON Schema <code>CHECK</code>, recursive CTEs, window functions, FKs, views &amp; triggers.</li>
      </ul>
    </td>
    <td width="50%" valign="top">
      <h3>🌐 Multi-Tenant QoS, RBAC, OIDC SSO &amp; K8s</h3>
      <ul>
        <li><b>Fine-Grained DB/Table RBAC &amp; OIDC/JWT SSO</b>: ReadOnly/DML/DDL/Admin role separation, custom per-tenant roles &amp; wildcard grants, immediate cross-node key revocation &amp; suspension enforcement, invoker ∩ definer trigger ceilings, SSRF-hardened <code>HS256</code>/<code>RS256</code>/<code>ES256</code> OIDC/JWKS verification, plus <b>Studio UI OIDC PKCE &amp; JWT login</b>.</li>
        <li><b>Multi-Tenant QoS Governance</b>: Per-tenant QPS, concurrency, working-memory quotas (<code>max_query_memory_bytes</code> / <code>max_tenant_memory_bytes</code>), and statement timeouts (<code>X-DB-Timeout-Ms</code> &amp; <code>/*+ MAX_EXECUTION_TIME(N) */</code>).</li>
        <li><b>Kubernetes Native Multi-Raft Ready</b>: Multi-stage <code>Dockerfile</code>, StatefulSet manifests &amp; automated rolling-upgrade tooling under <a href="deploy/native/k8s/"><code>deploy/native/k8s/</code></a>, and graceful leadership drain on <code>SIGTERM</code>.</li>
        <li><b>Production Observability &amp; Security</b>: TLS 1.3 / mTLS (SQL &amp; peer RPC), HMAC-authenticated Raft transport with 125s sharded replay protection, zero-TSO pre-auth, same-origin default CORS (<code>SIMPLEDB_CORS_ALLOWED_ORIGINS</code>), CSP-hardened <code>/ui</code> &amp; <code>/v1/docs</code>, Prometheus metrics, OTel tracing, and redacted slow-query / audit logs.</li>
      </ul>
    </td>
  </tr>
</table>

---

## 🏗️ System Architecture

```mermaid
flowchart TB
    subgraph Clients["Clients & Tooling"]
        SDK["Zero-Dep SDKs\nRust · Go · Java · TS (Drizzle/Prisma) · Python (SQLAlchemy)"]
        Studio["SimpleDB Studio (/ui)\n& simpledb-cli"]
    end

    subgraph SingleNode["Mode 1: Single-Node (standalone / primary)"]
        SN["simpledb standalone / primary\nSQL Engine · CBO · MVCC Txn · RBAC/OIDC · Group-Commit LSM"]
    end

    subgraph MultiRaft["Mode 2: Native Multi-Raft Cluster (simpledb server × N)"]
        N1["Node 1 (Fused Server)\nHTTP/2 SQL · Dist Planner · Percolator 2PC\nMeta Raft + Data Raft Voters · Raft Engine WAL"]
        N2["Node 2 (Fused Server)\nHTTP/2 SQL · Dist Planner · Percolator 2PC\nMeta Raft + Data Raft Voters · Raft Engine WAL"]
        N3["Node 3 (Fused Server)\nHTTP/2 SQL · Dist Planner · Percolator 2PC\nMeta Raft + Data Raft Voters · Raft Engine WAL"]
    end

    subgraph Storage["Durable Storage & S3 Backup"]
        ObjStore[("Object Storage / LocalFS (Apache OpenDAL 0.59)\nS3 · GCS · Azure Blob · OSS · R2 · LocalFS · Memory\nSST v4.1 PAX (L0–L4) · WAL / S3 Recovery Roots · Archives")]
    end

    SDK & Studio -->|"HTTP/1.1 & HTTP/2 · TLS 1.3 / mTLS"| SN
    SDK & Studio -->|"HTTP/1.1 & HTTP/2 · TLS 1.3 / mTLS"| N1 & N2 & N3
    N1 <-->|"mTLS + HMAC-SHA256 Raft & Internal RPC"| N2
    N2 <-->|"mTLS + HMAC-SHA256 Raft & Internal RPC"| N3
    N1 <-->|"mTLS + HMAC-SHA256 Raft & Internal RPC"| N3
    SN -->|"WAL · Flush · Compaction"| ObjStore
    N1 & N2 & N3 -->|"SST v4.1 PAX · S3 Recovery Root (Balanced / Strict)"| ObjStore
```

---

## 🚀 Quick Start

### Prerequisites

- **Rust toolchain** supporting **Edition 2024** (`rustc >= 1.85`) plus standard build tools (`protobuf-compiler`, `libprotobuf-dev`, `cmake`, and a C toolchain for `raft-proto` / `aws-lc-rs`). **Zero external runtime coordinators (no etcd)** are required.

### 1. Build from Source

```bash
git clone https://github.com/SamuelSupe/simpledb.git
cd simpledb
cargo build --release --bin simpledb --bin simpledb-cli --bin simpledb-mysql-proxy
```

### 2. Single-Node Quick Start (30 Seconds)

Launch a single-node SimpleDB server with embedded **SimpleDB Studio** in one command:

```bash
./target/release/simpledb standalone \
  --listen 127.0.0.1:8000 \
  --storage file:///tmp/simpledb-demo
```

Open [SimpleDB Studio](http://127.0.0.1:8000/ui) and follow the console guide in [English](docs/USER_GUIDE_EN.md#11-simpledb-studio) or [中文](docs/USER_GUIDE.md#11-simpledb-studio) to run a query, inspect JSON and export results.

You can also explore the [interactive API docs](http://127.0.0.1:8000/v1/docs) or query directly with `curl`.

```bash
# Create a table & insert rows (returns X-DB-LSN & X-DB-Durable-LSN)
curl -s http://127.0.0.1:8000/v1/query \
  -H 'Content-Type: application/json' \
  -d '{"sql": "CREATE TABLE users (id BIGINT PRIMARY KEY, name VARCHAR(64), meta JSON)"}'

curl -i -s http://127.0.0.1:8000/v1/query \
  -H 'Content-Type: application/json' \
  -d '{"sql": "INSERT INTO users VALUES (1, '\''Alice'\'', '\''{\"plan\":\"pro\",\"score\":99}'\'')"}'

# Causal Read-Your-Writes query
curl -s http://127.0.0.1:8000/v1/query \
  -H 'Content-Type: application/json' \
  -H 'X-DB-Min-LSN: 2' \
  -d '{"sql": "SELECT name, meta->'\''$.plan'\'' AS plan FROM users WHERE id = 1"}'
```

For production single-node deployments with full JSON configuration (`StorageConfig`, `TxnConfig`, `AuthConfig`, `OidcConfig`, `DiagnosticsConfig`, `TlsConfig`, `AuditSinkConfig`, `OtelConfig`), use `simpledb primary --config simpledb.json`.

<details>
<summary><b>Example <code>simpledb.json</code> configuration file (Single-Node)</b></summary>

```json
{
  "cell_id": "node-1",
  "storage": {
    "object_store": { "LocalFs": { "root": "/var/lib/simpledb/data" } },
    "group_commit_interval_ms": 5,
    "local_append_wal": false,
    "adaptive_group_commit": true,
    "readable_snapshots": true,
    "wal_max_pending_transactions": 1024,
    "wal_max_pending_bytes": 67108864,
    "wal_max_pending_tenant_bytes": 33554432,
    "wal_max_pending_age_ms": 1000,
    "memtable_size_bytes": 16777216,
    "block_cache_bytes": 268435456,
    "local_disk_cache_dir": "/var/cache/simpledb/l2",
    "compaction_io_limit_bytes_per_sec": 67108864,
    "gc_grace_period_secs": 300
  },
  "txn": {
    "lock_wait_timeout_ms": 5000,
    "interactive_tx_idle_ttl_secs": 30,
    "idempotency_ttl_secs": 600
  },
  "auth": {
    "auth_enabled": true,
    "admin_token": "replace-with-strong-secret"
  },
  "oidc": {
    "enabled": true,
    "issuer": "https://idp.example.com",
    "audience": "simpledb-studio",
    "client_id": "simpledb-studio",
    "admin_role": "simpledb_admin"
  },
  "diagnostics": {
    "slow_query_threshold_ms": 100
  }
}
```

</details>

### 3. Native Multi-Raft Distributed Cluster (3+ Nodes)

Validate a cluster specification, generate a shared 32-byte peer key, and bootstrap three fused Multi-Raft nodes (`--bootstrap` on initial bring-up only; omit `--bootstrap` on restarts):

```bash
# 1. Validate cluster spec offline
./target/release/simpledb cluster validate-native --file deploy/native/cluster.example.json

# 2. Generate a random 32-byte cluster peer HMAC key
head -c 32 /dev/urandom > /tmp/peer.key

# 3. Bootstrap each node with its private durable volume & shared S3 recovery prefix
./target/release/simpledb server \
  --file deploy/native/cluster.example.json \
  --node-id 1 \
  --store /var/lib/simpledb/node-1 \
  --peer-key /tmp/peer.key \
  --bootstrap

# 4. Inspect live Raft group terms, leaders, applied indices & stream protection status
./target/release/simpledb cluster native-status \
  --file deploy/native/cluster.example.json \
  --node-id 1 \
  --peer-key /tmp/peer.key
```

See [**Multi-Raft Cluster Architecture & Operations**](docs/NATIVE_CLUSTER.md) for S3 `balanced` vs `strict` modes, mTLS peer configuration, MVCC GC (`gc-native`), membership changes (`membership`), graceful retirement (`retire-native`), and full S3 cluster rebuild (`restore-native`).

### 4. Kubernetes Deployment (Native Multi-Raft)

SimpleDB ships with a multi-stage [`Dockerfile`](Dockerfile) and production Kubernetes StatefulSet manifests and automation tooling under [`deploy/native/k8s/`](deploy/native/k8s/):

```bash
docker build -t simpledb:v2.6.0 .
```

Publish the image to a registry your cluster can reach and replace the example image reference in the [MySQL proxy manifest](deploy/native/k8s/mysql-proxy.yaml) with your image digest.

See [**Native Kubernetes Deployment & Controlled Upgrades**](docs/NATIVE_OPERATIONS.md) for host inventory anti-affinity, Secret/PKI setup, zero-downtime rolling upgrades, and scaling workflows.

### 5. MySQL Wire-Protocol v10 Proxy (Optional)

Connect standard MySQL clients (`mysql` CLI, `mysqldump --single-transaction`, Go `go-sql-driver/mysql`, Node `mysql2`, Python `pymysql`/`mysqlclient`, JDBC, ORMs) through the stateless `simpledb-mysql-proxy` (or `simpledb mysql-proxy`). The proxy reports unified version `8.4.4-SimpleDB-...` and supports AST/Schema-Binder `COM_STMT_PREPARE` metadata & RBAC/table validation, `COM_STMT_FETCH` server-side cursors, `COM_CHANGE_USER`, atomic streaming `LOAD DATA LOCAL INFILE` (`SET`/`@var`/`PARTITION`), 64 MiB binary BLOB parameters (`SDQ1`) with `SDB3`/`SDM2` binary response framing, enriched `ColumnDefinition41`, `CLIENT_FOUND_ROWS`, `SET FOREIGN_KEY_CHECKS=0`, `SET time_zone` (~597 IANA zones with historical DST), and `GET_LOCK(name, timeout > 0)`:

```bash
./target/release/simpledb-mysql-proxy \
  --listen 127.0.0.1:3306 \
  --admin-listen 127.0.0.1:9306 \
  --upstream http://127.0.0.1:8000

# Connect with standard MySQL CLI
mysql -h 127.0.0.1 -P 3306 -u root --protocol=TCP -e "SELECT VERSION(), 1 + 1;"
```

For Native Multi-Raft clusters, pass `--upstream https://simpledb-sql:8080 --upstream-tls-ca /run/db/ca.crt --require-native` (see [`deploy/native/k8s/mysql-proxy.yaml`](deploy/native/k8s/mysql-proxy.yaml)). See the [MySQL 8.0 / 8.4 Compatibility Matrix & Cloud-Native Boundaries](docs/USER_GUIDE_EN.md#57-mysql-80--84-compatibility-matrix) ([中文](docs/USER_GUIDE.md#57-mysql-80--84-兼容矩阵)) for full dialect details and intentional cloud-native non-goals.

---

## 📦 Workspace Architecture

SimpleDB is organized into **13 focused Rust crates** plus embedded Studio UI and 5 zero-dependency SDKs:

| Crate | Responsibilities |
|---|---|
| [`simpledb-common`](crates/simpledb-common) | Mem-comparable key/datum codecs, binary JSONB engine, compiled JSON Schema validator, `GlobalTs`, `ClusterSpec`, `NodeFileConfig`, TLS & error types |
| [`simpledb-consensus`](crates/simpledb-consensus) | Native Multi-Raft runtime built on `raft-rs` 0.7 and Raft Engine 0.4, ReadIndex batching, snapshot streaming, and HMAC-SHA256 peer transport |
| [`simpledb-tso`](crates/simpledb-tso) | Monotonic Hybrid Logical Clock Global Timestamp Oracle (`TsoServer`, `TsoWindowBackend`) for distributed snapshots, Percolator 2PC, and Async Commit |
| [`simpledb-storage`](crates/simpledb-storage) | S3/FS/Memory LSM engine (MemTable, SST v4.1 PAX, Bloom filters, L1+L2 sharded cache), Percolator MVCC (`CellLockTable`), zero-copy clipped split SSTs, streaming K-Way merge, Leveled Compaction (`L0–L4`), WAL (`SMDBWAL4`), streaming PITR, and S3 Multi-Raft backup/restore |
| [`simpledb-txn`](crates/simpledb-txn) | 3-tier MVCC transaction manager, 64-shard tenant-partitioned lock & deadlock manager, two-phase provisional locking, undo-log spill-to-disk, nested `SAVEPOINT`, TTL idempotency store |
| [`simpledb-catalog`](crates/simpledb-catalog) | Per-tenant epoch-isolated `moka` schema catalog, distributed `GlobalCatalogCache` & partition specs (`HASH`/`KEY`/`RANGE`), Multi-Raft Meta state machine & membership planner, zero-I/O `TenantRegistry`, views, triggers, sequences |
| [`simpledb-sql`](crates/simpledb-sql) | MySQL-dialect SQL engine: distributed query planner & partial aggregator, multi-tenant compiled `FastPlan`, INLJ & Hash/Merge joins, covering JSON inverted indexes, FK cascades, online `CREATE INDEX`, CTEs, window functions, `EXPLAIN` / `EXPLAIN DISTRIBUTED` |
| [`simpledb-server`](crates/simpledb-server) | HTTP/1.1 & HTTP/2 Axum server, Native Multi-Raft fused node runtime & internal RPC, TLS 1.3 / mTLS, `TxToken` fencing, audit sinks, OTel, Prometheus, `/v1/schema`, `/v1/docs`, `/ui` |
| [`simpledb-router`](crates/simpledb-router) | Native Multi-Raft public HTTP SQL ingress & executor (`native::http`), distributed SQL planning helpers, join/shuffle spill operators, and `WriteSet` / partition routing utilities |
| [`simpledb-mysql-proxy`](crates/simpledb-mysql-proxy) | Independent stateless MySQL wire-protocol v10 proxy (`8.4.4-SimpleDB-...`, `caching_sha2_password`/TLS/RSA-OAEP, AST/Binder `COM_STMT_PREPARE` metadata, `COM_STMT_FETCH` cursors, `COM_CHANGE_USER`, atomic `LOAD DATA LOCAL INFILE`, 64 MiB `SDQ1` uploads + `SDB3`/`SDM2` framing, enriched `ColumnDefinition41`, `mysqldump --single-transaction`, Native `/v1/identity` generation fencing, `/health`, `/ready`, `/metrics`) |
| [`simpledb-bin`](crates/simpledb-bin) | Unified `simpledb` server CLI binary (`standalone`, `primary`, `server`, `cluster`, `mysql-proxy`, `pitr`, `wal-export`, `bench-inproc`) |
| [`simpledb-cli`](crates/simpledb-cli) | Interactive SQL shell, pinned-snapshot paginated SQL/JSONL `dump` (atomic publish) & idempotent `load`, HTTP OLTP benchmark runner |
| [`simpledb-sdk`](crates/simpledb-sdk) | Official Rust client SDK with automatic RYW tracking, idempotent retries, RAII transactions & mTLS |

---

## 🌍 Multi-Language SDKs & ORM Adapters

Every SDK ships with **zero third-party runtime dependencies** and supports causal RYW (`X-DB-Min-LSN`), idempotent retries, streaming NDJSON queries, interactive transactions, `SAVEPOINT`, binary `$smdb_hex` values, and TLS/mTLS:

| Language / Runtime | Package / Directory | ORM / Ecosystem Adapters |
|---|---|---|
| **Rust** | [`crates/simpledb-sdk`](crates/simpledb-sdk) | Native async Tokio / RAII transactions |
| **TypeScript / Edge** *(Node, Deno, Bun, Workers)* | [`sdks/typescript`](sdks/typescript) | **Drizzle ORM** & **Prisma** driver adapters |
| **Python 3.9+** | [`sdks/python`](sdks/python) | **PEP 249 DB-API 2.0** & **SQLAlchemy** dialect |
| **Go** | [`sdks/go`](sdks/go) | Native `context.Context` client & transactional handle |
| **Java 17+** | [`sdks/java`](sdks/java) | Pure `java.net.http.HttpClient` zero-dependency client |

---

## 🔌 Key HTTP Protocol Headers & Endpoints

| Header / Endpoint | Purpose |
|---|---|
| `X-DB-Tenant` / `X-DB-Database` | Multi-tenant namespace and database selection |
| `X-DB-Min-LSN` / `X-DB-As-Of-LSN` | Causal Read-Your-Writes barrier & MVCC time-travel snapshot reads |
| `X-DB-LSN` / `X-DB-Durable-LSN` | Visible commit LSN (64-bit TSO watermark on Multi-Raft nodes) and confirmed durable LSN returned on responses |
| `X-DB-Cluster-UUID` / `X-DB-Generation` | Cluster identity & generation binding headers on Multi-Raft nodes (`GET /v1/identity`) |
| `X-SimpleDB-Tx-Id` / `GET /v1/tx/status/{tx_id}` · `POST /v1/recovery/lookup` | Atomic transaction receipt ID, commit-outcome reconciliation, and cross-generation receipt lookup |
| `X-Tx-Id` / `Idempotency-Key` | Transaction token & exactly-once write replay key |
| `X-DB-Timeout-Ms` | Per-request SQL execution timeout in milliseconds (also supported via `timeout_ms` or `/*+ MAX_EXECUTION_TIME(N) */`) |
| `POST /v1/prepare` · `POST /v1/execute` | AST + Schema-Binder Prepared Statement cache with prepare-time RBAC checks and AST `route_template` hints (`GET /v1/prepare`, `DELETE /v1/prepare/{stmt_id}`) and configurable request body limits (`ServerOptions.max_query_body_bytes` / `max_compressed_body_bytes`) |
| `GET /v1/topology/routes` | Multi-type and composite partition-leader routing hints for direct client and MySQL proxy single-partition dispatch |
| `DELETE /v1/admin/tenants/{slug}` | Safely delete a tenant across single-node or Native Multi-Raft clusters (cluster-wide fencing, atomic catalog purge, `Action::DropTenant` &amp; cross-shard compaction space reclamation) |
| `GET /v1/auth/oidc/config` · `GET /v1/auth/me` | OIDC discovery config for Studio SSO & authenticated principal / RBAC roles inspection |
| `GET/POST/DELETE /v1/admin/tenants/{slug}/roles` | Custom per-tenant DB/table RBAC role management |
| `POST /v1/dump/sessions` · `.../scan` · `DELETE` | Pinned-snapshot, primary-key/`_rowid` budgeted paginated logical dump sessions on single-node and Native Multi-Raft nodes (including partitioned tables with `PARTITION BY` DDL; bounded memory under default 64 MiB quota) |
| `GET /ui` · `GET /v1/schema` | Embedded **SimpleDB Studio** Web Workbench (with OIDC PKCE / JWT login) & RBAC-filtered schema API |
| `GET /v1/docs` · `GET /v1/openapi.json` | Interactive OpenAPI 3.1 documentation explorer & schema |
| `GET /v1/metrics` · `GET /v1/health` · `GET /v1/ready` | Prometheus metrics, health and readiness. Configure a separate listener with `--metrics-bind` and protect scrapes with `SIMPLEDB_METRICS_AUTH_TOKEN` (when auth/OIDC is enabled without a metrics token, `/v1/metrics` fails closed requiring admin authentication). |
| `GET /v1/admin/diagnostics/statements` · `GET /v1/admin/diagnostics/queries` | SQL digest statistics and active queries on the addressed node |

---

## 🧪 Development, Testing & Benchmarks

See the [three-node benchmark report](docs/BENCHMARK_V2.5.3_EN.md) ([中文](docs/BENCHMARK_V2.5.3.md)) for SimpleDB v2.5.3, OceanBase CE and TiDB throughput, P99 latency and resource usage across 27 MySQL workloads.

SimpleDB ships with comprehensive unit, property-based (`proptest`), consensus fault-injection, and end-to-end single-node & Multi-Raft test suites plus GitHub Actions CI (`.github/workflows/ci.yml`) running live **MinIO S3**, **Studio UI**, and **Go/Python/TypeScript/Java SDK** E2E suites:

```bash
# Verify zero external coordinator dependencies
cargo tree --locked --workspace -e normal,build,features

# Strict lint check (zero warnings enforced)
cargo clippy --locked --workspace --all-targets -- -D warnings

# Run full workspace test suite
cargo build --locked --bin simpledb-cli  # used by logical dump and restore tests
cargo test --locked --workspace --no-fail-fast

# Run in-process single-node OLTP micro-benchmarks
./target/release/simpledb bench-inproc --rows 500 --iters 50000

# Export a stopped local append-WAL volume to standard WAL segments
./target/release/simpledb wal-export --storage file:///path/to/private-volume

# Offline streaming PITR restore to a target LSN or RFC 3339 timestamp (single-node volumes)
./target/release/simpledb pitr \
  --source file:///tmp/simpledb-data \
  --target file:///tmp/simpledb-restored \
  --to-lsn 1024
```

---

## 📄 License

Licensed under the [Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0).
