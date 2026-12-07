<div align="center">

# 🦀 SimpleDB

### Cloud-Native, Multi-Tenant OLTP SQL & JSON Database on Object Storage

*Written in Rust (Edition 2024) · S3-Backed Multi-Level LSM · MySQL-Dialect SQL · Zero-Dependency SDKs · Embedded Studio UI*

[![Release](https://img.shields.io/badge/release-v1.2.0-blue?style=flat-square&logo=github)](https://github.com/SamuelSupe/simpledb/releases/tag/v1.2.0)
[![Rust](https://img.shields.io/badge/Rust-Edition%202024-orange?style=flat-square&logo=rust)](https://www.rust-lang.org/)
[![Storage](https://img.shields.io/badge/Storage-S3%20%7C%20FS%20%7C%20Memory%20(OpenDAL)-2ea44f?style=flat-square)](https://opendal.apache.org/)
[![Protocol](https://img.shields.io/badge/Protocol-HTTP%2F2%20%2B%20TLS%201.3%20%2F%20mTLS-6f42c1?style=flat-square)](docs/openapi.json)
[![Coordinator](https://img.shields.io/badge/HA-ObjectStore%20%7C%20etcd%20v3-0969da?style=flat-square)](docs/USER_GUIDE_EN.md)
[![License](https://img.shields.io/badge/License-Apache--2.0-lightgrey?style=flat-square)](https://www.apache.org/licenses/LICENSE-2.0)

[**English User Guide**](docs/USER_GUIDE_EN.md) · [**中文使用文档**](docs/USER_GUIDE.md) · [**Kubernetes Guide**](deploy/k8s/README.md) · [**Changelog**](CHANGELOG.md) · [**OpenAPI 3.1 Spec**](docs/openapi.json) · [**SimpleDB Studio UI**](ui/)

</div>

---

**SimpleDB** is a stateless-compute, object-storage-native OLTP SQL database built from the ground up in Rust. Compute nodes (**Primary**, **Replica**, and **Multi-Cell Router**) share an immutable S3 / filesystem persistence layer via [Apache OpenDAL](https://opendal.apache.org/), delivering strong MVCC ACID transactions, causal Read-Your-Writes (`X-DB-Min-LSN`), millisecond lease failover, streaming point-in-time recovery (PITR), live cross-cell tenant migration, and an embedded SQL Workbench (**SimpleDB Studio**) — all in a single binary with zero external database dependencies.

## ✨ Highlights

<table>
  <tr>
    <td width="50%" valign="top">
      <h3>🧱 S3-Native Multi-Level LSM Storage</h3>
      <ul>
        <li><b>Multi-Level Leveled Compaction</b> (<code>L0 → L1 → L2 → L3 → L4</code>) with byte budgets, overlapping-only merges, and bottommost tombstone / idempotency GC.</li>
        <li><b>Block-Streaming K-Way Merge (Fwd &amp; Rev)</b> (<code>SstCursor</code> / <code>MemCursor</code>) with lazy block Range-Gets and <code>O(LIMIT)</code> early stop.</li>
        <li><b>Early Lock Release (ELR) &amp; Pipelined Group Commit</b> for high-concurrency hot-row OLTP writes with strict <code>X-DB-Durable-LSN</code> guarantees.</li>
        <li><b>Tiered L1 + Sharded L2 Disk Cache</b> (LZ4 + CRC32 blocks, Bloom filters) &amp; <b>O(1)-memory streaming PITR</b>.</li>
        <li><b>Durable LSN Watermark</b> exposed via <code>X-DB-Durable-LSN</code> and <code>simpledb_durable_lsn</code>.</li>
      </ul>
    </td>
    <td width="50%" valign="top">
      <h3>🔒 Orthogonal 3-Tier MVCC &amp; Locking</h3>
      <ul>
        <li><b>3 Isolation Levels</b>: <code>ReadCommitted</code>, <code>RepeatableRead</code> (current-read DML &amp; locking <code>SELECT</code>), and <code>StrictSnapshot</code> (exact write-write SI conflict detection).</li>
        <li><b>Two-Phase Unlocked Pre-Filtering</b> with provisional lock release on predicate miss.</li>
        <li><b>64-Shard Tenant-Partitioned Deadlock Detection</b>, undo-log spill-to-disk, and nested SQL <code>SAVEPOINT</code>.</li>
        <li><b>Non-Blocking Online <code>CREATE INDEX</code></b> with cursor-paginated backfill &amp; automatic crash recovery.</li>
      </ul>
    </td>
  </tr>
  <tr>
    <td width="50%" valign="top">
      <h3>⚡ MySQL-Dialect SQL &amp; JSONB Engine</h3>
      <ul>
        <li><b>Compiled OLTP <code>FastPlan</code></b> for PK point <code>SELECT</code> / <code>INSERT</code> / <code>UPDATE</code> / <code>DELETE</code>.</li>
        <li><b>Index Nested Loop Join (INLJ)</b> (<code>PkLookupJoin</code>, <code>PkPrefixLookupJoin</code>, secondary B-Tree <code>IndexNestedLoopJoin</code>) + empty-driving short-circuit.</li>
        <li><b>Covering Index Scans &amp; <code>ORDER BY DESC LIMIT</code> Sort Elimination</b> (<code>Using index</code> + reverse streaming scans), lightweight CBO <code>INNER JOIN</code> reordering, and <code>O(1)</code> streaming aggregates.</li>
        <li><b>Semi-Structured JSONB</b> with covering inverted &amp; multi-valued indexes, compiled JSON Schema <code>CHECK</code>, CTEs (<code>WITH RECURSIVE</code>), window functions, FKs, views, triggers &amp; <code>EXPLAIN</code>.</li>
      </ul>
    </td>
    <td width="50%" valign="top">
      <h3>🌐 Multi-Cell HA, Studio UI &amp; Security</h3>
      <ul>
        <li><b>Kubernetes Ready (<code>s3-only</code> &amp; <code>s3-etcd</code>)</b>: Multi-stage <code>Dockerfile</code>, symmetric auto-promote <code>StatefulSet</code>, active-active CAS multi-router, <code>SIGTERM</code> graceful drain &amp; EKS IRSA support.</li>
        <li><b>Cursor-Paginated Live Tenant Migration</b> across cells with ID remapping &amp; zero-downtime cutover.</li>
        <li><b>Embedded SimpleDB Studio</b> at <code>GET /ui</code> + structured <code>GET /v1/schema</code> + OpenAPI 3.1 at <code>/v1/docs</code>.</li>
        <li><b>Production Hardening</b>: TLS 1.3 / mTLS, fenced primary reads, cross-cell / stale-epoch <code>TxToken</code> validation, constant-time API key auth, Prometheus cardinality guard, OTel tracing &amp; S3/Webhook/OTLP audit sinks.</li>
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

    subgraph Routing["Multi-Cell Routing Layer"]
        Router["simpledb router\nRYW (X-DB-Min-LSN) · X-DB-Readonly · Streaming Proxy\nPersistent Topology · Per-Cell HA Lease Watchers"]
    end

    subgraph Cell["Compute Cell (Stateless Compute)"]
        Primary["simpledb primary\nSQL FastPlan / INLJ · MVCC 3-Tier Isolation\n64-Shard Deadlock Graph · Group-Commit WAL"]
        Replica1["simpledb replica 1\nHybrid SSE Push + Pull · L1/L2 Cache"]
        Replica2["simpledb replica 2\nAuto-Promote Standby · Time-Travel Reads"]
    end

    subgraph Storage["Shared Persistence & Coordination"]
        ObjStore[("Object Storage (Apache OpenDAL)\nS3 · LocalFS · Memory\nMulti-Level SSTables (L0-L4) · WAL · Manifest · router/topology.json")]
        Coord["Coordinator (Pluggable)\nObjectStore CAS or etcd v3 (Full / LeaseOnly)"]
    end

    SDK & Studio -->|"HTTP/1.1 & HTTP/2 · TLS 1.3 / mTLS"| Router
    Router -->|"Writes · Txns · Primary Reads"| Primary
    Router -->|"Read-Only · X-DB-Min-LSN · X-DB-As-Of-LSN"| Replica1 & Replica2
    Primary -.->|"SSE WAL Push"| Replica1 & Replica2
    Primary -->|"WAL · Flush · Leveled Compaction"| ObjStore
    Replica1 & Replica2 -->|"Lazy Block Range-Gets"| ObjStore
    Router <-->|"Topology Sync & Lease Watch"| ObjStore & Coord
    Primary & Replica2 <-->|"HA Lease & Manifest CAS"| Coord
```

---

## 🚀 Quick Start

### Prerequisites

- **Rust toolchain** supporting **Edition 2024** (`rustc >= 1.85`)
- **`protoc`** (Protocol Buffers compiler) for the default `etcd` feature *(or build `simpledb-storage` without etcd using `--no-default-features`)*

### 1. Build from Source

```bash
git clone https://github.com/SamuelSupe/simpledb.git
cd simpledb
cargo build --release
```

### 2. Instant Local Cluster (30 Seconds)

Launch a full **1 Primary + 2 Replicas + Router** cluster with embedded **SimpleDB Studio** in a single command:

```bash
./target/release/simpledb standalone \
  --listen 127.0.0.1:8000 \
  --storage file:///tmp/simpledb-demo \
  --replicas 2
```

Open **SimpleDB Studio** in your browser at **`http://127.0.0.1:8000/ui`**, explore interactive API docs at **`http://127.0.0.1:8000/v1/docs`**, or query directly via `curl`:

```bash
# Create a table & insert rows (writes route to Primary; returns X-DB-LSN & X-DB-Durable-LSN)
curl -s http://127.0.0.1:8000/v1/query \
  -H 'Content-Type: application/json' \
  -d '{"sql": "CREATE TABLE users (id BIGINT PRIMARY KEY, name VARCHAR(64), meta JSON)"}'

curl -i -s http://127.0.0.1:8000/v1/query \
  -H 'Content-Type: application/json' \
  -d '{"sql": "INSERT INTO users VALUES (1, '\''Alice'\'', '\''{\"plan\":\"pro\",\"score\":99}'\'')"}'

# Fast-path causal read on a Replica using X-DB-Readonly + X-DB-Min-LSN
curl -s http://127.0.0.1:8000/v1/query \
  -H 'Content-Type: application/json' \
  -H 'X-DB-Readonly: 1' \
  -H 'X-DB-Min-LSN: 2' \
  -d '{"sql": "SELECT name, meta->'\''$.plan'\'' AS plan FROM users WHERE id = 1"}'
```

### 3. Production Multi-Node Cluster (with Persistent Router & JSON Config)

SimpleDB supports unified JSON configuration files (`--config simpledb.json`) covering every `StorageConfig`, `TxnConfig`, `AuthConfig`, `DiagnosticsConfig`, `HaConfig`, `TlsConfig`, `AuditSinkConfig`, and `OtelConfig` knob, with CLI flags cleanly overriding individual values:

```bash
# 1. Start Primary (optional: --config simpledb.json --coord-backend etcd --etcd-endpoints http://127.0.0.1:2379)
./target/release/simpledb primary \
  --listen 127.0.0.1:8081 \
  --cell-id cell-1 \
  --storage file:///tmp/simpledb-data \
  --cache-dir /tmp/simpledb-l2-cache \
  --ha-enabled

# 2. Start Auto-Promote Standby Replica
./target/release/simpledb replica \
  --listen 127.0.0.1:8082 \
  --cell-id cell-1 \
  --storage file:///tmp/simpledb-data \
  --primary-url http://127.0.0.1:8081 \
  --auto-promote

# 3. Start Stateless Router with Persistent Multi-Cell Topology & HA Watcher
./target/release/simpledb router \
  --listen 127.0.0.1:8080 \
  --cell-id cell-1 \
  --primary http://127.0.0.1:8081 \
  --replicas http://127.0.0.1:8082 \
  --ha-storage file:///tmp/simpledb-data \
  --topology-storage file:///tmp/simpledb-topology
```

<details>
<summary><b>Example <code>simpledb.json</code> configuration file</b></summary>

```json
{
  "cell_id": "cell-1",
  "storage": {
    "object_store": { "LocalFs": { "root": "/var/lib/simpledb/data" } },
    "group_commit_interval_ms": 5,
    "memtable_size_bytes": 16777216,
    "block_cache_bytes": 268435456,
    "local_disk_cache_dir": "/var/cache/simpledb/l2",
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
  "diagnostics": {
    "slow_query_threshold_ms": 100
  }
}
```

</details>

### 4. Kubernetes Deployment (`s3-only` & `s3-etcd`)

SimpleDB ships with a multi-stage [`Dockerfile`](Dockerfile) and two Kustomize overlays under [`deploy/k8s/`](deploy/k8s/README.md):

```bash
# Build container image
docker build -t simpledb:v1.2.0 .

# Option A: Pure S3 (ObjectStore Lease HA, zero external coordinator)
kubectl apply -k deploy/k8s/overlays/s3-only

# Option B: S3 + etcd v3 (millisecond watch failover & linearized metadata, recommended for production)
kubectl apply -k deploy/k8s/overlays/s3-etcd
```

See [`deploy/k8s/README.md`](deploy/k8s/README.md) for configuration, EKS IRSA / MinIO setup, rolling restarts, and lossless `coord-bootstrap` migration.

---

## 📦 Workspace Architecture

SimpleDB is cleanly factored into **10 focused Rust crates** plus embedded Studio UI and 5 zero-dependency SDKs:

| Crate | Responsibilities |
|---|---|
| [`simpledb-common`](crates/simpledb-common) | Mem-comparable key/datum codecs, binary JSONB engine, compiled JSON Schema validator (`O(\|P\|·\|T\|)` regex), `NodeFileConfig`, TLS & error types |
| [`simpledb-storage`](crates/simpledb-storage) | S3/FS/Memory LSM engine (MemTable, LZ4/CRC32 SSTables, Bloom filters, L1+L2 sharded cache), streaming K-Way merge, multi-level Leveled Compaction (`L0–L4`), WAL (`SMDBWAL2`), streaming PITR, ObjectStore & etcd v3 coordinators |
| [`simpledb-txn`](crates/simpledb-txn) | 3-tier MVCC transaction manager, 64-shard tenant-partitioned lock & deadlock manager, two-phase provisional locking, undo-log spill-to-disk, nested `SAVEPOINT`, TTL idempotency store |
| [`simpledb-catalog`](crates/simpledb-catalog) | Per-tenant epoch-isolated `moka` schema catalog, zero-I/O cached `TenantRegistry`, historical `as_of_lsn` snapshots, views, triggers, sequences, JSON path dictionary |
| [`simpledb-sql`](crates/simpledb-sql) | MySQL-dialect SQL engine: multi-tenant compiled `FastPlan`, INLJ & empty-driving short-circuit, composite index prefix scans, covering JSON inverted indexes, FK cascades, online `CREATE INDEX` w/ orphan recovery, CTEs, window functions, `EXPLAIN` |
| [`simpledb-server`](crates/simpledb-server) | HTTP/1.1 & HTTP/2 Axum server, TLS 1.3 / mTLS, Lease HA auto-failover, cursor-paginated live migration, SSE WAL push, `TxToken` fencing, audit sinks, OTel tracing, Prometheus metrics, `/v1/schema`, `/v1/docs`, `/ui` |
| [`simpledb-router`](crates/simpledb-router) | Persistent multi-cell topology router (`router/topology.json`), per-cell HA Lease Watchers, streaming proxy, RYW (`X-DB-Min-LSN`), `X-DB-Readonly` fast path, monotonic primary term fencing |
| [`simpledb-bin`](crates/simpledb-bin) | Unified server CLI binary (`standalone`, `primary`, `replica`, `router`, `pitr`, `coord-bootstrap`, `bench-inproc`) |
| [`simpledb-cli`](crates/simpledb-cli) | Interactive SQL shell, SQL/JSONL snapshot `dump` & idempotent `load`, HTTP OLTP benchmark runner |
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
| `X-DB-Tenant` / `X-DB-Database` | Multi-tenant namespace and database routing |
| `X-DB-Min-LSN` / `X-DB-As-Of-LSN` | Causal Read-Your-Writes barrier & MVCC time-travel snapshot reads |
| `X-DB-LSN` / `X-DB-Durable-LSN` | Visible commit LSN & confirmed object-storage durable LSN returned on responses |
| `X-DB-Readonly: 1` | Fast-path read-only routing hint allowing Router to dispatch to replicas without SQL body parsing |
| `X-Tx-Id` / `Idempotency-Key` | Cell- and epoch-validated transaction token & exactly-once write replay key |
| `GET /ui` · `GET /v1/schema` | Embedded **SimpleDB Studio** Web Workbench & structured schema introspection API |
| `GET /v1/docs` · `GET /v1/openapi.json` | Interactive OpenAPI 3.1 documentation explorer & schema |
| `GET /v1/metrics` · `GET /v1/health` | Prometheus metrics (with 500-tenant cardinality guard) & leader/fenced health checks |

---

## 🧪 Development, Testing & Benchmarks

SimpleDB ships with **95+ unit, property-based (`proptest`), and end-to-end cluster tests** covering MVCC isolation, crash recovery, multi-level compaction, streaming PITR, multi-cell live migration, HA failover, mTLS, and Studio UI:

```bash
# Strict lint check (zero warnings enforced)
cargo clippy --workspace --all-targets -- -D warnings

# Run full workspace test suite (unit + proptest + cluster E2E)
cargo test --workspace

# Run in-process OLTP micro-benchmarks
./target/release/simpledb bench-inproc --rows 500 --iters 50000

# Offline streaming PITR restore to a target LSN or RFC3339 timestamp
./target/release/simpledb pitr \
  --source file:///tmp/simpledb-data \
  --target file:///tmp/simpledb-restored \
  --to-lsn 1024

# Lossless ObjectStore -> etcd v3 metadata migration (zero SST/WAL copies)
./target/release/simpledb coord-bootstrap \
  --storage file:///tmp/simpledb-data \
  --etcd-endpoints http://127.0.0.1:2379
```

---

## 📋 What's New in v1.2.0

See [**CHANGELOG.md**](CHANGELOG.md) for the complete release notes — highlights include:
- **Kubernetes Production Deployment (`s3-only` & `s3-etcd`)**: Multi-stage [`Dockerfile`](Dockerfile), Kustomize overlays ([`deploy/k8s/`](deploy/k8s/README.md)), `SIGTERM` graceful shutdown, `SIMPLEDB_*` env bindings, EKS IRSA support, HA-aware dynamic SSE follower, and CAS-guarded multi-standby election (`try_claim_term_after`)
- **Early Lock Release (ELR) & Pipelined Group Commit**: High-concurrency hot-row `Durability::Sync` updates with `X-DB-Durable-LSN` guarantees
- **Active-Active Multi-Router CAS Topology**: Optimistic versioned `router/topology/{rev}.json` merges across concurrent Router replicas with zero lost updates
- **SQL Optimizer Upgrades**: Covering Index Scans (`Using index`), reverse K-Way merge & `ORDER BY ... DESC LIMIT` sort elimination, lightweight CBO `INNER JOIN` reordering, and multi-point semi-join / `MIN`/`MAX` pushdown

---

## 📄 License

Licensed under the [Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0).
