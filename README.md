<div align="center">

# 🦀 SimpleDB

### Cloud-Native, Multi-Tenant OLTP SQL & JSON Database on Object Storage

*Written in Rust (Edition 2024) · Multi-Cloud Object-Storage LSM · Horizontal Partitioning & Percolator 2PC/Async Commit · True CBO MySQL-Dialect SQL · RBAC & OIDC SSO · Embedded Studio UI*

[![Release](https://img.shields.io/badge/release-v2.0.0-blue?style=flat-square&logo=github)](https://github.com/SamuelSupe/simpledb/releases/tag/v2.0.0)
[![CI](https://img.shields.io/github/actions/workflow/status/SamuelSupe/simpledb/ci.yml?style=flat-square&logo=githubactions&label=CI)](https://github.com/SamuelSupe/simpledb/actions/workflows/ci.yml)
[![Rust](https://img.shields.io/badge/Rust-Edition%202024-orange?style=flat-square&logo=rust)](https://www.rust-lang.org/)
[![Storage](https://img.shields.io/badge/Storage-S3%20%7C%20GCS%20%7C%20Azure%20%7C%20OSS%20%7C%20R2%20(OpenDAL)-2ea44f?style=flat-square)](https://opendal.apache.org/)
[![Protocol](https://img.shields.io/badge/Protocol-HTTP%2F2%20%2B%20TLS%201.3%20%2F%20mTLS-6f42c1?style=flat-square)](docs/openapi.json)
[![Coordinator](https://img.shields.io/badge/HA-ObjectStore%20%7C%20etcd%20v3-0969da?style=flat-square)](docs/USER_GUIDE_EN.md)
[![License](https://img.shields.io/badge/License-Apache--2.0-lightgrey?style=flat-square)](https://www.apache.org/licenses/LICENSE-2.0)

[**English User Guide**](docs/USER_GUIDE_EN.md) · [**中文使用文档**](docs/USER_GUIDE.md) · [**Kubernetes Guide**](deploy/k8s/README.md) · [**Changelog**](CHANGELOG.md) · [**OpenAPI 3.1 Spec**](docs/openapi.json) · [**SimpleDB Studio UI**](ui/)

</div>

---

**SimpleDB** is a stateless-compute, object-storage-native OLTP SQL database built from the ground up in Rust. Compute nodes (**Primary**, **Replica**, **Multi-Cell Distributed Router**, and optional **TSO**) share an immutable S3 / filesystem persistence layer via [Apache OpenDAL](https://opendal.apache.org/), delivering single-cell and cross-shard MVCC ACID transactions (**Percolator 2PC + 1-RTT Async Commit + 1PC fast path**), horizontal table partitioning (`HASH` / `KEY` / `RANGE`) with online `SPLIT PARTITION`, global secondary/unique indexes, transparent distributed SQL, causal Read-Your-Writes (`X-DB-Min-LSN`), millisecond lease failover, streaming PITR, live cross-cell tenant migration, and an embedded SQL Workbench (**SimpleDB Studio**) — all in a single binary with zero external database dependencies.

### Native Multi-Raft clusters

For new distributed deployments, [the native build](docs/NATIVE_CLUSTER.md) runs one fused Server per node, with three persistent voters per metadata or data group. Build with `cargo build --release --locked -p simpledb-bin --no-default-features --bin simpledb`. This target has no etcd dependency. Balanced backs up asynchronously to S3. Strict waits for S3 protection before acknowledging a change. Both modes require durable local volumes. Keep managed and native cluster directories separate.

See [deployment and maintenance](docs/NATIVE_OPERATIONS.md) and [validation results and release limits](docs/PHASE5_ACCEPTANCE.md) before rollout.

## ✨ Highlights

<table>
  <tr>
    <td width="50%" valign="top">
      <h3>🧱 Multi-Cloud Native LSM Storage</h3>
      <ul>
        <li><b>Native Multi-Cloud Object Storage (OpenDAL 0.59)</b>: <code>s3://</code> (AWS S3 / MinIO), <code>gs://</code> (GCS), <code>azblob://</code> (Azure Blob), <code>oss://</code> (Alibaba OSS), <code>r2://</code> (Cloudflare R2), <code>file://</code>, and <code>memory://</code>.</li>
        <li><b>Multi-Level Leveled Compaction</b> (<code>L0 → L4</code>) with <b>Compaction I/O Rate Limiting</b> (<code>CompactionIoLimiter</code>) to protect online P99 latency, plus bottommost tombstone &amp; idempotency GC.</li>
        <li><b>Block-Streaming K-Way Merge (Fwd &amp; Rev)</b> with lazy block Range-Gets, <code>O(LIMIT)</code> early stop, and <b>O(1)-memory streaming PITR</b>.</li>
        <li><b>Early Lock Release (ELR) &amp; Pipelined Group Commit</b> with strict <code>X-DB-Durable-LSN</code> watermarks and tiered L1 + sharded L2 disk cache.</li>
      </ul>
    </td>
    <td width="50%" valign="top">
      <h3>🔒 Orthogonal 3-Tier MVCC &amp; Cross-Shard 2PC</h3>
      <ul>
        <li><b>3 Isolation Levels</b>: <code>ReadCommitted</code> (including per-key <code>conflict_ts</code> in multi-statement distributed txns), <code>RepeatableRead</code> (current-read DML &amp; locking <code>SELECT</code>), and <code>StrictSnapshot</code> (exact write-write SI conflict detection).</li>
        <li><b>Native Cross-Shard Percolator 2PC &amp; Async Commit</b>: Monotonic HLC Global TSO (<code>simpledb-tso</code>), 1PC single-cell fast commits, 1-RTT Async Commit, interactive global txns (<code>gtx:</code>), cross-router idempotent replay &amp; automatic orphan lock recovery.</li>
        <li><b>Horizontal Partitioning &amp; Global Indexes</b>: <code>PARTITION BY HASH/KEY/RANGE</code>, <code>PARTITION GROUP</code> colocation, paged <code>SPLIT PARTITION</code> with Cell-local copying, auto-rebalance &amp; <code>CREATE GLOBAL [UNIQUE] INDEX</code>.</li>
        <li><b>64-Shard Deadlock Detection &amp; Online DDL</b>: Undo-log spill-to-disk, nested SQL <code>SAVEPOINT</code>, and non-blocking online <code>CREATE INDEX</code> with crash recovery.</li>
      </ul>
    </td>
  </tr>
  <tr>
    <td width="50%" valign="top">
      <h3>⚡ True CBO, Distributed SQL &amp; JSONB Engine</h3>
      <ul>
        <li><b>Transparent Global SQL</b>: Partition pruning, two-stage distributed aggregations (<code>COUNT</code>/<code>SUM</code>/<code>AVG</code>/<code>MIN</code>/<code>MAX</code>/<code>GROUP BY</code>/<code>HAVING</code>), distributed <code>DISTINCT</code>/<code>ORDER BY</code>/<code>LIMIT</code>/<code>OFFSET</code>, colocated &amp; broadcast/shuffle <code>JOIN</code>s, and <code>EXPLAIN DISTRIBUTED</code>.</li>
        <li><b>Table Statistics &amp; True CBO</b>: <code>ANALYZE TABLE</code> + background auto-sampling (NDV, MCV, 32-bucket histograms), cost-based multi-index selection, covering index scans, and <b>Hash Join / Merge Join / INLJ</b> selection.</li>
        <li><b>Correlated Subquery Unnesting &amp; MySQL Parity</b>: Automatic decorrelation, multi-table <code>UPDATE/DELETE ... JOIN</code>, multi-statement SQL scripts, online <code>ALTER TABLE</code>, <code>RETURNING</code>, full <code>INFORMATION_SCHEMA</code>, and Prepared Statements.</li>
        <li><b>Semi-Structured JSONB &amp; 100× Fast Paths</b>: Compiled OLTP point paths, covering JSON inverted &amp; multi-valued indexes, compiled JSON Schema <code>CHECK</code>, recursive CTEs, window functions, FKs, views &amp; triggers.</li>
      </ul>
    </td>
    <td width="50%" valign="top">
      <h3>🌐 Multi-Tenant QoS, RBAC, OIDC SSO &amp; HA</h3>
      <ul>
        <li><b>Fine-Grained DB/Table RBAC &amp; OIDC/JWT SSO</b>: ReadOnly/DML/DDL/Admin role separation, custom per-tenant roles &amp; wildcard grants, <code>HS256</code>/<code>RS256</code>/<code>ES256</code> JWKS verification, plus <b>Studio UI OIDC PKCE &amp; JWT login</b>.</li>
        <li><b>Multi-Tenant QoS Governance</b>: Per-tenant QPS, concurrency, working-memory quotas (<code>max_query_memory_bytes</code> / <code>max_tenant_memory_bytes</code>), and statement timeouts (<code>X-DB-Timeout-Ms</code> &amp; <code>/*+ MAX_EXECUTION_TIME(N) */</code>).</li>
        <li><b>Kubernetes Ready (<code>s3-only</code> &amp; <code>s3-etcd</code>)</b>: Multi-stage <code>Dockerfile</code>, symmetric auto-promote <code>StatefulSet</code>, active-active CAS multi-router, live cross-cell tenant migration, and <code>SIGTERM</code> graceful drain.</li>
        <li><b>Production Observability &amp; Security</b>: TLS 1.3 / mTLS, fenced primary reads, Prometheus metrics, OTel tracing, S3/Webhook/OTLP audit sinks, and OpenAPI 3.1 at <code>/v1/docs</code>.</li>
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

    subgraph Routing["Multi-Cell Distributed Routing & Coordination"]
        Router["simpledb router (--distributed)\nGlobal SQL Planner · Percolator 2PC / Async Commit · Global Catalog\nRYW (X-DB-Min-LSN / X-DB-Global-Ts) · Multi-Cell Topology & HA Watch"]
        TSO["simpledb tso (Embedded / Standalone / etcd)\nMonotonic Global HLC Timestamps"]
    end

    subgraph Cell["Compute Cell 1..N (Stateless Compute)"]
        Primary["simpledb primary\nPercolator MVCC · CBO · Hash/Merge/INLJ · Prepared Cache\n3-Tier Isolation · QoS · RBAC/OIDC · Group-Commit WAL"]
        Replica1["simpledb replica 1\nHybrid SSE Push + Pull · SafeTs Replica Reads · L1/L2 Cache"]
        Replica2["simpledb replica 2\nAuto-Promote Standby · Time-Travel Reads"]
    end

    subgraph Storage["Shared Persistence & Coordination"]
        ObjStore[("Object Storage (Apache OpenDAL 0.59)\nS3 · GCS · Azure Blob · OSS · R2 · LocalFS · Memory\nMulti-Level SSTables (L0-L4) · Zero-Copy Split Clips · WAL · Manifest")]
        Coord["Coordinator (Pluggable)\nObjectStore CAS or etcd v3 (Full / LeaseOnly)"]
    end

    SDK & Studio -->|"HTTP/1.1 & HTTP/2 · TLS 1.3 / mTLS"| Router
    Router <-->|"GlobalTs Alloc / Advance"| TSO
    Router -->|"2PC / 1PC · Writes · Txns · Primary Reads"| Primary
    Router -->|"Read-Only · X-DB-Min-LSN · X-DB-As-Of-LSN"| Replica1 & Replica2
    Primary -.->|"SSE WAL Push"| Replica1 & Replica2
    Primary -->|"WAL · Flush · Leveled Compaction"| ObjStore
    Replica1 & Replica2 -->|"Lazy Block Range-Gets"| ObjStore
    Router <-->|"Topology, Global Catalog & Lease Watch"| ObjStore & Coord
    Primary & Replica2 <-->|"HA Lease & Manifest CAS"| Coord
```

---

## 🚀 Quick Start

For Linux, download the [v2.0.0 release](https://github.com/SamuelSupe/simpledb/releases/tag/v2.0.0) for AMD64 or ARM64 and its `SHA256SUMS` file. Run `sha256sum --ignore-missing -c SHA256SUMS` in the download directory. Once your archive reports `OK`, extract it and run the commands in step 2 from the extracted directory with `./simpledb` in place of `./target/release/simpledb`.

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
    "local_append_wal": false,
    "wal_upload_concurrency": 1,
    "replicated_wal": false,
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

In etcd full mode, synchronous commits wait for the shared WAL object and the ordered index update by default. The [optional three-voter WAL prototype](docs/USER_GUIDE_EN.md#three-voter-wal-prototype) can use the etcd Raft log or [three dedicated WAL voters](docs/USER_GUIDE_EN.md#dedicated-wal-voters). Both modes confirm small batches after majority persistence and archive them asynchronously. Losing all log volumes can lose recent acknowledged writes that have yet to reach object storage.

On the dedicated WAL port, upgraded peers negotiate bounded pipelining over mutual TLS. Voters can sync contiguous frames together before returning a cumulative acknowledgement. Older peers continue to exchange one request at a time. The primary can collect new writes while waiting for durability. After quorum confirmation, the background publisher can upload an archive pack and index its references directly in etcd. Slow or failed uploads fall back to the pending WAL path. The client HTTP APIs and journal format are unchanged.

### 4. Kubernetes Deployment

SimpleDB ships with a multi-stage [`Dockerfile`](Dockerfile) and three Kustomize overlays under [`deploy/k8s/`](deploy/k8s/README.md). Choose one per namespace. For three DataNodes hosting staggered primary/standby pairs, configure [`multi-ls-ha`](deploy/k8s/overlays/multi-ls-ha/README.md) first. Managed clusters default to `etcd_pending`. Select `s3_sync` at creation to wait for object storage on every synchronous batch.

```bash
# Build container image
docker build -t simpledb:v2.0.0 .

# Option A: Pure S3 (ObjectStore Lease HA, zero external coordinator)
kubectl apply -k deploy/k8s/overlays/s3-only

# Option B: S3 + etcd v3 (millisecond watch failover & linearized metadata, recommended for production)
kubectl apply -k deploy/k8s/overlays/s3-etcd

# Option C: Managed Multi-LS with two Routers, three DataNodes, S3 and etcd Full
kubectl apply -k deploy/k8s/overlays/multi-ls-ha
```

See [`deploy/k8s/README.md`](deploy/k8s/README.md) for configuration, EKS IRSA / MinIO setup, rolling restarts, and lossless `coord-bootstrap` migration.

---

## 📦 Workspace Architecture

SimpleDB is cleanly factored into **11 focused Rust crates** (~46.4K core LOC — 50% leaner than v1.9) plus embedded Studio UI and 5 zero-dependency SDKs:

| Crate | Responsibilities |
|---|---|
| [`simpledb-common`](crates/simpledb-common) | Mem-comparable key/datum codecs, binary JSONB engine, compiled JSON Schema validator (`O(\|P\|·\|T\|)` regex), `GlobalTs`, `NodeFileConfig`, TLS & error types |
| [`simpledb-tso`](crates/simpledb-tso) | Monotonic Hybrid Logical Clock Global Timestamp Oracle (`TsoServer`, `TsoWindowBackend`) for distributed snapshots, Percolator 2PC, and Async Commit |
| [`simpledb-storage`](crates/simpledb-storage) | S3/FS/Memory LSM engine (MemTable, LZ4/CRC32 SSTables, Bloom filters, L1+L2 sharded cache), Percolator MVCC (`CellLockTable`), zero-copy clipped split SSTs, streaming K-Way merge, Leveled Compaction (`L0–L4`), WAL (`SMDBWAL4`), streaming PITR, ObjectStore & etcd v3 coordinators |
| [`simpledb-txn`](crates/simpledb-txn) | 3-tier MVCC transaction manager, 64-shard tenant-partitioned lock & deadlock manager, two-phase provisional locking, undo-log spill-to-disk, nested `SAVEPOINT`, TTL idempotency store |
| [`simpledb-catalog`](crates/simpledb-catalog) | Per-tenant epoch-isolated `moka` schema catalog, distributed `GlobalCatalogCache` & partition specs (`HASH`/`KEY`/`RANGE`), etcd/bootstrap access control, zero-I/O `TenantRegistry`, views, triggers, sequences |
| [`simpledb-sql`](crates/simpledb-sql) | MySQL-dialect SQL engine: distributed query planner & partial aggregator, multi-tenant compiled `FastPlan`, INLJ & Hash/Merge joins, covering JSON inverted indexes, FK cascades, online `CREATE INDEX`, CTEs, window functions, `EXPLAIN` / `EXPLAIN DISTRIBUTED` |
| [`simpledb-server`](crates/simpledb-server) | HTTP/1.1 & HTTP/2 Axum server, unified binary distributed RPC (`/internal/dist/rpc`), bootstrap `CellControl`, TLS 1.3 / mTLS, Lease HA auto-failover, live migration, SSE WAL push, `TxToken` fencing, audit sinks, OTel, Prometheus, `/v1/schema`, `/v1/docs`, `/ui` |
| [`simpledb-router`](crates/simpledb-router) | Persistent multi-cell topology router, distributed 2PC / Async Commit / 1PC coordinator, global SQL executor, online `SPLIT PARTITION`, auto-rebalance, distributed PITR archive/restore, HA Lease Watchers, RYW (`X-DB-Min-LSN` / `X-DB-Global-Ts`) |
| [`simpledb-bin`](crates/simpledb-bin) | Unified server CLI binary (`standalone`, `primary`, `replica`, `router`, `tso`, `pitr`, `wal-export`, `coord-bootstrap`, `bench-inproc`) |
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
| `X-DB-Tenant` / `X-DB-Database` | Multi-tenant namespace and database routing |
| `X-DB-Min-LSN` / `X-DB-As-Of-LSN` | Causal Read-Your-Writes barrier & MVCC time-travel snapshot reads |
| `X-DB-LSN` / `X-DB-Durable-LSN` / `X-DB-Global-Ts` | Visible commit LSN, confirmed durable LSN, and distributed GlobalTs watermark returned on responses |
| `POST /v1/router/distributed/rebalance` · `.../backup` · `.../restore` | Distributed partition rebalancing (dry-run & execute) and cross-cell MVCC PITR archive/restore |
| `X-DB-Tenant-Suspended` | Set to `1` on `403 TenantSuspended` responses so multi-cell Routers selectively trigger cross-cell topology sync without reacting to RBAC/ReadOnly `403`s |
| `X-DB-Readonly: 1` | Fast-path read-only routing hint allowing Router to dispatch to replicas without SQL body parsing |
| `X-Tx-Id` / `Idempotency-Key` | Cell- and epoch-validated transaction token & exactly-once write replay key |
| `X-DB-Timeout-Ms` | Per-request SQL execution timeout in milliseconds (also supported via `timeout_ms` or `/*+ MAX_EXECUTION_TIME(N) */`) |
| `POST /v1/prepare` · `POST /v1/execute` | Server-side Prepared Statement cache (`GET /v1/prepare`, `DELETE /v1/prepare/{stmt_id}`) |
| `GET /v1/auth/oidc/config` · `GET /v1/auth/me` | OIDC discovery config for Studio SSO & authenticated principal / RBAC roles inspection |
| `GET/POST/DELETE /v1/admin/tenants/{slug}/roles` | Custom per-tenant DB/table RBAC role management |
| `POST /v1/dump/sessions` · `.../scan` · `DELETE` | Pinned-snapshot, primary-key/`_rowid` budgeted paginated logical dump sessions (bounded memory under default 64 MiB quota) |
| `GET /ui` · `GET /v1/schema` | Embedded **SimpleDB Studio** Web Workbench (with OIDC PKCE / JWT login) & RBAC-filtered schema API |
| `GET /v1/docs` · `GET /v1/openapi.json` | Interactive OpenAPI 3.1 documentation explorer & schema |
| `GET /v1/metrics` · `GET /v1/health` | Prometheus metrics (with 500-tenant cardinality guard) & leader/fenced health checks |

---

## 🧪 Development, Testing & Benchmarks

SimpleDB ships with **510+ unit, property-based (`proptest`), distributed 2PC chaos, and end-to-end cluster tests** plus GitHub Actions CI (`.github/workflows/ci.yml`) running live **etcd v3**, **MinIO S3**, **Studio UI**, and **Go/Python/TypeScript/Java SDK** E2E suites:

```bash
# Strict lint check (zero warnings enforced)
cargo clippy --workspace --all-targets -- -D warnings

# Run full workspace test suite (unit + proptest + cluster E2E)
cargo build --locked --bin simpledb-cli  # used by logical dump and restore tests
cargo test --locked --workspace --no-fail-fast

# Run in-process OLTP micro-benchmarks
./target/release/simpledb bench-inproc --rows 500 --iters 50000

# After stopping an opt-in private local append-WAL primary, export for a legacy reader
simpledb wal-export --storage file:///path/to/private-volume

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

## 📋 What's New in v2.0.0

- **Horizontal Table Partitioning & Online Resharding**: Partition large single tables across multiple Cells with `PARTITION BY HASH / KEY / RANGE`, `PARTITION GROUP` colocation, online `ALTER TABLE ... SPLIT PARTITION`, zero-copy clipped SST snapshots, `SHOW PARTITIONS`, and automatic/manual rebalancing (`POST /v1/router/distributed/rebalance`).
- **Native Cross-Shard Percolator 2PC + 1-RTT Async Commit + Global TSO**: New `simpledb-tso` monotonic HLC oracle, single-cell 1PC fast commits, 1-RTT Async Commit, interactive distributed transactions (`gtx:`) across `REPEATABLE READ` / `READ COMMITTED` / `STRICT SNAPSHOT`, cross-router `Idempotency-Key` replay, and automatic orphan lock recovery.
- **Transparent Global SQL & Global Secondary Indexes**: `CREATE GLOBAL [UNIQUE] INDEX` with online backfill & atomic 2PC maintenance, partition pruning, two-stage distributed `COUNT/SUM/AVG/MIN/MAX/GROUP BY/HAVING`, distributed `DISTINCT`/`ORDER BY`/`LIMIT`/`OFFSET`, colocated & shuffle `JOIN`s, `EXPLAIN DISTRIBUTED`, and distributed PITR backup/restore.
- **50% Leaner Codebase & 100× Hot-Path Acceleration**: Streamlined core Rust engine from `92,940` LOC down to `46,456` LOC while achieving up to **152×** faster `mvcc_get`, **6,800×** faster `GlobalCatalogCache::refresh`, **986×** faster lock-table range snapshots, and **40×** faster Router+Cell SQL planning.
- **9 Rounds of P0/P1 Stability, Security & Chaos Hardening**: End-to-end durability fences on distributed primary reads, durable lease barriers for non-etcd bootstrap cells, Async-Commit TSO-failure rollback safety, strict `max_storage_bytes` enforcement across local & distributed updates, per-session OOM bounds, and **512 workspace tests** + live multi-process chaos drills ([`docs/PREPRODUCTION.md`](docs/PREPRODUCTION.md)).

See the [Distributed Partitioning & 2PC Guide](docs/USER_GUIDE_EN.md#10-distributed-partitioning-cross-shard-2pc--global-sql-v20) ([中文指南](docs/USER_GUIDE.md#10-分布式分区表跨分片-2pc-事务与全局-sqlv20)) and [CHANGELOG.md](CHANGELOG.md) for full details and upgrade steps.

---

## 📋 Highlights from v1.9.3

- Send up to 4096 semicolon-separated statements in one `POST /v1/query` request. The server executes them in order and preserves semicolons inside strings, quoted identifiers and comments.
- Fetch a page and its total count in one request. Read the ordered `results` array or use Python DB-API `cursor.nextset()`. Single statements keep their existing response format.
- Execution stops at the first error. The response includes the original error code and a one-based `error.statement_index`. Earlier autocommit writes remain committed. Use `/v1/tx/batch` for atomic DML.

Upgrade the router, database nodes and client SDK before sending scripts. See the [multi-statement example](docs/USER_GUIDE_EN.md#multiple-statements-in-one-request) or [中文使用说明](docs/USER_GUIDE.md#一次提交多条-sql).

---

## 📋 Highlights from v1.9.2

- Replace an index in one statement with `ALTER TABLE ... DROP INDEX ..., ADD INDEX ...`. If the new index cannot be built, the old index and rows remain intact.
- Initialize an HTTP connection with `SET NAMES utf8mb4` or `SET NAMES 'utf8mb4'`. All three connection charset variables report `utf8mb4`.
- New `utf8mb4_bin` columns ignore trailing ASCII spaces for equality and unique keys. Case and trailing spaces still matter for `LIKE`.
- `SHOW CREATE TABLE` preserves declarations such as `CHAR(12)` and `LONGTEXT` and includes the next `AUTO_INCREMENT` value.

Upgrade all nodes before using the new collation. Existing binary indexes keep their original comparison rules until you migrate them. See the [migration example](docs/USER_GUIDE_EN.md#mysql-connection-charset-index-changes-and-table-definitions) or [中文升级指南](docs/USER_GUIDE.md#mysql-字符集索引升级和建表语句).

---

## 📋 Highlights from v1.9.1

- Check the server version with `SELECT VERSION()`. Clear a table with `TRUNCATE TABLE` while retaining its indexes and resetting generated IDs to 1.
- Restore SQL backups containing `LOCK TABLES`, `UNLOCK TABLES` and character set prefixes such as `_utf8mb4 X'E4B8AD'`. Use the v1.9.1 CLI or later and direct restore traffic to one primary.
- Read row counts, logical data and index sizes, and average row size from `SHOW TABLE STATUS`. Metrics are `NULL` when a table exceeds the scan limit.

See the [restore example and monitoring guide](docs/USER_GUIDE_EN.md#mysql-backup-restore-table-cleanup-and-monitoring) or [中文说明](docs/USER_GUIDE.md#mysql-备份恢复清表和监控).

---

## 📋 Highlights from v1.9.0

- SQLAlchemy connections use HTTP sessions. MySQL-style DDL, exact decimals, JSON functions and binary results work with more application queries.
- Repeated point reads, range scans and covering index lookups can reuse compiled query plans.
- Synchronous shared object storage remains the default. The optional [three-voter WAL prototype](docs/USER_GUIDE_EN.md#three-voter-wal-prototype) supports pipelined replication and batched archival. Read the upgrade and recovery instructions before enabling it.
- Large integer aggregates use wide decimals when needed. Negative-precision `ROUND` handles 29-digit inputs at the half-way boundary.

See [CHANGELOG.md](CHANGELOG.md) for details and rollback instructions.

---

## 📋 Highlights from v1.8.0

See [**CHANGELOG.md**](CHANGELOG.md) for the complete release notes — highlights in **v1.8.0** include:
- **Staged Logical Backup/Restore, Batched FK Validation & `AUTO_INCREMENT` Watermarks (`simpledb-catalog`, `simpledb-sql`, `simpledb-server`, `simpledb-cli`)**:
  - Split logical dump/restore into stages: FK-free `CREATE TABLE` → row `INSERT`s → `ALTER TABLE ... AUTO_INCREMENT = N` sequence watermarks (captured at the pinned snapshot LSN) → deferred `ALTER TABLE ... ADD CONSTRAINT ... FOREIGN KEY ...` → views & triggers, supporting self-referencing and cross-table cyclic FKs out of the box
  - Added monotonic, `Durability::Sync`, idempotent `ALTER TABLE ... AUTO_INCREMENT = N` so deleted auto-increment IDs are never reused after restore, and migrated existing-row FK validation to column-pruned, memory-budgeted batch scans (`validate_fk_for_existing_rows_batched`)
- **MySQL 8.4 SQL Correctness & Compatibility (`simpledb-sql`)**:
  - Replaced window `SUM`/`AVG` `f64` fallback with an exact 256-bit fixed-scale accumulator (`I256`), fixing `BIGINT` `AVG() OVER (...)` precision loss beyond `2^53` and preventing earlier `Decimal` prefix overflows from corrupting subsequent windows
  - Added MySQL 8.4-compatible `SELECT` alias resolution in `GROUP BY` and `HAVING` (with `FROM`-first precedence and aggregate/ambiguous alias guards)
  - Fixed multi-table `UPDATE ... JOIN` to update each distinct physical target row at most once per statement, ensuring exact arithmetic, single trigger execution, and single `ON UPDATE CASCADE` propagation

---

## 📋 Highlights from v1.7.0

See [**CHANGELOG.md**](CHANGELOG.md) for the complete release notes — highlights in **v1.7.0** include:
- **Pinned-Snapshot, Budgeted Paginated Logical Dump (`simpledb-storage`, `simpledb-server`, `simpledb-cli`)**:
  - Added row- & byte-budgeted storage scanning (`scan_raw_budgeted` / `scan_puts_budgeted`) across MemTable, single SST, and multi-source LSM merges, advancing strictly by full storage primary-key suffix (single PK, composite PK, and implicit `_rowid`)
  - Added `/v1/dump/sessions`, `/v1/dump/sessions/{session_id}/scan`, and `DELETE /v1/dump/sessions/{session_id}` endpoints that pin a durable LSN via `pin_snapshot`, capture consistent FK-ordered table DDLs, views, and triggers at that single LSN, enforce per-batch `QueryQos` memory accounting across raw scan, `TEXT`/`BLOB`/off-page `JSON` decoding, and serialization (keeping the default 64 MiB query quota intact), report exact table & PK/`_rowid` on oversized single rows, and automatically reclaim abandoned pins via idle-TTL reaper and startup/failover orphan cleanup
  - Updated `simpledb-cli dump` (preserving existing CLI flags and SQL/JSONL formats) to stream pages into a same-directory temporary file and atomically `rename` only after all pages and `sync_all` succeed, leaving existing backups untouched on error or disk-full failures

---

## 📋 Highlights from v1.6.0

See [**CHANGELOG.md**](CHANGELOG.md) for the complete release notes — highlights across 5 deep P0/P1 audit & hardening rounds include:
- **Storage, Coordinator, PITR, GC & JSONB Hardening**:
  - Etcd-Full transport-error orphan S3 blob cleanup, same-epoch non-canonical WAL/manifest GC pruning, ULID-based offline PITR tie-breaking, and strict `min_retained_gc_ts <= last_flushed_ts` invariant preservation across `drop_tenant`, `flush_memtable`, compaction, and `ReplicaStorage` reads
  - Canonical JSON numeric keys (`1` / `1.0` / `-0.0`) for PK/UNIQUE/FK, `MAX_JSONB_DEPTH` enforcement across all JSONB constructors/extractors/aggregates (`JSON_ARRAY`, `JSON_OBJECT`, multi-path `JSON_EXTRACT`, `JSON_ARRAYAGG`, wildcards), iterative Thompson NFA regex, and epoch-validated `CatalogManager::path_dicts` on replicas
- **MVCC Transactions, SQL Parser, Planner, Foreign Keys & Query Engine**:
  - Enforced `kill_requested` across `TxnManager::commit`/`lock_tx`/`get_tx`, cancel-safe lock waits without ghost holders, and lowercase `[a-z0-9_-]` tenant slugs with case-insensitive `default` protection
  - Closed `check_sql_token_complexity` bypasses (`CASE..END` frame stack + `<=>`/`==`/`IN`/`COLLATE`/`DIV`/`MOD`/`REGEXP`/`RLIKE`); fixed `Jsonb` `IN`-list multi-point scans, root-path `'$'` inverted-index scans, duplicate composite index columns, self-referencing `UPDATE` FK double-cascades, non-unique parent sibling FKs, trigger `NEW`/`OLD` collation & `BEFORE DELETE` validation, correlated scalar JSONB unnesting, window `IGNORE NULLS`/named-window guards, recursive CTE `UNION` collation merging, and `GROUP BY` + aliased window resolution
- **Server, Router, CLI & All 5 Multi-Language SDKs**:
  - Added `X-DB-Tenant-Suspended: 1` selective 403 cross-cell redirect with 250ms reactive-sync debounce, debounced single-shot Replica auth-miss sync for freshly issued keys/tenants, field-by-field `--config` + `--ha-enabled`/`--auto-promote` merging, and `standalone --storage memory:// --replicas > 0` validation
  - Added path-segment percent-encoding in Rust & Python SDKs, unbounded `bufio.Reader` NDJSON line streaming (>16 MiB rows) in Go SDK, precise Python DB-API `404` `TransactionNotFound` (`1305`/`25000`) cleanup (preserving live transactions on `TableNotFound`), non-finite float/Decimal rejection, top-level-only `$smdb_*` envelopes, and `int64`/`uint64`/`BigInt` fidelity across all 5 SDKs

---

## 📄 License

Licensed under the [Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0).
