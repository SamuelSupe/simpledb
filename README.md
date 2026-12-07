# SimpleDB

A cloud-native, multi-tenant OLTP SQL database written in Rust (Edition 2024), built on top of object storage (S3 / local filesystem / in-memory via OpenDAL) with optional etcd v3 coordination for linearizable metadata, millisecond lease failover, and point-in-time recovery.

> **User Guide / 使用说明文档**: [**English (`docs/USER_GUIDE_EN.md`)**](docs/USER_GUIDE_EN.md) | [**中文版 (`docs/USER_GUIDE.md`)**](docs/USER_GUIDE.md) — covers architecture, cluster deployment, etcd/ObjectStore HA, SQL features, full HTTP API, PITR & live migration, multi-language SDKs, observability, and benchmarks.

## Architecture

SimpleDB is organized as a 10-crate Rust workspace plus zero-dependency multi-language SDKs and ORM adapters:

| Crate | Role |
|---|---|
| `simpledb-common` | Mem-comparable key/datum codecs, binary JSONB engine, compiled JSON Schema validator (`O(|P|*|T|)` regex), error & TLS configuration |
| `simpledb-storage` | S3-backed LSM engine (MemTable, LZ4/CRC32 SSTables, Bloom filters, L1 decoded block cache + L2 disk cache), WAL (`SMDBWAL2`), PITR, ObjectStore & etcd v3 coordinators |
| `simpledb-txn` | MVCC transaction manager, row-level Shared/Exclusive lock manager with deadlock detection, undo-log spill-to-disk, nested SQL `SAVEPOINT` |
| `simpledb-catalog` | Multi-tenant schema catalog, historical `as_of_lsn` schema snapshots, views, triggers, sequences, JSON path dictionary |
| `simpledb-sql` | MySQL-dialect SQL engine: compiled OLTP `FastPlan`, covering JSON inverted indexes, foreign key cascades, `CHECK`/JSON Schema, online `CREATE INDEX`, CTEs (`WITH RECURSIVE`), window functions, subqueries, `EXPLAIN`, case-insensitive collations |
| `simpledb-server` | HTTP/1.1 & HTTP/2 Axum server, TLS 1.3 / mTLS, Lease HA auto-failover, live multi-cell tenant migration, SSE WAL streaming, audit sinks (S3 / HMAC Webhook / OTLP), OpenTelemetry tracing, OpenAPI 3.1 + `/v1/docs` |
| `simpledb-router` | Dynamic hot-reload topology router, RYW (`X-DB-Min-LSN`) & `X-DB-As-Of-LSN` read-write splitting, monotonic primary term fencing |
| `simpledb-bin` | Single server binary (`primary`, `replica`, `router`, `pitr`, `coord-bootstrap`, `bench-inproc`) |
| `simpledb-cli` | Interactive CLI, SQL/JSONL snapshot `dump` & idempotent `load`, and HTTP OLTP benchmark runner |
| `simpledb-sdk` | Official Rust client SDK with automatic RYW tracking, idempotent retries, RAII transactions, and mTLS |

### Multi-Language SDKs & ORM Adapters (`sdks/`)

All SDKs have **zero third-party runtime dependencies** and share consistent RYW `X-DB-Min-LSN`, idempotent retry, streaming, interactive transaction, `SAVEPOINT`, and mTLS support:

- **Rust**: [`crates/simpledb-sdk`](crates/simpledb-sdk)
- **Go**: [`sdks/go`](sdks/go)
- **Java (JDK 17+)**: [`sdks/java`](sdks/java)
- **TypeScript / Edge (Node, Deno, Bun, Workers)**: [`sdks/typescript`](sdks/typescript) — includes **Drizzle** & **Prisma** driver adapters
- **Python (3.9+)**: [`sdks/python`](sdks/python) — includes **PEP 249 DB-API 2.0** & **SQLAlchemy** dialect

## Quick Start

### Prerequisites

- Rust toolchain supporting Edition 2024
- `protoc` (Protocol Buffers compiler, required when building with the default `etcd` feature; or build storage without etcd using `--no-default-features`)

### Build & Test

```bash
# Build workspace
cargo build --release

# Run clippy & full test suite (unit, proptest property tests, and E2E cluster tests)
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace

# Run in-process micro-benchmarks
./target/release/simpledb bench-inproc --rows 500 --iters 50000
```

### Run a Local Primary + Replica + Router Cluster

```bash
# 1. Start Primary (filesystem-backed object store)
./target/release/simpledb primary \
  --listen 127.0.0.1:8081 \
  --cell-id cell-1 \
  --storage file:///tmp/simpledb-data

# 2. Start Replica
./target/release/simpledb replica \
  --listen 127.0.0.1:8082 \
  --cell-id cell-1 \
  --storage file:///tmp/simpledb-data \
  --primary-url http://127.0.0.1:8081

# 3. Start Router
./target/release/simpledb router \
  --listen 127.0.0.1:8080 \
  --cell-id cell-1 \
  --primary http://127.0.0.1:8081 \
  --replicas http://127.0.0.1:8082
```

To enable etcd v3 coordination (`--coord-backend etcd` / `etcd-lease-only`), pass `--etcd-endpoints http://127.0.0.1:2379`. Existing object-store deployments can migrate metadata into etcd with `simpledb coord-bootstrap`.

Interactive API documentation is served at `GET /v1/docs` and `GET /v1/openapi.json` (also available in [`docs/openapi.json`](docs/openapi.json)).

## License

Apache-2.0
