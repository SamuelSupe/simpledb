# Changelog

All notable changes to **SimpleDB** are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and [Semantic Versioning](https://semver.org/).

---

## [1.1.0] - 2026-12-08

### Added

#### Embedded Web Workbench & Schema Introspection
- **SimpleDB Studio (`/ui`)**: Embedded React + CodeMirror 6 + TanStack Virtual SQL Workbench served directly from `simpledb` nodes with multi-tab SQL editing, interactive transaction bar, visual `EXPLAIN` plan view, schema browser, query history, snippets, parameter drawer, CSV/JSON export, and bilingual (EN/ZH) UI.
- **Structured Schema API (`GET /v1/schema`)**: Tenant-authenticated introspection returning databases, tables, columns, indexes, foreign keys, checks, views, and triggers with optional `as_of_lsn` / `tx_id` snapshot support.

#### Storage Engine & PITR
- **Multi-Level Leveled Compaction (`L0 -> L1 -> L2 -> L3 -> L4`)**: Budget-driven cascading compaction (`256 MiB / 2.5 GiB / 25 GiB`) with overlapping-only SSTable merges, non-overlapping L1 bypass, and bottommost tombstone / expired idempotency key physical reclamation (`simpledb_l2_plus_sst_count` metric).
- **Block-Streaming K-Way Merge (`SstCursor` / `MemCursor` + `BinaryHeap`)**: Lazy block-by-block streaming scans across MemTables and multi-level SSTables with `O(LIMIT)` early stopping.
- **O(1)-Memory Streaming PITR Restore**: Rewrote `restore_pitr` / `restore_pitr_with_coord` to stream-merge multi-level SSTables and incremental WAL batches directly into rolling L1 SSTables instead of materializing the entire database in memory.
- **Sharded Bounded L2 Disk Cache (`TieredCache`)**: Partitioned local NVMe/SSD cache with size bounds and startup orphan `.tmp` cleanup.
- **Durable LSN Tracking**: Added `StorageEngine::durable_lsn()`, `X-DB-Durable-LSN` HTTP response header, and `simpledb_durable_lsn` Prometheus gauge.

#### SQL Optimizer & Execution
- **Index Nested Loop Join (INLJ) & Empty-Driving Short-Circuit**: Automatic `PkLookupJoin`, `PkPrefixLookupJoin`, and `IndexNestedLoopJoin` (via `Ready` B-Tree secondary indexes) with collation/type safety, `max_scan_rows` enforcement, and `EXPLAIN` plan reporting; `INNER`/`LEFT JOIN` with empty driving side skips right-table scans completely.
- **Composite Index & Predicate Optimizations**: Composite PK/B-Tree prefix scans with range-bound tightening, `JOIN` predicate & Blob/JSON column pruning pushdown, `O(1)` streaming aggregates (`COUNT`/`SUM`/`AVG`/`MIN`/`MAX`), and multi-tenant compiled `FastPlan` caches including `PkPointInsert` and `PkPointDelete`.
- **Non-Blocking Online `CREATE INDEX` & Crash Recovery**: Tracks `min_active_rw_snapshot_lsn` (read-only transactions never block online DDL), uses cursor-paginated backfill, and automatically recovers orphaned `WriteOnly` indexes on Primary startup.

#### MVCC Transactions & Isolation
- **Orthogonal 3-Tier Isolation Semantics**:
  - `ReadCommitted`: Statement-level fresh snapshot + current reads for DML.
  - `RepeatableRead`: Transaction-level consistent read snapshot + MySQL-compatible current read for DML & locking `SELECT ... FOR UPDATE / SHARE`.
  - `StrictSnapshot`: Strict SI write-write conflict detection on exact target rows.
- **Two-Phase Unlocked Pre-Filtering & Provisional Lock Release**: Evaluates predicates before locking and releases newly acquired provisional locks on predicate miss to minimize contention.
- **64-Shard Tenant-Partitioned Deadlock Detection**: Eliminates global lock-graph bottleneck across tenants.
- **Idempotency Key TTL & Compaction GC**: Bounded `idem/` retention with physical cleanup during bottommost compaction.

#### Multi-Cell Router, Live Migration & Production Hardening
- **Persistent Multi-Cell Router Topology & Per-Cell HA Watchers**: `--topology-storage` persists cells and tenant bindings to Object Storage (`router/topology.json`) with startup hydration and periodic sync; dynamically registered cells with `ha_storage` / `ha_coordinator` spawn dedicated HA lease watchers for automatic non-default cell failover.
- **`X-DB-Readonly` Fast-Path Routing & Streaming Proxy**: Zero-buffer streaming responses in Router plus optional `X-DB-Readonly: 1` header to route read-only requests directly to replicas without body SQL parsing.
- **Cursor-Paginated Live Tenant Migration**: Streams Stage 1 snapshots in 500-key cursor pages instead of loading an entire tenant into RAM.
- **Security & Observability Hardening**:
  - Cross-cell and stale `writer_epoch` validation on `TxToken` across interactive transaction endpoints.
  - Fenced Primary read guard & constant-time API key comparison.
  - Zero-I/O epoch-cached `TenantRegistry::list_tenants_arc()` for `/v1/metrics` scrapes, Prometheus per-tenant cardinality guard (`MAX_PROMETHEUS_TENANTS = 500`, `simpledb_tenants_omitted_from_metrics`), and tenant-deletion quota/metrics cleanup.
  - Full `max_scan_rows` quota enforcement across all scan and join paths.
  - Unified `--config <path.json>` (`NodeFileConfig`) loader for `primary` and `replica` nodes exposing all `StorageConfig`, `TxnConfig`, `AuthConfig`, `DiagnosticsConfig`, `HaConfig`, `TlsConfig`, `AuditSinkConfig`, and `OtelConfig` knobs.
- **Multi-Language SDK Enhancements**: Improved CTE write classification, binary (`$smdb_hex`) payload handling, and per-transaction database routing across TypeScript, Go, Java, and Python SDKs.

---

## [1.0.0] - 2026-12-07

### Added
- Initial GA release of SimpleDB (10-crate Rust Edition 2024 workspace):
  - OpenDAL S3 / LocalFS / Memory LSM storage engine with LZ4/CRC32 SSTables, Bloom filters, WAL (`SMDBWAL2`), and PITR.
  - ObjectStore & etcd v3 coordination (`Full` and `LeaseOnly` modes) with clock-skew-free Lease HA failover.
  - Multi-tenant MySQL-dialect SQL engine with JSONB, covering JSON inverted indexes, foreign keys, views, triggers, CTEs, and window functions.
  - HTTP/1.1 & HTTP/2 server with TLS 1.3 / mTLS, SSE WAL replication, audit sinks, OpenTelemetry tracing, and OpenAPI 3.1 docs.
  - Zero-dependency SDKs for Rust, Go, Java, TypeScript (Drizzle & Prisma adapters), and Python (DB-API 2.0 & SQLAlchemy dialect).
  - Bilingual user guides (`docs/USER_GUIDE.md` & `docs/USER_GUIDE_EN.md`).
