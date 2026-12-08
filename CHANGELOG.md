# Changelog

All notable changes to **SimpleDB** are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and [Semantic Versioning](https://semver.org/).

---

## [1.3.0] - 2026-12-08

### Added

#### True Cost-Based Optimizer (CBO), Table Statistics, Merge Join & Subquery Unnesting
- **Table Statistics & Histograms (`ANALYZE TABLE` + Auto-Sampling)**: Implemented `ANALYZE TABLE <tbl>` and non-blocking background auto-sampling (`AutoAnalyzeTracker`) persisting `TableStats` (row count, reservoir sample up to 4,096 rows, Chao-extrapolated NDV, Top-8 MCV frequencies, and 32-bucket equi-depth histograms) in the catalog.
- **Cost-Based Multi-Index Selection**: Unified cost model (`choose_access_path_cbo`) comparing `TableScan`, PK point/multi-point/range scans, and all `Ready` B-Tree / Functional / Multi-Valued / Inverted indexes (with covering-index bonus) using MCV/NDV equality selectivity and histogram range interpolation. `EXPLAIN FORMAT=JSON` now exposes `used_stats`, `rows`, and `cost`.
- **Hash Join & Merge Join Execution (`choose_physical_join`)**: Added full `MergeJoin` (supporting `INNER`, `LEFT`, and `RIGHT` joins with zero-sort fast path on PK-ordered inputs and residual non-equi predicates) alongside build-smaller `HashJoin` and `INLJ`, preventing large-table join degradation.
- **Correlated Subquery Unnesting**: Decorrelates correlated `EXISTS` / `NOT EXISTS` (Hash Semi/Anti-Join), correlated `IN` / `NOT IN` (grouped Hash Semi/Anti-Join preserving exact 3-valued SQL `NULL` semantics), and correlated scalar aggregates (`COUNT`/`SUM`/`AVG`/`MIN`/`MAX` in `WHERE` and `SELECT` projection, preserving empty-group `COUNT -> 0` and other aggregates -> `NULL`).

#### High-Frequency MySQL Grammar Parity & Prepared Statement Cache
- **Multi-Table `UPDATE ... JOIN` & `DELETE ... JOIN`**: Full transactional multi-table update/delete with row locking, FK/check constraint enforcement, and trigger firing.
- **Extended Online `ALTER TABLE` & `RENAME TABLE`**: Added `MODIFY COLUMN`, `CHANGE COLUMN`, `RENAME COLUMN`, `ALTER COLUMN SET/DROP DEFAULT`, `DROP COLUMN`, `ALTER TABLE ... RENAME INDEX|KEY old TO new`, and atomic `RENAME TABLE`.
- **DML `RETURNING`**: Added `INSERT ... RETURNING`, `UPDATE ... RETURNING`, and `DELETE ... RETURNING`.
- **Complete `INFORMATION_SCHEMA` & `SHOW` Introspection**: Virtual `INFORMATION_SCHEMA` views (`SCHEMATA`, `TABLES`, `COLUMNS`, `STATISTICS`, `TABLE_CONSTRAINTS`, `KEY_COLUMN_USAGE`, `REFERENTIAL_CONSTRAINTS`, `VIEWS`, `TRIGGERS`, `ENGINES`) plus `DESCRIBE`, `SHOW INDEX`, `SHOW TABLE STATUS`, `SHOW TRIGGERS`, `SHOW ENGINES`, `SHOW VARIABLES`, `SHOW STATUS`, and `SHOW CREATE DATABASE` — all respecting tenant isolation, `as_of_lsn`, `TableStats`, and RBAC.
- **Server-Side Prepared Statement Cache**: Added SQL `PREPARE name FROM '...'` / `EXECUTE name USING ...` / `DEALLOCATE PREPARE name` and HTTP APIs (`POST/GET /v1/prepare`, `POST /v1/execute`, `DELETE /v1/prepare/{stmt_id}`) with automatic Primary routing in Router for cache affinity.

#### Multi-Tenant QoS Governance & Compaction I/O Rate Limiting
- **Per-Query & Per-Tenant Memory Quotas**: Added `TenantQuota.max_query_memory_bytes` (default 64 MiB) and `max_tenant_memory_bytes` (default 256 MiB) with atomic RAII `Drop` accounting (`QueryQos`) and `simpledb_tenant_memory_bytes_in_use` Prometheus gauge.
- **SQL Statement-Level Timeout**: Cooperative deadline checks across scans, joins, sorting, and DML supporting `QueryRequest.timeout_ms`, `X-DB-Timeout-Ms` header, `/*+ MAX_EXECUTION_TIME(N) */` SQL hint, and `TenantQuota.max_query_timeout_ms`.
- **Background Compaction I/O Throttling**: Implemented async token-bucket `CompactionIoLimiter` (`StorageConfig.compaction_io_limit_bytes_per_sec` / `--compaction-io-limit-bps` / `SIMPLEDB_COMPACTION_IO_LIMIT_BPS`) to bound background compaction read/write bandwidth and protect online P99 latency.

#### Multi-Cloud Native Object Storage
- Enabled Apache OpenDAL 0.59 native cloud services (`services-s3`, `services-gcs`, `services-azblob`, `services-oss`, `services-fs`, `services-memory`) with structured configs and URI parsing for **`gs://` / `gcs://` (Google Cloud Storage)**, **`azblob://` (Azure Blob Storage)**, **`oss://` (Alibaba Cloud OSS)**, and **`r2://` (Cloudflare R2)** alongside `s3://`, `file://`, and `memory://`.

#### Fine-Grained DB/Table RBAC & OIDC/JWT SSO (Server + Studio UI)
- **Database/Table-Level RBAC**: Added `Privilege` (`select`, `insert`, `update`, `delete`, `ddl`, `admin`), wildcard `RbacGrant` rules, custom per-tenant role CRUD endpoints (`GET/POST/DELETE /v1/admin/tenants/{slug}/roles`), scoped API key issuance (`rbac_roles` + `grants`), SQL enforcement across DML/DDL/DQL/FastPlan, and RBAC-filtered `/v1/schema` / `INFORMATION_SCHEMA` / `SHOW` visibility.
- **OIDC / JWT SSO Authentication**: Added `aws-lc-rs`-backed `OidcVerifier` (`HS256`, `RS256`, `ES256`) with OIDC Discovery + JWKS caching/refresh, `iss`/`aud`/`exp`/`nbf` checks, cross-tenant claim isolation, admin-role elevation, `GET /v1/auth/oidc/config`, and `GET /v1/auth/me`.
- **SimpleDB Studio OIDC PKCE & JWT Login**: Added Web Crypto PKCE S256 login flow, manual JWT Bearer mode, principal/role badge & sign-out controls, and per-profile `X-DB-Timeout-Ms` setting in embedded Studio UI.

#### GitHub Actions CI & Live E2E Pipeline
- Added [`.github/workflows/ci.yml`](.github/workflows/ci.yml) covering `cargo clippy -D warnings`, workspace tests, live **etcd v3** & **MinIO S3** E2E (`etcd_live_e2e` & `s3_minio_live_e2e`), live 4-language SDK E2E (Go, Python DB-API/SQLAlchemy, TypeScript/Drizzle/Prisma, Java), Studio UI Vitest/build & embedded asset drift check, and Docker Buildx check.

### Fixed
- Completed a comprehensive workspace-wide correctness & stability audit across storage, transactions, SQL execution, HA failover, router, SDKs, and UI — hardening conditional-put idempotency, dropped-tenant catalog compaction, lock/deadlock cancellation, JSONB & JSON Schema edge cases, SQL window/expression/constraint semantics, HA term fencing, SSE & mTLS handling, and multi-language SDK edge cases.

---

## [1.2.0] - 2026-12-08

### Added

#### Kubernetes Cloud-Native Deployment (`s3-only` & `s3-etcd`)
- **Multi-Stage Container Image**: Added production [`Dockerfile`](Dockerfile) and [`.dockerignore`](.dockerignore) shipping `simpledb` (with embedded SimpleDB Studio UI & OpenAPI docs) and `simpledb-cli` on `debian:bookworm-slim` running as non-root UID `10001`.
- **Two Kustomize Production Overlays (`deploy/k8s/`)**:
  - **Solution 1 (`deploy/k8s/overlays/s3-only`)**: Pure S3 / ObjectStore Lease HA with zero external coordinator dependencies.
  - **Solution 2 (`deploy/k8s/overlays/s3-etcd`)**: S3 persistence + bundled 3-node etcd v3.5 StatefulSet (with 10Gi PVC per member, PDB, and external etcd support) plus an optional one-off [`coord-bootstrap-job.yaml`](deploy/k8s/overlays/s3-etcd/coord-bootstrap-job.yaml) for lossless migration from `s3-only` to `s3-etcd`.
  - **Symmetric HA `StatefulSet` + Stateless `Router` Deployment**: 3-replica `simpledb-node` StatefulSet with Headless Service (`publishNotReadyAddresses: true`), `emptyDir` L2 cache & spill storage, `readOnlyRootFilesystem: true`, `startupProbe`/`readinessProbe`/`livenessProbe`, `preStop` drain, PodAntiAffinity, and PodDisruptionBudgets.
  - **Optional Add-ons & Guide**: Added [`deploy/k8s/addons/minio-dev.yaml`](deploy/k8s/addons/minio-dev.yaml) (local evaluation MinIO with auto bucket init), [`deploy/k8s/addons/servicemonitor.yaml`](deploy/k8s/addons/servicemonitor.yaml) (Prometheus Operator scraping), and [`deploy/k8s/README.md`](deploy/k8s/README.md).
- **Kubernetes Runtime Hardening**:
  - Added `SIGTERM` + `SIGINT` graceful shutdown signal handling (`shutdown_signal()`) and configurable `SIMPLEDB_SHUTDOWN_DRAIN_MS` HTTP drain timeout across all node roles.
  - Added `SIMPLEDB_*` environment variable bindings for CLI flags (`SIMPLEDB_COORD_BACKEND`, `SIMPLEDB_NODE_ID`, `SIMPLEDB_ADVERTISE_URL`, `SIMPLEDB_STORAGE`, `SIMPLEDB_HA_STORAGE`, `SIMPLEDB_TOPOLOGY_STORAGE`, `SIMPLEDB_ADMIN_TOKEN`, `SIMPLEDB_ROUTER_ADMIN_TOKEN`, `SIMPLEDB_CELL_ID`, `SIMPLEDB_ETCD_PREFIX`, `SIMPLEDB_ETCD_MODE`, `SIMPLEDB_ETCD_USERNAME`, `SIMPLEDB_AUDIT_WEBHOOK_SECRET`).
  - Filtered empty-string `AWS_ENDPOINT_URL` / `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` env vars so AWS EKS IRSA / Pod Identity credential chains work cleanly out of the box.
  - Added HA-aware dynamic SSE follower (`spawn_ha_hybrid_follower`) so Replicas automatically follow the elected Primary across initial election and failovers without a static `--primary-url`.
  - Separated Router `/v1/health` (liveness, always `200 OK`) from `/v1/ready` (readiness, returns `503` when no upstream is healthy) and preserved demoted former Primary pods in the Router replica pool so restarted StatefulSet pods automatically rejoin read traffic.

#### Storage Engine & Write Concurrency
- **Early Lock Release (ELR) & Pipelined Group Commit (`commit_batch_elr`)**: Releases hot-row locks immediately after memory commit while pipelining object-storage WAL flushes and enforcing `X-DB-Durable-LSN >= commit_lsn` before returning `Durability::Sync` responses.
- **Reverse Block-Streaming K-Way Merge**: Added reverse streaming cursors across MemTables and L0–L4 SSTables with lazy block Range-Gets and `O(LIMIT)` early stopping.
- **Active-Active Multi-Router CAS Topology**: Upgraded persisted Router topology storage to optimistic CAS versioned objects (`router/topology/{rev}.json`), allowing multiple active-active Router replicas to concurrently mutate cells and tenant bindings with zero lost updates.

#### SQL Optimizer & Query Execution
- **Covering Index Scans (Index-Only Scan)**: Answers queries directly from secondary index entries (`EXPLAIN` reports `Using index`) without fetching base table rows.
- **Bidirectional `ORDER BY ... DESC LIMIT` Sort Elimination**: Eliminates filesorts on descending indexed `ORDER BY ... LIMIT` queries using reverse streaming scans with `O(LIMIT)` row reads.
- **Lightweight CBO `INNER JOIN` Reordering**: Automatically reorders multi-table `INNER JOIN` plans based on estimated table cardinality/selectivity so selective tables drive `INLJ`.
- **Multi-Point Semi-Join & `MIN`/`MAX` Pushdown**: Optimized uncorrelated `IN (SELECT ...)` semi-joins and `O(1)` indexed `MIN`/`MAX` seeks.

### Fixed
- **Multi-Standby ObjectStore Election Race**: Added CAS-guarded `LeaseBackend::try_claim_term_after(expected_term, ...)` so racing standby replicas in pure S3 mode cannot preempt and fence a freshly elected term winner.
- **SQL Correctness & Edge Cases**: Hardened composite `UNIQUE` NULL-prefix semantics across `SELECT`/`JOIN`/DML/FK, strict table qualifier validation in Planner & `FastPlan`, `ORDER BY` output-alias shadowing with aggregate expressions, `WINDOW RANGE` `i64` extreme bounds & case-insensitive collations, and bottommost multi-level compaction SST/dropped-tenant reclamation.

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
