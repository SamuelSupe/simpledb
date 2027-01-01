# Changelog

All notable changes to **SimpleDB** are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and [Semantic Versioning](https://semver.org/).

---

## [Unreleased]

## [2.6.0] - 2027-01-01

### Added

- **Configurable 1 / 3 / 5 Raft Voters & Cluster Bootstrap CLI (`simpledb-common`, `simpledb-consensus`, `simpledb-catalog`, `simpledb-router`, `simpledb-server`, `simpledb-bin`)**:
  - Replaced hardcoded 3-voter cluster layouts with configurable **1, 3, or 5** Raft voters per Meta and Data group, adding `simpledb cluster init-native --voters <1|3|5>` (with `--nodes`, `--streams`, `--dr-root`, `--require-three-zones`, `--strict`) and `simpledb cluster validate-native --voters <1|3|5>`.
  - Disambiguated legacy bincode membership/disk decoders for seamless backward compatibility and updated 5-voter `majority()` health voting to select the highest-term leader.
- **Native Multi-Raft Tenant Deletion & Cross-Shard Space Reclamation (`simpledb-storage`, `simpledb-catalog`, `simpledb-router`, `simpledb-server`)**:
  - Implemented full cluster-wide `DELETE /v1/admin/tenants/{slug}` on Native Multi-Raft clusters (explicitly forbidding deletion of the built-in `default` tenant): pushes `FenceTenant` to evict caches, cancel active queries/index jobs, close dump sessions, and abort in-flight transactions across all nodes; settles in-flight 2PC state; atomically removes all tenant catalog slots (`Catalog::purge_tenant`) and bumps `security_epoch`; replicates deterministic `Action::DropTenant` across every Data Raft group (awaiting S3 recovery proof in `Mode::Strict` with retry/legacy-400/wave error isolation); invalidates `CellCoprCache` and locks; and physically reclaims dropped-tenant SST space during compaction.
- **Co-Located Local `UNIQUE` B-Tree & JSON `Inverted` Indexes + Business-Table `FastWrite` (`simpledb-common`, `simpledb-sql`, `simpledb-router`)**:
  - Extended partition co-location to local `UNIQUE` B-tree indexes (covering the partition key) and JSON `Inverted` secondary indexes, eliminating cross-shard 2PC on single-partition writes and exact-equality scans.
  - Unlocked compiled `FastWrite`, `FastBatchInsert` (with wired batch scopes and exact semantic `changed` flag reporting), and raw-byte in-place `patch_encoded_row` updates for business tables carrying secondary, unique, and inverted indexes, and fixed partitioned `CREATE TABLE ... AS SELECT` (CTAS) routing.
- **Wide-Table PAX v2, ZoneMaps & Expanded Vectorized Execution (`simpledb-storage`, `simpledb-sql`)**:
  - Lifted SST v4.1 PAX v2 columnar layout width to **1,024 columns**, `BlockZoneMap` pruning to **64 columns**, and wide-table selection masks; added vectorized `Float64` expression evaluation (including mixed `Float64` `CASE`), vectorized division (`/`), and multi-column (`> 4` keys) vectorized `GROUP BY` alongside parallel `SessionTaskScope` execution and accurate fallback warnings.
- **Unified Zero-Alloc `sql_lex`, AST `RouteTemplate` on `/v1/prepare` & Multi-Type/Composite Proxy Routing (`simpledb-common`, `simpledb-sql`, `simpledb-server`, `simpledb-router`, `simpledb-mysql-proxy`)**:
  - Unified SQL lexing across server and proxy on zero-allocation `simpledb_common::sql_lex`; extended `POST /v1/prepare` to return AST-derived `route_template` (`RouteTemplate`) alongside column metadata.
  - Upgraded `GET /v1/topology/routes` and `simpledb-mysql-proxy` `route_cache` to emit and evaluate multi-type (`Int64`, `UInt64`, collation-normalized `String`, `Bytes`, `Date`, `Timestamp`, `Decimal`, `Bool`) and composite partition-leader routing hints across `HASH`, `KEY`, `RANGE`, `RANGE COLUMNS`, and `LIST` / `LIST COLUMNS`.
- **Meta `security_epoch` Lease & 2-Phase Push Invalidation (`simpledb-catalog`, `simpledb-router`, `simpledb-server`)**:
  - Added a Meta `security_epoch` lease with 2-phase push invalidation (linearizing peer lease recording before snapshot and guarding expiry marks with `grant_seq`), unlocking 0-RTT `allow_lazy` catalog/snapshot reads for Auth/OIDC traffic, all tenants, and non-Meta nodes while preserving immediate cross-node key revocation, tenant suspension, and RBAC enforcement.
- **`WalBackend` Trait Boundary & `Mode::Strict` Single-Shard `FastWriteOp` (`simpledb-consensus`, `simpledb-storage`, `simpledb-router`, `simpledb-server`)**:
  - Isolated Raft log storage (`raft-engine 0.4` TLS block-cache pinning and panic containment/fencing) behind a zero-overhead `WalBackend` / `WalBatch` trait boundary, and unlocked single-shard `FastWriteOp` in `Mode::Strict` while preserving S3 recovery-proof durability guarantees.

### Changed

- **Full Distributed OLAP Optimizer Generalization (`simpledb-storage`, `simpledb-sql`, `simpledb-router`)**:
  - Added online SST row-count estimation, general correlated scalar subquery decorrelation & outer-to-inner join simplification, and general eager join partial aggregation.
  - Generalized `PeerGroups`, CSE scan/aggregation reuse (`group_reuse`), DP join ordering, `RuntimeFilter` chain pushdown, and composable `CompoundPlan`, retiring 7 legacy ad-hoc TPC-H pattern matchers (`bounded_cycle`, `carry_sum`, `try_peer_groups`, `restrict_groups`, `outer_count`, `grouped_counts`, and hardcoded `estimate_leaf_join_cost`).
- **Native Runtime Performance, Cleanup & Fairness (`simpledb-consensus`, `simpledb-txn`, `simpledb-router`, `simpledb-server`)**:
  - Replaced receipt routing scans with **O(1) bucket-tagged UUIDv4 receipts** and added geometric unordered `LIMIT` scan waves.
  - Added adaptive `fsync` EWMA batching in `sync::Lane` and generalized per-tenant sharded atomic quota leasing and RW snapshot tracking in `TxnManager`.
  - Fully retired `ready_read_overlap`, `overlap_commit_hint`, `driver/overlap.rs`, and `disk/exact.rs`, explicitly classifying `Optimizations::STABLE_FLAGS` vs `EXPERIMENTAL_FLAGS` (`preupload`, `shadow_cut`).

### Fixed

- **SQL Semantics Honesty & Batch-Transaction Prefetch (`simpledb-sql`)**:
  - Wired `div_precision_increment`, `ERROR_FOR_DIVISION_BY_ZERO`, `lock_wait_timeout`, honest `Note(1235)` unsupported-option warnings, and batch-transaction PK prefetch.
  - Verified across **1,048 passed, 0 failed** tests across all 13 workspace crates / 86 targets in OrbStack Linux (`clippy --workspace --all-targets -- -D warnings` clean).

## [2.5.6] - 2026-12-30

### Security & Stability

- **Full-Stack Security & Stability Hardening — 60 Verified Fixes (19 Critical, 26 High, 15 Medium) across 13 Crates (947 Workspace Tests + 26/26 Live Adversarial Probes)**:
  - **Distributed Row Locking, Catalog, Partition DDL & Storage/Consensus Hardening (`simpledb-common`, `simpledb-consensus`, `simpledb-storage`, `simpledb-txn`, `simpledb-catalog`, `simpledb-router`, `simpledb-server`)**:
    - **Quorum-Fenced, Authenticated Distributed Row Locks**: Added `LeaderAuthority` to `LeaderLockService` requiring `is_serving_leader()`, pre-grant `read_index().await`, and post-grant `try_lease_read()`/`read_index()` verification (rolling back on leadership loss) while mapping `NotLeader` hints to real `node_id`s; fenced and aborted transactions via `TxnManager::abort_lost_lease` whenever lease renewal fails or returns `Acquired(false)`/`Fenced` (`LeaseTable` tracks `lease_epoch` and `evicted_txs` to forbid partial-lease resurrection); introduced RAII `RemoteReleaseGuard` and `release_tx_all_groups` to eliminate cluster-wide lock leaks on future cancellation or partition `SPLIT`/`DROP`; added monotonic `lock_seq` anti-reorder tracking, per-key `pending_remote_ops` serialization barriers, per-group retry workers, and awaited async unlock/rollback on SQL paths; migrated `/internal/v1/locks` off static `bootstrap_id` tokens onto `cluster.net` (HMAC-SHA256 + anti-replay + certificate-pinned mTLS), capped `lease_ttl_ms <= 300_000` with `Instant::checked_add`, rejected illegal `Downgrade` escalation to `Exclusive`, and switched to remote-first lock acquisition when a remote coordinator is present.
    - **Native Partition DDL, Multi-Table `RENAME`, JSON `PathId` & RBAC/Lock Closure**: Fixed Native Multi-Raft `ALTER TABLE ... ADD/DROP/TRUNCATE PARTITION` to validate active `cell_id`s, advance `GlobalTableMeta`/`partition_epoch`, and strip `phys.partition` before persisting `entry.versions`; fixed multi-table atomic `RENAME TABLE` swaps to match `GlobalTableMeta` by `(tenant_id, table_id)`; serialized multi-node JSON inverted-index `PathId` allocation through shared MVCC `jpath_seq/<tbl>/<idx>` keys with cache-miss rescan; removed fail-open fallback in `TenantRegistry::revalidate_live_context` when custom OIDC roles are deleted (preserving `privilege_ceiling`); enforced `__gidx_*` and `Privilege::Select` checks before planning/`select_cache` lookup and wired `table_locks.check` across all 5 partitioned read paths.
    - **Storage, Manifest, Split, PITR & Consensus Bounds**: Bounded `RangeExpr` (`<= 64` tokens, depth `< 16`) and `LIST` partitions (`<= 65,536` values via `BTreeSet`); cleaned up ghost `Directory.nodes` on cancelled stalled `Intent::Join`; hardened `install_zero_copy_split_ssts` (rejecting non-`LocalFs` targets, canonical parent/symlink checks, removing read-only `create_dir_all`); validated SST v4 `BlockIndexEntry` lengths/offsets and `SMDBMNF4` `prev_manifest_path`, monotonic `manifest_id`, and PITR hop bounds; enforced `extract_tenant_id(k) == Some(tenant)` on `DataMachine` writes plus `DataMachine::load` `prewrite_bytes`/redo saturating checks; rebuilt `ReplayCache` with per-sender isolated quotas, strict `<` same-ms watermarks, and local monotonic-anchored receive timestamps (NTP-safe); validated `Node::validate()` and TLS/pin consistency on `Network::install`/`set_node`; and fixed GC `pinned_snapshots` TOCTOU, `CellLockTable` off-lock counter races, and `SstCursor::seek_ge` deferred materialization.
  - **SQL Engine RBAC, Multi-Tenant Isolation & Crash/OOM DoS Elimination (`simpledb-common`, `simpledb-sql`)**:
    - **Zero Remote Panics**: Fixed UTF-8 boundary slicing panics in `parse_time_zone` (`tz.rs`) and `format_trigger_body_compound` (`triggers.rs`), plus overflow panics in `MAKEDATE` (`doy <= 3_652_425` / `try_days`) and `FROM_UNIXTIME` (`checked_mul`).
    - **OOM & Quota Enforcement**: Enforced `chk_str_len` + `BINARY(n <= 255)` in `CAST(... AS BINARY(N))`, pre-allocation `MAX_STR_BYTES` check in `QUOTE()`, `MAX_FN_ARGS_BYTES` loop accounting in `JSON_ARRAY_INSERT`, zero-clone `Vec<&Value>` with deadline + `QueryQos` accounting in `JSON_TABLE`, tenant timeouts + `BindBudget` (16,384 cols, 64 view expansions, `(db, view)` memoization) in `PREPARE`/`I_S.COLUMNS`, per-session `8 MiB` `@user_vars` quota wired into `TenantMemRegistry`, and row-billed atomic rollback on `ALTER TEMPORARY TABLE` budget overruns.
    - **RBAC, `__gidx_*`, Metadata Oracles & Tenant Isolation**: Closed RBAC/`__gidx_*`/view-cycle gaps in `LATERAL` (`derive_lateral_schema_static`), `EXPLAIN` (`view_depth`/`query_depth`/4096-row cap), CTE-shadowed `rewrite_select_defaults`/`enrich_select_columns`, `from_cols`, and trigger static authorization (ODKU, `REPLACE`, multi-table writes, `IF`/`ELSEIF` conditions); blocked `__gidx_*` across all `ExtraCommand` DDL/maintenance paths (`CONVERT CHARSET`, `INDEX VISIBILITY`, `ADD/DROP/TRUNCATE PARTITION`, `ANALYZE TABLE`); restricted `INFORMATION_SCHEMA.STATEMENT_STATS` to tenant admins; isolated `SHOW STATUS` metrics and cross-tenant `KILL`/`KILL QUERY` by `(tenant_id, conn_id)` (uniform `UnknownThreadId`); and closed table/index/trigger/partition existence oracles.
  - **HTTP Server, Logical Dump & MySQL Proxy Hardening (`simpledb-common`, `simpledb-server`, `simpledb-mysql-proxy`)**:
    - **Ingress, Protocol & Metrics Security**: Bounded `SDQ1` binary params (`<= 65,536`) and `CELL_WIDE_DECIMAL` (`<= 512` bytes, `1..=65` digits) in both `protocol.rs` and `codec.rs`; moved tenant concurrency & `ReadOnly` checks before HTTP body decompression/buffering (`TenantReq::prepare_ex`), added global/tenant `IngressMemGuard`, and capped `POST /v1/sessions` at `4 KiB`; made `/v1/metrics` fail-closed (requiring `admin_token` or OIDC admin JWT) whenever `auth_enabled` or OIDC is active and `metrics_auth_token` is unset; gated `x-db-client-host` (validated `<= 255` bytes) and `x-db-conn-id` via `CallerTrust` (mTLS, signed route, loopback, tenant admin, or `SIMPLEDB_TRUSTED_PROXY_IPS`, with TLS `ConnectInfo` wired in `tls.rs`); added RAII `PiggybackTxGuard` on `/v1/query` `begin_tx` disconnects; and added atomic slot reservation + trigger `Privilege::Select` checks in `dump.rs`.
    - **MySQL Proxy Parity, RBAC & Resource Bounds**: Enforced `COM_PROCESS_KILL` / `KILL <id>` RBAC (blocking cross-principal `ro_user` kills with `1095` and requiring upstream authorization before dropping local TCP); aligned `NO_BACKSLASH_ESCAPES` across proxy and server SQL lexers/splitters/classifiers and multi-statement variable rewrites; made `LOAD DATA LOCAL INFILE` incremental per batch with `net_read_timeout`, rollback-before-bounded-drain error handling, and `transaction_read_only` enforcement; added proxy server-side cursor limits (`max_open_cursors_per_conn = 16`, `64 MiB`/conn, `256 MiB` global, `cursor_idle_timeout_secs = 120`) plus `query_stream` error transaction cleanup; and hardened `parse_quoted_type_members` against non-ASCII UTF-8 boundaries.

## [2.5.5] - 2026-12-30

### Added

- **MySQL 8.0 / 8.4 Compatibility Expansion (`simpledb-common`, `simpledb-catalog`, `simpledb-txn`, `simpledb-sql`, `simpledb-server`, `simpledb-router`, `simpledb-mysql-proxy`)**:
  - **Types, Collations & Full IANA Time Zones (`simpledb-common`, `simpledb-sql`)**: Unified `8.4.4-SimpleDB-2.5.5` server identity; implemented CLDR 30.0.3 / MySQL 8.4 multi-level UCA 9.0.0 collations (`utf8mb4_0900_ai_ci`, `utf8mb4_0900_as_ci`, `utf8mb4_0900_as_cs`), distinct `utf8mb3_*` and official `latin1_*` collations with strict `COLLATE` validation; integrated full ~597 IANA time zones via `chrono-tz` with historical DST transitions and host `SYSTEM` detection; added `DECIMAL(65,30)`, numeric `TIME(fsp)`, strict temporal/float parsing, MySQL coercion rules, and left-to-right `UPDATE` / `ON DUPLICATE KEY UPDATE` assignment evaluation.
  - **Extended Partitioning (`RANGE COLUMNS` / `LIST`) & Distributed Row Locking (`simpledb-catalog`, `simpledb-txn`, `simpledb-server`, `simpledb-router`)**: Added multi-column `RANGE COLUMNS` and `LIST` / `LIST COLUMNS` partitioning up to `MAX_PARTITIONS = 8192` per table with AST `RangeExpr` evaluation, partition pruning, partitioned `AUTO_INCREMENT`, `ALTER TABLE ... ADD/DROP/TRUNCATE PARTITION`, `EXPLAIN DISTRIBUTED`, and unified `SqlEngine`-over-`Store` fallback for complex partitioned reads. Added Data-group Raft Leader coordinated distributed row locking (`FOR UPDATE`, `FOR SHARE`, `LOCK IN SHARE MODE`, `NOWAIT`, `SKIP LOCKED`) over internal-only mTLS peer RPC with automatic `ttl / 3` lease renewal, bounded async release retry, fail-closed routing, per-key `key_baselines` (`READ COMMITTED` and `REPEATABLE READ + FOR UPDATE`), and InnoDB-compatible full-transaction deadlock rollback (`ERR 1213`).
  - **Advanced SQL, Compound Triggers, Metadata & Unmodified MySQL 8.4.8 / `mysqldump 8.4.8` Parity (`simpledb-sql`, `simpledb-mysql-proxy`)**: Added `LATERAL` derived tables & `JSON_TABLE`, compound `BEGIN ... END` triggers with `IF` / `ELSEIF` and clean MySQL `SIGNAL SQLSTATE` formatting, real multi-row `EXPLAIN`, **24 standard MySQL 8.0/8.4 `INFORMATION_SCHEMA` tables** (plus `statement_stats`), exact MySQL 8.0 `SHOW` schemas (including `SHOW COLUMNS`/`DESCRIBE` and `LOCK TABLES READ` on views), unmodified `mysqldump 8.4.8 --single-transaction` and MySQL 8.4.8 CLI/protocol compatibility (`COM_CHANGE_USER`, `COM_STMT_FETCH`, 64 MiB `SDQ1` binary uploads, enriched `ColumnDefinition41`, `CLIENT_FOUND_ROWS`, `GET_LOCK(name, timeout > 0)`), and atomic streaming `LOAD DATA LOCAL INFILE` (`SET` / `@var` / `PARTITION`).

### Changed

- **Full-Stack Hardcode Elimination & Architecture Hardening (`simpledb-common`, `simpledb-sql`, `simpledb-server`, `simpledb-mysql-proxy`)**:
  - **AST + Schema-Binder `/v1/prepare` with RBAC (`simpledb-sql`, `simpledb-server`, `simpledb-mysql-proxy`)**: Replaced the legacy ~950-line heuristic prepare scanner (`legacy_prepare_describe`) with a full AST + Schema-Binder implementation (`describe_prepared_sql`) performing prepare-time RBAC and table validation, alongside lexer-based SQL parsing and real session/metadata state tracking.
  - **Lossless Binary Framing (`SDB3`/`SDM2`), Structured Errors & Configurable Limits (`simpledb-common`, `simpledb-server`, `simpledb-mysql-proxy`)**: Upgraded binary wire framing to lossless `SDB3` (single result) and `SDM2` (multi-statement) envelopes; added structured `ErrorBody.kind` and `X-SimpleDB-Error-Kind` headers so proxy failover/session-heal/deadlock paths never depend on fragile error-string matching; made HTTP request body limits configurable via `ServerOptions` (`max_query_body_bytes`, `max_compressed_body_bytes`).
  - **Streaming Cursor Safety, Session State & Honesty Guarantees (`simpledb-sql`, `simpledb-server`, `simpledb-mysql-proxy`)**: Hardened streaming `COM_STMT_FETCH` cursors, dynamic `SHOW SESSION/GLOBAL VARIABLES` overlay, compound trigger statement splitting, and accurate `USER()` vs `CURRENT_USER()` host splitting; reported `StrictSnapshot` honestly as `STRICT-SNAPSHOT` (never disguised as `SERIALIZABLE`, which is explicitly rejected with `ERR 1235`). Verified across 891 workspace tests and 142/142 live MySQL 8.4.8 CLI & `mysqldump 8.4.8` compatibility checks.

## [2.5.4] - 2026-12-26

### Fixed

- **Distributed Consistency, `CellCoprCache` & Native MySQL Proxy Failover (`simpledb-storage`, `simpledb-server`, `simpledb-mysql-proxy`, `simpledb-router`)**:
  - **Eliminated Live 3-Node Native Cross-Shard Torn Reads (`simpledb-storage`, `simpledb-server`)**: Updated `apply_wal_ops` and `handle_stream_commit` to record non-Percolator `DATA_TAG_ROW` commits with their real `commit_ts` instead of `0` in `table_write_state`, and hardened `CellCoprCache::dekker_probe` to fail closed whenever `table_write_gen > 0 && max_cts == 0` and require `rts >= visible_lsn` when `wgen == 0` (preventing both lagging-snapshot torn `PartialAgg` caching and post-restart cold historical `AS OF` cache poisoning while keeping active cache hits).
  - **Preserved Explicit Transactions & Lazy `BEGIN` Across Errors and Session Expiry (`simpledb-mysql-proxy`)**: Tracked explicit vs implicit `pending_tx` state so statement-level errors (`1062`/`1146`/`1290`/etc.) during piggybacked `BEGIN` / `START TRANSACTION [READ ONLY]` never silently downgrade subsequent statements to read-write `AUTOCOMMIT`, and ordered expired-session (`1054`) self-healing before `pending_tx` error cleanup so retries preserve lazy `begin_tx`.
  - **Hardened Native Rolling-Restart & Primary-Down Failover (`simpledb-mysql-proxy`, `simpledb-router`)**: Replaced silent `tx_ep` -> primary redirects with direct pre-execution detection and dead/draining `sid_ep` self-healing across session statements; added an RAII `RefreshClaim` drop guard, cooldown-accelerated route refresh, pre-execution `node draining` (`503`/`1205`) and healthy cached-peer failover (preserving `GENERATION_MISMATCH` fencing and zero duplicate writes); refreshed `/v1/topology/routes` via `ensure_read()` when Meta is reachable (graceful cached fallback when unreachable) and sorted `RANGE` partition bounds defensively.
- **Native DR Archiving, `strict::Journal` & Receipt UUIDv4 (`simpledb-storage`, `simpledb-server`, `simpledb-router`)**:
  - **Eliminated Silent Holes on `strict::Journal` Overflow (`simpledb-storage`)**: Added a backward-compatible sticky `Event::Overflow(u64)` barrier at `MAX_JOURNAL_MARKS - 1` (65,535) that re-anchors across partial/raced `published(through)` updates, forces `full() == true`, and blocks incremental targets past the overflow point.
  - **Prevented Partial-Shard `AsyncOneRtt` Stall & `needs_cut` Starvation (`simpledb-server`)**: Replaced `(Published, bool)` with `PrefixResult { published, stalled_groups, pending_cut }` + `classify_prefix()` and per-shard `stalled_since` tracking so active writes on unrelated shards cannot starve bounded 5s fallback or pending cuts on a stalled shard; tracked `requested_full_cut` so Balanced full-cut requests do not bounce in `close_round()`.
  - **Fixed RFC 4122 UUIDv4 Version/Variant Bits in Native Transaction Receipts (`simpledb-server`)**: Stamped version (`0x40`) and variant (`0x80`) bits in `receipt::choose` / `choose_slice`, restoring strict UUIDv4 compliance in `native_cluster.py`.
- **SQL Accuracy, MVCC Quotas, Memory Accounting & DoS Hardening (`simpledb-sql`)**:
  - **Closed Cross-Type Temporal ↔ `VARCHAR` Foreign-Key & Planner Pushdown Bugs**: Fixed unindexed/indexed/PK FK enforcement (`RESTRICT`/`CASCADE`/`SET NULL`, `ParentLookup`, `ALTER TABLE`) and planner equality/`IN`/`OR`/composite-tuple-`IN` pushdowns between `DATE`/`TIMESTAMP`/`DATETIME(fsp)` and `VARCHAR`/`TEXT` (including exact-midnight timestamp strings).
  - **Aligned `ProbeStrInterner` Collations (`utf8mb4_general_ci` & `gbk_chinese_ci`)**: Unified ASCII and non-ASCII folding to `to_ascii_uppercase` so broadcast `GROUP BY`/`JOIN` aggregations match exact collation semantics.
  - **Hardened `FastWrite` Receipts, Storage Quotas & Batch Insert Write-Buffers**: Guarded standalone fast-write dispatch when `tx_receipt_id` is set, enforced post-patch storage delta and `max_storage_bytes == 0` checks on fast-write paths, and added `tx.write_buffer` probing plus final-row quota validation in `execute_fast_batch_insert` and DML paths.
  - **Fixed OLTP Literal Normalizer, Vectorized JSONB Fallback, `CellBudget` Leaks & Deep-Expression Stack-Overflow DoS**: Bailed out of `normalize_oltp_literals` on `WINDOW`, `OVER`, `FETCH`, and non-`INSERT` `INTO`; fell back cleanly on `DbError::Unsupported(_)` with prior partition budget release in `fast_vec_group_agg`; eliminated single-worker and early-error `CellBudget` leaks; bounded cumulative SQL expression AST depth (`128`) and flattened left-associative operator chains iteratively in `eval_expr`/`eval_binary_op`.

## [2.5.3] - 2026-12-25

### Performance & Tail-Latency Fixes

- **`AsyncOneRtt`-Aware Non-Blocking Incremental DR Archiving (`simpledb-storage`, `simpledb-server`)**:
  - Added `#[serde(default)] pub async_1rtt: bool` to `strict::Prewrite` and updated `strict::select()` to trim any unsettled `Protocol::AsyncOneRtt` prepare before selecting prefix ends, preserving the `BUG-C1` disaster-recovery safety invariant (`chosen.open` never retains an unsettled `AsyncOneRtt` prepare, and `audit_archive` continues to strictly reject them).
  - Rewrote `strict::select()` from an $O(N^2)$ full-rescan loop into a worklist-driven linear-time prefix-shrinking closure (verified against a naive fixed-point oracle via `proptest!` plus a 1,000-transaction cascade test).
  - Restored non-blocking `strict_prefix` incremental archiving in `Mode::Balanced` with cluster-wide stall tracking (`stalled_since`, bounded 5s / debt-watermark fenced fallback for crashed coordinators), cutting sealed rounds during 3-node benchmarks by **94%–96.5%** (MySQL `115 → 4`, HTTP `68 → 4`) and eliminating `seal_timeouts` completely (`536 / 2,014 → 0`).
- **2PC Completion Batching, Fast Fenced Settlement & `seal_notify` Tuning (`simpledb-server`)**:
  - Reduced `enqueue_complete_step` (`complete_batchers`) linger from `60ms / 128` to `10ms / 64`, cutting in-flight incomplete 2PC accumulation by ~6x.
  - Raised `fence_groups` settlement concurrency from `buffer_unordered(8)` to `buffer_unordered(64)` so concurrent `Step::Resolve`/`Step::Complete` writes coalesce into `Action::Wave` entries on legitimate cuts (DDL / rolling base / stalled-coordinator fallback).
  - Increased `seal_notify` `watch::Receiver::wait_for` fallback timeout from `25ms` to `100ms` in `refresh_admission` and `fast_single_write`, eliminating redundant Meta TSO retry storms during cuts.
- **3-Node Same-Session Benchmark Results (vs v2.5.2, OceanBase CE v4.4.2.1 & TiDB v8.5.3)**:
  - **MySQL v10 (27 workloads + 630k Bulk Load)**: **24/28 QPS wins** (head-to-head `25:2` vs OceanBase, `24:3` vs TiDB) and **22/27 lowest P99** (`ACID_CrossShard_2PC_c32`: `1,784 → 3,040 QPS` / P99 `99.24 → 31.24 ms`; `Sustained_30s_80R20W_c64`: `17,789 → 24,055 QPS`, worst-1s P99 `134.50 → 34.22 ms`; `Write_SingleInsert_c64`: `3,627 → 5,669 QPS` / P99 `169.99 → 67.85 ms`; `Read_PK_Point_c128`: `55.8k → 132.0k QPS` / P99 `3.62 ms`).
  - **Native HTTP (`proxy-suite`)**: `ACID_CrossShard_TxBatch_c32` `1,302 → 3,533 QPS` (+171%) / P99 `201.78 → 21.61 ms` (-89%); `ACID_CrossShard_2PC_c32` `955 → 2,215 QPS` (+132%) / P99 `239.68 → 89.75 ms` (-63%); `Write_PointUpdate_c64` `5,178 → 8,252 QPS` / P99 `82.73 → 20.33 ms`.

## [2.5.2] - 2026-12-25

### Performance

- **100x–1,383x SQL & Storage Hot-Path Acceleration (`simpledb-sql`, `simpledb-storage`, `simpledb-common`)**:
  - **Composite Tuple `IN` Indexing & Hash Lookup (`simpledb-sql`)**: Multi-column tuple `IN` (`(a, b) IN ((...), ...)`) now pushes down directly to composite PK/secondary B-tree index prefix scans and uses O(1) `HashSet` lookup on unindexed paths.
  - **PAX Direct `GROUP BY` & Top-N (`simpledb-sql`, `simpledb-storage`)**: Direct PAX columnar decoding and fast aggregation for `GROUP BY` / `HAVING` / Top-N scans, avoiding full-row materialization on unprojected columns.
  - **`LEFT JOIN` Smaller-Left Hash Build & `FK ON DELETE CASCADE` Batch HashMap (`simpledb-sql`)**: Builds hash tables on the smaller left input for `LEFT JOIN` while preserving unmatched `NULL` rows, and replaces per-row child table scans during `ON DELETE CASCADE` with batch HashMap resolution.
  - **Standalone `FastWrite` PK Updates & Lean Codebase (`simpledb-sql`, `simpledb-catalog`, `simpledb-router`, `simpledb-server`)**: Enabled standalone compiled fast-write PK updates (`UPDATE ... WHERE pk = ?`) and removed >4,200 lines of obsolete/dead code paths across crates while preserving full API and protocol compatibility.

### Security

- **Cross-Tenant & Intra-Tenant Privilege Isolation (`simpledb-common`, `simpledb-catalog`, `simpledb-sql`, `simpledb-server`, `simpledb-router`, `simpledb-sdk`)**:
  - **Fixed `CHECK_CACHE` Cross-Tenant & Temp-Table Poisoning (`simpledb-sql`)**: Keyed `CHECK_CACHE` by full structural fingerprint (`db_id`, `table_id`, `schema_version`, table name, all column definitions/collations, and check constraint SQL) with strict structural equality verification on cache hit.
  - **Eliminated Stored Privilege Escalation via `CREATE TRIGGER` (`simpledb-common`, `simpledb-catalog`, `simpledb-sql`)**: Validated trigger-body table privileges at `CREATE TRIGGER` time, persisted creator RBAC metadata (`definer_*`) on `TriggerSchema`, and intersected `invoker ∩ definer` via `TenantContext::with_privilege_ceiling` on every trigger invocation (including nested trigger chains).
  - **Immediate Cross-Node Revocation, Suspension & RBAC Downgrade Enforcement (`simpledb-router`, `simpledb-catalog`, `simpledb-server`)**: Required `local_clock().is_ok()` for `can_lazy_begin()`, forced linearizable Meta snapshots after pre-auth whenever auth/OIDC is enabled or targeting non-default tenants, and re-validated live key existence, tenant status, and RBAC grants in `TenantReq::finalize` (including active interactive `/v1/tx/commit`).
  - **Blocked All `__gidx_*` Shadow-Table Bypasses & Table-Scoped Admin Escalation (`simpledb-sql`)**: Rejected `__gidx_*` access on fast batch `INSERT`, `LOCK TABLES`, `CREATE TABLE ... LIKE`, and `FOREIGN KEY REFERENCES`; restricted `KILL QUERY` across principals and tenant-wide `PROCESSLIST`/`STATEMENT_STATS`/`SHOW STATUS` strictly to `*.*` tenant admins (`is_tenant_admin()`).
  - **Fixed Rust SDK `SimpleDbClient::for_tenant` `admin_token` Leak (`simpledb-sdk`)**: Cleared `admin_token = None` when deriving tenant-scoped clients.
  - **Closed Metadata Existence Oracles & Principal-Scoped `X-SimpleDB-Tx-Id` (`simpledb-sql`, `simpledb-server`)**: Authorized before table lookup in `DROP INDEX`, `ALTER INDEX`, and `stream_scan` without leaking hidden table names; scoped caller-supplied `X-SimpleDB-Tx-Id` receipts by principal hash.
- **Transport, Protocol, OIDC, SSRF & DoS Hardening (`simpledb-consensus`, `simpledb-server`, `simpledb-mysql-proxy`, `simpledb-common`, `simpledb-sql`)**:
  - **MySQL Proxy Conditional Comment (`/*!...*/`) Alignment (`simpledb-mysql-proxy`)**: Aligned `interceptor.rs` unconditionally with upstream `parser.rs` for all `/*!<digits> ... */` blocks, made leading comment unwrapping quote-aware, and handled mid-statement/trailing conditional comments across `EXPLAIN ANALYZE`, `FOR UPDATE`, `CREATE TEMPORARY TABLE`, and `COMMIT AND CHAIN`.
  - **Zero-TSO Pre-Auth Anti-DoS Gate (`simpledb-router`, `simpledb-server`, `simpledb-catalog`)**: Verified admin tokens, OIDC JWTs in memory, API key syntax (`smdb_...`), and bounded per-slug/global miss-refresh rate limits before allocating Meta TSO snapshots on both bound and unbound requests.
  - **External HTTP Client Isolation & OIDC/OTel Hardening (`simpledb-server`)**: Added `build_external_http_client` (no internal cluster mTLS client cert, redirects disabled) for OIDC/OTel/audit sinks; added `validate_oidc_url` blocking cloud metadata (`169.254.0.0/16`), link-local/private SSRF, plaintext remote HTTP, and URL credentials; enforced OIDC Discovery `issuer` matching, non-empty `sub`, and mandatory `audience`/`client_id`; redacted OIDC 401 errors and OTel export error URLs.
  - **Internal Raft Replay Window, Sharding & Strict RPC Decoding (`simpledb-consensus`, `simpledb-server`)**: Extended `REPLAY_TTL_MS` to `2 * MAX_FRAME_SKEW_MS + 5s` (125s) with never-early-expire skew guard, expanded replay cache to `1,048,576` entries sharded by `(from, nonce)` across 16 shards with shared eviction watermarks, aligned RPC `MAX` with `FRAME_HEADER_LEN`, and enabled `.reject_trailing_bytes()` on `rpc::decode`.
  - **Memory Accounting & Server Surface Hardening (`simpledb-sql`, `simpledb-common`, `simpledb-mysql-proxy`, `simpledb-server`)**: Charged `fast_bcast` `BuildOnly`/`ProbeStrInterner` to `CellBudget`, bounded `decode_binary_query_resp` pre-allocation, charged 64B per-entry overhead on `COM_STMT_SEND_LONG_DATA`, normalized SQL literals in slow-query logs, enforced hard non-renewable `max_lifetime_ms` on dump sessions (`SIMPLEDB_DUMP_SESSION_MAX_LIFETIME_SECS`), spawned the session/dump reaper in Native Multi-Raft mode, defaulted CORS to same-origin (`SIMPLEDB_CORS_ALLOWED_ORIGINS`), added `CSP`/`X-Frame-Options: DENY`/`Referrer-Policy: no-referrer` headers on `/ui` & `/v1/docs`, and replaced `innerHTML` with DOM `textContent` in `docs/docs.html`.

### Fixed

- **Native Multi-Raft DR Safety, Placement Deadlocks & Schema TOCTOU (`simpledb-server`, `simpledb-storage`, `simpledb-catalog`, `simpledb-router`, `simpledb-sql`)**:
  - **Balanced Mode DR Archive Safety**: Stopped routing `Mode::Balanced` cuts through `strict_prefix` (preventing `Protocol::AsyncOneRtt` prepared transactions from being discarded as abandoned Strict prewrites on DR restore) and added a structural guard in `audit_archive` rejecting unsettled `AsyncOneRtt` prepares.
  - **Cluster Placement Deadlock Recovery**: Allowed `Command::Cancel` on stalled `Intent::Join` (`Joining`) and `Intent::Maintain` (`Quiescing`/`Offline`) jobs and permitted `Command::Unavailable` for `Intent::Drain` in `Phase::Verifying` to transition cleanly to `Phase::Degraded`.
  - **Fast-Path Schema-Version TOCTOU**: Added explicit `expected_schema: u64` validation across all 5 distributed fast read/write storage methods so concurrent DDL falls back safely instead of corrupting indexes or row projections.
- **Distributed SQL, Vectorized Aggregation, DDL & Proxy Correctness (`simpledb-router`, `simpledb-sql`, `simpledb-server`, `simpledb-mysql-proxy`, `simpledb-consensus`, `simpledb-tso`)**:
  - **Distributed `BatchKeys` Join on `UNSIGNED` PKs**: Aligned `UnsignedTinyInt`/`UnsignedSmallInt`/`UnsignedInt` key encoding to `Datum::Int64` (matching `Datum::cast_to`), fixing silent empty results on distributed joins.
  - **`CellCoprCache` Isolation**: Blocked backtick-quoted volatile functions (`` `RAND`() ``, `` `NOW`() ``) from caching, keyed `CoprCacheKey` on `div_by_zero_null`, and propagated `DIV_BY_ZERO_NULL` into `olap_runtime()`.
  - **Vectorized `PartialAgg` & Collated Operations**: Projected only referenced columns in `VecAggWorker::flush_fallback` with automatic async-blob fallback on `Unsupported`, aligned `TIME` vs `BLOB` hash-join domain to String, unified `Date`/`Timestamp`/`String` exact-comparison triggers and CI `GROUP_CONCAT(DISTINCT)` deduplication, and added periodic `budget.tick()` inside exact scans.
  - **DDL & SQL Edge Cases**: Rejected dual `AUTO_INCREMENT` on implicit-rowid tables and `DROP PRIMARY KEY` when `AUTO_INCREMENT` is present; validated existing rows on `ADD COLUMN ... GENERATED VIRTUAL NOT NULL`; stripped non-`Ready` indexes and `is_global` on `CREATE TABLE LIKE`; validated cross-DB `RENAME` and source `SELECT` privileges before committing active interactive transactions; fixed `TRUNCATE` large-scale `u32` wrap and `SIGN` underflow on tiny `WideDecimal`; prevented `START TRANSACTION READ WRITE` from overriding `ro_user` in `simpledb-mysql-proxy`.
  - **Additional Formal-Invariant Fixes**: Fixed multi-column `ENUM` partition pruning, `SPLIT PARTITION` logical range ordering, `UnsignedBigInt` route-hint hash parity, `EXPLAIN ANALYZE <DDL>` proxy classification, non-ASCII `StrIn` raw-predicate fallback, `patch_encoded_row` simultaneous evaluation, and added 1-to-1 property-based & 3-node Native Multi-Raft E2E tests (762 passing workspace tests, 0 clippy warnings).

## [2.5.1] - 2026-12-21

### Added

- **Partition Co-Located `LOCAL` Secondary Indexes (`simpledb-common`, `simpledb-router`)**: Non-unique `LOCAL` B-tree secondary index keys now extract their trailing primary key (`extract_pk_from_btree_index_key`) and route to the exact same partition Raft shard as the owning base row, eliminating cross-shard 2PC during bulk loads and single-partition DML. Exact full-column equality scans on Range-partitioned tables (`is_exact_btree_index_eq_prefix`) short-circuit sequentially on the first shard satisfying `LIMIT` with same-shard base-row lookups.
- **MySQL Proxy Partition-Leader Routing & Lazy `BEGIN` Affinity (`simpledb-mysql-proxy`, `simpledb-server`, `simpledb-router`)**: Added `GET /v1/topology/routes` and an in-proxy partition-leader route cache (`route_cache.rs`) that routes stateless PK point lookups, single-partition ranges, inserts, and piggybacked lazy `BEGIN` interactive transactions directly to the target partition's Raft leader.
- **Optional Zero-Receipt Native Fast Path (`simpledb-server`, `simpledb-mysql-proxy`, `simpledb-router`, `simpledb-storage`)**: Added the optional `X-DB-No-Receipt: 1` request header (used automatically by `simpledb-mysql-proxy` on Native Multi-Raft clusters when no explicit `X-Client-Tx-Id` / `Idempotency-Key` is provided) to skip synthetic `__txr:` receipt generation and storage on non-idempotent MySQL protocol writes.
- **Multi-Lane Data WAL Sharding & `Action::FastBatchWave` Packing (`simpledb-consensus`, `simpledb-storage`, `simpledb-server`)**: Added deterministic multi-lane Data Raft WAL sharding (`Pool::open_with_lanes`) and `Action::FastBatchWave` to pack contiguous `InsertBatch` requests into a single Raft log entry.

### Changed

- **Multi-Raft Write Pipeline, Hot-Key Folding & Existence Probing (`simpledb-server`, `simpledb-router`, `simpledb-storage`)**:
  - Fixed `Prefix::from_planned` reply-count accounting on folded hot-key `AtomicUpdate` waves so `MAX_INFLIGHT = 2` speculative pipelining remains active under hot-key contention.
  - Replaced heap-allocating receipt placement with zero-allocation stack-buffered 512-attempt `place_slice`, eliminating silent 1-in-261 single-shard-to-2PC fallbacks and reducing `HotKey100` OCC retries to zero.
  - Added single-lock SST-range-pruned `LsmCore::any_live_key_exists` / `DataMachine::any_live_row_exists` for monotonic insert fast-path validation and enabled `InsertBatch` coalescing during active `fdatasync` windows (`wait_journal_idle`).
- **Interactive 2PC, WAL Compression & Flush Tuning (`simpledb-sql`, `simpledb-storage`, `simpledb-server`, `simpledb-consensus`)**:
  - Interactive `UPDATE ... WHERE pk = ?` on non-indexed columns now applies zero-decode in-place row patches (`codec::patch_encoded_row`) directly on locked raw row bytes.
  - Deduplicated `Plan::digest()` SHA-256 computation across prepare/verify/verdict, switched `complete_secondaries_async_primary` to `resolve_secondaries_proofs_batched`, and widened 2PC background batching (`complete_batchers` 128/60ms, `decide`/`resolve_batchers` 64/4ms).
  - Enabled 2 KiB Raft Engine WAL batch compression (`batch_compression_threshold: 2 KiB`, trimming post-workload local disk by ~20%) and staggered Balanced-mode L0 MemTable freeze thresholds (`86%–114%`) across Raft groups.
- **Compiled PK Range Fast Reads & Zero-Alloc SST Scans (`simpledb-sql`, `simpledb-storage`)**: Added compiled parameterized PK range fast reads and zero-allocation SST block scanning across storage/query hot paths.

### Fixed

- **Native `decide_primary` Meta TSO Validation & Lazy Snapshot Lookups (`simpledb-server`, `simpledb-txn`, `simpledb-catalog`, `simpledb-sql`)**: Always validate round and sealing status via Meta TSO in `Cluster::decide_primary` so `Protocol::Async`/`Two` transactions cannot decide after Meta loss or round closure, and call `ensure_snapshot()` before `pin_read_snapshot()`/`visible_lsn()` in `lookup_idempotency_with_lsn`, `lookup_tx_receipt`, `TenantRegistry` cache misses, and `execute_create_index_online_with_receipt`.

## [2.5.0] - 2026-12-21

### Added

- **Compact Binary Wire Framing (`simpledb-common`, `simpledb-server`, `simpledb-mysql-proxy`)**: `/v1/query` and `/v1/execute` now honor `Accept: application/x-simpledb-bin` for single-statement OK responses using zero-dependency inline datum encoding. `simpledb-mysql-proxy` negotiates this automatically with transparent JSON fallback for errors, multi-statement scripts, and older servers.
- **Compact Star-Schema Broadcast Join Pushdown (`simpledb-sql`, `simpledb-router`, `simpledb-server`)**: Added `CompactIntDimExtract` and `CompactIntBroadcastJoin` (`DenseU16` / `SparseU16` canonical dictionary maps) so star-schema joins against unique integer primary-key dimensions compile into compact, `copr_cache`-friendly PAX-direct aggregations on every fact shard.
- **Data Raft WAL Recycle Prefill (`simpledb-consensus`)**: Enabled Raft Engine `prefill_for_recycle` (160 MiB recycle cap, 128 MiB purge threshold) by default for Data Raft journals while keeping Meta Raft journals lightweight; controllable via `SIMPLEDB_RAFT_PREFILL_WAL=0|1`.

### Changed

- **Native Multi-Raft Write Pipeline & Durability (`simpledb-consensus`, `simpledb-server`, `simpledb-router`, `simpledb-storage`)**:
  - Aligned write-wave batch accumulation (`pipeline.rs` / `inflight.rs`) with `sync::Lane` disk-sync activity (`is_syncing` / `wait_sync_done`), coalescing up to 16 concurrent writes while `fdatasync` is active and waking immediately upon completion with zero idle-disk latency penalty.
  - Added fast single-roundtrip native write paths (`FastWriteOp::Insert`, `InsertBatch`, `AtomicUpdate`), Balanced-mode background `DecideBatch` wave aggregation (keeping Strict mode unbatched), and adaptive Balanced DR cut coalescing under steady write traffic.
- **Low-Contention Linearizable Reads (`simpledb-consensus`, `simpledb-server`)**:
  - Leaders holding a valid quorum lease now await local apply catch-up (`applied_notify` / `wait_lease_read`) instead of issuing a cross-node ReadIndex RTT when `applied < committed`.
  - Point reads advance lease indices before prefix waits and micro-retry across the ~20 µs `Validating` window, cutting `read_serial` wait time by over 80% and keeping >99% of concurrent point reads lock-free.
- **Distributed SQL, Range Scan & Bulk Load Acceleration (`simpledb-sql`, `simpledb-router`, `simpledb-txn`)**:
  - Added batched multi-key `IN (...)` point-read pushdown across shards and unified both PK-ASC and PK-DESC `ORDER BY pk LIMIT N` onto direct `scan_raw_ordered`, narrowing trailing range-partition `LIMIT` probes.
  - Precompiled `STORED` `JSON_UNQUOTE(JSON_EXTRACT(...))` / `->>` generated columns, enabled them on `execute_fast_batch_insert` with single-pass secondary B-tree index encoding and batch `PathDict` prewarming, and skipped redundant client-side `check_write_conflict` point-read RPCs on `insert_absent_batch` loads validated atomically by shard leaders.

## [2.4.0] - 2026-12-20

### Added

- Operators can scrape HTTP and SQL latency histograms, inspect Native Multi-Raft activity and correlate requests across the MySQL proxy and database with OpenTelemetry traces. A separate metrics listener and a bearer token for scrapes are optional.
- `SHOW FULL PROCESSLIST` and `information_schema.statement_stats` expose active queries and SQL digest statistics for the current tenant. `EXPLAIN ANALYZE` reports scan counts and peak memory. Administrators can inspect and cancel queries on the serving node and adjust its log filter at runtime.
- The bilingual documentation site includes a searchable [Studio console guide](docs/USER_GUIDE_EN.md#11-simpledb-studio), setup instructions for the MySQL proxy and links to the deployment guides.

### Changed

- SimpleDB Studio opens in a light theme with a yellow Run button. The selection follows the same record when sorting, and the inspector closes when a filter hides that record. Narrow windows have a separate transaction settings menu.

### Fixed

- Native DDL now checks the original catalog job for up to the configured Raft request timeout after an incomplete acknowledgement. A participant can finish its election without the coordinator prematurely reporting an unknown outcome.
- Idempotent retries of writes and transaction commits return the original transaction ID when recorded. Script replay and Native recovery lookup preserve the original statement and response LSNs.
- Zero-row writes and online index operations now persist their advertised transaction receipts. Synchronous index creation reports the commit that made the index ready. Asynchronous creation reports the commit that accepted the job.
- Primary-key lookups, qualified updates, joined updates and primary-key definitions preserve embedded backticks. Two distinct quoted names can no longer redirect those operations to a different table or column.
- Decimal inputs convert to `DOUBLE` without intermediate rounding. SQL and JSONL logical backups preserve binary64 values, including subnormal values and signed zero.
- `simpledb-cli load` reports new writes separately from replayed receipts. It rejects malformed JSONL records, inconsistent column lists and invalid binary hex with the input line number. `dump --native` explains the single-Cell limitation before opening an output file.
- Opening a SQL session now consumes the HTTP request body before returning the session ID, so a delayed request body no longer breaks the next query on a reused connection.
- Joined updates and deletes now resolve temporary tables as sources and targets, including mixed transactions with persistent tables. Unsupported schema and index changes, statistics collection and trigger creation on a temporary table return an error before touching a persistent namesake.
- Native queries, `SHOW INDEX` and `SHOW PARTITIONS` respect session-local tables. A persistent view keeps its original base tables when a session later shadows them. Creating a view over a temporary table is rejected.
- A failed atomic batch now undoes temporary-table `TRUNCATE`, including the sequence reset. The batch can write to the same table before and after truncating it.
- Native balancing now counts successful leader-lease reads and samples cumulative CPU time separately from the disk cache. Sustained read hotspots can trigger a handoff without spurious CPU spikes resetting the observation window.
- Temporary tables now enforce secondary unique keys across inserts, updates, replacements and table creation from queries. Duplicate-key updates, ignored rows and multi-key replacements follow the same conflict rules as persistent tables.
- Temporary tables honor `AUTO_INCREMENT` starting values, retain the sequence across deletes and rollbacks, and report exhaustion without overflowing. `CREATE TABLE ... LIKE` resolves a session-local source before its persistent namesake.
- Native `ANALYZE TABLE` and automatic statistics refreshes no longer advance the schema version or fence unrelated writers. Statistics remain visible across nodes and restarts, and schema changes invalidate old values.
- Temporary-table row changes now follow transaction rollback, savepoints and failed atomic batches. The MySQL proxy keeps the active transaction snapshot for temporary-table DDL, including `CREATE TEMPORARY TABLE ... AS SELECT`.
- The MySQL proxy now preserves the session value of `LAST_INSERT_ID(expr)` when the result uses an alias, arithmetic or multiple columns, including when the value is zero.
- The Rust SDK checks the native generation again before each retry, even when the endpoint URL is unchanged.
- The native GC recovery test now waits for the post-GC write to reach the observed archive boundary before destroying the source volumes.

## [2.3.0] - 2026-12-20

### Independent MySQL Wire-Protocol v10 Proxy (`simpledb-mysql-proxy`)

- **New Crate & Unified CLI Subcommand (`crates/simpledb-mysql-proxy`, `simpledb mysql-proxy`)**:
  - Added stateless MySQL wire-protocol v10 proxy (`8.4.4-SimpleDB-2.3.0`) supporting standard `mysql` CLI, Go `go-sql-driver/mysql`, Node `mysql2`, Python `pymysql`/`mysqlclient`, and JDBC drivers over both Text and Binary Prepared Statement protocols (`COM_QUERY`, `COM_STMT_PREPARE/EXECUTE/SEND_LONG_DATA/RESET/CLOSE`, `COM_PING`, `COM_INIT_DB`, `COM_FIELD_LIST`, `COM_SET_OPTION`, `COM_RESET_CONNECTION`, `COM_STATISTICS`).
  - Full authentication & transport security: `caching_sha2_password` (fast path + TLS + non-TLS RSA-OAEP), `mysql_native_password`, `mysql_clear_password` (strict TLS enforcement), static users / tenant mapping (`--static-users-only`), client mTLS, upstream TLS CA bundle, pre-auth Slowloris concurrency semaphore, and admin `/health`, `/ready`, `/metrics` (with credential-redacted upstream URL).
  - **Native Multi-Raft Generation Fencing**: Probes `GET /v1/identity` per connection, pins immutable `x-db-cluster-uuid` / `x-db-generation` headers across queries and `COM_PING`, enforces fail-closed disconnection on `409 GENERATION_MISMATCH`, suppresses legacy `x-db-min-lsn` on Native Multi-Raft, and supports strict `--require-native` mode.
  - **Hot-Path Performance**: Single-pass `RowsVisitor` JSON decoding, 64 KiB incremental resultset streaming with clean error rollback, zero-alloc `classify_statement` (>31M ops/s) and stack integer formatting, delta-staged `SET`, pinned idle timer reuse, and multi-statement `BEGIN; ...; COMMIT;` collapsing via `/v1/tx/batch`.
  - **Kubernetes & Docker Packaging**: Packaged `simpledb-mysql-proxy` in [`Dockerfile`](Dockerfile) (ports `3306` & `9306`) and added hardened Native Multi-Raft manifest [`deploy/native/k8s/mysql-proxy.yaml`](deploy/native/k8s/mysql-proxy.yaml) (least-privilege CA mount, `0.0.0.0:9306` probes, `--require-native`) plus `ClientIP` session affinity on [`deploy/native/k8s/services.yaml`](deploy/native/k8s/services.yaml).

### Critical Storage, SQL Engine, Proxy & CI Fixes

- **P0 S3 Backup Publisher Fencing Fix (`simpledb-storage`)**: Fixed `Publisher::update` in [`publish.rs`](crates/simpledb-storage/src/backup/publish.rs) so no-op updates (`*old == next`, e.g. idempotent `reserve()`) never return `Ok` from stale cached `last_head` without re-verifying S3 `HEAD`, guaranteeing fenced publishers always receive `DbError::WriterFenced`.
- **P0 Temporary Table Transaction Safety (`simpledb-sql`, `simpledb-mysql-proxy`)**:
  - Exempted `CREATE TEMPORARY TABLE` and `DROP TEMPORARY TABLE` from implicitly committing active transactions (and allowed them inside `READ ONLY` transactions per MySQL 8.4), preventing silent commits on `ROLLBACK`.
  - Fixed `execute_drop` to respect the `temporary` flag so `DROP TEMPORARY TABLE <name>` never drops a persistent table of the same name.
- **Driver & ORM Compatibility Hardening (`simpledb-sql`, `simpledb-mysql-proxy`)**:
  - Fixed SQL injection in `SET sql_mode` and `SHOW VARIABLES LIKE ?`, remote UTF-8 panic in `norm_var`, trigger-splitter `CLIENT_MULTI_STATEMENTS=false` bypass & scalar `IF(...)` depth miscounting, `BigDecimal` DoS bounds, `static_users` case/whitespace normalization, and `x-simpledb-outcome: unknown` precedence.
  - Added binary non-UTF-8 `[]byte`/`Buffer` parameter fallback (`0xFD`/`0xFE` -> `Datum::Bytes`) for Go `go-sql-driver/mysql` and Node `mysql2`, standard MySQL 8.4 `sql_mode` tokens & `CONCAT(...)` evaluation for Django/Rails/Laravel/Sequelize, `SET sql_mode` read-only classification & atomic commit ordering, `autocommit=0` `SAVEPOINT` implicit transactions, extended `COM_STMT_PREPARE` syntax (`UPDATE/DELETE IGNORE`, `MEMBER OF`, `MOD`, `!expr`), `LAST_INSERT_ID()` upstream session sync, expired upstream session self-healing, and accurate autocommit multi-write partial result reporting.
- **CI & SDK Live E2E Fixes (`.github/workflows/ci.yml`, Python/TS SDKs)**:
  - Fixed `live-minio-s3-and-raft-e2e` to run `staged_prefix_remains_unpublished_until_seal_and_replays_with_tail` with `SIMPLEDB_NATIVE_OPTIMIZATIONS=preupload,shadow_cut`.
  - Updated Python & TypeScript SDK live integration tests to match v2.2+ Single-Node / Native Multi-Raft topologies (removing obsolete legacy replica role assertions) and added a live `simpledb-mysql-proxy` + `mysql` CLI smoke test in CI.
  - Added `--version` flag support to `simpledb-cli` and `simpledb-mysql-proxy`.

---

## [2.2.0] - 2026-12-20

### Architecture Simplification — Complete etcd & Legacy Managed Removal

- **Zero External Coordinators (`simpledb-bin`, `simpledb-storage`, `simpledb-catalog`, `simpledb-tso`, `simpledb-server`, `simpledb-router`, `simpledb-common`)**:
  - Completely removed `etcd-client`, the `simpledb-proto` crate, legacy managed HA / S3-etcd / multi-LS / read-replica / standalone-router / standalone-tso / replicated-WAL-voter code paths, legacy `deploy/k8s/` overlays, and superseded design docs (~39,500 net LOC deleted).
  - Standardized the unified `simpledb` binary on two clean deployment architectures: **Single-Node (`standalone` / `primary`)** and **Native Multi-Raft (`server` / `cluster`)**, enforced continuously by the CI `Verify Zero etcd Dependencies` gate.

### Deep Security, Stability & Performance Hardening

- **Consensus, Multi-Raft & TSO Hardening (`simpledb-consensus`, `simpledb-tso`, `simpledb-server`, `simpledb-router`, `simpledb-catalog`)**:
  - Hardened Raft WAL persistence, snapshot installation, leader lease fencing, and peer RPC transport framing, payload bounds, and authentication.
  - Hardened TSO monotonicity, window reservation, lease renewal, and recovery boundaries across leadership transitions.
  - Fixed Native Multi-Raft maintenance, membership transitions, cut publication, checkpoint verification, S3 backup/restore boundaries, and bounded retry/memory enforcement on HTTP ingress and internal compute RPCs.
- **Storage, Transaction & Catalog Integrity (`simpledb-storage`, `simpledb-txn`, `simpledb-catalog`)**:
  - Hardened SST v4.1 PAX block decoding, L1/L2 cache bounds, compaction & tombstone GC accounting, WAL persistence/fsync error propagation, and offline PITR validation.
  - Fixed Percolator lock resolution, 2PC/Async Commit edge-case races, bounded transaction undo/write-buffer disk spilling, deadlock/timeout cleanup, and tenant/catalog isolation.
- **SQL Engine, Server, CLI & SDK Reliability (`simpledb-sql`, `simpledb-server`, `simpledb-cli`, `simpledb-sdk`)**:
  - Hardened expression evaluation, joins, aggregations, window functions, correlated subqueries, vectorized `vec_batch` / `partial_agg`, and compiled `fast_read` / `fast_write` paths against edge-case panics, overflow, and memory-quota bypasses.
  - Enforced strict HTTP body/header/session/dump bounds, RBAC/OIDC/TLS validation, and rejected unsupported online `CREATE INDEX` on Multi-Raft partitioned tables; added targeted unit & integration regression tests across crates.

### Benchmarks & Documentation Overhaul

- **TPC-H Native Multi-Raft Harness**: Added `crates/simpledb-bin/tests/native_tpch.py` and `crates/simpledb-bin/tests/native_bench_util.py` for end-to-end 3-node TPC-H benchmarking.
- **Documentation & OpenAPI 3.1 Sync**: Removed outdated historical design documents (including `docs/RAFT_PERSISTENCE_READ_INDEX_DESIGN.md`), synced [`docs/openapi.json`](docs/openapi.json) (`v2.2.0`, adding `/v1/identity`, `/v1/recovery/lookup`, `/v1/tx/status/{tx_id}` and removing obsolete replica/distributed-tx headers), updated [`docs/docs.html`](docs/docs.html), fixed CLI/prerequisite/default-flag inaccuracies in [`README.md`](README.md), [`docs/USER_GUIDE.md`](docs/USER_GUIDE.md), [`docs/USER_GUIDE_EN.md`](docs/USER_GUIDE_EN.md), [`docs/NATIVE_CLUSTER.md`](docs/NATIVE_CLUSTER.md), and SDK READMEs, and eliminated all broken markdown links.

---

## [2.1.0] - 2026-12-19

### Native Multi-Raft Consensus & S3 Archival Durability

- **Native Multi-Raft Cluster (`simpledb-consensus`, `simpledb-catalog`, `simpledb-storage`, `simpledb-server`, `simpledb-router`)**:
  - Introduced the etcd-free Native Multi-Raft control & data plane (`--no-default-features`) with Raft group replication, zero-copy batched async Apply Worker, restored Raft WAL `fallocate` with `TolerateTailCorruption`, lock-free Endpoint status atomics, mTLS header-only MAC, and authenticated ReadIndex heartbeat replies.
  - Added conditional & guarded multi-ingress pipelining, bounded disjoint successors, 0-RTT leader/follower views gated by active lease & health proofs, strict S3 publication durability (`--mode strict`), preuploaded sealed-compatible journal prefixes, and offline logical shadow cut verification (`phase5_cuts.py`, `confirmed_lost: 0` across all 6 publication boundaries).
  - Unified local and remote native OLAP compute into `Cluster::execute_native_compute` with isolated `OLAP_RUNTIME`, `CTX_DECODE_CACHE`, `JOIN_SCAN_CACHE`, and Native `DistributedSelect` / `DistributedWindow` / parameterized `DistributedJoin` pushdown.

### SST v4 / v4.1 PAX Columnar Storage & IO Pipeline

- **SST v4.1 PAX Columnar Format (`simpledb-storage`)**:
  - Upgraded SSTable data blocks to PAX v2 (`BLOCK_KIND_PAX_V2`) with per-column independent compression and lightweight encodings (`BoolBits`, `RLE`, `Delta`, `Dict`), `F64`/`U64` native columns, lazy per-column decompression, and extended `BlockZoneMap` (`StrPrefix16`/`F64`/`U64`/null counts); removed superseded PAX v1 decoder and `BlockCursor`.
  - Added L2 SFTR segment footer & SLB2 header-only CRC, $O(1)$-amortized cursor prefetch, shared S3 HTTP pool with split timeouts & multipart upload, parallel L0 CF build, Linux `fallocate` Local WAL, Native interior tombstone GC & pipelined upload, and scoped HTAP PAX shadow guards (`MAX_HTAP_DELTA_KEYS = 65_536`).

### 100×+ SQL, Vectorized Compute & Streaming Acceleration

- **Vectorized & Algorithmic Fast Paths (`simpledb-sql`, `simpledb-catalog`, `simpledb-router`)**:
  - Added local comma-join equi-predicate lifting (`3,000 × 3,000` OOM → `1.79 ms`; `500 × 500` **33×** faster), `CompiledInSet` / `CompiledTupleInSet` and $O(1)$ `ANY`/`ALL` min/max evaluation (`DATE IN` **72×**, `> ALL` **124×**, tuple `IN` **141×** faster).
  - Added local single-table `GROUP BY`/aggregate PAX + ZoneMap + `VecAggWorker` direct scan (**128.8×** with ZoneMap pruning; **7.8×** full 200K scan) plus Morsel work-stealing and parallel Router Hash Join/Agg with LZ4 spill.
  - Added `/v1/query/stream` PK & BTree index access paths + 4096 page size + raw-byte prefilter (**269×** faster on 200K-row PK range), $O(1)$ HashMap temp-table `INSERT` (**98.9×** faster on 10K rows), Moka-cached DML inbound FK lookups (**3.5×** faster on 150-table parent PK updates), and fixed-scale `Decimal` `i128` window prefix sums + per-query `PartCacheKey` sharing.
  - Pruned ~3,070 net lines (4,936 gross deletions) of dead and duplicated code across storage, SQL, server, and router crates.

### Critical Bug Fixes & Managed Distributed Hardening

- **12 Critical/High Fixes**: Fixed Native compaction tenant byte accounting on final tombstone GC; lossless PK coercion in `FastWriteTemplate`; Native 0-RTT leader health & lease fencing; immediate Raft lease invalidation & monotonic `fetch_max`; Raft `entry_cache` clear on snapshot install & `term` bounds; timestamp-exact HTAP PAX shadow map; out-of-line JSON `BlobRef` co-location & async resolution across PAX/distributed scans; `ExtDec::add_slice` first-element overflow/scale check; rejecting constant non-`COUNT(*)` aggs in `try_compile_vec_agg`; LZ4/PAX fail-closed reconstruction & bounds checks; `ORDER BY` explicit alias shadowing in `PartialAggPlan`; and `JoinPage` `MAX_SCANNED` empty-page cursor contract.
- **Managed Distributed Hardening**: Reduced repeat prewrites on contended multi-Cell point batches; fixed cross-Cell Async Commit coordinator rollback vs expired-lock recovery race; protected primary decisions during GC; added paged/filtered partition reads, disk-backed hash joins, paged split/rebalance/backfill, streamed distributed PITR archives, and LocalFs parent-dir sync error reporting.

## [2.0.0] - 2026-12-15

### Distributed Partitioning, Cross-Shard 2PC & Global SQL

- **Horizontal Table Partitioning & Online Resharding (`simpledb-catalog`, `simpledb-sql`, `simpledb-router`, `simpledb-storage`, `simpledb-server`)**:
  - Added native partitioned tables with `PARTITION BY HASH(col) PARTITIONS N`, `PARTITION BY KEY(col) PARTITIONS N`, and `PARTITION BY RANGE(col) (...)`, plus `PARTITION GROUP` colocation for single-cell colocated joins.
  - Added `ALTER TABLE ... SPLIT PARTITION ... AT (...) INTO (...)` with generation-based online data migration, zero-copy clipped SST split snapshots (`sst_clips`), `SHOW PARTITIONS`, and `EXPLAIN DISTRIBUTED`.
  - Added automatic and on-demand partition rebalancing (`POST /v1/router/distributed/rebalance` and `--rebalance-interval-secs`), plus global distributed PITR backup & point-in-time restore (`POST /v1/router/distributed/backup`, `POST /v1/router/distributed/restore`, and `--pitr-retention-secs`).
- **Native Cross-Shard Percolator 2PC, Async Commit, 1PC Fast Path & Global TSO (`simpledb-tso`, `simpledb-storage`, `simpledb-router`, `simpledb-server`)**:
  - Introduced the `simpledb-tso` crate providing monotonically increasing Hybrid Logical Clock Global Timestamps (`GlobalTs`, 46-bit ms + 18-bit logical counter) with embedded, bootstrap-cell, standalone (`simpledb tso`), and etcd-backed high-availability modes.
  - Implemented Percolator MVCC storage (`CellLockTable`, `DATA_TAG_MVCC_LOCK/WRITE/DATA`) with 1PC single-cell fast commits, 1-RTT Async Commit (`--async-commit`), classic 2-RTT 2PC, interactive global transactions (`gtx:`), cross-router `Idempotency-Key` replay, background expired-lock recovery, and distributed `SafeTs` / global GC safepoint coordination.
  - Supported `REPEATABLE READ`, `STRICT SNAPSHOT`, and multi-statement `READ COMMITTED` distributed interactive transactions with per-key earliest `conflict_ts` tracking (`RawMutationsAt` / `LocalBatchAt`) to prevent spurious write conflicts while preserving lost-update detection.
- **Transparent Global SQL Execution & Global Secondary Indexes (`simpledb-sql`, `simpledb-router`)**:
  - Added `CREATE GLOBAL [UNIQUE] INDEX` backed by shadow partitioned tables with transactional backfill, atomic 2PC maintenance on base-table DML, index-owner point lookups, and strict `SHOW` / `INFORMATION_SCHEMA` hiding of internal `__gidx_*` tables.
  - Added partition pruning, two-stage distributed aggregation (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `GROUP BY`, `HAVING` with exact `Decimal` / `BigDecimal` promotion), distributed `DISTINCT`, `ORDER BY`, `LIMIT`, `OFFSET`, colocated joins, and broadcast/shuffle hash joins (including partitioned-to-unpartitioned joins).
  - Enabled causal distributed replica reads (`X-DB-Read-Preference: replica|replica_prefer`, `X-DB-Min-LSN`, `X-DB-As-Of-LSN`, `X-DB-Global-Ts`) with SafeTs advancement and automatic fallback.

### Codebase Streamlining & 100× Hot-Path Acceleration

- **50% Core Codebase Reduction**: Consolidated and simplified the Rust engine across all 11 crates from `92,940` LOC down to `46,456` LOC (49.98% of baseline) with zero feature loss and full backward compatibility for non-partitioned deployments.
- **Hot-Path Performance (`bench_v20_100x` & `bench_v20_p2_100x`, Release)**:
  - `mvcc_get` (2,000 versions): `80.99 µs → 0.531 µs` (**152.5×** speedup) via latest-version early stop and direct prefix probes.
  - `GlobalCatalogCache::refresh()`: `185.35 µs → 0.027 µs` (**6,838×** speedup) via version-gated fast path.
  - `CellLockTable` range snapshot (5K locks): `14.39 µs → 0.015 µs` (**986.9×** speedup) via per-table lock shards and lock-free empty-table checks.
  - Compiled Router+Cell SQL parse/plan (`0.263 µs`, **40.4×**), `QosMemTracker` (`2.21 ns/op`), `TxnManager` 8-thread ephemeral RW begin (`82.0 ns/tx`), `LsmState::point_get` across 64 SSTs (`0.33 µs/get`), and `WriteSet::overlay` (`2.65 µs/call`).

### Correctness, Security & Stability Hardening (9 Audit & Chaos Rounds)

- **Durability & Crash Recovery**: Enforced `ensure_external_read_durable` on distributed Primary reads (`PartialRead`, `Replay`, `History`); added durable amortized lease barriers (`\0dist/lease_barrier`) for non-etcd bootstrap cells so crashes cannot advance GC past active pins or bypass DDL fencing; hardened `CellLockTable` cancellation safety and WAL-apply ordering; added bounded retry + primary-first rollback on Async-Commit TSO advancement failures to prevent ghost commits.
- **Fused Batch, Split & Compaction Integrity**: Fixed `resolve_tbl` validation order (`table_id` → `partition.epoch` → `schema_version`) and `replan_fused` invariant checks so concurrent `SPLIT PARTITION` or `CREATE GLOBAL INDEX` never silently drops writes, corrupts global indexes, or panics; clipped `tenant_bytes` strictly to the split tenant during zero-copy split SST install to prevent cross-tenant quota DoS and metric leakage; hardened PITR `sst_clips` enforcement and MVCC tombstone/ref GC.
- **Security, Quotas & SQL Correctness**: Enforced `max_storage_bytes` across local `UPDATE`, multi-table `UPDATE`, row-rewriting `ALTER TABLE`, and all distributed partitioned write paths (while never blocking `DELETE`); bounded per-session `GET_LOCK` keys (64 max) and normalized `SET sql_mode` (256B max) with periodic background session reaping; enforced `Privilege::Ddl` before implicit interactive-transaction commit; fixed same-session `LOCK TABLES ... READ` → `WRITE` self-upgrade; preserved cross-row `BEFORE UPDATE` trigger edits during staged multi-row `UPDATE` and `ON UPDATE CASCADE`; added continuous `notify_router_primary` retry in the HA lease loop.
- **Verification**: Verified with **512 Rust workspace tests** across 68 targets (including `proptest` suites and 9 rounds of stability/chaos tests), Clippy (`-D warnings`), Studio UI tests, multi-language SDK E2E suites, and live multi-process chaos drills (`docs/PREPRODUCTION.md`).

### Upgrade & Compatibility

- Upgrade all Cell nodes, Routers, and client SDKs/CLI to `v2.0.0` before enabling `--distributed` (`SIMPLEDB_DISTRIBUTED=true`).
- Existing single-cell, non-partitioned databases upgrade in place with zero schema migration and retain existing HTTP/JSON API, SQL, and backup/restore compatibility.
- See the [English Distributed Guide](docs/USER_GUIDE_EN.md#10-multi-raft-distributed-partitioning-cross-shard-2pc--global-sql) and [中文分布式指南](docs/USER_GUIDE.md#10-multi-raft-分布式分区表跨分片-2pc-事务与全局-sql) (`docs/PREPRODUCTION.md` was removed in `v2.2.0` along with the legacy managed mode).

## [1.9.3] - 2026-12-14

### MySQL compatibility

- Execute semicolon-separated SQL in one `POST /v1/query` request. Results appear in statement order, including DDL and DML acknowledgements. Single statements retain their existing response shape.
- Stop at the first error and report its original code and one-based `error.statement_index`. Earlier autocommit writes remain committed.
- Expose all results through the Rust, Python, Go, Java and TypeScript SDKs, the CLI and Python DB-API `cursor.nextset()`.
- Route read-only scripts to eligible replicas and mixed scripts to the primary. Reusing the same request and `Idempotency-Key` skips writes with saved commit records and reruns reads.

### Upgrade

- Upgrade database nodes, routers and clients before using scripts. Clients that only read top-level `rows` must switch to `results` for multi-statement requests. See the [English example](docs/USER_GUIDE_EN.md#multiple-statements-in-one-request) or [中文示例](docs/USER_GUIDE.md#一次提交多条-sql).
- Rust callers constructing `QueryResult` or `SdkError::Server` directly should include `results` or `statement_index`, respectively. For single statements use `Vec::new()` and `None`.

## [1.9.2] - 2026-12-14

### MySQL compatibility

- Support `ALTER TABLE ... DROP INDEX`, `ADD INDEX` and `ADD UNIQUE INDEX` with transactional backfill and rollback.
- Accept quoted and unquoted `SET NAMES utf8mb4` and expose the three connection charset variables through `@@` expressions.
- Apply case-sensitive PAD SPACE comparison to new `utf8mb4_bin` columns, including unique keys. `LIKE` preserves trailing spaces.
- Honor table-level `AUTO_INCREMENT` at creation and report the next generated ID in `SHOW CREATE TABLE`. Retain declared MySQL types such as `CHAR(n)` and `LONGTEXT` for schema export.

### Upgrade

Upgrade all nodes before creating tables with the new collation. Existing binary keys retain their previous behavior and export as `utf8mb4_0900_bin`. When migrating an existing unique index, resolve any keys that differ only in trailing spaces. A collision returns error 1062 and rolls back the change. Restore missing type declarations and sequence starts from the original DDL. See the [English guide](docs/USER_GUIDE_EN.md#mysql-connection-charset-index-changes-and-table-definitions) or [中文升级指南](docs/USER_GUIDE.md#mysql-字符集索引升级和建表语句).

## [1.9.1] - 2026-12-14

### MySQL compatibility and restore

- `SELECT VERSION()` returns the same SimpleDB product and build version as `SHOW VARIABLES LIKE 'version'`.
- `TRUNCATE [TABLE]` clears one table, keeps its schema and indexes, and restarts generated IDs at 1 even on an empty table. It requires DDL privileges and rejects tables referenced by other tables' foreign keys.
- `LOCK TABLES ... READ/WRITE` and `UNLOCK TABLES` use a SQL session on one primary. SQL execution errors, session closure and idle expiry release table locks.
- Character set prefixes on hex literals let SQL backups restore UTF-8 text and JSON text. Bare hex and `_binary` preserve bytes. Invalid UTF-8 raises an error.
- `simpledb-cli load` keeps one session across locked SQL batches and reports the affected row count for multi-row inserts. Errors stop the import and leave earlier committed batches intact.

### Monitoring

- `SHOW TABLE STATUS` reports visible rows, logical data bytes, secondary index bytes (`Index_length`) and average row size (`Avg_row_length`). All four values are `NULL` when the table exceeds `max_scan_rows`.

### Upgrade

Upgrade both the server and CLI before restoring backups with table locks. Route affected traffic to the same primary. After failover, open a new session and reacquire locks. See the [English guide](docs/USER_GUIDE_EN.md#mysql-backup-restore-table-cleanup-and-monitoring) or [中文指南](docs/USER_GUIDE.md#mysql-备份恢复清表和监控).

## [1.9.0] - 2026-12-14

### SQL and SDK compatibility

- SQLAlchemy 2.x discovers the Python HTTP dialect at installation and uses a server session per pooled connection. ORM reads preserve exact decimal, JSON, timestamp and binary values. MySQL numeric comparisons accept boolean operands, and binary lengths count bytes.

- Added native ENUM columns, exact DECIMAL up to 38 digits, unsigned integer ranges, MySQL text/blob size aliases, automatic timestamp updates, and column positioning in ALTER TABLE.
- Added row-constructor IN, JSON_SEARCH and JSON_QUOTE, numeric JSON predicates, LOCATE, BINARY comparisons, HEX, REGEXP, GBK ordering, and HTTP SQL sessions for named locks.
- New text columns inherit the MySQL 5.7 utf8mb4_general_ci table default. Ordinary DDL implicitly commits interactive transactions. Multi-row inserts report the first generated ID.

### Storage and query execution

- Reuse compiled read plans for primary-key lookups, multi-key reads, ordered ranges and eligible covering indexes. The client interface remains HTTP.
- Batch synchronous WAL commits and publish archives in groups. Optional replicated WAL supports three dedicated voters with mutual TLS and ordered acknowledgements. Shared object storage remains the default.
- Added a private local append WAL option and a `wal-export` command. Extended regression coverage for recovery, replica catch-up, transaction isolation, SQL queries and SDK retries.

### Correctness and verification

- Fixed `ROUND` with precision −29 for positive and negative magnitudes of at least 5 × 10²⁸ in the compact decimal representation.
- Use checked conversion for grouped integer `SUM` and `AVG` so accumulators beyond the compact decimal range can use the existing wide decimal fallback.
- Report the workspace version in `SHOW VARIABLES`. Build the CLI before dump tests, install Protobuf headers in CI and container builds, and run live storage and SQLAlchemy tests in CI.

### Upgrade and rollback

Upgrade all nodes and recovery tools before enabling replicated WAL. For existing dedicated voters, upgrade voters one at a time before database nodes. Drain replicated WAL with a compatible primary before removing voters. For private append volumes, stop the primary and run `simpledb wal-export` before returning to v1.8.0. See the [English guide](docs/USER_GUIDE_EN.md) or [Chinese guide](docs/USER_GUIDE.md) for current deployment procedures (dedicated replicated-WAL voters were superseded by Native Multi-Raft and removed in `v2.2.0`).

---

## [1.8.0] - 2026-12-11

### Added & Improved (Staged Logical Restore, `ALTER TABLE ... AUTO_INCREMENT`, & MySQL 8.4 SQL Parity)

- **Staged Logical Backup & Restore (`simpledb-catalog`, `simpledb-txn`, `simpledb-sql`, `simpledb-server`, `simpledb-cli`)**:
  - **Deferred Foreign Keys for Self-Referencing & Cyclic Schemas**: Split `CREATE TABLE` output in logical dumps (`POST /v1/dump/sessions` & `simpledb-cli dump`) into four stages: FK-free `CREATE TABLE` (retaining PKs, UNIQUE constraints, CHECKs, and indexes) → row data (`INSERT`) → `AUTO_INCREMENT` sequence watermarks (`sequence_ddls`) → `ALTER TABLE ... ADD CONSTRAINT ... FOREIGN KEY ...` (`foreign_key_ddls`, preserving constraint names and `ON DELETE`/`ON UPDATE` actions) → views & triggers. Handles self-referencing and cross-table cyclic FKs cleanly without load-order failures.
  - **Column-Pruned Batched Foreign Key Validation**: Replaced full-table memory buffering in `ALTER TABLE ... ADD CONSTRAINT ... FOREIGN KEY` with `validate_fk_for_existing_rows_batched` over `Transaction::scan_at_budgeted` (<= 512 rows / <= 1 MiB per batch, column-pruned decoding, O(1) parent PK lookup / secondary index probe / budgeted parent scan, and a 4096-entry verified parent cache) so large-table FK checks stay well within default query memory quotas and reject orphan rows cleanly with MySQL error `1452`.
  - **Monotonic `ALTER TABLE ... AUTO_INCREMENT = N` & Watermark Preservation**: Added `CatalogManager::get_auto_increment_persisted_hi_at` (reading the persisted allocation-range high watermark at the exact dump snapshot LSN) and `CatalogManager::raise_auto_increment` (raise-only, `Durability::Sync`, idempotent, safe to retry). `ALTER TABLE ... AUTO_INCREMENT = N` raises the table's next allocatable ID to at least `max(requested, max_existing_id + 1, current_next)` so deleted IDs are never reused after logical restore. Both SQL and JSONL (`ddl` records) carry the `ALTER TABLE` watermark statements.

- **SQL Correctness & MySQL 8.4 Compatibility (`simpledb-sql`)**:
  - **Exact Window `AVG()` & Overflow-Safe Window `SUM()`**: Replaced `f64` fallback and narrow prefix sums in `window.rs` with a signed 256-bit fixed-scale exact accumulator (`I256`) across both `DISTINCT` and non-`DISTINCT` paths. Window `AVG() OVER (...)` on `BIGINT` values beyond `2^53` (e.g., `9007199254740993`) now matches ordinary `AVG()` with exact `Decimal` precision; earlier large `Decimal` prefixes no longer degrade subsequent windows to `f64` or cancel exact sums to `0.0`; genuine window `SUM` overflows return `DataOutOfRange` instead of silent corrupted `Float64`.
  - **`GROUP BY` & `HAVING` `SELECT` Alias Resolution**: Added MySQL 8.4-compatible `SELECT` alias resolution in `GROUP BY` and `HAVING` (searching `FROM` columns first, then case-insensitive explicit `SELECT` aliases, supporting expressions over aliases, window functions, and correlated subqueries while rejecting ambiguous duplicate aliases, aggregate/window `GROUP BY` aliases, `WHERE` aliases, and qualified `table.alias` references).
  - **MySQL Single-Update-Per-Target-Row `UPDATE ... JOIN` Semantics**: Deduplicated physical target rows (`(table_id, orig_epk)`) during Phase 2 of multi-table `UPDATE ... JOIN` so a target row matched by multiple source rows (indexed or unindexed) is updated at most once, fires `BEFORE`/`AFTER UPDATE` triggers once (including on constant assignments), triggers `ON UPDATE CASCADE` once, and persists the single update cleanly across sync-commit restarts, while still updating all distinct rows of every target table in 1:N multi-target joins.

- **Tests (`simpledb-bin`, `simpledb-sql`)**:
  - Expanded `crates/simpledb-bin/tests/logical_dump_e2e.rs` (7 tests) covering self-referencing & cyclic FK staged restore, orphan FK `1452` rejection, 256 KiB tight-quota batched FK validation, and `AUTO_INCREMENT` watermark preservation across restarts.
  - Added unit and integration tests in `crates/simpledb-sql/src/window.rs` (`i256_prefix_sum_and_avg_exact`) and `crates/simpledb-sql/tests/unit_sql.rs` (`test_window_avg_sum_precision_and_group_by_select_alias`, `test_update_join_updates_target_row_once`), and aligned `prop_sql.rs`, `mainstream_e2e.rs`, and `p0_p1_regressions_v17.rs` with MySQL `UPDATE ... JOIN` semantics.

---

## [1.7.0] - 2026-12-10

### Added & Improved (Pinned-Snapshot, Budgeted Paginated Logical Dump)

- **Storage Layer (`simpledb-storage`)**:
  - Added `ScanPage` and row- & byte-budgeted forward range scanning (`StorageEngine::scan_raw_budgeted`, `TenantScopedStorage::scan_budgeted`, `SstReader::scan_puts_budgeted`) across MemTable, single-SST, and multi-source LSM merge paths, returning exact `has_more` boundaries and advancing cleanly via `last_key || 0x00`.
  - Exposed `StorageEngine::pinned_snapshots()` for snapshot pin inspection.

- **Server Logical Dump Sessions (`simpledb-server`)**:
  - Added pinned-snapshot paginated dump endpoints: `POST /v1/dump/sessions`, `POST /v1/dump/sessions/{session_id}/scan`, and `DELETE /v1/dump/sessions/{session_id}` (automatically routed to Primary via `simpledb-router`).
  - **Consistent Pinned Snapshot**: On session creation, selects a durable LSN (or validates explicit `--as-of-lsn` against `visible_lsn` and `min_retained_gc_ts`, failing immediately with a clear error when pruned), pins the snapshot via `pin_snapshot("dump_<id>", snap_lsn)` with post-pin GC watermark verification, and captures FK-topologically sorted table schemas, views, and triggers at that exact LSN.
  - **Bounded Per-Batch Memory Under Default 64 MiB Quota**: Advances cursors strictly by full storage primary-key suffix (supporting single PK, composite PK, and implicit `_rowid` tables). Per-batch `QueryQos` accounts for raw storage scans, `TEXT`/`BLOB`/off-page `JSON` decoding, and JSON serialization so growing table sizes only add batches rather than raising peak memory. Single rows exceeding the memory budget fail explicitly with table name and PK/`_rowid`.
  - **Leak-Free Pin Lifecycle**: Releases snapshot pins immediately on `DELETE`, automatically via a 1-second background idle-TTL reaper (`SIMPLEDB_DUMP_SESSION_IDLE_TTL_SECS`, default 60s) on disconnect or process kill, during graceful shutdown and tenant deletion, and via orphan `dump_` pin cleanup on primary startup and HA failover.

- **CLI Logical Backup & Atomic Publish (`simpledb-cli`)**:
  - Migrated `simpledb-cli dump` from full-table `SELECT *` `/v1/query/stream` to the pinned paginated `/v1/dump/sessions` API while keeping existing CLI flags and SQL/JSONL output formats unchanged.
  - Writes to a unique hidden temporary file in the target directory, flushes and `sync_all`s after all pages and DDLs succeed, and publishes atomically via `rename`; any read error, pruned snapshot, or disk-write failure removes the temporary file, closes the dump session pin, preserves any existing backup file intact, and exits non-zero.

- **Tests (`simpledb-storage`, `simpledb-bin`)**:
  - Added storage unit tests (`test_scan_raw_budgeted_memtable_sst_and_merge`) and 5 end-to-end acceptance tests (`crates/simpledb-bin/tests/logical_dump_e2e.rs`) covering 20,000–40,000 row large-TEXT export/restore under the default 64 MiB quota, concurrent DML + compaction consistency (composite PK, implicit `_rowid`, large `TEXT`/`BLOB`/off-page `JSON`, generated columns, FKs, views, triggers), oversized single-row diagnostics, disconnect/`SIGKILL`/disk-limit recovery, and router-proxied dumps.

---

## [1.6.0] - 2026-12-09

### Fixed (5 Rounds of Deep P0 / P1 Correctness, Durability, Security & Concurrency Hardening)

- **Storage, Compaction, PITR & Coordinator (`simpledb-storage`, `simpledb-common`)**:
  - **Etcd-Full Orphan Cleanup, Same-Epoch GC & Offline PITR**: Probed etcd on transport errors in `publish_fenced_manifest`, `commit_manifest`, and `commit_wal_segment` to immediately delete uncommitted S3 blobs; extended `run_gc_with_cb` to reap non-canonical same-epoch WAL/manifest blobs (with `grace_secs.max(60)` safety margin for unindexed tail orphans); tie-broke offline PITR (`discover_offline_epoch_history`) same-`(writer_epoch, manifest_id)` manifests by newer ULID filename; rejected missing WALs, post-manifest WAL sequence gaps, and `required_manifest_id` mismatches during PITR restore.
  - **GC Watermarks, `drop_tenant` & Replica Sync Safety**: Strictly enforced `min_retained_gc_ts <= last_flushed_ts` via `PrimaryInner::effective_gc_ts` and metadata-WAL `last_flushed_*` / `durable_commit_ms` advancement in `flush_memtable()`; moved `writer_epoch`, `bump_meta_epochs`, and `visible_lsn` updates inside `ReplicaStorage::pull_newer_manifest`'s write lock; enforced `min_retained_gc_ts` checks on `ReplicaStorage` reads and `scan_changes_since`; guarded `ObjectStore` LocalFS atomic temp-file writes, L2 disk-cache atomic replacement & weak-reference lifecycle, empty-key bounds, and fenced `advance_lsn_at_least`.
  - **JSONB, Canonical Numbering & JSON Schema**: Canonicalized JSON numbers (`1` / `1.0` / `-0.0`) for PK/UNIQUE/FK keys while preserving `JSON_TYPE`; differentiated JSON `null` from SQL `NULL`; enforced `MAX_JSONB_DEPTH` (128) across `from_json_str`, `Deserialize`, `try_from_serde_value`, `try_extract_path`, `try_json_merge_patch`, `JSON_ARRAY`, `JSON_OBJECT`, multi-path `JSON_EXTRACT`, and `JSON_ARRAYAGG`; hardened `Decimal` precision, JSON Schema DAG/depth guards, iterative Thompson NFA regex evaluation, and Unicode `utf8mb4_general_ci` sigma folding.

- **Transactions, Locking & Catalog (`simpledb-txn`, `simpledb-catalog`)**:
  - **Kill & Abort Safety**: Honored `meta.kill_requested` across `TxnManager::commit`, `lock_tx`, and `get_tx` so killed or tenant-aborted transactions can never commit; made lock waits cancellable without leaking ghost holders or corrupting RW transaction counters; prevented `release_res` underflow, savepoint rollback races, and lock-log leakage on conflict.
  - **Catalog, Tenant & Path Dictionary Integrity**: Validated `CatalogManager::path_dicts` against per-tenant catalog epochs (and bumped epochs on `jpath/` deletes) so replicas never serve stale `PathId`s after suspended-tenant `reset=true` re-imports; enforced lowercase ASCII `[a-z0-9_-]` tenant slugs with case-insensitive `default` tenant protection; guarded `TenantStatus::Deleting` transitions, `AUTO_INCREMENT` `u64::MAX` exhaustion, and table stats cache invalidation.

- **SQL Parser, Planner, Constraints, Triggers, Windows, CTEs & Executor (`simpledb-sql`)**:
  - **Parser Complexity & DoS Hardening**: Closed `check_sql_token_complexity` bypasses using a `Paren`/`Case` nesting stack (preventing `CASE..END` operator resets and deep unparenthesized `CASE` nesting) and counted `<=>`, `==`, `IN`, `COLLATE`, `DIV`, `MOD`, `REGEXP`, and `RLIKE` operator chains.
  - **Planner & Index Correctness**: Prevented `find_col_in_list_for` from dropping `Datum::Jsonb` constants or `DataType::Json` columns into empty multi-point scans; disabled `InvertedIndexScan` on root path `'$'` so JSON object/array rows are never dropped; rejected duplicate columns in composite `PRIMARY KEY` / `UNIQUE` / `INDEX` definitions and ignored duplicate-column indexes in `find_matching_btree_index`; fixed online write-only index replacement and quota-exempt rollback cleanup.
  - **Foreign Keys, Self-Referencing Updates & Triggers**: Fixed self-referencing `UPDATE` modifying referencing and referenced columns together (eliminating double-cascade, `SET NULL` wipe, and false `RESTRICT` rejection) and supported cyclic PK/UNIQUE cascade swaps; avoided cascading/nulling/restricting non-unique parent FKs when sibling parent rows still hold `old_vals` (locking the surviving sibling with `LockMode::Shared`); preserved column collation on trigger `NEW`/`OLD` substitution and rejected `SET NEW.col` in `BEFORE DELETE` triggers.
  - **Subqueries, Windows, CTEs & DML Parity**: Unwrapped scalar `Datum::Jsonb` in correlated scalar aggregate unnesting (`SUM`/`AVG`); rejected unsupported `IGNORE NULLS` and named window references `OVER (w ...)` (including on 0-row tables); merged recursive branch collations in `WITH RECURSIVE ... UNION`; fixed `GROUP BY` + window function alias shadowing (`ambiguous column`); fixed `DELETE ... USING`, generated PK columns, CTAS, cross-DB/multi-FK enforcement, `COALESCE`/`IF`/`CASE` short-circuiting with correlated subqueries, and in-transaction DDL isolation.

- **Server, HA, Live Migration, Router & CLI (`simpledb-server`, `simpledb-router`, `simpledb-bin`)**:
  - **Router Storm Protection & Replica Auth Consistency**: Tagged `DbError::TenantSuspended` responses with `X-DB-Tenant-Suspended: 1` so Router only triggers 403 cross-cell topology sync for suspended/migrating tenants (not normal RBAC/ReadOnly 403s), added 250ms reactive-sync debounce for unchanged topologies, and added 100ms-debounced single-shot sync retry on Replica `Unauthorized`/`TenantNotFound` auth misses when `X-DB-Min-LSN` is absent.
  - **Server, Migration & CLI Fixes**: Hardened cross-cell `/v1/tx/commit` idempotency replay, migration fencing & batch limits, streaming QoS teardown, and demoted-replica health reporting; rejected `simpledb standalone --storage memory://` with `--replicas > 0`; and merged CLI `--ha-enabled` / `--auto-promote` / `--lease-ttl-ms` flags field-by-field onto `--config` `file.ha` instead of discarding file settings.

- **Multi-Language SDKs (Rust, Go, Python, TypeScript, Java)**:
  - **Security & Large-Stream Support**: Added RFC 3986 path-segment percent-encoding in Rust SDK (`admin_get_tenant`, `admin_diagnostics`, `admin_kill_txn`) and Python SDK (`admin_diagnostics`); replaced Go SDK `QueryStream`'s 16 MiB `bufio.Scanner` cap with unbounded `bufio.Reader.ReadBytes('\n')`.
  - **Type Fidelity, Error Handling & Transaction Safety**: Fixed Python DB-API `_execute_raw` to only clear dead transactions on `TransactionNotFound` (`404`, code `1305` / SQLSTATE `25000`) while preserving live transactions on ordinary 404 SQL errors like `TableNotFound`; rejected non-finite `NaN`/`Infinity` params client-side across Rust, Python, TypeScript, and Java; enforced top-level-only `$smdb_*` envelopes, `int64`/`uint64`/`BigInt` fidelity (with JSON-safe Prisma normalization), `executemany` chunking (`<= 1000`), and cancel-safe transaction rollback across all 5 SDKs.

---

## [1.5.0] - 2026-12-08

### Fixed (P0 / P1 Correctness, Durability, Security & Performance)
- **Storage, Compaction & Coordinator**:
  - **Two-Phase etcd Fencing & Keepalive Deadline Safety**: Split etcd `open_and_fence_manifest` into an immediate etcd-only epoch fence followed by S3 upload + CAS commit, and measured lease keepalive deadlines from before the RPC (`ka_started`) to eliminate split-brain lease drift under slow network RTTs.
  - **Streaming Compaction, GC Serialization & Fast Manifest Catchup**: Added streaming disjoint bottommost L4 compaction, targeted in-place rewrite for dropped-tenant SSTs (avoiding full-DB rewrites), `gc_lock` serializing `gc_tick`/`compact_now`, orphan-manifest retention protection in `run_gc`, `ObjectStoreMetadataBackend::load_latest_manifest_after` direct jump when lagging >= 3 manifests, bounded parallel (`FuturesOrdered`, 8 concurrent) SST uploads in `commit_stream_elr`, and `PrimaryStorage::Drop` wakeups for `flush_notify`/`durable_notify`.
- **Catalog, SQL Parser, Planner, Executor, Window & Unnesting**:
  - **Parser & Dialect**: Fixed UTF-8 slice panic on unclosed `/*+` hints (`extract_max_execution_time_hint`), restricted `--` line comments to require trailing whitespace/control/EOF (fixing unary `--1`), carried `database` on `ALTER TABLE db.t RENAME INDEX`, and added ANSI SQL `FILTER (WHERE ...)` dialect support.
  - **Security & RBAC**: Enforced `Privilege::Select` on referenced parent tables in `CREATE TABLE ... REFERENCES` and `ALTER TABLE ADD FOREIGN KEY`; enforced `Privilege::Select` on `INSERT`/`UPDATE`/`DELETE ... RETURNING`; checked `Privilege::Select` recursively in `EXPLAIN` (CTEs, views, subqueries) *before* catalog lookup; added `QueryRequestOpts.require_read_only` to close prepared-statement write/DDL TOCTOU races; and dispatched `PREPARE`/`EXECUTE`/`DEALLOCATE` inside `/v1/tx/batch` with accurate post-execution `executed_ddl` auditing.
  - **DDL, FK & Cross-Database Safety**: Validated duplicate columns and missing PK/index/FK/parent columns in `CREATE TABLE` (removing `.unwrap()` panics); acquired canonical exclusive locks on target + referenced tables during `CREATE TABLE`; updated `RENAME TABLE` and `ALTER TABLE MODIFY/CHANGE/DROP COLUMN` to enforce and maintain `has_inbound_fks` across committed + uncommitted state; moved online index table lookup inside the rollback-guarded backfill block; and wired `db.table` cross-database qualification consistently across DDL/DML/SELECT/views/triggers/indexes/CBO.
  - **Query Semantics, Collation & QoS**: Fixed multi-table `UPDATE`/`DELETE ... INNER JOIN ... RIGHT JOIN` preservation of unmatched outer-join rows and `StrictSnapshot` locking scans; implemented full `FILTER (WHERE ...)` for aggregates and window functions plus `DISTINCT` for window aggregates; preserved exact `Decimal` precision in unnested `AVG` and added runtime `Jsonb` fallback in `apply_in_unnest`; fixed `IN (..., NULL)` PK index pushdown cliff, `i64::MIN`/`Float64`/`Decimal` literal reconstruction, `ROUND` `i64::MIN` precision overflow, recursive CTE column count checks, short-circuit `AND`/`OR` in aggregate expressions, collation propagation (`MIN`/`MAX`/`NULLIF`/`GREATEST`/`LEAST`/`CONCAT`/`TRIM`/`SUBSTRING`, `IN`/scalar subqueries, positional `ORDER BY N`), and `QueryQos` timeout/memory checks across set operations, joins, subqueries, unnesting, projections, and window functions.
- **Server HA, TLS, Live Migration, Router & CLI**:
  - **HA Lifecycle & HTTP/TLS Hardening**: Added `ha_lifecycle_lock` and ordered `RunningNode::shutdown` to join background failover tasks before primary flush & lease teardown; recorded `renew_started` before `renew_lease`; clamped `lease_ttl_ms >= 600`; unified plaintext HTTP and TLS onto a bounded accept loop (`Semaphore(4096)`, 15s `header_read_timeout`, `TokioTimer`, accept-error backoff); raised `/v1/query`, `/v1/query/batch`, `/v1/query/stream`, `/v1/tx/batch` body limit to 16 MiB; and bounded audit detail strings to 1024 chars.
  - **Live Migration & PITR**: Verified Router topology on ambiguous cutover failures before rolling back Target Cell; failed cleanly and deleted `dst_meta` when PITR clone targets an `as_of_lsn` before the source tenant existed; and triggered orphan write-only index recovery after migration/PITR activation.
  - **Router CAS & Auth**: Added `cas_mutate_draft` so failed CAS writes never leak into live routing state; preserved higher HA-watcher-learned `primary_term` across topology merges; fixed ABA guard (`max_rev > next_rev`); and enforced fail-closed `401` on `/v1/router/*` when `--auth-enabled` is set without `--admin-token`.
  - **CLI Loader**: Converted `simpledb-cli load` SQL splitting to incremental line-by-line `SqlSplitter` streaming, added 1 MiB batch byte caps, and parameterized JSONL BLOB values via `{"$smdb_hex": ...}`.
- **Web Studio UI & Multi-Language SDKs (Rust, Go, Python, TypeScript, Java)**:
  - **Studio OIDC Hardening**: Validated `http://` / `https://` protocol on OIDC authorization and token endpoints, enforced a 10-minute PKCE state TTL, and disabled unsolicited implicit/fragment token acceptance.
  - **All 5 SDKs**: Hardened SQL write detection (`/*!` MySQL executable comments, `--1` unary negation, whitespace-insensitive `FOR UPDATE` / `FOR SHARE` / `LOCK IN SHARE MODE`); added Python `Decimal`/`date`/`datetime` serialization, DB-API `read_only` mode, commit-failure rollback cleanup, and `try/finally` context close; added TypeScript Prisma adapter `Bytes` hex-to-`Uint8Array` decoding and `startTransaction(isolationLevel)` mapping; and guarded Java `SimpleDbTransaction.commit()` against retrying interrupted or non-retryable `st == 0` errors.

---

## [1.4.0] - 2026-12-08

### Performance & Structural Efficiency
- **100× Hot-Path Acceleration**: Added zero-allocation row/key codec fast paths, `O(1)` copy-on-write (`Arc::make_mut`) transaction `WriteBuffer` snapshots, range-bounded lazy `ConcatScanSstCursor` for disjoint L1–L4 SSTable levels with bounded parallel L0 opens (fixing `LIMIT 1` full-level open amplification), PK/index multi-point & semi-join count fast paths, and `O(N)` cursor-based NDJSON framing in the Rust SDK.
- **Non-Blocking Storage & Cache Pipelines**: Offloaded streaming ELR spill-to-SST LZ4/Bloom construction into `tokio::task::spawn_blocking`, moved L2 disk cache eviction unlinks onto an async worker channel with in-memory `l2_index` lookup gating, moved `ReplicaStorage::pull_newer_manifest` active-memtable copy outside the write lock, and decoupled slow webhook/OTLP audit delivery from durable object-store archival.
- **Eliminated Dropped-Tenant Compaction Amplification**: Recorded exact `0`-byte tenant presence markers in SSTable metadata (`tenant_bytes`) and gated bottommost compaction on `sst_has_dropped_tenant`, eliminating full-DB compaction loops after `DROP TENANT`.
- **Codebase Streamlining**: Eliminated duplicated hot-path logic across storage, SQL, server, and CLI while adding 45+ `proptest!` invariant test suites.

### Fixed (P0 / P1 Correctness, Durability & Security)
- **Storage, WAL & Recovery**:
  - Added WAL v4 (`SMDBWAL4`) with `required_manifest_id` so replicas pull the referenced manifest before advancing `visible_lsn` on streaming ELR marker segments.
  - Hardened `commit_stream_elr` against ambiguous manifest update errors (no premature SST deletion) and added retry/fencing on marker `AlreadyExists`.
  - Fixed `drain_immutables_fifo` to trigger L0 compaction when `l0_ssts >= l0_compaction_trigger` even when `immutables` is empty (preventing permanent `ServerBusy` write livelock).
  - Reordered `bump_meta_epochs` before `visible_lsn` publication across primary and replica apply paths to close catalog/tenant cache staleness windows.
  - Guarded etcd `prune_wal_index_le` inside successful `wal/` listing, fenced `open_and_fence_manifest` with `meta/wal/head` `mod_revision`, and fixed offline PITR tip ranking (`writer_epoch` before `last_flushed_ts`) with lazy `prev_manifest_path` walking and `min_retained_gc_ts` preservation.
  - Added streaming spill-to-disk commit (eliminating commit-time OOM spikes), startup orphan `.spill` cleanup, and startup orphan migration/PITR snapshot pin reclamation (`clear_orphan_pins`).
- **MVCC & Transactions**:
  - Enforced strict ELR durability (`ensure_external_read_durable` using `max_observed_read_ts` on empty-write commits and interactive read transactions).
  - Made `ReadCommitted` statement snapshots atomic (`stmt_read_ts`) and added RAII `StmtRollbackGuard` so errored or cancelled interactive statements always roll back uncommitted writes and newly acquired locks (`unlock_provisional`).
  - Pinned standalone read-only queries (`ReadSnapshotGuard`) and tracked per-tenant RW snapshot watermarks for online `CREATE INDEX` backfill + cancel-safe spawned backfill with bounded job registry eviction.
- **SQL & Optimizer**:
  - Fixed `FastPlan::try_compile` to reject multi-table `UPDATE ... FROM` / `DELETE ... USING`.
  - Hardened multi-table `UPDATE ... JOIN` and `DELETE ... JOIN` with canonical `(table_id, epk)` locking, post-lock row refresh, `ON`/`WHERE` re-verification, and pre-update RHS evaluation.
  - Fixed `MultiValued` JSON index pushdown (preventing silent row drops on JSON scalars and fractional numeric predicates), rejected window functions inside correlated `IN` unnesting, preserved table aliases/subqueries across `GROUP BY` + Window execution, and fixed `StrictSnapshot` `InvertedIndexScan` visibility of newly allocated JSON path IDs.
  - Fixed `ALTER TABLE ADD/MODIFY/CHANGE COLUMN` to reject unsupported column options and properly delete/re-externalize oversized JSON `BlobRef`s; bounded `ANALYZE TABLE` scans with pagination and write-gate safety; enforced `max_scan_rows + 1` caps and cooperative timeout/memory checks across scans, joins, projections, and window functions; and checked both committed + uncommitted inbound FKs under parent schema lock.
- **Server, Security, HA, Migration & Router**:
  - **Idempotency & RBAC Isolation**: Scoped idempotency keys by principal, bound payload hashes to privilege fingerprints and prepared-statement SQL text, and rejected `ApiKeyRole::ReadOnly` before idempotency replay.
  - **OIDC / JWT Hardening**: Rejected malformed/non-string `tenant` claims, enforced `aud` fallback to `client_id` when `audience` is unset, enabled rate-limited JWKS refresh on key rotation without `kid`, and serialized + negative-cached OIDC discovery fetches.
  - **`/v1/query/batch` & Quota Hardening**: Tracked intra-batch `PREPARE`/`EXECUTE`/`DEALLOCATE` statements so `PREPARE ... INSERT; EXECUTE` is write-gated; rejected `rate_per_sec = 0` immediately; checked concurrency limits before deducting QPS tokens; held `/v1/query/stream` concurrency guards until stream completion/disconnect; and prevented unauthenticated replica `X-DB-Min-LSN` DoS while preserving post-revocation re-auth (`R4-N3`).
  - **HA, SSE & TLS**: Bounded `renew_lease` with remaining fence deadline timeout (guaranteed self-fencing), added graceful shutdown checks & retry backoff for standby failover and router primary notification, emitted SSE sync frames on broadcast lag with connection/idle timeouts & EOF backoff, wired `TokioTimer` + header read timeout + connection semaphore in TLS serving, and reported live `NodeRole` in `/v1/metrics`.
  - **Live Migration & Router CAS**: Made live migration and PITR clone cancel-safe via detached tasks, chunked migration imports by byte budget (`<= 1 MiB`) with 32 MiB server route limit, advanced target cell LSN (`advance_lsn_at_least`) for seamless post-migration RYW, added parent-nonce Router CAS ABA detection with `set_primary_authoritative`, failed closed on empty router `admin_token`, and retried transient Router HA watcher init failures.
  - **Secret Redaction**: Redacted cloud credentials/tokens in `ObjectStoreConfig` `Debug` output and startup URI logs (`redact_storage_uri`).
- **CLI & All 5 Multi-Language SDKs (Rust, Go, Python, TypeScript, Java)**:
  - Fixed trailing `429` after an ambiguous commit error (`502`/`503`/`504`/transport) across **all 5 SDKs** so `transaction()` / `WithTransaction()` never double-commits.
  - Separated streaming HTTP client (no total request timeout) and awaited explicit rollback before transaction retries in Rust SDK; added PEP 249 `%% -> %` unescaping inside quoted literals for parameterized queries in Python DB-API; added header timeout, `Object.create(null)` body normalization, and non-retryable JSON parse handling in TypeScript SDK; implemented `AutoCloseable` + shared `HttpClient` option in Java SDK; and upgraded `simpledb-cli dump/load` to stream NDJSON/JSONL with bounded timeouts, retries, and propagated `SHOW TRIGGERS` errors.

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
  - **Solution 2 (`deploy/k8s/overlays/s3-etcd`)**: S3 persistence + bundled 3-node etcd v3.5 StatefulSet (with 10Gi PVC per member, PDB, and external etcd support) plus an optional one-off `coord-bootstrap-job.yaml` for lossless migration from `s3-only` to `s3-etcd` *(legacy `deploy/k8s/` overlays were superseded by `deploy/native/k8s/` and removed in `v2.2.0`)*.
  - **Symmetric HA `StatefulSet` + Stateless `Router` Deployment**: 3-replica `simpledb-node` StatefulSet with Headless Service (`publishNotReadyAddresses: true`), `emptyDir` L2 cache & spill storage, `readOnlyRootFilesystem: true`, `startupProbe`/`readinessProbe`/`livenessProbe`, `preStop` drain, PodAntiAffinity, and PodDisruptionBudgets.
  - **Optional Add-ons & Guide**: Added `deploy/k8s/addons/minio-dev.yaml` (local evaluation MinIO with auto bucket init), `deploy/k8s/addons/servicemonitor.yaml` (Prometheus Operator scraping), and `deploy/k8s/README.md` *(removed in `v2.2.0`)*.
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
