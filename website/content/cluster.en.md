Each SimpleDB server runs the SQL gateway and participates in native Raft groups. The Meta group manages the catalog and placement. Data groups store and replicate changes for individual log streams. See [Kubernetes operations](docs/kubernetes.html) for deployment and rolling upgrades.

## Validate the cluster specification

```sh
# Generate a validated manifest with 1, 3, or 5 voters per group (default 3)
simpledb cluster init-native --voters 3 --streams 3 --dr-root s3://my-bucket/native-prod --output cluster.json

# Validate an existing cluster specification (optional --voters <1|3|5> check)
simpledb cluster validate-native --file deploy/native/cluster.example.json --voters 3
```

The [example specification](../deploy/native/cluster.example.json) uses loopback addresses. In production, use unique cluster, bootstrap and store IDs, actual physical host identities, independent node addresses and an unused S3 prefix. Keep credentials outside the file. Validation prints the normalized layout without creating volumes or granting membership.

Meta uses group 1. Stream names determine initial Data group numbering. Since v2.6.0, each group supports **1, 3, or 5** configurable persistent voters (`init-native --voters <1|3|5>`, defaulting to 3 voters on independent hosts; 5-voter quorums tolerate two simultaneous node failures and pick the highest-term leader in health checks). Use `require_three_zones` to require three known zones instead of the default `prefer_zone`. Choose balanced or strict recovery before bootstrap.

## Consensus runtime

The consensus layer uses raft-rs and Raft Engine. Meta and Data have separate Tokio runtimes, synchronous logs and send budgets. Votes, heartbeats and ReadIndex retain reserved capacity while snapshots have their own limits.

One writer owns each group in a log engine. Since v2.6.0, Raft log persistence sits behind a zero-overhead pluggable `WalBackend` / `WalBatch` trait boundary (isolating `raft-engine 0.4` TLS block-cache pinning and panic fencing), `sync::Lane` uses adaptive `fsync` EWMA batching, and legacy `disk/exact.rs` and `ready_read_overlap` / `overlap_commit_hint` are retired. The node persists entries, HardState and required snapshots before sending dependent responses. A storage or checksum error isolates the replica. Preserve the volume and verify the remaining voters before attempting recovery. Since v2.5.0, Data Raft journals prefill recycled WAL files by default (160 MiB recycle cap, controllable via `SIMPLEDB_RAFT_PREFILL_WAL=0`) to avoid file-allocation stalls on the write hot path while keeping Meta journals lightweight. Since v2.5.1, Raft Engine also enables 2 KiB WAL batch compression (`batch_compression_threshold`), supports multi-lane Data WAL sharding, and staggers Balanced-mode L0 MemTable freeze thresholds (`86%–114%`) across Raft groups.

## Build, bootstrap and restart

Build the server with a Rust toolchain that supports Edition 2024.

```sh
cargo build --locked -p simpledb-bin --bin simpledb
cargo tree --locked -p simpledb-bin -e normal
```

Use the same specification and a shared random peer key of at least 32 bytes. Each node needs its own persistent directory. On the loopback example, set `NODE` to 1, 2 and 3 in separate terminals. Run the status command from another terminal.

```sh
simpledb server --file "$SPEC" --node-id "$NODE" --store "$STORE" --peer-key "$KEY" --bootstrap
simpledb cluster native-status --file "$SPEC" --node-id "$NODE" --peer-key "$KEY"
```

Use `--bootstrap` only for initial startup. Reopen the original private volume on restart without that flag. Never clone a voting identity by copying a data directory. Outside loopback, configure HTTPS, pinned leaf fingerprints and mutual TLS. Supply `--peer-tls` with the certificate, key and client CA configuration.

## Data groups and recovery boundaries

The Data groups on a node share one local Raft log. Meta uses another. A sync failure stops all local replicas sharing the affected log. Inspect `groups[].fault` and `data_sync.failures`. Check quorum group by group and restart one original volume at a time after correcting the storage fault.

In `native-status`, compare each group's term, leader, stable, committed and applied positions. For a stream, `lsn` tracks writes, `visible_lsn` tracks published reads and `protected_lsn` tracks recovery coverage. A queued write still needs a commit decision. Snapshot installation verifies object contents and digests before switching state.

## Publish the first S3 recovery point

Use a fresh prefix for `dr.root`. The OWNER record binds the cluster, generation, manifest and mode. The publisher updates HEAD conditionally and reads it back. The first publication waits for all three initial voters in every group to apply initialization and for a verified baseline. SQL remains unavailable until this succeeds.

```sh
simpledb cluster verify-native-base --file "$SPEC"
```

This command checks the baseline in isolation. It leaves the running generation unchanged. To run the storage tests below, point `SIMPLEDB_TEST_S3` at a disposable test prefix. The tests intentionally damage test objects.

```sh
cargo test --locked -p simpledb-storage --lib backup::tests::s3 -- --ignored --nocapture
cargo test --locked -p simpledb-server --test native_cluster s3_base -- --ignored
```

## Clocks, catalog and snapshot retention

Meta reserves timestamp windows, coordinates schema revisions and tracks the oldest snapshots still in use. Readers retain their snapshot through the entire streamed response. Lost acknowledgements and timeouts cannot release a live reader's protection.

### Reclaim MVCC history

Choose the inclusive boundary from a timestamp returned by the current generation. Use a unique job ID. Review the preview, generation, target and eligibility before applying. Advancing the floor is irreversible.

```bash
args=(--file "$SPEC" --node-id "$NODE_ID" --peer-key "$PEER_KEY"
      --job-id "$JOB" --retain-seconds "$RETENTION_SECONDS" --through "$TSO")
simpledb cluster gc-native "${args[@]}"
# Run only after reviewing the preview. This operation is irreversible.
simpledb cluster gc-native "${args[@]}" --apply
```

Retain the job ID on timeout. Check that the number of witnesses matches the stream count. Compaction retains the last version at or before the floor and every later version. Old readers, backups and pending locks can delay collection. Object age alone cannot determine deletion eligibility.

## Transaction decisions and lookup

A single-stream transaction records its writes and receipt together. A cross-stream transaction fixes its participants, replicates prewrites and locks, then asks the primary to validate the identity, participants, digest and commit timestamp. A timeout requires checking the original primary.

Balanced mode can finish eligible secondary writes asynchronously after the primary durably decides. Strict mode uses ordinary two-phase commit and waits for protection evidence. Keep the original transaction ID or idempotency key when the result is uncertain.

### Distributed locking, isolation and partitioned SQL boundaries

- **Cross-node distributed row locking**: `SELECT ... FOR UPDATE`, `FOR SHARE`, `LOCK IN SHARE MODE`, `NOWAIT` and `SKIP LOCKED` are coordinated by the owning key's **Data Raft group leader** over `cluster.net` (`/internal/v1/locks` using cluster-key HMAC-SHA256 + anti-replay + certificate-pinned mTLS, never exposed on the public SQL HTTP listener). Local leaders use a zero-hop fast path, remote coordinators use remote-first acquisition, `NotLeader` hints resolve to real `node_id`s for automatic redirect, and unmatched partition keys fail closed. `LeaderAuthority` enforces `is_serving_leader()`, pre-grant `read_index().await` and post-grant lease/quorum checks (rolling back on leadership loss), monotonic `lock_seq` + per-key barriers prevent out-of-order releases, RAII `RemoteReleaseGuard` eliminates lock leaks on cancellation or partition DDL, and leases default to 60s (`SIMPLEDB_LOCK_LEASE_TTL_MS`, capped at 300s) with `ttl / 3` renewal, immediate lost-lease transaction abort, and `innodb_lock_wait_timeout` (default 5s). `LOCK TABLES` (now enforced across all 5 partitioned read paths) and `GET_LOCK()` remain local to the serving node/session.
- **Per-key conflict baselines & isolation semantics**: Native commit `Plan` carries optional per-key `key_baselines` so `DataMachine` checks `ts > key_baseline.unwrap_or(plan.start)` across nodes, enabling accurate **`READ COMMITTED`** and **`REPEATABLE READ + FOR UPDATE`** without spurious `ERR 1020` aborts. Unlocked concurrent updates under `REPEATABLE READ` follow MVCC first-committer-wins (`ERR 1020`) without InnoDB gap/next-key locks; `StrictSnapshot` reports and round-trips honestly as `STRICT-SNAPSHOT` while **`SERIALIZABLE` is explicitly rejected (`ERR 1235`)**; mid-transaction deadlocks (`ERR 1213`) automatically roll back and terminate the entire transaction.
- **Partitioning & `EXPLAIN DISTRIBUTED`**: Native clusters support `HASH`, `KEY`, `RANGE` (`YEAR()`/`TO_DAYS()`/`UNIX_TIMESTAMP()`), multi-column `RANGE COLUMNS` and `LIST` / `LIST COLUMNS` partitioning (unified `MAX_PARTITIONS = 8192` per table), partitioned `AUTO_INCREMENT`, co-located `LOCAL` secondary indexes, `ALTER TABLE ... ADD/DROP/TRUNCATE PARTITION`, `SHOW CREATE TABLE` preserving `PARTITION BY`, `EXPLAIN DISTRIBUTED`, and QoS-bounded `SqlEngine`-over-`Store` fallback for complex partitioned read queries. Legacy `CREATE GLOBAL [UNIQUE] INDEX` and `SPLIT PARTITION` return `ERR 1235 Unsupported`; use co-located `LOCAL` indexes and `ADD`/`DROP`/`TRUNCATE PARTITION` instead. Native SQL nodes also serve `/v1/dump/sessions` (supporting `mysqldump --single-transaction` via `simpledb-mysql-proxy`).

## Balanced backups and rolling baselines

Balanced mode allows a local quorum to acknowledge writes while S3 publication catches up. The archive combines a verified baseline with incremental changes. Monitor the difference between visible and protected positions. If S3 is unavailable, a surviving quorum can still serve writes, but loss of all disks can lose the unarchived tail. Since v2.5.2, `audit_archive` strictly rejects any unsettled `Protocol::AsyncOneRtt` prepared records. Since v2.5.3, Balanced archiving restores non-blocking incremental `strict_prefix` publication via a linear-time `AsyncOneRtt`-aware `strict::select()` closure that trims before unsettled `AsyncOneRtt` prepares, falling back to 64-way parallel fenced round closures (`close_round` + `fence_groups`) only when stalled past the RPO/debt bound or on explicit cuts. Since v2.5.4, `strict::Journal` records a sticky `Event::Overflow` barrier at 65,535 marks to prevent silent holes and `publish_worker` tracks per-shard `stalled_since` / `pending_cut` so unrelated active shards cannot starve bounded fallback or full cuts.

Track publication errors, pending bytes, protection lag and baseline age. Keep the old recovery chain available until the next baseline and its references have been verified. Test offline replay before relying on a backup.

## Native SQL, HTTP and receipts

Fetch `GET /v1/identity` from a trusted SQL endpoint. Send `X-DB-Cluster-UUID` and `X-DB-Generation` on subsequent requests. Use `GET /v1/tx/status/{tx_id}` for a transaction in the same generation. Check a previous generation through `POST /v1/recovery/lookup`.

Run the [native HTTP exercise](../crates/simpledb-bin/tests/native_cluster.py) with an isolated test cluster and a disposable S3 prefix.

```sh
python3 crates/simpledb-bin/tests/native_cluster.py "$CARGO_TARGET_DIR/debug/simpledb"
```

### TPC-H SF1 correctness

The repository records a run with eight tables, 8,661,245 rows and 22 queries checked against DuckDB. Results matched in row count, values and order. These single-host OrbStack exercises verify results. Measure capacity on your target hardware under sustained load.

## Client identity and reconciliation

| Client | Discover the native cluster | Check a receipt |
|---|---|---|
| Rust | `SimpleDbClient::builder(url).build_native().await?` | `lookup_receipt` |
| Go | `NewNativeClient(ctx, cfg)` | `LookupReceipt` |
| Java | `SimpleDbClient.nativeClient(opts)` | `lookupReceipt` |
| Python | `SimpleDbClient.native(url)` | `lookup_receipt` |
| TypeScript | `await SimpleDbClient.native({ url })` | `lookupReceipt` |
| CLI | `simpledb-cli exec --native --url "$URL" 'SELECT 1'` | Save the identity and key, then use an SDK or HTTP. |
| Studio | Open `/ui/` | Record pending request keys before reconnecting. |

Save the source identity, tenant, principal, key, scope and request digest before sending a write. On generation mismatch, stop using all sessions derived from the old client. Reconnect explicitly and look up the original receipt using the new identity headers and original principal. An unknown receipt does not establish failure. Avoid replay until the outcome is reconciled.

## Strict publication and troubleshooting

Strict mode waits for a published recovery proof that covers the transaction. An internal apply signal alone cannot confirm the client outcome. Monitor the last protected position, the current publisher, S3 conditional updates and pending requests. Check the original receipt before retrying after a timeout.

If publication stalls, preserve the local Raft volumes and fix the storage or ownership issue. Verify the recovery chain and the gap between applied, visible and protected positions before resuming traffic.

## Pipeline and workload reconciliation

Measure offered load, completed operations, queue growth, durable positions and recovery after restart. Write-wave batching tracks `sync::Lane` disk activity—dispatching immediately when idle and coalescing concurrent writes (including hot-key folded `AtomicUpdate` waves and `FastBatchWave` multi-batch inserts with single-lock SST existence pruning) while `fdatasync` is active. Non-unique `LOCAL` B-tree secondary indexes co-locate with their owning partition shard (eliminating 2PC on bulk loads and single-partition DML) and short-circuit sequentially on exact equality Range scans. Leader-lease reads await local apply catch-up without an extra quorum RTT, Balanced mode batches background `Decide`, `Resolve` and `Complete` steps (Strict stays unbatched), and `GET /v1/topology/routes` exposes partition-leader hints for direct client and proxy routing. Since v2.5.2, all fast read/write paths enforce exact `expected_schema` checks against concurrent DDL, HTTP ingress runs zero-TSO pre-authentication before acquiring linearizable Meta snapshots for authenticated traffic, the Raft replay cache covers the full 125s double-skew window across 16 `(from, nonce)` shards (`1,048,576` entries), and stalled `Join`/`Maintain`/`Drain` placement jobs can cancel or degrade cleanly without deadlocking `fleet.current`. Since v2.5.6, `DataMachine` enforces `extract_tenant_id(k) == Some(tenant)` on writes, `ReplayCache` isolates quotas per sender with NTP-safe local-receive watermarks, multi-node JSON inverted-index `PathId` allocation serializes through shared MVCC `jpath_seq/<tbl>/<idx>` keys, and Native `ALTER TABLE ... ADD/DROP/TRUNCATE PARTITION` and multi-table atomic `RENAME TABLE` maintain `GlobalTableMeta` and `PartitionSpec` safely. Since v2.6.0, Meta adds a `security_epoch` lease with 2-phase push invalidation (unlocking 0-RTT `allow_lazy` reads for Auth/OIDC, all tenants, and non-Meta nodes while preserving immediate revocation), `Mode::Strict` unlocks single-shard `FastWriteOp` behind S3 proof verification, receipts use O(1) bucket-tagged UUIDv4 routing, partition co-location expands to local `UNIQUE` B-tree (covering the partition key) and JSON `Inverted` indexes with business-table `FastWrite` / raw-byte `patch_encoded_row`, and `DELETE /v1/admin/tenants/{slug}` works end-to-end on Native Multi-Raft clusters with cluster-wide `FenceTenant`, atomic catalog purge, `Action::DropTenant` replication, and cross-shard compaction space reclamation. Use an isolated benchmark environment and a new output directory. The following example runs the two-phase baseline.

```sh
SIMPLEDB_NATIVE_BASELINE=2pc python3 crates/simpledb-bin/tests/native_bench.py "$BINARY" \
  --mode balanced --nodes 3 --groups 12 --partitions 12 --output "$NEW_DIR" \
  --rows 12000 --clients 16 --cross-every 5 --receipts --require-all \
  --windows 'write:0:#160,mixed:0:#256,read:0:#240'
```

Reconcile every accepted write with a receipt and recovered row. Check for missing, unexpected and partially committed records. The recorded short-window exercises covered 5,248 requests across eight runs. Shared disks affect tail latency, so repeat sustained tests on independent machines before projecting production throughput.

## Restore or retire a cluster

Use the original generation for restarts. Replace a single failed store through membership management. Restore into a new generation only after unrecoverable quorum loss or a planned retirement.

1. For planned retirement, remove external traffic and use `retire-native` with a unique retirement ID. Retirement is irreversible. If the tool times out, preserve all volumes and check with the original ID.
2. Isolate the old processes, volumes, ingress and storage permissions. Stop lifecycle deletion. Restrict writes and publication to the recovery operation. Verify isolation independently before signing the isolation record.
3. Run `simpledb cluster inspect-archive --source "$SOURCE"`. Verify source identity, timestamp reservations, digest, group positions and any possible unarchived tail.
4. Preserve the cluster UUID, mode and stream names. Increment the generation and allocate a new bootstrap ID, store identities, keys and target prefix. Bind the isolation evidence to the recovery job and the inspected manifest.
5. Use `restore-native` with the verified source, new target specification, job ID and isolation record. Resume only with the original parameters. Verify per-stream and per-table counts, digests, copied SST files and pending prewrites in the report.
6. Start the restored deployment with new keys and empty private volumes. Verify the new baseline and replay the target archive before moving traffic. Open fresh client sessions and preserve the source audit records.

See [backup and recovery](docs/backup.html#part-4) for command examples. The recovery exercise below stops a dedicated MinIO process and removes temporary test volumes. Use only a disposable instance with the test environment configured.

```sh
python3 sdks/prepare_native_restore.py "$CLIENT_TEST_DIR"
python3 crates/simpledb-bin/tests/native_restore.py "$BINARY" --clients "$CLIENT_TEST_DIR"
```

## Online scaling

Use a current voting node as the sponsor. With Bash, set the common membership arguments and inspect the directory revision.

```sh
PEER=(--file "$FILE" --node-id "$SPONSOR" --peer-key "$KEY")
simpledb cluster membership "${PEER[@]}" status
```

Prepare a unique member identity on a separate physical host. Review the preview before submitting the join. Use a fresh store for the new member.

```sh
simpledb cluster membership "${PEER[@]}" join --job-id "$JOB" --revision "$REV" --member "$MEMBER" --preview
simpledb cluster membership "${PEER[@]}" join --job-id "$JOB" --revision "$REV" --member "$MEMBER"
simpledb server --join --file "$FILE" --node-id "$NEW_NODE" --peer-key "$KEY" --store "$NEW_STORE"
```

Wait for completion. For removal, use a new job ID and the latest revision. Inspect the drain preview, placement and remaining quorum before committing.

```sh
simpledb cluster membership "${PEER[@]}" status --job-id "$JOB"
simpledb cluster membership "${PEER[@]}" drain --target "$OLD_NODE" --job-id "$DRAIN" --revision "$LATEST" --preview
simpledb cluster membership "${PEER[@]}" drain --target "$OLD_NODE" --job-id "$DRAIN" --revision "$LATEST"
simpledb cluster membership "${PEER[@]}" status --job-id "$DRAIN"
```

Wait for a stop permit bound to the exact process and store before shutting down a drained member. A new host does not automatically gain voting rights. The system catches up learners before changing the voter configuration.

### Scaling exercises

Run these only with isolated temporary directories and test object storage.

```sh
python3 crates/simpledb-bin/tests/native_scale.py "$BIN" --groups 12 --replace-seeds --pause-publisher
python3 crates/simpledb-bin/tests/native_scale.py "$BIN" --groups 12 --mode strict --failover
python3 crates/simpledb-bin/tests/native_scale.py "$BIN" --groups 1
python3 crates/simpledb-bin/tests/native_scale.py "$BIN" --groups 1 --mode strict
```

## Automatic replica repair

A repair needs two surviving voters that agree on the term and leader, recent confirmations and a fresh read barrier. Meta verifies placement, zone policy, storage space, publication ownership and recovery coverage. It reserves and repairs one group at a time, prioritizing Meta.

With only two surviving hosts, register a qualified third physical host. A store recorded in `fleet.failed_stores` cannot receive replacements. Inspect `health.repair_blocker`, `fleet.repairs` and `fleet.last_repair`. A replacement replica alone does not authorize removal of the entire machine.

## Balancing and scheduling

Meta controls three kinds of work. Repair replaces missing voters, replica balancing adjusts placement, and leader balancing moves leadership. Check `directory.fleet.control` for switches, cooldowns, job history and completion counts. Read the latest revision before each change.

```sh
REV=$(simpledb cluster membership "${PEER[@]}" status | jq -r .directory.fleet.revision)
simpledb cluster membership "${PEER[@]}" pause --kind leader --revision "$REV"
REV=$(simpledb cluster membership "${PEER[@]}" status | jq -r .directory.fleet.revision)
simpledb cluster membership "${PEER[@]}" resume --kind leader --revision "$REV"
```

Pausing prevents new jobs of the selected kind. Existing authorized changes finish safely. Inspect `health.balance.nodes` and group samples for CPU pressure, traffic, queueing, apply time and lag. Only healthy, fully recovered groups can move. The scheduler prioritizes capacity and zone constraints before comparing the cost of leader transfers and replica movement.
