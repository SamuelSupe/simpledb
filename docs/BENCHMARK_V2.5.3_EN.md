# SimpleDB v2.5.3, OceanBase and TiDB on three nodes

In this same-day, same-host **MySQL v10** comparison, **SimpleDB v2.5.3** led **24 of 28 metrics** including the initial bulk load (23 of 27 timed workloads and 22 of 27 lowest P99 latencies; 25–2 head-to-head against OceanBase and 24–3 against TiDB), covering the initial bulk load, 16-worker single-row inserts, both 50-row batch inserts, 16-worker key updates, all ten point-read/range/secondary-index/JSON queries, four of five aggregations and joins, and all five mixed and transfer workloads including the 30-second sustained run. **TiDB v8.5.3** led 64-worker single-row inserts, 64-worker key updates and 4-worker 300k-row grouping, with the lowest throughput variation over the 30-second run. **OceanBase CE v4.4.2.1** led throughput and P99 on 32-worker hot-key updates.

Compared with v2.5.2, v2.5.3 restores non-blocking Balanced incremental archiving via a linear-time `AsyncOneRtt`-aware `strict::select()` prefix trimmer, tightens background `Step::Complete` batching from `60ms / 128` to `10ms / 64`, and raises `fence_groups` settlement concurrency to `64`. Sealed rounds during the MySQL run dropped from 115 to 4 (`seal_timeouts` fell from 536 to 0), lifting 32-worker cross-range transfers from `1,784 ops/s / 99.24 ms` to `3,040 ops/s / 31.24 ms`, cutting 30-second worst-1s P99 from `134.50 ms` to `34.22 ms` (below TiDB's `58.30 ms` and OceanBase's `84.11 ms`), and reducing 64-worker single-row insert P99 from `169.99 ms` to `67.85 ms`. High-concurrency pure inserts still leave room to improve under periodic virtual-disk `fdatasync` jitter (64-worker single-row insert P99 remains higher than TiDB's 12.51 ms and OceanBase's 23.65 ms).

> All three clusters ran on one OrbStack VM on December 25, 2026 (using the same-day OceanBase and TiDB host baselines), with one timed window per workload. Use these results to choose what to retest on your own hardware. They cannot predict capacity on three independent hosts. [Inspect the measurements (JSON)](BENCHMARK_V2.5.3.json)

## Test conditions

- **Environment and builds** — Linux ARM64 with 17 available vCPUs and approximately 31 GiB of RAM. Each logical node was pinned to four vCPUs (`0-3`, `4-7`, `8-11`), leaving five (`12-16`) for the client. SimpleDB was built from the exact v2.5.3 runtime code immediately prior to the `2.5.2 -> 2.5.3` version string bump (recorded in the JSON metadata); OceanBase CE was v4.4.2.1; TiDB was v8.5.3. All three systems were deployed fresh and measured on December 25, 2026.
- **Topology and networking** — One SimpleDB server and MySQL proxy per node, one Meta Raft group and 12 three-replica Data Raft groups. The proxies used Sync with Balanced disaster recovery (`AsyncOneRtt`-safe non-blocking incremental archiving enabled) and local MinIO for S3. OceanBase used three OBServers (`zone1`–`zone3`, three replicas, `PRIMARY_ZONE='RANDOM'`). TiDB used three instances each of TiDB, TiKV and PD, with `sync-log = true` on TiKV. The client connected directly to the Docker bridge IPs of OceanBase and TiDB to avoid `docker-proxy` userland forwarding overhead.
- **Workload** — The Go client (`bench_v24`) distributed workers across three SQL endpoints. Each worker waited for completion before starting another operation. Most windows ran for 10 seconds after a 3-second warm-up. Aggregations and joins ran for 8 seconds after a 1-second warm-up. The longer mixed run lasted 30 seconds. Data generators and SQL templates matched across systems. Random key sequences could differ.
- **Reading the tables** — Workload cells show **successful operations/s / P99 in ms**. Higher throughput and lower latency are preferable. One batch or one complete transfer counts as one operation. Elapsed time includes outstanding work at the end. P99 measures successful operations at the client, including any retries within each operation.

## Initial load and writes

The five populated tables held 300,000 key-value rows, 60,000 accounts, 150,000 orders and two event sets of 90,000 and 30,000 rows. The total was 630,000 rows and 131,016,021 logical bytes. A sixth table started empty for inserts. Twelve workers loaded key ranges in batches of up to 250 rows for the first three tables and 200 for events. Timing excludes schema creation, region splitting and statistics collection.

| Load | SimpleDB | OceanBase | TiDB |
|---|---:|---:|---:|
| Duration (s) | 3.728 | 4.568 | 8.002 |
| Rows/s | 168,970 | 137,902 | 78,732 |

SimpleDB completed the full load in 3.728 seconds (168,970 rows/s), 16% faster than v2.5.2 (4.437 s), 22.5% ahead of OceanBase and 2.15x faster than TiDB with `sync-log = true`. These large batches tell us little about single-row inserts.

| Workload · workers (ops/s / P99 ms) | SimpleDB | OceanBase | TiDB |
|---|---:|---:|---:|
| Insert one row · 16 | 4,294 / 7.65 | 1,639 / 35.24 | 3,913 / 13.22 |
| Insert one row · 64 | 5,669 / 67.85 | 6,805 / 23.65 | 9,772 / 12.51 |
| Insert 50 rows · 16 | 1,889 / 24.78 | 1,065 / 161.71 | 1,516 / 41.40 |
| Insert 50 rows · 32 | 2,509 / 30.93 | 2,298 / 47.23 | 2,132 / 38.84 |
| Update by key · 16 | 2,720 / 18.24 | 2,184 / 22.04 | 2,164 / 18.79 |
| Update by key · 64 | 6,457 / 25.48 | 5,566 / 25.13 | 6,711 / 16.65 |
| Update one of 100 hot keys · 32 | 3,140 / 70.12 | 3,448 / 29.77 | 3,041 / 36.30 |

SimpleDB led both throughput and P99 on 16-worker single-row inserts and both 50-row batch sizes, scaling 50-row batches from 94,454 to 125,427 rows/s with zero retries. On 64-worker single-row inserts, throughput rose 56% and P99 dropped 60% from v2.5.2 (169.99 to 67.85 ms), though periodic virtual-disk `fdatasync` jitter still left it behind TiDB and OceanBase.

## Point reads, ranges and JSON

| Workload · workers (ops/s / P99 ms) | SimpleDB | OceanBase | TiDB |
|---|---:|---:|---:|
| Point read · 16 | 58,772 / 0.78 | 23,047 / 2.69 | 25,282 / 2.17 |
| Point read · 64 | 113,082 / 2.36 | 41,908 / 4.31 | 38,559 / 6.32 |
| Point read · 128 | 131,972 / 3.62 | 41,510 / 6.63 | 41,475 / 11.03 |
| PK IN (20) · 32 | 8,838 / 6.97 | 3,057 / 28.11 | 5,475 / 12.99 |
| PK IN (50) · 32 | 6,344 / 9.84 | 2,391 / 41.99 | 2,318 / 31.53 |
| DESC, limit 20 · 32 | 31,870 / 4.02 | 12,920 / 8.92 | 10,806 / 8.26 |
| ASC, limit 100 · 32 | 17,498 / 6.19 | 12,201 / 8.96 | 8,088 / 11.99 |
| City index · 32 | 26,887 / 3.78 | 2,859 / 24.27 | 7,703 / 10.32 |
| Indexed JSON city · 32 | 28,495 / 3.57 | 3,020 / 21.59 | 7,699 / 9.95 |
| JSON expression · 16 | 28,757 / 1.51 | 920 / 48.98 | 445 / 78.13 |

With periodic global write seals eliminated, SimpleDB led both throughput and P99 across all 10 read workloads: 128-worker point reads reached 131,972 ops/s at 3.62 ms P99 (~3.18x both baselines), PK `IN (20)` and ascending 100-row scans moved ahead of TiDB and OceanBase, and secondary-index and JSON lookups reached 26.9k–28.8k ops/s.

Range scans return the first N rows in the requested order from a span of 2,000 consecutive keys. The city index and both JSON filters return at most 20 rows. The indexed generated column and raw JSON expression ran on different table sizes at different concurrency levels, so their ratio cannot measure the benefit of an index.

## Aggregations and joins

| Workload · workers (ops/s / P99 ms) | SimpleDB | OceanBase | TiDB |
|---|---:|---:|---:|
| Group 300k rows · 1 | 1,003.2 / 2.33 | 21.4 / 69.76 | 460.0 / 5.63 |
| Group 300k rows · 4 | 669.2 / 14.21 | 39.8 / 175.43 | 755.1 / 13.10 |
| Join 50k orders · 1 | 205.1 / 9.30 | 84.2 / 18.86 | 46.4 / 33.61 |
| Join 50k orders · 4 | 626.6 / 10.45 | 119.2 / 93.55 | 78.8 / 121.04 |
| Join all 150k orders · 1 | 509.1 / 3.00 | 48.7 / 39.88 | 31.9 / 48.92 |

The 300,000-row query groups by city and computes counts, sums, averages and extrema. The joins match orders to accounts. The 50,000-order slice groups by city and order status, while the full join groups by city. Repeated query shapes can reuse each engine's internal caches. In this run's 4-worker 300k grouping window, a background refresh triggered cache rebuilds on SimpleDB (669.2 vs TiDB's 755.1 ops/s), while SimpleDB remained far ahead on the other four aggregation and join workloads. These results cover only the queries and sizes shown, with no cold-cache scan measurement.

## Mixed workloads and transfers

| Workload · workers (ops/s / P99 ms) | SimpleDB | OceanBase | TiDB |
|---|---:|---:|---:|
| 80% read, 20% write · 64 | 23,188 / 19.28 | 11,015 / 30.35 | 15,157 / 21.46 |
| 50% read, 50% write · 64 | 10,475 / 23.66 | 7,863 / 28.53 | 6,491 / 46.46 |
| Same-range transfer · 32 | 2,792 / 68.01 | 1,941 / 49.67 | 1,771 / 85.17 |
| Cross-range transfer · 32 | 3,040 / 31.24 | 1,378 / 85.92 | 1,814 / 39.08 |
| 80% reads for 30 s · 64 | 24,055 / 19.40 | 10,409 / 37.57 | 13,346 / 22.77 |

Mixed workloads choose between a primary-key lookup and a counter increment. A transfer debits one account and credits another in a single transaction. The client divides the accounts into ranges of 5,000 and picks two distinct accounts in the same or different ranges. SimpleDB and OceanBase use 12 RANGE partitions. The driver requests 12 pre-split Regions for regular TiDB tables. Different ranges do not guarantee different physical nodes or two-phase commit on every transfer.

| 30 s window | SimpleDB | OceanBase | TiDB |
|---|---:|---:|---:|
| Lowest ops in 1 s | 15,830 | 4,530 | 10,400 |
| Highest ops in 1 s | 31,880 | 13,990 | 15,606 |
| Throughput CV | 18.42% | 23.82% | 8.95% |
| Worst 1 s P99 (ms) | 34.22 | 84.11 | 58.30 |

The coefficient of variation (CV) divides the population standard deviation of 30 one-second completion counts by their mean. Lower values indicate less variation. The worst one-second P99 captures a spike that the overall P99 across successful operations can obscure.

v2.5.3 led throughput across all five mixed and transactional workloads: the 50/50 mix moved ahead of OceanBase (10,475 vs 7,863 ops/s at 23.66 ms P99), 32-worker cross-range transfers reached 3,040 ops/s (1.68x TiDB, 2.21x OceanBase) at 31.24 ms P99, and the 30-second sustained run averaged 24,055 ops/s with its lowest 1-second throughput (15,830 ops/s) exceeding TiDB's peak second (15,606 ops/s) and its worst 1-second P99 (34.22 ms) lowest of all three engines.

## Memory, disk, checks and recovery limits

| Resource usage (3-node total) | SimpleDB | OceanBase | TiDB |
|---|---:|---:|---:|
| Process RSS mean (MiB) | 7,243 | 11,420 | 9,358 |
| Process RSS sampled peak (MiB) | 11,786 | 11,588 | 10,082 |
| Mean CPU during workloads (cores) | 4.42 | 6.07 | 6.92 |
| Post-workload allocated local disk (MB) | 616.5 | 40,273.3 | 43,521.9 |

Server process RSS was summed roughly once per second. SimpleDB includes its proxies and excludes MinIO. OceanBase covers three `observer` processes. TiDB includes TiDB, TiKV and PD. All three exclude the client. Disk figures sum allocated bytes across all three node directories: OceanBase pre-allocates `datafile_size=5G` and `log_disk_size=8G`, TiKV creates a `space_placeholder_file`, and SimpleDB allocates local SST/WAL dynamically with 2 KiB WAL compression and S3 archiving. RSS can count shared pages more than once, so these numbers are unsuitable as a host memory budget.

- **Errors and retries** — All three systems completed 27 measured windows each with zero final client errors. SimpleDB recorded 20 client retries on same-range transfers and 28 on cross-range transfers (optimistic concurrency retries). All other windows and both baselines recorded zero. Counts exclude warm-up and internal database retries.
- **Result checks and node health** — All three retained a total balance of 600,000,000 with 60,000 accounts after transfers. Global aggregation returned 50 groups covering 300,000 rows in each system. All three TiKV stores were verified `Up` at idle, post-load and post-workload. The checks did not compare every result row.
- **End snapshot** — All 39 SimpleDB Raft replicas had applied through their local commit indexes with zero faults and zero sync failures; only 4 sealed rounds occurred across the entire run with `seal_timeouts = 0`. All 36 data replicas still reported pending writes and a protected position behind their business LSN at the instant the benchmark finished. Client throughput cannot be used as an S3 archive rate. One snapshot cannot show whether the backlog was growing.
- **Restart on the original volumes** — Three SimpleDB nodes restarted with matching row counts and sums for account balances and versions, insert group values and key-value counters. The check preserved local volumes and did not exercise recovery from S3 after total disk loss.

Equivalent durability under identical failures remains unverified. Retest with the intended write mix, concurrency and recovery policy, paying close attention to single-row insert `fdatasync` tail latency and whether pending S3 work drains promptly after clients stop.

## Supplementary SimpleDB HTTP run

A fresh three-node cluster running the same v2.5.3 build loaded 630,000 rows over native HTTP in 5.001 seconds (125,985 rows/s), with mean server RSS of 2,487 MiB, peak RSS of 4,069 MiB, only 4 sealed rounds and `seal_timeouts = 0`. These nine windows bypass the MySQL proxy. The batch transfer sends both updates in a single `/v1/tx/batch` request.

| Workload · workers | Ops/s | P99 (ms) | Retries |
|---|---:|---:|---:|
| Insert one row · 64 | 3,422 | 170.61 | 0 |
| Insert 50 rows · 16 | 1,478 | 30.99 | 0 |
| Update by key · 64 | 8,252 | 20.33 | 0 |
| Point read · 64 | 27,777 | 11.14 | 0 |
| 80% read, 20% write · 64 | 20,824 | 18.21 | 0 |
| Same-range transfer · 32 | 1,780 | 152.04 | 10 |
| Cross-range transfer · 32 | 2,215 | 89.75 | 22 |
| Same-range batch transfer · 32 | 3,657 | 23.07 | 28 |
| Cross-range batch transfer · 32 | 3,533 | 21.61 | 36 |

Compared with v2.5.2 over native HTTP, cross-range batch transfers jumped from `1,301 ops/s / 201.78 ms` to `3,533 ops/s / 21.61 ms` (+171% throughput, -89% P99), interactive cross-range transfers climbed from `954 ops/s / 239.68 ms` to `2,215 ops/s / 89.75 ms` (+132%), and 64-worker key updates reached `8,252 ops/s / 20.33 ms`. All nine windows finished with zero final client errors, exact balance conservation and matching checksums across a full cluster restart. Workload order, prior writes and routing differed (the MySQL proxy uses partition-leader route caching and `X-DB-No-Receipt: 1`), so the gap cannot isolate protocol overhead. In the data, `proxy-suite` names the short workload selection. The actual endpoint is identified by `target=simpledb-http` and `protocol=native-http`.
