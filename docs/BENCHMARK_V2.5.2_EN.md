# SimpleDB v2.5.2, OceanBase and TiDB on three nodes

In this same-day, same-session **MySQL v10** benchmark run, **SimpleDB v2.5.2** led **19 of 28 metrics** including the initial bulk load (18 of 27 timed workloads; 22–5 head-to-head against OceanBase and 20–7 against TiDB), covering all three primary-key point-read concurrencies, PK `IN (50)`, descending range scans, city index lookups, both JSON queries, all five aggregations and joins, 16-worker key updates, hot-key updates, same-range transfers and both 80%-read mixed runs. **TiDB v8.5.3** led single-row inserts, 16-worker 50-row batches, 64-worker key updates, PK `IN (20)` and cross-range transfers, with the lowest throughput variation over the 30-second run. **OceanBase CE v4.4.2.1** led 32-worker 50-row batches, ascending 100-row range scans and the 50% read / 50% write mix.

Tail latency on high-concurrency pure inserts and cross-range transfers remains an important trade-off. On 64-worker single-row inserts, SimpleDB P99 spiked to 169.99 ms versus 23.65 ms on OceanBase and 12.51 ms on TiDB. On 32-worker cross-range transfers, SimpleDB nearly matched TiDB in throughput (1,784 vs 1,814 ops/s) but showed 99.24 ms P99 with 13 client retries versus TiDB's 39.08 ms and 0 retries.

> All three clusters ran back-to-back on one OrbStack VM on December 25, 2026, with one timed window per workload and no reused prior baseline files. Use these results to choose what to retest on your own hardware. They cannot predict capacity on three independent hosts. [Inspect the measurements (JSON)](BENCHMARK_V2.5.2.json)

## Test conditions

- **Environment and builds** — Linux ARM64 with 17 available vCPUs and approximately 31 GiB of RAM. Each logical node was pinned to four vCPUs (`0-3`, `4-7`, `8-11`), leaving five (`12-16`) for the client. SimpleDB was built from tag v2.5.2 at `a2177a3`; OceanBase CE was v4.4.2.1; TiDB was v8.5.3. All three systems were deployed fresh and measured on December 25, 2026.
- **Topology and networking** — One SimpleDB server and MySQL proxy per node, one Meta Raft group and 12 three-replica Data Raft groups. The proxies used Sync with Balanced disaster recovery and local MinIO for S3. OceanBase used three OBServers (`zone1`–`zone3`, three replicas, `PRIMARY_ZONE='RANDOM'`). TiDB used three instances each of TiDB, TiKV and PD, with `sync-log = true` on TiKV. The client connected directly to the Docker bridge IPs of OceanBase and TiDB to avoid `docker-proxy` userland forwarding overhead.
- **Workload** — The Go client (`bench_v24`) distributed workers across three SQL endpoints. Each worker waited for completion before starting another operation. Most windows ran for 10 seconds after a 3-second warm-up. Aggregations and joins ran for 8 seconds after a 1-second warm-up. The longer mixed run lasted 30 seconds. Data generators and SQL templates matched across systems. Random key sequences could differ.
- **Reading the tables** — Workload cells show **successful operations/s / P99 in ms**. Higher throughput and lower latency are preferable. One batch or one complete transfer counts as one operation. Elapsed time includes outstanding work at the end. P99 measures successful operations at the client, including any retries within each operation.

## Initial load and writes

The five populated tables held 300,000 key-value rows, 60,000 accounts, 150,000 orders and two event sets of 90,000 and 30,000 rows. The total was 630,000 rows and 131,016,021 logical bytes. A sixth table started empty for inserts. Twelve workers loaded key ranges in batches of up to 250 rows for the first three tables and 200 for events. Timing excludes schema creation, region splitting and statistics collection.

| Load | SimpleDB | OceanBase | TiDB |
|---|---:|---:|---:|
| Duration (s) | 4.437 | 4.568 | 8.002 |
| Rows/s | 142,001 | 137,902 | 78,732 |

SimpleDB and OceanBase finished within 131 ms of each other and well ahead of TiDB with `sync-log = true`. These large batches tell us little about single-row inserts.

| Workload · workers (ops/s / P99 ms) | SimpleDB | OceanBase | TiDB |
|---|---:|---:|---:|
| Insert one row · 16 | 2,717 / 15.97 | 1,639 / 35.24 | 3,913 / 13.22 |
| Insert one row · 64 | 3,627 / 169.99 | 6,805 / 23.65 | 9,772 / 12.51 |
| Insert 50 rows · 16 | 1,177 / 45.09 | 1,065 / 161.71 | 1,516 / 41.40 |
| Insert 50 rows · 32 | 1,767 / 42.31 | 2,298 / 47.23 | 2,132 / 38.84 |
| Update by key · 16 | 2,981 / 12.44 | 2,184 / 22.04 | 2,164 / 18.79 |
| Update by key · 64 | 5,256 / 32.06 | 5,566 / 25.13 | 6,711 / 16.65 |
| Update one of 100 hot keys · 32 | 3,949 / 18.73 | 3,448 / 29.77 | 3,041 / 36.30 |

For 50-row batches, SimpleDB scaled from 58,851 to 88,356 rows/s as concurrency doubled from 16 to 32, holding P99 at 42.31 ms. SimpleDB led both throughput and P99 on 16-worker key updates and 32-worker hot-key updates (0 retries), while 64-worker single-row inserts hit a 169.99 ms P99 spike that constrained throughput.

## Point reads, ranges and JSON

| Workload · workers (ops/s / P99 ms) | SimpleDB | OceanBase | TiDB |
|---|---:|---:|---:|
| Point read · 16 | 34,910 / 1.69 | 23,047 / 2.69 | 25,282 / 2.17 |
| Point read · 64 | 65,792 / 3.75 | 41,908 / 4.31 | 38,559 / 6.32 |
| Point read · 128 | 55,844 / 8.69 | 41,510 / 6.63 | 41,475 / 11.03 |
| PK IN (20) · 32 | 4,540 / 14.83 | 3,057 / 28.11 | 5,475 / 12.99 |
| PK IN (50) · 32 | 4,111 / 15.21 | 2,391 / 41.99 | 2,318 / 31.53 |
| DESC, limit 20 · 32 | 18,288 / 6.20 | 12,920 / 8.92 | 10,806 / 8.26 |
| ASC, limit 100 · 32 | 11,075 / 9.12 | 12,201 / 8.96 | 8,088 / 11.99 |
| City index · 32 | 15,066 / 5.94 | 2,859 / 24.27 | 7,703 / 10.32 |
| Indexed JSON city · 32 | 14,820 / 5.27 | 3,020 / 21.59 | 7,699 / 9.95 |
| JSON expression · 16 | 19,571 / 2.58 | 920 / 48.98 | 445 / 78.13 |

SimpleDB led throughput at all three point-read concurrency levels (peaking at 65,792 ops/s at 64 workers), while OceanBase achieved lower P99 at 128 workers (6.63 vs 8.69 ms). SimpleDB also led city secondary index lookups, indexed JSON generated columns and raw JSON path extraction by wide margins.

Range scans return the first N rows in the requested order from a span of 2,000 consecutive keys. The city index and both JSON filters return at most 20 rows. The indexed generated column and raw JSON expression ran on different table sizes at different concurrency levels, so their ratio cannot measure the benefit of an index.

## Aggregations and joins

| Workload · workers (ops/s / P99 ms) | SimpleDB | OceanBase | TiDB |
|---|---:|---:|---:|
| Group 300k rows · 1 | 982.9 / 1.67 | 21.4 / 69.76 | 460.0 / 5.63 |
| Group 300k rows · 4 | 1,964.8 / 4.19 | 39.8 / 175.43 | 755.1 / 13.10 |
| Join 50k orders · 1 | 210.1 / 9.07 | 84.2 / 18.86 | 46.4 / 33.61 |
| Join 50k orders · 4 | 427.0 / 15.29 | 119.2 / 93.55 | 78.8 / 121.04 |
| Join all 150k orders · 1 | 464.6 / 3.21 | 48.7 / 39.88 | 31.9 / 48.92 |

The 300,000-row query groups by city and computes counts, sums, averages and extrema. The joins match orders to accounts. The 50,000-order slice groups by city and order status, while the full join groups by city. Repeated query shapes can reuse each engine's internal caches. These results cover only the queries and sizes shown, with no cold-cache scan measurement.

## Mixed workloads and transfers

| Workload · workers (ops/s / P99 ms) | SimpleDB | OceanBase | TiDB |
|---|---:|---:|---:|
| 80% read, 20% write · 64 | 17,604 / 24.32 | 11,015 / 30.35 | 15,157 / 21.46 |
| 50% read, 50% write · 64 | 7,504 / 35.96 | 7,863 / 28.53 | 6,491 / 46.46 |
| Same-range transfer · 32 | 2,505 / 34.30 | 1,941 / 49.67 | 1,771 / 85.17 |
| Cross-range transfer · 32 | 1,784 / 99.24 | 1,378 / 85.92 | 1,814 / 39.08 |
| 80% reads for 30 s · 64 | 17,789 / 21.15 | 10,409 / 37.57 | 13,346 / 22.77 |

Mixed workloads choose between a primary-key lookup and a counter increment. A transfer debits one account and credits another in a single transaction. The client divides the accounts into ranges of 5,000 and picks two distinct accounts in the same or different ranges. SimpleDB and OceanBase use 12 RANGE partitions. The driver requests 12 pre-split Regions for regular TiDB tables. Different ranges do not guarantee different physical nodes or two-phase commit on every transfer.

| 30 s window | SimpleDB | OceanBase | TiDB |
|---|---:|---:|---:|
| Lowest ops in 1 s | 7,993 | 4,530 | 10,400 |
| Highest ops in 1 s | 21,134 | 13,990 | 15,606 |
| Throughput CV | 14.01% | 23.82% | 8.95% |
| Worst 1 s P99 (ms) | 134.50 | 84.11 | 58.30 |

The coefficient of variation (CV) divides the population standard deviation of 30 one-second completion counts by their mean. Lower values indicate less variation. The worst one-second P99 captures a spike that the overall P99 across successful operations can obscure.

SimpleDB delivered consistent throughput across the 10-second and 30-second 80%-read runs (17,604 vs 17,789 ops/s) and the lowest overall 30-second P99 (21.15 ms), though its worst single-second P99 (134.50 ms) and CV (14.01%) remained higher than TiDB's (58.30 ms / 8.95%).

## Memory, disk, checks and recovery limits

| Resource usage (3-node total) | SimpleDB | OceanBase | TiDB |
|---|---:|---:|---:|
| Process RSS mean (MiB) | 6,381 | 11,420 | 9,358 |
| Process RSS sampled peak (MiB) | 10,003 | 11,588 | 10,082 |
| Mean CPU during workloads (cores) | 5.08 | 6.07 | 6.92 |
| Post-workload allocated local disk (MB) | 627.1 | 40,273.3 | 43,521.9 |

Server process RSS was summed roughly once per second. SimpleDB includes its proxies and excludes MinIO. OceanBase covers three `observer` processes. TiDB includes TiDB, TiKV and PD. All three exclude the client. Disk figures sum allocated bytes across all three node directories: OceanBase pre-allocates `datafile_size=5G` and `log_disk_size=8G`, TiKV creates a `space_placeholder_file`, and SimpleDB allocates local SST/WAL dynamically with 2 KiB WAL compression and S3 archiving. RSS can count shared pages more than once, so these numbers are unsuitable as a host memory budget.

- **Errors and retries** — All three systems completed 27 measured windows each with zero final client errors. SimpleDB recorded 9 retries for same-range transfers and 13 for cross-range transfers. All other windows and both baselines recorded zero. Counts exclude warm-up and internal database retries.
- **Result checks and node health** — All three retained a total balance of 600,000,000 with 60,000 accounts after transfers. Global aggregation returned 50 groups covering 300,000 rows in each system. All three TiKV stores were verified `Up` at idle, post-load and post-workload. The checks did not compare every result row.
- **End snapshot** — All 39 SimpleDB Raft replicas had applied through their local commit indexes with zero faults and zero sync failures. All 36 data replicas still reported pending writes and a protected position behind their business LSN at the instant the benchmark finished. Client throughput cannot be used as an S3 archive rate. One snapshot cannot show whether the backlog was growing.
- **Restart on the original volumes** — Three SimpleDB nodes restarted with matching row counts and sums for account balances and versions, insert group values and key-value counters. The check preserved local volumes and did not exercise recovery from S3 after total disk loss.

Equivalent durability under identical failures remains unverified. Retest with the intended write mix, concurrency and recovery policy, paying close attention to single-row insert and cross-shard transfer tail latency and whether pending S3 work drains promptly after clients stop.

## Supplementary SimpleDB HTTP run

A fresh three-node cluster running the same v2.5.2 build loaded 630,000 rows over native HTTP in 4.905 seconds (128,436 rows/s), with mean server RSS of 2,867 MiB and peak RSS of 3,437 MiB. These nine windows bypass the MySQL proxy. The batch transfer sends both updates in a single `/v1/tx/batch` request.

| Workload · workers | Ops/s | P99 (ms) | Retries |
|---|---:|---:|---:|
| Insert one row · 64 | 4,808 | 152.25 | 0 |
| Insert 50 rows · 16 | 1,241 | 90.17 | 0 |
| Update by key · 64 | 5,178 | 82.73 | 0 |
| Point read · 64 | 36,317 | 7.28 | 0 |
| 80% read, 20% write · 64 | 11,422 | 44.48 | 0 |
| Same-range transfer · 32 | 1,113 | 171.69 | 6 |
| Cross-range transfer · 32 | 954 | 239.68 | 7 |
| Same-range batch transfer · 32 | 2,417 | 30.26 | 13 |
| Cross-range batch transfer · 32 | 1,301 | 201.78 | 4 |

All nine windows finished with zero final client errors, exact balance conservation and matching checksums across a full cluster restart. Workload order, prior writes and routing differed (the MySQL proxy uses partition-leader route caching and `X-DB-No-Receipt: 1`), so the gap cannot isolate protocol overhead. In the data, `proxy-suite` names the short workload selection. The actual endpoint is identified by `target=simpledb-http` and `protocol=native-http`.
