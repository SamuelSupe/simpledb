# SimpleDB v2.5.1, OceanBase and TiDB on three nodes

In this **MySQL v10** run, **SimpleDB v2.5.1** delivered the highest throughput for city index lookups, JSON filters and all five aggregation queries. **OceanBase CE v4.4.2.1** led both range scans. **TiDB v8.5.3** led single-row inserts, batch inserts and both transfer workloads.

For latency-sensitive applications, the write share matters. With 64 workers, raising the write share from 20% to 50% brought SimpleDB throughput down from 26,667 to 10,068 operations/s and increased P99 from 16.08 to 32.27 ms. For the 50% write mix, OceanBase and TiDB recorded P99 of 15.13 and 12.33 ms respectively.

> All three clusters ran at different times on one OrbStack VM, with one timed window per workload. Use these results to choose what to retest on your own hardware. They cannot predict capacity on three independent hosts. [Inspect the measurements (JSON)](BENCHMARK_V2.5.1.json)

## Test conditions

- **Environment and builds** — Linux ARM64 with 17 available vCPUs and approximately 31 GiB of RAM. Each logical node used four vCPUs, leaving five for the client. SimpleDB was built from tag v2.5.1 at `f763a87` and tested on December 21, 2026. The OceanBase and TiDB results are from December 20, 2026.
- **Topology** — One SimpleDB server and MySQL proxy per node, one Meta Raft group and 12 three-replica Data Raft groups. The proxies used Sync with Balanced disaster recovery and local MinIO for S3. OceanBase used three OBServers. TiDB used three instances each of TiDB, TiKV and PD, with `sync-log = true` on TiKV.
- **Workload** — The Go client distributed workers across three SQL endpoints. Each worker waited for completion before starting another operation. Most windows ran for 10 seconds after a 3-second warm-up. Aggregations and joins ran for 8 seconds after a 1-second warm-up. The longer mixed run lasted 30 seconds. Data generators and SQL templates matched across systems. Random key sequences could differ.
- **Reading the tables** — Workload cells show **successful operations/s / P99 in ms**. Higher throughput and lower latency are preferable. One batch or one complete transfer counts as one operation. Elapsed time includes outstanding work at the end. P99 measures successful operations at the client, including any retries within each operation.

## Initial load and writes

The five populated tables held 300,000 key-value rows, 60,000 accounts, 150,000 orders and two event sets of 90,000 and 30,000 rows. The total was 630,000 rows and 131,016,021 logical bytes. A sixth table started empty for inserts. Twelve workers loaded key ranges in batches of up to 250 rows for the first three tables and 200 for events. Timing excludes schema creation, region splitting and statistics collection.

| Load | SimpleDB | OceanBase | TiDB |
|---|---:|---:|---:|
| Duration (s) | 3.857 | 3.915 | 5.205 |
| Rows/s | 163,325 | 160,911 | 121,035 |

Only 58 ms separated the SimpleDB and OceanBase loads. These large batches tell us little about single-row inserts.

| Workload · workers (ops/s / P99 ms) | SimpleDB | OceanBase | TiDB |
|---|---:|---:|---:|
| Insert one row · 16 | 2,769 / 20.66 | 1,708 / 24.07 | 3,501 / 12.07 |
| Insert one row · 64 | 7,284 / 31.03 | 6,488 / 20.66 | 9,616 / 13.54 |
| Insert 50 rows · 16 | 1,498 / 32.58 | 1,253 / 25.08 | 1,596 / 52.79 |
| Insert 50 rows · 32 | 1,353 / 174.08 | 2,561 / 30.53 | 2,736 / 25.10 |
| Update by key · 16 | 1,178 / 152.58 | 1,714 / 27.24 | 2,198 / 24.77 |
| Update by key · 64 | 3,478 / 163.86 | 6,374 / 19.89 | 9,852 / 11.89 |
| Update one of 100 hot keys · 32 | 1,878 / 163.07 | 3,798 / 15.15 | 5,308 / 20.05 |

For 50-row batches, SimpleDB went from 74,882 to 67,662 rows/s as concurrency rose from 16 to 32. P99 for a whole batch rose from 32.58 to 174.08 ms. The hot-key test randomly updated one of 100 keys spread across the key space.

## Point reads, ranges and JSON

| Workload · workers (ops/s / P99 ms) | SimpleDB | OceanBase | TiDB |
|---|---:|---:|---:|
| Point read · 16 | 47,985 / 1.39 | 29,531 / 2.04 | 37,612 / 0.97 |
| Point read · 64 | 57,391 / 4.78 | 63,328 / 3.10 | 59,808 / 3.36 |
| Point read · 128 | 37,971 / 14.97 | 65,676 / 4.66 | 71,520 / 5.35 |
| PK IN (20) · 32 | 2,158 / 37.12 | 6,094 / 12.77 | 9,804 / 6.91 |
| PK IN (50) · 32 | 4,493 / 18.73 | 4,625 / 19.15 | 4,978 / 14.26 |
| DESC, limit 20 · 32 | 24,232 / 5.53 | 32,576 / 3.44 | 19,720 / 3.88 |
| ASC, limit 100 · 32 | 17,057 / 6.47 | 26,129 / 4.51 | 15,885 / 4.89 |
| City index · 32 | 24,660 / 3.35 | 7,058 / 8.51 | 14,237 / 5.04 |
| Indexed JSON city · 32 | 22,639 / 3.87 | 7,220 / 8.09 | 13,640 / 5.25 |
| JSON expression · 16 | 26,177 / 2.17 | 1,854 / 17.78 | 789 / 39.21 |

SimpleDB point reads peaked at 64 workers among the three settings tested. Throughput dropped at 128 workers and P99 rose to 14.97 ms. IN (20) ran slower than IN (50). A single window per query cannot establish why or predict the effect of larger batches.

Range scans return the first N rows in the requested order from a span of 2,000 consecutive keys. The city index and both JSON filters return at most 20 rows. The indexed generated column and raw JSON expression ran on different table sizes at different concurrency levels, so their ratio cannot measure the benefit of an index.

## Aggregations and joins

| Workload · workers (ops/s / P99 ms) | SimpleDB | OceanBase | TiDB |
|---|---:|---:|---:|
| Group 300k rows · 1 | 868.4 / 3.83 | 24.1 / 100.94 | 70.8 / 20.33 |
| Group 300k rows · 4 | 1,365.1 / 7.88 | 104.1 / 55.17 | 99.3 / 57.54 |
| Join 50k orders · 1 | 256.4 / 6.76 | 170.5 / 12.77 | 66.2 / 23.09 |
| Join 50k orders · 4 | 528.5 / 12.82 | 370.1 / 15.86 | 160.8 / 38.78 |
| Join all 150k orders · 1 | 329.6 / 3.86 | 124.8 / 15.99 | 43.8 / 36.52 |

The 300,000-row query groups by city and computes counts, sums, averages and extrema. The joins match orders to accounts. The 50,000-order slice groups by city and order status, while the full join groups by city. Repeated query shapes can reuse cached data. These results cover only the queries and sizes shown, with no cold-cache scan measurement.

## Mixed workloads and transfers

| Workload · workers (ops/s / P99 ms) | SimpleDB | OceanBase | TiDB |
|---|---:|---:|---:|
| 80% read, 20% write · 64 | 26,667 / 16.08 | 22,084 / 18.07 | 29,069 / 11.88 |
| 50% read, 50% write · 64 | 10,068 / 32.27 | 12,660 / 15.13 | 17,007 / 12.33 |
| Same-range transfer · 32 | 1,902 / 145.52 | 3,203 / 20.00 | 3,797 / 18.94 |
| Cross-range transfer · 32 | 2,959 / 22.44 | 2,896 / 19.92 | 3,357 / 37.39 |
| 80% reads for 30 s · 64 | 15,109 / 30.55 | 23,243 / 16.71 | 29,065 / 11.49 |

Mixed workloads choose between a primary-key lookup and a counter increment. A transfer debits one account and credits another in a single transaction. The client divides the accounts into ranges of 5,000 and picks two distinct accounts in the same or different ranges. SimpleDB and OceanBase use 12 RANGE partitions. The driver requests 12 pre-split Regions for regular TiDB tables. Different ranges do not guarantee different physical nodes or two-phase commit on every transfer.

| 30 s window | SimpleDB | OceanBase | TiDB |
|---|---:|---:|---:|
| Lowest ops in 1 s | 10,794 | 14,206 | 24,196 |
| Highest ops in 1 s | 20,549 | 29,460 | 31,275 |
| Throughput CV | 13.79% | 20.58% | 6.87% |
| Worst 1 s P99 (ms) | 90.21 | 52.31 | 17.35 |

The coefficient of variation (CV) divides the population standard deviation of 30 one-second completion counts by their mean. Lower values indicate less variation. The worst one-second P99 captures a spike that the overall P99 across successful operations can obscure.

For the 80% read mix, SimpleDB completed 26,667 operations/s in the 10-second window and 15,109 in the separate 30-second window. The low of 10,794 operations in one second fell below both peers. Other workloads ran between these windows, so duration alone cannot explain the difference.

## Memory, checks and recovery limits

| Process RSS (MiB) | SimpleDB | OceanBase | TiDB |
|---|---:|---:|---:|
| Mean | 6,724 | 11,463 | 8,864 |
| Sampled peak | 11,678 | 11,605 | 10,190 |

Server process RSS was summed roughly once per second. SimpleDB includes its proxies and excludes MinIO. OceanBase covers three OBServers. TiDB includes the SQL servers, TiKV and PD. All three exclude the client. SimpleDB had the lowest mean but peaked near OceanBase. RSS can count shared pages more than once, so these numbers are unsuitable as a host memory budget.

- **Errors and retries** — All three systems completed 27 measured windows each with zero final client errors. SimpleDB recorded 9 retries for same-range transfers and 21 for cross-range transfers. All other windows and both baselines recorded zero. Counts exclude warm-up and internal database retries.
- **Result checks** — All three retained a total balance of 600,000,000 with 60,000 accounts after transfers. Global aggregation returned 50 groups covering 300,000 rows in each system. The checks did not compare every result row.
- **End snapshot** — All 39 SimpleDB Raft replicas had applied through their local commit indexes. All 36 data replicas still reported pending writes and a protected position behind their business LSN. Client throughput cannot be used as an S3 archive rate. One snapshot cannot show whether the backlog was growing.
- **Restart on the original volumes** — Three SimpleDB nodes restarted with matching row counts and sums for account balances and versions, insert group values and key-value counters. The check preserved local volumes and did not exercise recovery from S3 after total disk loss.

Equivalent durability under identical failures remains unverified. One undated TiDB store listing marks all three TiKV stores as `Down`, while a post-load record shows Region leaders on all three stores. These records cannot establish replica health throughout the timed run. Retest with the intended write mix, concurrency and recovery policy, checking tail latency and whether pending work drains after clients stop.

## Supplementary SimpleDB HTTP run

A fresh three-node cluster running the same v2.5.1 build loaded 630,000 rows over native HTTP in 5.165 seconds (121,963 rows/s). These nine windows bypass the MySQL proxy. The batch transfer sends both updates in a single `/v1/tx/batch` request.

| Workload · workers | Ops/s | P99 (ms) | Retries |
|---|---:|---:|---:|
| Insert one row · 64 | 4,736 | 173.16 | 0 |
| Insert 50 rows · 16 | 1,099 | 161.30 | 0 |
| Update by key · 64 | 10,715 | 12.01 | 0 |
| Point read · 64 | 51,175 | 6.34 | 0 |
| 80% read, 20% write · 64 | 19,687 | 20.02 | 0 |
| Same-range transfer · 32 | 2,000 | 164.32 | 21 |
| Cross-range transfer · 32 | 1,396 | 191.93 | 12 |
| Same-range batch transfer · 32 | 1,915 | 158.79 | 11 |
| Cross-range batch transfer · 32 | 3,330 | 19.41 | 33 |

All nine windows finished with zero final client errors. Account count and total balance were unchanged. Workload order, prior writes and routing differed, so the gap cannot isolate protocol overhead. In the data, `proxy-suite` names the short workload selection. The actual endpoint is identified by `target=simpledb-http` and `protocol=native-http`.
