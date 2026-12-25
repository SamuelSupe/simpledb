import { readFileSync } from 'node:fs'
import { icon, layout, repo } from './layout.mjs'

const changes = [
  ['2.5.3', 'Balanced 非阻塞增量归档回归与 2PC/持续混载尾延迟治理', '为 strict::select() 引入 O(N) 线性时间 AsyncOneRtt 感知前缀裁剪，在严格保留 BUG-C1 容灾不变量的前提下恢复 Balanced 非阻塞增量归档，封口次数降低 94%–96.5% 且 seal_timeouts 归零；同步将 complete_batchers 等待由 60ms/128 缩至 10ms/64、fence_groups 结算并发提至 64 并将 seal_notify 兜底超时调至 100ms。三节点 MySQL 28 项压测取得 24 项吞吐第一（22/27 项最低 P99），跨分片 2PC 达 3,040 QPS / 31.24ms P99（HTTP 批量 2PC 3,533 QPS / 21.61ms P99），30 秒持续混载最差单秒 P99 从 134.50ms 降至 34.22ms（三库最低）。', 'benchmark.html', '查看 v2.5.3 三节点性能对比'],
  ['2.5.2', '全栈安全加固、灾备/调度可靠性修复与查询热路径加速', '修复 13 项安全漏洞（CHECK_CACHE 跨租户隔离、触发器 invoker ∩ definer 权限求交、跨节点密钥吊销/停用即时生效、零 TSO 预鉴权防 DoS、OIDC SSRF/issuer/sub/aud 与外联无 mTLS 加固、MySQL 代理条件注释对齐、125s 16 分片防重放、默认同源 CORS 与慢查询脱敏）及 35 项严重正确性与丢数/死锁 Bug（Balanced 灾备围栏截断、fleet.current 取消与降级、快路径 Schema TOCTOU、UNSIGNED 主键分布式 Join、CoprCache 会话模式隔离）；同时带来 100x+ 查询热路径加速与 >4,200 行冗余代码精简。', 'cluster.html#part-12', '查看集群安全与可靠性更新'],
  ['2.5.1', '分区同位本地二级索引、写流水线增强与代理直连路由', '非唯一 LOCAL 二级索引与基表行同分片路由并支持 Range 精确等值单分片短路，630k 批量导入提速 37%（138.7k rows/s），二级索引与 JSON 索引点查提速 31%–51%；修复热点折叠双在途流水线并引入 FastBatchWave 多批打包、512 次零分配确定性回执放置与 2 KiB WAL 压缩；MySQL 代理新增分区 Leader 路由缓存、延迟 BEGIN 亲和路由与零回执加速。', 'cluster.html#part-12', '查看 Multi-Raft 流水线与本地索引'],
  ['2.5.0', '全链路读写、星型 Join 与代理性能优化', 'Data Raft 日志预分配循环池与刷盘感知写波合批显著提升高并发写入与持续混载能力；新增星型维度压缩字典广播下推、批量 IN 主键点查、PK 正倒序 LIMIT 直扫及 STORED JSON 生成列批量直写；Leader 租约读本地唤醒大幅降低并发点查阻塞；MySQL 代理新增紧凑二进制响应协议。', 'cluster.html#part-12', '查看 Multi-Raft 流水线与性能核账'],
  ['2.4.0', 'Studio 控制台与 SQL 诊断', '在 Studio 中绑定参数、查看执行计划并导出筛选结果。按 SQL 模板查看调用次数和延迟，用 Trace ID 关联 MySQL 代理与数据库请求。本版还修复了临时表同名冲突、事务回执和备份数值精度问题。', 'operations.html#part-6', '在 Studio 中定位慢查询'],
  ['2.3.0', 'MySQL 协议代理', '新增独立的 MySQL v10 协议代理，支持 mysql 命令行、主流驱动和预处理语句。连接到原生集群时，代理会绑定集群身份和代际。本次还修复了临时表的事务行为与 S3 备份发布检查。', 'proxy.html', '连接 MySQL 客户端'],
  ['2.2.0', '简化部署架构', '统一为单机和原生 Multi-Raft 集群两种模式。移除 etcd 依赖，节点内置路由与时间戳服务。加强日志持久化、快照安装和备份恢复检查。', 'deploy.html', '选择部署方式'],
  ['2.1.0', '原生 Multi-Raft 与分层存储', '引入原生 Raft 共识和 S3 归档，支持两种灾备策略。SST v4.1 采用 PAX 列块布局，按查询投影读取所需字段。', 'cluster.html', '了解原生集群'],
  ['2.0.0', '分区表与跨分片事务', '增加 HASH、KEY 和 RANGE 分区，支持跨分片两阶段提交、分布式聚合、全局排序和分页。', 'transactions.html', '查看分布式 SQL'],
]
const englishChanges = [
  ['2.5.3', 'AsyncOneRtt-safe non-blocking incremental DR archiving & tail-latency fixes', 'Rebuilt strict::select() into a linear-time worklist closure that trims unsettled Protocol::AsyncOneRtt prepares before selecting prefix ends, restoring non-blocking Balanced incremental archiving while preserving the BUG-C1 DR invariant (cutting sealed rounds by 94%–96.5% and reducing seal_timeouts to zero). Tuned complete_batchers (10ms/64), 64-way parallel fence_groups settlement and 100ms seal_notify waits. Three-node MySQL benchmarks now lead 24/28 throughput metrics (22/27 lowest P99), lifting cross-shard 2PC to 3,040 ops/s (31.24 ms P99; HTTP batch 2PC 3,533 ops/s / 21.61 ms P99) and cutting 30-second worst-1s P99 from 134.50 ms to 34.22 ms.', 'benchmark.html', 'Explore v2.5.3 three-node benchmarks'],
  ['2.5.2', 'Security hardening, DR & placement reliability fixes, and SQL hot-path speedups', 'Fixed 13 security vulnerabilities (cross-tenant CHECK_CACHE isolation, invoker ∩ definer trigger ceilings, immediate cross-node key revocation & tenant suspension, zero-TSO pre-auth, SSRF-hardened OIDC & redirect-free external HTTP, MySQL proxy conditional-comment alignment, 125s 16-shard replay cache, same-origin default CORS, slow-query redaction) and 35 serious bugs (Balanced DR fenced cuts, fleet.current deadlock recovery, fast-path schema TOCTOU, UNSIGNED PK BatchKeys joins, CoprCache sql_mode isolation), alongside 100x+ SQL hot-path speedups and 4,200+ lines of dead-code pruning.', 'cluster.html#part-12', 'Explore cluster hardening & reliability'],
  ['2.5.1', 'Co-located local secondary indexes, write pipeline & proxy leader routing', 'Non-unique LOCAL B-tree indexes now co-locate with their owning partition shard with single-shard LIMIT short-circuiting, lifting 630k-row bulk load by 37% (138.7k rows/s) and indexed lookups by 31%–51%. Restored dual-inflight hot-key folding, added FastBatchWave packing, zero-alloc deterministic receipt placement, 2 KiB WAL compression, in-place interactive UPDATE patching, and MySQL proxy partition-leader routing with lazy BEGIN affinity.', 'cluster.html#part-12', 'Explore Multi-Raft pipeline & local indexes'],
  ['2.5.0', 'End-to-end OLTP, star-join and proxy performance', 'Data Raft WAL recycle prefill and sync-aligned wave batching accelerate concurrent writes and sustained mixed workloads. Star-schema dictionary broadcast pushdown, batched IN lookups, unified ordered LIMIT scans and STORED JSON batch inserts speed up OLAP and bulk loads, while leader-lease apply-wait and compact binary proxy framing cut read latency.', 'cluster.html#part-12', 'Explore Multi-Raft pipeline tuning'],
  ['2.4.0', 'Studio console and SQL diagnostics', 'Bind parameters, inspect plans and export filtered results in Studio. Compare latency by SQL template and follow a trace from the MySQL proxy to the database. This release also fixes temporary table shadowing, transaction receipts and numeric precision in backups.', 'operations.html#part-6', 'Investigate slow queries in Studio'],
  ['2.3.0', 'MySQL protocol proxy', 'Connect the mysql CLI and common drivers through a standalone MySQL v10 proxy with prepared statement support. Each native connection binds to its cluster identity and generation. This release also fixes temporary table transactions and S3 backup publication checks.', 'proxy.html', 'Connect a MySQL client'],
  ['2.2.0', 'Simpler deployment', 'Choose a single node or a native Multi-Raft cluster. Nodes now handle routing and timestamp allocation without etcd. This release strengthens log persistence, snapshot installation and recovery checks.', 'deploy.html', 'Choose a deployment model'],
  ['2.1.0', 'Native Multi-Raft and tiered storage', 'Native Raft replication and S3 archives support two disaster recovery policies. SST v4.1 uses PAX blocks to read only the columns a query needs.', 'cluster.html', 'Explore native clusters'],
  ['2.0.0', 'Partitions and cross-shard transactions', 'Partition tables by HASH, KEY or RANGE. Commit across shards in two phases and run distributed aggregations with global ordering and pagination.', 'transactions.html', 'Explore distributed SQL'],
]
export function changelog(en) {
  const history = readFileSync('../CHANGELOG.md', 'utf8')
  const dates = new Map([...history.matchAll(/^## \[([\d.]+)\] - ([\d-]+)/gm)].map(m => [m[1],m[2]]))
  const title = en ? 'Changelog' : '更新日志'
  return layout(en, 'changelog.html', title + ' · SimpleDB', en ? 'Discover changes in SimpleDB and the guides for each release.' : '查看 SimpleDB 版本变化与对应的使用指南。', `
    <main class="wrap changes">
      <div class="page-heading">
        <div><h1>${title}</h1><p>${en ? 'Highlights by source version. See GitHub Releases for published builds.' : '按源码版本整理，已发布版本以 GitHub Releases 为准。'}</p></div>
        <a class="button" href="${repo}/releases/latest">${icon('github',20)} ${en ? 'Latest release' : '最新正式版'} ${icon('external',15)}</a>
      </div>
      ${(en ? englishChanges : changes).map(([version, title, text, target, link]) => `<section class="change">
        <div><strong><a href="${repo}/releases/tag/v${version}">v${version}</a></strong><time>${dates.get(version)}</time></div>
        <div><h2>${title}</h2><p>${text}</p><a class="more" href="docs/${target}">${link} ${icon('arrow')}</a></div>
      </section>`).join('')}
      <a class="more" href="${repo}/blob/main/CHANGELOG.md">${en ? 'Full changelog' : '完整更新记录'} ${icon('external')}</a>
    </main>`)
}
