import { icon, layout } from './layout.mjs'

const cluster = {
  title: '原生 Multi-Raft 集群',
  description: '适合需要水平扩展或容忍单个节点故障的服务。图中展示三个节点的初始部署，每个 Raft 组各有三名投票成员。',
  nodes: ['01', '02', '03'],
  roles: ['SQL · 2PC', 'Meta Raft', 'Data Raft'],
  storage: 'S3 恢复基线与增量归档',
  points: [
    ['任意节点接入', '每个节点都运行 simpledb server，负责 SQL 解析、分区裁剪和请求路由。MySQL 客户端可以通过独立代理接入。'],
    ['元数据与数据分组复制', 'Meta Raft 管理目录、分片位置和时间戳窗口。各 Data Raft 组独立选举 Leader，在节点私有卷上持久化日志。'],
    ['按需选择灾备策略', 'balanced 模式异步归档到 S3。strict 模式会等待恢复证明，再对外确认受保护的写入。'],
  ],
  flow: '一次跨分片写入',
  steps: [
    ['定位分片', 'SQL 引擎读取表定义，根据 HASH、KEY 或 RANGE 分区规则，将写入分配给对应的数据组。'],
    ['预写与加锁', '事务协调器确定参与本次写入的所有数据组。各组检查版本冲突，通过自己的 Raft 日志持久化预写数据和锁。'],
    ['提交并查证', '主分片核对参与组和写入内容，持久化事务决定，其他分片据此完成提交或回滚。若连接在确认前中断，客户端可用原事务 ID 查询结果。'],
  ],
  doc: 'cluster', link: '阅读集群指南',
}

const single = {
  title: '单机模式',
  description: '适合本地开发、功能验证和单机负载。一个进程就能完成查询、事务处理和数据持久化。',
  nodes: ['01'],
  roles: ['SQL · CBO', 'MVCC 事务', 'LSM 存储引擎'],
  storage: '内存 / 本地文件 / 对象存储',
  points: [
    ['启动一个进程', '用 simpledb standalone 快速启动本地服务，或用 simpledb primary 加载完整配置。Studio 和 HTTP API 共用服务端口。'],
    ['在本地执行事务', 'SQL 优化器根据统计信息选择索引和连接方式。事务管理器通过 MVCC 维护不同时间点的数据视图。'],
    ['选择存储后端', '内存模式适合临时验证，重启后数据会丢失。需要持久化时可使用本地目录、S3、GCS、Azure Blob、OSS 或 R2。'],
  ],
  flow: '一次单机写入',
  steps: [
    ['解析与执行', '服务根据租户和数据库确定表结构，解析 SQL，校验权限和约束，再把行与索引的改动放入事务。'],
    ['提交事务', '事务通过冲突检查后进入组提交队列。多笔事务可以合并写入 WAL，同步写入等待对应的持久化水位。'],
    ['刷表与合并', '内存表达到阈值后冻结并刷成 SST 文件。后台压实任务合并不同层级的数据，读取时用布隆过滤器和块统计信息缩小扫描范围。'],
  ],
  doc: 'deploy', link: '阅读部署指南',
}

const englishCluster = {
  ...cluster,
  title: 'Multi-Raft cluster',
  description: 'Use a cluster to scale horizontally or tolerate a node failure. In this three-node deployment, every Raft group has three voting members.',
  storage: 'S3 baselines and incremental archives',
  points: [
    ['Connect to any node', 'Every node runs simpledb server. It parses SQL, prunes partitions and routes requests. MySQL clients can connect through a separate proxy.'],
    ['Replicate metadata and data separately', 'Meta Raft manages the catalog, shard placement and timestamp windows. Each Data Raft group elects its own leader and stores logs on private node volumes.'],
    ['Choose a recovery policy', 'Balanced mode archives changes to S3 asynchronously. Strict mode waits for proof of recovery before acknowledging protected writes.'],
  ],
  flow: 'A cross-shard write',
  steps: [
    ['Locate the shards', 'The SQL engine reads the table definition and uses its HASH, KEY or RANGE partitioning rule to identify the data groups that own the rows.'],
    ['Prewrite and lock', 'The coordinator fixes the set of participating groups. Each group checks for conflicting versions, then persists pending changes and locks in its Raft log.'],
    ['Commit and reconcile', 'The primary verifies the participants and write set, then records the outcome. Other shards apply that decision. If the connection drops before confirmation, use the original transaction ID to check the result.'],
  ],
  link: 'Read the cluster guide',
}

const englishSingle = {
  ...single,
  title: 'Single node',
  description: 'Use a single node for local development, testing or a workload that fits on one server. One process handles queries, transactions and storage.',
  roles: ['SQL · CBO', 'MVCC transactions', 'LSM storage'],
  storage: 'Memory, local files or object storage',
  points: [
    ['Start one process', 'Run simpledb standalone for local use or simpledb primary to load a full configuration. Studio and the HTTP API share a port.'],
    ['Execute transactions locally', 'The SQL optimizer uses statistics to choose indexes and join strategies. MVCC gives each transaction a consistent view of the data.'],
    ['Select a storage backend', 'Memory storage loses data on restart. For persistence, choose a local directory, S3, GCS, Azure Blob, OSS or R2.'],
  ],
  flow: 'A single-node write',
  steps: [
    ['Parse and execute', 'The server resolves the schema for the tenant and database, parses the SQL and checks permissions and constraints. Row and index updates enter the same transaction.'],
    ['Commit the transaction', 'After conflict checks, the transaction enters the group commit queue. A single WAL write can cover several transactions. Synchronous commits wait for the durable watermark.'],
    ['Flush and compact', 'When the memtable reaches its limit, the engine freezes it and writes SST files. Background compaction merges levels. Bloom filters and block statistics reduce the amount of data read.'],
  ],
  link: 'Read the deployment guide',
}

function diagram(mode, en) {
  const multi = mode.nodes.length > 1
  const lines = `<svg class="wires" preserveAspectRatio="none" viewBox="0 0 600 48" aria-hidden="true">
    <path d="M300 0V48${multi ? 'M100 48V26Q100 19 107 19H493Q500 19 500 26V48' : ''}"/>
    <circle cx="300" cy="19" r="4"/>
  </svg>`
  return `<div class="diagram ${multi ? '' : 'single'}" role="img" aria-label="${mode.title}${en ? ' topology' : '拓扑图'}">
    <div class="endpoint">${en ? 'App' : '应用'} · SDK · CLI</div>${lines}
    <div class="servers">${mode.nodes.map(n => `<div class="server">
      <strong>${icon('layers',19)} Node ${n}</strong>
      ${mode.roles.map(role => `<span>${role}</span>`).join('')}
    </div>`).join('')}</div>
    ${lines}<div class="endpoint">${mode.storage}</div>
  </div>`
}

export function architecture(en) {
  const modes = en ? [englishCluster, englishSingle] : [cluster, single]
  const title = en ? 'Architecture' : '架构说明'
  return layout(en, 'architecture.html', title + ' · SimpleDB', en ? 'Compare single-node and Multi-Raft deployments and follow a write from SQL to durable storage.' : '比较原生 Multi-Raft 集群和单机模式，了解从 SQL 接入到持久化的完整写入路径。', `
  <main class="wrap architecture" data-switch>
    <div class="page-heading">
      <div><h1>${title}</h1><p>${en ? 'One binary supports two deployment models.' : '一个二进制文件，两种部署方式。'}</p></div>
      <div class="modes">${modes.map((mode, i) => `<button data-choice aria-pressed="${i === 0}">${mode.title}</button>`).join('')}</div>
    </div>
    ${modes.map((mode, i) => `<section data-panel ${i ? 'hidden' : ''}>
      <div class="overview">
        ${diagram(mode, en)}
        <div class="explain">
          <h2>${mode.title}</h2><p>${mode.description}</p>
          ${mode.points.map(([heading, body]) => `<h3>${heading}</h3><p>${body}</p>`).join('')}
        </div>
      </div>
      <div class="flow">
        <h2>${mode.flow}</h2>
        <div>
          <ol>${mode.steps.map(([heading, body]) => `<li><h3>${heading}</h3><p>${body}</p></li>`).join('')}</ol>
          <a class="more" href="docs/${mode.doc}.html">${mode.link} ${icon('arrow')}</a>
        </div>
      </div>
    </section>`).join('')}
  </main>`)
}
