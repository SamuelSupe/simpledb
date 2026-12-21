import { icon, layout } from './layout.mjs'
import { requestPaths } from './architecture-paths.mjs'
import { artwork } from './architecture-graphics.mjs'
import { walkthrough } from './architecture-scenes.mjs'

const cluster = {
  title: '原生 Multi-Raft 集群',
  description: '每列代表一个节点。Meta 是元数据组，ls-0 至 ls-2 是三个数据组。每组在三个节点上各有一个投票副本，独立选举 Leader。',
  points: [
    ['从任一节点进入', 'SDK、CLI 和 Studio 直接访问 HTTP API。独立的 MySQL 代理通过 /v1/topology/routes 缓存路由，能定位到单个分区时可直达其 Leader。交互事务固定在发起节点。'],
    ['从分区键找到数据组', 'Meta Raft 保存目录、分片位置和时间戳窗口。SQL 引擎按 HASH、KEY 或 RANGE 裁剪分区，再由路由器找到对应的日志流（LS）。多个分区可以共用一个 Data Raft 组。'],
    ['在组内复制', '以 ls-1 为例，节点 02 向 01 和 03 复制日志。三票中至少两票持久化后，Leader 才能提交当前任期的日志。各节点分别同步 Meta 和 Data 日志，已提交的命令再应用到状态机。'],
    ['区分写入确认与灾备', 'Balanced 在满足事务协议的多数派持久化条件后可返回，异步归档到 S3。Strict 还要等待 S3 恢复清单覆盖该事务，相关组安装证明后才对外发布。'],
  ],
  caption: '示例中 SQL 端口接收客户端请求，Peer 端口用于节点间通信。箭头表示 ls-1 的日志复制方向，Leader 可变更。',
  link: '阅读集群指南', doc: 'cluster',
}

const single = {
  title: '单机模式',
  description: '一个进程负责 SQL、事务和存储。standalone 默认监听 127.0.0.1:8000，primary 默认使用 8080 端口，并支持完整的部署配置。',
  points: [
    ['共享一个 SQL 入口', 'Studio 与 HTTP API 共用服务端口。MySQL 客户端可通过独立代理接入。服务端按租户和数据库解析表结构，校验权限，再根据统计信息选择索引和连接方式。'],
    ['读写同一份事务视图', '多版本并发控制（MVCC）按隔离级别确定快照。事务能读到自己的修改。提交时，基表与索引变更一起接受冲突检查。'],
    ['同步提交等待 WAL', '组提交为事务分配日志序号（LSN）。默认的 Sync 等待预写日志（WAL）持久化到对应位置，Async 可能更早返回。内存表刷成 SST 文件和后台压实均可稍后完成。'],
    ['选择持久化后端', '本地目录需支持文件与目录同步。对象存储支持 S3、GCS、Azure Blob、OSS 和 R2。memory:// 仅保留进程内数据，重启后无法恢复。'],
  ],
  caption: '图中为持久化部署。WAL 和内存表是组提交的两条路径。',
  link: '阅读部署指南', doc: 'deploy',
}

const englishCluster = {
  ...cluster,
  title: 'Multi-Raft cluster',
  description: 'Each column is a node. Meta is the metadata group and ls-0 through ls-2 are data groups. Each group has one voter on each node and elects its own leader.',
  points: [
    ['Connect to any node', 'SDKs, the CLI and Studio use HTTP directly. The separate MySQL proxy caches /v1/topology/routes and can send eligible single-partition requests to the leader. Interactive transactions stay on their initiating node.'],
    ['Map a key to a data group', 'Meta Raft tracks the catalog, shard placement and timestamp windows. SQL prunes HASH, KEY or RANGE partitions. The router maps each remaining partition to a log stream (LS). Several partitions can share a Data Raft group.'],
    ['Replicate within each group', 'For ls-1, node 02 replicates to 01 and 03. The leader needs durable copies on two of three voters to commit a current-term entry. Each node syncs metadata and data logs separately, then applies committed entries.'],
    ['Decide when to acknowledge', 'Balanced can acknowledge once the transaction protocol meets its quorum durability requirements. S3 archiving follows asynchronously. Strict also requires the S3 recovery manifest to cover the transaction and the groups to install that proof before publication.'],
  ],
  caption: 'SQL ports serve clients. Peer ports carry traffic between nodes. Arrows show log replication for ls-1. Leaders can change.',
  link: 'Read the cluster guide',
}

const englishSingle = {
  ...single,
  title: 'Single node',
  description: 'One process handles SQL, transactions and storage. By default, standalone listens on 127.0.0.1:8000. The primary command uses port 8080 and supports the full deployment configuration.',
  points: [
    ['Share one SQL endpoint', 'Studio and the HTTP API share a port. MySQL clients can use a separate proxy. The server resolves the tenant and database, checks permissions and uses statistics to choose indexes and join strategies.'],
    ['Read a consistent version', 'Multi-version concurrency control (MVCC) selects a snapshot according to the isolation level. Transactions see their own changes. Row and index updates go through conflict checks together.'],
    ['Wait for the write-ahead log', 'Group commit assigns log sequence numbers (LSNs). Sync, the default, waits for the WAL to reach the durable position for that commit. Async may return earlier. Flushing to SST files and compacting them happen in the background.'],
    ['Choose a storage backend', 'Local directories must support file and directory sync. Object storage options include S3, GCS, Azure Blob, OSS and R2. Data in memory:// disappears on restart.'],
  ],
  caption: 'Persistent deployment. Group commit feeds both the WAL and the memtable.',
  link: 'Read the deployment guide',
}

// Keep the topology in the document so labels reflow and the replica matrix has row and column headers.
function replicas(en) {
  const nodes = [1, 2, 3]
  const groups = [['Meta', 1], ['ls-0', 1], ['ls-1', 2], ['ls-2', 3]]
  return `<table class="replicas" aria-label="${en ? 'Example group membership and ports' : '示例组成员与端口'}">
    <thead><tr><th scope="col">${en ? 'Node' : '节点'}</th>${nodes.map(n => `<th scope="col">Node 0${n}</th>`).join('')}</tr></thead>
    <tbody>
      ${[['SQL', 19000], ['Peer', 19100]].map(([label, base]) => `<tr><th scope="row">${label}</th>${nodes.map(n => `<td>:${base + n}</td>`).join('')}</tr>`).join('')}
    </tbody>
    <tbody>
      ${groups.map(([name, leader]) => `<tr><th scope="row">${name}</th>${nodes.map(n => {
        const role = n === leader ? 'Leader' : 'Follower'
        const replicate = name === 'ls-1' && n === leader
        return `<td><span class="${role.toLowerCase()}${replicate ? ' replicate' : ''}">${role}</span></td>`
      }).join('')}</tr>`).join('')}
    </tbody>
    <tfoot><tr><th scope="row">${en ? 'Disk' : '私有卷'}</th>${nodes.map(() => '<td>WAL · SST <span>cache</span></td>').join('')}</tr></tfoot>
  </table>`
}

const fork = `<svg class="fork" viewBox="0 0 400 28" preserveAspectRatio="none" aria-hidden="true">
  <path d="M100 0V8Q100 14 106 14H294Q300 14 300 8V0M200 14V28"/>
</svg>`

function diagram(mode, en) {
  const multi = mode.doc === 'cluster'
  return `<figure class="diagram">
    <div class="branches">
      <div>SDK · CLI · Studio<small>HTTP(S) · /v1/query</small></div>
      <div>MySQL · JDBC<small>v10 → Proxy → HTTP(S)</small></div>
    </div>
    ${fork}
    <div class="engine">
      <strong>${icon('layers', 18)} ${multi ? 'simpledb server × 3' : 'simpledb standalone / primary'}</strong>
      <div>SQL · ${multi ? 'Router · TxnRouter' : 'CBO · MVCC'}<small>${multi
        ? (en ? 'Writes · partition → log stream → leader' : '写入路由 · 分区 → 日志流 LS → 目标组 Leader')
        : (en ? 'Plan → execute → check write conflicts' : '生成计划 → 执行 → 写冲突检查')}</small></div>
      ${multi ? replicas(en) : `<div class="commit">${en ? 'Group commit' : '组提交'} · LSN</div>
        ${fork}
        <div class="branches">
          <div>WAL<small>${en ? 'Sync waits for durability' : 'Sync 等待持久化'}</small></div>
          <div>MemTable<small>${en ? 'Flush → SST → compact' : '冻结 → 刷 SST → 压实'}</small></div>
        </div>`}
    </div>
    <div class="storage">${multi ? (en ? 'S3 · SST objects and recovery data' : 'S3 · SST 对象与灾备数据') : (en ? 'Local files or object storage' : '本地文件或对象存储')}
      <small>${multi ? (en ? 'HEAD → manifest → baseline + deltas' : 'HEAD → 恢复清单 → 基线 + 增量') : 'WAL · SST · Manifest'}</small>
    </div>
    <figcaption>${mode.caption}</figcaption>
  </figure>`
}

export function architecture(en) {
  const modes = en ? [englishCluster, englishSingle] : [cluster, single]
  const title = en ? 'Architecture' : '架构说明'
  const intro = en ? 'Follow a query from the SQL endpoint to storage and recovery.' : '从 SQL 入口追踪一次请求，了解数据如何复制、提交与恢复。'
  return layout(en, 'architecture.html', title + ' · SimpleDB', intro, `
  <main class="wrap architecture" data-switch>
    ${artwork}
    <div class="page-heading">
      <div><h1>${title}</h1><p>${intro}</p></div>
      <div class="modes">${modes.map((mode, i) => `<button data-choice aria-pressed="${i === 0}">${mode.title}</button>`).join('')}</div>
    </div>
    ${modes.map((mode, i) => `<section data-panel ${i ? 'hidden' : ''}>
      ${walkthrough(i === 0, en)}
      <div class="overview" id="${i ? 'single' : 'cluster'}-topology">
        ${diagram(mode, en)}
        <div class="explain">
          <h2>${mode.title}</h2><p>${mode.description}</p>
          ${mode.points.map(([heading, body]) => `<h3>${heading}</h3><p>${body}</p>`).join('')}
          <a class="more" href="docs/${mode.doc}.html">${mode.link} ${icon('arrow')}</a>
        </div>
      </div>
      ${requestPaths(mode.doc === 'cluster', en)}
    </section>`).join('')}
  </main>`)
}
