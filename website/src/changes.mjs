import { readFileSync } from 'node:fs'
import { icon, layout, repo } from './layout.mjs'

const changes = [
  ['2.3.0', 'MySQL 协议代理', '新增独立的 MySQL v10 协议代理，支持 mysql 命令行、主流驱动和预处理语句。连接到原生集群时，代理会绑定集群身份和代际。本次还修复了临时表的事务行为与 S3 备份发布检查。', 'proxy', '连接 MySQL 客户端'],
  ['2.2.0', '简化部署架构', '统一为单机和原生 Multi-Raft 集群两种模式。移除 etcd 依赖，节点内置路由与时间戳服务。加强日志持久化、快照安装和备份恢复检查。', 'deploy', '选择部署方式'],
  ['2.1.0', '原生 Multi-Raft 与分层存储', '引入原生 Raft 共识和 S3 归档，支持两种灾备策略。SST v4.1 采用 PAX 列块布局，按查询投影读取所需字段。', 'cluster', '了解原生集群'],
  ['2.0.0', '分区表与跨分片事务', '增加 HASH、KEY 和 RANGE 分区，支持跨分片两阶段提交、分布式聚合、全局排序和分页。', 'transactions', '查看分布式 SQL'],
]
const englishChanges = [
  ['2.3.0', 'MySQL protocol proxy', 'Connect the mysql CLI and common drivers through a standalone MySQL v10 proxy with prepared statement support. Each native connection binds to its cluster identity and generation. This release also fixes temporary table transactions and S3 backup publication checks.', 'proxy', 'Connect a MySQL client'],
  ['2.2.0', 'Simpler deployment', 'Choose a single node or a native Multi-Raft cluster. Nodes now handle routing and timestamp allocation without etcd. This release strengthens log persistence, snapshot installation and recovery checks.', 'deploy', 'Choose a deployment model'],
  ['2.1.0', 'Native Multi-Raft and tiered storage', 'Native Raft replication and S3 archives support two disaster recovery policies. SST v4.1 uses PAX blocks to read only the columns a query needs.', 'cluster', 'Explore native clusters'],
  ['2.0.0', 'Partitions and cross-shard transactions', 'Partition tables by HASH, KEY or RANGE. Commit across shards in two phases and run distributed aggregations with global ordering and pagination.', 'transactions', 'Explore distributed SQL'],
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
      ${(en ? englishChanges : changes).map(([version, title, text, slug, link]) => `<section class="change">
        <div><strong>v${version}</strong><time>${dates.get(version)}</time></div>
        <div><h2>${title}</h2><p>${text}</p><a class="more" href="docs/${slug}.html">${link} ${icon('arrow')}</a></div>
      </section>`).join('')}
      <a class="more" href="${repo}/blob/main/CHANGELOG.md">${en ? 'Full changelog' : '完整更新记录'} ${icon('external')}</a>
    </main>`)
}
