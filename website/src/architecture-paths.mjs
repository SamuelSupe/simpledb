import { icon } from './layout.mjs'

const cluster = [
  ['跨组转账 · 两阶段提交', 'cluster.html#part-7', [
    ['确定参与组', '假设扣款账户在 ls-1，收款账户在 ls-2。入口节点的 TxnRouter 固定写集、参与组和主组。主组是事务的决定方，可以与 Meta Leader 位于不同节点。'],
    ['预写并加锁', '两个数据组各自检查版本冲突，用各自的 Raft 日志持久化预写、锁和重做数据。普通两阶段提交要等参与组完成准备，才能进入提交阶段。'],
    ['记录决定并完成提交', '主组核对参与集合与写集摘要，记录提交或回滚决定。其余组据此处理预写并解锁。Balanced 下，符合条件的小事务可走异步提交，在所有组持久化预写并通过时间戳等校验后，由后台完成收尾。'],
  ]],
  ['单组写入 · 本地索引与批处理', 'cluster.html#part-12', [
    ['定位行和索引', '非唯一 LOCAL B-tree 索引根据索引键末尾的主键定位，与基表行落在同一个分区。全局索引或其他行仍可能引入额外参与组。'],
    ['在同组提交', '整个写集只涉及一个日志流时，写入与结果可在同一条 Raft 日志中应用。刷盘繁忙时，同组的批量插入可以合并为 FastBatchWave。'],
    ['核对结果', '如果 HTTP 写入返回结果未知且带有事务回执，保留原事务 ID，用 GET /v1/tx/status/{tx_id} 查证。一次 not_found 不能证明回滚。'],
  ]],
  ['快照读取 · 租约与 ReadIndex', 'cluster.html#part-9', [
    ['固定读视图', '入口按集群 UUID 和代际校验请求，固定目录版本和读时间戳，再裁剪分区。历史查询按当时的分区定义路由。'],
    ['取得读屏障', 'Leader 持有有效多数派租约时，点查可等待本地应用追平提交位置。需要重新确认多数派时走 ReadIndex，避免读到过期结果。'],
    ['汇总各分区结果', '追平读屏障的本地副本可以执行读取。远端分片使用相同的快照，入口合并结果，流式传输结束后释放快照。'],
  ]],
  ['原盘重启与整簇恢复', 'cluster.html#part-13', [
    ['区分重启与重建', '节点保留原卷时，用原身份从检查点和日志重启。全新集群首次放流前，各组的三个初始投票者都要完成初始化，并通过首个 S3 恢复点校验。'],
    ['确认恢复边界', '用 native-status 比较可见位置 visible_lsn 与受保护位置 protected_lsn。Balanced 下，若整个集群的卷都丢失，最后一段已确认写入可能尚未归档。'],
    ['按清单恢复', '先隔离旧集群。从 S3 的 HEAD 找到已发布清单，校验基线并重放后续增量。重建集群时递增代际，客户端重新发现身份并建立连接。'],
  ]],
]

const englishCluster = [
  ['Cross-group transfer · two-phase commit', 'cluster.html#part-7', [
    ['Identify the participants', 'Suppose the debit is in ls-1 and the credit is in ls-2. TxnRouter fixes the write set, participants and primary group. The primary owns the decision and can be on a different node from the Meta leader.'],
    ['Prewrite and lock', 'Each data group checks for version conflicts and persists prewrites, locks and redo data in its own Raft log. In ordinary two-phase commit, all participants must prepare before the commit phase.'],
    ['Record and apply the decision', 'The primary verifies the participants and write-set digest, then records commit or rollback. Other groups apply the decision and release locks. Eligible small transactions in Balanced mode can use async commit. After all groups persist prewrites and timestamp and other checks pass, finalization can run in the background.'],
  ]],
  ['Single-group writes · indexes and batching', 'cluster.html#part-12', [
    ['Locate the row and its indexes', 'A non-unique LOCAL B-tree index uses the primary key at the end of its key to follow the base row to its partition. Global indexes or other rows can bring in more groups.'],
    ['Commit within the group', 'When the entire write set maps to one log stream, a single Raft entry can apply the write and its result. During a disk sync, the group can pack batches of inserts into one FastBatchWave.'],
    ['Reconcile uncertain outcomes', 'If an HTTP write returns an unknown outcome with a receipt, keep the original transaction ID and check GET /v1/tx/status/{tx_id}. A single not_found response does not prove rollback.'],
  ]],
  ['Snapshot reads · leases and ReadIndex', 'cluster.html#part-9', [
    ['Pin the read view', 'The entry node checks the cluster UUID and generation, pins a catalog version and read timestamp, then prunes partitions. Historical reads use the partition map for that time.'],
    ['Establish a read barrier', 'With a valid quorum lease, a point read on the leader can wait for local apply to catch up to the committed index. ReadIndex obtains a fresh quorum confirmation when needed.'],
    ['Merge results', 'A local replica that has reached the barrier can serve the read. Remote shards use the same snapshot. The entry node merges results and releases the snapshot when streaming finishes.'],
  ]],
  ['Restart from disk or restore a cluster', 'cluster.html#part-13', [
    ['Choose the recovery path', 'An intact node restarts with its existing identity, checkpoints and logs. On first bootstrap, all three initial voters in each group must initialize and the first S3 recovery point must verify before serving traffic.'],
    ['Check the recovery boundary', 'Compare visible_lsn and protected_lsn in native-status. If all volumes are lost in Balanced mode, recent acknowledged writes may fall outside the last published archive.'],
    ['Restore from the published manifest', 'Fence the old cluster first. Follow HEAD in S3 to the manifest, verify the baseline and replay subsequent deltas. Rebuild under a new generation. Clients must rediscover the identity and reconnect.'],
  ]],
]

const single = [
  ['事务写入与组提交', 'deploy.html#part-1', [
    ['收集变更', '执行 SQL 时先把基表行和索引的更新放入事务。提交前检查冲突，失败时返回错误。'],
    ['分配日志序号', '提交队列可合并多笔事务，批内每笔事务都有自己的 LSN。引擎更新内存表，并将对应日志交给持久化任务。'],
    ['确认写入', '使用持久化后端时，Sync 等待 WAL 持久化水位覆盖该笔事务。Async 在持久化完成前就可能返回，进程异常退出时可能丢失尾部写入。'],
  ]],
  ['快照点查与范围扫描', 'transactions.html', [
    ['选择版本', '点查先检查本事务的更新或删除，再按快照读取活跃和已冻结的内存表。'],
    ['缩小磁盘读取范围', '需要查询 SST 时，点查使用布隆过滤器跳过不含目标键的文件。范围扫描可按块统计信息跳过无关数据。'],
    ['合并可见结果', '扫描合并各层的有序记录，按快照排除较新版本和已删除的行，再返回满足条件的数据。'],
  ]],
  ['刷表、重启与时间点恢复', 'backup.html#part-2', [
    ['冻结内存表', '达到阈值后，新的写入切换到活跃内存表。后台把冻结的数据刷成 SST，在 Manifest 中记录文件集合和刷表位置。'],
    ['从原存储重启', '读取 Manifest 并打开已有 SST，重放刷表位置之后的 WAL，恢复尚未写入 SST 的变更。'],
    ['恢复到历史位置', '如需回到指定 LSN 或时间，离线运行 simpledb pitr，写入全新的目标目录或对象前缀，保留原始数据。'],
  ]],
]

const englishSingle = [
  ['Transaction writes and group commit', 'deploy.html#part-1', [
    ['Collect changes', 'SQL execution stages row and index updates in the transaction. A failed conflict check returns an error before commit.'],
    ['Assign log sequence numbers', 'The commit queue can batch several transactions while preserving an individual LSN for each. The engine updates the memtable and sends the corresponding log to the persistence task.'],
    ['Acknowledge the write', 'On persistent storage, Sync waits for the durable WAL position to cover the transaction. Async can return earlier, so a crash can lose recent writes.'],
  ]],
  ['Point reads and range scans', 'transactions.html', [
    ['Select a version', 'Point reads check the transaction’s own updates or deletes first, then consult active and frozen memtables at the snapshot.'],
    ['Limit storage reads', 'For SST point lookups, Bloom filters can rule out files that lack the key. Range scans can use block statistics to skip irrelevant data.'],
    ['Merge visible results', 'Scans merge sorted records across levels, excluding deleted rows and versions newer than the snapshot before returning matches.'],
  ]],
  ['Flush, restart and point-in-time recovery', 'backup.html#part-2', [
    ['Freeze a memtable', 'Once a memtable reaches its limit, new writes switch to an active memtable. A background flush writes SST files and records the file set and flush position in the manifest.'],
    ['Restart from the same storage', 'The engine reads the manifest, opens existing SST files and replays WAL records beyond the flush position to recover changes still missing from those files.'],
    ['Recover an earlier version', 'Run simpledb pitr offline with a target LSN or time. Restore to a new directory or object prefix to preserve the original data.'],
  ]],
]

export function requestPaths(multi, en) {
  const paths = multi ? (en ? englishCluster : cluster) : (en ? englishSingle : single)
  return `<div class="flow">
    <h2>${en ? 'Read, write and recovery paths' : '读写与恢复路径'}</h2>
    <div>${paths.map(([label, doc, steps], i) => `
      <details${i ? '' : ' open'}>
        <summary>${label} ${icon('down', 18)}</summary>
        <ol>${steps.map(([heading, body]) => `<li><h3>${heading}</h3><p>${body}</p></li>`).join('')}</ol>
        <a class="more" href="docs/${doc}">${en ? 'Read the related guide' : '查看相关文档'} ${icon('arrow')}</a>
      </details>`).join('')}</div>
  </div>`
}
