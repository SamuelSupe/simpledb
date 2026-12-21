// Each scene pairs five diagram highlights with the five steps beside it.
import { sceneGraphic } from './architecture-graphics.mjs'
import { icon } from './layout.mjs'

const cluster = [
  {
    id: 'raft', protocol: 'Balanced · 1PC',
    tab: ['单组写入', 'Raft write'],
    title: ['一次写入何时返回成功？', 'When is a write acknowledged?'],
    steps: [
      ['接收写入', '客户端通过 HTTP 提交一条更新。', 'Receive the update', 'The client submits an update over HTTP.'],
      ['定位 Leader', '写集只涉及 ls-1，入口将请求路由到节点 02。', 'Route to the leader', 'All changes belong to ls-1, led by node 02.'],
      ['复制日志', '节点 02 向 01 和 03 并行发送日志。', 'Replicate the log', 'Node 02 sends the entry to 01 and 03 in parallel.'],
      ['多数派落盘', '本例中 02 和 01 已持久化当前任期的日志，达到 2/3。', 'Reach quorum', 'Nodes 02 and 01 persist the current-term entry, giving two durable copies out of three.'],
      ['提交、应用并响应', 'Leader 提交并应用成功后，经入口返回结果。Balanced 无需等待后台 S3 归档。', 'Commit, apply and reply', 'Once the leader commits and applies the update, the entry node replies. S3 archiving runs independently.'],
    ],
  },
  {
    id: 'transfer', protocol: 'Balanced · 2PC',
    tab: ['跨组转账', '2PC transfer'],
    title: ['两个组如何完成一笔转账？', 'How do two groups transfer funds?'],
    steps: [
      ['确定参与组', '扣款在 ls-1，入账在 ls-2。本例选 ls-1 为事务主组。', 'Identify both groups', 'Debit ls-1 and credit ls-2. In this example, ls-1 is the primary group.'],
      ['并行预写', '两个组各自检查冲突，记录预写数据和锁。', 'Prewrite in parallel', 'Each group checks for conflicts and records its prewrites and locks.'],
      ['等待两组就绪', '每组都需各自取得多数派。准备完成后，转账仍未提交。', 'Wait for both groups', 'Each needs its own quorum. The transfer is prepared but still uncommitted.'],
      ['主组记录决定', '校验通过后，ls-1 通过本组 Raft 持久化提交决定。', 'Record the decision', 'After validation, ls-1 persists the commit decision through its own Raft group.'],
      ['完成入账', 'ls-2 按同一决定提交并释放锁，保证扣款和入账结果一致。', 'Apply the same decision', 'The second group commits and releases its locks. Both sides share one outcome.'],
    ],
  },
]

const single = [
  {
    id: 'commit', protocol: 'Sync · WAL',
    tab: ['同步提交', 'Sync write'],
    title: ['提交要等到数据刷成 SST 吗？', 'Must a commit wait for an SST?'],
    steps: [
      ['执行更新', 'SQL 引擎将基表和索引的变更放入事务。', 'Execute the update', 'SQL stages row and index changes in the transaction.'],
      ['组提交', '检查写冲突，合并多笔提交，为每笔事务分配独立的 LSN。', 'Batch commits', 'Check for conflicts and assign a distinct log sequence number to each transaction in the batch.'],
      ['写入日志和内存表', '引擎把日志交给持久化任务，同时在内存表中保留新版本。', 'Log and buffer changes', 'The engine sends records to the WAL writer and stores new versions in the memtable.'],
      ['等待 WAL 持久化', '持久化位置覆盖本事务的 LSN 后，Sync 可以返回成功。', 'Acknowledge the write', 'Sync can reply once the durable WAL position covers the transaction’s LSN.'],
      ['后台刷表', '冻结的内存表随后可写成 SST。提交无需等待这一步。', 'Flush in the background', 'A frozen memtable can be written to an SST later. The commit does not wait for this flush.'],
    ],
  },
  {
    id: 'snapshot', protocol: 'MVCC · SELECT',
    tab: ['快照点查', 'Snapshot read'],
    title: ['同一行有多个版本，读哪一个？', 'Which row version is visible?'],
    steps: [
      ['固定快照', '示例查询按主键读取一行，快照时间戳为 42。', 'Pin a snapshot', 'A point lookup reads one row at snapshot timestamp 42.'],
      ['先看本事务', '本例中，事务没有更新或删除过目标行。', 'Check local changes', 'This transaction has neither updated nor deleted the row.'],
      ['查询内存表', '内存表里只有版本 48，它比快照新，因此跳过。', 'Check the memtables', 'The only in-memory version is 48, newer than the snapshot. Skip it.'],
      ['查找 SST', '在 SST 中找到不晚于快照的最新版本 39。', 'Search the SSTs', 'Version 39 is the latest stored version no newer than the snapshot.'],
      ['返回可见行', '版本 39 未被删除，客户端读到该版本的值。', 'Return the visible row', 'Version 39 is not a deletion, so the client receives its value.'],
    ],
  },
]

function controls(en, count) {
  const button = (action, label, drawing, text = '') =>
    `<button type="button" data-motion-action="${action}" aria-label="${label}" title="${label}">${drawing}${text}</button>`
  const symbol = content => `<svg aria-hidden="true" viewBox="0 0 24 24" width="18" height="18" fill="currentColor">${content}</svg>`
  const play = en ? 'Play demo' : '播放演示'
  return `<div data-motion-controls hidden>
    ${button('play', play, symbol('<path d="M6 4.5Q6 2.5 8 3.6L21 11Q22.5 12 21 13L8 20.4Q6 21.5 6 19.5Z"/>'), play)}
    ${button('pause', en ? 'Pause' : '暂停', symbol('<rect x="5" y="4" width="5" height="16" rx="1"/><rect x="14" y="4" width="5" height="16" rx="1"/>'))}
    ${button('replay', en ? 'Replay' : '重播', symbol('<path d="M4 10a8.3 8.3 0 1 1 1.4 7M4 4v6h6" fill="none" stroke="currentColor" stroke-linecap="round" stroke-linejoin="round" stroke-width="2"/>'))}
    <span class="key-hint">${en ? '← → Step' : '← → 逐步查看'}</span>
    ${button('prev', en ? 'Previous step' : '上一步', icon('chevron'))}
    <span class="position"><span data-motion-step-label>0</span> / ${count}</span>
    ${button('next', en ? 'Next step' : '下一步', icon('chevron'))}
  </div>`
}

function scene({ id, steps, title, protocol }, en, i) {
  const heading = title[en ? 1 : 0]
  return `<figure data-scene="${id}" data-motion-root data-motion-mode="step" data-frame="static" data-step-count="${steps.length}" aria-labelledby="${id}-title" ${i ? 'hidden' : ''}>
    <div class="stage">
      ${controls(en, steps.length)}
      ${sceneGraphic(id, en, heading)}
      <div class="step-caption" aria-hidden="true">
        <span>${protocol}</span>${steps.map(([zh, , name]) => `<span>${en ? name : zh}</span>`).join('')}
      </div>
      <span data-motion-status class="assist" role="status" aria-live="polite" aria-atomic="true"></span>
    </div>
    <figcaption>
      <span class="protocol">${protocol}</span>
      <h2 id="${id}-title">${heading}</h2>
      <ol id="${id}-steps">${steps.map(([zh, body, name, text], j) => `
        <li data-motion-item data-step="${j + 1}" aria-label="${en ? name : zh}">
          <strong>${en ? name : zh}</strong><span>${en ? text : body}</span>
        </li>`).join('')}
      </ol>
    </figcaption>
  </figure>`
}

export function walkthrough(multi, en) {
  const scenes = multi ? cluster : single
  return `<div class="walkthrough">
    <div class="scenes" role="group" aria-label="${en ? 'Animated examples' : '动画示例'}">
      ${scenes.map(({ tab }, i) => `<button type="button" aria-pressed="${!i}">${tab[en ? 1 : 0]}</button>`).join('')}
      <a href="#${multi ? 'cluster' : 'single'}-topology">${en ? 'Full topology' : '完整拓扑'} ${icon('down', 15)}</a>
    </div>
    ${scenes.map((s, i) => scene(s, en, i)).join('')}
  </div>`
}
