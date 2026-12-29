import { code, copy, icon, layout } from './layout.mjs'

const features = [
  ['多租户隔离', '为每个租户独立设置访问权限、查询并发和内存配额。', 'docs/operations.html#part-3',
    '<path fill="#ffed9e" d="m20 2 15 6v11q0 11-15 19Q5 30 5 19V8z"/><circle cx="20" cy="15" r="4"/><path d="M12 26q2-5 8-5t8 5"/>'],
  ['原生 Multi-Raft', '节点内置共识与路由，支持水平分区，无需部署 etcd。', 'architecture.html',
    '<path d="M20 10v9L8 26m12-7 12 7"/><g fill="#ffed9e"><path d="m20 2 7 4v8l-7 4-7-4V6zM9 22l7 4v8l-7 4-7-4v-8zM31 22l7 4v8l-7 4-7-4v-8z"/><path d="m13 6 7 4 7-4m-7 4v8M2 26l7 4 7-4m-7 4v8m15-12 7 4 7-4m-7 4v8"/></g>'],
  ['分布式事务', '通过 MVCC 和两阶段提交，保证跨分片原子写入。', 'docs/transactions.html#part-3',
    '<ellipse fill="#ffed9e" cx="17" cy="8" rx="13" ry="5.5"/><path d="M4 8v21c0 4 8 6 15 5m11-26v8M4 18c0 4 9 6 14 5"/><circle cx="28" cy="28" r="10" fill="#ffed9e"/><path d="m23 28 3.5 3.5L33 25"/>'],
  ['多云对象存储', '通过统一存储接口接入 S3、GCS、Azure Blob、OSS 和 R2。', 'docs/concepts.html#part-2',
    '<path fill="#ffed9e" d="M11 31a9 9 0 0 1-1-18 11.8 11.8 0 0 1 22 4 7.2 7.2 0 0 1-1 14z"/><path d="m15 21 5-5 5 5m-5-5v10"/>'],
]

const examples = [
  ['SQL', 'sql', `CREATE TABLE users (
  id BIGINT PRIMARY KEY,
  profile JSON
);

INSERT INTO users VALUES (1, '{"city":"Shanghai"}');
SELECT profile->>'$.city' AS city FROM users WHERE id = 1;`],
  ['HTTP', 'bash', `curl -s http://127.0.0.1:8000/v1/query \\
  -H 'Content-Type: application/json' \\
  -d @- <<'JSON'
{
  "sql": "SELECT profile->>'$.city' AS city FROM users WHERE id = ?",
  "params": [1]
}
JSON`],
  ['Python', 'python', `from simpledb_sdk import SimpleDbClient

db = SimpleDbClient("http://127.0.0.1:8000")
result = db.query(
    "SELECT profile->>'$.city' AS city FROM users WHERE id = ?",
    [1],
)
print(result.rows)`],
  ['TypeScript', 'ts', `import { SimpleDbClient } from "@simpledb/sdk";

const db = new SimpleDbClient({ url: "http://127.0.0.1:8000" });
const result = await db.query(
  "SELECT profile->>'$.city' AS city FROM users WHERE id = ?",
  [1],
);
console.log(result.rows);`],
]

const englishFeatures = [
  ['Tenant isolation', 'Set access rules, query concurrency and memory limits for each tenant.'],
  ['Native Multi-Raft', 'Partition tables across nodes with built-in routing and consensus. No etcd required.'],
  ['Distributed transactions', 'MVCC and two-phase commit keep writes atomic across shards.'],
  ['Object storage', 'Use one storage interface for S3, GCS, Azure Blob, OSS and R2.'],
]

export function home(en) {
  const headline = en ? 'Cloud-native SQL database' : '云原生分布式数据库'
  const summary = en ? 'A multi-tenant SQL and JSONB database written in Rust. Run one node or a native Multi-Raft cluster with the same binary.' : '用 Rust 构建的多租户 SQL 与 JSONB 数据库。一个二进制文件支持单机与原生 Multi-Raft 集群。'
  const film = en ? '../assets/video/simpledb-en' : 'assets/video/simpledb'
  const filmTitle = en ? 'SimpleDB architecture' : 'SimpleDB 技术架构'
  return layout(en, './', 'SimpleDB · ' + headline, summary, `
<main>
  <section class="hero wrap">
    <div class="intro">
      <h1>SimpleDB<span>${headline}</span></h1>
      <p>${en ? 'SQL and JSONB in one Rust database. Run a single node or a Multi-Raft cluster without an external coordinator.' : '用 Rust 构建，原生支持 SQL 与 JSONB。<br>从单机到 Multi-Raft 集群，无需外部协调服务。'}</p>
      <div class="actions">
        <a class="button primary" href="docs/">${en ? 'Get started' : '快速开始'} ${icon('arrow',20)}</a>
        <a class="button" href="architecture.html">${icon('layers',20)} ${en ? 'Architecture' : '了解架构'}</a>
      </div>
    </div>
    <a class="film-cover" href="${film}.mp4" aria-haspopup="dialog" aria-label="${en ? 'Watch the SimpleDB architecture video, 90 seconds' : '播放 SimpleDB 技术架构视频，时长 90 秒'}">
      <img src="${film}.webp" width="1280" height="720" alt="" fetchpriority="high">
      <span class="film-action">
        <svg viewBox="0 0 24 24" aria-hidden="true"><path fill="currentColor" d="M8 5.5v13l11-6.5z"/></svg>
        ${en ? 'Watch video' : '播放视频'} <span>1:30</span>
      </span>
    </a>
  </section>
  <dialog class="film-player" aria-label="${filmTitle}">
    <div class="film-bar">${filmTitle}<button type="button" aria-label="${en ? 'Close video' : '关闭视频'}" autofocus>${icon('close', 22)}</button></div>
    <video controls playsinline preload="none" poster="${film}.webp" aria-label="${filmTitle}"></video>
    <p hidden role="alert">${en ? 'Unable to play the video.' : '暂时无法播放视频。'} <a href="${film}.mp4" download>${en ? 'Download MP4' : '下载 MP4'}</a></p>
  </dialog>
  <section class="features wrap" aria-label="${en ? 'Key features' : '核心特性'}">
    ${features.map(([name, text, href, graphic], i) => `<a href="${href}">
      <svg viewBox="0 0 40 40" width="37" height="37" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${graphic}</svg>
      <h2>${en ? englishFeatures[i][0] : name} ${icon('arrow',17)}</h2><p>${en ? englishFeatures[i][1] : text}</p></a>`).join('')}
  </section>
  <section class="examples wrap">
    <div><h2>${en ? 'Query JSON with SQL' : '用 SQL 查询 JSON'}</h2>
      <p>${en ? 'Run the SQL example in <a href="docs/studio.html">Studio</a> to create a table and insert a user. Then read the same JSON field over HTTP or with an SDK.' : '在 <a href="docs/studio.html">Studio 控制台</a>中运行 SQL 示例，创建用户表并写入一条记录。随后用 HTTP 或 SDK 读取同一个 JSON 字段。'}</p>
      <a class="more" href="docs/sdk.html">${en ? 'Explore the SDKs' : '查看各语言 SDK'} ${icon('arrow')}</a>
    </div>
    <div class="snippet" data-switch>
      <div class="codebar">${examples.map(([name], i) => `<button aria-pressed="${i === 0}" data-choice>${name}</button>`).join('')}${copy(en)}</div>
      ${examples.map(([,lang,text], i) => `<div data-panel ${i ? 'hidden' : ''}>${code(text, lang)}</div>`).join('')}
    </div>
  </section>
</main>`)
}
