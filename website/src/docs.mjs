import { readFileSync } from 'node:fs'
import MarkdownIt from 'markdown-it'
import { code, copy, escape, icon, layout, repo, version } from './layout.mjs'

const read = file => readFileSync(file, 'utf8').trim()
const chaptersFor = en => new Map(read(en ? '../docs/USER_GUIDE_EN.md' : '../docs/USER_GUIDE.md').split(/^## /m).slice(2).map(section => {
  const [heading, ...body] = section.split('\n')
  return [parseInt(heading, 10), body.join('\n').trim().replace(/\n---$/, '')
    .replace(/^### (?:\d+\.\d+ )?/gm, '## ').replace(/^#### /gm, '### ')]
}))
const manual = file => read(`../docs/${file}.md`).split('\n').slice(1).join('\n')
function documents(en) {
  const chapters = chaptersFor(en)
  const article = id => read(`content/${id}${en ? '.en' : ''}.md`)
  const groups = [
    [en ? 'Getting started' : '入门', [
      ['index', '快速开始', 'Quick start', article('quickstart')],
      ['studio', 'Studio 控制台', 'Studio console', chapters.get(11)],
      ['concepts', '核心概念与存储', 'Concepts and storage', chapters.get(1)],
      ['build', '环境准备与编译', 'Build from source', chapters.get(2)],
      ['cli', '命令行入门', 'Using the CLI', chapters.get(3)],
    ]],
    [en ? 'Development' : '应用开发', [
      ['sql', 'SQL 与 JSONB', 'SQL and JSONB', chapters.get(5)],
      ['transactions', '分区与分布式事务', 'Distributed transactions', chapters.get(10)],
      ['api', 'HTTP API 参考', 'HTTP API reference', chapters.get(6)],
      ['proxy', 'MySQL 代理', 'MySQL proxy', article('proxy')],
      ['sdk', '多语言 SDK 与 ORM', 'SDKs and ORMs', chapters.get(8)],
    ]],
    [en ? 'Operations' : '部署与运维', [
      ['deploy', '部署与配置', 'Deployment', chapters.get(4)],
      ['cluster', 'Multi-Raft 集群', 'Multi-Raft clusters', en ? article('cluster') : manual('NATIVE_CLUSTER')],
      ['kubernetes', 'Kubernetes 运维', 'Kubernetes operations', en ? article('kubernetes') : manual('NATIVE_OPERATIONS')],
      ['backup', '备份与恢复', 'Backup and recovery', chapters.get(7)],
      ['operations', '监控与租户管理', 'Monitoring and tenants', chapters.get(9)],
      ['benchmark', '三节点性能对比', 'Three-node benchmarks', manual(en ? 'BENCHMARK_V2.5.3_EN' : 'BENCHMARK_V2.5.3')],
    ]],
  ]
  return groups.flatMap(([group, items]) => items.map(([id, zh, english, source]) => ({
    id, group, title: en ? english : zh, source, url: id === 'index' ? 'docs/' : `docs/${id}.html`,
  })))
}

const md = new MarkdownIt()
md.renderer.rules.fence = (tokens, i, options, { en }) => {
  const { info, content } = tokens[i]
  if (info === 'mermaid') return `<a class="more" href="architecture.html">${en ? 'Compare deployment diagrams' : '查看单机与集群架构图'} ${icon('arrow')}</a>`
  return `<div class="snippet"><div class="codebar">${escape(info.toUpperCase())}${copy(en)}</div>${code(content, info || 'plaintext')}</div>`
}
md.renderer.rules.table_open = (tokens, i, options, env) => {
  env.columns = []
  return '<div class="table-scroll" tabindex="0"><table>'
}
md.renderer.rules.th_open = (tokens, i, options, env, renderer) => {
  env.columns.push(tokens[i + 1].content.replaceAll('`', ''))
  return renderer.renderToken(tokens, i, options)
}
md.renderer.rules.tr_open = (tokens, i, options, env) => {
  env.column = 0
  return '<tr>'
}
md.renderer.rules.td_open = (tokens, i, options, env, renderer) => {
  tokens[i].attrSet('data-label', env.columns[env.column++])
  return renderer.renderToken(tokens, i, options)
}
md.renderer.rules.table_close = () => '</table></div>'

const hrefs = {
  '#11-simpledb-studio': 'docs/studio.html',
  'NATIVE_CLUSTER.md': 'docs/cluster.html',
  'NATIVE_OPERATIONS.md': 'docs/kubernetes.html',
  'BENCHMARK_V2.5.1.md': 'docs/benchmark.html',
  'BENCHMARK_V2.5.1_EN.md': 'docs/benchmark.html',
  'BENCHMARK_V2.5.1.json': 'docs/BENCHMARK_V2.5.1.json',
  'BENCHMARK_V2.5.2.md': 'docs/benchmark.html',
  'BENCHMARK_V2.5.2_EN.md': 'docs/benchmark.html',
  'BENCHMARK_V2.5.2.json': 'docs/BENCHMARK_V2.5.2.json',
  'BENCHMARK_V2.5.3.md': 'docs/benchmark.html',
  'BENCHMARK_V2.5.3_EN.md': 'docs/benchmark.html',
  'BENCHMARK_V2.5.3.json': 'docs/BENCHMARK_V2.5.3.json',
}
md.renderer.rules.link_open = (tokens, i, options, env, renderer) => {
  const token = tokens[i]
  const href = token.attrGet('href')
  if (Object.hasOwn(hrefs, href)) token.attrSet('href', hrefs[href])
  if (href.startsWith('../')) token.attrSet('href', `${repo}/${href.endsWith('/') ? 'tree' : 'blob'}/main/${href.slice(3)}`)
  return renderer.renderToken(tokens, i, options)
}

function renderArticle(doc, search, en) {
  const tokens = md.parse(doc.source, {})
  const toc = []
  let entry = { heading: doc.title, group: doc.group, href: doc.url, text: '' }
  search.push(entry)
  for (const [i, token] of tokens.entries()) {
    if (token.type === 'heading_open' && token.tag === 'h2') {
      const heading = tokens[i + 1].content.replaceAll('`', '')
      const id = `part-${toc.length + 1}`
      token.attrSet('id', id)
      entry = { heading, group: doc.title, href: doc.url + '#' + id, text: '' }
      search.push(entry)
      toc.push(`<a href="${entry.href}">${escape(heading)}</a>`)
    } else if (token.type === 'inline' && tokens[i - 1].tag !== 'h2') {
      entry.text += token.children.map(child => child.content).join('').replace(/\s+/g, ' ') + ' '
    } else if (token.type === 'fence' && token.info !== 'mermaid') {
      entry.text += token.content.replace(/\s+/g, ' ') + ' '
    }
  }
  return { toc: toc.join(''), html: md.renderer.render(tokens, md.options, { en }) }
}

function sidebar(doc, docs, en) {
  return `<aside id="sidebar" aria-label="${en ? 'Documentation navigation' : '文档导航'}">
    <div class="doc-brand">SimpleDB <a href="changelog.html">v${version}</a></div>
    ${[...new Set(docs.map(d => d.group))].map(group => `<h2>${group}</h2>${docs.filter(d => d.group === group)
      .map(d => `<a href="${d.url}" ${d === doc ? 'aria-current="page"' : ''}>${d.title}</a>`).join('')}`).join('')}
    <a class="spec" href="${en ? '../' : ''}docs/openapi.json" download>OpenAPI 3.1 JSON ${icon('down',15)}</a>
  </aside>`
}

export function buildDocs(write, en) {
  const docs = documents(en)
  const label = en ? 'Documentation' : '开发文档'
  const search = []
  for (const [i, doc] of docs.entries()) {
    const { toc, html } = renderArticle(doc, search, en)
    const prev = docs[i-1], next = docs[i+1]
    write(`docs/${doc.id}.html`, layout(en, doc.url, `${doc.title} · SimpleDB ${label}`, `SimpleDB v${version} ${label} · ${doc.group} · ${doc.title}`, `
      <div class="doc-menu"><button aria-controls="sidebar" aria-expanded="false">${icon('menu')} ${en ? 'Browse docs' : '文档目录'} ${icon('down',16)}</button></div>
      <div class="guide">
        ${sidebar(doc, docs, en)}
        <main>
          <div class="crumb"><a href="docs/">${label}</a>${icon('chevron',13)}${doc.group}</div>
          <article>
            <h1>${doc.title}</h1>
            ${html}
          </article>
          <nav class="pager" aria-label="${en ? 'Page navigation' : '相邻章节'}">
            ${prev ? `<a rel="prev" href="${prev.url}">${en ? 'Previous' : '上一篇'}<strong>${prev.title}</strong></a>` : ''}${next ? `
            <a rel="next" href="${next.url}">${en ? 'Next' : '下一篇'}<strong>${next.title}</strong></a>` : ''}
          </nav>
        </main>
        <nav class="toc" aria-label="${en ? 'On this page' : '本页目录'}"><h2>${en ? 'On this page' : '本页目录'}</h2>${toc}</nav>
      </div>`))
  }
  console.log(`Built ${docs.length} ${en ? 'English' : 'Chinese'} documentation pages with ${search.length} searchable sections.`)
  return search
}
