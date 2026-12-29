import { readFileSync } from 'node:fs'
import hljs from 'highlight.js'

export const repo = 'https://github.com/SamuelSupe/simpledb'
export const version = readFileSync('../Cargo.toml', 'utf8').match(/^version = "(.+)"$/m)[1]
export const escape = s => s.replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;').replaceAll('"', '&quot;')

const shapes = {
  search: '<circle cx="10.8" cy="10.8" r="7.5"/><path d="m16.5 16.5 4.5 4.5"/>',
  arrow: '<path d="M3 12h17m-7-7 7 7-7 7"/>',
  external: '<path d="M5 19 19 5M6 5h13v13"/>',
  chevron: '<path d="m9 5 7 7-7 7"/>',
  down: '<path d="m5 9 7 7 7-7"/>',
  layers: '<path d="m12 3 10 5-10 5L2 8zM2 12l10 5 10-5M2 16l10 5 10-5"/>',
  copy: '<rect x="8.5" y="8.5" width="12" height="12" rx="2"/><path d="M15 5.5V5a2 2 0 0 0-2-2H5a2 2 0 0 0-2 2v8a2 2 0 0 0 2 2h.5"/>',
  check: '<path d="m4 12 5 5L20 6"/>',
  menu: '<path d="M2 5h20M2 12h20M2 19h20"/>',
  close: '<path d="m5 5 14 14M19 5 5 19"/>',
  file: '<path d="M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8zM14 2v6h6M8 12h8M8 16h6"/>',
  github: '<path stroke="none" fill="currentColor" d="M12 .5a11.8 11.8 0 0 0-3.73 23c.6.11.81-.26.81-.58v-2.3c-3.29.72-3.98-1.39-3.98-1.39-.54-1.37-1.32-1.73-1.32-1.73-1.08-.74.08-.72.08-.72 1.19.08 1.82 1.22 1.82 1.22 1.06 1.82 2.78 1.3 3.46 1 .11-.77.42-1.3.76-1.6-2.63-.3-5.4-1.31-5.4-5.85 0-1.29.46-2.35 1.22-3.18-.12-.3-.53-1.5.12-3.14 0 0 1-.32 3.26 1.21a11.35 11.35 0 0 1 5.93 0c2.26-1.53 3.25-1.21 3.25-1.21.65 1.64.24 2.84.12 3.14a4.6 4.6 0 0 1 1.22 3.18c0 4.55-2.77 5.55-5.41 5.85.43.37.81 1.09.81 2.2v3.32c0 .32.22.69.82.58A11.8 11.8 0 0 0 12 .5Z"/>',
}
export const icon = (name, size = 18) => `<svg width="${size}" height="${size}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${shapes[name]}</svg>`
export function copy(en) {
  const label = en ? 'Copy code' : '复制代码'
  return `<button type="button" class="copy" aria-label="${label}" title="${label}">${icon('copy')}${icon('check')}</button>`
}
export function code(text, language) {
  return `<pre tabindex="0"><code>${hljs.highlight(text.trimEnd(), { language }).value}</code></pre>`
}

const nav = [
  ['./', '首页', 'Home'], ['architecture.html', '架构说明', 'Architecture'],
  ['docs/', '开发文档', 'Docs'], ['changelog.html', '更新日志', 'Changelog'],
]
const languages = `<svg viewBox="0 0 24 24" width="19" height="19" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M2 5h12M8 2v3M12 5C10.5 11 7 15 3 17M5 9c1 2.6 3.6 5 6.2 6.5M12 22l5-12 5 12m-8-4h6"/></svg>`

// The base element keeps links relative to the locale root, including under a Pages project path.
export function layout(en, page, title, description, content) {
  const isDoc = page.startsWith('docs/')
  const active = isDoc ? 'docs/' : page
  const links = nav.map(([href, zh, english]) => `<a href="${href}" ${href === active ? 'aria-current="page"' : ''}>${en ? english : zh}</a>`).join('')
  const assets = en ? '../assets' : 'assets'
  const other = (en ? '../' : 'en/') + (page === './' ? '' : page)
  const altLang = en ? 'zh-CN' : 'en'
  const navLabel = en ? 'Main navigation' : '主导航'
  const search = en ? 'Search docs' : '搜索文档'
  const prompt = en ? 'Search docs, commands and APIs' : '搜索文档、命令和 API'
  const brand = `<a class="brand" href="./"><img src="${assets}/mark.svg?v=2" alt="" width="34" height="34">SimpleDB</a>`
  return `<!doctype html>
<html lang="${en ? 'en' : 'zh-CN'}">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  ${isDoc ? '<base href="../">' : ''}
  <title>${escape(title)}</title>
  <meta name="description" content="${escape(description)}">
  <link rel="alternate" hreflang="${altLang}" href="${other}">
  <link rel="icon" type="image/svg+xml" href="${assets}/mark.svg?v=2">
  <link rel="preload" as="font" type="font/woff2" href="${assets}/geist.woff2" crossorigin>
  <link rel="stylesheet" href="${assets}/site.css?v=4">
  ${isDoc ? `<link rel="stylesheet" href="${assets}/docs.css?v=2">` : ''}
  <script src="${assets}/site.js?v=3" defer></script>${page === 'architecture.html' ? `
  <link rel="stylesheet" href="${assets}/architecture.css?v=1">
  <script src="${assets}/architecture.js?v=1" defer></script>` : ''}
</head>
<body>
<header class="top">
  <div class="wrap bar">
    ${brand}
    <nav aria-label="${navLabel}" id="navigation">${links}</nav>
    <div class="tools">
      <button type="button" class="search-open" aria-label="${search}" aria-haspopup="dialog">${icon('search', 17)}<span>${search}</span><kbd>⌘ K</kbd></button>
      <a class="language" lang="${altLang}" hreflang="${altLang}" href="${other}" aria-label="${en ? '切换到中文' : 'Switch to English'}">${languages}<span>${en ? '中文' : 'English'}</span></a>
      <a class="github" href="${repo}" target="_blank" rel="noopener" aria-label="${en ? 'SimpleDB on GitHub' : 'SimpleDB GitHub 仓库'}">${icon('github', 21)}<span>GitHub</span>${icon('external', 14)}</a>
      <button type="button" class="menu" aria-expanded="false" aria-label="${navLabel}" aria-controls="navigation">${icon('menu', 22)}${icon('close', 22)}</button>
    </div>
  </div>
</header>
${content}
<footer><div class="wrap foot">
  ${brand}
  <a href="changelog.html">v${version}</a>
  <div><a href="docs/">${en ? 'Documentation' : '开发文档'}</a><a href="${repo}/releases/latest">GitHub Releases ${icon('external', 13)}</a><a href="https://www.apache.org/licenses/LICENSE-2.0">Apache 2.0 ${icon('external', 13)}</a></div>
</div></footer>
<dialog class="search-dialog" aria-label="${search}">
  <div class="search-row">${icon('search',22)}<input type="search" autocomplete="off" placeholder="${prompt}…" aria-label="${prompt}" autofocus><button type="button" aria-label="${en ? 'Close search' : '关闭搜索'}">Esc</button></div>
  <p class="result-label" role="status"></p>
  <div class="results"></div>
  <template id="result"><a>${icon('file',18)}<span><strong></strong><small></small></span>${icon('chevron',15)}</a></template>
</dialog>
<div class="notice" role="status"></div>
</body>
</html>`
}
