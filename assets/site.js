const one = (selector, root = document) => root.querySelector(selector)
const all = (selector, root = document) => [...root.querySelectorAll(selector)]
const en = document.documentElement.lang === 'en'
const language = one('.language')
function syncAnchor() {
  language.hash = location.hash
}
syncAnchor()
window.addEventListener('hashchange', syncAnchor)

function closeMenus() {
  for (const button of all('button[aria-expanded=true]')) {
    button.setAttribute('aria-expanded', 'false')
    document.getElementById(button.getAttribute('aria-controls')).classList.remove('open')
  }
}

document.addEventListener('click', event => {
  const button = event.target.closest('button[aria-controls]')
  const willOpen = button?.getAttribute('aria-expanded') === 'false'
  if (!button && event.target.closest('#sidebar') && !event.target.closest('a')) return
  closeMenus()
  if (willOpen) {
    button.setAttribute('aria-expanded', 'true')
    document.getElementById(button.getAttribute('aria-controls')).classList.add('open')
  }
})

for (const group of all('[data-switch]')) {
  const choices = all('[data-choice]', group)
  const panels = all('[data-panel]', group)
  function select(index) {
    choices.forEach((button, i) => {
      button.setAttribute('aria-pressed', String(i === index))
      panels[i].hidden = i !== index
    })
    if (group.classList.contains('architecture')) {
      language.search = index === 1 ? '?mode=single' : ''
    }
  }
  choices.forEach((choice, index) => choice.addEventListener('click', () => select(index)))
  if (group.classList.contains('architecture') && new URLSearchParams(location.search).get('mode') === 'single') select(1)
}

let clearNotice
for (const button of all('.copy')) {
  button.addEventListener('click', async () => {
    const snippet = button.closest('.snippet')
    const code = one('pre code', one('[data-panel]:not([hidden])', snippet) || snippet)
    const notice = one('.notice')
    try {
      await navigator.clipboard.writeText(code.textContent)
      button.classList.add('done')
      setTimeout(() => button.classList.remove('done'), 1800)
      notice.textContent = en ? 'Code copied' : '代码已复制'
    } catch {
      window.getSelection().selectAllChildren(code)
      notice.textContent = en ? 'Code selected. Copy it manually.' : '代码已选中，请手动复制'
    }
    clearTimeout(clearNotice)
    clearNotice = setTimeout(() => { notice.textContent = '' }, 2000)
  })
}

const film = one('.film-player')
if (film?.showModal) {
  const cover = one('.film-cover')
  const video = one('video', film)
  const failure = one('[role="alert"]', film)
  cover.addEventListener('click', event => {
    if (event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return
    event.preventDefault()
    failure.hidden = true
    film.showModal()
    video.src = cover.href
    // If autoplay is restricted, leave the native play control available.
    video.play().catch(() => {})
  })
  video.addEventListener('error', () => { failure.hidden = false })
  one('button', film).addEventListener('click', () => film.close())
  film.addEventListener('click', event => {
    if (event.target === film) film.close()
  })
  film.addEventListener('close', () => {
    video.pause()
    video.removeAttribute('src')
    video.load()
  })
}

const dialog = one('.search-dialog')
const input = one('input', dialog)
const results = one('.results')
const label = one('.result-label')
let index
let selected = 0

function showResults() {
  if (!index) return
  const query = input.value.trim().toLowerCase()
  const terms = query.split(/\s+/)
  const matched = []
  for (const entry of index) {
    const title = entry.heading.toLowerCase()
    if (!query && entry.href.includes('#')) continue
    const text = entry.text.toLowerCase()
    if (!terms.every(term => title.includes(term) || text.includes(term))) continue
    const score = title === query ? 4 : title.startsWith(query) ? 3 : title.includes(query) ? 2 : terms.some(term => title.includes(term)) ? 1 : 0
    matched.push({ ...entry, score, position: text.indexOf(terms[0]) })
  }
  matched.sort((a,b) => b.score - a.score)
  if (!query) label.textContent = en ? 'Browse documentation' : '浏览开发文档'
  else if (!matched.length) label.textContent = en ? 'No results. Try another search.' : '未找到匹配内容，请尝试其他关键词'
  else label.textContent = en ? `${matched.length} result${matched.length === 1 ? '' : 's'}` : `找到 ${matched.length} 个结果`
  results.replaceChildren()
  selected = 0
  for (const entry of matched) {
    const item = one('#result').content.firstElementChild.cloneNode(true)
    item.href = entry.href
    one('strong', item).textContent = entry.heading
    const start = Math.max(0, entry.position - 22)
    const snippet = query && entry.text ? ' · ' + (start ? '…' : '') + entry.text.slice(start, start + 100) : ''
    one('small', item).textContent = entry.group + snippet
    results.append(item)
  }
  results.scrollTop = 0
  results.firstElementChild?.classList.add('selected')
}

async function openSearch() {
  closeMenus()
  input.value = ''
  dialog.showModal()
  input.focus()
  if (!index) {
    label.textContent = en ? 'Loading documentation…' : '正在载入文档…'
    try {
      const response = await fetch(en ? '../assets/search.en.json' : 'assets/search.json')
      if (!response.ok) throw new Error('Search index unavailable')
      index = await response.json()
    } catch {
      label.textContent = en ? 'Could not load the search index. Please try again.' : '文档索引暂时无法加载，请稍后重试'
      return
    }
  }
  showResults()
}
if (!/Mac|iPhone|iPad/.test(navigator.platform)) one('kbd').textContent = 'Ctrl K'
one('.search-open').addEventListener('click', openSearch)
input.addEventListener('input', showResults)
one('.search-row button').addEventListener('click', () => dialog.close())
dialog.addEventListener('click', event => {
  if (event.target === dialog || event.target.closest('a')) dialog.close()
})
document.addEventListener('keydown', event => {
  if (event.isComposing || film?.open) return
  if (event.key === 'Escape') closeMenus()
  if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === 'k') {
    event.preventDefault()
    if (dialog.open) dialog.close()
    else openSearch()
  }
  if (!dialog.open || event.target !== input || !results.children.length) return
  if (event.key === 'Enter') {
    event.preventDefault()
    results.children[selected].click()
  }
  if (['ArrowUp', 'ArrowDown'].includes(event.key)) {
    event.preventDefault()
    results.children[selected].classList.remove('selected')
    const count = results.children.length
    selected = (selected + (event.key === 'ArrowDown' ? 1 : -1) + count) % count
    results.children[selected].classList.add('selected')
    results.children[selected].scrollIntoView({ block: 'nearest' })
  }
})

const sections = all('article h2')
if (sections.length) {
  const links = all('.toc a')
  const highlightTopic = () => {
    const i = sections.findLastIndex(heading => heading.getBoundingClientRect().top <= 155)
    const bottom = window.scrollY + window.innerHeight >= document.documentElement.scrollHeight - 2
    // Keep a linked heading while it's visible, including when several targets share the last viewport.
    const target = one('article h2:target')
    const top = target?.getBoundingClientRect().top
    const anchored = top >= 60 && top < window.innerHeight
    const active = bottom ? (anchored ? sections.indexOf(target) : links.length - 1) : Math.max(0, i)
    language.hash = anchored || window.scrollY <= 10 ? location.hash : links[active].hash
    if (links[active].hasAttribute('aria-current')) return
    one('.toc [aria-current]')?.removeAttribute('aria-current')
    const link = links[active]
    link.setAttribute('aria-current', 'location')
    const toc = link.parentElement
    if (link.offsetTop < toc.scrollTop || link.offsetTop + link.offsetHeight > toc.scrollTop + toc.clientHeight) {
      toc.scrollTop = link.offsetTop - toc.clientHeight / 3
    }
  }
  document.addEventListener('scroll', highlightTopic, { passive: true })
  window.addEventListener('pageshow', highlightTopic)
  window.addEventListener('hashchange', highlightTopic)
}
