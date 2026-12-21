// Shared artwork uses the same two-to-one projection and gold top plates as the homepage.
export const artwork = `<svg width="0" height="0" aria-hidden="true" focusable="false" class="scene-defs">
  <defs>
    <linearGradient id="lid" x2=".8" y2="1"><stop stop-color="#fff1a3"/><stop offset=".5" stop-color="#ffda37"/><stop offset="1" stop-color="#ffbe05"/></linearGradient>
    <linearGradient id="side"><stop stop-color="#ffcc14"/><stop offset=".49" stop-color="#ffb60b"/><stop offset=".51" stop-color="#ef9800"/><stop offset="1" stop-color="#eda600"/></linearGradient>
    <linearGradient id="metal"><stop stop-color="#fffdf5"/><stop offset=".49" stop-color="#e8e4d8"/><stop offset=".51" stop-color="#cbc6b9"/><stop offset="1" stop-color="#efede6"/></linearGradient>
    <linearGradient id="paper" x2=".85" y2="1"><stop stop-color="white"/><stop offset=".68" stop-color="#fffdf3"/><stop offset="1" stop-color="#e9e5d4"/></linearGradient>
    <path id="top-plate" d="M-42-3-5-21Q0-23 5-21L42-3Q48 0 42 3L5 21Q0 23-5 21L-42 3Q-48 0-42-3Z"/>
    <path id="edge-plate" d="M-45 0V12Q-45 14-42 15L-5 33Q0 35 5 33L42 15Q45 14 45 12V0"/>
    <g id="unit" stroke="#aaa391" stroke-width="1.15">
      <use href="#edge-plate" fill="url(#metal)"/><use href="#top-plate" fill="url(#paper)"/>
      <path d="m-38 9 9 4m-4-2 8 4m37 6 19-9" fill="none" stroke="#9a907c" stroke-width="2.5" stroke-linecap="round"/>
      <circle cx="-12" cy="22" r="2.3" stroke="none" fill="#e7a000"/>
    </g>
    <g id="gold" stroke="#be8200" stroke-width="1.1">
      <use href="#edge-plate" fill="url(#side)"/><use href="#top-plate" fill="url(#lid)"/>
      <use href="#top-plate" transform="scale(.82)" stroke="#fff5b4" fill="none"/>
      <path d="M-33 0 0 16 33 0 0-16Z" fill="none" stroke="#d19b12" stroke-dasharray="3 2"/>
      <path d="m-37 10 13 6m35 6 18-9" fill="none" stroke="#965800" stroke-width="2.2" stroke-linecap="round"/>
      <circle cx="-12" cy="22" r="2.4" stroke="none" fill="#fff8d9"/>
    </g>
    <g id="replica">
      <use href="#unit" y="5"/><use href="#unit" y="-10"/><use href="#unit" y="-25"/>
      <path d="M-20-25 0-35 20-25 0-15Z" fill="#ede9da" stroke="#c0b99e"/>
    </g>
    <g id="primary-replica">
      <use href="#unit" y="5"/><use href="#unit" y="-10"/><use href="#gold" y="-25"/>
      <path d="M-15-24 0-31 15-24 0-17Z" fill="#fff2a2" stroke="#d58e00"/>
    </g>
    <g id="router">
      <use href="#unit" y="2"/><use href="#gold" y="-14"/>
      <path d="m-18-14 12-6m-12 6 11 1m-11-1 3-5m33 5-12 6m12-6-11-1m11 1-3 5" fill="none" stroke="#655022" stroke-width="2" stroke-linejoin="round" stroke-linecap="round"/>
    </g>
    <g id="client" stroke-linejoin="round" stroke-linecap="round">
      <path d="M-12 19v9l-11 5h46l-11-5v-9" fill="url(#metal)" stroke="#928a77" stroke-width="1.5"/>
      <rect x="-42" y="-33" width="84" height="56" rx="6" fill="#fff" stroke="#746f60" stroke-width="1.8"/>
      <rect x="-37" y="-28" width="74" height="44" rx="3" fill="#2e3033"/>
      <path d="m-24-13 8 7-8 7m15 0h14" stroke="#ffdb37" stroke-width="3" fill="none"/>
      <path d="M-5 19h10" stroke="#8c826b" stroke-width="2"/>
    </g>
    <g id="archive" stroke-linecap="round" stroke-linejoin="round">
      <path d="M-25 22a18 18 0 0 1-1-36 25 25 0 0 1 48-2 19 19 0 1 1 4 38Z" fill="url(#paper)" stroke="#938970" stroke-width="1.8"/>
      <path d="M-25 16H27" stroke="#e4dcc2" stroke-width="2"/>
      <path d="M0 24V-9m-12 12L0-9 12 3" stroke="#c38600" fill="none" stroke-width="4"/>
    </g>
    <g id="log">
      <use href="#unit" y="3"/><use href="#gold" y="-12"/>
      <g transform="skewY(-12)" stroke="#a69a7b" stroke-width="1.4">
        <rect x="-19" y="-39" width="38" height="38" rx="4" fill="white"/>
        <path d="M-11-29H11M-11-21H11M-11-13H3" stroke="#8c7335" stroke-width="2.4"/>
      </g>
    </g>
    <g id="memory">
      <use href="#unit" y="1"/>
      <path d="M-32-19 26-45 33-42V-10L-25 17-32 13Z" fill="url(#side)" stroke="#9f7020"/>
      <path d="M-32-19 26-45V-14L-32 13Z" fill="url(#lid)" stroke="#9f7020"/>
      <path d="M-23-8 18-27" stroke="#504e44" stroke-width="14" stroke-dasharray="10 5"/>
    </g>
    <g id="verified"><circle r="13" fill="#fff" stroke="#227451" stroke-width="2"/><path d="m-6 0 4 4 8-9" fill="none" stroke="#227451" stroke-width="3" stroke-linecap="round" stroke-linejoin="round"/></g>
    <marker id="route-tip" markerWidth="7" markerHeight="7" orient="auto" refX="5.5" refY="3.5"><path d="M0 0 6 3.5 0 7 1.6 3.5Z" fill="#86795b"/></marker>
  </defs>
</svg>`

// The fixed arrow stays readable even when the animated trace is disabled.
const route = (d, background = false) => `<path class="track${background ? ' background' : ''}" d="${d}" marker-end="url(#route-tip)"/>
  ${background ? '' : `<path class="trace" d="${d}" pathLength="1"/><path class="packet" d="${d}" pathLength="1"/>`}`
const use = (id, x, y, scale = 1) => `<use href="#${id}" transform="translate(${x} ${y}) scale(${scale})"/>`
const label = (x, y, text, css = '') => `<text x="${x}" y="${y}" class="${css}">${text}</text>`
const frame = (x, y, w, h) => `<rect class="group-box" x="${x}" y="${y}" width="${w}" height="${h}" rx="17"/>`
const step = (i, content) => `<g data-motion-item data-motion-decorative data-step="${i}" aria-hidden="true" focusable="false">${content}</g>`
const check = (x, y) => `<g class="receipt">${use('verified', x, y)}</g>`
const client = en => use('client', 75, 75) + label(75, 22, en ? 'Client' : '客户端')
const entry = (name, x = 280) => use('router', x, 75) + label(x, 22, name)
const request = 'M130 64H220'
const reply = 'M220 88H130'

function raft(en) {
  return `
    ${frame(10, 178, 540, 187)}
    ${label(48, 207, 'ls-1', 'tag')}
    ${step(1, client(en) + route(request) + label(175, 52, 'HTTP', 'tag'))}
    ${step(2, entry('SQL · Router') + route('M268 123V194'))}
    ${step(3, use('primary-replica', 280, 255) + route('M223 243H137') + route('M337 243H423'))}
    ${step(4, use('replica', 80, 255) + use('replica', 480, 255) + route('M137 270H223') + label(180, 296, 'ACK', 'tag') + check(115, 279) + check(315, 279))}
    ${step(5, route('M292 194V123') + `<g class="return">${route(reply)}</g>` + label(175, 113, 'OK', 'tag') +
      route('M333 209Q356 150 409 150H470Q485 150 485 135V116', true) + use('archive', 485, 75) + label(485, 22, en ? 'S3 archive' : 'S3 归档'))}
    ${[80, 280, 480].map((x, i) => label(x, 321, 'Node 0' + (i + 1)) + label(x, 346, i === 1 ? 'Leader' : 'Follower', 'note')).join('')}
  `
}

function transfer(en) {
  const group = (x, id, name) => frame(x - 119, 159, 238, 206) + label(x, 192, id + ' · ' + name)
  const replicas = x => use('primary-replica', x, 253, .95) + use('replica', x - 74, 277, .55) + use('replica', x + 74, 277, .55)
  const quorum = x => `<g class="votes" transform="translate(${x} 320)">
    <circle cx="-43" r="5"/><circle cx="-28" r="5"/><circle cx="-13" r="5"/>
    ${label(24, 6, '2/3', 'tag')}</g>`
  return `
    ${group(131, 'ls-1', en ? 'Primary' : '主组')}${group(429, 'ls-2', en ? 'Participant' : '参与组')}
    ${step(1, client(en) + route(request) + entry('TxnRouter'))}
    ${step(2, route('M256 118V120Q256 131 244 131H142Q131 131 131 144V158') + route('M304 118V120Q304 131 316 131H418Q429 131 429 144V158'))}
    ${step(3, replicas(131) + replicas(429) + quorum(131) + quorum(429))}
    ${step(4, check(163, 270) + label(131, 352, en ? 'Debit' : '扣款', 'note'))}
    ${step(5, check(461, 270) + label(429, 352, en ? 'Credit' : '入账', 'note'))}
  `
}

function commit(en) {
  return `
    ${step(1, client(en) + route(request) + entry('SQL · MVCC'))}
    ${step(2, route('M340 64H426') + use('log', 485, 75) + label(485, 22, en ? 'Group commit' : '组提交'))}
    ${step(3, route('M473 122V146Q473 160 459 160H101Q88 160 88 173V204') +
      route('M497 122V204') + use('log', 75, 261) + label(75, 328, 'WAL') + use('memory', 485, 261) + label(485, 328, 'MemTable'))}
    ${step(4, route('M62 204V122') + check(109, 284) + label(47, 166, 'OK', 'tag'))}
    ${step(5, route('M426 254H338', true) + label(382, 241, en ? 'Flush' : '刷表', 'tag') + use('replica', 280, 261) + label(280, 328, 'SST'))}
  `
}

function snapshot(en) {
  return `
    ${step(1, client(en) + route(request) + entry('MVCC') + label(280, 144, 'TS = 42', 'tag'))}
    ${step(2, route('M340 64H426') + use('log', 485, 75) + label(485, 22, en ? 'Local writes' : '本事务修改'))}
    ${step(3, route('M485 122V204') + use('memory', 485, 261) + label(485, 328, 'MemTable') + label(485, 355, '48 > 42', 'tag'))}
    ${step(4, route('M426 254H338') + use('replica', 280, 261) + label(280, 328, 'SST') + label(280, 355, '39 ≤ 42', 'tag'))}
    ${step(5, route('M222 254H90Q75 254 75 239V122') + label(147, 240, en ? 'Ver. 39' : '版本 39', 'tag') + check(110, 96))}
  `
}

export function sceneGraphic(id, en, title) {
  const render = { raft, transfer, commit, snapshot }[id]
  return `<svg class="scene-art" viewBox="0 0 560 380" role="img" aria-labelledby="${id}-svg-title" aria-describedby="${id}-steps">
    <title id="${id}-svg-title">${title}</title>
    ${render(en).trim()}
  </svg>`
}
