import { mkdirSync, cpSync, copyFileSync, writeFileSync } from 'node:fs'
import { deepStrictEqual } from 'node:assert'
import { home } from './home.mjs'
import { architecture } from './architecture.mjs'
import { changelog } from './changes.mjs'
import { buildDocs } from './docs.mjs'

mkdirSync('dist/docs', { recursive: true })
mkdirSync('dist/en/docs', { recursive: true })
cpSync('assets', 'dist/assets', { recursive: true })
for (const [pkg, filename, name] of [
  ['@fontsource-variable/geist', 'geist-latin-wght-normal', 'geist'],
  ['@fontsource/ibm-plex-mono', 'ibm-plex-mono-latin-400-normal', 'plex'],
]) {
  copyFileSync(`node_modules/${pkg}/files/${filename}.woff2`, `dist/assets/${name}.woff2`)
  copyFileSync(`node_modules/${pkg}/LICENSE`, `dist/assets/${name}-license.txt`)
}
copyFileSync('../docs/openapi.json', 'dist/docs/openapi.json')
let chineseTargets
for (const en of [false, true]) {
  const write = (file, content) => writeFileSync(`dist/${en ? 'en/' : ''}${file}`, content)
  copyFileSync('../docs/BENCHMARK_V2.5.1.json', `dist/${en ? 'en/' : ''}docs/BENCHMARK_V2.5.1.json`)
  write('index.html', home(en))
  write('architecture.html', architecture(en))
  write('changelog.html', changelog(en))
  const index = buildDocs(write, en)
  const targets = index.map(entry => entry.href)
  if (en) deepStrictEqual(targets, chineseTargets, 'Chinese and English document sections must match for language switching')
  else chineseTargets = targets
  writeFileSync(`dist/assets/search${en ? '.en' : ''}.json`, JSON.stringify(index))
}
