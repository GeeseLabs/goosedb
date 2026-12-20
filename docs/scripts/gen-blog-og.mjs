#!/usr/bin/env node
// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

/**
 * Generates deterministic 1200x630 Open Graph PNG preview cards for every
 * English and Chinese blog post under docs/blog/2xxx/ and docs/zh/blog/2xxx/.
 *
 * Output: docs/public/og/blog/<lang>-<slug>.png (gitignored, regenerated on build).
 */

import { existsSync, mkdirSync, readdirSync, readFileSync, writeFileSync } from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { Resvg } from '@resvg/resvg-js'

const __dirname = path.dirname(fileURLToPath(import.meta.url))
const docsRoot = path.resolve(__dirname, '..')
const outDir = path.join(docsRoot, 'public', 'og', 'blog')
const fontCacheDir = path.join(docsRoot, '.vitepress', 'cache', 'og-fonts')
const portraitPath = path.join(__dirname, 'assets', 'goose-og-portrait.png')

const FONT_SPECS = [
  {
    name: 'NotoSansCJKsc-Bold.otf',
    localCandidates: [
      '/usr/share/fonts/opentype/noto/NotoSansCJK-Bold.ttc',
      '/usr/share/fonts/noto-cjk/NotoSansCJK-Bold.ttc',
    ],
    url: 'https://cdn.jsdelivr.net/gh/notofonts/noto-cjk@main/Sans/OTF/SimplifiedChinese/NotoSansCJKsc-Bold.otf',
  },
  {
    name: 'NotoSans-Bold.ttf',
    localCandidates: [
      '/usr/share/fonts/truetype/noto/NotoSans-Bold.ttf',
      '/usr/share/fonts/noto/NotoSans-Bold.ttf',
    ],
    url: 'https://cdn.jsdelivr.net/gh/google/fonts@main/ofl/inter/Inter%5Bopsz%2Cwght%5D.ttf',
  },
  {
    name: 'JetBrainsMono-Bold.ttf',
    localCandidates: [
      '/usr/share/fonts/truetype/jetbrains-mono/JetBrainsMono-Bold.ttf',
      '/usr/share/fonts/truetype/dejavu/DejaVuSansMono-Bold.ttf',
    ],
    url: 'https://cdn.jsdelivr.net/gh/JetBrains/JetBrainsMono@master/fonts/ttf/JetBrainsMono-Bold.ttf',
  },
  {
    name: 'JetBrainsMono-Regular.ttf',
    localCandidates: [
      '/usr/share/fonts/truetype/jetbrains-mono/JetBrainsMono-Regular.ttf',
      '/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf',
    ],
    url: 'https://cdn.jsdelivr.net/gh/JetBrains/JetBrainsMono@master/fonts/ttf/JetBrainsMono-Regular.ttf',
  },
]

async function resolveFontFiles() {
  mkdirSync(fontCacheDir, { recursive: true })
  const files = []
  for (const spec of FONT_SPECS) {
    const local = spec.localCandidates.find((p) => existsSync(p))
    if (local) {
      files.push(local)
      continue
    }
    const cached = path.join(fontCacheDir, spec.name)
    if (existsSync(cached)) {
      files.push(cached)
      continue
    }
    try {
      const resp = await fetch(spec.url)
      if (!resp.ok) throw new Error(`HTTP ${resp.status}`)
      const buf = Buffer.from(await resp.arrayBuffer())
      writeFileSync(cached, buf)
      files.push(cached)
    } catch (err) {
      console.warn(`gen-blog-og: warning: could not fetch ${spec.name}: ${err.message}`)
    }
  }
  return files
}

function unquote(val) {
  const t = val.trim()
  if ((t.startsWith('"') && t.endsWith('"')) || (t.startsWith("'") && t.endsWith("'"))) {
    return t.slice(1, -1)
  }
  return t
}

function parseFrontmatter(content) {
  const match = content.match(/^---\r?\n([\s\S]*?)\r?\n---/)
  if (!match) return {}
  const data = {}
  const lines = match[1].split(/\r?\n/)
  let i = 0
  while (i < lines.length) {
    const line = lines[i]
    if (!line.trim() || line.trim().startsWith('#')) {
      i++
      continue
    }
    const kv = line.match(/^([A-Za-z0-9_-]+):\s*(.*)$/)
    if (!kv) {
      i++
      continue
    }
    const key = kv[1]
    const rest = kv[2].trim()
    if (rest === '>' || rest === '>-' || rest === '|' || rest === '|-') {
      const parts = []
      i++
      while (i < lines.length && (/^\s+/.test(lines[i]) || lines[i].trim() === '')) {
        parts.push(lines[i].trim())
        i++
      }
      data[key] = parts.filter(Boolean).join(' ')
      continue
    }
    if (rest.startsWith('[') && rest.endsWith(']')) {
      data[key] = rest
        .slice(1, -1)
        .split(',')
        .map((s) => unquote(s))
        .filter(Boolean)
      i++
      continue
    }
    if (rest === '') {
      const items = []
      i++
      while (i < lines.length && /^\s+-\s+/.test(lines[i])) {
        items.push(unquote(lines[i].replace(/^\s+-\s+/, '')))
        i++
      }
      data[key] = items
      continue
    }
    data[key] = unquote(rest)
    i++
  }
  return data
}

function walkPosts(baseDir, lang) {
  const out = []
  if (!existsSync(baseDir)) return out
  for (const yearDir of readdirSync(baseDir, { withFileTypes: true })) {
    if (!yearDir.isDirectory() || !/^2\d{3}$/.test(yearDir.name)) continue
    const fullYear = path.join(baseDir, yearDir.name)
    for (const file of readdirSync(fullYear, { withFileTypes: true })) {
      if (!file.isFile() || !file.name.endsWith('.md')) continue
      const fullPath = path.join(fullYear, file.name)
      const slug = file.name.replace(/\.md$/, '')
      const fm = parseFrontmatter(readFileSync(fullPath, 'utf8'))
      if (fm.draft === 'true' || fm.draft === true) continue
      out.push({
        lang,
        slug,
        title: String(fm.title || slug),
        date: String(fm.date || '').slice(0, 10),
        order: fm.order !== undefined ? Number(fm.order) : null,
        readingTime: String(fm.readingTime || (lang === 'zh' ? '深度长文' : 'Engineering')),
        tags: Array.isArray(fm.tags) ? fm.tags : [],
      })
    }
  }
  return out
}

function escapeXml(s) {
  return s
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;')
}

/** Approximate glyph width in ems for mixed CJK + Latin proportional bold text. */
function estimateEmWidth(text) {
  let w = 0
  for (const ch of text) {
    const cp = ch.codePointAt(0)
    if (cp > 0x2e80) w += 1.0
    else if (ch === ' ') w += 0.28
    else if ('ilIj1.,:;|!'.includes(ch)) w += 0.32
    else if ('mwMW@'.includes(ch)) w += 0.85
    else if (ch >= 'A' && ch <= 'Z') w += 0.68
    else w += 0.56
  }
  return w
}

function wrapTitle(text, fontSize, maxPx, maxLines = 3) {
  const noStart = new Set('、，。；：！？）》】”’.,;:!?)')
  const tokens = []
  let buf = ''
  for (const ch of text) {
    const cp = ch.codePointAt(0)
    if (noStart.has(ch) && !buf && tokens.length > 0) {
      tokens[tokens.length - 1] += ch
    } else if (cp > 0x2e80) {
      if (buf) {
        tokens.push(buf)
        buf = ''
      }
      tokens.push(ch)
    } else if (ch === ' ') {
      if (buf) {
        tokens.push(buf)
        buf = ''
      }
      tokens.push(' ')
    } else {
      buf += ch
    }
  }
  if (buf) tokens.push(buf)

  const lines = []
  let cur = ''
  for (const tok of tokens) {
    if (tok === ' ' && !cur) continue
    const cand = cur + tok
    if (estimateEmWidth(cand) * fontSize <= maxPx) {
      cur = cand
    } else {
      if (cur.trim()) lines.push(cur.trimEnd())
      cur = tok === ' ' ? '' : tok
      if (lines.length === maxLines) break
    }
  }
  if (lines.length < maxLines && cur.trim()) lines.push(cur.trimEnd())

  const consumed = lines.join('').replace(/\s+/g, '').length
  const total = text.replace(/\s+/g, '').length
  if (lines.length === maxLines && consumed < total) {
    let last = lines[lines.length - 1]
    while (last.length > 1 && estimateEmWidth(last + '…') * fontSize > maxPx) {
      last = last.slice(0, -1)
    }
    if (/[A-Za-z0-9]$/.test(last) && last.includes(' ')) {
      last = last.slice(0, last.lastIndexOf(' '))
    }
    lines[lines.length - 1] = last.replace(/[\s,;:·—-]+$/, '') + '…'
  }
  return lines
}

function buildSvg(post, portraitDataUri) {
  const isZh = post.lang === 'zh'
  const sansBold = isZh
    ? "'Noto Sans CJK SC', 'Noto Sans', Inter, sans-serif"
    : "'Noto Sans', Inter, 'Noto Sans CJK SC', sans-serif"
  const monoFont = "'JetBrains Mono', 'DejaVu Sans Mono', monospace"
  const blogUrl = isZh ? 'goosedb.org/zh/blog' : 'goosedb.org/blog'
  const kicker =
    post.order !== null && Number.isFinite(post.order)
      ? `ENGINEERING BLOG  /  #${String(post.order).padStart(2, '0')}`
      : 'ENGINEERING BLOG'

  // Pick largest clean headline size that fits within 1, 2, or 3 lines (4th fallback for long titles)
  const maxW = 664
  const sizes = isZh ? [56, 48, 40, 34] : [56, 48, 41, 35]
  let chosenSize = sizes[0]
  let lines = wrapTitle(post.title, chosenSize, maxW, 4)
  if (lines.length === 2) {
    chosenSize = sizes[1]
    lines = wrapTitle(post.title, chosenSize, maxW, 4)
  }
  if (lines.length >= 3) {
    chosenSize = sizes[2]
    lines = wrapTitle(post.title, chosenSize, maxW, 4)
    if (lines.length > 3) {
      chosenSize = sizes[3]
      lines = wrapTitle(post.title, chosenSize, maxW, 3)
    }
  }

  const lineH = Math.round(chosenSize * 1.28)
  const totalH = lineH * lines.length
  const titleStartY = 204 + Math.max(0, Math.floor((210 - totalH) / 2)) + Math.round(chosenSize * 0.82)

  const titleSvg = lines
    .map(
      (line, idx) =>
        `<text x="66" y="${titleStartY + idx * lineH}" font-family="${sansBold}" font-size="${chosenSize}" font-weight="700" fill="#F7F8FA">${escapeXml(line)}</text>`,
    )
    .join('\n  ')

  // Tag pills (up to 3)
  let px = 66
  const pillY = 456
  const pillH = 38
  const pillCy = pillY + 20
  const pillsSvg = post.tags
    .slice(0, 3)
    .map((tag, idx) => {
      const label = `#${tag}`
      const pw = Math.round(label.length * 9.2 + 34)
      const bg = idx === 0 ? '#2A160E' : '#16181D'
      const border = idx === 0 ? '#843A16' : '#323844'
      const fg = idx === 0 ? '#FF7630' : '#C6CCD8'
      const el = `<rect x="${px}" y="${pillY}" width="${pw}" height="${pillH}" rx="19" fill="${bg}" stroke="${border}" stroke-width="1"/>
  <text x="${px + Math.round(pw / 2)}" y="${pillCy}" text-anchor="middle" dominant-baseline="central" font-family="${monoFont}" font-size="15" fill="${fg}">${escapeXml(label)}</text>`
      px += pw + 12
      return el
    })
    .join('\n  ')

  const reading = post.readingTime || (isZh ? '技术博客' : 'Engineering')

  return `<svg xmlns="http://www.w3.org/2000/svg" width="1200" height="630" viewBox="0 0 1200 630">
  <defs>
    <linearGradient id="bg" x1="0" y1="0" x2="1" y2="0">
      <stop offset="0%" stop-color="#0F1113"/>
      <stop offset="100%" stop-color="#080A0C"/>
    </linearGradient>
    <linearGradient id="topbar" x1="0" y1="0" x2="1" y2="0">
      <stop offset="0%" stop-color="#FF5C00"/>
      <stop offset="72%" stop-color="#551E00"/>
      <stop offset="100%" stop-color="#080A0C"/>
    </linearGradient>
  </defs>

  <rect width="1200" height="630" fill="url(#bg)"/>
  <image href="${portraitDataUri}" x="708" y="26" width="528" height="528" preserveAspectRatio="xMidYMid slice"/>
  <rect width="1200" height="4" fill="url(#topbar)"/>

  <!-- GooseDB header lockup -->
  <g transform="translate(64, 42) scale(1.16)">
    <path d="M23.8 5.9 C25.9 6.6 28.2 7.3 30.3 8.1 C31.0 8.3 31.0 9.1 30.3 9.3 C28.6 9.8 26.4 9.8 24.0 9.7 C23.4 8.5 23.4 7.1 23.8 5.9 Z" fill="#FF5C00"/>
    <path fill-rule="evenodd" clip-rule="evenodd" d="M24.2 6.0 C23.3 3.9 21.5 2.8 19.4 2.8 C16.8 2.8 15.2 4.7 15.4 7.2 C15.6 9.5 17.0 11.4 16.8 14.4 C16.6 17.8 13.8 20.0 9.6 20.4 C6.6 20.6 4.0 19.8 2.2 18.6 C1.6 18.2 1.2 18.8 1.6 19.6 C3.0 22.8 6.0 26.8 11.4 28.4 C16.8 30.0 22.8 29.2 26.0 25.8 C28.0 23.6 27.8 20.4 25.0 18.2 C22.2 16.2 20.8 14.2 21.2 12.0 C21.6 10.4 22.7 9.8 24.4 9.7 Z M19.3 6.0 a1.15 1.15 0 1 1 2.3 0 a1.15 1.15 0 1 1 -2.3 0 Z" fill="#F4F5F7"/>
  </g>
  <text x="114" y="69" font-family="'Noto Sans', Inter, sans-serif" font-size="25" font-weight="700" fill="#F4F5F7">Goose<tspan fill="#FF5C00">DB</tspan></text>
  <line x1="242" y1="50" x2="242" y2="72" stroke="#323844" stroke-width="2"/>
  <text x="260" y="67" font-family="${monoFont}" font-size="17" fill="#808896">${blogUrl}</text>

  <!-- Kicker -->
  <circle cx="72" cy="166" r="4.5" fill="#FF5C00"/>
  <text x="88" y="166" dominant-baseline="central" font-family="${monoFont}" font-size="14" font-weight="700" letter-spacing="0.06em" fill="#A6AEBC">${escapeXml(kicker)}</text>

  <!-- Headline -->
  ${titleSvg}

  <!-- Tag pills -->
  ${pillsSvg}

  <!-- Footer strip -->
  <rect x="0" y="554" width="1200" height="76" fill="#0C0E11"/>
  <line x1="0" y1="554" x2="1200" y2="554" stroke="#1E222B" stroke-width="1"/>
  <text x="66" y="592" dominant-baseline="central" font-family="${monoFont}" font-size="15" font-weight="700" fill="#FF5C00">01</text>
  <text x="96" y="592" dominant-baseline="central" font-family="'Noto Sans', Inter, sans-serif" font-size="16" font-weight="700" fill="#E0E4EC">${escapeXml(post.date || '2026')}</text>
  <text x="330" y="592" dominant-baseline="central" font-family="${monoFont}" font-size="15" font-weight="700" fill="#FF5C00">02</text>
  <text x="360" y="592" dominant-baseline="central" font-family="${sansBold}" font-size="16" font-weight="700" fill="#E0E4EC">${escapeXml(reading)}</text>
  <text x="610" y="592" dominant-baseline="central" font-family="${monoFont}" font-size="15" font-weight="700" fill="#FF5C00">03</text>
  <text x="640" y="592" dominant-baseline="central" font-family="'Noto Sans', Inter, sans-serif" font-size="16" font-weight="700" fill="#E0E4EC">GooseDB</text>
</svg>`
}

async function main() {
  const portraitDataUri = `data:image/png;base64,${readFileSync(portraitPath).toString('base64')}`
  const fontFiles = await resolveFontFiles()
  mkdirSync(outDir, { recursive: true })

  const posts = [
    ...walkPosts(path.join(docsRoot, 'blog'), 'en'),
    ...walkPosts(path.join(docsRoot, 'zh', 'blog'), 'zh'),
  ]

  let count = 0
  for (const post of posts) {
    const svg = buildSvg(post, portraitDataUri)
    const resvg = new Resvg(svg, {
      fitTo: { mode: 'width', value: 1200 },
      font: {
        fontFiles,
        loadSystemFonts: false,
      },
    })
    const pngData = resvg.render().asPng()
    const target = path.join(outDir, `${post.lang}-${post.slug}.png`)
    writeFileSync(target, pngData)
    count++
  }
  console.log(`gen-blog-og: generated ${count} OG preview images in ${path.relative(docsRoot, outDir)}`)
}

main().catch((err) => {
  console.error('gen-blog-og failed:', err)
  process.exit(1)
})
