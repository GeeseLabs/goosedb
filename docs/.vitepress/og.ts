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

// Build-time generator for deterministic 1200x630 Open Graph PNG cards for every
// English and Chinese blog post under docs/blog/2xxx/ and docs/zh/blog/2xxx/.

import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { inflateSync } from 'node:zlib'
import { Resvg } from '@resvg/resvg-js'
import { createContentLoader, type SiteConfig } from 'vitepress'
import { normalizeDate, normalizeList } from './blog'
import { blogPostOgPath } from './seo'

const __dirname = path.dirname(fileURLToPath(import.meta.url))
const docsRoot = path.resolve(__dirname, '..')
const portraitPath = path.join(__dirname, 'assets', 'goose-og-portrait.png')

interface OgPost {
  rel: string
  lang: 'en' | 'zh'
  slug: string
  title: string
  summary: string
  date: string
  order: number | null
  readingTime: string
  tags: string[]
}

/**
 * Convert a WOFF 1.0 font buffer (from @fontsource/* in node_modules) into a
 * standard SFNT (TTF/OTF) buffer consumable by resvg/fontdb with zero network
 * dependency and zero committed font binaries.
 */
function woffToSfnt(buf: Buffer): Buffer {
  if (buf.length < 44 || buf.readUInt32BE(0) !== 0x774f4646) {
    throw new Error('Expected WOFF 1.0 font buffer')
  }
  const flavor = buf.readUInt32BE(4)
  const numTables = buf.readUInt16BE(12)
  const totalSfntSize = buf.readUInt32BE(16)
  const out = Buffer.alloc(totalSfntSize)

  out.writeUInt32BE(flavor, 0)
  out.writeUInt16BE(numTables, 4)
  let entrySelector = 0
  while (1 << (entrySelector + 1) <= numTables) entrySelector++
  const searchRange = (1 << entrySelector) * 16
  out.writeUInt16BE(searchRange, 6)
  out.writeUInt16BE(entrySelector, 8)
  out.writeUInt16BE(numTables * 16 - searchRange, 10)

  let dataOffset = 12 + numTables * 16
  for (let i = 0; i < numTables; i++) {
    const rec = 44 + i * 20
    const tag = buf.subarray(rec, rec + 4)
    const offset = buf.readUInt32BE(rec + 4)
    const compLen = buf.readUInt32BE(rec + 8)
    const origLen = buf.readUInt32BE(rec + 12)
    const origChecksum = buf.readUInt32BE(rec + 16)

    const outRec = 12 + i * 16
    tag.copy(out, outRec)
    out.writeUInt32BE(origChecksum, outRec + 4)
    out.writeUInt32BE(dataOffset, outRec + 8)
    out.writeUInt32BE(origLen, outRec + 12)

    const slice = buf.subarray(offset, offset + compLen)
    const tableData = compLen < origLen ? inflateSync(slice) : slice
    tableData.copy(out, dataOffset)
    dataOffset += (origLen + 3) & ~3
  }
  return out
}

const BUNDLED_WOFF_FONTS = [
  {
    pkgPath: '@fontsource/inter/files/inter-latin-400-normal.woff',
    outName: 'Inter-Regular.ttf',
  },
  {
    pkgPath: '@fontsource/inter/files/inter-latin-700-normal.woff',
    outName: 'Inter-Bold.ttf',
  },
  {
    pkgPath: '@fontsource/jetbrains-mono/files/jetbrains-mono-latin-400-normal.woff',
    outName: 'JetBrainsMono-Regular.ttf',
  },
  {
    pkgPath: '@fontsource/jetbrains-mono/files/jetbrains-mono-latin-700-normal.woff',
    outName: 'JetBrainsMono-Bold.ttf',
  },
]

const CJK_FONT_SPECS = [
  {
    name: 'NotoSansCJKsc-Bold.otf',
    localCandidates: [
      '/usr/share/fonts/opentype/noto/NotoSansCJK-Bold.ttc',
      '/usr/share/fonts/noto-cjk/NotoSansCJK-Bold.ttc',
      '/usr/share/fonts/google-noto-cjk/NotoSansCJK-Bold.ttc',
    ],
    url: 'https://cdn.jsdelivr.net/gh/notofonts/noto-cjk@main/Sans/OTF/SimplifiedChinese/NotoSansCJKsc-Bold.otf',
  },
  {
    name: 'NotoSansCJKsc-Regular.otf',
    localCandidates: [
      '/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc',
      '/usr/share/fonts/noto-cjk/NotoSansCJK-Regular.ttc',
      '/usr/share/fonts/google-noto-cjk/NotoSansCJK-Regular.ttc',
    ],
    url: 'https://cdn.jsdelivr.net/gh/notofonts/noto-cjk@main/Sans/OTF/SimplifiedChinese/NotoSansCJKsc-Regular.otf',
  },
]

async function resolveFontFiles(cacheDir: string, needCjk: boolean): Promise<string[]> {
  const fontCacheDir = path.join(cacheDir, 'og-fonts')
  mkdirSync(fontCacheDir, { recursive: true })
  const files: string[] = []

  // 1. Always load bundled Inter + JetBrains Mono directly from node_modules (zero network).
  const nodeModules = path.join(docsRoot, 'node_modules')
  for (const spec of BUNDLED_WOFF_FONTS) {
    const srcPath = path.join(nodeModules, spec.pkgPath)
    if (!existsSync(srcPath)) {
      throw new Error(`Missing bundled font ${srcPath}; run npm ci in docs/`)
    }
    const cachedTtf = path.join(fontCacheDir, spec.outName)
    if (!existsSync(cachedTtf)) {
      writeFileSync(cachedTtf, woffToSfnt(readFileSync(srcPath)))
    }
    files.push(cachedTtf)
  }

  // 2. Load CJK font for Chinese posts (system Noto Sans CJK first, cached CDN fallback).
  if (needCjk) {
    for (const spec of CJK_FONT_SPECS) {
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
        writeFileSync(cached, Buffer.from(await resp.arrayBuffer()))
        files.push(cached)
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err)
        console.warn(`og: warning: could not fetch ${spec.name}: ${msg}`)
      }
    }
  }

  return files
}

function escapeXml(value: string): string {
  return value
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;')
}

/** Conservative glyph width estimate (in ems) for mixed CJK + Latin proportional text. */
function estimateEmWidth(text: string, bold: boolean): number {
  const scale = bold ? 1.05 : 0.98
  let w = 0
  for (const ch of text) {
    const cp = ch.codePointAt(0) ?? 0
    if (cp > 0x2e80) w += 1.02
    else if (ch === ' ') w += 0.27
    else if ('ilIj1.,:;|!`\'"'.includes(ch)) w += 0.34
    else if ('ftJr()-[]/'.includes(ch)) w += 0.42
    else if ('mwMW@%—'.includes(ch)) w += 0.88
    else if (ch >= 'A' && ch <= 'Z') w += 0.72
    else w += 0.58
  }
  return w * scale
}

function tokenize(text: string): string[] {
  const noStart = new Set('、，。；：！？）》】”’.,;:!?)')
  const tokens: string[] = []
  let buf = ''
  for (const ch of text) {
    const cp = ch.codePointAt(0) ?? 0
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
  return tokens
}

function wrapText(
  text: string,
  fontSize: number,
  maxPx: number,
  maxLines: number,
  bold: boolean,
): { lines: string[]; truncated: boolean } {
  const cleaned = text.replace(/\s+/g, ' ').trim()
  if (!cleaned) return { lines: [], truncated: false }
  const tokens = tokenize(cleaned)
  const lines: string[] = []
  let cur = ''

  for (const tok of tokens) {
    if (tok === ' ' && !cur) continue
    const cand = cur + tok
    if (estimateEmWidth(cand, bold) * fontSize <= maxPx) {
      cur = cand
    } else {
      if (cur.trim()) {
        lines.push(cur.trimEnd())
      } else {
        // Single token wider than maxPx: push it as-is so we never drop content silently.
        lines.push(tok)
        cur = ''
        if (lines.length === maxLines) break
        continue
      }
      cur = tok === ' ' ? '' : tok
      if (lines.length === maxLines) break
    }
  }
  if (lines.length < maxLines && cur.trim()) {
    lines.push(cur.trimEnd())
  }

  const consumed = lines.join('').replace(/\s+/g, '').length
  const total = cleaned.replace(/\s+/g, '').length
  const truncated = consumed < total

  if (truncated && lines.length > 0) {
    let last = lines[lines.length - 1]
    while (last.length > 1 && estimateEmWidth(`${last}…`, bold) * fontSize > maxPx) {
      last = last.slice(0, -1)
    }
    if (/[A-Za-z0-9]$/.test(last) && last.includes(' ')) {
      last = last.slice(0, last.lastIndexOf(' '))
    }
    lines[lines.length - 1] = `${last.replace(/[\s,;:·—\-，、；：]+$/, '')}…`
  }

  return { lines, truncated }
}

function pickTitleLayout(title: string, isZh: boolean, maxPx: number): { fontSize: number; lines: string[] } {
  const candidates = isZh ? [50, 44, 38, 34, 30] : [50, 44, 38, 34, 30]
  for (const fontSize of candidates) {
    const res = wrapText(title, fontSize, maxPx, 3, true)
    if (!res.truncated) {
      return { fontSize, lines: res.lines }
    }
  }
  const fallbackSize = candidates[candidates.length - 1]
  return { fontSize: fallbackSize, lines: wrapText(title, fallbackSize, maxPx, 3, true).lines }
}

function buildSvg(post: OgPost, portraitDataUri: string): string {
  const isZh = post.lang === 'zh'
  const sansFont = isZh
    ? "'Noto Sans CJK SC', 'Inter', 'JetBrains Mono', sans-serif"
    : "'Inter', 'JetBrains Mono', 'Noto Sans CJK SC', sans-serif"
  const monoFont = "'JetBrains Mono', 'Noto Sans CJK SC', monospace"

  const headerSection = isZh ? '博客' : 'Blog'
  const reading = post.readingTime || (isZh ? '深度长文' : 'Engineering')
  const kickerParts: string[] = []
  if (post.date) kickerParts.push(post.date)
  if (reading) kickerParts.push(isZh ? reading : reading.toUpperCase())
  const kicker = kickerParts.join('  ·  ') || (isZh ? '工程博客' : 'ENGINEERING BLOG')

  // Headline: up to 3 lines, auto-sized to never overflow or clip.
  const titleMaxW = 650
  const { fontSize: titleSize, lines: titleLines } = pickTitleLayout(post.title, isZh, titleMaxW)
  const titleLineH = Math.round(titleSize * (isZh ? 1.32 : 1.22))
  const titleBlockH = titleLineH * titleLines.length

  // Concise 1-2 line summary subtitle directly below the title.
  const summarySize = isZh ? 19 : 20
  const summaryLineH = isZh ? 30 : 29
  const { lines: summaryLines } = wrapText(post.summary, summarySize, 640, 2, false)
  const summaryGap = summaryLines.length > 0 ? 22 : 0
  const summaryBlockH = summaryLines.length > 0 ? summaryLineH * summaryLines.length : 0

  // Vertically balance title + summary inside the hero body (y = 166 .. 528).
  const bodyTop = 168
  const bodyHeight = 354
  const totalBlockH = titleBlockH + summaryGap + summaryBlockH
  const blockStartY = bodyTop + Math.max(0, Math.round((bodyHeight - totalBlockH) * 0.42))

  const titleFirstBaseline = blockStartY + Math.round(titleSize * 0.84)
  const titleSvg = titleLines
    .map((line, idx) => {
      const letterSpacing = isZh ? '' : ' letter-spacing="-0.02em"'
      return `<text x="66" y="${titleFirstBaseline + idx * titleLineH}" font-family="${sansFont}" font-size="${titleSize}" font-weight="700"${letterSpacing} fill="#F7F8FA">${escapeXml(line)}</text>`
    })
    .join('\n  ')

  const summaryFirstBaseline = blockStartY + titleBlockH + summaryGap + Math.round(summarySize * 0.82)
  const summarySvg = summaryLines
    .map(
      (line, idx) =>
        `<text x="66" y="${summaryFirstBaseline + idx * summaryLineH}" font-family="${sansFont}" font-size="${summarySize}" font-weight="400" fill="#9CA5B4">${escapeXml(line)}</text>`,
    )
    .join('\n  ')

  // Bottom bar tag pills (left side, capped before right-aligned site/handle).
  let px = 66
  const pillY = 571
  const pillH = 36
  const pillCy = pillY + Math.round(pillH / 2)
  const maxTagRight = 760
  const pills: string[] = []
  for (let idx = 0; idx < Math.min(post.tags.length, 3); idx++) {
    const label = `#${post.tags[idx]}`
    const pw = Math.round(label.length * 9.0 + 30)
    if (px + pw > maxTagRight) break
    const bg = idx === 0 ? '#2A160E' : '#16181D'
    const border = idx === 0 ? '#843A16' : '#323844'
    const fg = idx === 0 ? '#FF7630' : '#C6CCD8'
    pills.push(
      `<rect x="${px}" y="${pillY}" width="${pw}" height="${pillH}" rx="18" fill="${bg}" stroke="${border}" stroke-width="1"/>\n  <text x="${px + Math.round(pw / 2)}" y="${pillCy}" text-anchor="middle" dominant-baseline="central" font-family="${monoFont}" font-size="14" font-weight="700" fill="${fg}">${escapeXml(label)}</text>`,
    )
    px += pw + 10
  }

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
    <linearGradient id="portraitFade" x1="0" y1="0" x2="1" y2="0">
      <stop offset="0%" stop-color="#0D0F12" stop-opacity="1"/>
      <stop offset="45%" stop-color="#0B0D10" stop-opacity="0.72"/>
      <stop offset="100%" stop-color="#080A0C" stop-opacity="0"/>
    </linearGradient>
  </defs>

  <rect width="1200" height="630" fill="url(#bg)"/>
  <image href="${portraitDataUri}" x="716" y="24" width="516" height="516" preserveAspectRatio="xMidYMid slice"/>
  <rect x="660" y="20" width="170" height="528" fill="url(#portraitFade)"/>
  <rect width="1200" height="4" fill="url(#topbar)"/>

  <!-- Top bar: GooseDB Blog -->
  <g transform="translate(66, 42) scale(1.12)">
    <path d="M23.8 5.9 C25.9 6.6 28.2 7.3 30.3 8.1 C31.0 8.3 31.0 9.1 30.3 9.3 C28.6 9.8 26.4 9.8 24.0 9.7 C23.4 8.5 23.4 7.1 23.8 5.9 Z" fill="#FF5C00"/>
    <path fill-rule="evenodd" clip-rule="evenodd" d="M24.2 6.0 C23.3 3.9 21.5 2.8 19.4 2.8 C16.8 2.8 15.2 4.7 15.4 7.2 C15.6 9.5 17.0 11.4 16.8 14.4 C16.6 17.8 13.8 20.0 9.6 20.4 C6.6 20.6 4.0 19.8 2.2 18.6 C1.6 18.2 1.2 18.8 1.6 19.6 C3.0 22.8 6.0 26.8 11.4 28.4 C16.8 30.0 22.8 29.2 26.0 25.8 C28.0 23.6 27.8 20.4 25.0 18.2 C22.2 16.2 20.8 14.2 21.2 12.0 C21.6 10.4 22.7 9.8 24.4 9.7 Z M19.3 6.0 a1.15 1.15 0 1 1 2.3 0 a1.15 1.15 0 1 1 -2.3 0 Z" fill="#F4F5F7"/>
  </g>
  <text x="114" y="68" font-family="'Inter', sans-serif" font-size="25" font-weight="700" letter-spacing="-0.02em" fill="#F4F5F7">Goose<tspan fill="#FF5C00">DB</tspan></text>
  <line x1="238" y1="49" x2="238" y2="71" stroke="#323844" stroke-width="2"/>
  <text x="256" y="67" font-family="${sansFont}" font-size="20" font-weight="400" fill="#9CA5B4">${headerSection}</text>

  <!-- Date & reading time kicker -->
  <circle cx="72" cy="134" r="4.5" fill="#FF5C00"/>
  <text x="88" y="134" dominant-baseline="central" font-family="${monoFont}" font-size="14" font-weight="700" letter-spacing="0.06em" fill="#A6AEBC">${escapeXml(kicker)}</text>

  <!-- Article headline -->
  ${titleSvg}

  <!-- Concise summary subtitle -->
  ${summarySvg}

  <!-- Bottom bar: tags + goosedb.org / @GeeseLabs -->
  <rect x="0" y="548" width="1200" height="82" fill="#0C0E11"/>
  <line x1="0" y1="548" x2="1200" y2="548" stroke="#1E222B" stroke-width="1"/>
  ${pills.join('\n  ')}
  <text x="1134" y="589" text-anchor="end" dominant-baseline="central" font-family="${monoFont}" font-size="16" font-weight="700"><tspan fill="#E2E8F0">goosedb.org</tspan><tspan fill="#4B5563">  ·  </tspan><tspan fill="#FF7630">@GeeseLabs</tspan></text>
</svg>`
}

async function loadBlogPosts(): Promise<OgPost[]> {
  const [enRaw, zhRaw] = await Promise.all([
    createContentLoader('blog/2*/**/*.md', { excerpt: false }).load(),
    createContentLoader('zh/blog/2*/**/*.md', { excerpt: false }).load(),
  ])

  const toPost = (item: (typeof enRaw)[number], lang: 'en' | 'zh'): OgPost => {
    const cleanUrl = item.url.replace(/\.html$/, '').replace(/^\//, '')
    const rel = `${cleanUrl}.md`
    const slug = path.basename(cleanUrl)
    const fm = item.frontmatter
    return {
      rel,
      lang,
      slug,
      title: String(fm.title ?? slug),
      summary: String(fm.summary ?? fm.description ?? '').trim(),
      date: normalizeDate(fm.date),
      order: typeof fm.order === 'number' ? fm.order : null,
      readingTime: fm.readingTime ? String(fm.readingTime) : '',
      tags: normalizeList(fm.tags),
    }
  }

  return [...enRaw.map((p) => toPost(p, 'en')), ...zhRaw.map((p) => toPost(p, 'zh'))]
}

/** Generate 1200x630 PNG OG images for every EN and ZH blog post into outDir/og/blog/. */
export async function writeBlogOgImages(config: SiteConfig): Promise<void> {
  const posts = await loadBlogPosts()
  if (posts.length === 0) return

  const portraitDataUri = `data:image/png;base64,${readFileSync(portraitPath).toString('base64')}`
  const needCjk = posts.some((p) => p.lang === 'zh')
  const fontFiles = await resolveFontFiles(config.cacheDir, needCjk)

  const seenTargets = new Set<string>()
  for (const post of posts) {
    const relOut = blogPostOgPath(post.rel).replace(/^\//, '')
    if (seenTargets.has(relOut)) {
      throw new Error(`Duplicate blog OG image target path: ${relOut} (from ${post.rel})`)
    }
    seenTargets.add(relOut)

    const svg = buildSvg(post, portraitDataUri)
    const resvg = new Resvg(svg, {
      fitTo: { mode: 'width', value: 1200 },
      font: {
        fontFiles,
        loadSystemFonts: false,
      },
    })
    const pngData = resvg.render().asPng()
    const target = path.join(config.outDir, relOut)
    mkdirSync(path.dirname(target), { recursive: true })
    writeFileSync(target, pngData)
  }

  console.log(`og: generated ${posts.length} per-post 1200x630 PNG cards in ${path.relative(docsRoot, path.join(config.outDir, 'og', 'blog'))}`)
}
