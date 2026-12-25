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

// Per-page search and AI-answer metadata: canonical + hreflang, Open Graph,
// JSON-LD, sitemap alternates, and llms.txt / llms-full.txt.

import { mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import path from 'node:path'
import type { HeadConfig, PageData, SiteConfig, TransformContext } from 'vitepress'
import { AUTHORS } from '../blog/authors'
import { normalizeDate, normalizeList } from './blog'

export const SITE = 'https://goosedb.org'
const REPO = 'https://github.com/GeeseLabs/GooseDB'
const OG_IMAGE = `${SITE}/og-image-1200x630.png?v=2`
const DEFAULT_OG_ALT = 'GooseDB by GeeseLabs — Fast SQL for open data'
const TWITTER_SITE = '@GeeseLabs'

/** `zh/blog/2026/x.md` -> `/zh/blog/2026/x`, `zh/index.md` -> `/zh/` (cleanUrls). */
export function pagePath(relativePath: string): string {
  const p = relativePath.replace(/\.md$/, '')
  if (p === 'index') return '/'
  if (p.endsWith('/index')) return `/${p.slice(0, -'index'.length)}`
  return `/${p}`
}

function isZhPath(relativePath: string): boolean {
  return relativePath.startsWith('zh/')
}

/** The same page in the other language, if it exists. */
function counterpart(relativePath: string, pages: Set<string>): string | undefined {
  const other = isZhPath(relativePath) ? relativePath.slice(3) : `zh/${relativePath}`
  return pages.has(other) ? other : undefined
}

export function isBlogPost(relativePath: string): boolean {
  return /^(zh\/)?blog\/2\d{3}\//.test(relativePath)
}

/** Root-relative path to the build-generated 1200x630 PNG card for a blog post. */
export function blogPostOgPath(relativePath: string): string {
  const slug = path.basename(relativePath, '.md')
  return isZhPath(relativePath) ? `/og/blog/zh/${slug}.png` : `/og/blog/${slug}.png`
}

function resolveOgImage(pageData: PageData, title: string, post: boolean): { url: string; alt: string } {
  const fm = pageData.frontmatter ?? {}
  const explicitRaw = fm.ogImage ?? fm.image
  const explicit = typeof explicitRaw === 'string' ? explicitRaw.trim() : ''
  const explicitAlt = typeof fm.ogImageAlt === 'string' ? fm.ogImageAlt.trim() : ''

  if (explicit) {
    const url = /^https?:\/\//i.test(explicit)
      ? explicit
      : `${SITE}${explicit.startsWith('/') ? explicit : `/${explicit}`}`
    return { url, alt: explicitAlt || (post ? title : DEFAULT_OG_ALT) }
  }
  if (post) {
    return { url: `${SITE}${blogPostOgPath(pageData.relativePath)}`, alt: explicitAlt || title }
  }
  return { url: OG_IMAGE, alt: explicitAlt || DEFAULT_OG_ALT }
}

export function isDraft(pageData: Pick<PageData, 'frontmatter'>): boolean {
  return pageData.frontmatter?.draft === true
}

function jsonLd(data: unknown): HeadConfig {
  // `<` is escaped so a title can never close the script element.
  return ['script', { type: 'application/ld+json' }, JSON.stringify(data).replace(/</g, '\\u003c')]
}

function pageDescription(ctx: TransformContext): string {
  const fm = ctx.pageData.frontmatter
  const summary = String(fm.summary ?? '').trim()
  return summary || ctx.pageData.description || ctx.siteData.description || ''
}

export function seoHead(ctx: TransformContext): HeadConfig[] {
  const { pageData, siteConfig } = ctx
  const rel = pageData.relativePath
  if (!rel || pageData.isNotFound || rel === '404.md') return []

  const head: HeadConfig[] = []
  const pages = new Set(siteConfig.pages)
  const zh = isZhPath(rel)
  const url = `${SITE}${pagePath(rel)}`
  // Page title without the ' | GooseDB' suffix; og:site_name carries the site name.
  const title = pageData.title || ctx.siteData.title
  const description = pageDescription(ctx)
  const post = isBlogPost(rel)

  if (isDraft(pageData)) {
    head.push(['meta', { name: 'robots', content: 'noindex, nofollow' }])
  }

  head.push(['link', { rel: 'canonical', href: url }])
  const other = counterpart(rel, pages)
  if (other) {
    const enRel = zh ? other : rel
    const zhRel = zh ? rel : other
    head.push(
      ['link', { rel: 'alternate', hreflang: 'en', href: `${SITE}${pagePath(enRel)}` }],
      ['link', { rel: 'alternate', hreflang: 'zh-CN', href: `${SITE}${pagePath(zhRel)}` }],
      ['link', { rel: 'alternate', hreflang: 'x-default', href: `${SITE}${pagePath(enRel)}` }],
    )
  }

  const ogImage = resolveOgImage(pageData, title, post)

  head.push(
    ['meta', { property: 'og:type', content: post ? 'article' : 'website' }],
    ['meta', { property: 'og:url', content: url }],
    ['meta', { property: 'og:title', content: title }],
    ['meta', { property: 'og:description', content: description }],
    ['meta', { property: 'og:locale', content: zh ? 'zh_CN' : 'en_US' }],
    ['meta', { property: 'og:image', content: ogImage.url }],
    ['meta', { property: 'og:image:width', content: '1200' }],
    ['meta', { property: 'og:image:height', content: '630' }],
    ['meta', { property: 'og:image:alt', content: ogImage.alt }],
    ['meta', { name: 'twitter:card', content: 'summary_large_image' }],
    ['meta', { name: 'twitter:site', content: TWITTER_SITE }],
    ['meta', { name: 'twitter:title', content: title }],
    ['meta', { name: 'twitter:description', content: description }],
    ['meta', { name: 'twitter:image', content: ogImage.url }],
    ['meta', { name: 'twitter:image:alt', content: ogImage.alt }],
  )
  if (other) {
    head.push(['meta', { property: 'og:locale:alternate', content: zh ? 'en_US' : 'zh_CN' }])
  }

  const publisher = {
    '@type': 'Organization',
    name: 'GeeseLabs',
    url: SITE,
    logo: `${SITE}/brand/apple-touch-icon-180.png`,
    sameAs: ['https://github.com/GeeseLabs', REPO],
  }

  if (post) {
    const fm = pageData.frontmatter
    const date = normalizeDate(fm.date)
    const updated = fm.updated ? normalizeDate(fm.updated) : date
    if (date) head.push(['meta', { property: 'article:published_time', content: date }])
    if (updated) head.push(['meta', { property: 'article:modified_time', content: updated }])
    for (const tag of normalizeList(fm.tags)) head.push(['meta', { property: 'article:tag', content: tag }])

    const authors = normalizeList(fm.author).map((id) => {
      const a = AUTHORS[id]
      if (!a) return { '@type': 'Person', name: id }
      const name = zh && a.nameZh ? a.nameZh : a.name
      return id === 'goosedb-team'
        ? { '@type': 'Organization', name, url: SITE }
        : { '@type': 'Person', name, url: a.github }
    })
    head.push(
      jsonLd({
        '@context': 'https://schema.org',
        '@type': 'BlogPosting',
        headline: title,
        description,
        url,
        mainEntityOfPage: url,
        inLanguage: zh ? 'zh-CN' : 'en',
        image: ogImage.url,
        datePublished: date || undefined,
        dateModified: updated || undefined,
        keywords: normalizeList(fm.tags).join(', ') || undefined,
        author: authors.length ? authors : publisher,
        publisher,
      }),
      jsonLd({
        '@context': 'https://schema.org',
        '@type': 'BreadcrumbList',
        itemListElement: [
          { '@type': 'ListItem', position: 1, name: 'GooseDB', item: `${SITE}${zh ? '/zh/' : '/'}` },
          { '@type': 'ListItem', position: 2, name: zh ? '博客' : 'Blog', item: `${SITE}${zh ? '/zh/blog/' : '/blog/'}` },
          { '@type': 'ListItem', position: 3, name: title, item: url },
        ],
      }),
    )
  } else if (rel === 'index.md' || rel === 'zh/index.md') {
    head.push(
      jsonLd({
        '@context': 'https://schema.org',
        '@type': 'SoftwareSourceCode',
        name: 'GooseDB by GeeseLabs',
        alternateName: 'GooseDB',
        description,
        url: SITE,
        codeRepository: REPO,
        programmingLanguage: 'Rust',
        license: 'https://www.apache.org/licenses/LICENSE-2.0',
        inLanguage: zh ? 'zh-CN' : 'en',
        author: publisher,
        publisher,
      }),
      jsonLd({
        '@context': 'https://schema.org',
        '@type': 'WebSite',
        name: 'GooseDB by GeeseLabs',
        alternateName: 'GooseDB',
        url: SITE,
        publisher,
      }),
    )
  }

  return head
}

/** Blog posts use `summary` as the page description (meta description, search snippet). */
export function applySummaryDescription(pageData: PageData): void {
  const summary = String(pageData.frontmatter.summary ?? '').trim()
  if (summary && !pageData.frontmatter.description) pageData.description = summary
}

interface SitemapItem {
  url: string
  links?: { lang: string; url: string }[]
  [key: string]: unknown
}

/** Drop drafts and the 404 page from the sitemap; add en/zh-CN alternates. */
export function sitemapItems(items: SitemapItem[], siteConfig: SiteConfig): SitemapItem[] {
  const pages = siteConfig.pages
  const byUrl = new Map(pages.map((rel) => [pagePath(rel).replace(/^\//, ''), rel]))
  const drafts = new Set(pages.filter((rel) => readFrontmatter(siteConfig, rel).draft === true))
  const set = new Set(pages)
  return items
    .filter((item) => {
      const rel = byUrl.get(item.url.replace(/^https?:\/\/[^/]+\//, '').replace(/^\//, ''))
      return !(rel && (drafts.has(rel) || rel === '404.md'))
    })
    .map((item) => {
      const rel = byUrl.get(item.url.replace(/^https?:\/\/[^/]+\//, '').replace(/^\//, ''))
      const other = rel ? counterpart(rel, set) : undefined
      if (!rel || !other || drafts.has(other)) return item
      const enRel = isZhPath(rel) ? other : rel
      const zhRel = isZhPath(rel) ? rel : other
      return {
        ...item,
        links: [
          { lang: 'en', url: `${SITE}${pagePath(enRel)}` },
          { lang: 'zh-CN', url: `${SITE}${pagePath(zhRel)}` },
          { lang: 'x-default', url: `${SITE}${pagePath(enRel)}` },
        ],
      }
    })
}

interface Frontmatter {
  title?: string
  description?: string
  summary?: string
  draft?: boolean
  [key: string]: unknown
}

function readSource(siteConfig: SiteConfig, rel: string): string {
  return readFileSync(path.join(siteConfig.srcDir, rel), 'utf8')
}

/** Minimal frontmatter reader (flat `key: value` and `key: >-` blocks). */
function readFrontmatter(siteConfig: SiteConfig, rel: string): Frontmatter {
  const src = readSource(siteConfig, rel)
  const m = /^---\r?\n([\s\S]*?)\r?\n---/.exec(src)
  if (!m) return {}
  const out: Frontmatter = {}
  const lines = m[1].split(/\r?\n/)
  for (let i = 0; i < lines.length; i++) {
    const kv = /^([A-Za-z_][\w-]*):\s*(.*)$/.exec(lines[i])
    if (!kv) continue
    let value = kv[2].trim()
    if (/^[>|]-?$/.test(value)) {
      const block: string[] = []
      while (i + 1 < lines.length && /^\s+\S/.test(lines[i + 1])) block.push(lines[++i].trim())
      value = block.join(' ')
    }
    value = value.replace(/^(['"])(.*)\1$/, '$2')
    out[kv[1]] = value === 'true' ? true : value === 'false' ? false : value
  }
  return out
}

function stripFrontmatter(src: string): string {
  return src.replace(/^---\r?\n[\s\S]*?\r?\n---\r?\n?/, '')
}

function firstHeading(src: string): string | undefined {
  return /^#\s+(.+)$/m.exec(stripFrontmatter(src))?.[1]?.trim()
}

const SECTIONS: { prefix: string; title: string }[] = [
  { prefix: 'guide/', title: 'Guide' },
  { prefix: 'reference/', title: 'Reference' },
  { prefix: 'architecture/', title: 'Architecture' },
  { prefix: 'benchmarks/', title: 'Benchmarks' },
  { prefix: 'blog/', title: 'Blog' },
  { prefix: 'contributing/', title: 'Contributing' },
]

interface LlmsPage {
  rel: string
  url: string
  title: string
  description: string
  order: number
}

function llmsPages(siteConfig: SiteConfig): LlmsPage[] {
  return siteConfig.pages
    .filter((rel) => !isZhPath(rel) && rel !== '404.md' && rel !== 'index.md')
    .filter((rel) => !/(^|\/)tags\.md$/.test(rel))
    .map((rel) => {
      const fm = readFrontmatter(siteConfig, rel)
      if (fm.draft === true) return undefined
      const src = readSource(siteConfig, rel)
      const title = String(fm.title ?? firstHeading(src) ?? pagePath(rel))
      const description = String(fm.summary ?? fm.description ?? '').trim()
      const order = Number.isFinite(Number(fm.order)) ? Number(fm.order) : Number.MAX_SAFE_INTEGER
      return { rel, url: `${SITE}${pagePath(rel)}`, title, description, order }
    })
    .filter((p): p is LlmsPage => p !== undefined)
    // Series posts follow their `order` frontmatter (#0 first); everything else stays alphabetical.
    .sort((a, b) => a.order - b.order || a.rel.localeCompare(b.rel))
}

function cleanMarkdownBody(raw: string): string {
  let body = stripFrontmatter(raw)
    .replace(/^\s*<script\b[\s\S]*?<\/script>\s*$/gm, '')
    // Replace paired interactive Vue widget blocks with their caption text as a blockquote.
    .replace(
      /<([A-Z][\w]*)\b[^>]*>([\s\S]*?)<\/\1>/g,
      (_match, _tag, inner: string) => {
        const caption = inner.replace(/\s+/g, ' ').trim()
        return caption ? `\n> ${caption}\n` : ''
      },
    )
    .replace(/^\s*<([A-Z][\w]*)\b[^>]*\/>\s*$/gm, '')
    // Unwrap collapsible SQL blocks into plain Markdown.
    .replace(
      /<details\b[^>]*>\s*<summary>([\s\S]*?)<\/summary>([\s\S]*?)<\/details>/g,
      (_match, summary: string, inner: string) => {
        const label = summary.replace(/<[^>]+>/g, '').trim()
        const content = inner.trim()
        return label ? `\n**${label}**\n\n${content}\n` : `\n${content}\n`
      },
    )
    // Flatten formula divs into clean fenced/quoted blocks.
    .replace(
      /<div\s+class="blog-formula">([\s\S]*?)<\/div>/g,
      (_match, formula: string) => `\n\`\`\`text\n${formula.trim()}\n\`\`\`\n`,
    )
    // Convert HTML inline citations `<sup class="cite"><a href="#ref-1">[1]</a></sup>` -> `[1]`.
    .replace(/<sup\b[^>]*>\s*<a\b[^>]*>(\[\d+\])<\/a>\s*<\/sup>/g, '$1')
    // Convert `<ol class="blog-refs">` lists to clean numbered Markdown items.
    .replace(/<ol\s+class="blog-refs">([\s\S]*?)<\/ol>/g, (_match, inner: string) => {
      const items: string[] = []
      const liRe = /<li\b[^>]*>([\s\S]*?)<\/li>/g
      let m: RegExpExecArray | null
      let idx = 1
      while ((m = liRe.exec(inner)) !== null) {
        const text = m[1]
          .replace(/<a\b[^>]*href="([^"]+)"[^>]*>([\s\S]*?)<\/a>/g, (_a, href: string, label: string) => {
            const cleanLabel = label.replace(/<[^>]+>/g, '').trim()
            return cleanLabel && cleanLabel !== href ? `[${cleanLabel}](${href})` : href
          })
          .replace(/<(?:i|em)>([\s\S]*?)<\/(?:i|em)>/g, '*$1*')
          .replace(/<(?:b|strong)>([\s\S]*?)<\/(?:b|strong)>/g, '**$1**')
          .replace(/<[^>]+>/g, '')
          .replace(/\s+/g, ' ')
          .trim()
        if (text) items.push(`${idx++}. ${text}`)
      }
      return items.join('\n')
    })
    .replace(/<p\s+class="blog-foot">([\s\S]*?)<\/p>/g, (_match, inner: string) =>
      inner.replace(/<[^>]+>/g, '').trim(),
    )
    .replace(/\n{3,}/g, '\n\n')
    .trim()

  return body
}

function renderBlogMarkdown(siteConfig: SiteConfig, rel: string): string {
  const src = readSource(siteConfig, rel)
  const fm = readFrontmatter(siteConfig, rel)
  const title = String(fm.title ?? firstHeading(src) ?? pagePath(rel))
  const date = normalizeDate(fm.date)
  const summary = String(fm.summary ?? fm.description ?? '').trim()
  const url = `${SITE}${pagePath(rel)}`
  const body = cleanMarkdownBody(src)
  const hasLeadingH1 = /^#\s+/.test(body)
  const header: string[] = []
  if (!hasLeadingH1) header.push(`# ${title}`, '')
  header.push(`- Source: ${url}`)
  if (date) header.push(`- Date: ${date}`)
  if (summary) header.push(`- Summary: ${summary}`)
  header.push('', body, '')
  return header.join('\n')
}

/** Emit clean static `.md` mirrors for all published EN and ZH blog posts. */
export function writeBlogMarkdownMirrors(siteConfig: SiteConfig): void {
  for (const rel of siteConfig.pages) {
    if (!isBlogPost(rel)) continue
    const fm = readFrontmatter(siteConfig, rel)
    if (fm.draft === true) continue
    const outPath = path.join(siteConfig.outDir, rel)
    mkdirSync(path.dirname(outPath), { recursive: true })
    writeFileSync(outPath, renderBlogMarkdown(siteConfig, rel))
  }
}

/** Write `llms.txt` (index) and `llms-full.txt` (all English docs and posts as Markdown). */
export function writeLlmsTxt(siteConfig: SiteConfig, description: string): void {
  const pages = llmsPages(siteConfig)
  const lines: string[] = [
    '# GooseDB by GeeseLabs',
    '',
    `> ${description}. Apache-2.0. Source: ${REPO}`,
    '',
    'GooseDB by GeeseLabs is an independent open-source analytical SQL engine built in Rust by GeeseLabs (unaffiliated with ORASCOPE Co., Ltd. / goosedb.ai / goosedb.net).',
    'GooseDB runs the same engine in-process (Rust, C ABI, Python), as a CLI, or as a coordinator with stateless workers.',
    `Agent Skill (install & usage instructions for coding agents): ${SITE}/skill.md`,
    `CLI one-line installer (Linux x86_64/arm64, macOS Apple Silicon): ${SITE}/install.sh`,
    'Benchmarks on this site are TPC-H and TPC-DS at SF100 against DuckDB, with the methodology and raw results linked from each page.',
    `Chinese versions of all user guides, benchmarks, architecture/reference overviews, and engineering blog posts live under ${SITE}/zh/.`,
    '',
  ]
  for (const section of SECTIONS) {
    const inSection = pages.filter((p) => p.rel.startsWith(section.prefix))
    if (!inSection.length) continue
    lines.push(`## ${section.title}`, '')
    for (const p of inSection) {
      const href = isBlogPost(p.rel) ? `${p.url}.md` : p.url
      lines.push(`- [${p.title}](${href})${p.description ? `: ${p.description}` : ''}`)
    }
    lines.push('')
  }
  lines.push(
    '## Optional',
    '',
    `- [Agent Skill (SKILL.md)](${SITE}/skill.md)`,
    `- [CLI Install Script](${SITE}/install.sh)`,
    `- [Full text of all English pages](${SITE}/llms-full.txt)`,
    `- [RSS](${SITE}/feed.xml)`,
    '',
  )
  writeFileSync(path.join(siteConfig.outDir, 'llms.txt'), lines.join('\n'))

  const full: string[] = [`# GooseDB documentation and blog (full text)`, '', `> Source: ${SITE}. Generated at build time.`, '']
  for (const p of pages) {
    const body = cleanMarkdownBody(readSource(siteConfig, p.rel))
    full.push('---', '', `URL: ${p.url}`, '', body, '')
  }
  writeFileSync(path.join(siteConfig.outDir, 'llms-full.txt'), full.join('\n'))
}
