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

import { defineConfig, type SiteConfig } from 'vitepress'
import { writeRssFeed } from './rss'
import { navEn, sidebarEn } from './sidebar/en'
import { navZh, sidebarZh } from './sidebar/zh'
import { blogFontInitScript } from './theme/blogFont'
import { defaultPalette, paletteInitScript, themeColors } from './theme/palette'
import { SITE, applySummaryDescription, seoHead, sitemapItems, writeLlmsTxt } from './seo'

const DESCRIPTION_EN =
  'Open-source analytical SQL engine in Rust — query Parquet, Iceberg, CSV, and JSON in-process, from the CLI, or across stateless workers'
const DESCRIPTION_ZH =
  '开源分析型 SQL 引擎（Rust）——原地查询 Parquet、Iceberg、CSV 与 JSON，支持进程内嵌入、命令行与无状态集群'

// Set by the first transformHead call; the sitemap is generated after all pages render.
let siteConfigRef: SiteConfig | undefined

export default defineConfig({
  title: 'GooseDB',
  description: DESCRIPTION_EN,
  cleanUrls: true,
  lastUpdated: false,
  appearance: defaultPalette,
  sitemap: {
    hostname: SITE,
    transformItems: (items) => sitemapItems(items, siteConfigRef!),
  },
  head: [
    ['meta', { name: 'theme-color', content: themeColors[defaultPalette] }],
    ['script', { id: 'goose-docs-palette' }, paletteInitScript],
    ['script', { id: 'goose-blog-font' }, blogFontInitScript],
    ['link', { rel: 'preconnect', href: 'https://fonts.googleapis.com' }],
    ['link', { rel: 'preconnect', href: 'https://fonts.gstatic.com', crossorigin: '' }],
    [
      'link',
      {
        rel: 'stylesheet',
        href: 'https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&family=JetBrains+Mono:wght@400;500;600;700&display=swap',
      },
    ],
    ['link', { rel: 'icon', type: 'image/svg+xml', href: '/brand/favicon.svg' }],
    ['link', { rel: 'icon', type: 'image/png', sizes: '32x32', href: '/brand/favicon-32.png' }],
    ['link', { rel: 'icon', type: 'image/png', sizes: '16x16', href: '/brand/favicon-16.png' }],
    ['link', { rel: 'shortcut icon', href: '/favicon.ico' }],
    ['link', { rel: 'apple-touch-icon', sizes: '180x180', href: '/brand/apple-touch-icon-180.png' }],
    ['link', { rel: 'alternate', type: 'application/rss+xml', title: 'GooseDB Blog', href: '/feed.xml' }],
    ['link', { rel: 'alternate', type: 'application/rss+xml', title: 'GooseDB 博客', href: '/zh/feed.xml' }],
    ['meta', { property: 'og:site_name', content: 'GooseDB' }],
    ['meta', { property: 'og:image', content: `${SITE}/og-image-1200x630.png?v=2` }],
    ['meta', { property: 'og:image:width', content: '1200' }],
    ['meta', { property: 'og:image:height', content: '630' }],
    ['meta', { property: 'og:image:alt', content: 'GooseDB — Fast SQL for open data' }],
    ['meta', { name: 'twitter:card', content: 'summary_large_image' }],
    ['meta', { name: 'twitter:image', content: `${SITE}/og-image-1200x630.png?v=2` }],
  ],
  markdown: {
    theme: { light: 'github-light', dark: 'github-dark' },
  },
  locales: {
    root: {
      label: 'English',
      lang: 'en-US',
      title: 'GooseDB',
      description: DESCRIPTION_EN,
      themeConfig: {
        nav: navEn,
        sidebar: sidebarEn,
        notFound: {
          code: '404',
          title: 'Page not found',
          quote: 'This page does not exist on goosedb.org. Use search or return to the GooseDB docs home.',
          linkLabel: 'Go to GooseDB home',
          linkText: 'Back to docs',
        },
      },
    },
    zh: {
      label: '简体中文',
      lang: 'zh-CN',
      link: '/zh/',
      title: 'GooseDB',
      description: DESCRIPTION_ZH,
      themeConfig: {
        nav: navZh,
        sidebar: sidebarZh,
        outline: { label: '本页目录' },
        docFooter: { prev: '上一页', next: '下一页' },
        returnToTopLabel: '回到顶部',
        sidebarMenuLabel: '目录',
        darkModeSwitchLabel: '外观',
        langMenuLabel: '切换语言',
        notFound: {
          code: '404',
          title: '页面不存在',
          quote: '该页面在 goosedb.org 上不存在。请使用搜索或返回 GooseDB 文档首页。',
          linkLabel: '返回 GooseDB 首页',
          linkText: '返回文档首页',
        },
      },
    },
  },
  themeConfig: {
    siteTitle: false,
    search: {
      provider: 'local',
      options: {
        locales: {
          zh: {
            translations: {
              button: { buttonText: '搜索文档', buttonAriaLabel: '搜索文档' },
              modal: {
                displayDetails: '显示详细列表',
                resetButtonTitle: '清除查询条件',
                backButtonTitle: '关闭搜索',
                noResultsText: '无法找到相关结果',
                footer: {
                  selectText: '选择',
                  selectKeyAriaLabel: '输入',
                  navigateText: '切换',
                  navigateUpKeyAriaLabel: '上箭头',
                  navigateDownKeyAriaLabel: '下箭头',
                  closeText: '关闭',
                  closeKeyAriaLabel: 'ESC',
                },
              },
            },
          },
        },
      },
    },
    socialLinks: [{ icon: 'github', link: 'https://github.com/GeeseLabs/GooseDB' }],
  },
  transformPageData(pageData, { siteConfig }) {
    const path = pageData.relativePath
    const translation = path.startsWith('zh/') ? path.slice(3) : `zh/${path}`
    pageData.frontmatter.hasTranslation = siteConfig.pages.includes(translation)
    if (/^(zh\/)?blog\//.test(pageData.relativePath)) {
      pageData.frontmatter.sidebar ??= false
      if (/^(zh\/)?blog\/2/.test(pageData.relativePath)) {
        pageData.frontmatter.aside ??= true
        pageData.frontmatter.outline ??= [2, 3]
      }
    }
    applySummaryDescription(pageData)
  },
  transformHead(ctx) {
    siteConfigRef ??= ctx.siteConfig
    return seoHead(ctx)
  },
  async buildEnd(config) {
    writeLlmsTxt(config, DESCRIPTION_EN)
    await writeRssFeed(config, SITE, 'blog/2*/**/*.md', 'feed.xml', 'en-US')
    await writeRssFeed(config, SITE, 'zh/blog/2*/**/*.md', 'zh/feed.xml', 'zh-CN')
  },
})
