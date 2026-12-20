<script setup lang="ts">
import { useData, useRoute, withBase } from 'vitepress'
import { computed, onUnmounted, ref } from 'vue'
import { AUTHORS } from '../../../blog/authors'
import { ALLOWED_TAGS } from '../../../blog/tags'

const { frontmatter, lang } = useData()
const route = useRoute()

const isBlogPost = computed(() => /^\/(zh\/)?blog\/2/.test(route.path))
const isZh = computed(() => lang.value === 'zh-CN' || route.path.startsWith('/zh/'))
const isEditorial = computed(() => Boolean(frontmatter.value.editorial))
const hideAuthor = computed(() => Boolean(frontmatter.value.hideAuthor))
const isDraft = computed(() => frontmatter.value.draft === true)

const title = computed(() => String(frontmatter.value.title ?? ''))
const summary = computed(() => String(frontmatter.value.summary ?? '').trim())

const dateIso = computed(() => {
  const raw = frontmatter.value.date
  if (!raw) return ''
  if (raw instanceof Date) return raw.toISOString().slice(0, 10)
  return String(raw).slice(0, 10)
})

const dateDisplay = computed(() => dateIso.value.replaceAll('-', '.'))

const readingTime = computed(() =>
  frontmatter.value.readingTime ? String(frontmatter.value.readingTime) : '',
)

const authors = computed(() => {
  if (hideAuthor.value) return []
  const raw = frontmatter.value.author
  const ids = Array.isArray(raw) ? raw.map(String) : raw ? [String(raw)] : []
  return ids.map((id) => {
    const info = AUTHORS[id]
    return {
      id,
      name: info ? (isZh.value && info.nameZh ? info.nameZh : info.name) : id,
      github: info?.github,
    }
  })
})

const tags = computed(() => {
  const raw = frontmatter.value.tags
  const ids = Array.isArray(raw) ? raw.map(String) : []
  return ids.map((id) => {
    const info = ALLOWED_TAGS[id]
    return {
      id,
      label: info ? (isZh.value ? info.zh : info.en) : id,
      href: withBase(`${isZh.value ? '/zh/blog/tags' : '/blog/tags'}#${id}`),
    }
  })
})

const backHref = computed(() => withBase(isZh.value ? '/zh/blog/' : '/blog/'))
const translationHref = computed(() =>
  frontmatter.value.translation ? withBase(String(frontmatter.value.translation)) : null,
)
const markdownHref = computed(() => {
  const clean = route.path.replace(/\.html$/, '').replace(/\/$/, '')
  return `${clean}.md`
})

const copyState = ref<'idle' | 'copied' | 'error'>('idle')
let resetTimer = 0

async function copyAsMarkdown() {
  if (typeof window === 'undefined') return
  const url = markdownHref.value
  try {
    const textPromise = fetch(url).then((res) => {
      if (!res.ok) throw new Error(`HTTP ${res.status}`)
      return res.text()
    })
    let copied = false
    if (
      typeof navigator.clipboard?.write === 'function' &&
      typeof window.ClipboardItem !== 'undefined'
    ) {
      try {
        const blobPromise = textPromise.then((text) => new Blob([text], { type: 'text/plain' }))
        await navigator.clipboard.write([new window.ClipboardItem({ 'text/plain': blobPromise })])
        copied = true
      } catch {
        // Fall through to writeText when Promise-backed ClipboardItem is unsupported.
      }
    }
    if (!copied) {
      const text = await textPromise
      await navigator.clipboard.writeText(text)
    }
    copyState.value = 'copied'
  } catch {
    copyState.value = 'error'
    window.open(url, '_blank', 'noopener,noreferrer')
  }
  window.clearTimeout(resetTimer)
  resetTimer = window.setTimeout(() => {
    copyState.value = 'idle'
  }, 2000)
}

onUnmounted(() => {
  if (resetTimer) window.clearTimeout(resetTimer)
})
</script>

<template>
  <header v-if="isBlogPost" class="blog-post-header">
    <div class="blog-post-topbar">
      <a :href="backHref" class="blog-back-link">
        <span aria-hidden="true">←</span>
        <span>{{ isZh ? '博客' : 'Blog' }}</span>
      </a>

      <div class="blog-topbar-actions">
        <button
          v-if="!isDraft"
          type="button"
          class="blog-copy-md-btn"
          :class="{ 'is-copied': copyState === 'copied' }"
          :aria-label="isZh ? '复制文章 Markdown 原文' : 'Copy post as Markdown'"
          @click="copyAsMarkdown"
        >
          <span v-if="copyState === 'copied'">{{ isZh ? '已复制 ✓' : 'Copied ✓' }}</span>
          <span v-else>{{ isZh ? '复制 Markdown' : 'Copy Markdown' }}</span>
        </button>

        <a
          v-if="translationHref"
          :href="translationHref"
          class="blog-lang-link"
          :hreflang="isZh ? 'en' : 'zh-CN'"
          :lang="isZh ? 'en' : 'zh-CN'"
        >
          {{ isZh ? 'English' : '中文' }}
        </a>
      </div>
    </div>

    <div class="blog-post-meta">
      <time v-if="dateIso" :datetime="dateIso" class="blog-date">{{ dateDisplay }}</time>
      <template v-if="readingTime">
        <span class="blog-meta-sep" aria-hidden="true">·</span>
        <span class="blog-reading-time">{{ readingTime }}</span>
      </template>
      <template v-if="authors.length">
        <span class="blog-meta-sep" aria-hidden="true">·</span>
        <span class="blog-authors">
          <template v-for="(author, idx) in authors" :key="author.id">
            <a v-if="author.github" :href="author.github" target="_blank" rel="noopener noreferrer">
              {{ author.name }}
            </a>
            <span v-else>{{ author.name }}</span>
            <span v-if="idx < authors.length - 1">, </span>
          </template>
        </span>
      </template>
    </div>

    <h1 v-if="isEditorial && title" class="blog-post-title">{{ title }}</h1>

    <p v-if="isEditorial && summary" class="blog-post-dek">{{ summary }}</p>

    <p v-if="tags.length" class="blog-post-topics">
      <template v-for="(tag, idx) in tags" :key="tag.id">
        <a :href="tag.href" class="blog-topic-link">{{ tag.label }}</a>
        <span v-if="idx < tags.length - 1" class="blog-topic-sep" aria-hidden="true"> / </span>
      </template>
    </p>
  </header>
</template>
