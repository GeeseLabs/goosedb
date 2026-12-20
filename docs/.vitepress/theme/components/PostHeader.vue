<script setup lang="ts">
import { useData, useRoute, withBase } from 'vitepress'
import { computed, inject } from 'vue'
import { AUTHORS } from '../../../blog/authors'
import { ALLOWED_TAGS } from '../../../blog/tags'
import { blogFontSymbol, type BlogFont } from '../blogFont'

const { frontmatter, lang } = useData()
const route = useRoute()
const fontCtx = inject(blogFontSymbol, null)

const isBlogPost = computed(() => /^\/(zh\/)?blog\/2/.test(route.path))
const isZh = computed(() => lang.value === 'zh-CN' || route.path.startsWith('/zh/'))
const isEditorial = computed(() => Boolean(frontmatter.value.editorial))
const hideAuthor = computed(() => Boolean(frontmatter.value.hideAuthor))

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

const activeFont = computed<BlogFont>(() => fontCtx?.font.value ?? (isZh.value ? 'sans' : 'serif'))

function chooseFont(next: BlogFont) {
  fontCtx?.setFont(next)
}
</script>

<template>
  <header v-if="isBlogPost" class="blog-post-header">
    <div class="blog-post-topbar">
      <a :href="backHref" class="blog-back-link">
        <span aria-hidden="true">←</span>
        <span>{{ isZh ? '博客' : 'Blog' }}</span>
      </a>

      <div class="blog-reader-controls">
        <span
          class="blog-font-switch"
          role="group"
          :aria-label="isZh ? '正文字体' : 'Reading typeface'"
        >
          <button
            type="button"
            data-font-choice="serif"
            :aria-pressed="activeFont === 'serif'"
            :title="isZh ? '衬线体' : 'Serif'"
            @click="chooseFont('serif')"
          >
            {{ isZh ? '衬' : 'Aa' }}
          </button>
          <button
            type="button"
            data-font-choice="sans"
            :aria-pressed="activeFont === 'sans'"
            :title="isZh ? '无衬线体' : 'Sans-serif'"
            @click="chooseFont('sans')"
          >
            {{ isZh ? '黑' : 'Aa' }}
          </button>
        </span>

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
