<script setup lang="ts">
import { withBase } from 'vitepress'
import { computed, onMounted, ref } from 'vue'
import type { Post } from '../../blog'
import { AUTHORS } from '../../../blog/authors'
import { ALLOWED_TAGS } from '../../../blog/tags'

const props = withDefaults(
  defineProps<{
    posts: Post[]
    lang?: 'en' | 'zh'
    showTagsLink?: boolean
  }>(),
  {
    lang: 'en',
    showTagsLink: true,
  },
)

const isZh = computed(() => props.lang === 'zh')
const activeTag = ref<string | null>(null)

onMounted(() => {
  const params = new URLSearchParams(window.location.search)
  const tag = params.get('tag')
  if (tag) activeTag.value = tag
})

const availableTags = computed(() => {
  const set = new Set<string>()
  for (const post of props.posts) {
    for (const tag of post.tags) set.add(tag)
  }
  return Array.from(set).sort()
})

const visiblePosts = computed(() => {
  if (!activeTag.value) return props.posts
  return props.posts.filter((p) => p.tags.includes(activeTag.value!))
})

const featuredPost = computed(() => (!activeTag.value && visiblePosts.value.length > 0 ? visiblePosts.value[0] : null))
const archivePosts = computed(() => (featuredPost.value ? visiblePosts.value.slice(1) : visiblePosts.value))

function tagLabel(id: string): string {
  const info = ALLOWED_TAGS[id]
  return info ? (isZh.value ? info.zh : info.en) : id
}

function authorNames(ids: string[]): string {
  return ids
    .map((id) => {
      const info = AUTHORS[id]
      return info ? (isZh.value && info.nameZh ? info.nameZh : info.name) : id
    })
    .join(', ')
}

function formatDate(date: string): string {
  return date.replaceAll('-', '.')
}

function tagHref(id: string): string {
  return withBase(`${isZh.value ? '/zh/blog/tags' : '/blog/tags'}#${id}`)
}

const feedHref = computed(() => withBase(isZh.value ? '/zh/feed.xml' : '/feed.xml'))
const tagsPageHref = computed(() => withBase(isZh.value ? '/zh/blog/tags' : '/blog/tags'))
</script>

<template>
  <div class="blog-list-shell">
    <div class="blog-toolbar">
      <div
        v-if="availableTags.length"
        class="blog-filter-pills"
        role="group"
        :aria-label="isZh ? '按标签筛选' : 'Filter by tag'"
      >
        <button
          type="button"
          class="filter-pill"
          :class="{ active: activeTag === null }"
          @click="activeTag = null"
        >
          {{ isZh ? '全部' : 'All' }} ({{ posts.length }})
        </button>
        <button
          v-for="tag in availableTags"
          :key="tag"
          type="button"
          class="filter-pill"
          :class="{ active: activeTag === tag }"
          @click="activeTag = activeTag === tag ? null : tag"
        >
          {{ tagLabel(tag) }}
        </button>
      </div>
      <div class="blog-toolbar-links">
        <a v-if="showTagsLink" :href="tagsPageHref" class="inline-link">
          {{ isZh ? '所有标签' : 'All tags' }}
        </a>
        <a :href="feedHref" class="inline-link" target="_blank" rel="noopener">
          RSS
        </a>
      </div>
    </div>

    <div v-if="posts.length === 0" class="blog-empty">
      {{
        isZh
          ? '暂未发布文章，欢迎订阅 RSS 接收后续发布与技术文章。'
          : 'No published posts yet. Subscribe via RSS for release notes and engineering write-ups.'
      }}
    </div>

    <div v-else-if="visiblePosts.length === 0" class="blog-empty">
      {{ isZh ? '暂无符合条件的文章。' : 'No posts match the selected tag.' }}
    </div>

    <template v-else>
      <article v-if="featuredPost" class="blog-featured-card">
        <div class="blog-featured-meta">
          <span class="blog-featured-kicker">{{ isZh ? '精选长文' : 'FEATURED' }}</span>
          <span aria-hidden="true">·</span>
          <time :datetime="featuredPost.date" class="blog-date">{{ formatDate(featuredPost.date) }}</time>
          <template v-if="featuredPost.readingTime">
            <span aria-hidden="true">·</span>
            <span>{{ featuredPost.readingTime }}</span>
          </template>
          <template v-if="!featuredPost.hideAuthor && featuredPost.author.length">
            <span aria-hidden="true">·</span>
            <span>{{ authorNames(featuredPost.author) }}</span>
          </template>
          <a
            v-if="featuredPost.translation"
            :href="withBase(featuredPost.translation)"
            class="blog-card-translation"
          >
            {{ isZh ? 'EN' : '中文' }}
          </a>
        </div>
        <h2 class="blog-featured-title">
          <a :href="withBase(featuredPost.url)">{{ featuredPost.title }}</a>
        </h2>
        <p class="blog-featured-summary">{{ featuredPost.summary }}</p>
        <div class="blog-featured-foot">
          <a :href="withBase(featuredPost.url)" class="inline-link">
            {{ isZh ? '阅读全文 →' : 'Read engineering post →' }}
          </a>
          <div v-if="featuredPost.tags.length" class="blog-tags">
            <a
              v-for="tag in featuredPost.tags"
              :key="tag"
              :href="tagHref(tag)"
              class="blog-tag-chip"
            >
              #{{ tagLabel(tag) }}
            </a>
          </div>
        </div>
      </article>

      <ol v-if="archivePosts.length" class="blog-archive-list">
        <li v-for="post in archivePosts" :key="post.url" class="blog-archive-row">
          <div class="blog-archive-date-col">
            <time :datetime="post.date" class="blog-date">{{ formatDate(post.date) }}</time>
            <span v-if="post.readingTime" class="blog-reading-sub">{{ post.readingTime }}</span>
          </div>
          <div class="blog-archive-main">
            <h2 class="blog-archive-title">
              <a :href="withBase(post.url)">{{ post.title }}</a>
              <a v-if="post.translation" :href="withBase(post.translation)" class="blog-card-translation">
                {{ isZh ? 'EN' : '中文' }}
              </a>
            </h2>
            <p class="blog-archive-summary">{{ post.summary }}</p>
          </div>
          <div v-if="post.tags.length" class="blog-archive-tags">
            <a v-for="tag in post.tags.slice(0, 2)" :key="tag" :href="tagHref(tag)" class="blog-tag-chip">
              {{ tagLabel(tag) }}
            </a>
          </div>
        </li>
      </ol>
    </template>
  </div>
</template>
