<script setup lang="ts">
import { useData, useRoute, withBase } from 'vitepress'
import { computed } from 'vue'
import type { Post } from '../../blog'
import { data as postsEn } from '../../../blog/posts.data'
import { data as postsZh } from '../../../zh/blog/posts.data'

const MAX = 3

const route = useRoute()
const { frontmatter } = useData()
const isZh = computed(() => route.path.startsWith('/zh/'))

function norm(url: string): string {
  return url.replace(/\.html$/, '').replace(/\/$/, '')
}

const current = computed<Post | undefined>(() => {
  const here = norm(route.path)
  return (isZh.value ? postsZh : postsEn).find((p) => norm(p.url) === here)
})

/** Posts already linked by the prev/next pager just below; recommend them last. */
const pagerLinks = computed(() => {
  const links = new Set<string>()
  for (const key of ['prev', 'next']) {
    const v = frontmatter.value[key]
    const link = typeof v === 'string' ? v : v && typeof v === 'object' ? v.link : undefined
    if (typeof link === 'string') links.add(norm(link))
  }
  return links
})

/**
 * Pick up to MAX other posts. Prev/next pager targets go last (they are linked just below);
 * then series posts by closest `order`, then shared tags, then newest. Drafts are excluded by the loader.
 */
const picks = computed<Post[]>(() => {
  const cur = current.value
  if (!cur) return []
  const curTags = new Set(cur.tags)
  const inSeries = (p: Post) => typeof p.order === 'number' && typeof cur.order === 'number'
  return (isZh.value ? postsZh : postsEn)
    .filter((p) => norm(p.url) !== norm(cur.url))
    .map((p) => ({
      p,
      pager: pagerLinks.value.has(norm(p.url)) ? 1 : 0,
      series: inSeries(p) ? 1 : 0,
      dist: inSeries(p) ? Math.abs((p.order as number) - (cur.order as number)) : Infinity,
      shared: p.tags.filter((t) => curTags.has(t)).length,
    }))
    .sort(
      (a, b) =>
        a.pager - b.pager ||
        b.series - a.series ||
        a.dist - b.dist ||
        b.shared - a.shared ||
        b.p.date.localeCompare(a.p.date) ||
        a.p.url.localeCompare(b.p.url),
    )
    .slice(0, MAX)
    .map((x) => x.p)
})

const blogHref = computed(() => withBase(isZh.value ? '/zh/blog/' : '/blog/'))
</script>

<template>
  <section v-if="picks.length" class="more-posts" :aria-label="isZh ? '更多文章' : 'More posts'">
    <div class="more-posts-hd">
      <h2 class="more-posts-title">{{ isZh ? '更多文章' : 'More posts' }}</h2>
      <a :href="blogHref" class="more-posts-all">{{ isZh ? '全部文章 →' : 'All posts →' }}</a>
    </div>
    <ul class="more-posts-list">
      <li v-for="post in picks" :key="post.url" class="more-post">
        <a :href="withBase(post.url)" class="more-post-link">
          <span class="more-post-meta">
            <time :datetime="post.date" class="blog-date">{{ post.date.replaceAll('-', '.') }}</time>
            <template v-if="post.readingTime">
              <span class="blog-meta-sep" aria-hidden="true">·</span>
              <span>{{ post.readingTime }}</span>
            </template>
          </span>
          <span class="more-post-title">{{ post.title }}</span>
          <span v-if="post.summary" class="more-post-summary">{{ post.summary }}</span>
        </a>
      </li>
    </ul>
  </section>
</template>
