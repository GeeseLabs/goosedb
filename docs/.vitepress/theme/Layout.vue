<script setup lang="ts">
import { dataSymbol, useData, useRoute } from 'vitepress'
import { computed, onMounted, provide, ref, watch } from 'vue'
import DefaultTheme from 'vitepress/theme-without-fonts'
import {
  blogFontSymbol,
  defaultBlogFont,
  readSavedBlogFont,
  saveBlogFont,
  type BlogFont,
} from './blogFont'
import BlogCitationPopover from './components/BlogCitationPopover.vue'
import BlogImageLightbox from './components/BlogImageLightbox.vue'
import BrandTitle from './components/BrandTitle.vue'
import MorePosts from './components/MorePosts.vue'
import PaletteSwitch from './components/PaletteSwitch.vue'
import PostHeader from './components/PostHeader.vue'
import { defaultPalette, type Palette } from './palette'

const palette = ref<Palette>(defaultPalette)
const route = useRoute()
const data = useData()
const { lang, frontmatter, theme } = data

// Fall back to the other locale's home when this page has no translation.
provide(dataSymbol, {
  ...data,
  theme: computed(() => ({ ...theme.value, i18nRouting: !!frontmatter.value.hasTranslation })),
})

const isHomePage = computed(() => /^\/(zh\/)?(index\.html)?$/.test(route.path))
const isBlogPost = computed(() => /^\/(zh\/)?blog\/2/.test(route.path))
const isBlogIndex = computed(() => /^\/(zh\/)?blog\/?(index\.html|tags(\.html)?)?$/.test(route.path))
const blogLang = computed(() =>
  lang.value === 'zh-CN' || route.path.startsWith('/zh/') ? 'zh' : 'en',
)

const blogFont = ref<BlogFont>(defaultBlogFont(blogLang.value))

function syncBlogFont() {
  const next = readSavedBlogFont() ?? defaultBlogFont(blogLang.value)
  blogFont.value = next
  if (typeof document !== 'undefined') {
    document.documentElement.dataset.blogFont = next
  }
}

function setBlogFont(next: BlogFont) {
  blogFont.value = next
  saveBlogFont(next)
  if (typeof document !== 'undefined') {
    document.documentElement.dataset.blogFont = next
  }
}

onMounted(syncBlogFont)
watch(blogLang, syncBlogFont)

provide(blogFontSymbol, {
  font: blogFont,
  setFont: setBlogFont,
})
</script>

<template>
  <DefaultTheme.Layout
    :class="{
      'is-blog-post': isBlogPost,
      'is-blog-index': isBlogIndex,
      'is-home-page': isHomePage,
    }"
    :data-blog-post="isBlogPost ? 'true' : undefined"
    :data-blog-lang="isBlogPost || isBlogIndex ? blogLang : undefined"
    :data-blog-font="isBlogPost ? blogFont : undefined"
  >
    <template #nav-bar-title-before>
      <BrandTitle />
    </template>
    <template #nav-bar-content-after>
      <PaletteSwitch v-model="palette" class="palette-desktop" />
    </template>
    <template #nav-screen-content-after>
      <PaletteSwitch v-model="palette" class="palette-mobile" />
    </template>
    <template #doc-before>
      <PostHeader />
    </template>
    <template #doc-footer-before>
      <MorePosts v-if="isBlogPost" />
    </template>
    <template #doc-after>
      <BlogCitationPopover v-if="isBlogPost" :lang="blogLang" />
      <BlogImageLightbox v-if="isBlogPost" :lang="blogLang" />
    </template>
  </DefaultTheme.Layout>
</template>

<style>
:root {
  --vp-layout-top-height: 0px;
}

.VPNav {
  border-top: 2px solid var(--beak, #FF5C00);
}
</style>
