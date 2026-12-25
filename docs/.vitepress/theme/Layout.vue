<script setup lang="ts">
import { dataSymbol, useData, useRoute } from 'vitepress'
import { computed, provide, ref } from 'vue'
import DefaultTheme from 'vitepress/theme-without-fonts'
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
    <template #layout-bottom>
      <footer v-if="!isHomePage" class="goose-site-colophon">
        <span v-if="blogLang === 'zh'">
          GooseDB by GeeseLabs（goosedb.org）· 独立开源 Rust 引擎（Apache-2.0），与韩国 ORASCOPE Co., Ltd.（goosedb.ai / goosedb.net）无任何关联 ·
          <a href="https://github.com/GeeseLabs/GooseDB/blob/main/TRADEMARK.md" target="_blank" rel="noopener noreferrer">商标与品牌声明</a>
        </span>
        <span v-else>
          GooseDB by GeeseLabs (goosedb.org) · Independent open-source Rust engine (Apache-2.0), unaffiliated with ORASCOPE Co., Ltd. (goosedb.ai / goosedb.net) ·
          <a href="https://github.com/GeeseLabs/GooseDB/blob/main/TRADEMARK.md" target="_blank" rel="noopener noreferrer">Trademark Policy</a>
        </span>
      </footer>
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

.goose-site-colophon {
  border-top: 1px solid var(--vp-c-divider);
  padding: 14px 24px;
  text-align: center;
  font-size: 12px;
  line-height: 1.5;
  color: var(--vp-c-text-3);
}

.goose-site-colophon a {
  color: var(--vp-c-text-2);
  text-decoration: underline;
  text-underline-offset: 2px;
}

@media (min-width: 960px) {
  .VPContent.has-sidebar ~ .goose-site-colophon {
    margin-left: calc(max(0px, (100vw - var(--vp-layout-max-width)) / 2) + var(--vp-sidebar-width));
    margin-right: max(0px, calc((100vw - var(--vp-layout-max-width)) / 2));
  }
}
</style>
