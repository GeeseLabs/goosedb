<script setup lang="ts">
import { useRoute } from 'vitepress'
import { computed, nextTick, onMounted, onUnmounted, ref, watch } from 'vue'

const props = defineProps<{
  lang: 'en' | 'zh'
}>()

const route = useRoute()

const en = computed(() => props.lang === 'en')
const openState = ref(false)
const zoomed = ref(false)
const src = ref('')
const alt = ref('')

const stageRef = ref<HTMLElement | null>(null)
const closeBtnRef = ref<HTMLButtonElement | null>(null)

let lastTrigger: HTMLElement | null = null
let disposers: Array<() => void> = []

function openImage(img: HTMLImageElement) {
  lastTrigger = img
  src.value = img.currentSrc || img.getAttribute('src') || ''
  alt.value = img.alt || ''
  zoomed.value = false
  openState.value = true
  document.documentElement.style.overflow = 'hidden'
  nextTick(() => closeBtnRef.value?.focus())
}

function close() {
  if (!openState.value) return
  openState.value = false
  zoomed.value = false
  document.documentElement.style.overflow = ''
  if (lastTrigger && typeof lastTrigger.focus === 'function') {
    lastTrigger.focus()
  }
  lastTrigger = null
}

function toggleZoom() {
  zoomed.value = !zoomed.value
  if (zoomed.value) {
    nextTick(() => {
      const stage = stageRef.value
      if (!stage) return
      stage.scrollTop = 0
      stage.scrollLeft = Math.max(0, (stage.scrollWidth - stage.clientWidth) / 2)
    })
  }
}

function onStageClick(event: MouseEvent) {
  if (event.target === stageRef.value) close()
}

function onKeyDown(event: KeyboardEvent) {
  if (openState.value && event.key === 'Escape') {
    event.preventDefault()
    close()
  }
}

function bindImages() {
  for (const dispose of disposers) dispose()
  disposers = []
  if (typeof document === 'undefined') return

  const imgs = document.querySelectorAll<HTMLImageElement>('.is-blog-post .vp-doc img')
  for (const img of imgs) {
    if (img.closest('a, .blog-widget, .img-lightbox')) continue
    img.classList.add('is-zoomable')
    img.setAttribute('tabindex', '0')
    const onClick = () => openImage(img)
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Enter' || e.key === ' ') {
        e.preventDefault()
        openImage(img)
      }
    }
    img.addEventListener('click', onClick)
    img.addEventListener('keydown', onKey)
    disposers.push(() => {
      img.removeEventListener('click', onClick)
      img.removeEventListener('keydown', onKey)
    })
  }
}

onMounted(() => {
  window.addEventListener('keydown', onKeyDown)
  nextTick(bindImages)
})

watch(
  () => route.path,
  () => {
    close()
    nextTick(bindImages)
  },
)

onUnmounted(() => {
  close()
  window.removeEventListener('keydown', onKeyDown)
  for (const dispose of disposers) dispose()
  disposers = []
})
</script>

<template>
  <div
    class="img-lightbox"
    :class="{ 'is-zoomed': zoomed }"
    :hidden="!openState"
    role="dialog"
    aria-modal="true"
    :aria-label="en ? 'Image preview' : '图片放大预览'"
  >
    <div class="img-lightbox-bar">
      <span class="img-lightbox-caption">{{ alt }}</span>
      <div class="img-lightbox-actions">
        <button type="button" class="img-lightbox-btn" @click="toggleZoom">
          {{ zoomed ? (en ? 'Fit' : '适应屏幕') : (en ? 'Zoom 2×' : '放大 2×') }}
        </button>
        <a
          class="img-lightbox-btn"
          :href="src"
          target="_blank"
          rel="noopener noreferrer"
        >
          {{ en ? 'Open original' : '原图' }}
        </a>
        <button
          ref="closeBtnRef"
          type="button"
          class="img-lightbox-btn img-lightbox-close"
          :aria-label="en ? 'Close' : '关闭'"
          @click="close"
        >
          ✕
        </button>
      </div>
    </div>
    <div ref="stageRef" class="img-lightbox-stage" @click="onStageClick">
      <img :src="src" :alt="alt" @click.stop="toggleZoom" />
    </div>
  </div>
</template>
