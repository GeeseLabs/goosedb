<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import {
  PREFETCH_CAP_BW,
  PREFETCH_SSD_BS,
  PREFETCH_SSD_CH,
  PREFETCH_SSD_DIE,
  PREFETCH_SSD_PAGE,
  prefetchIsMeasured,
  prefetchKLabel,
  prefetchQd1Lat,
} from './data/prefetchData'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const rootEl = ref<HTMLElement | null>(null)
const qd = ref(1)
const bsIdx = ref(0)
const running = ref(false)
const totalDies = PREFETCH_SSD_CH * PREFETCH_SSD_DIE
const dieLoad = ref<number[]>(new Array(totalDies).fill(0))

let seed = 1337
function nextRand() {
  seed = (seed * 1664525 + 1013904223) >>> 0
  return seed / 4294967296
}

function computeLoad(qdVal: number, kVal: number, randomized: boolean): number[] {
  const pages = Math.ceil(kVal / PREFETCH_SSD_PAGE)
  const load = new Array<number>(totalDies).fill(0)
  for (let r = 0; r < qdVal; r++) {
    const start = randomized ? Math.floor(nextRand() * totalDies) : (r * 7) % totalDies
    for (let p = 0; p < pages; p++) {
      load[(start + p) % totalDies]++
    }
  }
  return load
}

dieLoad.value = computeLoad(qd.value, PREFETCH_SSD_BS[bsIdx.value], false)

const k = computed(() => PREFETCH_SSD_BS[bsIdx.value])
const busyCount = computed(() => dieLoad.value.filter((x) => x > 0).length)
const queuedCount = computed(() => dieLoad.value.filter((x) => x > 1).length)

const model = computed(() => {
  const lat = prefetchQd1Lat(k.value)
  const bytes = k.value * 1024
  let bw = (qd.value * bytes) / (lat * 1e-6)
  let hitCeiling = false
  if (bw > PREFETCH_CAP_BW) {
    bw = PREFETCH_CAP_BW
    hitCeiling = true
  }
  return {
    lat: ((qd.value * bytes) / bw) * 1e6,
    bw: bw / 1e9,
    hitCeiling,
    qd1: lat,
  }
})

function fmtBw(g: number): string {
  return g >= 1 ? g.toFixed(2) : g.toFixed(3)
}

function fmtLat(us: number): string {
  return us >= 1000 ? `${(us / 1000).toFixed(2)} ms` : `${Math.round(us)} µs`
}

function repaint() {
  dieLoad.value = computeLoad(qd.value, k.value, true)
}

function applyPreset(nextQd: number, nextBsIdx: number) {
  qd.value = nextQd
  bsIdx.value = nextBsIdx
  repaint()
}

watch([qd, bsIdx], () => {
  repaint()
})

let timer: ReturnType<typeof setInterval> | null = null
let inView = true
let observer: IntersectionObserver | null = null

function syncTimer() {
  if (timer) {
    clearInterval(timer)
    timer = null
  }
  if (running.value && inView) {
    timer = setInterval(repaint, 700)
  }
}

function togglePlay() {
  running.value = !running.value
  syncTimer()
}

onMounted(() => {
  const reduced = window.matchMedia?.('(prefers-reduced-motion: reduce)').matches ?? false
  repaint()
  if (rootEl.value && typeof IntersectionObserver !== 'undefined') {
    observer = new IntersectionObserver(
      (entries) => {
        inView = entries[0]?.isIntersecting ?? true
        syncTimer()
      },
      { threshold: 0.1 },
    )
    observer.observe(rootEl.value)
  }
  if (!reduced) {
    running.value = true
    syncTimer()
  }
})

onBeforeUnmount(() => {
  if (timer) clearInterval(timer)
  observer?.disconnect()
})

const sqIndices = Array.from({ length: 32 }, (_, i) => i)
const channels = Array.from({ length: PREFETCH_SSD_CH }, (_, c) => c)
const diesPerCh = Array.from({ length: PREFETCH_SSD_DIE }, (_, d) => d)
</script>

<template>
  <figure class="blog-figure-wide" ref="rootEl">
    <div class="blog-widget" id="w-ssd">
      <div class="blog-ctrl ssd-top">
        <div class="ssd-presets">
          <button type="button" class="blog-btn" :aria-pressed="qd === 1 && bsIdx === 0" @click="applyPreset(1, 0)">
            {{ isZh ? 'QD1 · 4 KiB (空闲)' : 'QD1 · 4 KiB (Idle)' }}
          </button>
          <button type="button" class="blog-btn" :aria-pressed="qd === 8 && bsIdx === 5" @click="applyPreset(8, 5)">
            {{ isZh ? 'QD8 · 128 KiB (甜点)' : 'QD8 · 128 KiB (Sweet)' }}
          </button>
          <button
            type="button"
            class="blog-btn blog-btn-accent"
            :aria-pressed="qd === 32 && bsIdx === 8"
            @click="applyPreset(32, 8)"
          >
            {{ isZh ? '⚡ QD32 · 1 MiB (打满排队)' : '⚡ QD32 · 1 MiB (Saturated)' }}
          </button>
        </div>

        <span class="blog-seg" role="group" :aria-label="isZh ? '动画控制' : 'Playback controls'">
          <button type="button" :aria-pressed="running" @click="togglePlay">
            {{ running ? (isZh ? '暂停' : 'Pause') : (isZh ? '播放' : 'Play') }}
          </button>
          <button type="button" @click="running = false; syncTimer(); repaint()">
            {{ isZh ? '抽样' : 'Step' }}
          </button>
        </span>
      </div>

      <div class="blog-ctrl">
        <label>
          QD
          <input v-model.number="qd" type="range" min="1" max="32" :aria-label="isZh ? 'queue depth' : 'queue depth'" />
          <b>{{ qd }}</b>
        </label>
        <label>
          block
          <input v-model.number="bsIdx" type="range" min="0" max="8" :aria-label="isZh ? '块大小' : 'block size'" />
          <b>{{ prefetchKLabel(k) }}</b>
        </label>
      </div>

      <svg
        viewBox="0 0 680 236"
        role="img"
        :aria-label="
          isZh
            ? 'SSD 内部示意：主机的 submission queue，controller 与 FTL，8 个 channel 各挂 4 颗 die。随 QD 与块大小变化，被点亮的 die 数量变化。'
            : 'SSD internals: the host submission queue, controller and FTL, and 8 channels with 4 dies each. Lit dies respond live to QD and block size.'
        "
      >
        <text x="10" y="14">host · NVMe SQ</text>
        <rect
          v-for="i in sqIndices"
          :key="'sq-' + i"
          :class="['bf-sq', { on: i < qd }]"
          :x="10 + (i % 8) * 14"
          :y="22 + Math.floor(i / 8) * 14"
          width="11"
          height="11"
          rx="2"
        />
        <text x="10" y="94">{{ isZh ? 'QD = 在途命令数' : 'QD = in-flight cmds' }}</text>
        <line class="bf-wire" x1="126" y1="48" x2="160" y2="48" />
        <rect class="bf-box" x="160" y="20" width="110" height="196" rx="8" />
        <text class="bf-t-fg" x="215" y="108" text-anchor="middle">controller</text>
        <text class="bf-t-fg" x="215" y="124" text-anchor="middle">FTL: LBA→page</text>
        <g v-for="c in channels" :key="'ch-' + c">
          <line class="bf-wire" x1="270" :y1="20 + c * 25 + 10" x2="330" :y2="20 + c * 25 + 10" />
          <text x="280" :y="20 + c * 25 + 7">ch{{ c }}</text>
          <rect
            v-for="d in diesPerCh"
            :key="'die-' + c + '-' + d"
            :class="[
              'bf-die',
              {
                q: dieLoad[c * PREFETCH_SSD_DIE + d] > 1,
                on: dieLoad[c * PREFETCH_SSD_DIE + d] === 1,
              },
            ]"
            :x="336 + d * 80"
            :y="20 + c * 25"
            width="72"
            height="20"
            rx="3"
          />
        </g>
        <text x="336" y="232">{{ isZh ? 'die × 4 / channel（示意）' : 'die × 4 / channel (illustrative)' }}</text>
      </svg>

      <div class="blog-oled" aria-live="polite">
        <span class="blog-oled-kpis">
          <span><span class="k">BUSY DIES </span><strong>{{ busyCount }}/32</strong></span>
          <span>
            <span class="k">{{ isZh ? '排队 DIE ' : 'QUEUED ' }}</span>
            <strong :class="queuedCount > 0 ? 'hot' : 'ok'">{{ queuedCount }}</strong>
          </span>
          <span>
            <span class="k">BW </span>
            <strong :class="model.hitCeiling ? 'warn' : 'ok'">{{ fmtBw(model.bw) }} GB/s</strong>
          </span>
          <span>
            <span class="k">LAT </span>
            <strong :class="model.hitCeiling ? 'hot' : ''">{{ fmtLat(model.lat) }}</strong>
          </span>
        </span>
        <span class="blog-oled-log">
          <template v-if="isZh">
            QD1 {{ fmtLat(model.qd1) }}{{ prefetchIsMeasured(k) ? '' : ' (插值)' }} ·
            {{ model.hitCeiling ? '已触带宽上限，排队直接拉长延迟' : '盘内仍有并发余量' }}
          </template>
          <template v-else>
            QD1 {{ fmtLat(model.qd1) }}{{ prefetchIsMeasured(k) ? '' : ' (interp)' }} ·
            {{ model.hitCeiling ? 'Bandwidth ceiling hit — queueing stretches latency' : 'Internal die parallelism still has headroom' }}
          </template>
        </span>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>

<style scoped>
.ssd-top {
  justify-content: space-between;
}

.ssd-presets {
  display: inline-flex;
  flex-wrap: wrap;
  gap: 6px;
}
</style>
