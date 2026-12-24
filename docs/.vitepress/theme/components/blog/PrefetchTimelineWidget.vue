<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { PREFETCH_TIMELINE_SCENARIOS, type TimelineIoItem } from './data/prefetchData'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const rootEl = ref<HTMLElement | null>(null)
const svgEl = ref<SVGSVGElement | null>(null)
const scenarioIdx = ref(0)
const tickU = ref(0)
const running = ref(false)
const dragging = ref(false)

const U = 30
const X0 = 96
const MAX_U = 17

const scenarios = computed(() => PREFETCH_TIMELINE_SCENARIOS[isZh.value ? 'zh' : 'en'])
const scenario = computed(() => scenarios.value[scenarioIdx.value])
const tabLabels = computed(() =>
  isZh.value
    ? ['盘有空闲', '⚡ 盘已满 · DS75', 'kernel readahead · Q01']
    : ['disk has headroom', '⚡ disk full · DS75', 'kernel readahead · Q01'],
)

const playheadX = computed(() => X0 + tickU.value * U)

function ioLabel(b: TimelineIoItem): string {
  if (b.length === 4 && b[3]) return b[3]
  if (b[2] === 'dem') return isZh.value ? '读' : 'read'
  if (b[2] === 'pre') return b[1] > 1 ? 'prefetch' : 'pf'
  if (b[2] === 'ker') return 'readahead'
  return ''
}

function laneStateAt(rowIdx: number, u: number) {
  const row = scenario.value.rows[rowIdx]
  if (!row) return { io: 'idle', cpu: 'idle', done: false }
  if (u >= row.end) return { io: 'done', cpu: 'done', done: true }
  const ioHit = row.io.find((b) => u >= b[0] && u < b[0] + b[1])
  const cpuHit = row.cpu.find((b) => u >= b[0] && u < b[0] + b[1])
  return {
    io: ioHit ? ioHit[2] : 'idle',
    cpu: cpuHit ? 'busy' : 'wait',
    done: false,
  }
}

const liveInspect = computed(() => {
  const u = tickU.value
  const withoutPf = laneStateAt(0, u)
  const withPf = laneStateAt(1, u)
  const fmtIo = (k: string) => {
    if (k === 'done') return isZh.value ? '已完成' : 'DONE'
    if (k === 'dem') return isZh.value ? '按需读' : 'DEMAND READ'
    if (k === 'pre') return isZh.value ? '后台预取' : 'PREFETCH'
    if (k === 'ker') return 'READAHEAD'
    return isZh.value ? '空闲' : 'IDLE'
  }
  const stallWarn = withPf.io === 'pre' && withPf.cpu === 'wait' && scenarioIdx.value === 1
  return {
    uLabel: u.toFixed(1),
    baseIo: fmtIo(withoutPf.io),
    pfIo: fmtIo(withPf.io),
    stallWarn,
  }
})

let raf: number | null = null
let lastTs = 0
let inView = true
let observer: IntersectionObserver | null = null

function loop(ts: number) {
  if (!running.value || !inView || dragging.value) {
    raf = null
    return
  }
  if (!lastTs) lastTs = ts
  const dt = Math.min(ts - lastTs, 150)
  lastTs = ts
  tickU.value = (tickU.value + dt / 420) % MAX_U
  raf = requestAnimationFrame(loop)
}

function syncAnim() {
  if (running.value && inView && !dragging.value) {
    if (raf === null) {
      lastTs = 0
      raf = requestAnimationFrame(loop)
    }
  } else if (raf !== null) {
    cancelAnimationFrame(raf)
    raf = null
  }
}

function togglePlay() {
  running.value = !running.value
  syncAnim()
}

function stepUnit() {
  running.value = false
  syncAnim()
  tickU.value = (Math.floor(tickU.value) + 1) % MAX_U
}

function resetPlayhead() {
  tickU.value = 0
}

function scrubFromEvent(e: PointerEvent) {
  const el = svgEl.value
  if (!el) return
  const r = el.getBoundingClientRect()
  const vx = ((e.clientX - r.left) / r.width) * 680
  const u = Math.max(0, Math.min(MAX_U, (vx - X0) / U))
  tickU.value = u
}

function onPointerDown(e: PointerEvent) {
  dragging.value = true
  running.value = false
  syncAnim()
  ;(e.currentTarget as Element).setPointerCapture?.(e.pointerId)
  scrubFromEvent(e)
}

function onPointerMove(e: PointerEvent) {
  if (dragging.value) scrubFromEvent(e)
}

function onPointerUp() {
  dragging.value = false
}

watch(scenarioIdx, () => {
  tickU.value = 0
})

onMounted(() => {
  const reduced = window.matchMedia?.('(prefers-reduced-motion: reduce)').matches ?? false
  if (rootEl.value && typeof IntersectionObserver !== 'undefined') {
    observer = new IntersectionObserver(
      (entries) => {
        inView = entries[0]?.isIntersecting ?? true
        syncAnim()
      },
      { threshold: 0.1 },
    )
    observer.observe(rootEl.value)
  }
  if (!reduced) {
    running.value = true
    syncAnim()
  } else {
    tickU.value = 5
  }
})

onBeforeUnmount(() => {
  if (raf !== null) cancelAnimationFrame(raf)
  observer?.disconnect()
})
</script>

<template>
  <figure class="blog-figure-wide" ref="rootEl">
    <div class="blog-widget" id="w-tl">
      <div class="blog-ctrl tl-toolbar">
        <span class="blog-seg" role="group" :aria-label="isZh ? '场景' : 'scenario'">
          <button
            v-for="(lbl, i) in tabLabels"
            :key="lbl"
            type="button"
            :aria-pressed="scenarioIdx === i ? 'true' : 'false'"
            @click="scenarioIdx = i"
          >
            {{ lbl }}
          </button>
        </span>

        <span class="blog-seg" role="group" :aria-label="isZh ? '时间线控制' : 'Timeline controls'">
          <button type="button" :aria-pressed="running" @click="togglePlay">
            {{ running ? (isZh ? '暂停' : 'Pause') : (isZh ? '播放' : 'Play') }}
          </button>
          <button type="button" @click="stepUnit">
            {{ isZh ? '单步 +1t' : 'Step +1t' }}
          </button>
          <button type="button" @click="resetPlayhead">
            {{ isZh ? '归零' : 'Reset' }}
          </button>
        </span>
      </div>

      <svg
        ref="svgEl"
        class="tl-svg"
        viewBox="0 0 680 222"
        role="img"
        :aria-label="
          isZh
            ? 'prefetch 时间线：点击或拖动可定位任意时刻，对比不加和加后台 prefetch 线程时磁盘与 CPU 泳道安排。'
            : 'Interactive prefetch timeline: click or drag to scrub any tick comparing disk and CPU lanes with and without a background prefetch thread.'
        "
        @pointerdown="onPointerDown"
        @pointermove="onPointerMove"
        @pointerup="onPointerUp"
        @pointercancel="onPointerUp"
      >
        <g v-for="(r, k) in scenario.rows" :key="k">
          <text class="bf-t-fg" x="0" :y="k * 104 + 16">{{ r.label }}</text>
          <text x="0" :y="k * 104 + 44">{{ scenarioIdx === 1 ? 'disk queue' : 'disk' }}</text>
          <text x="0" :y="k * 104 + 76">CPU</text>
          <g v-for="(b, bi) in r.io" :key="'io-' + bi">
            <rect
              :class="'bf-b-' + b[2]"
              :x="X0 + b[0] * U + 1"
              :y="k * 104 + 28"
              :width="b[1] * U - 2"
              height="24"
              rx="3"
            />
            <text
              v-if="ioLabel(b)"
              :class="b[2] === 'dem' || b[2] === 'pre' ? 'bf-t-w' : 'bf-t-fg'"
              :x="X0 + (b[0] + b[1] / 2) * U"
              :y="k * 104 + 44"
              text-anchor="middle"
            >
              {{ ioLabel(b) }}
            </text>
          </g>
          <text v-if="r.dup" :x="X0 + 2 * U" :y="k * 104 + 16">
            {{
              isZh
                ? 'prefetch 线程读到的都已在 page cache：不碰盘，只多占一个核'
                : 'prefetcher hits page cache: no disk I/O, one more busy core'
            }}
          </text>
          <g v-for="(b, ci) in r.cpu" :key="'cpu-' + ci">
            <rect
              class="bf-b-cpu"
              :x="X0 + b[0] * U + 1"
              :y="k * 104 + 60"
              :width="b[1] * U - 2"
              height="24"
              rx="3"
            />
            <text class="bf-t-fg" :x="X0 + (b[0] + b[1] / 2) * U" :y="k * 104 + 76" text-anchor="middle">
              {{ isZh ? '算' : 'compute' }}
            </text>
          </g>
          <line
            :x1="X0 + r.end * U"
            :x2="X0 + r.end * U"
            :y1="k * 104 + 24"
            :y2="k * 104 + 90"
            stroke="currentColor"
            stroke-width="1.5"
          />
          <text class="bf-t-fg" :x="X0 + r.end * U + 4" :y="k * 104 + 96">done</text>
        </g>
        <line class="bf-playhead" :x1="playheadX" :x2="playheadX" y1="6" y2="206" />
        <circle :cx="playheadX" cy="6" r="3.5" fill="var(--gl-brand-orange, #FF5C00)" />
      </svg>

      <div class="blog-oled" aria-live="polite">
        <span class="blog-oled-kpis">
          <span><span class="k">t = </span><strong>{{ liveInspect.uLabel }}</strong></span>
          <span><span class="k">{{ isZh ? '无预取 ' : 'NO PF ' }}</span><strong>{{ liveInspect.baseIo }}</strong></span>
          <span>
            <span class="k">{{ isZh ? '开预取 ' : 'WITH PF ' }}</span>
            <strong :class="liveInspect.stallWarn ? 'hot' : 'ok'">{{ liveInspect.pfIo }}</strong>
          </span>
        </span>
        <span class="blog-oled-log">
          {{
            liveInspect.stallWarn
              ? isZh
                ? '⚠ 后台预取占满磁盘队列，前台按需读与 CPU 被迫空等'
                : '⚠ Speculative prefetch occupies the disk slot while demand read & CPU stall'
              : scenario.note
          }}
        </span>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>

<style scoped>
.tl-toolbar {
  justify-content: space-between;
}

.tl-svg {
  cursor: ew-resize;
  touch-action: none;
  user-select: none;
}
</style>
