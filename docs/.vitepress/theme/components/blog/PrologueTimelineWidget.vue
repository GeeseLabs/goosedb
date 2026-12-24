<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import {
  PROLOGUE_CLICKHOUSE_MILESTONES,
  PROLOGUE_DUCKDB_MILESTONES,
  PROLOGUE_TIMELINE_YEARS,
  type TimelineMilestone,
} from './data/prologueData'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const rootEl = ref<HTMLElement | null>(null)
const currentYear = ref(2027)
const running = ref(false)
const selected = ref<{ track: 'DuckDB' | 'ClickHouse join'; m: TimelineMilestone } | null>(null)

const yearLines = PROLOGUE_TIMELINE_YEARS.map((year, i) => ({
  year,
  x: 110 + i * 50,
}))

function xToYear(x: number): number {
  return 2016 + (x - 110) / 50
}

const playheadX = computed(() => 110 + (currentYear.value - 2016) * 50)

const allMilestones = computed(() => {
  const list = [
    ...PROLOGUE_DUCKDB_MILESTONES.map((m) => ({ track: 'DuckDB' as const, m, year: xToYear(m.x) })),
    ...PROLOGUE_CLICKHOUSE_MILESTONES.map((m) => ({ track: 'ClickHouse join' as const, m, year: xToYear(m.x) })),
  ]
  return list.sort((a, b) => a.year - b.year)
})

const activeMilestone = computed(() => {
  if (selected.value) return selected.value
  const reached = allMilestones.value.filter((item) => item.year <= currentYear.value + 0.05)
  return reached.length > 0 ? reached[reached.length - 1] : allMilestones.value[0]
})

const reachedDuck = computed(() => PROLOGUE_DUCKDB_MILESTONES.filter((m) => xToYear(m.x) <= currentYear.value + 0.05).length)
const reachedCh = computed(() => PROLOGUE_CLICKHOUSE_MILESTONES.filter((m) => xToYear(m.x) <= currentYear.value + 0.05).length)

let timer: ReturnType<typeof setInterval> | null = null
let inView = true
let observer: IntersectionObserver | null = null

function stopTimer() {
  if (timer) {
    clearInterval(timer)
    timer = null
  }
}

function syncTimer() {
  stopTimer()
  if (running.value && inView) {
    timer = setInterval(() => {
      if (currentYear.value >= 2027) {
        currentYear.value = 2016
      } else {
        currentYear.value += 1
      }
      selected.value = null
    }, 850)
  }
}

function togglePlay() {
  if (!running.value && currentYear.value >= 2027) {
    currentYear.value = 2016
  }
  running.value = !running.value
  selected.value = null
  syncTimer()
}

function stepYear() {
  running.value = false
  stopTimer()
  selected.value = null
  currentYear.value = currentYear.value >= 2027 ? 2016 : currentYear.value + 1
}

function pickMilestone(track: 'DuckDB' | 'ClickHouse join', m: TimelineMilestone) {
  running.value = false
  stopTimer()
  selected.value = { track, m }
  currentYear.value = Math.min(2027, Math.max(2016, Math.ceil(xToYear(m.x))))
}

onMounted(() => {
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
})

onBeforeUnmount(() => {
  stopTimer()
  observer?.disconnect()
})
</script>

<template>
  <figure class="blog-figure-wide" id="fig-timeline" ref="rootEl">
    <div class="blog-widget">
      <div class="blog-ctrl pt-toolbar">
        <label>
          {{ isZh ? '时间推演' : 'year' }}
          <input
            v-model.number="currentYear"
            type="range"
            min="2016"
            max="2027"
            step="1"
            :aria-label="isZh ? '演进年份' : 'Evolution year'"
            @input="selected = null; running = false; stopTimer()"
          />
          <b>{{ currentYear }}</b>
        </label>

        <span class="blog-seg" role="group" :aria-label="isZh ? '演进回放' : 'Timeline playback'">
          <button type="button" :aria-pressed="running" @click="togglePlay">
            {{ running ? (isZh ? '暂停' : 'Pause') : (isZh ? '回放 2016→2027' : 'Replay 2016→2027') }}
          </button>
          <button type="button" @click="stepYear">
            {{ isZh ? '+1 年' : '+1 yr' }}
          </button>
          <button type="button" @click="running = false; stopTimer(); selected = null; currentYear = 2027">
            {{ isZh ? '全部' : 'All' }}
          </button>
        </span>
      </div>

      <svg
        viewBox="0 0 680 230"
        role="img"
        :aria-label="
          isZh
            ? '交互时间线：点击任意节点或拖动年份滑块，观察 2016 到 2026 年 DuckDB 与 ClickHouse 走向收敛的里程碑。'
            : 'Interactive timeline: click any milestone or scrub years 2016 to 2026 to watch DuckDB and ClickHouse converge.'
        "
      >
        <g v-for="yl in yearLines" :key="yl.year">
          <line class="bf-grid" :x1="yl.x" :x2="yl.x" y1="20" y2="200" />
          <text :x="yl.x" y="218" text-anchor="middle" :opacity="yl.year <= currentYear ? 1 : 0.4">{{ yl.year }}</text>
        </g>

        <line
          :x1="playheadX"
          :x2="playheadX"
          y1="14"
          y2="202"
          stroke="var(--gl-brand-orange, #FF5C00)"
          stroke-width="1.5"
          stroke-dasharray="3 3"
          opacity="0.7"
        />

        <text x="8" y="64" class="bf-t-fg" style="font-weight: 600">DuckDB</text>
        <line x1="110" x2="660" y1="60" y2="60" stroke="var(--blog-fig-blue)" stroke-width="1.5" opacity="0.35" />
        <line x1="110" :x2="playheadX" y1="60" y2="60" stroke="var(--blog-fig-blue)" stroke-width="2" />
        <g
          v-for="m in PROLOGUE_DUCKDB_MILESTONES"
          :key="m.en"
          class="pt-node"
          :opacity="xToYear(m.x) <= currentYear + 0.05 ? 1 : 0.22"
          @click="pickMilestone('DuckDB', m)"
        >
          <circle
            :cx="m.x"
            cy="60"
            :r="activeMilestone?.m.en === m.en ? 6.5 : 4.5"
            fill="var(--blog-fig-blue)"
            :stroke="activeMilestone?.m.en === m.en ? 'var(--blog-fig-fg)' : 'none'"
            stroke-width="1.5"
          />
          <text :x="m.x" :y="m.yLabel" text-anchor="middle" class="bf-t-fg" style="font-size: 10.5px">
            {{ isZh ? m.zh : m.en }}
          </text>
        </g>

        <text x="8" y="154" class="bf-t-fg" style="font-weight: 600">ClickHouse join</text>
        <line x1="110" x2="660" y1="150" y2="150" stroke="var(--blog-fig-orange)" stroke-width="1.5" opacity="0.35" />
        <line x1="110" :x2="playheadX" y1="150" y2="150" stroke="var(--blog-fig-orange)" stroke-width="2" />
        <g
          v-for="m in PROLOGUE_CLICKHOUSE_MILESTONES"
          :key="m.en"
          class="pt-node"
          :opacity="xToYear(m.x) <= currentYear + 0.05 ? 1 : 0.22"
          @click="pickMilestone('ClickHouse join', m)"
        >
          <circle
            :cx="m.x"
            cy="150"
            :r="activeMilestone?.m.en === m.en ? 6.5 : 4.5"
            fill="var(--blog-fig-orange)"
            :stroke="activeMilestone?.m.en === m.en ? 'var(--blog-fig-fg)' : 'none'"
            stroke-width="1.5"
          />
          <text :x="m.x" :y="m.yLabel" text-anchor="middle" class="bf-t-fg" style="font-size: 10.5px">
            {{ isZh ? m.zh : m.en }}
          </text>
        </g>
      </svg>

      <div class="blog-oled" aria-live="polite">
        <span class="blog-oled-kpis">
          <span><span class="k">YEAR </span><strong>{{ currentYear }}</strong></span>
          <span><span class="k">DuckDB </span><strong class="ok">{{ reachedDuck }}/{{ PROLOGUE_DUCKDB_MILESTONES.length }}</strong></span>
          <span><span class="k">ClickHouse </span><strong class="hot">{{ reachedCh }}/{{ PROLOGUE_CLICKHOUSE_MILESTONES.length }}</strong></span>
        </span>
        <span class="blog-oled-log">
          {{ activeMilestone.track }} · {{ Math.floor(xToYear(activeMilestone.m.x)) }} —
          {{ isZh ? activeMilestone.m.zh : activeMilestone.m.en }}
        </span>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>

<style scoped>
.pt-toolbar {
  justify-content: space-between;
}

.pt-node {
  cursor: pointer;
  transition: opacity 180ms cubic-bezier(0.22, 1, 0.36, 1);
}
</style>
