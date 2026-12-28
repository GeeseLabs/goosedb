<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import { CONCURRENCY_SWEEP } from './data/cloudWorkloadsSim'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const rootEl = ref<HTMLElement | null>(null)
const concN = ref<1 | 2 | 4>(4)
const spillMode = ref(false)
const tick = ref(3)
const running = ref(false)

const STEP_MS = 380
const workers = [0, 1, 2, 3]
const morselSlots = [0, 1, 2, 3, 4, 5, 6, 7]
const spillPartitions = [0, 1, 2, 3, 4, 5, 6, 7]

const basePoint = CONCURRENCY_SWEEP[1]
const point = computed(() => CONCURRENCY_SWEEP[concN.value])

const activeQueries = computed(() => (spillMode.value ? 1 : concN.value))

function cellQueryClass(workerIdx: number, slotIdx: number): string {
  const n = concN.value
  const t = tick.value
  const busy =
    spillMode.value ||
    n === 4 ||
    (n === 2 && (slotIdx + workerIdx + t) % 4 !== 0) ||
    (n === 1 && (slotIdx + workerIdx + t) % 3 !== 0)
  if (!busy) return ''
  const qIdx = (workerIdx + slotIdx + t) % activeQueries.value
  return `q${qIdx}`
}

const memHeightPct = computed(() => {
  if (!spillMode.value) return point.value.rssPct
  return 80 + (tick.value % 4) * 2
})

const activeSpillSlots = computed(() => {
  if (!spillMode.value) return 0
  return 4 + (tick.value % 4)
})

const wallMult = computed(() => point.value.med / basePoint.med)
const cpuMult = computed(() => point.value.copyCpu / basePoint.copyCpu)
const rxMult = computed(() => point.value.copyRx / basePoint.copyRx)

const cpuDriftPct = computed(() => ((cpuMult.value - 1) * 100).toFixed(1))
const rxDriftPct = computed(() => ((rxMult.value - 1) * 100).toFixed(1))

const invarianceRows = computed(() => {
  const d = point.value
  return [
    {
      id: 'wall',
      label: isZh.value ? `中位墙钟 (${d.med.toFixed(2)} s)` : `Median Wall (${d.med.toFixed(2)} s)`,
      mult: `${wallMult.value.toFixed(2)}×`,
      pct: Math.min(100, wallMult.value * 40),
      barClass: 'bar-wall',
    },
    {
      id: 'cpu',
      label: isZh.value ? `单份 CPU (${d.copyCpu.toFixed(2)} cs)` : `CPU / Copy (${d.copyCpu.toFixed(2)} cs)`,
      mult: `${cpuMult.value.toFixed(3)}×`,
      pct: cpuMult.value * 40,
      barClass: 'bar-cpu',
    },
    {
      id: 'wire',
      label: isZh.value ? `单份流量 (${d.copyRx.toFixed(3)} GiB)` : `Wire / Copy (${d.copyRx.toFixed(3)} GiB)`,
      mult: `${rxMult.value.toFixed(3)}×`,
      pct: rxMult.value * 40,
      barClass: 'bar-wire',
    },
  ]
})

const oledLog = computed(() => {
  if (spillMode.value) {
    return isZh.value
      ? '命中 2 GiB 上限：Witness 极值槽保留内存，786 MiB 超额分区流式落盘，零 OOM'
      : '2 GiB cap hit: Witness extrema pinned in RAM while 786 MiB streams to spill partitions (0 OOM)'
  }
  return isZh.value
    ? `N=${concN.value} 同查并发：墙钟因共享 2 物理核升至 ${wallMult.value.toFixed(2)}×，单份 CPU 与流量严格守恒`
    : `N=${concN.value} sharing: wall stretches ${wallMult.value.toFixed(2)}× across 2 physical cores; per-copy CPU & wire stay invariant`
})

let rafId: number | null = null
let lastTs = 0
let accumMs = 0
let inView = true
let observer: IntersectionObserver | null = null

function loop(ts: number) {
  if (!running.value || !inView) {
    rafId = null
    return
  }
  if (!lastTs) lastTs = ts
  const dt = Math.min(ts - lastTs, 250)
  lastTs = ts
  accumMs += dt
  while (accumMs >= STEP_MS) {
    tick.value += 1
    accumMs -= STEP_MS
  }
  rafId = requestAnimationFrame(loop)
}

function syncLoop() {
  if (running.value && inView && rafId === null) {
    lastTs = 0
    rafId = requestAnimationFrame(loop)
  } else if ((!running.value || !inView) && rafId !== null) {
    cancelAnimationFrame(rafId)
    rafId = null
  }
}

function selectN(next: 1 | 2 | 4) {
  spillMode.value = false
  concN.value = next
}

function toggleSpillMode() {
  spillMode.value = !spillMode.value
}

function togglePlay() {
  running.value = !running.value
  syncLoop()
}

function stepManual() {
  running.value = false
  syncLoop()
  tick.value += 1
}

function reset() {
  running.value = false
  syncLoop()
  spillMode.value = false
  concN.value = 4
  tick.value = 0
}

onMounted(() => {
  if (typeof window === 'undefined') return
  const reduced = window.matchMedia?.('(prefers-reduced-motion: reduce)').matches ?? false
  if (rootEl.value && typeof IntersectionObserver !== 'undefined') {
    observer = new IntersectionObserver(
      (entries) => {
        inView = entries[0]?.isIntersecting ?? true
        syncLoop()
      },
      { threshold: 0.1 },
    )
    observer.observe(rootEl.value)
  }
  if (!reduced) {
    running.value = true
    syncLoop()
  }
})

onBeforeUnmount(() => {
  if (rafId !== null) cancelAnimationFrame(rafId)
  observer?.disconnect()
})
</script>

<template>
  <figure class="blog-figure-wide" ref="rootEl">
    <div
      class="blog-widget"
      id="w-concurrency-invariance"
      role="region"
      :aria-label="
        isZh
          ? '共享 cgroup Morsel 线程池、单账本 2 GiB 分片落盘与物理功守恒模拟器'
          : 'Shared cgroup morsel pool, single-ledger 2 GiB spill, and physical-work invariance simulator'
      "
    >
      <div class="blog-ctrl ci-toolbar">
        <div class="ci-left">
          <span class="blog-seg" role="group" :aria-label="isZh ? '并发倍数' : 'Concurrency level'">
            <button type="button" :aria-pressed="!spillMode && concN === 1" @click="selectN(1)">N = 1</button>
            <button type="button" :aria-pressed="!spillMode && concN === 2" @click="selectN(2)">N = 2</button>
            <button type="button" :aria-pressed="!spillMode && concN === 4" @click="selectN(4)">N = 4</button>
          </span>
          <button
            type="button"
            class="blog-btn blog-btn-accent"
            :aria-pressed="spillMode"
            @click="toggleSpillMode"
          >
            {{ isZh ? '⚡ 锁死 2 GiB 跑 SF100 Q21' : '⚡ Lock 2 GiB Cap (SF100 Q21)' }}
          </button>
        </div>

        <span class="blog-seg" role="group" :aria-label="isZh ? '播放控制' : 'Transport controls'">
          <button type="button" :aria-pressed="running" @click="togglePlay">
            {{ running ? (isZh ? '暂停' : 'Pause') : (isZh ? '播放' : 'Play') }}
          </button>
          <button type="button" @click="stepManual">
            {{ isZh ? '单步' : 'Step' }}
          </button>
          <button type="button" @click="reset">
            {{ isZh ? '重置' : 'Reset' }}
          </button>
        </span>
      </div>

      <!-- 3-Bay Swiss Hardware Chassis -->
      <div class="ci-grid">
        <!-- Bay 1: Fixed 4-Worker Morsel Pool -->
        <div class="ci-bay">
          <div class="ci-bay-head">
            <span>{{ isZh ? '共享 cgroup Morsel 池' : 'SHARED MORSEL POOL' }}</span>
            <span class="blog-led">
              <i :class="['blog-led-dot', spillMode ? 'warn' : concN === 4 ? 'hot' : '']" />
              <span>4T FIXED</span>
            </span>
          </div>

          <div class="ci-workers">
            <div v-for="w in workers" :key="'w-' + w" class="ci-worker-row">
              <span class="ci-worker-lbl">W{{ w }}</span>
              <div class="ci-belt">
                <span
                  v-for="s in morselSlots"
                  :key="'m-' + w + '-' + s"
                  :class="['ci-cell', cellQueryClass(w, s)]"
                />
              </div>
            </div>
          </div>

          <div class="ci-legend">
            <span v-if="spillMode" class="ci-leg-item"><i class="ci-swatch q0" />SF100 Q21</span>
            <template v-else>
              <span v-for="q in concN" :key="'leg-' + q" class="ci-leg-item">
                <i :class="['ci-swatch', `q${q - 1}`]" />Q{{ q }}
              </span>
            </template>
            <span class="ci-leg-stat">
              {{ spillMode ? (isZh ? '0 线程超卖' : '0 oversub') : `${point.util.toFixed(2)} / 4 cores` }}
            </span>
          </div>
        </div>

        <!-- Bay 2: Single-Ledger RAM & Partitioned Spill -->
        <div class="ci-bay">
          <div class="ci-bay-head">
            <span>{{ isZh ? '单账本内存水位' : 'MEMORY LEDGER' }}</span>
            <span class="blog-led ci-led-nowrap">
              <i :class="['blog-led-dot', spillMode ? 'warn' : '']" />
              <span>{{ spillMode ? 'SPILLING' : '0 SPILL' }}</span>
            </span>
          </div>

          <div class="ci-tank">
            <div :class="['ci-tank-fill', { spilling: spillMode }]" :style="{ height: `${memHeightPct}%` }" />
            <div class="ci-cap-line" :style="{ bottom: spillMode ? '84%' : '82%' }">
              <span>{{ spillMode ? '2.0 GiB CAP' : '32 GiB BUDGET' }}</span>
            </div>
          </div>

          <div class="ci-spill-row">
            <span class="ci-spill-lbl">{{ isZh ? '落盘分片' : 'SPILL' }}</span>
            <span class="ci-spill-slots">
              <i
                v-for="p in spillPartitions"
                :key="'sp-' + p"
                :class="['ci-sp-seg', { on: p < activeSpillSlots }]"
              />
            </span>
            <b>{{ spillMode ? '786 MiB' : '0 B' }}</b>
          </div>

          <div class="ci-bay-foot">
            {{
              spillMode
                ? isZh
                  ? '峰值 RSS 2.17 GiB · 5.12 s · 0 OOM'
                  : 'Peak RSS 2.17 GiB · 5.12 s · 0 OOM'
                : isZh
                  ? `RSS ${point.rssText} · 共享 64 路预取`
                  : `RSS ${point.rssText} · shared 64-way`
            }}
          </div>
        </div>

        <!-- Bay 3: 1.00x Physical-Work Conservation Ruler -->
        <div class="ci-bay">
          <div class="ci-bay-head">
            <span>{{ isZh ? '物理功守恒标尺' : 'WORK CONSERVATION' }}</span>
            <span class="ci-ref-tag">1.00× = N=1</span>
          </div>

          <div class="ci-ruler">
            <div v-for="row in invarianceRows" :key="row.id" class="ci-inv-row">
              <div class="ci-inv-top">
                <span>{{ row.label }}</span>
                <strong :class="{ ok: row.id !== 'wall', warn: row.id === 'wall' && concN > 1 }">{{ row.mult }}</strong>
              </div>
              <div class="ci-inv-track">
                <div :class="['ci-inv-bar', row.barClass]" :style="{ width: `${row.pct}%` }" />
                <div class="ci-ref-line" />
              </div>
            </div>
            <div class="ci-scale-ticks">
              <span>0×</span>
              <span class="tick-1x">1.00×</span>
              <span>2.50×</span>
            </div>
          </div>

          <div class="ci-bay-foot">
            {{
              isZh
                ? `最慢长尾 ${point.max.toFixed(2)} s（论文参照 N=${concN} 中位 ${point.refMed.toFixed(2)} s）`
                : `Max tail ${point.max.toFixed(2)} s (paper N=${concN} ref: ${point.refMed.toFixed(2)} s)`
            }}
          </div>
        </div>
      </div>

      <div class="blog-oled" aria-live="polite">
        <span class="blog-oled-kpis">
          <template v-if="spillMode">
            <span><span class="k">CAP </span><strong class="warn">2.0 GiB HARD</strong></span>
            <span><span class="k">VmHWM </span><strong class="ok">2.17 GiB</strong></span>
            <span><span class="k">SPILL </span><strong>786 MiB</strong></span>
            <span><span class="k">Q21 </span><strong class="ok">5.12 s · OOM 0</strong></span>
          </template>
          <template v-else>
            <span><span class="k">CONC </span><strong>N={{ concN }} ({{ concN * 22 }}q)</strong></span>
            <span><span class="k">WALL </span><strong :class="concN > 1 ? 'warn' : ''">{{ point.med.toFixed(2) }} s ({{ wallMult.toFixed(2) }}×)</strong></span>
            <span><span class="k">CPU/Q </span><strong class="ok">{{ point.copyCpu.toFixed(2) }} cs ({{ cpuDriftPct }}%)</strong></span>
            <span><span class="k">WIRE/Q </span><strong class="ok">{{ point.copyRx.toFixed(3) }} GiB ({{ rxDriftPct }}%)</strong></span>
          </template>
        </span>
        <span class="blog-oled-log">{{ oledLog }}</span>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>

<style scoped>
.ci-toolbar {
  justify-content: space-between;
  margin-bottom: 12px;
}

.ci-left {
  display: inline-flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px;
}

.ci-grid {
  display: grid;
  grid-template-columns: 1.05fr 0.85fr 1.2fr;
  border: 1px solid var(--blog-fig-rule);
  border-radius: var(--gl-radius-sm);
  background: var(--blog-fig-card);
  overflow: hidden;
}

@media (max-width: 760px) {
  .ci-grid {
    grid-template-columns: 1fr;
  }
}

.ci-bay {
  padding: 13px 14px;
  display: flex;
  flex-direction: column;
  gap: 10px;
}

.ci-bay + .ci-bay {
  border-left: 1px solid var(--blog-fig-rule);
}

@media (max-width: 760px) {
  .ci-bay + .ci-bay {
    border-left: 0;
    border-top: 1px solid var(--blog-fig-rule);
  }
}

.ci-bay-head {
  display: flex;
  justify-content: space-between;
  align-items: center;
  gap: 6px;
  font: 600 10.5px/1.2 var(--font-mono);
  letter-spacing: 0.05em;
  text-transform: uppercase;
  color: var(--blog-fig-muted);
}

.ci-ref-tag {
  color: var(--blog-fig-fg);
  font-variant-numeric: tabular-nums;
  white-space: nowrap;
}

.ci-led-nowrap {
  white-space: nowrap;
}

/* Bay 1: Workers */
.ci-workers {
  display: flex;
  flex-direction: column;
  gap: 7px;
  margin-top: 2px;
}

.ci-worker-row {
  display: flex;
  align-items: center;
  gap: 8px;
  font: 600 11px/1 var(--font-mono);
}

.ci-worker-lbl {
  width: 24px;
  color: var(--blog-fig-muted);
  flex-shrink: 0;
}

.ci-belt {
  flex: 1;
  display: grid;
  grid-template-columns: repeat(8, minmax(0, 1fr));
  gap: 3px;
}

.ci-cell {
  height: 17px;
  border-radius: 2px;
  border: 1px solid var(--blog-fig-rule);
  background: var(--blog-fig-bg);
  transition: background-color 140ms var(--gl-ease-swiss), border-color 140ms var(--gl-ease-swiss);
}

.ci-cell.q0,
.ci-swatch.q0 {
  background: var(--blog-fig-orange);
  border-color: var(--blog-fig-orange);
}

.ci-cell.q1,
.ci-swatch.q1 {
  background: var(--gl-teal);
  border-color: var(--gl-teal);
}

.ci-cell.q2,
.ci-swatch.q2 {
  background: var(--blog-fig-blue);
  border-color: var(--blog-fig-blue);
}

.ci-cell.q3,
.ci-swatch.q3 {
  background: var(--gl-amber);
  border-color: var(--gl-amber);
}

.ci-legend {
  margin-top: auto;
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px 10px;
  font: 500 11px/1.3 var(--font-mono);
  color: var(--blog-fig-muted);
  font-variant-numeric: tabular-nums;
}

.ci-leg-item {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  color: var(--blog-fig-fg);
}

.ci-swatch {
  display: inline-block;
  width: 8px;
  height: 8px;
  border-radius: 1.5px;
  border: 1px solid transparent;
}

.ci-leg-stat {
  margin-left: auto;
}

/* Bay 2: Memory Tank */
.ci-tank {
  position: relative;
  height: 102px;
  border: 1px solid var(--blog-fig-rule);
  border-radius: 2px;
  background: var(--blog-fig-bg);
  display: flex;
  align-items: flex-end;
  overflow: hidden;
}

.ci-tank-fill {
  width: 100%;
  background: var(--gl-teal-soft);
  border-top: 2px solid var(--gl-teal);
  transition: height 180ms var(--gl-ease-swiss), background-color 180ms var(--gl-ease-swiss);
}

.ci-tank-fill.spilling {
  background: var(--gl-amber-soft);
  border-top: 2px solid var(--gl-brand-orange);
}

.ci-cap-line {
  position: absolute;
  left: 0;
  right: 0;
  border-top: 1.5px dashed var(--gl-brand-orange);
  pointer-events: none;
}

.ci-cap-line span {
  position: absolute;
  right: 5px;
  top: -15px;
  padding: 1px 4px;
  border-radius: 2px;
  background: var(--blog-fig-bg);
  font: 700 9.5px/1.1 var(--font-mono);
  color: var(--gl-accent-text);
}

.ci-spill-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 6px;
  font: 500 10.5px/1.2 var(--font-mono);
  color: var(--blog-fig-muted);
  font-variant-numeric: tabular-nums;
}

.ci-spill-row b {
  color: var(--blog-fig-fg);
  font-weight: 600;
}

.ci-spill-slots {
  flex: 1;
  display: grid;
  grid-template-columns: repeat(8, minmax(0, 1fr));
  gap: 2px;
}

.ci-sp-seg {
  display: block;
  height: 7px;
  border-radius: 1px;
  background: var(--blog-fig-neutral);
  border: 1px solid var(--blog-fig-rule);
  transition: background-color 140ms var(--gl-ease-swiss);
}

.ci-sp-seg.on {
  background: var(--gl-brand-orange);
  border-color: var(--gl-brand-orange);
}

/* Bay 3: Conservation Ruler */
.ci-ruler {
  display: flex;
  flex-direction: column;
  gap: 9px;
}

.ci-inv-row {
  display: flex;
  flex-direction: column;
  gap: 4px;
  font: 500 11px/1.2 var(--font-mono);
  font-variant-numeric: tabular-nums;
}

.ci-inv-top {
  display: flex;
  justify-content: space-between;
  gap: 6px;
  color: var(--blog-fig-fg);
}

.ci-inv-top strong.ok {
  color: var(--gl-teal);
}

.ci-inv-top strong.warn {
  color: var(--gl-amber);
}

.ci-inv-track {
  position: relative;
  height: 12px;
  background: var(--blog-fig-bg);
  border: 1px solid var(--blog-fig-rule);
  border-radius: 2px;
  overflow: hidden;
}

.ci-inv-bar {
  height: 100%;
  transition: width 180ms var(--gl-ease-swiss);
}

.bar-wall {
  background: var(--gl-amber);
}

.bar-cpu {
  background: var(--blog-fig-blue);
}

.bar-wire {
  background: var(--gl-teal);
}

.ci-ref-line {
  position: absolute;
  top: 0;
  bottom: 0;
  left: 40%;
  border-left: 1.5px dashed var(--gl-ink-3);
  pointer-events: none;
}

.ci-scale-ticks {
  position: relative;
  display: flex;
  justify-content: space-between;
  font: 500 9.5px/1 var(--font-mono);
  color: var(--blog-fig-muted);
}

.ci-scale-ticks .tick-1x {
  position: absolute;
  left: 40%;
  transform: translateX(-50%);
  color: var(--blog-fig-fg);
  font-weight: 600;
}

.ci-bay-foot {
  margin-top: auto;
  font: 500 11px/1.35 var(--font-mono);
  color: var(--blog-fig-muted);
  font-variant-numeric: tabular-nums;
}

@media (prefers-reduced-motion: reduce) {
  .ci-cell,
  .ci-tank-fill,
  .ci-sp-seg,
  .ci-inv-bar {
    transition: none;
  }
}
</style>
