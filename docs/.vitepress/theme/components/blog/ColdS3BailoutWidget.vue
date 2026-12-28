<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import { computeColdS3Metrics } from './data/cloudWorkloadsSim'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const rootEl = ref<HTMLElement | null>(null)
const mode = ref<'parquet' | 'goose'>('parquet')
const savings = ref(12)
const tick = ref(16)
const running = ref(false)

const MAX_TICK = 44
const TOTAL_CELLS = 28
const PROBE_CELLS = 4
const STEP_MS = 160

const cellIndices = Array.from({ length: TOTAL_CELLS }, (_, i) => i)
const pipeSlots = Array.from({ length: 16 }, (_, i) => i)

const metrics = computed(() => computeColdS3Metrics(mode.value, savings.value))
const speedup = computed(() => (metrics.value.naiveS / metrics.value.gooseS).toFixed(2))

// Progress curves aligned to real latency ratio (Lane B finishes by tick 22)
const progB = computed(() => Math.min(100, Math.round((tick.value / 22) * 100)))
const progA = computed(() =>
  Math.min(100, Math.round((tick.value / 22) * (metrics.value.gooseS / metrics.value.naiveS) * 100)),
)

const litCellsA = computed(() => Math.min(TOTAL_CELLS, Math.max(1, Math.round((progA.value / 100) * TOTAL_CELLS))))
const litCellsB = computed(() => Math.min(TOTAL_CELLS, Math.max(1, Math.round((progB.value / 100) * TOTAL_CELLS))))

// Has the 4-RG probe window been crossed on Lane B?
const probeDone = computed(() => mode.value === 'goose' || litCellsB.value > PROBE_CELLS)

// Deterministic skipped-page pattern when staying in selective page-skip mode (>= 25% savings)
function isCellPruned(idx: number): boolean {
  if (mode.value !== 'parquet' || metrics.value.bailout || idx < PROBE_CELLS) return false
  const keepPct = Math.max(12, 100 - savings.value)
  const hash = ((idx * 37 + 13) % 100)
  return hash >= keepPct
}

// Active S3 request wave slots (16 hardware VU segments representing 64-way prefetch budget)
const activePipeA = computed(() => (progA.value >= 100 ? 0 : 1))
const activePipeB = computed(() => {
  if (progB.value >= 100) return 0
  if (mode.value === 'goose') return 16
  if (!probeDone.value) return 3
  return metrics.value.bailout ? 16 : Math.max(4, Math.round((metrics.value.inflightB / 64) * 16))
})

const gateState = computed(() => {
  if (mode.value === 'goose') return 'NATIVE 64-WAY'
  if (metrics.value.bailout) return 'TRIPPED (<25%)'
  return 'CLOSED (≥25%)'
})

const gateClass = computed(() => {
  if (mode.value === 'goose') return 'ok'
  return metrics.value.bailout ? 'hot' : 'ok'
})

const oledLog = computed(() => {
  if (mode.value === 'goose') {
    return isZh.value
      ? '微分区元数据一次剪枝完成，64 路大块顺序流直入向量化算子'
      : 'Upfront micro-partition pruning complete; streaming 64 coalesced ranges'
  }
  if (metrics.value.bailout) {
    return isZh.value
      ? `前 4 组省流 ${savings.value}% < 25%：熔断逐组查偏移，晋升 64 路整块预取`
      : `4-RG probe saved ${savings.value}% < 25%: circuit breaker tripped → 64-way coalesced prefetch`
  }
  return isZh.value
    ? `前 4 组省流 ${savings.value}% ≥ 25%：保留批次 PageIndex 按页裁剪`
    : `4-RG probe saved ${savings.value}% ≥ 25%: batched PageIndex page-skipping stays active`
})

let rafId: number | null = null
let lastTs = 0
let accumMs = 0
let inView = true
let observer: IntersectionObserver | null = null

function advanceTick() {
  tick.value = tick.value >= MAX_TICK ? 2 : tick.value + 1
}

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
    advanceTick()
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

function togglePlay() {
  running.value = !running.value
  syncLoop()
}

function stepManual() {
  running.value = false
  syncLoop()
  advanceTick()
}

function reset() {
  running.value = false
  syncLoop()
  mode.value = 'parquet'
  savings.value = 12
  tick.value = 6
}

function selectTrap() {
  mode.value = 'parquet'
  savings.value = 12
  tick.value = 14
}

function selectSelective() {
  mode.value = 'parquet'
  savings.value = 80
  tick.value = 14
}

function selectGoose() {
  mode.value = 'goose'
  tick.value = 16
}

function onSliderInput() {
  mode.value = 'parquet'
  if (tick.value < 6) tick.value = 14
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
      id="w-cold-s3-bailout"
      role="region"
      :aria-label="
        isZh
          ? '冷 S3 外部单文件 Parquet 25% 省流自适应熔断模拟器'
          : 'Cold-S3 external single-file Parquet 25% wire-savings circuit breaker simulator'
      "
    >
      <div class="blog-ctrl s3-toolbar">
        <div class="s3-controls-left">
          <button
            type="button"
            class="blog-btn blog-btn-accent"
            :aria-pressed="mode === 'parquet' && savings < 25"
            @click="selectTrap"
          >
            {{ isZh ? '⚡ 低选择性陷阱 (省流 12%)' : '⚡ Unselective Trap (12%)' }}
          </button>
          <button
            type="button"
            class="blog-btn"
            :aria-pressed="mode === 'parquet' && savings >= 25"
            @click="selectSelective"
          >
            {{ isZh ? '高选择性过滤 (80%)' : 'Selective (80%)' }}
          </button>
          <button
            type="button"
            class="blog-btn"
            :aria-pressed="mode === 'goose'"
            @click="selectGoose"
          >
            {{ isZh ? '原生 .goose 微分区' : 'Native .goose' }}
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

      <div class="blog-ctrl s3-slider-row">
        <label class="s3-slider-lbl">
          <span>{{ isZh ? '前 4 组按页省流比' : '4-RG page wire savings' }}</span>
          <input
            v-model.number="savings"
            type="range"
            min="4"
            max="88"
            step="2"
            :disabled="mode === 'goose'"
            :aria-label="isZh ? '按页省流比' : 'Page wire savings percentage'"
            @input="onSliderInput"
          />
          <b>{{ mode === 'goose' ? '—' : `${savings}%` }}</b>
        </label>
        <span :class="['s3-thresh-chip', { tripped: mode === 'parquet' && metrics.bailout }]">
          {{
            mode === 'goose'
              ? isZh
                ? '规划期微分区裁剪'
                : 'UPFRONT MICRO-PARTITION PRUNE'
              : metrics.bailout
                ? isZh
                  ? '阈值 25% · 触发熔断 → 64 路合并预取'
                  : 'THRESHOLD 25% · TRIPPED → 64-WAY STREAM'
                : isZh
                  ? '阈值 25% · 保留批次 PageIndex 跳页'
                  : 'THRESHOLD 25% · KEEP PAGE SKIP'
          }}
        </span>
      </div>

      <!-- Hairline-divided 2-lane S3 instrument rack -->
      <div class="s3-rack">
        <!-- Lane A: Naive SSD-style serial RTTs -->
        <div class="s3-lane">
          <div class="s3-lane-head">
            <span class="s3-lane-title">
              {{
                isZh
                  ? '路径 A · 逐 RowGroup 延迟物化（4 路串行查偏移 + 拉稀疏页）'
                  : 'TRACK A · Per-RowGroup Late Materialization (4 drivers, serial RTTs)'
              }}
            </span>
            <span class="blog-led">
              <i class="blog-led-dot err" />
              <span class="s3-stat-val">{{ metrics.wavesA }} RTT · {{ metrics.naiveS.toFixed(2) }} s</span>
            </span>
          </div>

          <div class="rg-strip-wrap">
            <div class="rg-cells">
              <span
                v-for="idx in cellIndices"
                :key="'a-' + idx"
                :class="[
                  'rg-cell',
                  {
                    'done-a': idx < litCellsA,
                    'head-a': idx === litCellsA - 1 && progA < 100,
                  },
                ]"
              />
            </div>
            <div class="rg-cursor cursor-err" :style="{ left: `${progA}%` }" />
          </div>

          <div class="s3-lane-foot">
            <span>
              {{
                isZh
                  ? `进度 ${progA}%（~1,100 个小 RowGroup）`
                  : `Progress ${progA}% (~1,100 small RowGroups)`
              }}
            </span>
            <span class="s3-pipe-inline">
              <span class="s3-pipe-lbl">{{ isZh ? 'S3 并发槽' : 'S3 IN-FLIGHT' }}</span>
              <span class="s3-vu">
                <i v-for="s in pipeSlots" :key="'pa-' + s" :class="['vu-seg', { 'on-err': s < activePipeA }]" />
              </span>
              <b>4/64</b>
            </span>
            <span class="s3-stall-note">
              {{ isZh ? '等待 S3 RTT > 80% · 活跃核 < 0.5' : '>80% waiting on RTT · <0.5 core' }}
            </span>
          </div>
        </div>

        <!-- Lane B: GooseDB Batched PageIndex + 25% Circuit Breaker / Native .goose -->
        <div class="s3-lane">
          <div class="s3-lane-head">
            <span class="s3-lane-title">
              {{
                mode === 'goose'
                  ? isZh
                    ? '路径 B · 原生 .goose 微分区（规划期裁剪 + 64 路合并流）'
                    : 'TRACK B · Native .goose Micro-Partitions (Upfront prune + 64-way stream)'
                  : isZh
                    ? '路径 B · GooseDB 批次 PageIndex + 25% 线字节节省自适应熔断'
                    : 'TRACK B · GooseDB Batched PageIndex + 25% Wire-Savings Circuit Breaker'
              }}
            </span>
            <span class="blog-led">
              <i :class="['blog-led-dot', mode === 'goose' ? '' : metrics.bailout ? 'hot' : '']" />
              <span class="s3-stat-val">
                {{ metrics.wavesB }} {{ isZh ? '波' : 'waves' }} · {{ metrics.gooseS.toFixed(2) }} s ({{ speedup }}×)
              </span>
            </span>
          </div>

          <div class="rg-strip-wrap">
            <div class="rg-cells">
              <span
                v-for="idx in cellIndices"
                :key="'b-' + idx"
                :class="[
                  'rg-cell',
                  {
                    probe: mode === 'parquet' && idx < PROBE_CELLS,
                    'done-probe': mode === 'parquet' && idx < PROBE_CELLS && idx < litCellsB,
                    'done-bailout': mode === 'parquet' && metrics.bailout && idx >= PROBE_CELLS && idx < litCellsB,
                    'done-skip': mode === 'parquet' && !metrics.bailout && idx >= PROBE_CELLS && idx < litCellsB && !isCellPruned(idx),
                    'pruned-cell': mode === 'parquet' && !metrics.bailout && idx >= PROBE_CELLS && idx < litCellsB && isCellPruned(idx),
                    'done-goose': mode === 'goose' && idx < litCellsB,
                  },
                ]"
              />
            </div>

            <!-- 4-RG Probe Laser Gate -->
            <div
              v-if="mode === 'parquet'"
              :class="['probe-gate', { tripped: metrics.bailout && probeDone }]"
              :style="{ left: `${(PROBE_CELLS / TOTAL_CELLS) * 100}%` }"
            >
              <span class="probe-gate-tag">
                {{
                  metrics.bailout
                    ? isZh
                      ? '4-RG 探测 <25% → 熔断'
                      : '4-RG <25% → BAILOUT'
                    : isZh
                      ? '4-RG 探测 ≥25% → 跳页'
                      : '4-RG ≥25% → PAGE SKIP'
                }}
              </span>
            </div>

            <div
              :class="['rg-cursor', metrics.bailout ? 'cursor-hot' : 'cursor-ok']"
              :style="{ left: `${progB}%` }"
            />
          </div>

          <div class="s3-lane-foot">
            <span>
              {{
                isZh
                  ? `进度 ${progB}% · 网卡实收 ${metrics.wireGiB.toFixed(2)} GiB`
                  : `Progress ${progB}% · Wire ${metrics.wireGiB.toFixed(2)} GiB`
              }}
            </span>
            <span class="s3-pipe-inline">
              <span class="s3-pipe-lbl">{{ isZh ? 'S3 并发槽' : 'S3 IN-FLIGHT' }}</span>
              <span class="s3-vu">
                <i
                  v-for="s in pipeSlots"
                  :key="'pb-' + s"
                  :class="['vu-seg', { 'on-hot': metrics.bailout && s < activePipeB, 'on-ok': !metrics.bailout && s < activePipeB }]"
                />
              </span>
              <b>{{ metrics.inflightB }}/64</b>
            </span>
            <span>
              {{
                mode === 'goose'
                  ? isZh
                    ? '0 次额外偏移探测往返'
                    : '0 offset-probe round-trips'
                  : metrics.bailout
                    ? isZh
                      ? '跳过逐组偏移探测 · 吞吐拉满 4.4 Gbps'
                      : 'Offset RTTs bypassed · 4.4 Gbps stream'
                    : isZh
                      ? `省掉 ${savings}% 载荷字节 · 跳页划算`
                      : `Saved ${savings}% payload · skipping pays off`
              }}
            </span>
          </div>
        </div>
      </div>

      <div class="blog-oled" aria-live="polite">
        <span class="blog-oled-kpis">
          <span>
            <span class="k">GATE </span>
            <strong :class="gateClass">{{ gateState }}</strong>
          </span>
          <span>
            <span class="k">S3 WAVES </span>
            <strong>{{ metrics.wavesB }} vs {{ metrics.wavesA }}</strong>
          </span>
          <span>
            <span class="k">WIRE </span>
            <strong>{{ metrics.wireGiB.toFixed(2) }} GiB</strong>
          </span>
          <span>
            <span class="k">i8g </span>
            <strong class="ok">{{ metrics.gooseS.toFixed(2) }} s ({{ speedup }}×)</strong>
          </span>
        </span>
        <span class="blog-oled-log">{{ oledLog }}</span>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>

<style scoped>
.s3-toolbar {
  justify-content: space-between;
  margin-bottom: 8px;
}

.s3-controls-left {
  display: inline-flex;
  flex-wrap: wrap;
  gap: 6px;
}

.s3-slider-row {
  justify-content: space-between;
  padding-bottom: 10px;
  margin-bottom: 12px;
  border-bottom: 1px solid var(--blog-fig-rule);
}

.s3-slider-lbl input[type='range'] {
  width: 124px;
  accent-color: var(--gl-accent);
}

.s3-thresh-chip {
  font: 600 10.5px/1.2 var(--font-mono);
  letter-spacing: 0.03em;
  padding: 3px 8px;
  border-radius: 3px;
  border: 1px solid var(--blog-fig-rule);
  background: var(--blog-fig-card);
  color: var(--gl-teal);
}

.s3-thresh-chip.tripped {
  border-color: var(--gl-accent);
  background: var(--gl-accent-soft);
  color: var(--gl-accent-text);
}

.s3-rack {
  border: 1px solid var(--blog-fig-rule);
  border-radius: var(--gl-radius-sm);
  background: var(--blog-fig-card);
  overflow: hidden;
}

.s3-lane {
  padding: 13px 14px;
  display: flex;
  flex-direction: column;
  gap: 9px;
}

.s3-lane + .s3-lane {
  border-top: 1px solid var(--blog-fig-rule);
}

.s3-lane-head {
  display: flex;
  justify-content: space-between;
  align-items: center;
  flex-wrap: wrap;
  gap: 6px 12px;
}

.s3-lane-title {
  font: 600 11.5px/1.35 var(--font-mono);
  color: var(--blog-fig-fg);
}

.s3-stat-val {
  color: var(--blog-fig-fg);
  font-variant-numeric: tabular-nums;
}

.rg-strip-wrap {
  position: relative;
  padding: 4px;
  background: var(--blog-fig-bg);
  border: 1px solid var(--blog-fig-rule);
  border-radius: 3px;
  overflow: hidden;
}

.rg-cells {
  display: grid;
  grid-template-columns: repeat(28, minmax(0, 1fr));
  gap: 2px;
}

.rg-cell {
  height: 22px;
  border-radius: 1.5px;
  background: var(--blog-fig-neutral);
  transition: background-color 140ms var(--gl-ease-swiss), opacity 140ms var(--gl-ease-swiss);
}

.rg-cell.probe {
  background: var(--gl-amber-soft);
}

.rg-cell.done-a {
  background: var(--gl-err-soft);
  border-bottom: 2px solid var(--blog-fig-red);
}

.rg-cell.head-a {
  background: var(--blog-fig-red);
}

.rg-cell.done-probe {
  background: var(--gl-amber);
}

.rg-cell.done-bailout {
  background: var(--blog-fig-orange);
}

.rg-cell.done-skip {
  background: var(--gl-teal);
}

.rg-cell.pruned-cell {
  background: var(--blog-fig-bg);
  border: 1px dashed var(--blog-fig-rule);
}

.rg-cell.done-goose {
  background: var(--gl-teal);
}

.probe-gate {
  position: absolute;
  top: 0;
  bottom: 0;
  border-left: 2px dashed var(--gl-amber);
  pointer-events: none;
  z-index: 2;
  transition: border-color 140ms var(--gl-ease-swiss);
}

.probe-gate.tripped {
  border-left: 2px solid var(--gl-brand-orange);
}

.probe-gate-tag {
  position: absolute;
  left: 5px;
  top: 50%;
  transform: translateY(-50%);
  padding: 2px 6px;
  border-radius: 2px;
  background: var(--blog-fig-bg);
  border: 1px solid var(--blog-fig-rule);
  font: 700 10px/1.1 var(--font-mono);
  color: var(--gl-accent-text);
  white-space: nowrap;
}

.rg-cursor {
  position: absolute;
  top: 0;
  bottom: 0;
  width: 2px;
  transform: translateX(-1px);
  pointer-events: none;
  z-index: 3;
  transition: left 140ms var(--gl-ease-swiss);
}

.cursor-err {
  background: var(--blog-fig-red);
}

.cursor-hot {
  background: var(--gl-brand-orange);
}

.cursor-ok {
  background: var(--gl-teal);
}

.s3-lane-foot {
  display: flex;
  justify-content: space-between;
  align-items: center;
  flex-wrap: wrap;
  gap: 6px 14px;
  font: 500 11px/1.35 var(--font-mono);
  color: var(--blog-fig-muted);
  font-variant-numeric: tabular-nums;
}

.s3-pipe-inline {
  display: inline-flex;
  align-items: center;
  gap: 6px;
}

.s3-pipe-inline b {
  color: var(--blog-fig-fg);
  font-weight: 600;
}

.s3-pipe-lbl {
  font-size: 10px;
  letter-spacing: 0.04em;
}

.s3-vu {
  display: inline-grid;
  grid-template-columns: repeat(16, 4px);
  gap: 2px;
  align-items: center;
}

.vu-seg {
  display: block;
  height: 9px;
  border-radius: 1px;
  background: var(--blog-fig-neutral);
  transition: background-color 120ms var(--gl-ease-swiss);
}

.vu-seg.on-err {
  background: var(--blog-fig-red);
}

.vu-seg.on-hot {
  background: var(--gl-brand-orange);
}

.vu-seg.on-ok {
  background: var(--gl-teal);
}

.s3-stall-note {
  color: var(--blog-fig-red);
}

@media (max-width: 640px) {
  .rg-cells {
    gap: 1.5px;
  }

  .rg-cell {
    height: 20px;
  }

  .probe-gate-tag {
    font-size: 9px;
    padding: 1px 4px;
  }
}

@media (prefers-reduced-motion: reduce) {
  .rg-cell,
  .rg-cursor,
  .vu-seg {
    transition: none;
  }
}
</style>
