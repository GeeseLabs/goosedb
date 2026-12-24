<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, onBeforeUnmount, onMounted, reactive, ref } from 'vue'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const rootEl = ref<HTMLElement | null>(null)
const running = ref(false)
const state = reactive({
  tick: 0,
  ram: 32,
  nvme: 14,
  s3MiB: 0,
  drainOpen: false,
  nvmeForceCap: false,
  producerRate: 4,
  consumerRate: 4,
  nvmeSlots: 0,
  s3Slots: 0,
  backpressureTicks: 0,
  hybridExtents: 0,
  logKey: 'steady' as 'steady' | 'open' | 'close' | 'nvme' | 'nvme_cap' | 's3' | 'bp' | 'reset',
  logVal: 0,
})

const slotIndices = [0, 1, 2, 3, 4, 5, 6, 7]

let timer: ReturnType<typeof setInterval> | null = null
let inView = true
let observer: IntersectionObserver | null = null

const ramPct = computed(() => Math.round(state.ram))
const nvmePct = computed(() => Math.round(state.nvme))
const s3Height = computed(() => Math.min(100, Math.round((state.s3MiB / 240) * 100)))

const oledLog = computed(() => {
  const r = ramPct.value
  if (isZh.value) {
    switch (state.logKey) {
      case 'bp':
        return 'RAM 触顶 · 生产者协作让步，等待在途写槽位释放（0 OOM）'
      case 'open':
        return `RAM ${r}% >= 65% · 开启排泄闸，将大分区刷向本地 NVMe`
      case 'close':
        return `RAM ${r}% <= 45% · 关闭排泄闸（滞回防抖动）`
      case 'nvme_cap':
        return `NVMe 触 80% 上限 · 溢出 ${state.logVal} MiB 至 S3 RemoteBlockExtent`
      case 'nvme':
        return `排泄闸开启 · 向本地 NVMe 写入 ${state.logVal} MiB（q_local=${state.nvmeSlots}/8）`
      case 's3':
        return `NVMe >= 80% · 工作守恒溢出 S3 上传槽（q_s3=${state.s3Slots}/8，0 OOM）`
      case 'reset':
        return '已重置 · RAM 32% < 65% · 零拷贝 HotLocal / 直连 TCP 拉取'
      default:
        return `RAM ${r}% < 65% · 零拷贝 HotLocal / 直连 TCP 拉取`
    }
  }
  switch (state.logKey) {
    case 'bp':
      return 'RAM ceiling hit · producer yielding cooperatively until a write slot frees (0 OOM)'
    case 'open':
      return `RAM ${r}% >= 65% · drain gate OPEN, flushing hottest unconsumed buckets`
    case 'close':
      return `RAM ${r}% <= 45% · drain gate CLOSED (hysteresis prevents oscillation)`
    case 'nvme_cap':
      return `NVMe hit 80% cap · overflowing ${state.logVal} MiB to S3 RemoteBlockExtent`
    case 'nvme':
      return `Drain gate OPEN · flushing ${state.logVal} MiB to local NVMe (q_local=${state.nvmeSlots}/8)`
    case 's3':
      return `NVMe >= 80% · work-conserving S3 upload active (q_s3=${state.s3Slots}/8, 0 OOM)`
    case 'reset':
      return 'Reset · RAM 32% < 65% · zero-copy HotLocal / direct TCP pull active'
    default:
      return `RAM ${r}% < 65% · HotLocal / direct TCP pull active`
  }
})

function step() {
  state.tick += 1
  state.nvmeSlots = 0
  state.s3Slots = 0
  let logKey: typeof state.logKey = 'steady'
  let logVal = 0

  if (state.ram < 95) {
    state.ram = Math.min(98, state.ram + state.producerRate)
  } else {
    state.backpressureTicks += 1
    logKey = 'bp'
  }

  const ramPull = Math.min(state.ram, state.consumerRate)
  state.ram -= ramPull
  const remPull = state.consumerRate - ramPull
  if (remPull > 0 && state.nvme > 0) {
    state.nvme = Math.max(0, state.nvme - remPull * 0.8)
  } else if (state.nvme > 0 && !state.nvmeForceCap) {
    state.nvme = Math.max(0, state.nvme - 1.5)
  }

  if (!state.drainOpen && state.ram >= 65) {
    state.drainOpen = true
    logKey = 'open'
  } else if (state.drainOpen && state.ram <= 45) {
    state.drainOpen = false
    logKey = 'close'
  }

  if (state.drainOpen) {
    const drainAmt = Math.min(10, Math.max(4, state.ram - 42))
    state.ram = Math.max(0, state.ram - drainAmt)
    if (state.nvme < 80) {
      const toNvme = Math.min(drainAmt, 80 - state.nvme)
      state.nvme += toNvme
      state.nvmeSlots = Math.min(8, Math.ceil(toNvme))
      const overflow = drainAmt - toNvme
      if (overflow > 0) {
        const s3Delta = Math.round(overflow * 2.5)
        state.s3MiB += s3Delta
        state.s3Slots = Math.min(8, Math.ceil(overflow))
        state.hybridExtents += 1
        logKey = 'nvme_cap'
        logVal = s3Delta
      } else if (logKey === 'steady') {
        logKey = 'nvme'
        logVal = Math.round(toNvme * 2)
      }
    } else {
      state.s3MiB += Math.round(drainAmt * 2.5)
      state.s3Slots = Math.min(8, Math.ceil(drainAmt * 0.8))
      state.hybridExtents += 1
      logKey = 's3'
    }
  }

  state.logKey = logKey
  state.logVal = logVal
}

function pushBatch() {
  state.ram = Math.min(98, state.ram + 14)
  step()
}

function injectSkew() {
  state.ram = Math.min(98, state.ram + 46)
  state.nvme = Math.min(82, state.nvme + 38)
  step()
}

function toggleNvmeCap() {
  state.nvmeForceCap = !state.nvmeForceCap
  if (state.nvmeForceCap) state.nvme = 80
  step()
}

function syncTimer() {
  if (timer) {
    clearInterval(timer)
    timer = null
  }
  if (running.value && inView) {
    timer = setInterval(step, 650)
  }
}

function togglePlay() {
  running.value = !running.value
  syncTimer()
}

function stepManual() {
  running.value = false
  syncTimer()
  step()
}

function reset() {
  Object.assign(state, {
    tick: 0,
    ram: 32,
    nvme: 14,
    s3MiB: 0,
    drainOpen: false,
    nvmeForceCap: false,
    producerRate: 4,
    consumerRate: 4,
    nvmeSlots: 0,
    s3Slots: 0,
    backpressureTicks: 0,
    hybridExtents: 0,
    logKey: 'reset',
    logVal: 0,
  })
}

onMounted(() => {
  const reduced = window.matchMedia?.('(prefers-reduced-motion: reduce)').matches ?? false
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
</script>

<template>
  <figure class="blog-figure-wide" ref="rootEl">
    <div
      class="blog-widget"
      id="w-shuffle-reservoir"
      role="region"
      :aria-label="
        isZh
          ? '交互式三级物理 Shuffle 蓄水池模拟器：RAM 45%–65% 双水位、本地 NVMe 槽位、S3 上传槽位与生产者反压'
          : 'Interactive three-tier physical shuffle reservoir simulator: RAM 45%–65% hysteresis, local NVMe slots, S3 upload slots, and producer backpressure'
      "
    >
      <div class="blog-ctrl sr-toolbar">
        <div class="sr-actions">
          <button type="button" class="blog-btn" @click="pushBatch">
            {{ isZh ? '+ 推入 5 MiB' : '+ Push 5 MiB' }}
          </button>
          <button type="button" class="blog-btn blog-btn-accent" @click="injectSkew">
            {{ isZh ? '⚡ 注入 10× 倾斜' : '⚡ Inject 10× Skew' }}
          </button>
          <button
            type="button"
            class="blog-btn"
            :aria-pressed="state.nvmeForceCap"
            @click="toggleNvmeCap"
          >
            {{ isZh ? '模拟 NVMe 80% 满盘' : 'Simulate NVMe 80% Cap' }}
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

      <div class="sr-grid">
        <!-- Tier 1: RAM Pool -->
        <div class="sr-tier">
          <div class="sr-tier-head">
            <span>{{ isZh ? 'TIER 1 · 内存池' : 'TIER 1 · RAM POOL' }}</span>
            <span class="blog-led">
              <i :class="['blog-led-dot', state.ram >= 90 ? 'err' : state.drainOpen ? 'hot' : '']" />
              {{
                state.ram >= 90
                  ? isZh
                    ? '反压让步'
                    : 'YIELDING'
                  : state.drainOpen
                    ? isZh
                      ? '排泄中'
                      : 'DRAINING'
                    : isZh
                      ? '热内存'
                      : 'HOT'
              }}
            </span>
          </div>
          <div class="sr-tier-title">
            <span>HotLocal / Wire</span>
            <span class="sr-pct">{{ ramPct }}%</span>
          </div>
          <div class="sr-tank">
            <div :class="['sr-fill sr-fill-ram', { draining: state.drainOpen, empty: ramPct === 0 }]" :style="{ height: ramPct + '%' }" />
            <div class="sr-mark sr-mark-high" style="bottom: 65%">
              <span>HIGH 65%</span>
            </div>
            <div class="sr-mark" style="bottom: 45%">
              <span>LOW 45%</span>
            </div>
          </div>
          <div class="sr-meta-row">
            <span>{{ isZh ? '排泄闸' : 'Drain gate' }}</span>
            <b>{{ state.drainOpen ? (isZh ? '开启 (→ 45%)' : 'OPEN (→ 45%)') : isZh ? '关闭' : 'CLOSED' }}</b>
          </div>
          <div class="sr-foot">
            {{
              state.drainOpen
                ? isZh
                  ? '正从最大未消费分区刷出，直至回落至 ≤ 45%。'
                  : 'Flushing largest unconsumed buckets until RAM <= 45%.'
                : isZh
                  ? '低于 65% — 数据块保持零拷贝驻留内存。'
                  : 'Below 65% — chunks stay zero-copy in memory.'
            }}
          </div>
        </div>

        <!-- Tier 2: Local NVMe -->
        <div class="sr-tier">
          <div class="sr-tier-head">
            <span>{{ isZh ? 'TIER 2 · 本地 NVMe' : 'TIER 2 · LOCAL NVME' }}</span>
            <span class="blog-led">
              <i :class="['blog-led-dot', nvmePct >= 80 ? 'warn' : '']" />
              {{
                nvmePct >= 80
                  ? isZh
                    ? '已达 80% 上限'
                    : 'CAPPED 80%'
                  : state.nvmeSlots > 0
                    ? isZh
                      ? '写入中'
                      : 'WRITING'
                    : isZh
                      ? '就绪'
                      : 'READY'
              }}
            </span>
          </div>
          <div class="sr-tier-title">
            <span>{{ isZh ? '本地落盘' : 'Spill Disk' }}</span>
            <span class="sr-pct">{{ nvmePct }}%</span>
          </div>
          <div class="sr-tank">
            <div :class="['sr-fill sr-fill-nvme', { saturated: nvmePct >= 80, empty: nvmePct === 0 }]" :style="{ height: nvmePct + '%' }" />
            <div class="sr-mark sr-mark-cap" style="bottom: 80%">
              <span>CAP 80%</span>
            </div>
          </div>
          <div class="sr-meta-row">
            <span>C_local</span>
            <span class="sr-slots" :aria-label="`C_local ${state.nvmeSlots}/8`">
              <i
                v-for="i in slotIndices"
                :key="'nv-' + i"
                :class="['sr-slot', { on: i < state.nvmeSlots, warn: i < state.nvmeSlots && nvmePct >= 80 }]"
              />
            </span>
          </div>
          <div class="sr-foot">
            {{
              nvmePct >= 80
                ? isZh
                  ? '磁盘水位触及 80% — 溢出块直接切往 S3 上传槽。'
                  : 'Disk cap hit — overflow blocks route straight to S3.'
                : isZh
                  ? '本地盘健康且 < 80%，优先承接 5 MiB 排泄块。'
                  : 'Healthy NVMe < 80% absorbs drained 5 MiB blocks first.'
            }}
          </div>
        </div>

        <!-- Tier 3: Object Store -->
        <div class="sr-tier">
          <div class="sr-tier-head">
            <span>{{ isZh ? 'TIER 3 · 对象存储' : 'TIER 3 · OBJECT STORE' }}</span>
            <span class="blog-led">
              <i :class="['blog-led-dot', state.s3Slots > 0 ? 'hot' : '']" />
              {{
                state.s3Slots > 0
                  ? isZh
                    ? '上传中'
                    : 'UPLOADING'
                  : state.s3MiB > 0
                    ? isZh
                      ? '混合清单'
                      : 'HYBRID'
                    : isZh
                      ? '待命'
                      : 'STANDBY'
              }}
            </span>
          </div>
          <div class="sr-tier-title">
            <span>{{ isZh ? 'S3 溢出层' : 'S3 Overflow' }}</span>
            <span class="sr-pct">{{ state.s3MiB }} MiB</span>
          </div>
          <div class="sr-tank">
            <div :class="['sr-fill sr-fill-s3', { empty: s3Height === 0 }]" :style="{ height: s3Height + '%' }" />
          </div>
          <div class="sr-meta-row">
            <span>C_s3</span>
            <span class="sr-slots" :aria-label="`C_s3 ${state.s3Slots}/8`">
              <i v-for="i in slotIndices" :key="'s3-' + i" :class="['sr-slot', { on: i < state.s3Slots, hot: i < state.s3Slots }]" />
            </span>
          </div>
          <div class="sr-foot">
            {{
              state.s3MiB > 0
                ? isZh
                  ? `ExchangeDirectory 已登记 ${state.hybridExtents} 个 RemoteBlockExtent。`
                  : `Hybrid ExchangeDirectory tracks ${state.hybridExtents} RemoteBlockExtents.`
                : isZh
                  ? '本地盘未饱和前零 S3 流量、零额外请求费。'
                  : 'Zero S3 traffic until NVMe reaches 80% or saturates.'
            }}
          </div>
        </div>
      </div>

      <div class="blog-ctrl sr-sliders">
        <label>
          {{ isZh ? '生产速率' : 'Producer' }}
          <input v-model.number="state.producerRate" type="range" min="0" max="14" step="1" />
          <b>{{ state.producerRate }} MiB/t</b>
        </label>
        <label>
          {{ isZh ? '消费拉取' : 'Consumer' }}
          <input v-model.number="state.consumerRate" type="range" min="1" max="10" step="1" />
          <b>{{ state.consumerRate }} MiB/t</b>
        </label>
      </div>

      <div class="blog-oled" aria-live="polite">
        <span class="blog-oled-kpis">
          <span><span class="k">TICK </span><strong>{{ state.tick }}</strong></span>
          <span><span class="k">OOM </span><strong class="ok">0</strong></span>
          <span>
            <span class="k">{{ isZh ? '反压 ' : 'BACKPRESSURE ' }}</span>
            <strong :class="{ warn: state.backpressureTicks > 0 }">{{ state.backpressureTicks }}</strong>
          </span>
          <span>
            <span class="k">{{ isZh ? 'S3 片段 ' : 'HYBRID EXTENTS ' }}</span>
            <strong :class="{ hot: state.hybridExtents > 0 }">{{ state.hybridExtents }}</strong>
          </span>
        </span>
        <span class="blog-oled-log">{{ oledLog }}</span>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>

<style scoped>
.sr-toolbar {
  justify-content: space-between;
  margin-bottom: 12px;
}

.sr-actions {
  display: inline-flex;
  flex-wrap: wrap;
  gap: 6px;
}

.sr-grid {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  border: 1px solid var(--blog-fig-rule);
  border-radius: var(--gl-radius-sm, 4px);
  overflow: hidden;
  background: var(--blog-fig-card);
}

@media (max-width: 720px) {
  .sr-grid {
    grid-template-columns: 1fr;
  }
}

.sr-tier {
  padding: 14px;
  display: flex;
  flex-direction: column;
  gap: 9px;
}

.sr-tier + .sr-tier {
  border-left: 1px solid var(--blog-fig-rule);
}

@media (max-width: 720px) {
  .sr-tier + .sr-tier {
    border-left: 0;
    border-top: 1px solid var(--blog-fig-rule);
  }
}

.sr-tier-head {
  display: flex;
  justify-content: space-between;
  align-items: center;
  font: 600 10.5px/1.2 var(--font-mono);
  letter-spacing: 0.05em;
  color: var(--blog-fig-muted);
}

.sr-tier-title {
  display: flex;
  justify-content: space-between;
  align-items: baseline;
  font-size: 14px;
  font-weight: 700;
  color: var(--blog-fig-fg);
}

.sr-pct {
  font: 700 17px/1 var(--font-mono);
  font-variant-numeric: tabular-nums;
}

.sr-tank {
  position: relative;
  height: 132px;
  border: 1px solid var(--blog-fig-rule);
  border-radius: 2px;
  background: var(--blog-fig-bg);
  overflow: hidden;
  display: flex;
  align-items: flex-end;
}

.sr-fill {
  width: 100%;
  transition: height 180ms cubic-bezier(0.22, 1, 0.36, 1), background-color 180ms cubic-bezier(0.22, 1, 0.36, 1);
}

.sr-fill.empty {
  border-top-width: 0 !important;
}

.sr-fill-ram {
  background: var(--gl-teal-soft, rgba(46, 125, 119, 0.14));
  border-top: 2px solid var(--gl-teal, var(--blog-fig-green));
}

.sr-fill-ram.draining {
  background: var(--gl-accent-soft, rgba(217, 83, 38, 0.14));
  border-top: 2px solid var(--gl-brand-orange, #FF5C00);
}

.sr-fill-nvme {
  background: var(--gl-peer-fill, rgba(90, 98, 112, 0.24));
  border-top: 2px solid var(--gl-peer-stroke, var(--blog-fig-slate));
}

.sr-fill-nvme.saturated {
  background: var(--gl-amber-soft, rgba(185, 126, 31, 0.16));
  border-top: 2px solid var(--gl-amber, #B97E1F);
}

.sr-fill-s3 {
  background: var(--gl-accent-soft, rgba(217, 83, 38, 0.14));
  border-top: 2px solid var(--blog-fig-orange);
}

.sr-mark {
  position: absolute;
  left: 0;
  right: 0;
  border-top: 1px dashed var(--blog-fig-muted);
  pointer-events: none;
}

.sr-mark-high {
  border-top: 1.5px solid var(--gl-brand-orange, #FF5C00);
}

.sr-mark-cap {
  border-top: 1.5px solid var(--gl-amber, #B97E1F);
}

.sr-mark span {
  position: absolute;
  right: 5px;
  top: -14px;
  font: 600 9.5px/1 var(--font-mono);
  color: var(--blog-fig-muted);
  background: var(--blog-fig-bg);
  padding: 1px 4px;
  border-radius: 2px;
}

.sr-mark-high span {
  color: var(--blog-fig-orange);
}

.sr-meta-row {
  display: flex;
  justify-content: space-between;
  align-items: center;
  font: 500 11px/1.2 var(--font-mono);
  color: var(--blog-fig-muted);
}

.sr-meta-row b {
  color: var(--blog-fig-fg);
  font-weight: 600;
}

.sr-slots {
  display: grid;
  grid-template-columns: repeat(8, 1fr);
  gap: 3px;
  width: 104px;
}

.sr-slot {
  display: block;
  height: 8px;
  border-radius: 1px;
  background: var(--blog-fig-neutral);
  border: 1px solid var(--blog-fig-rule);
}

.sr-slot.on {
  background: var(--gl-teal, var(--blog-fig-green));
  border-color: var(--gl-teal, var(--blog-fig-green));
}

.sr-slot.on.warn {
  background: var(--gl-amber, #B97E1F);
  border-color: var(--gl-amber, #B97E1F);
}

.sr-slot.on.hot {
  background: var(--blog-fig-orange);
  border-color: var(--blog-fig-orange);
}

.sr-foot {
  font: 400 11.5px/1.4 var(--font-mono);
  color: var(--blog-fig-muted);
  min-height: 32px;
}

.sr-sliders {
  margin: 10px 0 0;
}
</style>
