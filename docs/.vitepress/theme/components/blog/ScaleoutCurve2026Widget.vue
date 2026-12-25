<!--
  Copyright 2026 GooseDB Developers
  Licensed under the Apache License, Version 2.0
-->
<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import { ATHENA_120DPU, ATHENA_TRINO, TRACK1_M8GD2XL_SCALING, TRACK2_M8G8XL_SCALING } from '../../scaleoutData'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const root = ref<HTMLElement | null>(null)
const narrow = ref(false)
let ro: ResizeObserver | null = null
onMounted(() => {
  if (!root.value || typeof ResizeObserver === 'undefined') return
  ro = new ResizeObserver((e) => (narrow.value = e[0].contentRect.width < 520))
  ro.observe(root.value)
})
onBeforeUnmount(() => ro?.disconnect())

const track = ref<'thin8c' | 'fat32c'>('thin8c')
const suite = ref<'tpcds' | 'tpch'>('tpcds')
const selIdx = ref(3)

const gooseRows = computed(() =>
  (track.value === 'thin8c' ? TRACK1_M8GD2XL_SCALING : TRACK2_M8G8XL_SCALING).filter((r) => r.engine === 'GooseDB'),
)

const athenaDuckRef = computed(() => (suite.value === 'tpcds' ? ATHENA_120DPU.tpcdsWallS : ATHENA_120DPU.tpchWallS))
const athenaTrinoRef = computed(() => (suite.value === 'tpcds' ? ATHENA_TRINO.tpcdsWallS : ATHENA_TRINO.tpchWallS))

const pts = computed(() => {
  const rows = gooseRows.value
  const base = rows[0]
  return rows.map((r) => {
    const wall = suite.value === 'tpcds' ? r.tpcdsPqWallS : r.tpchPqWallS
    const baseWall = suite.value === 'tpcds' ? base.tpcdsPqWallS : base.tpchPqWallS
    const cost = suite.value === 'tpcds' ? r.tpcdsPqCostUsd : r.tpchPqCostUsd
    const scale = r.workerVcpus / base.workerVcpus
    return {
      ...r,
      wall,
      cost,
      scale,
      speedup: baseWall / wall,
      ideal: baseWall / scale,
    }
  })
})

const sel = computed(() => pts.value[Math.min(selIdx.value, pts.value.length - 1)] ?? pts.value[0])

const yBounds = computed(() => {
  const vals = [...pts.value.map((p) => p.wall), athenaDuckRef.value, athenaTrinoRef.value]
  const lo = Math.min(...vals) * 0.72
  const hi = Math.max(...vals) * 1.25
  return { lo, hi, logLo: Math.log10(lo), logHi: Math.log10(hi) }
})

const yTicks = computed(() => {
  const cands = [100, 200, 300, 500, 1000, 2000, 5000]
  return cands.filter((v) => v >= yBounds.value.lo * 0.95 && v <= yBounds.value.hi * 1.02)
})

const geo = computed(() => {
  const n = narrow.value
  const W = n ? 360 : 680
  const H = n ? 264 : 284
  const X0 = n ? 50 : 62
  const X1 = W - 18
  const Y1 = 30
  const Y0 = H - 46
  const colW = (X1 - X0) / pts.value.length
  const cx = (i: number) => X0 + (i + 0.5) * colW
  const y = (v: number) => {
    const lv = Math.log10(Math.max(1, v))
    const t = (lv - yBounds.value.logLo) / Math.max(0.01, yBounds.value.logHi - yBounds.value.logLo)
    return Y0 - t * (Y0 - Y1)
  }
  return { W, H, X0, X1, Y0, Y1, colW, cx, y }
})

const wallLine = computed(() =>
  pts.value.map((p, i) => `${geo.value.cx(i).toFixed(1)},${geo.value.y(p.wall).toFixed(1)}`).join(' '),
)

const idealLine = computed(() =>
  pts.value.map((p, i) => `${geo.value.cx(i).toFixed(1)},${geo.value.y(p.ideal).toFixed(1)}`).join(' '),
)
</script>

<template>
  <figure class="blog-figure-wide">
    <div ref="root" class="blog-widget" id="w-sf1000-scaleout-curve">
      <div class="blog-ctrl">
        <div class="blog-seg" role="group" :aria-label="isZh ? '实例轨道' : 'Instance track'">
          <button type="button" :aria-pressed="track === 'thin8c'" @click="track = 'thin8c'; selIdx = 3">
            {{ isZh ? '轨道 1：m8gd.2xlarge（1×→20×）' : 'Track 1: m8gd.2xlarge (1×→20×)' }}
          </button>
          <button type="button" :aria-pressed="track === 'fat32c'" @click="track = 'fat32c'; selIdx = 3">
            {{ isZh ? '轨道 2：m8g.8xlarge（1×→15×）' : 'Track 2: m8g.8xlarge (1×→15×)' }}
          </button>
        </div>
        <div class="blog-seg" role="group" :aria-label="isZh ? '查询套件' : 'Suite'">
          <button type="button" :aria-pressed="suite === 'tpcds'" @click="suite = 'tpcds'">TPC-DS 99Q</button>
          <button type="button" :aria-pressed="suite === 'tpch'" @click="suite = 'tpch'">TPC-H 22Q</button>
        </div>
      </div>

      <svg
        :viewBox="`0 0 ${geo.W} ${geo.H}`"
        class="sc26-svg"
        role="img"
        :aria-label="isZh ? '1 TB 水平扩展曲线' : '1 TB horizontal scaling curve'"
      >
        <text class="bf-t-fg" :x="geo.X0" y="15" font-weight="600" font-size="11">
          {{
            isZh
              ? `${track === 'thin8c' ? 'm8gd.2xlarge' : 'm8g.8xlarge'} ${suite === 'tpcds' ? 'TPC-DS 99 题' : 'TPC-H 22 题'} Parquet 总耗时（对数轴，秒）`
              : `${track === 'thin8c' ? 'm8gd.2xlarge' : 'm8g.8xlarge'} ${suite === 'tpcds' ? 'TPC-DS 99Q' : 'TPC-H 22Q'} Parquet wall time (log scale, s)`
          }}
        </text>

        <g v-for="t in yTicks" :key="t">
          <line class="bf-grid" :x1="geo.X0" :x2="geo.X1" :y1="geo.y(t)" :y2="geo.y(t)" />
          <text :x="geo.X0 - 7" :y="geo.y(t) + 3.5" text-anchor="end" font-size="10">{{ t }}s</text>
        </g>

        <!-- Athena Engine v3 (Trino) reference line -->
        <line
          :x1="geo.X0"
          :x2="geo.X1"
          :y1="geo.y(athenaTrinoRef)"
          :y2="geo.y(athenaTrinoRef)"
          stroke="var(--blog-fig-muted, #94a3b8)"
          stroke-width="1.3"
          stroke-dasharray="3 3"
        />
        <text
          :x="geo.X1 - 2"
          :y="geo.y(athenaTrinoRef) - 5"
          text-anchor="end"
          font-size="9.5"
          font-weight="600"
          fill="var(--blog-fig-muted, #64748b)"
        >
          Athena Trino v3: {{ athenaTrinoRef.toFixed(1) }}s
        </text>

        <!-- Athena DuckDB 120 DPU reference line -->
        <line
          :x1="geo.X0"
          :x2="geo.X1"
          :y1="geo.y(athenaDuckRef)"
          :y2="geo.y(athenaDuckRef)"
          stroke="var(--blog-fig-orange, #ff5c00)"
          stroke-width="1.6"
          stroke-dasharray="6 4"
        />
        <text
          :x="geo.X1 - 2"
          :y="geo.y(athenaDuckRef) - 6"
          text-anchor="end"
          font-size="10"
          font-weight="600"
          fill="var(--blog-fig-orange, #ff5c00)"
        >
          Athena DuckDB (120 DPU): {{ athenaDuckRef.toFixed(1) }}s
        </text>

        <!-- Ideal 1/N line -->
        <polyline
          :points="idealLine"
          fill="none"
          stroke="var(--blog-fig-muted, #94a3b8)"
          stroke-width="1.3"
          stroke-dasharray="4 4"
          opacity="0.7"
        />

        <!-- Measured GooseDB curve -->
        <polyline
          :points="wallLine"
          fill="none"
          stroke="var(--blog-fig-blue, #2563eb)"
          stroke-width="2.5"
        />

        <g v-for="(p, i) in pts" :key="p.tier" class="sc26-pt" @click="selIdx = i" @mouseenter="selIdx = i">
          <circle
            :cx="geo.cx(i)"
            :cy="geo.y(p.wall)"
            :r="selIdx === i ? 6 : 4.5"
            fill="var(--blog-fig-blue, #2563eb)"
          />
          <text
            class="bf-t-fg bf-halo"
            :x="geo.cx(i)"
            :y="geo.y(p.wall) - 10"
            text-anchor="middle"
            font-size="10.5"
            font-weight="700"
          >
            {{ p.wall.toFixed(1) }}s
          </text>
          <text
            :class="selIdx === i ? 'bf-t-fg' : ''"
            :x="geo.cx(i)"
            :y="geo.Y0 + 17"
            text-anchor="middle"
            :font-weight="selIdx === i ? '700' : '500'"
            font-size="10.5"
          >
            {{ p.tier }}
          </text>
          <text :x="geo.cx(i)" :y="geo.Y0 + 32" text-anchor="middle" font-size="9.5">
            ${{ p.cost.toFixed(2) }}
          </text>
        </g>
      </svg>

      <div class="blog-readout" aria-live="polite">
        <template v-if="isZh">
          <b>{{ sel.tier }}</b>
          <span class="m">（{{ sel.workerVcpus }} Worker vCPU / {{ sel.workerRamGib }} GiB）· {{ suite === 'tpcds' ? 'TPC-DS' : 'TPC-H' }} Parquet </span>
          <b style="color: var(--blog-fig-blue)">{{ sel.wall.toFixed(1) }}s</b>
          <span class="m">（相对 1× 提速 <b>{{ sel.speedup.toFixed(2) }}×</b>，按需 <b>${{ sel.cost.toFixed(2) }}</b>，完成 {{ suite === 'tpcds' ? sel.tpcdsDone : sel.tpchDone }}） · {{ sel.noteZh }}</span>
        </template>
        <template v-else>
          <b>{{ sel.tier }}</b>
          <span class="m"> ({{ sel.workerVcpus }} worker vCPU / {{ sel.workerRamGib }} GiB) · {{ suite === 'tpcds' ? 'TPC-DS' : 'TPC-H' }} Parquet </span>
          <b style="color: var(--blog-fig-blue)">{{ sel.wall.toFixed(1) }}s</b>
          <span class="m"> (<b>{{ sel.speedup.toFixed(2) }}×</b> vs 1×, On-Demand <b>${{ sel.cost.toFixed(2) }}</b>, {{ suite === 'tpcds' ? sel.tpcdsDone : sel.tpchDone }} done) · {{ sel.noteEn }}</span>
        </template>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>

<style scoped>
.sc26-svg {
  width: 100%;
  height: auto;
  display: block;
}
.sc26-pt {
  cursor: pointer;
}
</style>
