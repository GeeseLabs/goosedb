<!--
  Copyright 2026 GooseDB Developers
  Licensed under the Apache License, Version 2.0
-->
<script setup lang="ts">
import { computed, ref, watch } from 'vue'

export interface SkylineQueryItem {
  id: string
  suite?: string
  goose_s: number | null
  duck_s: number | null
  duck_status?: string
  speedup_vs_duck?: number | null
}

const props = withDefaults(
  defineProps<{
    queries: SkylineQueryItem[]
    lang?: 'en' | 'zh'
    peerLabel?: string
    compact?: boolean
  }>(),
  {
    lang: 'en',
    peerLabel: 'DuckDB',
    compact: false,
  },
)

const isZh = computed(() => props.lang === 'zh')
const hoveredId = ref<string | null>(null)
const pinnedId = ref<string | null>(null)

watch(
  () => props.queries,
  (next) => {
    const ids = new Set(next.map((q) => q.id))
    if (hoveredId.value && !ids.has(hoveredId.value)) hoveredId.value = null
    if (pinnedId.value && !ids.has(pinnedId.value)) pinnedId.value = null
  },
)

interface ComputedBar {
  item: SkylineQueryItem
  id: string
  sp: number
  isOom: boolean
  toneClass: 'is-oom' | 'is-fast' | 'is-win' | 'is-slower'
  style: Record<string, string>
  ariaLabel: string
}

function fmtSec(v: number | null | undefined): string {
  if (v == null || !Number.isFinite(v)) return '—'
  if (v >= 100) return `${v.toFixed(1)} s`
  return `${v.toFixed(2)} s`
}

function fmtRatio(v: number): string {
  if (v >= 10) return `${v.toFixed(1)}×`
  return `${v.toFixed(2)}×`
}

const bars = computed<ComputedBar[]>(() =>
  props.queries.map((q) => {
    const isOom = Boolean(q.duck_status && q.duck_status !== 'ok')
    const rawSp =
      q.speedup_vs_duck ??
      (q.goose_s && q.duck_s && q.goose_s > 0 ? q.duck_s / q.goose_s : 1)
    const sp = Number.isFinite(rawSp) && rawSp > 0 ? rawSp : 1

    if (isOom) {
      return {
        item: q,
        id: q.id,
        sp,
        isOom: true,
        toneClass: 'is-oom',
        style: {
          bottom: '33.3333%',
          height: '66.6667%',
        },
        ariaLabel: `${q.id}: GooseDB ${fmtSec(q.goose_s)} vs ${props.peerLabel} OOM`,
      }
    }

    if (sp >= 1) {
      const clampedLog = Math.min(4, Math.log2(sp))
      const hPct = Math.max(1.8, (clampedLog / 6) * 100)
      return {
        item: q,
        id: q.id,
        sp,
        isOom: false,
        toneClass: sp >= 2 ? 'is-fast' : 'is-win',
        style: {
          bottom: '33.3333%',
          height: `${hPct.toFixed(3)}%`,
        },
        ariaLabel: `${q.id}: GooseDB ${fmtSec(q.goose_s)} vs ${props.peerLabel} ${fmtSec(q.duck_s)} (${fmtRatio(sp)})`,
      }
    }

    const negLog = Math.min(2, -Math.log2(Math.max(0.25, sp)))
    const hPct = Math.max(1.8, (negLog / 6) * 100)
    return {
      item: q,
      id: q.id,
      sp,
      isOom: false,
      toneClass: 'is-slower',
      style: {
        top: '66.6667%',
        height: `${hPct.toFixed(3)}%`,
      },
      ariaLabel: `${q.id}: GooseDB ${fmtSec(q.goose_s)} vs ${props.peerLabel} ${fmtSec(q.duck_s)} (${fmtRatio(sp)})`,
    }
  }),
)

const stats = computed(() => {
  const list = bars.value
  const total = list.length
  const faster = list.filter((b) => b.isOom || b.sp > 1).length
  const oomIds = list.filter((b) => b.isOom).map((b) => b.id)
  let best: ComputedBar | null = null
  for (const b of list) {
    if (!b.isOom && (!best || b.sp > best.sp)) best = b
  }
  const tpchCount = list.filter((b) => b.item.suite === 'tpch').length
  const tpcdsCount = list.filter((b) => b.item.suite === 'tpcds').length
  return {
    total,
    faster,
    oomIds,
    best,
    hasMixedSuites: tpchCount > 0 && tpcdsCount > 0,
    tpchPct: total > 0 ? (tpchCount / total) * 100 : 0,
    firstId: list[0]?.id ?? '',
    lastId: list[list.length - 1]?.id ?? '',
  }
})

const activeBar = computed<ComputedBar | null>(() => {
  const id = hoveredId.value ?? pinnedId.value
  if (!id) return null
  return bars.value.find((b) => b.id === id) ?? null
})

function togglePin(id: string) {
  pinnedId.value = pinnedId.value === id ? null : id
}

const trackStyle = computed(() => {
  const n = Math.max(1, bars.value.length)
  const gap = n > 80 ? '1.5px' : n > 40 ? '2.5px' : '5px'
  return {
    '--bar-count': String(n),
    '--bar-gap': gap,
  }
})
</script>

<template>
  <div class="sky-root" :class="{ 'is-compact': compact, 'is-many': bars.length > 40 }">
    <!-- 1-Line Tabular Monospace Readout Bar -->
    <div class="sky-readout" aria-live="polite">
      <div class="sky-readout-main">
        <template v-if="activeBar">
          <strong class="sky-qid">{{ activeBar.id }}</strong>
          <span class="sky-sep">·</span>
          <span class="sky-pair">
            GooseDB <strong>{{ fmtSec(activeBar.item.goose_s) }}</strong>
            vs {{ peerLabel }}
            <strong v-if="activeBar.isOom" class="sky-oom-txt">OOM</strong>
            <span v-else>{{ fmtSec(activeBar.item.duck_s) }}</span>
          </span>
          <template v-if="!activeBar.isOom">
            <span class="sky-sep">·</span>
            <strong
              class="sky-sp"
              :class="activeBar.sp >= 1 ? 'is-pos' : 'is-neg'"
            >
              {{ fmtRatio(activeBar.sp) }}
            </strong>
          </template>
        </template>

        <template v-else>
          <strong class="sky-wins">
            {{ stats.faster }} / {{ stats.total }} {{ isZh ? '更快' : 'faster' }}
          </strong>
          <template v-if="stats.oomIds.length > 0">
            <span class="sky-sep">·</span>
            <strong class="sky-oom-txt">
              {{ peerLabel }} OOM ({{ stats.oomIds.join(', ') }})
            </strong>
          </template>
          <template v-if="stats.best">
            <span class="sky-sep">·</span>
            <span>
              {{ isZh ? '最高' : 'max' }}
              <strong class="sky-sp is-pos">{{ fmtRatio(stats.best.sp) }}</strong>
              <span class="sky-muted">&nbsp;({{ stats.best.id }})</span>
            </span>
          </template>
          <span class="sky-sep sky-hint-sep">·</span>
          <span class="sky-hint">
            {{ isZh ? '悬停或点击柱条查看单题耗时' : 'hover or tap any bar' }}
          </span>
        </template>
      </div>

      <div class="sky-legend" aria-hidden="true">
        <span class="sky-leg-item"><i class="sky-dot is-fast" />≥2×</span>
        <span class="sky-leg-item"><i class="sky-dot is-win" />1–2×</span>
        <span class="sky-leg-item"><i class="sky-dot is-slower" />&lt;1×</span>
        <span v-if="stats.oomIds.length > 0" class="sky-leg-item">
          <i class="sky-dot is-oom" />OOM
        </span>
      </div>
    </div>

    <!-- Pure HTML/CSS Skyline Frame (Zero Stretched SVG) -->
    <div class="sky-frame">
      <!-- Fixed Left Y-Axis Monospace Rail -->
      <div class="sky-yaxis" aria-hidden="true">
        <div class="sky-yaxis-plot">
          <span class="sky-ylabel is-top" style="top: 0%">16×</span>
          <span class="sky-ylabel" style="top: 33.3333%">4×</span>
          <span class="sky-ylabel is-base" style="top: 66.6667%">1×</span>
          <span class="sky-ylabel" style="top: 83.3333%">0.5×</span>
        </div>
        <div class="sky-yaxis-foot" />
      </div>

      <!-- Horizontal Scroll Wrapper (Scrolls Only on Narrow Mobile When > 40 Bars) -->
      <div class="sky-scroll">
        <div class="sky-scroll-inner" :style="trackStyle">
          <div class="sky-plot">
            <!-- Crisp CSS Horizontal Reference Hairlines -->
            <div class="sky-hline" style="top: 0%" aria-hidden="true" />
            <div class="sky-hline" style="top: 33.3333%" aria-hidden="true" />
            <div class="sky-hline is-baseline" style="top: 66.6667%" aria-hidden="true" />
            <div class="sky-hline" style="top: 83.3333%" aria-hidden="true" />

            <!-- Suite Divider Hairline When Displaying Combined TPC-H + TPC-DS -->
            <div
              v-if="stats.hasMixedSuites"
              class="sky-vline"
              :style="{ left: `${stats.tpchPct.toFixed(3)}%` }"
              aria-hidden="true"
            />

            <!-- Pure CSS Grid Query Bars -->
            <div
              class="sky-bars"
              role="group"
              :aria-label="
                isZh
                  ? `逐题加速比天际线（共 ${stats.total} 条查询）`
                  : `Per-query speedup skyline (${stats.total} queries)`
              "
            >
              <button
                v-for="b in bars"
                :key="b.id"
                type="button"
                class="sky-col"
                :class="{ 'is-active': activeBar?.id === b.id }"
                :aria-label="b.ariaLabel"
                @mouseenter="hoveredId = b.id"
                @mouseleave="hoveredId = null"
                @focus="hoveredId = b.id"
                @blur="hoveredId = null"
                @click="togglePin(b.id)"
              >
                <span class="sky-bar" :class="b.toneClass" :style="b.style" />
              </button>
            </div>
          </div>

          <!-- Crisp HTML X-Axis Tick Strip (Never Stretched!) -->
          <div v-if="bars.length <= 24" class="sky-xlabels" aria-hidden="true">
            <span
              v-for="(b, idx) in bars"
              :key="b.id"
              class="sky-xlabel"
              :class="{ 'is-hide-mobile': idx % 3 !== 0 && idx !== bars.length - 1 }"
            >
              {{ b.id }}
            </span>
          </div>

          <div v-else-if="stats.hasMixedSuites" class="sky-xzones" aria-hidden="true">
            <span class="sky-xzone" :style="{ width: `${stats.tpchPct.toFixed(3)}%` }">
              TPC-H (Q01–Q22)
            </span>
            <span class="sky-xzone is-second">
              TPC-DS (DS01–DS99)
            </span>
          </div>

          <div v-else class="sky-xrange" aria-hidden="true">
            <span>{{ stats.firstId }}</span>
            <span>{{ stats.lastId }}</span>
          </div>
        </div>
      </div>
    </div>
  </div>
</template>

<style scoped>
.sky-root {
  --sky-plot-h: 146px;
  --sky-foot-h: 20px;
  --sky-peer: rgba(90, 98, 112, 0.58);
  padding: 12px 0 10px;
  border-bottom: 1px solid var(--border);
}

.sky-root.is-compact {
  --sky-plot-h: 122px;
  padding: 10px 0 8px;
}

:global(html.dark) .sky-root {
  --sky-peer: rgba(154, 161, 174, 0.54);
}

/* Readout Bar */
.sky-readout {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 6px 14px;
  margin-bottom: 8px;
  font-family: var(--font-mono);
  font-size: 11.5px;
  line-height: 1.4;
  font-variant-numeric: tabular-nums;
  color: var(--ink-2);
}

.sky-readout-main {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px;
  min-height: 18px;
}

.sky-qid,
.sky-wins {
  font-weight: 700;
  color: var(--ink);
}

.sky-pair strong {
  font-weight: 700;
  color: var(--ink);
}

.sky-sp {
  font-weight: 800;
}

.sky-sp.is-pos {
  color: var(--brand-text);
}

.sky-sp.is-neg {
  color: var(--ink-muted);
}

.sky-oom-txt {
  font-weight: 700;
  color: var(--err);
}

.sky-sep,
.sky-muted,
.sky-hint {
  color: var(--ink-muted);
}

.sky-legend {
  display: inline-flex;
  align-items: center;
  gap: 10px;
  font-size: 11px;
  color: var(--ink-muted);
  flex-shrink: 0;
}

.sky-leg-item {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  white-space: nowrap;
}

.sky-dot {
  width: 7px;
  height: 7px;
  border-radius: 1px;
  display: inline-block;
}

.sky-dot.is-fast {
  background: var(--accent);
}

.sky-dot.is-win {
  background: var(--flow-s3, #2E7D77);
}

.sky-dot.is-slower {
  background: var(--sky-peer);
}

.sky-dot.is-oom {
  background: var(--err);
}

/* Frame: Fixed Left Y-Axis + Plot Area */
.sky-frame {
  display: grid;
  grid-template-columns: 38px minmax(0, 1fr);
  gap: 6px;
  align-items: start;
}

.sky-yaxis {
  display: flex;
  flex-direction: column;
  user-select: none;
}

.sky-yaxis-plot {
  position: relative;
  height: var(--sky-plot-h);
  margin-top: 6px;
}

.sky-yaxis-foot {
  height: var(--sky-foot-h);
}

.sky-ylabel {
  position: absolute;
  right: 2px;
  transform: translateY(-50%);
  font-family: var(--font-mono);
  font-size: 11px;
  font-weight: 500;
  line-height: 1;
  font-variant-numeric: tabular-nums;
  color: var(--ink-muted);
  white-space: nowrap;
}

.sky-ylabel.is-base {
  font-weight: 700;
  color: var(--ink);
}

/* Scroll Container */
.sky-scroll {
  min-width: 0;
  width: 100%;
  overflow-x: auto;
  overflow-y: hidden;
  -webkit-overflow-scrolling: touch;
}

.sky-scroll-inner {
  width: 100%;
}

.sky-plot {
  position: relative;
  height: var(--sky-plot-h);
  margin-top: 6px;
}

.sky-hline {
  position: absolute;
  left: 0;
  right: 0;
  height: 0;
  border-top: 1px solid var(--border);
  pointer-events: none;
  z-index: 1;
}

.sky-hline.is-baseline {
  border-top: 1.5px solid color-mix(in srgb, var(--ink) 52%, var(--border));
  z-index: 3;
}

.sky-vline {
  position: absolute;
  top: 0;
  bottom: 0;
  width: 0;
  border-left: 1px dashed var(--border-strong);
  pointer-events: none;
  z-index: 1;
}

/* Pure CSS Grid Bars (Uniform Crisp Geometry at 22, 99, or 121 Columns) */
.sky-bars {
  position: absolute;
  inset: 0;
  z-index: 2;
  display: grid;
  grid-template-columns: repeat(var(--bar-count), minmax(0, 1fr));
  gap: var(--bar-gap);
}

.sky-col {
  position: relative;
  padding: 0;
  margin: 0;
  border: 0;
  background: transparent;
  cursor: pointer;
  appearance: none;
}

.sky-col:hover,
.sky-col.is-active {
  background: color-mix(in srgb, var(--ink) 6%, transparent);
}

.sky-col:focus-visible {
  outline: 1px solid var(--brand-text);
  outline-offset: 0;
}

.sky-bar {
  position: absolute;
  left: 0;
  right: 0;
  display: block;
  border-radius: 1px;
  pointer-events: none;
}

.sky-bar.is-fast {
  background: var(--accent);
}

.sky-bar.is-win {
  background: var(--flow-s3, #2E7D77);
}

.sky-bar.is-slower {
  background: var(--sky-peer);
}

.sky-bar.is-oom {
  background: var(--err);
}

.sky-col:hover .sky-bar,
.sky-col.is-active .sky-bar {
  filter: brightness(1.08);
  box-shadow: 0 0 0 1px var(--ink);
}

/* Crisp Real-HTML X-Axis Labels & Suite Footers */
.sky-xlabels {
  display: grid;
  grid-template-columns: repeat(var(--bar-count), minmax(0, 1fr));
  gap: var(--bar-gap);
  height: var(--sky-foot-h);
  align-items: end;
}

.sky-xlabel {
  font-family: var(--font-mono);
  font-size: 10px;
  line-height: 1;
  font-variant-numeric: tabular-nums;
  color: var(--ink-muted);
  text-align: center;
  white-space: nowrap;
  overflow: hidden;
}

.sky-xzones {
  display: flex;
  align-items: center;
  height: var(--sky-foot-h);
  font-family: var(--font-mono);
  font-size: 10px;
  line-height: 1;
  letter-spacing: 0.03em;
  color: var(--ink-muted);
}

.sky-xzone {
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}

.sky-xzone.is-second {
  padding-left: 8px;
}

.sky-xrange {
  display: flex;
  align-items: center;
  justify-content: space-between;
  height: var(--sky-foot-h);
  font-family: var(--font-mono);
  font-size: 10px;
  line-height: 1;
  color: var(--ink-muted);
}

@media (max-width: 640px) {
  .sky-root.is-many .sky-scroll-inner {
    min-width: 540px;
  }

  .sky-hint,
  .sky-hint-sep {
    display: none;
  }

  .sky-xlabel {
    overflow: visible;
    display: flex;
    justify-content: center;
  }

  .sky-xlabel:first-child {
    justify-content: flex-start;
  }

  .sky-xlabel:last-child {
    justify-content: flex-end;
  }

  .sky-xlabel.is-hide-mobile {
    visibility: hidden;
  }
}
</style>
