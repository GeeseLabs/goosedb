<!--
  Copyright 2026 GooseDB Developers
  Licensed under the Apache License, Version 2.0
  Design System: GeeseLabs Design System v1.0 (GeeseLabs/goose-design@669dce4)
-->
<script setup lang="ts">
import { computed, onMounted, ref } from 'vue'
import '../geeselabs-tokens.css'
import {
  allMatrixRuns,
  publicBenchmarks,
  triggerPolicy,
  type MatrixQueryRow,
  type MatrixRun,
  type MatrixSuiteSummary,
} from '../matrixData'

const props = withDefaults(defineProps<{ lang?: 'en' | 'zh' }>(), { lang: 'en' })
const isZh = computed(() => props.lang === 'zh')
const pub = publicBenchmarks
const publicTab = ref<'s64' | 's32' | 'dist' | 'p5'>('s64')

const selectedRunId = ref(allMatrixRuns[0]?.run_id ?? '')
const selectedSuite = ref<'all' | 'tpch' | 'tpcds'>('all')
const selectedMetric = ref<'time' | 'geomean' | 'rss' | 'spill'>('time')
const subView = ref<'skyline' | 'history'>('skyline')
const queryFilter = ref<'all' | 'tpch' | 'tpcds' | 'fast2x' | 'duck_wins' | 'oom_spill' | 'higher_rss' | 'refactor'>('all')
const searchText = ref('')
const sortKey = ref<'id' | 'goose_s' | 'base_s' | 'duck_s' | 'speedup' | 'rss' | 'spill'>('id')
const sortAsc = ref(true)
const hoveredQueryId = ref<string | null>(null)
const pinnedQueryId = ref<string | null>(null)
const showReproduce = ref(false)
const activeBayTab = ref<'diff' | 'import' | 'cold'>('diff')
const copiedBay = ref(false)

const currentRun = computed<MatrixRun>(
  () => allMatrixRuns.find((r) => r.run_id === selectedRunId.value) ?? allMatrixRuns[0],
)

const hasBaseArm = computed(() => Boolean(currentRun.value.base_revision))

const activeSummary = computed<MatrixSuiteSummary>(() => {
  const s = currentRun.value.summary
  if (selectedSuite.value === 'tpch' && s.tpch) return s.tpch
  if (selectedSuite.value === 'tpcds' && s.tpcds) return s.tpcds
  return s.all
})

const scaleGroups = computed(() => {
  const seen = new Map<string, MatrixRun[]>()
  for (const r of allMatrixRuns) {
    const key = `SF${r.scale_factor} · ${r.hardware.instance_type}`
    if (!seen.has(key)) seen.set(key, [])
    seen.get(key)!.push(r)
  }
  return Array.from(seen.entries()).map(([groupLabel, runs]) => ({
    groupLabel,
    latest: runs[0],
    runs,
  }))
})

const currentGroupRuns = computed(() => {
  const r = currentRun.value
  return allMatrixRuns
    .filter((x) => x.scale_factor === r.scale_factor && x.hardware.instance_type === r.hardware.instance_type)
    .slice()
    .reverse()
})

function selectRun(runId: string) {
  selectedRunId.value = runId
  pinnedQueryId.value = null
  hoveredQueryId.value = null
  const target = allMatrixRuns.find((r) => r.run_id === runId)
  if (target) {
    const siblings = allMatrixRuns.filter(
      (x) => x.scale_factor === target.scale_factor && x.hardware.instance_type === target.hardware.instance_type,
    )
    if (siblings.length <= 1 && subView.value === 'history') subView.value = 'skyline'
  }
  if (typeof window !== 'undefined') {
    const url = new URL(window.location.href)
    if (runId === allMatrixRuns[0]?.run_id) url.searchParams.delete('run')
    else url.searchParams.set('run', runId)
    window.history.replaceState(window.history.state, '', url)
  }
}

onMounted(() => {
  const requested = new URL(window.location.href).searchParams.get('run')
  if (requested && allMatrixRuns.some((r) => r.run_id === requested)) {
    selectedRunId.value = requested
  }
})

type SeriesTone = 's1' | 's2' | 's3' | 's4'

interface EngineBar {
  id: string
  name: string
  sub: string
  value: number
  display: string
  badge: string
  tone: SeriesTone
  isPrimary: boolean
  hasOom?: boolean
  oomList?: string[]
  pct: number
}

const leaderboardBars = computed<EngineBar[]>(() => {
  const s = activeSummary.value
  const r = currentRun.value
  const raw: Omit<EngineBar, 'pct'>[] = []

  if (selectedMetric.value === 'time') {
    raw.push({
      id: 'goose',
      name: `GooseDB ${r.goose_revision}`,
      sub: isZh.value
        ? `${s.goose_wins}/${s.total_queries} 胜 · 峰值 ${s.goose_max_rss_gib.toFixed(1)} GiB`
        : `${s.goose_wins}/${s.total_queries} wins · peak ${s.goose_max_rss_gib.toFixed(1)} GiB`,
      value: s.goose_total_common_s,
      display: `${s.goose_total_common_s.toFixed(1)} s`,
      badge: `${s.speedup_vs_duck.toFixed(2)}× ${isZh.value ? '更快' : 'faster'}`,
      tone: 's1',
      isPrimary: true,
    })
    if (hasBaseArm.value && s.base_total_s != null) {
      const delta = s.delta_vs_base_pct ?? 0
      raw.push({
        id: 'base',
        name: `GooseDB ${r.base_revision}`,
        sub: r.base_label ?? (isZh.value ? '重构前基线' : 'Pre-refactor baseline'),
        value: s.base_total_s,
        display: `${s.base_total_s.toFixed(1)} s`,
        badge: `${delta > 0 ? '+' : ''}${delta.toFixed(2)}%`,
        tone: 's3',
        isPrimary: false,
      })
    }
    raw.push({
      id: 'duck',
      name: `DuckDB ${r.duckdb_version}`,
      sub:
        s.duck_failed.length > 0
          ? isZh.value
            ? `${s.common_queries} 题完成 · 峰值 ${s.duck_max_rss_gib.toFixed(1)} GiB`
            : `${s.common_queries} ok · peak ${s.duck_max_rss_gib.toFixed(1)} GiB`
          : isZh.value
            ? `${s.common_queries} 题完成 · 峰值 ${s.duck_max_rss_gib.toFixed(1)} GiB`
            : `${s.common_queries} ok · peak ${s.duck_max_rss_gib.toFixed(1)} GiB`,
      value: s.duck_total_common_s,
      display: `${s.duck_total_common_s.toFixed(1)} s`,
      badge: `${(s.duck_total_common_s / Math.max(0.001, s.goose_total_common_s)).toFixed(2)}×`,
      tone: 's2',
      isPrimary: false,
      hasOom: s.duck_failed.length > 0,
      oomList: s.duck_failed,
    })
  } else if (selectedMetric.value === 'geomean') {
    const gRatio = s.geomean_goose_over_duck
    raw.push({
      id: 'goose',
      name: `GooseDB ${r.goose_revision}`,
      sub: isZh.value ? '逐题相对 DuckDB 几何平均（越低越快）' : 'Per-query geomean vs DuckDB (lower is faster)',
      value: gRatio,
      display: `${gRatio.toFixed(3)}×`,
      badge: `${(1 / Math.max(0.001, gRatio)).toFixed(2)}× ${isZh.value ? '更快' : 'faster'}`,
      tone: 's1',
      isPrimary: true,
    })
    raw.push({
      id: 'duck',
      name: `DuckDB ${r.duckdb_version}`,
      sub: isZh.value ? '基准线 (1.000×)' : 'Reference baseline (1.000×)',
      value: 1.0,
      display: '1.000×',
      badge: '1.00×',
      tone: 's2',
      isPrimary: false,
      hasOom: s.duck_failed.length > 0,
      oomList: s.duck_failed,
    })
  } else if (selectedMetric.value === 'rss') {
    const savedPct = s.duck_max_rss_gib > 0 ? (1 - s.goose_max_rss_gib / s.duck_max_rss_gib) * 100 : 0
    raw.push({
      id: 'goose',
      name: `GooseDB ${r.goose_revision}`,
      sub: isZh.value ? `单查询峰值内存（上限 ${r.memory_gib} GiB）` : `Peak single-query RSS (${r.memory_gib} GiB cap)`,
      value: s.goose_max_rss_gib,
      display: `${s.goose_max_rss_gib.toFixed(1)} GiB`,
      badge: `${savedPct >= 0 ? '-' : '+'}${Math.abs(savedPct).toFixed(0)}% RAM`,
      tone: 's1',
      isPrimary: true,
    })
    raw.push({
      id: 'duck',
      name: `DuckDB ${r.duckdb_version}`,
      sub:
        s.duck_failed.length > 0
          ? isZh.value
            ? `${s.duck_failed.join(', ')} 触发 ${r.memory_gib} GiB OOM`
            : `OOM at ${r.memory_gib} GiB on ${s.duck_failed.join(', ')}`
          : isZh.value
            ? '单查询峰值内存'
            : 'Peak single-query RSS',
      value: s.duck_max_rss_gib,
      display: `${s.duck_max_rss_gib.toFixed(1)} GiB`,
      badge: s.duck_failed.length > 0 ? 'OOM' : '1.00×',
      tone: 's2',
      isPrimary: false,
      hasOom: s.duck_failed.length > 0,
      oomList: s.duck_failed,
    })
  } else {
    const spillSaved = s.duck_total_spill_gib > 0 ? (1 - s.goose_total_spill_gib / s.duck_total_spill_gib) * 100 : 0
    raw.push({
      id: 'goose',
      name: `GooseDB ${r.goose_revision}`,
      sub: isZh.value ? '全套累计磁盘落盘量' : 'Total disk spill across suite',
      value: s.goose_total_spill_gib,
      display: `${s.goose_total_spill_gib.toFixed(1)} GiB`,
      badge: s.goose_total_spill_gib <= 0 ? '0 B' : s.duck_total_spill_gib > 0 ? `-${spillSaved.toFixed(0)}%` : '0 GiB',
      tone: s.goose_total_spill_gib > 0 ? 's4' : 's3',
      isPrimary: true,
    })
    raw.push({
      id: 'duck',
      name: `DuckDB ${r.duckdb_version}`,
      sub: isZh.value ? '全套累计磁盘落盘量' : 'Total disk spill across suite',
      value: s.duck_total_spill_gib,
      display: `${s.duck_total_spill_gib.toFixed(1)} GiB`,
      badge: s.duck_failed.length > 0 ? `+ ${s.duck_failed.join(', ')} OOM` : `${s.duck_total_spill_gib.toFixed(1)} GiB`,
      tone: 's2',
      isPrimary: false,
      hasOom: s.duck_failed.length > 0,
      oomList: s.duck_failed,
    })
  }

  const maxVal = Math.max(...raw.map((x) => x.value), 0.001)
  return raw.map((x) => ({
    ...x,
    pct: x.value <= 0 ? 2 : Math.max(4, (x.value / maxVal) * 100),
  }))
})

// Compact SVG Skyline (log2 scale)
const skylineQueries = computed(() => {
  const qs = currentRun.value.queries
  if (selectedSuite.value === 'all') return qs
  return qs.filter((q) => q.suite === selectedSuite.value)
})

const SKY_LEFT = 36
const SKY_RIGHT = 8
const SKY_STEP = 8.4
const SKY_H = 118
const SKY_BASE_Y = 86
const SKY_TOP_PAD = 10
const SKY_POS_LOG_MAX = 5.4
const SKY_NEG_LOG_MAX = 1.5

const skyViewWidth = computed(() => Math.max(SKY_LEFT + skylineQueries.value.length * SKY_STEP + SKY_RIGHT, 320))

function logY(ratio: number): number {
  const l = Math.log2(ratio)
  if (l >= 0) return SKY_BASE_Y - (l / SKY_POS_LOG_MAX) * (SKY_BASE_Y - SKY_TOP_PAD)
  return SKY_BASE_Y + (-l / SKY_NEG_LOG_MAX) * (SKY_H - SKY_BASE_Y - 10)
}

const skyGridLevels = [
  { label: '16×', y: logY(16) },
  { label: '4×', y: logY(4) },
  { label: '1×', y: SKY_BASE_Y, axis: true },
  { label: '0.5×', y: logY(0.5) },
]

function skylineBarGeom(q: MatrixQueryRow) {
  if (q.duck_status !== 'ok') {
    return { y: SKY_TOP_PAD, h: SKY_BASE_Y - SKY_TOP_PAD, cls: 'bar-oom' }
  }
  const sp = q.speedup_vs_duck ?? 1.0
  const log2 = Math.log2(Math.max(0.38, Math.min(44, sp)))
  if (log2 >= 0) {
    const h = Math.max(3, (log2 / SKY_POS_LOG_MAX) * (SKY_BASE_Y - SKY_TOP_PAD))
    return { y: SKY_BASE_Y - h, h, cls: sp >= 2.0 ? 'bar-fast' : 'bar-win' }
  }
  const h = Math.max(3, (-log2 / SKY_NEG_LOG_MAX) * (SKY_H - SKY_BASE_Y - 10))
  return { y: SKY_BASE_Y, h, cls: 'bar-duck' }
}

const inspectedQuery = computed<MatrixQueryRow | null>(() => {
  const targetId = hoveredQueryId.value ?? pinnedQueryId.value
  if (targetId) return skylineQueries.value.find((q) => q.id === targetId) ?? null
  return (
    skylineQueries.value.find((q) => q.duck_status !== 'ok') ??
    skylineQueries.value.reduce<MatrixQueryRow | null>(
      (best, q) => ((q.speedup_vs_duck ?? 0) > (best?.speedup_vs_duck ?? 0) ? q : best),
      null,
    )
  )
})

const historyChart = computed(() => {
  const runs = currentGroupRuns.value
  const W = 720
  const H = 118
  const L = 56
  const R = 44
  const T = 16
  const B = 24
  const pick = (r: MatrixRun) => {
    const s = selectedSuite.value === 'tpch' && r.summary.tpch ? r.summary.tpch : selectedSuite.value === 'tpcds' && r.summary.tpcds ? r.summary.tpcds : r.summary.all
    return { g: s.goose_total_common_s, d: s.duck_total_common_s }
  }
  const vals = runs.map(pick)
  const maxV = Math.max(...vals.flatMap((v) => [v.g, v.d]), 1) * 1.12
  const spanX = Math.max(1, runs.length - 1)
  const pts = runs.map((r, i) => {
    const v = vals[i]
    const x = runs.length === 1 ? (L + W - R) / 2 : L + (i / spanX) * (W - L - R)
    const yG = H - B - (v.g / maxV) * (H - T - B)
    const yD = H - B - (v.d / maxV) * (H - T - B)
    return { run: r, x, yG, yD, g: v.g, d: v.d }
  })
  return {
    W, H, L, R, T, B, maxV, pts,
    gooseLine: pts.map((p) => `${p.x.toFixed(1)},${p.yG.toFixed(1)}`).join(' '),
    duckLine: pts.map((p) => `${p.x.toFixed(1)},${p.yD.toFixed(1)}`).join(' '),
  }
})

const higherRssCount = computed(
  () =>
    currentRun.value.queries.filter(
      (q) => q.duck_status === 'ok' && q.goose_rss_gib != null && q.duck_rss_gib != null && q.goose_rss_gib > q.duck_rss_gib,
    ).length,
)

const tldrItems = computed<string[]>(() => {
  const r = currentRun.value
  const s = activeSummary.value
  const suiteLabel = selectedSuite.value === 'all' ? '121Q (TPC-H + TPC-DS)' : selectedSuite.value === 'tpch' ? 'TPC-H 22Q' : 'TPC-DS 99Q'
  const geomeanFaster = (1 / Math.max(0.001, s.geomean_goose_over_duck)).toFixed(2)
  const rssDeltaPct = s.duck_max_rss_gib > 0 ? Math.round((1 - s.goose_max_rss_gib / s.duck_max_rss_gib) * 100) : 0
  const oomQueries = currentRun.value.queries.filter((q) => q.duck_status !== 'ok')
  const items: string[] = []

  if (isZh.value) {
    items.push(
      `**整体耗时**：在 ${r.hardware.cloud} \`${r.hardware.instance_type}\`（SF${r.scale_factor}，${suiteLabel}）冷读测试中，GooseDB \`${r.goose_revision}\` 总耗时 **${s.goose_total_common_s.toFixed(1)}s** 对 DuckDB ${r.duckdb_version} **${s.duck_total_common_s.toFixed(1)}s**，整体快 **${s.speedup_vs_duck.toFixed(2)}×**（几何平均 **${geomeanFaster}×**），赢 **${s.goose_wins}/${s.total_queries}** 题。`,
    )
    if (oomQueries.length > 0) {
      const first = oomQueries[0]
      items.push(
        `**内存与抗 OOM**：峰值 RSS **${s.goose_max_rss_gib.toFixed(1)} GiB** 对 DuckDB **${s.duck_max_rss_gib.toFixed(1)} GiB**（低 **${rssDeltaPct}%**），累计落盘 **${s.goose_total_spill_gib.toFixed(1)} GiB** 对 **${s.duck_total_spill_gib.toFixed(1)} GiB**；DuckDB 在 \`${s.duck_failed.join(', ')}\` 触发 ${r.memory_gib} GiB OOM，而 GooseDB 在 \`${first.id}\` 以 **${fmtSec(first.goose_s)}**、**${(first.goose_spill_gib ?? 0).toFixed(1)} GiB** 落盘稳过。`,
      )
    } else {
      items.push(
        `**内存与落盘**：全场最高单查询 RSS **${s.goose_max_rss_gib.toFixed(1)} GiB** 对 DuckDB **${s.duck_max_rss_gib.toFixed(1)} GiB**（低 **${rssDeltaPct}%**），全套 **${s.goose_total_spill_gib.toFixed(1)} GiB** 落盘；其中 **${higherRssCount.value}** 条查询峰值内存略高，可点击上方「内存更高」筛选查看。`,
      )
    }
    if (hasBaseArm.value && s.delta_vs_base_pct != null) {
      const fasterCount = currentRun.value.queries.filter((q) => (q.delta_vs_base_pct ?? 0) < 0).length
      items.push(
        `**版本演进（A/B）**：相较重构前基线 \`${r.base_revision}\`，同硬件总耗时变化 **${fmtPct(s.delta_vs_base_pct)}**（**${fasterCount}/${r.queries.length}** 题提速），验证核心重构零回退。`,
      )
    }
  } else {
    items.push(
      `Speed: On ${r.hardware.cloud} ${r.hardware.instance_type} (SF${r.scale_factor}, ${suiteLabel}, cold Parquet), GooseDB ${r.goose_revision} finishes in ${s.goose_total_common_s.toFixed(1)}s vs DuckDB ${r.duckdb_version} ${s.duck_total_common_s.toFixed(1)}s — ${s.speedup_vs_duck.toFixed(2)}× faster overall (${geomeanFaster}× geomean), winning ${s.goose_wins}/${s.total_queries} queries.`,
    )
    if (oomQueries.length > 0) {
      const first = oomQueries[0]
      items.push(
        `Memory & OOM resilience: Peak RSS is ${s.goose_max_rss_gib.toFixed(1)} GiB vs DuckDB ${s.duck_max_rss_gib.toFixed(1)} GiB (-${rssDeltaPct}%), with ${s.goose_total_spill_gib.toFixed(1)} GiB vs ${s.duck_total_spill_gib.toFixed(1)} GiB total spill; DuckDB OOMs on ${s.duck_failed.join(', ')} at ${r.memory_gib} GiB while GooseDB completes ${first.id} in ${fmtSec(first.goose_s)} with ${(first.goose_spill_gib ?? 0).toFixed(1)} GiB spill.`,
      )
    } else {
      items.push(
        `Memory & spill: Highest single-query RSS is ${s.goose_max_rss_gib.toFixed(1)} GiB vs DuckDB ${s.duck_max_rss_gib.toFixed(1)} GiB (-${rssDeltaPct}%), completing all queries with ${s.goose_total_spill_gib.toFixed(1)} GiB disk spill (${higherRssCount.value} queries have higher RSS — use the Higher RSS filter above).`,
      )
    }
    if (hasBaseArm.value && s.delta_vs_base_pct != null) {
      const fasterCount = currentRun.value.queries.filter((q) => (q.delta_vs_base_pct ?? 0) < 0).length
      items.push(
        `Commit delta (A/B): ${fmtPct(s.delta_vs_base_pct)} wall time vs pre-refactor baseline ${r.base_revision} (${fasterCount}/${r.queries.length} queries faster on identical hardware).`,
      )
    }
  }
  return items
})

function toggleSort(key: typeof sortKey.value) {
  if (sortKey.value === key) sortAsc.value = !sortAsc.value
  else {
    sortKey.value = key
    sortAsc.value = key === 'id'
  }
}

function sortArrow(key: typeof sortKey.value): string {
  if (sortKey.value !== key) return ''
  return sortAsc.value ? ' ▲' : ' ▼'
}

const filteredQueries = computed(() => {
  const term = searchText.value.trim().toLowerCase()
  let list = currentRun.value.queries.slice()

  if (queryFilter.value === 'tpch') list = list.filter((q) => q.suite === 'tpch')
  else if (queryFilter.value === 'tpcds') list = list.filter((q) => q.suite === 'tpcds')
  else if (queryFilter.value === 'fast2x') list = list.filter((q) => (q.speedup_vs_duck ?? 0) >= 2.0 || q.duck_status !== 'ok')
  else if (queryFilter.value === 'duck_wins') list = list.filter((q) => q.duck_status === 'ok' && (q.speedup_vs_duck ?? 1) < 1.0)
  else if (queryFilter.value === 'oom_spill')
    list = list.filter((q) => q.duck_status !== 'ok' || (q.goose_spill_gib ?? 0) > 0 || (q.duck_spill_gib ?? 0) > 0)
  else if (queryFilter.value === 'higher_rss')
    list = list.filter(
      (q) => q.duck_status === 'ok' && q.goose_rss_gib != null && q.duck_rss_gib != null && q.goose_rss_gib > q.duck_rss_gib,
    )
  else if (queryFilter.value === 'refactor')
    list = list.filter((q) => q.delta_vs_base_pct != null && Math.abs(q.delta_vs_base_pct) >= 5.0)

  if (term) list = list.filter((q) => q.id.toLowerCase().includes(term) || q.suite.includes(term))

  const dir = sortAsc.value ? 1 : -1
  list.sort((a, b) => {
    if (sortKey.value === 'id') {
      const so = (a.suite === 'tpch' ? 0 : 1) - (b.suite === 'tpch' ? 0 : 1)
      if (so !== 0) return so * dir
      return (parseInt(a.id.replace(/\D+/g, ''), 10) - parseInt(b.id.replace(/\D+/g, ''), 10)) * dir
    }
    const pick = (q: MatrixQueryRow): number => {
      switch (sortKey.value) {
        case 'goose_s': return q.goose_s ?? 1e9
        case 'base_s': return q.base_s ?? 1e9
        case 'duck_s': return q.duck_status === 'ok' ? (q.duck_s ?? 1e9) : 1e9
        case 'speedup': return q.duck_status !== 'ok' ? 1e6 : (q.speedup_vs_duck ?? 0)
        case 'rss': return q.goose_rss_gib ?? 0
        case 'spill': return (q.duck_spill_gib ?? 0) + (q.goose_spill_gib ?? 0)
        default: return 0
      }
    }
    return (pick(a) - pick(b)) * dir
  })

  return list
})

const bayCommands = computed(() => {
  const r = currentRun.value
  const tier = r.hardware.instance_type === 'm8gd.16xlarge' ? 'S-64' : 'S-32'
  return {
    diff: `# Single-node P1 Cold-NVMe (zero-tuning 80% memory budget)
python3 benchmarks/runners/single_node.py \\
  --tier ${tier} --profile P1 --suite tpcds --scale 1000 \\
  --data-dir /mnt/nvme/data/tpcds-sf1000 --scratch-dir /mnt/nvme/scratch \\
  --goose-bin /usr/local/bin/goose --engines goose,duckdb \\
  --out ./results/${tier.toLowerCase()}-tpcds-p1.json`,
    import: `# Static Flock cluster (post-#908 CLI, zero autoscaler flags)
goose serve -w /mnt/nvme/Goosefile.toml --http 0.0.0.0:8080 \\
  --cluster-token-file /etc/goose-auth/cluster-token \\
  --token-file /etc/goose-auth/client-token
goose worker --join http://<coord-ip>:8080 \\
  --cluster-token-file /etc/goose-auth/cluster-token \\
  --scratch-dir /mnt/nvme/scratch`,
    cold: `# Distributed Flock P3 Cold-S3-Direct on D-128 (8× m8gd.4xlarge)
python3 benchmarks/runners/distributed_flock.py \\
  --tier D-128 --profile P3 --suite tpch --scale 1000 \\
  --origin http://<coord-ip>:8080 \\
  --s3-uri s3://<bucket>/datasets/sf1000/tpch \\
  --goose-bin /usr/local/bin/goose --out ./results/d128-tpch-p3.json`,
  }
})

const activeBayText = computed(() => bayCommands.value[activeBayTab.value])

async function copyBayCommand() {
  try {
    await navigator.clipboard.writeText(activeBayText.value)
    copiedBay.value = true
    window.setTimeout(() => { copiedBay.value = false }, 1600)
  } catch {
    copiedBay.value = false
  }
}

function fmtSec(v: number | null | undefined): string {
  if (v == null) return '—'
  return v >= 10 ? `${v.toFixed(2)}s` : `${v.toFixed(3)}s`
}

function fmtPct(v: number | null | undefined): string {
  if (v == null) return '—'
  return `${v > 0 ? '+' : ''}${v.toFixed(1)}%`
}
</script>

<template>
  <div class="gl-bm">
    <div class="gl-bm-wrap">
      <!-- 1. COMPACT HEADER + HARDWARE SWITCHER -->
      <header class="gl-head">
        <div class="gl-head-row">
          <div class="gl-title-group">
            <h1 class="gl-h1">{{ isZh ? 'GooseDB 性能基准' : 'GooseDB Benchmarks' }}</h1>
          </div>

          <div class="gl-hw-tabs" role="tablist" :aria-label="isZh ? '硬件与规模' : 'Hardware and scale'">
            <button
              v-for="grp in scaleGroups"
              :key="grp.groupLabel"
              type="button"
              role="tab"
              class="gl-hw-tab mono"
              :class="{
                active:
                  currentRun.scale_factor === grp.latest.scale_factor &&
                  currentRun.hardware.instance_type === grp.latest.hardware.instance_type,
              }"
              @click="selectRun(grp.latest.run_id)"
            >
              <strong>SF{{ grp.latest.scale_factor }}</strong>
              <span>{{ grp.latest.hardware.instance_type }}</span>
              <em>{{ grp.latest.summary.all.speedup_vs_duck.toFixed(2) }}×</em>
            </button>
          </div>
        </div>

        <div class="gl-subline mono">
          <span>
            {{ currentRun.hardware.cloud }} {{ currentRun.hardware.instance_type }} ({{ currentRun.hardware.vcpus }}c ·
            {{ currentRun.hardware.ram_gib }} GiB) · {{ currentRun.threads }}T / {{ currentRun.memory_gib }} GiB cap ·
            <a
              :href="`https://github.com/GeeseLabs/GooseDB/commit/${currentRun.goose_commit}`"
              target="_blank"
              rel="noopener"
              class="gl-sha"
            >
              GooseDB {{ currentRun.goose_revision }} ↗
            </a>
            vs DuckDB {{ currentRun.duckdb_version }} · {{ currentRun.date }} · cold Parquet (mincore=0)
          </span>

          <div v-if="currentGroupRuns.length > 1" class="gl-run-inline">
            <button
              v-for="r in currentGroupRuns"
              :key="r.run_id"
              type="button"
              :class="{ active: r.run_id === currentRun.run_id }"
              @click="selectRun(r.run_id)"
            >
              {{ r.goose_revision }}
            </button>
          </div>
        </div>
      </header>

      <!-- 2. UNIFIED SCOREBOARD + COMPACT 121-QUERY SKYLINE -->
      <section class="gl-overview">
        <div class="gl-toolbar">
          <div class="gl-tabs" role="tablist" :aria-label="isZh ? '查询套件' : 'Suite'">
            <button type="button" role="tab" :class="{ active: selectedSuite === 'all' }" @click="selectedSuite = 'all'">
              {{ isZh ? '全部 121Q' : 'All 121Q' }}
            </button>
            <button type="button" role="tab" :class="{ active: selectedSuite === 'tpch' }" @click="selectedSuite = 'tpch'">
              TPC-H 22Q
            </button>
            <button type="button" role="tab" :class="{ active: selectedSuite === 'tpcds' }" @click="selectedSuite = 'tpcds'">
              TPC-DS 99Q
            </button>
          </div>

          <div class="gl-seg" role="group" :aria-label="isZh ? '指标' : 'Metric'">
            <button type="button" :class="{ active: selectedMetric === 'time' }" @click="selectedMetric = 'time'">
              {{ isZh ? '总耗时' : 'Wall Time' }}
            </button>
            <button type="button" :class="{ active: selectedMetric === 'geomean' }" @click="selectedMetric = 'geomean'">
              {{ isZh ? '几何平均' : 'Geomean' }}
            </button>
            <button type="button" :class="{ active: selectedMetric === 'rss' }" @click="selectedMetric = 'rss'">
              Peak RSS
            </button>
            <button type="button" :class="{ active: selectedMetric === 'spill' }" @click="selectedMetric = 'spill'">
              Spill
            </button>
          </div>
        </div>

        <div class="gl-bars">
          <div v-for="bar in leaderboardBars" :key="bar.id" class="gl-bar-row">
            <div class="gl-bar-meta">
              <div class="gl-bar-name mono">
                <span :class="{ primary: bar.isPrimary }">{{ bar.name }}</span>
                <span v-if="bar.hasOom" class="gl-tag err">OOM: {{ bar.oomList?.join(', ') }}</span>
              </div>
              <div class="gl-bar-sub">{{ bar.sub }}</div>
            </div>

            <div class="gl-bar-track">
              <div class="gl-bar-fill" :class="`tone-${bar.tone}`" :style="{ width: `${bar.pct}%` }" />
            </div>

            <div class="gl-bar-val mono">
              <span class="gl-bar-num">{{ bar.display }}</span>
              <span class="gl-tag" :class="bar.hasOom ? 'err' : bar.isPrimary ? 'accent' : ''">{{ bar.badge }}</span>
            </div>
          </div>
        </div>

        <!-- Compact Switchable Sub-View: 121Q Distribution / Commit History -->
        <div class="gl-sky">
          <div class="gl-sky-bar-head mono">
            <div class="gl-sky-left">
              <div v-if="currentGroupRuns.length > 1" class="gl-mini-tabs">
                <button type="button" :class="{ active: subView === 'skyline' }" @click="subView = 'skyline'">
                  {{ isZh ? '逐题分布' : 'Distribution' }}
                </button>
                <button type="button" :class="{ active: subView === 'history' }" @click="subView = 'history'">
                  {{ isZh ? `历史演进 (${currentGroupRuns.length})` : `History (${currentGroupRuns.length})` }}
                </button>
              </div>

              <span v-if="subView === 'skyline' && inspectedQuery" class="gl-sky-readout">
                <strong>{{ inspectedQuery.id }}</strong>
                · Goose {{ fmtSec(inspectedQuery.goose_s) }}
                <template v-if="inspectedQuery.duck_status === 'ok'">
                  · Duck {{ fmtSec(inspectedQuery.duck_s) }}
                  · <em :class="(inspectedQuery.speedup_vs_duck ?? 1) >= 1 ? 'accent' : ''">{{ (inspectedQuery.speedup_vs_duck ?? 1).toFixed(2) }}×</em>
                </template>
                <template v-else>
                  · <em class="err">Duck OOM ({{ currentRun.memory_gib }}G)</em>
                </template>
                · RSS {{ inspectedQuery.goose_rss_gib != null ? `${inspectedQuery.goose_rss_gib.toFixed(1)}G` : '—' }}/{{
                  inspectedQuery.duck_status === 'ok' && inspectedQuery.duck_rss_gib != null ? `${inspectedQuery.duck_rss_gib.toFixed(1)}G` : 'OOM'
                }}
              </span>
              <span v-else-if="subView === 'history'" class="gl-sky-readout">
                {{ isZh ? '点击任意提交节点切换下方明细表' : 'Click any commit point to load its full query table' }}
              </span>
            </div>

            <span v-if="subView === 'skyline'" class="gl-sky-legend">
              <span><i class="lg s1" />≥2×</span>
              <span><i class="lg s3" />1–2×</span>
              <span><i class="lg s2" />&lt;1×</span>
              <span><i class="lg err" />OOM</span>
            </span>
            <span v-else class="gl-sky-legend">
              <span><i class="lg s1" />GooseDB</span>
              <span><i class="lg s2" />DuckDB</span>
            </span>
          </div>

          <div class="gl-sky-scroll">
          <svg
            v-if="subView === 'skyline'"
            :viewBox="`0 0 ${skyViewWidth} ${SKY_H}`"
            class="gl-sky-svg"
            :class="{ 'has-hover': hoveredQueryId !== null }"
            preserveAspectRatio="none"
            @mouseleave="hoveredQueryId = null"
          >
            <g v-for="lvl in skyGridLevels" :key="lvl.label">
              <line
                :x1="SKY_LEFT"
                :y1="lvl.y"
                :x2="skyViewWidth - SKY_RIGHT"
                :y2="lvl.y"
                :class="lvl.axis ? 'svg-axis' : 'svg-grid'"
              />
              <text :x="SKY_LEFT - 6" :y="lvl.y + 3.5" text-anchor="end" class="svg-ylabel">{{ lvl.label }}</text>
            </g>

            <rect
              v-for="(q, idx) in skylineQueries"
              :key="q.id"
              :x="SKY_LEFT + 4 + idx * SKY_STEP"
              :y="skylineBarGeom(q).y"
              width="6"
              :height="skylineBarGeom(q).h"
              rx="1.5"
              class="sky-bar"
              :class="[skylineBarGeom(q).cls, { active: inspectedQuery?.id === q.id }]"
              @mouseenter="hoveredQueryId = q.id"
              @click="
                pinnedQueryId = pinnedQueryId === q.id ? null : q.id;
                searchText = pinnedQueryId ? q.id : ''
              "
            />
          </svg>

          <!-- Dual-Trace Commit History SVG (Same 118px slot, zero extra height) -->
          <svg v-else :viewBox="`0 0 ${historyChart.W} ${historyChart.H}`" class="gl-sky-svg">
            <line :x1="historyChart.L" :y1="historyChart.T" :x2="historyChart.W - historyChart.R" :y2="historyChart.T" class="svg-grid" />
            <line
              :x1="historyChart.L"
              :y1="(historyChart.T + historyChart.H - historyChart.B) / 2"
              :x2="historyChart.W - historyChart.R"
              :y2="(historyChart.T + historyChart.H - historyChart.B) / 2"
              class="svg-grid"
            />
            <line
              :x1="historyChart.L"
              :y1="historyChart.H - historyChart.B"
              :x2="historyChart.W - historyChart.R"
              :y2="historyChart.H - historyChart.B"
              class="svg-axis"
            />
            <text :x="historyChart.L - 6" :y="historyChart.T + 3.5" text-anchor="end" class="svg-ylabel">{{ historyChart.maxV.toFixed(0) }}s</text>
            <text :x="historyChart.L - 6" :y="historyChart.H - historyChart.B + 3.5" text-anchor="end" class="svg-ylabel">0s</text>

            <polyline :points="historyChart.duckLine" fill="none" class="hist-duck" />
            <polyline :points="historyChart.gooseLine" fill="none" class="hist-goose" />

            <g v-for="pt in historyChart.pts" :key="pt.run.run_id" class="hist-pt" @click="selectRun(pt.run.run_id)">
              <circle :cx="pt.x" :cy="pt.yD" r="3.5" class="hist-dot-duck" />
              <circle :cx="pt.x" :cy="pt.yG" :r="pt.run.run_id === currentRun.run_id ? 5 : 3.5" class="hist-dot-goose" :class="{ active: pt.run.run_id === currentRun.run_id }" />
              <text :x="pt.x" :y="pt.yG + 15" text-anchor="middle" class="svg-ylabel hist-val">{{ pt.g.toFixed(1) }}s</text>
              <text :x="pt.x" :y="historyChart.H - 7" text-anchor="middle" class="svg-ylabel" :class="{ active: pt.run.run_id === currentRun.run_id }">{{ pt.run.goose_revision }}</text>
            </g>
          </svg>
          </div>
        </div>
      </section>

      <!-- 2.5. STANDARDIZED 4-TIER AWS GRAVITON4 M8GD PUBLIC SUITE -->
      <section class="gl-public" aria-labelledby="public-m8gd-heading">
        <div class="gl-public-head">
          <div>
            <h2 id="public-m8gd-heading" class="gl-h2">
              {{ isZh ? 'AWS Graviton4 m8gd 四档公开基准（S-64 / S-32 / D-64 / D-128）' : 'Standardized 4-Tier AWS Graviton4 m8gd Suite (S-64 / S-32 / D-64 / D-128)' }}
            </h2>
            <div class="gl-subline mono">
              <span>
                <a
                  :href="`https://github.com/GeeseLabs/GooseDB/commit/${pub.goose_commit}`"
                  target="_blank"
                  rel="noopener"
                  class="gl-sha"
                >
                  GooseDB {{ pub.goose_revision }} ↗
                </a>
                vs DuckDB {{ pub.duckdb_version }} · {{ pub.date }} · AWS {{ pub.region }} ({{ pub.arch }}) ·
                {{ isZh ? '零手调 80% 内存预算' : 'zero-tuning 80% auto memory budget' }} ·
                Flock Gate {{ pub.health_gate.passed_runs }}/{{ pub.health_gate.total_runs }} PASS
              </span>
            </div>
          </div>

          <div class="gl-seg" role="tablist" :aria-label="isZh ? '四档公开基准视图' : '4-tier public suite tabs'">
            <button type="button" role="tab" :class="{ active: publicTab === 's64' }" @click="publicTab = 's64'">
              S-64 (64c)
            </button>
            <button type="button" role="tab" :class="{ active: publicTab === 's32' }" @click="publicTab = 's32'">
              S-32 (32c Spill)
            </button>
            <button type="button" role="tab" :class="{ active: publicTab === 'dist' }" @click="publicTab = 'dist'">
              {{ isZh ? 'D-64 / D-128 分布式' : 'D-64 / D-128 Flock' }}
            </button>
            <button type="button" role="tab" :class="{ active: publicTab === 'p5' }" @click="publicTab = 'p5'">
              {{ isZh ? 'P5 多租户并发' : 'P5 Multi-Tenant' }}
            </button>
          </div>
        </div>

        <!-- S-64 & S-32 Single-Node Complete Profile Table -->
        <div v-if="publicTab === 's64' || publicTab === 's32'" class="gl-public-panel">
          <div class="gl-public-kpi mono">
            <template v-if="publicTab === 's64'">
              <span><strong>m8gd.16xlarge</strong> · 64 vCPU / 256 GiB / 2×1.9 TB NVMe ($3.6902/hr)</span>
              <span>
                ClickBench Hot <em>3.86×</em> GM · TPC-H P1 <em>1.74×</em> Wall · TPC-DS P1 <em>2.19×</em> Wall ·
                S-64-Flock <em>+{{ pub.s64_flock_overhead_pct.toFixed(3) }}%</em>
              </span>
            </template>
            <template v-else>
              <span><strong>m8gd.8xlarge</strong> · 32 vCPU / 128 GiB / 1.9 TB NVMe ($1.8451/hr)</span>
              <span>
                TPC-DS SF1000: GooseDB <em>99/99 (0 OOM)</em> vs DuckDB <em class="err">98/99 (DS78 OOM)</em> ·
                <em>-39%</em> Spill · <em>1.57×</em> GM
              </span>
            </template>
          </div>

          <div class="gl-table-scroll">
            <table class="gl-table mono">
              <thead>
                <tr>
                  <th>{{ isZh ? '套件与场景' : 'SUITE & PROFILE' }}</th>
                  <th>{{ isZh ? '引擎' : 'ENGINE' }}</th>
                  <th class="num">{{ isZh ? '完成' : 'DONE' }}</th>
                  <th class="num">{{ isZh ? '几何平均' : 'GEOMEAN' }}</th>
                  <th class="num">{{ isZh ? '总耗时' : 'WALL' }}</th>
                  <th class="num">P50 / P90 / MAX</th>
                  <th class="num">PEAK RSS</th>
                  <th class="num">SPILL</th>
                  <th class="num">{{ isZh ? '读 I/O' : 'I/O READ' }}</th>
                  <th class="num">{{ isZh ? '费用' : 'COST' }}</th>
                  <th class="num">{{ isZh ? '对比 DuckDB' : 'VS DUCKDB' }}</th>
                </tr>
              </thead>
              <tbody>
                <tr
                  v-for="(row, i) in pub.single_node[publicTab === 's64' ? 'S-64' : 'S-32']"
                  :key="`${row.suite}-${row.profile}-${row.engine}-${i}`"
                  :class="{ 'row-oom': row.failed_queries.length > 0 }"
                >
                  <td class="col-strong">{{ row.suite }} · {{ row.profile }} ({{ row.profile_label }})</td>
                  <td :class="row.engine !== 'duckdb' ? 'col-strong' : 'col-muted'">{{ row.engine_label }}</td>
                  <td class="num">
                    <span v-if="row.failed_queries.length > 0" class="gl-tag err">
                      {{ row.completed }}/{{ row.total_queries }} ({{ row.failed_queries.join(',') }} OOM)
                    </span>
                    <span v-else>{{ row.completed }}/{{ row.total_queries }}</span>
                  </td>
                  <td class="num col-strong">{{ row.geomean_s.toFixed(3) }}s</td>
                  <td class="num col-strong">{{ row.total_wall_s.toFixed(2) }}s</td>
                  <td class="num col-muted">{{ row.p50_s.toFixed(2) }} / {{ row.p90_s.toFixed(2) }} / {{ row.max_s.toFixed(2) }}s</td>
                  <td class="num col-muted">{{ row.peak_rss_gib > 0 ? `${row.peak_rss_gib.toFixed(1)} GiB` : '—' }}</td>
                  <td class="num col-muted">{{ row.total_spill_gib.toFixed(1) }} GiB</td>
                  <td class="num col-muted">{{ row.total_read_gib.toFixed(1) }} GiB</td>
                  <td class="num col-muted">${{ row.cost_usd.toFixed(4) }}</td>
                  <td class="num">
                    <span v-if="row.gm_speedup_vs_duck != null" class="qspeed fast">
                      {{ row.gm_speedup_vs_duck.toFixed(2) }}× GM / {{ row.wall_speedup_vs_duck?.toFixed(2) }}× Wall
                    </span>
                    <span v-else-if="row.profile === 'S64-Flock'" class="qspeed win">
                      +{{ pub.s64_flock_overhead_pct.toFixed(3) }}% vs P2
                    </span>
                    <span v-else-if="row.profile === 'P4'" class="col-muted">.goose v3</span>
                    <span v-else class="col-muted">1.00×</span>
                  </td>
                </tr>
              </tbody>
            </table>
          </div>
        </div>

        <!-- D-64 & D-128 Distributed Flock Scale-Out Table -->
        <div v-else-if="publicTab === 'dist'" class="gl-public-panel">
          <div class="gl-public-kpi mono">
            <span>
              <strong>D-64</strong> (4× m8gd.4xl + m8gd.xl, $3.8492/hr) → <strong>D-128</strong> (8× m8gd.4xl + m8gd.xl, $7.5396/hr)
            </span>
            <span>
              <em>{{ pub.distributed_total_queries }}/{{ pub.distributed_total_queries }}</em> {{ isZh ? '行一致' : 'row parity' }} ·
              TPC-H Spill <em>-{{ pub.scaling_highlights.tpch_p3_parquet_spill_drop_pct.toFixed(1) }}%</em> ·
              TPC-DS Wall <em>{{ pub.scaling_highlights.tpcds_p3_parquet_wall_speedup.toFixed(2) }}×</em> / Max <em>{{ pub.scaling_highlights.tpcds_p3_parquet_max_speedup.toFixed(2) }}×</em>
            </span>
          </div>

          <div class="gl-table-scroll">
            <table class="gl-table mono">
              <thead>
                <tr>
                  <th>{{ isZh ? '档位' : 'TIER' }}</th>
                  <th>{{ isZh ? '套件与场景' : 'SUITE & PROFILE' }}</th>
                  <th>{{ isZh ? '格式' : 'FORMAT' }}</th>
                  <th class="num">{{ isZh ? '行一致' : 'PARITY' }}</th>
                  <th class="num">{{ isZh ? '几何平均' : 'GEOMEAN' }}</th>
                  <th class="num">{{ isZh ? '总耗时' : 'WALL' }}</th>
                  <th class="num">P50 / P90 / MAX</th>
                  <th class="num">SPILL</th>
                  <th class="num">S3 READ</th>
                  <th class="num">SHUFFLE</th>
                  <th class="num">{{ isZh ? '费用' : 'COST' }}</th>
                  <th class="num">{{ isZh ? '扩展 / 格式收益' : 'SCALING / FORMAT' }}</th>
                </tr>
              </thead>
              <tbody>
                <tr v-for="(row, i) in pub.distributed" :key="`${row.tier}-${row.suite}-${row.profile}-${row.format}-${i}`">
                  <td class="col-strong">{{ row.tier }}</td>
                  <td class="col-strong">{{ row.suite }} · {{ row.profile }} ({{ row.profile_label }})</td>
                  <td><span class="gl-tag" :class="row.format === '.goose v3' ? 'accent' : ''">{{ row.format }}</span></td>
                  <td class="num">{{ row.row_parity }}</td>
                  <td class="num col-strong">{{ row.geomean_s.toFixed(3) }}s</td>
                  <td class="num col-strong">{{ row.total_wall_s.toFixed(2) }}s</td>
                  <td class="num col-muted">{{ row.p50_s.toFixed(2) }} / {{ row.p90_s.toFixed(2) }} / {{ row.max_s.toFixed(2) }}s</td>
                  <td class="num col-muted">{{ row.total_spill_gib.toFixed(2) }} GiB</td>
                  <td class="num col-muted">{{ row.s3_read_gib.toFixed(1) }} GiB</td>
                  <td class="num col-muted">{{ row.shuffle_wire_gib.toFixed(2) }} GiB</td>
                  <td class="num col-muted">${{ row.cost_usd.toFixed(4) }}</td>
                  <td class="num">
                    <span class="qspeed" :class="row.note.includes('baseline') ? 'lose' : 'win'">{{ row.note }}</span>
                  </td>
                </tr>
              </tbody>
            </table>
          </div>
        </div>

        <!-- P5 Multi-Tenant Concurrency & 5-Layer Health Gate -->
        <div v-else class="gl-public-panel">
          <div class="gl-public-kpi mono">
            <span>
              <strong>{{ isZh ? '5 层 Flock 健康门禁' : '5-Layer Flock Health Gate' }}</strong>:
              <em>{{ pub.health_gate.passed_runs }}/{{ pub.health_gate.total_runs }} PASS</em> ·
              {{ pub.health_gate.http_5xx }} HTTP 5xx · {{ pub.health_gate.worker_disconnects }} {{ isZh ? '断连' : 'disconnects' }} ·
              {{ pub.health_gate.orphan_spill_files }} {{ isZh ? '孤儿落盘' : 'orphan spills' }} ·
              Prometheus {{ pub.health_gate.prometheus_core_metrics }}
            </span>
          </div>

          <div class="gl-table-scroll">
            <table class="gl-table mono">
              <thead>
                <tr>
                  <th>{{ isZh ? '档位与负载' : 'TIER & WORKLOAD' }}</th>
                  <th class="num">{{ isZh ? '并发租户' : 'TENANTS' }}</th>
                  <th class="num">{{ isZh ? '时长' : 'DURATION' }}</th>
                  <th class="num">{{ isZh ? '完成查询' : 'COMPLETED' }}</th>
                  <th class="num">{{ isZh ? '错误 / 5xx' : 'ERR / 5XX' }}</th>
                  <th class="num">QPS</th>
                  <th class="num">P50</th>
                  <th class="num">P95</th>
                  <th class="num">P99</th>
                </tr>
              </thead>
              <tbody>
                <tr v-for="(row, i) in pub.concurrency_p5" :key="`${row.tier}-${row.concurrency}-${i}`">
                  <td class="col-strong">{{ row.tier }} · {{ row.workload }}</td>
                  <td class="num">{{ row.concurrency }}</td>
                  <td class="num col-muted">{{ row.duration_s.toFixed(2) }}s</td>
                  <td class="num col-strong">{{ row.completed }}</td>
                  <td class="num">{{ row.errors }} / {{ row.http_5xx }}</td>
                  <td class="num col-strong">{{ row.qps.toFixed(3) }}</td>
                  <td class="num col-muted">{{ row.p50_s.toFixed(3) }}s</td>
                  <td class="num col-muted">{{ row.p95_s.toFixed(3) }}s</td>
                  <td class="num col-muted">{{ row.p99_s.toFixed(3) }}s</td>
                </tr>
              </tbody>
            </table>
          </div>
        </div>
      </section>

      <!-- 3. PER-QUERY MATRIX TABLE -->
      <section class="gl-matrix">
        <div class="gl-matrix-bar">
          <div class="gl-chips">
            <button type="button" class="gl-chip" :class="{ active: queryFilter === 'all' }" @click="queryFilter = 'all'">
              {{ isZh ? '全部' : 'All' }} ({{ currentRun.queries.length }})
            </button>
            <button type="button" class="gl-chip" :class="{ active: queryFilter === 'tpch' }" @click="queryFilter = 'tpch'">TPC-H</button>
            <button type="button" class="gl-chip" :class="{ active: queryFilter === 'tpcds' }" @click="queryFilter = 'tpcds'">TPC-DS</button>
            <button type="button" class="gl-chip" :class="{ active: queryFilter === 'fast2x' }" @click="queryFilter = 'fast2x'">
              {{ isZh ? '≥2× 更快' : '≥2× Faster' }}
            </button>
            <button type="button" class="gl-chip" :class="{ active: queryFilter === 'duck_wins' }" @click="queryFilter = 'duck_wins'">
              {{ isZh ? 'DuckDB 更快' : 'DuckDB Wins' }}
            </button>
            <button type="button" class="gl-chip" :class="{ active: queryFilter === 'oom_spill' }" @click="queryFilter = 'oom_spill'">
              {{ isZh ? 'OOM / 落盘' : 'OOM / Spill' }}
            </button>
            <button
              v-if="higherRssCount > 0"
              type="button"
              class="gl-chip"
              :class="{ active: queryFilter === 'higher_rss' }"
              @click="queryFilter = 'higher_rss'"
            >
              {{ isZh ? `内存更高 (${higherRssCount})` : `Higher RSS (${higherRssCount})` }}
            </button>
            <button
              v-if="hasBaseArm"
              type="button"
              class="gl-chip"
              :class="{ active: queryFilter === 'refactor' }"
              @click="queryFilter = 'refactor'"
            >
              {{ isZh ? '重构 Δ ≥5%' : 'Δ ≥5%' }}
            </button>
          </div>

          <input
            v-model="searchText"
            type="search"
            class="gl-search mono"
            :placeholder="isZh ? '筛选 Q21, DS72, DS78...' : 'Filter Q21, DS72, DS78...'"
          />
        </div>

        <div class="gl-table-swipe-hint mono" aria-hidden="true">
          {{ isZh ? '← 左右滑动查看 DuckDB、加速比、内存与落盘 →' : '← Swipe for DuckDB, Speedup, RSS & Spill →' }}
        </div>
        <div class="gl-table-scroll">
          <table class="gl-table mono">
            <thead>
              <tr>
                <th class="sortable" @click="toggleSort('id')">{{ isZh ? '查询' : 'QUERY' }}{{ sortArrow('id') }}</th>
                <th class="num sortable" @click="toggleSort('goose_s')">GOOSEDB ({{ currentRun.goose_revision }}){{ sortArrow('goose_s') }}</th>
                <th v-if="hasBaseArm" class="num sortable" @click="toggleSort('base_s')">{{ currentRun.base_revision }}{{ sortArrow('base_s') }}</th>
                <th class="num sortable" @click="toggleSort('duck_s')">DUCKDB {{ currentRun.duckdb_version }}{{ sortArrow('duck_s') }}</th>
                <th class="num sortable" @click="toggleSort('speedup')">{{ isZh ? '加速比' : 'SPEEDUP' }}{{ sortArrow('speedup') }}</th>
                <th class="num sortable" @click="toggleSort('rss')">RSS (G / D){{ sortArrow('rss') }}</th>
                <th class="num sortable" @click="toggleSort('spill')">SPILL (G / D){{ sortArrow('spill') }}</th>
              </tr>
            </thead>
            <tbody>
              <tr
                v-for="q in filteredQueries"
                :key="q.id"
                :class="{ 'row-oom': q.duck_status !== 'ok', 'row-pin': pinnedQueryId === q.id }"
              >
                <td class="col-id">
                  <span class="qid">{{ q.id }}</span>
                  <span class="qsuite">{{ q.suite.toUpperCase() }}</span>
                </td>
                <td class="num col-strong">{{ fmtSec(q.goose_s) }}</td>
                <td v-if="hasBaseArm" class="num">
                  <span>{{ fmtSec(q.base_s) }}</span>
                  <span
                    v-if="q.delta_vs_base_pct != null"
                    class="qdelta"
                    :class="q.delta_vs_base_pct <= -5 ? 'good' : q.delta_vs_base_pct >= 5 ? 'warn' : ''"
                  >
                    {{ fmtPct(q.delta_vs_base_pct) }}
                  </span>
                </td>
                <td class="num">
                  <span v-if="q.duck_status === 'ok'">{{ fmtSec(q.duck_s) }}</span>
                  <span v-else class="gl-tag err">OOM ({{ currentRun.memory_gib }}G)</span>
                </td>
                <td class="num">
                  <span v-if="q.duck_status !== 'ok'" class="gl-tag err">∞ · OK</span>
                  <span
                    v-else
                    class="qspeed"
                    :class="(q.speedup_vs_duck ?? 1) >= 2 ? 'fast' : (q.speedup_vs_duck ?? 1) >= 1 ? 'win' : 'lose'"
                  >
                    {{ (q.speedup_vs_duck ?? 1).toFixed(2) }}×
                  </span>
                </td>
                <td class="num col-muted">
                  {{ q.goose_rss_gib != null ? q.goose_rss_gib.toFixed(1) : '—' }}G /
                  {{ q.duck_status === 'ok' && q.duck_rss_gib != null ? `${q.duck_rss_gib.toFixed(1)}G` : 'OOM' }}
                </td>
                <td class="num col-muted">
                  <span :class="(q.goose_spill_gib ?? 0) > 0 ? 'gl-amber' : ''">
                    {{ q.goose_spill_gib != null ? q.goose_spill_gib.toFixed(1) : '0.0' }}G
                  </span>
                  /
                  {{ q.duck_status === 'ok' && q.duck_spill_gib != null ? `${q.duck_spill_gib.toFixed(1)}G` : '—' }}
                </td>
              </tr>
            </tbody>
          </table>
        </div>
      </section>

      <!-- BOTTOM TL;DR + COLLAPSED REPRODUCE FOOTER -->
      <section class="gl-tldr">
        <div class="gl-tldr-head mono">
          <span>TL;DR · SF{{ currentRun.scale_factor }} {{ currentRun.hardware.instance_type }} ({{ currentRun.goose_revision }})</span>
          <span class="gl-tldr-links">
            <a :href="isZh ? '/zh/benchmarks/operators' : '/benchmarks/operators'">{{ isZh ? '算子与函数 →' : 'Operators & functions →' }}</a>
            <a :href="isZh ? '/zh/benchmarks/flow' : '/benchmarks/flow'">{{ isZh ? '执行流回放 →' : 'Execution flow →' }}</a>
            <a :href="isZh ? '/zh/benchmarks/reproduce' : '/benchmarks/reproduce'">{{ isZh ? '复现指南 →' : 'Reproduce guide →' }}</a>
          </span>
        </div>
        <ul class="gl-tldr-list">
          <li v-for="(line, i) in tldrItems" :key="i">{{ line.replace(/\*\*/g, '').replace(/`/g, '') }}</li>
        </ul>
      </section>

      <footer class="gl-foot">
        <button type="button" class="gl-foot-toggle mono" @click="showReproduce = !showReproduce">
          <span>{{ showReproduce ? '▾' : '▸' }} {{ isZh ? '测试协议与复现命令' : 'Methodology & reproduce commands' }}</span>
          <span class="gl-foot-hint">{{ currentRun.hardware.instance_type }} · {{ currentRun.cold_cache_protocol }}</span>
        </button>

        <div v-if="showReproduce" class="gl-foot-body">
          <div class="gl-foot-spec mono">
            <div><strong>INSTANCE</strong> {{ currentRun.hardware.cloud }} {{ currentRun.hardware.instance_type }} · {{ currentRun.hardware.vcpus }} vCPU {{ currentRun.hardware.cpu }} · {{ currentRun.hardware.ram_gib }} GiB · {{ currentRun.hardware.storage }}</div>
            <div><strong>ENGINES</strong> GooseDB {{ currentRun.goose_commit.slice(0, 12) }} vs DuckDB {{ currentRun.duckdb_version }}</div>
            <div>
              <strong>DAILY GATE</strong>
              <span v-for="(t, i) in triggerPolicy.tiers" :key="t.id">
                {{ i > 0 ? ' · ' : '' }}{{ t.instance_type }} SF{{ t.scale_factor }} ({{ t.cadence }})
              </span>
            </div>
          </div>

          <div class="hw-bay">
            <div class="hw-bay-head">
              <span class="hw-bay-title"><span class="gl-led" />REPRODUCE (AWS M8GD)</span>
              <div class="hw-bay-tabs">
                <button type="button" :class="{ active: activeBayTab === 'diff' }" @click="activeBayTab = 'diff'">SINGLE-NODE</button>
                <button type="button" :class="{ active: activeBayTab === 'import' }" @click="activeBayTab = 'import'">STATIC FLOCK</button>
                <button type="button" :class="{ active: activeBayTab === 'cold' }" @click="activeBayTab = 'cold'">D-128 S3</button>
                <button type="button" class="hw-copy" @click="copyBayCommand">{{ copiedBay ? '✓' : 'COPY' }}</button>
              </div>
            </div>
            <pre class="hw-bay-body"><code>{{ activeBayText }}</code></pre>
          </div>
        </div>
      </footer>
    </div>
  </div>
</template>

<style scoped>
.gl-bm {
  min-height: 100vh;
  background: var(--gl-bg);
  color: var(--gl-ink-1);
  font-family: var(--gl-font-sans);
  font-size: 14.5px;
  line-height: 1.55;
  padding: 24px 0 64px;
  -webkit-font-smoothing: antialiased;
}

.mono {
  font-family: var(--gl-font-mono);
  font-variant-numeric: tabular-nums;
}

.gl-bm-wrap {
  max-width: 1160px;
  margin: 0 auto;
  padding: 0 28px;
}

/* 1. Compact Header */
.gl-head {
  padding-bottom: 16px;
  border-bottom: 1px solid var(--gl-rule);
}

.gl-head-row {
  display: flex;
  flex-wrap: wrap;
  align-items: baseline;
  justify-content: space-between;
  gap: 12px 20px;
  margin-bottom: 8px;
}

.gl-title-group {
  display: flex;
  align-items: baseline;
  gap: 14px;
  flex-wrap: wrap;
}

.gl-h1 {
  margin: 0;
  font-size: clamp(24px, 3vw, 32px);
  font-weight: 700;
  letter-spacing: -0.035em;
  line-height: 1.1;
  color: var(--gl-ink-1);
}

.gl-link {
  font-size: 12.5px;
  color: var(--gl-ink-3);
  text-decoration: none;
  transition: color 120ms var(--gl-ease-swiss);
}

.gl-link:hover {
  color: var(--gl-accent-text);
}

.gl-hw-tabs {
  display: inline-flex;
  flex-wrap: wrap;
  gap: 4px;
  background: var(--gl-surface-subtle);
  border: 1px solid var(--gl-rule);
  border-radius: var(--gl-radius-sm);
  padding: 2px;
}

.gl-hw-tab {
  position: relative;
  display: inline-flex;
  align-items: center;
  gap: 7px;
  height: 30px;
  padding: 0 11px;
  border: 0;
  border-radius: 3px;
  background: transparent;
  color: var(--gl-ink-2);
  font-size: 12px;
  cursor: pointer;
  transition: background-color 120ms var(--gl-ease-swiss), color 120ms var(--gl-ease-swiss);
}

.gl-hw-tab:hover {
  color: var(--gl-ink-1);
}

.gl-hw-tab.active {
  background: var(--gl-surface);
  color: var(--gl-ink-1);
  box-shadow: inset 0 0 0 1px var(--gl-rule);
}

.gl-hw-tab.active::after {
  content: '';
  position: absolute;
  left: 8px;
  right: 8px;
  bottom: 0;
  height: 2px;
  background: var(--gl-brand-orange);
}

.gl-hw-tab strong {
  color: var(--gl-accent-text);
  font-weight: 700;
}

.gl-hw-tab em {
  font-style: normal;
  font-weight: 700;
  color: var(--gl-ink-1);
}

.gl-subline {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 8px 16px;
  font-size: 12px;
  color: var(--gl-ink-3);
}

.gl-sha {
  color: var(--gl-ink-2);
  text-decoration: underline;
  text-underline-offset: 2px;
}

.gl-sha:hover {
  color: var(--gl-accent-text);
}

.gl-run-inline {
  display: inline-flex;
  gap: 4px;
}

.gl-run-inline button {
  padding: 2px 7px;
  border: 1px solid var(--gl-rule);
  border-radius: 3px;
  background: transparent;
  color: var(--gl-ink-2);
  font-family: var(--gl-font-mono);
  font-size: 11.5px;
  cursor: pointer;
}

.gl-run-inline button.active {
  border-color: var(--gl-accent);
  background: var(--gl-accent-soft);
  color: var(--gl-accent-text);
  font-weight: 700;
}

/* 2. Unified Overview (Toolbar + Bars + Compact Skyline) */
.gl-overview {
  padding: 18px 0 20px;
  border-bottom: 1px solid var(--gl-rule);
}

.gl-toolbar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 10px 16px;
  margin-bottom: 14px;
}

.gl-tabs {
  display: inline-flex;
  gap: 18px;
  border-bottom: 1px solid var(--gl-rule);
}

.gl-tabs button {
  position: relative;
  border: 0;
  background: transparent;
  padding: 5px 2px 7px;
  font-family: var(--gl-font-mono);
  font-size: 12.5px;
  font-weight: 600;
  color: var(--gl-ink-2);
  cursor: pointer;
  transition: color 120ms var(--gl-ease-swiss);
}

.gl-tabs button:hover {
  color: var(--gl-ink-1);
}

.gl-tabs button.active {
  color: var(--gl-ink-1);
  font-weight: 700;
}

.gl-tabs button.active::after {
  content: '';
  position: absolute;
  left: 0;
  right: 0;
  bottom: -1px;
  height: 2px;
  background: var(--gl-accent);
}

.gl-seg {
  display: inline-flex;
  background: var(--gl-surface-subtle);
  border: 1px solid var(--gl-rule);
  border-radius: var(--gl-radius-sm);
  padding: 2px;
  gap: 2px;
}

.gl-seg button {
  height: 27px;
  padding: 0 10px;
  border: 0;
  border-radius: 3px;
  background: transparent;
  color: var(--gl-ink-2);
  font-family: var(--gl-font-mono);
  font-size: 12px;
  font-weight: 600;
  cursor: pointer;
  white-space: nowrap;
  transition: background-color 120ms var(--gl-ease-swiss), color 120ms var(--gl-ease-swiss);
}

.gl-seg button:hover {
  color: var(--gl-ink-1);
}

.gl-seg button.active {
  background: var(--gl-surface);
  color: var(--gl-ink-1);
  box-shadow: inset 0 0 0 1px var(--gl-rule);
}

/* Leaderboard Bars (Low-Glare Mineral Tinted Outline) */
.gl-bars {
  display: flex;
  flex-direction: column;
}

.gl-bar-row {
  display: grid;
  grid-template-columns: minmax(190px, 240px) minmax(0, 1fr) minmax(150px, 195px);
  align-items: center;
  gap: 16px;
  padding: 9px 0;
  border-top: 1px solid var(--gl-rule);
}

.gl-bar-row:first-child {
  border-top: 0;
}

.gl-bar-name {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 6px;
  font-size: 13px;
  font-weight: 700;
  color: var(--gl-ink-1);
}

.gl-bar-name .primary {
  color: var(--gl-accent-text);
}

.gl-bar-sub {
  font-size: 12px;
  color: var(--gl-ink-3);
  margin-top: 1px;
}

.gl-bar-track {
  height: 24px;
  display: flex;
  align-items: center;
  background: var(--gl-surface-subtle);
  border-radius: var(--gl-radius-sm);
  padding: 3px;
}

.gl-bar-fill {
  height: 100%;
  border-radius: 2px;
  transition: width 460ms var(--gl-ease-swiss);
}

.gl-bar-fill.tone-s1 {
  background: var(--gl-accent-soft);
  border: 1.5px solid var(--gl-viz-1);
}

.gl-bar-fill.tone-s2 {
  background: var(--gl-viz-2-soft);
  border: 1.5px solid var(--gl-viz-2);
}

.gl-bar-fill.tone-s3 {
  background: var(--gl-teal-soft);
  border: 1.5px solid var(--gl-viz-3);
}

.gl-bar-fill.tone-s4 {
  background: var(--gl-amber-soft);
  border: 1.5px solid var(--gl-viz-4);
}

.gl-bar-val {
  display: flex;
  align-items: center;
  justify-content: flex-end;
  gap: 8px;
}

.gl-bar-num {
  font-size: 13.5px;
  font-weight: 700;
  color: var(--gl-ink-1);
}

.gl-tag {
  display: inline-flex;
  align-items: center;
  padding: 2px 7px;
  border-radius: var(--gl-radius-sm);
  font-family: var(--gl-font-mono);
  font-variant-numeric: tabular-nums;
  font-size: 12px;
  font-weight: 600;
  background: var(--gl-surface-subtle);
  color: var(--gl-ink-2);
  white-space: nowrap;
}

.gl-tag.accent {
  background: var(--gl-accent-soft);
  color: var(--gl-accent-text);
}

.gl-tag.err {
  background: var(--gl-err-soft);
  color: var(--gl-err);
}

/* Compact Skyline */
.gl-sky {
  margin-top: 14px;
  padding-top: 12px;
  border-top: 1px solid var(--gl-rule);
}

.gl-sky-bar-head {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 8px 16px;
  margin-bottom: 6px;
  font-size: 12px;
  color: var(--gl-ink-2);
}

.gl-sky-readout strong {
  color: var(--gl-ink-1);
}

.gl-sky-readout em {
  font-style: normal;
  font-weight: 700;
}

.gl-sky-readout em.accent {
  color: var(--gl-accent-text);
}

.gl-sky-readout em.err {
  color: var(--gl-err);
}

.gl-sky-legend {
  display: inline-flex;
  gap: 12px;
  color: var(--gl-ink-3);
}

.lg {
  display: inline-block;
  width: 9px;
  height: 9px;
  border-radius: 2px;
  margin-right: 4px;
  vertical-align: -1px;
}

.lg.s1 { background: var(--gl-accent-soft); border: 1.5px solid var(--gl-viz-1); }
.lg.s3 { background: var(--gl-teal-soft); border: 1.5px solid var(--gl-viz-3); }
.lg.s2 { background: var(--gl-viz-2-soft); border: 1.5px solid var(--gl-viz-2); }
.lg.err { background: var(--gl-err-soft); border: 1.5px solid var(--gl-err); }

.gl-sky-svg {
  width: 100%;
  height: 118px;
  display: block;
}

.svg-axis {
  stroke: var(--gl-rule-strong);
  stroke-width: 1;
}

.svg-grid {
  stroke: var(--gl-rule);
  stroke-width: 1;
}

.svg-ylabel {
  fill: var(--gl-ink-3);
  font-family: var(--gl-font-mono);
  font-size: 10.5px;
}

.sky-bar {
  cursor: pointer;
  stroke-width: 1.2;
  transition: opacity 90ms var(--gl-ease-swiss), stroke-width 90ms var(--gl-ease-swiss);
}

.gl-sky-svg.has-hover .sky-bar {
  opacity: 0.35;
}

.gl-sky-svg.has-hover .sky-bar.active,
.sky-bar:hover {
  opacity: 1 !important;
  stroke-width: 1.8;
}

.bar-fast { fill: var(--gl-accent-soft); stroke: var(--gl-viz-1); }
.bar-win { fill: var(--gl-teal-soft); stroke: var(--gl-viz-3); }
.bar-duck { fill: var(--gl-viz-2-soft); stroke: var(--gl-viz-2); }
.bar-oom { fill: var(--gl-err-soft); stroke: var(--gl-err); }

/* 2.5. 4-Tier Public Suite Band */
.gl-public {
  padding: 20px 0;
  border-bottom: 1px solid var(--gl-rule);
}

.gl-public-head {
  display: flex;
  flex-wrap: wrap;
  align-items: flex-start;
  justify-content: space-between;
  gap: 10px 16px;
  margin-bottom: 12px;
}

.gl-h2 {
  margin: 0 0 4px;
  font-size: clamp(16px, 2vw, 19px);
  font-weight: 700;
  letter-spacing: -0.025em;
  line-height: 1.25;
  color: var(--gl-ink-1);
}

.gl-public-kpi {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 6px 16px;
  padding: 8px 12px;
  margin-bottom: 10px;
  border: 1px solid var(--gl-rule);
  border-radius: var(--gl-radius-sm);
  background: var(--gl-surface-subtle);
  font-size: 12px;
  color: var(--gl-ink-2);
}

.gl-public-kpi strong {
  color: var(--gl-ink-1);
}

.gl-public-kpi em {
  font-style: normal;
  font-weight: 700;
  color: var(--gl-accent-text);
}

.gl-public-kpi em.err {
  color: var(--gl-err);
}

/* 3. Per-Query Matrix Table */
.gl-matrix {
  padding-top: 20px;
}

.gl-matrix-bar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 10px 14px;
  margin-bottom: 12px;
}

.gl-chips {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
}

.gl-chip {
  height: 28px;
  padding: 0 11px;
  border-radius: var(--gl-radius-pill);
  border: 1px solid var(--gl-rule);
  background: transparent;
  color: var(--gl-ink-2);
  font-family: var(--gl-font-sans);
  font-size: 12px;
  font-weight: 600;
  cursor: pointer;
  transition: border-color 120ms var(--gl-ease-swiss), background-color 120ms var(--gl-ease-swiss), color 120ms var(--gl-ease-swiss);
}

.gl-chip:hover {
  border-color: var(--gl-ink-1);
  color: var(--gl-ink-1);
}

.gl-chip.active {
  background: var(--gl-ink-1);
  border-color: var(--gl-ink-1);
  color: var(--gl-bg);
}

.gl-search {
  height: 30px;
  width: 210px;
  padding: 0 10px;
  border: 1px solid var(--gl-rule);
  border-radius: var(--gl-radius-sm);
  background: var(--gl-surface-subtle);
  color: var(--gl-ink-1);
  font-size: 12px;
}

.gl-search:focus {
  outline: none;
  border-color: var(--gl-ink-1);
  background: var(--gl-surface);
}

.gl-table-scroll {
  overflow-x: auto;
  max-width: 100%;
}

.gl-table {
  width: 100%;
  border-collapse: collapse;
  font-size: 12.5px;
  margin: 0;
}

.gl-table thead th {
  position: sticky;
  top: 0;
  background: var(--gl-bg);
  color: var(--gl-ink-2);
  font-size: 11.5px;
  font-weight: 700;
  letter-spacing: 0.05em;
  text-transform: uppercase;
  text-align: left;
  padding: 9px 10px;
  border-bottom: 1.5px solid var(--gl-rule-strong);
  white-space: nowrap;
}

.gl-table td {
  padding: 8px 10px;
  border-bottom: 1px solid var(--gl-rule);
  color: var(--gl-ink-2);
  white-space: nowrap;
}

.gl-table th.num,
.gl-table td.num {
  text-align: right;
}

.gl-table th.sortable {
  cursor: pointer;
  user-select: none;
}

.gl-table th.sortable:hover {
  color: var(--gl-accent-text);
}

.gl-table tbody tr:hover {
  background: var(--gl-surface-subtle);
}

.gl-table tbody tr.row-oom {
  background: var(--gl-err-soft);
}

.gl-table tbody tr.row-oom td:first-child {
  box-shadow: inset 2px 0 0 var(--gl-err);
}

.gl-table tbody tr.row-pin td:first-child {
  box-shadow: inset 2px 0 0 var(--gl-accent);
}

.col-id {
  display: flex;
  align-items: center;
  gap: 8px;
}

.qid {
  font-weight: 700;
  color: var(--gl-ink-1);
}

.qsuite {
  font-size: 11px;
  padding: 1px 5px;
  border-radius: 3px;
  background: var(--gl-surface-subtle);
  color: var(--gl-ink-3);
}

.col-strong {
  font-weight: 700;
  color: var(--gl-ink-1);
}

.col-muted {
  color: var(--gl-ink-2);
}

.qdelta {
  margin-left: 5px;
  font-size: 12px;
  color: var(--gl-ink-3);
}

.qdelta.good { color: var(--gl-teal); font-weight: 600; }
.qdelta.warn { color: var(--gl-amber); font-weight: 600; }

.gl-amber {
  color: var(--gl-amber);
  font-weight: 600;
}

.qspeed {
  font-weight: 700;
  padding: 2px 6px;
  border-radius: var(--gl-radius-sm);
}

.qspeed.fast { background: var(--gl-accent-soft); color: var(--gl-accent-text); }
.qspeed.win { color: var(--gl-teal); }
.qspeed.lose { color: var(--gl-ink-2); }

.gl-sky-left {
  display: inline-flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 10px;
}

.gl-mini-tabs {
  display: inline-flex;
  border: 1px solid var(--gl-rule);
  border-radius: var(--gl-radius-sm);
  background: var(--gl-surface-subtle);
  padding: 1px;
  gap: 1px;
}

.gl-mini-tabs button {
  height: 22px;
  padding: 0 8px;
  border: 0;
  border-radius: 2px;
  background: transparent;
  color: var(--gl-ink-2);
  font-family: var(--gl-font-mono);
  font-size: 11.5px;
  font-weight: 600;
  cursor: pointer;
}

.gl-mini-tabs button.active {
  background: var(--gl-surface);
  color: var(--gl-ink-1);
}

.hist-goose {
  stroke: var(--gl-viz-1);
  stroke-width: 1.8;
}

.hist-duck {
  stroke: var(--gl-viz-2);
  stroke-width: 1.5;
  stroke-dasharray: 4 3;
}

.hist-pt {
  cursor: pointer;
}

.hist-dot-goose {
  fill: var(--gl-surface);
  stroke: var(--gl-viz-1);
  stroke-width: 2;
}

.hist-dot-goose.active {
  fill: var(--gl-viz-1);
}

.hist-dot-duck {
  fill: var(--gl-surface);
  stroke: var(--gl-viz-2);
  stroke-width: 1.5;
}

.hist-val {
  fill: var(--gl-ink-2);
}

.svg-ylabel.active {
  fill: var(--gl-accent-text);
  font-weight: 700;
}

/* Bottom Concise TL;DR */
.gl-tldr {
  margin-top: 28px;
  padding-top: 18px;
  border-top: 1px solid var(--gl-rule);
}

.gl-tldr-head {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 8px 16px;
  margin-bottom: 10px;
  font-size: 12px;
  font-weight: 700;
  letter-spacing: 0.05em;
  text-transform: uppercase;
  color: var(--gl-ink-3);
}

.gl-tldr-links {
  display: inline-flex;
  gap: 14px;
  text-transform: none;
  letter-spacing: 0;
  font-weight: 600;
}

.gl-tldr-links a {
  color: var(--gl-ink-2);
  text-decoration: none;
}

.gl-tldr-links a:hover {
  color: var(--gl-accent-text);
}

.gl-tldr-list {
  margin: 0;
  padding-left: 18px;
  display: flex;
  flex-direction: column;
  gap: 6px;
  font-size: 13.5px;
  line-height: 1.6;
  color: var(--gl-ink-2);
}

/* 4. Collapsed 1-line Footer Disclosure */
.gl-foot {
  margin-top: 16px;
  border-top: 1px solid var(--gl-rule);
}

.gl-foot-toggle {
  width: 100%;
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  padding: 12px 0;
  border: 0;
  background: transparent;
  color: var(--gl-ink-2);
  font-size: 12.5px;
  font-weight: 600;
  cursor: pointer;
  text-align: left;
}

.gl-foot-toggle:hover {
  color: var(--gl-ink-1);
}

.gl-foot-hint {
  font-weight: 400;
  font-size: 12px;
  color: var(--gl-ink-3);
}

.gl-foot-body {
  display: grid;
  grid-template-columns: minmax(0, 1fr) minmax(0, 1fr);
  gap: 20px;
  padding: 8px 0 4px;
}

.gl-foot-spec {
  display: flex;
  flex-direction: column;
  gap: 8px;
  font-size: 12px;
  color: var(--gl-ink-2);
  line-height: 1.6;
}

.gl-foot-spec strong {
  color: var(--gl-ink-3);
  margin-right: 8px;
  font-size: 11px;
  letter-spacing: 0.05em;
}

.hw-bay {
  background: var(--gl-oled-bg);
  color: var(--gl-oled-ink);
  border: 1px solid var(--gl-oled-rule);
  border-radius: var(--gl-radius-md);
  overflow: hidden;
  font-family: var(--gl-font-mono);
}

.hw-bay-head {
  padding: 7px 12px;
  background: var(--gl-oled-deck);
  border-bottom: 1px solid var(--gl-oled-rule);
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
}

.hw-bay-title {
  display: inline-flex;
  align-items: center;
  gap: 7px;
  font-size: 11px;
  font-weight: 700;
  letter-spacing: 0.06em;
  color: var(--gl-oled-muted);
}

.gl-led {
  width: 7px;
  height: 7px;
  border-radius: var(--gl-radius-pill);
  background: var(--gl-led-ok);
  box-shadow: 0 0 6px var(--gl-led-ok);
}

.hw-bay-tabs {
  display: inline-flex;
  gap: 4px;
}

.hw-bay-tabs button {
  height: 24px;
  padding: 0 8px;
  border: 1px solid var(--gl-oled-rule);
  border-radius: 3px;
  background: transparent;
  color: var(--gl-oled-muted);
  font-family: var(--gl-font-mono);
  font-size: 11px;
  font-weight: 700;
  cursor: pointer;
}

.hw-bay-tabs button.active {
  background: var(--gl-accent);
  border-color: var(--gl-accent);
  color: var(--gl-oled-ink);
}

.hw-bay-tabs button.hw-copy {
  color: var(--gl-oled-ink);
}

.hw-bay-body {
  margin: 0;
  padding: 12px 14px;
  font-family: var(--gl-font-mono);
  font-size: 12px;
  line-height: 1.6;
  color: var(--gl-oled-ink);
  white-space: pre-wrap;
  word-break: break-word;
}

/* Focus states */
.gl-hw-tab:focus-visible,
.gl-tabs button:focus-visible,
.gl-seg button:focus-visible,
.gl-chip:focus-visible,
.gl-foot-toggle:focus-visible,
.hw-bay-tabs button:focus-visible {
  outline: 2px solid var(--gl-accent);
  outline-offset: 2px;
}

.gl-sky-scroll {
  width: 100%;
  overflow-x: auto;
  -webkit-overflow-scrolling: touch;
}

.gl-table-swipe-hint {
  display: none;
  margin-bottom: 6px;
  font-size: 11px;
  color: var(--gl-ink-3);
}

/* Responsive & Reduced Motion */
@media (max-width: 760px) {
  .gl-bm { padding: 16px 0 48px; }
  .gl-bm-wrap { padding: 0 16px; }
  .gl-head-row { gap: 10px; }
  .gl-hw-tabs {
    display: flex;
    width: 100%;
    overflow-x: auto;
    flex-wrap: nowrap;
    -webkit-overflow-scrolling: touch;
    scrollbar-width: none;
  }
  .gl-hw-tabs::-webkit-scrollbar { display: none; }
  .gl-hw-tab {
    flex: 1 0 auto;
    justify-content: center;
    height: 36px;
    white-space: nowrap;
  }
  .gl-toolbar { gap: 10px; }
  .gl-tabs {
    width: 100%;
    justify-content: space-between;
    gap: 8px;
  }
  .gl-tabs button {
    flex: 1;
    text-align: center;
    padding: 8px 4px;
  }
  .gl-seg {
    display: grid;
    grid-template-columns: repeat(4, minmax(0, 1fr));
    width: 100%;
  }
  .gl-seg button {
    height: 34px;
    padding: 0 4px;
    font-size: 11.5px;
    text-align: center;
  }
  .gl-bar-row { grid-template-columns: 1fr; gap: 6px; padding: 10px 0; }
  .gl-bar-val { justify-content: flex-start; }
  .gl-sky-svg { min-width: 620px; }
  .gl-matrix-bar { gap: 10px; }
  .gl-chips {
    flex-wrap: nowrap;
    overflow-x: auto;
    -webkit-overflow-scrolling: touch;
    scrollbar-width: none;
    width: 100%;
    padding-bottom: 2px;
  }
  .gl-chips::-webkit-scrollbar { display: none; }
  .gl-chip {
    flex-shrink: 0;
    height: 34px;
    padding: 0 12px;
    white-space: nowrap;
  }
  .gl-search {
    width: 100%;
    height: 38px;
    font-size: 13px;
  }
  .gl-table-swipe-hint { display: block; }
  .gl-table-scroll {
    -webkit-overflow-scrolling: touch;
    border-top: 1px solid var(--gl-rule);
  }
  .gl-table th:first-child,
  .gl-table td:first-child {
    position: sticky;
    left: 0;
    z-index: 2;
    background: var(--gl-bg);
    box-shadow: 4px 0 8px -4px rgba(0, 0, 0, 0.14);
  }
  .gl-table thead th:first-child {
    z-index: 4;
  }
  .gl-table tbody tr.row-oom td:first-child {
    background: color-mix(in srgb, var(--gl-err) 11%, var(--gl-bg));
  }
  .gl-table tbody tr:hover td:first-child {
    background: var(--gl-surface-subtle);
  }
  .gl-foot-body { grid-template-columns: 1fr; }
}

@media (prefers-reduced-motion: reduce) {
  .gl-bar-fill,
  .sky-bar,
  .gl-hw-tab,
  .gl-tabs button,
  .gl-seg button,
  .gl-chip {
    transition-duration: 0.01ms !important;
  }
}
</style>
