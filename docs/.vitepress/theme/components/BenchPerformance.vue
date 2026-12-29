<!--
  Copyright 2026 GooseDB Developers
  Licensed under the Apache License, Version 2.0
-->
<script setup lang="ts">
import { withBase } from 'vitepress'
import { computed, onMounted, ref } from 'vue'
import { allMatrixRuns, publicBenchmarks, type MatrixQueryRow, type MatrixRun } from '../matrixData'
import '../swissBench.css'
import BenchSubnav from './BenchSubnav.vue'
import SkylineBars from './SkylineBars.vue'

const props = withDefaults(defineProps<{ lang?: 'en' | 'zh' }>(), { lang: 'en' })
const isZh = computed(() => props.lang === 'zh')
const pub = publicBenchmarks

const s64RunId = pub.tiers.find((t) => t.id === 'S-64')?.matrix_run_id
const s64Run = allMatrixRuns.find((r) => r.run_id === s64RunId) ?? allMatrixRuns[0]

type SuiteKey = 'all' | 'tpcds' | 'tpch'
const selectedSuite = ref<SuiteKey>('all')

onMounted(() => {
  if (typeof window === 'undefined') return
  const qs = new URL(window.location.href).searchParams.get('suite')
  if (qs === 'all' || qs === 'tpcds' || qs === 'tpch') {
    selectedSuite.value = qs
  }
})

function setSuite(key: SuiteKey) {
  selectedSuite.value = key
  if (typeof window !== 'undefined') {
    const url = new URL(window.location.href)
    if (key === 'all') url.searchParams.delete('suite')
    else url.searchParams.set('suite', key)
    window.history.replaceState(window.history.state, '', url)
  }
}

const fmt1 = (n: number) => (Math.round((n + Number.EPSILON) * 10) / 10).toFixed(1)
const fmt2 = (n: number) => (Math.round((n + Number.EPSILON) * 100) / 100).toFixed(2)
const pct = (v: number, max: number) => (max <= 0 || v <= 0 ? '0%' : `${((v / max) * 100).toFixed(2)}%`)

/* Section 01: 1 TB Cold Parquet on m8gd.16xlarge */
const activeSummary = computed(() => {
  const s = s64Run.summary
  if (selectedSuite.value === 'tpcds' && s.tpcds) return s.tpcds
  if (selectedSuite.value === 'tpch' && s.tpch) return s.tpch
  return s.all
})

const activeQueries = computed(() => {
  if (selectedSuite.value === 'all') return s64Run.queries
  return s64Run.queries.filter((q) => q.suite === selectedSuite.value)
})

const s01MaxS = computed(() =>
  Math.max(activeSummary.value.goose_total_common_s, activeSummary.value.duck_total_common_s, 1),
)

const s01GooseMeta = computed(() => {
  const s = activeSummary.value
  const gmFaster = 1 / Math.max(0.001, s.geomean_goose_over_duck)
  return isZh.value
    ? `${s.goose_wins}/${s.total_queries} 题胜 · 几何平均快 ${fmt2(gmFaster)}× · 峰值 RSS ${fmt1(s.goose_max_rss_gib)} GiB`
    : `${s.goose_wins}/${s.total_queries} wins · ${fmt2(gmFaster)}× geomean · peak RSS ${fmt1(s.goose_max_rss_gib)} GiB`
})

const s01DuckMeta = computed(() => {
  const s = activeSummary.value
  return isZh.value
    ? `${s.common_queries}/${s.total_queries} 题完成 · 峰值 RSS ${fmt1(s.duck_max_rss_gib)} GiB`
    : `${s.common_queries}/${s.total_queries} completed · peak RSS ${fmt1(s.duck_max_rss_gib)} GiB`
})

/* Section 02: ClickBench 43Q (100M Rows) on m8gd.16xlarge */
const findSingle = (tier: 'S-64' | 'S-32', suite: string, profile: string, engine: string) =>
  pub.single_node[tier].find((r) => r.suite === suite && r.profile === profile && r.engine === engine)!

const cbHotG = findSingle('S-64', 'ClickBench 43Q', 'P2', 'goose')
const cbHotD = findSingle('S-64', 'ClickBench 43Q', 'P2', 'duckdb')
const cbColdG = findSingle('S-64', 'ClickBench 43Q', 'P1', 'goose')
const cbColdD = findSingle('S-64', 'ClickBench 43Q', 'P1', 'duckdb')
const cbMaxMs = Math.max(cbHotG.geomean_s, cbHotD.geomean_s, cbColdG.geomean_s, cbColdD.geomean_s) * 1000

const clickbenchGroups = computed(() => {
  const winOrDone = (row: { wins: number | null; completed: number; total_queries: number }) =>
    row.wins != null
      ? isZh.value
        ? `${row.wins}/${row.total_queries} 题胜`
        : `${row.wins}/${row.total_queries} wins`
      : isZh.value
        ? `${row.completed}/${row.total_queries} 题完成`
        : `${row.completed}/${row.total_queries} completed`

  return [
    {
      id: 'hot',
      kicker: isZh.value ? '热内存（HOT-MEM · P2）· 单题几何平均延迟' : 'HOT-MEM (P2) · GEOMEAN LATENCY PER QUERY',
      gooseMs: Math.round(cbHotG.geomean_s * 1000),
      duckMs: Math.round(cbHotD.geomean_s * 1000),
      speedup: `${fmt2(cbHotG.gm_speedup_vs_duck ?? 1)}×`,
      gooseMeta: isZh.value
        ? `${winOrDone(cbHotG)} · 全套总耗时 ${fmt1(cbHotG.total_wall_s)} s`
        : `${winOrDone(cbHotG)} · ${fmt1(cbHotG.total_wall_s)} s total wall`,
      duckMeta: isZh.value
        ? `全套总耗时 ${fmt1(cbHotD.total_wall_s)} s`
        : `${fmt1(cbHotD.total_wall_s)} s total wall`,
    },
    {
      id: 'cold',
      kicker: isZh.value ? '冷 NVMe（COLD-NVME · P1）· 单题几何平均延迟' : 'COLD-NVME (P1) · GEOMEAN LATENCY PER QUERY',
      gooseMs: Math.round(cbColdG.geomean_s * 1000),
      duckMs: Math.round(cbColdD.geomean_s * 1000),
      speedup: `${fmt2(cbColdG.gm_speedup_vs_duck ?? 1)}×`,
      gooseMeta: isZh.value
        ? `${winOrDone(cbColdG)} · 全套总耗时 ${fmt1(cbColdG.total_wall_s)} s`
        : `${winOrDone(cbColdG)} · ${fmt1(cbColdG.total_wall_s)} s total wall`,
      duckMeta: isZh.value
        ? `全套总耗时 ${fmt1(cbColdD.total_wall_s)} s`
        : `${fmt1(cbColdD.total_wall_s)} s total wall`,
    },
  ]
})

/* Section 03: Tight RAM — 1 TB TPC-DS on 128 GiB Node (m8gd.8xlarge) */
const s32TpcdsG = findSingle('S-32', 'TPC-DS SF1000 99Q', 'P1', 'goose')
const s32TpcdsD = findSingle('S-32', 'TPC-DS SF1000 99Q', 'P1', 'duckdb')
const s32MaxS = Math.max(s32TpcdsG.total_wall_s, s32TpcdsD.total_wall_s)
const s32SpillDropPct = Math.round((1 - s32TpcdsG.total_spill_gib / s32TpcdsD.total_spill_gib) * 100)

/* Collapsed Drawer: Per-Query 121-Row Breakdown & SF100 (i8g.4xlarge) */
const tierRuns = computed< { id: string; label: string; run: MatrixRun }[]>(() => {
  const seen = new Set<string>()
  const list: { id: string; label: string; run: MatrixRun }[] = []
  for (const r of allMatrixRuns) {
    const key = `${r.scale_factor}-${r.hardware.instance_type}`
    if (seen.has(key)) continue
    seen.add(key)
    const label =
      r.scale_factor === 1000
        ? r.hardware.vcpus >= 64
          ? `1 TB · m8gd.16xlarge (64c)`
          : `1 TB · m8gd.8xlarge (32c / 128G)`
        : `SF100 · i8g.4xlarge (16c)`
    list.push({ id: r.run_id, label, run: r })
  }
  return list
})

const tableRunId = ref(s64Run.run_id)
const tableRun = computed(() => allMatrixRuns.find((r) => r.run_id === tableRunId.value) ?? s64Run)
const tableFilter = ref<'all' | 'tpch' | 'tpcds' | 'fast2x' | 'slower' | 'oom_spill'>('all')
const searchText = ref('')
const sortKey = ref<'id' | 'goose_s' | 'duck_s' | 'speedup' | 'rss' | 'spill'>('id')
const sortAsc = ref(true)

function toggleSort(k: typeof sortKey.value) {
  if (sortKey.value === k) sortAsc.value = !sortAsc.value
  else {
    sortKey.value = k
    sortAsc.value = k === 'id'
  }
}

function sortMark(k: typeof sortKey.value) {
  if (sortKey.value !== k) return ''
  return sortAsc.value ? ' ▲' : ' ▼'
}

const filteredRows = computed(() => {
  let rows = tableRun.value.queries.slice()
  const term = searchText.value.trim().toLowerCase()
  if (tableFilter.value === 'tpch') rows = rows.filter((q) => q.suite === 'tpch')
  else if (tableFilter.value === 'tpcds') rows = rows.filter((q) => q.suite === 'tpcds')
  else if (tableFilter.value === 'fast2x')
    rows = rows.filter((q) => q.duck_status !== 'ok' || (q.speedup_vs_duck ?? 0) >= 2)
  else if (tableFilter.value === 'slower')
    rows = rows.filter((q) => q.duck_status === 'ok' && (q.speedup_vs_duck ?? 1) < 1)
  else if (tableFilter.value === 'oom_spill')
    rows = rows.filter(
      (q) => q.duck_status !== 'ok' || (q.goose_spill_gib ?? 0) > 0 || (q.duck_spill_gib ?? 0) > 0,
    )

  if (term) rows = rows.filter((q) => q.id.toLowerCase().includes(term) || q.suite.includes(term))

  const dir = sortAsc.value ? 1 : -1
  rows.sort((a, b) => {
    if (sortKey.value === 'id') {
      const sDiff = (a.suite === 'tpch' ? 0 : 1) - (b.suite === 'tpch' ? 0 : 1)
      if (sDiff !== 0) return sDiff * dir
      return (parseInt(a.id.replace(/\D+/g, ''), 10) - parseInt(b.id.replace(/\D+/g, ''), 10)) * dir
    }
    const val = (q: MatrixQueryRow) => {
      switch (sortKey.value) {
        case 'goose_s': return q.goose_s ?? 1e9
        case 'duck_s': return q.duck_status === 'ok' ? (q.duck_s ?? 1e9) : 1e9
        case 'speedup': return q.duck_status !== 'ok' ? 1e6 : (q.speedup_vs_duck ?? 0)
        case 'rss': return q.goose_rss_gib ?? 0
        case 'spill': return (q.goose_spill_gib ?? 0) + (q.duck_spill_gib ?? 0)
      }
    }
    return (val(a) - val(b)) * dir
  })
  return rows
})

function fmtCellSec(v: number | null | undefined) {
  if (v == null) return '—'
  return v >= 10 ? `${v.toFixed(2)} s` : `${v.toFixed(3)} s`
}
</script>

<template>
  <div class="sb-page">
    <div class="sb-wrap">
      <BenchSubnav
        active="performance"
        :lang="lang"
        :title="isZh ? '单机性能' : 'Single-Node Performance'"
        :spec="
          isZh
            ? `AWS Graviton4 (m8gd) · ${pub.region} · GooseDB ${pub.goose_revision} vs DuckDB ${pub.duckdb_version} · drop_caches=3 冷读 · 零手调`
            : `AWS Graviton4 (m8gd) · ${pub.region} · GooseDB ${pub.goose_revision} vs DuckDB ${pub.duckdb_version} · cold drop_caches=3 · zero tuning`
        "
      />

      <!-- Section 01: 1 TB Cold Parquet + Stretch-Proof Skyline -->
      <section class="sb-sec" aria-labelledby="perf-s01">
        <div class="sb-sec-head">
          <div class="sb-sec-title-group">
            <div class="sb-title-row">
              <span class="sb-idx">01</span>
              <h2 id="perf-s01" class="sb-h2">
                {{
                  isZh
                    ? `1 TB 冷读 Parquet 快 ${fmt2(activeSummary.speedup_vs_duck)}×`
                    : `${fmt2(activeSummary.speedup_vs_duck)}× faster on 1 TB Cold Parquet`
                }}
              </h2>
            </div>
            <p class="sb-sub">
              {{
                isZh
                  ? 'm8gd.16xlarge (64 vCPU / 256 GiB / RAID-0 NVMe) · 80% 默认内存预算 · 总耗时（越短越快）'
                  : 'm8gd.16xlarge (64 vCPU / 256 GiB / RAID-0 NVMe) · default 80% memory cap · wall time (lower is faster)'
              }}
            </p>
          </div>

          <div class="sb-pills" role="tablist" :aria-label="isZh ? '测试套件' : 'Benchmark suite'">
            <button
              type="button"
              role="tab"
              class="sb-pill"
              :class="{ active: selectedSuite === 'all' }"
              :aria-selected="selectedSuite === 'all'"
              @click="setSuite('all')"
            >
              {{ isZh ? '全部 121 题' : 'All 121 Queries' }}
            </button>
            <button
              type="button"
              role="tab"
              class="sb-pill"
              :class="{ active: selectedSuite === 'tpcds' }"
              :aria-selected="selectedSuite === 'tpcds'"
              @click="setSuite('tpcds')"
            >
              {{ isZh ? 'TPC-DS (99 题)' : 'TPC-DS (99Q)' }}
            </button>
            <button
              type="button"
              role="tab"
              class="sb-pill"
              :class="{ active: selectedSuite === 'tpch' }"
              :aria-selected="selectedSuite === 'tpch'"
              @click="setSuite('tpch')"
            >
              {{ isZh ? 'TPC-H (22 题)' : 'TPC-H (22Q)' }}
            </button>
          </div>
        </div>

        <div class="sb-grid">
          <div class="sb-row">
            <div class="sb-label">
              <div class="sb-label-top">
                <strong class="sb-name">GooseDB</strong>
                <span class="sb-ver">{{ s64Run.goose_revision }}</span>
              </div>
              <span class="sb-meta">{{ s01GooseMeta }}</span>
            </div>
            <div class="sb-track">
              <div
                class="sb-fill is-goose"
                :style="{ width: pct(activeSummary.goose_total_common_s, s01MaxS) }"
              />
            </div>
            <div class="sb-metric">
              <strong class="sb-val is-primary">{{ fmt1(activeSummary.goose_total_common_s) }} s</strong>
              <span class="sb-badge">{{ fmt2(activeSummary.speedup_vs_duck) }}×</span>
            </div>
          </div>

          <div class="sb-row is-peer">
            <div class="sb-label">
              <div class="sb-label-top">
                <span class="sb-name">DuckDB</span>
                <span class="sb-ver">{{ s64Run.duckdb_version }}</span>
              </div>
              <span class="sb-meta">{{ s01DuckMeta }}</span>
            </div>
            <div class="sb-track">
              <div
                class="sb-fill is-peer"
                :style="{ width: pct(activeSummary.duck_total_common_s, s01MaxS) }"
              />
            </div>
            <div class="sb-metric">
              <span class="sb-val is-peer">{{ fmt1(activeSummary.duck_total_common_s) }} s</span>
              <span class="sb-badge-empty" aria-hidden="true" />
            </div>
          </div>
        </div>

        <!-- 100% Stretch-Proof Pure HTML/CSS Skyline -->
        <SkylineBars
          :queries="activeQueries"
          :lang="lang"
          :peer-label="`DuckDB ${s64Run.duckdb_version}`"
        />
      </section>

      <!-- Section 02: ClickBench 43Q (100M Rows) -->
      <section class="sb-sec" aria-labelledby="perf-s02">
        <div class="sb-sec-head">
          <div class="sb-sec-title-group">
            <div class="sb-title-row">
              <span class="sb-idx">02</span>
              <h2 id="perf-s02" class="sb-h2">
                {{
                  isZh
                    ? `ClickBench 43 题：热读快 ${fmt2(cbHotG.gm_speedup_vs_duck ?? 1)}×，冷读快 ${fmt2(cbColdG.gm_speedup_vs_duck ?? 1)}×`
                    : `ClickBench (100M Rows, 43Q): ${fmt2(cbHotG.gm_speedup_vs_duck ?? 1)}× hot · ${fmt2(cbColdG.gm_speedup_vs_duck ?? 1)}× cold`
                }}
              </h2>
            </div>
            <p class="sb-sub">
              {{
                isZh
                  ? 'hits.parquet（1 亿行宽表）· m8gd.16xlarge · 单题几何平均延迟（ms / query，越低越快）'
                  : 'hits.parquet (100M rows) · m8gd.16xlarge · per-query geomean latency (ms, lower is faster)'
              }}
            </p>
          </div>
        </div>

        <div class="sb-grid">
          <template v-for="(grp, gIdx) in clickbenchGroups" :key="grp.id">
            <div class="sb-group-kicker" :class="{ 'sb-group-sep': gIdx > 0 }">
              {{ grp.kicker }}
            </div>

            <div class="sb-row">
              <div class="sb-label">
                <div class="sb-label-top">
                  <strong class="sb-name">GooseDB</strong>
                  <span class="sb-ver">{{ pub.goose_revision }}</span>
                </div>
                <span class="sb-meta">{{ grp.gooseMeta }}</span>
              </div>
              <div class="sb-track">
                <div class="sb-fill is-goose" :style="{ width: pct(grp.gooseMs, cbMaxMs) }" />
              </div>
              <div class="sb-metric">
                <strong class="sb-val is-primary">{{ grp.gooseMs }} ms</strong>
                <span class="sb-badge">{{ grp.speedup }}</span>
              </div>
            </div>

            <div class="sb-row is-peer">
              <div class="sb-label">
                <div class="sb-label-top">
                  <span class="sb-name">DuckDB</span>
                  <span class="sb-ver">{{ pub.duckdb_version }}</span>
                </div>
                <span class="sb-meta">{{ grp.duckMeta }}</span>
              </div>
              <div class="sb-track">
                <div class="sb-fill is-peer" :style="{ width: pct(grp.duckMs, cbMaxMs) }" />
              </div>
              <div class="sb-metric">
                <span class="sb-val is-peer">{{ grp.duckMs }} ms</span>
                <span class="sb-badge-empty" aria-hidden="true" />
              </div>
            </div>
          </template>
        </div>
      </section>

      <!-- Section 03: Tight RAM — 1 TB on 128 GiB Node -->
      <section class="sb-sec" aria-labelledby="perf-s03">
        <div class="sb-sec-head">
          <div class="sb-sec-title-group">
            <div class="sb-title-row">
              <span class="sb-idx">03</span>
              <h2 id="perf-s03" class="sb-h2">
                {{
                  isZh
                    ? `128 GiB 紧内存跑 1 TB：99/99 零 OOM，落盘省 ${s32SpillDropPct}%`
                    : `Tight RAM (1 TB on 128 GiB): 99/99 zero OOM · -${s32SpillDropPct}% spill`
                }}
              </h2>
            </div>
            <p class="sb-sub">
              {{
                isZh
                  ? 'm8gd.8xlarge (32 vCPU / 128 GiB) · TPC-DS SF1000 99 题冷读 Parquet'
                  : 'm8gd.8xlarge (32 vCPU / 128 GiB) · TPC-DS SF1000 99Q cold Parquet'
              }}
            </p>
          </div>
        </div>

        <div class="sb-grid">
          <div class="sb-row">
            <div class="sb-label">
              <div class="sb-label-top">
                <strong class="sb-name">GooseDB</strong>
                <span class="sb-tag-ok">{{ isZh ? '99/99 · 0 OOM' : '99/99 · 0 OOM' }}</span>
              </div>
              <span class="sb-meta">
                {{
                  isZh
                    ? `累计落盘 ${fmt1(s32TpcdsG.total_spill_gib)} GiB (-${s32SpillDropPct}%) · 峰值 RSS ${fmt1(s32TpcdsG.peak_rss_gib)} GiB`
                    : `${fmt1(s32TpcdsG.total_spill_gib)} GiB spill (-${s32SpillDropPct}%) · ${fmt1(s32TpcdsG.peak_rss_gib)} GiB peak RSS`
                }}
              </span>
            </div>
            <div class="sb-track">
              <div class="sb-fill is-goose" :style="{ width: pct(s32TpcdsG.total_wall_s, s32MaxS) }" />
            </div>
            <div class="sb-metric">
              <strong class="sb-val is-primary">{{ fmt1(s32TpcdsG.total_wall_s) }} s</strong>
              <span class="sb-badge">{{ fmt2(s32TpcdsG.wall_speedup_vs_duck ?? 1.45) }}×</span>
            </div>
          </div>

          <div class="sb-row is-peer">
            <div class="sb-label">
              <div class="sb-label-top">
                <span class="sb-name">DuckDB {{ pub.duckdb_version }}</span>
                <span class="sb-tag-oom">98/99 · {{ s32TpcdsD.failed_queries.join(', ') }} OOM</span>
              </div>
              <span class="sb-meta">
                {{
                  isZh
                    ? `累计落盘 ${fmt1(s32TpcdsD.total_spill_gib)} GiB · 峰值 RSS ${fmt1(s32TpcdsD.peak_rss_gib)} GiB`
                    : `${fmt1(s32TpcdsD.total_spill_gib)} GiB spill · ${fmt1(s32TpcdsD.peak_rss_gib)} GiB peak RSS`
                }}
              </span>
            </div>
            <div class="sb-track">
              <div class="sb-fill is-peer" :style="{ width: pct(s32TpcdsD.total_wall_s, s32MaxS) }" />
            </div>
            <div class="sb-metric">
              <span class="sb-val is-peer">{{ fmt1(s32TpcdsD.total_wall_s) }} s</span>
              <span class="sb-badge-empty" aria-hidden="true" />
            </div>
          </div>
        </div>

        <!-- Collapsed Raw Table & SF100 History -->
        <div class="sb-details-stack">
          <details class="sb-details">
            <summary class="sb-summary">
              <span class="sb-plus" aria-hidden="true" />
              <span>
                {{
                  isZh
                    ? '展开 121 题逐条明细与 SF100 (i8g.4xlarge) 实测表（支持排序与筛选）'
                    : 'Per-query 121-row breakdown & SF100 (i8g.4xlarge) results (searchable & sortable)'
                }}
              </span>
            </summary>

            <div class="sb-drawer">
              <div class="sb-drawer-bar">
                <div class="sb-filter-row" role="group" :aria-label="isZh ? '硬件档位' : 'Hardware tier'">
                  <button
                    v-for="tr in tierRuns"
                    :key="tr.id"
                    type="button"
                    class="sb-chip"
                    :class="{ active: tableRun.run_id === tr.id }"
                    @click="tableRunId = tr.id"
                  >
                    {{ tr.label }}
                  </button>
                </div>

                <div class="sb-filter-row">
                  <button type="button" class="sb-chip" :class="{ active: tableFilter === 'all' }" @click="tableFilter = 'all'">
                    {{ isZh ? '全部' : 'All' }}
                  </button>
                  <button type="button" class="sb-chip" :class="{ active: tableFilter === 'tpch' }" @click="tableFilter = 'tpch'">
                    TPC-H
                  </button>
                  <button type="button" class="sb-chip" :class="{ active: tableFilter === 'tpcds' }" @click="tableFilter = 'tpcds'">
                    TPC-DS
                  </button>
                  <button type="button" class="sb-chip" :class="{ active: tableFilter === 'fast2x' }" @click="tableFilter = 'fast2x'">
                    ≥2×
                  </button>
                  <button type="button" class="sb-chip" :class="{ active: tableFilter === 'slower' }" @click="tableFilter = 'slower'">
                    &lt;1× ({{ isZh ? 'DuckDB 更快' : 'DuckDB faster' }})
                  </button>
                  <button type="button" class="sb-chip" :class="{ active: tableFilter === 'oom_spill' }" @click="tableFilter = 'oom_spill'">
                    OOM / Spill
                  </button>
                  <input
                    v-model="searchText"
                    type="search"
                    class="sb-search"
                    :placeholder="isZh ? '搜索 Q09 / DS88…' : 'Search Q09 / DS88…'"
                    :aria-label="isZh ? '搜索查询编号' : 'Search query ID'"
                  />
                </div>
              </div>

              <div class="sb-table-wrap is-capped">
                <table class="sb-table">
                  <thead>
                    <tr>
                      <th scope="col" class="is-sortable" @click="toggleSort('id')">
                        {{ isZh ? '查询' : 'QUERY' }}{{ sortMark('id') }}
                      </th>
                      <th scope="col" class="is-right is-sortable" @click="toggleSort('goose_s')">
                        GOOSEDB ({{ tableRun.goose_revision }}){{ sortMark('goose_s') }}
                      </th>
                      <th scope="col" class="is-right is-sortable" @click="toggleSort('duck_s')">
                        DUCKDB {{ tableRun.duckdb_version }}{{ sortMark('duck_s') }}
                      </th>
                      <th scope="col" class="is-right is-sortable" @click="toggleSort('speedup')">
                        {{ isZh ? '加速比' : 'SPEEDUP' }}{{ sortMark('speedup') }}
                      </th>
                      <th scope="col" class="is-right is-sortable" @click="toggleSort('rss')">
                        {{ isZh ? '峰值 RSS' : 'PEAK RSS' }}{{ sortMark('rss') }}
                      </th>
                      <th scope="col" class="is-right is-sortable" @click="toggleSort('spill')">
                        {{ isZh ? '落盘' : 'SPILL' }}{{ sortMark('spill') }}
                      </th>
                    </tr>
                  </thead>
                  <tbody>
                    <tr v-for="q in filteredRows" :key="q.id">
                      <td class="is-strong">{{ q.id }}</td>
                      <td class="is-right is-strong">{{ fmtCellSec(q.goose_s) }}</td>
                      <td class="is-right" :class="q.duck_status !== 'ok' ? 'is-err' : 'is-muted'">
                        {{ q.duck_status !== 'ok' ? 'OOM' : fmtCellSec(q.duck_s) }}
                      </td>
                      <td
                        class="is-right"
                        :class="
                          q.duck_status !== 'ok'
                            ? 'is-err'
                            : (q.speedup_vs_duck ?? 1) >= 1
                              ? 'is-accent'
                              : 'is-muted'
                        "
                      >
                        {{
                          q.duck_status !== 'ok'
                            ? 'GooseDB OK'
                            : `${(q.speedup_vs_duck ?? 1).toFixed(2)}×`
                        }}
                      </td>
                      <td class="is-right is-muted">
                        {{ (q.goose_rss_gib ?? 0).toFixed(1) }} / {{ (q.duck_rss_gib ?? 0).toFixed(1) }} GiB
                      </td>
                      <td class="is-right is-muted">
                        {{ (q.goose_spill_gib ?? 0).toFixed(1) }} / {{ (q.duck_spill_gib ?? 0).toFixed(1) }} GiB
                      </td>
                    </tr>
                  </tbody>
                </table>
              </div>

              <div class="sb-drawer-foot">
                <span>
                  {{ tableRun.hardware.cloud }} {{ tableRun.hardware.instance_type }} ({{ tableRun.hardware.vcpus }}c / {{ tableRun.hardware.ram_gib }} GiB) · {{ tableRun.cold_cache_protocol }} · 100% {{ isZh ? '结果摘要一致' : 'digest-verified' }}
                </span>
                <a :href="withBase(isZh ? '/zh/benchmarks/reproduce' : '/benchmarks/reproduce')" class="sb-link">
                  {{ isZh ? '复现指南 →' : 'Reproduce guide →' }}
                </a>
              </div>
            </div>
          </details>
        </div>
      </section>
    </div>
  </div>
</template>
