<!--
  Copyright 2026 GooseDB Developers
  Licensed under the Apache License, Version 2.0
-->
<script setup lang="ts">
import { withBase } from 'vitepress'
import { computed, ref } from 'vue'
import { publicBenchmarks } from '../matrixData'
import {
  ATHENA_120DPU,
  ATHENA_TRINO,
  SCALEOUT_COMMIT,
  TRACK1_HOT_NVME_CLUSTER,
  TRACK1_HOT_NVME_SUITES,
  TRACK1_M8GD2XL_SCALING,
  TRACK2_COLD480_SUMMARY,
  TRACK2_M8G8XL_SCALING,
} from '../scaleoutData'
import { SCALEOUT_121Q_ROWS } from '../scaleoutQueries'
import '../swissBench.css'
import BenchSubnav from './BenchSubnav.vue'

const props = withDefaults(defineProps<{ lang?: 'en' | 'zh' }>(), { lang: 'en' })
const isZh = computed(() => props.lang === 'zh')
const pub = publicBenchmarks

const fmt1 = (n: number) => (Math.round((n + Number.EPSILON) * 10) / 10).toFixed(1)
const fmt2 = (n: number) => (Math.round((n + Number.EPSILON) * 100) / 100).toFixed(2)
const pct = (v: number, max: number) => (max <= 0 || v <= 0 ? '0%' : `${((v / max) * 100).toFixed(2)}%`)

/* Section 01: 1 TB S3 Wall Time — GooseDB Flock vs. Amazon Athena (120 DPU DuckDB & Trino) */
type CloudSuite = 'all' | 'tpcds' | 'tpch'
const cloudSuite = ref<CloudSuite>('all')

const tpchHotPq = TRACK1_HOT_NVME_SUITES.find((s) => s.id === 'tpch-pq')!
const tpchHotGs = TRACK1_HOT_NVME_SUITES.find((s) => s.id === 'tpch-gs')!
const tpcdsHotPq = TRACK1_HOT_NVME_SUITES.find((s) => s.id === 'tpcds-pq')!

interface WallRow {
  id: string
  name: string
  ver: string
  meta: string
  wallS: number
  badge: string
  fillClass: 'is-goose' | 'is-teal' | 'is-peer' | 'is-peer-strong'
  valClass: 'is-primary' | 'is-secondary' | 'is-peer'
  badgeClass?: string
  isPeer?: boolean
}

const athenaWallRows = computed<WallRow[]>(() => {
  if (cloudSuite.value === 'tpch') {
    const trinoS = ATHENA_TRINO.tpchWallS
    const duckS = ATHENA_120DPU.tpchWallS
    return [
      {
        id: 'hot-gs',
        name: isZh.value ? 'GooseDB 热 NVMe (.goose)' : 'GooseDB Hot NVMe (.goose)',
        ver: '20× m8gd.2xl · 160c',
        meta: isZh.value
          ? `22/22 胜 · S3 入流量 -${tpchHotGs.s3IngressDropPct}% · 禁用结果缓存`
          : `22/22 wins · -${tpchHotGs.s3IngressDropPct}% S3 ingress · result cache off`,
        wallS: tpchHotGs.hotWallS,
        badge: `${fmt2(duckS / tpchHotGs.hotWallS)}×`,
        fillClass: 'is-goose',
        valClass: 'is-primary',
      },
      {
        id: 'hot-pq',
        name: isZh.value ? 'GooseDB 热 NVMe (Parquet)' : 'GooseDB Hot NVMe (Parquet)',
        ver: '20× m8gd.2xl · 160c',
        meta: isZh.value
          ? `22/22 胜 · S3 入流量 -${tpchHotPq.s3IngressDropPct}% · 首轮冷填充 ${fmt1(tpchHotPq.coldFillWallS)} s`
          : `22/22 wins · -${tpchHotPq.s3IngressDropPct}% S3 ingress · Cold Fill ${fmt1(tpchHotPq.coldFillWallS)} s`,
        wallS: tpchHotPq.hotWallS,
        badge: `${fmt2(duckS / tpchHotPq.hotWallS)}×`,
        fillClass: 'is-goose',
        valClass: 'is-secondary',
      },
      {
        id: 'cold-480',
        name: isZh.value ? 'GooseDB 纯冷 S3 (cache=0)' : 'GooseDB Pure Cold S3 (cache=0)',
        ver: '15× m8g.8xl · 480c',
        meta: isZh.value
          ? `1:1 同核无 NVMe · 22/22 胜 Athena（.goose ${fmt1(TRACK2_COLD480_SUMMARY.tpchGsWallS)} s）`
          : `1:1 matched 480c, no NVMe · 22/22 wins (.goose ${fmt1(TRACK2_COLD480_SUMMARY.tpchGsWallS)} s)`,
        wallS: TRACK2_COLD480_SUMMARY.tpchWallS,
        badge: `${fmt2(duckS / TRACK2_COLD480_SUMMARY.tpchWallS)}×`,
        fillClass: 'is-teal',
        valClass: 'is-secondary',
        badgeClass: 'is-teal',
      },
      {
        id: 'athena-duck',
        name: 'Amazon Athena (DuckDB Scales)',
        ver: '120 DPU · 480c',
        meta: isZh.value ? '无服务器 · 17/22 题打满 120 DPU' : 'Serverless · 17/22 queries at max 120 DPU',
        wallS: duckS,
        badge: '1.00×',
        fillClass: 'is-peer-strong',
        valClass: 'is-peer',
        badgeClass: 'is-muted',
        isPeer: true,
      },
      {
        id: 'athena-trino',
        name: 'Amazon Athena Engine v3 (Trino)',
        ver: 'Serverless',
        meta: isZh.value
          ? `扫描 ${fmt1(ATHENA_TRINO.tpchScannedGib)} GiB · 慢于 GooseDB ${fmt2(trinoS / tpchHotPq.hotWallS)}×`
          : `${fmt1(ATHENA_TRINO.tpchScannedGib)} GiB scanned · ${fmt2(trinoS / tpchHotPq.hotWallS)}× slower`,
        wallS: trinoS,
        badge: '',
        fillClass: 'is-peer',
        valClass: 'is-peer',
        isPeer: true,
      },
    ]
  }

  if (cloudSuite.value === 'tpcds') {
    const trinoS = ATHENA_TRINO.tpcdsWallS
    const duckS = ATHENA_120DPU.tpcdsWallS
    return [
      {
        id: 'hot-pq',
        name: isZh.value ? 'GooseDB 热 NVMe (Parquet)' : 'GooseDB Hot NVMe (Parquet)',
        ver: '20× m8gd.2xl · 160c',
        meta: isZh.value
          ? `97/99 胜 DuckDB · 98/99 胜 Trino · S3 入流量 -${tpcdsHotPq.s3IngressDropPct}%`
          : `97/99 wins vs DuckDB · 98/99 vs Trino · -${tpcdsHotPq.s3IngressDropPct}% S3 ingress`,
        wallS: tpcdsHotPq.hotWallS,
        badge: `${fmt2(duckS / tpcdsHotPq.hotWallS)}×`,
        fillClass: 'is-goose',
        valClass: 'is-primary',
      },
      {
        id: 'cold-fill',
        name: isZh.value ? 'GooseDB 首轮冷填充 (Parquet)' : 'GooseDB Pass 1 Cold Fill (Parquet)',
        ver: '20× m8gd.2xl · 160c',
        meta: isZh.value ? '冷 S3 首轮扫描并填充本地 NVMe' : 'Cold S3 read while populating local NVMe',
        wallS: tpcdsHotPq.coldFillWallS,
        badge: `${fmt2(duckS / tpcdsHotPq.coldFillWallS)}×`,
        fillClass: 'is-goose',
        valClass: 'is-secondary',
      },
      {
        id: 'cold-480',
        name: isZh.value ? 'GooseDB 纯冷 S3 (cache=0)' : 'GooseDB Pure Cold S3 (cache=0)',
        ver: '15× m8g.8xl · 480c',
        meta: isZh.value
          ? '1:1 同核无 NVMe · 禁用磁盘与内存块缓存'
          : '1:1 matched 480c, no NVMe · --cache-disk 0 --cache-memory 0',
        wallS: TRACK2_COLD480_SUMMARY.tpcdsWallS,
        badge: `${fmt2(duckS / TRACK2_COLD480_SUMMARY.tpcdsWallS)}×`,
        fillClass: 'is-teal',
        valClass: 'is-secondary',
        badgeClass: 'is-teal',
      },
      {
        id: 'athena-duck',
        name: 'Amazon Athena (DuckDB Scales)',
        ver: '120 DPU · 480c',
        meta: isZh.value ? '无服务器 · 45/99 题打满 120 DPU' : 'Serverless · 45/99 queries at max 120 DPU',
        wallS: duckS,
        badge: '1.00×',
        fillClass: 'is-peer-strong',
        valClass: 'is-peer',
        badgeClass: 'is-muted',
        isPeer: true,
      },
      {
        id: 'athena-trino',
        name: 'Amazon Athena Engine v3 (Trino)',
        ver: 'Serverless',
        meta: isZh.value
          ? `扫描 ${fmt1(ATHENA_TRINO.tpcdsScannedGib)} GiB · 慢于 GooseDB ${fmt2(trinoS / tpcdsHotPq.hotWallS)}×`
          : `${fmt1(ATHENA_TRINO.tpcdsScannedGib)} GiB scanned · ${fmt2(trinoS / tpcdsHotPq.hotWallS)}× slower`,
        wallS: trinoS,
        badge: '',
        fillClass: 'is-peer',
        valClass: 'is-peer',
        isPeer: true,
      },
    ]
  }

  const trinoS = ATHENA_TRINO.total121WallS
  const duckS = ATHENA_120DPU.total121WallS
  return [
    {
      id: 'hot-mix',
      name: isZh.value ? 'GooseDB 热 NVMe + .goose' : 'GooseDB Hot NVMe + .goose',
      ver: '20× m8gd.2xl · 160c',
      meta: isZh.value
        ? 'TPC-H .goose (92.3 s) + TPC-DS Parquet (280.8 s) · 禁用结果缓存'
        : 'TPC-H .goose (92.3 s) + TPC-DS Parquet (280.8 s) · result cache off',
      wallS: TRACK1_HOT_NVME_CLUSTER.hot121MixWallS,
      badge: `${fmt2(duckS / TRACK1_HOT_NVME_CLUSTER.hot121MixWallS)}×`,
      fillClass: 'is-goose',
      valClass: 'is-primary',
    },
    {
      id: 'hot-pq',
      name: isZh.value ? 'GooseDB 热 NVMe (全 Parquet)' : 'GooseDB Hot NVMe (All Parquet)',
      ver: '20× m8gd.2xl · 160c',
      meta: isZh.value
        ? `119/121 胜 Athena DuckDB · 120/121 胜 Trino · 首轮冷填充 ${fmt1(TRACK1_HOT_NVME_CLUSTER.coldFill121PqWallS)} s`
        : `119/121 wins vs Athena DuckDB · 120/121 vs Trino · Cold Fill ${fmt1(TRACK1_HOT_NVME_CLUSTER.coldFill121PqWallS)} s`,
      wallS: TRACK1_HOT_NVME_CLUSTER.hot121PqWallS,
      badge: `${fmt2(duckS / TRACK1_HOT_NVME_CLUSTER.hot121PqWallS)}×`,
      fillClass: 'is-goose',
      valClass: 'is-secondary',
    },
    {
      id: 'cold-480',
      name: isZh.value ? 'GooseDB 纯冷 S3 (cache=0)' : 'GooseDB Pure Cold S3 (cache=0)',
      ver: '15× m8g.8xl · 480c',
      meta: isZh.value
        ? '1:1 同核无本地 NVMe · --cache-disk 0 --cache-memory 0 · 119/121 胜'
        : '1:1 matched 480c, zero local NVMe · --cache-disk 0 --cache-memory 0 · 119/121 wins',
      wallS: TRACK2_COLD480_SUMMARY.total121WallS,
      badge: `${fmt2(duckS / TRACK2_COLD480_SUMMARY.total121WallS)}×`,
      fillClass: 'is-teal',
      valClass: 'is-secondary',
      badgeClass: 'is-teal',
    },
    {
      id: 'athena-duck',
      name: 'Amazon Athena (DuckDB Scales)',
      ver: '120 DPU · 480c',
      meta: isZh.value ? '无服务器参考基线（1.00×）· 22.3 分钟' : 'Serverless reference baseline (1.00×) · 22.3 min',
      wallS: duckS,
      badge: '1.00×',
      fillClass: 'is-peer-strong',
      valClass: 'is-peer',
      badgeClass: 'is-muted',
      isPeer: true,
    },
    {
      id: 'athena-trino',
      name: 'Amazon Athena Engine v3 (Trino)',
      ver: 'Serverless',
      meta: isZh.value
        ? `扫描 ${fmt1(ATHENA_TRINO.total121ScannedGib)} GiB · 35.4 分钟（慢于 GooseDB ${fmt2(trinoS / TRACK1_HOT_NVME_CLUSTER.hot121PqWallS)}×）`
        : `${fmt1(ATHENA_TRINO.total121ScannedGib)} GiB scanned · 35.4 min (${fmt2(trinoS / TRACK1_HOT_NVME_CLUSTER.hot121PqWallS)}× slower)`,
      wallS: trinoS,
      badge: '',
      fillClass: 'is-peer',
      valClass: 'is-peer',
      isPeer: true,
    },
  ]
})

const athenaMaxWallS = computed(() => Math.max(...athenaWallRows.value.map((r) => r.wallS), 1))

/* Section 02: Cold S3 Elastic Scaling (64 -> 128 vCPU & 1x -> 20x) */
const scaleMode = ref<'d64_128' | 'ladder20'>('d64_128')

const findDist = (tier: 'D-64' | 'D-128', suite: string, profile: string, fmt: string) =>
  pub.distributed.find((r) => r.tier === tier && r.suite === suite && r.profile === profile && r.format === fmt)!

const d64Tpcds = findDist('D-64', 'TPC-DS SF1000 99Q', 'P3', 'Parquet')
const d128Tpcds = findDist('D-128', 'TPC-DS SF1000 99Q', 'P3', 'Parquet')
const d128TpcdsHot = findDist('D-128', 'TPC-DS SF1000 99Q', 'P2', 'Hot-Cache' in pub ? 'Parquet' : 'Parquet')
const d64TpchPq = findDist('D-64', 'TPC-H SF1000 22Q', 'P3', 'Parquet')
const d128TpchPq = findDist('D-128', 'TPC-H SF1000 22Q', 'P3', 'Parquet')
const d128TpchGs = findDist('D-128', 'TPC-H SF1000 22Q', 'P3', '.goose v3')
const d64MaxS = Math.max(d64Tpcds.total_wall_s, d64TpchPq.total_wall_s)
const d128TpchSpillDropPct = Math.round(pub.scaling_highlights.tpch_p3_parquet_spill_drop_pct)

const s64TpchP2 = pub.single_node['S-64'].find(
  (r) => r.suite === 'TPC-H SF1000 22Q' && r.profile === 'P2' && r.engine === 'goose',
)!
const s64TpchFlock = pub.single_node['S-64'].find(
  (r) => r.suite === 'TPC-H SF1000 22Q' && r.profile === 'S64-Flock' && r.engine === 'goose_flock',
)!
const flockTaxLabel = `${pub.s64_flock_overhead_pct >= 0 ? '+' : ''}${pub.s64_flock_overhead_pct}%`
const s64P5C8 = pub.concurrency_p5.find((r) => r.tier === 'S-64' && r.concurrency === 8)!
const d128P5C1 = pub.concurrency_p5.find((r) => r.tier === 'D-128' && r.concurrency === 1)!
const d128P5C4 = pub.concurrency_p5.find((r) => r.tier === 'D-128' && r.concurrency === 4)!
const d128P5GainPct = Math.round((d128P5C4.qps / Math.max(0.001, d128P5C1.qps) - 1) * 100)
const d128P5GainLabel = `${d128P5GainPct >= 0 ? '+' : ''}${d128P5GainPct}%`

const ladderRows = computed(() => {
  const gooseTiers = TRACK1_M8GD2XL_SCALING.filter((r) => r.engine === 'GooseDB')
  const base1x = gooseTiers[0].tpchPqWallS + gooseTiers[0].tpcdsPqWallS
  const rows = gooseTiers.map((r) => {
    const sum = r.tpchPqWallS + r.tpcdsPqWallS
    const sp = base1x / sum
    return {
      id: r.tier,
      name: `GooseDB ${r.tier}`,
      ver: `${r.nodes}× m8gd.2xl · ${r.workerRamGib} GiB`,
      meta: isZh.value ? r.noteZh : r.noteEn,
      wallS: sum,
      badge: `${fmt1(sp)}×`,
      isBest: r.nodes === 20,
    }
  })
  return {
    base1x,
    hot20x: TRACK1_HOT_NVME_CLUSTER.hot121PqWallS,
    hotSp: base1x / TRACK1_HOT_NVME_CLUSTER.hot121PqWallS,
    rows,
  }
})

/* Collapsed Athena 121Q search */
const athenaSearch = ref('')
const filteredAthenaQueries = computed(() => {
  const t = athenaSearch.value.trim().toLowerCase()
  if (!t) return SCALEOUT_121Q_ROWS
  return SCALEOUT_121Q_ROWS.filter((r) => r.id.toLowerCase().includes(t) || r.suite.includes(t))
})
</script>

<template>
  <div class="sb-page">
    <div class="sb-wrap">
      <BenchSubnav
        active="scale-out"
        :lang="lang"
        :title="isZh ? '弹性扩展' : 'Elastic Scale-Out'"
        :spec="
          isZh
            ? `1 TB (SF1000) S3 Standard · 无状态 Flock 对比 Amazon Athena (120 DPU & Trino) · AWS us-east-1`
            : `1 TB (SF1000) S3 Standard · Stateless Flock vs. Amazon Athena (120 DPU & Trino) · AWS us-east-1`
        "
      />

      <!-- Section 01: 1 TB S3 Wall Time vs Amazon Athena -->
      <section class="sb-sec" aria-labelledby="scale-s01">
        <div class="sb-sec-head">
          <div class="sb-sec-title-group">
            <div class="sb-title-row">
              <span class="sb-idx">01</span>
              <h2 id="scale-s01" class="sb-h2">
                {{
                  isZh
                    ? '1 TB S3 分布式实测：160 核跑赢 480 核满配 Athena 3.2×–5.7×'
                    : '1 TB S3 Wall Time: 3.2×–5.7× faster than 480-vCPU Amazon Athena'
                }}
              </h2>
            </div>
            <p class="sb-sub">
              {{
                isZh
                  ? `提交 ${SCALEOUT_COMMIT} · 对比 Athena DuckDB Scales (120 DPU) 与 Athena Engine v3 (Trino) · 总耗时（越短越快）`
                  : `Commit ${SCALEOUT_COMMIT} · vs. Athena DuckDB Scales (120 DPU = 480c) & Engine v3 (Trino) · wall time (lower is faster)`
              }}
            </p>
          </div>

          <div class="sb-pills" role="tablist" :aria-label="isZh ? '查询套件' : 'Suite'">
            <button
              type="button"
              role="tab"
              class="sb-pill"
              :class="{ active: cloudSuite === 'all' }"
              :aria-selected="cloudSuite === 'all'"
              @click="cloudSuite = 'all'"
            >
              {{ isZh ? '全部 121 题' : 'All 121Q' }}
            </button>
            <button
              type="button"
              role="tab"
              class="sb-pill"
              :class="{ active: cloudSuite === 'tpcds' }"
              :aria-selected="cloudSuite === 'tpcds'"
              @click="cloudSuite = 'tpcds'"
            >
              {{ isZh ? 'TPC-DS (99 题)' : 'TPC-DS (99Q)' }}
            </button>
            <button
              type="button"
              role="tab"
              class="sb-pill"
              :class="{ active: cloudSuite === 'tpch' }"
              :aria-selected="cloudSuite === 'tpch'"
              @click="cloudSuite = 'tpch'"
            >
              {{ isZh ? 'TPC-H (22 题)' : 'TPC-H (22Q)' }}
            </button>
          </div>
        </div>

        <div class="sb-grid">
          <div
            v-for="row in athenaWallRows"
            :key="row.id"
            class="sb-row"
            :class="{ 'is-peer': row.isPeer }"
          >
            <div class="sb-label">
              <div class="sb-label-top">
                <strong v-if="!row.isPeer" class="sb-name">{{ row.name }}</strong>
                <span v-else class="sb-name">{{ row.name }}</span>
                <span class="sb-ver">{{ row.ver }}</span>
              </div>
              <span class="sb-meta">{{ row.meta }}</span>
            </div>
            <div class="sb-track">
              <div
                class="sb-fill"
                :class="row.fillClass"
                :style="{ width: pct(row.wallS, athenaMaxWallS) }"
              />
            </div>
            <div class="sb-metric">
              <span class="sb-val" :class="row.valClass">{{ fmt1(row.wallS) }} s</span>
              <span v-if="row.badge" class="sb-badge" :class="row.badgeClass">{{ row.badge }}</span>
              <span v-else class="sb-badge-empty" aria-hidden="true" />
            </div>
          </div>
        </div>
      </section>

      <!-- Section 02: 1 TB Cold S3 Elastic Scale-Out (64 -> 128 vCPU & 1x -> 20x) -->
      <section class="sb-sec" aria-labelledby="scale-s02">
        <div class="sb-sec-head">
          <div class="sb-sec-title-group">
            <div class="sb-title-row">
              <span class="sb-idx">02</span>
              <h2 id="scale-s02" class="sb-h2">
                {{
                  scaleMode === 'd64_128'
                    ? isZh
                      ? `1 TB 冷 S3 弹性扩容（64 → 128 vCPU）：TPC-DS 快 ${fmt2(pub.scaling_highlights.tpcds_p3_parquet_wall_speedup)}×`
                      : `1 TB Cold S3 Scale-Out (64 → 128 vCPU): ${fmt2(pub.scaling_highlights.tpcds_p3_parquet_wall_speedup)}× faster TPC-DS`
                    : isZh
                      ? '单机型 1× → 20× 水平扩展（8 → 160 vCPU）：总耗时缩短 18.4×'
                      : 'Single-Family 1× → 20× Scaling (8 → 160 vCPU): 18.4× speedup'
                }}
              </h2>
            </div>
            <p class="sb-sub">
              {{
                scaleMode === 'd64_128'
                  ? isZh
                    ? '4× → 8× m8gd.4xlarge (+ 1× m8gd.xlarge Coordinator) · 冷读 S3 Standard'
                    : '4× → 8× m8gd.4xlarge (+ 1× m8gd.xlarge coord) · direct Cold S3 Standard'
                  : isZh
                    ? 'm8gd.2xlarge (8c / 32 GiB) · 1 TB 全部 121 题总耗时（秒）'
                    : 'm8gd.2xlarge (8c / 32 GiB) · 1 TB All 121Q wall time (seconds)'
              }}
            </p>
          </div>

          <div class="sb-pills" role="tablist" :aria-label="isZh ? '扩展轨道' : 'Scaling track'">
            <button
              type="button"
              role="tab"
              class="sb-pill"
              :class="{ active: scaleMode === 'd64_128' }"
              :aria-selected="scaleMode === 'd64_128'"
              @click="scaleMode = 'd64_128'"
            >
              {{ isZh ? '64 → 128 核 (冷 S3)' : '64 → 128 vCPU (Cold S3)' }}
            </button>
            <button
              type="button"
              role="tab"
              class="sb-pill"
              :class="{ active: scaleMode === 'ladder20' }"
              :aria-selected="scaleMode === 'ladder20'"
              @click="scaleMode = 'ladder20'"
            >
              {{ isZh ? '1× → 20× 阶梯 (8→160c)' : '1× → 20× Ladder (8→160c)' }}
            </button>
          </div>
        </div>

        <div v-if="scaleMode === 'd64_128'" class="sb-grid">
          <div class="sb-group-kicker">
            {{ isZh ? 'TPC-DS SF1000 (99 题 · 冷 S3 PARQUET)' : 'TPC-DS SF1000 (99Q · COLD S3 PARQUET)' }}
          </div>

          <div class="sb-row">
            <div class="sb-label">
              <div class="sb-label-top">
                <strong class="sb-name">D-128 (8× m8gd.4xl)</strong>
                <span class="sb-ver">128 vCPU · 512 GiB</span>
              </div>
              <span class="sb-meta">
                {{
                  isZh
                    ? `99/99 通过 · 几何平均 ${fmt2(d128Tpcds.geomean_s)} s · 热缓存 ${fmt1(d128TpcdsHot.total_wall_s)} s`
                    : `99/99 parity · ${fmt2(d128Tpcds.geomean_s)} s geomean · Hot-Cache ${fmt1(d128TpcdsHot.total_wall_s)} s`
                }}
              </span>
            </div>
            <div class="sb-track">
              <div class="sb-fill is-goose" :style="{ width: pct(d128Tpcds.total_wall_s, d64MaxS) }" />
            </div>
            <div class="sb-metric">
              <strong class="sb-val is-primary">{{ fmt1(d128Tpcds.total_wall_s) }} s</strong>
              <span class="sb-badge">{{ fmt2(pub.scaling_highlights.tpcds_p3_parquet_wall_speedup) }}×</span>
            </div>
          </div>

          <div class="sb-row is-peer">
            <div class="sb-label">
              <div class="sb-label-top">
                <span class="sb-name">D-64 (4× m8gd.4xl)</span>
                <span class="sb-ver">64 vCPU · 256 GiB</span>
              </div>
              <span class="sb-meta">
                {{
                  isZh
                    ? `99/99 通过 · 几何平均 ${fmt2(d64Tpcds.geomean_s)} s · 同预算基线`
                    : `99/99 parity · ${fmt2(d64Tpcds.geomean_s)} s geomean · 64c baseline`
                }}
              </span>
            </div>
            <div class="sb-track">
              <div class="sb-fill is-peer" :style="{ width: pct(d64Tpcds.total_wall_s, d64MaxS) }" />
            </div>
            <div class="sb-metric">
              <span class="sb-val is-peer">{{ fmt1(d64Tpcds.total_wall_s) }} s</span>
              <span class="sb-badge is-muted">1.00×</span>
            </div>
          </div>

          <div class="sb-group-kicker sb-group-sep">
            {{ isZh ? 'TPC-H SF1000 (22 题 · 冷 S3 PARQUET 与 .GOOSE V3)' : 'TPC-H SF1000 (22Q · COLD S3 PARQUET & .GOOSE V3)' }}
          </div>

          <div class="sb-row">
            <div class="sb-label">
              <div class="sb-label-top">
                <strong class="sb-name">D-128 (.goose v3)</strong>
                <span class="sb-ver">128 vCPU</span>
              </div>
              <span class="sb-meta">
                {{
                  isZh
                    ? `22/22 通过 · 几何平均 ${fmt2(d128TpchGs.geomean_s)} s · 0.0 GiB 零落盘`
                    : `22/22 parity · ${fmt2(d128TpchGs.geomean_s)} s geomean · 0.0 GiB spill`
                }}
              </span>
            </div>
            <div class="sb-track">
              <div class="sb-fill is-goose" :style="{ width: pct(d128TpchGs.total_wall_s, d64MaxS) }" />
            </div>
            <div class="sb-metric">
              <strong class="sb-val is-primary">{{ fmt1(d128TpchGs.total_wall_s) }} s</strong>
              <span class="sb-badge">{{ fmt2(d64TpchPq.total_wall_s / d128TpchGs.total_wall_s) }}×</span>
            </div>
          </div>

          <div class="sb-row">
            <div class="sb-label">
              <div class="sb-label-top">
                <strong class="sb-name">D-128 (Parquet)</strong>
                <span class="sb-ver">128 vCPU</span>
              </div>
              <span class="sb-meta">
                {{
                  isZh
                    ? `22/22 通过 · 几何平均 ${fmt2(d128TpchPq.geomean_s)} s · 落盘 -${d128TpchSpillDropPct}% (${fmt2(d128TpchPq.total_spill_gib)} GiB)`
                    : `22/22 parity · ${fmt2(d128TpchPq.geomean_s)} s geomean · -${d128TpchSpillDropPct}% spill (${fmt2(d128TpchPq.total_spill_gib)} GiB)`
                }}
              </span>
            </div>
            <div class="sb-track">
              <div class="sb-fill is-teal" :style="{ width: pct(d128TpchPq.total_wall_s, d64MaxS) }" />
            </div>
            <div class="sb-metric">
              <strong class="sb-val is-secondary">{{ fmt1(d128TpchPq.total_wall_s) }} s</strong>
              <span class="sb-badge is-teal">{{ fmt2(pub.scaling_highlights.tpch_p3_parquet_wall_speedup) }}×</span>
            </div>
          </div>

          <div class="sb-row is-peer">
            <div class="sb-label">
              <div class="sb-label-top">
                <span class="sb-name">D-64 (Parquet)</span>
                <span class="sb-ver">64 vCPU</span>
              </div>
              <span class="sb-meta">
                {{
                  isZh
                    ? `22/22 通过 · 几何平均 ${fmt2(d64TpchPq.geomean_s)} s · 64 核冷 S3 基线`
                    : `22/22 parity · ${fmt2(d64TpchPq.geomean_s)} s geomean · 64c Cold S3 baseline`
                }}
              </span>
            </div>
            <div class="sb-track">
              <div class="sb-fill is-peer" :style="{ width: pct(d64TpchPq.total_wall_s, d64MaxS) }" />
            </div>
            <div class="sb-metric">
              <span class="sb-val is-peer">{{ fmt1(d64TpchPq.total_wall_s) }} s</span>
              <span class="sb-badge is-muted">1.00×</span>
            </div>
          </div>
        </div>

        <div v-else class="sb-grid">
          <div class="sb-row">
            <div class="sb-label">
              <div class="sb-label-top">
                <strong class="sb-name">GooseDB 20× (160c · Hot NVMe)</strong>
                <span class="sb-ver">20× m8gd.2xl</span>
              </div>
              <span class="sb-meta">
                {{
                  isZh
                    ? '121/121 全过 · 本地 NVMe 块缓存（--result-cache-bytes 0）'
                    : '121/121 pass · Pass 2 Hot NVMe (--result-cache-bytes 0)'
                }}
              </span>
            </div>
            <div class="sb-track">
              <div class="sb-fill is-goose" :style="{ width: pct(ladderRows.hot20x, ladderRows.base1x) }" />
            </div>
            <div class="sb-metric">
              <strong class="sb-val is-primary">{{ fmt1(ladderRows.hot20x) }} s</strong>
              <span class="sb-badge">{{ fmt1(ladderRows.hotSp) }}×</span>
            </div>
          </div>

          <div
            v-for="r in ladderRows.rows.slice().reverse()"
            :key="r.id"
            class="sb-row"
            :class="{ 'is-peer': r.id === '1× (8c)' }"
          >
            <div class="sb-label">
              <div class="sb-label-top">
                <strong v-if="r.id !== '1× (8c)'" class="sb-name">{{ r.name }}</strong>
                <span v-else class="sb-name">{{ r.name }}</span>
                <span class="sb-ver">{{ r.ver }}</span>
              </div>
              <span class="sb-meta">{{ r.meta }}</span>
            </div>
            <div class="sb-track">
              <div
                class="sb-fill"
                :class="r.isBest ? 'is-teal' : 'is-peer'"
                :style="{ width: pct(r.wallS, ladderRows.base1x) }"
              />
            </div>
            <div class="sb-metric">
              <span class="sb-val" :class="r.isBest ? 'is-secondary' : 'is-peer'">{{ fmt1(r.wallS) }} s</span>
              <span class="sb-badge" :class="r.isBest ? 'is-teal' : 'is-muted'">{{ r.badge }}</span>
            </div>
          </div>
        </div>
      </section>

      <!-- Section 03: Zero Control-Plane Tax & Multi-Tenant Concurrency -->
      <section class="sb-sec" aria-labelledby="scale-s03">
        <div class="sb-sec-head">
          <div class="sb-sec-title-group">
            <div class="sb-title-row">
              <span class="sb-idx">03</span>
              <h2 id="scale-s03" class="sb-h2">
                {{
                  isZh
                    ? '零控制面税与多租户并发稳定性'
                    : 'Zero Control-Plane Tax & Multi-Tenant Concurrency'
                }}
              </h2>
            </div>
            <p class="sb-sub">
              {{
                isZh
                  ? '同机嵌入式 vs Flock HTTP 调度开销 · P5 多租户 1 → 4 → 8 并发零报错'
                  : 'In-process vs. Flock HTTP scheduler tax · P5 1 → 4 → 8 concurrent tenants (0 HTTP 5xx)'
              }}
            </p>
          </div>
        </div>

        <div class="sb-kpi-strip">
          <div class="sb-kpi-cell">
            <span class="sb-kpi-kicker">
              {{ isZh ? 'Flock 控制面税 (S-64)' : 'FLOCK SCHEDULER TAX (S-64)' }}
            </span>
            <strong class="sb-kpi-big">
              {{ flockTaxLabel }}
              <em>{{ isZh ? '近乎零损耗' : 'near-zero' }}</em>
            </strong>
            <span class="sb-kpi-note">
              {{
                isZh
                  ? `1 TB TPC-H：嵌入式 ${fmt2(s64TpchP2.total_wall_s)} s vs Flock HTTP ${fmt2(s64TpchFlock.total_wall_s)} s`
                  : `1 TB TPC-H: ${fmt2(s64TpchP2.total_wall_s)} s embedded vs. ${fmt2(s64TpchFlock.total_wall_s)} s via Flock HTTP`
              }}
            </span>
          </div>

          <div class="sb-kpi-cell">
            <span class="sb-kpi-kicker">
              {{ isZh ? '单机并发服务 (S-64 · C=8)' : 'SINGLE-NODE SERVE (S-64 · C=8)' }}
            </span>
            <strong class="sb-kpi-big">
              {{ fmt2(s64P5C8.qps) }} QPS
              <em>{{ s64P5C8.http_5xx }} 5xx</em>
            </strong>
            <span class="sb-kpi-note">
              {{
                isZh
                  ? `ClickBench goose serve · ${fmt1(s64P5C8.duration_s)} s 完成 ${s64P5C8.completed} 题 · p50 ${fmt2(s64P5C8.p50_s)} s`
                  : `ClickBench goose serve · ${s64P5C8.completed} queries in ${fmt1(s64P5C8.duration_s)} s · p50 ${fmt2(s64P5C8.p50_s)} s`
              }}
            </span>
          </div>

          <div class="sb-kpi-cell">
            <span class="sb-kpi-kicker">
              {{ isZh ? '8 节点多租户 (D-128 · C=4/8)' : '8-WORKER FLOCK (D-128 · C=4/8)' }}
            </span>
            <strong class="sb-kpi-big">
              {{ d128P5GainLabel }}
              <em>{{ d128P5C4.qps.toFixed(3) }} QPS</em>
            </strong>
            <span class="sb-kpi-note">
              {{
                isZh
                  ? '1 TB TPC-H 并发吞吐提升（c=1→4）· 8 并发零断连零错误'
                  : '1 TB TPC-H cluster QPS gain (c=1→4) · 0 disconnects at c=8'
              }}
            </span>
          </div>
        </div>

        <!-- Collapsed Full Scaling & Concurrency Tables -->
        <div class="sb-details-stack">
          <details class="sb-details">
            <summary class="sb-summary">
              <span class="sb-plus" aria-hidden="true" />
              <span>
                {{
                  isZh
                    ? '展开完整扩展阶梯与 P5 多租户并发数据表（m8gd.2xl · m8g.8xl 480c · P5）'
                    : 'Full scaling ladders & P5 multi-tenant concurrency tables (m8gd.2xl · m8g.8xl 480c · P5)'
                }}
              </span>
            </summary>

            <div class="sb-drawer">
              <div class="sb-group-kicker">
                {{
                  isZh
                    ? '轨道 1：m8gd.2xlarge（8 核 / 32 GiB / 本地 NVMe）1× → 20× 扩展阶梯'
                    : 'TRACK 1: M8GD.2XLARGE (8C / 32 GIB / LOCAL NVME) 1× → 20× LADDER'
                }}
              </div>
              <div class="sb-table-wrap">
                <table class="sb-table">
                  <thead>
                    <tr>
                      <th>{{ isZh ? '规模' : 'TIER' }}</th>
                      <th>{{ isZh ? '引擎' : 'ENGINE' }}</th>
                      <th class="is-right">vCPU / RAM</th>
                      <th class="is-right">TPC-H (22Q)</th>
                      <th class="is-right">TPC-DS (99Q)</th>
                      <th>{{ isZh ? '备注' : 'NOTES' }}</th>
                    </tr>
                  </thead>
                  <tbody>
                    <tr v-for="r in TRACK1_M8GD2XL_SCALING" :key="`${r.tier}-${r.engine}`">
                      <td class="is-strong">{{ r.tier }}</td>
                      <td>{{ r.engine }}</td>
                      <td class="is-right is-muted">{{ r.workerVcpus }}c / {{ r.workerRamGib }} GiB</td>
                      <td class="is-right is-strong">{{ fmt1(r.tpchPqWallS) }} s ({{ r.tpchDone }})</td>
                      <td class="is-right is-strong">{{ fmt1(r.tpcdsPqWallS) }} s ({{ r.tpcdsDone }})</td>
                      <td class="is-muted">{{ isZh ? r.noteZh : r.noteEn }}</td>
                    </tr>
                  </tbody>
                </table>
              </div>

              <div class="sb-group-kicker" style="margin-top: 16px">
                {{
                  isZh
                    ? '轨道 2：m8g.8xlarge（无本地 NVMe，cache=0）32 → 480 核纯冷 S3 阶梯'
                    : 'TRACK 2: M8G.8XLARGE (NO NVME, CACHE=0) 32 → 480 VCPU PURE COLD-S3 LADDER'
                }}
              </div>
              <div class="sb-table-wrap">
                <table class="sb-table">
                  <thead>
                    <tr>
                      <th>{{ isZh ? '规模' : 'TIER' }}</th>
                      <th>{{ isZh ? '引擎' : 'ENGINE' }}</th>
                      <th class="is-right">vCPU / RAM</th>
                      <th class="is-right">TPC-H (22Q)</th>
                      <th class="is-right">TPC-DS (99Q)</th>
                      <th>{{ isZh ? '备注' : 'NOTES' }}</th>
                    </tr>
                  </thead>
                  <tbody>
                    <tr v-for="r in TRACK2_M8G8XL_SCALING" :key="`${r.tier}-${r.engine}`">
                      <td class="is-strong">{{ r.tier }}</td>
                      <td>{{ r.engine }}</td>
                      <td class="is-right is-muted">{{ r.workerVcpus }}c / {{ r.workerRamGib }} GiB</td>
                      <td class="is-right is-strong">{{ fmt1(r.tpchPqWallS) }} s ({{ r.tpchDone }})</td>
                      <td class="is-right is-strong">{{ fmt1(r.tpcdsPqWallS) }} s ({{ r.tpcdsDone }})</td>
                      <td class="is-muted">{{ isZh ? r.noteZh : r.noteEn }}</td>
                    </tr>
                  </tbody>
                </table>
              </div>

              <div class="sb-group-kicker" style="margin-top: 16px">
                {{ isZh ? 'P5 多租户并发压测（1 → 4 → 8 并发）' : 'P5 MULTI-TENANT CONCURRENCY SWEEP (1 → 4 → 8 TENANTS)' }}
              </div>
              <div class="sb-table-wrap">
                <table class="sb-table">
                  <thead>
                    <tr>
                      <th>{{ isZh ? '档位' : 'TIER' }}</th>
                      <th>{{ isZh ? '负载' : 'WORKLOAD' }}</th>
                      <th class="is-right">{{ isZh ? '并发度' : 'CONCURRENCY' }}</th>
                      <th class="is-right">QPS</th>
                      <th class="is-right">P50 / P95 / P99</th>
                      <th class="is-right">{{ isZh ? '完成 / 错误' : 'DONE / ERR' }}</th>
                    </tr>
                  </thead>
                  <tbody>
                    <tr v-for="c in pub.concurrency_p5" :key="`${c.tier}-${c.concurrency}`">
                      <td class="is-strong">{{ c.tier }}</td>
                      <td>{{ c.workload }}</td>
                      <td class="is-right">{{ c.concurrency }}</td>
                      <td class="is-right is-accent">{{ c.qps.toFixed(3) }}</td>
                      <td class="is-right is-muted">
                        {{ c.p50_s.toFixed(2) }} / {{ c.p95_s.toFixed(2) }} / {{ c.p99_s.toFixed(2) }} s
                      </td>
                      <td class="is-right is-strong">{{ c.completed }} / {{ c.errors }}</td>
                    </tr>
                  </tbody>
                </table>
              </div>
            </div>
          </details>

          <details class="sb-details">
            <summary class="sb-summary">
              <span class="sb-plus" aria-hidden="true" />
              <span>
                {{
                  isZh
                    ? '展开 121 题逐条分布式耗时：GooseDB vs. Amazon Athena (120 DPU & Trino)'
                    : 'Per-query 121-row timings: GooseDB vs. Amazon Athena (120 DPU & Trino)'
                }}
              </span>
            </summary>

            <div class="sb-drawer">
              <div class="sb-drawer-bar">
                <span class="sb-meta">
                  {{
                    isZh
                      ? `提交 ${SCALEOUT_COMMIT} · AWS us-east-1 · 1 TB (SF1000) S3 Standard`
                      : `Commit ${SCALEOUT_COMMIT} · AWS us-east-1 · 1 TB (SF1000) S3 Standard`
                  }}
                </span>
                <input
                  v-model="athenaSearch"
                  type="search"
                  class="sb-search"
                  :placeholder="isZh ? '搜索 Q17 / DS78…' : 'Search Q17 / DS78…'"
                  :aria-label="isZh ? '搜索查询编号' : 'Search query ID'"
                />
              </div>

              <div class="sb-table-wrap is-capped">
                <table class="sb-table">
                  <thead>
                    <tr>
                      <th>{{ isZh ? '查询' : 'QUERY' }}</th>
                      <th class="is-right">{{ isZh ? '热 NVMe 160c' : 'HOT NVME 160C' }}</th>
                      <th class="is-right">{{ isZh ? '冷填充 160c' : 'COLD FILL 160C' }}</th>
                      <th class="is-right">{{ isZh ? '纯冷 S3 480c' : 'COLD S3 480C' }}</th>
                      <th class="is-right">ATHENA 120 DPU</th>
                      <th class="is-right">ATHENA TRINO</th>
                    </tr>
                  </thead>
                  <tbody>
                    <tr v-for="q in filteredAthenaQueries" :key="q.id">
                      <td class="is-strong">{{ q.id }}</td>
                      <td class="is-right is-strong">
                        {{ q.hot160Pq.toFixed(2) }} s
                        <span v-if="q.hot160Gs != null" class="is-muted">({{ q.hot160Gs.toFixed(2) }} gs)</span>
                      </td>
                      <td class="is-right">{{ q.coldFill160Pq.toFixed(2) }} s</td>
                      <td class="is-right">{{ q.cold480Pq.toFixed(2) }} s</td>
                      <td class="is-right is-muted">{{ q.athenaDuck.toFixed(2) }} s</td>
                      <td class="is-right is-muted">{{ q.athenaTrino.toFixed(2) }} s</td>
                    </tr>
                  </tbody>
                </table>
              </div>

              <div class="sb-drawer-foot">
                <span>
                  {{
                    isZh
                      ? '全部 121 题输出均经行级校验和验证；Track 1 关闭结果缓存 (--result-cache-bytes 0)，Track 2 关闭全部本地块缓存 (--cache-disk 0 --cache-memory 0)。'
                      : '100% checksum-verified across all 121 queries; Track 1 disables result cache (--result-cache-bytes 0), Track 2 disables all block caches (--cache-disk 0 --cache-memory 0).'
                  }}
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
