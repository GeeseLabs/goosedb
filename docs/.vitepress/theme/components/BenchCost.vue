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
} from '../scaleoutData'
import '../swissBench.css'
import BenchSubnav from './BenchSubnav.vue'

const props = withDefaults(defineProps<{ lang?: 'en' | 'zh' }>(), { lang: 'en' })
const isZh = computed(() => props.lang === 'zh')
const pub = publicBenchmarks

const fmt1 = (n: number) => (Math.round((n + Number.EPSILON) * 10) / 10).toFixed(1)
const fmt2 = (n: number) => (Math.round((n + Number.EPSILON) * 100) / 100).toFixed(2)
const pct = (v: number, max: number) => (max <= 0 || v <= 0 ? '0%' : `${((v / max) * 100).toFixed(2)}%`)

/* Section 01: 1 TB Distributed Cloud Bill — GooseDB vs. Amazon Athena */
type CostSuite = 'all' | 'tpcds' | 'tpch'
const costSuite = ref<CostSuite>('all')

const tpchHotPq = TRACK1_HOT_NVME_SUITES.find((s) => s.id === 'tpch-pq')!
const tpchHotGs = TRACK1_HOT_NVME_SUITES.find((s) => s.id === 'tpch-gs')!
const tpcdsHotPq = TRACK1_HOT_NVME_SUITES.find((s) => s.id === 'tpcds-pq')!

interface CostBarRow {
  id: string
  name: string
  ver: string
  meta: string
  usd: number
  badge: string
  fillClass: 'is-goose' | 'is-teal' | 'is-peer' | 'is-peer-strong'
  valClass: 'is-primary' | 'is-secondary' | 'is-peer'
  badgeClass?: string
  isPeer?: boolean
}

const athenaCostRows = computed<CostBarRow[]>(() => {
  if (costSuite.value === 'tpch') {
    const trinoUsd = ATHENA_TRINO.tpchCostUsd
    const duckUsd = ATHENA_120DPU.tpchCostUsd
    return [
      {
        id: 'hot-gs',
        name: isZh.value ? 'GooseDB 热 NVMe (.goose)' : 'GooseDB Hot NVMe (.goose)',
        ver: '20× m8gd.2xl + coord',
        meta: isZh.value
          ? `${fmt1(tpchHotGs.hotWallS)} s × $9.4566/hr · 较 Trino 省 ${fmt1(trinoUsd / tpchHotGs.hotCostUsd)}×`
          : `${fmt1(tpchHotGs.hotWallS)} s × $9.4566/hr · ${fmt1(trinoUsd / tpchHotGs.hotCostUsd)}× cheaper vs Trino`,
        usd: tpchHotGs.hotCostUsd,
        badge: `${fmt1(duckUsd / tpchHotGs.hotCostUsd)}×`,
        fillClass: 'is-goose',
        valClass: 'is-primary',
      },
      {
        id: 'hot-pq',
        name: isZh.value ? 'GooseDB 热 NVMe (Parquet)' : 'GooseDB Hot NVMe (Parquet)',
        ver: '20× m8gd.2xl + coord',
        meta: isZh.value
          ? `${fmt1(tpchHotPq.hotWallS)} s × $9.4566/hr（首轮冷填充 $${fmt2(tpchHotPq.coldFillCostUsd)}）`
          : `${fmt1(tpchHotPq.hotWallS)} s × $9.4566/hr (Pass 1 Cold Fill $${fmt2(tpchHotPq.coldFillCostUsd)})`,
        usd: tpchHotPq.hotCostUsd,
        badge: `${fmt1(duckUsd / tpchHotPq.hotCostUsd)}×`,
        fillClass: 'is-goose',
        valClass: 'is-secondary',
      },
      {
        id: 'cold-480',
        name: isZh.value ? 'GooseDB 纯冷 S3 (480c, cache=0)' : 'GooseDB Pure Cold S3 (480c, cache=0)',
        ver: '15× m8g.8xl + coord',
        meta: isZh.value
          ? `${fmt1(TRACK2_COLD480_SUMMARY.tpchWallS)} s × $22.2720/hr（.goose $${fmt2(TRACK2_COLD480_SUMMARY.tpchGsCostUsd)}）`
          : `${fmt1(TRACK2_COLD480_SUMMARY.tpchWallS)} s × $22.2720/hr (.goose $${fmt2(TRACK2_COLD480_SUMMARY.tpchGsCostUsd)})`,
        usd: TRACK2_COLD480_SUMMARY.tpchCostUsd,
        badge: `${fmt1(duckUsd / TRACK2_COLD480_SUMMARY.tpchCostUsd)}×`,
        fillClass: 'is-teal',
        valClass: 'is-secondary',
        badgeClass: 'is-teal',
      },
      {
        id: 'athena-duck',
        name: 'Amazon Athena (DuckDB Scales)',
        ver: '120 DPU · $0.35/DPU-hr',
        meta: `${ATHENA_120DPU.tpchDpuHours} DPU-h × $0.35 · ${fmt1(ATHENA_120DPU.tpchWallS)} s`,
        usd: duckUsd,
        badge: '1.0×',
        fillClass: 'is-peer-strong',
        valClass: 'is-peer',
        badgeClass: 'is-muted',
        isPeer: true,
      },
      {
        id: 'athena-trino',
        name: 'Amazon Athena Engine v3 (Trino)',
        ver: '$5.00 / TB scanned',
        meta: isZh.value
          ? `扫描 ${fmt1(ATHENA_TRINO.tpchScannedGib)} GiB × $5/TB · ${fmt1(ATHENA_TRINO.tpchWallS)} s`
          : `${fmt1(ATHENA_TRINO.tpchScannedGib)} GiB scanned × $5/TB · ${fmt1(ATHENA_TRINO.tpchWallS)} s`,
        usd: trinoUsd,
        badge: '',
        fillClass: 'is-peer',
        valClass: 'is-peer',
        isPeer: true,
      },
    ]
  }

  if (costSuite.value === 'tpcds') {
    const trinoUsd = ATHENA_TRINO.tpcdsCostUsd
    const duckUsd = ATHENA_120DPU.tpcdsCostUsd
    return [
      {
        id: 'hot-pq',
        name: isZh.value ? 'GooseDB 热 NVMe (Parquet)' : 'GooseDB Hot NVMe (Parquet)',
        ver: '20× m8gd.2xl + coord',
        meta: isZh.value
          ? `${fmt1(tpcdsHotPq.hotWallS)} s × $9.4566/hr · 较 Trino 省 ${fmt1(trinoUsd / tpcdsHotPq.hotCostUsd)}×`
          : `${fmt1(tpcdsHotPq.hotWallS)} s × $9.4566/hr · ${fmt1(trinoUsd / tpcdsHotPq.hotCostUsd)}× cheaper vs Trino`,
        usd: tpcdsHotPq.hotCostUsd,
        badge: `${fmt1(duckUsd / tpcdsHotPq.hotCostUsd)}×`,
        fillClass: 'is-goose',
        valClass: 'is-primary',
      },
      {
        id: 'cold-fill',
        name: isZh.value ? 'GooseDB 首轮冷填充 (Parquet)' : 'GooseDB Pass 1 Cold Fill (Parquet)',
        ver: '20× m8gd.2xl + coord',
        meta: `${fmt1(tpcdsHotPq.coldFillWallS)} s × $9.4566/hr`,
        usd: tpcdsHotPq.coldFillCostUsd,
        badge: `${fmt1(duckUsd / tpcdsHotPq.coldFillCostUsd)}×`,
        fillClass: 'is-goose',
        valClass: 'is-secondary',
      },
      {
        id: 'cold-480',
        name: isZh.value ? 'GooseDB 纯冷 S3 (480c, cache=0)' : 'GooseDB Pure Cold S3 (480c, cache=0)',
        ver: '15× m8g.8xl + coord',
        meta: `${fmt1(TRACK2_COLD480_SUMMARY.tpcdsWallS)} s × $22.2720/hr`,
        usd: TRACK2_COLD480_SUMMARY.tpcdsCostUsd,
        badge: `${fmt1(duckUsd / TRACK2_COLD480_SUMMARY.tpcdsCostUsd)}×`,
        fillClass: 'is-teal',
        valClass: 'is-secondary',
        badgeClass: 'is-teal',
      },
      {
        id: 'athena-duck',
        name: 'Amazon Athena (DuckDB Scales)',
        ver: '120 DPU · $0.35/DPU-hr',
        meta: `${ATHENA_120DPU.tpcdsDpuHours} DPU-h × $0.35 · ${fmt1(ATHENA_120DPU.tpcdsWallS)} s`,
        usd: duckUsd,
        badge: '1.0×',
        fillClass: 'is-peer-strong',
        valClass: 'is-peer',
        badgeClass: 'is-muted',
        isPeer: true,
      },
      {
        id: 'athena-trino',
        name: 'Amazon Athena Engine v3 (Trino)',
        ver: '$5.00 / TB scanned',
        meta: isZh.value
          ? `扫描 ${fmt1(ATHENA_TRINO.tpcdsScannedGib)} GiB × $5/TB · ${fmt1(ATHENA_TRINO.tpcdsWallS)} s`
          : `${fmt1(ATHENA_TRINO.tpcdsScannedGib)} GiB scanned × $5/TB · ${fmt1(ATHENA_TRINO.tpcdsWallS)} s`,
        usd: trinoUsd,
        badge: '',
        fillClass: 'is-peer',
        valClass: 'is-peer',
        isPeer: true,
      },
    ]
  }

  const trinoUsd = ATHENA_TRINO.total121CostUsd
  const duckUsd = ATHENA_120DPU.total121CostUsd
  return [
    {
      id: 'hot-mix',
      name: isZh.value ? 'GooseDB 热 NVMe + .goose' : 'GooseDB Hot NVMe + .goose',
      ver: '20× m8gd.2xl + coord',
      meta: isZh.value
        ? `373.1 s × $9.4566/hr · 较 Trino 省 ${fmt1(trinoUsd / TRACK1_HOT_NVME_CLUSTER.hot121MixCostUsd)}×`
        : `373.1 s × $9.4566/hr · ${fmt1(trinoUsd / TRACK1_HOT_NVME_CLUSTER.hot121MixCostUsd)}× cheaper vs Trino`,
      usd: TRACK1_HOT_NVME_CLUSTER.hot121MixCostUsd,
      badge: `${fmt1(duckUsd / TRACK1_HOT_NVME_CLUSTER.hot121MixCostUsd)}×`,
      fillClass: 'is-goose',
      valClass: 'is-primary',
    },
    {
      id: 'hot-pq',
      name: isZh.value ? 'GooseDB 热 NVMe (全 Parquet)' : 'GooseDB Hot NVMe (All Parquet)',
      ver: '20× m8gd.2xl + coord',
      meta: isZh.value
        ? `413.9 s × $9.4566/hr（首轮冷填充 $${fmt2(TRACK1_HOT_NVME_CLUSTER.coldFill121PqCostUsd)}）`
        : `413.9 s × $9.4566/hr (Pass 1 Cold Fill $${fmt2(TRACK1_HOT_NVME_CLUSTER.coldFill121PqCostUsd)})`,
      usd: TRACK1_HOT_NVME_CLUSTER.hot121PqCostUsd,
      badge: `${fmt1(duckUsd / TRACK1_HOT_NVME_CLUSTER.hot121PqCostUsd)}×`,
      fillClass: 'is-goose',
      valClass: 'is-secondary',
    },
    {
      id: 'cold-480',
      name: isZh.value ? 'GooseDB 纯冷 S3 (480c, cache=0)' : 'GooseDB Pure Cold S3 (480c, cache=0)',
      ver: '15× m8g.8xl + coord',
      meta: isZh.value
        ? `490.3 s × $22.2720/hr · 1:1 同核无 NVMe（.goose 组合 $${fmt2(TRACK2_COLD480_SUMMARY.total121MixCostUsd)}）`
        : `490.3 s × $22.2720/hr · 1:1 matched 480c (.goose mix $${fmt2(TRACK2_COLD480_SUMMARY.total121MixCostUsd)})`,
      usd: TRACK2_COLD480_SUMMARY.total121CostUsd,
      badge: `${fmt1(duckUsd / TRACK2_COLD480_SUMMARY.total121CostUsd)}×`,
      fillClass: 'is-teal',
      valClass: 'is-secondary',
      badgeClass: 'is-teal',
    },
    {
      id: 'athena-duck',
      name: 'Amazon Athena (DuckDB Scales)',
      ver: '120 DPU · $0.35/DPU-hr',
      meta: isZh.value
        ? `${ATHENA_120DPU.total121DpuHours} DPU-h × $0.35 · 1,340.0 s · 对比基线 (1.0×)`
        : `${ATHENA_120DPU.total121DpuHours} DPU-h × $0.35 · 1,340.0 s · baseline (1.0×)`,
      usd: duckUsd,
      badge: '1.0×',
      fillClass: 'is-peer-strong',
      valClass: 'is-peer',
      badgeClass: 'is-muted',
      isPeer: true,
    },
    {
      id: 'athena-trino',
      name: 'Amazon Athena Engine v3 (Trino)',
      ver: '$5.00 / TB scanned',
      meta: isZh.value
        ? `扫描 ${fmt1(ATHENA_TRINO.total121ScannedGib)} GiB × $5/TB · 2,124.6 s`
        : `${fmt1(ATHENA_TRINO.total121ScannedGib)} GiB scanned × $5/TB · 2,124.6 s`,
      usd: trinoUsd,
      badge: '',
      fillClass: 'is-peer',
      valClass: 'is-peer',
      isPeer: true,
    },
  ]
})

const athenaMaxUsd = computed(() => Math.max(...athenaCostRows.value.map((r) => r.usd), 0.01))

/* Section 02: Single-Node EC2 Bill — GooseDB vs DuckDB 2.0.1 */
const findSingle = (tier: 'S-64' | 'S-32', suite: string, profile: string, engine: string) =>
  pub.single_node[tier].find((r) => r.suite === suite && r.profile === profile && r.engine === engine)!
const findDist = (tier: 'D-64' | 'D-128', suite: string, profile: string, fmt: string) =>
  pub.distributed.find((r) => r.tier === tier && r.suite === suite && r.profile === profile && r.format === fmt)!

const s64TpchG = findSingle('S-64', 'TPC-H SF1000 22Q', 'P1', 'goose')
const s64TpchD = findSingle('S-64', 'TPC-H SF1000 22Q', 'P1', 'duckdb')
const s64TpcdsG = findSingle('S-64', 'TPC-DS SF1000 99Q', 'P1', 'goose')
const s64TpcdsD = findSingle('S-64', 'TPC-DS SF1000 99Q', 'P1', 'duckdb')
const s64AllGooseS = s64TpchG.total_wall_s + s64TpcdsG.total_wall_s
const s64AllDuckS = s64TpchD.total_wall_s + s64TpcdsD.total_wall_s
const s64AllGooseUsd = s64TpchG.cost_usd + s64TpcdsG.cost_usd
const s64AllDuckUsd = s64TpchD.cost_usd + s64TpcdsD.cost_usd
const s64AllCostRatio = s64AllDuckUsd / Math.max(0.0001, s64AllGooseUsd)

const s32TpcdsG = findSingle('S-32', 'TPC-DS SF1000 99Q', 'P1', 'goose')
const s32TpcdsD = findSingle('S-32', 'TPC-DS SF1000 99Q', 'P1', 'duckdb')
const ec2MaxUsd = Math.max(s64AllGooseUsd, s64AllDuckUsd, s32TpcdsG.cost_usd, s32TpcdsD.cost_usd)

const d64TpchPq = findDist('D-64', 'TPC-H SF1000 22Q', 'P3', 'Parquet')
const d128TpchPq = findDist('D-128', 'TPC-H SF1000 22Q', 'P3', 'Parquet')
const d128TpchGs = findDist('D-128', 'TPC-H SF1000 22Q', 'P3', '.goose v3')
const d64TpcdsPq = findDist('D-64', 'TPC-DS SF1000 99Q', 'P3', 'Parquet')
const d128TpcdsPq = findDist('D-128', 'TPC-DS SF1000 99Q', 'P3', 'Parquet')
const distP3Costs = [d64TpchPq.cost_usd, d128TpchPq.cost_usd, d64TpcdsPq.cost_usd, d128TpcdsPq.cost_usd]
const distP3MinUsd = Math.min(...distP3Costs)
const distP3MaxUsd = Math.max(...distP3Costs)

/* Section 03 & Collapsed Ledger */
const goose1x = TRACK1_M8GD2XL_SCALING.find((r) => r.engine === 'GooseDB' && r.nodes === 1)!
const goose1xTotalUsd = goose1x.tpchPqCostUsd + goose1x.tpcdsPqCostUsd
</script>

<template>
  <div class="sb-page">
    <div class="sb-wrap">
      <BenchSubnav
        active="cost"
        :lang="lang"
        :title="isZh ? '云成本对比' : 'Cloud Cost'"
        :spec="
          isZh
            ? 'AWS us-east-1 公开按需单价（含 Coordinator，零 Spot 折扣）对比 Amazon Athena ($5/TB 扫描 & $0.35/DPU-hr)'
            : 'AWS us-east-1 On-Demand (incl. Coordinator, zero Spot discounts) vs. Amazon Athena ($5/TB & $0.35/DPU-hr)'
        "
      />

      <!-- Section 01: 1 TB Cloud Bill — GooseDB vs. Amazon Athena -->
      <section class="sb-sec" aria-labelledby="cost-s01">
        <div class="sb-sec-head">
          <div class="sb-sec-title-group">
            <div class="sb-title-row">
              <span class="sb-idx">01</span>
              <h2 id="cost-s01" class="sb-h2">
                {{
                  isZh
                    ? '1 TB S3 账单：$0.98–$1.09 跑完 121 题，比 Athena 省 9.4×–13.5×'
                    : '1 TB S3 Bill: $0.98–$1.09 vs. $10.23–$13.26 on Amazon Athena'
                }}
              </h2>
            </div>
            <p class="sb-sub">
              {{
                isZh
                  ? `提交 ${SCALEOUT_COMMIT} · 含 Coordinator 节点按需账单 vs Athena 120 DPU / Trino 无服务器账单（越低越省）`
                  : `Commit ${SCALEOUT_COMMIT} · On-Demand EC2 incl. Coordinator vs. Serverless Athena (lower is cheaper)`
              }}
            </p>
          </div>

          <div class="sb-pills" role="tablist" :aria-label="isZh ? '查询套件' : 'Suite'">
            <button
              type="button"
              role="tab"
              class="sb-pill"
              :class="{ active: costSuite === 'all' }"
              :aria-selected="costSuite === 'all'"
              @click="costSuite = 'all'"
            >
              {{ isZh ? '全部 121 题' : 'All 121Q' }}
            </button>
            <button
              type="button"
              role="tab"
              class="sb-pill"
              :class="{ active: costSuite === 'tpcds' }"
              :aria-selected="costSuite === 'tpcds'"
              @click="costSuite = 'tpcds'"
            >
              {{ isZh ? 'TPC-DS (99 题)' : 'TPC-DS (99Q)' }}
            </button>
            <button
              type="button"
              role="tab"
              class="sb-pill"
              :class="{ active: costSuite === 'tpch' }"
              :aria-selected="costSuite === 'tpch'"
              @click="costSuite = 'tpch'"
            >
              {{ isZh ? 'TPC-H (22 题)' : 'TPC-H (22Q)' }}
            </button>
          </div>
        </div>

        <div class="sb-grid">
          <div
            v-for="row in athenaCostRows"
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
                :style="{ width: pct(row.usd, athenaMaxUsd) }"
              />
            </div>
            <div class="sb-metric">
              <span class="sb-val" :class="row.valClass">${{ fmt2(row.usd) }}</span>
              <span v-if="row.badge" class="sb-badge" :class="row.badgeClass">{{ row.badge }}</span>
              <span v-else class="sb-badge-empty" aria-hidden="true" />
            </div>
          </div>
        </div>
      </section>

      <!-- Section 02: Single-Node EC2 Bill — GooseDB vs. DuckDB 2.0.1 -->
      <section class="sb-sec" aria-labelledby="cost-s02">
        <div class="sb-sec-head">
          <div class="sb-sec-title-group">
            <div class="sb-title-row">
              <span class="sb-idx">02</span>
              <h2 id="cost-s02" class="sb-h2">
                {{
                  isZh
                    ? `单机 1 TB EC2 账单：同机型比 DuckDB ${pub.duckdb_version} 成本低 ${fmt1(s64AllCostRatio)}×（$${fmt2(s64AllGooseUsd)} vs $${fmt2(s64AllDuckUsd)}）`
                    : `Single-Node 1 TB EC2 Bill: ${fmt1(s64AllCostRatio)}× lower than DuckDB ${pub.duckdb_version} ($${fmt2(s64AllGooseUsd)} vs $${fmt2(s64AllDuckUsd)})`
                }}
              </h2>
            </div>
            <p class="sb-sub">
              {{
                isZh
                  ? 'm8gd.16xlarge ($3.6902/hr) 与 m8gd.8xlarge ($1.8451/hr) · 冷读 Parquet 实测折算'
                  : 'm8gd.16xlarge ($3.6902/hr) & m8gd.8xlarge ($1.8451/hr) · cold Parquet On-Demand cost'
              }}
            </p>
          </div>
        </div>

        <div class="sb-grid">
          <div class="sb-group-kicker">
            {{
              isZh
                ? '全量 121 题（TPC-H + TPC-DS）· M8GD.16XLARGE (64C / 256 GIB)'
                : 'ALL 121 QUERIES (TPC-H + TPC-DS) · M8GD.16XLARGE (64C / 256 GIB)'
            }}
          </div>

          <div class="sb-row">
            <div class="sb-label">
              <div class="sb-label-top">
                <strong class="sb-name">GooseDB</strong>
                <span class="sb-ver">{{ pub.goose_revision }}</span>
              </div>
              <span class="sb-meta">
                {{
                  isZh
                    ? `${fmt1(s64AllGooseS)} s × $3.6902/hr（TPC-H $${fmt2(s64TpchG.cost_usd)} + TPC-DS $${fmt2(s64TpcdsG.cost_usd)}）`
                    : `${fmt1(s64AllGooseS)} s × $3.6902/hr (TPC-H $${fmt2(s64TpchG.cost_usd)} + TPC-DS $${fmt2(s64TpcdsG.cost_usd)})`
                }}
              </span>
            </div>
            <div class="sb-track">
              <div
                class="sb-fill is-goose"
                :style="{ width: pct(s64AllGooseUsd, ec2MaxUsd) }"
              />
            </div>
            <div class="sb-metric">
              <strong class="sb-val is-primary">${{ fmt2(s64AllGooseUsd) }}</strong>
              <span class="sb-badge">{{ fmt2(s64AllCostRatio) }}×</span>
            </div>
          </div>

          <div class="sb-row is-peer">
            <div class="sb-label">
              <div class="sb-label-top">
                <span class="sb-name">DuckDB</span>
                <span class="sb-ver">{{ pub.duckdb_version }}</span>
              </div>
              <span class="sb-meta">
                {{
                  isZh
                    ? `${fmt1(s64AllDuckS)} s × $3.6902/hr（TPC-H $${fmt2(s64TpchD.cost_usd)} + TPC-DS $${fmt2(s64TpcdsD.cost_usd)}）`
                    : `${fmt1(s64AllDuckS)} s × $3.6902/hr (TPC-H $${fmt2(s64TpchD.cost_usd)} + TPC-DS $${fmt2(s64TpcdsD.cost_usd)})`
                }}
              </span>
            </div>
            <div class="sb-track">
              <div
                class="sb-fill is-peer"
                :style="{ width: pct(s64AllDuckUsd, ec2MaxUsd) }"
              />
            </div>
            <div class="sb-metric">
              <span class="sb-val is-peer">${{ fmt2(s64AllDuckUsd) }}</span>
              <span class="sb-badge-empty" aria-hidden="true" />
            </div>
          </div>

          <div class="sb-group-kicker sb-group-sep">
            {{
              isZh
                ? '128 GIB 紧内存 TPC-DS 99 题 · M8GD.8XLARGE (32C / 128 GIB)'
                : 'TIGHT-RAM TPC-DS 99Q · M8GD.8XLARGE (32C / 128 GIB)'
            }}
          </div>

          <div class="sb-row">
            <div class="sb-label">
              <div class="sb-label-top">
                <strong class="sb-name">GooseDB</strong>
                <span class="sb-tag-ok">99/99 · 0 OOM</span>
              </div>
              <span class="sb-meta">{{ fmt1(s32TpcdsG.total_wall_s) }} s × $1.8451/hr</span>
            </div>
            <div class="sb-track">
              <div class="sb-fill is-goose" :style="{ width: pct(s32TpcdsG.cost_usd, ec2MaxUsd) }" />
            </div>
            <div class="sb-metric">
              <strong class="sb-val is-primary">${{ fmt2(s32TpcdsG.cost_usd) }}</strong>
              <span class="sb-badge">{{ fmt2(s32TpcdsG.wall_speedup_vs_duck ?? 1) }}×</span>
            </div>
          </div>

          <div class="sb-row is-peer">
            <div class="sb-label">
              <div class="sb-label-top">
                <span class="sb-name">DuckDB {{ pub.duckdb_version }}</span>
                <span class="sb-tag-oom">98/99 · DS78 OOM</span>
              </div>
              <span class="sb-meta">{{ fmt1(s32TpcdsD.total_wall_s) }} s × $1.8451/hr</span>
            </div>
            <div class="sb-track">
              <div class="sb-fill is-peer" :style="{ width: pct(s32TpcdsD.cost_usd, ec2MaxUsd) }" />
            </div>
            <div class="sb-metric">
              <span class="sb-val is-peer">${{ fmt2(s32TpcdsD.cost_usd) }}</span>
              <span class="sb-badge-empty" aria-hidden="true" />
            </div>
          </div>
        </div>
      </section>

      <!-- Section 03: Flat Cost Scaling & S3 Ingress Drop -->
      <section class="sb-sec" aria-labelledby="cost-s03">
        <div class="sb-sec-head">
          <div class="sb-sec-title-group">
            <div class="sb-title-row">
              <span class="sb-idx">03</span>
              <h2 id="cost-s03" class="sb-h2">
                {{
                  isZh
                    ? '扩容 20 倍耗时骤降 18×，总算力账单恒定 ~$1'
                    : '20× More Nodes, 18× Faster, Flat ~$1 Compute Bill'
                }}
              </h2>
            </div>
            <p class="sb-sub">
              {{
                isZh
                  ? '近线性扩展下「节点数 × 单价」与「耗时缩短」精准抵消，本地 NVMe 同时削减 78%–92% S3 流量'
                  : 'Near-linear speedup offsets cluster hourly rate while local NVMe cuts S3 network ingress by 78%–92%'
              }}
            </p>
          </div>
        </div>

        <div class="sb-kpi-strip">
          <div class="sb-kpi-cell">
            <span class="sb-kpi-kicker">
              {{ isZh ? '1× → 20× 扩容总账单 (121 题)' : '1× → 20× CLUSTER BILL (121Q)' }}
            </span>
            <strong class="sb-kpi-big">
              ${{ fmt2(goose1xTotalUsd) }} → $1.09
              <em>$0.98 .goose</em>
            </strong>
            <span class="sb-kpi-note">
              {{
                isZh
                  ? '126.6 分钟（8 核）缩短至 6.9 分钟（160 核热 NVMe）'
                  : '126.6 min (8c) down to 6.9 min (160c Hot NVMe)'
              }}
            </span>
          </div>

          <div class="sb-kpi-cell">
            <span class="sb-kpi-kicker">
              {{ isZh ? 'D-64 / D-128 冷 S3 单套成本' : 'D-64 / D-128 COLD S3 FLOCK' }}
            </span>
            <strong class="sb-kpi-big">
              ${{ fmt2(distP3MinUsd) }}–${{ fmt2(distP3MaxUsd) }}
              <em>${{ fmt2(d128TpchGs.cost_usd) }} .goose</em>
            </strong>
            <span class="sb-kpi-note">
              {{
                isZh
                  ? `TPC-H：$${fmt2(d64TpchPq.cost_usd)} (64c) / $${fmt2(d128TpchPq.cost_usd)} (128c) · TPC-DS：$${fmt2(d64TpcdsPq.cost_usd)} / $${fmt2(d128TpcdsPq.cost_usd)}`
                  : `TPC-H: $${fmt2(d64TpchPq.cost_usd)} (64c) / $${fmt2(d128TpchPq.cost_usd)} (128c) · TPC-DS: $${fmt2(d64TpcdsPq.cost_usd)} / $${fmt2(d128TpcdsPq.cost_usd)}`
              }}
            </span>
          </div>

          <div class="sb-kpi-cell">
            <span class="sb-kpi-kicker">
              {{ isZh ? '热 NVMe 节省 S3 入流量' : 'S3 INGRESS SAVED (HOT NVME)' }}
            </span>
            <strong class="sb-kpi-big">
              -78% ~ -92%
              <em>/proc/net/dev</em>
            </strong>
            <span class="sb-kpi-note">
              {{
                isZh
                  ? 'TPC-H .goose 185.8→14.8 GiB · Parquet 186.5→21.2 GiB'
                  : 'TPC-H .goose 185.8→14.8 GiB · Parquet 186.5→21.2 GiB'
              }}
            </span>
          </div>
        </div>

        <p class="sb-footnote">
          {{
            isZh
              ? '计费边界：EC2 账单按公开 us-east-1 按需单价（含 Coordinator）× 实测耗时折算，不含空闲停靠与 Spot 折扣。若每日仅跑零星查询且集群长期空转，零空转费用的无服务器 Athena 依然更划算。'
              : 'Billing boundary: EC2 bills prorate public us-east-1 On-Demand rates (incl. Coordinator) over active wall time, excluding Spot discounts and idle uptime. Sporadic ad-hoc queries with >90% idle cluster hours still favor zero-idle serverless Athena.'
          }}
        </p>

        <!-- Collapsed Pricing Formulas & Complete Cost Ledger -->
        <div class="sb-details-stack">
          <details class="sb-details">
            <summary class="sb-summary">
              <span class="sb-plus" aria-hidden="true" />
              <span>
                {{
                  isZh
                    ? '展开计费公式、EC2 按需小时单价与全档位成本明细表'
                    : 'Pricing formulas, AWS us-east-1 On-Demand hourly rates & full cost ledger'
                }}
              </span>
            </summary>

            <div class="sb-drawer">
              <div class="sb-group-kicker">
                {{ isZh ? '公开单价与计费公式（US-EAST-1 LINUX ON-DEMAND）' : 'PRICING FORMULAS & HOURLY RATES (US-EAST-1 LINUX ON-DEMAND)' }}
              </div>

              <div class="sb-table-wrap">
                <table class="sb-table">
                  <thead>
                    <tr>
                      <th>{{ isZh ? '平台 / 拓扑' : 'PLATFORM / TOPOLOGY' }}</th>
                      <th class="is-right">{{ isZh ? '算力 / 内存' : 'COMPUTE / RAM' }}</th>
                      <th class="is-right">{{ isZh ? '公开单价' : 'PUBLIC RATE' }}</th>
                      <th>{{ isZh ? '计费公式' : 'BILLING FORMULA' }}</th>
                    </tr>
                  </thead>
                  <tbody>
                    <tr>
                      <td class="is-strong">S-64 (1× m8gd.16xlarge)</td>
                      <td class="is-right">64c / 256 GiB</td>
                      <td class="is-right is-strong">$3.6902 / hr</td>
                      <td class="is-muted">rate × wall_s / 3600</td>
                    </tr>
                    <tr>
                      <td class="is-strong">S-32 (1× m8gd.8xlarge)</td>
                      <td class="is-right">32c / 128 GiB</td>
                      <td class="is-right is-strong">$1.8451 / hr</td>
                      <td class="is-muted">rate × wall_s / 3600</td>
                    </tr>
                    <tr>
                      <td class="is-strong">D-64 (4× m8gd.4xl + 1× m8gd.xl)</td>
                      <td class="is-right">64c + 4c / 272 GiB</td>
                      <td class="is-right is-strong">$3.8492 / hr</td>
                      <td class="is-muted">incl. Coordinator × wall_s / 3600</td>
                    </tr>
                    <tr>
                      <td class="is-strong">D-128 (8× m8gd.4xl + 1× m8gd.xl)</td>
                      <td class="is-right">128c + 4c / 528 GiB</td>
                      <td class="is-right is-strong">$7.5396 / hr</td>
                      <td class="is-muted">incl. Coordinator × wall_s / 3600</td>
                    </tr>
                    <tr>
                      <td class="is-strong">Track 1 (20× m8gd.2xl + 1× m8gd.xl)</td>
                      <td class="is-right">160c + 4c / 656 GiB</td>
                      <td class="is-right is-strong">$9.4566 / hr</td>
                      <td class="is-muted">incl. Coordinator × wall_s / 3600</td>
                    </tr>
                    <tr>
                      <td class="is-strong">Track 2 (15× m8g.8xl + 1× m8g.4xl)</td>
                      <td class="is-right">480c + 16c / 1,984 GiB</td>
                      <td class="is-right is-strong">$22.2720 / hr</td>
                      <td class="is-muted">incl. Coordinator × wall_s / 3600</td>
                    </tr>
                    <tr>
                      <td class="is-strong">Amazon Athena (DuckDB Scales)</td>
                      <td class="is-right">120 DPU (480c)</td>
                      <td class="is-right is-strong">$0.35 / DPU-hr</td>
                      <td class="is-muted">29.22 DPU-h × $0.35 = $10.23</td>
                    </tr>
                    <tr>
                      <td class="is-strong">Amazon Athena Engine v3 (Trino)</td>
                      <td class="is-right">Serverless</td>
                      <td class="is-right is-strong">$5.00 / TB</td>
                      <td class="is-muted">(2,714.8 GiB / 1,024) × $5.00 = $13.26</td>
                    </tr>
                  </tbody>
                </table>
              </div>

              <div class="sb-group-kicker" style="margin-top: 16px">
                {{ isZh ? 'D-64 / D-128 分布式单套件账单明细' : 'D-64 / D-128 DISTRIBUTED SUITE COST LEDGER' }}
              </div>
              <div class="sb-table-wrap">
                <table class="sb-table">
                  <thead>
                    <tr>
                      <th>{{ isZh ? '档位' : 'TIER' }}</th>
                      <th>{{ isZh ? '套件 / 模式' : 'SUITE / PROFILE' }}</th>
                      <th>{{ isZh ? '格式' : 'FORMAT' }}</th>
                      <th class="is-right">{{ isZh ? '总耗时' : 'WALL TIME' }}</th>
                      <th class="is-right">{{ isZh ? '单次账单' : 'COST / RUN' }}</th>
                    </tr>
                  </thead>
                  <tbody>
                    <tr v-for="d in pub.distributed" :key="`${d.tier}-${d.suite}-${d.profile}-${d.format}`">
                      <td class="is-strong">{{ d.tier }}</td>
                      <td>{{ d.suite }} · {{ d.profile_label }}</td>
                      <td class="is-muted">{{ d.format }}</td>
                      <td class="is-right">{{ fmt1(d.total_wall_s) }} s</td>
                      <td class="is-right is-accent">${{ fmt2(d.cost_usd) }}</td>
                    </tr>
                  </tbody>
                </table>
              </div>

              <div class="sb-drawer-foot">
                <span>
                  {{
                    isZh
                      ? '所有金额均基于 AWS us-east-1 公开标价，不含预留实例、Savings Plans 或 Spot 折扣。'
                      : 'All figures use public AWS us-east-1 list rates with zero Reserved, Savings Plan, or Spot discounts.'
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
