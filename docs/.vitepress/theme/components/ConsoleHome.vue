<script setup lang="ts">
import { withBase } from 'vitepress'
import { computed, ref } from 'vue'
import { allMatrixRuns, publicBenchmarks } from '../matrixData'
import SkylineBars from './SkylineBars.vue'

const props = withDefaults(
  defineProps<{
    lang?: 'en' | 'zh'
  }>(),
  { lang: 'en' },
)

const isZh = computed(() => props.lang === 'zh')
const s64RunId = publicBenchmarks.tiers.find((t) => t.id === 'S-64')?.matrix_run_id
const s64Run = allMatrixRuns.find((r) => r.run_id === s64RunId) ?? allMatrixRuns[0]
const pub = publicBenchmarks

/* Stable decimal formatters to avoid binary floating-point rounding drift */
const fmt1 = (n: number) => (Math.round((n + Number.EPSILON) * 10) / 10).toFixed(1)
const fmt2 = (n: number) => (Math.round((n + Number.EPSILON) * 100) / 100).toFixed(2)
const linearPct = (value: number, maxValue: number): string => {
  if (maxValue <= 0 || value <= 0) return '0%'
  return `${((value / maxValue) * 100).toFixed(2)}%`
}

/* Quick pip install copy action in Hero */
const pipCopied = ref(false)
let pipTimer: ReturnType<typeof setTimeout> | undefined
async function copyPip() {
  clearTimeout(pipTimer)
  try {
    await navigator.clipboard.writeText('pip install pygoose')
    pipCopied.value = true
    pipTimer = setTimeout(() => {
      pipCopied.value = false
    }, 1800)
  } catch {
    pipCopied.value = false
  }
}

/* Authoritative m8gd Public Benchmark Lookups */
const findSingle = (tier: 'S-64' | 'S-32', suite: string, profile: string, engine: string) =>
  pub.single_node[tier].find((r) => r.suite === suite && r.profile === profile && r.engine === engine)!
const findDist = (tier: 'D-64' | 'D-128', suite: string, profile: string, fmt: string) =>
  pub.distributed.find((r) => r.tier === tier && r.suite === suite && r.profile === profile && r.format === fmt)!

const s64TpcdsG = findSingle('S-64', 'TPC-DS SF1000 99Q', 'P1', 'goose')
const s64TpcdsD = findSingle('S-64', 'TPC-DS SF1000 99Q', 'P1', 'duckdb')
const s64TpchG = findSingle('S-64', 'TPC-H SF1000 22Q', 'P1', 'goose')
const s64TpchD = findSingle('S-64', 'TPC-H SF1000 22Q', 'P1', 'duckdb')
const s64CbHotG = findSingle('S-64', 'ClickBench 43Q', 'P2', 'goose')
const s64CbHotD = findSingle('S-64', 'ClickBench 43Q', 'P2', 'duckdb')
const s64CbColdG = findSingle('S-64', 'ClickBench 43Q', 'P1', 'goose')
const s64CbColdD = findSingle('S-64', 'ClickBench 43Q', 'P1', 'duckdb')

const s64AllGooseS = s64Run.summary.all.goose_total_all_s
const s64AllDuckS = s64Run.summary.all.duck_total_common_s
const s64AllGooseCost = s64TpcdsG.cost_usd + s64TpchG.cost_usd
const s64AllDuckCost = s64TpcdsD.cost_usd + s64TpchD.cost_usd
const s64AllSpeedup = s64Run.summary.all.speedup_vs_duck

const s32TpcdsG = findSingle('S-32', 'TPC-DS SF1000 99Q', 'P1', 'goose')
const s32TpcdsD = findSingle('S-32', 'TPC-DS SF1000 99Q', 'P1', 'duckdb')

const d64TpchPq = findDist('D-64', 'TPC-H SF1000 22Q', 'P3', 'Parquet')
const d128TpchPq = findDist('D-128', 'TPC-H SF1000 22Q', 'P3', 'Parquet')
const d64TpcdsPq = findDist('D-64', 'TPC-DS SF1000 99Q', 'P3', 'Parquet')
const d128TpcdsPq = findDist('D-128', 'TPC-DS SF1000 99Q', 'P3', 'Parquet')

/* Primary Single-Dimension Bar Pair (Wall Time in Seconds, 0-Based Linear) */
const primaryMaxS = Math.max(s64AllGooseS, s64AllDuckS)
const gooseBarWidth = linearPct(s64AllGooseS, primaryMaxS)
const duckBarWidth = linearPct(s64AllDuckS, primaryMaxS)
const gooseDisplayS = `${Math.round(s64AllGooseS)} s`
const duckDisplayS = `${Math.round(s64AllDuckS)} s`
const primarySpeedupBadge = `${fmt2(s64AllSpeedup)}×`

/* Collapsed Breakdown Rows (Verified from matrixData.ts) */
interface BreakdownRow {
  key: string
  suite: string
  goose: string
  peer: string
  ratio: string
}

const breakdownRows = computed<BreakdownRow[]>(() => {
  const hotGooseMs = Math.round(s64CbHotG.geomean_s * 1000)
  const hotDuckMs = Math.round(s64CbHotD.geomean_s * 1000)
  const coldGooseMs = Math.round(s64CbColdG.geomean_s * 1000)
  const coldDuckMs = Math.round(s64CbColdD.geomean_s * 1000)

  return [
    {
      key: 'all-121',
      suite: isZh.value ? '全量 121 题（1 TB 冷 NVMe）' : 'All 121Q (1 TB Cold NVMe)',
      goose: `${fmt1(s64AllGooseS)} s`,
      peer: `DuckDB ${pub.duckdb_version} · ${fmt1(s64AllDuckS)} s`,
      ratio: `${fmt2(s64AllSpeedup)}×`,
    },
    {
      key: 'tpcds-99',
      suite: isZh.value ? 'TPC-DS 99 题（1 TB 冷 NVMe）' : 'TPC-DS 99Q (1 TB Cold NVMe)',
      goose: `${fmt1(s64TpcdsG.total_wall_s)} s`,
      peer: `DuckDB ${pub.duckdb_version} · ${fmt1(s64TpcdsD.total_wall_s)} s`,
      ratio: `${fmt2(s64TpcdsG.wall_speedup_vs_duck ?? 2.19)}×`,
    },
    {
      key: 'tpch-22',
      suite: isZh.value ? 'TPC-H 22 题（1 TB 冷 NVMe）' : 'TPC-H 22Q (1 TB Cold NVMe)',
      goose: `${fmt1(s64TpchG.total_wall_s)} s`,
      peer: `DuckDB ${pub.duckdb_version} · ${fmt1(s64TpchD.total_wall_s)} s`,
      ratio: `${fmt2(s64TpchG.wall_speedup_vs_duck ?? 1.74)}×`,
    },
    {
      key: 'cb-hot',
      suite: isZh.value ? 'ClickBench 43 题 · 热缓存几何平均' : 'ClickBench 43Q · Hot geomean',
      goose: `${hotGooseMs} ms`,
      peer: `DuckDB ${pub.duckdb_version} · ${hotDuckMs} ms`,
      ratio: `${fmt2(s64CbHotG.gm_speedup_vs_duck ?? 3.86)}×`,
    },
    {
      key: 'cb-cold',
      suite: isZh.value ? 'ClickBench 43 题 · 冷读几何平均' : 'ClickBench 43Q · Cold geomean',
      goose: `${coldGooseMs} ms`,
      peer: `DuckDB ${pub.duckdb_version} · ${coldDuckMs} ms`,
      ratio: `${fmt2(s64CbColdG.gm_speedup_vs_duck ?? 2.33)}×`,
    },
    {
      key: 's32-tight',
      suite: isZh.value ? '128 GiB 紧内存 · 1 TB TPC-DS' : '128 GiB Tight RAM · 1 TB TPC-DS',
      goose: `${fmt1(s32TpcdsG.total_wall_s)} s (${s32TpcdsG.completed}/${s32TpcdsG.total_queries}, 0 OOM)`,
      peer: `DuckDB ${pub.duckdb_version} · ${fmt1(s32TpcdsD.total_wall_s)} s (${s32TpcdsD.completed}/${s32TpcdsD.total_queries}, ${s32TpcdsD.failed_queries[0]} OOM)`,
      ratio: `${fmt2(s32TpcdsG.wall_speedup_vs_duck ?? 1.45)}×`,
    },
    {
      key: 's3-tpcds',
      suite: isZh.value ? '1 TB 冷 S3 集群扩展 · TPC-DS（64→128 核）' : '1 TB Cold S3 Scale-Out · TPC-DS (64→128 vCPU)',
      goose: `${fmt1(d128TpcdsPq.total_wall_s)} s (128 vCPU)`,
      peer: `64 vCPU · ${fmt1(d64TpcdsPq.total_wall_s)} s`,
      ratio: `${fmt2(pub.scaling_highlights.tpcds_p3_parquet_wall_speedup)}×`,
    },
    {
      key: 's3-tpch',
      suite: isZh.value ? '1 TB 冷 S3 集群扩展 · TPC-H（64→128 核）' : '1 TB Cold S3 Scale-Out · TPC-H (64→128 vCPU)',
      goose: `${fmt1(d128TpchPq.total_wall_s)} s (128 vCPU)`,
      peer: `64 vCPU · ${fmt1(d64TpchPq.total_wall_s)} s`,
      ratio: `${fmt2(pub.scaling_highlights.tpch_p3_parquet_wall_speedup)}×`,
    },
  ]
})

const methodologyLine = computed(() =>
  isZh.value
    ? `AWS m8gd.16xlarge (64 vCPU / 256 GiB) · ${pub.region} · drop_caches=3 · 零手调 · $${fmt2(s64AllGooseCost)} vs $${fmt2(s64AllDuckCost)}`
    : `AWS m8gd.16xlarge (64 vCPU / 256 GiB) · ${pub.region} · drop_caches=3 · zero tuning · $${fmt2(s64AllGooseCost)} vs $${fmt2(s64AllDuckCost)}`,
)

/* Band 02: 4-Way Code Switcher (Zero Prose) */
type CodeTabKey = 'python' | 'cli' | 'cluster' | 'rust'
interface CodeSnippetTab {
  key: CodeTabKey
  label: string
  file: string
  code: string
  guideLink: string
  guideLabel: string
}

const codeTabs = computed<CodeSnippetTab[]>(() => [
  {
    key: 'python',
    label: 'Python',
    file: 'query.py',
    code: `import pygoose

pygoose.sql("""
  SELECT region, SUM(amount) AS revenue
  FROM read_parquet('s3://lake/orders.parquet')
  GROUP BY region ORDER BY revenue DESC
""").show()`,
    guideLink: isZh.value ? '/zh/guide/embed/python' : '/guide/embed/python',
    guideLabel: isZh.value ? 'Python 指南 →' : 'Python Guide →',
  },
  {
    key: 'cli',
    label: 'CLI',
    file: 'terminal.sh',
    code: `goose -c "SELECT o_orderstatus, COUNT(*) AS orders
          FROM read_parquet('./orders/*.parquet')
          GROUP BY 1 ORDER BY 1"

goose -c "SUMMARIZE './orders.parquet'"`,
    guideLink: isZh.value ? '/zh/guide/cli-and-repl' : '/guide/cli-and-repl',
    guideLabel: isZh.value ? 'CLI 指南 →' : 'CLI Guide →',
  },
  {
    key: 'cluster',
    label: isZh.value ? 'Cluster' : 'Cluster',
    file: 'Goosefile.toml',
    code: `[defaults]
catalog = "lake"

[catalogs.lake]
type = "iceberg"
uri = "./warehouse"

[profiles.prod.catalogs.lake]
uri = "s3://my-bucket/warehouse"`,
    guideLink: isZh.value ? '/zh/guide/local-to-cluster' : '/guide/local-to-cluster',
    guideLabel: isZh.value ? '集群指南 →' : 'Cluster Guide →',
  },
  {
    key: 'rust',
    label: 'Rust',
    file: 'main.rs',
    code: `use goosedb::{Database, DatabaseOptions};

let opts = DatabaseOptions::default();
let db = Database::open(":memory:", opts)?;
let q = "SELECT * FROM read_parquet('orders.parquet')";
let mut stream = db.query(q, &[])?;
while let Some(b) = stream.next_batch()? {
    println!("rows: {}", b.active_rows());
}`,
    guideLink: isZh.value ? '/zh/guide/embed/c-abi-and-rust' : '/guide/embed/c-abi-and-rust',
    guideLabel: isZh.value ? 'Rust 指南 →' : 'Rust Guide →',
  },
])

const activeCodeKey = ref<CodeTabKey>('python')
const activeCodeTab = computed(
  () => codeTabs.value.find((t) => t.key === activeCodeKey.value) ?? codeTabs.value[0],
)
const codeCopied = ref(false)
let codeTimer: ReturnType<typeof setTimeout> | undefined
async function copyActiveCode() {
  clearTimeout(codeTimer)
  try {
    await navigator.clipboard.writeText(activeCodeTab.value.code)
    codeCopied.value = true
    codeTimer = setTimeout(() => {
      codeCopied.value = false
    }, 1800)
  } catch {
    codeCopied.value = false
  }
}

/* Band 03: Compact Swiss Quick-Jump Row (Title + 2-3 Word Tag ONLY) */
interface QuickLinkItem {
  num: string
  title: string
  tag: string
  link: string
}

const quickLinks = computed<QuickLinkItem[]>(() =>
  isZh.value
    ? [
        { num: '01', title: '快速上手', tag: '60 秒起步', link: '/zh/guide/quickstart' },
        { num: '02', title: 'Python', tag: 'pygoose · Arrow', link: '/zh/guide/embed/python' },
        { num: '03', title: 'Rust Crate', tag: 'goosedb · C11', link: '/zh/guide/embed/c-abi-and-rust' },
        { num: '04', title: 'Iceberg 与 S3', tag: '开放表直查', link: '/zh/guide/data-sources' },
        { num: '05', title: '集群扩展', tag: '无状态 Flock', link: '/zh/guide/local-to-cluster' },
        { num: '06', title: '系统架构', tag: '向量化与落盘', link: '/zh/architecture/' },
      ]
    : [
        { num: '01', title: 'Quickstart', tag: '60s setup', link: '/guide/quickstart' },
        { num: '02', title: 'Python', tag: 'pygoose · Arrow', link: '/guide/embed/python' },
        { num: '03', title: 'Rust Crate', tag: 'goosedb · C11', link: '/guide/embed/c-abi-and-rust' },
        { num: '04', title: 'Iceberg & S3', tag: 'Open tables', link: '/guide/data-sources' },
        { num: '05', title: 'Cluster', tag: 'Stateless Flock', link: '/guide/local-to-cluster' },
        { num: '06', title: 'Architecture', tag: 'SIMD & spill', link: '/architecture/' },
      ],
)
</script>

<template>
  <div class="sw-home">
    <!-- Band 1: Swiss Minimal Hero (Zero Bottom Proof Strip) -->
    <section class="sw-hero" aria-labelledby="home-heading">
      <div class="sw-hero-photo" aria-hidden="true">
        <img
          :src="withBase('/brand/hero-chiaroscuro-light.webp')"
          class="sw-hero-img light-only"
          width="1344"
          height="756"
          alt=""
        />
        <img
          :src="withBase('/brand/hero-chiaroscuro-dark.webp')"
          class="sw-hero-img sw-hero-img-dark dark-only"
          width="1024"
          height="1024"
          alt=""
        />
      </div>

      <div class="sw-wrap sw-hero-stage">
        <div class="sw-hero-copy">
          <span class="sw-kicker" :class="{ 'is-zh': isZh }">
            <i class="sw-kicker-mark" aria-hidden="true" />
            {{ isZh ? 'Rust 开源分析型 SQL 引擎' : 'RUST ANALYTICAL SQL ENGINE' }}
          </span>

          <h1 id="home-heading" class="sw-hero-h1">
            <template v-if="isZh">
              极速查询开放数据<span class="sw-dot">。</span>
            </template>
            <template v-else>
              Fast SQL for<br />open data<span class="sw-dot">.</span>
            </template>
          </h1>

          <p class="sw-hero-sub">
            {{
              isZh
                ? '原地查询 Parquet 与 Iceberg，单机嵌入或集群扩展。'
                : 'Query Parquet and Iceberg in-process, from CLI, or across S3.'
            }}
          </p>

          <div class="sw-hero-actions">
            <a
              :href="withBase(isZh ? '/zh/guide/quickstart' : '/guide/quickstart')"
              class="sw-btn sw-btn-primary"
            >
              {{ isZh ? '快速上手' : 'Get Started' }} <span aria-hidden="true">→</span>
            </a>
            <a
              href="https://github.com/GeeseLabs/GooseDB"
              class="sw-btn sw-btn-outline"
              target="_blank"
              rel="noopener noreferrer"
            >
              <svg class="sw-gh-icon" viewBox="0 0 16 16" fill="currentColor" aria-hidden="true">
                <path
                  d="M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17.55-.38 0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68-.52-.01-.53.63-.01 1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82.64-.18 1.32-.27 2-.27s1.36.09 2 .27c1.53-1.04 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93-.01 2.2 0 .21.15.46.55.38A8.01 8.01 0 0 0 16 8c0-4.42-3.58-8-8-8Z"
                />
              </svg>
              GitHub <span aria-hidden="true">↗</span>
            </a>

            <button
              type="button"
              class="sw-pip"
              :title="isZh ? '点击复制' : 'Click to copy'"
              @click="copyPip"
            >
              <span class="sw-pip-cmd">
                <span class="sw-pip-prompt" aria-hidden="true">$</span>
                <code>pip install pygoose</code>
              </span>
              <span class="sw-pip-state">
                {{ pipCopied ? (isZh ? '已复制' : 'Copied') : (isZh ? '复制' : 'Copy') }}
              </span>
            </button>
          </div>
        </div>
      </div>
    </section>

    <!-- Band 2: Single-Dimension Benchmark + Collapsed Details -->
    <section id="benchmarks" class="sw-band sw-band-bench" aria-labelledby="bench-heading">
      <div class="sw-wrap">
        <header class="sw-head">
          <div class="sw-head-main">
            <div class="sw-title-line">
              <span class="sw-index">01</span>
              <h2 id="bench-heading" class="sw-h2">
                {{
                  isZh
                    ? `1 TB Parquet 查询快 ${fmt1(s64AllSpeedup)} 倍。`
                    : `${fmt1(s64AllSpeedup)}× faster on 1 TB Parquet.`
                }}
              </h2>
            </div>
            <p class="sw-sub">
              {{
                isZh
                  ? '121 条 TPC-H + TPC-DS 标准查询 · 冷读总耗时'
                  : '121 TPC-H + TPC-DS queries · cold read wall time'
              }}
            </p>
          </div>

          <div class="sw-bench-nav">
            <a :href="withBase(isZh ? '/zh/benchmarks/' : '/benchmarks/')" class="sw-link">
              {{ isZh ? '单机性能 →' : 'Performance →' }}
            </a>
            <span class="sw-nav-sep" aria-hidden="true">·</span>
            <a :href="withBase(isZh ? '/zh/benchmarks/scale-out' : '/benchmarks/scale-out')" class="sw-link">
              {{ isZh ? '弹性扩展 →' : 'Scale-Out →' }}
            </a>
            <span class="sw-nav-sep" aria-hidden="true">·</span>
            <a :href="withBase(isZh ? '/zh/benchmarks/cost' : '/benchmarks/cost')" class="sw-link">
              {{ isZh ? '云成本 →' : 'Cost →' }}
            </a>
          </div>
        </header>

        <!-- Single Bar-Pair Architectural Grid (Wall Time Only) -->
        <div class="sw-bench-grid" role="img" :aria-label="`GooseDB ${gooseDisplayS} vs DuckDB ${pub.duckdb_version} ${duckDisplayS} (${primarySpeedupBadge})`">
          <div class="sw-bar-row is-goose">
            <div class="sw-engine">
              <strong class="sw-engine-name">GooseDB</strong>
            </div>
            <div class="sw-track">
              <div class="sw-fill is-goose" :style="{ width: gooseBarWidth }" />
            </div>
            <div class="sw-metric">
              <strong class="sw-num is-goose">{{ gooseDisplayS }}</strong>
              <span class="sw-ratio">{{ primarySpeedupBadge }}</span>
            </div>
          </div>

          <div class="sw-bar-row is-peer">
            <div class="sw-engine">
              <span class="sw-engine-peer">DuckDB</span>
              <span class="sw-engine-ver">{{ pub.duckdb_version }}</span>
            </div>
            <div class="sw-track">
              <div class="sw-fill is-peer" :style="{ width: duckBarWidth }" />
            </div>
            <div class="sw-metric">
              <span class="sw-num is-peer">{{ duckDisplayS }}</span>
              <span class="sw-ratio-empty" aria-hidden="true" />
            </div>
          </div>
        </div>

        <!-- 121-Query Swiss Skyline (Pure HTML/CSS, Zero Stretch) -->
        <SkylineBars
          :queries="s64Run.queries"
          :lang="lang"
          :peer-label="`DuckDB ${pub.duckdb_version}`"
          compact
        />

        <!-- Collapsed Details Drawer (Closed by Default) -->
        <details class="adhd-details">
          <summary class="adhd-summary">
            <span class="adhd-toggle-mark" aria-hidden="true" />
            <span class="adhd-summary-text">
              {{
                isZh
                  ? '展开分项实测与测试环境（TPC-DS · TPC-H · ClickBench · 128 GiB 紧内存 · 冷 S3 集群）'
                  : 'Show breakdown & methodology (TPC-DS · TPC-H · ClickBench · 128 GiB RAM · Cold S3)'
              }}
            </span>
          </summary>

          <div class="adhd-drawer">
            <div class="adhd-table-wrap">
              <table class="adhd-table">
                <thead>
                  <tr>
                    <th scope="col">{{ isZh ? '测试分项' : 'SUITE' }}</th>
                    <th scope="col">GOOSEDB</th>
                    <th scope="col">{{ isZh ? '对比基线' : 'BASELINE' }}</th>
                    <th scope="col" class="is-right">{{ isZh ? '加速比' : 'SPEEDUP' }}</th>
                  </tr>
                </thead>
                <tbody>
                  <tr v-for="row in breakdownRows" :key="row.key">
                    <td class="is-suite">{{ row.suite }}</td>
                    <td class="is-goose-cell">{{ row.goose }}</td>
                    <td class="is-peer-cell">{{ row.peer }}</td>
                    <td class="is-right is-ratio-cell">{{ row.ratio }}</td>
                  </tr>
                </tbody>
              </table>
            </div>

            <div class="adhd-method">
              <span class="adhd-method-spec">{{ methodologyLine }}</span>
              <div class="sw-bench-nav">
                <a :href="withBase(isZh ? '/zh/benchmarks/' : '/benchmarks/')" class="sw-link">
                  {{ isZh ? '单机性能 →' : 'Performance →' }}
                </a>
                <span class="sw-nav-sep" aria-hidden="true">·</span>
                <a :href="withBase(isZh ? '/zh/benchmarks/scale-out' : '/benchmarks/scale-out')" class="sw-link">
                  {{ isZh ? '弹性扩展 →' : 'Scale-Out →' }}
                </a>
                <span class="sw-nav-sep" aria-hidden="true">·</span>
                <a :href="withBase(isZh ? '/zh/benchmarks/cost' : '/benchmarks/cost')" class="sw-link">
                  {{ isZh ? '云成本 →' : 'Cost →' }}
                </a>
                <span class="sw-nav-sep" aria-hidden="true">·</span>
                <a :href="withBase(isZh ? '/zh/benchmarks/reproduce' : '/benchmarks/reproduce')" class="sw-link">
                  {{ isZh ? '复现脚本 →' : 'Reproduce →' }}
                </a>
              </div>
            </div>
          </div>
        </details>
      </div>
    </section>

    <!-- Band 3: 4-Tab Code Block (Zero Prose) -->
    <section class="sw-band" aria-labelledby="code-heading">
      <div class="sw-wrap">
        <header class="sw-head">
          <div class="sw-title-line">
            <span class="sw-index">02</span>
            <h2 id="code-heading" class="sw-h2">
              {{ isZh ? '一套引擎，四种跑法。' : 'One engine, four ways to run.' }}
            </h2>
          </div>
        </header>

        <div class="sw-code-frame">
          <div class="sw-code-bar">
            <div class="sw-tabs" role="tablist" :aria-label="isZh ? '运行方式' : 'Run modes'">
              <button
                v-for="tab in codeTabs"
                :key="tab.key"
                type="button"
                role="tab"
                class="sw-tab"
                :class="{ active: activeCodeKey === tab.key }"
                :aria-selected="activeCodeKey === tab.key"
                @click="activeCodeKey = tab.key; codeCopied = false"
              >
                {{ tab.label }}
              </button>
            </div>

            <div class="sw-code-tools">
              <span class="sw-code-file">{{ activeCodeTab.file }}</span>
              <button type="button" class="sw-copy-btn" @click="copyActiveCode">
                {{ codeCopied ? (isZh ? '已复制' : 'Copied') : (isZh ? '复制' : 'Copy') }}
              </button>
            </div>
          </div>

          <pre class="sw-pre"><code>{{ activeCodeTab.code }}</code></pre>

          <div class="sw-code-foot">
            <a :href="withBase(activeCodeTab.guideLink)" class="sw-link">
              {{ activeCodeTab.guideLabel }}
            </a>
          </div>
        </div>
      </div>
    </section>

    <!-- Band 4: Compact Swiss Quick-Jump Row -->
    <nav class="sw-quick-band" :aria-label="isZh ? '核心文档入口' : 'Documentation quick links'">
      <div class="sw-wrap">
        <div class="sw-quick-grid">
          <a
            v-for="item in quickLinks"
            :key="item.num"
            :href="withBase(item.link)"
            class="sw-quick-cell"
          >
            <div class="sw-quick-top">
              <span class="sw-quick-title">{{ item.title }}</span>
              <span class="sw-quick-arrow" aria-hidden="true">→</span>
            </div>
            <span class="sw-quick-tag">{{ item.tag }}</span>
          </a>
        </div>
      </div>
    </nav>

    <!-- Minimal Swiss Colophon Footer -->
    <footer class="sw-footer" :aria-label="isZh ? '站点页脚' : 'Site footer'">
      <div class="sw-wrap sw-footer-row">
        <div class="sw-footer-brand">
          <img :src="withBase('/brand/goosedb-lockup-dark.svg')" class="dark-only" height="22" alt="GooseDB by GeeseLabs" />
          <img :src="withBase('/lockup-horizontal.svg')" class="light-only" height="22" alt="GooseDB by GeeseLabs" />
          <span class="sw-footer-sep" aria-hidden="true">·</span>
          <span class="sw-footer-meta">
            {{ isZh ? 'GooseDB by GeeseLabs · Rust 开源分析型 SQL 引擎 · Apache-2.0' : 'GooseDB by GeeseLabs · Rust analytical SQL engine · Apache-2.0' }}
          </span>
        </div>

        <div class="sw-footer-links">
          <a :href="withBase(isZh ? '/zh/guide/' : '/guide/')">{{ isZh ? '指南' : 'Guide' }}</a>
          <a :href="withBase(isZh ? '/zh/reference/' : '/reference/')">{{ isZh ? '参考' : 'Reference' }}</a>
          <a :href="withBase(isZh ? '/zh/benchmarks/' : '/benchmarks/')">{{ isZh ? '基准' : 'Benchmarks' }}</a>
          <a :href="withBase(isZh ? '/zh/blog/' : '/blog/')">{{ isZh ? '博客' : 'Blog' }}</a>
          <a href="https://github.com/GeeseLabs/GooseDB" target="_blank" rel="noopener noreferrer">GitHub ↗</a>
          <a href="https://github.com/GeeseLabs/GooseDB/blob/main/TRADEMARK.md" target="_blank" rel="noopener noreferrer">{{ isZh ? '商标声明' : 'Trademark' }}</a>
          <a :href="withBase(isZh ? '/zh/feed.xml' : '/feed.xml')">RSS</a>
          <a :href="withBase('/llms.txt')" target="_blank" rel="noopener noreferrer">llms.txt</a>
        </div>
      </div>
      <div class="sw-wrap">
        <div class="sw-footer-note">
          {{
            isZh
              ? 'GooseDB by GeeseLabs（goosedb.org）由 GeeseLabs 独立以 Rust 开源构建，与韩国 ORASCOPE Co., Ltd.（goosedb.ai / goosedb.net）及其他同名项目无任何关联。'
              : 'GooseDB by GeeseLabs (goosedb.org) is an independent open-source Rust project by GeeseLabs, unaffiliated with ORASCOPE Co., Ltd. (goosedb.ai / goosedb.net) or other similarly named projects.'
          }}
        </div>
      </div>
    </footer>
  </div>
</template>

<style scoped>
/* =========================================================================
 * Swiss International Typographic Grid — ADHD Minimal Homepage
 * Hairline rules, sharp geometric corners (0–2px), bold tabular contrast
 * ========================================================================= */
.sw-home {
  --sw-peer-fill: rgba(90, 98, 112, 0.3);
  --sw-peer-stroke: rgba(90, 98, 112, 0.56);
  --sw-tick: rgba(17, 19, 24, 0.06);
  overflow-x: clip;
  background: var(--bg);
  color: var(--ink);
}

:global(html.dark) .sw-home {
  --sw-peer-fill: rgba(154, 161, 174, 0.24);
  --sw-peer-stroke: rgba(154, 161, 174, 0.48);
  --sw-tick: rgba(242, 243, 245, 0.06);
}

.sw-wrap {
  max-width: 1040px;
  margin: 0 auto;
  padding: 0 clamp(18px, 3.6vw, 36px);
}

/* =========================================================================
 * Band 1: Hero (Compact, Zero Bottom Clutter)
 * ========================================================================= */
.sw-hero {
  position: relative;
  border-bottom: 1px solid var(--border);
  background: var(--hero-fade, #F7F7F2);
  overflow: hidden;
}

.sw-hero-photo {
  position: absolute;
  inset: 0;
  max-width: 1180px;
  margin: 0 auto;
  z-index: 0;
  pointer-events: none;
  overflow: hidden;
}

.sw-hero-img {
  position: absolute;
  right: clamp(0px, 2vw, 24px);
  bottom: 0;
  width: auto;
  height: 100%;
  max-height: 380px;
  max-width: none;
  object-fit: contain;
  object-position: right bottom;
  display: block;
  -webkit-mask-image: linear-gradient(90deg, transparent 0%, #000 18%, #000 95%, transparent 100%);
  mask-image: linear-gradient(90deg, transparent 0%, #000 18%, #000 95%, transparent 100%);
}

.sw-hero-img-dark {
  background: #0C0D0F;
  -webkit-mask-image: linear-gradient(90deg, transparent 0%, #000 10%, #000 95%, transparent 100%);
  mask-image: linear-gradient(90deg, transparent 0%, #000 10%, #000 95%, transparent 100%);
}

.sw-hero-photo::after {
  content: '';
  position: absolute;
  inset: 0;
  background: linear-gradient(
    90deg,
    var(--hero-fade) 0%,
    color-mix(in srgb, var(--hero-fade) 95%, transparent) 42%,
    color-mix(in srgb, var(--hero-fade) 20%, transparent) 58%,
    transparent 70%
  );
}

.sw-hero-stage {
  position: relative;
  z-index: 2;
  min-height: 360px;
  display: grid;
  grid-template-columns: minmax(0, 1.15fr) minmax(0, 0.85fr);
  align-items: center;
}

.sw-hero-copy {
  padding: clamp(26px, 3.2vw, 38px) 0;
  max-width: 590px;
}

.sw-kicker {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  font-family: var(--font-mono);
  font-size: 11px;
  font-weight: 700;
  letter-spacing: 0.08em;
  text-transform: uppercase;
  color: var(--brand-text);
}

.sw-kicker.is-zh {
  text-transform: none;
  letter-spacing: 0.04em;
}

.sw-kicker-mark {
  width: 6px;
  height: 6px;
  background: var(--beak);
  flex-shrink: 0;
}

.sw-hero-h1 {
  margin: 12px 0 12px;
  font-family: var(--font-display);
  font-size: clamp(38px, 4.6vw, 58px);
  font-weight: 800;
  line-height: 1.02;
  letter-spacing: -0.042em;
  color: var(--ink);
}

.sw-dot {
  color: var(--beak);
}

.sw-hero-sub {
  margin: 0 0 22px;
  font-size: clamp(15px, 1.25vw, 16.5px);
  line-height: 1.5;
  color: var(--ink-2);
  max-width: 56ch;
}

.sw-hero-actions {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px;
}

.sw-btn {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  gap: 7px;
  height: 38px;
  padding: 0 16px;
  border-radius: 2px;
  font-family: var(--font-sans);
  font-size: 13.5px;
  font-weight: 600;
  text-decoration: none;
  white-space: nowrap;
  transition: background-color 120ms ease, border-color 120ms ease, color 120ms ease;
}

.sw-btn-primary {
  background: var(--accent);
  color: var(--accent-ink);
  border: 1px solid var(--accent);
}

.sw-btn-primary:hover {
  background: var(--accent-hover);
  border-color: var(--accent-hover);
}

.sw-btn-outline {
  background: var(--surface);
  color: var(--ink);
  border: 1px solid var(--border-strong);
}

.sw-btn-outline:hover {
  border-color: var(--ink);
  background: var(--surface-hover);
}

.sw-gh-icon {
  width: 14px;
  height: 14px;
  flex-shrink: 0;
}

.sw-pip {
  display: inline-flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  height: 38px;
  padding: 0 12px;
  border-radius: 2px;
  border: 1px solid var(--border);
  background: var(--surface);
  color: var(--ink);
  cursor: pointer;
  transition: border-color 120ms ease;
}

.sw-pip:hover {
  border-color: var(--ink-muted);
}

.sw-pip-cmd {
  display: inline-flex;
  align-items: center;
  gap: 6px;
}

.sw-pip-prompt {
  font-family: var(--font-mono);
  font-size: 12px;
  font-weight: 700;
  color: var(--brand-text);
  user-select: none;
}

.sw-pip code {
  font-family: var(--font-mono);
  font-size: 12px;
  background: transparent;
  padding: 0;
  color: var(--ink);
}

.sw-pip-state {
  font-family: var(--font-mono);
  font-size: 11px;
  font-weight: 700;
  text-transform: uppercase;
  letter-spacing: 0.04em;
  color: var(--brand-text);
}

/* =========================================================================
 * Shared Swiss Band Headers
 * ========================================================================= */
.sw-band {
  padding: clamp(38px, 4.4vw, 56px) 0;
  border-bottom: 1px solid var(--border);
}

.sw-band-bench {
  padding-top: clamp(32px, 3.6vw, 44px);
  padding-bottom: clamp(32px, 3.6vw, 44px);
}

.sw-head {
  display: flex;
  flex-wrap: wrap;
  align-items: baseline;
  justify-content: space-between;
  gap: 8px 20px;
  margin-bottom: 20px;
}

.sw-head-main {
  display: flex;
  flex-direction: column;
  gap: 4px;
}

.sw-title-line {
  display: flex;
  align-items: baseline;
  gap: 12px;
}

.sw-index {
  font-family: var(--font-mono);
  font-size: 12px;
  font-weight: 700;
  letter-spacing: 0.06em;
  color: var(--brand-text);
  flex-shrink: 0;
}

.sw-h2 {
  margin: 0;
  padding: 0;
  border: 0;
  font-family: var(--font-display);
  font-size: clamp(23px, 2.5vw, 31px);
  font-weight: 800;
  letter-spacing: -0.034em;
  line-height: 1.14;
  color: var(--ink);
}

.sw-sub {
  margin: 0 0 0 30px;
  font-family: var(--font-mono);
  font-size: 12.5px;
  color: var(--ink-muted);
}

.sw-link {
  font-family: var(--font-mono);
  font-size: 12.5px;
  font-weight: 600;
  color: var(--brand-text);
  text-decoration: none;
  white-space: nowrap;
}

.sw-link:hover {
  text-decoration: underline;
  text-underline-offset: 3px;
}

.sw-bench-nav {
  display: inline-flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px 8px;
}

.sw-nav-sep {
  font-family: var(--font-mono);
  font-size: 12px;
  color: var(--ink-muted);
}

/* =========================================================================
 * Band 2: Single-Dimension Swiss Bar Grid + Collapsible Details
 * ========================================================================= */
.sw-bench-grid {
  border-top: 2px solid var(--ink);
  border-bottom: 1px solid var(--border);
}

.sw-bar-row {
  display: grid;
  grid-template-columns: 148px minmax(0, 1fr) 172px;
  align-items: center;
  gap: 20px;
  padding: 18px 0;
}

.sw-bar-row + .sw-bar-row {
  border-top: 1px solid var(--border);
}

.sw-engine {
  display: flex;
  align-items: baseline;
  gap: 7px;
  white-space: nowrap;
}

.sw-engine-name {
  font-family: var(--font-display);
  font-size: 16px;
  font-weight: 800;
  letter-spacing: -0.02em;
  color: var(--ink);
}

.sw-engine-peer {
  font-family: var(--font-display);
  font-size: 15px;
  font-weight: 600;
  color: var(--ink-2);
}

.sw-engine-ver {
  font-family: var(--font-mono);
  font-size: 12px;
  color: var(--ink-muted);
}

.sw-track {
  position: relative;
  height: 22px;
  border-radius: 2px;
  background-color: var(--surface-subtle);
  background-image: linear-gradient(
    to right,
    transparent calc(25% - 1px),
    var(--sw-tick) calc(25% - 1px),
    var(--sw-tick) 25%,
    transparent 25%,
    transparent calc(50% - 1px),
    var(--sw-tick) calc(50% - 1px),
    var(--sw-tick) 50%,
    transparent 50%,
    transparent calc(75% - 1px),
    var(--sw-tick) calc(75% - 1px),
    var(--sw-tick) 75%,
    transparent 75%
  );
  overflow: hidden;
}

.sw-fill {
  height: 100%;
  border-radius: 1px;
}

.sw-fill.is-goose {
  background: var(--accent);
}

.sw-fill.is-peer {
  background: var(--sw-peer-fill);
  box-shadow: inset 0 0 0 1px var(--sw-peer-stroke);
}

.sw-metric {
  display: grid;
  grid-template-columns: 92px 68px;
  align-items: center;
  gap: 12px;
}

.sw-num {
  text-align: right;
  font-family: var(--font-mono);
  font-size: 23px;
  line-height: 1;
  letter-spacing: -0.03em;
  font-variant-numeric: tabular-nums;
  white-space: nowrap;
}

.sw-num.is-goose {
  font-weight: 800;
  color: var(--ink);
}

.sw-num.is-peer {
  font-weight: 500;
  color: var(--ink-muted);
}

.sw-ratio {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  height: 24px;
  padding: 0 8px;
  border-radius: 2px;
  border: 1px solid color-mix(in srgb, var(--accent) 38%, transparent);
  background: var(--accent-soft);
  color: var(--brand-text);
  font-family: var(--font-mono);
  font-size: 13px;
  font-weight: 800;
  font-variant-numeric: tabular-nums;
  white-space: nowrap;
}

.sw-ratio-empty {
  display: block;
}

/* Collapsed Details Drawer (<details class="adhd-details">) */
.adhd-details {
  border-bottom: 1px solid var(--border);
}

.adhd-summary {
  list-style: none;
  display: flex;
  align-items: center;
  gap: 10px;
  padding: 12px 0;
  font-family: var(--font-mono);
  font-size: 12px;
  font-weight: 600;
  color: var(--ink-2);
  cursor: pointer;
  user-select: none;
  transition: color 120ms ease;
}

.adhd-summary::-webkit-details-marker {
  display: none;
}

.adhd-summary:hover {
  color: var(--ink);
}

.adhd-toggle-mark {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  width: 16px;
  height: 16px;
  border: 1px solid var(--border-strong);
  border-radius: 2px;
  font-family: var(--font-mono);
  font-size: 12px;
  font-weight: 700;
  line-height: 1;
  color: var(--brand-text);
  flex-shrink: 0;
}

.adhd-toggle-mark::before {
  content: '+';
}

.adhd-details[open] .adhd-toggle-mark::before {
  content: '−';
}

.adhd-drawer {
  padding: 4px 0 16px;
}

.adhd-table-wrap {
  overflow-x: auto;
  border-top: 1px solid var(--border);
}

.adhd-table {
  width: 100%;
  border-collapse: collapse;
  margin: 0;
  font-family: var(--font-mono);
  font-size: 12px;
  font-variant-numeric: tabular-nums;
}

.adhd-table th,
.adhd-table td {
  padding: 8px 12px;
  text-align: left;
  border-bottom: 1px solid var(--border);
  white-space: nowrap;
}

.adhd-table th:first-child,
.adhd-table td:first-child {
  padding-left: 0;
}

.adhd-table th:last-child,
.adhd-table td:last-child {
  padding-right: 0;
}

.adhd-table th {
  font-size: 10.5px;
  font-weight: 700;
  letter-spacing: 0.06em;
  text-transform: uppercase;
  color: var(--ink-muted);
}

.adhd-table td.is-suite {
  font-family: var(--font-sans);
  font-weight: 600;
  color: var(--ink);
}

.adhd-table td.is-goose-cell {
  font-weight: 700;
  color: var(--ink);
}

.adhd-table td.is-peer-cell {
  color: var(--ink-muted);
}

.adhd-table td.is-ratio-cell {
  font-weight: 700;
  color: var(--brand-text);
}

.adhd-table .is-right {
  text-align: right;
}

.adhd-method {
  margin-top: 12px;
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 8px 16px;
}

.adhd-method-spec {
  font-family: var(--font-mono);
  font-size: 11.5px;
  color: var(--ink-muted);
  line-height: 1.5;
}

/* =========================================================================
 * Band 3: 4-Tab Swiss Code Sheet (Zero Prose)
 * ========================================================================= */
.sw-code-frame {
  border: 1px solid var(--border);
  border-top: 2px solid var(--ink);
  border-radius: 2px;
  background: var(--surface);
}

.sw-code-bar {
  display: flex;
  flex-wrap: wrap;
  align-items: stretch;
  justify-content: space-between;
  gap: 8px;
  padding: 0 14px 0 0;
  border-bottom: 1px solid var(--border);
  background: var(--surface-subtle);
}

.sw-tabs {
  display: flex;
  align-items: stretch;
}

.sw-tab {
  position: relative;
  height: 40px;
  padding: 0 18px;
  border: 0;
  border-right: 1px solid var(--border);
  background: transparent;
  color: var(--ink-2);
  font-family: var(--font-mono);
  font-size: 12.5px;
  font-weight: 600;
  cursor: pointer;
  transition: color 120ms ease, background-color 120ms ease;
}

.sw-tab:hover {
  color: var(--ink);
}

.sw-tab.active {
  background: var(--surface);
  color: var(--ink);
  font-weight: 700;
}

.sw-tab.active::after {
  content: '';
  position: absolute;
  left: 0;
  right: 0;
  bottom: -1px;
  height: 2px;
  background: var(--beak);
}

.sw-code-tools {
  display: inline-flex;
  align-items: center;
  gap: 10px;
  padding: 6px 0;
}

.sw-code-file {
  font-family: var(--font-mono);
  font-size: 11.5px;
  color: var(--ink-muted);
}

.sw-copy-btn {
  height: 26px;
  padding: 0 10px;
  border-radius: 2px;
  border: 1px solid var(--border-strong);
  background: var(--surface);
  color: var(--ink);
  font-family: var(--font-mono);
  font-size: 11px;
  font-weight: 700;
  text-transform: uppercase;
  letter-spacing: 0.04em;
  cursor: pointer;
  transition: border-color 120ms ease;
}

.sw-copy-btn:hover {
  border-color: var(--ink);
}

.sw-pre {
  margin: 0;
  padding: 20px 22px;
  font-family: var(--font-mono);
  font-size: 13px;
  line-height: 1.65;
  color: var(--ink);
  background: var(--surface);
  overflow-x: auto;
}

.sw-code-foot {
  display: flex;
  align-items: center;
  justify-content: flex-end;
  padding: 9px 18px;
  border-top: 1px solid var(--border);
  background: var(--surface-subtle);
}

/* =========================================================================
 * Band 4: Swiss Hairline Quick-Jump Strip (Zero Puffy Cards, Zero Prose)
 * ========================================================================= */
.sw-quick-band {
  border-bottom: 1px solid var(--border);
}

.sw-quick-grid {
  display: grid;
  grid-template-columns: repeat(6, minmax(0, 1fr));
  border-left: 1px solid var(--border);
}

.sw-quick-cell {
  display: flex;
  flex-direction: column;
  justify-content: space-between;
  gap: 4px;
  padding: 18px 14px;
  border-right: 1px solid var(--border);
  color: var(--ink);
  text-decoration: none;
  transition: background-color 120ms ease;
}

.sw-quick-cell:hover {
  background: var(--surface-subtle);
}

.sw-quick-top {
  display: flex;
  align-items: baseline;
  justify-content: space-between;
  gap: 6px;
}

.sw-quick-title {
  font-family: var(--font-display);
  font-size: 14px;
  font-weight: 700;
  letter-spacing: -0.015em;
  color: var(--ink);
  white-space: nowrap;
}

.sw-quick-arrow {
  font-family: var(--font-mono);
  font-size: 12.5px;
  color: var(--ink-muted);
  transition: transform 120ms ease, color 120ms ease;
}

.sw-quick-cell:hover .sw-quick-arrow {
  transform: translateX(2px);
  color: var(--brand-text);
}

.sw-quick-tag {
  font-family: var(--font-mono);
  font-size: 11px;
  color: var(--ink-muted);
  white-space: nowrap;
}

/* =========================================================================
 * Minimal Swiss Colophon Footer
 * ========================================================================= */
.sw-footer {
  padding: 22px 0 34px;
}

.sw-footer-row {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 14px 24px;
}

.sw-footer-brand {
  display: inline-flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 10px;
}

.sw-footer-brand img {
  height: 22px;
  width: auto;
  display: block;
}

.sw-footer-sep {
  color: var(--ink-muted);
}

.sw-footer-meta {
  font-family: var(--font-mono);
  font-size: 11.5px;
  color: var(--ink-muted);
}

.sw-footer-links {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 10px 18px;
}

.sw-footer-links a {
  font-family: var(--font-mono);
  font-size: 12px;
  color: var(--ink-2);
  text-decoration: none;
}

.sw-footer-links a:hover {
  color: var(--brand-text);
}

.sw-footer-note {
  margin-top: 10px;
  padding-top: 10px;
  border-top: 1px solid var(--border-subtle, rgba(128, 136, 150, 0.16));
  font-family: var(--font-mono);
  font-size: 11px;
  line-height: 1.5;
  color: var(--ink-muted);
}

/* =========================================================================
 * Responsive Breakpoints
 * ========================================================================= */
@media (max-width: 960px) {
  .sw-hero-stage {
    min-height: 332px;
  }

  .sw-hero-img {
    max-height: 340px;
  }

  .sw-quick-grid {
    grid-template-columns: repeat(3, minmax(0, 1fr));
  }

  .sw-quick-cell:nth-child(-n + 3) {
    border-bottom: 1px solid var(--border);
  }
}

@media (max-width: 719px) {
  .sw-hero-photo {
    position: relative;
    inset: auto;
    max-width: none;
    margin: 0;
    height: 176px;
    width: 100%;
  }

  .sw-hero-img.light-only {
    left: 50%;
    right: auto;
    top: 0;
    bottom: 0;
    width: auto;
    height: 100%;
    max-height: none;
    object-fit: initial;
    transform: translateX(-73%);
    -webkit-mask-image: linear-gradient(90deg, transparent 0%, #000 10%, #000 90%, transparent 100%);
    mask-image: linear-gradient(90deg, transparent 0%, #000 10%, #000 90%, transparent 100%);
  }

  .sw-hero-img-dark {
    left: 0;
    right: 0;
    width: 100%;
    height: 100%;
    max-height: none;
    object-fit: contain;
    object-position: center bottom;
    -webkit-mask-image: none;
    mask-image: none;
  }

  .sw-hero-photo::after {
    background: linear-gradient(
      0deg,
      var(--hero-fade) 0%,
      color-mix(in srgb, var(--hero-fade) 72%, transparent) 16%,
      transparent 40%
    );
  }

  .sw-hero-stage {
    grid-template-columns: minmax(0, 1fr);
    min-height: 0;
  }

  .sw-hero-copy {
    padding: 6px 0 22px;
    max-width: 100%;
  }
}

@media (max-width: 640px) {
  .sw-wrap {
    padding: 0 16px;
  }

  .sw-band {
    padding: 32px 0;
  }

  .sw-hero-h1 {
    margin: 8px 0 10px;
    font-size: clamp(32px, 9.2vw, 42px);
    line-height: 1.05;
  }

  .sw-hero-sub {
    margin: 0 0 16px;
    font-size: 14.5px;
  }

  .sw-hero-actions {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 8px;
  }

  .sw-btn {
    width: 100%;
    height: 42px;
  }

  .sw-pip {
    grid-column: 1 / -1;
    width: 100%;
    height: 40px;
  }

  .sw-head {
    margin-bottom: 16px;
  }

  .sw-sub {
    margin-left: 0;
    font-size: 11.5px;
  }

  /* Mobile Benchmark Rows: Engine + Number on Top, Full-Width Bar Below */
  .sw-bar-row {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: 8px 12px;
    padding: 14px 0;
  }

  .sw-bar-row .sw-track {
    order: 3;
    flex: 0 0 100%;
    width: 100%;
    height: 18px;
  }

  .sw-metric {
    display: inline-flex;
    align-items: center;
    gap: 8px;
  }

  .sw-ratio-empty {
    display: none;
  }

  .sw-num {
    font-size: 20px;
  }

  .adhd-summary {
    align-items: flex-start;
    line-height: 1.45;
  }

  .adhd-toggle-mark {
    margin-top: 2px;
  }

  /* Mobile Breakdown Table: Zero-Scroll Stacked Swiss Rows */
  .adhd-table thead {
    display: none;
  }

  .adhd-table,
  .adhd-table tbody {
    display: block;
    width: 100%;
  }

  .adhd-table tr {
    display: grid;
    grid-template-columns: minmax(0, 1fr) auto;
    gap: 3px 10px;
    padding: 9px 0;
    border-bottom: 1px solid var(--border);
  }

  .adhd-table td {
    padding: 0;
    border: 0;
    white-space: normal;
  }

  .adhd-table td.is-suite {
    grid-column: 1;
    grid-row: 1;
    font-size: 12.5px;
  }

  .adhd-table td.is-ratio-cell {
    grid-column: 2;
    grid-row: 1;
    font-size: 12.5px;
  }

  .adhd-table td.is-goose-cell {
    grid-column: 1 / -1;
    grid-row: 2;
    font-size: 11.5px;
  }

  .adhd-table td.is-goose-cell::before {
    content: 'GooseDB ';
    font-weight: 600;
    color: var(--brand-text);
  }

  .adhd-table td.is-peer-cell {
    grid-column: 1 / -1;
    grid-row: 3;
    font-size: 11px;
  }

  /* Mobile Code Tabs */
  .sw-code-bar {
    padding: 0;
  }

  .sw-tabs {
    width: 100%;
    display: grid;
    grid-template-columns: repeat(4, minmax(0, 1fr));
    border-bottom: 1px solid var(--border);
  }

  .sw-tab {
    padding: 0 6px;
    text-align: center;
  }

  .sw-tab:last-child {
    border-right: 0;
  }

  .sw-code-tools {
    width: 100%;
    justify-content: space-between;
    padding: 6px 12px;
  }

  .sw-pre {
    padding: 14px 12px;
    font-size: 11.5px;
  }

  /* Mobile Quick-Jump 2×3 Swiss Grid */
  .sw-quick-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }

  .sw-quick-cell:nth-child(-n + 3) {
    border-bottom: 0;
  }

  .sw-quick-cell:nth-child(-n + 4) {
    border-bottom: 1px solid var(--border);
  }

  .sw-footer-sep {
    display: none;
  }

  .sw-footer-meta {
    flex: 0 0 100%;
  }
}
</style>
