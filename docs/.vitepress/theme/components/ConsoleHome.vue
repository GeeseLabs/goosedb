<script setup lang="ts">
import { withBase } from 'vitepress'
import { computed, ref } from 'vue'
import { allMatrixRuns, publicBenchmarks } from '../matrixData'

const props = withDefaults(
  defineProps<{
    lang?: 'en' | 'zh'
  }>(),
  { lang: 'en' },
)

const isZh = computed(() => props.lang === 'zh')
const s64Run = allMatrixRuns.find((r) => r.run_id === 'sf1000-m8gd16xl-948434d7') ?? allMatrixRuns[0]
const pub = publicBenchmarks

/* Stable decimal formatters to avoid binary floating-point rounding drift */
const fmt1 = (n: number) => (Math.round((n + Number.EPSILON) * 10) / 10).toFixed(1)
const fmt2 = (n: number) => (Math.round((n + Number.EPSILON) * 100) / 100).toFixed(2)
const linearPct = (value: number, maxValue: number): string => {
  if (maxValue <= 0 || value <= 0) return '0%'
  return `${((value / maxValue) * 100).toFixed(2)}%`
}

/* Quick pip install copy pill in Hero */
const pipCopied = ref(false)
let pipTimer: ReturnType<typeof setTimeout> | undefined
async function copyPip() {
  clearTimeout(pipTimer)
  try {
    await navigator.clipboard.writeText('pip install pygoose')
    pipCopied.value = true
    pipTimer = setTimeout(() => { pipCopied.value = false }, 1800)
  } catch {
    pipCopied.value = false
  }
}

/* Authoritative m8gd Public Benchmark Lookups (from m8gd-history/index.json) */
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
const s32SpillDropPct = Math.round((1 - s32TpcdsG.total_spill_gib / s32TpcdsD.total_spill_gib) * 100)

const d64TpchPq = findDist('D-64', 'TPC-H SF1000 22Q', 'P3', 'Parquet')
const d128TpchPq = findDist('D-128', 'TPC-H SF1000 22Q', 'P3', 'Parquet')
const d128TpchGs = findDist('D-128', 'TPC-H SF1000 22Q', 'P3', '.goose v3')
const d64TpcdsPq = findDist('D-64', 'TPC-DS SF1000 99Q', 'P3', 'Parquet')
const d128TpcdsPq = findDist('D-128', 'TPC-DS SF1000 99Q', 'P3', 'Parquet')

/* Hero Bottom 3-Metric Proof Strip (links directly to #benchmarks) */
const heroProofMetrics = computed(() => [
  {
    eyebrow: isZh.value ? '1 TB 冷 NVMe · 全量 121 题' : '1 TB COLD NVME · 121 QUERIES',
    headline: isZh.value ? `快 ${fmt2(s64AllSpeedup)}×` : `${fmt2(s64AllSpeedup)}× faster`,
    pill: isZh.value ? '云账单减半' : '½ cloud bill',
    detail: isZh.value
      ? `${fmt1(s64AllGooseS)} s · $${fmt2(s64AllGooseCost)} 对比 DuckDB ${pub.duckdb_version} ${fmt1(s64AllDuckS)} s · $${fmt2(s64AllDuckCost)}`
      : `${fmt1(s64AllGooseS)} s · $${fmt2(s64AllGooseCost)} vs DuckDB ${pub.duckdb_version} ${fmt1(s64AllDuckS)} s · $${fmt2(s64AllDuckCost)}`,
  },
  {
    eyebrow: isZh.value ? '1 TB 紧内存 · 128 GiB 单机' : '1 TB TIGHT RAM · 128 GiB NODE',
    headline: `${s32TpcdsG.completed}/${s32TpcdsG.total_queries} · 0 OOM`,
    pill: isZh.value ? `落盘 -${s32SpillDropPct}%` : `-${s32SpillDropPct}% spill`,
    detail: isZh.value
      ? `TPC-DS ${fmt1(s32TpcdsG.total_wall_s)} s · $${fmt2(s32TpcdsG.cost_usd)}（DuckDB 于 ${s32TpcdsD.failed_queries[0]} OOM）`
      : `TPC-DS in ${fmt1(s32TpcdsG.total_wall_s)} s · $${fmt2(s32TpcdsG.cost_usd)} (DuckDB OOMs on ${s32TpcdsD.failed_queries[0]})`,
  },
  {
    eyebrow: isZh.value ? '1 TB 冷 S3 直查 · 128 核集群' : '1 TB COLD S3 · 128-VCPU FLOCK',
    headline: `${fmt1(d128TpchPq.total_wall_s)} s · $${fmt2(d128TpchPq.cost_usd)}`,
    pill: isZh.value
      ? `扩展 ${fmt2(pub.scaling_highlights.tpch_p3_parquet_wall_speedup)}×`
      : `${fmt2(pub.scaling_highlights.tpch_p3_parquet_wall_speedup)}× scale-out`,
    detail: isZh.value
      ? `8 节点冷 S3 TPC-H（.goose: ${fmt1(d128TpchGs.total_wall_s)} s · $${fmt2(d128TpchGs.cost_usd)}）`
      : `TPC-H 22Q cold S3 (.goose: ${fmt1(d128TpchGs.total_wall_s)} s · $${fmt2(d128TpchGs.cost_usd)})`,
  },
])

/* Band 01: Primary 1 TB Cold NVMe Head-to-Head Rows (True 0-Based Linear Bars) */
interface HeadToHeadSuiteRow {
  key: string
  featured?: boolean
  title: string
  sub: string
  gooseTimeCost: string
  duckTimeCost: string
  speedupBadge: string
  gooseWidth: string
  duckWidth: string
}

const primaryWallRows = computed<HeadToHeadSuiteRow[]>(() => {
  const allMax = Math.max(s64AllGooseS, s64AllDuckS)
  const dsMax = Math.max(s64TpcdsG.total_wall_s, s64TpcdsD.total_wall_s)
  const hMax = Math.max(s64TpchG.total_wall_s, s64TpchD.total_wall_s)

  return [
    {
      key: 'all121',
      featured: true,
      title: isZh.value ? '全量 121 题总计' : 'All 121 Queries',
      sub: isZh.value
        ? `1 TB TPC-DS 99 题 + TPC-H 22 题 · ${s64Run.summary.all.goose_wins}/${s64Run.summary.all.total_queries} 题胜出`
        : `1 TB TPC-DS 99Q + TPC-H 22Q · ${s64Run.summary.all.goose_wins}/${s64Run.summary.all.total_queries} wins`,
      gooseTimeCost: `${fmt1(s64AllGooseS)} s · $${fmt2(s64AllGooseCost)}`,
      duckTimeCost: `${fmt1(s64AllDuckS)} s · $${fmt2(s64AllDuckCost)}`,
      speedupBadge: isZh.value ? `快 ${fmt2(s64AllSpeedup)}×` : `${fmt2(s64AllSpeedup)}× faster`,
      gooseWidth: linearPct(s64AllGooseS, allMax),
      duckWidth: linearPct(s64AllDuckS, allMax),
    },
    {
      key: 'tpcds99',
      title: isZh.value ? 'TPC-DS 99 题' : 'TPC-DS 99Q',
      sub: isZh.value
        ? `1 TB 冷 NVMe · ${s64TpcdsG.wins}/${s64TpcdsG.total_queries} 题胜出`
        : `1 TB Cold NVMe · ${s64TpcdsG.wins}/${s64TpcdsG.total_queries} wins`,
      gooseTimeCost: `${fmt1(s64TpcdsG.total_wall_s)} s · $${fmt2(s64TpcdsG.cost_usd)}`,
      duckTimeCost: `${fmt1(s64TpcdsD.total_wall_s)} s · $${fmt2(s64TpcdsD.cost_usd)}`,
      speedupBadge: isZh.value
        ? `快 ${fmt2(s64TpcdsG.wall_speedup_vs_duck ?? 2.19)}×`
        : `${fmt2(s64TpcdsG.wall_speedup_vs_duck ?? 2.19)}× faster`,
      gooseWidth: linearPct(s64TpcdsG.total_wall_s, dsMax),
      duckWidth: linearPct(s64TpcdsD.total_wall_s, dsMax),
    },
    {
      key: 'tpch22',
      title: isZh.value ? 'TPC-H 22 题' : 'TPC-H 22Q',
      sub: isZh.value
        ? `1 TB 冷 NVMe · ${s64TpchG.wins}/${s64TpchG.total_queries} 题胜出`
        : `1 TB Cold NVMe · ${s64TpchG.wins}/${s64TpchG.total_queries} wins`,
      gooseTimeCost: `${fmt1(s64TpchG.total_wall_s)} s · $${fmt2(s64TpchG.cost_usd)}`,
      duckTimeCost: `${fmt1(s64TpchD.total_wall_s)} s · $${fmt2(s64TpchD.cost_usd)}`,
      speedupBadge: isZh.value
        ? `快 ${fmt2(s64TpchG.wall_speedup_vs_duck ?? 1.74)}×`
        : `${fmt2(s64TpchG.wall_speedup_vs_duck ?? 1.74)}× faster`,
      gooseWidth: linearPct(s64TpchG.total_wall_s, hMax),
      duckWidth: linearPct(s64TpchD.total_wall_s, hMax),
    },
  ]
})

const clickbenchCards = computed(() => {
  const hotGooseMs = Math.round(s64CbHotG.geomean_s * 1000)
  const hotDuckMs = Math.round(s64CbHotD.geomean_s * 1000)
  const hotMax = Math.max(hotGooseMs, hotDuckMs)

  const coldGooseMs = Math.round(s64CbColdG.geomean_s * 1000)
  const coldDuckMs = Math.round(s64CbColdD.geomean_s * 1000)
  const coldMax = Math.max(coldGooseMs, coldDuckMs)

  return [
    {
      key: 'cb-hot',
      mode: isZh.value ? 'Hot-Mem 热内存缓存' : 'Hot-Mem (Page Cache)',
      wins: isZh.value ? `${s64CbHotG.wins}/43 胜` : `${s64CbHotG.wins}/43 wins`,
      gooseMs: `${hotGooseMs} ms`,
      duckMs: `${hotDuckMs} ms`,
      badge: isZh.value
        ? `快 ${fmt2(s64CbHotG.gm_speedup_vs_duck ?? 3.86)}×`
        : `${fmt2(s64CbHotG.gm_speedup_vs_duck ?? 3.86)}× faster`,
      gooseWidth: linearPct(hotGooseMs, hotMax),
      duckWidth: linearPct(hotDuckMs, hotMax),
    },
    {
      key: 'cb-cold',
      mode: isZh.value ? 'Cold-NVMe 冷盘直读' : 'Cold-NVMe (drop_caches=3)',
      wins: isZh.value ? `${s64CbColdG.wins}/43 胜` : `${s64CbColdG.wins}/43 wins`,
      gooseMs: `${coldGooseMs} ms`,
      duckMs: `${coldDuckMs} ms`,
      badge: isZh.value
        ? `快 ${fmt2(s64CbColdG.gm_speedup_vs_duck ?? 2.33)}×`
        : `${fmt2(s64CbColdG.gm_speedup_vs_duck ?? 2.33)}× faster`,
      gooseWidth: linearPct(coldGooseMs, coldMax),
      duckWidth: linearPct(coldDuckMs, coldMax),
    },
  ]
})

/* Companion Card A (128 GiB Tight Memory) Linear Widths */
const tightWallMax = Math.max(s32TpcdsG.total_wall_s, s32TpcdsD.total_wall_s)
const tightSpillMax = Math.max(s32TpcdsG.total_spill_gib, s32TpcdsD.total_spill_gib)
const tightMemoryGroups = computed(() => [
  {
    key: 'tight-wall',
    label: isZh.value ? 'TPC-DS 99 题冷读总耗时与完赛状态' : 'TPC-DS 99Q Cold Wall Time & Completion',
    gooseMeta: `GooseDB`,
    gooseVal: `${fmt1(s32TpcdsG.total_wall_s)} s · $${fmt2(s32TpcdsG.cost_usd)}`,
    gooseBadge: isZh.value
      ? `${s32TpcdsG.completed}/${s32TpcdsG.total_queries} 全过 (0 OOM)`
      : `${s32TpcdsG.completed}/${s32TpcdsG.total_queries} Passed (0 OOM)`,
    gooseBadgeTone: 'ok' as const,
    gooseWidth: linearPct(s32TpcdsG.total_wall_s, tightWallMax),
    duckMeta: `DuckDB ${pub.duckdb_version}`,
    duckVal: `${fmt1(s32TpcdsD.total_wall_s)} s · $${fmt2(s32TpcdsD.cost_usd)}`,
    duckBadge: `${s32TpcdsD.completed}/${s32TpcdsD.total_queries} (${s32TpcdsD.failed_queries[0]} OOM)`,
    duckBadgeTone: 'err' as const,
    duckWidth: linearPct(s32TpcdsD.total_wall_s, tightWallMax),
  },
  {
    key: 'tight-spill',
    label: isZh.value ? '累计 NVMe 落盘量与单查询峰值内存' : 'Total NVMe Disk Spill & Peak RSS',
    gooseMeta: isZh.value
      ? `GooseDB（峰值 ${fmt1(s32TpcdsG.peak_rss_gib)} GiB RSS）`
      : `GooseDB (${fmt1(s32TpcdsG.peak_rss_gib)} GiB peak RSS)`,
    gooseVal: isZh.value
      ? `落盘 ${fmt1(s32TpcdsG.total_spill_gib)} GiB`
      : `${fmt1(s32TpcdsG.total_spill_gib)} GiB spill`,
    gooseBadge: isZh.value ? `落盘 -${s32SpillDropPct}%` : `-${s32SpillDropPct}% spill`,
    gooseBadgeTone: 'accent' as const,
    gooseWidth: linearPct(s32TpcdsG.total_spill_gib, tightSpillMax),
    duckMeta: isZh.value
      ? `DuckDB ${pub.duckdb_version}（峰值 ${fmt1(s32TpcdsD.peak_rss_gib)} GiB RSS）`
      : `DuckDB ${pub.duckdb_version} (${fmt1(s32TpcdsD.peak_rss_gib)} GiB RSS)`,
    duckVal: isZh.value
      ? `落盘 ${fmt1(s32TpcdsD.total_spill_gib)} GiB`
      : `${fmt1(s32TpcdsD.total_spill_gib)} GiB spill`,
    duckBadge: '',
    duckBadgeTone: 'neutral' as const,
    duckWidth: linearPct(s32TpcdsD.total_spill_gib, tightSpillMax),
  },
])

/* Companion Card B (1 TB Cold S3 Scale-Out: 64 vCPU -> 128 vCPU) */
const s3ScaleGroups = computed(() => {
  const tpchMax = Math.max(d64TpchPq.total_wall_s, d128TpchPq.total_wall_s)
  const tpcdsMax = Math.max(d64TpcdsPq.total_wall_s, d128TpcdsPq.total_wall_s)
  return [
    {
      key: 's3-tpch',
      label: isZh.value ? 'TPC-H 22 题（1 TB 冷 S3 标准 Parquet）' : 'TPC-H 22Q (1 TB Cold S3 Parquet)',
      baseLabel: isZh.value ? '64 vCPU · 4 节点' : '64 vCPU · 4 workers',
      baseVal: `${fmt1(d64TpchPq.total_wall_s)} s · $${fmt2(d64TpchPq.cost_usd)}`,
      baseWidth: linearPct(d64TpchPq.total_wall_s, tpchMax),
      scaleLabel: isZh.value ? '128 vCPU · 8 节点' : '128 vCPU · 8 workers',
      scaleVal: `${fmt1(d128TpchPq.total_wall_s)} s · $${fmt2(d128TpchPq.cost_usd)}`,
      scaleBadge: isZh.value
        ? `快 ${fmt2(pub.scaling_highlights.tpch_p3_parquet_wall_speedup)}×`
        : `${fmt2(pub.scaling_highlights.tpch_p3_parquet_wall_speedup)}× faster`,
      scaleWidth: linearPct(d128TpchPq.total_wall_s, tpchMax),
    },
    {
      key: 's3-tpcds',
      label: isZh.value ? 'TPC-DS 99 题（1 TB 冷 S3 标准 Parquet）' : 'TPC-DS 99Q (1 TB Cold S3 Parquet)',
      baseLabel: isZh.value ? '64 vCPU · 4 节点' : '64 vCPU · 4 workers',
      baseVal: `${fmt1(d64TpcdsPq.total_wall_s)} s · $${fmt2(d64TpcdsPq.cost_usd)}`,
      baseWidth: linearPct(d64TpcdsPq.total_wall_s, tpcdsMax),
      scaleLabel: isZh.value ? '128 vCPU · 8 节点' : '128 vCPU · 8 workers',
      scaleVal: `${fmt1(d128TpcdsPq.total_wall_s)} s · $${fmt2(d128TpcdsPq.cost_usd)}`,
      scaleBadge: isZh.value
        ? `快 ${fmt2(pub.scaling_highlights.tpcds_p3_parquet_wall_speedup)}× · ${d128TpcdsPq.row_parity}`
        : `${fmt2(pub.scaling_highlights.tpcds_p3_parquet_wall_speedup)}× faster · ${d128TpcdsPq.row_parity}`,
      scaleWidth: linearPct(d128TpcdsPq.total_wall_s, tpcdsMax),
    },
  ]
})

/* Band 02: Core API & Guide Entry Tabs */
type ArchKey = 'cli' | 'embed' | 'workspace'
interface ArchTopology {
  key: ArchKey
  num: string
  tabTitle: string
  tabShort: string
  nodes: { k: string; v: string; s: string; core?: boolean }[]
  specs: [string, string][]
  file: string
  code: string
  foot: string
  guideLink: string
  guideLabel: string
}

const archTopologies = computed<ArchTopology[]>(() => [
  {
    key: 'cli',
    num: '01',
    tabTitle: isZh.value ? 'CLI 与开放数据 SQL' : 'CLI & Open Data SQL',
    tabShort: 'CLI / SQL',
    nodes: [
      {
        k: isZh.value ? '入口' : 'ENTRY',
        v: 'goose / goose sql',
        s: isZh.value ? 'REPL · 脚本 · JSONL' : 'REPL · Script · JSONL',
      },
      {
        k: isZh.value ? '引擎' : 'ENGINE',
        v: isZh.value ? 'GooseDB 进程内引擎' : 'GooseDB In-Process',
        s: isZh.value ? 'Rust 向量化 + 有界内存' : 'Rust SIMD + memory cap',
        core: true,
      },
      {
        k: isZh.value ? '开放格式' : 'OPEN DATA',
        v: 'Parquet / Iceberg / CSV',
        s: isZh.value ? '本地目录或 S3 / GCS / Azure' : 'Local disk or S3 / GCS / Azure',
      },
    ],
    specs: [
      [isZh.value ? '部署形态' : 'FOOTPRINT', isZh.value ? '单静态二进制' : '1 static binary'],
      [isZh.value ? '内存上限' : 'MEMORY CAP', '--memory-limit 512M'],
      [isZh.value ? '文件探查' : 'INSPECT', 'goose inspect <path>'],
    ],
    file: 'quickstart.sh',
    code: `# Query Parquet, CSV, JSONL, and Iceberg directly
goose "SELECT o_orderstatus, COUNT(*) AS n
       FROM read_parquet('./orders/*.parquet')
       GROUP BY 1 ORDER BY 1"

goose inspect ./orders.parquet`,
    foot: isZh.value ? '零安装依赖，支持 CSV / TSV / JSONL / Parquet / Iceberg' : 'Zero setup for CSV, TSV, JSONL, Parquet, and Iceberg',
    guideLink: isZh.value ? '/zh/guide/quickstart' : '/guide/quickstart',
    guideLabel: isZh.value ? '快速上手 →' : 'Quickstart →',
  },
  {
    key: 'embed',
    num: '02',
    tabTitle: isZh.value ? 'Python / Rust / C11 嵌入' : 'Python, Rust & C11 APIs',
    tabShort: isZh.value ? '嵌入式 API' : 'Embed APIs',
    nodes: [
      {
        k: isZh.value ? '宿主语言' : 'HOST',
        v: 'Python / Rust / C11',
        s: isZh.value ? 'Arrow C Stream 零拷贝' : 'Zero-copy Arrow C Stream',
      },
      {
        k: isZh.value ? '运行时' : 'RUNTIME',
        v: 'pygoose / goose-dataframe',
        s: isZh.value ? '进程内同步/流式执行' : 'In-process streaming execution',
        core: true,
      },
      {
        k: isZh.value ? '数据帧互通' : 'DATAFRAMES',
        v: 'PyArrow / Polars / pandas',
        s: isZh.value ? '零序列化开销' : 'No serialization copies',
      },
    ],
    specs: [
      ['PYTHON', 'pip install pygoose'],
      ['C11 ABI', 'goose.h / libgoose_dataframe'],
      ['INTEROP', '__arrow_c_stream__'],
    ],
    file: 'embed_pygoose.py',
    code: `import pygoose

res = pygoose.sql("""
  SELECT region, SUM(amount) AS revenue
  FROM read_parquet('./orders/*.parquet')
  GROUP BY region ORDER BY revenue DESC
""")
res.show()`,
    foot: isZh.value ? '支持 PyArrow RecordBatchReader 与 Polars 零拷贝转换' : 'Zero-copy handoff to PyArrow and Polars',
    guideLink: isZh.value ? '/zh/guide/embed/python' : '/guide/embed/python',
    guideLabel: isZh.value ? 'Python API 指南 →' : 'Python Guide →',
  },
  {
    key: 'workspace',
    num: '03',
    tabTitle: isZh.value ? 'Goosefile 与 HTTP / 集群 API' : 'Goosefile & HTTP / Flock API',
    tabShort: 'Goosefile & HTTP',
    nodes: [
      {
        k: isZh.value ? '声明配置' : 'WORKSPACE',
        v: 'Goosefile.toml',
        s: isZh.value ? 'Catalog · Profile · 凭据隔离' : 'Catalogs · Profiles · Auth',
      },
      {
        k: isZh.value ? '服务端' : 'COORDINATOR',
        v: 'goose serve + workers',
        s: isZh.value ? 'HTTP /api/v1/jobs · Web Console' : 'HTTP /api/v1/jobs · Console',
        core: true,
      },
      {
        k: isZh.value ? '客户端' : 'CLIENTS',
        v: 'CLI / Python / Go / TS',
        s: isZh.value ? '同一条 SQL 零改写扩至集群' : 'Same SQL, local to cluster',
      },
    ],
    specs: [
      ['HTTP API', 'POST /api/v1/jobs'],
      [isZh.value ? '工作区校验' : 'VALIDATION', 'goose workspace check'],
      [isZh.value ? '切换环境' : 'PROFILES', '--profile prod'],
    ],
    file: 'Goosefile.toml',
    code: `[defaults]
catalog = "lake"

[auth.s3_lake]
type = "aws_chain"
scope = "s3://my-bucket/"
region = "us-east-1"

[catalogs.lake]
type = "iceberg"
uri = "./warehouse"
read_only = false

[profiles.prod.catalogs.lake]
uri = "s3://my-bucket/warehouse"
auth = "s3_lake"`,
    foot: isZh.value ? '同一份 Goosefile 本地开发，切 --profile prod 上对象存储与集群' : 'One Goosefile for local dev and production object storage',
    guideLink: isZh.value ? '/zh/reference/workspace-dsl' : '/reference/workspace-dsl',
    guideLabel: isZh.value ? 'Workspace 参考 →' : 'Goosefile Reference →',
  },
])

const activeArchKey = ref<ArchKey>('cli')
const activeArch = computed(
  () => archTopologies.value.find((t) => t.key === activeArchKey.value) ?? archTopologies.value[0],
)
const archCopied = ref(false)
let archTimer: ReturnType<typeof setTimeout> | undefined
async function copyArchCode() {
  clearTimeout(archTimer)
  try {
    await navigator.clipboard.writeText(activeArch.value.code)
    archCopied.value = true
    archTimer = setTimeout(() => { archCopied.value = false }, 1800)
  } catch {
    archCopied.value = false
  }
}

/* Band 03: 6-Card Workflow Entrypoints */
interface InfraCard {
  num: string
  title: string
  desc: string
  meta: string
  link: string
}

const infraCards = computed<InfraCard[]>(() =>
  isZh.value
    ? [
        {
          num: '01',
          title: '60 秒跑通查询',
          desc: '安装 goose 或 pygoose，直查内置示例数据集并本地写出 Parquet / Iceberg。',
          meta: 'CLI · Sample · Parquet',
          link: '/zh/guide/quickstart',
        },
        {
          num: '02',
          title: '嵌入引擎与客户端',
          desc: '在 Rust、C11（16 个符号）、Python 中零拷贝嵌入，或用 Go / TS / curl 调用 HTTP API。',
          meta: 'Rust · C11 · Python · Go · TS',
          link: '/zh/guide/embed/python',
        },
        {
          num: '03',
          title: '在 S3 与 Iceberg 上运行 Flock',
          desc: '从单机平滑扩展到无状态多 Worker Flock，用 AWS IAM Role（aws_chain）直连对象存储。',
          meta: 'S3 · Iceberg · aws_chain',
          link: '/zh/guide/data-sources',
        },
        {
          num: '04',
          title: '生产部署',
          desc: '基于官方镜像与模板落地 Docker Compose、Kubernetes（Recreate）与 AWS ECS。',
          meta: 'Compose · K8s · AWS ECS',
          link: '/zh/guide/cluster/security-and-deployment',
        },
        {
          num: '05',
          title: '跨 Flock 共享数据',
          desc: '独立 ETL 与 BI Flock 零拷贝共享同一 Iceberg 仓库，隔离内存/缓存并安全保留快照。',
          meta: 'Zero-Copy · Isolation · OPTIMIZE',
          link: '/zh/guide/share-across-flocks',
        },
        {
          num: '06',
          title: '运维与稳定性保障',
          desc: '80% 内存包络与自动落盘、worker drain/undrain、/metrics 鉴权与 v1.0 稳定性契约。',
          meta: '80% RAM · Metrics · v1.0',
          link: '/zh/guide/cluster/operations-runbook',
        },
      ]
    : [
        {
          num: '01',
          title: 'Query in 60 seconds',
          desc: 'Install goose or pygoose, query built-in datasets, and write Parquet or Iceberg locally.',
          meta: 'CLI · Samples · Parquet',
          link: '/guide/quickstart',
        },
        {
          num: '02',
          title: 'Embed the engine',
          desc: 'Embed zero-copy Arrow execution in Rust, C11 (16 symbols), or Python, or call HTTP from Go, TS, or curl.',
          meta: 'Rust · C11 · Python · Go · TS',
          link: '/guide/embed/python',
        },
        {
          num: '03',
          title: 'Run a Flock on S3 & Iceberg',
          desc: 'Scale from one node to a stateless multi-worker Flock using Goosefile.toml and AWS IAM Role (aws_chain).',
          meta: 'S3 · Iceberg · aws_chain',
          link: '/guide/data-sources',
        },
        {
          num: '04',
          title: 'Deploy',
          desc: 'Ship with official manifests for Docker Compose, Kubernetes (Recreate), and AWS ECS plus Bearer / OIDC auth.',
          meta: 'Compose · K8s · AWS ECS',
          link: '/guide/cluster/security-and-deployment',
        },
        {
          num: '05',
          title: 'Share data across Flocks',
          desc: 'Connect separate ETL and BI Flocks to one Iceberg warehouse with zero copy, isolated caches, and safe snapshot retention.',
          meta: 'Zero-Copy · Isolation · OPTIMIZE',
          link: '/guide/share-across-flocks',
        },
        {
          num: '06',
          title: 'Operate and trust it',
          desc: '80% RAM envelope with spill, worker drain/undrain, scoped /metrics, key rotation, and v1.0 stability guarantees.',
          meta: '80% RAM · Metrics · v1.0',
          link: '/guide/cluster/operations-runbook',
        },
      ],
)
</script>

<template>
  <div class="v2-home">
    <!-- Hero + Above-the-Fold 3-Metric Benchmark Proof Strip -->
    <section class="v2-hero" aria-labelledby="home-heading">
      <div class="v2-hero-main">
        <div class="v2-hero-photo" aria-hidden="true">
          <img
            :src="withBase('/brand/hero-chiaroscuro-light.webp')"
            class="v2-hero-img light-only"
            width="1344"
            height="756"
            alt=""
          />
          <img
            :src="withBase('/brand/hero-chiaroscuro-dark.webp')"
            class="v2-hero-img v2-hero-img-dark dark-only"
            width="1024"
            height="1024"
            alt=""
          />
        </div>

        <div class="v2-hero-stage">
          <div class="v2-hero-copy">
            <span class="v2-kicker">
              <span class="v2-kicker-dot" aria-hidden="true" />
              {{ isZh ? '开源 RUST SQL 引擎' : 'RUST ANALYTICAL SQL ENGINE' }}
            </span>
            <h1 id="home-heading" class="v2-hero-h1">
              <template v-if="isZh">
                极速分析 SQL，<br />直查开放数据<span class="v2-accent-dot">。</span>
              </template>
              <template v-else>
                Fast SQL for<br />open data<span class="v2-accent-dot">.</span>
              </template>
            </h1>
            <p class="v2-hero-sub">
              {{
                isZh
                  ? '单机进程内直查 Parquet 与 Iceberg，同一条 SQL 无缝扩至无状态鹅群。'
                  : 'Query Parquet & Iceberg in-process, or run the same SQL across a stateless flock.'
              }}
            </p>
            <div class="v2-hero-actions">
              <a :href="withBase(isZh ? '/zh/guide/quickstart' : '/guide/quickstart')" class="btn-goosedb-primary v2-btn-lg v2-btn-primary-cta">
                {{ isZh ? '快速上手' : 'Get Started' }} <span aria-hidden="true">→</span>
              </a>
              <a :href="withBase(isZh ? '/zh/reference/' : '/reference/')" class="v2-btn-outline">
                {{ isZh ? 'API 参考' : 'API Reference' }}
              </a>
              <a
                href="https://github.com/GeeseLabs/GooseDB"
                class="v2-btn-outline"
                target="_blank"
                rel="noopener noreferrer"
              >
                <svg class="v2-gh-icon" viewBox="0 0 16 16" fill="currentColor" aria-hidden="true">
                  <path
                    d="M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17.55-.38 0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68-.52-.01-.53.63-.01 1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82.64-.18 1.32-.27 2-.27s1.36.09 2 .27c1.53-1.04 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93-.01 2.2 0 .21.15.46.55.38A8.01 8.01 0 0 0 16 8c0-4.42-3.58-8-8-8Z"
                  />
                </svg>
                GitHub <span aria-hidden="true">↗</span>
              </a>
            </div>
            <div class="v2-hero-note">
              <button type="button" class="v2-pip-pill" @click="copyPip" :title="isZh ? '点击复制' : 'Click to copy'">
                <span class="v2-pip-cmd">
                  <span class="v2-pip-prompt" aria-hidden="true">$</span>
                  <code>pip install pygoose</code>
                </span>
                <span class="v2-pip-state">{{ pipCopied ? (isZh ? '已复制' : 'Copied') : (isZh ? '复制' : 'Copy') }}</span>
              </button>
            </div>
          </div>
        </div>
      </div>

      <!-- 3-Metric Benchmark Proof Strip at the Fold -->
      <div class="v2-proof-strip">
        <div class="v2-proof-grid">
          <a
            v-for="item in heroProofMetrics"
            :key="item.eyebrow"
            href="#benchmarks"
            class="v2-proof-cell"
          >
            <div class="v2-proof-eyebrow">
              <span>{{ item.eyebrow }}</span>
              <span class="v2-proof-jump" aria-hidden="true">↓</span>
            </div>
            <div class="v2-proof-main">
              <strong class="v2-proof-num">{{ item.headline }}</strong>
              <span class="v2-proof-pill">{{ item.pill }}</span>
            </div>
            <p class="v2-proof-detail">{{ item.detail }}</p>
          </a>
        </div>
      </div>
    </section>

    <!-- Band 01: At-a-Glance Unified Visual Benchmark Scoreboard -->
    <section id="benchmarks" class="v2-band v2-band-bench" aria-labelledby="bench-heading">
      <div class="v2-wrap">
        <div class="v2-band-head">
          <div>
            <span class="v2-kicker">{{ isZh ? '01 · 性能基准实测' : '01 · BENCHMARKS' }}</span>
            <h2 id="bench-heading" class="v2-band-h2">
              {{
                isZh
                  ? '1 TB 开放数据实测，耗时与云账单一目了然。'
                  : '1 TB open-data benchmarks, clear at a glance.'
              }}
            </h2>
          </div>
          <div class="v2-head-links">
            <a :href="withBase(isZh ? '/zh/benchmarks/' : '/benchmarks/')" class="v2-band-link">
              {{ isZh ? '完整 121 题基准矩阵 →' : 'Full 121-query matrix →' }}
            </a>
            <a :href="withBase(isZh ? '/zh/benchmarks/reproduce' : '/benchmarks/reproduce')" class="v2-band-link v2-band-link-muted">
              {{ isZh ? '复现脚本 →' : 'Reproduce →' }}
            </a>
          </div>
        </div>

        <!-- Primary Full-Width Panel: 1 TB Cold NVMe Head-to-Head (64 vCPU / 256 GiB) -->
        <article class="sb-card sb-card-primary" aria-labelledby="sb-primary-title">
          <header class="sb-card-head">
            <div class="sb-card-title-wrap">
              <span class="sb-eyebrow">
                {{
                  isZh
                    ? '单机冷读正面对决 · 1× AWS m8gd.16xlarge (64 vCPU / 256 GiB) · Parquet · 零手调'
                    : 'SINGLE-NODE HEAD-TO-HEAD · 1× AWS m8gd.16xlarge (64 vCPU / 256 GiB) · Parquet · Zero Tuning'
                }}
              </span>
              <h3 id="sb-primary-title" class="sb-card-h3">
                {{
                  isZh
                    ? `1 TB 冷 NVMe 耗时与云账单 — GooseDB vs DuckDB ${pub.duckdb_version}`
                    : `1 TB Cold NVMe — GooseDB vs DuckDB ${pub.duckdb_version}`
                }}
              </h3>
            </div>
            <div class="sb-legend" :aria-label="isZh ? '图例' : 'Chart legend'">
              <span class="sb-legend-item">
                <i class="sb-swatch is-goose" aria-hidden="true" />GooseDB {{ pub.goose_revision }}
              </span>
              <span class="sb-legend-item">
                <i class="sb-swatch is-peer" aria-hidden="true" />DuckDB {{ pub.duckdb_version }}
              </span>
              <span class="sb-scale-note">
                {{ isZh ? '0 起点线性比例 · 条越短越快越省' : '0-based linear scale · shorter = faster & cheaper' }}
              </span>
            </div>
          </header>

          <!-- 1 TB Analytical Suites: Total Wall Time (s) & AWS On-Demand Cost ($) -->
          <div class="sb-wall-list">
            <div
              v-for="row in primaryWallRows"
              :key="row.key"
              class="sb-suite-row"
              :class="{ 'is-featured': row.featured }"
            >
              <div class="sb-suite-info">
                <div class="sb-suite-title">{{ row.title }}</div>
                <div class="sb-suite-sub">{{ row.sub }}</div>
              </div>

              <div class="sb-pair">
                <div class="sb-bar-line">
                  <span class="sb-engine is-goose">GooseDB</span>
                  <div class="sb-track" :class="{ 'is-tall': row.featured }">
                    <div class="sb-fill is-goose" :style="{ width: row.gooseWidth }" />
                  </div>
                  <div class="sb-readout">
                    <strong class="sb-val is-goose">{{ row.gooseTimeCost }}</strong>
                    <span class="sb-badge is-accent">{{ row.speedupBadge }}</span>
                  </div>
                </div>

                <div class="sb-bar-line">
                  <span class="sb-engine is-peer">DuckDB {{ pub.duckdb_version }}</span>
                  <div class="sb-track" :class="{ 'is-tall': row.featured }">
                    <div class="sb-fill is-peer" :style="{ width: row.duckWidth }" />
                  </div>
                  <div class="sb-readout">
                    <span class="sb-val is-peer">{{ row.duckTimeCost }}</span>
                  </div>
                </div>
              </div>
            </div>
          </div>

          <!-- ClickBench 43Q (100M rows) Sub-Band — Explicit ms/query Geomean Unit -->
          <div class="sb-cb-band">
            <div class="sb-cb-head">
              <span class="sb-cb-kicker">
                {{
                  isZh
                    ? 'CLICKBENCH 43 题（1 亿行）· 单题几何平均延迟（ms / 题，独立于上方总耗时 s）'
                    : 'CLICKBENCH 43Q (100M ROWS) · Per-query geomean latency (ms/query — separate from total wall time s)'
                }}
              </span>
            </div>
            <div class="sb-cb-grid">
              <div v-for="cb in clickbenchCards" :key="cb.key" class="sb-cb-cell">
                <div class="sb-cb-top">
                  <div>
                    <strong class="sb-cb-mode">{{ cb.mode }}</strong>
                    <span class="sb-cb-wins">{{ cb.wins }}</span>
                  </div>
                  <span class="sb-badge is-accent">{{ cb.badge }}</span>
                </div>

                <div class="sb-mini-pair">
                  <div class="sb-mini-line">
                    <span class="sb-engine is-goose">GooseDB</span>
                    <div class="sb-track is-compact">
                      <div class="sb-fill is-goose" :style="{ width: cb.gooseWidth }" />
                    </div>
                    <strong class="sb-mini-val is-goose">{{ cb.gooseMs }}</strong>
                  </div>
                  <div class="sb-mini-line">
                    <span class="sb-engine is-peer">DuckDB {{ pub.duckdb_version }}</span>
                    <div class="sb-track is-compact">
                      <div class="sb-fill is-peer" :style="{ width: cb.duckWidth }" />
                    </div>
                    <span class="sb-mini-val is-peer">{{ cb.duckMs }}</span>
                  </div>
                </div>
              </div>
            </div>
          </div>
        </article>

        <!-- Two Companion Scoreboard Cards: Tight Memory (128 GiB) + Cold S3 Elastic Scale-Out -->
        <div class="sb-companion-grid">
          <!-- Companion Card A: 1 TB Under Tight Memory (1× m8gd.8xlarge, 32 vCPU / 128 GiB) -->
          <article class="sb-card sb-card-sub" aria-labelledby="sb-tight-title">
            <header class="sb-sub-head">
              <span class="sb-eyebrow">
                {{
                  isZh
                    ? '有界内存压测 · 1× AWS m8gd.8xlarge (32 vCPU / 128 GiB)'
                    : 'TIGHT MEMORY · 1× AWS m8gd.8xlarge (32 vCPU / 128 GiB RAM)'
                }}
              </span>
              <h3 id="sb-tight-title" class="sb-sub-h3">
                {{
                  isZh
                    ? '128 GiB 紧内存跑 1 TB TPC-DS（99 题冷读）'
                    : '1 TB Under Tight Memory (TPC-DS 99Q Cold)'
                }}
              </h3>
            </header>

            <div class="sb-sub-body">
              <div v-for="grp in tightMemoryGroups" :key="grp.key" class="sb-sub-group">
                <div class="sb-sub-label">{{ grp.label }}</div>

                <div class="sb-stack-item">
                  <div class="sb-stack-meta">
                    <span class="sb-engine is-goose">{{ grp.gooseMeta }}</span>
                    <span class="sb-stack-nums">
                      <strong class="sb-val is-goose">{{ grp.gooseVal }}</strong>
                      <span class="sb-badge" :class="`is-${grp.gooseBadgeTone}`">{{ grp.gooseBadge }}</span>
                    </span>
                  </div>
                  <div class="sb-track is-compact">
                    <div class="sb-fill is-goose" :style="{ width: grp.gooseWidth }" />
                  </div>
                </div>

                <div class="sb-stack-item">
                  <div class="sb-stack-meta">
                    <span class="sb-engine is-peer">{{ grp.duckMeta }}</span>
                    <span class="sb-stack-nums">
                      <span class="sb-val is-peer">{{ grp.duckVal }}</span>
                      <span v-if="grp.duckBadge" class="sb-badge" :class="`is-${grp.duckBadgeTone}`">
                        {{ grp.duckBadge }}
                      </span>
                    </span>
                  </div>
                  <div class="sb-track is-compact">
                    <div class="sb-fill is-peer" :style="{ width: grp.duckWidth }" />
                  </div>
                </div>
              </div>
            </div>

            <footer class="sb-sub-foot">
              <span class="sb-foot-summary">
                {{
                  isZh
                    ? `总耗时快 ${fmt2(s32TpcdsG.wall_speedup_vs_duck ?? 1.45)}× · 几何平均快 ${fmt2(s32TpcdsG.gm_speedup_vs_duck ?? 1.57)}× · 落盘少 ${s32SpillDropPct}%`
                    : `${fmt2(s32TpcdsG.wall_speedup_vs_duck ?? 1.45)}× faster wall · ${fmt2(s32TpcdsG.gm_speedup_vs_duck ?? 1.57)}× geomean · -${s32SpillDropPct}% spill`
                }}
              </span>
            </footer>
          </article>

          <!-- Companion Card B: 1 TB Cold S3 Elastic Scale-Out (64 vCPU -> 128 vCPU) -->
          <article class="sb-card sb-card-sub" aria-labelledby="sb-s3-title">
            <header class="sb-sub-head">
              <span class="sb-eyebrow">
                {{
                  isZh
                    ? '弹性扩展 · AWS m8gd.4xlarge 集群 · 直读冷 S3 标准 Parquet'
                    : 'ELASTIC SCALE-OUT · AWS m8gd.4xlarge Flock · Direct Cold S3 Parquet'
                }}
              </span>
              <h3 id="sb-s3-title" class="sb-sub-h3">
                {{
                  isZh
                    ? '1 TB 冷 S3 无状态集群扩展（64 → 128 vCPU）'
                    : '1 TB Cold S3 Elastic Scale-Out (64 → 128 vCPU)'
                }}
              </h3>
            </header>

            <div class="sb-sub-body">
              <div v-for="grp in s3ScaleGroups" :key="grp.key" class="sb-sub-group">
                <div class="sb-sub-label">{{ grp.label }}</div>

                <div class="sb-stack-item">
                  <div class="sb-stack-meta">
                    <span class="sb-engine is-peer">{{ grp.baseLabel }}</span>
                    <span class="sb-stack-nums">
                      <span class="sb-val is-peer">{{ grp.baseVal }}</span>
                    </span>
                  </div>
                  <div class="sb-track is-compact">
                    <div class="sb-fill is-peer" :style="{ width: grp.baseWidth }" />
                  </div>
                </div>

                <div class="sb-stack-item">
                  <div class="sb-stack-meta">
                    <span class="sb-engine is-teal">{{ grp.scaleLabel }}</span>
                    <span class="sb-stack-nums">
                      <strong class="sb-val is-ink">{{ grp.scaleVal }}</strong>
                      <span class="sb-badge is-teal">{{ grp.scaleBadge }}</span>
                    </span>
                  </div>
                  <div class="sb-track is-compact">
                    <div class="sb-fill is-teal" :style="{ width: grp.scaleWidth }" />
                  </div>
                </div>
              </div>
            </div>

            <footer class="sb-sub-foot">
              <span class="sb-foot-summary">
                {{
                  isZh
                    ? `实验性 .goose 格式（128 核冷 S3 TPC-H）：${fmt1(d128TpchGs.total_wall_s)} s · $${fmt2(d128TpchGs.cost_usd)} · 0 落盘`
                    : `Experimental .goose (128 vCPU S3 TPC-H): ${fmt1(d128TpchGs.total_wall_s)} s · $${fmt2(d128TpchGs.cost_usd)} · 0 spill`
                }}
              </span>
            </footer>
          </article>
        </div>

        <!-- Scannable 1-Line Methodology & Honest Caveat Footer -->
        <div class="sb-methodology">
          <p class="sb-method-text">
            <template v-if="isZh">
              <strong>实测口径：</strong>AWS Graviton4 m8gd · {{ pub.region }} 按需计费 ·
              <code>drop_caches=3</code> 冷跑 · 默认 {{ pub.health_gate.worker_memory_budget_pct }}% 自动内存 ·
              100% 行一致 · 64c 下 DuckDB {{ pub.duckdb_version }} 胜
              {{ s64Run.summary.all.duck_wins }}/{{ s64Run.summary.all.total_queries }} 题。
            </template>
            <template v-else>
              <strong>Methodology:</strong> AWS Graviton4 m8gd · {{ pub.region }} On-Demand ·
              <code>drop_caches=3</code> cold runs · {{ pub.health_gate.worker_memory_budget_pct }}% auto RAM ·
              100% row parity · DuckDB {{ pub.duckdb_version }} wins
              {{ s64Run.summary.all.duck_wins }}/{{ s64Run.summary.all.total_queries }} on 64c.
            </template>
          </p>
          <a :href="withBase(isZh ? '/zh/benchmarks/' : '/benchmarks/')" class="v2-band-link">
            {{ isZh ? '完整基准文档 →' : 'Full benchmark docs →' }}
          </a>
        </div>
      </div>
    </section>

    <!-- Band 02: Core APIs & Guides -->
    <section class="v2-band" aria-labelledby="arch-heading">
      <div class="v2-wrap">
        <div class="v2-band-head">
          <div>
            <span class="v2-kicker">{{ isZh ? '02 · 核心接口' : '02 · CORE APIS' }}</span>
            <h2 id="arch-heading" class="v2-band-h2">
              {{ isZh ? '一套引擎，核心接口直达。' : 'One engine, direct core APIs.' }}
            </h2>
          </div>
          <a :href="withBase(isZh ? '/zh/reference/' : '/reference/')" class="v2-band-link">
            {{ isZh ? '完整 API 参考 →' : 'Full Reference →' }}
          </a>
        </div>

        <div class="v2-arch-shell">
          <div class="v2-arch-tabs" role="tablist" :aria-label="isZh ? '运行拓扑' : 'Execution topologies'">
            <button
              v-for="topo in archTopologies"
              :key="topo.key"
              type="button"
              role="tab"
              class="v2-arch-tab"
              :class="{ active: activeArchKey === topo.key }"
              :aria-selected="activeArchKey === topo.key"
              @click="activeArchKey = topo.key; archCopied = false"
            >
              <span class="v2-arch-num">{{ topo.num }}</span>
              <span class="v2-arch-title v2-arch-title-full">{{ topo.tabTitle }}</span>
              <span class="v2-arch-title v2-arch-title-short">{{ topo.tabShort }}</span>
            </button>
          </div>

          <div class="v2-arch-body">
            <div class="v2-arch-diagram">
              <div class="v2-arch-nodes">
                <template v-for="(node, idx) in activeArch.nodes" :key="node.v">
                  <div class="v2-arch-node" :class="{ 'is-core': node.core }">
                    <div class="v2-arch-node-k">{{ node.k }}</div>
                    <div class="v2-arch-node-v">{{ node.v }}</div>
                    <div class="v2-arch-node-s">{{ node.s }}</div>
                  </div>
                  <span v-if="idx < activeArch.nodes.length - 1" class="v2-arch-arrow" aria-hidden="true">→</span>
                </template>
              </div>
              <div class="v2-arch-specs">
                <div v-for="[k, v] in activeArch.specs" :key="k">
                  <div class="v2-arch-spec-k">{{ k }}</div>
                  <div class="v2-arch-spec-v">{{ v }}</div>
                </div>
              </div>
            </div>

            <div class="v2-arch-code">
              <div class="v2-arch-code-head">
                <span class="v2-code-led"><i aria-hidden="true" />{{ activeArch.file }}</span>
                <button type="button" class="v2-code-copy" @click="copyArchCode">
                  {{ archCopied ? (isZh ? '已复制' : 'Copied') : (isZh ? '复制' : 'Copy') }}
                </button>
              </div>
              <pre class="v2-arch-pre"><code>{{ activeArch.code }}</code></pre>
              <div class="v2-arch-code-foot">
                <span>{{ activeArch.foot }}</span>
                <a :href="withBase(activeArch.guideLink)">{{ activeArch.guideLabel }}</a>
              </div>
            </div>
          </div>
        </div>
      </div>
    </section>

    <!-- Band 03: 6-Card Workflow Entrypoints -->
    <section class="v2-band" aria-labelledby="infra-heading">
      <div class="v2-wrap">
        <div class="v2-band-head">
          <div>
            <span class="v2-kicker">{{ isZh ? '03 · 常用工程入口' : '03 · START BY WORKFLOW' }}</span>
            <h2 id="infra-heading" class="v2-band-h2">
              {{ isZh ? '六条路径，从笔记本直达生产集群。' : 'Six paths from laptop to production Flock.' }}
            </h2>
          </div>
          <a :href="withBase(isZh ? '/zh/guide/' : '/guide/')" class="v2-band-link">
            {{ isZh ? '全部使用指南 →' : 'All Guides →' }}
          </a>
        </div>

        <div class="v2-infra-grid">
          <a
            v-for="card in infraCards"
            :key="card.num"
            :href="withBase(card.link)"
            class="v2-infra-card"
          >
            <div class="v2-infra-card-top">
              <span class="v2-infra-num">{{ card.num }}</span>
              <span class="v2-infra-arrow" aria-hidden="true">→</span>
            </div>
            <h3 class="v2-infra-title">{{ card.title }}</h3>
            <p class="v2-infra-desc">{{ card.desc }}</p>
            <span class="v2-infra-meta">{{ card.meta }}</span>
          </a>
        </div>
      </div>
    </section>

    <!-- Architectural Footer -->
    <footer class="v2-footer" :aria-label="isZh ? '站点页脚' : 'Site footer'">
      <div class="v2-wrap">
        <div class="v2-footer-grid">
          <div class="v2-footer-brand">
            <img :src="withBase('/brand/goosedb-lockup-dark.svg')" class="dark-only" height="28" alt="GooseDB by GeeseLabs" />
            <img :src="withBase('/lockup-horizontal.svg')" class="light-only" height="28" alt="GooseDB by GeeseLabs" />
            <p class="v2-footer-tagline">
              {{
                isZh
                  ? '开源 Rust 分析型 SQL 引擎 · Apache-2.0。'
                  : 'Rust analytical SQL engine · Apache-2.0.'
              }}
            </p>
            <div class="v2-footer-rss">
              <a :href="withBase(isZh ? '/zh/feed.xml' : '/feed.xml')" class="v2-band-link">RSS</a>
              <span aria-hidden="true">·</span>
              <a :href="withBase('/skill.md')" target="_blank" rel="noopener noreferrer">skill.md</a>
              <span aria-hidden="true">·</span>
              <a :href="withBase('/llms.txt')" target="_blank" rel="noopener noreferrer">llms.txt</a>
            </div>
          </div>

          <div class="v2-footer-col">
            <h4>{{ isZh ? '开发者' : 'DEVELOPERS' }}</h4>
            <a :href="withBase(isZh ? '/zh/guide/quickstart' : '/guide/quickstart')">{{ isZh ? '快速上手' : 'Quickstart' }}</a>
            <a :href="withBase(isZh ? '/zh/guide/embed/python' : '/guide/embed/python')">Python (pygoose)</a>
            <a :href="withBase(isZh ? '/zh/guide/share-across-flocks' : '/guide/share-across-flocks')">{{ isZh ? '跨 Flock 共享' : 'Share across Flocks' }}</a>
            <a :href="withBase(isZh ? '/zh/guide/cluster/operations-runbook' : '/guide/cluster/operations-runbook')">{{ isZh ? '集群运维手册' : 'Operations Runbook' }}</a>
          </div>

          <div class="v2-footer-col">
            <h4>{{ isZh ? '引擎与规范' : 'ENGINE & SPECS' }}</h4>
            <a :href="withBase(isZh ? '/zh/architecture/' : '/architecture/')">{{ isZh ? '系统架构' : 'Architecture' }}</a>
            <a :href="withBase(isZh ? '/zh/benchmarks/' : '/benchmarks/')">{{ isZh ? '性能基准' : 'Benchmarks' }}</a>
            <a :href="withBase(isZh ? '/zh/reference/' : '/reference/')">{{ isZh ? 'SQL 参考手册' : 'SQL Reference' }}</a>
            <a :href="withBase(isZh ? '/zh/reference/stability' : '/reference/stability')">{{ isZh ? 'v1.0 稳定性' : 'v1.0 Stability' }}</a>
          </div>

          <div class="v2-footer-col">
            <h4>{{ isZh ? '社区与项目' : 'PROJECT' }}</h4>
            <a :href="withBase(isZh ? '/zh/blog/' : '/blog/')">{{ isZh ? '技术博客' : 'Engineering Blog' }}</a>
            <a :href="withBase(isZh ? '/zh/contributing/' : '/contributing/')">{{ isZh ? '参与贡献' : 'Contributing' }}</a>
            <a href="https://github.com/GeeseLabs/GooseDB" target="_blank" rel="noopener noreferrer">GitHub ↗</a>
            <a href="https://github.com/GeeseLabs/goose-design" target="_blank" rel="noopener noreferrer">Design System ↗</a>
          </div>
        </div>
      </div>
    </footer>
  </div>
</template>

<style scoped>
.v2-home {
  --sb-peer-fill: rgba(90, 98, 112, 0.36);
  --sb-peer-border: rgba(90, 98, 112, 0.62);
  --sb-track-tick: rgba(17, 19, 24, 0.065);
  overflow-x: clip;
  background: var(--bg);
  color: var(--ink);
}

:global(html.dark) .v2-home {
  --sb-peer-fill: rgba(154, 161, 174, 0.28);
  --sb-peer-border: rgba(154, 161, 174, 0.54);
  --sb-track-tick: rgba(242, 243, 245, 0.065);
}

.v2-wrap {
  max-width: 1220px;
  margin: 0 auto;
  padding: 0 clamp(18px, 3.8vw, 36px);
}

.v2-kicker {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  font-family: var(--font-sans);
  font-size: 11.5px;
  font-weight: 600;
  letter-spacing: 0.08em;
  text-transform: uppercase;
  color: var(--brand-text);
}

.v2-kicker-dot {
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: var(--beak);
  flex-shrink: 0;
}

/* Hero + Above-the-Fold 3-Metric Proof Strip */
.v2-hero {
  position: relative;
  border-bottom: 1px solid var(--border);
  background: var(--hero-fade, #F7F7F2);
  overflow: hidden;
}

.v2-hero-main {
  position: relative;
  overflow: hidden;
}

.v2-hero-photo {
  position: absolute;
  inset: 0;
  max-width: 1320px;
  margin: 0 auto;
  z-index: 0;
  pointer-events: none;
  overflow: hidden;
}

.v2-hero-img {
  position: absolute;
  right: clamp(0px, 2.5vw, 36px);
  bottom: 0;
  width: auto;
  height: 100%;
  max-height: 440px;
  max-width: none;
  object-fit: contain;
  object-position: right bottom;
  display: block;
  -webkit-mask-image: linear-gradient(90deg, transparent 0%, #000 18%, #000 94%, transparent 100%);
  mask-image: linear-gradient(90deg, transparent 0%, #000 18%, #000 94%, transparent 100%);
}

.v2-hero-img-dark {
  object-fit: contain;
  object-position: right bottom;
  background: #0C0D0F;
  -webkit-mask-image: linear-gradient(90deg, transparent 0%, #000 10%, #000 94%, transparent 100%);
  mask-image: linear-gradient(90deg, transparent 0%, #000 10%, #000 94%, transparent 100%);
}

.v2-hero-photo::after {
  content: '';
  position: absolute;
  inset: 0;
  background: linear-gradient(
    90deg,
    var(--hero-fade) 0%,
    color-mix(in srgb, var(--hero-fade) 94%, transparent) 40%,
    color-mix(in srgb, var(--hero-fade) 18%, transparent) 56%,
    transparent 68%
  );
}

.v2-hero-stage {
  position: relative;
  z-index: 2;
  max-width: 1220px;
  margin: 0 auto;
  min-height: 416px;
  padding: 0 clamp(18px, 3.8vw, 36px);
  display: grid;
  grid-template-columns: minmax(0, 1.08fr) minmax(0, 0.92fr);
  align-items: center;
}

.v2-hero-copy {
  padding: clamp(30px, 3.6vw, 44px) 0;
  max-width: 560px;
}

.v2-hero-h1 {
  margin: 12px 0 14px;
  font-family: var(--font-display);
  font-size: clamp(40px, 4.9vw, 64px);
  font-weight: 800;
  line-height: 1.02;
  letter-spacing: -0.042em;
  color: var(--ink);
}

.v2-accent-dot {
  color: var(--beak);
}

.v2-hero-sub {
  margin: 0 0 22px;
  font-size: clamp(15.5px, 1.3vw, 17.5px);
  line-height: 1.56;
  color: var(--ink-2);
  max-width: 44ch;
}

.v2-hero-actions {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 10px;
}

.v2-btn-lg {
  min-height: 42px;
  padding: 9px 18px;
  font-size: 14px;
  text-decoration: none;
}

.v2-btn-outline {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  min-height: 42px;
  padding: 9px 16px;
  border-radius: var(--radius-md);
  border: 1px solid var(--border-strong);
  background: var(--surface);
  color: var(--ink);
  font-family: var(--font-sans);
  font-size: 14px;
  font-weight: 600;
  text-decoration: none;
  transition: border-color 140ms ease, background-color 140ms ease;
}

.v2-btn-outline:hover {
  border-color: var(--ink);
  background: var(--surface-hover);
}

.v2-gh-icon {
  width: 15px;
  height: 15px;
  flex-shrink: 0;
}

.v2-hero-note {
  margin-top: 14px;
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 10px;
}

.v2-pip-pill {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  padding: 5px 11px;
  border-radius: 5px;
  border: 1px solid var(--border);
  background: var(--surface);
  color: var(--ink);
  cursor: pointer;
  transition: border-color 140ms ease;
}

.v2-pip-pill:hover {
  border-color: var(--accent);
}

.v2-pip-cmd {
  display: inline-flex;
  align-items: center;
  gap: 7px;
  min-width: 0;
}

.v2-pip-prompt {
  font-family: var(--font-mono);
  font-size: 12px;
  font-weight: 700;
  color: var(--brand-text);
  user-select: none;
}

.v2-pip-pill code {
  font-family: var(--font-mono);
  font-size: 12px;
  background: transparent;
  padding: 0;
  color: var(--ink);
}

.v2-pip-state {
  font-family: var(--font-sans);
  font-size: 11.5px;
  font-weight: 600;
  color: var(--brand-text);
  flex-shrink: 0;
}

/* 3-Metric Benchmark Proof Strip at Bottom of Hero */
.v2-proof-strip {
  position: relative;
  z-index: 2;
  border-top: 1px solid var(--border);
  background: var(--surface);
}

.v2-proof-grid {
  max-width: 1220px;
  margin: 0 auto;
  padding: 0 clamp(18px, 3.8vw, 36px);
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
}

.v2-proof-cell {
  display: flex;
  flex-direction: column;
  gap: 3px;
  padding: 14px 22px;
  border-right: 1px solid var(--border);
  color: var(--ink);
  text-decoration: none;
  transition: background-color 140ms ease;
}

.v2-proof-cell:first-child { padding-left: 0; }
.v2-proof-cell:last-child { border-right: 0; padding-right: 0; }

.v2-proof-cell:hover {
  background: var(--surface-subtle);
}

.v2-proof-eyebrow {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  font-family: var(--font-mono);
  font-size: 10.5px;
  font-weight: 600;
  letter-spacing: 0.05em;
  color: var(--ink-muted);
}

.v2-proof-jump {
  color: var(--brand-text);
  font-weight: 700;
  transition: transform 140ms ease;
}

.v2-proof-cell:hover .v2-proof-jump {
  transform: translateY(2px);
}

.v2-proof-main {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px;
}

.v2-proof-num {
  font-family: var(--font-mono);
  font-size: 17px;
  font-weight: 700;
  letter-spacing: -0.02em;
  font-variant-numeric: tabular-nums;
  color: var(--ink);
}

.v2-proof-pill {
  display: inline-flex;
  align-items: center;
  padding: 1px 7px;
  border-radius: 3px;
  background: var(--accent-soft);
  color: var(--brand-text);
  font-family: var(--font-mono);
  font-size: 11px;
  font-weight: 700;
  white-space: nowrap;
}

.v2-proof-detail {
  margin: 0;
  font-family: var(--font-mono);
  font-size: 11.5px;
  line-height: 1.45;
  font-variant-numeric: tabular-nums;
  color: var(--ink-2);
}

/* Shared Bands */
.v2-band {
  padding: clamp(46px, 5.4vw, 72px) 0;
  border-bottom: 1px solid var(--border);
}

.v2-band-bench {
  padding-top: clamp(36px, 4.2vw, 52px);
}

.v2-band-head {
  display: flex;
  flex-wrap: wrap;
  align-items: flex-end;
  justify-content: space-between;
  gap: 12px 20px;
  margin-bottom: 22px;
}

.v2-band-h2 {
  margin: 6px 0 0;
  padding: 0;
  border: 0;
  font-family: var(--font-display);
  font-size: clamp(24px, 2.7vw, 34px);
  font-weight: 700;
  letter-spacing: -0.032em;
  line-height: 1.14;
  color: var(--ink);
}

.v2-head-links {
  display: inline-flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 16px;
}

.v2-band-link {
  font-size: 13.5px;
  font-weight: 600;
  color: var(--brand-text);
  text-decoration: none;
  white-space: nowrap;
}

.v2-band-link:hover {
  text-decoration: underline;
  text-underline-offset: 3px;
}

.v2-band-link-muted {
  color: var(--ink-2);
}

/* =========================================================================
 * Band 01: At-a-Glance Unified Visual Benchmark Scoreboard
 * ========================================================================= */
.sb-card {
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  background: var(--surface);
  overflow: hidden;
}

.sb-card-primary {
  border-top: 2px solid var(--gl-accent);
}

.sb-card-head {
  display: flex;
  flex-wrap: wrap;
  align-items: flex-end;
  justify-content: space-between;
  gap: 12px 20px;
  padding: 16px 24px;
  border-bottom: 1px solid var(--border);
  background: var(--surface-subtle);
}

.sb-eyebrow {
  display: block;
  font-family: var(--font-mono);
  font-size: 10.5px;
  font-weight: 600;
  letter-spacing: 0.04em;
  color: var(--ink-muted);
}

.sb-card-h3 {
  margin: 4px 0 0;
  font-family: var(--font-display);
  font-size: clamp(16.5px, 1.6vw, 19.5px);
  font-weight: 700;
  letter-spacing: -0.02em;
  line-height: 1.25;
  color: var(--ink);
}

.sb-legend {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 10px 16px;
  font-family: var(--font-mono);
  font-size: 11.5px;
  color: var(--ink-2);
}

.sb-legend-item {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  font-weight: 600;
}

.sb-swatch {
  display: inline-block;
  width: 11px;
  height: 11px;
  border-radius: 2px;
  flex-shrink: 0;
}

.sb-swatch.is-goose {
  background: var(--gl-accent);
}

.sb-swatch.is-peer {
  background: var(--sb-peer-fill);
  border: 1px solid var(--sb-peer-border);
}

.sb-scale-note {
  color: var(--ink-muted);
  font-size: 11px;
}

/* Primary 1 TB Cold NVMe Wall-Time Rows */
.sb-wall-list {
  display: flex;
  flex-direction: column;
}

.sb-suite-row {
  display: grid;
  grid-template-columns: 236px minmax(0, 1fr);
  align-items: center;
  gap: 24px;
  padding: 15px 24px;
  border-bottom: 1px solid var(--border);
}

.sb-suite-row.is-featured {
  background: color-mix(in srgb, var(--gl-accent) 4%, var(--surface));
}

.sb-suite-title {
  font-family: var(--font-display);
  font-size: 15px;
  font-weight: 700;
  color: var(--ink);
  line-height: 1.25;
}

.sb-suite-row.is-featured .sb-suite-title {
  font-size: 16px;
}

.sb-suite-sub {
  margin-top: 3px;
  font-family: var(--font-mono);
  font-size: 11.5px;
  color: var(--ink-muted);
  line-height: 1.4;
}

.sb-pair {
  display: flex;
  flex-direction: column;
  gap: 7px;
}

.sb-bar-line {
  display: grid;
  grid-template-columns: 102px minmax(0, 1fr) 244px;
  align-items: center;
  gap: 14px;
}

.sb-engine {
  font-family: var(--font-mono);
  font-size: 12px;
  font-weight: 600;
  white-space: nowrap;
}

.sb-engine.is-goose {
  color: var(--ink);
  font-weight: 700;
}

.sb-engine.is-teal {
  color: var(--gl-series-2);
  font-weight: 700;
}

.sb-engine.is-peer {
  color: var(--ink-muted);
}

/* Zero-Based Linear Track with Subtle 25% / 50% / 75% Scale Ticks */
.sb-track {
  position: relative;
  height: 16px;
  border-radius: 3px;
  background-color: var(--surface-subtle);
  background-image: linear-gradient(
    to right,
    transparent calc(25% - 1px),
    var(--sb-track-tick) calc(25% - 1px),
    var(--sb-track-tick) 25%,
    transparent 25%,
    transparent calc(50% - 1px),
    var(--sb-track-tick) calc(50% - 1px),
    var(--sb-track-tick) 50%,
    transparent 50%,
    transparent calc(75% - 1px),
    var(--sb-track-tick) calc(75% - 1px),
    var(--sb-track-tick) 75%,
    transparent 75%
  );
  overflow: hidden;
}

.sb-track.is-tall {
  height: 19px;
}

.sb-track.is-compact {
  height: 13px;
}

.sb-fill {
  height: 100%;
  border-radius: 3px;
}

.sb-fill.is-goose {
  background: var(--gl-accent);
}

.sb-fill.is-teal {
  background: var(--gl-series-2);
}

.sb-fill.is-peer {
  background: var(--sb-peer-fill);
  box-shadow: inset 0 0 0 1px var(--sb-peer-border);
}

.sb-readout {
  display: flex;
  align-items: center;
  gap: 8px;
  white-space: nowrap;
}

.sb-val {
  font-family: var(--font-mono);
  font-size: 13px;
  font-variant-numeric: tabular-nums;
}

.sb-val.is-goose,
.sb-val.is-ink {
  font-weight: 700;
  color: var(--ink);
}

.sb-val.is-peer {
  font-weight: 500;
  color: var(--ink-2);
}

.sb-badge {
  display: inline-flex;
  align-items: center;
  padding: 2px 7px;
  border-radius: 3px;
  font-family: var(--font-mono);
  font-size: 11px;
  font-weight: 700;
  font-variant-numeric: tabular-nums;
  white-space: nowrap;
}

.sb-badge.is-accent {
  background: var(--accent-soft);
  color: var(--brand-text);
}

.sb-badge.is-ok {
  background: var(--ok-soft);
  color: var(--ok);
}

.sb-badge.is-err {
  background: var(--err-soft);
  color: var(--err);
}

.sb-badge.is-teal {
  background: color-mix(in srgb, var(--gl-series-2) 14%, transparent);
  color: var(--gl-series-2);
}

/* ClickBench 43Q (ms/query) Sub-Band */
.sb-cb-band {
  padding: 14px 24px 18px;
  background: var(--surface);
}

.sb-cb-head {
  margin-bottom: 10px;
}

.sb-cb-kicker {
  font-family: var(--font-mono);
  font-size: 10.5px;
  font-weight: 600;
  letter-spacing: 0.035em;
  color: var(--ink-muted);
}

.sb-cb-grid {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 16px;
}

.sb-cb-cell {
  padding: 12px 14px;
  border: 1px solid var(--border);
  border-radius: 5px;
  background: var(--surface-subtle);
}

.sb-cb-top {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  margin-bottom: 9px;
}

.sb-cb-mode {
  font-size: 13px;
  font-weight: 700;
  color: var(--ink);
}

.sb-cb-wins {
  margin-left: 8px;
  font-family: var(--font-mono);
  font-size: 11px;
  color: var(--ink-muted);
}

.sb-mini-pair {
  display: flex;
  flex-direction: column;
  gap: 6px;
}

.sb-mini-line {
  display: grid;
  grid-template-columns: 98px minmax(0, 1fr) 62px;
  align-items: center;
  gap: 10px;
}

.sb-mini-line .sb-track {
  background-color: var(--surface);
}

.sb-mini-val {
  text-align: right;
  font-family: var(--font-mono);
  font-size: 12.5px;
  font-variant-numeric: tabular-nums;
  white-space: nowrap;
}

.sb-mini-val.is-goose {
  font-weight: 700;
  color: var(--ink);
}

.sb-mini-val.is-peer {
  color: var(--ink-2);
}

/* Companion Scoreboard Cards (Tight Memory + Cold S3 Scale-Out) */
.sb-companion-grid {
  margin-top: 16px;
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 16px;
}

.sb-card-sub {
  display: flex;
  flex-direction: column;
  justify-content: space-between;
}

.sb-sub-head {
  padding: 15px 20px 13px;
  border-bottom: 1px solid var(--border);
  background: var(--surface-subtle);
}

.sb-sub-h3 {
  margin: 4px 0 0;
  font-family: var(--font-display);
  font-size: 16px;
  font-weight: 700;
  letter-spacing: -0.018em;
  line-height: 1.28;
  color: var(--ink);
}

.sb-sub-body {
  padding: 16px 20px;
  display: flex;
  flex-direction: column;
  gap: 16px;
  flex: 1;
}

.sb-sub-group {
  display: flex;
  flex-direction: column;
  gap: 8px;
}

.sb-sub-group + .sb-sub-group {
  padding-top: 14px;
  border-top: 1px dashed var(--border);
}

.sb-sub-label {
  font-size: 12px;
  font-weight: 700;
  color: var(--ink-2);
}

.sb-stack-item {
  display: flex;
  flex-direction: column;
  gap: 4px;
}

.sb-stack-meta {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 4px 10px;
}

.sb-stack-nums {
  display: inline-flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 7px;
}

.sb-sub-foot {
  padding: 11px 20px;
  border-top: 1px solid var(--border);
  background: var(--surface-subtle);
}

.sb-foot-summary {
  font-family: var(--font-mono);
  font-size: 11.5px;
  font-weight: 600;
  font-variant-numeric: tabular-nums;
  color: var(--ink-2);
}

/* 1-Line Methodology & Honest Caveat Footer */
.sb-methodology {
  margin-top: 14px;
  padding: 11px 16px;
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  background: var(--surface-subtle);
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 8px 16px;
}

.sb-method-text {
  margin: 0;
  font-size: 12px;
  line-height: 1.5;
  color: var(--ink-2);
}

.sb-method-text strong {
  color: var(--ink);
  font-weight: 600;
}

.sb-method-text code {
  font-family: var(--font-mono);
  font-size: 11px;
  padding: 1px 5px;
  border-radius: 3px;
  border: 1px solid var(--border);
  background: var(--surface);
  color: var(--ink);
}

/* =========================================================================
 * Band 02: Core APIs Continuum
 * ========================================================================= */
.v2-arch-shell {
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  background: var(--surface);
  overflow: hidden;
}

.v2-arch-tabs {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  border-bottom: 1px solid var(--border);
  background: var(--surface-subtle);
}

.v2-arch-tab {
  text-align: left;
  padding: 15px 20px;
  border: 0;
  border-right: 1px solid var(--border);
  border-bottom: 2px solid transparent;
  background: transparent;
  color: var(--ink-2);
  cursor: pointer;
  transition: background-color 140ms ease, color 140ms ease, border-color 140ms ease;
}

.v2-arch-tab:last-child { border-right: 0; }
.v2-arch-tab:hover { color: var(--ink); }

.v2-arch-tab.active {
  background: var(--surface);
  color: var(--ink);
  border-bottom-color: var(--beak);
}

.v2-arch-num {
  display: block;
  font-family: var(--font-mono);
  font-size: 10.5px;
  font-weight: 700;
  letter-spacing: 0.05em;
  color: var(--brand-text);
  margin-bottom: 4px;
}

.v2-arch-title {
  display: block;
  font-size: 14px;
  font-weight: 600;
}

.v2-arch-title-short {
  display: none;
}

.v2-arch-body {
  display: grid;
  grid-template-columns: minmax(0, 1.12fr) minmax(0, 0.88fr);
}

.v2-arch-diagram {
  padding: 28px;
  border-right: 1px solid var(--border);
  background-image:
    linear-gradient(to right, var(--grid-line) 1px, transparent 1px),
    linear-gradient(to bottom, var(--grid-line) 1px, transparent 1px);
  background-size: 28px 28px;
  display: flex;
  flex-direction: column;
  justify-content: space-between;
  gap: 22px;
}

.v2-arch-nodes {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  flex-wrap: wrap;
}

.v2-arch-node {
  flex: 1 1 130px;
  padding: 14px;
  border: 1px solid var(--border-strong);
  border-radius: 5px;
  background: var(--surface);
}

.v2-arch-node.is-core {
  border-color: var(--beak);
  background: var(--gl-surface-recess, #14161B);
  color: #F2F3F5;
}

.v2-arch-node-k {
  font-family: var(--font-mono);
  font-size: 10px;
  font-weight: 600;
  letter-spacing: 0.06em;
  color: var(--gl-series-2, #2E7D77);
  text-transform: uppercase;
}

.v2-arch-node-v {
  margin-top: 4px;
  font-size: 13.5px;
  font-weight: 700;
}

.v2-arch-node-s {
  margin-top: 3px;
  font-size: 11.5px;
  color: var(--ink-muted);
}

.v2-arch-node.is-core .v2-arch-node-s {
  color: #9DA4B4;
}

.v2-arch-arrow {
  font-family: var(--font-mono);
  font-weight: 700;
  color: var(--brand-text);
}

.v2-arch-specs {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 12px;
  padding-top: 16px;
  border-top: 1px solid var(--border);
}

.v2-arch-spec-k {
  font-size: 11px;
  color: var(--ink-muted);
}

.v2-arch-spec-v {
  margin-top: 2px;
  font-family: var(--font-mono);
  font-size: 12px;
  font-weight: 600;
  color: var(--ink);
}

.v2-arch-code {
  background: var(--gl-surface-recess, #14161B);
  color: #E2E6EE;
  padding: 20px 24px;
  display: flex;
  flex-direction: column;
  justify-content: space-between;
  gap: 14px;
}

.v2-arch-code-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding-bottom: 10px;
  border-bottom: 1px solid #232732;
}

.v2-code-led {
  display: inline-flex;
  align-items: center;
  gap: 7px;
  font-family: var(--font-mono);
  font-size: 11.5px;
  color: #F2F3F5;
}

.v2-code-led i {
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: var(--gl-led-ok, #38D389);
}

.v2-code-copy {
  padding: 3px 9px;
  border-radius: 4px;
  border: 1px solid #303645;
  background: transparent;
  color: #D6DAE3;
  font-family: var(--font-sans);
  font-size: 11.5px;
  font-weight: 500;
  cursor: pointer;
}

.v2-code-copy:hover {
  border-color: #6E7685;
  color: #FFFFFF;
}

.v2-arch-pre {
  margin: 0;
  font-family: var(--font-mono);
  font-size: 12.5px;
  line-height: 1.65;
  color: #D8DCE5;
  overflow-x: auto;
}

.v2-arch-code-foot {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  padding-top: 12px;
  border-top: 1px solid #232732;
  font-size: 12px;
  color: #8E95A5;
}

.v2-arch-code-foot a {
  color: #E26234;
  font-weight: 600;
  text-decoration: none;
}

/* =========================================================================
 * Band 03: 6-Card Workflow Entrypoint Grid
 * ========================================================================= */
.v2-infra-grid {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 16px;
}

.v2-infra-card {
  display: flex;
  flex-direction: column;
  padding: 20px 22px;
  border-radius: var(--radius-md);
  border: 1px solid var(--border);
  background: var(--surface);
  color: var(--ink);
  text-decoration: none;
  transition: border-color 140ms ease, background-color 140ms ease, transform 140ms ease;
}

.v2-infra-card:hover {
  border-color: var(--accent);
  background: var(--surface-hover);
  transform: translateY(-2px);
}

.v2-infra-card-top {
  display: flex;
  align-items: center;
  justify-content: space-between;
  margin-bottom: 10px;
}

.v2-infra-num {
  font-family: var(--font-mono);
  font-size: 11.5px;
  font-weight: 700;
  color: var(--brand-text);
}

.v2-infra-arrow {
  font-size: 14px;
  color: var(--ink-muted);
  transition: transform 140ms ease, color 140ms ease;
}

.v2-infra-card:hover .v2-infra-arrow {
  transform: translateX(3px);
  color: var(--brand-text);
}

.v2-infra-title {
  margin: 0 0 8px;
  font-family: var(--font-display);
  font-size: 16px;
  font-weight: 700;
  line-height: 1.3;
  color: var(--ink);
}

.v2-infra-desc {
  margin: 0 0 14px;
  font-size: 13px;
  line-height: 1.55;
  color: var(--ink-2);
  flex: 1;
}

.v2-infra-meta {
  font-family: var(--font-mono);
  font-size: 11px;
  font-weight: 600;
  letter-spacing: 0.02em;
  color: var(--ink-muted);
}

/* =========================================================================
 * Architectural Footer
 * ========================================================================= */
.v2-footer {
  padding: 40px 0 60px;
}

.v2-footer-grid {
  display: grid;
  grid-template-columns: 1.45fr repeat(3, minmax(0, 1fr));
  gap: 28px;
}

.v2-footer-brand img {
  height: 28px;
  width: auto;
  display: block;
}

.v2-footer-tagline {
  margin: 12px 0 12px;
  font-size: 13px;
  line-height: 1.6;
  color: var(--ink-muted);
  max-width: 34ch;
}

.v2-footer-rss {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  font-family: var(--font-mono);
  font-size: 11.5px;
  color: var(--ink-muted);
}

.v2-footer-rss a {
  color: var(--ink-2);
  text-decoration: none;
}

.v2-footer-rss a:hover {
  color: var(--brand-text);
}

.v2-footer-col h4 {
  margin: 0 0 12px;
  font-size: 11px;
  font-weight: 700;
  letter-spacing: 0.08em;
  text-transform: uppercase;
  color: var(--ink-muted);
}

.v2-footer-col a {
  display: block;
  margin-bottom: 8px;
  font-size: 13.5px;
  color: var(--ink-2);
  text-decoration: none;
}

.v2-footer-col a:hover {
  color: var(--ink);
}

/* =========================================================================
 * Responsive Breakpoints
 * ========================================================================= */
@media (max-width: 980px) {
  .v2-hero-stage {
    grid-template-columns: minmax(0, 1.15fr) minmax(0, 0.85fr);
    min-height: clamp(330px, 46vh, 396px);
  }
  .v2-hero-copy {
    padding: 24px 0 28px;
  }
  .v2-hero-h1 {
    margin: 10px 0 12px;
    font-size: clamp(34px, 5vw, 50px);
  }
  .v2-hero-sub {
    margin: 0 0 18px;
    font-size: 15px;
    max-width: 36ch;
  }
  .v2-hero-img {
    right: clamp(-14px, 1vw, 18px);
    max-height: 380px;
  }
  .v2-hero-photo::after {
    background: linear-gradient(
      90deg,
      var(--hero-fade) 0%,
      color-mix(in srgb, var(--hero-fade) 96%, transparent) 46%,
      color-mix(in srgb, var(--hero-fade) 20%, transparent) 62%,
      transparent 74%
    );
  }
  .v2-proof-cell {
    padding: 12px 14px;
  }
  .v2-proof-num {
    font-size: 15.5px;
  }
  .sb-suite-row {
    grid-template-columns: minmax(0, 1fr);
    gap: 10px;
    padding: 14px 18px;
  }
  .sb-cb-grid,
  .sb-companion-grid,
  .v2-arch-body {
    grid-template-columns: minmax(0, 1fr);
  }
  .v2-arch-diagram {
    border-right: 0;
    border-bottom: 1px solid var(--border);
  }
  .v2-infra-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
  .v2-footer-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
  .v2-footer-brand {
    grid-column: 1 / -1;
    padding-bottom: 18px;
    border-bottom: 1px solid var(--border);
  }
}

@media (max-width: 719px) {
  .v2-hero-photo {
    position: relative;
    inset: auto;
    max-width: none;
    margin: 0;
    height: 196px;
    width: 100%;
  }
  .v2-hero-img.light-only {
    left: 50%;
    right: auto;
    top: 0;
    bottom: 0;
    width: auto;
    max-width: none;
    max-height: none;
    height: 100%;
    object-fit: initial;
    transform: translateX(-73%);
    -webkit-mask-image: linear-gradient(90deg, transparent 0%, #000 10%, #000 90%, transparent 100%);
    mask-image: linear-gradient(90deg, transparent 0%, #000 10%, #000 90%, transparent 100%);
  }
  .v2-hero-img-dark {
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
  .v2-hero-photo::after {
    background: linear-gradient(
      0deg,
      var(--hero-fade) 0%,
      color-mix(in srgb, var(--hero-fade) 72%, transparent) 16%,
      transparent 40%
    );
  }
  .v2-hero-stage {
    grid-template-columns: minmax(0, 1fr);
    min-height: 0;
  }
  .v2-hero-copy {
    padding: 8px 0 22px;
    max-width: 100%;
  }
  .v2-proof-grid {
    grid-template-columns: minmax(0, 1fr);
  }
  .v2-proof-cell {
    border-right: 0;
    border-bottom: 1px solid var(--border);
    padding: 11px 0;
  }
  .v2-proof-cell:last-child { border-bottom: 0; }
}

@media (max-width: 640px) {
  .v2-wrap {
    padding: 0 16px;
  }
  .v2-band {
    padding: 38px 0;
  }
  .v2-band-bench {
    padding-top: 28px;
  }
  .v2-band-head {
    gap: 8px;
    margin-bottom: 16px;
  }
  .v2-band-h2 {
    font-size: clamp(22px, 6.2vw, 27px);
    line-height: 1.18;
  }
  .v2-head-links {
    gap: 14px;
  }

  /* Mobile Hero + Proof Strip */
  .v2-hero-photo {
    height: 176px;
  }
  .v2-hero-stage {
    padding: 0 16px;
  }
  .v2-hero-copy {
    padding: 6px 0 20px;
  }
  .v2-hero-h1 {
    margin: 8px 0 10px;
    font-size: clamp(34px, 9.8vw, 44px);
    line-height: 1.05;
  }
  .v2-hero-sub {
    margin: 0 0 16px;
    font-size: 14.5px;
    line-height: 1.54;
  }
  .v2-hero-actions {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 8px;
  }
  .v2-btn-primary-cta {
    grid-column: 1 / -1;
  }
  .v2-btn-lg,
  .v2-btn-outline {
    width: 100%;
    min-height: 44px;
    justify-content: center;
    padding: 9px 12px;
    font-size: 14px;
  }
  .v2-hero-note {
    margin-top: 10px;
    flex-direction: column;
    align-items: stretch;
  }
  .v2-pip-pill {
    width: 100%;
    min-height: 40px;
    justify-content: space-between;
    padding: 7px 12px;
    border-radius: var(--radius-md);
  }
  .v2-pip-state {
    font-size: 12px;
    padding: 2px 8px;
    border-radius: 4px;
    background: var(--accent-soft);
  }
  .v2-proof-grid {
    padding: 0 16px;
  }

  /* Mobile Scoreboard Bars: Full-Width Linear Tracks with Meta Header Above */
  .sb-card-head,
  .sb-sub-head {
    padding: 13px 14px;
  }
  .sb-suite-row {
    padding: 13px 14px;
    gap: 9px;
  }
  .sb-pair {
    gap: 9px;
  }
  .sb-bar-line {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: 4px 8px;
  }
  .sb-bar-line .sb-track {
    order: 3;
    flex: 0 0 100%;
    width: 100%;
    height: 14px;
  }
  .sb-cb-band {
    padding: 13px 14px 15px;
  }
  .sb-cb-cell {
    padding: 11px 12px;
  }
  .sb-mini-line {
    grid-template-columns: 92px minmax(0, 1fr) 56px;
    gap: 8px;
  }
  .sb-sub-body {
    padding: 14px;
    gap: 14px;
  }
  .sb-sub-foot {
    padding: 10px 14px;
  }
  .sb-methodology {
    padding: 11px 14px;
  }

  /* Band 02: Core APIs Mobile */
  .v2-arch-tab {
    padding: 10px 8px;
    text-align: center;
    min-height: 52px;
    display: flex;
    flex-direction: column;
    justify-content: center;
    align-items: center;
  }
  .v2-arch-num {
    font-size: 10px;
    margin-bottom: 2px;
  }
  .v2-arch-title-full {
    display: none;
  }
  .v2-arch-title-short {
    display: block;
    font-size: 12.5px;
    line-height: 1.2;
  }
  .v2-arch-diagram {
    padding: 16px;
    gap: 14px;
  }
  .v2-arch-nodes {
    flex-direction: column;
    align-items: stretch;
    gap: 4px;
  }
  .v2-arch-node {
    flex: none;
    width: 100%;
    padding: 12px 14px;
  }
  .v2-arch-arrow {
    display: flex;
    align-items: center;
    justify-content: center;
    height: 18px;
    font-size: 14px;
    transform: rotate(90deg);
  }
  .v2-arch-specs {
    grid-template-columns: minmax(0, 1fr);
    gap: 0;
    padding-top: 8px;
  }
  .v2-arch-specs > div {
    display: flex;
    align-items: baseline;
    justify-content: space-between;
    gap: 12px;
    padding: 7px 0;
    border-bottom: 1px dashed var(--border);
  }
  .v2-arch-specs > div:last-child {
    border-bottom: 0;
    padding-bottom: 0;
  }
  .v2-arch-spec-v {
    margin-top: 0;
    text-align: right;
  }
  .v2-arch-code {
    padding: 16px;
    gap: 12px;
  }
  .v2-arch-code-foot {
    flex-direction: column;
    align-items: flex-start;
    gap: 6px;
  }

  /* Band 03 & Footer Mobile */
  .v2-infra-grid {
    grid-template-columns: minmax(0, 1fr);
  }
  .v2-footer {
    padding: 32px 0 44px;
  }
  .v2-footer-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 20px 16px;
  }
  .v2-footer-col a {
    padding: 4px 0;
    margin-bottom: 2px;
    font-size: 14px;
  }
}
</style>
