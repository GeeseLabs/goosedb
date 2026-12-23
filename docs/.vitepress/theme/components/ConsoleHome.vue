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

/* Band 1: Calm 3-Pillar Architectural Strip */
const heroPillars = computed(() =>
  isZh.value
    ? [
        {
          num: '01',
          title: '核心接口统一',
          desc: 'CLI / REPL、Python、Rust、C11 与 HTTP API 共享同一套 SQL 语义。',
        },
        {
          num: '02',
          title: '直查开放数据',
          desc: '直接读写本地与对象存储上的 Parquet、Apache Iceberg、CSV 与 JSONL。',
        },
        {
          num: '03',
          title: '有界内存与弹性扩展',
          desc: '硬内存上限自动 LZ4 落盘，同一份 Goosefile 无缝切到远端集群。',
        },
      ]
    : [
        {
          num: '01',
          title: 'Unified Core APIs',
          desc: 'CLI/REPL, Python, Rust, C11, and HTTP share the same SQL semantics.',
        },
        {
          num: '02',
          title: 'Open Data Native',
          desc: 'Read and write Parquet, Apache Iceberg, CSV, and JSONL on disk or S3.',
        },
        {
          num: '03',
          title: 'Bounded & Elastic',
          desc: 'Hard memory caps with LZ4 spill, or scale the same Goosefile to a flock.',
        },
      ],
)

/* Band 2: Core API & Guide Entry Tabs */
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

/* Band 3: Unified Interactive Benchmark Observatory (AWS Graviton4 m8gd 4-Tier Public Suite) */
type BenchScaleKey = 's64' | 's32' | 'd64' | 'd128'
interface BenchBarRow {
  name: string
  gooseText: string
  peerText?: string
  goosePct: number
  peerPct?: number
  tone: 'goose' | 'teal'
}
interface BenchScale {
  key: BenchScaleKey
  label: string
  labelShort: string
  num: string
  badge: string
  copy: string
  facts: [string, string][]
  visTitle: string
  legend: [string, string][]
  rows: BenchBarRow[]
}

const findSingle = (tier: 'S-64' | 'S-32', suite: string, profile: string, engine: string) =>
  pub.single_node[tier].find((r) => r.suite === suite && r.profile === profile && r.engine === engine)!
const findDist = (tier: 'D-64' | 'D-128', suite: string, profile: string, fmt: string) =>
  pub.distributed.find((r) => r.tier === tier && r.suite === suite && r.profile === profile && r.format === fmt)!

const s64TpchG = findSingle('S-64', 'TPC-H SF1000 22Q', 'P1', 'goose')
const s64TpchD = findSingle('S-64', 'TPC-H SF1000 22Q', 'P1', 'duckdb')
const s64TpcdsG = findSingle('S-64', 'TPC-DS SF1000 99Q', 'P1', 'goose')
const s64TpcdsD = findSingle('S-64', 'TPC-DS SF1000 99Q', 'P1', 'duckdb')
const s64CbHotG = findSingle('S-64', 'ClickBench 43Q', 'P2', 'goose')
const s64CbHotD = findSingle('S-64', 'ClickBench 43Q', 'P2', 'duckdb')

const s32TpcdsG = findSingle('S-32', 'TPC-DS SF1000 99Q', 'P1', 'goose')
const s32TpcdsD = findSingle('S-32', 'TPC-DS SF1000 99Q', 'P1', 'duckdb')
const s32TpchG = findSingle('S-32', 'TPC-H SF1000 22Q', 'P1', 'goose')
const s32TpchD = findSingle('S-32', 'TPC-H SF1000 22Q', 'P1', 'duckdb')

const d64TpchPq = findDist('D-64', 'TPC-H SF1000 22Q', 'P3', 'Parquet')
const d64TpchGs = findDist('D-64', 'TPC-H SF1000 22Q', 'P3', '.goose v3')
const d64TpcdsPq = findDist('D-64', 'TPC-DS SF1000 99Q', 'P3', 'Parquet')

const d128TpchPq = findDist('D-128', 'TPC-H SF1000 22Q', 'P3', 'Parquet')
const d128TpchGs = findDist('D-128', 'TPC-H SF1000 22Q', 'P3', '.goose v3')
const d128TpcdsPq = findDist('D-128', 'TPC-DS SF1000 99Q', 'P3', 'Parquet')
const d128TpcdsHot = findDist('D-128', 'TPC-DS SF1000 99Q', 'P2', 'Parquet')

const pct = (a: number, b: number) => Math.max(12, Math.min(96, Math.round((a / Math.max(0.001, b)) * 100)))

const benchScales = computed<BenchScale[]>(() => [
  {
    key: 's64',
    label: isZh.value ? 'S-64 · 64核单机' : 'S-64 · 64c Single Node',
    labelShort: 'S-64',
    num: `${s64Run.summary.all.goose_total_all_s.toFixed(1)} s`,
    badge: isZh.value
      ? `${s64Run.summary.all.speedup_vs_duck.toFixed(2)}× 提速 · 0 OOM`
      : `${s64Run.summary.all.speedup_vs_duck.toFixed(2)}× FASTER · 0 OOM`,
    copy: isZh.value
      ? `m8gd.16xlarge 零手调冷读 SF1000 121 题（GooseDB ${pub.goose_revision} vs DuckDB ${pub.duckdb_version}），ClickBench 热读几何平均 ${s64CbHotG.gm_speedup_vs_duck?.toFixed(2)}×，Flock 控制面仅 +${pub.s64_flock_overhead_pct.toFixed(3)}%。`
      : `Zero-tuning SF1000 121Q cold NVMe on m8gd.16xlarge (GooseDB ${pub.goose_revision} vs DuckDB ${pub.duckdb_version}), ${s64CbHotG.gm_speedup_vs_duck?.toFixed(2)}× ClickBench hot geomean, +${pub.s64_flock_overhead_pct.toFixed(3)}% Flock overhead.`,
    facts: [
      [isZh.value ? '机型 · 日期' : 'HARDWARE · DATE', `1× m8gd.16xlarge (64c/256G) · ${pub.date}`],
      [isZh.value ? 'TPC-DS 成本 / I/O' : 'TPC-DS COST / I/O', `$${s64TpcdsG.cost_usd.toFixed(3)} vs $${s64TpcdsD.cost_usd.toFixed(3)} · ${s64TpcdsG.total_read_gib.toFixed(0)} vs ${s64TpcdsD.total_read_gib.toFixed(0)} GiB`],
    ],
    visTitle: isZh.value ? 'S-64 对比 DuckDB 2.0.1（越低越好）' : 'S-64 VS DUCKDB 2.0.1 (LOWER IS BETTER)',
    legend: [
      ['var(--gl-accent)', `GooseDB ${pub.goose_revision}`],
      ['#9DA4B4', `DuckDB ${pub.duckdb_version}`],
    ],
    rows: [
      {
        name: isZh.value ? 'TPC-DS SF1000（99 题冷读）' : 'TPC-DS SF1000 (99Q Cold)',
        gooseText: `${s64TpcdsG.total_wall_s.toFixed(1)} s (${s64TpcdsG.wall_speedup_vs_duck?.toFixed(2)}×)`,
        peerText: `${s64TpcdsD.total_wall_s.toFixed(1)} s`,
        goosePct: pct(s64TpcdsG.total_wall_s, s64TpcdsD.total_wall_s),
        peerPct: 100,
        tone: 'goose',
      },
      {
        name: isZh.value ? 'TPC-H SF1000（22 题冷读）' : 'TPC-H SF1000 (22Q Cold)',
        gooseText: `${s64TpchG.total_wall_s.toFixed(1)} s (${s64TpchG.wall_speedup_vs_duck?.toFixed(2)}×)`,
        peerText: `${s64TpchD.total_wall_s.toFixed(1)} s`,
        goosePct: pct(s64TpchG.total_wall_s, s64TpchD.total_wall_s),
        peerPct: 100,
        tone: 'goose',
      },
      {
        name: isZh.value ? 'ClickBench 43Q（热读几何平均）' : 'ClickBench 43Q (Hot Geomean)',
        gooseText: `${s64CbHotG.geomean_s.toFixed(3)} s (${s64CbHotG.gm_speedup_vs_duck?.toFixed(2)}×)`,
        peerText: `${s64CbHotD.geomean_s.toFixed(3)} s`,
        goosePct: pct(s64CbHotG.geomean_s, s64CbHotD.geomean_s),
        peerPct: 100,
        tone: 'teal',
      },
    ],
  },
  {
    key: 's32',
    label: isZh.value ? 'S-32 · 128G 落盘档' : 'S-32 · 128G Spill Tier',
    labelShort: 'S-32',
    num: '99 / 99',
    badge: isZh.value ? '0 OOM · 1.57× 几何平均' : '0 OOM · 1.57× GEOMEAN',
    copy: isZh.value
      ? `128 GiB 受限内存下，GooseDB 稳过全部 99 条 SF1000 TPC-DS（落盘少 39%），DuckDB ${pub.duckdb_version} 在 DS78 触发 OOM（98/99）。`
      : `Under 128 GiB RAM, GooseDB completes 99/99 SF1000 TPC-DS with 39% less spill while DuckDB ${pub.duckdb_version} OOMs on DS78 (98/99).`,
    facts: [
      [isZh.value ? '机型 · 默认预算' : 'HARDWARE · BUDGET', '1× m8gd.8xlarge (32c/128G) · 80% auto'],
      [isZh.value ? '峰值内存 / 落盘' : 'PEAK RSS / SPILL', `${s32TpcdsG.peak_rss_gib.toFixed(1)} / ${s32TpcdsG.total_spill_gib.toFixed(1)} GiB vs ${s32TpcdsD.peak_rss_gib.toFixed(1)} / ${s32TpcdsD.total_spill_gib.toFixed(1)} GiB`],
    ],
    visTitle: isZh.value ? 'S-32 128 GiB 受限内存冷读（越低越好）' : 'S-32 CONSTRAINED 128 GIB COLD (LOWER IS BETTER)',
    legend: [
      ['var(--gl-accent)', `GooseDB ${pub.goose_revision}`],
      ['#9DA4B4', `DuckDB ${pub.duckdb_version}`],
    ],
    rows: [
      {
        name: isZh.value ? 'TPC-DS SF1000（99 题）' : 'TPC-DS SF1000 (99Q)',
        gooseText: `${s32TpcdsG.total_wall_s.toFixed(1)} s (99/99)`,
        peerText: `${s32TpcdsD.total_wall_s.toFixed(1)} s (98/99 · DS78 OOM)`,
        goosePct: pct(s32TpcdsG.total_wall_s, s32TpcdsD.total_wall_s),
        peerPct: 100,
        tone: 'goose',
      },
      {
        name: isZh.value ? 'TPC-DS 累计磁盘落盘' : 'TPC-DS Total Disk Spill',
        gooseText: `${s32TpcdsG.total_spill_gib.toFixed(1)} GiB`,
        peerText: `${s32TpcdsD.total_spill_gib.toFixed(1)} GiB`,
        goosePct: pct(s32TpcdsG.total_spill_gib, s32TpcdsD.total_spill_gib),
        peerPct: 100,
        tone: 'teal',
      },
      {
        name: isZh.value ? 'TPC-H SF1000（22 题）' : 'TPC-H SF1000 (22Q)',
        gooseText: `${s32TpchG.total_wall_s.toFixed(1)} s (${s32TpchG.wall_speedup_vs_duck?.toFixed(2)}×)`,
        peerText: `${s32TpchD.total_wall_s.toFixed(1)} s`,
        goosePct: pct(s32TpchG.total_wall_s, s32TpchD.total_wall_s),
        peerPct: 100,
        tone: 'goose',
      },
    ],
  },
  {
    key: 'd64',
    label: isZh.value ? 'D-64 · 4 节点冷 S3' : 'D-64 · 4-Worker S3',
    labelShort: 'D-64',
    num: `${d64TpchGs.total_wall_s.toFixed(1)} s`,
    badge: isZh.value
      ? `.goose 快 ${pub.scaling_highlights.d64_goose_vs_parquet_gm_speedup.toFixed(2)}× · $${d64TpchGs.cost_usd.toFixed(3)}`
      : `${pub.scaling_highlights.d64_goose_vs_parquet_gm_speedup.toFixed(2)}× .GOOSE · $${d64TpchGs.cost_usd.toFixed(3)}`,
    copy: isZh.value
      ? `4 台 m8gd.4xlarge 直读冷 S3，原生 .goose（实验性单表格式）较 Parquet 几何平均提速 ${pub.scaling_highlights.d64_goose_vs_parquet_gm_speedup.toFixed(2)}×、算力成本降 ${pub.scaling_highlights.d64_goose_vs_parquet_cost_drop_pct.toFixed(1)}%，TPC-DS 99/99 行数全一致。`
      : `4× m8gd.4xlarge reading cold S3 directly: native .goose (experimental single-table format) runs ${pub.scaling_highlights.d64_goose_vs_parquet_gm_speedup.toFixed(2)}× faster geomean and ${pub.scaling_highlights.d64_goose_vs_parquet_cost_drop_pct.toFixed(1)}% cheaper than Parquet, with 99/99 TPC-DS parity.`,
    facts: [
      [isZh.value ? '集群拓扑' : 'TOPOLOGY', '4× m8gd.4xlarge + 1× m8gd.xlarge ($3.85/hr)'],
      [isZh.value ? '健康门禁' : 'HEALTH GATE', isZh.value ? '100% 行一致 · 0 5xx · 0 孤儿落盘' : '100% row parity · 0 5xx · 0 orphans'],
    ],
    visTitle: isZh.value ? 'D-64 冷 S3 直读（.goose vs Parquet）' : 'D-64 COLD S3 DIRECT (.GOOSE VS PARQUET)',
    legend: [
      ['var(--gl-accent)', '.goose'],
      ['#9DA4B4', 'Parquet'],
    ],
    rows: [
      {
        name: isZh.value ? 'TPC-H SF1000 冷 S3 总耗时' : 'TPC-H SF1000 Cold-S3 Wall',
        gooseText: `${d64TpchGs.total_wall_s.toFixed(1)} s ($${d64TpchGs.cost_usd.toFixed(3)})`,
        peerText: `${d64TpchPq.total_wall_s.toFixed(1)} s ($${d64TpchPq.cost_usd.toFixed(3)})`,
        goosePct: pct(d64TpchGs.total_wall_s, d64TpchPq.total_wall_s),
        peerPct: 100,
        tone: 'goose',
      },
      {
        name: isZh.value ? 'TPC-H SF1000 几何平均' : 'TPC-H SF1000 Geomean',
        gooseText: `${d64TpchGs.geomean_s.toFixed(2)} s`,
        peerText: `${d64TpchPq.geomean_s.toFixed(2)} s`,
        goosePct: pct(d64TpchGs.geomean_s, d64TpchPq.geomean_s),
        peerPct: 100,
        tone: 'teal',
      },
      {
        name: isZh.value ? 'TPC-DS SF1000 冷 S3（99 题）' : 'TPC-DS SF1000 Cold-S3 (99Q)',
        gooseText: `${d64TpcdsPq.total_wall_s.toFixed(1)} s · 99/99 ($${d64TpcdsPq.cost_usd.toFixed(2)})`,
        goosePct: 82,
        tone: 'teal',
      },
    ],
  },
  {
    key: 'd128',
    label: isZh.value ? 'D-128 · 8 节点扩展' : 'D-128 · 8-Worker Flock',
    labelShort: 'D-128',
    num: `${d128TpchGs.total_wall_s.toFixed(1)} s`,
    badge: isZh.value
      ? `TPC-DS 扩 ${pub.scaling_highlights.tpcds_p3_parquet_wall_speedup.toFixed(2)}× · 0 落盘`
      : `${pub.scaling_highlights.tpcds_p3_parquet_wall_speedup.toFixed(2)}× TPC-DS SCALE-OUT`,
    copy: isZh.value
      ? `8 节点扩展较 D-64：TPC-H 落盘降 ${pub.scaling_highlights.tpch_p3_parquet_spill_drop_pct.toFixed(1)}%（.goose 零落盘），TPC-DS 热缓存 99 题仅 ${d128TpcdsHot.total_wall_s.toFixed(1)} s，全量 ${pub.distributed_total_queries}/${pub.distributed_total_queries} 分布式行一致。`
      : `Scaling 4→8 workers cuts TPC-H spill by ${pub.scaling_highlights.tpch_p3_parquet_spill_drop_pct.toFixed(1)}% (0 spill on .goose), runs 99Q TPC-DS hot cache in ${d128TpcdsHot.total_wall_s.toFixed(1)} s, with ${pub.distributed_total_queries}/${pub.distributed_total_queries} row parity.`,
    facts: [
      [isZh.value ? '集群拓扑' : 'TOPOLOGY', '8× m8gd.4xlarge + 1× m8gd.xlarge ($7.54/hr)'],
      [isZh.value ? '尾延迟与落盘' : 'TAIL & SPILL VS D-64', isZh.value ? `长尾 ${pub.scaling_highlights.tpcds_p3_parquet_max_speedup.toFixed(2)}× · TPC-DS 落盘 -${pub.scaling_highlights.tpcds_p3_parquet_spill_drop_pct.toFixed(1)}%` : `${pub.scaling_highlights.tpcds_p3_parquet_max_speedup.toFixed(2)}× max tail · TPC-DS spill -${pub.scaling_highlights.tpcds_p3_parquet_spill_drop_pct.toFixed(1)}%`],
    ],
    visTitle: isZh.value ? 'D-128 相对 D-64 扩展与热缓存（越低越好）' : 'D-128 SCALE-OUT VS D-64 (LOWER IS BETTER)',
    legend: [
      ['var(--gl-accent)', 'D-128 (8 Workers)'],
      ['#9DA4B4', 'D-64 (4 Workers)'],
    ],
    rows: [
      {
        name: isZh.value ? 'TPC-H 冷 S3（.goose）' : 'TPC-H Cold-S3 (.goose)',
        gooseText: `${d128TpchGs.total_wall_s.toFixed(1)} s (0 spill)`,
        peerText: `${d64TpchGs.total_wall_s.toFixed(1)} s`,
        goosePct: pct(d128TpchGs.total_wall_s, d64TpchGs.total_wall_s),
        peerPct: 100,
        tone: 'goose',
      },
      {
        name: isZh.value ? 'TPC-H 冷 S3（Parquet）' : 'TPC-H Cold-S3 (Parquet)',
        gooseText: `${d128TpchPq.total_wall_s.toFixed(1)} s (${pub.scaling_highlights.tpch_p3_parquet_wall_speedup.toFixed(2)}×)`,
        peerText: `${d64TpchPq.total_wall_s.toFixed(1)} s`,
        goosePct: pct(d128TpchPq.total_wall_s, d64TpchPq.total_wall_s),
        peerPct: 100,
        tone: 'goose',
      },
      {
        name: isZh.value ? 'TPC-DS 99Q（冷 S3 / 热缓存）' : 'TPC-DS 99Q (Cold-S3 / Hot)',
        gooseText: `${d128TpcdsHot.total_wall_s.toFixed(1)} s Hot · ${d128TpcdsPq.total_wall_s.toFixed(1)} s S3`,
        peerText: `${d64TpcdsPq.total_wall_s.toFixed(1)} s`,
        goosePct: pct(d128TpcdsHot.total_wall_s, d64TpcdsPq.total_wall_s),
        peerPct: 100,
        tone: 'teal',
      },
    ],
  },
])

const activeBenchKey = ref<BenchScaleKey>('s64')
const activeBench = computed(
  () => benchScales.value.find((b) => b.key === activeBenchKey.value) ?? benchScales.value[0],
)
</script>

<template>
  <div class="v2-home">
    <!-- Band 1: Iconic Chiaroscuro Angular Chief Systems Goose Hero -->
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
            <a :href="withBase(isZh ? '/zh/guide/quickstart' : '/guide/quickstart')" class="btn-goosedb-primary v2-btn-lg">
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

      <!-- Calm 3-Pillar Architectural Strip -->
      <div class="v2-pillars">
        <div class="v2-pillars-grid">
          <div v-for="item in heroPillars" :key="item.num" class="v2-pillar">
            <div class="v2-pillar-title">
              <span>{{ item.num }}</span>{{ item.title }}
            </div>
            <p class="v2-pillar-desc">{{ item.desc }}</p>
          </div>
        </div>
      </div>
    </section>

    <!-- Band 2: 6-Card Infrastructure Entrypoints -->
    <section class="v2-band" aria-labelledby="infra-heading">
      <div class="v2-wrap">
        <div class="v2-band-head">
          <div>
            <span class="v2-kicker">{{ isZh ? '01 · 常用工程入口' : '01 · START BY WORKFLOW' }}</span>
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

    <!-- Band 3: Core APIs & Guides -->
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

    <!-- Band 4: Unified Interactive Benchmark Observatory -->
    <section id="benchmarks" class="v2-band" aria-labelledby="bench-heading">
      <div class="v2-wrap">
        <div class="v2-band-head">
          <div>
            <span class="v2-kicker">{{ isZh ? '03 · 性能基准' : '03 · BENCHMARKS' }}</span>
            <h2 id="bench-heading" class="v2-band-h2">
              {{ isZh ? '单核跑满，扩展诚实。' : 'Fast per core. Honest at scale.' }}
            </h2>
          </div>
          <div class="v2-head-links">
            <a :href="withBase(isZh ? '/zh/benchmarks/' : '/benchmarks/')" class="v2-band-link">
              {{ isZh ? 'm8gd 四档基准矩阵 →' : 'Full m8gd benchmark matrix →' }}
            </a>
            <a :href="withBase(isZh ? '/zh/benchmarks/reproduce' : '/benchmarks/reproduce')" class="v2-band-link v2-band-link-muted">
              {{ isZh ? '复现 →' : 'Reproduce →' }}
            </a>
          </div>
        </div>

        <div class="v2-bench-obs">
          <div class="v2-bench-bar">
            <div class="v2-bench-tabs" role="tablist" :aria-label="isZh ? '基准尺度' : 'Benchmark scale'">
              <button
                v-for="scale in benchScales"
                :key="scale.key"
                type="button"
                role="tab"
                class="v2-bench-tab"
                :class="{ active: activeBenchKey === scale.key }"
                :aria-selected="activeBenchKey === scale.key"
                @click="activeBenchKey = scale.key"
              >
                <span class="v2-bench-tab-full">{{ scale.label }}</span>
                <span class="v2-bench-tab-short">{{ scale.labelShort }}</span>
              </button>
            </div>
            <span class="v2-bench-method">AWS M8GD · {{ pub.goose_revision }} · ZERO-TUNING</span>
          </div>

          <div class="v2-bench-body">
            <div class="v2-bench-story">
              <div>
                <div class="v2-bench-hero-row">
                  <span class="v2-bench-big">{{ activeBench.num }}</span>
                  <span class="v2-bench-badge">{{ activeBench.badge }}</span>
                </div>
                <p class="v2-bench-copy">{{ activeBench.copy }}</p>
              </div>
              <div class="v2-bench-facts">
                <div v-for="[k, v] in activeBench.facts" :key="k">
                  <div class="v2-bench-fact-k">{{ k }}</div>
                  <div class="v2-bench-fact-v">{{ v }}</div>
                </div>
              </div>
            </div>

            <div class="v2-bench-vis">
              <div class="v2-vis-head">
                <span>{{ activeBench.visTitle }}</span>
                <span class="v2-vis-legend">
                  <span v-for="[color, label] in activeBench.legend" :key="label">
                    <i :style="{ background: color }" aria-hidden="true" />{{ label }}
                  </span>
                </span>
              </div>
              <div v-for="row in activeBench.rows" :key="row.name" class="v2-bv-row">
                <div class="v2-bv-top">
                  <strong>{{ row.name }}</strong>
                  <span>{{ row.gooseText }}<template v-if="row.peerText"> vs {{ row.peerText }}</template></span>
                </div>
                <div class="v2-bv-tracks">
                  <div class="v2-bv-track">
                    <div class="v2-bv-fill" :class="row.tone" :style="{ width: `${row.goosePct}%` }" />
                  </div>
                  <div v-if="row.peerPct" class="v2-bv-track">
                    <div class="v2-bv-fill peer" :style="{ width: `${row.peerPct}%` }" />
                  </div>
                </div>
              </div>
            </div>
          </div>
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
  overflow-x: clip;
  background: var(--bg);
  color: var(--ink);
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

.v2-kicker-muted {
  color: var(--ink-muted);
}

.v2-kicker-dot {
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: var(--beak);
  flex-shrink: 0;
}

/* Band 1: Iconic Chiaroscuro Angular Chief Systems Goose Hero */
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
  max-height: 520px;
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
  min-height: 510px;
  padding: 0 clamp(18px, 3.8vw, 36px);
  display: grid;
  grid-template-columns: minmax(0, 1.05fr) minmax(0, 0.95fr);
  align-items: center;
}

.v2-hero-copy {
  padding: clamp(44px, 5vw, 64px) 0;
  max-width: 560px;
}

.v2-hero-h1 {
  margin: 16px 0 18px;
  font-family: var(--font-display);
  font-size: clamp(44px, 5.4vw, 70px);
  font-weight: 800;
  line-height: 1.02;
  letter-spacing: -0.042em;
  color: var(--ink);
}

.v2-accent-dot {
  color: var(--beak);
}

.v2-hero-sub {
  margin: 0 0 28px;
  font-size: clamp(16px, 1.35vw, 18px);
  line-height: 1.6;
  color: var(--ink-2);
  max-width: 44ch;
}

.v2-hero-actions {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 12px;
}

.v2-btn-lg {
  min-height: 44px;
  padding: 10px 20px;
  font-size: 14.5px;
  text-decoration: none;
}

.v2-btn-outline {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  min-height: 44px;
  padding: 10px 18px;
  border-radius: var(--radius-md);
  border: 1px solid var(--border-strong);
  background: var(--surface);
  color: var(--ink);
  font-family: var(--font-sans);
  font-size: 14.5px;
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
  margin-top: 20px;
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 10px;
  font-size: 12.5px;
  color: var(--ink-muted);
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

/* Calm 3-Pillar Architectural Strip */
.v2-pillars {
  position: relative;
  z-index: 2;
  border-top: 1px solid var(--border);
  background: var(--surface);
}

.v2-pillars-grid {
  max-width: 1220px;
  margin: 0 auto;
  padding: 0 clamp(18px, 3.8vw, 36px);
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
}

.v2-pillar {
  padding: 20px 24px;
  border-right: 1px solid var(--border);
}

.v2-pillar:first-child { padding-left: 0; }
.v2-pillar:last-child { border-right: 0; padding-right: 0; }

.v2-pillar-title {
  display: flex;
  align-items: center;
  gap: 8px;
  font-size: 13.5px;
  font-weight: 700;
  color: var(--ink);
}

.v2-pillar-title span {
  font-family: var(--font-mono);
  font-size: 11px;
  font-weight: 600;
  color: var(--brand-text);
}

.v2-pillar-desc {
  margin: 5px 0 0;
  font-size: 12.5px;
  line-height: 1.52;
  color: var(--ink-2);
}

/* 6-Card Infrastructure Entrypoint Grid */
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

@media (max-width: 960px) {
  .v2-infra-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
}

@media (max-width: 600px) {
  .v2-infra-grid {
    grid-template-columns: minmax(0, 1fr);
  }
}

/* Shared Bands */
.v2-band {
  padding: clamp(56px, 6.8vw, 84px) 0;
  border-bottom: 1px solid var(--border);
}

.v2-band-head {
  display: flex;
  flex-wrap: wrap;
  align-items: flex-end;
  justify-content: space-between;
  gap: 14px 20px;
  margin-bottom: 28px;
}

.v2-band-h2 {
  margin: 8px 0 0;
  padding: 0;
  border: 0;
  font-family: var(--font-display);
  font-size: clamp(26px, 3vw, 38px);
  font-weight: 700;
  letter-spacing: -0.034em;
  line-height: 1.12;
  color: var(--ink);
}

.v2-head-links {
  display: inline-flex;
  align-items: center;
  gap: 18px;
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

/* Band 2: Architecture Continuum */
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

.v2-arch-title-short,
.v2-bench-tab-short {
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

/* Band 3: Unified Interactive Benchmark Observatory */
.v2-bench-obs {
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  background: var(--surface);
  overflow: hidden;
}

.v2-bench-bar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  padding: 12px 20px;
  border-bottom: 1px solid var(--border);
  background: var(--surface-subtle);
}

.v2-bench-tabs {
  display: inline-flex;
  flex-wrap: wrap;
  gap: 6px;
}

.v2-bench-tab {
  padding: 7px 14px;
  border-radius: 5px;
  border: 1px solid transparent;
  background: transparent;
  color: var(--ink-2);
  font-family: var(--font-sans);
  font-size: 13px;
  font-weight: 600;
  cursor: pointer;
  transition: all 140ms ease;
}

.v2-bench-tab:hover { color: var(--ink); }

.v2-bench-tab.active {
  background: var(--surface);
  border-color: var(--border-strong);
  color: var(--ink);
}

.v2-bench-method {
  font-family: var(--font-mono);
  font-size: 10.5px;
  color: var(--ink-muted);
  letter-spacing: 0.04em;
}

.v2-bench-body {
  display: grid;
  grid-template-columns: minmax(0, 0.92fr) minmax(0, 1.08fr);
}

.v2-bench-story {
  padding: 30px 28px;
  border-right: 1px solid var(--border);
  display: flex;
  flex-direction: column;
  justify-content: space-between;
  gap: 24px;
}

.v2-bench-hero-row {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 10px;
}

.v2-bench-big {
  font-family: var(--font-mono);
  font-size: clamp(38px, 4.2vw, 54px);
  font-weight: 700;
  letter-spacing: -0.04em;
  line-height: 1;
  font-variant-numeric: tabular-nums;
  color: var(--ink);
}

.v2-bench-badge {
  padding: 4px 9px;
  border-radius: 4px;
  background: var(--accent-soft);
  color: var(--brand-text);
  font-family: var(--font-mono);
  font-size: 11.5px;
  font-weight: 700;
}

.v2-bench-copy {
  margin: 14px 0 0;
  font-size: 14.5px;
  line-height: 1.65;
  color: var(--ink-2);
  max-width: 44ch;
}

.v2-bench-facts {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 14px;
  padding-top: 18px;
  border-top: 1px solid var(--border);
}

.v2-bench-fact-k {
  font-size: 11px;
  color: var(--ink-muted);
}

.v2-bench-fact-v {
  margin-top: 3px;
  font-family: var(--font-mono);
  font-size: 12.5px;
  font-weight: 600;
  color: var(--ink);
}

.v2-bench-vis {
  padding: 30px 28px;
  display: flex;
  flex-direction: column;
  justify-content: center;
  gap: 20px;
}

.v2-vis-head {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  font-size: 11.5px;
  font-weight: 600;
  color: var(--ink-muted);
}

.v2-vis-legend {
  display: inline-flex;
  align-items: center;
  gap: 14px;
  color: var(--ink-2);
}

.v2-vis-legend i {
  display: inline-block;
  width: 10px;
  height: 10px;
  border-radius: 2px;
  margin-right: 5px;
  vertical-align: -1px;
}

.v2-bv-row {
  display: flex;
  flex-direction: column;
  gap: 7px;
}

.v2-bv-top {
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  align-items: baseline;
  gap: 8px;
  font-size: 13px;
}

.v2-bv-top strong {
  font-weight: 600;
  color: var(--ink);
}

.v2-bv-top span {
  font-family: var(--font-mono);
  font-size: 12px;
  color: var(--ink-2);
  font-variant-numeric: tabular-nums;
}

.v2-bv-tracks {
  display: flex;
  flex-direction: column;
  gap: 5px;
}

.v2-bv-track {
  height: 10px;
  background: var(--surface-subtle);
  border-radius: 2px;
  overflow: hidden;
}

.v2-bv-fill {
  height: 100%;
  border-radius: 2px;
  transition: width 320ms var(--gl-ease-swiss, cubic-bezier(0.22, 1, 0.36, 1));
}

.v2-bv-fill.goose { background: var(--gl-accent); }
.v2-bv-fill.teal { background: var(--gl-series-2); }
.v2-bv-fill.peer { background: #9DA4B4; opacity: 0.48; }

/* Band 4: Interactive 5-Layer z-index Execution Crew */
.v2-wip-pill {
  display: inline-flex;
  align-items: center;
  gap: 7px;
  padding: 5px 11px;
  border-radius: 4px;
  border: 1px solid var(--border);
  background: var(--surface);
  color: var(--ink-2);
  font-family: var(--font-mono);
  font-size: 10.5px;
  font-weight: 600;
  letter-spacing: 0.05em;
  white-space: nowrap;
}

.v2-wip-led {
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: var(--beak);
  box-shadow: 0 0 7px rgba(255, 92, 0, 0.6);
}

.flock-stage-shell {
  position: relative;
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  background: var(--surface);
  overflow: hidden;
}

.flock-stage-grid {
  position: absolute;
  inset: 0;
  z-index: 0;
  pointer-events: none;
  opacity: 0.72;
}

.flock-stage-canvas {
  position: relative;
  height: 344px;
  width: 100%;
  overflow: hidden;
  border-bottom: 1px solid var(--border);
}

.flock-layer {
  position: absolute;
  bottom: 0;
  left: 50%;
  z-index: var(--layer-z, 1);
  border: 0;
  padding: 0;
  background: transparent;
  cursor: pointer;
  display: flex;
  flex-direction: column;
  align-items: center;
  transition: transform 260ms var(--gl-ease-swiss, cubic-bezier(0.22, 1, 0.36, 1)),
    opacity 220ms ease;
  outline: none;
}

.flock-layer-img {
  display: block;
  width: auto;
  height: var(--layer-h, 280px);
  max-width: none;
  object-fit: contain;
  filter: drop-shadow(0 12px 18px rgba(0, 0, 0, 0.22));
  pointer-events: none;
}

.flock-layer-w1 { --layer-h: 264px; transform: translateX(-224%); }
.flock-layer-w2 { --layer-h: 282px; transform: translateX(-136%); }
.flock-layer-chief { --layer-h: 310px; transform: translateX(-50%); }
.flock-layer-w3 { --layer-h: 282px; transform: translateX(36%); }
.flock-layer-w4 { --layer-h: 264px; transform: translateX(128%); }

.flock-layer:hover,
.flock-layer:focus-visible,
.flock-layer.is-active { z-index: 6; }

.flock-layer-w1.is-active, .flock-layer-w1:hover { transform: translateX(-224%) translateY(-8px) scale(1.03); }
.flock-layer-w2.is-active, .flock-layer-w2:hover { transform: translateX(-136%) translateY(-8px) scale(1.03); }
.flock-layer-chief.is-active, .flock-layer-chief:hover { transform: translateX(-50%) translateY(-8px) scale(1.03); }
.flock-layer-w3.is-active, .flock-layer-w3:hover { transform: translateX(36%) translateY(-8px) scale(1.03); }
.flock-layer-w4.is-active, .flock-layer-w4:hover { transform: translateX(128%) translateY(-8px) scale(1.03); }

.flock-stage-canvas:hover .flock-layer:not(.is-active):not(:hover) {
  opacity: 0.72;
}

.flock-layer-tag {
  position: absolute;
  bottom: 10px;
  padding: 2px 7px;
  border-radius: 3px;
  background: rgba(14, 15, 18, 0.92);
  border: 1px solid rgba(255, 255, 255, 0.16);
  color: #F2F3F5;
  font-family: var(--font-mono);
  font-size: 10px;
  font-weight: 700;
  letter-spacing: 0.06em;
  opacity: 0;
  transform: translateY(4px);
  transition: opacity 180ms ease, transform 180ms ease;
  pointer-events: none;
}

.flock-layer.is-active .flock-layer-tag,
.flock-layer:hover .flock-layer-tag {
  opacity: 1;
  transform: translateY(0);
  border-color: var(--beak);
}

.flock-telemetry-bar {
  display: grid;
  grid-template-columns: minmax(0, 1.15fr) minmax(0, 1fr);
  gap: 16px;
  align-items: center;
  padding: 14px 18px;
  background: var(--gl-surface-recess, #14161B);
  color: #F2F3F5;
}

.flock-telemetry-chips {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
}

.flock-chip {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 6px 10px;
  border-radius: 5px;
  border: 1px solid rgba(255, 255, 255, 0.12);
  background: rgba(255, 255, 255, 0.03);
  color: #A6ADBB;
  font-family: var(--font-sans);
  font-size: 12px;
  font-weight: 500;
  cursor: pointer;
  transition: border-color 140ms ease, background-color 140ms ease, color 140ms ease;
}

.flock-chip:hover {
  border-color: rgba(255, 255, 255, 0.28);
  color: #F2F3F5;
}

.flock-chip.is-active {
  border-color: var(--beak);
  background: rgba(255, 92, 0, 0.14);
  color: #FFFFFF;
}

.flock-chip-code {
  font-family: var(--font-mono);
  font-size: 11px;
  font-weight: 700;
  color: var(--beak);
}

.flock-telemetry-readout {
  border-left: 1px solid rgba(255, 255, 255, 0.1);
  padding-left: 16px;
}

.flock-readout-head {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px;
  margin-bottom: 4px;
}

.flock-readout-led {
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: var(--gl-led-ok, #38D389);
  box-shadow: 0 0 7px rgba(56, 211, 137, 0.7);
}

.flock-readout-title {
  font-size: 13.5px;
  font-weight: 600;
  color: #FFFFFF;
}

.flock-readout-metric {
  margin-left: auto;
  font-family: var(--font-mono);
  font-size: 10.5px;
  font-weight: 600;
  letter-spacing: 0.05em;
  color: #49A89C;
}

.flock-readout-desc {
  margin: 0;
  font-size: 12.5px;
  line-height: 1.5;
  color: #A6ADBB;
}

/* Band 5: Footer + 10% Sticker Strip */
.v2-footer {
  padding: 40px 0 60px;
}

.v2-sticker-bar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 14px;
  padding: 14px 20px;
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  background: var(--surface);
  margin-bottom: 36px;
}

.v2-sticker-row {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: center;
  gap: 14px;
}

.v2-vinyl-sticker {
  height: 54px;
  width: auto;
  object-fit: contain;
  transform: rotate(var(--tilt, 0deg));
  filter: drop-shadow(0 4px 8px rgba(0, 0, 0, 0.16));
  transition: transform 220ms var(--gl-ease-swiss, cubic-bezier(0.22, 1, 0.36, 1));
}

.v2-vinyl-sticker:hover {
  transform: rotate(0deg) translateY(-4px) scale(1.08);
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

/* Responsive: Unfolded Foldables & Tablets (720px–960px) keep 2-col side-by-side Hero */
@media (max-width: 960px) {
  .v2-hero-stage {
    grid-template-columns: minmax(0, 1.15fr) minmax(0, 0.85fr);
    min-height: clamp(340px, 50vh, 440px);
  }
  .v2-hero-copy {
    padding: 26px 0 30px;
  }
  .v2-hero-h1 {
    margin: 12px 0 12px;
    font-size: clamp(36px, 5.2vw, 54px);
  }
  .v2-hero-sub {
    margin: 0 0 20px;
    font-size: 15.5px;
    max-width: 36ch;
  }
  .v2-hero-note {
    margin-top: 14px;
  }
  .v2-hero-img {
    right: clamp(-14px, 1vw, 18px);
    max-height: 410px;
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
  .v2-pillar {
    padding: 14px 16px;
  }
  .v2-pillar:first-child { padding-left: 0; }
  .v2-pillar:last-child { padding-right: 0; }
  .v2-arch-body,
  .v2-bench-body,
  .flock-telemetry-bar {
    grid-template-columns: minmax(0, 1fr);
  }
  .v2-arch-diagram,
  .v2-bench-story {
    border-right: 0;
    border-bottom: 1px solid var(--border);
  }
  .flock-telemetry-readout {
    border-left: 0;
    border-top: 1px solid rgba(255, 255, 255, 0.1);
    padding-left: 0;
    padding-top: 12px;
  }
  .v2-footer-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
  .v2-footer-brand {
    grid-column: 1 / -1;
    padding-bottom: 18px;
    border-bottom: 1px solid var(--border);
  }
  .flock-stage-canvas { height: 268px; }
  .flock-layer-w1 { --layer-h: 204px; transform: translateX(-196%); }
  .flock-layer-w2 { --layer-h: 220px; transform: translateX(-122%); }
  .flock-layer-chief { --layer-h: 242px; transform: translateX(-50%); }
  .flock-layer-w3 { --layer-h: 220px; transform: translateX(22%); }
  .flock-layer-w4 { --layer-h: 204px; transform: translateX(100%); }
  .flock-layer-w1.is-active, .flock-layer-w1:hover { transform: translateX(-196%) translateY(-6px) scale(1.03); }
  .flock-layer-w2.is-active, .flock-layer-w2:hover { transform: translateX(-122%) translateY(-6px) scale(1.03); }
  .flock-layer-chief.is-active, .flock-layer-chief:hover { transform: translateX(-50%) translateY(-6px) scale(1.03); }
  .flock-layer-w3.is-active, .flock-layer-w3:hover { transform: translateX(22%) translateY(-6px) scale(1.03); }
  .flock-layer-w4.is-active, .flock-layer-w4:hover { transform: translateX(100%) translateY(-6px) scale(1.03); }
}

/* Portrait Phones & Folded Outer Screens (<= 719px): centered portrait stacked Hero */
@media (max-width: 719px) {
  .v2-hero-photo {
    position: relative;
    inset: auto;
    max-width: none;
    margin: 0;
    height: 242px;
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
    padding: 12px 0 26px;
    max-width: 100%;
  }
  .v2-hero-sub {
    max-width: 44ch;
  }
  .v2-pillars-grid {
    grid-template-columns: minmax(0, 1fr);
  }
  .v2-pillar {
    border-right: 0;
    border-bottom: 1px solid var(--border);
    padding: 14px 0;
  }
  .v2-pillar:last-child { border-bottom: 0; }
}

@media (max-width: 640px) {
  .v2-wrap {
    padding: 0 16px;
  }
  .v2-band {
    padding: 44px 0;
  }
  .v2-band-head {
    gap: 10px;
    margin-bottom: 18px;
  }
  .v2-band-h2 {
    font-size: clamp(23px, 6.6vw, 28px);
    line-height: 1.15;
  }
  .v2-head-links {
    gap: 14px;
  }
  .v2-kicker {
    font-size: 12px;
    letter-spacing: 0.06em;
  }

  /* Mobile Hero: centered chiaroscuro portrait + crisp full-width CTA ergonomics */
  .v2-hero-photo {
    height: 214px;
  }
  .v2-hero-stage {
    padding: 0 16px;
  }
  .v2-hero-copy {
    padding: 6px 0 24px;
  }
  .v2-hero-h1 {
    margin: 10px 0 12px;
    font-size: clamp(36px, 10.2vw, 46px);
    line-height: 1.04;
  }
  .v2-hero-sub {
    margin: 0 0 20px;
    font-size: 15px;
    line-height: 1.56;
  }
  .v2-hero-actions {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 10px;
  }
  .v2-btn-lg,
  .v2-btn-outline {
    width: 100%;
    min-height: 46px;
    justify-content: center;
    padding: 10px 14px;
    font-size: 14.5px;
  }
  .v2-hero-note {
    margin-top: 12px;
    gap: 6px;
    flex-direction: column;
    align-items: stretch;
  }
  .v2-pip-pill {
    width: 100%;
    min-height: 42px;
    justify-content: space-between;
    padding: 8px 12px;
    border-radius: var(--radius-md);
  }
  .v2-pip-pill code {
    font-size: 12.5px;
  }
  .v2-pip-state {
    font-size: 12px;
    padding: 2px 8px;
    border-radius: 4px;
    background: var(--accent-soft);
  }
  .v2-pillars-grid {
    padding: 0 16px;
  }
  .v2-pillar {
    padding: 14px 0;
  }
  .v2-pillar-title {
    font-size: 14px;
  }
  .v2-pillar-title span {
    font-size: 12px;
  }
  .v2-pillar-desc {
    font-size: 13px;
  }

  /* Band 2: 1-row 3-segment tabs + vertical pipeline flow + key-value specs */
  .v2-arch-tabs {
    grid-template-columns: repeat(3, minmax(0, 1fr));
  }
  .v2-arch-tab {
    padding: 10px 8px;
    text-align: center;
    border-right: 1px solid var(--border);
    border-bottom: 2px solid transparent;
    min-height: 52px;
    display: flex;
    flex-direction: column;
    justify-content: center;
    align-items: center;
  }
  .v2-arch-tab:last-child {
    border-right: 0;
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
  .v2-arch-node-k {
    font-size: 11px;
  }
  .v2-arch-node-v {
    font-size: 14px;
  }
  .v2-arch-node-s {
    font-size: 12px;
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
  .v2-arch-spec-k {
    font-size: 11.5px;
    flex-shrink: 0;
  }
  .v2-arch-spec-v {
    margin-top: 0;
    font-size: 12px;
    text-align: right;
  }
  .v2-arch-code {
    padding: 16px;
    gap: 12px;
  }
  .v2-code-copy {
    min-height: 30px;
    padding: 4px 10px;
    font-size: 12px;
  }
  .v2-arch-pre {
    font-size: 12px;
    line-height: 1.6;
  }
  .v2-arch-code-foot {
    flex-direction: column;
    align-items: flex-start;
    gap: 6px;
  }

  /* Band 3: 1-row 4-column benchmark tier tabs + readable facts */
  .v2-bench-bar {
    padding: 10px 12px;
    gap: 8px;
    flex-direction: column;
    align-items: stretch;
  }
  .v2-bench-tabs {
    display: grid;
    grid-template-columns: repeat(4, minmax(0, 1fr));
    gap: 4px;
    width: 100%;
  }
  .v2-bench-tab {
    padding: 8px 4px;
    font-size: 12px;
    text-align: center;
    min-height: 36px;
    white-space: nowrap;
  }
  .v2-bench-tab-full {
    display: none;
  }
  .v2-bench-tab-short {
    display: inline;
  }
  .v2-bench-method {
    font-size: 10.5px;
    text-align: center;
    line-height: 1.35;
  }
  .v2-bench-story {
    padding: 20px 16px;
    gap: 16px;
  }
  .v2-bench-big {
    font-size: 38px;
  }
  .v2-bench-copy {
    font-size: 14px;
    margin-top: 10px;
  }
  .v2-bench-facts {
    grid-template-columns: minmax(0, 1fr);
    gap: 0;
    padding-top: 10px;
  }
  .v2-bench-facts > div {
    display: flex;
    align-items: baseline;
    justify-content: space-between;
    gap: 12px;
    padding: 7px 0;
    border-bottom: 1px dashed var(--border);
  }
  .v2-bench-facts > div:last-child {
    border-bottom: 0;
    padding-bottom: 0;
  }
  .v2-bench-fact-k {
    font-size: 11.5px;
    flex-shrink: 0;
  }
  .v2-bench-fact-v {
    margin-top: 0;
    font-size: 12px;
    text-align: right;
  }
  .v2-bench-vis {
    padding: 18px 16px 20px;
    gap: 16px;
  }
  .v2-vis-head {
    font-size: 12px;
  }
  .v2-bv-top {
    font-size: 13px;
    gap: 4px 8px;
  }

  /* Band 4: Execution Crew — zero overlap, swipeable dark telemetry chips */
  .v2-wip-pill {
    font-size: 11px;
    white-space: normal;
    line-height: 1.35;
  }
  .flock-stage-canvas {
    height: 206px;
  }
  .flock-layer-w1 { --layer-h: 146px; transform: translateX(-166%); }
  .flock-layer-w2 { --layer-h: 160px; transform: translateX(-106%); }
  .flock-layer-chief { --layer-h: 180px; transform: translateX(-50%); }
  .flock-layer-w3 { --layer-h: 160px; transform: translateX(6%); }
  .flock-layer-w4 { --layer-h: 146px; transform: translateX(68%); }
  .flock-layer-w1.is-active, .flock-layer-w1:hover { transform: translateX(-166%) translateY(-5px) scale(1.03); }
  .flock-layer-w2.is-active, .flock-layer-w2:hover { transform: translateX(-106%) translateY(-5px) scale(1.03); }
  .flock-layer-chief.is-active, .flock-layer-chief:hover { transform: translateX(-50%) translateY(-5px) scale(1.03); }
  .flock-layer-w3.is-active, .flock-layer-w3:hover { transform: translateX(6%) translateY(-5px) scale(1.03); }
  .flock-layer-w4.is-active, .flock-layer-w4:hover { transform: translateX(68%) translateY(-5px) scale(1.03); }
  .flock-telemetry-bar {
    padding: 14px;
    gap: 12px;
  }
  .flock-telemetry-chips {
    flex-wrap: nowrap;
    overflow-x: auto;
    -webkit-overflow-scrolling: touch;
    scrollbar-width: none;
    gap: 8px;
    padding-bottom: 2px;
  }
  .flock-telemetry-chips::-webkit-scrollbar {
    display: none;
  }
  .flock-chip {
    flex-shrink: 0;
    min-height: 36px;
    padding: 6px 11px;
    font-size: 12.5px;
    white-space: nowrap;
  }
  .flock-chip-code {
    font-size: 11.5px;
  }
  .flock-readout-head {
    gap: 6px 8px;
  }
  .flock-readout-metric {
    margin-left: 0;
    width: 100%;
    padding-left: 14px;
    font-size: 11.5px;
  }
  .flock-readout-desc {
    font-size: 13px;
  }

  /* Band 5: Sticker strip + compact 2-column footer */
  .v2-footer {
    padding: 32px 0 44px;
  }
  .v2-sticker-bar {
    padding: 14px 16px;
    justify-content: center;
    text-align: center;
    margin-bottom: 28px;
    gap: 12px;
  }
  .v2-sticker-row {
    display: grid;
    grid-template-columns: repeat(3, minmax(0, 1fr));
    justify-items: center;
    gap: 12px 16px;
    width: 100%;
  }
  .v2-vinyl-sticker {
    height: 46px;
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

@media (max-width: 385px) {
  .flock-layer-w1 { --layer-h: 138px; transform: translateX(-158%); }
  .flock-layer-w2 { --layer-h: 152px; transform: translateX(-102%); }
  .flock-layer-chief { --layer-h: 172px; transform: translateX(-50%); }
  .flock-layer-w3 { --layer-h: 152px; transform: translateX(2%); }
  .flock-layer-w4 { --layer-h: 138px; transform: translateX(62%); }
  .flock-layer-w1.is-active, .flock-layer-w1:hover { transform: translateX(-158%) translateY(-5px) scale(1.03); }
  .flock-layer-w2.is-active, .flock-layer-w2:hover { transform: translateX(-102%) translateY(-5px) scale(1.03); }
  .flock-layer-chief.is-active, .flock-layer-chief:hover { transform: translateX(-50%) translateY(-5px) scale(1.03); }
  .flock-layer-w3.is-active, .flock-layer-w3:hover { transform: translateX(2%) translateY(-5px) scale(1.03); }
  .flock-layer-w4.is-active, .flock-layer-w4:hover { transform: translateX(62%) translateY(-5px) scale(1.03); }
}

@media (prefers-reduced-motion: reduce) {
  .v2-bv-fill,
  .flock-layer,
  .v2-vinyl-sticker {
    transition: none;
  }
}
</style>
