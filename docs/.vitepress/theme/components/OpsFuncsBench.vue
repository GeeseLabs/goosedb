<!--
  Copyright 2026 GooseDB Developers

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

<script setup lang="ts">
import { computed, ref } from 'vue'
import receipt from '../../data/ops-funcs-latest.json'

interface OpsCase {
  id: string
  kind: 'operator' | 'function'
  category: string
  name: string
  sql: string
  rows_processed: number
  bytes_scanned: number
  median_ms: number
  min_ms: number
  max_ms: number
  throughput_mrows_per_sec: number
  throughput_mb_per_sec: number
  peak_rss_mib: number
  cpu_avg_cores: number
  status: string
  notes?: string
}

interface OpsReceipt {
  schema_version: number
  suite: string
  meta: {
    git_sha: string
    date_utc: string
    hardware: string
    threads: number
    build_profile: string
    warmup_runs: number
    measured_runs: number
  }
  summary: { total_cases: number; passed: number; failed: number; total_median_ms: number }
  cases: OpsCase[]
}

const props = withDefaults(defineProps<{ lang?: 'en' | 'zh' }>(), { lang: 'en' })
const isZh = computed(() => props.lang === 'zh')
const t = (en: string, zh: string) => (isZh.value ? zh : en)

const data = receipt as OpsReceipt
const meta = data.meta
const cases = data.cases

// Receipts recorded before a clean, idle-host baseline. Publishing a new receipt
// (different git_sha) clears the banner without touching this component.
const PRELIMINARY_SHAS = ['a32bc23f']
const preliminary = PRELIMINARY_SHAS.includes(meta.git_sha)

type Kind = 'all' | 'operator' | 'function'
type SortKey = 'latency' | 'mrows' | 'mbps' | 'cores' | 'rss'

const kind = ref<Kind>('all')
const category = ref<string>('all')
const query = ref('')
const sortKey = ref<SortKey>('latency')
const sortDesc = ref(false)
const open = ref<Set<string>>(new Set())
const copied = ref<string | null>(null)

const CATEGORY_ORDER = [
  'Scan & Filter',
  'HashJoin',
  'CrossJoin',
  'SetOps',
  'Aggregate',
  'Sort & TopN',
  'Window',
  'String',
  'Regex',
  'Date/Time',
  'JSON',
  'Cast & Math',
]

const counts = computed(() => ({
  all: cases.length,
  operator: cases.filter((c) => c.kind === 'operator').length,
  function: cases.filter((c) => c.kind === 'function').length,
}))

const categories = computed(() => {
  const pool = cases.filter((c) => kind.value === 'all' || c.kind === kind.value)
  const seen = new Map<string, number>()
  for (const c of pool) seen.set(c.category, (seen.get(c.category) ?? 0) + 1)
  const rank = (name: string) => {
    const i = CATEGORY_ORDER.indexOf(name)
    return i === -1 ? CATEGORY_ORDER.length : i
  }
  return [...seen.entries()]
    .sort((a, b) => rank(a[0]) - rank(b[0]) || a[0].localeCompare(b[0]))
    .map(([name, n]) => ({ name, n }))
})

function setKind(k: Kind) {
  kind.value = k
  if (category.value !== 'all' && !categories.value.some((c) => c.name === category.value)) category.value = 'all'
}

const sortValue: Record<SortKey, (c: OpsCase) => number> = {
  latency: (c) => c.median_ms,
  mrows: (c) => c.throughput_mrows_per_sec,
  mbps: (c) => c.throughput_mb_per_sec,
  cores: (c) => c.cpu_avg_cores,
  rss: (c) => c.peak_rss_mib,
}

function setSort(k: SortKey) {
  if (sortKey.value === k) sortDesc.value = !sortDesc.value
  else {
    sortKey.value = k
    sortDesc.value = k !== 'latency'
  }
}

const rows = computed(() => {
  const q = query.value.trim().toLowerCase()
  const list = cases.filter(
    (c) =>
      (kind.value === 'all' || c.kind === kind.value) &&
      (category.value === 'all' || c.category === category.value) &&
      (!q || c.name.toLowerCase().includes(q) || c.sql.toLowerCase().includes(q) || c.id.includes(q)),
  )
  const f = sortValue[sortKey.value]
  return list.sort((a, b) => (sortDesc.value ? f(b) - f(a) : f(a) - f(b)))
})

const maxMrows = computed(() => Math.max(1, ...rows.value.map((c) => c.throughput_mrows_per_sec)))
const maxMbps = computed(() => Math.max(1, ...rows.value.map((c) => c.throughput_mb_per_sec)))

const passRate = computed(() => (data.summary.total_cases ? (data.summary.passed / data.summary.total_cases) * 100 : 0))
const avgCoreUse = computed(() => {
  const ok = cases.filter((c) => c.status === 'ok')
  if (!ok.length || !meta.threads) return 0
  return (ok.reduce((s, c) => s + c.cpu_avg_cores, 0) / ok.length / meta.threads) * 100
})

function fmtMs(ms: number) {
  if (ms >= 1000) return `${(ms / 1000).toFixed(2)} s`
  if (ms >= 100) return `${ms.toFixed(0)} ms`
  return `${ms.toFixed(1)} ms`
}
function fmtNum(n: number) {
  if (n >= 1e9) return `${(n / 1e9).toFixed(1)}B`
  if (n >= 1e6) return `${(n / 1e6).toFixed(n % 1e6 === 0 ? 0 : 1)}M`
  if (n >= 1e3) return `${(n / 1e3).toFixed(0)}K`
  return String(n)
}
function fmtBytes(b: number) {
  if (b >= 1024 ** 3) return `${(b / 1024 ** 3).toFixed(2)} GiB`
  if (b >= 1024 ** 2) return `${(b / 1024 ** 2).toFixed(0)} MiB`
  return `${(b / 1024).toFixed(0)} KiB`
}
function coreRatio(c: OpsCase) {
  return meta.threads ? Math.min(1, c.cpu_avg_cores / meta.threads) : 0
}
function coreTone(c: OpsCase) {
  const r = coreRatio(c)
  return r >= 0.75 ? 'full' : r >= 0.4 ? 'mid' : 'low'
}

function toggle(id: string) {
  const next = new Set(open.value)
  if (next.has(id)) next.delete(id)
  else next.add(id)
  open.value = next
}

function shellCommand(sql: string) {
  return `goose --timing -c '${sql.replace(/'/g, `'\\''`)}'`
}

async function copy(text: string, key: string) {
  try {
    await navigator.clipboard.writeText(text)
  } catch {
    const ta = document.createElement('textarea')
    ta.value = text
    ta.setAttribute('readonly', '')
    ta.style.position = 'fixed'
    ta.style.opacity = '0'
    document.body.appendChild(ta)
    ta.select()
    document.execCommand('copy')
    document.body.removeChild(ta)
  }
  copied.value = key
  setTimeout(() => {
    if (copied.value === key) copied.value = null
  }, 1400)
}

const dateLabel = computed(() => meta.date_utc.replace('T', ' ').replace(/:\d\dZ$/, ' UTC').replace(/Z$/, ' UTC'))
const sortOptions = computed<{ key: SortKey; label: string }[]>(() => [
  { key: 'latency', label: t('Latency', '延迟') },
  { key: 'mrows', label: 'M rows/s' },
  { key: 'mbps', label: 'MB/s' },
  { key: 'cores', label: t('Cores', '核利用') },
  { key: 'rss', label: 'RSS' },
])
</script>

<template>
  <div class="ob">
    <div class="ob-wrap">
      <!-- 1. Header -->
      <header class="ob-head">
        <div class="ob-head-row">
          <h1 class="ob-h1">{{ t('Operator & Function Benchmarks', '算子与函数性能基准') }}</h1>
          <nav class="ob-nav mono">
            <a :href="isZh ? '/zh/benchmarks/' : '/benchmarks/'">{{ t('Query matrix →', '查询矩阵 →') }}</a>
            <a :href="isZh ? '/zh/benchmarks/reproduce' : '/benchmarks/reproduce'">{{ t('Reproduce →', '复现指南 →') }}</a>
          </nav>
        </div>
        <p class="ob-lede">
          {{
            t(
              'Every core operator and high-traffic function, measured in isolation with one deterministic SQL statement each. Copy any query and run it on your own machine.',
              '每个核心算子与高频函数各用一条确定性 SQL 单独测量。任意一条都可以一键复制，在你自己的机器上复现。',
            )
          }}
        </p>
        <div class="ob-subline mono">
          <span>{{ meta.hardware }}</span>
          <span>{{ meta.threads }}T</span>
          <span>{{ meta.build_profile }}</span>
          <span>{{ meta.warmup_runs }} {{ t('warmup', '预热') }} + {{ meta.measured_runs }} {{ t('measured (median)', '实测（取中位数）') }}</span>
          <a :href="`https://github.com/GeeseLabs/goosedb/commit/${meta.git_sha}`" target="_blank" rel="noopener" class="ob-sha">
            {{ meta.git_sha.slice(0, 7) }} ↗
          </a>
          <span>{{ dateLabel }}</span>
        </div>
      </header>

      <div v-if="preliminary" class="ob-banner" role="note">
        <strong class="mono">{{ t('PRELIMINARY', '初步数据') }}</strong>
        <span>
          {{
            t(
              'Measured on a busy shared host. Answers are verified, but timings will be replaced by a clean baseline on an idle machine.',
              '在负载较高的共享主机上测得。结果正确性已校验，但耗时数据后续会替换为空闲机器上的干净基线。',
            )
          }}
        </span>
      </div>

      <!-- 2. Summary strip -->
      <section class="ob-stats">
        <div class="ob-stat">
          <span class="ob-stat-k mono">{{ t('Cases', '用例') }}</span>
          <span class="ob-stat-v mono">{{ data.summary.total_cases }}</span>
          <span class="ob-stat-s">{{ counts.operator }} {{ t('operators', '算子') }} · {{ counts.function }} {{ t('functions', '函数') }}</span>
        </div>
        <div class="ob-stat">
          <span class="ob-stat-k mono">{{ t('Pass rate', '通过率') }}</span>
          <span class="ob-stat-v mono" :class="{ err: data.summary.failed > 0 }">{{ passRate.toFixed(passRate === 100 ? 0 : 1) }}%</span>
          <span class="ob-stat-s">{{ data.summary.passed }} {{ t('ok', '通过') }} · {{ data.summary.failed }} {{ t('failed', '失败') }}</span>
        </div>
        <div class="ob-stat">
          <span class="ob-stat-k mono">{{ t('Suite total', '全套耗时') }}</span>
          <span class="ob-stat-v mono">{{ fmtMs(data.summary.total_median_ms) }}</span>
          <span class="ob-stat-s">{{ t('sum of per-case medians', '各用例中位耗时之和') }}</span>
        </div>
        <div class="ob-stat">
          <span class="ob-stat-k mono">{{ t('Avg core use', '平均核利用') }}</span>
          <span class="ob-stat-v mono">{{ avgCoreUse.toFixed(0) }}%</span>
          <span class="ob-stat-s">{{ t(`of ${meta.threads} threads`, `${meta.threads} 线程中`) }}</span>
        </div>
      </section>

      <!-- 3. Toolbar -->
      <section class="ob-toolbar">
        <div class="ob-row">
          <div class="ob-tabs" role="tablist" :aria-label="t('Kind', '类型')">
            <button type="button" role="tab" :aria-selected="kind === 'all'" :class="{ active: kind === 'all' }" @click="setKind('all')">
              {{ t('All', '全部') }} <span>{{ counts.all }}</span>
            </button>
            <button type="button" role="tab" :aria-selected="kind === 'operator'" :class="{ active: kind === 'operator' }" @click="setKind('operator')">
              {{ t('Operators', '算子') }} <span>{{ counts.operator }}</span>
            </button>
            <button type="button" role="tab" :aria-selected="kind === 'function'" :class="{ active: kind === 'function' }" @click="setKind('function')">
              {{ t('Functions', '函数') }} <span>{{ counts.function }}</span>
            </button>
          </div>
          <div class="ob-sort" role="group" :aria-label="t('Sort by', '排序')">
            <span class="ob-sort-k mono">{{ t('Sort', '排序') }}</span>
            <button
              v-for="o in sortOptions"
              :key="o.key"
              type="button"
              :class="{ active: sortKey === o.key }"
              :aria-pressed="sortKey === o.key"
              @click="setSort(o.key)"
            >
              {{ o.label }}<span v-if="sortKey === o.key" class="ob-arrow">{{ sortDesc ? '↓' : '↑' }}</span>
            </button>
          </div>
        </div>
        <div class="ob-row">
          <div class="ob-pills">
            <button type="button" class="ob-pill" :class="{ active: category === 'all' }" @click="category = 'all'">
              {{ t('All categories', '全部分类') }}
            </button>
            <button
              v-for="c in categories"
              :key="c.name"
              type="button"
              class="ob-pill"
              :class="{ active: category === c.name }"
              @click="category = category === c.name ? 'all' : c.name"
            >
              {{ c.name }} <span>{{ c.n }}</span>
            </button>
          </div>
          <input
            v-model="query"
            class="ob-search mono"
            type="search"
            :placeholder="t('Search name or SQL…', '按名称或 SQL 搜索…')"
            :aria-label="t('Search name or SQL', '按名称或 SQL 搜索')"
          />
        </div>
      </section>

      <!-- 4. Case list -->
      <section class="ob-list">
        <div class="ob-thead mono" aria-hidden="true">
          <span>{{ t('Case', '用例') }}</span>
          <span>{{ t('Throughput', '吞吐') }}</span>
          <span class="num">{{ t('Median (min–max)', '中位（最小–最大）') }}</span>
          <span>{{ t('Core parallelism', '核并行度') }}</span>
          <span class="num">{{ t('Peak RSS', '峰值内存') }}</span>
          <span />
        </div>

        <p v-if="!rows.length" class="ob-empty">{{ t('No cases match these filters.', '没有符合筛选条件的用例。') }}</p>

        <article v-for="c in rows" :key="c.id" class="ob-case" :class="{ open: open.has(c.id), bad: c.status !== 'ok' }">
          <button type="button" class="ob-case-main" :aria-expanded="open.has(c.id)" @click="toggle(c.id)">
            <span class="ob-c-name">
              <span class="ob-c-title">{{ c.name }}</span>
              <span class="ob-c-meta mono">
                <span class="ob-tag" :class="c.kind">{{ c.kind === 'operator' ? t('OP', '算子') : t('FN', '函数') }}</span>
                <span>{{ c.category }}</span>
                <span v-if="c.status !== 'ok'" class="ob-tag err">{{ c.status }}</span>
              </span>
            </span>

            <span class="ob-c-tput">
              <span class="ob-bar-line">
                <span class="ob-track"><span class="ob-fill rows" :style="{ width: `${(c.throughput_mrows_per_sec / maxMrows) * 100}%` }" /></span>
                <span class="ob-bar-v mono">{{ c.throughput_mrows_per_sec.toFixed(c.throughput_mrows_per_sec >= 100 ? 0 : 1) }} <em>M rows/s</em></span>
              </span>
              <span class="ob-bar-line">
                <span class="ob-track"><span class="ob-fill bytes" :style="{ width: `${(c.throughput_mb_per_sec / maxMbps) * 100}%` }" /></span>
                <span class="ob-bar-v mono">{{ c.throughput_mb_per_sec.toFixed(0) }} <em>MB/s</em></span>
              </span>
            </span>

            <span class="ob-c-lat mono">
              <strong>{{ fmtMs(c.median_ms) }}</strong>
              <span>{{ c.min_ms.toFixed(1) }}–{{ c.max_ms.toFixed(1) }}</span>
            </span>

            <span class="ob-c-cores">
              <span class="ob-cores-track" :title="`${c.cpu_avg_cores} / ${meta.threads}`">
                <span class="ob-cores-fill" :class="coreTone(c)" :style="{ width: `${coreRatio(c) * 100}%` }" />
              </span>
              <span class="ob-bar-v mono">{{ c.cpu_avg_cores.toFixed(1) }} <em>/ {{ meta.threads }}</em></span>
            </span>

            <span class="ob-c-rss mono">{{ c.peak_rss_mib.toFixed(0) }} <em>MiB</em></span>
            <span class="ob-c-chev mono" aria-hidden="true">{{ open.has(c.id) ? '−' : '+' }}</span>
          </button>

          <div v-if="open.has(c.id)" class="ob-detail">
            <div class="ob-detail-head mono">
              <span>{{ c.id }}</span>
              <span>{{ fmtNum(c.rows_processed) }} {{ t('rows', '行') }} · {{ fmtBytes(c.bytes_scanned) }}</span>
              <span class="ob-copy-group">
                <button type="button" class="ob-copy" @click="copy(c.sql, `${c.id}:sql`)">
                  {{ copied === `${c.id}:sql` ? t('Copied', '已复制') : t('Copy SQL', '复制 SQL') }}
                </button>
                <button type="button" class="ob-copy" @click="copy(shellCommand(c.sql), `${c.id}:cmd`)">
                  {{ copied === `${c.id}:cmd` ? t('Copied', '已复制') : t('Copy command', '复制命令') }}
                </button>
              </span>
            </div>
            <pre class="ob-sql mono"><code>{{ c.sql }}</code></pre>
            <p v-if="c.notes" class="ob-notes">{{ c.notes }}</p>
          </div>
        </article>
      </section>

      <!-- 5. Method -->
      <section class="ob-method">
        <h2 class="ob-h2">{{ t('How to read this page', '如何阅读') }}</h2>
        <ul>
          <li>
            {{
              t(
                `Each case runs ${meta.warmup_runs} warmup + ${meta.measured_runs} measured times; the median is shown with the min–max spread.`,
                `每个用例 ${meta.warmup_runs} 次预热 + ${meta.measured_runs} 次实测，展示中位耗时与最小–最大抖动区间。`,
              )
            }}
          </li>
          <li>
            {{
              t(
                'Core parallelism is average busy cores divided by worker threads: a short bar points to a serial bottleneck, a full bar means the machine is saturated.',
                '核并行度 = 平均忙碌核数 ÷ 工作线程数：短条意味着存在串行瓶颈，满条说明机器被吃满。',
              )
            }}
          </li>
          <li>
            {{
              t(
                'Results are asserted for correctness before timing counts, so a fast wrong answer never shows up here.',
                '每个用例先断言结果正确再计时，算错了的“快”不会出现在这里。',
              )
            }}
          </li>
        </ul>
      </section>
    </div>
  </div>
</template>

<style scoped>
.ob {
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
.ob-wrap {
  max-width: 1160px;
  margin: 0 auto;
  padding: 0 28px;
}

/* Header */
.ob-head {
  padding-bottom: 16px;
  border-bottom: 1px solid var(--gl-rule);
}
.ob-head-row {
  display: flex;
  flex-wrap: wrap;
  align-items: baseline;
  justify-content: space-between;
  gap: 8px 20px;
}
.ob-h1 {
  margin: 0;
  font-size: clamp(24px, 3vw, 32px);
  font-weight: 700;
  letter-spacing: -0.035em;
  line-height: 1.1;
}
.ob-nav {
  display: inline-flex;
  gap: 16px;
  font-size: 12.5px;
}
.ob-nav a {
  color: var(--gl-ink-3);
  text-decoration: none;
  transition: color 120ms var(--gl-ease-swiss);
}
.ob-nav a:hover {
  color: var(--gl-accent-text);
}
.ob-lede {
  margin: 10px 0 12px;
  max-width: 760px;
  color: var(--gl-ink-2);
}
.ob-subline {
  display: flex;
  flex-wrap: wrap;
  gap: 4px 14px;
  font-size: 12px;
  color: var(--gl-ink-3);
}
.ob-sha {
  color: var(--gl-ink-2);
  text-decoration: underline;
  text-underline-offset: 2px;
}
.ob-sha:hover {
  color: var(--gl-accent-text);
}

.ob-banner {
  display: flex;
  flex-wrap: wrap;
  align-items: baseline;
  gap: 4px 12px;
  margin-top: 16px;
  padding: 10px 14px;
  border: 1px solid var(--gl-amber);
  border-left-width: 3px;
  border-radius: var(--gl-radius-sm);
  background: var(--gl-amber-soft);
  font-size: 13px;
  color: var(--gl-ink-2);
}
.ob-banner strong {
  font-size: 12px;
  letter-spacing: 0.08em;
  color: var(--gl-amber);
}

/* Stats */
.ob-stats {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  margin-top: 18px;
  border: 1px solid var(--gl-rule);
  border-radius: var(--gl-radius-md);
  overflow: hidden;
}
.ob-stat {
  display: flex;
  flex-direction: column;
  gap: 2px;
  padding: 14px 16px;
  border-left: 1px solid var(--gl-rule);
  min-width: 0;
}
.ob-stat:first-child {
  border-left: 0;
}
.ob-stat-k {
  font-size: 12px;
  text-transform: uppercase;
  letter-spacing: 0.08em;
  color: var(--gl-ink-3);
}
.ob-stat-v {
  font-size: 26px;
  font-weight: 700;
  letter-spacing: -0.02em;
  line-height: 1.2;
}
.ob-stat-v.err {
  color: var(--gl-err);
}
.ob-stat-s {
  font-size: 12.5px;
  color: var(--gl-ink-3);
}

/* Toolbar */
.ob-toolbar {
  display: flex;
  flex-direction: column;
  gap: 12px;
  padding: 20px 0 14px;
}
.ob-row {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 10px 16px;
}
.ob-tabs {
  display: inline-flex;
  gap: 18px;
  border-bottom: 1px solid var(--gl-rule);
}
.ob-tabs button {
  position: relative;
  border: 0;
  background: transparent;
  padding: 5px 2px 7px;
  font-family: var(--gl-font-mono);
  font-size: 13px;
  font-weight: 600;
  color: var(--gl-ink-2);
  cursor: pointer;
}
.ob-tabs button span {
  color: var(--gl-ink-3);
  font-weight: 500;
}
.ob-tabs button.active {
  color: var(--gl-ink-1);
  font-weight: 700;
}
.ob-tabs button.active::after {
  content: '';
  position: absolute;
  left: 0;
  right: 0;
  bottom: -1px;
  height: 2px;
  background: var(--gl-brand-orange);
}
.ob-sort {
  display: inline-flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 2px;
  padding: 2px;
  background: var(--gl-surface-subtle);
  border: 1px solid var(--gl-rule);
  border-radius: var(--gl-radius-sm);
}
.ob-sort-k {
  padding: 0 8px 0 6px;
  font-size: 12px;
  color: var(--gl-ink-3);
}
.ob-sort button {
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
}
.ob-sort button.active {
  background: var(--gl-surface);
  color: var(--gl-ink-1);
  box-shadow: inset 0 0 0 1px var(--gl-rule);
}
.ob-arrow {
  margin-left: 4px;
  color: var(--gl-accent-text);
}
.ob-pills {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
  flex: 1 1 520px;
}
.ob-pill {
  height: 28px;
  padding: 0 12px;
  border: 1px solid var(--gl-rule);
  border-radius: var(--gl-radius-pill);
  background: transparent;
  color: var(--gl-ink-2);
  font-family: var(--gl-font-sans);
  font-size: 12.5px;
  font-weight: 600;
  cursor: pointer;
  white-space: nowrap;
  transition: border-color 120ms var(--gl-ease-swiss), color 120ms var(--gl-ease-swiss);
}
.ob-pill span {
  margin-left: 2px;
  font-family: var(--gl-font-mono);
  font-weight: 500;
  color: var(--gl-ink-3);
}
.ob-pill:hover {
  border-color: var(--gl-ink-3);
  color: var(--gl-ink-1);
}
.ob-pill.active {
  border-color: var(--gl-brand-orange);
  background: var(--gl-accent-soft);
  color: var(--gl-accent-text);
}
.ob-pill.active span {
  color: var(--gl-accent-text);
}
.ob-search {
  flex: 0 1 260px;
  min-width: 0;
  height: 32px;
  padding: 0 12px;
  border: 1px solid var(--gl-rule);
  border-radius: var(--gl-radius-sm);
  background: var(--gl-surface);
  color: var(--gl-ink-1);
  font-size: 12.5px;
}
.ob-search:focus {
  outline: 2px solid var(--gl-brand-orange);
  outline-offset: -1px;
}

/* List */
.ob-list {
  border-top: 1px solid var(--gl-rule-strong);
}
.ob-thead,
.ob-case-main {
  display: grid;
  grid-template-columns: minmax(0, 2.2fr) minmax(0, 1.9fr) minmax(0, 1fr) minmax(0, 1.25fr) minmax(0, 0.7fr) 20px;
  align-items: center;
  gap: 16px;
}
.ob-thead {
  padding: 8px 4px;
  font-size: 12px;
  text-transform: uppercase;
  letter-spacing: 0.06em;
  color: var(--gl-ink-3);
  border-bottom: 1px solid var(--gl-rule);
}
.num {
  text-align: right;
}
.ob-empty {
  padding: 28px 4px;
  color: var(--gl-ink-3);
}
.ob-case {
  border-bottom: 1px solid var(--gl-rule);
}
.ob-case.open {
  background: var(--gl-surface-subtle);
}
.ob-case-main {
  width: 100%;
  padding: 12px 4px;
  border: 0;
  background: transparent;
  color: inherit;
  font: inherit;
  text-align: left;
  cursor: pointer;
}
.ob-case-main:hover {
  background: var(--gl-surface-subtle);
}
.ob-case-main:focus-visible {
  outline: 2px solid var(--gl-brand-orange);
  outline-offset: -2px;
}
.ob-c-name {
  display: flex;
  flex-direction: column;
  gap: 3px;
  min-width: 0;
}
.ob-c-title {
  font-weight: 600;
  letter-spacing: -0.01em;
  overflow-wrap: anywhere;
}
.ob-c-meta {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px;
  font-size: 12px;
  color: var(--gl-ink-3);
}
.ob-tag {
  padding: 0 6px;
  border-radius: 3px;
  font-size: 12px;
  font-weight: 700;
  line-height: 18px;
}
.ob-tag.operator {
  background: var(--gl-accent-soft);
  color: var(--gl-accent-text);
}
.ob-tag.function {
  background: var(--gl-teal-soft);
  color: var(--gl-teal);
}
.ob-tag.err {
  background: var(--gl-err-soft);
  color: var(--gl-err);
}
.ob-c-tput {
  display: flex;
  flex-direction: column;
  gap: 6px;
  min-width: 0;
}
.ob-bar-line,
.ob-c-cores {
  display: grid;
  grid-template-columns: minmax(0, 1fr) auto;
  align-items: center;
  gap: 10px;
  min-width: 0;
}
.ob-track,
.ob-cores-track {
  position: relative;
  height: 6px;
  border-radius: var(--gl-radius-pill);
  background: var(--gl-rule);
  overflow: hidden;
}
.ob-fill,
.ob-cores-fill {
  position: absolute;
  inset: 0 auto 0 0;
  border-radius: inherit;
}
.ob-fill.rows {
  background: var(--gl-viz-1);
}
.ob-fill.bytes {
  background: var(--gl-viz-2);
}
.ob-cores-track {
  height: 8px;
  border-radius: 2px;
  background: repeating-linear-gradient(90deg, var(--gl-rule) 0 calc(6.25% - 1px), transparent calc(6.25% - 1px) 6.25%);
}
.ob-cores-fill {
  border-radius: 2px;
}
.ob-cores-fill.full {
  background: var(--gl-teal);
}
.ob-cores-fill.mid {
  background: var(--gl-amber);
}
.ob-cores-fill.low {
  background: var(--gl-err);
}
.ob-bar-v {
  min-width: 96px;
  font-size: 12.5px;
  font-weight: 600;
  white-space: nowrap;
}
.ob-c-cores .ob-bar-v {
  min-width: 64px;
}
.ob-bar-v em,
.ob-c-rss em {
  font-style: normal;
  font-weight: 500;
  color: var(--gl-ink-3);
}
.ob-c-lat {
  display: flex;
  flex-direction: column;
  align-items: flex-end;
  gap: 1px;
}
.ob-c-lat strong {
  font-size: 15px;
  font-weight: 700;
}
.ob-c-lat span {
  font-size: 12px;
  color: var(--gl-ink-3);
}
.ob-c-rss {
  text-align: right;
  font-size: 13px;
  font-weight: 600;
  white-space: nowrap;
}
.ob-c-chev {
  text-align: center;
  font-size: 16px;
  color: var(--gl-ink-3);
}

.ob-detail {
  padding: 0 4px 16px;
}
.ob-detail-head {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px 16px;
  margin-bottom: 8px;
  font-size: 12px;
  color: var(--gl-ink-3);
}
.ob-copy-group {
  display: inline-flex;
  gap: 6px;
  margin-left: auto;
}
.ob-copy {
  height: 28px;
  padding: 0 12px;
  border: 1px solid var(--gl-rule);
  border-radius: var(--gl-radius-sm);
  background: var(--gl-surface);
  color: var(--gl-ink-1);
  font-family: var(--gl-font-mono);
  font-size: 12px;
  font-weight: 600;
  cursor: pointer;
}
.ob-copy:hover {
  border-color: var(--gl-brand-orange);
  color: var(--gl-accent-text);
}
.ob-sql {
  margin: 0;
  padding: 12px 14px;
  border-radius: var(--gl-radius-sm);
  background: var(--gl-oled-bg);
  color: var(--gl-oled-ink);
  font-size: 12.5px;
  line-height: 1.6;
  white-space: pre-wrap;
  overflow-wrap: anywhere;
}
.ob-notes {
  margin: 8px 0 0;
  font-size: 13px;
  color: var(--gl-ink-2);
}

/* Method */
.ob-method {
  margin-top: 28px;
  padding-top: 16px;
  border-top: 1px solid var(--gl-rule);
}
.ob-h2 {
  margin: 0 0 8px;
  font-size: 16px;
  font-weight: 700;
  letter-spacing: -0.01em;
}
.ob-method ul {
  margin: 0;
  padding-left: 18px;
  color: var(--gl-ink-2);
  font-size: 13.5px;
}
.ob-method li + li {
  margin-top: 4px;
}

/* Responsive */
@media (max-width: 960px) {
  .ob-stats {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
  .ob-stat:nth-child(3) {
    border-left: 0;
  }
  .ob-stat:nth-child(n + 3) {
    border-top: 1px solid var(--gl-rule);
  }
  .ob-thead {
    display: none;
  }
  .ob-case-main {
    grid-template-columns: minmax(0, 1fr) auto;
    grid-template-areas:
      'name lat'
      'tput tput'
      'cores rss';
    gap: 10px 14px;
  }
  .ob-c-name {
    grid-area: name;
  }
  .ob-c-lat {
    grid-area: lat;
    align-self: start;
  }
  .ob-c-tput {
    grid-area: tput;
  }
  .ob-c-cores {
    grid-area: cores;
  }
  .ob-c-rss {
    grid-area: rss;
  }
  .ob-c-chev {
    display: none;
  }
}
@media (max-width: 640px) {
  .ob-wrap {
    padding: 0 16px;
  }
  .ob-search {
    flex: 1 1 100%;
  }
  .ob-sort {
    width: 100%;
  }
  .ob-copy-group {
    margin-left: 0;
  }
  .ob-stat-v {
    font-size: 22px;
  }
}
</style>
