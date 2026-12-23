// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import m8gdIndex from '../data/m8gd-history/index.json'
import { runs as sf100Runs } from './benchHistory'

export interface MatrixQueryRow {
  id: string
  suite: 'tpch' | 'tpcds'
  goose_status: 'ok' | 'error'
  goose_s: number | null
  goose_rss_gib: number | null
  goose_spill_gib: number | null
  duck_status: 'ok' | 'oom' | 'error'
  duck_s: number | null
  duck_rss_gib: number | null
  duck_spill_gib: number | null
  duck_error: string | null
  speedup_vs_duck: number | null
  ratio_vs_duck: number | null
  verified: boolean
  base_status?: 'ok' | 'error'
  base_s?: number | null
  base_rss_gib?: number | null
  delta_vs_base_pct?: number | null
}

export interface MatrixSuiteSummary {
  total_queries: number
  common_queries: number
  goose_ok: number
  duck_ok: number
  duck_failed: string[]
  goose_total_all_s: number
  goose_total_common_s: number
  duck_total_common_s: number
  speedup_vs_duck: number
  geomean_goose_over_duck: number
  goose_wins: number
  duck_wins: number
  goose_max_rss_gib: number
  duck_max_rss_gib: number
  goose_total_spill_gib: number
  duck_total_spill_gib: number
  base_total_s?: number
  delta_vs_base_pct?: number
  geomean_vs_base?: number
  faster_than_base?: number
}

export interface MatrixRun {
  run_id: string
  label: string
  date: string
  commit_date: string
  scale_factor: number
  hardware: {
    instance_type: string
    cloud: string
    cpu: string
    vcpus: number
    ram_gib: number
    storage: string
    arch: string
  }
  goose_revision: string
  goose_commit: string
  base_revision: string | null
  base_label: string | null
  duckdb_version: string
  threads: number
  memory_gib: number
  pairs_per_query: number
  cold_cache_protocol: string
  datasets?: Record<string, { total_gib: number; compression: string; row_group_size: number }>
  summary: {
    all: MatrixSuiteSummary
    tpch?: MatrixSuiteSummary
    tpcds?: MatrixSuiteSummary
  }
  queries: MatrixQueryRow[]
}

const m8gdFiles = import.meta.glob<MatrixRun>('../data/m8gd-history/*.json', {
  eager: true,
  import: 'default',
})

const m8gdRuns: MatrixRun[] = m8gdIndex.runs
  .map((entry) => m8gdFiles[`../data/m8gd-history/${entry.file}`])
  .filter((r): r is MatrixRun => Boolean(r))

// Normalize existing SF100 i8g.4xlarge runs into the same MatrixRun shape so
// users can switch smoothly between SF1000 m8gd.8xlarge and SF100 i8g.4xlarge.
const normalizedSf100Runs: MatrixRun[] = sf100Runs.map(({ meta, data }) => {
  const queries: MatrixQueryRow[] = data.queries.map((q) => ({
    id: q.id,
    suite: q.suite,
    goose_status: 'ok',
    goose_s: q.goose_s,
    goose_rss_gib: q.goose_rss_gib,
    goose_spill_gib: 0,
    duck_status: 'ok',
    duck_s: q.duck_s,
    duck_rss_gib: q.duck_rss_gib,
    duck_spill_gib: 0,
    duck_error: null,
    speedup_vs_duck: q.goose_s > 0 ? Number((q.duck_s / q.goose_s).toFixed(3)) : null,
    ratio_vs_duck: q.ratio,
    verified: true,
  }))
  queries.sort((a, b) => {
    const so = (a.suite === 'tpch' ? 0 : 1) - (b.suite === 'tpch' ? 0 : 1)
    if (so !== 0) return so
    return parseInt(a.id.replace(/\D+/g, ''), 10) - parseInt(b.id.replace(/\D+/g, ''), 10)
  })

  const buildSuite = (rows: MatrixQueryRow[], raw: {
    count: number
    goose_total_s: number
    duck_total_s: number
    geomean_ratio: number
    goose_wins: number
    duck_wins: number
  }): MatrixSuiteSummary => ({
    total_queries: raw.count,
    common_queries: raw.count,
    goose_ok: raw.count,
    duck_ok: raw.count,
    duck_failed: [],
    goose_total_all_s: Number(raw.goose_total_s.toFixed(2)),
    goose_total_common_s: Number(raw.goose_total_s.toFixed(2)),
    duck_total_common_s: Number(raw.duck_total_s.toFixed(2)),
    speedup_vs_duck: Number((raw.duck_total_s / raw.goose_total_s).toFixed(3)),
    geomean_goose_over_duck: raw.geomean_ratio,
    goose_wins: raw.goose_wins,
    duck_wins: raw.duck_wins,
    goose_max_rss_gib: Number(Math.max(...rows.map((r) => r.goose_rss_gib ?? 0), 0).toFixed(2)),
    duck_max_rss_gib: Number(Math.max(...rows.map((r) => r.duck_rss_gib ?? 0), 0).toFixed(2)),
    goose_total_spill_gib: 0,
    duck_total_spill_gib: 0,
  })

  return {
    run_id: `sf100-i8g4xl-${meta.revision}`,
    label: `SF100 · i8g.4xlarge (${meta.revision})`,
    date: data.date,
    commit_date: data.commit_date,
    scale_factor: 100,
    hardware: {
      instance_type: 'i8g.4xlarge',
      cloud: 'AWS',
      cpu: 'Graviton4 (Neoverse-V2)',
      vcpus: data.threads,
      ram_gib: 128,
      storage: 'AWS Nitro Gen3 NVMe',
      arch: 'aarch64',
    },
    goose_revision: data.goose_revision,
    goose_commit: data.goose_commit,
    base_revision: null,
    base_label: null,
    duckdb_version: data.duckdb_version,
    threads: data.threads,
    memory_gib: data.memory_gib,
    pairs_per_query: data.pairs_per_query,
    cold_cache_protocol: 'posix_fadvise(DONTNEED) + mincore()==0 paired cold runs',
    summary: {
      all: buildSuite(queries, data.summary.all),
      tpch: buildSuite(
        queries.filter((q) => q.suite === 'tpch'),
        data.summary.tpch,
      ),
      tpcds: buildSuite(
        queries.filter((q) => q.suite === 'tpcds'),
        data.summary.tpcds,
      ),
    },
    queries,
  }
})

export interface PublicTierSpec {
  id: 'S-64' | 'S-32' | 'D-64' | 'D-128'
  kind: 'single_node' | 'distributed'
  topology: string
  vcpus: number
  ram_gib: number
  storage: string
  hourly_usd: number
  matrix_run_id?: string
}

export interface SingleNodeBenchRow {
  tier: 'S-64' | 'S-32'
  suite: string
  profile: string
  profile_label: string
  format: string
  engine: string
  engine_label: string
  completed: number
  total_queries: number
  failed_queries: string[]
  wins: number | null
  geomean_s: number
  total_wall_s: number
  p50_s: number
  p90_s: number
  max_s: number
  peak_rss_gib: number
  total_spill_gib: number
  total_read_gib: number
  cost_usd: number
  gm_speedup_vs_duck: number | null
  wall_speedup_vs_duck: number | null
}

export interface DistributedBenchRow {
  tier: 'D-64' | 'D-128'
  suite: string
  profile: string
  profile_label: string
  format: string
  completed: number
  total_queries: number
  row_parity: string
  geomean_s: number
  total_wall_s: number
  p50_s: number
  p90_s: number
  max_s: number
  total_spill_gib: number
  s3_read_gib: number
  shuffle_wire_gib: number
  cost_usd: number
  note: string
}

export interface ConcurrencyP5Row {
  tier: 'S-64' | 'D-128'
  workload: string
  concurrency: number
  duration_s: number
  completed: number
  errors: number
  http_5xx: number
  qps: number
  p50_s: number
  p95_s: number
  p99_s: number
}

export interface PublicBenchmarks {
  id: string
  date: string
  commit_date: string
  goose_revision: string
  goose_commit: string
  duckdb_version: string
  region: string
  arch: string
  zero_tuning: boolean
  s64_flock_overhead_pct: number
  distributed_total_queries: number
  health_gate: {
    passed_runs: number
    total_runs: number
    worker_memory_budget_pct: number
    http_5xx: number
    worker_disconnects: number
    orphan_spill_files: number
    prometheus_core_metrics: string
  }
  tiers: PublicTierSpec[]
  single_node: {
    'S-64': SingleNodeBenchRow[]
    'S-32': SingleNodeBenchRow[]
  }
  distributed: DistributedBenchRow[]
  concurrency_p5: ConcurrencyP5Row[]
  scaling_highlights: {
    tpch_p3_parquet_gm_speedup: number
    tpch_p3_parquet_wall_speedup: number
    tpch_p3_parquet_spill_drop_pct: number
    tpcds_p3_parquet_gm_speedup: number
    tpcds_p3_parquet_wall_speedup: number
    tpcds_p3_parquet_max_speedup: number
    tpcds_p3_parquet_spill_drop_pct: number
    d64_goose_vs_parquet_gm_speedup: number
    d64_goose_vs_parquet_cost_drop_pct: number
    d128_goose_vs_parquet_gm_speedup: number
    d128_goose_vs_parquet_cost_drop_pct: number
  }
}

/** All available benchmark runs, newest / SF1000 first. */
export const allMatrixRuns: MatrixRun[] = [
  ...[...m8gdRuns].reverse(),
  ...[...normalizedSf100Runs].reverse(),
]

export const triggerPolicy = m8gdIndex.trigger_policy
export const publicBenchmarks = m8gdIndex.public_benchmarks as PublicBenchmarks
