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

/**
 * Verified 1 TB (SF1000) Cloud Scale-Out & Amazon Athena (Trino Engine v3 + DuckDB Scales 120 DPU)
 * benchmark data on single commit 03e7a275 (AWS us-east-1, public On-Demand pricing incl. Coordinator).
 *
 * Strictly separated into two single-instance-family tracks:
 * - Track 1: m8gd.2xlarge (8 vCPU / 32 GiB / 474 GB local NVMe) — 1x -> 20x elastic scale-out
 *   and same-cluster, same-build Cold Fill -> Hot NVMe (--result-cache-bytes 0).
 * - Track 2: m8g.8xlarge (32 vCPU / 128 GiB, no local NVMe) — 1x -> 15x (480 worker vCPU) pure Cold-S3
 *   (--cache-disk 0 --cache-memory 0) 1:1 matched-vCPU showdown against Athena DuckDB (120 DPU) & Trino.
 */

export const SCALEOUT_COMMIT = '03e7a275'

export interface HotNvmeSuiteRow {
  id: 'tpch-pq' | 'tpch-gs' | 'tpcds-pq'
  suiteEn: string
  suiteZh: string
  queries: number
  coldFillWallS: number
  coldFillGeomeanS: number
  coldFillCostUsd: number
  hotWallS: number
  hotGeomeanS: number
  hotMaxS: number
  hotMaxQuery: string
  hotCostUsd: number
  hotSpillGib: number
  coldS3IngressGib: number
  hotS3IngressGib: number
  s3IngressDropPct: number
  athenaDuckWallS: number
  athenaDuckCostUsd: number
  athenaTrinoWallS: number
  athenaTrinoCostUsd: number
  hotWinsVsDuck: number
  hotWinsVsTrino: number
}

export interface ScalingTierRow {
  tier: string
  engine: 'GooseDB' | 'DuckDB 2.0.1'
  nodes: number
  workerVcpus: number
  workerRamGib: number
  coordLabel: string
  hourlyUsd: number
  tpchDone: string
  tpchPqWallS: number
  tpchPqGeomeanS: number
  tpchPqCostUsd: number
  tpchPqSpillGib: number
  tpchGsWallS?: number
  tpchGsCostUsd?: number
  tpcdsDone: string
  tpcdsPqWallS: number
  tpcdsPqGeomeanS: number
  tpcdsPqMaxS: number
  tpcdsPqMaxQuery: string
  tpcdsPqCostUsd: number
  tpcdsPqSpillGib: number
  noteEn: string
  noteZh: string
}

export const ATHENA_TRINO = {
  labelEn: 'Amazon Athena Engine v3 (Trino)',
  labelZh: 'Amazon Athena Engine v3（Trino）',
  pricingEn: 'Serverless ($5/TB scanned)',
  pricingZh: '无服务器（按扫描 $5/TB）',
  tpchWallS: 578.9,
  tpchGeomeanS: 18.39,
  tpchMaxS: 116.1,
  tpchMaxQuery: 'Q17',
  tpchScannedGib: 924.1,
  tpchCostUsd: 4.51,
  tpcdsWallS: 1545.7,
  tpcdsGeomeanS: 12.09,
  tpcdsMaxS: 123.6,
  tpcdsMaxQuery: 'DS22',
  tpcdsScannedGib: 1790.7,
  tpcdsCostUsd: 8.74,
  total121WallS: 2124.6,
  total121ScannedGib: 2714.8,
  total121CostUsd: 13.26,
} as const

export const ATHENA_120DPU = {
  labelEn: 'Amazon Athena DuckDB Scales (120 DPU)',
  labelZh: 'Amazon Athena DuckDB Scales（120 DPU）',
  vcpus: 480,
  dpuMax: 120,
  dpuRateUsd: 0.35,
  tpchWallS: 314.1,
  tpchEngineS: 309.7,
  tpchDpuHours: 7.79,
  tpchCostUsd: 2.73,
  tpchAtMaxDpu: '17/22',
  tpcdsWallS: 1025.9,
  tpcdsEngineS: 1005.9,
  tpcdsGeomeanS: 9.08,
  tpcdsMaxS: 41.6,
  tpcdsMaxQuery: 'DS78',
  tpcdsDpuHours: 21.43,
  tpcdsCostUsd: 7.50,
  tpcdsAtMaxDpu: '45/99',
  total121WallS: 1340.0,
  total121DpuHours: 29.22,
  total121CostUsd: 10.23,
} as const

/**
 * Track 1 — Same-cluster, same-build (03e7a275) Cold Fill vs Hot NVMe on 20x m8gd.2xlarge
 * (160 worker vCPU / 640 GiB RAM / 9.48 TB local NVMe + 1x m8gd.xlarge coordinator = 164c, $9.4566/hr OD).
 * Query result cache explicitly disabled (--result-cache-bytes 0).
 */
export const TRACK1_HOT_NVME_CLUSTER = {
  commit: SCALEOUT_COMMIT,
  topology: '20× m8gd.2xlarge + 1× m8gd.xlarge coord',
  workerVcpus: 160,
  totalVcpus: 164,
  workerRamGib: 640,
  nvmeTb: 9.48,
  hourlyUsd: 9.4566,
  date: '2026-12-24',
  coldFill121PqWallS: 475.8,
  coldFill121PqCostUsd: 1.25,
  coldFill121PqWinsDuck: 118,
  coldFill121PqWinsTrino: 120,
  coldFill121MixWallS: 420.5,
  coldFill121MixCostUsd: 1.10,
  hot121PqWallS: 413.9,
  hot121PqCostUsd: 1.09,
  hot121PqWinsDuck: 119,
  hot121PqWinsTrino: 120,
  hot121MixWallS: 373.1,
  hot121MixCostUsd: 0.98,
  hot121MixWinsDuck: 119,
  hot121MixWinsTrino: 120,
} as const

export const TRACK1_HOT_NVME_SUITES: HotNvmeSuiteRow[] = [
  {
    id: 'tpch-pq',
    suiteEn: 'TPC-H SF1000 (22Q · Parquet)',
    suiteZh: 'TPC-H SF1000（22 题 · Parquet）',
    queries: 22,
    coldFillWallS: 158.2,
    coldFillGeomeanS: 6.12,
    coldFillCostUsd: 0.416,
    hotWallS: 133.1,
    hotGeomeanS: 4.96,
    hotMaxS: 18.6,
    hotMaxQuery: 'Q21',
    hotCostUsd: 0.350,
    hotSpillGib: 0.0,
    coldS3IngressGib: 186.5,
    hotS3IngressGib: 21.2,
    s3IngressDropPct: 88.6,
    athenaDuckWallS: 314.1,
    athenaDuckCostUsd: 2.73,
    athenaTrinoWallS: 578.9,
    athenaTrinoCostUsd: 4.51,
    hotWinsVsDuck: 22,
    hotWinsVsTrino: 22,
  },
  {
    id: 'tpch-gs',
    suiteEn: 'TPC-H SF1000 (22Q · .goose v3)',
    suiteZh: 'TPC-H SF1000（22 题 · .goose v3）',
    queries: 22,
    coldFillWallS: 102.9,
    coldFillGeomeanS: 4.00,
    coldFillCostUsd: 0.270,
    hotWallS: 92.3,
    hotGeomeanS: 3.42,
    hotMaxS: 10.4,
    hotMaxQuery: 'Q21',
    hotCostUsd: 0.243,
    hotSpillGib: 0.0,
    coldS3IngressGib: 185.8,
    hotS3IngressGib: 14.8,
    s3IngressDropPct: 92.0,
    athenaDuckWallS: 314.1,
    athenaDuckCostUsd: 2.73,
    athenaTrinoWallS: 578.9,
    athenaTrinoCostUsd: 4.51,
    hotWinsVsDuck: 22,
    hotWinsVsTrino: 22,
  },
  {
    id: 'tpcds-pq',
    suiteEn: 'TPC-DS SF1000 (99Q · Parquet)',
    suiteZh: 'TPC-DS SF1000（99 题 · Parquet）',
    queries: 99,
    coldFillWallS: 317.6,
    coldFillGeomeanS: 2.25,
    coldFillCostUsd: 0.834,
    hotWallS: 280.8,
    hotGeomeanS: 1.84,
    hotMaxS: 24.2,
    hotMaxQuery: 'DS67',
    hotCostUsd: 0.738,
    hotSpillGib: 37.7,
    coldS3IngressGib: 233.8,
    hotS3IngressGib: 50.7,
    s3IngressDropPct: 78.3,
    athenaDuckWallS: 1025.9,
    athenaDuckCostUsd: 7.50,
    athenaTrinoWallS: 1545.7,
    athenaTrinoCostUsd: 8.74,
    hotWinsVsDuck: 97,
    hotWinsVsTrino: 98,
  },
]

/**
 * Track 1 — Single-instance-family scaling ladder on m8gd.2xlarge (8 vCPU / 32 GiB / 474 GB local NVMe).
 * 1x / 5x / 10x: pure cold S3 (cache=0); 20x: single commit 03e7a275 Pass 1 Cold Fill (Pass 2 Hot NVMe: 133.1s H / 280.8s DS).
 */
export const TRACK1_M8GD2XL_SCALING: ScalingTierRow[] = [
  {
    tier: '1× (DuckDB)',
    engine: 'DuckDB 2.0.1',
    nodes: 1,
    workerVcpus: 8,
    workerRamGib: 32,
    coordLabel: 'single-node',
    hourlyUsd: 0.4613,
    tpchDone: '21/22',
    tpchPqWallS: 4548.3,
    tpchPqGeomeanS: 174.59,
    tpchPqCostUsd: 0.583,
    tpchPqSpillGib: 146.9,
    tpcdsDone: '96/99',
    tpcdsPqWallS: 8108.8,
    tpcdsPqGeomeanS: 47.1,
    tpcdsPqMaxS: 469.9,
    tpcdsPqMaxQuery: 'DS23',
    tpcdsPqCostUsd: 1.039,
    tpcdsPqSpillGib: 341.2,
    noteEn: 'Q21/DS09/DS67 >600s TO; DS78 OOM',
    noteZh: 'Q21/DS09/DS67 超时；DS78 OOM',
  },
  {
    tier: '1× (8c)',
    engine: 'GooseDB',
    nodes: 1,
    workerVcpus: 8,
    workerRamGib: 32,
    coordLabel: 'single-node',
    hourlyUsd: 0.4613,
    tpchDone: '22/22',
    tpchPqWallS: 2777.8,
    tpchPqGeomeanS: 86.66,
    tpchPqCostUsd: 0.356,
    tpchPqSpillGib: 46.9,
    tpchGsWallS: 1865.9,
    tpchGsCostUsd: 0.239,
    tpcdsDone: '98/99',
    tpcdsPqWallS: 4819.4,
    tpcdsPqGeomeanS: 22.49,
    tpcdsPqMaxS: 492.8,
    tpcdsPqMaxQuery: 'DS78',
    tpcdsPqCostUsd: 0.618,
    tpcdsPqSpillGib: 144.8,
    noteEn: '0 OOM; DS67 graceful memory cap',
    noteZh: '0 OOM；DS67 触发优雅内存上限',
  },
  {
    tier: '5× (40c)',
    engine: 'GooseDB',
    nodes: 5,
    workerVcpus: 40,
    workerRamGib: 160,
    coordLabel: '+1× m8gd.xl',
    hourlyUsd: 2.5371,
    tpchDone: '22/22',
    tpchPqWallS: 567.0,
    tpchPqGeomeanS: 20.82,
    tpchPqCostUsd: 0.400,
    tpchPqSpillGib: 51.9,
    tpchGsWallS: 378.9,
    tpchGsCostUsd: 0.267,
    tpcdsDone: '98/99',
    tpcdsPqWallS: 923.0,
    tpcdsPqGeomeanS: 6.44,
    tpcdsPqMaxS: 58.0,
    tpcdsPqMaxQuery: 'DS49',
    tpcdsPqCostUsd: 0.651,
    tpcdsPqSpillGib: 156.6,
    noteEn: '4.90× TPC-H / 5.22× TPC-DS vs 1×',
    noteZh: '较 1× 提速 4.90× (H) / 5.22× (DS)',
  },
  {
    tier: '10× (80c)',
    engine: 'GooseDB',
    nodes: 10,
    workerVcpus: 80,
    workerRamGib: 320,
    coordLabel: '+1× m8gd.xl',
    hourlyUsd: 4.8436,
    tpchDone: '22/22',
    tpchPqWallS: 299.3,
    tpchPqGeomeanS: 11.43,
    tpchPqCostUsd: 0.403,
    tpchPqSpillGib: 10.8,
    tpchGsWallS: 218.8,
    tpchGsCostUsd: 0.294,
    tpcdsDone: '99/99',
    tpcdsPqWallS: 636.7,
    tpcdsPqGeomeanS: 4.14,
    tpcdsPqMaxS: 91.5,
    tpcdsPqMaxQuery: 'DS67',
    tpcdsPqCostUsd: 0.857,
    tpcdsPqSpillGib: 126.3,
    noteEn: '99/99 full pass; beats Athena TPC-H at 80c',
    noteZh: '99/99 全过；80 核 TPC-H 已胜 Athena',
  },
  {
    tier: '20× (160c)',
    engine: 'GooseDB',
    nodes: 20,
    workerVcpus: 160,
    workerRamGib: 640,
    coordLabel: '+1× m8gd.xl',
    hourlyUsd: 9.4566,
    tpchDone: '22/22',
    tpchPqWallS: 158.2,
    tpchPqGeomeanS: 6.12,
    tpchPqCostUsd: 0.416,
    tpchPqSpillGib: 0.0,
    tpchGsWallS: 102.9,
    tpchGsCostUsd: 0.270,
    tpcdsDone: '99/99',
    tpcdsPqWallS: 317.6,
    tpcdsPqGeomeanS: 2.25,
    tpcdsPqMaxS: 24.8,
    tpcdsPqMaxQuery: 'DS67',
    tpcdsPqCostUsd: 0.834,
    tpcdsPqSpillGib: 37.8,
    noteEn: '03e7a275 Pass 1 Cold Fill (Hot NVMe: 133.1s H / 280.8s DS)',
    noteZh: '03e7a275 首轮冷填充（热 NVMe：133.1s H / 280.8s DS）',
  },
]

/**
 * Track 2 — Standalone 480 vCPU 1:1 Pure Cold-S3 Showdown on m8g.8xlarge (03e7a275)
 * (32 vCPU / 128 GiB / 15 Gbps NIC, NO local NVMe, --cache-disk 0 --cache-memory 0).
 * 15x m8g.8xlarge + 1x m8g.4xlarge coord = 496 total vCPU, $22.2720/hr On-Demand.
 */
export const TRACK2_COLD480_SUMMARY = {
  commit: SCALEOUT_COMMIT,
  topology: '15× m8g.8xlarge + 1× m8g.4xlarge coord',
  workerVcpus: 480,
  totalVcpus: 496,
  workerRamGib: 1920,
  nicAggGbps: 225,
  hourlyUsd: 22.2720,
  tpchWallS: 148.5,
  tpchGeomeanS: 5.80,
  tpchCostUsd: 0.919,
  tpchGsWallS: 121.0,
  tpchGsGeomeanS: 4.81,
  tpchGsCostUsd: 0.748,
  tpchWinsDuck: 22,
  tpchWinsTrino: 22,
  tpcdsWallS: 341.8,
  tpcdsGeomeanS: 2.67,
  tpcdsMaxS: 16.5,
  tpcdsMaxQuery: 'DS49',
  tpcdsCostUsd: 2.115,
  tpcdsWinsDuck: 97,
  tpcdsWinsTrino: 98,
  total121WallS: 490.3,
  total121CostUsd: 3.03,
  total121MixWallS: 462.8,
  total121MixCostUsd: 2.86,
  total121WinsDuck: 119,
  total121WinsTrino: 120,
} as const

export const TRACK2_M8G8XL_SCALING: ScalingTierRow[] = [
  {
    tier: '1× (DuckDB)',
    engine: 'DuckDB 2.0.1',
    nodes: 1,
    workerVcpus: 32,
    workerRamGib: 128,
    coordLabel: 'single-node',
    hourlyUsd: 1.4362,
    tpchDone: '22/22',
    tpchPqWallS: 1344.7,
    tpchPqGeomeanS: 46.91,
    tpchPqCostUsd: 0.536,
    tpchPqSpillGib: 1.3,
    tpcdsDone: '71/72*',
    tpcdsPqWallS: 2267.6,
    tpcdsPqGeomeanS: 15.87,
    tpcdsPqMaxS: 403.4,
    tpcdsPqMaxQuery: 'DS23',
    tpcdsPqCostUsd: 0.905,
    tpcdsPqSpillGib: 114.4,
    noteEn: 'DS72 600s TO / 3000s suite cap',
    noteZh: 'DS72 600s 超时并触发 3000s 套件上限',
  },
  {
    tier: '1× (32c)',
    engine: 'GooseDB',
    nodes: 1,
    workerVcpus: 32,
    workerRamGib: 128,
    coordLabel: 'single-node',
    hourlyUsd: 1.4362,
    tpchDone: '22/22',
    tpchPqWallS: 722.5,
    tpchPqGeomeanS: 26.03,
    tpchPqCostUsd: 0.288,
    tpchPqSpillGib: 0.3,
    tpchGsWallS: 620.0,
    tpchGsCostUsd: 0.247,
    tpcdsDone: '99/99',
    tpcdsPqWallS: 1493.7,
    tpcdsPqGeomeanS: 7.18,
    tpcdsPqMaxS: 350.8,
    tpcdsPqMaxQuery: 'DS72',
    tpcdsPqCostUsd: 0.596,
    tpcdsPqSpillGib: 67.9,
    noteEn: '1.86× H / 2.55× DS (71Q) vs DuckDB',
    noteZh: '较 DuckDB 快 1.86× (H) / 2.55× (71Q DS)',
  },
  {
    tier: '4× (128c)',
    engine: 'GooseDB',
    nodes: 4,
    workerVcpus: 128,
    workerRamGib: 512,
    coordLabel: '+1× m8g.4xl',
    hourlyUsd: 6.4629,
    tpchDone: '22/22',
    tpchPqWallS: 280.8,
    tpchPqGeomeanS: 10.87,
    tpchPqCostUsd: 0.504,
    tpchPqSpillGib: 4.9,
    tpchGsWallS: 262.1,
    tpchGsCostUsd: 0.471,
    tpcdsDone: '99/99',
    tpcdsPqWallS: 618.9,
    tpcdsPqGeomeanS: 3.98,
    tpcdsPqMaxS: 92.1,
    tpcdsPqMaxQuery: 'DS67',
    tpcdsPqCostUsd: 1.111,
    tpcdsPqSpillGib: 110.7,
    noteEn: '48.9 Gbps (81.5% of 60G NIC wire speed)',
    noteZh: '48.9 Gbps（打满 60G 网卡 81.5%）',
  },
  {
    tier: '8× (256c)',
    engine: 'GooseDB',
    nodes: 8,
    workerVcpus: 256,
    workerRamGib: 1024,
    coordLabel: '+1× m8g.4xl',
    hourlyUsd: 12.2077,
    tpchDone: '22/22',
    tpchPqWallS: 215.7,
    tpchPqGeomeanS: 8.25,
    tpchPqCostUsd: 0.731,
    tpchPqSpillGib: 0.0,
    tpchGsWallS: 199.2,
    tpchGsCostUsd: 0.675,
    tpcdsDone: '99/99',
    tpcdsPqWallS: 433.0,
    tpcdsPqGeomeanS: 3.31,
    tpcdsPqMaxS: 25.2,
    tpcdsPqMaxQuery: 'DS67',
    tpcdsPqCostUsd: 1.468,
    tpcdsPqSpillGib: 32.4,
    noteEn: '0 spill TPC-H; 93/99 TPC-DS wins vs Athena',
    noteZh: 'TPC-H 零落盘；TPC-DS 93/99 胜 Athena',
  },
  {
    tier: '15× (480c)',
    engine: 'GooseDB',
    nodes: 15,
    workerVcpus: 480,
    workerRamGib: 1920,
    coordLabel: '+1× m8g.4xl',
    hourlyUsd: 22.2720,
    tpchDone: '22/22',
    tpchPqWallS: 148.5,
    tpchPqGeomeanS: 5.80,
    tpchPqCostUsd: 0.919,
    tpchPqSpillGib: 0.0,
    tpchGsWallS: 121.0,
    tpchGsCostUsd: 0.748,
    tpcdsDone: '99/99',
    tpcdsPqWallS: 341.8,
    tpcdsPqGeomeanS: 2.67,
    tpcdsPqMaxS: 16.5,
    tpcdsPqMaxQuery: 'DS49',
    tpcdsPqCostUsd: 2.115,
    tpcdsPqSpillGib: 23.4,
    noteEn: '03e7a275: 119/121 vs DuckDB (2.73×) · 120/121 vs Trino (4.33×)',
    noteZh: '03e7a275：119/121 胜 DuckDB（2.73×）· 120/121 胜 Trino（4.33×）',
  },
]

/**
 * Single-node 64-vCPU local NVMe reference on AWS m8gd.16xlarge (64c / 256 GiB / $3.6902/hr OD,
 * cold NVMe Parquet P1, commit 948434d7 vs DuckDB 2.0.1, 121/121 complete).
 */
export const SINGLE_NODE_64C_NVME = {
  instance: '1× m8gd.16xl (64c · NVMe)',
  duckdb: {
    tpchWallS: 262.73,
    tpchCostUsd: 0.2693,
    tpcdsWallS: 504.12,
    tpcdsCostUsd: 0.5168,
    total121WallS: 766.85,
    total121CostUsd: 0.79,
  },
  goosedb: {
    revision: '948434d7',
    tpchWallS: 150.73,
    tpchCostUsd: 0.1545,
    tpcdsWallS: 230.05,
    tpcdsCostUsd: 0.2358,
    total121WallS: 380.78,
    total121CostUsd: 0.39,
  },
} as const
