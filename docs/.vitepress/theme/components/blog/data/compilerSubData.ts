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

export interface IrMappingRow {
  removed: string
  targetZh: string
  targetEn: string
  noteZh: string
  noteEn: string
}

export const IR_LOGICAL_REMOVALS: IrMappingRow[] = [
  {
    removed: 'SubqueryAlias',
    targetZh: 'Schema 字段限定名',
    targetEn: 'Schema qualifiers',
    noteZh: '子查询别名直接写入 Schema 字段，消除多余投影包装。',
    noteEn: 'Derived-table qualifiers stamp directly onto Schema fields, dropping wrapper projections.',
  },
  {
    removed: 'EmptyRelation',
    targetZh: '0 行 Values',
    targetEn: 'Values (0 rows)',
    noteZh: '保留空域证明，空分支可直接被等价传播与 Union 裁剪折叠。',
    noteEn: 'Retains empty-domain proofs so empty Union branches collapse automatically.',
  },
  {
    removed: 'TopN',
    targetZh: 'Limit(Sort)',
    targetEn: 'Limit(Sort)',
    noteZh: '物理规划统一识别可下推的 Limit(Sort) 落成 TopNExec。',
    noteEn: 'Physical planner lowers eligible Limit(Sort) to TopNExec while keeping one canonical form.',
  },
  {
    removed: 'Distinct',
    targetZh: '无聚合 Aggregate / 0列 Limit(1)',
    targetEn: 'Aggregate(aggs=[]) / Limit(1)',
    noteZh: '复用聚合规则，TPC-DS Q38/Q87 各自动少掉 9 个多余投影；0 列用 Limit(1) 避免空输入造出 1 行。',
    noteEn: 'Reuses aggregate rules (dropping 9 projections each in Q38/Q87); zero-column inputs use Limit(1).',
  },
  {
    removed: 'Sink',
    targetZh: '提升到语句层',
    targetEn: 'Lifted to statement layer',
    noteZh: 'LogicalPlan 回归纯关系代数，删掉所有优化规则里的根保护特判。',
    noteEn: 'LogicalPlan stays purely relational, removing root-preservation special cases in every rule.',
  },
  {
    removed: 'AsofJoin',
    targetZh: 'Join { kind: Asof }',
    targetEn: 'Join { kind: Asof }',
    noteZh: '编译期穷举检查保证普通连接规则不会误改 ASOF 语义。',
    noteEn: 'Compile-time exhaustiveness prevents regular join rules from silently corrupting ASOF joins.',
  },
  {
    removed: 'SetOperation',
    targetZh: '判空安全半/反连接；Union 仅 ALL',
    targetEn: 'Null-safe Semi/Anti Join; Union=ALL',
    noteZh: 'INTERSECT/EXCEPT 展开为标准半/反连接（带 ALL 时配窗口编号），复用现有哈希连接与裁剪。',
    noteEn: 'INTERSECT/EXCEPT desugar to null-safe semi/anti joins (with ROW_NUMBER for ALL), leaving Union bag-only.',
  },
  {
    removed: 'Expand',
    targetZh: 'Aggregate.grouping_sets',
    targetEn: 'Aggregate.grouping_sets',
    noteZh: 'ROLLUP/CUBE 收进 Aggregate，UNPIVOT 在绑定期展开为 CrossJoin(Values)。',
    noteEn: 'ROLLUP/CUBE live on Aggregate; UNPIVOT desugars during binding into CrossJoin(Values).',
  },
]

export const IR_EXPR_REMOVALS: IrMappingRow[] = [
  {
    removed: 'Expr::Alias',
    targetZh: 'Schema Field 唯一承载',
    targetEn: 'Schema Field only',
    noteZh: '删掉七十余处防御性剥壳判断，顺手修复别名 COUNT(*) 误判 fallible 的旧 bug。',
    noteEn: 'Deleted 70+ defensive unalias branches and fixed an infallibility bug on aliased COUNT(*).',
  },
  {
    removed: 'Expr::Wildcard',
    targetZh: 'SQL 绑定期直接处理',
    targetEn: 'Handled in SQL binder',
    noteZh: 'COUNT(*) 在绑定期直接构造聚合参数，不再把通配符带入 IR。',
    noteEn: 'COUNT(*) resolves directly in the binder instead of carrying a wildcard variant into IR.',
  },
  {
    removed: 'Expr::Grouping',
    targetZh: '留在 SQL 绑定器内部',
    targetEn: 'Binder-local only',
    noteZh: 'GROUPING(...) 在绑定结束前展开完毕，下游优化器与执行器零死分支。',
    noteEn: 'GROUPING(...) resolves before binding returns, leaving zero dead downstream match arms.',
  },
  {
    removed: 'Expr::WindowFunction',
    targetZh: '留在 SQL 绑定器内部',
    targetEn: 'Binder-local only',
    noteZh: 'OVER (...) 直接提升为 LogicalPlan::Window，并移除冗余 WindowExpr.output_name。',
    noteEn: 'OVER (...) lifts into LogicalPlan::Window and removes the redundant WindowExpr.output_name hack.',
  },
]

export interface PipelineStage {
  id: string
  title: string
  subZh: string
  subEn: string
  detailZh: string
  detailEn: string
}

export const PIPELINE_STAGES: PipelineStage[] = [
  {
    id: 'binder',
    title: 'SQL Binder',
    subZh: '语法糖在门外展开',
    subEn: 'Syntax sugar lowered',
    detailZh: '单轨 SSA ColumnId 绑定，每个 CteRef 获得新鲜列 ID；Alias / Wildcard / Grouping / WindowFunction 不进入 IR。',
    detailEn: 'Single-track SSA ColumnIds with fresh IDs per CteRef; Alias, Wildcard, Grouping, and WindowFunction stay out of IR.',
  },
  {
    id: 'opt',
    title: 'Logical Optimizer',
    subZh: '22 规则 · 0 未收敛',
    subEn: '22 rules · 0 non-fixpoint',
    detailZh: 'Canonicalize + 调试期每步校验 + 带预算多阶段收敛循环，2,500 种子等价变形测试 0 未收敛、0 语义偏差。',
    detailEn: 'Canonicalize, per-pass debug verification, and budgeted fixpoint loop: 0 non-fixpoint plans across 2,500 metamorphic seeds.',
  },
  {
    id: 'memo',
    title: 'Warm PlanMemo',
    subZh: '零拷贝透传 · 100% 命中',
    subEn: 'Zero-copy · 100% intern hit',
    detailZh: '证明属性与启发式估算分表存放；热 PlanMemo 直接透传给物理规划器，TPC-DS 99 题子树驻留 100% 命中、属性 97.9% 命中。',
    detailEn: 'Strict separation of proven properties and heuristic estimates; physical planning reuses the warm memo with 100% intern and 97.9% property hits.',
  },
  {
    id: 'phys',
    title: 'Physical Search',
    subZh: '0 数据 I/O · 实测 CostProfile',
    subEn: '0 data I/O · CostProfile',
    detailZh: '硬断言计划期 0 数据文件 GET；列需求预扫描 + ColumnId 分布/FD 闭包 + CTE 统一候选搜索 + 实测校准定点权重。',
    detailEn: 'Zero data-file GETs enforced in tests; ColumnDemand pre-pass, ColumnId FD-aware distribution, unified CTE search, and calibrated CostProfile.',
  },
]

export interface MemoRuleRow {
  rule: string
  beforeMs: number
  afterMs: number
  deltaPct: number
}

export const MEMO_RULE_ROWS: MemoRuleRow[] = [
  { rule: 'Canonicalize', beforeMs: 193.6, afterMs: 103.1, deltaPct: -46.7 },
  { rule: 'PredicatePushdown', beforeMs: 172.9, afterMs: 137.4, deltaPct: -20.5 },
  { rule: 'EquivalencePropagation', beforeMs: 130.1, afterMs: 105.0, deltaPct: -19.3 },
  { rule: 'RedundantElimination', beforeMs: 72.9, afterMs: 40.5, deltaPct: -44.5 },
  { rule: 'SharedCteFilters', beforeMs: 61.4, afterMs: 43.2, deltaPct: -29.7 },
  { rule: 'ProjectionPruning', beforeMs: 59.9, afterMs: 45.8, deltaPct: -23.5 },
  { rule: 'JoinReductions', beforeMs: 58.2, afterMs: 42.8, deltaPct: -26.5 },
  { rule: 'ConstantFolding', beforeMs: 31.6, afterMs: 21.1, deltaPct: -33.2 },
]

export interface MemoSuiteRow {
  labelZh: string
  labelEn: string
  before: string
  after: string
  delta: string
  beforeNum: number
  afterNum: number
  unit: string
}

export const MEMO_SUITE_ROWS: MemoSuiteRow[] = [
  {
    labelZh: 'TPC-DS 99 题总编译耗时',
    labelEn: 'TPC-DS 99Q total compile',
    before: '949.99 ms',
    after: '728.48 ms',
    delta: '-23.3% (1.30×)',
    beforeNum: 949.99,
    afterNum: 728.48,
    unit: 'ms',
  },
  {
    labelZh: 'TPC-DS 单题 p95',
    labelEn: 'TPC-DS per-query p95',
    before: '33.58 ms',
    after: '21.68 ms',
    delta: '-35.4%',
    beforeNum: 33.58,
    afterNum: 21.68,
    unit: 'ms',
  },
  {
    labelZh: 'TPC-DS 最慢单题 (Q64)',
    labelEn: 'TPC-DS slowest query (Q64)',
    before: '67.1 ms',
    after: '36.5 ms',
    delta: '-45.6%',
    beforeNum: 67.1,
    afterNum: 36.5,
    unit: 'ms',
  },
  {
    labelZh: '20 层菱形 UNION ALL CTE',
    labelEn: '20-layer diamond UNION ALL',
    before: '6.41 ms',
    after: '3.25 ms',
    delta: '-49.2% (-64.6% B)',
    beforeNum: 6.41,
    afterNum: 3.25,
    unit: 'ms',
  },
  {
    labelZh: '20 层菱形 JOIN CTE',
    labelEn: '20-layer diamond JOIN',
    before: '5.46 ms',
    after: '3.13 ms',
    delta: '-42.7% (-53.1% B)',
    beforeNum: 5.46,
    afterNum: 3.13,
    unit: 'ms',
  },
]

export interface CostScaleRow {
  id: string
  labelZh: string
  labelEn: string
  measuredX: number
  fittedX: number
  rate: string
  damped: boolean
  highlight?: boolean
  noteZh: string
  noteEn: string
}

export const COST_SCALE_ROWS: CostScaleRow[] = [
  {
    id: 'filter',
    labelZh: '过滤 / 投影增量',
    labelEn: 'Filter / Project inc.',
    measuredX: 0.19,
    fittedX: 0.2,
    rate: '49.6 µs/MiB',
    damped: false,
    noteZh: '增量算术与掩码求值开销约为扫描的五分之一。',
    noteEn: 'Incremental filter/project evaluation costs roughly one fifth of a scan.',
  },
  {
    id: 'probe',
    labelZh: 'HashJoin 探测',
    labelEn: 'HashJoin probe',
    measuredX: 0.4,
    fittedX: 0.4,
    rate: 'streaming',
    damped: false,
    noteZh: '流式探测每字节成本远低于建表。',
    noteEn: 'Streaming probe work per byte is far lighter than hash-table build.',
  },
  {
    id: 'agg-in',
    labelZh: 'HashAgg 输入 (1K 组)',
    labelEn: 'HashAgg input (1K NDV)',
    measuredX: 0.68,
    fittedX: 0.7,
    rate: '179.4 µs/MiB',
    damped: false,
    noteZh: '低基数分组状态留在 L1/L2 缓存内，主要开销在哈希与累加。',
    noteEn: 'Low-NDV grouping stays L1/L2 resident; cost is mostly hashing and accumulation.',
  },
  {
    id: 'scan',
    labelZh: '基线扫描 (1.00×)',
    labelEn: 'Baseline scan (1.00×)',
    measuredX: 1.0,
    fittedX: 1.0,
    rate: '262.7 µs/MiB',
    damped: false,
    noteZh: '100 万行 Int64 扫描（6.01 ms / 22.89 MiB）作为 1.00× 参考基准。',
    noteEn: '1M-row Int64 scan (6.01 ms / 22.89 MiB) sets the 1.00× reference unit.',
  },
  {
    id: 'topn',
    labelZh: 'TopN(100)',
    labelEn: 'TopN(100)',
    measuredX: 1.24,
    fittedX: 1.25,
    rate: '325.7 µs/MiB',
    damped: false,
    highlight: true,
    noteZh: '有界堆维护仅 1.25× 扫描，与全量 Sort 相差 10.49 倍。',
    noteEn: 'Bounded heap maintenance costs 1.25× scan — 10.49× lighter than a full sort.',
  },
  {
    id: 'build',
    labelZh: 'HashJoin 建表',
    labelEn: 'HashJoin build',
    measuredX: 14.78,
    fittedX: 8.0,
    rate: '3,882.9 µs/MiB',
    damped: true,
    noteZh: '单线程实测 14.8×，按多驱动并行建表阻尼到 8.00×。',
    noteEn: '1-driver build measures 14.8× scan, damped to 8.00× for parallel multi-driver builds.',
  },
  {
    id: 'agg-state',
    labelZh: 'HashAgg 状态 (250K 组)',
    labelEn: 'HashAgg state (250K NDV)',
    measuredX: 24.54,
    fittedX: 12.0,
    rate: '6,445.7 µs/MiB',
    damped: true,
    noteZh: '25 万组高基数哈希表实测 24.5×，按并行聚合阻尼到 12.00×。',
    noteEn: '250K-group state materialization measures 24.5× scan, damped to 12.00× for parallel agg.',
  },
  {
    id: 'sort',
    labelZh: '全量排序 Sort',
    labelEn: 'Full Sort',
    measuredX: 13.01,
    fittedX: 13.0,
    rate: '3,416.9 µs/MiB',
    damped: false,
    highlight: true,
    noteZh: '50 万行全量排序实测 3,416.9 µs/MiB（13.0×），落盘时再乘 3.50× 惩罚。',
    noteEn: 'Full 500K-row sort measures 3,416.9 µs/MiB (13.0×), plus a 3.50× penalty when spilling.',
  },
  {
    id: 'window',
    labelZh: '窗口算子 Window',
    labelEn: 'Window',
    measuredX: 24.72,
    fittedX: 24.0,
    rate: '6,493.9 µs/MiB',
    damped: false,
    noteZh: '分区、排序加帧计算实测 6,493.9 µs/MiB，是最重的单机算子。',
    noteEn: 'Partitioning, sorting, and frame evaluation measure 6,493.9 µs/MiB — heaviest local operator.',
  },
]

export interface AblationWinnerRow {
  id: string
  labelZh: string
  labelEn: string
  impactPct: number
  displayPct: string
  queriesZh: string
  queriesEn: string
}

export const ABLATION_TOP_WINNERS: AblationWinnerRow[] = [
  {
    id: 'agg-eager',
    labelZh: '连接下预聚合 (agg-eager)',
    labelEn: 'Eager pre-agg (agg-eager)',
    impactPct: 673.4,
    displayPct: '+673.4%',
    queriesZh: '25 道 TPC-DS 题（单题 Q22 +12,411.8%），TPC-H Q10 +50.1%',
    queriesEn: '25 TPC-DS queries (Q22 +12,411.8%), TPC-H Q10 +50.1%',
  },
  {
    id: 'join-witness',
    labelZh: 'Witness 半/反连接',
    labelEn: 'Witness semi/anti join',
    impactPct: 227.8,
    displayPct: '+227.8%',
    queriesZh: '2 道 TPC-DS 题（DS16 +316.2%），TPC-H Q21 +128.1%',
    queriesEn: '2 TPC-DS queries (DS16 +316.2%), TPC-H Q21 +128.1%',
  },
  {
    id: 'agg-unique-final',
    labelZh: '唯一键跳过 Final 聚合',
    labelEn: 'Unique-key Final agg skip',
    impactPct: 98.4,
    displayPct: '+98.4%',
    queriesZh: '6 道 TPC-DS 题（DS11 +217.4%）',
    queriesEn: '6 TPC-DS queries (DS11 +217.4%)',
  },
  {
    id: 'agg-disjoint-ranges',
    labelZh: '互斥键区间聚合',
    labelEn: 'Disjoint-range agg',
    impactPct: 66.1,
    displayPct: '+66.1%',
    queriesZh: 'TPC-H Q18',
    queriesEn: 'TPC-H Q18',
  },
  {
    id: 'join-direct-lookup',
    labelZh: '紧凑整数直接数组表',
    labelEn: 'Direct-array lookup table',
    impactPct: 8.7,
    displayPct: '+8.7% / +7.6%',
    queriesZh: '80 道 TPC-DS 题 + 13 道 TPC-H 题广泛受益',
    queriesEn: '80 TPC-DS + 13 TPC-H queries hit',
  },
]

export interface TailRecoveryRow {
  query: string
  beforeMs: number
  afterMs: number
  deltaPct: number
}

export const TAIL_RECOVERY_ROWS: TailRecoveryRow[] = [
  { query: 'DS38', beforeMs: 158.49, afterMs: 113.98, deltaPct: -28.1 },
  { query: 'DS87', beforeMs: 158.04, afterMs: 114.52, deltaPct: -27.5 },
  { query: 'DS15', beforeMs: 24.78, afterMs: 19.25, deltaPct: -22.3 },
  { query: 'DS43', beforeMs: 45.48, afterMs: 36.61, deltaPct: -19.5 },
  { query: 'DS11', beforeMs: 179.73, afterMs: 150.58, deltaPct: -16.2 },
  { query: 'DS78', beforeMs: 305.51, afterMs: 262.9, deltaPct: -13.9 },
  { query: 'DS36', beforeMs: 52.65, afterMs: 47.5, deltaPct: -9.8 },
]
