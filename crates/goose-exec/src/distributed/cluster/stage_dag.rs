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

use std::cmp::Reverse;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::atomic::Ordering;
use std::sync::mpsc;

use goose_ir::Partitioning;

use super::Coordinator;
use super::SHARED_EXCHANGE;
use super::StageExchanges;
use super::TcpExecEnv;
use super::join_filter::CompositeScanDomain;
use super::join_filter::FilterKind;
use super::join_filter::ScanDomain;
use super::stage_join::FilterKeySpec;
use crate::config::StageScanBloom;
use crate::distributed::DistributedError;
use crate::distributed::protocol::WireMessage;
use crate::distributed::transport::spawn_rpc;
use crate::metrics::tails::MAX_STAGES;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalCteDef;
use crate::planner::PhysicalPlan;

/// A worker fragment contains sources for its predecessor stages, never an
/// unresolved exchange. Dependencies use dense stage indexes, while wire IDs
/// continue to identify the committed output throughout retries.
pub struct StageSpec {
    pub witness: Option<(u64, crate::planner::WitnessSpec)>,
    pub pipeline_source: Option<usize>,
    pub pipeline: Option<PipelineEdge>,
    pub plan: PhysicalPlan,
    pub partitioning: Partitioning,
    pub exchange: u64,
    pub inputs: Inputs,
    pub key_slots: Vec<FilterKeySpec>,
    pub composite_key_slots: Vec<Vec<u32>>,
    pub sort_sample_exprs: Vec<goose_ir::SortExpr>,
    pub track_null_key: bool,
    pub observed_limit: Option<f64>,
    pub promote_from: Option<usize>,
    pub on_decline: Option<Alternate>,
}

impl StageSpec {
    fn can_pipeline(&self) -> bool {
        !matches!(self.plan, PhysicalPlan::OrderedProducer { .. })
            && self.exchange & SHARED_EXCHANGE == 0
            && self.promote_from.is_none()
            && self.key_slots.is_empty()
            && self.composite_key_slots.is_empty()
            && self.sort_sample_exprs.is_empty()
            && !self.track_null_key
            && self.observed_limit.is_none()
            && self.on_decline.is_none()
    }
    fn can_pipeline_probe_for(&self, inputs: &Inputs) -> bool {
        !matches!(self.plan, PhysicalPlan::OrderedProducer { .. })
            && self.exchange & SHARED_EXCHANGE == 0
            && self.key_slots.is_empty()
            && self.composite_key_slots.is_empty()
            && self.sort_sample_exprs.is_empty()
            && !self.track_null_key
            && self.observed_limit.is_none()
            && self.on_decline.is_none()
            && self
                .promote_from
                .is_none_or(|b| inputs.data.contains(&b) && self.exchange != SHARED_EXCHANGE)
    }
}

// A single unary path or a Build-Barrier + Pipelined-Probe HashJoin spine consumes the
// entire live stream. LIMIT below the barrier is rejected by pipeline_source.
fn drains_barrier(mut plan: &PhysicalPlan) -> bool {
    loop {
        match plan {
            PhysicalPlan::HashAgg {
                mode: HashAggMode::Final | HashAggMode::Single | HashAggMode::Rollup,
                ..
            }
            | PhysicalPlan::Sort { .. }
            | PhysicalPlan::TopN { .. }
            | PhysicalPlan::Distinct { .. } => return true,
            PhysicalPlan::HashJoin {
                left,
                right,
                build_side,
                ..
            } => {
                plan = match build_side {
                    crate::planner::BuildSide::Right => left,
                    crate::planner::BuildSide::Left(_) => right,
                };
            }
            _ => match plan.unary_input() {
                Some(input) => plan = input,
                None => return false,
            },
        }
    }
}

/// Small bounded `TopN` heaps stay lightweight and do not warrant cutting a pipeline barrier.
const SMALL_TOPN_ROWS: usize = 1_024;
/// Hash-table per-entry overhead estimate (matches `stage_dag` broadcast build sizing).
const HASH_ENTRY_OVERHEAD_BYTES: u64 = 20;
/// Grouped aggregate hash-table per-group overhead estimate.
const AGG_GROUP_OVERHEAD_BYTES: u64 = 24;

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct StageMemoryEstimate {
    /// Estimated per-worker working-set memory for stateful/blocking operators in this fragment.
    pub stateful_bytes_per_worker: u64,
    /// Estimated total output rows emitted across all workers, if statically known.
    pub output_rows: Option<f64>,
    /// Estimated total output bytes emitted across all workers, if statically known.
    pub output_bytes: Option<u64>,
    /// Whether this fragment holds significant operator state (`HashJoin`, grouped `HashAgg`,
    /// `Sort`, large `TopN`, `Distinct`, `Window`, `SetOperation`).
    pub has_stateful_op: bool,
    /// Whether output cardinality has low static confidence (missing table stats, join output,
    /// or post-aggregate/post-join filter).
    pub low_confidence: bool,
}

fn stage_active_workers(inputs: &Inputs, stages: &[StageSpec], cluster_workers: usize) -> usize {
    if !inputs.data.is_empty()
        && inputs
            .data
            .iter()
            .all(|&dep| matches!(stages[dep].partitioning, Partitioning::Single))
    {
        1
    } else {
        cluster_workers.max(1)
    }
}

fn is_broadcast_source(
    mut plan: &PhysicalPlan,
    exchange_info: &HashMap<u64, (StageMemoryEstimate, Partitioning)>,
) -> bool {
    loop {
        match plan {
            PhysicalPlan::ExchangeSource { exchange_id, .. } => {
                return exchange_info
                    .get(exchange_id)
                    .is_some_and(|(_, part)| matches!(part, Partitioning::Broadcast));
            }
            PhysicalPlan::Project { input, .. } | PhysicalPlan::Filter { input, .. } => {
                plan = input;
            }
            _ => return false,
        }
    }
}

#[stacksafe::stacksafe]
pub fn estimate_plan_memory(
    plan: &PhysicalPlan,
    stage_workers: usize,
    catalog: &HashMap<String, std::sync::Arc<dyn goose_vector::TableSource>>,
    exchange_info: &HashMap<u64, (StageMemoryEstimate, Partitioning)>,
) -> StageMemoryEstimate {
    let w = stage_workers.max(1) as u64;
    let row_bytes = plan.schema().nominal_row_bytes().max(1) as u64;
    let rows_to_bytes = |rows: Option<f64>, width: u64| -> Option<u64> {
        rows.map(|r| (r.max(0.0).ceil() as u64).saturating_mul(width))
    };

    match plan {
        PhysicalPlan::Scan { spec } => {
            let rows = crate::planner::cardinality::estimated_scan_rows(spec, catalog);
            StageMemoryEstimate {
                stateful_bytes_per_worker: 0,
                output_rows: rows,
                output_bytes: rows_to_bytes(rows, row_bytes),
                has_stateful_op: false,
                low_confidence: rows.is_none(),
            }
        }
        PhysicalPlan::Values { rows, .. } => {
            let n = rows.len() as f64;
            StageMemoryEstimate {
                stateful_bytes_per_worker: 0,
                output_rows: Some(n),
                output_bytes: rows_to_bytes(Some(n), row_bytes),
                has_stateful_op: false,
                low_confidence: false,
            }
        }
        PhysicalPlan::EmptyRelation {
            produce_one_row, ..
        } => {
            let n = if *produce_one_row { 1.0 } else { 0.0 };
            StageMemoryEstimate {
                stateful_bytes_per_worker: 0,
                output_rows: Some(n),
                output_bytes: rows_to_bytes(Some(n), row_bytes),
                has_stateful_op: false,
                low_confidence: false,
            }
        }
        PhysicalPlan::ExchangeSource {
            exchange_id,
            estimated_base_rows,
            ..
        } => {
            if let Some((upstream, _)) = exchange_info.get(exchange_id) {
                StageMemoryEstimate {
                    stateful_bytes_per_worker: 0,
                    output_rows: upstream.output_rows,
                    output_bytes: upstream
                        .output_bytes
                        .or_else(|| rows_to_bytes(upstream.output_rows, row_bytes)),
                    has_stateful_op: false,
                    low_confidence: upstream.low_confidence,
                }
            } else {
                let rows = estimated_base_rows.map(|r| r as f64);
                StageMemoryEstimate {
                    stateful_bytes_per_worker: 0,
                    output_rows: rows,
                    output_bytes: rows_to_bytes(rows, row_bytes),
                    has_stateful_op: false,
                    low_confidence: rows.is_none(),
                }
            }
        }
        PhysicalPlan::Filter { input, predicate } => {
            let mut est = estimate_plan_memory(input, stage_workers, catalog, exchange_info);
            let sel = if matches!(input.as_ref(), PhysicalPlan::Scan { spec } if spec.filters.contains(predicate))
            {
                1.0
            } else {
                goose_ir::stats::estimate_predicate_selectivity(predicate)
            };
            est.output_rows = est.output_rows.map(|r| r * sel);
            est.output_bytes = rows_to_bytes(est.output_rows, row_bytes);
            if matches!(
                input.as_ref(),
                PhysicalPlan::HashAgg { .. } | PhysicalPlan::HashJoin { .. }
            ) {
                est.low_confidence = true;
            }
            est
        }
        PhysicalPlan::Project { input, .. } => {
            let mut est = estimate_plan_memory(input, stage_workers, catalog, exchange_info);
            est.output_bytes = rows_to_bytes(est.output_rows, row_bytes);
            est
        }
        PhysicalPlan::Limit { input, skip, fetch } => {
            let mut est = estimate_plan_memory(input, stage_workers, catalog, exchange_info);
            est.output_rows = est
                .output_rows
                .map(|r| goose_ir::stats::cardinality::limited_rows(r, *skip, *fetch));
            est.output_bytes = rows_to_bytes(est.output_rows, row_bytes);
            est
        }
        PhysicalPlan::TopN { input, fetch, .. } => {
            let mut est = estimate_plan_memory(input, stage_workers, catalog, exchange_info);
            let heap_rows = est.output_rows.map_or(*fetch as u64, |r| {
                (r.max(0.0).ceil() as u64).div_ceil(w).min(*fetch as u64)
            });
            if *fetch > SMALL_TOPN_ROWS {
                est.has_stateful_op = true;
                est.stateful_bytes_per_worker = est
                    .stateful_bytes_per_worker
                    .saturating_add(heap_rows.saturating_mul(row_bytes));
            }
            est.output_rows = est
                .output_rows
                .map(|r| goose_ir::stats::cardinality::limited_rows(r, 0, Some(*fetch)));
            est.output_bytes = rows_to_bytes(est.output_rows, row_bytes);
            est
        }
        PhysicalPlan::Sort { input, .. }
        | PhysicalPlan::Distinct { input, .. }
        | PhysicalPlan::Window { input, .. } => {
            let mut est = estimate_plan_memory(input, stage_workers, catalog, exchange_info);
            let buf_bytes = est.output_bytes.unwrap_or(0).div_ceil(w);
            est.has_stateful_op = true;
            est.stateful_bytes_per_worker = est.stateful_bytes_per_worker.saturating_add(buf_bytes);
            est.output_bytes = rows_to_bytes(est.output_rows, row_bytes);
            est
        }
        PhysicalPlan::HashAgg {
            input,
            mode,
            group_exprs,
            ..
        } => {
            let mut est = estimate_plan_memory(input, stage_workers, catalog, exchange_info);
            if group_exprs.is_empty() {
                let out_rows = if matches!(
                    mode,
                    HashAggMode::Partial
                        | HashAggMode::RollupPartial(_)
                        | HashAggMode::RollupPrunedPartial(_)
                ) {
                    w as f64
                } else {
                    1.0
                };
                est.output_rows = Some(out_rows);
                est.output_bytes = rows_to_bytes(Some(out_rows), row_bytes);
                return est;
            }
            let grouped_rows = if matches!(mode, HashAggMode::Final) {
                crate::planner::cardinality::estimated_filter_rows(plan, catalog)
                    .or(est.output_rows)
            } else {
                est.output_rows
            };
            let state_per_worker = grouped_rows.map_or(0, |rows| {
                let per_w_groups = (rows.max(0.0).ceil() as u64).div_ceil(w);
                per_w_groups.saturating_mul(row_bytes.saturating_add(AGG_GROUP_OVERHEAD_BYTES))
            });
            est.has_stateful_op = true;
            est.stateful_bytes_per_worker = est
                .stateful_bytes_per_worker
                .saturating_add(state_per_worker);
            est.output_rows = grouped_rows;
            est.output_bytes = rows_to_bytes(grouped_rows, row_bytes);
            est
        }
        PhysicalPlan::HashJoin {
            left,
            right,
            join_type,
            build_side,
            ..
        } => {
            let l_est = estimate_plan_memory(left, stage_workers, catalog, exchange_info);
            let r_est = estimate_plan_memory(right, stage_workers, catalog, exchange_info);
            let (build_plan, build_est) = match build_side {
                crate::planner::BuildSide::Left(_) => (left.as_ref(), l_est),
                crate::planner::BuildSide::Right => (right.as_ref(), r_est),
            };
            let build_rows = build_est
                .output_rows
                .map_or(0, |r| r.max(0.0).ceil() as u64);
            let build_bytes = build_est
                .output_bytes
                .unwrap_or(0)
                .saturating_add(build_rows.saturating_mul(HASH_ENTRY_OVERHEAD_BYTES));
            let build_mem_per_worker = if is_broadcast_source(build_plan, exchange_info) {
                build_bytes
            } else {
                build_bytes.div_ceil(w)
            };
            let output_rows = match (l_est.output_rows, r_est.output_rows) {
                (Some(lr), Some(rr)) => Some(match join_type {
                    goose_ir::JoinType::RightSemi => rr * 0.25,
                    goose_ir::JoinType::LeftSemi | goose_ir::JoinType::LeftAnti => lr * 0.25,
                    goose_ir::JoinType::Inner => {
                        if crate::planner::cardinality::plan_has_filter_or_reduction(right) {
                            lr * 0.25
                        } else {
                            lr
                        }
                    }
                    goose_ir::JoinType::Right => rr,
                    goose_ir::JoinType::Full => lr + rr,
                    _ => lr,
                }),
                _ => None,
            };
            StageMemoryEstimate {
                stateful_bytes_per_worker: l_est
                    .stateful_bytes_per_worker
                    .saturating_add(r_est.stateful_bytes_per_worker)
                    .saturating_add(build_mem_per_worker),
                output_rows,
                output_bytes: rows_to_bytes(output_rows, row_bytes),
                has_stateful_op: true,
                low_confidence: true,
            }
        }
        PhysicalPlan::Union { inputs, .. } => {
            let mut total_rows = Some(0.0f64);
            let mut stateful = 0u64;
            let mut has_stateful = false;
            let mut low_conf = inputs.is_empty();
            for child in inputs {
                let c = estimate_plan_memory(child, stage_workers, catalog, exchange_info);
                stateful = stateful.saturating_add(c.stateful_bytes_per_worker);
                has_stateful |= c.has_stateful_op;
                low_conf |= c.low_confidence;
                total_rows = match (total_rows, c.output_rows) {
                    (Some(a), Some(b)) => Some(a + b),
                    _ => None,
                };
            }
            StageMemoryEstimate {
                stateful_bytes_per_worker: stateful,
                output_rows: total_rows,
                output_bytes: rows_to_bytes(total_rows, row_bytes),
                has_stateful_op: has_stateful,
                low_confidence: low_conf,
            }
        }
        PhysicalPlan::SetOperation { inputs, .. } => {
            let mut total_rows = Some(0.0f64);
            let mut total_bytes = 0u64;
            let mut stateful = 0u64;
            let mut low_conf = inputs.is_empty();
            for child in inputs {
                let c = estimate_plan_memory(child, stage_workers, catalog, exchange_info);
                stateful = stateful.saturating_add(c.stateful_bytes_per_worker);
                total_bytes = total_bytes.saturating_add(c.output_bytes.unwrap_or(0));
                low_conf |= c.low_confidence;
                total_rows = match (total_rows, c.output_rows) {
                    (Some(a), Some(b)) => Some(a + b),
                    _ => None,
                };
            }
            StageMemoryEstimate {
                stateful_bytes_per_worker: stateful.saturating_add(total_bytes.div_ceil(w)),
                output_rows: total_rows,
                output_bytes: rows_to_bytes(total_rows, row_bytes),
                has_stateful_op: true,
                low_confidence: low_conf,
            }
        }
        PhysicalPlan::AsofJoin { left, right, .. } => {
            let l_est = estimate_plan_memory(left, stage_workers, catalog, exchange_info);
            let r_est = estimate_plan_memory(right, stage_workers, catalog, exchange_info);
            let build_mem = r_est.output_bytes.unwrap_or(0).div_ceil(w);
            StageMemoryEstimate {
                stateful_bytes_per_worker: l_est
                    .stateful_bytes_per_worker
                    .saturating_add(r_est.stateful_bytes_per_worker)
                    .saturating_add(build_mem),
                output_rows: l_est.output_rows,
                output_bytes: rows_to_bytes(l_est.output_rows, row_bytes),
                has_stateful_op: true,
                low_confidence: true,
            }
        }
        other => match other.unary_input() {
            Some(input) => {
                let mut est = estimate_plan_memory(input, stage_workers, catalog, exchange_info);
                est.output_bytes = rows_to_bytes(est.output_rows, row_bytes);
                est
            }
            None => StageMemoryEstimate {
                low_confidence: true,
                ..StageMemoryEstimate::default()
            },
        },
    }
}

/// Decides whether `StageExecutionMode::Auto` should materialize the exchange between
/// `producer` (`S1`) and `consumer` (`S2`) instead of pipelining them concurrently.
///
/// Materializes when:
/// 1. Combined stateful working set `S1 + S2` approaches the worker memory pool `M` (`> M / 2`), or
///    `S1` has unknown size feeding a stateful `S2` inside a bounded pool `M`, or a heavy `S2`
///    already exceeds `M / 2` alongside a substantial `S1` output (`> M / 4` per worker).
/// 2. `aqe_enabled` is true and a hash-partitioned `S1` with low static cardinality confidence
///    (missing stats, join output, or post-aggregate filter) feeds a stateful `S2`, unlocking
///    committed-input AQE (`bucket_coalesces`, `build_swaps`, `skew_splits`) and freeing `S1`
///    memory before `S2` allocates its state.
///
/// Lightweight queries (streaming scans, scalar aggregates, small bounded `TopN`/`Limit`, and
/// known-size pairs that fit comfortably in `M`) stay pipelined for low latency.
pub fn auto_should_materialize_pipeline_edge(
    producer: StageMemoryEstimate,
    producer_part: &Partitioning,
    consumer: StageMemoryEstimate,
    consumer_plan: &PhysicalPlan,
    consumer_workers: usize,
    memory_limit_bytes: Option<u64>,
    aqe_enabled: bool,
) -> bool {
    // Preserve early-stop pipelining for pure streaming `LIMIT` consumers without heavy state.
    if matches!(consumer_plan, PhysicalPlan::Limit { fetch: Some(_), .. })
        && !consumer.has_stateful_op
    {
        return false;
    }

    if let Some(mem_limit) = memory_limit_bytes {
        let pipeline_budget = mem_limit / 2;
        if producer.has_stateful_op && consumer.has_stateful_op {
            if producer.output_bytes.is_none() {
                return true;
            }
            if producer
                .stateful_bytes_per_worker
                .saturating_add(consumer.stateful_bytes_per_worker)
                > pipeline_budget
            {
                return true;
            }
        } else if consumer.has_stateful_op && consumer.stateful_bytes_per_worker > pipeline_budget {
            let w = consumer_workers.max(1) as u64;
            if producer
                .output_bytes
                .is_none_or(|b| b.div_ceil(w) > mem_limit / 4)
            {
                return true;
            }
        }
    }

    aqe_enabled
        && matches!(producer_part, Partitioning::Hash(..))
        && consumer.has_stateful_op
        && producer.low_confidence
}

pub fn effective_stage_memory_limit(
    env_memory_limit: Option<u64>,
    remote_stage_memory_limit: Option<usize>,
) -> Option<u64> {
    remote_stage_memory_limit
        .map(|n| n as u64)
        .into_iter()
        .chain(env_memory_limit)
        .min()
}

pub struct Alternate {
    pub build: usize,
    pub promote: bool,
    pub keys: Vec<FilterKeySpec>,
    pub composite_keys: Vec<Vec<u32>>,
    pub filters: Vec<FilterEdge>,
    pub composite_filters: Vec<CompositeFilterEdge>,
}

#[derive(Default)]
pub struct Inputs {
    pub data: Vec<usize>,
    pub filter_edges: Vec<FilterEdge>,
    pub composite_filter_edges: Vec<CompositeFilterEdge>,
    pub scans: usize,
}
pub struct FilterEdge {
    pub producer: usize,
    pub producer_slot: u32,
    pub scan: usize,
    pub column: usize,
    pub kind: FilterKind,
}

pub struct CompositeFilterEdge {
    pub producer: usize,
    pub producer_slots: Vec<u32>,
    pub scan: usize,
    pub columns: Vec<usize>,
}

#[derive(Default)]
pub enum Output {
    #[default]
    Materialized,
    Filters(Vec<(u32, ScanDomain)>, Vec<(Vec<u32>, CompositeScanDomain)>),
    Inline(PhysicalPlan, Vec<StageScanBloom>),
    Pipeline(PipelineEdge),
}

impl Inputs {
    fn prepare(
        &self,
        plan: &mut PhysicalPlan,
        outputs: &[Output],
        candidates: &HashMap<u64, usize>,
        catalog: &HashMap<String, std::sync::Arc<dyn goose_vector::TableSource>>,
    ) -> Vec<StageScanBloom> {
        if self.filter_edges.is_empty()
            && self.composite_filter_edges.is_empty()
            && candidates.is_empty()
        {
            return Vec::new();
        }
        struct ApplyCtx<'a> {
            edges: &'a [FilterEdge],
            composite_edges: &'a [CompositeFilterEdge],
            outputs: &'a [Output],
            candidates: &'a HashMap<u64, usize>,
            catalog: &'a HashMap<String, std::sync::Arc<dyn goose_vector::TableSource>>,
        }
        fn apply(
            p: &mut PhysicalPlan,
            ordinal: &mut usize,
            ctx: &ApplyCtx<'_>,
            blooms: &mut Vec<StageScanBloom>,
        ) {
            match p {
                PhysicalPlan::Scan { spec } => {
                    for edge in ctx.edges.iter().filter(|edge| edge.scan == *ordinal) {
                        if let Output::Filters(domains, _) = &ctx.outputs[edge.producer]
                            && let Some((_, domain)) =
                                domains.iter().find(|(slot, _)| *slot == edge.producer_slot)
                            && let Some(bloom) =
                                domain.attach_kind(spec, edge.column, edge.kind, ctx.catalog)
                        {
                            blooms.push(bloom);
                        }
                    }
                    for edge in ctx
                        .composite_edges
                        .iter()
                        .filter(|edge| edge.scan == *ordinal)
                    {
                        if let Output::Filters(_, composites) = &ctx.outputs[edge.producer]
                            && let Some((_, domain)) = composites
                                .iter()
                                .find(|(slots, _)| *slots == edge.producer_slots)
                            && let Some(bloom) = domain.attach(spec, &edge.columns)
                        {
                            blooms.push(bloom);
                        }
                    }
                    *ordinal += 1;
                }
                PhysicalPlan::ExchangeSource { exchange_id, .. } => {
                    if let Some(Output::Inline(fragment, inline_blooms)) =
                        ctx.candidates.get(exchange_id).map(|&i| &ctx.outputs[i])
                    {
                        *p = fragment.clone();
                        blooms.extend(inline_blooms.iter().cloned());
                    }
                }
                p => p.for_each_child_mut(|c| apply(c, ordinal, ctx, blooms)),
            }
        }
        let ctx = ApplyCtx {
            edges: &self.filter_edges,
            composite_edges: &self.composite_filter_edges,
            outputs,
            candidates,
            catalog,
        };
        let mut blooms = Vec::new();
        apply(plan, &mut 0, &ctx, &mut blooms);
        // Only attach blooms for tables appearing once in the resulting fragment to avoid
        // cross-branch misapplication on self-joins.
        if !blooms.is_empty() {
            let mut counts: HashMap<String, usize> = HashMap::new();
            plan.visit(&mut |node| {
                if let PhysicalPlan::Scan { spec } = node {
                    *counts.entry(spec.table_name.clone()).or_default() += 1;
                }
            });
            blooms.retain(|b| counts.get(&b.table_name).copied() == Some(1));
            super::join_filter::cap_extended_scan_blooms(&mut blooms);
        }
        blooms
    }
}

pub struct PipelineEdge {
    pub plan: PhysicalPlan,
    pub partition: Partitioning,
    pub exchange: u64,
    pub scan_blooms: Vec<StageScanBloom>,
}

/// Metadata for a root `Exchange(Single) -> Sort` rewritten to sampled range-partitioned
/// parallel global sorting across workers.
#[derive(Debug, Clone)]
pub(super) struct ParallelGlobalSortSpec {
    pub upstream_eid: u64,
    pub upstream_schema: goose_ir::Schema,
    pub sort_exprs: Vec<goose_ir::SortExpr>,
}

pub(super) struct ResolvedRoot {
    pub plan: PhysicalPlan,
    pub pipeline: Option<PipelineEdge>,
    pub scan_blooms: Vec<StageScanBloom>,
    pub parallel_sort: Option<ParallelGlobalSortSpec>,
}

pub struct Build<'a> {
    state: &'a StageExchanges<'a>,
    workers: usize,
    tcp: Option<&'a TcpExecEnv<'a>>,
    local_ctes: bool,
}

pub type CompositeScanEdgeEntry = (usize, Vec<u32>, Vec<usize>);

#[derive(Default)]
pub struct StageDag {
    pub stages: Vec<StageSpec>,
    pub definitions: Vec<Definition>,
    pub local_ctes: Vec<PhysicalCteDef>,
    pub scan_edges: HashMap<usize, Vec<(usize, u32, usize, FilterKind)>>,
    pub composite_scan_edges: HashMap<usize, Vec<CompositeScanEdgeEntry>>,
}

pub enum Definition {
    Pending(PhysicalPlan),
    Resolving,
    Local,
    Shared(usize, PhysicalPlan),
}

impl StageDag {
    /// Rebind CTE references lexically before splitting the plan. Unreferenced
    /// definitions remain pending, including a failing or cyclic producer.
    #[stacksafe::stacksafe]
    fn bind(&mut self, node: &mut PhysicalPlan, scope: &HashMap<u64, u64>) -> bool {
        match node {
            // Self-contained: branch references resolve inside the operator.
            PhysicalPlan::OrderedProducer { .. } | PhysicalPlan::RecursiveUnion { .. } => false,
            PhysicalPlan::WithCtes { .. } => {
                let PhysicalPlan::WithCtes { ctes, body } = node.take() else {
                    unreachable!()
                };
                let start = self.definitions.len();
                self.definitions
                    .resize_with(start + ctes.len(), || Definition::Resolving);
                let mut nested = scope.clone();
                for (i, c) in ctes.iter().enumerate() {
                    nested.insert(c.id, (start + i) as u64);
                }
                let mut exchanged = false;
                for (i, mut c) in ctes.into_iter().enumerate() {
                    // A nonrecursive definition may refer to its outer namesake.
                    if let Some(outer) = scope.get(&c.id) {
                        nested.insert(c.id, *outer);
                    }
                    exchanged |= self.bind(&mut c.plan, &nested);
                    nested.insert(c.id, (start + i) as u64);
                    self.definitions[start + i] = Definition::Pending(c.plan);
                }
                *node = *body;
                exchanged | self.bind(node, &nested)
            }
            PhysicalPlan::CteRef { id, .. } => {
                *id = scope.get(id).copied().unwrap_or(u64::MAX);
                false
            }
            p => {
                let mut exchanged = matches!(p, PhysicalPlan::Exchange { .. });
                p.for_each_child_mut(|c| exchanged |= self.bind(c, scope));
                exchanged
            }
        }
    }

    /// Splits `plan` into the stages that worker processes run, before any stage starts.
    pub fn compile_tcp(
        plan: &mut PhysicalPlan,
        env: &TcpExecEnv<'_>,
    ) -> Result<(Self, Inputs), DistributedError> {
        Self::compile(
            plan,
            Build {
                state: env.stages,
                workers: env.worker_addrs.len(),
                tcp: Some(env),
                local_ctes: env.roster.single_worker(env.worker_addrs.len()),
            },
        )
    }

    fn compile(
        plan: &mut PhysicalPlan,
        mut build: Build<'_>,
    ) -> Result<(Self, Inputs), DistributedError> {
        if build.workers > 1 {
            super::align_single_join_inputs(
                plan,
                &build.state.single.lock(),
                &build.state.replicated.lock(),
            );
        }
        let mut graph = Self::default();
        let exchanged = graph.bind(plan, &HashMap::new());
        build.local_ctes &= !exchanged;
        let mut inputs = Inputs::default();
        if !exchanged && graph.definitions.is_empty() {
            return Ok((graph, inputs));
        }
        graph.cut(plan, &mut inputs, false, &build)?;
        graph.mark_membership_null_tracking(plan);
        if !graph.local_ctes.is_empty() {
            // Keep a DML root in charge of its one-time commit.
            let body = match plan {
                PhysicalPlan::Sink { input, .. } => input.as_mut(),
                p => p,
            };
            *body = PhysicalPlan::WithCtes {
                ctes: std::mem::take(&mut graph.local_ctes),
                body: Box::new(body.take()),
            };
        }
        Ok((graph, inputs))
    }

    #[stacksafe::stacksafe]
    fn cut(
        &mut self,
        node: &mut PhysicalPlan,
        inputs: &mut Inputs,
        keep: bool,
        build: &Build<'_>,
    ) -> Result<(), DistributedError> {
        match node {
            PhysicalPlan::OrderedProducer { .. } | PhysicalPlan::RecursiveUnion { .. } => {}
            PhysicalPlan::Exchange { .. } => {
                self.emit(node, inputs, None, Vec::new(), None, None, false, build)?;
            }
            PhysicalPlan::CteRef { id, schema, .. } => {
                let consumer_schema = schema.clone();
                let id = *id as usize;
                let mut plan = match self.definitions.get_mut(id) {
                    Some(Definition::Local) => return Ok(()),
                    Some(Definition::Shared(stage, source)) => {
                        inputs.data.push(*stage);
                        let mut source = source.clone();
                        if let PhysicalPlan::ExchangeSource { schema, .. } = &mut source {
                            *schema = consumer_schema;
                        }
                        *node = source;
                        return Ok(());
                    }
                    Some(Definition::Pending(p)) => p.take(),
                    _ => {
                        return Err(DistributedError::internal(
                            "Missing or cyclic CTE definition",
                        ));
                    }
                };
                self.definitions[id] = Definition::Resolving;
                if build.local_ctes {
                    self.cut(&mut plan, inputs, true, build)?;
                    self.local_ctes.push(PhysicalCteDef {
                        id: id as u64,
                        plan,
                    });
                    self.definitions[id] = Definition::Local;
                    return Ok(());
                }
                *node = plan;
                let extra = if matches!(
                    node,
                    PhysicalPlan::Exchange {
                        partitioning: Partitioning::Hash(..) | Partitioning::Broadcast,
                        ..
                    }
                ) {
                    None
                } else {
                    // Write a hash-distributed definition to its virtual buckets, so a
                    // consumer stage of another width still co-locates each key.
                    Some(
                        crate::planner::hash_partitioning(node)
                            .unwrap_or(Partitioning::RoundRobin(build.workers)),
                    )
                };
                let stage = self.emit(node, inputs, extra, Vec::new(), None, None, true, build)?;
                self.definitions[id] = Definition::Shared(stage, node.clone());
                if let PhysicalPlan::ExchangeSource { schema, .. } = node {
                    *schema = consumer_schema;
                }
            }
            PhysicalPlan::Scan { spec } => {
                let sid = super::stage_join::scan_id(spec);
                if let Some(edges) = self.scan_edges.remove(&sid) {
                    for (stage, producer_slot, col, kind) in edges {
                        inputs.filter_edges.push(FilterEdge {
                            producer: stage,
                            producer_slot,
                            scan: inputs.scans,
                            column: col,
                            kind,
                        });
                    }
                }
                if let Some(edges) = self.composite_scan_edges.remove(&sid) {
                    for (stage, producer_slots, columns) in edges {
                        inputs.composite_filter_edges.push(CompositeFilterEdge {
                            producer: stage,
                            producer_slots,
                            scan: inputs.scans,
                            columns,
                        });
                    }
                }
                inputs.scans += 1;
            }
            PhysicalPlan::HashJoin { .. } if build.tcp.is_some() => {
                let tcp_env = build.tcp.expect("TCP graph");
                if let Some(mut stacked) =
                    super::stacked_witness::try_match_stacked_witness(node, tcp_env)?
                {
                    let producer = self.emit(
                        &mut stacked.candidate_plan,
                        inputs,
                        stacked.candidate_partition,
                        vec![FilterKeySpec {
                            slot: stacked.candidate_key_slot,
                            want_membership: true,
                        }],
                        None,
                        None,
                        false,
                        build,
                    )?;
                    if let Some(id) =
                        super::stacked_witness::find_scan_id(&stacked.witness_exchange)
                    {
                        self.scan_edges.entry(id).or_default().push((
                            producer,
                            stacked.candidate_key_slot,
                            stacked.witness_scan_key_col,
                            FilterKind::Equality,
                        ));
                    }
                    self.emit(
                        &mut stacked.witness_exchange,
                        inputs,
                        None,
                        Vec::new(),
                        None,
                        None,
                        false,
                        build,
                    )?;
                    *node = stacked
                        .finish
                        .build(stacked.candidate_plan, stacked.witness_exchange);
                    return Ok(());
                }
                let edge = super::stage_join::join_edge(
                    node,
                    keep,
                    &|spec| {
                        self.scan_edges
                            .contains_key(&super::stage_join::scan_id(spec))
                    },
                    tcp_env,
                );
                let witness = edge
                    .as_ref()
                    .filter(|edge| {
                        edge.from_left
                            && !edge.promote
                            && edge.observed_limit.is_none()
                            && edge.fallback.is_none()
                    })
                    .and_then(|_| crate::planner::WitnessSpec::sharded(node, build.state.catalog));
                let PhysicalPlan::HashJoin { left, right, .. } = node else {
                    unreachable!()
                };
                if let Some(edge) = edge {
                    let (producer, peer) = if edge.from_left {
                        (left, right)
                    } else {
                        (right, left)
                    };
                    let stage = self.emit(
                        producer,
                        inputs,
                        edge.partition,
                        edge.keys,
                        edge.observed_limit,
                        None,
                        false,
                        build,
                    )?;
                    self.stages[stage].composite_key_slots = edge.composite_keys;
                    for target in edge.targets {
                        self.scan_edges.entry(target.scan_id).or_default().push((
                            stage,
                            target.producer_slot,
                            target.column,
                            target.kind,
                        ));
                    }
                    for target in edge.composite_targets {
                        self.composite_scan_edges
                            .entry(target.scan_id)
                            .or_default()
                            .push((stage, target.producer_slots, target.columns));
                    }
                    if edge.promote {
                        self.emit(
                            peer,
                            inputs,
                            edge.peer_partition,
                            Vec::new(),
                            None,
                            Some(stage),
                            false,
                            build,
                        )?;
                    } else if let Some(fallback) = edge.fallback {
                        let right =
                            self.emit(peer, inputs, None, Vec::new(), None, None, false, build)?;
                        let left = &mut self.stages[stage];
                        let route =
                            fallback.route(&mut left.plan, build.tcp.expect("TCP filter edge"));
                        if route.promote
                            || !route.keys.is_empty()
                            || !route.composite_keys.is_empty()
                        {
                            let mut ordinal = 0;
                            let mut filters = Vec::new();
                            let mut composite_filters = Vec::new();
                            left.plan.visit(&mut |p| {
                                if let PhysicalPlan::Scan { spec } = p {
                                    let id = super::stage_join::scan_id(spec);
                                    filters.extend(
                                        route.targets.iter().filter(|t| t.scan_id == id).map(|t| {
                                            FilterEdge {
                                                producer: right,
                                                producer_slot: t.producer_slot,
                                                scan: ordinal,
                                                column: t.column,
                                                kind: t.kind,
                                            }
                                        }),
                                    );
                                    composite_filters.extend(
                                        route
                                            .composite_targets
                                            .iter()
                                            .filter(|t| t.scan_id == id)
                                            .map(|t| CompositeFilterEdge {
                                                producer: right,
                                                producer_slots: t.producer_slots.clone(),
                                                scan: ordinal,
                                                columns: t.columns.clone(),
                                            }),
                                    );
                                    ordinal += 1;
                                }
                            });
                            left.on_decline = Some(Alternate {
                                build: right,
                                promote: route.promote,
                                keys: route.keys,
                                composite_keys: route.composite_keys,
                                filters,
                                composite_filters,
                            });
                        }
                    } else if let Some(witness) = witness {
                        let consumer =
                            self.emit(peer, inputs, None, Vec::new(), None, None, false, build)?;
                        self.stages[consumer].witness =
                            Some((self.stages[stage].exchange, witness));
                    } else {
                        self.cut(peer, inputs, edge.keep_peer, build)?;
                    }
                } else {
                    let broadcast = matches!(
                        right.as_ref(),
                        PhysicalPlan::Exchange {
                            partitioning: Partitioning::Broadcast,
                            ..
                        }
                    );
                    self.cut(left, inputs, !broadcast || keep, build)?;
                    self.cut(right, inputs, !broadcast, build)?;
                }
            }
            node => {
                let keep = super::stage_join::child_keep(node, keep);
                let mut result = Ok(());
                node.for_each_child_mut(|child| {
                    if result.is_ok() {
                        result = self.cut(child, inputs, keep, build);
                    }
                });
                result?;
            }
        }
        Ok(())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "An exchange captures its output layout, key publication and adaptive dependency"
    )]
    fn emit(
        &mut self,
        node: &mut PhysicalPlan,
        parent: &mut Inputs,
        extra: Option<Partitioning>,
        key_slots: Vec<FilterKeySpec>,
        observed_limit: Option<f64>,
        promote_from: Option<usize>,
        shared: bool,
        build: &Build<'_>,
    ) -> Result<usize, DistributedError> {
        let implicit = extra.is_some();
        let (input, part) = if let Some(part) = extra {
            (&mut *node, part)
        } else {
            let PhysicalPlan::Exchange {
                input,
                partitioning,
            } = node
            else {
                return Err(DistributedError::internal("Missing producer exchange"));
            };
            (input.as_mut(), partitioning.clone())
        };
        let mut exchange = build.state.next_exchange.fetch_add(1, Ordering::Relaxed);
        if shared {
            exchange |= SHARED_EXCHANGE;
        }
        if matches!(part, Partitioning::Single) {
            build.state.single.lock().insert(exchange);
        } else if matches!(part, Partitioning::Broadcast) {
            build.state.replicated.lock().insert(exchange);
        }
        let source = build.state.source(exchange, input);
        let mut inputs = Inputs::default();
        let preserve_hash = shared && implicit && matches!(part, Partitioning::Hash(..));
        self.cut(input, &mut inputs, preserve_hash, build)?;
        let plan = input.take();
        *node = source;
        let stage = self.stages.len();
        self.stages.push(StageSpec {
            witness: None,
            pipeline_source: None,
            pipeline: None,
            plan,
            partitioning: part,
            exchange,
            inputs,
            key_slots,
            composite_key_slots: Vec::new(),
            sort_sample_exprs: Vec::new(),
            track_null_key: false,
            observed_limit,
            promote_from,
            on_decline: None,
        });
        parent.data.push(stage);
        Ok(stage)
    }

    /// Marks every hash-partitioned producer stage that feeds the right side of an
    /// uncorrelated single-key `LeftMarkIn` join so producers track NULL membership keys
    /// and finish before any consumer stage runs.
    fn mark_membership_null_tracking(&mut self, root: &PhysicalPlan) {
        let mut tracked_exchanges = Vec::new();
        let mut collect = |plan: &PhysicalPlan| {
            plan.visit(&mut |node| {
                if let PhysicalPlan::HashJoin {
                    join_type,
                    on,
                    filter,
                    null_equals_null,
                    right,
                    ..
                } = node
                    && crate::planner::can_partition_uncorrelated_mark_in(
                        *join_type,
                        on,
                        filter.as_ref(),
                        null_equals_null,
                    )
                    && let PhysicalPlan::ExchangeSource { exchange_id, .. } = right.as_ref()
                {
                    tracked_exchanges.push(*exchange_id);
                }
            });
        };
        collect(root);
        for stage in &self.stages {
            collect(&stage.plan);
        }
        for stage in &mut self.stages {
            if matches!(stage.partitioning, Partitioning::Hash(..))
                && tracked_exchanges.contains(&stage.exchange)
            {
                stage.track_null_key = true;
            }
        }
    }

    pub(super) fn resolve(
        plan: &mut PhysicalPlan,
        workers: usize,
        state: &StageExchanges<'_>,
        layouts: &super::stage_layout::Layouts,
        run: &(impl Fn(&PhysicalPlan, u64, Partitioning, bool) -> Result<(), DistributedError> + Sync),
    ) -> Result<(), DistributedError> {
        state.check_aborted()?;
        let (graph, _) = Self::compile(
            plan,
            Build {
                state,
                workers,
                tcp: None,
                local_ctes: workers == 1,
            },
        )?;
        graph.run(
            state,
            &HashMap::new(),
            MAX_CONCURRENT_STAGES,
            &|_, _| true,
            &|mut stage, _, _| {
                crate::planner::build_side::prepare(&mut stage.plan, state.catalog);
                layouts.check_fragment(
                    &mut stage.plan,
                    workers,
                    state,
                    &mut |p, id, part, track_null_key| run(p, id, part, track_null_key),
                )?;
                layouts.publish(stage.exchange, &stage.partitioning, &stage.plan);
                run(
                    &stage.plan,
                    stage.exchange,
                    stage.partitioning,
                    stage.track_null_key,
                )?;
                Ok(Output::Materialized)
            },
            &|| {},
        )?;
        layouts.check_fragment(plan, workers, state, &mut |p, id, part, track_null_key| {
            run(p, id, part, track_null_key)
        })?;
        Ok(())
    }

    // A pipelined consumer must drain its sole live edge; filter publication,
    // shared CTEs and promotion decisions all require a completed producer.
    // Supports both single-input unary stages and multi-input HashJoin stages where all build
    // inputs materialize as a Build-Barrier and the sole probe edge streams live (Pipelined-Probe).
    fn pipeline_source(
        &self,
        inputs: &Inputs,
        mut plan: &PhysicalPlan,
        allow_gather_limit: bool,
    ) -> Option<(usize, bool)> {
        if inputs.data.is_empty() {
            return None;
        }
        let mut saw_join = false;
        let mut build_eids: Vec<u64> = Vec::new();
        let gather_limit = allow_gather_limit
            && inputs.data.len() == 1
            && matches!(
                self.stages[inputs.data[0]].partitioning,
                Partitioning::Single
            )
            && matches!(plan, PhysicalPlan::Limit { fetch: Some(_), .. });
        while !matches!(plan, PhysicalPlan::ExchangeSource { .. }) {
            if matches!(plan, PhysicalPlan::Limit { .. }) && !gather_limit {
                return None;
            }
            if let PhysicalPlan::HashJoin {
                left,
                right,
                join_type,
                build_side,
                ..
            } = plan
            {
                saw_join = true;
                let (probe, build) = match build_side {
                    crate::planner::BuildSide::Right => (left.as_ref(), right.as_ref()),
                    crate::planner::BuildSide::Left(_) => (right.as_ref(), left.as_ref()),
                };
                // A build side that emits unmatched rows cannot be broadcast-replicated across
                // pipelined probe workers without duplicating unmatched build output.
                let build_emits_unmatched = match build_side {
                    crate::planner::BuildSide::Right => {
                        crate::operators::hash_join::emits_build_after_probe(*join_type)
                    }
                    crate::planner::BuildSide::Left(_) => matches!(
                        join_type,
                        goose_ir::JoinType::Left
                            | goose_ir::JoinType::Full
                            | goose_ir::JoinType::LeftSemi
                            | goose_ir::JoinType::LeftAnti
                            | goose_ir::JoinType::LeftMarkIn
                    ),
                };
                let mut has_bcast_build = false;
                build.visit(&mut |n| {
                    if let PhysicalPlan::ExchangeSource { exchange_id, .. } = n {
                        build_eids.push(*exchange_id);
                        if self.stages.iter().any(|s| {
                            s.exchange == *exchange_id
                                && matches!(s.partitioning, Partitioning::Broadcast)
                        }) {
                            has_bcast_build = true;
                        }
                    }
                });
                if build_emits_unmatched && has_bcast_build {
                    return None;
                }
                plan = probe;
                continue;
            }
            plan = plan.unary_input()?;
        }
        let PhysicalPlan::ExchangeSource {
            exchange_id: probe_eid,
            ..
        } = plan
        else {
            return None;
        };
        if build_eids.contains(probe_eid) {
            return None;
        }
        let matching: Vec<usize> = inputs
            .data
            .iter()
            .copied()
            .filter(|&idx| self.stages[idx].exchange == *probe_eid)
            .collect();
        if matching.len() != 1 {
            return None;
        }
        let source = matching[0];
        let stage = &self.stages[source];
        if matches!(stage.partitioning, Partitioning::Broadcast)
            || inputs.filter_edges.iter().any(|e| e.producer == source)
            || inputs
                .composite_filter_edges
                .iter()
                .any(|e| e.producer == source)
        {
            return None;
        }
        if !saw_join {
            // Unary consumer must have no extra data inputs or scan filter edges.
            if inputs.data.len() != 1
                || !inputs.filter_edges.is_empty()
                || !inputs.composite_filter_edges.is_empty()
            {
                return None;
            }
            return Some((source, false));
        }
        // Build-Barrier + Pipelined-Probe: every non-probe input must be a materialized build
        // exchange (Broadcast or co-partitioned Hash) and probe must not be a Single gather when
        // hash-partitioned builds are present.
        let mut has_hash_build = false;
        for &dep in &inputs.data {
            if dep == source {
                continue;
            }
            let dep_stage = &self.stages[dep];
            if !build_eids.contains(&dep_stage.exchange) {
                return None;
            }
            match dep_stage.partitioning {
                Partitioning::Broadcast => {}
                Partitioning::Hash(..) => has_hash_build = true,
                _ => return None,
            }
        }
        if has_hash_build && !matches!(stage.partitioning, Partitioning::Hash(..)) {
            return None;
        }
        Some((source, true))
    }

    pub fn pipeline_candidates(&self) -> Vec<bool> {
        let mut available: Vec<_> = self.stages.iter().map(StageSpec::can_pipeline).collect();
        // A broadcast source must survive promotion. A declined producer's
        // alternate build can also acquire a key slot and must publish a summary.
        for stage in &self.stages {
            for source in stage
                .promote_from
                .into_iter()
                .chain(stage.on_decline.as_ref().map(|a| a.build))
            {
                available[source] = false;
            }
        }
        available
    }

    pub(super) fn resolve_tcp(
        plan: &PhysicalPlan,
        env: &TcpExecEnv<'_>,
        overlap: bool,
    ) -> Result<ResolvedRoot, DistributedError> {
        env.stages.check_aborted()?;
        let mut root = plan.clone();
        let (mut graph, inputs) = Self::compile_tcp(&mut root, env)?;
        // Identify root `Exchange(Single) -> Sort` (without an enclosing `Limit` or `Sink`)
        // eligible for sampled range-partitioned parallel global sorting. Rewrite the upstream
        // stage to keep worker-local shards while reservoir-sampling sort keys.
        let parallel_sort = detect_and_prepare_parallel_global_sort(
            &root,
            &inputs,
            &mut graph,
            env.worker_addrs.len(),
        );
        // A single root cursor can stop its producer as soon as the global
        // LIMIT is satisfied. Other shortcuts lack a stage-wide completion signal.
        let mut pipelines = std::collections::HashSet::new();
        if overlap {
            let mut read_only = true;
            plan.visit(&mut |node| read_only &= !matches!(node, PhysicalPlan::Sink { .. }));
            let discover = env.roster.discovers_members();
            let auto = env.config.stage_execution_mode == goose_ir::StageExecutionMode::Auto;
            let stage_mem_limit = effective_stage_memory_limit(
                env.effective_worker_memory_limit_bytes(),
                env.config.remote_stage_memory_limit_bytes,
            );
            let cluster_workers = env.worker_addrs.len().max(1);
            let mut stage_estimates = Vec::new();
            let mut stage_workers = Vec::new();
            let mut root_est = StageMemoryEstimate::default();
            let mut root_workers = cluster_workers;
            let mut materialized_barriers = vec![false; graph.stages.len()];
            let mut auto_barriers = 0u64;
            if auto {
                let mut exchange_info = HashMap::with_capacity(graph.stages.len());
                stage_estimates.reserve(graph.stages.len());
                stage_workers.reserve(graph.stages.len());
                for stage in &graph.stages {
                    let w = stage_active_workers(&stage.inputs, &graph.stages, cluster_workers);
                    let est =
                        estimate_plan_memory(&stage.plan, w, env.stages.catalog, &exchange_info);
                    exchange_info.insert(stage.exchange, (est, stage.partitioning.clone()));
                    stage_workers.push(w);
                    stage_estimates.push(est);
                }
                root_workers = stage_active_workers(&inputs, &graph.stages, cluster_workers);
                root_est =
                    estimate_plan_memory(&root, root_workers, env.stages.catalog, &exchange_info);
            }
            let root_allowed = !discover || (read_only && graph.stages.len() == 1);
            let mut available = graph.pipeline_candidates();
            let mut protected_source = vec![false; graph.stages.len()];
            for stage in &graph.stages {
                for src in stage
                    .promote_from
                    .into_iter()
                    .chain(stage.on_decline.as_ref().map(|a| a.build))
                    .chain(stage.inputs.filter_edges.iter().map(|e| e.producer))
                    .chain(
                        stage
                            .inputs
                            .composite_filter_edges
                            .iter()
                            .map(|e| e.producer),
                    )
                {
                    protected_source[src] = true;
                }
            }
            for src in inputs
                .filter_edges
                .iter()
                .map(|e| e.producer)
                .chain(inputs.composite_filter_edges.iter().map(|e| e.producer))
            {
                protected_source[src] = true;
            }
            let mut paired_probe = vec![false; graph.stages.len()];
            let can_use_source = |stages: &[StageSpec],
                                  source: usize,
                                  is_join_probe: bool,
                                  cons_inputs: &Inputs,
                                  avail: &[bool],
                                  paired: &[bool]|
             -> bool {
                if paired[source] || protected_source[source] {
                    return false;
                }
                if avail[source] {
                    return true;
                }
                is_join_probe && stages[source].can_pipeline_probe_for(cons_inputs)
            };
            let should_materialize_join_probe =
                |stages: &[StageSpec], source: usize, cons_inputs: &Inputs| -> bool {
                    if !auto || !env.config.aqe_enabled {
                        return false;
                    }
                    let has_hash_build = cons_inputs.data.iter().any(|&dep| {
                        dep != source && matches!(stages[dep].partitioning, Partitioning::Hash(..))
                    });
                    if !has_hash_build {
                        return false;
                    }
                    env.config.aqe_swap_build_ratio > 0 || env.config.aqe_skew_factor > 0
                };
            let mut root_source = root_allowed
                .then(|| graph.pipeline_source(&inputs, &root, env.output.is_some()))
                .flatten()
                .filter(|&(source, is_join)| {
                    can_use_source(
                        &graph.stages,
                        source,
                        is_join,
                        &inputs,
                        &available,
                        &paired_probe,
                    )
                });
            let root_first = !auto || matches!(root, PhysicalPlan::Limit { .. });
            if let Some((source, is_join)) = root_source.filter(|_| root_first) {
                root_source = None;
                let materialize = auto
                    && (auto_should_materialize_pipeline_edge(
                        stage_estimates[source],
                        &graph.stages[source].partitioning,
                        root_est,
                        &root,
                        root_workers,
                        stage_mem_limit,
                        env.config.aqe_enabled,
                    ) || (is_join
                        && should_materialize_join_probe(&graph.stages, source, &inputs)));
                if materialize {
                    available[source] = false;
                    paired_probe[source] = true;
                    materialized_barriers[source] = true;
                    auto_barriers += 1;
                } else {
                    available[source] = false;
                    paired_probe[source] = true;
                    pipelines.insert(graph.stages[source].exchange);
                }
            }
            // Reserve disjoint adjacent pairs. Auto keeps a committed output at the
            // end of each fully draining interior consumer. Its live input is never
            // replayed independently; prior to publication the query can restart.
            for offset in 0..graph.stages.len() {
                // Drain the upstream barrier first in Auto: a grouped exchange
                // can be large even when a later gather has only scalar states.
                let i = if auto {
                    offset
                } else {
                    graph.stages.len() - 1 - offset
                };
                let stage = &graph.stages[i];
                if !available[i] || (auto && (!read_only || !drains_barrier(&stage.plan))) {
                    continue;
                }
                let Some((source, is_join)) =
                    graph.pipeline_source(&stage.inputs, &stage.plan, false)
                else {
                    continue;
                };
                if can_use_source(
                    &graph.stages,
                    source,
                    is_join,
                    &stage.inputs,
                    &available,
                    &paired_probe,
                ) {
                    if auto
                        && (auto_should_materialize_pipeline_edge(
                            stage_estimates[source],
                            &graph.stages[source].partitioning,
                            stage_estimates[i],
                            &graph.stages[i].plan,
                            stage_workers[i],
                            stage_mem_limit,
                            env.config.aqe_enabled,
                        ) || (is_join
                            && should_materialize_join_probe(&graph.stages, source, &stage.inputs)))
                    {
                        if !materialized_barriers[source] {
                            materialized_barriers[source] = true;
                            auto_barriers += 1;
                        }
                        continue;
                    }
                    available[i] = false;
                    available[source] = false;
                    paired_probe[source] = true;
                    pipelines.insert(graph.stages[source].exchange);
                    graph.stages[i].pipeline_source = Some(source);
                }
            }
            if let Some((source, is_join)) = root_source.filter(|&(source, is_join)| {
                can_use_source(
                    &graph.stages,
                    source,
                    is_join,
                    &inputs,
                    &available,
                    &paired_probe,
                )
            }) {
                let materialize = auto
                    && (auto_should_materialize_pipeline_edge(
                        stage_estimates[source],
                        &graph.stages[source].partitioning,
                        root_est,
                        &root,
                        root_workers,
                        stage_mem_limit,
                        env.config.aqe_enabled,
                    ) || (is_join
                        && should_materialize_join_probe(&graph.stages, source, &inputs)));
                if materialize {
                    available[source] = false;
                    paired_probe[source] = true;
                    if !materialized_barriers[source] {
                        materialized_barriers[source] = true;
                        auto_barriers += 1;
                    }
                } else {
                    available[source] = false;
                    paired_probe[source] = true;
                    pipelines.insert(graph.stages[source].exchange);
                }
            }
            if auto && env.config.aqe_enabled && auto_barriers > 0 {
                env.stages.aqe.lock().auto_materialization_barriers += auto_barriers;
            }
            if read_only && auto && !pipelines.is_empty() {
                // Mark the execution before dispatching even an independent sibling.
                (env.mark_live_query)();
            }
        }
        let layouts =
            super::stage_layout::Layouts::new(env.config.dispatch_observer.clone(), env.job_id);
        let ids: Vec<_> = graph.stages.iter().map(|stage| stage.exchange).collect();
        let inline = graph
            .stages
            .iter()
            .enumerate()
            .filter(|(_, stage)| {
                stage.promote_from.is_some() || stage.on_decline.as_ref().is_some_and(|f| f.promote)
            })
            .map(|(i, stage)| (stage.exchange, i))
            .collect();
        let worker_cores = env
            .config
            .distributed_worker_cores
            .unwrap_or(env.config.num_drivers);
        let max_heavy = max_heavy_concurrent_stages(worker_cores);
        let outputs = graph.run(
            env.stages,
            &inline,
            max_heavy,
            &|stage, outputs| {
                let Some(limit) = stage.observed_limit else {
                    return true;
                };
                // Both guards observe committed dependencies before dispatch. If
                // declined, a peer waiting solely for this filter is immediately ready.
                let rows = match &stage.plan {
                    PhysicalPlan::Scan { spec } => {
                        let mut scan = spec.clone();
                        let domains = stage
                            .inputs
                            .filter_edges
                            .iter()
                            .filter_map(|edge| match &outputs[edge.producer] {
                                Output::Filters(domains, _) => domains
                                    .iter()
                                    .find(|(slot, _)| *slot == edge.producer_slot)
                                    .map(|(_, domain)| {
                                        let _ = domain.attach_kind(
                                            &mut scan,
                                            edge.column,
                                            edge.kind,
                                            env.stages.catalog,
                                        );
                                        domain
                                    }),
                                _ => None,
                            })
                            .collect::<Vec<_>>();
                        super::join_filter::applied_scan_rows(
                            &scan,
                            env.stages.catalog,
                            domains.into_iter(),
                        )
                    }
                    PhysicalPlan::HashJoin {
                        left,
                        right,
                        join_type,
                        ..
                    } => match if *join_type == goose_ir::JoinType::LeftSemi {
                        right
                    } else {
                        left
                    }
                    .as_ref()
                    {
                        PhysicalPlan::ExchangeSource { exchange_id, .. }
                            if !inline
                                .get(exchange_id)
                                .is_some_and(|&i| matches!(outputs[i], Output::Inline(..))) =>
                        {
                            env.stages
                                .completed_exchanges
                                .lock()
                                .get(exchange_id)
                                .map(|ce| ce.total_rows as f64)
                        }
                        _ => None,
                    },
                    _ => None,
                };
                rows.is_some_and(|rows| rows < limit)
            },
            &|stage, enabled, scan_blooms| {
                let mut plan = stage.plan;
                if let Some((producer, witness)) = stage.witness {
                    // Retain the ordinary streaming join under a small configured
                    // pool or for a large committed candidate. Only key membership
                    // reaches each witness shard; candidate payloads stay owned.
                    let budget = env
                        .config
                        .memory_limit_bytes
                        .map_or(u64::MAX, |b| (b / 8) as u64)
                        .min(env.config.aqe_broadcast_join_threshold_bytes)
                        .min(16 << 20);
                    let admitted = env
                        .stages
                        .completed_exchanges
                        .lock()
                        .get(&producer)
                        .is_some_and(|ce| {
                            budget > 0 && ce.is_hash && !ce.is_broadcast && ce.total_bytes <= budget
                        });
                    if admitted {
                        plan = witness
                            .summarize(plan)
                            .map_err(|e| DistributedError::new(e.code, e.message.clone()))?;
                    }
                }
                let promoted = if let Some(i) = stage.promote_from {
                    let eid = ids[i];
                    let limit = goose_ir::stats::effective_broadcast_threshold(
                        env.config.aqe_broadcast_join_threshold_bytes,
                        env.effective_worker_memory_limit_bytes(),
                        env.worker_addrs.len(),
                    )
                    .min(env.replication_budget());
                    let small = if limit > 0 {
                        let completed = env.stages.completed_exchanges.lock();
                        completed.get(&eid).is_some_and(|ce| {
                            let build_est = ce
                                .total_bytes
                                .saturating_add(ce.total_rows.saturating_mul(20));
                            let probe_bytes = crate::planner::cardinality::estimated_filter_rows(
                                &plan,
                                env.stages.catalog,
                            )
                            .map(|rows| {
                                (rows * plan.schema().nominal_row_bytes() as f64).ceil() as u64
                            })
                            .or_else(|| {
                                let exchange_info: HashMap<
                                    u64,
                                    (StageMemoryEstimate, Partitioning),
                                > = completed
                                    .iter()
                                    .map(|(&id, stats)| {
                                        (
                                            id,
                                            (
                                                StageMemoryEstimate {
                                                    stateful_bytes_per_worker: 0,
                                                    output_rows: Some(stats.total_rows as f64),
                                                    output_bytes: Some(stats.total_bytes),
                                                    has_stateful_op: false,
                                                    low_confidence: false,
                                                },
                                                Partitioning::Single,
                                            ),
                                        )
                                    })
                                    .collect();
                                estimate_plan_memory(
                                    &plan,
                                    env.worker_addrs.len(),
                                    env.stages.catalog,
                                    &exchange_info,
                                )
                                .output_bytes
                            });
                            build_est <= limit
                                && aqe_broadcast_worthwhile(
                                    ce.total_bytes,
                                    build_est,
                                    limit,
                                    env.worker_addrs.len(),
                                    probe_bytes,
                                )
                        })
                    } else {
                        false
                    };
                    if small {
                        super::aqe::promote_exchange_to_broadcast(eid, env)?;
                        env.stages.replicated.lock().insert(eid);
                        layouts.promoted(eid);
                        env.stages.aqe.lock().broadcast_promotions += 1;
                    } else {
                        env.stages.aqe.lock().broadcast_declines += 1;
                    }
                    small
                } else {
                    false
                };
                if promoted {
                    return Ok(Output::Inline(plan, scan_blooms));
                }
                let mut pipeline = stage.pipeline;
                layouts.check(&mut plan, &mut pipeline, env)?;
                layouts.publish(stage.exchange, &stage.partitioning, &plan);
                if pipelines.contains(&stage.exchange) {
                    return Ok(Output::Pipeline(PipelineEdge {
                        plan,
                        partition: stage.partitioning,
                        exchange: stage.exchange,
                        scan_blooms,
                    }));
                }
                let filter_keys: Vec<(u32, bool)> = if enabled {
                    stage
                        .key_slots
                        .iter()
                        .map(|k| (k.slot, k.want_membership))
                        .collect()
                } else {
                    Vec::new()
                };
                let composite_keys: Vec<Vec<u32>> = if enabled {
                    stage.composite_key_slots
                } else {
                    Vec::new()
                };
                let (keys, composites) = Coordinator::run_and_record_exchange(
                    &plan,
                    stage.exchange,
                    stage.partitioning,
                    &filter_keys,
                    &composite_keys,
                    &stage.sort_sample_exprs,
                    stage.track_null_key,
                    pipeline,
                    &scan_blooms,
                    env,
                )?;
                Ok(if !filter_keys.is_empty() || !composite_keys.is_empty() {
                    Output::Filters(
                        keys.into_iter().map(|(s, k)| (s, k.into())).collect(),
                        composites.into_iter().map(|(s, k)| (s, k.into())).collect(),
                    )
                } else {
                    Output::Materialized
                })
            },
            &|| {
                super::broadcast_job_control(
                    &env.roster.opened(),
                    &WireMessage::CancelJob { job_id: env.job_id },
                );
                env.roster.abandon_stages();
            },
        )?;
        let scan_blooms = inputs.prepare(&mut root, &outputs, &inline, env.stages.catalog);
        let mut pipeline = outputs.into_iter().find_map(|out| match out {
            Output::Pipeline(edge) => Some(edge),
            _ => None,
        });
        layouts.check(&mut root, &mut pipeline, env)?;
        Ok(ResolvedRoot {
            plan: root,
            pipeline,
            scan_blooms,
            parallel_sort,
        })
    }
}

fn detect_and_prepare_parallel_global_sort(
    root: &PhysicalPlan,
    root_inputs: &Inputs,
    graph: &mut StageDag,
    cluster_workers: usize,
) -> Option<ParallelGlobalSortSpec> {
    if cluster_workers <= 1 {
        return None;
    }
    let sort_node = match root {
        PhysicalPlan::Sort { .. } => root,
        PhysicalPlan::Project { input, .. }
            if matches!(input.as_ref(), PhysicalPlan::Sort { .. }) =>
        {
            input.as_ref()
        }
        _ => return None,
    };
    let PhysicalPlan::Sort { input, exprs } = sort_node else {
        return None;
    };
    if exprs.is_empty()
        || exprs.len() > crate::distributed::range_sort::MAX_SORT_SAMPLE_COLS
        || !exprs.iter().all(|e| e.expr.is_infallible())
    {
        return None;
    }
    let PhysicalPlan::ExchangeSource {
        exchange_id: upstream_eid,
        schema: upstream_schema,
        ..
    } = input.as_ref()
    else {
        return None;
    };
    if *upstream_eid & SHARED_EXCHANGE != 0 {
        return None;
    }
    let mut root_refs = 0usize;
    root.visit(&mut |n| {
        if let PhysicalPlan::ExchangeSource { exchange_id, .. } = n
            && *exchange_id == *upstream_eid
        {
            root_refs += 1;
        }
    });
    if root_refs != 1 || root_inputs.data.len() != 1 {
        return None;
    }
    let stage_idx = root_inputs.data[0];
    let stage = graph.stages.get(stage_idx)?;
    if stage.exchange != *upstream_eid
        || !matches!(stage.partitioning, Partitioning::Single)
        || stage.promote_from.is_some()
        || stage.on_decline.is_some()
        || !stage.key_slots.is_empty()
        || !stage.composite_key_slots.is_empty()
        || stage.track_null_key
        || matches!(
            stage.plan,
            PhysicalPlan::Values { .. } | PhysicalPlan::OrderedProducer { .. }
        )
    {
        return None;
    }
    // Verify no other stage in the DAG consumes `stage_idx`.
    let consumed_elsewhere = graph.stages.iter().enumerate().any(|(i, s)| {
        i != stage_idx
            && (s.inputs.data.contains(&stage_idx)
                || s.promote_from == Some(stage_idx)
                || s.inputs
                    .filter_edges
                    .iter()
                    .any(|e| e.producer == stage_idx)
                || s.inputs
                    .composite_filter_edges
                    .iter()
                    .any(|e| e.producer == stage_idx))
    });
    if consumed_elsewhere {
        return None;
    }
    // Only parallelize when the upstream stage itself executes across multiple workers.
    if stage_active_workers(&stage.inputs, &graph.stages, cluster_workers) <= 1 {
        return None;
    }
    let stage_mut = &mut graph.stages[stage_idx];
    stage_mut.partitioning = Partitioning::RoundRobin(cluster_workers);
    stage_mut.sort_sample_exprs = exprs.clone();
    Some(ParallelGlobalSortSpec {
        upstream_eid: *upstream_eid,
        upstream_schema: upstream_schema.clone(),
        sort_exprs: exprs.clone(),
    })
}

pub const MAX_CONCURRENT_STAGES: usize = 8;

/// Derives the maximum number of concurrent heavy (full-width hash/round-robin) stages from
/// per-worker CPU cores so small workers avoid pool-queue thrashing while fat nodes keep enough
/// concurrency to overlap I/O and stragglers.
pub fn max_heavy_concurrent_stages(worker_cores: usize) -> usize {
    worker_cores.clamp(1, MAX_CONCURRENT_STAGES)
}

#[derive(Clone, Copy, Debug)]
pub struct StageScheduleMeta {
    pub is_lightweight: bool,
    pub has_filter_or_observe: bool,
    pub downstream_depth: usize,
    pub est_bytes: u64,
}

impl StageScheduleMeta {
    fn for_stage(
        stage: &StageSpec,
        downstream_depth: usize,
        catalog: &HashMap<String, std::sync::Arc<dyn goose_vector::TableSource>>,
    ) -> Self {
        let has_filter_or_observe = !stage.key_slots.is_empty()
            || !stage.composite_key_slots.is_empty()
            || stage.observed_limit.is_some();
        let is_lightweight = has_filter_or_observe
            || matches!(
                stage.partitioning,
                Partitioning::Broadcast | Partitioning::Single
            );
        Self {
            is_lightweight,
            has_filter_or_observe,
            downstream_depth,
            est_bytes: known_scan_bytes(&stage.plan, catalog).0,
        }
    }

    fn priority_key(self, stage_idx: usize) -> (bool, bool, usize, Reverse<u64>, Reverse<usize>) {
        (
            self.is_lightweight,
            self.has_filter_or_observe,
            self.downstream_depth,
            Reverse(self.est_bytes),
            Reverse(stage_idx),
        )
    }
}

/// Estimated input bytes of the scans in `plan` with a known size, and whether that is all of
/// them.
fn known_scan_bytes(
    plan: &PhysicalPlan,
    catalog: &HashMap<String, std::sync::Arc<dyn goose_vector::TableSource>>,
) -> (u64, bool) {
    let (mut total, mut complete) = (0u64, true);
    plan.visit(&mut |node| {
        if let PhysicalPlan::Scan { spec } = node {
            let bytes = catalog.get(&spec.table_name).and_then(|source| {
                source
                    .estimated_scan_input_bytes(spec.projection.as_deref(), &spec.filters)
                    .or_else(|| source.estimated_size_bytes())
            });
            complete &= bytes.is_some();
            total = total.saturating_add(bytes.unwrap_or(0));
        }
    });
    (total, complete)
}

/// Whether the build side of a declined filter reads more than the declining stage does. Each
/// side counts the stages that feed it, once each. Unknown sizes keep the wait.
fn declined_scan_outweighed(
    stages: &[StageSpec],
    declined: usize,
    build: usize,
    catalog: &HashMap<String, std::sync::Arc<dyn goose_vector::TableSource>>,
) -> bool {
    let input_bytes = |root: usize| {
        let mut seen = vec![false; stages.len()];
        let mut stack = vec![root];
        let mut total = 0u64;
        while let Some(i) = stack.pop() {
            if std::mem::replace(&mut seen[i], true) {
                continue;
            }
            let (bytes, complete) = known_scan_bytes(&stages[i].plan, catalog);
            if !complete {
                return None;
            }
            total = total.saturating_add(bytes);
            stack.extend(&stages[i].inputs.data);
        }
        Some(total)
    };
    matches!(
        (input_bytes(declined), input_bytes(build)),
        (Some(own), Some(other)) if other > own
    )
}

pub fn select_next_ready(
    ready: &mut VecDeque<usize>,
    running_heavy: usize,
    max_heavy: usize,
    meta: &[StageScheduleMeta],
) -> Option<usize> {
    let best_pos = ready
        .iter()
        .enumerate()
        .filter(|&(_, &idx)| running_heavy < max_heavy || meta[idx].is_lightweight)
        .max_by_key(|&(_, &idx)| meta[idx].priority_key(idx))
        .map(|(pos, _)| pos)?;
    ready.remove(best_pos)
}

// ReleaseTrace uses one bit per stage in each dependency mask.
const _: () = assert!(MAX_STAGES <= u64::BITS as usize);

/// Record the edges actually released, including a reversed build decision.
/// An inlined or declined producer passes its prerequisites through to its
/// dependents. A deferred pipeline still has a physical dispatch of its own.
struct ReleaseTrace {
    exchanges: Vec<u64>,
    incoming: [u64; MAX_STAGES],
    dispatched: u64,
}

impl ReleaseTrace {
    fn finish(self, state: &StageExchanges<'_>) {
        let Some(tails) = &state.task_tails else {
            return;
        };
        let mut tails = tails.lock();
        for (i, &id) in self.exchanges.iter().enumerate() {
            if self.dispatched & (1 << i) != 0 {
                let parents = self
                    .exchanges
                    .iter()
                    .enumerate()
                    .filter_map(|(j, &parent)| (self.incoming[i] & (1 << j) != 0).then_some(parent))
                    .collect();
                tails.dependencies.insert(id, parents);
            }
        }
    }
}

impl StageDag {
    pub fn run(
        self,
        state: &StageExchanges<'_>,
        inline: &HashMap<u64, usize>,
        max_heavy: usize,
        observe: &impl Fn(&StageSpec, &[Output]) -> bool,
        work: &(
             impl Fn(StageSpec, bool, Vec<StageScanBloom>) -> Result<Output, DistributedError> + Sync
         ),
        abort: &(impl Fn() + Sync),
    ) -> Result<Vec<Output>, DistributedError> {
        if self.stages.is_empty() {
            return Ok(Vec::new());
        }
        let max_heavy = max_heavy.clamp(1, MAX_CONCURRENT_STAGES);
        let mut downstream = vec![Vec::new(); self.stages.len()];
        let mut pending = Vec::with_capacity(self.stages.len());
        let mut ready = VecDeque::new();
        for (i, stage) in self.stages.iter().enumerate() {
            let mut deps = stage.inputs.data.clone();
            deps.extend(stage.inputs.filter_edges.iter().map(|edge| edge.producer));
            deps.extend(
                stage
                    .inputs
                    .composite_filter_edges
                    .iter()
                    .map(|edge| edge.producer),
            );
            deps.extend(stage.promote_from);
            deps.sort_unstable();
            deps.dedup();
            for &dep in &deps {
                debug_assert!(dep < i);
                let optional = self.stages[dep].observed_limit.is_some()
                    && stage.promote_from != Some(dep)
                    && !stage.inputs.data.contains(&dep);
                downstream[dep].push((i, optional));
            }
            pending.push(deps.len());
            if deps.is_empty() {
                ready.push_back(i);
            }
        }
        let mut downstream_depth = vec![0usize; self.stages.len()];
        for i in (0..self.stages.len()).rev() {
            let mut best = 0usize;
            for &(child, _) in &downstream[i] {
                best = best.max(downstream_depth[child].saturating_add(1));
            }
            downstream_depth[i] = best;
        }
        let mut meta: Vec<StageScheduleMeta> = self
            .stages
            .iter()
            .enumerate()
            .map(|(i, stage)| {
                StageScheduleMeta::for_stage(stage, downstream_depth[i], state.catalog)
            })
            .collect();
        // A declined left filter can wait for the right build and take its filter or broadcast
        // instead. That only pays off when the right side is the cheaper one to finish first.
        let start_declined: Vec<bool> = self
            .stages
            .iter()
            .enumerate()
            .map(|(i, stage)| {
                stage.on_decline.as_ref().is_some_and(|fallback| {
                    declined_scan_outweighed(&self.stages, i, fallback.build, state.catalog)
                })
            })
            .collect();
        // One dispatcher owns all pending fragments and completed outputs.
        // Workers take their fragments by value and publish one terminal result.
        let mut trace =
            (state.task_tails.is_some() && self.stages.len() <= MAX_STAGES).then(|| ReleaseTrace {
                exchanges: self.stages.iter().map(|stage| stage.exchange).collect(),
                incoming: [0; MAX_STAGES],
                dispatched: 0,
            });
        let mut outputs = Vec::from_iter((0..self.stages.len()).map(|_| Output::Materialized));
        let mut stages: Vec<_> = self.stages.into_iter().map(Some).collect();
        // The first failure stops sibling stages on the workers at once. Without it, the
        // dispatcher would join every running stage before reporting the error, so a query
        // whose cheap stage fails would still wait for its most expensive sibling.
        let fail = |error| {
            let (recorded, first) = state.record_first_failure(error);
            if first {
                abort();
            }
            recorded
        };
        let execute = |stage, enabled, blooms| {
            state.check_aborted()?;
            work(stage, enabled, blooms).map_err(fail)
        };
        let result = std::thread::scope(|scope| {
            let (tx, rx) = mpsc::channel();
            let mut running = 0usize;
            let mut running_heavy = 0usize;
            let mut release = |i: usize,
                               output: Option<&Output>,
                               after: Option<usize>,
                               ready: &mut VecDeque<usize>| {
                let early = output.is_none();
                let released = trace.as_mut().map(|t| {
                    if matches!(output, None | Some(Output::Inline(..))) {
                        t.incoming[i]
                    } else {
                        t.dispatched |= 1 << i;
                        1 << i
                    }
                });
                downstream[i].retain(|&(child, optional)| {
                    if early && !optional {
                        return true;
                    }
                    if let (Some(t), Some(bits)) = (&mut trace, released) {
                        t.incoming[child] |= bits;
                    }
                    pending[child] -= 1;
                    if pending[child] == 0 {
                        ready.push_back(child);
                    }
                    false
                });
                if let Some(build) = after {
                    // Forward filter edges have been released. Wait for the right
                    // build's commitment before pricing broadcast of that build.
                    pending[i] += 1;
                    downstream[build].push((i, false));
                }
            };
            while !ready.is_empty() || running > 0 {
                while running < MAX_CONCURRENT_STAGES {
                    let Some(i) = select_next_ready(&mut ready, running_heavy, max_heavy, &meta)
                    else {
                        break;
                    };
                    state.check_aborted()?;
                    let mut stage = stages[i].take().expect("one dispatch per stage");
                    let enabled = observe(&stage, &outputs);
                    if !enabled {
                        let fallback = stage.on_decline.take();
                        let wait_for = fallback
                            .as_ref()
                            .filter(|_| !start_declined[i])
                            .map(|f| f.build);
                        release(i, None, wait_for, &mut ready);
                        if let Some(fallback) = fallback {
                            stage.observed_limit = None;
                            stage.key_slots.clear();
                            stage.composite_key_slots.clear();
                            meta[i].has_filter_or_observe = false;
                            meta[i].is_lightweight = matches!(
                                stage.partitioning,
                                Partitioning::Broadcast | Partitioning::Single
                            );
                            if start_declined[i] {
                                // Both sides now run independently. The stage no longer
                                // publishes keys, so it competes for a slot as a plain scan.
                                stages[i] = Some(stage);
                                ready.push_back(i);
                                continue;
                            }
                            let build = stages[fallback.build]
                                .as_mut()
                                .expect("right build awaits left decision");
                            build.key_slots = fallback.keys;
                            build.composite_key_slots = fallback.composite_keys;
                            meta[fallback.build].has_filter_or_observe =
                                !build.key_slots.is_empty()
                                    || !build.composite_key_slots.is_empty()
                                    || build.observed_limit.is_some();
                            meta[fallback.build].is_lightweight = meta[fallback.build]
                                .has_filter_or_observe
                                || matches!(
                                    build.partitioning,
                                    Partitioning::Broadcast | Partitioning::Single
                                );
                            stage.promote_from = fallback.promote.then_some(fallback.build);
                            stage.inputs.filter_edges.extend(fallback.filters);
                            stage
                                .inputs
                                .composite_filter_edges
                                .extend(fallback.composite_filters);
                            stages[i] = Some(stage);
                            continue;
                        }
                    }
                    if let Some(source) = stage.pipeline_source
                        && matches!(outputs[source], Output::Pipeline(_))
                        && let Output::Pipeline(edge) = std::mem::take(&mut outputs[source])
                    {
                        stage.pipeline = Some(edge);
                    }
                    let scan_blooms =
                        stage
                            .inputs
                            .prepare(&mut stage.plan, &outputs, inline, state.catalog);
                    if ready.is_empty() && running == 0 {
                        outputs[i] = execute(stage, enabled, scan_blooms)?;
                        release(i, Some(&outputs[i]), None, &mut ready);
                        continue;
                    }
                    let is_heavy = !meta[i].is_lightweight;
                    let tx = tx.clone();
                    let execute = &execute;
                    spawn_rpc(scope, move || {
                        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            execute(stage, enabled, scan_blooms)
                        }))
                        .unwrap_or_else(|_| {
                            Err(fail(DistributedError::internal("Stage task panicked")))
                        });
                        let _ = tx.send((i, is_heavy, result));
                    });
                    running += 1;
                    if is_heavy {
                        running_heavy += 1;
                    }
                }
                if running > 0 {
                    let (i, was_heavy, result) = rx.recv().expect("stage completion");
                    running -= 1;
                    if was_heavy {
                        running_heavy -= 1;
                    }
                    outputs[i] = result?;
                    release(i, Some(&outputs[i]), None, &mut ready);
                }
            }
            Ok(outputs)
        });
        if let Some(trace) = trace {
            trace.finish(state);
        }
        result
    }
}

/// Checks whether replicating a completed hash exchange to all workers is
/// cheaper than hash-repartitioning the probe stage, accounting for both wire
/// fan-out and N-copy hash-table build amplification.
///
/// Tiny builds (at most `limit / 4`) always promote to eliminate the probe
/// exchange barrier. Larger builds require a known `probe_bytes` estimate that
/// covers wire fan-out plus redundant build amplification; when probe
/// cardinality is unknown (`None`), medium builds stay hash-partitioned rather
/// than blindly broadcasting.
pub fn aqe_broadcast_worthwhile(
    build_wire_bytes: u64,
    build_est_bytes: u64,
    limit: u64,
    workers: usize,
    probe_bytes: Option<u64>,
) -> bool {
    if limit == 0 {
        return false;
    }
    if workers <= 1 || build_est_bytes <= limit / 4 {
        return true;
    }
    let Some(probe_bytes) = probe_bytes else {
        return false;
    };
    let bcast_transfer = build_wire_bytes.saturating_mul((workers - 1) as u64);
    let build_amp = goose_ir::stats::broadcast_build_amplification(build_est_bytes, workers);
    bcast_transfer.saturating_add(build_amp) <= probe_bytes
}
