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

//! Stage working-set memory estimation and pipeline-edge materialization heuristics.

use std::collections::HashMap;

use goose_ir::Partitioning;

use crate::distributed::cluster::stage_dag::Inputs;
use crate::distributed::cluster::stage_dag::StageSpec;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;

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
    /// `Sort`, large `TopN`, `Distinct`, `Window`).
    pub has_stateful_op: bool,
    /// Whether output cardinality has low static confidence (missing table stats, join output,
    /// or post-aggregate/post-join filter).
    pub low_confidence: bool,
}

pub(super) fn stage_active_workers(
    inputs: &Inputs,
    stages: &[StageSpec],
    cluster_workers: usize,
) -> usize {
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
