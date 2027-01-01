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

//! Budget-bounded parallel scheduling for unordered `UnionExec` branches.
//!
//! Sequential branch execution leaves cores idle whenever individual branches have
//! small dimension builds, few surviving morsels after pruning, or serial tails.
//! Running all branches unconditionally in parallel, however, multiplies peak memory
//! when multiple branches build large hash joins or high-cardinality aggregations.
//!
//! We bound incremental memory overhead:
//!   `delta_m(S) = sum_{i in S} M_i - max_{i in S} M_i <= extra_budget`
//! where `M_i` is the estimated working-memory footprint of branch `i` (`None` denotes
//! unknown/unbounded working memory and acts as the unique maximum in `S`). Combined
//! with live `MemoryPool` headroom checks before admitting each concurrent branch,
//! lightweight branches overlap freely (including alongside a single heavy branch)
//! on the shared `MorselThreadPool`, while multiple heavy branches never overlap.

use std::collections::VecDeque;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use goose_ir::JoinType;
use goose_ir::Schema;
use goose_ir::stats::reduction::ReductionInput;
use parking_lot::Mutex;

use crate::engine::pipeline::ExecutionContext;
use crate::error::ExecError;
use crate::metrics::ExecutionProfileNode;
use crate::planner::BuildSide;
use crate::planner::PhysicalPlan;
use crate::planner::cardinality;
use crate::pool::MorselThreadPool;

const UNION_PARALLEL_EXTRA_BUDGET_BYTES: u64 = 64 * 1024 * 1024;

/// Maximum extra working memory for concurrent branches beyond the largest branch.
pub(crate) fn union_parallel_extra_budget_cap(ctx: &ExecutionContext<'_>) -> u64 {
    let memory_bytes = ctx.config.host_memory_bytes.or_else(|| {
        ctx.memory_pool
            .as_ref()
            .and_then(|pool| pool.host())
            .and_then(|host| host.memory_capacity_bytes())
    });
    memory_bytes
        .map(|bytes| ((bytes / 64) as u64).clamp(32 << 20, 256 << 20))
        .unwrap_or(UNION_PARALLEL_EXTRA_BUDGET_BYTES)
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct BranchEstimate {
    pub idx: usize,
    pub est_rows: f64,
    pub working_bytes: Option<u64>,
}

#[derive(Debug)]
pub struct UnionSchedule {
    pub(crate) extra_budget: u64,
    pub max_concurrency: usize,
    pub ordered: Vec<BranchEstimate>,
}

/// Computes the extra working-memory budget available for overlapping `UnionExec` branches.
pub fn union_extra_budget(ctx: &ExecutionContext<'_>) -> u64 {
    let cap = union_parallel_extra_budget_cap(ctx);
    match ctx.memory_pool.as_ref().filter(|pool| pool.is_bounded()) {
        Some(pool) => cap.min((pool.limit_bytes() / 4) as u64),
        None => cap,
    }
}

/// Computes `sum(active ∪ {candidate}) - max(active ∪ {candidate})`.
/// Returns `None` if more than one branch in the combined set has unknown (`None`) memory.
fn incremental_extra_bytes(active: &[Option<u64>], candidate: Option<u64>) -> Option<u64> {
    let mut unknowns = 0usize;
    let mut sum = 0u64;
    let mut max_known = 0u64;
    for b in active.iter().copied().chain(std::iter::once(candidate)) {
        match b {
            None => {
                unknowns += 1;
                if unknowns > 1 {
                    return None;
                }
            }
            Some(bytes) => {
                sum = sum.saturating_add(bytes);
                max_known = max_known.max(bytes);
            }
        }
    }
    if unknowns == 1 {
        // The unknown branch is treated as the largest element; every known branch
        // counts toward the incremental overhead.
        Some(sum)
    } else {
        Some(sum.saturating_sub(max_known))
    }
}

pub fn schedule_from_estimates(
    mut ordered: Vec<BranchEstimate>,
    drivers: usize,
    extra_budget: u64,
) -> Option<UnionSchedule> {
    if ordered.len() <= 1 || drivers <= 1 {
        return None;
    }

    // Longest-processing-time-first: start unknown/heavy/larger branches first so they
    // overlap with lighter branches instead of creating a straggler tail.
    ordered.sort_by(|a, b| {
        b.working_bytes
            .is_none()
            .cmp(&a.working_bytes.is_none())
            .then_with(|| {
                b.working_bytes
                    .unwrap_or(u64::MAX)
                    .cmp(&a.working_bytes.unwrap_or(u64::MAX))
            })
            .then_with(|| b.est_rows.total_cmp(&a.est_rows))
            .then_with(|| a.idx.cmp(&b.idx))
    });

    // Maximum concurrent branches whose incremental overhead `sum - max <= extra_budget`:
    // the largest branch (`ordered[0]`) is the anchor, and the remaining smallest known
    // branches are packed greedily into `extra_budget`.
    let mut non_anchor_known: Vec<u64> = ordered[1..]
        .iter()
        .filter_map(|b| b.working_bytes)
        .collect();
    non_anchor_known.sort_unstable();
    let mut extra_slots = 0usize;
    let mut sum = 0u64;
    for bytes in non_anchor_known {
        if sum.saturating_add(bytes) <= extra_budget {
            sum = sum.saturating_add(bytes);
            extra_slots += 1;
        } else {
            break;
        }
    }
    let max_concurrency = (1 + extra_slots).min(ordered.len()).min(drivers);
    if max_concurrency <= 1 {
        return None;
    }

    Some(UnionSchedule {
        extra_budget,
        max_concurrency,
        ordered,
    })
}

/// Plans a budget-bounded parallel schedule for `inputs`, returning `None` when
/// sequential execution is preferable (at most one branch can run at a time, or the
/// pool has only a single worker).
pub(crate) fn plan_union_schedule(
    inputs: &[PhysicalPlan],
    drivers: usize,
    ctx: &ExecutionContext<'_>,
) -> Option<UnionSchedule> {
    if inputs.len() <= 1 || drivers <= 1 || MorselThreadPool::current().num_workers() <= 1 {
        return None;
    }
    let extra_budget = union_extra_budget(ctx);
    let estimates: Vec<BranchEstimate> = inputs
        .iter()
        .enumerate()
        .map(|(idx, plan)| {
            let (est_rows, working_bytes) = match estimate_branch(plan, drivers, ctx) {
                Some((rows, bytes)) => (rows, Some(bytes)),
                None => (f64::INFINITY, None),
            };
            BranchEstimate {
                idx,
                est_rows,
                working_bytes,
            }
        })
        .collect();
    schedule_from_estimates(estimates, drivers, extra_budget)
}

struct SchedulerState {
    pending: VecDeque<BranchEstimate>,
    active_bytes: Vec<Option<u64>>,
    wave_completed: usize,
    worker_exited_blocked: bool,
}

fn pool_under_pressure(ctx: &ExecutionContext<'_>) -> bool {
    ctx.memory_pool
        .as_ref()
        .is_some_and(|pool| pool.under_pressure())
}

fn pool_allows_concurrent(est_bytes: u64, ctx: &ExecutionContext<'_>) -> bool {
    ctx.memory_pool
        .as_ref()
        .is_none_or(|pool| pool.has_headroom_for(est_bytes))
}

/// Minimum available headroom below which a constrained serial `Union` proactively
/// flushes downstream state before opening a stateful branch. Matches the minimum
/// parallel extra-budget cap (`32 MiB`) so ample bounded pools keep state resident
/// until actual memory pressure while tight pools release memory eagerly.
const SERIAL_FLUSH_TIGHT_AVAILABLE_BYTES: u64 = 32 << 20;

/// An unknown estimate (for example, a pending CTE) is not a reservation failure.
/// Leave the downstream sink registered for arbitration while there is room to continue.
pub(crate) fn should_flush_before(
    plan: &PhysicalPlan,
    drivers: usize,
    ctx: &ExecutionContext<'_>,
) -> bool {
    if pool_under_pressure(ctx) {
        return true;
    }
    estimate_branch(plan, drivers, ctx).is_some_and(|(_, bytes)| {
        bytes > 0 && (tight_serial_flush_budget(ctx) || !pool_allows_concurrent(bytes, ctx))
    })
}

fn tight_serial_flush_budget(ctx: &ExecutionContext<'_>) -> bool {
    ctx.memory_pool.as_ref().is_some_and(|pool| {
        pool.is_constrained()
            && (pool.available_bytes() as u64) < SERIAL_FLUSH_TIGHT_AVAILABLE_BYTES
    })
}

pub(crate) fn tight_branch_budget(ctx: &ExecutionContext<'_>) -> bool {
    ctx.memory_pool.as_ref().is_some_and(|pool| {
        let threshold = union_parallel_extra_budget_cap(ctx).min(64 << 20) * 4;
        pool.is_constrained() && (pool.available_bytes() as u64) < threshold
    })
}

fn claim_next_branch(
    sched: &Mutex<SchedulerState>,
    extra_budget: u64,
    flush_between_waves: bool,
    ctx: &ExecutionContext<'_>,
    done: &(dyn Fn() -> bool + Sync),
    failed: &AtomicBool,
) -> Option<BranchEstimate> {
    if failed.load(Ordering::Acquire) || done() {
        return None;
    }
    let mut state = sched.lock();
    if state.pending.is_empty() {
        return None;
    }
    if state.active_bytes.is_empty()
        && state.wave_completed > 0
        && (state.worker_exited_blocked || (flush_between_waves && pool_under_pressure(ctx)))
    {
        // End the current wave so the outer loop can flush memory if needed and
        // respawn full `wave_workers` concurrency for the remaining branches.
        return None;
    }
    let pos = state.pending.iter().position(|b| {
        if state.active_bytes.is_empty() {
            // Always admit the first branch of a wave so forward progress is guaranteed.
            return true;
        }
        incremental_extra_bytes(&state.active_bytes, b.working_bytes)
            .is_some_and(|delta| delta <= extra_budget)
            && pool_allows_concurrent(b.working_bytes.unwrap_or(extra_budget), ctx)
    });
    let Some(pos) = pos else {
        state.worker_exited_blocked = true;
        return None;
    };
    let branch = state.pending.remove(pos)?;
    state.active_bytes.push(branch.working_bytes);
    Some(branch)
}

fn release_branch(sched: &Mutex<SchedulerState>, branch: BranchEstimate) {
    let mut state = sched.lock();
    if let Some(pos) = state
        .active_bytes
        .iter()
        .position(|&b| b == branch.working_bytes)
    {
        state.active_bytes.swap_remove(pos);
    }
    state.wave_completed += 1;
}

/// Runs `inputs` according to `schedule` on the shared `MorselThreadPool`, returning
/// child profiles in original `0..inputs.len()` order.
pub fn run_parallel_union_branches(
    schedule: UnionSchedule,
    flush_between_waves: bool,
    ctx: &ExecutionContext<'_>,
    done: &(dyn Fn() -> bool + Sync),
    flush: &(dyn Fn() -> exn::Result<(), ExecError> + Sync),
    run_branch: &(
         dyn Fn(usize, &AtomicBool) -> exn::Result<ExecutionProfileNode, ExecError> + Sync
     ),
) -> exn::Result<Vec<ExecutionProfileNode>, ExecError> {
    let num_inputs = schedule.ordered.len();
    let outcomes: Vec<Mutex<Option<exn::Result<ExecutionProfileNode, ExecError>>>> =
        (0..num_inputs).map(|_| Mutex::new(None)).collect();
    let sched = Mutex::new(SchedulerState {
        pending: VecDeque::from(schedule.ordered),
        active_bytes: Vec::with_capacity(schedule.max_concurrency),
        wave_completed: 0,
        worker_exited_blocked: false,
    });
    let failed = AtomicBool::new(false);

    while !failed.load(Ordering::Acquire) && !done() {
        let wave_workers = {
            let mut state = sched.lock();
            if state.pending.is_empty() {
                break;
            }
            state.wave_completed = 0;
            state.worker_exited_blocked = false;
            schedule.max_concurrency.min(state.pending.len())
        };

        MorselThreadPool::current().scope(wave_workers, &|_| {
            while let Some(branch) = claim_next_branch(
                &sched,
                schedule.extra_budget,
                flush_between_waves,
                ctx,
                done,
                &failed,
            ) {
                let result = ctx
                    .check_cancelled()
                    .and_then(|()| run_branch(branch.idx, &failed));
                let is_err = result.is_err();
                *outcomes[branch.idx].lock() = Some(result);
                release_branch(&sched, branch);
                if is_err {
                    failed.store(true, Ordering::Release);
                    break;
                }
            }
        });

        if flush_between_waves && !failed.load(Ordering::Acquire) {
            let has_more = !sched.lock().pending.is_empty();
            if has_more && pool_under_pressure(ctx) {
                flush()?;
            }
        }
    }

    let mut children = Vec::with_capacity(num_inputs);
    for slot in outcomes {
        if let Some(outcome) = slot.into_inner() {
            children.push(outcome?);
        }
    }
    Ok(children)
}

fn estimated_row_bytes(schema: &Schema) -> u64 {
    schema.nominal_row_bytes().max(8) as u64
}

fn sat_rows_to_u64(rows: f64) -> u64 {
    if !rows.is_finite() || rows <= 0.0 {
        0
    } else if rows >= u64::MAX as f64 {
        u64::MAX
    } else {
        rows.ceil() as u64
    }
}

/// Estimates `(output_rows, peak_working_bytes)` for a `UnionExec` branch using resident
/// catalog statistics and operator structure. Returns `None` when memory cannot be
/// estimated safely (e.g. unmaterialized CTE reference or unknown source).
fn estimate_branch(
    plan: &PhysicalPlan,
    drivers: usize,
    ctx: &ExecutionContext<'_>,
) -> Option<(f64, u64)> {
    use PhysicalPlan::*;
    match plan {
        Scan { spec } => Some((cardinality::estimated_scan_rows(spec, ctx.catalog)?, 0)),
        Values { rows, .. } => Some((rows.len() as f64, 0)),
        EmptyRelation {
            produce_one_row, ..
        } => Some((if *produce_one_row { 1.0 } else { 0.0 }, 0)),
        Filter { input, predicate } => {
            let (in_rows, work) = estimate_branch(input, drivers, ctx)?;
            let factor = if matches!(input.as_ref(), Scan { spec } if spec.filters.contains(predicate))
            {
                1.0
            } else {
                goose_ir::stats::estimate_predicate_selectivity(predicate)
            };
            Some((in_rows * factor, work))
        }
        Project { input, .. } | OrderedProducer { input } | Exchange { input, .. } => {
            estimate_branch(input, drivers, ctx)
        }
        Limit { input, skip, fetch } => {
            let (in_rows, work) = estimate_branch(input, drivers, ctx)?;
            let out = goose_ir::stats::cardinality::limited_rows(in_rows, *skip, *fetch);
            Some((out, work))
        }
        TopN { input, fetch, .. } => {
            let (in_rows, work) = estimate_branch(input, drivers, ctx)?;
            let row_w = estimated_row_bytes(&input.schema_ref());
            let topn_bytes = (*fetch as u64).saturating_mul(row_w.saturating_add(16));
            Some((in_rows.min(*fetch as f64), work.saturating_add(topn_bytes)))
        }
        Expand {
            input, projections, ..
        } => {
            let (in_rows, work) = estimate_branch(input, drivers, ctx)?;
            Some((in_rows * projections.len().max(1) as f64, work))
        }
        Unnest { input, .. } => {
            let (in_rows, work) = estimate_branch(input, drivers, ctx)?;
            Some((in_rows * 4.0, work))
        }
        HashJoin {
            build_side,
            left,
            right,
            join_type,
            on,
            ..
        } => {
            let (l_rows, l_work) = estimate_branch(left, drivers, ctx)?;
            let (r_rows, r_work) = estimate_branch(right, drivers, ctx)?;
            let (probe_plan, probe_rows, build_plan, build_rows) = match build_side {
                BuildSide::Right => (left.as_ref(), l_rows, right.as_ref(), r_rows),
                BuildSide::Left(_) => (right.as_ref(), r_rows, left.as_ref(), l_rows),
            };
            let build_row_w = estimated_row_bytes(&build_plan.schema_ref());
            let ht_bytes = sat_rows_to_u64(build_rows)
                .saturating_mul(build_row_w.saturating_add(16))
                .saturating_mul(2);

            let out_rows = if join_type.appends_subquery_value() {
                l_rows
            } else if matches!(
                join_type,
                JoinType::Inner | JoinType::LeftSemi | JoinType::LeftAnti
            ) {
                let ndv_sel = on
                    .iter()
                    .filter_map(|(l, r)| {
                        let (p_expr, b_expr) = match build_side {
                            BuildSide::Right => (l, r),
                            BuildSide::Left(_) => (r, l),
                        };
                        let p_col = probe_plan.bare_column(p_expr)?;
                        let b_col = build_plan.bare_column(b_expr)?;
                        let p_ndv = cardinality::key_ndv(probe_plan, p_col, ctx.catalog)?;
                        let b_ndv = cardinality::key_ndv(build_plan, b_col, ctx.catalog)
                            .map_or(build_rows, |n| (n as f64).min(build_rows));
                        Some((b_ndv / p_ndv.max(1) as f64).clamp(0.0, 1.0))
                    })
                    .reduce(f64::min);
                match ndv_sel {
                    Some(sel) => probe_rows * sel,
                    None if *join_type == JoinType::Inner
                        && !cardinality::plan_has_filter_or_reduction(build_plan) =>
                    {
                        probe_rows
                    }
                    None => probe_rows * 0.25,
                }
            } else if *join_type == JoinType::Cross {
                probe_rows * build_rows.max(1.0)
            } else if *join_type == JoinType::RightSemi {
                build_rows
            } else {
                // Left / Right / Full outer join preserves at least the outer side.
                probe_rows.max(build_rows)
            };

            Some((
                out_rows,
                l_work.saturating_add(r_work).saturating_add(ht_bytes),
            ))
        }
        HashAgg {
            input,
            group_exprs,
            schema,
            ..
        } => {
            let (in_rows, in_work) = estimate_branch(input, drivers, ctx)?;
            let groups = if group_exprs.is_empty() {
                1.0
            } else {
                goose_ir::stats::cardinality::grouped_rows(group_exprs, in_rows, |e| {
                    cardinality::key_ndv(input, input.bare_column(e)?, ctx.catalog)
                })
            };
            // Partial/Single aggregations keep per-driver local hash tables before merging.
            let total_entries = (groups * (drivers.min(4) as f64)).min(in_rows).max(groups);
            let row_w = estimated_row_bytes(schema);
            let agg_bytes = sat_rows_to_u64(total_entries)
                .saturating_mul(row_w.saturating_add(24))
                .saturating_mul(2);
            Some((groups, in_work.saturating_add(agg_bytes)))
        }
        Distinct { input, .. } => {
            let (in_rows, in_work) = estimate_branch(input, drivers, ctx)?;
            let row_w = estimated_row_bytes(&input.schema_ref());
            let dist_bytes = sat_rows_to_u64(in_rows)
                .saturating_mul(row_w.saturating_add(24))
                .saturating_mul(2);
            Some((in_rows, in_work.saturating_add(dist_bytes)))
        }
        Sort { input, .. } | Window { input, .. } => {
            let (in_rows, in_work) = estimate_branch(input, drivers, ctx)?;
            let row_w = estimated_row_bytes(&input.schema_ref());
            let buf_bytes = sat_rows_to_u64(in_rows).saturating_mul(row_w.saturating_add(16));
            Some((in_rows, in_work.saturating_add(buf_bytes)))
        }
        Union { inputs, .. } if !inputs.is_empty() => {
            let mut total_rows = 0.0;
            let mut max_work = 0u64;
            for input in inputs {
                let (r, w) = estimate_branch(input, drivers, ctx)?;
                total_rows += r;
                max_work = max_work.max(w);
            }
            Some((total_rows, max_work))
        }
        CteRef { id, .. } => {
            // Only treat an already-materialized CTE as estimable; unmaterialized CTEs
            // would block sibling threads on OnceLock::get_or_init and have unknown size.
            let rows = ctx.cte_results?.materialized_rows(*id)?;
            Some((rows as f64, 0))
        }
        _ => None,
    }
}

pub fn execute_filtered_union(
    inputs: &[PhysicalPlan],
    schema: &Schema,
    filters: &[goose_vector::RuntimeFilter],
    ctx: &ExecutionContext<'_>,
    sink: &mut Option<goose_vector::SinkCommitInfo>,
) -> exn::Result<(crate::spill_buffer::BatchStream, ExecutionProfileNode), ExecError> {
    let metrics = crate::metrics::OperatorMetrics::new_arc();
    let start = fastant::Instant::now();
    let mut streams = Vec::with_capacity(inputs.len());
    let mut children = vec![];
    let out_schema = std::sync::Arc::new(schema.clone());
    ctx.register_operator(&metrics);
    for (i, input) in inputs.iter().enumerate() {
        let ctx = &ctx.child(i);
        let routed = crate::planner::filter_lineage::union_filters(input, schema, filters);
        let (out, profile) = if routed.is_empty() {
            crate::engine::execute_node_stream(input, ctx, sink)?
        } else {
            let run = crate::engine::pipeline::run_pipeline_with_filters(
                input,
                crate::engine::pipeline::PipelineSinkKind::Collect,
                ctx,
                routed,
            )?;
            let crate::engine::steps::GlobalSinkResult::Batches(out) = run.sink_result else {
                unreachable!()
            };
            (out, run.profile)
        };
        streams.push(out.with_schema(std::sync::Arc::clone(&out_schema)));
        children.push(profile);
    }
    let batches = crate::spill_buffer::BatchStream::concat(streams);
    metrics.add_rows_out(batches.num_rows() as u64);
    metrics.add_batches_out(batches.num_batches() as u64);
    metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
    Ok((
        batches,
        ExecutionProfileNode {
            kind: crate::ProfileOperatorKind::Union,
            rf_meta: Default::default(),
            operator: "UnionExec".into(),
            metrics: metrics.snapshot(),
            children,
        },
    ))
}
