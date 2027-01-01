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

use goose_exec::operators::hash_agg::HashAggMode;
use goose_exec::planner::PhysicalPlan;

use crate::cluster::FragmentSources;
use crate::cluster::SHARED_EXCHANGE;
use crate::cluster::StageInputPlan;
use crate::cluster::TcpExecEnv;
use crate::cluster::aqe::attach_committed_runs;
use crate::cluster::aqe::only_source;
use crate::cluster::aqe::pack_skew_buckets;
use crate::protocol::IncomingExchangeSpec;

/// Two-stage salted adaptive skew-split plan for a skewed `HashAgg(Final | Single)` or
/// global `Distinct` stage consuming a single committed, replayable hash exchange.
pub struct AggSkewSplitPlan {
    pub stage1_plan: PhysicalPlan,
    pub stage1_inputs: StageInputPlan,
    pub mid_eid: u64,
    pub mid_partitioning: goose_ir::Partitioning,
    pub stage2_plan: PhysicalPlan,
    pub hot_buckets: u64,
}

fn is_agg_skew_decomposable_single(expr: &goose_ir::Expr, in_schema: &goose_ir::Schema) -> bool {
    let Ok(spec) = goose_exec::operators::hash_agg::slot::AggSpec::from_expr(expr, in_schema)
    else {
        return false;
    };
    !spec.distinct
        && spec.order_by.is_empty()
        && spec.limit.is_none()
        && !spec.func.is_holistic()
        && matches!(
            spec.func,
            goose_ir::AggFunc::Count
                | goose_ir::AggFunc::Sum
                | goose_ir::AggFunc::Avg
                | goose_ir::AggFunc::Min
                | goose_ir::AggFunc::Max
                | goose_ir::AggFunc::AnyValue
                | goose_ir::AggFunc::BitAndAgg
                | goose_ir::AggFunc::BitOrAgg
                | goose_ir::AggFunc::BitXorAgg
                | goose_ir::AggFunc::BoolAnd
                | goose_ir::AggFunc::BoolOr
        )
}

fn is_agg_skew_mergeable_final(
    expr: &goose_ir::Expr,
    in_schema: &goose_ir::Schema,
    col: usize,
    out_dt: &goose_ir::DataType,
) -> bool {
    let Ok(spec) = goose_exec::operators::hash_agg::slot::AggSpec::from_final_expr(
        expr,
        in_schema,
        col,
        out_dt.clone(),
    ) else {
        return false;
    };
    !spec.distinct
        && spec.order_by.is_empty()
        && spec.limit.is_none()
        && spec.filter_expr.is_none()
        && spec.partial_col_count() == 1
        && !(spec.func == goose_ir::AggFunc::Sum && out_dt.is_signed_integer())
        && !spec.wide_decimal_sum
        && !spec.func.uses_moments()
        && !spec.func.is_holistic()
        && &spec.input_type == out_dt
        && matches!(
            spec.func,
            goose_ir::AggFunc::Count
                | goose_ir::AggFunc::Sum
                | goose_ir::AggFunc::Min
                | goose_ir::AggFunc::Max
                | goose_ir::AggFunc::AnyValue
                | goose_ir::AggFunc::BitAndAgg
                | goose_ir::AggFunc::BitOrAgg
                | goose_ir::AggFunc::BitXorAgg
                | goose_ir::AggFunc::BoolAnd
                | goose_ir::AggFunc::BoolOr
        )
}

struct AggSkewRewrite {
    stage1_plan: PhysicalPlan,
    mid_eid: u64,
    mid_partitioning: goose_ir::Partitioning,
}

#[stacksafe::stacksafe]
fn try_rewrite_agg_or_distinct(
    node: &mut PhysicalPlan,
    eid: u64,
    workers: usize,
) -> Option<AggSkewRewrite> {
    match node {
        PhysicalPlan::Distinct {
            input,
            partial: false,
        } => {
            if only_source(input) != Some(eid) {
                return None;
            }
            let in_schema = input.schema();
            if in_schema.fields.is_empty() {
                return None;
            }
            let all_cols: Vec<goose_ir::Expr> =
                in_schema.fields.iter().map(goose_ir::col_ref).collect();
            let mid_eid = crate::cluster::next_distributed_job_id();
            let stage1_plan = PhysicalPlan::Distinct {
                input: Box::new((**input).clone()),
                partial: true,
            };
            **input = PhysicalPlan::ExchangeSource {
                exchange_id: mid_eid,
                schema: in_schema,
                estimated_base_rows: None,
                has_filter_or_reduction: false,
            };
            Some(AggSkewRewrite {
                stage1_plan,
                mid_eid,
                mid_partitioning: goose_ir::Partitioning::Hash(all_cols, workers),
            })
        }
        PhysicalPlan::HashAgg {
            input,
            group_exprs,
            aggr_exprs,
            default_groups,
            default_key_positions,
            mode,
            schema,
            ..
        } => {
            if group_exprs.is_empty()
                || !default_groups.is_empty()
                || !default_key_positions.is_empty()
                || only_source(input) != Some(eid)
            {
                return None;
            }
            let in_schema = input.schema();
            match mode {
                HashAggMode::Single => {
                    if !aggr_exprs
                        .iter()
                        .all(|expr| is_agg_skew_decomposable_single(expr, &in_schema))
                    {
                        return None;
                    }
                    let (partial_plan, _) = goose_exec::planner::aggregate::partial(
                        (**input).clone(),
                        group_exprs.clone(),
                        aggr_exprs,
                        None,
                    )
                    .ok()?;
                    let partial_schema = partial_plan.schema();
                    let group_refs: Vec<goose_ir::Expr> = partial_schema.fields
                        [..group_exprs.len()]
                        .iter()
                        .map(goose_ir::col_ref)
                        .collect();
                    let mid_eid = crate::cluster::next_distributed_job_id();
                    **input = PhysicalPlan::ExchangeSource {
                        exchange_id: mid_eid,
                        schema: partial_schema,
                        estimated_base_rows: None,
                        has_filter_or_reduction: false,
                    };
                    *group_exprs = group_refs.clone();
                    *mode = HashAggMode::Final;
                    Some(AggSkewRewrite {
                        stage1_plan: partial_plan,
                        mid_eid,
                        mid_partitioning: goose_ir::Partitioning::Hash(group_refs, workers),
                    })
                }
                HashAggMode::Final => {
                    if in_schema.len() != schema.len()
                        || group_exprs.len() + aggr_exprs.len() != schema.len()
                    {
                        return None;
                    }
                    for (j, g) in group_exprs.iter().enumerate() {
                        if g.data_type(&in_schema).ok().as_ref() != Some(&schema.field(j).data_type)
                        {
                            return None;
                        }
                    }
                    for (i, expr) in aggr_exprs.iter().enumerate() {
                        let col = group_exprs.len() + i;
                        if !is_agg_skew_mergeable_final(
                            expr,
                            &in_schema,
                            col,
                            &schema.field(col).data_type,
                        ) {
                            return None;
                        }
                    }
                    let mid_eid = crate::cluster::next_distributed_job_id();
                    let group_refs: Vec<goose_ir::Expr> = schema.fields[..group_exprs.len()]
                        .iter()
                        .map(goose_ir::col_ref)
                        .collect();
                    let stage1_plan = PhysicalPlan::HashAgg {
                        grouping_plan: Default::default(),
                        input: Box::new((**input).clone()),
                        group_exprs: group_exprs.clone(),
                        aggr_exprs: aggr_exprs.clone(),
                        default_groups: Vec::new(),
                        default_key_positions: Vec::new(),
                        mode: HashAggMode::Final,
                        schema: schema.clone(),
                    };
                    **input = PhysicalPlan::ExchangeSource {
                        exchange_id: mid_eid,
                        schema: schema.clone(),
                        estimated_base_rows: None,
                        has_filter_or_reduction: false,
                    };
                    *group_exprs = group_refs.clone();
                    Some(AggSkewRewrite {
                        stage1_plan,
                        mid_eid,
                        mid_partitioning: goose_ir::Partitioning::Hash(group_refs, workers),
                    })
                }
                _ => None,
            }
        }
        PhysicalPlan::Filter { input, .. }
        | PhysicalPlan::Project { input, .. }
        | PhysicalPlan::Sort { input, .. }
        | PhysicalPlan::TopN { input, .. }
        | PhysicalPlan::Limit { input, .. }
        | PhysicalPlan::Sink { input, .. }
        | PhysicalPlan::Unnest { input, .. }
        | PhysicalPlan::Expand { input, .. } => try_rewrite_agg_or_distinct(input, eid, workers),
        _ => None,
    }
}

/// Detects severe hash-bucket skew feeding a `HashAgg(Final | Single)` or global `Distinct`
/// stage and plans a two-stage salted pre-aggregation/pre-deduplication split across `k` workers
/// followed by lightweight final consolidation on the natural partition owner.
pub fn try_plan_agg_skew_split(
    stage_plan: &PhysicalPlan,
    env: &TcpExecEnv<'_>,
) -> Option<AggSkewSplitPlan> {
    if !env.config.aqe_enabled || env.config.aqe_skew_factor == 0 || env.worker_addrs.len() <= 1 {
        return None;
    }
    let sources = FragmentSources::inspect(stage_plan, env.stages);
    if sources.has_leaf || sources.single || sources.exchanges.len() != 1 {
        return None;
    }
    let eid = sources.exchanges[0];
    if eid & SHARED_EXCHANGE != 0 {
        return None;
    }
    let mut refs = 0usize;
    stage_plan.visit(&mut |n| {
        if let PhysicalPlan::ExchangeSource { exchange_id, .. } = n
            && *exchange_id == eid
        {
            refs += 1;
        }
    });
    if refs != 1 {
        return None;
    }

    let n = env.worker_addrs.len();
    let (num_buckets, per_bucket_bytes, total_bytes) = {
        let guard = env.stages.completed_exchanges.lock();
        let ce = guard.get(&eid)?;
        if !ce.is_hash()
            || !ce.replayable
            || ce.num_buckets < 2
            || ce.per_bucket_bytes.len() != usize::from(ce.num_buckets)
        {
            return None;
        }
        (ce.num_buckets, ce.per_bucket_bytes.clone(), ce.total_bytes)
    };
    let m = usize::from(num_buckets);
    let mut nonzero: Vec<u64> = per_bucket_bytes
        .iter()
        .copied()
        .filter(|&b| b > 0)
        .collect();
    if nonzero.is_empty() {
        return None;
    }
    nonzero.sort_unstable();
    let median = if nonzero.len() >= 3 {
        nonzero[nonzero.len() / 2]
    } else {
        0
    };
    let replica_budget = env.replication_budget();
    let minimum = env.config.aqe_skew_bucket_min_bytes.min(replica_budget);
    let factor_limit = env.config.aqe_skew_factor.saturating_mul(median.max(1));
    let mut hot_buckets: Vec<u16> = (0..m)
        .filter(|&b| {
            let bytes = per_bucket_bytes[b];
            bytes >= minimum
                && ((nonzero.len() >= 3 && bytes > factor_limit)
                    || (total_bytes > 0 && bytes.saturating_mul(2) >= total_bytes))
        })
        .map(|b| b as u16)
        .collect();
    if hot_buckets.is_empty() {
        return None;
    }
    hot_buckets.sort_by_key(|&b| Reverse(per_bucket_bytes[usize::from(b)]));

    let mut stage2_plan = stage_plan.clone();
    let rewrite = try_rewrite_agg_or_distinct(&mut stage2_plan, eid, n)?;

    let target = (total_bytes / n as u64).max(minimum / 2).max(1);
    let mut packed = pack_skew_buckets(&per_bucket_bytes, &hot_buckets, n, target, None)?;
    let hot = packed.hot_count;

    let mut per_worker_specs = Vec::with_capacity(n);
    for w in 0..n {
        packed.assigned[w].sort_unstable();
        let mut spec = IncomingExchangeSpec::assigned(
            eid,
            num_buckets,
            false,
            std::mem::take(&mut packed.assigned[w]),
        );
        spec.skew_slices = std::mem::take(&mut packed.slices[w]);
        per_worker_specs.push(vec![spec]);
    }
    attach_committed_runs(
        &mut per_worker_specs,
        &env.stages.completed_exchanges.lock(),
        env.worker_addrs,
    );
    Some(AggSkewSplitPlan {
        stage1_plan: rewrite.stage1_plan,
        stage1_inputs: StageInputPlan {
            reserved_stage: None,
            preallocated_attempts: None,
            active_workers: n,
            per_worker_specs,
        },
        mid_eid: rewrite.mid_eid,
        mid_partitioning: rewrite.mid_partitioning,
        stage2_plan,
        hot_buckets: hot,
    })
}
