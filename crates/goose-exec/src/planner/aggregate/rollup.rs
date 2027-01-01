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

//! Distributed prefix-chain ROLLUP splitting and rank-pruned rollup lowering.

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::Partitioning;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::WindowExpr;

use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalCteDef;
use crate::planner::PhysicalPlan;
use crate::planner::size;

pub(crate) struct RollupWindowHint {
    pub(crate) local_win: WindowExpr,
    pub(crate) limit: usize,
}

#[derive(Clone, Copy)]
pub(crate) struct RollupContext<'a> {
    pub(crate) logical_input: &'a LogicalPlan,
    pub(crate) logical_groups: &'a [Expr],
    pub(crate) default_groups: &'a [Vec<ScalarValue>],
    pub(crate) schema: &'a Schema,
    pub(crate) num_workers: usize,
}

/// Split a distributed prefix-chain `ROLLUP(k_0, ..., k_{m-1})` at a balanced
/// prefix `k_0..k_{p-1}` (`2 <= p < m`) so:
/// - the level-0 partial aggregate is shuffled ONCE by `Hash(k_0..k_{p-1})` instead of expanding
///   all rollup levels before the exchange;
/// - lower levels `0..=(m-p)` (which all retain `k_0..k_{p-1}`, typically >99% of output rows)
///   execute a direct co-located `HashAggMode::Rollup` with no redundant `RollupPartial` expansion
///   or `HashAgg(Final)` re-hashing;
/// - only the tiny upper levels `(m-p+1)..=m` run `RollupPartial -> Exchange -> Final` from the
///   same local shared CTE of the level-0 partial aggregate.
pub(crate) enum RollupSplit {
    Split(PhysicalPlan),
    Unchanged(PhysicalPlan),
}

pub(crate) enum PrunedRollup {
    Pruned {
        plan: PhysicalPlan,
        stage6_positions: Option<Vec<usize>>,
    },
    Unchanged(PhysicalPlan),
}

/// Choose a balanced prefix length `2 <= p < positions.len()` for splitting a
/// distributed prefix-chain `ROLLUP`. Prefers a high-NDV prefix (`>= 512 * workers`,
/// min `4096`) to avoid skew across workers (e.g. `i_product_name` over `i_brand`),
/// falling back to the highest-NDV prefix reaching `min_exact` or `min_fallback`.
fn choose_rollup_split_prefix(
    stream: &PhysicalPlan,
    ctx: RollupContext<'_>,
    sizes: &size::PlanSizer,
    require_upper_chain: bool,
) -> Option<(usize, usize, Vec<usize>)> {
    let RollupContext {
        logical_input,
        logical_groups,
        default_groups,
        schema,
        num_workers,
    } = ctx;
    let PhysicalPlan::HashAgg {
        input: expand_box,
        group_exprs: rollup_keys,
        mode: HashAggMode::RollupPartial(_),
        ..
    } = stream
    else {
        return None;
    };
    let PhysicalPlan::Expand { projections, .. } = expand_box.as_ref() else {
        return None;
    };
    let key_len = rollup_keys.len();
    if projections.len() < 4
        || (logical_groups.len() != key_len && logical_groups.len() + 1 != key_len)
    {
        return None;
    }
    let positions: Vec<usize> = (0..key_len.min(logical_groups.len()))
        .filter(|&i| matches!(projections[0].get(i), Some(Expr::Column { .. })))
        .collect();
    if positions.len() < 3 {
        return None;
    }
    let min_balanced = (num_workers as u64).saturating_mul(512).max(4096);
    let min_exact = (num_workers as u64).saturating_mul(16).max(128);
    let min_fallback = (num_workers as u64).saturating_mul(8).max(64);
    let valid_split = |p: usize| -> Option<usize> {
        let defaults_in_upper = default_groups.iter().all(|row| {
            positions[..p]
                .iter()
                .any(|&pos| row.get(pos).is_some_and(ScalarValue::is_null))
        });
        if !defaults_in_upper {
            return None;
        }
        let split_at = projections
            .iter()
            .position(|set| {
                positions[..p]
                    .iter()
                    .any(|&pos| set.get(pos) != projections[0].get(pos))
            })
            .unwrap_or(projections.len());
        let min_upper = if require_upper_chain { 2 } else { 1 };
        if split_at < 2 || projections.len().saturating_sub(split_at) < min_upper {
            return None;
        }
        let lower_ok =
            crate::operators::hash_agg::rollup::prefix_chain(&projections[..split_at], key_len);
        let upper_ok = !require_upper_chain
            || crate::operators::hash_agg::rollup::prefix_chain(&projections[split_at..], key_len);
        (lower_ok && upper_ok).then_some(split_at)
    };

    let col_exact_ndv: Vec<Option<u64>> = positions
        .iter()
        .map(|&pos| {
            let mut d = sizes.ndv(logical_input, &logical_groups[pos])?;
            if schema.field(pos).data_type == DataType::Boolean {
                d = d.min(3);
            }
            Some(d)
        })
        .collect();
    let any_exact_known = col_exact_ndv.iter().any(Option::is_some);

    let mut best_balanced = None;
    let mut best_exact: Option<(usize, usize, u64)> = None;
    for p in 2..positions.len() {
        let Some(split_at) = valid_split(p) else {
            continue;
        };
        let max_exact = col_exact_ndv[..p]
            .iter()
            .flatten()
            .copied()
            .max()
            .unwrap_or(0);
        // When a table publishes dictionary/exact NDVs for low-cardinality columns
        // (e.g. i_category, i_class, i_brand) but omits NDV for a high-cardinality
        // non-Boolean column (e.g. plain-encoded i_product_name), treat that column
        // as high-NDV once its fallback domain meets `min_fallback` so we do not
        // stop early on a skewed low-NDV prefix.
        let has_high_ndv_unknown = any_exact_known
            && positions[..p].iter().enumerate().any(|(i, &pos)| {
                col_exact_ndv[i].is_none()
                    && schema.field(pos).data_type != DataType::Boolean
                    && sizes
                        .preferred_key_domain(
                            logical_input,
                            &logical_groups[pos],
                            &schema.field(pos).data_type,
                        )
                        .is_some_and(|d| d >= min_fallback)
            });
        if max_exact >= min_balanced || has_high_ndv_unknown {
            best_balanced = Some((p, split_at));
            break;
        }
        if max_exact >= min_exact && best_exact.is_none_or(|(_, _, prev)| max_exact > prev) {
            best_exact = Some((p, split_at, max_exact));
        }
    }
    if let Some((p, split_at)) = best_balanced {
        return Some((p, split_at, positions));
    }
    if let Some((p, split_at, _)) = best_exact {
        return Some((p, split_at, positions));
    }
    let p_cap = 4.min(positions.len() - 1);
    for p in (2..=p_cap).rev() {
        let Some(split_at) = valid_split(p) else {
            continue;
        };
        let max_fb = positions[..p]
            .iter()
            .filter_map(|&pos| {
                sizes.preferred_key_domain(
                    logical_input,
                    &logical_groups[pos],
                    &schema.field(pos).data_type,
                )
            })
            .max()
            .unwrap_or(0);
        if max_fb >= min_fallback {
            return Some((p, split_at, positions));
        }
    }
    None
}

/// Single-pass prefix-partitioned distributed `ROLLUP` with fused per-shard rank-prefix
/// pruning. Shuffles level-0 partial states ONCE by `Hash(k_0..k_{p-1})` (zero `SharedCte`,
/// zero double-read), runs `CascadingRollup` with `HashAggMode::RollupPrunedPartial`
/// streaming complete lower levels (`0..split_at`) through `RankPrefix` directly into
/// compact partial-state rows while cascading tiny upper levels (`split_at..`) raw to
/// the downstream `HashAgg(Final)`.
pub(crate) fn try_build_pruned_distributed_rollup(
    stream: PhysicalPlan,
    ctx: RollupContext<'_>,
    sizes: &size::PlanSizer,
    hint: &RollupWindowHint,
) -> PrunedRollup {
    let RollupContext {
        schema,
        num_workers,
        ..
    } = ctx;
    let Some((p, split_at, positions)) = choose_rollup_split_prefix(&stream, ctx, sizes, false)
    else {
        return PrunedRollup::Unchanged(stream);
    };
    let PhysicalPlan::HashAgg {
        input: expand_box,
        group_exprs: rollup_keys,
        aggr_exprs: rollup_aggs,
        mode: HashAggMode::RollupPartial(_),
        schema: states_schema,
        ..
    } = stream
    else {
        unreachable!()
    };
    let PhysicalPlan::Expand {
        input: partial_level0,
        projections,
        schema: expand_schema,
    } = *expand_box
    else {
        unreachable!()
    };
    let prefix_exprs: Vec<Expr> = positions[..p]
        .iter()
        .map(|&pos| projections[0][pos].clone())
        .collect();
    let key_len = rollup_keys.len();
    if schema.len() != key_len + rollup_aggs.len() {
        return PrunedRollup::Unchanged(PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            input: Box::new(PhysicalPlan::Expand {
                input: partial_level0,
                projections,
                schema: expand_schema,
            }),
            group_exprs: rollup_keys,
            aggr_exprs: rollup_aggs,
            mode: HashAggMode::RollupPartial(
                schema.fields[key_len..]
                    .iter()
                    .map(|f| f.data_type.clone())
                    .collect(),
            ),
            default_groups: vec![],
            default_key_positions: vec![],
            schema: states_schema,
        });
    }
    // If every window PARTITION BY expr maps directly to a rollup group key,
    // hash the tiny Stage-6 exchange by those exact keys so HashAgg(Final) and
    // Window(Final) co-locate in one stage with zero extra exchange.
    let stage6_positions = if !hint.local_win.partition_by.is_empty() {
        let mapped: Option<Vec<usize>> = hint
            .local_win
            .partition_by
            .iter()
            .map(|e| {
                goose_ir::properties::column_slot(e, schema).filter(|&i| i < rollup_keys.len())
            })
            .collect();
        mapped.filter(|v| !v.is_empty())
    } else {
        None
    };

    let prefix_exchange = PhysicalPlan::Exchange {
        input: partial_level0,
        partitioning: Partitioning::Hash(prefix_exprs, num_workers),
    };
    let expand = PhysicalPlan::Expand {
        input: Box::new(prefix_exchange),
        projections,
        schema: expand_schema,
    };
    let pruned_rollup = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(expand),
        group_exprs: rollup_keys,
        aggr_exprs: rollup_aggs,
        mode: HashAggMode::RollupPrunedPartial(Box::new(
            crate::operators::hash_agg::RollupPruneSpec {
                final_schema: schema.clone(),
                complete_levels: split_at,
                window_exprs: vec![hint.local_win.clone()],
                partition_limit: hint.limit,
            },
        )),
        default_groups: vec![],
        default_key_positions: vec![],
        schema: states_schema,
    };
    PrunedRollup::Pruned {
        plan: pruned_rollup,
        stage6_positions,
    }
}

pub(crate) fn try_split_distributed_rollup(
    stream: PhysicalPlan,
    ctx: RollupContext<'_>,
    cte_id: u64,
    sizes: &size::PlanSizer,
) -> RollupSplit {
    let RollupContext {
        default_groups,
        schema,
        num_workers,
        ..
    } = ctx;
    let Some((p, split_at, positions)) = choose_rollup_split_prefix(&stream, ctx, sizes, true)
    else {
        return RollupSplit::Unchanged(stream);
    };
    let PhysicalPlan::HashAgg {
        input: expand_box,
        group_exprs: rollup_keys,
        aggr_exprs: rollup_aggs,
        mode: HashAggMode::RollupPartial(result_types),
        schema: states_schema,
        ..
    } = stream
    else {
        unreachable!()
    };
    let PhysicalPlan::Expand {
        input: partial_level0,
        mut projections,
        schema: expand_schema,
    } = *expand_box
    else {
        unreachable!()
    };
    let prefix_exprs: Vec<Expr> = positions[..p]
        .iter()
        .map(|&pos| projections[0][pos].clone())
        .collect();
    let upper_sets = projections.split_off(split_at);
    let lower_sets = projections;
    let cte_schema = partial_level0.schema();
    let cte_ref_lower = PhysicalPlan::CteRef {
        id: cte_id,
        schema: cte_schema.clone(),
        partitioning: None,
    };
    let cte_ref_upper = PhysicalPlan::CteRef {
        id: cte_id,
        schema: cte_schema,
        partitioning: None,
    };

    let lower_exchange = PhysicalPlan::Exchange {
        input: Box::new(cte_ref_lower),
        partitioning: Partitioning::Hash(prefix_exprs, num_workers),
    };
    let lower_expand = PhysicalPlan::Expand {
        input: Box::new(lower_exchange),
        projections: lower_sets,
        schema: expand_schema.clone(),
    };
    let lower_rollup = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(lower_expand),
        group_exprs: rollup_keys.clone(),
        aggr_exprs: rollup_aggs.clone(),
        mode: HashAggMode::Rollup,
        default_groups: vec![],
        default_key_positions: vec![],
        schema: schema.clone(),
    };

    let upper_expand = PhysicalPlan::Expand {
        input: Box::new(cte_ref_upper),
        projections: upper_sets,
        schema: expand_schema,
    };
    let upper_partial = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(upper_expand),
        group_exprs: rollup_keys.clone(),
        aggr_exprs: rollup_aggs.clone(),
        mode: HashAggMode::RollupPartial(result_types),
        default_groups: vec![],
        default_key_positions: vec![],
        schema: states_schema,
    };
    let upper_exchange = PhysicalPlan::Exchange {
        input: Box::new(upper_partial),
        partitioning: Partitioning::Hash(rollup_keys.clone(), num_workers),
    };
    let upper_final = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(upper_exchange),
        group_exprs: rollup_keys,
        aggr_exprs: rollup_aggs,
        mode: HashAggMode::Final,
        default_groups: default_groups.to_vec(),
        default_key_positions: vec![],
        schema: schema.clone(),
    };

    RollupSplit::Split(PhysicalPlan::WithCtes {
        ctes: vec![PhysicalCteDef {
            id: cte_id,
            plan: *partial_level0,
        }],
        body: Box::new(PhysicalPlan::Union {
            inputs: vec![lower_rollup, upper_final],
            schema: schema.clone(),
        }),
    })
}
