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

//! Aggregate and distinct lowering.

mod distinct;
mod rollup;

use std::sync::Arc;

use distinct::UNGROUPED_PAIR_COUNT_MIN_KEYS;
use distinct::analyze_distributed_distinct;
use distinct::contains_sample_priority;
use distinct::is_lightweight_expand_plain_func;
use distinct::pair_distinct_spec;
use distinct::plan_distributed_distinct;
use distinct::plan_pair_distinct;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::GroupingSet;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col_ref;
use goose_ir::next_column_id;
use goose_ir::properties::LogicalProperties;
use rollup::PrunedRollup;
use rollup::RollupContext;
use rollup::RollupSplit;
pub(super) use rollup::RollupWindowHint;
use rollup::try_build_pruned_distributed_rollup;
use rollup::try_split_distributed_rollup;

use super::DistributionReq;
use super::PhysicalCost;
use super::PhysicalPlan;
use super::PhysicalPlanner;
use super::PropKey;
use super::default_key_positions;
use super::eager;
use super::hash_or_single_partitioning;
use super::prop_model;
use super::properties::Required;
use super::search;
use super::search::SearchCtx;
use crate::FastPath;
use crate::config::AggregatePhases;
use crate::error::ExecError;
use crate::operators::hash_agg::AggSpec;
use crate::operators::hash_agg::HashAggMode;

/// Borrowed logical aggregate specification passed through aggregate planning.
#[derive(Clone, Copy)]
pub(super) struct AggNode<'a> {
    pub(super) logical: &'a LogicalPlan,
    pub(super) input: &'a LogicalPlan,
    pub(super) group_exprs: &'a [Expr],
    pub(super) grouping_sets: &'a [GroupingSet],
    pub(super) aggr_exprs: &'a [Expr],
    pub(super) default_groups: &'a [Vec<ScalarValue>],
    pub(super) schema: &'a Schema,
}

impl PhysicalPlanner<'_> {
    fn cost_aggregate_plan(
        &self,
        inp_cost: PhysicalCost,
        agg_exch: u64,
        input_bytes: u64,
        agg_bytes: u64,
        num_workers: usize,
    ) -> PhysicalCost {
        let profile = self.config.cost_profile;
        let broadcast_threshold = self.config.effective_broadcast_threshold_bytes(num_workers);
        let net = if num_workers > 1 && agg_exch > 0 {
            profile.repartition_net(agg_exch, broadcast_threshold, num_workers)
        } else {
            0
        };
        inp_cost.saturating_add(profile.hash_agg_cost(
            net,
            input_bytes,
            agg_bytes,
            self.config.memory_limit_bytes,
        ))
    }

    /// Generate competing physical aggregate candidates (`Single`, `Partial+Final`, `Eager`,
    /// `Rollup`, `DistributedDistinct`) with cumulative [`PhysicalCost`] and structured trace
    /// labels for [`search::PhysicalSearchEngine`].
    pub(super) fn generate_aggregate_candidates(
        &self,
        node: AggNode<'_>,
        engine: &mut search::PhysicalSearchEngine<'_, '_>,
        ctx: SearchCtx<'_>,
        lprops: &LogicalProperties,
    ) -> exn::Result<Vec<search::OperatorCandidate>, ExecError> {
        let cte_map = engine.cte_delivered_map(ctx.cte_env);
        let input_bytes = engine.demanded_size(node.input, ctx.scope).est_bytes;
        let agg_bytes = engine.demanded_size(node.logical, ctx.scope).est_bytes;
        let build_cand = |plan: PhysicalPlan,
                          inp_cost: PhysicalCost,
                          agg_exch: u64,
                          suffix: Option<&str>| {
            let delivered =
                prop_model::derive_delivered(&plan, ctx.workers, &cte_map, Some(lprops));
            let cost =
                self.cost_aggregate_plan(inp_cost, agg_exch, input_bytes, agg_bytes, ctx.workers);
            let (base_label, note) = classify_agg_strategy(&plan);
            let strategy = match suffix {
                Some(s) => format!("{base_label}[{s}]"),
                None => base_label.to_owned(),
            };
            search::OperatorCandidate {
                strategy,
                plan,
                delivered,
                cost,
                note,
            }
        };

        let mut candidates = Vec::with_capacity(2);
        let (primary, p_inp_cost, p_exch) = self.plan_aggregate_costed(node, engine, ctx, None)?;
        candidates.push(build_cand(primary, p_inp_cost, p_exch, None));

        // When a multi-key distributed aggregate received a parent hash preference, also
        // compare its natural (un-constrained) grouping so cumulative PhysicalCost decides
        // whether parent alignment beats keeping a pre-partitioned input.
        if !engine.in_greedy_fallback()
            && ctx.workers > 1
            && !ctx.preferred.is_empty()
            && node.grouping_sets.is_empty()
            && node.default_groups.is_empty()
            && node.group_exprs.len() > 1
        {
            let natural_ctx = SearchCtx {
                preferred: &[],
                ..ctx
            };
            let (natural, n_inp_cost, n_exch) =
                self.plan_aggregate_costed(node, engine, natural_ctx, None)?;
            candidates.push(build_cand(natural, n_inp_cost, n_exch, Some("Natural")));
        }

        Ok(candidates)
    }

    pub(super) fn plan_aggregate_winner(
        &self,
        node: AggNode<'_>,
        engine: &mut search::PhysicalSearchEngine<'_, '_>,
        ctx: SearchCtx<'_>,
        lprops: &LogicalProperties,
    ) -> exn::Result<search::PhysWinner, ExecError> {
        let (plan, cost) = self.plan_aggregate_with_window_prune(node, engine, ctx, None)?;
        let cte_map = engine.cte_delivered_map(ctx.cte_env);
        let delivered = prop_model::derive_delivered(&plan, ctx.workers, &cte_map, Some(lprops));
        Ok(search::PhysWinner {
            plan: Arc::new(plan),
            delivered,
            cost,
        })
    }

    pub(super) fn plan_aggregate_with_window_prune(
        &self,
        node: AggNode<'_>,
        engine: &mut search::PhysicalSearchEngine<'_, '_>,
        ctx: SearchCtx<'_>,
        window_hint: Option<&RollupWindowHint>,
    ) -> exn::Result<(PhysicalPlan, PhysicalCost), ExecError> {
        let (plan, inp_cost, agg_exch) =
            self.plan_aggregate_costed(node, engine, ctx, window_hint)?;
        let input_bytes = engine.demanded_size(node.input, ctx.scope).est_bytes;
        let agg_bytes = engine.demanded_size(node.logical, ctx.scope).est_bytes;
        let cost =
            self.cost_aggregate_plan(inp_cost, agg_exch, input_bytes, agg_bytes, ctx.workers);
        Ok((plan, cost))
    }

    fn plan_aggregate_costed(
        &self,
        node: AggNode<'_>,
        engine: &mut search::PhysicalSearchEngine<'_, '_>,
        ctx: SearchCtx<'_>,
        window_hint: Option<&RollupWindowHint>,
    ) -> exn::Result<(PhysicalPlan, PhysicalCost, u64), ExecError> {
        let AggNode {
            input,
            group_exprs,
            grouping_sets,
            aggr_exprs,
            default_groups,
            schema,
            ..
        } = node;
        let SearchCtx {
            workers: num_workers,
            scope,
            cte_env,
            preferred,
        } = ctx;
        let mut positions = engine.sizer_mut().preferred_positions(
            preferred,
            group_exprs,
            input,
            schema,
            num_workers,
        );
        let child_pref: Vec<Expr> = if num_workers > 1
            && grouping_sets.is_empty()
            && default_groups.is_empty()
            && !group_exprs.is_empty()
        {
            if !positions.is_empty() {
                positions.iter().map(|&i| group_exprs[i].clone()).collect()
            } else {
                group_exprs.to_vec()
            }
        } else {
            Vec::new()
        };
        let agg_benefit = if !child_pref.is_empty() {
            Some(engine.sizer_mut().partial_agg_exchange_bytes(
                input,
                group_exprs,
                aggr_exprs,
                num_workers,
            ))
        } else {
            None
        };
        let input_lprops = engine.memo_properties(input, scope);
        let cte_map = engine.cte_delivered_map(cte_env);
        let inp_w = engine.with_preference_benefit(agg_benefit, |engine| {
            engine.plan_soft_pref_winner(input, scope, cte_env, &child_pref)
        })?;
        let inp_cost = inp_w.cost;
        let mut inp = (*inp_w.plan).clone();
        let rollup_cte_id = engine.alloc_synthetic_cte_id();
        let sizes = engine.sizer_mut();
        let partial_exch_est = if num_workers > 1 {
            sizes.partial_agg_exchange_bytes(input, group_exprs, aggr_exprs, num_workers)
        } else {
            0
        };
        goose_ir::plan::validate_default_groups_with_sets(
            default_groups,
            group_exprs,
            grouping_sets,
            &inp.schema(),
            schema,
        )
        .map_err(ExecError::from)?;
        let logical_group_exprs = group_exprs;
        // Expand evaluates keys in each branch, and hash aggregation shares equal
        // filter masks. Give volatile keys and filters their own input columns.
        let volatile =
            |expr: &Expr| !expr.is_deterministic_scalar() && !contains_sample_priority(expr);
        let volatile_filter = |agg: &Expr| match agg {
            Expr::Aggregate { filter, .. } => filter.as_deref().is_some_and(volatile),
            _ => false,
        };
        let (mut groups, mut aggregates);
        let (group_exprs, aggr_exprs) =
            if group_exprs.iter().any(volatile) || aggr_exprs.iter().any(volatile_filter) {
                groups = group_exprs.to_vec();
                aggregates = aggr_exprs.to_vec();
                let filters = aggregates.iter_mut().filter_map(|agg| match agg {
                    Expr::Aggregate { filter, .. } => filter.as_deref_mut(),
                    _ => None,
                });
                let mut projected = inp.schema();
                let mut exprs: Vec<_> = projected.fields.iter().map(col_ref).collect();
                for expr in groups.iter_mut().chain(filters).filter(|e| volatile(e)) {
                    let field = expr
                        .to_named_field(&projected, format!("__agg_input_{}", exprs.len()))
                        .map_err(ExecError::from)?
                        .with_id(next_column_id());
                    exprs.push(std::mem::replace(expr, col_ref(&field)));
                    projected.fields.push(field);
                }
                inp = PhysicalPlan::Project {
                    input: Box::new(inp),
                    exprs,
                    schema: projected,
                };
                (groups.as_slice(), aggregates.as_slice())
            } else {
                (group_exprs, aggr_exprs)
            };
        let expanded_groups;
        let group_exprs: &[Expr] = if !grouping_sets.is_empty() {
            let (expanded, groups) =
                lower_grouping_sets_to_expand(inp, group_exprs, grouping_sets, aggr_exprs, schema)?;
            inp = expanded;
            expanded_groups = groups;
            &expanded_groups
        } else {
            group_exprs
        };
        let phases = self.config.plan_overrides.aggregate_phases;
        let multi_phase = phases != AggregatePhases::Single;
        if multi_phase
            && grouping_sets.is_empty()
            && default_groups.is_empty()
            && let Some(spec) = pair_distinct_spec(group_exprs, aggr_exprs, &inp.schema(), schema)?
        {
            // The spillable first stage deduplicates (group, argument) pairs.
            // Even a small argument domain can produce many pairs across groups.
            let in_size = sizes.size(input);
            let est_ndv = sizes
                .ndv(input, &spec.ndv_key)
                .map_or(in_size.est_rows, |n| n as f64);
            let pays_off = if group_exprs.is_empty() {
                num_workers == 1 && est_ndv >= UNGROUPED_PAIR_COUNT_MIN_KEYS
            } else {
                let est_groups = goose_ir::stats::cardinality::grouped_rows(
                    group_exprs,
                    in_size.est_rows,
                    |key| sizes.ndv(input, key),
                );
                let est_pairs = (est_groups * est_ndv).min(in_size.est_rows.max(1.0));
                // Single-stage bounded COUNT(DISTINCT) buffers raw input into SetInput
                // while holding per-group hash sets (~16 B/pair at 50% load factor).
                // Decompose grouped COUNT(DISTINCT) only for distributed shuffles or when
                // that combined working set reaches a quarter of the bounded pool, keeping
                // small in-memory runs on single-pass compact sets.
                let est_state_bytes = (est_pairs * 16.0) as u64;
                let est_working_bytes = in_size.est_bytes.saturating_add(est_state_bytes);
                let limit = self.config.memory_limit_bytes.filter(|&n| n < usize::MAX);
                num_workers > 1
                    || limit.is_some_and(|n| in_size.est_bytes >= (n / 2) as u64)
                    || (est_pairs >= UNGROUPED_PAIR_COUNT_MIN_KEYS
                        && (!spec.count_only
                            || limit.is_some_and(|n| est_working_bytes >= (n / 4) as u64)))
            };
            if pays_off && self.config.fast_paths.select(FastPath::AggPairCount) {
                return Ok((
                    plan_pair_distinct(inp, group_exprs, &spec, schema, num_workers, &positions)?,
                    inp_cost,
                    partial_exch_est,
                ));
            }
        }
        let mut already_partitioned = num_workers > 1
            && default_groups.is_empty()
            && !group_exprs.is_empty()
            && !Required::partition(
                hash_or_single_partitioning(group_exprs, &positions, num_workers),
                num_workers,
                true,
            )
            .needs_exchange(&inp);
        if !already_partitioned
            && !positions.is_empty()
            && num_workers > 1
            && default_groups.is_empty()
            && !group_exprs.is_empty()
            && !Required::partition(
                hash_or_single_partitioning(group_exprs, &[], num_workers),
                num_workers,
                true,
            )
            .needs_exchange(&inp)
        {
            // Input is already co-located on the full group keys: retaining single-phase
            // aggregation avoids turning a zero-exchange Single agg into Partial -> Exchange ->
            // Final.
            positions.clear();
            already_partitioned = true;
        }
        // Leverage PlanMemo LogicalProperties (equivalences + functional dependencies) to detect
        // co-location when raw column names/slots differ (e.g. `a = b` or `order_id -> cust_id`).
        if !already_partitioned
            && num_workers > 1
            && grouping_sets.is_empty()
            && default_groups.is_empty()
            && !group_exprs.is_empty()
        {
            let inp_schema = inp.schema();
            let group_keys: Vec<PropKey> = group_exprs
                .iter()
                .map(|e| PropKey::from_expr(e, &inp_schema))
                .collect();
            let req_dist = DistributionReq::HashSubset {
                keys: group_keys,
                workers: num_workers,
            };
            let inp_del =
                prop_model::derive_delivered(&inp, num_workers, &cte_map, Some(&input_lprops));
            if inp_del
                .dist
                .satisfies(&req_dist, num_workers, &inp_schema, Some(&input_lprops))
            {
                positions.clear();
                already_partitioned = true;
            }
        }
        if multi_phase
            && grouping_sets.is_empty()
            && default_groups.is_empty()
            && !already_partitioned
            && let Some(spec) =
                analyze_distributed_distinct(group_exprs, aggr_exprs, &inp.schema(), schema)?
        {
            // Expand emits one copy of every input row per DISTINCT argument, plus one for
            // the plain aggregates.
            let copies = spec.distinct_exprs.len() + usize::from(!spec.non_distinct.is_empty());
            // Heavy sketch/collection plain aggregates (such as HLL or T-Digest) stay on the
            // single-stage path because Stage 2 groups by `(group_keys, gid, distinct_val)` and
            // would multiply per-group sketch state by distinct-value cardinality.
            let lightweight = spec
                .non_distinct
                .iter()
                .all(|plain| is_lightweight_expand_plain_func(plain.func));
            let use_expand_distinct = if !lightweight {
                false
            } else if copies == 1 {
                // Without extra copies, local deduplication only shrinks the exchange.
                num_workers > 1
            } else {
                // The single-stage alternative keeps unspillable per-group hash sets. Expand
                // decomposition runs in parallel with spillable hash deduplication, which
                // pays for its row copies on high-cardinality or memory-bounded inputs. An
                // unknown NDV counts as one key per row.
                let input_size = sizes.size(input);
                let rows = input_size.est_rows;
                let max_distinct_ndv = spec
                    .distinct_exprs
                    .iter()
                    .map(|expr| sizes.ndv(input, expr).map_or(rows, |n| n as f64))
                    .fold(0.0_f64, f64::max);
                let high_card = max_distinct_ndv >= UNGROUPED_PAIR_COUNT_MIN_KEYS;
                let tight_mem = self.config.memory_limit_bytes.is_some_and(|limit| {
                    input_size
                        .est_bytes
                        .saturating_mul(spec.distinct_exprs.len() as u64)
                        >= (limit / 2) as u64
                });
                // Across workers the single stage also moves every input row. That stays
                // cheaper than copying the rows only while the input is small enough to
                // broadcast and every DISTINCT argument has a known NDV whose `(group, distinct)`
                // pair count stays below the high-card threshold.
                let costly_exchange = num_workers > 1 && {
                    let groups =
                        goose_ir::stats::cardinality::grouped_rows(group_exprs, rows, |key| {
                            sizes.ndv(input, key)
                        });
                    let pairs: Option<f64> =
                        spec.distinct_exprs.iter().try_fold(0.0_f64, |acc, expr| {
                            let ndv = sizes.ndv(input, expr)? as f64;
                            Some(acc + (groups * ndv).min(rows))
                        });
                    input_size.est_bytes
                        > self.config.effective_broadcast_threshold_bytes(num_workers)
                        || pairs.is_none_or(|p| p >= UNGROUPED_PAIR_COUNT_MIN_KEYS)
                };
                high_card || tight_mem || costly_exchange
            };
            if use_expand_distinct
                && self
                    .config
                    .fast_paths
                    .select(FastPath::AggDistributedDistinct)
            {
                return Ok((
                    plan_distributed_distinct(
                        inp,
                        group_exprs,
                        spec,
                        schema,
                        num_workers,
                        &positions,
                    )?,
                    inp_cost,
                    partial_exch_est,
                ));
            }
        }
        let requires_single_phase = aggr_exprs.iter().any(|expression| {
            matches!(expression, Expr::Aggregate { func, distinct, .. }
                if *distinct || func.is_holistic())
        });
        let eager = if multi_phase {
            self.config.fast_paths.try_attempt(FastPath::AggEager, || {
                eager::plan(
                    &inp,
                    group_exprs,
                    aggr_exprs,
                    schema,
                    num_workers,
                    self.catalog,
                    self.stats,
                )
            })?
        } else {
            None
        };
        let single_phase = requires_single_phase
            || match phases {
                AggregatePhases::CostBased => num_workers == 1 || already_partitioned,
                AggregatePhases::Single => true,
                AggregatePhases::Split => false,
            };
        let (input, mode) = if let Some(eager) = eager {
            if num_workers > 1 && matches!(eager.1, HashAggMode::Final) {
                let mut stream = eager.0;
                let rollup_ctx = RollupContext {
                    logical_input: input,
                    logical_groups: logical_group_exprs,
                    default_groups,
                    schema,
                    num_workers,
                };
                if let Some(hint) = window_hint {
                    match try_build_pruned_distributed_rollup(stream, rollup_ctx, sizes, hint) {
                        PrunedRollup::Pruned {
                            plan,
                            stage6_positions,
                        } => {
                            if let Some(win_pos) = stage6_positions {
                                positions = win_pos;
                            }
                            (plan, HashAggMode::Final)
                        }
                        PrunedRollup::Unchanged(original) => {
                            stream = original;
                            match try_split_distributed_rollup(
                                stream,
                                rollup_ctx,
                                rollup_cte_id,
                                sizes,
                            ) {
                                RollupSplit::Split(split_plan) => {
                                    return Ok((split_plan, inp_cost, partial_exch_est));
                                }
                                RollupSplit::Unchanged(original) => (original, eager.1),
                            }
                        }
                    }
                } else {
                    match try_split_distributed_rollup(stream, rollup_ctx, rollup_cte_id, sizes) {
                        RollupSplit::Split(split_plan) => {
                            return Ok((split_plan, inp_cost, partial_exch_est));
                        }
                        RollupSplit::Unchanged(original) => (original, eager.1),
                    }
                }
            } else {
                eager
            }
        } else if single_phase {
            (inp, HashAggMode::Single)
        } else {
            let (partial, _) = partial(inp, group_exprs.to_vec(), aggr_exprs, None)?;
            (partial, HashAggMode::Final)
        };
        let keys = if matches!(mode, HashAggMode::Single) {
            group_exprs.to_vec()
        } else {
            input.schema().fields[..group_exprs.len()]
                .iter()
                .map(col_ref)
                .collect()
        };
        let added_exchange =
            num_workers > 1 && !(already_partitioned && matches!(mode, HashAggMode::Single));
        let input = if added_exchange {
            let partitioning = hash_or_single_partitioning(&keys, &positions, num_workers);
            Required::partition(partitioning, num_workers, default_groups.is_empty()).enforce(input)
        } else {
            input
        };
        let exch_bytes = if added_exchange && matches!(input, PhysicalPlan::Exchange { .. }) {
            partial_exch_est
        } else {
            0
        };
        Ok((
            PhysicalPlan::HashAgg {
                input: Box::new(input),
                group_exprs: keys,
                aggr_exprs: aggr_exprs.to_vec(),
                default_groups: default_groups.to_vec(),
                default_key_positions: default_key_positions(default_groups, &positions),
                mode,
                schema: schema.clone(),
            },
            inp_cost,
            exch_bytes,
        ))
    }
}

/// Lower a logical aggregate's `grouping_sets` into a physical [`PhysicalPlan::Expand`]
/// stage plus the `K + 1` expanded key expressions (original key aliases followed by the
/// grouping-set-id column).
fn lower_grouping_sets_to_expand(
    child: PhysicalPlan,
    group_exprs: &[Expr],
    grouping_sets: &[goose_ir::GroupingSet],
    aggr_exprs: &[Expr],
    agg_schema: &Schema,
) -> exn::Result<(PhysicalPlan, Vec<Expr>), ExecError> {
    let child_schema = child.schema();
    let mut agg_refs = std::collections::HashSet::new();
    let mut has_unbound = false;
    for agg in aggr_exprs {
        agg.any_expr(&mut |e| {
            if let Expr::Column { id, .. } = e {
                if id.is_bound() {
                    agg_refs.insert(*id);
                } else {
                    has_unbound = true;
                }
            }
            false
        });
    }
    let passthrough_fields: Vec<&Field> = if has_unbound {
        child_schema.fields.iter().collect()
    } else {
        child_schema
            .fields
            .iter()
            .filter(|f| agg_refs.contains(&f.column_id()))
            .collect()
    };
    let passthrough: Vec<Expr> = passthrough_fields.iter().map(|f| col_ref(f)).collect();
    let nulls: Vec<ScalarValue> = group_exprs
        .iter()
        .map(|e| {
            Ok(ScalarValue::Null(
                e.data_type(&child_schema).map_err(ExecError::from)?,
            ))
        })
        .collect::<exn::Result<Vec<_>, ExecError>>()?;
    let mut projections = Vec::with_capacity(grouping_sets.len());
    for set in grouping_sets {
        let mut projection = Vec::with_capacity(group_exprs.len() + 1 + passthrough.len());
        for (i, expr) in group_exprs.iter().enumerate() {
            if set.keys.contains(&i) {
                projection.push(expr.clone());
            } else {
                projection.push(Expr::Literal(nulls[i].clone()));
            }
        }
        projection.push(Expr::Literal(ScalarValue::Int64(set.id)));
        projection.extend(passthrough.iter().cloned());
        projections.push(projection);
    }
    let used_names: std::collections::HashSet<&str> =
        passthrough_fields.iter().map(|f| f.name.as_str()).collect();
    let mut key_names = Vec::with_capacity(group_exprs.len() + 1);
    let mut key_ids = Vec::with_capacity(group_exprs.len() + 1);
    for i in 0..group_exprs.len() {
        let mut name = format!("__expand_key_{i}");
        while used_names.contains(name.as_str()) {
            name.push('_');
        }
        key_names.push(name);
        key_ids.push(goose_ir::next_column_id());
    }
    let mut set_id_name = agg_schema.field(group_exprs.len()).name.clone();
    while used_names.contains(set_id_name.as_str()) || key_names.contains(&set_id_name) {
        set_id_name.push('_');
    }
    key_names.push(set_id_name);
    key_ids.push(goose_ir::next_column_id());

    let names: Vec<String> = key_names
        .iter()
        .cloned()
        .chain(passthrough_fields.iter().map(|f| f.name.clone()))
        .collect();
    let mut expand_schema = goose_ir::plan::expand_schema(&child_schema, &projections, &names)
        .map_err(ExecError::from)?;
    for (idx, field) in expand_schema.fields.iter_mut().enumerate() {
        if let Some(&cid) = key_ids.get(idx) {
            field.id = cid;
        } else if let Some(pf) = passthrough_fields.get(idx - key_ids.len()) {
            field.id = pf.id;
            field.qualifier = pf.qualifier.clone();
        }
    }
    let expanded_group_exprs: Vec<Expr> = (0..=group_exprs.len())
        .map(|i| col_ref(expand_schema.field(i)))
        .collect();
    let expanded = PhysicalPlan::Expand {
        input: Box::new(child),
        projections,
        schema: expand_schema,
    };
    Ok((expanded, expanded_group_exprs))
}

pub(crate) fn partial(
    input: PhysicalPlan,
    keys: Vec<Expr>,
    args: &[Expr],
    reserved: Option<&Schema>,
) -> exn::Result<(PhysicalPlan, Vec<Field>), ExecError> {
    let schema = input.schema();
    let mut fields = keys
        .iter()
        .map(|e| {
            let mut f = e.to_field(&schema)?;
            if !f.column_id().is_bound() {
                f = f.with_id(next_column_id());
            }
            Ok::<_, goose_ir::IrError>(f)
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(ExecError::from)?;
    let mut states = vec![];
    let mut suffix = 0;
    for (i, expr) in args.iter().enumerate() {
        for mut f in AggSpec::from_expr(expr, &schema)?.partial_fields(i) {
            if let Some(reserved) = reserved {
                loop {
                    f.name = format!("__partial_state_{suffix}");
                    suffix += 1;
                    if reserved.index_of(&f.name).is_none()
                        && !fields.iter().any(|k| k.name == f.name)
                    {
                        break;
                    }
                }
                f = f.with_id(next_column_id());
            }
            states.push(f);
        }
    }
    fields.extend_from_slice(&states);
    Ok((
        PhysicalPlan::HashAgg {
            input: Box::new(input),
            group_exprs: keys,
            aggr_exprs: args.to_vec(),
            mode: if reserved.is_some() && args.is_empty() {
                HashAggMode::Single
            } else {
                HashAggMode::Partial
            },
            default_groups: vec![],
            default_key_positions: vec![],
            schema: Schema::new(fields),
        },
        states,
    ))
}

fn classify_agg_strategy(plan: &PhysicalPlan) -> (&'static str, Option<String>) {
    match plan {
        PhysicalPlan::WithCtes { .. } => ("HashAgg(RollupSplit)", None),
        PhysicalPlan::HashAgg {
            mode: HashAggMode::Single,
            ..
        } => ("HashAgg(Single)", None),
        PhysicalPlan::HashAgg {
            mode: HashAggMode::Rollup,
            ..
        } => ("HashAgg(Rollup)", None),
        PhysicalPlan::HashAgg {
            mode: HashAggMode::Final,
            input,
            ..
        } => {
            let mut inner = input.as_ref();
            if let PhysicalPlan::Exchange { input: below, .. } = inner {
                inner = below.as_ref();
            }
            match inner {
                PhysicalPlan::Project {
                    input: maybe_join, ..
                } if matches!(maybe_join.as_ref(), PhysicalPlan::HashJoin { .. }) => (
                    "HashAgg(Eager)",
                    Some("eager partial aggregation pushed below Join".to_owned()),
                ),
                PhysicalPlan::HashAgg {
                    mode: HashAggMode::RollupPartial(_) | HashAggMode::RollupPrunedPartial(_),
                    ..
                } => (
                    "HashAgg(EagerRollup)",
                    Some("eager partial rollup aggregation".to_owned()),
                ),
                PhysicalPlan::HashAgg {
                    mode: HashAggMode::Partial,
                    ..
                } => ("HashAgg(Partial+Final)", None),
                _ => ("HashAgg(Final)", None),
            }
        }
        _ => ("HashAgg(MultiStage)", None),
    }
}
