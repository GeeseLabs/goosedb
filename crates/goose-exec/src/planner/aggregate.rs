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

use goose_ir::AggFunc;

use super::*;
use crate::FastPath;
use crate::config::AggregatePhases;

pub(super) struct RollupWindowHint {
    pub(super) local_win: goose_ir::WindowExpr,
    pub(super) limit: usize,
}

impl PhysicalPlanner<'_> {
    /// Generate competing physical aggregate candidates (`Single`, `Partial+Final`, `Eager`,
    /// `Rollup`, `DistributedDistinct`) with cumulative [`PhysicalCost`] and structured trace
    /// labels for [`search::PhysicalSearchEngine`].
    #[expect(
        clippy::too_many_arguments,
        reason = "Mirrors LogicalPlan::Aggregate fields alongside search engine, scope, CTE env, preferences, and logical properties"
    )]
    pub(super) fn generate_aggregate_candidates(
        &self,
        logical: &LogicalPlan,
        input: &LogicalPlan,
        group_exprs: &[Expr],
        grouping_sets: &[goose_ir::GroupingSet],
        aggr_exprs: &[Expr],
        default_groups: &[Vec<ScalarValue>],
        schema: &Schema,
        num_workers: usize,
        engine: &mut search::PhysicalSearchEngine<'_, '_>,
        scope: goose_ir::memo::ScopeId,
        cte_env: search::CteEnvId,
        preferred: &[Expr],
        lprops: &goose_ir::properties::LogicalProperties,
    ) -> exn::Result<Vec<search::OperatorCandidate>, ExecError> {
        let cte_map = engine.cte_delivered_map(cte_env);
        let input_est = engine.demanded_size(input, scope);
        let agg_est = engine.demanded_size(logical, scope);
        let profile = self.config.cost_profile;
        let mem_limit = self.config.memory_limit_bytes;
        let broadcast_threshold = self.config.effective_broadcast_threshold_bytes(num_workers);
        let build_cand =
            |plan: PhysicalPlan, inp_cost: PhysicalCost, agg_exch: u64, suffix: Option<&str>| {
                let delivered =
                    prop_model::derive_delivered(&plan, num_workers, &cte_map, Some(lprops));
                let net = if num_workers > 1 && agg_exch > 0 {
                    profile.repartition_net(agg_exch, broadcast_threshold, num_workers)
                } else {
                    0
                };
                let cost = inp_cost.saturating_add(profile.hash_agg_cost(
                    net,
                    input_est.est_bytes,
                    agg_est.est_bytes,
                    mem_limit,
                ));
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
        let (primary, p_inp_cost, p_exch) = self.plan_aggregate_costed(
            input,
            group_exprs,
            grouping_sets,
            aggr_exprs,
            default_groups,
            schema,
            num_workers,
            engine,
            scope,
            cte_env,
            preferred,
            None,
        )?;
        candidates.push(build_cand(primary, p_inp_cost, p_exch, None));

        // When a multi-key distributed aggregate received a parent hash preference, also
        // compare its natural (un-constrained) grouping so cumulative PhysicalCost decides
        // whether parent alignment beats keeping a pre-partitioned input.
        if !engine.in_greedy_fallback()
            && num_workers > 1
            && !preferred.is_empty()
            && grouping_sets.is_empty()
            && default_groups.is_empty()
            && group_exprs.len() > 1
        {
            let (natural, n_inp_cost, n_exch) = self.plan_aggregate_costed(
                input,
                group_exprs,
                grouping_sets,
                aggr_exprs,
                default_groups,
                schema,
                num_workers,
                engine,
                scope,
                cte_env,
                &[],
                None,
            )?;
            candidates.push(build_cand(natural, n_inp_cost, n_exch, Some("Natural")));
        }

        Ok(candidates)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Mirrors LogicalPlan::Aggregate fields alongside search engine and logical properties"
    )]
    pub(super) fn plan_aggregate_winner(
        &self,
        logical: &LogicalPlan,
        input: &LogicalPlan,
        group_exprs: &[Expr],
        grouping_sets: &[goose_ir::GroupingSet],
        aggr_exprs: &[Expr],
        default_groups: &[Vec<ScalarValue>],
        schema: &Schema,
        num_workers: usize,
        engine: &mut search::PhysicalSearchEngine<'_, '_>,
        scope: goose_ir::memo::ScopeId,
        cte_env: search::CteEnvId,
        preferred: &[Expr],
        lprops: &goose_ir::properties::LogicalProperties,
    ) -> exn::Result<search::PhysWinner, ExecError> {
        let (plan, inp_cost, agg_exch) = self.plan_aggregate_costed(
            input,
            group_exprs,
            grouping_sets,
            aggr_exprs,
            default_groups,
            schema,
            num_workers,
            engine,
            scope,
            cte_env,
            preferred,
            None,
        )?;
        let cte_map = engine.cte_delivered_map(cte_env);
        let delivered = prop_model::derive_delivered(&plan, num_workers, &cte_map, Some(lprops));
        let input_est = engine.demanded_size(input, scope);
        let agg_est = engine.demanded_size(logical, scope);
        let profile = self.config.cost_profile;
        let broadcast_threshold = self.config.effective_broadcast_threshold_bytes(num_workers);
        let net = if num_workers > 1 && agg_exch > 0 {
            profile.repartition_net(agg_exch, broadcast_threshold, num_workers)
        } else {
            0
        };
        let cost = inp_cost.saturating_add(profile.hash_agg_cost(
            net,
            input_est.est_bytes,
            agg_est.est_bytes,
            self.config.memory_limit_bytes,
        ));
        Ok(search::PhysWinner {
            plan: Arc::new(plan),
            delivered,
            cost,
        })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Mirrors LogicalPlan::Aggregate fields alongside planner state and optional window rank-prune hint"
    )]
    pub(super) fn plan_aggregate_with_window_prune(
        &self,
        logical: &LogicalPlan,
        input: &LogicalPlan,
        group_exprs: &[Expr],
        grouping_sets: &[goose_ir::GroupingSet],
        aggr_exprs: &[Expr],
        default_groups: &[Vec<ScalarValue>],
        schema: &Schema,
        num_workers: usize,
        engine: &mut search::PhysicalSearchEngine<'_, '_>,
        scope: goose_ir::memo::ScopeId,
        cte_env: search::CteEnvId,
        preferred: &[Expr],
        window_hint: Option<&RollupWindowHint>,
    ) -> exn::Result<(PhysicalPlan, PhysicalCost), ExecError> {
        let (plan, inp_cost, agg_exch) = self.plan_aggregate_costed(
            input,
            group_exprs,
            grouping_sets,
            aggr_exprs,
            default_groups,
            schema,
            num_workers,
            engine,
            scope,
            cte_env,
            preferred,
            window_hint,
        )?;
        let input_est = engine.demanded_size(input, scope);
        let agg_est = engine.demanded_size(logical, scope);
        let profile = self.config.cost_profile;
        let broadcast_threshold = self.config.effective_broadcast_threshold_bytes(num_workers);
        let net = if num_workers > 1 && agg_exch > 0 {
            profile.repartition_net(agg_exch, broadcast_threshold, num_workers)
        } else {
            0
        };
        let cost = inp_cost.saturating_add(profile.hash_agg_cost(
            net,
            input_est.est_bytes,
            agg_est.est_bytes,
            self.config.memory_limit_bytes,
        ));
        Ok((plan, cost))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Mirrors LogicalPlan::Aggregate fields alongside planner state and optional window rank-prune hint"
    )]
    fn plan_aggregate_costed(
        &self,
        input: &LogicalPlan,
        group_exprs: &[Expr],
        grouping_sets: &[goose_ir::GroupingSet],
        aggr_exprs: &[Expr],
        default_groups: &[Vec<ScalarValue>],
        schema: &Schema,
        num_workers: usize,
        engine: &mut search::PhysicalSearchEngine<'_, '_>,
        scope: goose_ir::memo::ScopeId,
        cte_env: search::CteEnvId,
        preferred: &[Expr],
        window_hint: Option<&RollupWindowHint>,
    ) -> exn::Result<(PhysicalPlan, PhysicalCost, u64), ExecError> {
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
            // COUNT(DISTINCT) uses compact native per-group sets locally, so
            // grouped pair materialization pays off there when it reduces
            // network rows or the working set needs spillable deduplication.
            // Other distinct aggregates box values per group, and ungrouped
            // distinct sets merge on a single thread, so high-cardinality keys
            // are deduplicated by the parallel, spillable hash aggregate first.
            let est_ndv = sizes
                .ndv(input, &spec.ndv_key)
                .map_or(sizes.size(input).est_rows, |n| n as f64);
            let pays_off = if group_exprs.is_empty() {
                num_workers == 1 && est_ndv >= UNGROUPED_PAIR_COUNT_MIN_KEYS
            } else {
                num_workers > 1
                    || self
                        .config
                        .memory_limit_bytes
                        .is_some_and(|limit| sizes.size(input).est_bytes >= (limit / 2) as u64)
                    || (!spec.count_only && est_ndv >= UNGROUPED_PAIR_COUNT_MIN_KEYS)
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
            let use_expand_distinct = if num_workers > 1 {
                true
            } else if (spec.distinct_exprs.len() >= 2 || !spec.non_distinct.is_empty())
                && spec
                    .non_distinct
                    .iter()
                    .all(|plain| is_lightweight_expand_plain_func(plain.func))
            {
                // Single-node multi-distinct / mixed-distinct aggregates otherwise fall back
                // to unspillable single-stage per-group hash sets. Expand decomposition lets
                // them run in parallel with spillable hash deduplication on high-cardinality
                // or memory-bounded inputs. Heavy sketch/collection plain aggregates (such as
                // HLL or T-Digest) stay on the single-stage path because Stage 2 groups by
                // `(group_keys, gid, distinct_val)` and would multiply per-group sketch state
                // by distinct-value cardinality.
                let input_size = sizes.size(input);
                let max_distinct_ndv = spec
                    .distinct_exprs
                    .iter()
                    .map(|e| {
                        sizes
                            .ndv(input, e)
                            .map_or(input_size.est_rows, |n| n as f64)
                    })
                    .fold(0.0_f64, f64::max);
                let high_card = max_distinct_ndv >= UNGROUPED_PAIR_COUNT_MIN_KEYS
                    || input_size.est_rows >= UNGROUPED_PAIR_COUNT_MIN_KEYS;
                let tight_mem = self.config.memory_limit_bytes.is_some_and(|limit| {
                    input_size
                        .est_bytes
                        .saturating_mul(spec.distinct_exprs.len() as u64)
                        >= (limit / 2) as u64
                });
                high_card || tight_mem
            } else {
                false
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
                if let Some(hint) = window_hint {
                    match try_build_pruned_distributed_rollup(
                        stream,
                        input,
                        logical_group_exprs,
                        default_groups,
                        schema,
                        num_workers,
                        sizes,
                        hint,
                    ) {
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
                                input,
                                logical_group_exprs,
                                default_groups,
                                schema,
                                num_workers,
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
                    match try_split_distributed_rollup(
                        stream,
                        input,
                        logical_group_exprs,
                        default_groups,
                        schema,
                        num_workers,
                        rollup_cte_id,
                        sizes,
                    ) {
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
            field.id = Some(cid);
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

/// Estimated distinct keys from which an ungrouped (or non-`COUNT` grouped)
/// single-key distinct aggregate is planned as a grouping on the key followed
/// by a plain aggregate. Below it, per-driver distinct sets merge faster than
/// a second aggregation pass.
const UNGROUPED_PAIR_COUNT_MIN_KEYS: f64 = 65_536.0;

struct PairDistinctSpec {
    /// Expression deduplicated per outer group (`arg`, or `CASE WHEN pred THEN arg ELSE NULL END`
    /// when every aggregate shares the same `FILTER` predicate).
    key: Expr,
    /// Unfiltered argument expression used for NDV estimation; filtering never increases NDV.
    ndv_key: Expr,
    /// Decomposable aggregate functions and output types evaluated after deduplication.
    aggs: Vec<(AggFunc, DataType)>,
    /// True when every aggregate is `COUNT(DISTINCT ...)`, which has a compact native local set.
    count_only: bool,
}

// The inner grouping retains the NULL pair, so a group containing only NULL
// still reaches the outer aggregates with the correct result (0 for COUNT,
// NULL for SUM/AVG/STDDEV/etc.).
fn pair_distinct_spec(
    groups: &[Expr],
    aggregates: &[Expr],
    input_schema: &Schema,
    output_schema: &Schema,
) -> exn::Result<Option<PairDistinctSpec>, ExecError> {
    if aggregates.is_empty()
        || output_schema.len() != groups.len() + aggregates.len()
        || groups.iter().any(contains_sample_priority)
    {
        return Ok(None);
    }
    let mut shared_key: Option<Expr> = None;
    let mut ndv_key: Option<Expr> = None;
    let mut aggs = Vec::with_capacity(aggregates.len());
    let mut count_only = true;
    for (i, agg) in aggregates.iter().enumerate() {
        let Expr::Aggregate {
            func,
            args,
            distinct: true,
            filter,
            order_by,
            ..
        } = agg
        else {
            return Ok(None);
        };
        if !order_by.is_empty()
            || !is_decomposable_distinct_func(*func)
            || args.len() != 1
            || contains_sample_priority(&args[0])
            || filter.as_deref().is_some_and(contains_sample_priority)
        {
            return Ok(None);
        }
        if !args[0].any_expr(&mut |e| matches!(e, Expr::Column { .. })) {
            return Ok(None);
        }
        let dt = args[0].data_type(input_schema).map_err(ExecError::from)?;
        if dt == DataType::Null {
            return Ok(None);
        }
        // Every decomposable distinct aggregate ignores NULL inputs, so a row
        // rejected by FILTER contributes the same as NULL. CASE evaluates the
        // argument only on rows whose filter holds.
        let key_expr = match filter {
            Some(pred) => Expr::Case {
                operand: None,
                when_then: vec![(pred.as_ref().clone(), args[0].clone())],
                else_expr: Some(Box::new(Expr::Literal(ScalarValue::Null(dt.clone())))),
                data_type: dt,
            },
            None => args[0].clone(),
        };
        match &shared_key {
            Some(existing) if existing != &key_expr || !key_expr.is_deterministic_scalar() => {
                return Ok(None);
            }
            Some(_) => {}
            None => {
                shared_key = Some(key_expr);
                ndv_key = Some(args[0].clone());
            }
        }
        count_only &= *func == AggFunc::Count;
        let out_dt = output_schema.fields[groups.len() + i].data_type.clone();
        aggs.push((*func, out_dt));
    }
    let Some(key) = shared_key else {
        return Ok(None);
    };
    let Some(ndv_key) = ndv_key else {
        return Ok(None);
    };
    Ok(Some(PairDistinctSpec {
        key,
        ndv_key,
        aggs,
        count_only,
    }))
}

fn plan_pair_distinct(
    input: PhysicalPlan,
    groups: &[Expr],
    spec: &PairDistinctSpec,
    output: &Schema,
    workers: usize,
    positions: &[usize],
) -> exn::Result<PhysicalPlan, ExecError> {
    let keys: Vec<_> = groups
        .iter()
        .chain(std::iter::once(&spec.key))
        .cloned()
        .collect();
    let input_schema = input.schema();
    let fields = keys
        .iter()
        .enumerate()
        .map(|(i, e)| {
            e.to_field(&input_schema).map(|f| {
                f.with_name(format!("__pair_key_{i}"))
                    .with_id(next_column_id())
            })
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(ExecError::from)?;
    let pair_schema = Schema::new(fields);
    let bound: Vec<_> = pair_schema.fields.iter().map(col_ref).collect();
    let aggregate = |input, keys| PhysicalPlan::HashAgg {
        input: Box::new(input),
        group_exprs: keys,
        aggr_exprs: vec![],
        default_groups: vec![],
        default_key_positions: vec![],
        mode: HashAggMode::Single,
        schema: pair_schema.clone(),
    };
    let mut pairs = aggregate(input, keys);
    if workers > 1 {
        // Partition by the outer groups. Both the final pair deduplication
        // and the subsequent aggregation can then finish on the same worker.
        let dist = hash_or_single_partitioning(&bound[..groups.len()], positions, workers);
        let requirement = Required::partition(dist, workers, true);
        if requirement.needs_exchange(&pairs) {
            pairs = aggregate(requirement.enforce(pairs), bound.clone());
        }
    }
    let key_col = bound[groups.len()].clone();
    let aggr_exprs = spec
        .aggs
        .iter()
        .map(|(func, data_type)| Expr::Aggregate {
            func: *func,
            args: vec![key_col.clone()],
            distinct: false,
            ignore_nulls: false,
            limit: None,
            filter: None,
            order_by: vec![],
            data_type: data_type.clone(),
        })
        .collect();
    Ok(PhysicalPlan::HashAgg {
        input: Box::new(pairs),
        group_exprs: bound[..groups.len()].to_vec(),
        aggr_exprs,
        default_groups: vec![],
        default_key_positions: vec![],
        mode: HashAggMode::Single,
        schema: output.clone(),
    })
}

fn contains_sample_priority(expr: &Expr) -> bool {
    expr.any_expr(&mut |node| {
        matches!(
            node,
            Expr::ScalarFunction {
                func: goose_ir::ScalarFunc::SamplePriority,
                ..
            }
        )
    })
}

fn is_decomposable_distinct_func(func: AggFunc) -> bool {
    matches!(
        func,
        AggFunc::Count
            | AggFunc::Sum
            | AggFunc::Avg
            | AggFunc::Min
            | AggFunc::Max
            | AggFunc::StddevSamp
            | AggFunc::StddevSampCentered
            | AggFunc::StddevPop
            | AggFunc::VarSamp
            | AggFunc::VarPop
            | AggFunc::BoolAnd
            | AggFunc::BoolOr
    )
}

fn is_lightweight_expand_plain_func(func: AggFunc) -> bool {
    matches!(
        func,
        AggFunc::Count
            | AggFunc::Sum
            | AggFunc::Avg
            | AggFunc::Min
            | AggFunc::Max
            | AggFunc::StddevSamp
            | AggFunc::StddevSampCentered
            | AggFunc::StddevPop
            | AggFunc::VarSamp
            | AggFunc::VarPop
            | AggFunc::BoolAnd
            | AggFunc::BoolOr
            | AggFunc::BitAndAgg
            | AggFunc::BitOrAgg
            | AggFunc::BitXorAgg
            | AggFunc::AnyValue
    )
}

enum DistinctAggItem {
    Distinct {
        d_idx: usize,
        func: AggFunc,
        data_type: DataType,
    },
    NonDistinct {
        plain_idx: usize,
        func: AggFunc,
        data_type: DataType,
    },
}

struct NonDistinctAggSpec {
    func: AggFunc,
    args: Vec<PlainAggArg>,
    ignore_nulls: bool,
    limit: Option<u64>,
    filter_idx: Option<usize>,
    data_type: DataType,
}

enum PlainAggArg {
    Column(usize),
    Literal(ScalarValue),
}

struct DistributedDistinctSpec {
    /// Unique distinct argument expressions (`0..m`).
    distinct_exprs: Vec<Expr>,
    /// Distinct value slot types (deduplicated by exact `DataType`).
    distinct_slot_types: Vec<DataType>,
    /// Slot index in `distinct_slot_types` for each distinct expression.
    distinct_slot_of: Vec<usize>,
    /// Unique argument expressions referenced by non-distinct aggregates.
    plain_arg_exprs: Vec<(Expr, DataType)>,
    /// Unique filter expressions referenced by non-distinct aggregates.
    plain_filter_exprs: Vec<Expr>,
    /// Non-distinct aggregates computed on branch `m`.
    non_distinct: Vec<NonDistinctAggSpec>,
    /// Per-output-aggregate dispatch matching `aggr_exprs` order.
    items: Vec<DistinctAggItem>,
}

/// Analyze whether a distributed aggregate containing at least one `DISTINCT`
/// aggregate (optionally mixed with multiple distinct expressions and/or
/// non-distinct decomposable aggregates) can be lowered to a three-stage
/// distributed plan (`Expand + Filter + HashAgg(Partial)` -> `HashAgg(Final)`
/// -> `HashAgg(Partial) -> HashAgg(Final)`) instead of gathering raw rows via
/// `ShuffleExchangeExec: Single`.
fn analyze_distributed_distinct(
    group_exprs: &[Expr],
    aggr_exprs: &[Expr],
    input_schema: &Schema,
    output_schema: &Schema,
) -> exn::Result<Option<DistributedDistinctSpec>, ExecError> {
    if aggr_exprs.is_empty()
        || output_schema.len() != group_exprs.len() + aggr_exprs.len()
        || group_exprs.iter().any(contains_sample_priority)
    {
        return Ok(None);
    }

    let mut distinct_exprs: Vec<Expr> = Vec::new();
    let mut distinct_slot_types: Vec<DataType> = Vec::new();
    let mut distinct_slot_of: Vec<usize> = Vec::new();
    let mut plain_arg_exprs: Vec<(Expr, DataType)> = Vec::new();
    let mut plain_filter_exprs: Vec<Expr> = Vec::new();
    let mut non_distinct: Vec<NonDistinctAggSpec> = Vec::new();
    let mut items: Vec<DistinctAggItem> = Vec::with_capacity(aggr_exprs.len());

    for (i, inner) in aggr_exprs.iter().enumerate() {
        let Expr::Aggregate {
            func,
            args,
            distinct,
            ignore_nulls,
            limit,
            filter,
            order_by,
            ..
        } = inner
        else {
            return Ok(None);
        };
        if !order_by.is_empty() || func.is_holistic() {
            return Ok(None);
        }
        let out_dt = output_schema.fields[group_exprs.len() + i]
            .data_type
            .clone();
        if *distinct {
            if args.len() != 1
                || !is_decomposable_distinct_func(*func)
                || contains_sample_priority(&args[0])
                || filter.as_deref().is_some_and(contains_sample_priority)
            {
                return Ok(None);
            }
            let dt = args[0].data_type(input_schema).map_err(ExecError::from)?;
            if dt == DataType::Null {
                return Ok(None);
            }
            // Every decomposable distinct aggregate ignores NULL inputs, so a row the
            // filter rejects contributes exactly what a NULL argument does. CASE
            // evaluates the argument only on rows whose predicate is true.
            let d_expr = match filter {
                Some(pred) => Expr::Case {
                    operand: None,
                    when_then: vec![(pred.as_ref().clone(), args[0].clone())],
                    else_expr: Some(Box::new(Expr::Literal(ScalarValue::Null(dt.clone())))),
                    data_type: dt.clone(),
                },
                None => args[0].clone(),
            };
            let d_idx = if d_expr.is_deterministic_scalar()
                && let Some(pos) = distinct_exprs.iter().position(|e| *e == d_expr)
            {
                pos
            } else {
                let slot = if let Some(s) = distinct_slot_types.iter().position(|t| t == &dt) {
                    s
                } else {
                    distinct_slot_types.push(dt);
                    distinct_slot_types.len() - 1
                };
                distinct_exprs.push(d_expr);
                distinct_slot_of.push(slot);
                distinct_exprs.len() - 1
            };
            items.push(DistinctAggItem::Distinct {
                d_idx,
                func: *func,
                data_type: out_dt,
            });
        } else {
            if args.iter().any(contains_sample_priority)
                || filter.as_deref().is_some_and(contains_sample_priority)
                || (filter.is_some()
                    && !args
                        .iter()
                        .all(|a| goose_function::expr_is_infallible(a, Some(input_schema))))
            {
                return Ok(None);
            }
            let mut plain_args = Vec::with_capacity(args.len());
            for a in args {
                if let Expr::Literal(lit) = a {
                    plain_args.push(PlainAggArg::Literal(lit.clone()));
                } else {
                    let idx = if a.is_deterministic_scalar()
                        && let Some(pos) = plain_arg_exprs.iter().position(|(e, _)| e == a)
                    {
                        pos
                    } else {
                        let dt = a.data_type(input_schema).map_err(ExecError::from)?;
                        plain_arg_exprs.push((a.clone(), dt));
                        plain_arg_exprs.len() - 1
                    };
                    plain_args.push(PlainAggArg::Column(idx));
                }
            }
            let filter_idx = if let Some(f) = filter.as_deref() {
                if let Some(pos) = plain_filter_exprs.iter().position(|e| e == f) {
                    Some(pos)
                } else {
                    plain_filter_exprs.push(f.clone());
                    Some(plain_filter_exprs.len() - 1)
                }
            } else {
                None
            };
            let plain_idx = non_distinct.len();
            non_distinct.push(NonDistinctAggSpec {
                func: *func,
                args: plain_args,
                ignore_nulls: *ignore_nulls,
                limit: *limit,
                filter_idx,
                data_type: out_dt.clone(),
            });
            items.push(DistinctAggItem::NonDistinct {
                plain_idx,
                func: *func,
                data_type: out_dt,
            });
        }
    }

    if distinct_exprs.is_empty() {
        return Ok(None);
    }

    Ok(Some(DistributedDistinctSpec {
        distinct_exprs,
        distinct_slot_types,
        distinct_slot_of,
        plain_arg_exprs,
        plain_filter_exprs,
        non_distinct,
        items,
    }))
}

fn plan_distributed_distinct(
    input: PhysicalPlan,
    group_exprs: &[Expr],
    spec: DistributedDistinctSpec,
    output: &Schema,
    num_workers: usize,
    positions: &[usize],
) -> exn::Result<PhysicalPlan, ExecError> {
    let inp_schema = input.schema();
    let num_groups = group_exprs.len();
    let m = spec.distinct_exprs.len();
    let has_plain = !spec.non_distinct.is_empty();
    let plain_gid = m as i64;
    let num_slots = spec.distinct_slot_types.len();

    // 1. Build `Expand` schema: [group_0..g, __dist_gid, __dist_val_0..s, (__dist_is_plain,
    //    __dist_plain_arg_*, __dist_plain_flt_*)?]
    let mut expand_fields = Vec::with_capacity(
        num_groups
            + 1
            + num_slots
            + usize::from(has_plain)
            + spec.plain_arg_exprs.len()
            + spec.plain_filter_exprs.len(),
    );
    for (j, e) in group_exprs.iter().enumerate() {
        let f = e
            .to_field(&inp_schema)
            .map_err(ExecError::from)?
            .with_name(format!("__dist_grp_{j}"))
            .with_id(next_column_id());
        expand_fields.push(f);
    }
    let gid_field = Field::new("__dist_gid", DataType::Int64, false).with_id(next_column_id());
    expand_fields.push(gid_field.clone());

    let mut val_fields = Vec::with_capacity(num_slots);
    for (s, dt) in spec.distinct_slot_types.iter().enumerate() {
        let f = Field::new(format!("__dist_val_{s}"), dt.clone(), true).with_id(next_column_id());
        val_fields.push(f.clone());
        expand_fields.push(f);
    }

    let is_plain_field = has_plain
        .then(|| Field::new("__dist_is_plain", DataType::Boolean, false).with_id(next_column_id()));
    if let Some(f) = &is_plain_field {
        expand_fields.push(f.clone());
    }
    let mut plain_arg_fields = Vec::with_capacity(spec.plain_arg_exprs.len());
    for (k, (_, dt)) in spec.plain_arg_exprs.iter().enumerate() {
        let f =
            Field::new(format!("__dist_plain_arg_{k}"), dt.clone(), true).with_id(next_column_id());
        plain_arg_fields.push(f.clone());
        expand_fields.push(f);
    }
    let mut plain_filter_fields = Vec::with_capacity(spec.plain_filter_exprs.len());
    for k in 0..spec.plain_filter_exprs.len() {
        let f = Field::new(format!("__dist_plain_flt_{k}"), DataType::Boolean, true)
            .with_id(next_column_id());
        plain_filter_fields.push(f.clone());
        expand_fields.push(f);
    }

    let expand_schema = Schema::new(expand_fields.clone());
    let num_branches = m + usize::from(has_plain);
    let mut projections = Vec::with_capacity(num_branches);
    for d_idx in 0..m {
        let mut row = Vec::with_capacity(expand_fields.len());
        row.extend(group_exprs.iter().cloned());
        row.push(Expr::Literal(ScalarValue::Int64(d_idx as i64)));
        let slot = spec.distinct_slot_of[d_idx];
        for (s, dt) in spec.distinct_slot_types.iter().enumerate() {
            if s == slot {
                row.push(spec.distinct_exprs[d_idx].clone());
            } else {
                row.push(Expr::Literal(ScalarValue::Null(dt.clone())));
            }
        }
        if has_plain {
            row.push(Expr::Literal(ScalarValue::Boolean(false)));
            for (_, dt) in &spec.plain_arg_exprs {
                row.push(Expr::Literal(ScalarValue::Null(dt.clone())));
            }
            for _ in &spec.plain_filter_exprs {
                row.push(Expr::Literal(ScalarValue::Boolean(false)));
            }
        }
        projections.push(row);
    }
    if has_plain {
        let mut row = Vec::with_capacity(expand_fields.len());
        row.extend(group_exprs.iter().cloned());
        row.push(Expr::Literal(ScalarValue::Int64(plain_gid)));
        for dt in &spec.distinct_slot_types {
            row.push(Expr::Literal(ScalarValue::Null(dt.clone())));
        }
        row.push(Expr::Literal(ScalarValue::Boolean(true)));
        for (expr, _) in &spec.plain_arg_exprs {
            row.push(expr.clone());
        }
        for flt in &spec.plain_filter_exprs {
            row.push(flt.clone());
        }
        projections.push(row);
    }

    let expanded = PhysicalPlan::Expand {
        input: Box::new(input),
        projections,
        schema: expand_schema,
    };

    // 2. Drop NULL distinct rows on distinct branches while preserving all-NULL groups via branch
    //    `m` (when non-distinct aggs exist) or branch `0` (when grouped distinct-only). Global
    //    distinct-only relies on Stage 3's empty-input grand total.
    let any_val_not_null = val_fields
        .iter()
        .map(|f| Expr::IsNotNull(Box::new(col_ref(f))))
        .reduce(|a, b| goose_ir::binary(a, goose_ir::BinaryOp::Or, b))
        .expect("at least one distinct slot");
    let keep_pred = if let Some(is_plain) = &is_plain_field {
        goose_ir::binary(col_ref(is_plain), goose_ir::BinaryOp::Or, any_val_not_null)
    } else if num_groups == 0 {
        any_val_not_null
    } else {
        goose_ir::binary(
            goose_ir::binary(
                col_ref(&gid_field),
                goose_ir::BinaryOp::Eq,
                Expr::Literal(ScalarValue::Int64(0)),
            ),
            goose_ir::BinaryOp::Or,
            any_val_not_null,
        )
    };
    let filtered = PhysicalPlan::Filter {
        input: Box::new(expanded),
        predicate: keep_pred,
    };

    // 3. Stage 1 (local HashAgg Partial) -> Exchange(Hash all stage-1 keys) -> Stage 2 (HashAgg
    //    Final): deduplicates `(group_keys..., gid, distinct_vals...)` across all workers and
    //    merges branch `m`'s partial non-distinct states into exact finalized values.
    let stage1_key_count = num_groups + 1 + num_slots;
    let stage1_keys: Vec<Expr> = expand_fields[..stage1_key_count]
        .iter()
        .map(col_ref)
        .collect();
    let stage1_aggs: Vec<Expr> = spec
        .non_distinct
        .iter()
        .map(|plain| {
            let args = plain
                .args
                .iter()
                .map(|arg| match arg {
                    PlainAggArg::Column(idx) => col_ref(&plain_arg_fields[*idx]),
                    PlainAggArg::Literal(lit) => Expr::Literal(lit.clone()),
                })
                .collect();
            let filter_col = plain
                .filter_idx
                .map(|idx| col_ref(&plain_filter_fields[idx]))
                .unwrap_or_else(|| col_ref(is_plain_field.as_ref().expect("has_plain")));
            Expr::Aggregate {
                func: plain.func,
                args,
                distinct: false,
                ignore_nulls: plain.ignore_nulls,
                limit: plain.limit,
                filter: Some(Box::new(filter_col)),
                order_by: vec![],
                data_type: plain.data_type.clone(),
            }
        })
        .collect();

    let mut stage2_plain_fields = Vec::with_capacity(spec.non_distinct.len());
    for (plain_idx, plain) in spec.non_distinct.iter().enumerate() {
        let f = Field::new(
            format!("__dist_plain_final_{plain_idx}"),
            plain.data_type.clone(),
            true,
        )
        .with_id(next_column_id());
        stage2_plain_fields.push(f);
    }

    let (stage2_fields, stage2) = if num_workers > 1 {
        let (stage1_partial, _) = partial(filtered, stage1_keys, &stage1_aggs, None)?;
        let stage1_out_schema = stage1_partial.schema();
        let stage2_keys: Vec<Expr> = stage1_out_schema.fields[..stage1_key_count]
            .iter()
            .map(col_ref)
            .collect();
        let stage2_input = Required::partition(
            Partitioning::Hash(stage2_keys.clone(), num_workers),
            num_workers,
            true,
        )
        .enforce(stage1_partial);

        let mut fields: Vec<Field> = stage1_out_schema.fields[..stage1_key_count].to_vec();
        fields.extend(stage2_plain_fields.iter().cloned());
        let plan = PhysicalPlan::HashAgg {
            input: Box::new(stage2_input),
            group_exprs: stage2_keys,
            aggr_exprs: stage1_aggs,
            mode: HashAggMode::Final,
            default_groups: vec![],
            default_key_positions: vec![],
            schema: Schema::new(fields.clone()),
        };
        (fields, plan)
    } else {
        let mut fields: Vec<Field> = expand_fields[..stage1_key_count].to_vec();
        fields.extend(stage2_plain_fields.iter().cloned());
        let plan = PhysicalPlan::HashAgg {
            input: Box::new(filtered),
            group_exprs: stage1_keys,
            aggr_exprs: stage1_aggs,
            mode: HashAggMode::Single,
            default_groups: vec![],
            default_key_positions: vec![],
            schema: Schema::new(fields.clone()),
        };
        (fields, plan)
    };

    // 4. Stage 3: aggregate deduplicated distinct rows and pass through branch `m`'s exact
    //    finalized non-distinct results via `ANY_VALUE(...) FILTER (WHERE gid = m)`.
    let stage3_group_cols: Vec<Expr> = stage2_fields[..num_groups].iter().map(col_ref).collect();
    let stage2_gid_col = col_ref(&stage2_fields[num_groups]);
    let stage2_val_cols: Vec<Expr> = stage2_fields[num_groups + 1..stage1_key_count]
        .iter()
        .map(col_ref)
        .collect();

    let mut stage3_aggs = Vec::with_capacity(spec.items.len());
    let mut stage3_final_fields: Vec<Field> = output.fields[..num_groups].to_vec();
    let mut coalesce_count_slots: Vec<Option<Field>> = Vec::with_capacity(spec.items.len());

    for (i, item) in spec.items.iter().enumerate() {
        let out_field = &output.fields[num_groups + i];
        match item {
            DistinctAggItem::Distinct {
                d_idx,
                func,
                data_type,
            } => {
                let slot = spec.distinct_slot_of[*d_idx];
                let filter = (num_branches > 1).then(|| {
                    Box::new(goose_ir::binary(
                        stage2_gid_col.clone(),
                        goose_ir::BinaryOp::Eq,
                        Expr::Literal(ScalarValue::Int64(*d_idx as i64)),
                    ))
                });
                stage3_aggs.push(Expr::Aggregate {
                    func: *func,
                    args: vec![stage2_val_cols[slot].clone()],
                    distinct: false,
                    ignore_nulls: false,
                    limit: None,
                    filter,
                    order_by: vec![],
                    data_type: data_type.clone(),
                });
                stage3_final_fields.push(out_field.clone());
                coalesce_count_slots.push(None);
            }
            DistinctAggItem::NonDistinct {
                plain_idx,
                func,
                data_type,
            } => {
                let filter = Some(Box::new(goose_ir::binary(
                    stage2_gid_col.clone(),
                    goose_ir::BinaryOp::Eq,
                    Expr::Literal(ScalarValue::Int64(plain_gid)),
                )));
                stage3_aggs.push(Expr::Aggregate {
                    func: AggFunc::AnyValue,
                    args: vec![col_ref(&stage2_plain_fields[*plain_idx])],
                    distinct: false,
                    ignore_nulls: false,
                    limit: None,
                    filter,
                    order_by: vec![],
                    data_type: data_type.clone(),
                });
                if num_groups == 0 && matches!(*func, AggFunc::Count | AggFunc::ApproxCountDistinct)
                {
                    // Global `COUNT` / `APPROX_COUNT_DISTINCT` must return 0 (not NULL from
                    // `ANY_VALUE`) on empty input.
                    let tmp =
                        Field::new(format!("__dist_cnt_{i}"), out_field.data_type.clone(), true)
                            .with_id(next_column_id());
                    stage3_final_fields.push(tmp.clone());
                    coalesce_count_slots.push(Some(tmp));
                } else {
                    stage3_final_fields.push(out_field.clone());
                    coalesce_count_slots.push(None);
                }
            }
        }
    }

    let stage3_final = if num_workers > 1 {
        let (stage3_partial, _) = partial(stage2, stage3_group_cols, &stage3_aggs, None)?;
        let stage3_final_keys: Vec<Expr> = stage3_partial.schema().fields[..num_groups]
            .iter()
            .map(col_ref)
            .collect();
        let stage3_part = hash_or_single_partitioning(&stage3_final_keys, positions, num_workers);
        let stage3_input =
            Required::partition(stage3_part, num_workers, true).enforce(stage3_partial);
        PhysicalPlan::HashAgg {
            input: Box::new(stage3_input),
            group_exprs: stage3_final_keys,
            aggr_exprs: stage3_aggs,
            mode: HashAggMode::Final,
            default_groups: vec![],
            default_key_positions: vec![],
            schema: Schema::new(stage3_final_fields),
        }
    } else {
        PhysicalPlan::HashAgg {
            input: Box::new(stage2),
            group_exprs: stage3_group_cols,
            aggr_exprs: stage3_aggs,
            mode: HashAggMode::Single,
            default_groups: vec![],
            default_key_positions: vec![],
            schema: Schema::new(stage3_final_fields),
        }
    };

    if coalesce_count_slots.iter().any(Option::is_some) {
        let mut proj_exprs = Vec::with_capacity(output.len());
        for f in &output.fields[..num_groups] {
            proj_exprs.push(col_ref(f));
        }
        for (i, slot) in coalesce_count_slots.iter().enumerate() {
            if let Some(tmp_field) = slot {
                proj_exprs.push(Expr::ScalarFunction {
                    func: goose_ir::ScalarFunc::Coalesce,
                    args: vec![col_ref(tmp_field), Expr::Literal(ScalarValue::Int64(0))],
                    data_type: DataType::Int64,
                });
            } else {
                proj_exprs.push(col_ref(&output.fields[num_groups + i]));
            }
        }
        Ok(PhysicalPlan::Project {
            input: Box::new(stage3_final),
            exprs: proj_exprs,
            schema: output.clone(),
        })
    } else {
        Ok(stage3_final)
    }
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

/// Split a distributed prefix-chain `ROLLUP(k_0, ..., k_{m-1})` at a balanced
/// prefix `k_0..k_{p-1}` (`2 <= p < m`) so:
/// - the level-0 partial aggregate is shuffled ONCE by `Hash(k_0..k_{p-1})` instead of expanding
///   all rollup levels before the exchange;
/// - lower levels `0..=(m-p)` (which all retain `k_0..k_{p-1}`, typically >99% of output rows)
///   execute a direct co-located `HashAggMode::Rollup` with no redundant `RollupPartial` expansion
///   or `HashAgg(Final)` re-hashing;
/// - only the tiny upper levels `(m-p+1)..=m` run `RollupPartial -> Exchange -> Final` from the
///   same local shared CTE of the level-0 partial aggregate.
enum RollupSplit {
    Split(PhysicalPlan),
    Unchanged(PhysicalPlan),
}

enum PrunedRollup {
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
#[expect(
    clippy::too_many_arguments,
    reason = "Evaluates rollup prefix balance across plan, schema, defaults, worker count, and sizer"
)]
fn choose_rollup_split_prefix(
    stream: &PhysicalPlan,
    logical_input: &LogicalPlan,
    logical_groups: &[Expr],
    default_groups: &[Vec<ScalarValue>],
    schema: &Schema,
    num_workers: usize,
    sizes: &size::PlanSizer,
    require_upper_chain: bool,
) -> Option<(usize, usize, Vec<usize>)> {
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
#[expect(
    clippy::too_many_arguments,
    reason = "Combines rollup plan metadata with window rank-prune hint"
)]
fn try_build_pruned_distributed_rollup(
    stream: PhysicalPlan,
    logical_input: &LogicalPlan,
    logical_groups: &[Expr],
    default_groups: &[Vec<ScalarValue>],
    schema: &Schema,
    num_workers: usize,
    sizes: &size::PlanSizer,
    hint: &RollupWindowHint,
) -> PrunedRollup {
    let Some((p, split_at, positions)) = choose_rollup_split_prefix(
        &stream,
        logical_input,
        logical_groups,
        default_groups,
        schema,
        num_workers,
        sizes,
        false,
    ) else {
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
                goose_ir::properties::direct_slot(e, schema).filter(|&i| i < rollup_keys.len())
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

#[expect(
    clippy::too_many_arguments,
    reason = "Split distributed rollup needs logical/physical inputs, worker count, fresh CTE id, and sizer"
)]
fn try_split_distributed_rollup(
    stream: PhysicalPlan,
    logical_input: &LogicalPlan,
    logical_groups: &[Expr],
    default_groups: &[Vec<ScalarValue>],
    schema: &Schema,
    num_workers: usize,
    cte_id: u64,
    sizes: &size::PlanSizer,
) -> RollupSplit {
    let Some((p, split_at, positions)) = choose_rollup_split_prefix(
        &stream,
        logical_input,
        logical_groups,
        default_groups,
        schema,
        num_workers,
        sizes,
        true,
    ) else {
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
