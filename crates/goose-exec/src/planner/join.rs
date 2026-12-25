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

//! Join orientation, key coercion and input distribution.

use super::*;
use crate::config::JoinDistribution;

impl PhysicalPlanner<'_> {
    #[expect(
        clippy::too_many_arguments,
        reason = "Mirrors LogicalPlan::Join asof fields alongside planner state"
    )]
    pub(super) fn plan_asof_join(
        &self,
        left: &LogicalPlan,
        right: &LogicalPlan,
        asof: &goose_ir::AsofJoinSpec,
        on: &[(Expr, Expr)],
        schema: &Schema,
        workers: usize,
        engine: &mut search::PhysicalSearchEngine<'_, '_>,
        scope: goose_ir::memo::ScopeId,
        cte_env: search::CteEnvId,
    ) -> exn::Result<(PhysicalPlan, PhysicalCost), ExecError> {
        let goose_ir::AsofJoinSpec {
            join_type,
            left_time,
            right_time,
            match_op,
        } = asof;
        let probe_w = engine.optimize_any_winner(left, scope, cte_env, workers <= 1)?;
        let mut probe = (*probe_w.plan).clone();
        let probe_cost = probe_w.cost;
        let build_schema = right.schema_ref();
        let (keys, has_wide_float_key) =
            coerce_join_keys(on, &probe.schema_ref(), &build_schema, None)?;
        let unique_build = || {
            let slots = keys
                .iter()
                .map(|(_, key)| key)
                .chain([right_time])
                .filter_map(|key| goose_ir::properties::direct_slot(key, &build_schema))
                .collect::<Vec<_>>();
            goose_ir::properties::LogicalProperties::derive(right).unique_on(&slots)
        };
        // Ties make the original build order observable. Produce one ordered
        // stream before the exchange, unless the join keys and time rule out ties.
        let (mut build, build_cost) = if workers > 1 && !unique_build() {
            let (inner, cost) = engine.plan_single_worker_subtree_in_scope(right)?;
            (
                PhysicalPlan::OrderedProducer {
                    input: Box::new(inner),
                },
                cost,
            )
        } else {
            let bw = engine.optimize_any_winner(right, scope, cte_env, workers <= 1)?;
            ((*bw.plan).clone(), bw.cost)
        };
        let l_est = engine.demanded_size(left, scope);
        let r_est = engine.demanded_size(right, scope);
        let profile = self.config.cost_profile;
        let mem_limit = self.config.memory_limit_bytes;
        let join_cost = if workers > 1 {
            let broadcast_threshold = self.config.effective_broadcast_threshold_bytes(workers);
            if r_est.broadcast_bytes <= broadcast_threshold
                && (r_est.broadcast_bytes <= broadcast_threshold / 8
                    || l_est.est_bytes >= r_est.broadcast_bytes.saturating_mul(2))
            {
                build = Required::partition(Partitioning::Broadcast, workers, false).enforce(build);
                let bnet = CostProfile::scale_milli(
                    r_est
                        .broadcast_bytes
                        .saturating_mul(workers.saturating_sub(1) as u64),
                    profile.broadcast_wire_per_byte_milli,
                );
                profile.hash_join_broadcast_cost(
                    bnet,
                    r_est.broadcast_bytes,
                    l_est.est_bytes,
                    workers,
                    mem_limit,
                )
            } else if keys.is_empty() || has_wide_float_key {
                probe = Required::partition(Partitioning::Single, workers, false).enforce(probe);
                build = Required::partition(Partitioning::Single, workers, false).enforce(build);
                let single_net = CostProfile::scale_milli(
                    l_est.est_bytes.saturating_add(r_est.est_bytes),
                    profile.hash_exchange_per_byte_milli,
                );
                profile.hash_join_repartition_cost(
                    single_net,
                    r_est.est_bytes,
                    l_est.est_bytes,
                    mem_limit,
                )
            } else {
                let alignment = properties::JoinAlignment::new(
                    &probe,
                    &build,
                    &keys,
                    workers,
                    l_est.est_bytes,
                    r_est.est_bytes,
                );
                let hash_bytes = alignment.shuffle_bytes(l_est.est_bytes, r_est.est_bytes);
                let repart_net = profile.repartition_net(hash_bytes, broadcast_threshold, workers);
                (probe, build) = alignment.apply(probe, build);
                profile.hash_join_repartition_cost(
                    repart_net,
                    r_est.est_bytes,
                    l_est.est_bytes,
                    mem_limit,
                )
            }
        } else {
            profile.hash_join_repartition_cost(0, r_est.est_bytes, l_est.est_bytes, mem_limit)
        };
        let total_cost = probe_cost
            .saturating_add(build_cost)
            .saturating_add(join_cost);
        Ok((
            PhysicalPlan::AsofJoin {
                left: Box::new(probe),
                right: Box::new(build),
                join_type: *join_type,
                on: keys,
                left_time: left_time.clone(),
                right_time: right_time.clone(),
                match_op: *match_op,
                schema: schema.clone(),
                output_projection: None,
            },
            total_cost,
        ))
    }

    /// Search for an implementation of a grouped, joined, or unioned input under this
    /// parent's hash requirement, returning both the chosen plan and its cumulative
    /// [`PhysicalCost`].
    #[expect(
        clippy::too_many_arguments,
        reason = "Join input planning carries logical node, required keys, benefit, workers, and active memo search engine"
    )]
    fn plan_join_input(
        &self,
        logical: &LogicalPlan,
        required: &[Expr],
        benefit: Option<u64>,
        workers: usize,
        engine: &mut search::PhysicalSearchEngine<'_, '_>,
        scope: goose_ir::memo::ScopeId,
        cte_env: search::CteEnvId,
    ) -> exn::Result<(PhysicalPlan, PhysicalCost), ExecError> {
        if workers > 1 && is_broadcast_cte_subtree(logical, engine, cte_env) {
            return engine.with_preference_benefit(None, |engine| {
                let w = engine.plan_broadcast_join_winner(logical, scope, cte_env)?;
                Ok(((*w.plan).clone(), w.cost))
            });
        }
        if required.is_empty() || workers <= 1 {
            return engine.with_preference_benefit(None, |engine| {
                let w = engine.optimize_any_winner(logical, scope, cte_env, workers <= 1)?;
                Ok(((*w.plan).clone(), w.cost))
            });
        }
        let mut base = logical;
        while let LogicalPlan::Project { input, .. } | LogicalPlan::Filter { input, .. } = base {
            base = input;
        }
        if matches!(base, LogicalPlan::Union { .. }) {
            return engine.with_preference_benefit(benefit, |engine| {
                let w = engine.plan_soft_pref_winner(logical, scope, cte_env, required)?;
                Ok(((*w.plan).clone(), w.cost))
            });
        }
        if matches!(
            base,
            LogicalPlan::Join {
                kind: goose_ir::JoinKind::Regular(_) | goose_ir::JoinKind::MarkIn(_),
                ..
            }
        ) {
            return engine.with_preference_benefit(benefit, |engine| {
                let w = engine.plan_soft_pref_winner(logical, scope, cte_env, required)?;
                Ok(((*w.plan).clone(), w.cost))
            });
        }
        if !matches!(base, LogicalPlan::Aggregate {group_exprs, grouping_sets, default_groups, ..}
                if group_exprs.len() > 1 && grouping_sets.is_empty() && default_groups.is_empty())
        {
            return engine.with_preference_benefit(None, |engine| {
                let w = engine.optimize_any_winner(logical, scope, cte_env, false)?;
                Ok(((*w.plan).clone(), w.cost))
            });
        }
        let mut goal = Required::hash_subset(required, workers);
        if let Some(winner) = engine.cached_join_input(logical, scope, cte_env, required) {
            return Ok(((*winner.plan).clone(), winner.cost));
        }
        let natural_w = engine.with_preference_benefit(None, |engine| {
            engine.optimize_any_winner(logical, scope, cte_env, false)
        })?;
        let natural = (*natural_w.plan).clone();
        if !goal.needs_exchange(&natural) {
            return Ok((natural, natural_w.cost));
        }
        goal.keys = Delivered::of(&natural, logical, &goal).keys;
        let alt_w = engine.with_preference_benefit(benefit, |engine| {
            engine.plan_soft_pref_winner(logical, scope, cte_env, required)
        })?;
        let alternative = (*alt_w.plan).clone();
        let bytes = engine.demanded_size(logical, scope).est_bytes;
        let provided =
            goal.satisfied_by(&alternative, &Delivered::of(&alternative, logical, &goal));
        let choice = engine.sizer_mut().choose_cost(
            "grouped join input (additional exchange bytes)",
            &[
                (
                    size::Strategy::NaturalGrouping,
                    Some(size::Cost::exchange(bytes)),
                ),
                (
                    size::Strategy::JoinKeyGrouping,
                    provided.then_some(size::Cost::exchange(0)),
                ),
            ],
        );
        let (winner, cost) = if choice == Some(size::Strategy::JoinKeyGrouping) {
            (alternative, alt_w.cost)
        } else {
            (natural, natural_w.cost)
        };
        engine.remember_join_input(logical, scope, cte_env, required, &winner, cost);
        Ok((winner, cost))
    }

    /// Generate competing physical join candidates (`BroadcastRight`, `BroadcastLeft`,
    /// `Repartition`, `Single`, or local orientations) priced by cumulative [`PhysicalCost`]
    /// without pre-guessing broadcast vs repartition before inspecting child plans.
    #[expect(
        clippy::too_many_arguments,
        reason = "Joint join search carries logical operands, keys, schema, workers, search engine, scope, CTE env, preferences, and logical properties"
    )]
    pub(super) fn generate_join_candidates(
        &self,
        logical: &LogicalPlan,
        left: &LogicalPlan,
        right: &LogicalPlan,
        join_type: JoinType,
        on: &[(Expr, Expr)],
        filter: &Option<Expr>,
        schema: &Schema,
        num_workers: usize,
        engine: &mut search::PhysicalSearchEngine<'_, '_>,
        scope: goose_ir::memo::ScopeId,
        cte_env: search::CteEnvId,
        preferred: &[Expr],
        req: &RequiredProps,
        lprops: &goose_ir::properties::LogicalProperties,
    ) -> exn::Result<Vec<search::OperatorCandidate>, ExecError> {
        let same_key_types = |keys: &[(Expr, Expr)], ls: &Schema, rs: &Schema| {
            keys.iter().all(|(l, r)| {
                l.data_type(ls)
                    .is_ok_and(|t| r.data_type(rs).ok() == Some(t))
            })
        };
        let cte_map = engine.cte_delivered_map(cte_env);
        let empty_cte_rows = HashMap::new();
        let make_candidate =
            |mut plan: PhysicalPlan, cost: PhysicalCost, strategy: String, note: Option<String>| {
                build_side::select_for_hash_join(&mut plan, self.catalog, &empty_cte_rows);
                let delivered =
                    prop_model::derive_delivered(&plan, num_workers, &cte_map, Some(lprops));
                search::OperatorCandidate {
                    strategy,
                    plan,
                    delivered,
                    cost,
                    note,
                }
            };

        // Single-worker / local-only join planning.
        if num_workers <= 1 {
            let l_w = engine.optimize_any_winner(left, scope, cte_env, req.local_only)?;
            let r_w = engine.optimize_any_winner(right, scope, cte_env, req.local_only)?;
            let p_left = (*l_w.plan).clone();
            let p_right = (*r_w.plan).clone();
            let l_schema = p_left.schema();
            let r_schema = p_right.schema();
            let extracted = filter
                .as_ref()
                .and_then(|expr| extract_null_join_keys(join_type, on, expr, &l_schema, &r_schema));
            let (on_slice, filter_rem, null_equals_null) = match &extracted {
                Some((keys, remaining, flags)) => {
                    (keys.as_slice(), remaining.clone(), flags.as_slice())
                }
                None => (on, filter.clone(), &[][..]),
            };
            let eff_join_type = if join_type == JoinType::Cross && !null_equals_null.is_empty() {
                JoinType::Inner
            } else {
                join_type
            };
            let (coerced_on, _) =
                coerce_join_keys(on_slice, &l_schema, &r_schema, Some(eff_join_type))?;
            let l_est = engine.demanded_size(left, scope);
            let r_est = engine.demanded_size(right, scope);
            let child_cost = l_w.cost.saturating_add(r_w.cost);

            if !coerced_on.is_empty()
                && matches!(
                    eff_join_type,
                    JoinType::Left | JoinType::Inner | JoinType::LeftSemi
                )
            {
                let sizes = engine.sizer_mut();
                let smaller_scan_build = eff_join_type == JoinType::Inner
                    && filter_rem.is_none()
                    && coerced_on
                        .iter()
                        .all(|(l, r)| matches!((l, r), (Expr::Column { .. }, Expr::Column { .. })))
                    && sizes
                        .scan_build_bytes(&p_left, l_est)
                        .zip(sizes.scan_build_bytes(&p_right, r_est))
                        .is_some_and(|(l, r)| l * 2.0 < r);
                let compact_groups = eff_join_type == JoinType::Inner
                    && filter_rem.is_none()
                    && filtered_group_keys(left, &coerced_on);
                if (smaller_scan_build
                    || should_flip_local_join(
                        eff_join_type,
                        compact_groups,
                        left,
                        right,
                        l_est,
                        r_est,
                    )
                    || should_flip_semi_join(eff_join_type, &filter_rem, l_est, r_est))
                    != self.config.plan_overrides.flip_join_build
                    && let Some(flipped) = flip_join(
                        &p_left,
                        &p_right,
                        eff_join_type,
                        &coerced_on,
                        null_equals_null,
                        &filter_rem,
                        schema,
                        None,
                        Some(num_workers),
                    )
                {
                    let cost = child_cost.saturating_add(
                        self.config.cost_profile.hash_join_repartition_cost(
                            0,
                            l_est.est_bytes,
                            r_est.est_bytes,
                            self.config.memory_limit_bytes,
                        ),
                    );
                    return Ok(vec![make_candidate(
                        flipped,
                        cost,
                        "HashJoin(LocalFlipped)".to_owned(),
                        None,
                    )]);
                }
            }

            let raw = PhysicalPlan::HashJoin {
                build_side: Default::default(),
                left: Box::new(p_left),
                right: Box::new(p_right),
                join_type: eff_join_type,
                on: coerced_on,
                null_equals_null: null_equals_null.to_vec(),
                filter: filter_rem,
                schema: schema.clone(),
                output_projection: None,
            };
            let cost =
                child_cost.saturating_add(self.config.cost_profile.hash_join_repartition_cost(
                    0,
                    r_est.est_bytes,
                    l_est.est_bytes,
                    self.config.memory_limit_bytes,
                ));
            return Ok(vec![make_candidate(
                raw,
                cost,
                "HashJoin(Local)".to_owned(),
                None,
            )]);
        }

        // Distributed multi-worker joint candidate enumeration (no pre-planning broadcast guess).
        let l_est = engine.demanded_size(left, scope);
        let r_est = engine.demanded_size(right, scope);
        let lbytes = l_est.est_bytes;
        let rbytes = r_est.est_bytes;
        let broadcast_threshold = self.config.effective_broadcast_threshold_bytes(num_workers);
        let parent_benefit = engine.sizer_mut().preference_benefit();

        let l_logical_schema = left.schema();
        let r_logical_schema = right.schema();
        let logical_extracted = filter.as_ref().and_then(|expr| {
            extract_null_join_keys(join_type, on, expr, &l_logical_schema, &r_logical_schema)
        });
        let (log_on_slice, log_filter_rem, log_null_eq) = match &logical_extracted {
            Some((keys, remaining, flags)) => {
                (keys.as_slice(), remaining.clone(), flags.as_slice())
            }
            None => (on, filter.clone(), &[][..]),
        };
        let eff_join_type = if join_type == JoinType::Cross && !log_null_eq.is_empty() {
            JoinType::Inner
        } else {
            join_type
        };
        let (coerced_logical_on, has_int64_float_logical) = coerce_join_keys(
            log_on_slice,
            &l_logical_schema,
            &r_logical_schema,
            Some(eff_join_type),
        )?;
        let logical_exchange_keys = distribution_keys(
            eff_join_type,
            &coerced_logical_on,
            log_filter_rem.as_ref(),
            log_null_eq,
        );
        let logical_float_hash = has_int64_float_logical
            .then(|| {
                float_hash_keys(
                    eff_join_type,
                    logical_exchange_keys,
                    log_null_eq,
                    &l_logical_schema,
                    &r_logical_schema,
                )
            })
            .flatten();
        let logical_hash_keys = logical_float_hash
            .as_ref()
            .map_or(logical_exchange_keys, |(keys, _)| keys);
        let can_hash = !logical_hash_keys.is_empty()
            && if eff_join_type == JoinType::LeftMarkIn {
                same_key_types(logical_hash_keys, &l_logical_schema, &r_logical_schema)
            } else {
                !has_int64_float_logical || logical_float_hash.is_some()
            };
        let right_already_broadcast =
            !crate::operators::hash_join::emits_build_after_probe(eff_join_type)
                && is_broadcast_cte_subtree(right, engine, cte_env);
        let forced =
            if right_already_broadcast || (eff_join_type == JoinType::LeftMarkIn && !can_hash) {
                Some(size::Strategy::BroadcastRight)
            } else {
                forced_join_distribution(
                    self.config.plan_overrides.join_distribution,
                    eff_join_type,
                    can_hash,
                    l_est.broadcast_bytes,
                    r_est.broadcast_bytes,
                )
            };

        // Helper to assemble a concrete HashJoin from planned `(p_left, p_right)` sides.
        let prepare_sides = |p_left: &PhysicalPlan, p_right: &PhysicalPlan| {
            let ls = p_left.schema();
            let rs = p_right.schema();
            let extracted = filter
                .as_ref()
                .and_then(|expr| extract_null_join_keys(join_type, on, expr, &ls, &rs));
            let (on_s, flt, null_eq) = match &extracted {
                Some((keys, remaining, flags)) => {
                    (keys.as_slice(), remaining.clone(), flags.to_vec())
                }
                None => (on, filter.clone(), Vec::new()),
            };
            let jt = if join_type == JoinType::Cross && !null_eq.is_empty() {
                JoinType::Inner
            } else {
                join_type
            };
            let (coerced, has_float) = coerce_join_keys(on_s, &ls, &rs, Some(jt))?;
            Ok::<_, exn::Exn<ExecError>>((ls, rs, jt, coerced, flt, null_eq, has_float))
        };

        // --- Family 3 (pre-computed): Repartition candidates (for exact repart_net tie-breaking)
        // ---
        let mut repart_candidates: Vec<search::OperatorCandidate> = Vec::new();
        let mut best_repart_net: Option<u64> = None;
        if can_hash && matches!(forced, None | Some(size::Strategy::Repartition)) {
            let (mut l_keys, mut r_keys): (Vec<_>, Vec<_>) =
                if same_key_types(logical_hash_keys, &l_logical_schema, &r_logical_schema) {
                    logical_hash_keys.iter().cloned().unzip()
                } else {
                    Default::default()
                };
            let mut pref_keys_override: Option<(Vec<Expr>, Vec<Expr>)> = None;
            if !preferred.is_empty()
                && logical_hash_keys.len() > 1
                && eff_join_type != JoinType::Full
                && !l_keys.is_empty()
                && let Some((pref_idx, true)) = preferred_join_indices(
                    preferred,
                    logical_hash_keys,
                    eff_join_type,
                    &l_logical_schema,
                    &r_logical_schema,
                    schema,
                    left,
                    right,
                    engine.sizer_mut(),
                    num_workers,
                )
            {
                let pl: Vec<Expr> = pref_idx
                    .iter()
                    .map(|&i| logical_hash_keys[i].0.clone())
                    .collect();
                let pr: Vec<Expr> = pref_idx
                    .iter()
                    .map(|&i| logical_hash_keys[i].1.clone())
                    .collect();
                if !engine.in_greedy_fallback() {
                    pref_keys_override = Some((pl.clone(), pr.clone()));
                } else {
                    l_keys = pl;
                    r_keys = pr;
                }
            }

            let build_repart = |l_pref: &[Expr],
                                r_pref: &[Expr],
                                strategy_label: &str,
                                engine: &mut search::PhysicalSearchEngine<'_, '_>|
             -> exn::Result<
                Option<(search::OperatorCandidate, u64)>,
                ExecError,
            > {
                let (mut p_left, l_cost) = self.plan_join_input(
                    left,
                    l_pref,
                    Some(lbytes),
                    num_workers,
                    engine,
                    scope,
                    cte_env,
                )?;
                let (mut p_right, r_cost) = self.plan_join_input(
                    right,
                    r_pref,
                    Some(rbytes),
                    num_workers,
                    engine,
                    scope,
                    cte_env,
                )?;
                let (ls, rs, jt, mut coerced_on, mut flt, null_eq, has_float) =
                    prepare_sides(&p_left, &p_right)?;
                let exchange_keys = distribution_keys(jt, &coerced_on, flt.as_ref(), &null_eq);
                let float_hash = has_float
                    .then(|| float_hash_keys(jt, exchange_keys, &null_eq, &ls, &rs))
                    .flatten();
                let hash_keys = float_hash.as_ref().map_or(exchange_keys, |(keys, _)| keys);
                if hash_keys.is_empty() {
                    return Ok(None);
                }
                let out_est = engine.demanded_size(logical, scope);
                let sizes = engine.sizer_mut();
                let (pref_idx, allow_pref_repart) = if !preferred.is_empty() && jt != JoinType::Full
                {
                    preferred_join_indices(
                        preferred,
                        hash_keys,
                        jt,
                        &ls,
                        &rs,
                        schema,
                        left,
                        right,
                        sizes,
                        num_workers,
                    )
                    .unwrap_or_default()
                } else {
                    (Vec::new(), false)
                };
                let alignment = if pref_idx.is_empty() {
                    properties::JoinAlignment::new(
                        &p_left,
                        &p_right,
                        hash_keys,
                        num_workers,
                        lbytes,
                        rbytes,
                    )
                } else {
                    let step2_bytes =
                        parent_benefit.map_or(out_est.est_bytes, |b| b.min(out_est.est_bytes));
                    properties::JoinAlignment::with_lookahead(
                        &p_left,
                        &p_right,
                        hash_keys,
                        num_workers,
                        lbytes,
                        rbytes,
                        &pref_idx,
                        allow_pref_repart,
                        step2_bytes,
                        sizes,
                    )
                };
                let hash_bytes = alignment.shuffle_bytes(lbytes, rbytes);
                let repart_net = self.config.cost_profile.repartition_net(
                    hash_bytes,
                    broadcast_threshold,
                    num_workers,
                );
                let no_residual = flt.is_none() && float_hash.is_none();
                let smaller_scan_build = jt == JoinType::Inner
                    && no_residual
                    && coerced_on
                        .iter()
                        .all(|(l, r)| matches!((l, r), (Expr::Column { .. }, Expr::Column { .. })))
                    && sizes
                        .scan_build_bytes(&p_left, l_est)
                        .zip(sizes.scan_build_bytes(&p_right, r_est))
                        .is_some_and(|(l, r)| l * 2.0 < r);
                let compact_groups =
                    jt == JoinType::Inner && no_residual && filtered_group_keys(left, &coerced_on);
                (p_left, p_right) = alignment.apply(p_left, p_right);
                if can_partition_uncorrelated_mark_in(jt, &coerced_on, flt.as_ref(), &null_eq) {
                    let direct_hash_exchange = matches!(
                        &p_right,
                        PhysicalPlan::Exchange {
                            partitioning: Partitioning::Hash(keys, n),
                            ..
                        } if keys.len() == 1 && *n == num_workers && keys[0] == coerced_on[0].1
                    );
                    if !direct_hash_exchange {
                        p_right = PhysicalPlan::Exchange {
                            input: Box::new(p_right),
                            partitioning: Partitioning::Hash(
                                vec![coerced_on[0].1.clone()],
                                num_workers,
                            ),
                        };
                    }
                }
                if let Some((keys, exact)) = float_hash {
                    coerced_on = keys;
                    flt = combine_conjunction([exact].into_iter().chain(flt).collect());
                }
                let flip_co_partitioned =
                    matches!(jt, JoinType::Inner | JoinType::Left | JoinType::LeftSemi)
                        && (smaller_scan_build
                            || should_flip_local_join(
                                jt,
                                compact_groups,
                                left,
                                right,
                                l_est,
                                r_est,
                            )
                            || should_flip_semi_join(jt, &flt, l_est, r_est))
                            != self.config.plan_overrides.flip_join_build;
                let (plan, build_bytes, probe_bytes, label) = if flip_co_partitioned
                    && let Some(flipped) = flip_join(
                        &p_left,
                        &p_right,
                        jt,
                        &coerced_on,
                        &null_eq,
                        &flt,
                        schema,
                        None,
                        None,
                    ) {
                    (
                        flipped,
                        lbytes,
                        rbytes,
                        format!("{strategy_label}(Flipped)"),
                    )
                } else {
                    let raw = PhysicalPlan::HashJoin {
                        build_side: Default::default(),
                        left: Box::new(p_left),
                        right: Box::new(p_right),
                        join_type: jt,
                        on: coerced_on,
                        null_equals_null: null_eq,
                        filter: flt,
                        schema: schema.clone(),
                        output_projection: None,
                    };
                    (raw, rbytes, lbytes, strategy_label.to_owned())
                };
                let total = l_cost.saturating_add(r_cost).saturating_add(
                    self.config.cost_profile.hash_join_repartition_cost(
                        repart_net,
                        build_bytes,
                        probe_bytes,
                        self.config.memory_limit_bytes,
                    ),
                );
                Ok(Some((make_candidate(plan, total, label, None), repart_net)))
            };

            if let Some((cand, rnet)) =
                build_repart(&l_keys, &r_keys, "HashJoin(Repartition)", engine)?
            {
                best_repart_net = Some(rnet);
                repart_candidates.push(cand);
            }
            if let Some((pl, pr)) = pref_keys_override
                && (pl != l_keys || pr != r_keys)
                && let Some((cand, rnet)) =
                    build_repart(&pl, &pr, "HashJoin(Repartition+ParentKey)", engine)?
            {
                best_repart_net = Some(best_repart_net.map_or(rnet, |prev| prev.min(rnet)));
                repart_candidates.push(cand);
            }
        }

        let profile = self.config.cost_profile;
        let mem_limit = self.config.memory_limit_bytes;
        let broadcast_cost_fn = |build: u64, probe: u64| {
            profile.broadcast_net(
                build,
                probe,
                best_repart_net,
                broadcast_threshold,
                num_workers,
            )
        };
        let right_bcast_net = if right_already_broadcast {
            Some(0)
        } else if !matches!(eff_join_type, JoinType::Right | JoinType::Full) {
            if forced == Some(size::Strategy::BroadcastRight) || !can_hash {
                Some(
                    r_est
                        .broadcast_bytes
                        .saturating_mul(num_workers.saturating_sub(1) as u64),
                )
            } else {
                broadcast_cost_fn(r_est.broadcast_bytes, lbytes)
            }
        } else {
            None
        };
        let bushy_keep_right_bcast = eff_join_type == JoinType::Inner
            && right_bcast_net.is_some()
            && is_join_subtree(left)
            && is_join_subtree(right)
            && (r_est.broadcast_bytes < MIN_BUSHY_FLIP_RIGHT_BYTES
                || l_est.broadcast_bytes.saturating_mul(3) >= r_est.broadcast_bytes);
        let left_bcast_net = if !right_already_broadcast
            && matches!(eff_join_type, JoinType::Inner | JoinType::Right)
        {
            if forced == Some(size::Strategy::BroadcastLeft)
                || (!can_hash
                    && (eff_join_type == JoinType::Right
                        || l_est.broadcast_bytes < r_est.broadcast_bytes))
            {
                Some(
                    l_est
                        .broadcast_bytes
                        .saturating_mul(num_workers.saturating_sub(1) as u64),
                )
            } else if bushy_keep_right_bcast {
                None
            } else {
                broadcast_cost_fn(l_est.broadcast_bytes, rbytes)
            }
        } else {
            None
        };

        let mut candidates: Vec<search::OperatorCandidate> = Vec::new();

        // --- Family 1: BroadcastRight (Natural + optional AlignProbe parent passthrough) ---
        if let Some(bnet) = right_bcast_net
            && matches!(forced, None | Some(size::Strategy::BroadcastRight))
        {
            let (p_right_raw, r_cost) = if right_already_broadcast {
                let rw = engine.plan_broadcast_join_winner(right, scope, cte_env)?;
                ((*rw.plan).clone(), rw.cost)
            } else {
                let rw = engine.optimize_any_winner(right, scope, cte_env, false)?;
                ((*rw.plan).clone(), rw.cost)
            };
            let p_right = if right_already_broadcast {
                p_right_raw
            } else {
                Required::partition(Partitioning::Broadcast, num_workers, false)
                    .enforce(p_right_raw)
            };
            let bcast_extra = if right_already_broadcast {
                profile.hash_join_broadcast_cost(
                    0,
                    r_est.broadcast_bytes,
                    lbytes,
                    num_workers,
                    mem_limit,
                )
            } else {
                profile.hash_join_broadcast_cost(
                    bnet,
                    r_est.broadcast_bytes,
                    lbytes,
                    num_workers,
                    mem_limit,
                )
            };

            let lw = engine.optimize_any_winner(left, scope, cte_env, false)?;
            let p_left = (*lw.plan).clone();
            let (_, _, jt, coerced_on, flt, null_eq, _) = prepare_sides(&p_left, &p_right)?;
            let raw = PhysicalPlan::HashJoin {
                build_side: Default::default(),
                left: Box::new(p_left),
                right: Box::new(p_right.clone()),
                join_type: jt,
                on: coerced_on,
                null_equals_null: null_eq,
                filter: flt,
                schema: schema.clone(),
                output_projection: None,
            };
            let cost = lw.cost.saturating_add(r_cost).saturating_add(bcast_extra);
            candidates.push(make_candidate(
                raw,
                cost,
                "HashJoin(BroadcastRight)".to_owned(),
                right_already_broadcast.then(|| "reuses shared Broadcast CTE".to_owned()),
            ));

            // Optional AlignProbe candidate: forward parent's preferred distribution to `left`
            // so a grouped/joined probe side can satisfy parent `req` without a post-join shuffle.
            if !engine.in_greedy_fallback() && !preferred.is_empty() {
                let mapped = map_preferred_to_join_side(
                    preferred,
                    eff_join_type,
                    true,
                    &l_logical_schema,
                    &r_logical_schema,
                    schema,
                    logical_hash_keys,
                    left,
                    engine.sizer_mut(),
                    num_workers,
                );
                if !mapped.is_empty() {
                    let l_ben = parent_benefit.map_or(lbytes, |b| b.min(lbytes));
                    let (p_left_aligned, l_aligned_cost) = self.plan_join_input(
                        left,
                        &mapped,
                        Some(l_ben),
                        num_workers,
                        engine,
                        scope,
                        cte_env,
                    )?;
                    if !matches!(p_left_aligned, PhysicalPlan::Exchange { .. }) {
                        let (_, _, jt, coerced_on, flt, null_eq, _) =
                            prepare_sides(&p_left_aligned, &p_right)?;
                        let raw = PhysicalPlan::HashJoin {
                            build_side: Default::default(),
                            left: Box::new(p_left_aligned),
                            right: Box::new(p_right),
                            join_type: jt,
                            on: coerced_on,
                            null_equals_null: null_eq,
                            filter: flt,
                            schema: schema.clone(),
                            output_projection: None,
                        };
                        let cost = l_aligned_cost
                            .saturating_add(r_cost)
                            .saturating_add(bcast_extra);
                        candidates.push(make_candidate(
                            raw,
                            cost,
                            "HashJoin(BroadcastRight+AlignProbe)".to_owned(),
                            Some("probe inherits parent partitioning".to_owned()),
                        ));
                    }
                }
            }
        }

        // --- Family 2: BroadcastLeft (Natural + optional AlignProbe parent passthrough) ---
        let mut broadcast_left_viable = false;
        if let Some(bnet) = left_bcast_net
            && matches!(forced, None | Some(size::Strategy::BroadcastLeft))
        {
            let lw = engine.optimize_any_winner(left, scope, cte_env, false)?;
            let rw = engine.optimize_any_winner(right, scope, cte_env, false)?;
            let p_left = (*lw.plan).clone();
            let p_right = (*rw.plan).clone();
            let (_, _, jt, coerced_on, flt, null_eq, _) = prepare_sides(&p_left, &p_right)?;
            if let Some(flipped) = flip_join(
                &p_left,
                &p_right,
                jt,
                &coerced_on,
                &null_eq,
                &flt,
                schema,
                None,
                Some(num_workers),
            ) {
                broadcast_left_viable = true;
                let bcast_extra = profile.hash_join_broadcast_cost(
                    bnet,
                    l_est.broadcast_bytes,
                    rbytes,
                    num_workers,
                    mem_limit,
                );
                let cost = lw.cost.saturating_add(rw.cost).saturating_add(bcast_extra);
                candidates.push(make_candidate(
                    flipped,
                    cost,
                    "HashJoin(BroadcastLeft)".to_owned(),
                    None,
                ));

                if !engine.in_greedy_fallback() && !preferred.is_empty() {
                    let mapped = map_preferred_to_join_side(
                        preferred,
                        eff_join_type,
                        false,
                        &l_logical_schema,
                        &r_logical_schema,
                        schema,
                        logical_hash_keys,
                        right,
                        engine.sizer_mut(),
                        num_workers,
                    );
                    if !mapped.is_empty() {
                        let r_ben = parent_benefit.map_or(rbytes, |b| b.min(rbytes));
                        let (p_right_aligned, r_aligned_cost) = self.plan_join_input(
                            right,
                            &mapped,
                            Some(r_ben),
                            num_workers,
                            engine,
                            scope,
                            cte_env,
                        )?;
                        if !matches!(p_right_aligned, PhysicalPlan::Exchange { .. }) {
                            let (_, _, jt, coerced_on, flt, null_eq, _) =
                                prepare_sides(&p_left, &p_right_aligned)?;
                            if let Some(flipped_aligned) = flip_join(
                                &p_left,
                                &p_right_aligned,
                                jt,
                                &coerced_on,
                                &null_eq,
                                &flt,
                                schema,
                                None,
                                Some(num_workers),
                            ) {
                                let cost = lw
                                    .cost
                                    .saturating_add(r_aligned_cost)
                                    .saturating_add(bcast_extra);
                                candidates.push(make_candidate(
                                    flipped_aligned,
                                    cost,
                                    "HashJoin(BroadcastLeft+AlignProbe)".to_owned(),
                                    Some("flipped probe inherits parent partitioning".to_owned()),
                                ));
                            }
                        }
                    }
                }
            }
        }

        // --- Family 3: Append pre-evaluated Repartition candidates ---
        candidates.extend(repart_candidates);

        // --- Family 4: Single+Single fallback when neither hash nor broadcast is legal ---
        if candidates.is_empty() {
            let lw = engine.optimize_any_winner(left, scope, cte_env, false)?;
            let rw = engine.optimize_any_winner(right, scope, cte_env, false)?;
            let p_left = Required::partition(Partitioning::Single, num_workers, false)
                .enforce((*lw.plan).clone());
            let p_right = Required::partition(Partitioning::Single, num_workers, false)
                .enforce((*rw.plan).clone());
            let (_, _, jt, coerced_on, flt, null_eq, _) = prepare_sides(&p_left, &p_right)?;
            let raw = PhysicalPlan::HashJoin {
                build_side: Default::default(),
                left: Box::new(p_left),
                right: Box::new(p_right),
                join_type: jt,
                on: coerced_on,
                null_equals_null: null_eq,
                filter: flt,
                schema: schema.clone(),
                output_projection: None,
            };
            let single_net = CostProfile::scale_milli(
                lbytes.saturating_add(rbytes),
                profile.hash_exchange_per_byte_milli,
            );
            let cost = lw.cost.saturating_add(rw.cost).saturating_add(
                profile.hash_join_repartition_cost(single_net, rbytes, lbytes, mem_limit),
            );
            candidates.push(make_candidate(
                raw,
                cost,
                "HashJoin(Single)".to_owned(),
                None,
            ));
        }

        // Record concise legacy `EXPLAIN` choice summary once per join when `sizes.trace` is
        // enabled.
        if forced.is_none() && engine.should_record_join_explain(logical, scope) {
            let _ = engine.sizer_mut().choose_cost(
                "join distribution (exchange bytes)",
                &[
                    (
                        size::Strategy::BroadcastRight,
                        right_bcast_net
                            .map(|c| size::Cost::broadcast(c, r_est.broadcast_bytes, num_workers)),
                    ),
                    (
                        size::Strategy::BroadcastLeft,
                        broadcast_left_viable
                            .then_some(left_bcast_net)
                            .flatten()
                            .map(|c| size::Cost::broadcast(c, l_est.broadcast_bytes, num_workers)),
                    ),
                    (
                        size::Strategy::Repartition,
                        best_repart_net.map(|c| size::Cost::repartition(c, rbytes)),
                    ),
                ],
            );
        }

        Ok(candidates)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Mirrors LogicalPlan::Join fields alongside planner state"
    )]
    pub(super) fn plan_join_winner(
        &self,
        logical: &LogicalPlan,
        left: &LogicalPlan,
        right: &LogicalPlan,
        join_type: JoinType,
        on: &[(Expr, Expr)],
        filter: &Option<Expr>,
        schema: &Schema,
        num_workers: usize,
        engine: &mut search::PhysicalSearchEngine<'_, '_>,
        scope: goose_ir::memo::ScopeId,
        cte_env: search::CteEnvId,
        preferred: &[Expr],
    ) -> exn::Result<search::PhysWinner, ExecError> {
        let lprops = engine.memo_properties(logical, scope);
        let soft_req = RequiredProps::any(num_workers);
        let candidates = self.generate_join_candidates(
            logical,
            left,
            right,
            join_type,
            on,
            filter,
            schema,
            num_workers,
            engine,
            scope,
            cte_env,
            preferred,
            &soft_req,
            &lprops,
        )?;
        // When `preferred` is non-empty, price each candidate including any saved parent shuffle.
        let out_bytes = engine.demanded_size(logical, scope).est_bytes;
        let broadcast_threshold = self.config.effective_broadcast_threshold_bytes(num_workers);
        let pref_keys: Vec<PropKey> = preferred
            .iter()
            .map(|e| PropKey::from_expr(e, schema))
            .collect();
        let pref_req = if !pref_keys.is_empty() && num_workers > 1 {
            Some(RequiredProps::hash_subset(pref_keys, num_workers))
        } else {
            None
        };
        let best_idx = candidates
            .iter()
            .enumerate()
            .min_by_key(|(idx, cand)| {
                let extra = pref_req.as_ref().map_or(PhysicalCost::ZERO, |r| {
                    if cand.delivered.satisfies(r, schema, Some(&lprops)) {
                        PhysicalCost::ZERO
                    } else {
                        let parent_b = engine
                            .sizer_mut()
                            .preference_benefit()
                            .map_or(out_bytes, |b| b.min(out_bytes));
                        PhysicalCost::exchange(self.config.cost_profile.repartition_net(
                            parent_b,
                            broadcast_threshold,
                            num_workers,
                        ))
                    }
                });
                (cand.cost.saturating_add(extra), *idx)
            })
            .map(|(idx, _)| idx)
            .ok_or_else(|| ExecError::internal("Join candidate generation produced no plan"))?;
        engine.record_candidates_trace(&candidates, best_idx, schema);
        let chosen = candidates.into_iter().nth(best_idx).unwrap();
        Ok(search::PhysWinner {
            plan: Arc::new(chosen.plan),
            delivered: chosen.delivered,
            cost: chosen.cost,
        })
    }
}

type JoinKeyExtraction = (Vec<(Expr, Expr)>, Option<Expr>, Vec<bool>);

fn is_broadcast_cte_subtree(
    mut plan: &LogicalPlan,
    engine: &search::PhysicalSearchEngine<'_, '_>,
    cte_env: search::CteEnvId,
) -> bool {
    loop {
        match plan {
            LogicalPlan::CteRef { id, .. } => return engine.is_broadcast_cte(cte_env, *id),
            LogicalPlan::Filter { input, .. } | LogicalPlan::Project { input, .. } => {
                plan = input;
            }
            _ => return false,
        }
    }
}

fn extract_null_join_keys(
    join_type: JoinType,
    original: &[(Expr, Expr)],
    filter: &Expr,
    left_schema: &Schema,
    right_schema: &Schema,
) -> Option<JoinKeyExtraction> {
    if join_type == JoinType::LeftMarkIn && original.is_empty() {
        return None;
    }
    fn column_side(expr: &Expr, schema: &Schema) -> bool {
        match expr {
            Expr::Column {
                id,
                qualifier,
                name,
                ..
            } => schema
                .resolve_column(*id, qualifier.as_deref(), name)
                .is_some(),
            Expr::Cast { expr, data_type }
                if matches!(
                    (expr.get_type(), data_type),
                    (DataType::Float32, DataType::Float64) | (DataType::Int32, DataType::Int64)
                ) =>
            {
                column_side(expr, schema)
            }
            _ => false,
        }
    }
    let is_oriented = |left: &Expr, right: &Expr| {
        column_side(left, left_schema)
            && !column_side(left, right_schema)
            && column_side(right, right_schema)
            && !column_side(right, left_schema)
    };
    let mut keys = Vec::new();
    let mut residual = Vec::new();
    for term in split_conjunction(filter.clone()) {
        if let Expr::BinaryExpr {
            left,
            op: goose_ir::BinaryOp::IsNotDistinctFrom,
            right,
            ..
        } = &term
        {
            if is_oriented(left, right) {
                keys.push((left.as_ref().clone(), right.as_ref().clone()));
                continue;
            }
            if is_oriented(right, left) {
                keys.push((right.as_ref().clone(), left.as_ref().clone()));
                continue;
            }
        }
        residual.push(term);
    }
    if keys.is_empty() {
        return None;
    }
    if join_type == JoinType::LeftMarkIn {
        // LeftMarkIn reserves the last key slot for the IN membership key; insert
        // null-safe correlation domain keys before it so the membership slot stays last.
        let domain_len = original.len() - 1;
        let mut combined = Vec::with_capacity(original.len() + keys.len());
        combined.extend_from_slice(&original[..domain_len]);
        combined.extend(keys);
        combined.push(original[domain_len].clone());
        let mut flags = vec![false; domain_len];
        flags.resize(combined.len() - 1, true);
        flags.push(false);
        return Some((combined, combine_conjunction(residual), flags));
    }
    let count = original.len() + keys.len();
    let mut flags = vec![false; original.len()];
    flags.resize(count, true);
    Some((
        original.iter().cloned().chain(keys).collect(),
        combine_conjunction(residual),
        flags,
    ))
}

/// Returns whether an uncorrelated single-key `LeftMarkIn` join can hash-partition both
/// inputs on the membership key and reduce global `(right_is_empty, right_has_null)` facts
/// across the right build stage.
/// Returns whether `filter` imposes no residual restriction on membership candidates.
#[inline]
pub(crate) fn is_unfiltered_membership(filter: Option<&Expr>) -> bool {
    matches!(
        filter,
        None | Some(Expr::Literal(goose_ir::ScalarValue::Boolean(true)))
    )
}

pub(crate) fn can_partition_uncorrelated_mark_in(
    join_type: JoinType,
    on: &[(Expr, Expr)],
    filter: Option<&Expr>,
    null_equals_null: &[bool],
) -> bool {
    join_type == JoinType::LeftMarkIn
        && on.len() == 1
        && is_unfiltered_membership(filter)
        && null_equals_null.iter().all(|&flag| !flag)
}

/// The final IN key tests membership. Correlated membership partitions by its outer
/// correlation domain so all values in the same binding meet on one worker; an
/// uncorrelated single-key membership without a residual filter can partition on the
/// membership key itself and share globally reduced empty/NULL facts across workers.
pub(crate) fn distribution_keys<'a>(
    join_type: JoinType,
    on: &'a [(Expr, Expr)],
    filter: Option<&Expr>,
    null_equals_null: &[bool],
) -> &'a [(Expr, Expr)] {
    if join_type == JoinType::LeftMarkIn {
        if can_partition_uncorrelated_mark_in(join_type, on, filter, null_equals_null) {
            on
        } else {
            on.split_last().map_or(&[], |(_, domain)| domain)
        }
    } else {
        on
    }
}

/// Hash keys for joins that keep an `Int64`/`UInt64` key uncast against a float key.
///
/// An integer equals a float only when the integer is exactly representable as an
/// `f64`, so equal keys have equal `Float64` casts and hash to the same worker. Distinct
/// integers above 2^53 can share a cast, so the join that consumes these keys also
/// checks the original pairs. That residual has key semantics only for joins whose
/// filter belongs to the match condition and whose mixed keys reject NULLs.
fn float_hash_keys(
    join_type: JoinType,
    keys: &[(Expr, Expr)],
    null_equals_null: &[bool],
    left_schema: &Schema,
    right_schema: &Schema,
) -> Option<(Vec<(Expr, Expr)>, Expr)> {
    if !matches!(
        join_type,
        JoinType::Inner
            | JoinType::Left
            | JoinType::Right
            | JoinType::Full
            | JoinType::LeftSemi
            | JoinType::LeftAnti
    ) {
        return None;
    }
    // Physical batches from unattributed sources carry no table qualifier, so the
    // residual expression uses `col_ref` (`qualifier: None`) and must resolve to
    // the exact side slot even when qualifiers are stripped.
    let stripped = Schema::new(
        left_schema
            .fields
            .iter()
            .chain(&right_schema.fields)
            .map(|f| {
                let mut f = f.clone();
                f.qualifier = None;
                f
            })
            .collect(),
    );
    let bind_in_combined = |expr: &Expr, side: &Schema, offset: usize| -> Option<Expr> {
        let mut unambiguous = true;
        let rebound = goose_ir::transform_expr_up(expr.clone(), &mut |node| {
            let Expr::Column {
                id,
                ref qualifier,
                ref name,
                ..
            } = node
            else {
                return Ok(goose_ir::Transformed::no(node));
            };
            let Some(slot) = side.resolve_column(id, qualifier.as_deref(), name) else {
                unambiguous = false;
                return Ok(goose_ir::Transformed::no(node));
            };
            let field = side.field(slot);
            if stripped.resolve_column(field.column_id(), None, &field.name) != Some(offset + slot)
            {
                unambiguous = false;
                return Ok(goose_ir::Transformed::no(node));
            }
            Ok(goose_ir::Transformed::yes(goose_ir::col_ref(field)))
        })
        .ok()?
        .data;
        unambiguous.then_some(rebound)
    };
    let mut hashed = Vec::with_capacity(keys.len());
    let mut exact = Vec::new();
    for (i, (l, r)) in keys.iter().enumerate() {
        let a = l.data_type(left_schema).ok()?;
        let b = r.data_type(right_schema).ok()?;
        if a.is_wide_integer_float_pair(&b) {
            if null_equals_null.get(i).copied().unwrap_or(false) {
                return None;
            }
            let l_exact = bind_in_combined(l, left_schema, 0)?;
            let r_exact = bind_in_combined(r, right_schema, left_schema.len())?;
            exact.push(goose_ir::binary(l_exact, goose_ir::BinaryOp::Eq, r_exact));
            hashed.push((
                goose_ir::cast(l.clone(), DataType::Float64),
                goose_ir::cast(r.clone(), DataType::Float64),
            ));
        } else {
            hashed.push((l.clone(), r.clone()));
        }
    }
    Some((hashed, combine_conjunction(exact)?))
}

fn coerce_join_keys(
    on: &[(Expr, Expr)],
    left_schema: &Schema,
    right_schema: &Schema,
    join_type: Option<JoinType>,
) -> exn::Result<(Vec<(Expr, Expr)>, bool), ExecError> {
    let mut keys = Vec::with_capacity(on.len());
    let mut has_int64_float_key = false;
    for (l, r) in on {
        let a = l.data_type(left_schema).map_err(ExecError::from)?;
        let b = r.data_type(right_schema).map_err(ExecError::from)?;
        if a == b || a.is_decimal_float_pair(&b) {
            keys.push((l.clone(), r.clone()));
            continue;
        }
        let common = DataType::super_type(&a, &b)
            .ok_or_else(|| ExecError::internal(format!("Incompatible join keys {a} and {b}")))?;
        if a.is_wide_integer_float_pair(&b) {
            // Never cast Int64 to Float64: f64 loses precision for |k| > 2^53.
            has_int64_float_key = true;
            keys.push((l.clone(), r.clone()));
            continue;
        }
        if matches!(common, DataType::Decimal(..)) {
            // Keep each operand's native scale. Align the scalar representation of integers with
            // the normalized decimal keys used by mark and scalar joins.
            let exact = |e: &Expr, t: &DataType| match goose_ir::decimal::parts(t) {
                Some((p, s)) if t.is_integer() => {
                    goose_ir::cast(e.clone(), DataType::Decimal(p, s))
                }
                _ if *t == DataType::Null => goose_ir::cast(e.clone(), common.clone()),
                _ => e.clone(),
            };
            keys.push((exact(l, &a), exact(r, &b)));
            continue;
        }
        if !(a.is_integer() && b.is_integer())
            || join_type.is_some_and(JoinType::appends_subquery_value)
        {
            keys.push((
                goose_ir::cast(l.clone(), common.clone()),
                goose_ir::cast(r.clone(), common),
            ));
        } else {
            keys.push((l.clone(), r.clone()));
        }
    }
    Ok((keys, has_int64_float_key))
}

/// A filtered grouping can supply a distinct lookup domain for its peer.
fn filtered_group_keys(input: &LogicalPlan, on: &[(Expr, Expr)]) -> bool {
    let LogicalPlan::Filter { input, .. } = input else {
        return false;
    };
    let LogicalPlan::Aggregate {
        group_exprs,
        grouping_sets,
        schema,
        default_groups,
        ..
    } = input.as_ref()
    else {
        return false;
    };
    !group_exprs.is_empty()
        && grouping_sets.is_empty()
        && default_groups.is_empty()
        && (0..group_exprs.len()).all(|slot| {
            on.iter()
                .any(|(key, _)| goose_ir::properties::direct_slot(key, schema) == Some(slot))
        })
}

/// Apply a diagnostic distribution override where the join type admits it. A forced
/// broadcast replicates the smaller legal input, so an inner or right join may flip.
fn forced_join_distribution(
    policy: JoinDistribution,
    join_type: JoinType,
    can_hash: bool,
    left_bytes: u64,
    right_bytes: u64,
) -> Option<size::Strategy> {
    match policy {
        JoinDistribution::CostBased => None,
        JoinDistribution::Repartition => can_hash.then_some(size::Strategy::Repartition),
        JoinDistribution::BroadcastSmaller => {
            let right = !matches!(join_type, JoinType::Right | JoinType::Full);
            let left = matches!(join_type, JoinType::Inner | JoinType::Right);
            if left && (!right || left_bytes < right_bytes) {
                Some(size::Strategy::BroadcastLeft)
            } else {
                right.then_some(size::Strategy::BroadcastRight)
            }
        }
    }
}

/// Minimum estimated build size on the right side before overriding a bushy
/// join-on-join orientation from `JoinReorder`. Flipping away from an already
/// L2-resident build side has negligible upside and high misestimation risk.
const MIN_BUSHY_FLIP_RIGHT_BYTES: u64 = 256 * 1024;

/// Returns `true` when stripping passthrough projections/filters reveals a nested join.
fn is_join_subtree(mut plan: &LogicalPlan) -> bool {
    loop {
        match plan {
            LogicalPlan::Project { input, .. } | LogicalPlan::Filter { input, .. } => {
                plan = input;
            }
            LogicalPlan::Join { .. } => return true,
            _ => return false,
        }
    }
}

fn should_flip_local_join(
    join_type: JoinType,
    compact_groups: bool,
    left_plan: &LogicalPlan,
    right_plan: &LogicalPlan,
    left: size::PlanSizeEstimate,
    right: size::PlanSizeEstimate,
) -> bool {
    let base_cost = |build: size::PlanSizeEstimate, probe: size::PlanSizeEstimate| -> f64 {
        build.est_bytes as f64 + build.est_rows * 24.0 + probe.est_rows * 16.0
    };
    // Row-count estimates alone can make a wide relation the build side even
    // when retaining the grouped keys and measures costs less.
    let flipped = base_cost(left, right);
    let current = base_cost(right, left);
    if compact_groups {
        return flipped < current;
    }
    // Flip a general inner join (with or without a symmetric residual predicate) when
    // the left subtree has both no more estimated rows and materially lower build-side
    // byte cost. When both sides are join subtrees (bushy join already oriented by
    // JoinReorder), skip tiny L2-resident right build sides and require a decisive 3x
    // cost win to avoid flipping under chained-join cardinality uncertainty.
    if join_type == JoinType::Inner
        && left.est_rows <= right.est_rows
        && left.est_bytes < right.est_bytes
    {
        if is_join_subtree(left_plan) && is_join_subtree(right_plan) {
            return right.est_bytes >= MIN_BUSHY_FLIP_RIGHT_BYTES && flipped * 3.0 < current;
        }
        return flipped * 1.25 < current;
    }
    // A right outer join tracks matches and scans unmatched build rows.
    join_type == JoinType::Left
        && (flipped + left.est_rows * 8.0 + right.est_rows * 2.0) * 1.35 < current
}

/// A left semi join builds on its right input and probes with the preserved rows. A right
/// semi join builds the preserved rows, marks matches while streaming the right input,
/// and emits marked rows once. Reverse only when the right input has materially more
/// rows and bytes, so the retained table is smaller despite carrying the left payload.
const SEMI_BUILD_ROW_RATIO: f64 = 4.0;

/// A residual predicate keeps the left orientation, where a probe row stops at its first
/// qualifying pair and the build-side witness summary remains available.
fn should_flip_semi_join(
    join_type: JoinType,
    filter: &Option<Expr>,
    left: size::PlanSizeEstimate,
    right: size::PlanSizeEstimate,
) -> bool {
    join_type == JoinType::LeftSemi
        && filter.is_none()
        && left.est_rows * SEMI_BUILD_ROW_RATIO < right.est_rows
        && left.est_bytes < right.est_bytes
}

// A flipped join evaluates residuals against probe followed by build. Give colliding
// names distinct internal slots, then restore the caller's exact positional schema.
#[expect(
    clippy::too_many_arguments,
    reason = "Preserves the complete physical join specification during a flip"
)]
fn flip_join(
    left: &PhysicalPlan,
    right: &PhysicalPlan,
    kind: JoinType,
    on: &[(Expr, Expr)],
    null_equals_null: &[bool],
    filter: &Option<Expr>,
    schema: &Schema,
    output_projection: Option<&(Vec<usize>, Vec<usize>)>,
    broadcast_workers: Option<usize>,
) -> Option<PhysicalPlan> {
    let ls = left.schema();
    let rs = right.schema();
    let unique_names = |s: &Schema| {
        s.fields
            .iter()
            .map(|f| &f.name)
            .collect::<HashSet<_>>()
            .len()
            == s.len()
    };
    let unique_bound_ids = |s: &Schema| {
        s.fields.iter().all(|f| f.column_id().is_bound())
            && s.fields
                .iter()
                .map(goose_ir::Field::column_id)
                .collect::<HashSet<_>>()
                .len()
                == s.len()
    };
    let disjoint_bound_ids = |a: &Schema, b: &Schema| {
        let ids: HashSet<_> = a.fields.iter().map(goose_ir::Field::column_id).collect();
        b.fields.iter().all(|f| !ids.contains(&f.column_id()))
    };
    let semi = kind == JoinType::LeftSemi;
    // Input columns that form the caller's positional output.
    let (l_idxs, r_idxs) = output_projection.cloned().unwrap_or_else(|| {
        let r_idxs = if semi {
            Vec::new()
        } else {
            (0..rs.len()).collect()
        };
        ((0..ls.len()).collect(), r_idxs)
    });
    let can_disambiguate = (unique_names(&ls) && unique_names(&rs))
        || (unique_bound_ids(&ls) && unique_bound_ids(&rs) && disjoint_bound_ids(&ls, &rs));
    if !can_disambiguate || schema.len() != l_idxs.len() + r_idxs.len() {
        return None;
    }
    let mut taken: HashSet<_> = ls
        .fields
        .iter()
        .chain(&rs.fields)
        .map(|f| f.name.clone())
        .collect();
    let mut build_schema = ls.clone();
    let mut seen_build = HashSet::with_capacity(ls.len());
    for (i, f) in build_schema.fields.iter_mut().enumerate() {
        if !seen_build.insert(f.name.clone()) {
            let mut name = format!("__build_{i}");
            while !taken.insert(name.clone()) {
                name.push('_');
            }
            f.name = name.clone();
            seen_build.insert(name);
        }
    }
    let mut probe_schema = rs.clone();
    // Only a residual sees both inputs of a semi join, which outputs build columns.
    let disjoint_names = !semi || filter.is_some();
    let mut seen_probe = HashSet::with_capacity(rs.len());
    for (i, f) in probe_schema.fields.iter_mut().enumerate() {
        let collides_build = disjoint_names && seen_build.contains(&f.name);
        if collides_build || !seen_probe.insert(f.name.clone()) {
            let mut name = format!("__probe_{i}");
            while !taken.insert(name.clone()) {
                name.push('_');
            }
            f.name = name.clone();
            seen_probe.insert(name);
        }
    }
    let renamed_left = if build_schema == ls {
        left.clone()
    } else {
        PhysicalPlan::Project {
            input: Box::new(left.clone()),
            exprs: ls.fields.iter().map(goose_ir::col_ref).collect(),
            schema: build_schema.clone(),
        }
    };
    let probe = if probe_schema == rs {
        right.clone()
    } else {
        PhysicalPlan::Project {
            input: Box::new(right.clone()),
            exprs: rs.fields.iter().map(goose_ir::col_ref).collect(),
            schema: probe_schema.clone(),
        }
    };
    let rename = |e: &Expr, from: &Schema, to: &Schema| {
        goose_ir::transform_expr_up_opt(e.clone(), &mut |node| {
            if matches!(node, Expr::Column { .. }) {
                let i = goose_ir::properties::column_slot(&node, from)?;
                return Some(goose_ir::Transformed::yes(goose_ir::col_ref(to.field(i))));
            }
            Some(goose_ir::Transformed::no(node))
        })
        .map(|v| v.data)
    };
    let on = on
        .iter()
        .map(|(l, r)| {
            Some((
                rename(r, &rs, &probe_schema)?,
                if build_schema == ls {
                    l.clone()
                } else {
                    rename(l, &ls, &build_schema)?
                },
            ))
        })
        .collect::<Option<Vec<_>>>()?;
    let restored = build_schema.merge(&probe_schema);
    let residual = match filter {
        Some(f) => Some(rename(f, &ls.merge(&rs), &restored)?),
        None => None,
    };
    if semi {
        // Each build row is emitted by the one table that owns it, so the caller keeps
        // the build partitioned. The output is exactly the build columns. When build
        // columns were disambiguated with internal `__build_i` names, wrap the join in
        // a restoring Project so downstream `prune_join_outputs` cannot expose them.
        let join_schema = if build_schema == ls {
            schema.clone()
        } else {
            Schema::new(
                l_idxs
                    .iter()
                    .map(|&i| build_schema.field(i).clone())
                    .collect(),
            )
        };
        let join = PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(probe),
            right: Box::new(renamed_left),
            join_type: JoinType::RightSemi,
            on,
            null_equals_null: null_equals_null.to_vec(),
            filter: residual,
            schema: join_schema,
            output_projection: Some((Vec::new(), l_idxs.clone())),
        };
        if build_schema == ls {
            return Some(join);
        }
        let exprs = l_idxs
            .iter()
            .map(|&i| goose_ir::col_ref(build_schema.field(i)))
            .collect();
        return Some(PhysicalPlan::Project {
            input: Box::new(join),
            exprs,
            schema: schema.clone(),
        });
    }
    // Committed co-partitioned inputs already give each build row a single owner.
    let build = match broadcast_workers {
        Some(workers) => Required::partition(Partitioning::Broadcast, workers, false)
            .enforce_distribution(renamed_left),
        None => renamed_left,
    };
    // A pruned join keeps only the columns its restoring projection reads.
    let (join_schema, join_projection) = match output_projection {
        Some(_) => (
            Schema::new(
                r_idxs
                    .iter()
                    .map(|&i| probe_schema.field(i).clone())
                    .chain(l_idxs.iter().map(|&i| build_schema.field(i).clone()))
                    .collect(),
            ),
            Some((r_idxs.clone(), l_idxs.clone())),
        ),
        None => (probe_schema.merge(&build_schema), None),
    };
    let join = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(probe),
        right: Box::new(build),
        join_type: match kind {
            JoinType::Right => JoinType::Left,
            JoinType::Left => JoinType::Right,
            JoinType::Inner => JoinType::Inner,
            _ => return None,
        },
        on,
        null_equals_null: null_equals_null.to_vec(),
        filter: residual,
        schema: join_schema,
        output_projection: join_projection,
    };
    let exprs = l_idxs
        .iter()
        .copied()
        .chain(r_idxs.iter().map(|&i| ls.len() + i))
        .map(|i| goose_ir::col_ref(restored.field(i)))
        .collect();
    Some(PhysicalPlan::Project {
        input: Box::new(join),
        exprs,
        schema: schema.clone(),
    })
}

/// Reverses the hash build of a join whose inputs are already co-partitioned, keeping
/// the caller's positional schema. The left semi form requires no residual, matching
/// the planner's semi flip; witness and membership builds keep their dedicated left build.
pub(crate) fn swap_build_side(join: &PhysicalPlan) -> Option<PhysicalPlan> {
    let PhysicalPlan::HashJoin {
        build_side: BuildSide::Right,
        left,
        right,
        join_type,
        on,
        null_equals_null,
        filter,
        schema,
        output_projection,
    } = join
    else {
        return None;
    };
    let supported = match join_type {
        JoinType::Inner | JoinType::Left => true,
        JoinType::LeftSemi => filter.is_none(),
        _ => false,
    };
    if !supported || on.is_empty() {
        return None;
    }
    flip_join(
        left,
        right,
        *join_type,
        on,
        null_equals_null,
        filter,
        schema,
        output_projection.as_ref(),
        None,
    )
}

/// Resolve a parent's preferred distribution keys onto the probe side of a join
/// when the opposite side is expected to broadcast, so the probe's partitioning
/// passes straight through to the parent without an extra exchange.
#[expect(
    clippy::too_many_arguments,
    reason = "Maps join-output preferences onto a probe child with domain-skew validation"
)]
fn map_preferred_to_join_side(
    preferred: &[Expr],
    join_type: JoinType,
    to_left: bool,
    l_schema: &Schema,
    r_schema: &Schema,
    out_schema: &Schema,
    on: &[(Expr, Expr)],
    probe_plan: &LogicalPlan,
    sizes: &size::PlanSizer,
    num_workers: usize,
) -> Vec<Expr> {
    if preferred.is_empty() || join_type == JoinType::Full {
        return Vec::new();
    }
    if to_left && matches!(join_type, JoinType::Right | JoinType::RightSemi) {
        return Vec::new();
    }
    if !to_left
        && !matches!(
            join_type,
            JoinType::Inner | JoinType::Right | JoinType::RightSemi
        )
    {
        return Vec::new();
    }
    let probe_schema = if to_left { l_schema } else { r_schema };
    let mut mapped = Vec::new();
    let mut dropped_any = false;
    for pref in preferred {
        let Some(out_slot) = goose_ir::properties::column_slot(pref, out_schema) else {
            dropped_any = true;
            continue;
        };
        let candidate = if to_left {
            if out_slot < l_schema.len() {
                Some(goose_ir::col_ref(l_schema.field(out_slot)))
            } else if join_type == JoinType::Inner {
                let r_slot = out_slot - l_schema.len();
                on.iter().find_map(|(l, r)| {
                    (goose_ir::properties::column_slot(r, r_schema) == Some(r_slot)
                        && goose_ir::properties::column_slot(l, l_schema).is_some()
                        && l.data_type(l_schema)
                            .ok()
                            .is_some_and(|lt| r.data_type(r_schema).ok() == Some(lt)))
                    .then(|| l.clone())
                })
            } else {
                None
            }
        } else if join_type == JoinType::RightSemi {
            r_schema.fields.get(out_slot).map(goose_ir::col_ref)
        } else if out_slot >= l_schema.len() {
            let r_slot = out_slot - l_schema.len();
            r_schema.fields.get(r_slot).map(goose_ir::col_ref)
        } else if join_type == JoinType::Inner {
            on.iter().find_map(|(l, r)| {
                (goose_ir::properties::column_slot(l, l_schema) == Some(out_slot)
                    && goose_ir::properties::column_slot(r, r_schema).is_some()
                    && l.data_type(l_schema)
                        .ok()
                        .is_some_and(|lt| r.data_type(r_schema).ok() == Some(lt)))
                .then(|| r.clone())
            })
        } else {
            None
        };
        match candidate {
            Some(expr) => {
                if !mapped.contains(&expr) {
                    mapped.push(expr);
                }
            }
            None => dropped_any = true,
        }
    }
    if mapped.is_empty() {
        return Vec::new();
    }
    // Dropping a parent key narrows the partition domain; guard against routing a
    // probe subtree onto a low-NDV column such as a boolean or small enum.
    if dropped_any {
        let min_ndv = (num_workers as u64).saturating_mul(8).max(64);
        let mut ndv = 1u64;
        for expr in &mapped {
            let Ok(dt) = expr.data_type(probe_schema) else {
                return Vec::new();
            };
            let Some(domain) = sizes.preferred_key_domain(probe_plan, expr, &dt) else {
                return Vec::new();
            };
            ndv = ndv.saturating_mul(domain);
        }
        if ndv < min_ndv {
            return Vec::new();
        }
    }
    mapped
}

/// Resolve the ordered equi-join key indices whose join output columns match the
/// parent's preferred partitioning, along with whether repartitioning onto that
/// subset is safe from key-skew (`true` for full-width matches or high-NDV subsets).
#[expect(
    clippy::too_many_arguments,
    reason = "Matches plan_join schemas and sizing context without introducing a one-off wrapper"
)]
fn preferred_join_indices(
    preferred: &[Expr],
    exchange_keys: &[(Expr, Expr)],
    join_type: JoinType,
    l_schema: &Schema,
    r_schema: &Schema,
    out_schema: &Schema,
    left: &LogicalPlan,
    right: &LogicalPlan,
    sizes: &size::PlanSizer,
    num_workers: usize,
) -> Option<(Vec<usize>, bool)> {
    let mut sub_idx = Vec::new();
    for pref in preferred {
        let Some(out_slot) = goose_ir::properties::column_slot(pref, out_schema) else {
            continue;
        };
        let matched = if join_type == JoinType::RightSemi {
            (out_slot < r_schema.len())
                .then_some(out_slot)
                .and_then(|r_slot| {
                    exchange_keys.iter().position(|(_, r)| {
                        goose_ir::properties::column_slot(r, r_schema) == Some(r_slot)
                    })
                })
        } else if join_type == JoinType::Right {
            out_slot.checked_sub(l_schema.len()).and_then(|r_slot| {
                exchange_keys.iter().position(|(_, r)| {
                    goose_ir::properties::column_slot(r, r_schema) == Some(r_slot)
                })
            })
        } else if out_slot < l_schema.len() {
            exchange_keys
                .iter()
                .position(|(l, _)| goose_ir::properties::column_slot(l, l_schema) == Some(out_slot))
        } else if join_type == JoinType::Inner {
            let r_slot = out_slot - l_schema.len();
            exchange_keys
                .iter()
                .position(|(_, r)| goose_ir::properties::column_slot(r, r_schema) == Some(r_slot))
        } else {
            None
        };
        if let Some(i) = matched
            && !sub_idx.contains(&i)
        {
            sub_idx.push(i);
        }
    }
    if sub_idx.is_empty() {
        return None;
    }
    if sub_idx.len() == exchange_keys.len() {
        return Some((sub_idx, true));
    }
    let min_ndv = (num_workers as u64).saturating_mul(8).max(64);
    let mut ndv = 1u64;
    let mut allow_repart = true;
    for &i in &sub_idx {
        let (plan, key, key_schema) = if matches!(join_type, JoinType::Right | JoinType::RightSemi)
        {
            (right, &exchange_keys[i].1, r_schema)
        } else {
            (left, &exchange_keys[i].0, l_schema)
        };
        let Ok(dt) = key.data_type(key_schema) else {
            allow_repart = false;
            break;
        };
        let Some(domain) = sizes.preferred_key_domain(plan, key, &dt) else {
            allow_repart = false;
            break;
        };
        ndv = ndv.saturating_mul(domain);
    }
    if ndv < min_ndv {
        allow_repart = false;
    }
    Some((sub_idx, allow_repart))
}
