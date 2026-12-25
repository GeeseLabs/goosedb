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

use std::collections::HashMap;
use std::sync::Arc;

use goose_ir::AsofJoinSpec;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Partitioning;
use goose_ir::Schema;
use goose_ir::combine_conjunction;
use goose_ir::properties::LogicalProperties;

use super::CostProfile;
use super::PhysicalCost;
use super::PhysicalPlan;
use super::PhysicalPlanner;
use super::PropKey;
use super::RequiredProps;
use super::build_side;
use super::join_keys::FlipJoinSpec;
use super::join_keys::JoinPrefCtx;
use super::join_keys::MIN_BUSHY_FLIP_RIGHT_BYTES;
pub(crate) use super::join_keys::can_partition_uncorrelated_mark_in;
use super::join_keys::coerce_join_keys;
pub(crate) use super::join_keys::distribution_keys;
use super::join_keys::extract_null_join_keys;
use super::join_keys::filtered_group_keys;
use super::join_keys::flip_join;
use super::join_keys::float_hash_keys;
use super::join_keys::forced_join_distribution;
use super::join_keys::is_broadcast_cte_subtree;
use super::join_keys::is_join_subtree;
pub(crate) use super::join_keys::is_unfiltered_membership;
use super::join_keys::map_preferred_to_join_side;
use super::join_keys::preferred_join_indices;
use super::join_keys::should_flip_local_join;
use super::join_keys::should_flip_semi_join;
pub(crate) use super::join_keys::swap_build_side;
use super::prop_model;
use super::properties;
use super::properties::Delivered;
use super::properties::Required;
use super::search;
use super::search::SearchCtx;
use super::size;
use crate::error::ExecError;

/// Borrowed logical join specification passed to join candidate planning.
#[derive(Clone, Copy)]
pub(super) struct JoinNode<'a> {
    pub(super) logical: &'a LogicalPlan,
    pub(super) left: &'a LogicalPlan,
    pub(super) right: &'a LogicalPlan,
    pub(super) join_type: JoinType,
    pub(super) on: &'a [(Expr, Expr)],
    pub(super) filter: &'a Option<Expr>,
    pub(super) schema: &'a Schema,
}

/// Borrowed logical ASOF join specification.
#[derive(Clone, Copy)]
pub(super) struct AsofJoinNode<'a> {
    pub(super) left: &'a LogicalPlan,
    pub(super) right: &'a LogicalPlan,
    pub(super) asof: &'a AsofJoinSpec,
    pub(super) on: &'a [(Expr, Expr)],
    pub(super) schema: &'a Schema,
}

impl PhysicalPlanner<'_> {
    pub(super) fn plan_asof_join(
        &self,
        node: AsofJoinNode<'_>,
        engine: &mut search::PhysicalSearchEngine<'_, '_>,
        ctx: SearchCtx<'_>,
    ) -> exn::Result<(PhysicalPlan, PhysicalCost), ExecError> {
        let AsofJoinNode {
            left,
            right,
            asof,
            on,
            schema,
        } = node;
        let SearchCtx {
            workers,
            scope,
            cte_env,
            ..
        } = ctx;
        let AsofJoinSpec {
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
                .filter_map(|key| goose_ir::properties::column_slot(key, &build_schema))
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
    fn plan_join_input(
        &self,
        logical: &LogicalPlan,
        required: &[Expr],
        benefit: Option<u64>,
        engine: &mut search::PhysicalSearchEngine<'_, '_>,
        ctx: SearchCtx<'_>,
    ) -> exn::Result<(PhysicalPlan, PhysicalCost), ExecError> {
        let SearchCtx {
            workers,
            scope,
            cte_env,
            ..
        } = ctx;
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
                    Some(PhysicalCost::exchange(bytes)),
                ),
                (
                    size::Strategy::JoinKeyGrouping,
                    provided.then_some(PhysicalCost::exchange(0)),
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
    pub(super) fn generate_join_candidates(
        &self,
        node: JoinNode<'_>,
        engine: &mut search::PhysicalSearchEngine<'_, '_>,
        ctx: SearchCtx<'_>,
        req: &RequiredProps,
        lprops: &LogicalProperties,
    ) -> exn::Result<Vec<search::OperatorCandidate>, ExecError> {
        let JoinNode {
            logical,
            left,
            right,
            join_type,
            on,
            filter,
            schema,
        } = node;
        let SearchCtx {
            workers: num_workers,
            scope,
            cte_env,
            preferred,
        } = ctx;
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
                        FlipJoinSpec {
                            kind: eff_join_type,
                            on: &coerced_on,
                            null_equals_null,
                            filter: &filter_rem,
                            schema,
                            output_projection: None,
                            broadcast_workers: Some(num_workers),
                        },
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
                    JoinPrefCtx {
                        join_type: eff_join_type,
                        l_schema: &l_logical_schema,
                        r_schema: &r_logical_schema,
                        out_schema: schema,
                        num_workers,
                    },
                    (left, right),
                    engine.sizer_mut(),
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
                let (mut p_left, l_cost) =
                    self.plan_join_input(left, l_pref, Some(lbytes), engine, ctx)?;
                let (mut p_right, r_cost) =
                    self.plan_join_input(right, r_pref, Some(rbytes), engine, ctx)?;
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
                        JoinPrefCtx {
                            join_type: jt,
                            l_schema: &ls,
                            r_schema: &rs,
                            out_schema: schema,
                            num_workers,
                        },
                        (left, right),
                        sizes,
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
                        properties::LookaheadSpec {
                            lbytes,
                            rbytes,
                            preferred_indices: &pref_idx,
                            allow_preferred_repartition: allow_pref_repart,
                            parent_exchange_bytes: step2_bytes,
                        },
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
                        FlipJoinSpec {
                            kind: jt,
                            on: &coerced_on,
                            null_equals_null: &null_eq,
                            filter: &flt,
                            schema,
                            output_projection: None,
                            broadcast_workers: None,
                        },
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
                    true,
                    JoinPrefCtx {
                        join_type: eff_join_type,
                        l_schema: &l_logical_schema,
                        r_schema: &r_logical_schema,
                        out_schema: schema,
                        num_workers,
                    },
                    logical_hash_keys,
                    left,
                    engine.sizer_mut(),
                );
                if !mapped.is_empty() {
                    let l_ben = parent_benefit.map_or(lbytes, |b| b.min(lbytes));
                    let (p_left_aligned, l_aligned_cost) =
                        self.plan_join_input(left, &mapped, Some(l_ben), engine, ctx)?;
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
                FlipJoinSpec {
                    kind: jt,
                    on: &coerced_on,
                    null_equals_null: &null_eq,
                    filter: &flt,
                    schema,
                    output_projection: None,
                    broadcast_workers: Some(num_workers),
                },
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
                        false,
                        JoinPrefCtx {
                            join_type: eff_join_type,
                            l_schema: &l_logical_schema,
                            r_schema: &r_logical_schema,
                            out_schema: schema,
                            num_workers,
                        },
                        logical_hash_keys,
                        right,
                        engine.sizer_mut(),
                    );
                    if !mapped.is_empty() {
                        let r_ben = parent_benefit.map_or(rbytes, |b| b.min(rbytes));
                        let (p_right_aligned, r_aligned_cost) =
                            self.plan_join_input(right, &mapped, Some(r_ben), engine, ctx)?;
                        if !matches!(p_right_aligned, PhysicalPlan::Exchange { .. }) {
                            let (_, _, jt, coerced_on, flt, null_eq, _) =
                                prepare_sides(&p_left, &p_right_aligned)?;
                            if let Some(flipped_aligned) = flip_join(
                                &p_left,
                                &p_right_aligned,
                                FlipJoinSpec {
                                    kind: jt,
                                    on: &coerced_on,
                                    null_equals_null: &null_eq,
                                    filter: &flt,
                                    schema,
                                    output_projection: None,
                                    broadcast_workers: Some(num_workers),
                                },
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
                        right_bcast_net.map(|c| {
                            PhysicalCost::broadcast(c, r_est.broadcast_bytes, num_workers)
                        }),
                    ),
                    (
                        size::Strategy::BroadcastLeft,
                        broadcast_left_viable
                            .then_some(left_bcast_net)
                            .flatten()
                            .map(|c| {
                                PhysicalCost::broadcast(c, l_est.broadcast_bytes, num_workers)
                            }),
                    ),
                    (
                        size::Strategy::Repartition,
                        best_repart_net.map(|c| PhysicalCost::repartition(c, rbytes)),
                    ),
                ],
            );
        }

        Ok(candidates)
    }

    pub(super) fn plan_join_winner(
        &self,
        node: JoinNode<'_>,
        engine: &mut search::PhysicalSearchEngine<'_, '_>,
        ctx: SearchCtx<'_>,
    ) -> exn::Result<search::PhysWinner, ExecError> {
        let JoinNode {
            logical, schema, ..
        } = node;
        let SearchCtx {
            workers: num_workers,
            scope,
            preferred,
            ..
        } = ctx;
        let lprops = engine.memo_properties(logical, scope);
        let soft_req = RequiredProps::any(num_workers);
        let candidates = self.generate_join_candidates(node, engine, ctx, &soft_req, &lprops)?;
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
