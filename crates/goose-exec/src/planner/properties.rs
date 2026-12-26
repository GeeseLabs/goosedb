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

//! Required and delivered physical properties for one implementation of a logical group.

use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Partitioning;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::col;
use goose_ir::col_ref;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::OrderKey;
use goose_ir::properties::UniqueKeySet;
use goose_ir::properties::column_slot as column_index;
use goose_ir::properties::column_slot;

use super::PhysicalCost;
use super::PhysicalPlan as P;
use super::PhysicalPlan;
use super::filter_lineage::LineageUse;
use super::filter_lineage::filter_origin;
pub(crate) use super::filter_lineage::join_input_slots;
use super::hash_or_single_partitioning;
use super::size;
use crate::operators::hash_agg::HashAggMode;

type TypedKeys = Vec<(Expr, DataType)>;

/// Ordered, typed hash keys name the worker that owns each matching row.
#[derive(Clone, Debug, PartialEq)]
pub enum Distribution {
    Any,
    Single,
    Broadcast,
    // Each hash position can have several provably equal output columns.
    Hash(Vec<TypedKeys>, usize),
}

fn canonical_column(schema: &Schema, index: usize) -> Option<Expr> {
    let field = schema.fields.get(index)?;
    let expr = if field.column_id().is_bound() {
        col_ref(field)
    } else {
        col(&field.name)
    };
    (column_index(&expr, schema) == Some(index)).then_some(expr)
}

fn typed_keys(exprs: &[Expr], schema: &Schema) -> Option<TypedKeys> {
    exprs
        .iter()
        .map(|e| {
            let e = match e {
                Expr::Column { .. } => canonical_column(schema, column_index(e, schema)?)?,
                _ => e.clone(),
            };
            let data_type = e.data_type(schema).ok()?;
            Some((e, data_type))
        })
        .collect()
}

impl Distribution {
    pub fn from_partition(part: &Partitioning, schema: &Schema) -> Self {
        match part {
            Partitioning::Single => Distribution::Single,
            Partitioning::Broadcast => Distribution::Broadcast,
            Partitioning::Hash(keys, n) if !keys.is_empty() => typed_keys(keys, schema)
                .map_or(Distribution::Any, |keys| {
                    Distribution::Hash(keys.into_iter().map(|k| vec![k]).collect(), *n)
                }),
            _ => Distribution::Any,
        }
    }

    pub(crate) fn remap_for_consumer(self, producer: &Schema, consumer: &Schema) -> Self {
        if producer == consumer {
            return self;
        }
        let Distribution::Hash(classes, n) = self else {
            return self;
        };
        let slots = goose_ir::properties::cte_replay_slots(producer, consumer);
        let mut producer_to_consumer = vec![None; producer.len()];
        for (c_idx, src) in slots.into_iter().enumerate() {
            if let Some(p_idx) = src {
                producer_to_consumer[p_idx] = Some(c_idx);
            }
        }
        let mut out_classes = Vec::with_capacity(classes.len());
        for class in classes {
            let mut remapped = Vec::with_capacity(class.len());
            for (expr, dt) in class {
                let mapped = goose_ir::transform_expr_up_opt(expr, &mut |e| {
                    if matches!(e, Expr::Column { .. }) {
                        let p_slot = column_index(&e, producer)?;
                        let c_slot = producer_to_consumer.get(p_slot).copied().flatten()?;
                        Some(goose_ir::Transformed::yes(canonical_column(
                            consumer, c_slot,
                        )?))
                    } else {
                        Some(goose_ir::Transformed::no(e))
                    }
                })
                .map(|t| t.data);
                if let Some(expr) = mapped {
                    remapped.push((expr, dt));
                }
            }
            if remapped.is_empty() {
                return Distribution::Any;
            }
            out_classes.push(remapped);
        }
        Distribution::Hash(out_classes, n)
    }

    pub fn colocates(&self, schema: &Schema, keys: &Partitioning, subset: bool) -> bool {
        *self == Distribution::Single || self.satisfies(schema, keys, subset)
    }

    pub fn satisfies(&self, schema: &Schema, part: &Partitioning, allow_subset: bool) -> bool {
        match (part, self) {
            (Partitioning::Single, Distribution::Single)
            | (Partitioning::Broadcast, Distribution::Broadcast)
            | (Partitioning::Hash(_, 1), Distribution::Single) => true,
            (Partitioning::Hash(req, w), Distribution::Hash(cur, n)) if w == n => {
                typed_keys(req, schema).is_some_and(|keys| {
                    if allow_subset {
                        self.positions(&keys, *w).is_some()
                    } else {
                        keys.len() == cur.len()
                            && cur
                                .iter()
                                .zip(&keys)
                                .all(|(class, key)| class.contains(key))
                    }
                })
            }
            _ => false,
        }
    }

    fn positions(&self, required: &[(Expr, DataType)], workers: usize) -> Option<Vec<usize>> {
        let Distribution::Hash(classes, n) = self else {
            return None;
        };
        if *n != workers || classes.is_empty() {
            return None;
        }
        classes
            .iter()
            .map(|class| required.iter().position(|key| class.contains(key)))
            .collect()
    }
}

fn remap<I: IntoIterator<Item = usize>>(
    input: Distribution,
    mut positions: impl FnMut(&Expr) -> I,
    output: &Schema,
) -> Distribution {
    let Distribution::Hash(keys, n) = input else {
        return input;
    };
    let mut mapped = Vec::with_capacity(keys.len());
    for class in keys {
        let mut alternatives = Vec::new();
        for (key, ty) in class {
            for i in positions(&key) {
                if output.fields.get(i).is_some_and(|f| f.data_type == ty)
                    && let Some(expr) = canonical_column(output, i)
                {
                    let candidate = (expr, ty.clone());
                    if !alternatives.contains(&candidate) {
                        alternatives.push(candidate);
                    }
                }
            }
        }
        if alternatives.is_empty() {
            return Distribution::Any;
        }
        mapped.push(alternatives);
    }
    Distribution::Hash(mapped, n)
}

pub fn hash_partitioning(plan: &P) -> Option<Partitioning> {
    match delivered_distribution(plan) {
        Distribution::Hash(keys, n) if !keys.is_empty() => Some(Partitioning::Hash(
            keys.into_iter()
                .filter_map(|class| class.into_iter().next().map(|(e, _)| e))
                .collect(),
            n,
        )),
        Distribution::Single
        | Distribution::Broadcast
        | Distribution::Any
        | Distribution::Hash(_, _) => None,
    }
}

pub fn delivered_distribution(plan: &P) -> Distribution {
    distribution_from_children(plan, |_, child| delivered_distribution(child))
}

/// Derive a node's layout from its actual child layouts. The stage dispatcher
/// supplies the committed or inlined sources after adaptive decisions.
pub(crate) fn distribution_from_children(
    plan: &P,
    mut child: impl FnMut(usize, &P) -> Distribution,
) -> Distribution {
    let derived = match plan {
        P::Exchange { partitioning, .. }
        | P::CteRef {
            partitioning: Some(partitioning),
            ..
        } => {
            return Distribution::from_partition(partitioning, &plan.schema());
        }
        P::Filter { input, .. }
        | P::Window { input, .. }
        | P::Sort { input, .. }
        | P::TopN { input, .. }
        | P::Limit { input, .. }
        | P::Distinct { input, .. } => child(0, input),
        P::WithCtes { ctes, body } => child(ctes.len(), body),
        P::Project {
            input,
            exprs,
            schema,
        } => {
            let source = input.schema();
            let mut projected = goose_ir::properties::projected_slots(exprs, &source, schema);
            let delivery = child(0, input);
            match delivery {
                Distribution::Hash(classes, n) => {
                    let mut mapped = Vec::with_capacity(classes.len());
                    for class in classes {
                        let mut alternatives = Vec::new();
                        for (key, ty) in class {
                            if let Some(src_slot) = column_index(&key, &source) {
                                if let Some(out) = projected(src_slot)
                                    && schema.fields.get(out).is_some_and(|f| f.data_type == ty)
                                    && let Some(expr) = canonical_column(schema, out)
                                {
                                    let candidate = (expr, ty.clone());
                                    if !alternatives.contains(&candidate) {
                                        alternatives.push(candidate);
                                    }
                                }
                            } else if let Some(expr) =
                                goose_ir::transform_expr_up_opt(key, &mut |node| {
                                    if matches!(node, Expr::Column { .. }) {
                                        let src_slot = column_index(&node, &source)?;
                                        let out = projected(src_slot)?;
                                        if schema.fields.get(out)?.data_type
                                            != source.field(src_slot).data_type
                                        {
                                            return None;
                                        }
                                        Some(goose_ir::Transformed::yes(canonical_column(
                                            schema, out,
                                        )?))
                                    } else {
                                        Some(goose_ir::Transformed::no(node))
                                    }
                                })
                                .map(|t| t.data)
                            {
                                let candidate = (expr, ty);
                                if !alternatives.contains(&candidate) {
                                    alternatives.push(candidate);
                                }
                            }
                        }
                        if alternatives.is_empty() {
                            return Distribution::Any;
                        }
                        mapped.push(alternatives);
                    }
                    Distribution::Hash(mapped, n)
                }
                other => other,
            }
        }
        P::Expand {
            input,
            projections,
            schema,
        } => {
            let source = input.schema();
            let common_slot = |key: &Expr| -> Option<usize> {
                let src_slot = column_index(key, &source)?;
                let first = projections.first()?;
                let out_slot = first
                    .iter()
                    .position(|e| column_index(e, &source) == Some(src_slot))?;
                projections
                    .iter()
                    .all(|set| {
                        set.get(out_slot).and_then(|e| column_index(e, &source)) == Some(src_slot)
                    })
                    .then_some(out_slot)
            };
            remap(child(0, input), common_slot, schema)
        }
        P::HashAgg {
            input,
            group_exprs,
            schema,
            mode,
            ..
        } if !matches!(
            mode,
            HashAggMode::RollupPartial(_)
                | HashAggMode::RollupPrunedPartial(_)
                | HashAggMode::Rollup
        ) =>
        {
            let keys = typed_keys(group_exprs, &input.schema()).unwrap_or_default();
            remap(
                child(0, input),
                |k| keys.iter().position(|(g, _)| g == k),
                schema,
            )
        }
        P::HashJoin {
            left,
            right,
            output_projection,
            schema,
            ..
        }
        | P::AsofJoin {
            left,
            right,
            output_projection,
            schema,
            ..
        } => {
            let (right_owner, pairs) = match plan {
                P::HashJoin {
                    join_type: JoinType::Full,
                    ..
                } => return Distribution::Any,
                P::HashJoin {
                    join_type: JoinType::Inner,
                    on,
                    ..
                } => (false, on.as_slice()),
                P::HashJoin {
                    join_type: JoinType::Right | JoinType::RightSemi,
                    ..
                } => (true, &[][..]),
                _ => (false, &[][..]),
            };
            let owner = if right_owner { right } else { left };
            let delivery = child(usize::from(right_owner), owner);
            if !matches!(delivery, Distribution::Hash(..)) {
                return if delivery == Distribution::Broadcast {
                    Distribution::Any
                } else {
                    delivery
                };
            }
            let (ls, rs) = (left.schema(), right.schema());
            let source = if right_owner { &rs } else { &ls };
            let equal: Vec<_> =
                goose_ir::properties::equal_key_slots(pairs, &[], &ls, &rs).collect();
            remap(
                delivery,
                |key| {
                    let source_slot = column_index(key, source);
                    (0..schema.len())
                        .filter(|&out| {
                            let (l, r) = if matches!(
                                plan,
                                P::HashJoin {
                                    join_type: JoinType::RightSemi,
                                    ..
                                }
                            ) && output_projection.is_none()
                            {
                                (None, Some(out))
                            } else {
                                join_input_slots(out, ls.len(), output_projection.as_ref())
                            };
                            source_slot.is_some_and(|i| {
                                if right_owner {
                                    r == Some(i)
                                } else {
                                    l == Some(i)
                                        || equal.iter().any(|&(a, b)| a == i && r == Some(b))
                                }
                            })
                        })
                        .collect::<Vec<_>>()
                },
                schema,
            )
        }
        P::Union { inputs, schema } => {
            let mut branches = inputs.iter().enumerate().map(|(i, p)| {
                let source = p.schema();
                remap(child(i, p), |k| column_index(k, &source), schema)
            });
            let Some(first) = branches.next() else {
                return Distribution::Any;
            };
            match first {
                Distribution::Hash(mut classes, workers) => {
                    for branch in branches {
                        let Distribution::Hash(other, other_workers) = branch else {
                            return Distribution::Any;
                        };
                        if other_workers != workers || other.len() != classes.len() {
                            return Distribution::Any;
                        }
                        for (acc, rhs) in classes.iter_mut().zip(&other) {
                            acc.retain(|k| rhs.contains(k));
                            if acc.is_empty() {
                                return Distribution::Any;
                            }
                        }
                    }
                    Distribution::Hash(classes, workers)
                }
                other => {
                    if branches.all(|b| b == other) {
                        other
                    } else {
                        Distribution::Any
                    }
                }
            }
        }
        _ => Distribution::Any,
    };
    // Only a replicated input boundary proves a build is resident on all workers.
    // A downstream operator can depend on local partition contents or row order.
    if derived == Distribution::Broadcast {
        Distribution::Any
    } else {
        derived
    }
}

/// Layout a unary operator needs from its input to complete its groups or
/// partitions on one worker, whether a key subset suffices, and its name.
pub(crate) fn input_layout_requirement(
    plan: &P,
    workers: usize,
) -> Option<(Partitioning, bool, &'static str)> {
    match plan {
        // Distributed `Rollup` is sound when every Expand projection retains a
        // non-empty common key prefix and its input is hash-partitioned by that
        // prefix (or a subset). Full rollups containing grand-total rows require
        // `Single`; `RollupPartial` feeds an ordinary `Final`.
        P::HashAgg {
            mode: HashAggMode::Rollup,
            input,
            group_exprs,
            default_groups,
            ..
        } => {
            let part = if default_groups.is_empty() {
                if let P::Expand { projections, .. } = input.as_ref() {
                    let common: Vec<Expr> = (0..group_exprs.len())
                        .filter(|&i| {
                            projections.first().is_some_and(|first| {
                                matches!(first.get(i), Some(Expr::Column { .. }))
                                    && projections.iter().all(|s| s.get(i) == first.get(i))
                            })
                        })
                        .map(|i| group_exprs[i].clone())
                        .collect();
                    if common.is_empty() {
                        Partitioning::Single
                    } else {
                        Partitioning::Hash(common, workers)
                    }
                } else {
                    Partitioning::Single
                }
            } else {
                Partitioning::Single
            };
            Some((part, default_groups.is_empty(), "Rollup"))
        }
        P::HashAgg {
            mode: HashAggMode::Final,
            group_exprs,
            default_groups,
            default_key_positions,
            ..
        } => Some((
            hash_or_single_partitioning(group_exprs, default_key_positions, workers),
            default_groups.is_empty(),
            "Final aggregate",
        )),
        // The SQL binder groups windows with equal PARTITION BY and ORDER BY
        // into one stage. The physical planner preserves that expression list.
        // Pre-exchange local prefix pruning (`partial: true`) runs per-shard
        // before the shuffle and is followed by a global co-located Window.
        P::Window {
            window_exprs,
            partial: false,
            ..
        } => window_exprs.first().map(|w| {
            (
                hash_or_single_partitioning(&w.partition_by, &[], workers),
                true,
                "Window",
            )
        }),
        P::Distinct {
            input,
            partial: false,
        } => Some((
            row_partitioning(&input.schema_ref(), workers),
            true,
            "Distinct",
        )),
        _ => None,
    }
}

/// Construct one [`PhysicalPlan::Exchange`], preventing redundant stacked hash exchanges
/// across direct-column projections at plan construction time.
pub fn exchange(mut input: P, partitioning: Partitioning) -> P {
    if matches!(partitioning, Partitioning::Hash(_, _)) {
        let mut source = &input;
        let mut direct_chain = true;
        while let P::Project {
            input: inner,
            exprs,
            ..
        } = source
        {
            let schema = inner.schema_ref();
            if !exprs.iter().all(|e| column_slot(e, &schema).is_some()) {
                direct_chain = false;
                break;
            }
            source = inner;
        }
        if direct_chain
            && matches!(
                source,
                P::Exchange {
                    partitioning: Partitioning::Hash(keys, _),
                    ..
                } if keys.iter().all(|e| column_slot(e, &source.schema_ref()).is_some())
            )
            && delivered_distribution(&input).satisfies(&input.schema_ref(), &partitioning, false)
        {
            let mut slot = &mut input;
            while let P::Project { input: inner, .. } = slot {
                slot = inner;
            }
            if let P::Exchange { input: raw, .. } = slot.take() {
                *slot = *raw;
            }
        }
    }
    P::Exchange {
        input: Box::new(input),
        partitioning,
    }
}

pub struct JoinAlignment {
    workers: usize,
    pub left: Option<Vec<Expr>>,
    pub right: Option<Vec<Expr>>,
}

impl JoinAlignment {
    pub fn new(
        left: &P,
        right: &P,
        on: &[(Expr, Expr)],
        n: usize,
        lbytes: u64,
        rbytes: u64,
    ) -> Self {
        Self::from_layouts(
            (left, delivered_distribution(left)),
            (right, delivered_distribution(right)),
            on,
            n,
            lbytes >= rbytes,
            |a, b| a == b,
        )
    }

    pub(crate) fn from_layouts(
        (left, left_layout): (&P, Distribution),
        (right, right_layout): (&P, Distribution),
        on: &[(Expr, Expr)],
        n: usize,
        prefer_left: bool,
        compatible_types: impl Fn(&DataType, &DataType) -> bool,
    ) -> Self {
        let (lk, rk): (Vec<_>, Vec<_>) = on.iter().cloned().unzip();
        if let (Some(ls), Some(rs)) = (
            typed_keys(&lk, &left.schema()),
            typed_keys(&rk, &right.schema()),
        ) {
            // A repeated key can participate in a different equality at each hash position.
            if let (Distribution::Hash(l, lw), Distribution::Hash(r, rw)) =
                (&left_layout, &right_layout)
                && *lw == n
                && *rw == n
                && !l.is_empty()
                && l.len() == r.len()
                && l.iter().zip(r).all(|(a, b)| {
                    ls.iter().zip(&rs).any(|(x, y)| {
                        a.contains(x) && b.contains(y) && compatible_types(&x.1, &y.1)
                    })
                })
            {
                return Self {
                    workers: n,
                    left: None,
                    right: None,
                };
            }
            let compatible =
                |idx: &Vec<usize>| idx.iter().all(|&i| compatible_types(&ls[i].1, &rs[i].1));
            let l = left_layout.positions(&ls, n).filter(compatible);
            let r = right_layout.positions(&rs, n).filter(compatible);
            // When they use different valid subsets, retain the larger side.
            let chosen = if prefer_left {
                l.as_ref().or(r.as_ref())
            } else {
                r.as_ref().or(l.as_ref())
            };
            if let Some(idx) = chosen {
                return Self {
                    workers: n,
                    left: (l.as_ref() != Some(idx))
                        .then(|| idx.iter().map(|&i| lk[i].clone()).collect()),
                    right: (r.as_ref() != Some(idx))
                        .then(|| idx.iter().map(|&i| rk[i].clone()).collect()),
                };
            }
        }
        Self {
            workers: n,
            left: Some(lk),
            right: Some(rk),
        }
    }

    pub fn with_lookahead(
        left: &P,
        right: &P,
        on: &[(Expr, Expr)],
        n: usize,
        lookahead: LookaheadSpec<'_>,
        sizes: &mut size::PlanSizer,
    ) -> Self {
        let LookaheadSpec {
            lbytes,
            rbytes,
            preferred_indices,
            allow_preferred_repartition,
            parent_exchange_bytes,
        } = lookahead;
        if preferred_indices.is_empty() || on.is_empty() {
            return Self::new(left, right, on, n, lbytes, rbytes);
        }
        let (lk, rk): (Vec<_>, Vec<_>) = on.iter().cloned().unzip();
        let (Some(ls), Some(rs)) = (
            typed_keys(&lk, &left.schema()),
            typed_keys(&rk, &right.schema()),
        ) else {
            return Self::new(left, right, on, n, lbytes, rbytes);
        };
        let compatible = |idx: &Vec<usize>| idx.iter().all(|&i| ls[i].1 == rs[i].1);
        let l = delivered_distribution(left)
            .positions(&ls, n)
            .filter(compatible);
        let r = delivered_distribution(right)
            .positions(&rs, n)
            .filter(compatible);
        let build = |idx: &[usize]| Self {
            workers: n,
            left: (l.as_deref() != Some(idx)).then(|| idx.iter().map(|&i| lk[i].clone()).collect()),
            right: (r.as_deref() != Some(idx))
                .then(|| idx.iter().map(|&i| rk[i].clone()).collect()),
        };
        let satisfies_parent =
            |idx: &[usize]| !idx.is_empty() && idx.iter().all(|i| preferred_indices.contains(i));

        let greedy_idx: Vec<usize> = if lbytes >= rbytes {
            l.clone().or_else(|| r.clone())
        } else {
            r.clone().or_else(|| l.clone())
        }
        .unwrap_or_else(|| (0..on.len()).collect());
        let greedy_align = build(&greedy_idx);
        if satisfies_parent(&greedy_idx) {
            return greedy_align;
        }

        let mut pref_candidates: Vec<Vec<usize>> = Vec::with_capacity(2);
        let other = if lbytes >= rbytes {
            r.as_ref()
        } else {
            l.as_ref()
        };
        if let Some(idx) = other.filter(|idx| satisfies_parent(idx)) {
            pref_candidates.push(idx.clone());
        }
        if allow_preferred_repartition {
            let pref_vec = preferred_indices.to_vec();
            if compatible(&pref_vec) && !pref_candidates.contains(&pref_vec) {
                pref_candidates.push(pref_vec);
            }
        }
        let Some((best_pref_align, best_pref_step1)) = pref_candidates
            .into_iter()
            .map(|idx| {
                let align = build(&idx);
                let step1 = align.shuffle_bytes(lbytes, rbytes);
                let width = idx.len();
                (align, step1, width)
            })
            .min_by(|a, b| a.1.cmp(&b.1).then_with(|| b.2.cmp(&a.2)))
            .map(|(align, step1, _)| (align, step1))
        else {
            return greedy_align;
        };

        let greedy_step1 = greedy_align.shuffle_bytes(lbytes, rbytes);
        let greedy_total = greedy_step1.saturating_add(parent_exchange_bytes);
        let candidates = if l.is_none() && r.is_none() {
            [
                (
                    size::Strategy::PreferredLookahead,
                    Some(PhysicalCost::movement(best_pref_step1, best_pref_step1)),
                ),
                (
                    size::Strategy::KeepAlignment,
                    Some(PhysicalCost::movement(greedy_total, greedy_step1)),
                ),
            ]
        } else {
            [
                (
                    size::Strategy::KeepAlignment,
                    Some(PhysicalCost::movement(greedy_total, greedy_step1)),
                ),
                (
                    size::Strategy::PreferredLookahead,
                    Some(PhysicalCost::movement(best_pref_step1, best_pref_step1)),
                ),
            ]
        };
        if sizes.choose_cost(
            "join alignment lookahead (two-step exchange bytes)",
            &candidates,
        ) == Some(size::Strategy::PreferredLookahead)
        {
            best_pref_align
        } else {
            greedy_align
        }
    }

    pub(super) fn shuffle_bytes(&self, lbytes: u64, rbytes: u64) -> u64 {
        self.left
            .as_ref()
            .map_or(0, |_| lbytes)
            .saturating_add(self.right.as_ref().map_or(0, |_| rbytes))
    }

    pub fn apply(self, left: P, right: P) -> (P, P) {
        let partition = |p, keys: Option<Vec<Expr>>| match keys {
            Some(keys) => exchange(p, Partitioning::Hash(keys, self.workers)),
            None => p,
        };
        (partition(left, self.left), partition(right, self.right))
    }
}

/// Cost inputs for [`JoinAlignment::with_lookahead`].
#[derive(Clone, Copy)]
pub struct LookaheadSpec<'a> {
    pub lbytes: u64,
    pub rbytes: u64,
    pub preferred_indices: &'a [usize],
    pub allow_preferred_repartition: bool,
    pub parent_exchange_bytes: u64,
}

/// Uniqueness of rows already materialized by one physical partition. Multiple
/// partitions may still publish the same group. Streaming partial aggregates
/// may flush a key more than once, even within a single worker.
pub(super) fn partition_keys_of(plan: &PhysicalPlan) -> UniqueKeySet {
    match plan {
        P::HashAgg {
            group_exprs,
            default_groups,
            mode: HashAggMode::Single | HashAggMode::Final,
            ..
        } if default_groups.is_empty() => UniqueKeySet::one((0..group_exprs.len()).collect()),
        P::Distinct { input, .. } => UniqueKeySet::one((0..input.schema().len()).collect()),
        P::Values { rows, .. } if rows.len() <= 1 => UniqueKeySet::one(Vec::new()),
        P::Limit {
            fetch: Some(0 | 1), ..
        } => UniqueKeySet::one(Vec::new()),
        P::Filter { input, .. } | P::Sort { input, .. } | P::Limit { input, .. } => {
            partition_keys_of(input)
        }
        P::Project {
            input,
            exprs,
            schema,
        } => partition_keys_of(input).remap(goose_ir::properties::projected_slots(
            exprs,
            &input.schema(),
            schema,
        )),
        // Both gathering and repartitioning can combine overlapping producer keys.
        _ => UniqueKeySet::default(),
    }
}

// Logical keys describe a completed relation. A join may consume replicated
// copies as its build, but rows owned by a replicated probe are still copies.
pub fn complete_rows(plan: &PhysicalPlan, workers: usize) -> bool {
    let colocated = |input: &PhysicalPlan, keys: &Partitioning, subset| {
        workers == 1 || delivered_distribution(input).colocates(&input.schema(), keys, subset)
    };
    let mut stack = vec![plan];
    while let Some(p) = stack.pop() {
        match p {
            P::HashAgg {
                mode:
                    HashAggMode::Partial
                    | HashAggMode::RollupPartial(_)
                    | HashAggMode::RollupPrunedPartial(_),
                ..
            }
            | P::Distinct { partial: true, .. }
            | P::Window { partial: true, .. }
            | P::Exchange {
                partitioning: Partitioning::Broadcast,
                ..
            }
            | P::CteRef {
                partitioning: Some(Partitioning::Broadcast),
                ..
            }
            | P::ExchangeSource { .. } => return false,
            P::HashAgg {
                input,
                group_exprs,
                default_groups,
                ..
            } => {
                if !colocated(
                    input,
                    &Partitioning::Hash(group_exprs.clone(), workers),
                    default_groups.is_empty(),
                ) {
                    return false;
                }
            }
            P::Distinct { input, .. } => {
                if !colocated(input, &row_partitioning(&input.schema(), workers), true) {
                    return false;
                }
            }
            P::Limit { input, .. } | P::TopN { input, .. }
                if workers > 1 && delivered_distribution(input) != Distribution::Single =>
            {
                return false;
            }
            P::HashJoin { left, right, .. } | P::AsofJoin { left, right, .. } => {
                let right_owner = matches!(
                    p,
                    P::HashJoin {
                        join_type: JoinType::Right | JoinType::RightSemi,
                        ..
                    }
                );
                let (owner, build) = if right_owner {
                    (right, left)
                } else {
                    (left, right)
                };
                stack.push(owner);
                match build.as_ref() {
                    P::Exchange {
                        input,
                        partitioning: Partitioning::Broadcast,
                    } if !matches!(
                        p,
                        P::HashJoin {
                            join_type: JoinType::Full,
                            ..
                        }
                    ) =>
                    {
                        stack.push(input)
                    }
                    build => stack.push(build),
                }
            }
            _ => p.for_each_child(|child| stack.push(child)),
        }
    }
    true
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KeyFacts {
    pub global: UniqueKeySet,
    pub local: UniqueKeySet,
    pub lineage: Vec<(usize, Option<String>, ColumnId)>,
}

impl KeyFacts {
    fn of(logical: &LogicalPlan, plan: &PhysicalPlan, request: &Required) -> Self {
        let workers = request.workers;
        let facts = LogicalProperties::derive(logical);
        let has_key =
            facts.max_rows.is_some_and(|n| n <= 1) || facts.candidate_keys().next().is_some();
        let mut local = partition_keys_of(plan);
        let mut global = UniqueKeySet::default();
        if has_key {
            let proof = if facts.max_rows.is_some_and(|n| n <= 1) {
                UniqueKeySet::one(Vec::new())
            } else {
                facts.unique_keys
            };
            match plan {
                PhysicalPlan::Exchange {
                    input,
                    partitioning: Partitioning::Broadcast,
                } if complete_rows(input, workers) => local = proof,
                _ if complete_rows(plan, workers) => global = proof,
                _ => {}
            }
        }
        // Runtime filters consume join keys. A wide payload does not need one
        // source proof per column merely to cache a sort or an aggregate.
        let schema = plan.schema();
        let keys = match &request.partition {
            Some(Partitioning::Hash(keys, _)) => keys.as_slice(),
            _ => &[],
        };
        let slots = keys
            .iter()
            .filter_map(|e| column_slot(e, &schema))
            .chain(request.keys.lineage.iter().map(|(slot, _, _)| *slot));
        let mut lineage = Vec::new();
        for slot in slots {
            if lineage.iter().any(|(i, _, _)| *i == slot) {
                continue;
            }
            if let Some((origin, field)) = filter_origin(plan, slot, LineageUse::Filter) {
                let table = match origin {
                    PhysicalPlan::Scan { spec } => Some(spec.table_name.clone()),
                    _ => None,
                };
                lineage.push((slot, table, field.column_id()));
            }
        }
        Self {
            global,
            local,
            lineage,
        }
    }

    fn covers(&self, needed: &Self) -> bool {
        needed.global.iter().all(|cols| self.global.unique_on(cols))
            && needed
                .local
                .iter()
                .all(|cols| self.global.unique_on(cols) || self.local.unique_on(cols))
            && needed
                .lineage
                .iter()
                .all(|origin| self.lineage.contains(origin))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Required {
    workers: usize,
    pub keys: KeyFacts,
    pub partition: Option<Partitioning>,
    subset: bool,
    pub distinct: bool,
    pub order: Vec<SortExpr>,
}

pub struct Delivered {
    workers: usize,
    pub keys: KeyFacts,
    distribution: Distribution,
    order: Option<Vec<OrderKey>>,
}

impl Delivered {
    pub fn of(plan: &PhysicalPlan, logical: &LogicalPlan, request: &Required) -> Self {
        let workers = request.workers;
        let distribution = if workers == 1 {
            Distribution::Single
        } else {
            delivered_distribution(plan)
        };
        Self {
            workers,
            keys: KeyFacts::of(logical, plan, request),
            distribution,
            order: plan.delivered_ordering(),
        }
    }
}
pub(crate) fn row_partitioning(schema: &Schema, num_workers: usize) -> Partitioning {
    if schema.is_empty() {
        Partitioning::Single
    } else {
        Partitioning::Hash(schema.fields.iter().map(col_ref).collect(), num_workers)
    }
}

/// A completed global dedup survives row-preserving movement. Broadcast only
/// preserves the proof within each copy. Following it by a gather or shuffle
/// can bring those copies back together.
pub fn rows_already_distinct(mut plan: &P, workers: usize, mut allow_replica: bool) -> bool {
    loop {
        match plan {
            P::Sort { input, .. } | P::Filter { input, .. } => plan = input,
            P::Exchange {
                input,
                partitioning,
            } => {
                if matches!(partitioning, Partitioning::Broadcast) && workers > 1 && !allow_replica
                {
                    return false;
                }
                allow_replica = false;
                plan = input;
            }
            P::Distinct {
                input,
                partial: false,
            } => {
                return workers == 1
                    || delivered_distribution(input).colocates(
                        &input.schema(),
                        &row_partitioning(&input.schema(), workers),
                        true,
                    );
            }
            _ => return false,
        }
    }
}

impl Required {
    #[cfg(feature = "test-utils")]
    pub fn ordered(keys: &[SortExpr], workers: usize) -> Self {
        Self {
            order: keys.to_vec(),
            ..Self::partition(Partitioning::Single, workers, false)
        }
    }

    pub fn hash_subset(keys: &[Expr], workers: usize) -> Self {
        Self::partition(Partitioning::Hash(keys.to_vec(), workers), workers, true)
    }

    pub fn partition(partition: Partitioning, workers: usize, subset: bool) -> Self {
        Self {
            workers,
            keys: KeyFacts::default(),
            partition: Some(partition),
            subset,
            distinct: false,
            order: Vec::new(),
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn distinct(schema: &Schema, workers: usize) -> Self {
        Self {
            distinct: true,
            ..Self::partition(row_partitioning(schema, workers), workers, true)
        }
    }

    pub fn satisfied_by(&self, plan: &PhysicalPlan, actual: &Delivered) -> bool {
        let schema = plan.schema();
        self.workers == actual.workers
            && actual.keys.covers(&self.keys)
            && (!self.distinct || {
                let rows: Vec<_> = (0..schema.len()).collect();
                actual.keys.global.unique_on(&rows)
                    || (actual.distribution == Distribution::Broadcast
                        && actual.keys.local.unique_on(&rows))
            })
            && self.accepts_partition(plan, &actual.distribution)
            && (self.order.is_empty()
                || actual
                    .order
                    .as_ref()
                    .is_some_and(|order| OrderKey::satisfies(order, &self.order, &schema)))
    }
    fn accepts_partition(&self, plan: &PhysicalPlan, delivered: &Distribution) -> bool {
        // A local sort permutes rows within each physical worker.
        if let P::Sort { input, .. } = plan {
            return self.accepts_partition(input, &delivered_distribution(input));
        }
        self.workers == 1
            || self.partition.as_ref().is_none_or(|p| match p {
                Partitioning::RoundRobin(_) => {
                    matches!(plan,PhysicalPlan::Exchange{partitioning,..} if partitioning == p)
                }
                _ => delivered.satisfies(&plan.schema(), p, self.subset),
            })
    }
    pub(super) fn needs_exchange(&self, plan: &PhysicalPlan) -> bool {
        self.workers > 1 && !self.accepts_partition(plan, &delivered_distribution(plan))
    }
    pub(super) fn enforce_distribution(&self, plan: PhysicalPlan) -> PhysicalPlan {
        if let Some(partitioning) = self
            .partition
            .as_ref()
            .filter(|_| self.needs_exchange(&plan))
        {
            exchange(plan, partitioning.clone())
        } else {
            plan
        }
    }

    /// SQL DISTINCT with ORDER BY requires deduplicated, ordered output. Both
    /// the exchange and the spillable hash dedup can reorder rows. Install the
    /// requested ordering once, after the last operator which could destroy it.
    pub fn enforce(&self, mut plan: PhysicalPlan) -> PhysicalPlan {
        // Distinct may change representation for some types. Elide it only for
        // types whose SQL equality can substitute a stored representative.
        if self.distinct
            && !rows_already_distinct(
                &plan,
                self.workers,
                matches!(self.partition, Some(Partitioning::Broadcast)),
            )
        {
            let schema = plan.schema();
            let row_keys = row_partitioning(&schema, self.workers);
            let colocates = |d: &Distribution| d.colocates(&schema, &row_keys, true);
            let requested_layout = self
                .partition
                .as_ref()
                .filter(|p| colocates(&Distribution::from_partition(p, &schema)));
            // A later broadcast or expression-based shuffle need not colocate
            // equal SQL rows. Complete the dedup before imposing that layout.
            let layout = Self::partition(
                requested_layout.unwrap_or(&row_keys).clone(),
                self.workers,
                requested_layout.is_none() || self.subset,
            );
            let needs_dedup = |p: &PhysicalPlan| {
                !schema
                    .fields
                    .iter()
                    .all(|f| goose_ir::properties::is_substitutable_eq_type(&f.data_type))
                    || !partition_keys_of(p).unique_on(&(0..schema.len()).collect::<Vec<_>>())
            };
            if self.workers > 1
                && (requested_layout.is_some() || !colocates(&delivered_distribution(&plan)))
                && layout.needs_exchange(&plan)
            {
                if needs_dedup(&plan) {
                    plan = PhysicalPlan::Distinct {
                        input: Box::new(plan),
                        partial: true,
                    };
                }
                plan = layout.enforce_distribution(plan);
            }
            if needs_dedup(&plan) {
                plan = PhysicalPlan::Distinct {
                    input: Box::new(plan),
                    partial: false,
                };
            }
        }
        plan = self.enforce_distribution(plan);
        // Both exchange and hash deduplication can invalidate incoming order.
        if self.order.is_empty() {
            plan
        } else {
            plan.require_order(&self.order)
        }
    }
}
