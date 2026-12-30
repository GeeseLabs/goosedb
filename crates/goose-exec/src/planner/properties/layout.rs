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

//! Layouts provable from the physical tree and the actual exchange sources.

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Partitioning;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::col_ref;
use goose_ir::properties::column_slot as column_index;
use goose_ir::properties::physical_cte_replay_slots;
use goose_ir::properties::resolved_col_ref;

use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan as P;
use crate::planner::hash_or_single_partitioning;
use crate::planner::properties::PhysicalLayout;
use crate::planner::properties::join_input_slots;
use crate::planner::properties::keys::row_partitioning;

pub(crate) type TypedKeys = Vec<(Expr, DataType)>;

fn canonical_column(schema: &Schema, index: usize) -> Option<Expr> {
    let field = schema.fields.get(index)?;
    let expr = if field.column_id().is_bound() {
        col_ref(field)
    } else {
        col(&field.name)
    };
    (column_index(&expr, schema) == Some(index)).then_some(expr)
}

pub(crate) fn typed_keys(exprs: &[Expr], schema: &Schema) -> Option<TypedKeys> {
    exprs
        .iter()
        .map(|e| {
            let e = match e {
                Expr::Column { .. } => canonical_column(schema, column_index(e, schema)?)?,
                // Type inference accepts the first matching column. A hash
                // layout needs every nested reference to be unambiguous.
                _ => remap_columns(e.clone(), schema, |i| resolved_col_ref(schema, i))?,
            };
            let data_type = e.data_type(schema).ok()?;
            Some((e, data_type))
        })
        .collect()
}

/// Substitute each unambiguous input column or discard the entire expression.
pub(crate) fn remap_columns(
    key: Expr,
    source: &Schema,
    mut output: impl FnMut(usize) -> Option<Expr>,
) -> Option<Expr> {
    goose_ir::transform_expr_up_opt(key, &mut |node| {
        if matches!(node, Expr::Column { .. }) {
            let slot = column_index(&node, source)?;
            Some(goose_ir::Transformed::yes(output(slot)?))
        } else {
            Some(goose_ir::Transformed::no(node))
        }
    })
    .map(|mapped| mapped.data)
}

/// Substitute an output column only when its binding picks one projection slot.
pub(crate) fn inline_projection(expr: Expr, schema: &Schema, columns: &[Expr]) -> Option<Expr> {
    remap_columns(expr, schema, |slot| columns.get(slot).cloned())
}

/// Inverse of the replay mapping. Every column in a key must resolve to
/// exactly one typed output, including columns nested under CAST or arithmetic.
pub(crate) struct CteReplay<'a> {
    producer: &'a Schema,
    consumer: &'a Schema,
    outputs: Vec<Option<usize>>,
}

impl<'a> CteReplay<'a> {
    pub(crate) fn new(producer: &'a Schema, consumer: &'a Schema) -> Self {
        let mut outputs = vec![None; producer.len()];
        for (out, source) in physical_cte_replay_slots(producer, consumer)
            .into_iter()
            .enumerate()
        {
            if let Some(slot) = source {
                outputs[slot] = Some(out);
            }
        }
        Self {
            producer,
            consumer,
            outputs,
        }
    }

    pub(crate) fn key(&self, key: Expr) -> Option<Expr> {
        remap_columns(key, self.producer, |i| {
            resolved_col_ref(self.consumer, self.outputs[i]?)
        })
    }
}

pub(crate) fn remap_cte_partitioning(
    producer: &Schema,
    part: &Partitioning,
    consumer: &Schema,
) -> Option<Partitioning> {
    let Partitioning::Hash(keys, workers) = part else {
        return Some(part.clone());
    };
    let replay = CteReplay::new(producer, consumer);
    let mapped = keys
        .iter()
        .cloned()
        .map(|key| replay.key(key))
        .collect::<Option<_>>()?;
    Some(Partitioning::Hash(mapped, *workers))
}

impl PhysicalLayout {
    pub fn from_partition(part: &Partitioning, schema: &Schema) -> Self {
        match part {
            Partitioning::Single => PhysicalLayout::Single,
            Partitioning::Broadcast => PhysicalLayout::Broadcast,
            Partitioning::Hash(keys, n) if !keys.is_empty() => {
                typed_keys(keys, schema).map_or(PhysicalLayout::Any, |keys| PhysicalLayout::Hash {
                    keys: keys.into_iter().map(|k| vec![k]).collect(),
                    workers: *n,
                })
            }
            _ => PhysicalLayout::Any,
        }
    }

    pub(crate) fn remap_for_consumer(self, producer: &Schema, consumer: &Schema) -> Self {
        if producer == consumer {
            return self;
        }
        if !matches!(self, PhysicalLayout::Hash { .. }) {
            return self;
        }
        let replay = CteReplay::new(producer, consumer);
        self.remap(|(expr, dt), out| {
            if let Some(mapped) = replay.key(expr) {
                out.push((mapped, dt));
            }
        })
    }

    pub fn colocates(&self, schema: &Schema, keys: &Partitioning, subset: bool) -> bool {
        *self == PhysicalLayout::Single || self.satisfies(schema, keys, subset)
    }

    pub fn satisfies(&self, schema: &Schema, part: &Partitioning, allow_subset: bool) -> bool {
        match (part, self) {
            (Partitioning::Single, PhysicalLayout::Single)
            | (Partitioning::Broadcast, PhysicalLayout::Broadcast)
            | (Partitioning::Hash(_, 1), PhysicalLayout::Single) => true,
            (Partitioning::Hash(req, w), PhysicalLayout::Hash { .. }) => typed_keys(req, schema)
                .is_some_and(|keys| {
                    self.matches_hash(&keys, *w, allow_subset, PartialEq::eq, |_| false)
                }),
            _ => false,
        }
    }
}

fn remap<I: IntoIterator<Item = usize>>(
    input: PhysicalLayout,
    mut positions: impl FnMut(&Expr) -> I,
    output: &Schema,
) -> PhysicalLayout {
    input.remap(|(key, ty), alternatives| {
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
    })
}

pub fn hash_partitioning(plan: &P) -> Option<Partitioning> {
    match delivered_distribution(plan) {
        PhysicalLayout::Hash { keys, workers: n } if !keys.is_empty() => Some(Partitioning::Hash(
            keys.into_iter()
                .filter_map(|class| class.into_iter().next().map(|(e, _)| e))
                .collect(),
            n,
        )),
        _ => None,
    }
}

pub fn delivered_distribution(plan: &P) -> PhysicalLayout {
    distribution_from_children(plan, |_, child| delivered_distribution(child))
}

/// Derive a node's layout from its actual child layouts. The stage dispatcher
/// supplies the committed or inlined sources after adaptive decisions.
pub(crate) fn distribution_from_children(
    plan: &P,
    mut child: impl FnMut(usize, &P) -> PhysicalLayout,
) -> PhysicalLayout {
    let derived = match plan {
        P::Exchange { partitioning, .. }
        | P::CteRef {
            partitioning: Some(partitioning),
            ..
        } => {
            return PhysicalLayout::from_partition(partitioning, &plan.schema());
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
            child(0, input).remap(|(key, ty), alternatives| {
                let mapped = if let Some(slot) = column_index(&key, &source) {
                    projected(slot)
                        .filter(|&out| schema.fields.get(out).is_some_and(|f| f.data_type == ty))
                        .and_then(|out| canonical_column(schema, out))
                } else {
                    remap_columns(key, &source, |slot| {
                        let out = projected(slot)?;
                        if schema.fields.get(out)?.data_type != source.field(slot).data_type {
                            return None;
                        }
                        canonical_column(schema, out)
                    })
                };
                if let Some(expr) = mapped {
                    let candidate = (expr, ty);
                    if !alternatives.contains(&candidate) {
                        alternatives.push(candidate);
                    }
                }
            })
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
                } => return PhysicalLayout::Any,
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
            if !matches!(delivery, PhysicalLayout::Hash { .. }) {
                return if delivery == PhysicalLayout::Broadcast {
                    PhysicalLayout::Any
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
            PhysicalLayout::common(inputs.iter().enumerate().map(|(i, p)| {
                let source = p.schema_ref();
                remap(child(i, p), |k| column_index(k, &source), schema)
            }))
        }
        _ => PhysicalLayout::Any,
    };
    // Only a replicated input boundary proves a build is resident on all workers.
    // A downstream operator can depend on local partition contents or row order.
    if derived == PhysicalLayout::Broadcast {
        PhysicalLayout::Any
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
