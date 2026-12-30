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

use std::collections::HashMap;
use std::sync::Arc;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Partitioning;
use goose_ir::col_ref;
use goose_ir::properties::column_slot;
use goose_vector::TableSource;

use crate::error::ExecError;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;
use crate::planner::cardinality;
use crate::planner::filter_lineage;

#[derive(Debug, Clone, Default)]
pub enum BuildSide {
    #[default]
    Right,
    Left(LeftBuild),
}

#[derive(Debug, Clone)]
pub enum LeftBuild {
    Witness(WitnessSpec),
    Membership {
        keys: Vec<(usize, String)>,
        base: u64,
        replay_bytes: usize,
    },
}

pub fn prepare(plan: &mut PhysicalPlan, catalog: &HashMap<String, Arc<dyn TableSource>>) {
    select(plan, catalog, &HashMap::new());
}

/// Select the [`BuildSide`] (`Right`, `Left(Witness)`, or `Left(Membership)`) for a single
/// [`PhysicalPlan::HashJoin`] node during physical search candidate construction.
pub fn select_for_hash_join(
    plan: &mut PhysicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    ctes: &HashMap<u64, f64>,
) {
    let PhysicalPlan::HashJoin {
        left,
        join_type: JoinType::LeftSemi | JoinType::LeftAnti,
        ..
    } = plan
    else {
        return;
    };
    let selected = cardinality::filter_rows(left, catalog, ctes).and_then(|preserved| {
        WitnessSpec::plan(plan, catalog, Some(preserved))
            .map(LeftBuild::Witness)
            .or_else(|| membership(plan, catalog, preserved))
    });
    if let PhysicalPlan::HashJoin { build_side, .. } = plan {
        *build_side = selected.map_or(BuildSide::Right, BuildSide::Left);
    }
}

#[stacksafe::stacksafe]
pub fn select(
    plan: &mut PhysicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    ctes: &HashMap<u64, f64>,
) {
    if let PhysicalPlan::WithCtes {
        ctes: definitions,
        body,
    } = plan
    {
        let mut scoped = ctes.clone();
        for def in definitions {
            select(&mut def.plan, catalog, &scoped);
            if let Some(rows) = cardinality::filter_rows(&def.plan, catalog, &scoped) {
                scoped.insert(def.id, rows);
            } else {
                scoped.remove(&def.id);
            }
        }
        select(body, catalog, &scoped);
        return;
    }
    plan.for_each_child_mut(|child| select(child, catalog, ctes));
    select_for_hash_join(plan, catalog, ctes);
}

#[derive(Debug, Clone, Copy)]
pub struct WitnessSpec {
    pub(crate) left_key: usize,
    pub(crate) right_key: usize,
    pub(crate) left_value: usize,
    pub(crate) right_value: usize,
    pub(crate) comparison: BinaryOp,
    pub(crate) witness_rows: u64,
    pub(crate) candidate_rows: Option<usize>,
    pub(crate) candidate_width: usize,
    pub(crate) can_filter_scan: bool,
}

impl WitnessSpec {
    /// A two-column witness may be reduced on each shard before the existing
    /// hash exchange. The preserved owner still sees extrema from every shard.
    pub(crate) fn sharded(
        plan: &PhysicalPlan,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
    ) -> Option<Self> {
        let spec = Self::plan(plan, catalog, None)?;
        (spec.can_filter_scan && spec.right_key != spec.right_value).then_some(spec)
    }

    pub(crate) fn summarize(&self, plan: PhysicalPlan) -> exn::Result<PhysicalPlan, ExecError> {
        let schema = plan.schema();
        let key = col_ref(schema.field(self.right_key));
        let value = col_ref(schema.field(self.right_value));
        let mut extrema = Vec::new();
        if matches!(
            self.comparison,
            BinaryOp::NotEq | BinaryOp::Gt | BinaryOp::GtEq
        ) {
            extrema.push(goose_ir::min(value.clone()));
        }
        if matches!(
            self.comparison,
            BinaryOp::NotEq | BinaryOp::Lt | BinaryOp::LtEq
        ) {
            extrema.push(goose_ir::max(value));
        }
        let (mut partial, states) =
            crate::planner::aggregate::partial(plan, vec![key], &extrema, Some(&schema))?;
        // Every emitted group contains a row. With a required value, both
        // MIN and MAX are consequently required (the scalar aggregate admits
        // empty input, so its general state fields are conservatively nullable).
        if !schema.field(self.right_value).nullable
            && let PhysicalPlan::HashAgg { schema, .. } = &mut partial
        {
            for state in &mut schema.fields[1..] {
                state.nullable = false;
            }
        }
        let key = col_ref(partial.schema().field(0));
        let mut projections: Vec<_> = states
            .iter()
            .map(|state| {
                let mut cols = vec![key.clone(), key.clone()];
                cols[self.right_value] = col_ref(state);
                cols
            })
            .collect();
        let input = Box::new(partial);
        Ok(if projections.len() == 1 {
            PhysicalPlan::Project {
                input,
                exprs: projections.pop().unwrap(),
                schema,
            }
        } else {
            PhysicalPlan::Expand {
                input,
                projections,
                schema,
            }
        })
    }

    fn plan(
        plan: &PhysicalPlan,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
        preserved: Option<f64>,
    ) -> Option<Self> {
        let PhysicalPlan::HashJoin {
            left,
            right,
            on,
            filter:
                Some(Expr::BinaryExpr {
                    left: a,
                    op,
                    right: b,
                    ..
                }),
            join_type: JoinType::LeftSemi | JoinType::LeftAnti,
            null_equals_null,
            output_projection,
            ..
        } = plan
        else {
            return None;
        };
        let [(left_expr, right_expr)] = on.as_slice() else {
            return None;
        };
        if *op == BinaryOp::Eq
            || op.flip_comparison().is_none()
            || null_equals_null.iter().any(|&null_safe| null_safe)
            || output_projection
                .as_ref()
                .is_some_and(|(_, r)| !r.is_empty())
        {
            return None;
        }
        // TRY can contain arbitrary expressions, including sampling. Only prune through
        // projections and predicates whose evaluation cannot fail or observe the row set.
        let safe = |e: &Expr| e.is_infallible() && !e.any_expr(&mut |n| matches!(n, Expr::Try(_)));
        let mut can_filter_scan = true;
        let mut scan = if preserved.is_some() {
            right.as_ref()
        } else {
            let PhysicalPlan::Exchange {
                input,
                partitioning: Partitioning::Hash(_, _),
            } = right.as_ref()
            else {
                return None;
            };
            if input.schema().len() != 2 {
                return None;
            }
            input.as_ref()
        };
        loop {
            match scan {
                PhysicalPlan::Project { input, exprs, .. } => {
                    can_filter_scan &= exprs.iter().all(safe);
                    scan = input;
                }
                PhysicalPlan::Filter { input, predicate } => {
                    can_filter_scan &= safe(predicate);
                    scan = input;
                }
                _ => break,
            }
        }
        let PhysicalPlan::Scan { spec } = scan else {
            return None;
        };
        let witness_rows =
            crate::planner::cardinality::estimated_filter_rows(right, catalog)? as u64;
        if preserved.is_some_and(|n| !small_preserved(n, witness_rows as f64)) {
            return None;
        }
        let (l, r) = (left.schema(), right.schema());
        let left_key = column_slot(left_expr, &l)?;
        let right_key = column_slot(right_expr, &r)?;
        let joined = l.merge(&r);
        let (a, b) = (column_slot(a, &joined)?, column_slot(b, &joined)?);
        let (left_value, right_value, comparison) = if a < l.len() && b >= l.len() {
            (a, b - l.len(), *op)
        } else if b < l.len() && a >= l.len() {
            (b, a - l.len(), op.flip_comparison()?)
        } else {
            return None;
        };
        for (a, b) in [(left_key, right_key), (left_value, right_value)] {
            if l.field(a).data_type != r.field(b).data_type
                || !matches!(l.field(a).data_type, DataType::Int32 | DataType::Int64)
            {
                return None;
            }
        }
        Some(Self {
            left_key,
            right_key,
            left_value,
            right_value,
            comparison,
            witness_rows,
            candidate_rows: preserved.map(|rows| rows.ceil() as usize),
            candidate_width: l.nominal_row_bytes(),
            can_filter_scan: can_filter_scan
                && spec.limit.is_none()
                && spec.filters.iter().all(safe),
        })
    }
}

pub(crate) const FILTER_RATIO: u64 = 8;
pub(crate) fn selective(producer: f64, consumer: f64) -> bool {
    producer * (FILTER_RATIO as f64) < consumer
}

pub(crate) fn small_preserved(rows: f64, base: f64) -> bool {
    base >= 4096.0 && selective(rows, base)
}

pub(in crate::planner) fn prepare_grouped_probe(
    plan: &mut PhysicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    groups: f64,
) {
    if let Some(selected) = membership(plan, catalog, groups)
        && let PhysicalPlan::HashJoin { build_side, .. } = plan
    {
        *build_side = BuildSide::Left(selected);
    }
}

fn membership(
    p: &PhysicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    preserved: f64,
) -> Option<LeftBuild> {
    let PhysicalPlan::HashJoin {
        left,
        right,
        join_type,
        on,
        null_equals_null,
        ..
    } = p
    else {
        return None;
    };
    if null_equals_null.iter().any(|&flag| flag) {
        return None;
    }
    let base = cardinality::plan_base_rows(right, catalog)?;
    let eligible = match join_type {
        JoinType::Inner => {
            matches!(
                left.as_ref(),
                PhysicalPlan::HashAgg {
                    mode: HashAggMode::Partial,
                    ..
                }
            ) && base >= 4096
                && crate::planner::cardinality::estimated_filter_rows(right, catalog)
                    .is_some_and(|rows| preserved < rows)
        }
        JoinType::LeftSemi | JoinType::LeftAnti => small_preserved(preserved, base as f64),
        _ => false,
    };
    if !eligible {
        return None;
    }
    let left_schema = left.schema();
    let right_schema = right.schema();
    if !on.iter().all(|(l, r)| {
        goose_function::expr_is_infallible(l, Some(&left_schema))
            && goose_function::expr_is_infallible(r, Some(&right_schema))
    }) {
        return None;
    }
    let keys: Vec<_> = on
        .iter()
        .enumerate()
        .filter_map(|(i, (probe, build))| {
            let dst = filter_lineage::column_index(build, &right_schema)?;
            let ty = &right_schema.field(dst).data_type;
            if probe.data_type(&left_schema).ok()? != *ty
                || !matches!(
                    ty,
                    DataType::Int32
                        | DataType::Date32
                        | DataType::Int64
                        | DataType::Utf8
                        | DataType::TimestampMicros
                        | DataType::Decimal(..)
                )
            {
                return None;
            }
            let name = filter_lineage::membership_target_column(right, dst, catalog)?;
            let domain = |plan, slot| {
                let (source, field) = filter_lineage::filter_origin(
                    plan,
                    slot,
                    filter_lineage::LineageUse::Estimate,
                )?;
                cardinality::key_ndv(source, field.column_id(), catalog)
            };
            let left_domain =
                filter_lineage::column_index(probe, &left_schema).and_then(|i| domain(left, i));
            if let (Some(l), Some(r)) = (left_domain, domain(right, dst)) {
                // If the preserved keys cover nearly all of the build-side
                // domain, reversing pays to materialize them but saves few probes.
                let coverage = (preserved.min(l as f64) / (r.max(1) as f64)).min(1.0);
                if base as f64 * (1.0 - coverage) <= preserved {
                    return None;
                }
            }
            Some((i, name))
        })
        .collect();
    (!keys.is_empty()).then_some(LeftBuild::Membership {
        keys,
        base,
        replay_bytes: (preserved * left_schema.nominal_row_bytes() as f64) as usize,
    })
}
