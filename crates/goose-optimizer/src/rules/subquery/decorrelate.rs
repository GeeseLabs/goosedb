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

//! `LATERAL` join lowering, correlated `LIMIT` window ranking, 1-row Domain Gate
//! construction, and empty-group aggregate folding helpers backed by [`DependentJoin`].

use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_ir::transform_plan_up_infallible;

use crate::rules::constant_folding::fold_expr;
use crate::rules::subquery::InnerColumns;
use crate::rules::subquery::Pulled;
use crate::rules::subquery::Rewrite;
use crate::rules::subquery::dependent::DependentJoin;
use crate::rules::subquery::dependent::PushContext;
use crate::rules::subquery::restore;
use crate::rules::subquery::split_correlation_predicates_in;
use crate::support::bindings::wrap_filter;

impl Rewrite<'_> {
    pub(crate) fn lateral(&mut self, mut node: LogicalPlan) -> Result<LogicalPlan, IrError> {
        let LogicalPlan::Join {
            left,
            right,
            kind: goose_ir::JoinKind::Regular(join_type),
            condition,
            schema,
        } = &mut node
        else {
            return Err(IrError::invalid_plan("Expected lateral join"));
        };
        let join_type = *join_type;
        let schema = std::mem::replace(schema, Schema::empty());
        let condition = condition.take();
        let mut left = left.take();
        let right = right.take();
        let left_schema = left.schema();
        let Pulled {
            plan, predicates, ..
        } = DependentJoin::unnest(&mut left, right, None, PushContext::DirectTop, self)?;
        let (keys, mut residual) = split_correlation_predicates_in(predicates, &left_schema)?;
        residual.extend(condition);
        let kind = if join_type == JoinType::Cross && (!keys.is_empty() || !residual.is_empty()) {
            JoinType::Inner
        } else {
            join_type
        };
        let mut right_schema = plan.schema();
        for field in &mut right_schema.fields {
            field.nullable |= kind == JoinType::Left;
        }
        let joined = LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(plan),
            kind: goose_ir::JoinKind::Regular(kind),
            condition: goose_ir::join_condition(keys, combine_conjunction(residual)),
            schema: left_schema.merge(&right_schema),
        };
        Ok(restore(joined, schema))
    }

    pub(crate) fn rank_limit(
        &mut self,
        plan: LogicalPlan,
        partition_by: Vec<Expr>,
        order_by: Vec<goose_ir::SortExpr>,
        skip: usize,
        fetch: Option<usize>,
    ) -> Result<LogicalPlan, IrError> {
        let schema = plan.schema();
        if fetch == Some(0) || skip >= i64::MAX as usize {
            return Ok(LogicalPlan::empty(schema));
        }
        let rank_name = self.fresh();
        let window = goose_ir::WindowExpr {
            func: goose_ir::WindowFunc::RowNumber,
            args: Vec::new(),
            partition_by,
            order_by,
            frame: None,
            filter: None,
            ignore_nulls: false,
            data_type: DataType::Int64,
        };
        let top = fetch
            .and_then(|n| skip.checked_add(n))
            .filter(|n| *n <= i64::MAX as usize);
        let window_exprs = vec![window];
        let mut ranked_schema =
            goose_ir::WindowExpr::stage_schema(&window_exprs, &[&rank_name], top, &schema)?;
        let rank = ranked_schema.fields.last_mut().expect("rank output");
        rank.id = next_column_id();
        let rank = col_ref(rank);
        let mut bounds = Vec::new();
        if skip > 0 {
            bounds.push(rank.clone().gt(lit(skip as i64)));
        }
        if let Some(n) = top {
            bounds.push(rank.lte(lit(n as i64)));
        }
        let ranked = LogicalPlan::Window {
            input: Box::new(plan),
            window_exprs,
            partition_limit: top,
            schema: ranked_schema,
        };
        Ok(restore(wrap_filter(ranked, bounds), schema))
    }

    /// Builds the 0-column, at-most-1-row Domain Gate:
    /// `Limit(1, Project([], Filter(guard, outer)))` (or `Limit(1, Project([], outer))`).
    ///
    /// Emits 1 empty row when at least one active outer row satisfies `guard` (or `outer` is
    /// non-empty), and 0 rows otherwise.
    pub(crate) fn build_domain_gate(
        &mut self,
        outer: &mut LogicalPlan,
        guard: Option<&Expr>,
    ) -> LogicalPlan {
        self.share_outer(outer);
        let active = match guard {
            Some(mask) => wrap_filter(outer.clone(), vec![mask.clone()]),
            None => outer.clone(),
        };
        LogicalPlan::Limit {
            input: Box::new(LogicalPlan::Project {
                input: Box::new(active),
                exprs: Vec::new(),
                schema: Schema::empty(),
            }),
            skip: 0,
            fetch: Some(1),
        }
    }

    /// Gates an uncorrelated multi-row subquery plan (`IN`, quantified comparison, or volatile
    /// shared source) by a 0-column 1-row Domain Gate via keyless `LeftSemi(_, gate)`.
    ///
    /// When `gate` produces 0 rows, execution short-circuits before evaluating `inner`; when
    /// `gate` produces 1 row, `inner` runs normally and keeps its own empty-join short-circuiting.
    pub(crate) fn gate_plan_with_domain(
        &mut self,
        inner: LogicalPlan,
        mut gate: LogicalPlan,
    ) -> LogicalPlan {
        let semi = |node: LogicalPlan, g: LogicalPlan| {
            let schema = node.schema();
            LogicalPlan::Join {
                left: Box::new(node),
                right: Box::new(g),
                kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
                condition: None,
                schema,
            }
        };
        let mut has_internal_join = false;
        let _ = inner.try_visit(&mut |p| {
            if matches!(p, LogicalPlan::Join { .. }) {
                has_internal_join = true;
                return Err(());
            }
            Ok(())
        });
        if !has_internal_join {
            return semi(inner, gate);
        }
        self.share_outer(&mut gate);
        let gated = transform_plan_up_infallible(inner, &mut |node| {
            if matches!(
                node,
                LogicalPlan::TableScan(_)
                    | LogicalPlan::CteRef { .. }
                    | LogicalPlan::Values { .. }
                    | LogicalPlan::Aggregate { .. }
                    | LogicalPlan::Window { .. }
                    | LogicalPlan::Unnest { .. }
            ) {
                return Transformed::yes(semi(node, gate.clone()));
            }
            Transformed::no(node)
        })
        .data;
        semi(gated, gate)
    }
}

pub(crate) fn is_count_like(agg: &Expr) -> bool {
    matches!(
        agg,
        Expr::Aggregate {
            func: AggFunc::Count | AggFunc::ApproxCountDistinct,
            ..
        }
    )
}

/// Builds the empty-group default values for a global `Aggregate` (`0i64` for `COUNT` /
/// `APPROX_COUNT_DISTINCT`, `NULL` for all other aggregates). Returns `None` if `plan` is not a
/// plain global `Aggregate`.
pub(crate) fn global_agg_empty_defaults(plan: &LogicalPlan) -> Option<(Schema, Vec<Expr>)> {
    let LogicalPlan::Aggregate {
        group_exprs,
        grouping_sets,
        default_groups,
        aggr_exprs,
        schema,
        ..
    } = plan
    else {
        return None;
    };
    if !group_exprs.is_empty() || !grouping_sets.is_empty() || !default_groups.is_empty() {
        return None;
    }
    let defaults = schema
        .fields
        .iter()
        .zip(aggr_exprs)
        .map(|(f, agg)| {
            if is_count_like(agg) {
                lit(0i64)
            } else {
                lit(ScalarValue::Null(f.data_type.clone()))
            }
        })
        .collect();
    Some((schema.clone(), defaults))
}

/// Evaluates `expr` over a global `Aggregate`'s empty-group default values via constant folding.
fn fold_on_empty_group(expr: &Expr, agg_schema: &Schema, defaults: &[Expr]) -> Option<ScalarValue> {
    let cols = InnerColumns::new(agg_schema);
    let substituted = cols
        .rebind(expr.clone(), |i| defaults.get(i).cloned())
        .ok()?;
    let folded = fold_expr(substituted, &Schema::empty()).ok()?;
    match &folded.data {
        Expr::Literal(v) => Some(v.clone()),
        _ => None,
    }
}

/// Returns `true` when `having` above a global `Aggregate` is proven false or `NULL` on empty
/// input (e.g. `HAVING COUNT(*) >= 2`, `HAVING SUM(qty) > 5`).
pub(crate) fn having_rejects_empty_group(having: &Expr, input: &LogicalPlan) -> bool {
    let Some((agg_schema, defaults)) = global_agg_empty_defaults(input) else {
        return false;
    };
    matches!(
        fold_on_empty_group(having, &agg_schema, &defaults),
        Some(ScalarValue::Boolean(false) | ScalarValue::Null(_))
    )
}

/// Returns `true` when a scalar `Project` above a global `Aggregate` is proven to evaluate to
/// `NULL` on empty input (e.g. `0.2 * AVG(x)`, `0.5 * SUM(x)`).
pub(crate) fn scalar_project_null_on_empty(exprs: &[Expr], input: &LogicalPlan) -> bool {
    let [expr] = exprs else {
        return false;
    };
    let Some((agg_schema, defaults)) = global_agg_empty_defaults(input) else {
        return false;
    };
    matches!(
        fold_on_empty_group(expr, &agg_schema, &defaults),
        Some(ScalarValue::Null(_))
    )
}

/// Returns `true` when `exprs` is a single bare column referencing a `COUNT` /
/// `APPROX_COUNT_DISTINCT` output of a global `Aggregate`.
pub(crate) fn scalar_project_passes_count(exprs: &[Expr], input: &LogicalPlan) -> bool {
    let [expr] = exprs else {
        return false;
    };
    let LogicalPlan::Aggregate {
        group_exprs,
        grouping_sets,
        default_groups,
        aggr_exprs,
        schema,
        ..
    } = input
    else {
        return false;
    };
    if !group_exprs.is_empty() || !grouping_sets.is_empty() || !default_groups.is_empty() {
        return false;
    }
    let cols = InnerColumns::new(schema);
    cols.slot(expr)
        .and_then(|i| aggr_exprs.get(i))
        .is_some_and(is_count_like)
}
