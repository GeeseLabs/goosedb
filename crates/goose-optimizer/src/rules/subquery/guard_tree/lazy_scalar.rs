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

//! Classification, scrubbing, and lazy cardinality/overflow probe construction for uncorrelated
//! scalar subqueries.

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::count_star;
use goose_ir::lit;
use goose_ir::transform_expr_up;
use goose_ir::transform_plan_up;

use crate::algebra::Scope;
use crate::algebra::is_guaranteed_single_row;
use crate::algebra::plan_is_infallible_subquery_mut;
use crate::rules::subquery::Rewrite;
use crate::rules::subquery::guard_tree::overflow::checked_expr_error_predicate;
use crate::rules::subquery::guard_tree::permission::left_anti;
use crate::rules::subquery::guard_tree::permission::one_column_error;
use crate::rules::subquery::has_parent_reference;
use crate::rules::subquery::is_subquery;
use crate::support::bindings::wrap_filter;

pub(crate) struct PreparedCheckedTop {
    pub(crate) shared_base: LogicalPlan,
    pub(crate) distinct: bool,
    pub(crate) top_limit: Option<usize>,
    pub(crate) project_expr: Expr,
    pub(crate) project_field: Field,
    pub(crate) output_field: Field,
    pub(crate) out_field: Field,
}

pub(crate) enum PreparedLazyEval {
    Infallible {
        sub2_proj: Box<LogicalPlan>,
        out_field: Field,
    },
    CheckedTop(Box<PreparedCheckedTop>),
}

impl PreparedLazyEval {
    pub(crate) fn out_field(&self) -> &Field {
        match self {
            Self::Infallible { out_field, .. } => out_field,
            Self::CheckedTop(top) => &top.out_field,
        }
    }
}

pub(crate) struct CheckedTopSpec {
    err_pred: Expr,
    distinct: bool,
    top_limit: Option<usize>,
    project_expr: Expr,
    project_field: Field,
    output_field: Field,
    base_in: LogicalPlan,
}

pub(crate) enum LazyScalarKind {
    /// Internally infallible: only >1 row can fail (e.g. `SELECT DISTINCT d_month_seq FROM ...`).
    Infallible,
    /// Infallible inner `base_in`, topped only by a checked projection (and optional empty-agg
    /// `Aggregate` / `Limit(skip=0)`) whose error condition is exactly captured by `err_pred`
    /// over `base_in`'s schema (e.g. `SELECT DISTINCT d_month_seq + 1 FROM ...`).
    CheckedTop(Box<CheckedTopSpec>),
}

pub(crate) fn classify_lazy_scalar(sub: &LogicalPlan, scope: &mut Scope) -> Option<LazyScalarKind> {
    if sub.schema().len() != 1 {
        return None;
    }
    if plan_is_infallible_subquery_mut(sub, scope) {
        return Some(LazyScalarKind::Infallible);
    }

    let mut cur = sub;
    let mut top_limit = None;
    if let LogicalPlan::Limit { input, skip, fetch } = cur {
        if *skip != 0 {
            return None;
        }
        top_limit = *fetch;
        cur = input;
    }

    let output_field = cur.schema().field(0).clone();
    let (distinct, project_expr, project_field, base_in) = match cur {
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            aggr_exprs,
            grouping_sets,
            ..
        } if aggr_exprs.is_empty() && grouping_sets.is_empty() && group_exprs.len() == 1 => {
            if let LogicalPlan::Project {
                input: proj_in,
                exprs,
                schema: proj_schema,
            } = input.as_ref()
                && exprs.len() == 1
                && matches!(
                    &group_exprs[0],
                    Expr::Column { id, .. } if *id == proj_schema.field(0).id
                )
            {
                (
                    true,
                    exprs[0].clone(),
                    proj_schema.field(0).clone(),
                    proj_in.as_ref(),
                )
            } else {
                (
                    true,
                    group_exprs[0].clone(),
                    output_field.clone(),
                    input.as_ref(),
                )
            }
        }
        LogicalPlan::Project {
            input: proj_in,
            exprs,
            schema: proj_schema,
        } if exprs.len() == 1 => (
            false,
            exprs[0].clone(),
            proj_schema.field(0).clone(),
            proj_in.as_ref(),
        ),
        _ => return None,
    };

    if !plan_is_infallible_subquery_mut(base_in, scope) {
        return None;
    }
    let err_pred = checked_expr_error_predicate(&project_expr, &base_in.schema())?;
    Some(LazyScalarKind::CheckedTop(Box::new(CheckedTopSpec {
        err_pred,
        distinct,
        top_limit,
        project_expr,
        project_field,
        output_field,
        base_in: base_in.clone(),
    })))
}

/// Inspects an uncorrelated `IN` or `EXISTS` subquery (`subquery`) and returns all nested
/// uncorrelated scalar subqueries that can be guarded lazily iff every other expression and
/// operator in `subquery` is infallible.
pub(crate) fn collect_nested_lazy_scalars(
    subquery: &LogicalPlan,
    scope: &mut Scope,
) -> Option<Vec<(LogicalPlan, LazyScalarKind)>> {
    let mut collected: Vec<(LogicalPlan, LazyScalarKind)> = Vec::new();
    let mut ok = true;

    fn scrub_expr(
        expr: Expr,
        scope: &mut Scope,
        collected: &mut Vec<(LogicalPlan, LazyScalarKind)>,
        ok: &mut bool,
    ) -> Expr {
        transform_expr_up(expr, &mut |mut node| {
            if !*ok {
                return Ok(Transformed::no(node));
            }
            match &mut node {
                Expr::ScalarSubquery(sub) => {
                    if is_guaranteed_single_row(sub) && plan_is_infallible_subquery_mut(sub, scope)
                    {
                        let out_dt = sub.schema().field(0).data_type.clone();
                        return Ok(Transformed::yes(Expr::OuterColumn {
                            id: goose_ir::next_column_id(),
                            qualifier: None,
                            name: "__lazy_scalar_probe".to_string(),
                            data_type: out_dt,
                            nullable: true,
                            depth: 1,
                        }));
                    }
                    if has_parent_reference(sub) {
                        *ok = false;
                        return Ok(Transformed::no(node));
                    }
                    let Some(kind) = classify_lazy_scalar(sub, scope) else {
                        *ok = false;
                        return Ok(Transformed::no(node));
                    };
                    let out_dt = sub.schema().field(0).data_type.clone();
                    collected.push(((**sub).clone(), kind));
                    // Replace with an opaque outer column of the subquery's exact type (never a
                    // `NULL` literal) so `ConstantFolding` inside `expr_is_infallible_folded`
                    // cannot fold enclosing fallible operations (`1 / sub`, `CAST(sub AS INT)`,
                    // `sub + 1`, `CASE WHEN sub IS NULL THEN 1 ELSE 1/0 END`) into constants.
                    Ok(Transformed::yes(Expr::OuterColumn {
                        id: goose_ir::next_column_id(),
                        qualifier: None,
                        name: "__lazy_scalar_probe".to_string(),
                        data_type: out_dt,
                        nullable: true,
                        depth: 1,
                    }))
                }
                Expr::InSubquery { .. } | Expr::Exists { .. } => {
                    *ok = false;
                    Ok(Transformed::no(node))
                }
                _ => Ok(Transformed::no(node)),
            }
        })
        .map(|t| t.data)
        .unwrap_or_else(|_| {
            *ok = false;
            lit(false)
        })
    }

    fn scrub_plan(
        plan: LogicalPlan,
        scope: &mut Scope,
        collected: &mut Vec<(LogicalPlan, LazyScalarKind)>,
        ok: &mut bool,
    ) -> LogicalPlan {
        transform_plan_up(plan, &mut |mut node| {
            if !*ok {
                return Ok(Transformed::no(node));
            }
            let mut changed = false;
            match &mut node {
                LogicalPlan::Filter { predicate, .. } => {
                    if predicate.any_expr(&mut is_subquery) {
                        *predicate = scrub_expr(predicate.take(), scope, collected, ok);
                        changed = true;
                    }
                }
                LogicalPlan::Project { exprs, .. } => {
                    for e in exprs {
                        if e.any_expr(&mut is_subquery) {
                            *e = scrub_expr(e.take(), scope, collected, ok);
                            changed = true;
                        }
                    }
                }
                LogicalPlan::Join { condition, .. } => {
                    if let Some(cond) = condition
                        && cond.any_expr(&mut is_subquery)
                    {
                        *cond = scrub_expr(cond.take(), scope, collected, ok);
                        changed = true;
                    }
                }
                _ => {}
            }
            Ok(if changed {
                Transformed::yes(node)
            } else {
                Transformed::no(node)
            })
        })
        .map(|t| t.data)
        .unwrap_or_else(|_| {
            *ok = false;
            LogicalPlan::Values {
                schema: Schema::new(vec![]),
                rows: vec![],
            }
        })
    }

    let scrubbed = scrub_plan(subquery.clone(), scope, &mut collected, &mut ok);
    if !ok || collected.is_empty() {
        return None;
    }
    plan_is_infallible_subquery_mut(&scrubbed, scope).then_some(collected)
}

impl Rewrite {
    pub(crate) fn one_row_true(&mut self) -> LogicalPlan {
        let field =
            Field::new(self.fresh(), DataType::Boolean, false).with_id(goose_ir::next_column_id());
        LogicalPlan::Values {
            schema: Schema::new(vec![field]),
            rows: vec![vec![ScalarValue::Boolean(true)]],
        }
    }

    pub(crate) fn rebuild_checked_top(
        &mut self,
        input: LogicalPlan,
        distinct: bool,
        top_limit: Option<usize>,
        project_expr: &Expr,
        project_field: &Field,
        output_field: &Field,
    ) -> LogicalPlan {
        let fresh_proj = Field::new(
            self.fresh(),
            project_field.data_type.clone(),
            project_field.nullable,
        )
        .with_id(goose_ir::next_column_id());
        let mut plan = LogicalPlan::Project {
            input: Box::new(input),
            exprs: vec![project_expr.clone()],
            schema: Schema::new(vec![fresh_proj.clone()]),
        };
        if distinct {
            let fresh_out = Field::new(
                self.fresh(),
                output_field.data_type.clone(),
                output_field.nullable,
            )
            .with_id(goose_ir::next_column_id());
            plan = LogicalPlan::Aggregate {
                input: Box::new(plan),
                group_exprs: vec![col_ref(&fresh_proj)],
                aggr_exprs: vec![],
                grouping_sets: vec![],
                default_groups: vec![],
                schema: Schema::new(vec![fresh_out]),
            };
        }
        if let Some(fetch) = top_limit {
            plan = LogicalPlan::Limit {
                input: Box::new(plan),
                skip: 0,
                fetch: Some(fetch),
            };
        }
        LogicalPlan::Limit {
            input: Box::new(plan),
            skip: 0,
            fetch: Some(2),
        }
    }

    /// Prepares a lazily-guarded scalar subquery probe.
    ///
    /// Returns `(sub_ok, sub_fail, eval_source)`:
    /// - `sub_ok`: 1 row (`true`) iff the subquery is proven error-free AND returns `<= 1` row;
    /// - `sub_fail`: 1 row (`true`) iff the subquery would error or return `> 1` row;
    /// - `eval_source`: either a precomputed infallible `sub2_proj` (`Ok`) or a `CheckedTop` recipe
    ///   (`Err`) whose real evaluation must be gated by `effective_perm`.
    pub(crate) fn prepare_lazy_scalar(
        &mut self,
        sub: LogicalPlan,
        kind: LazyScalarKind,
    ) -> Result<(LogicalPlan, LogicalPlan, PreparedLazyEval), IrError> {
        match kind {
            LazyScalarKind::Infallible => {
                if sub.schema().len() != 1 {
                    return Err(one_column_error());
                }
                let planned = self.plan_unshared(sub)?;
                let mut sub2 = LogicalPlan::Limit {
                    input: Box::new(planned),
                    skip: 0,
                    fetch: Some(2),
                };
                self.share_outer(&mut sub2);
                let cnt_field = Field::new(self.fresh(), DataType::Int64, false)
                    .with_id(goose_ir::next_column_id());
                let mut cnt_agg = LogicalPlan::Aggregate {
                    input: Box::new(sub2.clone()),
                    group_exprs: vec![],
                    aggr_exprs: vec![count_star()],
                    grouping_sets: vec![],
                    default_groups: vec![],
                    schema: Schema::new(vec![cnt_field.clone()]),
                };
                self.share_permission_outer(&mut cnt_agg);
                let ok_field = Field::new(self.fresh(), DataType::Boolean, false)
                    .with_id(goose_ir::next_column_id());
                let sub_ok = LogicalPlan::Project {
                    input: Box::new(wrap_filter(
                        cnt_agg.clone(),
                        vec![goose_ir::binary(
                            col_ref(&cnt_field),
                            BinaryOp::LtEq,
                            lit(1_i64),
                        )],
                    )),
                    exprs: vec![lit(true)],
                    schema: Schema::new(vec![ok_field]),
                };
                let multi_field = Field::new(self.fresh(), DataType::Boolean, false)
                    .with_id(goose_ir::next_column_id());
                let sub_multi = LogicalPlan::Project {
                    input: Box::new(wrap_filter(
                        cnt_agg,
                        vec![goose_ir::binary(
                            col_ref(&cnt_field),
                            BinaryOp::Gt,
                            lit(1_i64),
                        )],
                    )),
                    exprs: vec![lit(true)],
                    schema: Schema::new(vec![multi_field]),
                };
                let out_orig = sub2.schema().field(0).clone();
                let (sub2_proj, mut sub2_fields) =
                    self.project_fresh_cols(sub2, std::slice::from_ref(&out_orig));
                let out_field = sub2_fields.remove(0).with_nullable(true);
                Ok((
                    sub_ok,
                    sub_multi,
                    PreparedLazyEval::Infallible {
                        sub2_proj: Box::new(sub2_proj),
                        out_field,
                    },
                ))
            }
            LazyScalarKind::CheckedTop(spec) => {
                let CheckedTopSpec {
                    err_pred,
                    distinct,
                    top_limit,
                    project_expr,
                    project_field,
                    output_field,
                    base_in,
                } = *spec;
                let mut shared_base = self.plan_unshared(base_in)?;
                self.share_outer(&mut shared_base);
                let mut err_probe =
                    self.limit_one_true(wrap_filter(shared_base.clone(), vec![err_pred]));
                self.share_outer(&mut err_probe);
                // Block `project_expr` when any input row would overflow so the cardinality probe
                // is 100% infallible even on overflowing inputs.
                let safe_base = left_anti(shared_base.clone(), err_probe.clone(), Vec::new());
                let safe_sub2 = self.rebuild_checked_top(
                    safe_base,
                    distinct,
                    top_limit,
                    &project_expr,
                    &project_field,
                    &output_field,
                );
                let cnt_field = Field::new(self.fresh(), DataType::Int64, false)
                    .with_id(goose_ir::next_column_id());
                let cnt_agg = LogicalPlan::Aggregate {
                    input: Box::new(safe_sub2),
                    group_exprs: vec![],
                    aggr_exprs: vec![count_star()],
                    grouping_sets: vec![],
                    default_groups: vec![],
                    schema: Schema::new(vec![cnt_field.clone()]),
                };
                let multi_field = Field::new(self.fresh(), DataType::Boolean, false)
                    .with_id(goose_ir::next_column_id());
                let cnt_multi = LogicalPlan::Project {
                    input: Box::new(wrap_filter(
                        cnt_agg,
                        vec![goose_ir::binary(
                            col_ref(&cnt_field),
                            BinaryOp::Gt,
                            lit(1_i64),
                        )],
                    )),
                    exprs: vec![lit(true)],
                    schema: Schema::new(vec![multi_field]),
                };
                let fail_field = Field::new(self.fresh(), DataType::Boolean, false)
                    .with_id(goose_ir::next_column_id());
                let mut sub_fail = LogicalPlan::Limit {
                    input: Box::new(LogicalPlan::Union {
                        inputs: vec![err_probe, cnt_multi],
                        schema: Schema::new(vec![fail_field]),
                    }),
                    skip: 0,
                    fetch: Some(1),
                };
                self.share_outer(&mut sub_fail);
                let one_row = self.one_row_true();
                let sub_ok = left_anti(one_row, sub_fail.clone(), Vec::new());
                let out_field = Field::new(self.fresh(), output_field.data_type.clone(), true)
                    .with_id(goose_ir::next_column_id());
                Ok((
                    sub_ok,
                    sub_fail,
                    PreparedLazyEval::CheckedTop(Box::new(PreparedCheckedTop {
                        shared_base,
                        distinct,
                        top_limit,
                        project_expr,
                        project_field,
                        output_field,
                        out_field,
                    })),
                ))
            }
        }
    }
}
