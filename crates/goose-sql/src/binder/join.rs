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

use std::collections::HashSet;

use goose_ir::AsofJoinType;
use goose_ir::AsofMatchOp;
use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::Schema;
use goose_ir::col_with_id;
use goose_ir::next_column_id;
use goose_ir::scalar_fn;

use crate::binder::SqlBinder;
use crate::binder::query::reject_unnest;
use crate::binder::query::require_boolean;
use crate::binder::scan::PreparedSeries;
use crate::binder::scan::series_table_function;
use crate::binder::scope::BindScope;
use crate::binder::scope::ScopeCol;
use crate::binder::scope::ident_parts;
use crate::error::SqlError;
use crate::syntax::ast;
use crate::syntax::ast::Expr as SqlExpr;
use crate::syntax::ast::ExprKind;
use crate::syntax::ast::JoinConstraint;
use crate::syntax::ast::JoinKind;
use crate::syntax::ast::JoinOperator;
use crate::syntax::ast::TableFactor;

impl SqlBinder<'_> {
    pub(crate) fn bind_table_with_joins(
        &mut self,
        twj: &ast::TableWithJoins,
    ) -> exn::Result<(LogicalPlan, BindScope), SqlError> {
        let (plan, scope) = self.bind_table_factor(&twj.relation)?;
        self.bind_joins(plan, scope, &twj.joins)
    }

    pub(crate) fn bind_joins(
        &mut self,
        mut left_plan: LogicalPlan,
        mut left_scope: BindScope,
        joins: &[ast::Join],
    ) -> exn::Result<(LogicalPlan, BindScope), SqlError> {
        for join in joins {
            if is_unnest(&join.relation) || is_flatten(&join.relation) {
                let lateral = match &join.join_operator {
                    JoinOperator::Cross => Some((false, None)),
                    JoinOperator::Regular {
                        kind: JoinKind::Inner,
                        constraint: JoinConstraint::On(expr),
                    } => Some((false, Some(expr))),
                    JoinOperator::Regular {
                        kind: JoinKind::LeftOuter,
                        constraint: JoinConstraint::On(expr),
                    } => Some((true, Some(expr))),
                    _ => None,
                };
                if let Some((outer, on)) = lateral {
                    (left_plan, left_scope) = if is_flatten(&join.relation) {
                        self.bind_flatten_join(left_plan, left_scope, &join.relation, outer, on)?
                    } else {
                        self.bind_unnest_join(left_plan, left_scope, &join.relation, outer, on)?
                    };
                    continue;
                }
                if matches!(join.relation, TableFactor::Flatten { lateral: true, .. }) {
                    exn::bail!(SqlError::invalid_sql(
                        "LATERAL requires a CROSS, INNER, or LEFT join"
                    ));
                }
            }
            if let Some(series) = series_table_function(&join.relation) {
                let prepared = self
                    .prepare_series(&series, &left_scope)
                    .map_err(|err| SqlError::at_span(err, series.span))?;
                if let PreparedSeries::Unnest { expr, uses_left } = prepared {
                    let correlated_or_lateral = series.lateral || uses_left;
                    let lateral_join = match &join.join_operator {
                        JoinOperator::Cross => Some((false, None)),
                        JoinOperator::Regular {
                            kind: JoinKind::Inner,
                            constraint: JoinConstraint::On(on),
                        } => Some((false, Some(on))),
                        JoinOperator::Regular {
                            kind: JoinKind::LeftOuter,
                            constraint: JoinConstraint::On(on),
                        } => Some((true, Some(on))),
                        _ => None,
                    };
                    if let Some((outer, on)) = lateral_join {
                        (left_plan, left_scope) = self.bind_series_unnest_join(
                            left_plan, left_scope, &series, expr, outer, on,
                        )?;
                        continue;
                    }
                    if correlated_or_lateral {
                        match &join.join_operator {
                            JoinOperator::Regular {
                                kind: JoinKind::Inner | JoinKind::LeftOuter,
                                constraint: JoinConstraint::Using(_) | JoinConstraint::Natural,
                            } => exn::bail!(
                                SqlError::invalid_sql(
                                    "LATERAL table functions require ON rather than USING or NATURAL"
                                )
                                .with_span(series.span)
                            ),
                            _ => exn::bail!(
                                SqlError::invalid_sql(
                                    "LATERAL requires a CROSS, INNER, or LEFT join"
                                )
                                .with_span(series.span)
                            ),
                        }
                    }
                }
            }
            if let JoinOperator::AsOf {
                left,
                match_condition,
                on,
            } = &join.join_operator
            {
                if is_lateral(&join.relation) {
                    exn::bail!(SqlError::invalid_sql(
                        "LATERAL requires a CROSS, INNER, or LEFT join"
                    ));
                }
                let right = self.bind_table_factor(&join.relation)?;
                (left_plan, left_scope) = self.bind_asof(
                    (left_plan, left_scope),
                    right,
                    *left,
                    match_condition.as_ref(),
                    on.as_ref(),
                )?;
                continue;
            }
            let lateral = is_lateral(&join.relation);
            let (right_plan, right_scope) = if lateral {
                self.outer_scopes.push(left_scope.clone());
                let bound = self.bind_table_factor(&join.relation);
                self.outer_scopes.pop();
                bound?
            } else {
                self.bind_table_factor(&join.relation)?
            };
            let (join_type, constraint) = match &join.join_operator {
                JoinOperator::Cross => (JoinType::Cross, None),
                JoinOperator::Regular { kind, constraint } => {
                    let join_type = match kind {
                        JoinKind::Inner => JoinType::Inner,
                        JoinKind::LeftOuter => JoinType::Left,
                        JoinKind::RightOuter => JoinType::Right,
                        JoinKind::FullOuter => JoinType::Full,
                        JoinKind::LeftSemi => JoinType::LeftSemi,
                        JoinKind::LeftAnti => JoinType::LeftAnti,
                    };
                    (join_type, Some(constraint))
                }
                JoinOperator::AsOf { .. } => unreachable!("handled ASOF above"),
            };

            if lateral
                && !matches!(
                    join_type,
                    JoinType::Cross | JoinType::Inner | JoinType::Left
                )
            {
                exn::bail!(SqlError::invalid_sql(
                    "LATERAL requires a CROSS, INNER, or LEFT join"
                ));
            }

            (left_plan, left_scope) = self
                .apply_join(
                    left_plan,
                    left_scope,
                    right_plan,
                    right_scope,
                    join_type,
                    constraint,
                )
                .map_err(|err| match constraint {
                    Some(JoinConstraint::On(expr)) => SqlError::at_span(err, expr.span),
                    _ => err,
                })?;
        }

        Ok((left_plan, left_scope))
    }

    fn bind_asof(
        &mut self,
        (left, left_scope): (LogicalPlan, BindScope),
        (right, right_scope): (LogicalPlan, BindScope),
        left_preserving: bool,
        match_condition: Option<&SqlExpr>,
        on: Option<&SqlExpr>,
    ) -> exn::Result<(LogicalPlan, BindScope), SqlError> {
        let kind = if left_preserving {
            JoinType::Left
        } else {
            JoinType::Inner
        };
        let combined = match (match_condition, on) {
            (Some(mc), Some(extra)) => ExprKind::BinaryOp {
                left: Box::new(mc.clone()),
                op: ast::BinaryOperator::And,
                right: Box::new(extra.clone()),
            }
            .into(),
            (Some(mc), None) => mc.clone(),
            (None, Some(extra)) => extra.clone(),
            (None, None) => exn::bail!(SqlError::invalid_sql("ASOF requires an ON expression")),
        };
        let constraint = JoinConstraint::On(combined);
        // Reuse ordinary ON binding and its right-side ColumnId restamping.
        let (mut joined, scope) = self.apply_join(
            left,
            left_scope,
            right,
            right_scope,
            kind,
            Some(&constraint),
        )?;
        let LogicalPlan::Join {
            left,
            right,
            condition,
            schema,
            ..
        } = &mut joined
        else {
            unreachable!("ASOF uses an ON constraint")
        };
        let invalid_match = || {
            SqlError::invalid_sql(
                "ASOF requires one inequality comparing the left and right inputs",
            )
        };
        let left_schema = left.schema();
        let right_schema = right.schema();
        let (on, mut filter) =
            goose_ir::split_join_condition(condition.as_ref(), &left_schema, &right_schema);
        let Some(Expr::BinaryExpr {
            op,
            left: lhs,
            right: rhs,
            ..
        }) = filter.as_mut()
        else {
            exn::bail!(invalid_match());
        };
        let match_op = match op {
            BinaryOp::GtEq => AsofMatchOp::GtEq,
            BinaryOp::Gt => AsofMatchOp::Gt,
            BinaryOp::LtEq => AsofMatchOp::LtEq,
            BinaryOp::Lt => AsofMatchOp::Lt,
            _ => exn::bail!(invalid_match()),
        };
        let uses_only = |expr: &Expr, schema: &Schema| {
            let mut keys = HashSet::new();
            expr.referenced_column_ids(&mut keys);
            !keys.is_empty() && keys.iter().all(|&key| schema.index_of_id(key).is_some())
        };
        let (left_time, right_time, match_op) =
            if uses_only(lhs, &left_schema) && uses_only(rhs, &right_schema) {
                (lhs.take(), rhs.take(), match_op)
            } else if uses_only(rhs, &left_schema) && uses_only(lhs, &right_schema) {
                (rhs.take(), lhs.take(), match_op.reverse())
            } else {
                exn::bail!(SqlError::invalid_sql(
                    "ASOF inequality must compare expressions from opposite inputs"
                ));
            };
        Ok((
            LogicalPlan::Join {
                left: std::mem::take(left),
                right: std::mem::take(right),
                kind: goose_ir::JoinKind::asof(
                    if kind == JoinType::Left {
                        AsofJoinType::Left
                    } else {
                        AsofJoinType::Inner
                    },
                    left_time,
                    right_time,
                    match_op,
                ),
                condition: goose_ir::join_condition(on, None),
                schema: schema.clone(),
            },
            scope,
        ))
    }

    pub(crate) fn apply_join(
        &mut self,
        left_plan: LogicalPlan,
        left_scope: BindScope,
        mut right_plan: LogicalPlan,
        mut right_scope: BindScope,
        join_type: JoinType,
        constraint: Option<&JoinConstraint>,
    ) -> exn::Result<(LogicalPlan, BindScope), SqlError> {
        // Re-stamp fresh ColumnIds ONLY if both join inputs share an identical ColumnId
        // (e.g., self-joining the same CTE twice). Ordinary table self-joins already have
        // disjoint ColumnIds on each TableScan and require zero rename Project wrappers.
        let left_ids: HashSet<ColumnId> = left_scope
            .cols
            .iter()
            .filter(|c| c.id.is_bound())
            .map(|c| c.id)
            .collect();
        let has_id_collision = right_scope
            .cols
            .iter()
            .any(|c| c.id.is_bound() && left_ids.contains(&c.id));

        if has_id_collision {
            let mut proj_exprs = Vec::with_capacity(right_scope.cols.len());
            let mut new_cols = Vec::with_capacity(right_scope.cols.len());
            let mut fields = Vec::with_capacity(right_scope.cols.len());

            for mut c in right_scope.cols {
                let expr = col_with_id(c.id, None, &c.ir_name, c.data_type.clone());
                let new_id = if left_ids.contains(&c.id) {
                    next_column_id()
                } else {
                    c.id
                };
                proj_exprs.push(expr);
                fields.push(
                    Field::new(c.ir_name.clone(), c.data_type.clone(), c.nullable).with_id(new_id),
                );
                c.id = new_id;
                new_cols.push(c);
            }
            right_plan = LogicalPlan::Project {
                input: Box::new(right_plan),
                exprs: proj_exprs,
                schema: Schema::new(fields),
            };
            right_scope = BindScope::new(new_cols);
        }

        let mut combined_cols = left_scope.cols.clone();
        combined_cols.extend(right_scope.cols.clone());
        let combined_scope = BindScope::new(combined_cols);

        let natural;
        let constraint = if matches!(constraint, Some(JoinConstraint::Natural)) {
            let mut seen = HashSet::new();
            let visible = |column: &&ScopeCol| !column.qualified_only && !column.hidden;
            let right_names: HashSet<_> = right_scope
                .cols
                .iter()
                .filter(visible)
                .map(|col| col.orig_name.as_str())
                .collect();
            natural = JoinConstraint::Using(
                left_scope
                    .cols
                    .iter()
                    .filter(visible)
                    .map(|col| col.orig_name.as_str())
                    .filter(|name| right_names.contains(name) && seen.insert(*name))
                    .map(|name| ast::ObjectName::from(vec![ast::Ident::with_quote('"', name)]))
                    .collect(),
            );
            Some(&natural)
        } else {
            constraint
        };
        let join_type = if join_type == JoinType::Inner
            && matches!(constraint, Some(JoinConstraint::Using(columns)) if columns.is_empty())
        {
            JoinType::Cross
        } else {
            join_type
        };

        let mut condition = None;
        let mut using = Vec::new();

        match constraint {
            None => {}
            Some(JoinConstraint::On(expr)) => {
                let bound = self.bind_expr(expr, &combined_scope)?;
                reject_unnest(&bound, "JOIN ON")?;
                require_boolean(&bound, "JOIN ON")?;
                if self.contains_aggregate(&bound) {
                    exn::bail!(SqlError::invalid_sql(
                        "Aggregate functions are not allowed in JOIN ON"
                    ));
                }
                if self.contains_grouping(&bound) {
                    exn::bail!(SqlError::invalid_sql("GROUPING is not allowed in JOIN ON"));
                }
                if self.contains_window(&bound) {
                    exn::bail!(SqlError::invalid_sql(
                        "Window functions are not allowed in JOIN ON"
                    ));
                }
                condition = Some(bound);
            }
            Some(JoinConstraint::Using(cols)) => {
                let mut seen = HashSet::new();
                let mut on = Vec::new();
                for obj_name in cols {
                    let span = obj_name.0.first().and_then(|id| id.span);
                    let parts = ident_parts(obj_name);
                    let [col_name] = parts.as_slice() else {
                        exn::bail!(SqlError::invalid_sql(
                            "USING requires unqualified column names"
                        ));
                    };
                    let lc = left_scope
                        .resolve(None, *col_name)
                        .map_err(|err| err.into_sql_error().with_span(span))?;
                    if !seen.insert(lc.id) {
                        exn::bail!(
                            SqlError::invalid_sql(format!(
                                "Column '{}' appears more than once in USING",
                                col_name.value
                            ))
                            .with_span(span)
                        );
                    }
                    let rc = right_scope
                        .resolve(None, *col_name)
                        .map_err(|err| err.into_sql_error().with_span(span))?;
                    let l_expr = col_with_id(lc.id, None, &lc.ir_name, lc.data_type.clone());
                    let r_expr = col_with_id(rc.id, None, &rc.ir_name, rc.data_type.clone());
                    if !matches!(join_type, JoinType::LeftAnti | JoinType::LeftSemi) {
                        let ir_span = crate::error::IntoIrSpan::into_ir_span(span);
                        let is_float_exact_numeric_pair = |a: &DataType, b: &DataType| {
                            (matches!(a, DataType::Float32 | DataType::Float64)
                                && (b.is_integer() || matches!(b, DataType::Decimal(..))))
                                || (matches!(b, DataType::Float32 | DataType::Float64)
                                    && (a.is_integer() || matches!(a, DataType::Decimal(..))))
                        };
                        // The merged column needs a common display type. Match on the same
                        // exact operands as ON before applying any potentially lossy projection
                        // (including exact integer/decimal vs float USING joins).
                        let common = if is_float_exact_numeric_pair(&lc.data_type, &rc.data_type) {
                            DataType::Float64
                        } else {
                            goose_function::common_type::common_type(
                                &[
                                    goose_function::common_type::TypeInput::typed(
                                        lc.data_type.clone(),
                                        None,
                                    ),
                                    goose_function::common_type::TypeInput::typed(
                                        rc.data_type.clone(),
                                        ir_span,
                                    ),
                                ],
                                &format!("USING column '{}'", col_name.value),
                            )
                            .map_err(SqlError::from_function)?
                        };
                        using.push((
                            lc.orig_name,
                            goose_function::check::coerce_to(l_expr.clone(), &common),
                            goose_function::check::coerce_to(r_expr.clone(), &common),
                        ));
                    }
                    on.push(
                        goose_function::check::comparison_operands(l_expr, r_expr, BinaryOp::Eq)
                            .map_err(SqlError::from_function)?,
                    );
                }
                condition = goose_ir::join_condition(on, None);
            }
            Some(JoinConstraint::Natural) => unreachable!("expanded NATURAL above"),
        }

        let (plan, mut scope) = self.join_plans(
            (left_plan, left_scope),
            (right_plan, right_scope),
            join_type,
            condition,
        )?;
        if using.is_empty() || matches!(join_type, JoinType::LeftAnti | JoinType::LeftSemi) {
            return Ok((plan, scope));
        }
        let schema = plan.schema();
        let mut projections = Vec::new();
        let mut merged = Vec::new();
        for (name, l, r) in using {
            let mut l_keys = HashSet::new();
            let mut r_keys = HashSet::new();
            l.referenced_column_ids(&mut l_keys);
            r.referenced_column_ids(&mut r_keys);
            let mut hidden = true;
            for c in &mut scope.cols {
                if l_keys.contains(&c.id) || r_keys.contains(&c.id) {
                    c.qualified_only = true;
                    hidden &= c.hidden;
                }
            }
            let e = match join_type {
                JoinType::Right => r,
                JoinType::Full => scalar_fn(ScalarFunc::Coalesce, vec![l, r]),
                _ => l,
            };
            let merged_id = next_column_id();
            let field = e.to_field(&schema).map_err(SqlError::from)?;
            merged.push(ScopeCol {
                id: merged_id,
                qualified_only: false,
                hidden,
                qualifier_parts: Vec::new(),
                qualifier_suffixes: false,
                orig_name: name.clone(),
                ir_name: name.clone(),
                data_type: field.data_type,
                nullable: field.nullable,
            });
            projections.push(e);
        }
        for c in &scope.cols {
            projections.push(col_with_id(c.id, None, &c.ir_name, c.data_type.clone()));
        }
        merged.extend(scope.cols);
        let scope = BindScope::new(merged);
        Ok((
            LogicalPlan::Project {
                input: Box::new(plan),
                exprs: projections,
                schema: scope.schema(),
            },
            scope,
        ))
    }

    fn join_plans(
        &mut self,
        (left_plan, left_scope): crate::binder::BoundSelect,
        (right_plan, right_scope): crate::binder::BoundSelect,
        join_type: JoinType,
        condition: Option<Expr>,
    ) -> exn::Result<(LogicalPlan, BindScope), SqlError> {
        if join_type.appends_subquery_value() {
            return Err(exn::Exn::new(SqlError::invalid_sql(
                "Internal subquery join in SQL FROM",
            )));
        }
        let out_scope =
            BindScope::new(
                join_type.output_columns(left_scope.cols, right_scope.cols, |c| c.nullable = true),
            );

        let out_schema = out_scope.schema();
        let plan = LogicalPlan::Join {
            left: Box::new(left_plan),
            right: Box::new(right_plan),
            kind: join_type.into(),
            condition,
            schema: out_schema,
        };
        Ok((plan, out_scope))
    }
}

pub(crate) fn is_unnest(factor: &TableFactor) -> bool {
    matches!(factor, TableFactor::Unnest { .. })
}

pub(crate) fn is_flatten(factor: &TableFactor) -> bool {
    matches!(factor, TableFactor::Flatten { .. })
}

pub(crate) fn is_lateral(factor: &TableFactor) -> bool {
    match factor {
        TableFactor::Derived { lateral, .. }
        | TableFactor::Flatten { lateral, .. }
        | TableFactor::Table { lateral, .. } => *lateral,
        TableFactor::Pivot { table, .. } | TableFactor::Unpivot { table, .. } => is_lateral(table),
        _ => false,
    }
}

pub(crate) fn reject_right_or_full_join(
    joins: &[ast::Join],
    context: &str,
) -> exn::Result<(), SqlError> {
    for join in joins {
        if matches!(
            join.join_operator,
            JoinOperator::Regular {
                kind: JoinKind::RightOuter | JoinKind::FullOuter,
                ..
            }
        ) {
            exn::bail!(SqlError::invalid_sql(format!(
                "{context} does not support RIGHT or FULL OUTER JOIN"
            )));
        }
    }
    Ok(())
}
