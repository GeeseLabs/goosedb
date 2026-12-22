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

use super::SqlBinder;
use super::query::reject_unnest;
use super::query::require_boolean;
use super::scope::BindScope;
use super::scope::ScopeCol;
use super::scope::ident_parts;
use crate::error::SqlError;
use crate::syntax::ast::Expr as SqlExpr;
use crate::syntax::ast::ExprKind;
use crate::syntax::ast::JoinConstraint;
use crate::syntax::ast::JoinOperator;
use crate::syntax::ast::TableFactor;
use crate::syntax::ast::Value;
use crate::syntax::ast::{self};

impl SqlBinder<'_> {
    pub(super) fn bind_table_with_joins(
        &mut self,
        twj: &ast::TableWithJoins,
    ) -> exn::Result<(LogicalPlan, BindScope), SqlError> {
        let (plan, scope) = self.bind_table_factor(&twj.relation)?;
        self.bind_joins(plan, scope, &twj.joins)
    }

    pub(super) fn bind_joins(
        &mut self,
        mut left_plan: LogicalPlan,
        mut left_scope: BindScope,
        joins: &[ast::Join],
    ) -> exn::Result<(LogicalPlan, BindScope), SqlError> {
        for join in joins {
            if is_unnest(&join.relation) || is_flatten(&join.relation) {
                let lateral = match &join.join_operator {
                    JoinOperator::CrossJoin(c) | JoinOperator::Join(c) | JoinOperator::Inner(c) => {
                        Some((false, c))
                    }
                    JoinOperator::Left(c) | JoinOperator::LeftOuter(c) => Some((true, c)),
                    _ => None,
                };
                if let Some((outer, constraint @ (JoinConstraint::On(_) | JoinConstraint::None))) =
                    lateral
                {
                    let on = if let JoinConstraint::On(expr) = constraint {
                        Some(expr)
                    } else {
                        None
                    };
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
            if let JoinOperator::AsOf {
                match_condition,
                constraint,
            } = &join.join_operator
            {
                let right = self.bind_table_factor(&join.relation)?;
                (left_plan, left_scope) =
                    self.bind_asof((left_plan, left_scope), right, match_condition, constraint)?;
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
                JoinOperator::Join(c) | JoinOperator::Inner(c) => (JoinType::Inner, c),
                JoinOperator::Left(c) | JoinOperator::LeftOuter(c) => (JoinType::Left, c),
                JoinOperator::FullOuter(c) => (JoinType::Full, c),
                JoinOperator::Right(c) | JoinOperator::RightOuter(c) => (JoinType::Right, c),
                JoinOperator::CrossJoin(c) => (JoinType::Cross, c),
                JoinOperator::Semi(c) | JoinOperator::LeftSemi(c) => (JoinType::LeftSemi, c),
                JoinOperator::Anti(c) | JoinOperator::LeftAnti(c) => (JoinType::LeftAnti, c),
                other => {
                    return Err(exn::Exn::new(SqlError::invalid_sql(format!(
                        "Unsupported join operator: {other:?}"
                    ))));
                }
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
                    JoinConstraint::On(expr) => SqlError::at_span(err, expr.span),
                    _ => err,
                })?;
        }

        Ok((left_plan, left_scope))
    }

    fn bind_asof(
        &mut self,
        (left, left_scope): (LogicalPlan, BindScope),
        (right, right_scope): (LogicalPlan, BindScope),
        match_condition: &SqlExpr,
        constraint: &JoinConstraint,
    ) -> exn::Result<(LogicalPlan, BindScope), SqlError> {
        // The token normalizer uses a Boolean match condition for ON-clause ASOF syntax.
        // Native ASOF has a separate time inequality and defaults to left preservation.
        let (kind, constraint) = match &match_condition.kind {
            ExprKind::Value(v) if matches!(v.value, Value::Boolean(_)) => {
                let kind = if v.value == Value::Boolean(true) {
                    JoinType::Left
                } else {
                    JoinType::Inner
                };
                if !matches!(constraint, JoinConstraint::On(_)) {
                    exn::bail!(SqlError::invalid_sql("ASOF requires an ON expression"));
                }
                (kind, constraint.clone())
            }
            _ => {
                let expr = match constraint {
                    JoinConstraint::On(extra) => ExprKind::BinaryOp {
                        left: Box::new(match_condition.clone()),
                        op: ast::BinaryOperator::And,
                        right: Box::new(extra.clone()),
                    }
                    .into(),
                    JoinConstraint::None => match_condition.clone(),
                    _ => exn::bail!(SqlError::invalid_sql("ASOF requires ON equality keys")),
                };
                (JoinType::Left, JoinConstraint::On(expr))
            }
        };
        // Reuse ordinary ON binding and its right-side ColumnId restamping.
        let (mut joined, scope) =
            self.apply_join(left, left_scope, right, right_scope, kind, &constraint)?;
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

    pub(super) fn apply_join(
        &mut self,
        left_plan: LogicalPlan,
        left_scope: BindScope,
        mut right_plan: LogicalPlan,
        mut right_scope: BindScope,
        join_type: JoinType,
        constraint: &JoinConstraint,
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
            right_scope = BindScope { cols: new_cols };
        }

        let mut combined_cols = left_scope.cols.clone();
        combined_cols.extend(right_scope.cols.clone());
        let combined_scope = BindScope {
            cols: combined_cols,
        };

        let natural;
        let constraint = if matches!(constraint, JoinConstraint::Natural) {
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
            &natural
        } else {
            constraint
        };
        let join_type = if join_type == JoinType::Inner
            && matches!(constraint, JoinConstraint::Using(columns) if columns.is_empty())
        {
            JoinType::Cross
        } else {
            join_type
        };

        let mut condition = None;
        let mut using = Vec::new();

        match constraint {
            JoinConstraint::None => {}
            JoinConstraint::On(expr) => {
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
            JoinConstraint::Using(cols) => {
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
                    let common =
                        DataType::super_type(&lc.data_type, &rc.data_type).ok_or_else(|| {
                            SqlError::type_mismatch(format!(
                                "Incompatible USING column '{}' types: {} and {}",
                                col_name.value, lc.data_type, rc.data_type
                            ))
                        })?;
                    // The merged column needs a common display type. Match on the same
                    // operands as ON before applying any potentially lossy projection.
                    using.push((
                        lc.orig_name,
                        goose_function::check::coerce_to(l_expr.clone(), &common),
                        goose_function::check::coerce_to(r_expr.clone(), &common),
                    ));
                    on.push(
                        goose_function::check::comparison_operands(l_expr, r_expr, BinaryOp::Eq)
                            .map_err(SqlError::from_function)?,
                    );
                }
                condition = goose_ir::join_condition(on, None);
            }
            other => {
                return Err(exn::Exn::new(SqlError::invalid_sql(format!(
                    "Unsupported join constraint: {other:?}"
                ))));
            }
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
        let scope = BindScope { cols: merged };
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
        (left_plan, left_scope): super::BoundSelect,
        (right_plan, right_scope): super::BoundSelect,
        join_type: JoinType,
        condition: Option<Expr>,
    ) -> exn::Result<(LogicalPlan, BindScope), SqlError> {
        if join_type.appends_subquery_value() {
            return Err(exn::Exn::new(SqlError::invalid_sql(
                "Internal subquery join in SQL FROM",
            )));
        }
        let out_scope = BindScope {
            cols: join_type
                .output_columns(left_scope.cols, right_scope.cols, |c| c.nullable = true),
        };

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

pub(super) fn is_unnest(factor: &TableFactor) -> bool {
    matches!(factor, TableFactor::Unnest { .. })
}

pub(super) fn is_flatten(factor: &TableFactor) -> bool {
    matches!(factor, TableFactor::Flatten { .. })
}

pub(super) fn is_lateral(factor: &TableFactor) -> bool {
    matches!(
        factor,
        TableFactor::Derived { lateral: true, .. } | TableFactor::Flatten { lateral: true, .. }
    )
}
