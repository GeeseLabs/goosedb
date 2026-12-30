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

use crate::DataType;
use crate::Expr;
use crate::IrError;
use crate::Schema;
use crate::verify::Check;
use crate::verify::EnclosingScope;
use crate::verify::NameResolution;
use crate::verify::Phase;
use crate::verify::Verifier;
use crate::verify::VerifyErrorKind;

fn column_name(qualifier: Option<&str>, name: &str, id: crate::ColumnId) -> String {
    match qualifier {
        Some(q) => format!("{q}.{name}{id}"),
        None => format!("{name}{id}"),
    }
}

impl Verifier<'_> {
    pub(crate) fn exprs(&mut self, exprs: &[Expr], schema: &Schema, slot: &str) -> Check {
        for (i, expr) in exprs.iter().enumerate() {
            self.expr_at(expr, schema, format!("{slot}[{i}]"))?;
        }
        Ok(())
    }

    pub(crate) fn expr_at(&mut self, expr: &Expr, schema: &Schema, slot: String) -> Check {
        self.scoped(slot, |v| v.expr(expr, schema))
    }

    pub(crate) fn predicate(&mut self, expr: &Expr, schema: &Schema, slot: String) -> Check {
        self.scoped(slot, |v| {
            v.expr(expr, schema)?;
            v.boolean(expr)
        })
    }

    pub(crate) fn boolean(&self, expr: &Expr) -> Check {
        match expr.get_type() {
            DataType::Boolean => Ok(()),
            data_type => self.fail(VerifyErrorKind::NonBooleanPredicate { data_type }),
        }
    }

    fn binder_only(&self, expr: &Expr) -> Option<&'static str> {
        if self.phase == Phase::Bound {
            return None;
        }
        Some(match expr {
            Expr::ScalarSubquery(_) => "scalar subquery",
            Expr::Exists { .. } => "EXISTS subquery",
            Expr::InSubquery { .. } => "IN subquery",
            Expr::OuterColumn { .. } => "outer column reference",
            _ => return None,
        })
    }

    pub(crate) fn expr(&mut self, expr: &Expr, schema: &Schema) -> Check {
        self.expr_in(expr, schema, false)
    }

    #[stacksafe::stacksafe]
    fn expr_in(&mut self, expr: &Expr, schema: &Schema, aggregate_arg: bool) -> Check {
        if let Some(construct) = self.binder_only(expr) {
            return self.fail(VerifyErrorKind::BinderOnly { construct });
        }
        let aggregate_arg = aggregate_arg || matches!(expr, Expr::Aggregate { .. });
        expr.try_for_each_child(|child| self.expr_in(child, schema, aggregate_arg))?;
        match expr {
            Expr::Column {
                id,
                qualifier,
                name,
                data_type,
            } => {
                let column = column_name(qualifier.as_deref(), name, *id);
                let resolved = match schema.index_of_id(*id) {
                    Some(index) => schema.field(index).data_type.clone(),
                    None => match schema.resolve_column(*id, qualifier.as_deref(), name) {
                        Some(index) => {
                            self.note_name(&column);
                            schema.field(index).data_type.clone()
                        }
                        None => match self.lateral_type(*id, qualifier.as_deref(), name) {
                            Some(resolved) => {
                                self.note_correlated(&column);
                                resolved
                            }
                            None => return self.fail(VerifyErrorKind::UnresolvedColumn { column }),
                        },
                    },
                };
                if resolved != *data_type {
                    return self.fail(VerifyErrorKind::ColumnType {
                        column,
                        stored: data_type.clone(),
                        resolved,
                    });
                }
                Ok(())
            }
            Expr::OuterColumn {
                id,
                qualifier,
                name,
                data_type,
                depth,
                ..
            } => {
                let column = column_name(qualifier.as_deref(), name, *id);
                if *depth == 0 {
                    return self.fail(VerifyErrorKind::UnresolvedColumn { column });
                }
                // Subquery boundaries always count +1 in `depth`. Intermediate join-right
                // boundaries count +1 when bound as `LATERAL` and +0 for non-lateral joins or
                // after an enclosing dependent-join scope has been lowered.
                let mut inner_subqueries = 0usize;
                let mut inner_laterals = 0usize;
                let mut type_mismatch = None;
                for (i, enclosing) in self.enclosing.iter().enumerate().rev() {
                    let reachable = *depth > inner_subqueries
                        && *depth <= inner_subqueries + inner_laterals + 1;
                    if reachable {
                        let scope = enclosing.schema();
                        match scope.resolve_column(*id, qualifier.as_deref(), name) {
                            Some(index) if scope.field(index).data_type == *data_type => {
                                if matches!(enclosing, EnclosingScope::Lateral(_)) {
                                    self.note_correlated(&column);
                                }
                                return Ok(());
                            }
                            Some(index) => {
                                let resolved = scope.field(index).data_type.clone();
                                if id.is_bound() && scope.index_of_id(*id).is_some() {
                                    return self.fail(VerifyErrorKind::ColumnType {
                                        column,
                                        stored: data_type.clone(),
                                        resolved,
                                    });
                                }
                                type_mismatch.get_or_insert(resolved);
                            }
                            None if aggregate_arg
                                && matches!(enclosing, EnclosingScope::Subquery(_))
                                && self.group_inputs.iter().any(|(level, input)| {
                                    *level == i
                                        && input
                                            .resolve_column(*id, qualifier.as_deref(), name)
                                            .is_some_and(|idx| {
                                                input.field(idx).data_type == *data_type
                                            })
                                }) =>
                            {
                                self.note_correlated(&column);
                                return Ok(());
                            }
                            None => {}
                        }
                    }
                    match enclosing {
                        EnclosingScope::Subquery(_) => inner_subqueries += 1,
                        EnclosingScope::Lateral(_) => inner_laterals += 1,
                    }
                }
                if let Some(resolved) = type_mismatch {
                    return self.fail(VerifyErrorKind::ColumnType {
                        column,
                        stored: data_type.clone(),
                        resolved,
                    });
                }
                self.fail(VerifyErrorKind::UnresolvedColumn { column })
            }
            Expr::ScalarSubquery(subquery)
            | Expr::Exists { subquery, .. }
            | Expr::InSubquery { subquery, .. } => {
                if matches!(expr, Expr::ScalarSubquery(_)) && subquery.schema().len() != 1 {
                    return self
                        .invalid(IrError::invalid_plan("Scalar subquery requires one column"));
                }
                self.enclosing
                    .push(EnclosingScope::Subquery(schema.clone()));
                let result = self.plan(subquery, "subquery:".into());
                self.enclosing.pop();
                result
            }
            Expr::Aggregate {
                filter: Some(filter),
                ..
            } => {
                self.scoped("FILTER".into(), |v| v.boolean(filter))?;
                self.derive(expr)
            }
            _ => self.derive(expr),
        }
    }

    fn note_name(&mut self, column: &str) {
        let path = self.path.join(" > ");
        self.report.name_resolved.push(NameResolution {
            path,
            column: column.to_owned(),
        });
    }

    fn note_correlated(&mut self, column: &str) {
        let path = self.path.join(" > ");
        self.report.correlated.push(NameResolution {
            path,
            column: column.to_owned(),
        });
    }

    /// Bound plans keep a lateral join's references to its left input until decorrelation.
    fn lateral_type(
        &self,
        id: crate::ColumnId,
        qualifier: Option<&str>,
        name: &str,
    ) -> Option<DataType> {
        if self.phase != Phase::Bound {
            return None;
        }
        self.enclosing.iter().rev().find_map(|enclosing| {
            let EnclosingScope::Lateral(scope) = enclosing else {
                return None;
            };
            scope
                .resolve_column(id, qualifier, name)
                .map(|index| scope.field(index).data_type.clone())
        })
    }

    fn derive(&self, expr: &Expr) -> Check {
        let structural = match expr {
            Expr::BinaryExpr { op, .. }
                if op.is_comparison() || op.is_logical() || op.is_distinct_comparison() =>
            {
                Some(DataType::Boolean)
            }
            Expr::UnaryExpr {
                op: crate::UnaryOp::Not,
                ..
            } => Some(DataType::Boolean),
            _ => None,
        };
        let derived = match (self.oracle, structural) {
            (Some(oracle), _) => match oracle.derive_type(expr) {
                Ok(derived) => derived,
                Err(e) => {
                    return self.fail(VerifyErrorKind::ExprInvalid {
                        expr: expr.to_string(),
                        reason: e.to_string(),
                    });
                }
            },
            (None, structural) => structural,
        };
        match derived {
            Some(derived) if derived != expr.get_type() => self.fail(VerifyErrorKind::ExprType {
                expr: expr.to_string(),
                stored: expr.get_type(),
                derived,
            }),
            _ => Ok(()),
        }
    }
}
