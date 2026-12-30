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

use goose_ir::CteDef;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::next_column_id;
use goose_ir::recursion;
use goose_ir::recursion::RecursiveCte;

use crate::binder::SqlBinder;
use crate::binder::query::allocate_cte_id;
use crate::binder::query::set_operation::align;
use crate::binder::query::set_operation::common_types;
use crate::binder::scan::rename_table_columns;
use crate::error::SqlError;
use crate::syntax::ast;
use crate::syntax::ast::SetExpr;
use crate::syntax::ast::SetOperator;

/// Rebinding rounds before a recursive term whose types keep widening is rejected.
const MAX_TYPE_ROUNDS: usize = 4;
const MAX_DECIMAL_PRECISION: u8 = 38;

impl SqlBinder<'_> {
    /// Binds a definition under WITH RECURSIVE. Returns `None` when it does not reference itself.
    pub(crate) fn bind_recursive_cte(
        &mut self,
        name: &str,
        cte: &ast::Cte,
    ) -> exn::Result<Option<CteDef>, SqlError> {
        let query = &cte.query;
        let SetExpr::SetOperation {
            left,
            right,
            op: SetOperator::Union,
            set_quantifier,
        } = query.body.as_ref()
        else {
            return Ok(None);
        };
        let (all, by_name) = (set_quantifier.all, set_quantifier.by_name);
        if by_name || query.with.is_some() {
            return Ok(None);
        }

        let mut base_sites = Vec::new();
        let base = self.bind_set_expr(left, Some(&mut base_sites))?;
        let base_schema = base.schema();
        // The declared column list names the working table too.
        let columns =
            rename_table_columns(LogicalPlan::empty(base_schema.clone()), &cte.alias.columns)?
                .schema()
                .fields;
        let id = recursion::recursive_cte_id(allocate_cte_id());
        let mut types: Vec<_> = columns.iter().map(|f| f.data_type.clone()).collect();
        for round in 0..MAX_TYPE_ROUNDS {
            // Later iterations may produce NULL in any column.
            let schema = Schema::new(
                columns
                    .iter()
                    .zip(&types)
                    .map(|(field, ty)| {
                        Field::new(field.name.clone(), ty.clone(), true).with_id(next_column_id())
                    })
                    .collect(),
            );
            let scope = self.ctes.last_mut().expect("active WITH scope");
            scope.working_table = Some((id, schema.clone()));
            let mut step_sites = Vec::new();
            let step = self.bind_set_expr(right, Some(&mut step_sites));
            let scope = self.ctes.last_mut().expect("active WITH scope");
            scope.working_table = None;
            let step = step?;
            if recursion::count_references(&step, id) == 0 {
                return Ok(None);
            }
            validate_modifiers(name, &query.modifiers)?;
            validate_recursive_term(name, &step, id)?;
            if [&base, &step].into_iter().any(is_correlated) {
                exn::bail!(SqlError::invalid_sql(format!(
                    "Recursive CTE '{name}' cannot reference columns of an outer query"
                )));
            }
            let step_schema = step.schema();
            if step_schema.len() != columns.len() {
                exn::bail!(SqlError::invalid_sql(format!(
                    "Recursive CTE '{name}' column count mismatch: the non-recursive term has {} \
                     and the recursive term has {}",
                    columns.len(),
                    step_schema.len()
                )));
            }
            let branches = [
                (&base_schema, base_sites.as_slice()),
                (&step_schema, step_sites.as_slice()),
            ];
            let mut common = common_types(columns.len(), branches.into_iter())?;
            // Only accelerate columns that keep growing. A narrower step still fits
            // the working type chosen in a previous round.
            if round > 0 {
                for (next, current) in common.iter_mut().zip(&types) {
                    if next.widens_to(current) {
                        next.clone_from(current);
                    } else if let DataType::Decimal(precision, _) = next {
                        *precision = MAX_DECIMAL_PRECISION;
                    }
                }
            }
            if common == types {
                let definition = RecursiveCte {
                    id,
                    distinct: !all,
                    base: align(base, base_schema, &types, &base_sites),
                    step: align(step, step_schema, &types, &step_sites),
                    schema,
                };
                return Ok(Some(definition.into_definition()));
            }
            types = common;
        }
        exn::bail!(SqlError::new(
            goose_ir::ErrorCode::TypeMismatch,
            format!(
                "Column types of recursive CTE '{name}' widen on every iteration; CAST the \
                 recursive term to a fixed type"
            )
        ))
    }
}

fn is_correlated(plan: &LogicalPlan) -> bool {
    fn has_outer(plan: &LogicalPlan, min_depth: usize) -> bool {
        plan.any_expr(&mut |e| match e {
            Expr::OuterColumn { depth, .. } => *depth >= min_depth,
            Expr::ScalarSubquery(p)
            | Expr::Exists { subquery: p, .. }
            | Expr::InSubquery { subquery: p, .. } => has_outer(p, min_depth + 1),
            _ => false,
        })
    }
    has_outer(plan, 1)
}

fn validate_modifiers(name: &str, modifiers: &ast::QueryModifiers) -> exn::Result<(), SqlError> {
    if modifiers.order_by.is_some() || modifiers.limit_clause.is_some() || modifiers.fetch.is_some()
    {
        exn::bail!(SqlError::invalid_sql(format!(
            "ORDER BY, LIMIT, OFFSET and FETCH are not allowed in the definition of recursive CTE \
             '{name}'"
        )));
    }
    Ok(())
}

/// An iteration sees only the rows added by the previous one. The recursive term must therefore
/// derive its output from each of those rows independently.
fn validate_recursive_term(name: &str, step: &LogicalPlan, id: u64) -> exn::Result<(), SqlError> {
    let reject = |place: &str| -> exn::Result<(), SqlError> {
        exn::bail!(SqlError::invalid_sql(format!(
            "Recursive reference to '{name}' is not allowed {place}"
        )))
    };
    if recursion::count_references(step, id) > 1 {
        return reject("more than once in the recursive term");
    }
    if !recursion::reads_relationally(step, id) {
        return reject("in a subquery expression");
    }
    let mut node = step;
    loop {
        node = match node {
            LogicalPlan::Aggregate { .. } => {
                return reject("under an aggregate function, GROUP BY or DISTINCT");
            }
            LogicalPlan::Window { .. } => return reject("under a window function"),
            LogicalPlan::Sort { .. } | LogicalPlan::Limit { .. } => {
                return reject("under ORDER BY or LIMIT");
            }
            LogicalPlan::WithCtes { ctes, body } => {
                if ctes
                    .iter()
                    .any(|def| recursion::reads_relationally(&def.plan, id))
                {
                    return reject("in a nested WITH definition");
                }
                body
            }
            LogicalPlan::Join {
                left, right, kind, ..
            } => {
                let join_type = kind.schema_join_type();
                if recursion::reads_relationally(left, id) {
                    if matches!(join_type, JoinType::Right | JoinType::Full) {
                        return reject("on the nullable side of an outer join");
                    }
                    left
                } else {
                    if matches!(kind, JoinKind::Asof(_)) {
                        return reject("on the right side of an ASOF join");
                    }
                    match join_type {
                        JoinType::Inner | JoinType::Cross | JoinType::Right => right,
                        JoinType::Left | JoinType::Full => {
                            return reject("on the nullable side of an outer join");
                        }
                        _ => return reject("on the right side of a semi or anti join"),
                    }
                }
            }
            LogicalPlan::Unnest { input, .. }
            | LogicalPlan::Filter { input, .. }
            | LogicalPlan::Project { input, .. } => input,
            LogicalPlan::Union { inputs, .. } => inputs
                .iter()
                .find(|input| recursion::reads_relationally(input, id))
                .expect("one input reads the recursive reference"),
            LogicalPlan::CteRef { .. } => return Ok(()),
            LogicalPlan::TableScan(_) | LogicalPlan::Values { .. } => {
                unreachable!("the path leads to the recursive reference")
            }
        };
    }
}
