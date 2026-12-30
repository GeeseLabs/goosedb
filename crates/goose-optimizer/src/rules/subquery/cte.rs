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

//! Attach correlated WITH definitions to their binding domain before lifting them.
use std::collections::HashMap;

use goose_ir::Expr;
use goose_ir::IrError;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::transform_expr_up;
use goose_ir::transform_plan_exprs;
use goose_ir::transform_plan_up;

use crate::rules::subquery::Rewrite;
use crate::rules::subquery::dependent::DependentJoin;
use crate::rules::subquery::has_parent_reference;
use crate::rules::subquery::refers_to_left;
use crate::support::bindings::wrap_filter;

#[derive(Clone)]
struct BoundCte {
    schema: Schema,
    predicates: Vec<Expr>,
}

#[stacksafe::stacksafe]
fn bind_consumers(
    rewrite: &mut Rewrite,
    mut plan: LogicalPlan,
    bound: &HashMap<u64, BoundCte>,
    depth: usize,
) -> Result<LogicalPlan, IrError> {
    if bound.is_empty() {
        return Ok(plan);
    }
    // Along a lateral edge the enclosing tuple is one scope further away.
    // Pass its captured columns through the left tuple explicitly so removing
    // the lateral join binds only columns that this tuple actually provides.
    if let LogicalPlan::Join { left, right, .. } = &mut plan {
        if refers_to_left(right, left) {
            **left = bind_consumers(rewrite, left.take(), bound, depth)?;
            let mut nested = bound.clone();
            let mut slots = HashMap::new();
            for cte in nested.values_mut() {
                for predicate in &mut cte.predicates {
                    *predicate = transform_expr_up(predicate.take(), &mut |mut e| {
                        let Expr::OuterColumn { depth: d, .. } = &mut e else {
                            return Ok(Transformed::no(e));
                        };
                        *d = depth;
                        let outer = if let Some(slot) = slots.get(&e) {
                            Expr::clone(slot)
                        } else {
                            let column = rewrite.guard_slot(left, e.clone())?;
                            let field = column.to_field(&left.schema())?;
                            let slot = Expr::OuterColumn {
                                id: field.id,
                                qualifier: field.qualifier,
                                name: field.name,
                                data_type: field.data_type,
                                nullable: field.nullable,
                                depth: 1,
                            };
                            slots.insert(e, slot.clone());
                            slot
                        };
                        Ok(Transformed::yes(outer))
                    })?
                    .data;
                }
            }
            **right = bind_consumers(rewrite, right.take(), &nested, 1)?;
        } else {
            **left = bind_consumers(rewrite, left.take(), bound, depth)?;
            **right = bind_consumers(rewrite, right.take(), bound, depth)?;
        }
    } else {
        plan = goose_ir::map_plan_children(plan, |child| {
            Ok(Transformed::yes(bind_consumers(
                rewrite, child, bound, depth,
            )?))
        })?
        .data;
    }
    let node = plan;
    if let LogicalPlan::CteRef { id, schema } = &node
        && let Some(cte) = bound.get(id)
    {
        let source = LogicalPlan::CteRef {
            id: *id,
            schema: cte.schema.clone(),
        };
        let mut predicates = Vec::new();
        for predicate in &cte.predicates {
            let adjusted = transform_expr_up(predicate.clone(), &mut |mut e| {
                if let Expr::OuterColumn { depth: d, .. } = &mut e {
                    *d = depth;
                }
                Ok(Transformed::yes(e))
            })?;
            predicates.push(adjusted.data);
        }
        let filtered = wrap_filter(source, predicates);
        if filtered.schema() == *schema {
            return Ok(filtered);
        }
        let exprs: Vec<Expr> = schema
            .fields
            .iter()
            .enumerate()
            .map(|(i, f)| {
                let direct = goose_ir::col_ref(f);
                if goose_ir::properties::column_slot(&direct, &cte.schema).is_some() {
                    direct
                } else {
                    goose_ir::col_ref(cte.schema.field(i))
                }
            })
            .collect();
        return Ok(LogicalPlan::Project {
            input: Box::new(filtered),
            exprs,
            schema: schema.clone(),
        });
    }
    Ok(transform_plan_exprs(node, &mut |expr| {
        transform_expr_up(expr, &mut |mut e| match &mut e {
            Expr::ScalarSubquery(q)
            | Expr::Exists { subquery: q, .. }
            | Expr::InSubquery { subquery: q, .. } => {
                **q = bind_consumers(rewrite, q.take(), bound, depth + 1)?;
                Ok(Transformed::yes(e))
            }
            _ => Ok(Transformed::no(e)),
        })
    })?
    .data)
}

impl Rewrite {
    pub(crate) fn lift_subquery_ctes(
        &mut self,
        plan: LogicalPlan,
        outer: &mut LogicalPlan,
        guard: Option<&Expr>,
    ) -> Result<LogicalPlan, IrError> {
        Ok(transform_plan_up(plan, &mut |mut node| {
            let LogicalPlan::WithCtes { ctes, body } = &mut node else {
                return Ok(Transformed::no(node));
            };
            let mut bound = HashMap::new();
            for mut cte in std::mem::take(ctes) {
                let definition = bind_consumers(self, cte.plan, &bound, 1)?;
                cte.plan = if has_parent_reference(&definition) {
                    self.share_outer(outer);
                    let source = wrap_filter(outer.clone(), guard.cloned().into_iter().collect());
                    let domain = DependentJoin::new(source, &definition, self)?;
                    let pulled = domain.eliminate(definition, self)?;
                    bound.insert(
                        cte.id,
                        BoundCte {
                            schema: pulled.plan.schema(),
                            predicates: pulled.predicates,
                        },
                    );
                    self.plan(pulled.plan)?
                } else {
                    self.plan(definition)?
                };
                self.lifted_ctes.push(cte);
            }
            self.changed = true;
            Ok(Transformed::yes(bind_consumers(
                self,
                body.take(),
                &bound,
                1,
            )?))
        })?
        .data)
    }
}
