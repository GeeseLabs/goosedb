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

//! Eliminate a logical dependent join by evaluating its right input over distinct bindings.
use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::is_null;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_ir::transform_expr_up;
use goose_ir::transform_plan_exprs;

use super::Pulled;
use super::Rewrite;
use super::conditional;
use super::has_parent_reference;
use crate::rules::bindings::resolved_col_ref;
use crate::rules::bindings::same_physical_expr;

pub struct DependentJoin {
    domain: LogicalPlan,
    bindings: Vec<(Expr, Field)>,
}

// Normalize each reference to the boundary being eliminated. Other query levels
// retain their own bindings, even when two levels use the same column name.
#[stacksafe::stacksafe]
fn collect_bindings(plan: &LogicalPlan, level: usize, out: &mut Vec<Expr>) {
    plan.any_expr(&mut |expr| {
        match expr {
            Expr::OuterColumn { depth, .. } if *depth == level => {
                let mut key = expr.clone();
                if let Expr::OuterColumn { depth, .. } = &mut key {
                    *depth = 1;
                }
                if !out.iter().any(|e| same_physical_expr(e, &key)) {
                    out.push(key);
                }
            }
            Expr::ScalarSubquery(q)
            | Expr::Exists { subquery: q, .. }
            | Expr::InSubquery { subquery: q, .. } => collect_bindings(q, level + 1, out),
            _ => {}
        }
        false
    });
}

pub(super) fn has_deep_binding(plan: &LogicalPlan, source: &Schema) -> bool {
    plan.any_expr(&mut |expr| match expr {
        Expr::InSubquery { expr: probe, .. } if super::has_outer(probe) => {
            probe.any_expr(&mut |e| {
                matches!(e, Expr::OuterColumn { id, qualifier, name, depth: 1, .. }
                if source.resolve_column(*id, qualifier.as_deref(), name).is_some())
            })
        }
        Expr::ScalarSubquery(q)
        | Expr::Exists { subquery: q, .. }
        | Expr::InSubquery { subquery: q, .. } => {
            let mut refs = std::collections::HashSet::new();
            q.outer_reference_ids_in(2, source, &mut refs);
            refs.iter().any(|&id| source.index_of_id(id).is_some())
        }
        _ => false,
    })
}

impl DependentJoin {
    #[stacksafe::stacksafe]
    pub fn required(plan: &LogicalPlan, above_aggregate: bool) -> bool {
        let aggregate = matches!(plan, LogicalPlan::Aggregate { .. });
        if let LogicalPlan::Aggregate {
            group_exprs,
            aggr_exprs,
            default_groups,
            ..
        } = plan
            && (group_exprs.iter().chain(aggr_exprs).any(super::has_outer)
                || (!default_groups.is_empty() && has_parent_reference(plan)))
        {
            return true;
        }
        if matches!(plan, LogicalPlan::Sort { exprs, .. } if exprs.iter().any(|key| super::has_outer(&key.expr)))
        {
            return true;
        }
        if matches!(plan, LogicalPlan::Project {exprs,..} if exprs.iter().any(super::has_outer)) {
            return true;
        }
        if (matches!(
            plan,
            LogicalPlan::Union { .. }
                | LogicalPlan::Window { .. }
                | LogicalPlan::Unnest { .. }
                | LogicalPlan::Join {
                    kind: goose_ir::JoinKind::Regular(
                        JoinType::Left | JoinType::Full | JoinType::Right
                    ),
                    ..
                }
        ) || (aggregate && above_aggregate))
            && has_parent_reference(plan)
        {
            return true;
        }
        plan.children()
            .into_iter()
            .any(|p| Self::required(p, aggregate || above_aggregate))
    }

    pub(crate) fn new(
        source: LogicalPlan,
        inner: &LogicalPlan,
        rewrite: &mut Rewrite,
    ) -> Result<Self, IrError> {
        let outer_schema = source.schema();
        let mut refs = Vec::new();
        collect_bindings(inner, 1, &mut refs);
        let mut exprs = Vec::new();
        let mut bindings = Vec::new();
        for reference in refs {
            let Expr::OuterColumn {
                id,
                qualifier,
                name,
                ..
            } = &reference
            else {
                unreachable!()
            };
            let Some(slot) = outer_schema.resolve_column(*id, qualifier.as_deref(), name) else {
                // A LATERAL right input has its own binding at the same depth.
                continue;
            };
            let expr = resolved_col_ref(&outer_schema, slot)
                .ok_or_else(|| IrError::invalid_plan("Ambiguous dependent join binding"))?;
            let field = expr
                .to_named_field(&outer_schema, rewrite.fresh())?
                .with_id(next_column_id());
            exprs.push(expr);
            bindings.push((reference, field));
        }
        if bindings.is_empty() {
            return Err(IrError::invalid_sql("Unresolved dependent join binding"));
        }
        let schema = Schema::new(bindings.iter().map(|(_, f)| f.clone()).collect());
        let domain = LogicalPlan::distinct(LogicalPlan::Project {
            input: Box::new(source),
            exprs,
            schema,
        });
        Ok(Self { domain, bindings })
    }

    fn fields(&self) -> impl Iterator<Item = Field> + '_ {
        self.bindings.iter().map(|(_, f)| f.clone())
    }

    fn extended(&self, mut schema: Schema) -> Schema {
        schema.fields.extend(self.fields());
        schema
    }

    pub(crate) fn eliminate(
        &self,
        plan: LogicalPlan,
        rewrite: &mut Rewrite,
    ) -> Result<Pulled, IrError> {
        let mut result = Pulled::plain(self.push(plan, rewrite)?);
        result.predicates = self
            .bindings
            .iter()
            .map(|(outer, field)| {
                binary(outer.clone(), BinaryOp::IsNotDistinctFrom, col_ref(field))
            })
            .collect();
        Ok(result)
    }

    #[stacksafe::stacksafe]
    fn rebind(&self, expr: Expr, level: usize) -> Result<Transformed<Expr>, IrError> {
        transform_expr_up(expr, &mut |mut node| match &mut node {
            Expr::OuterColumn { depth, .. } if *depth == level => {
                let original_depth = *depth;
                *depth = 1;
                let Some(field) = self
                    .bindings
                    .iter()
                    .find_map(|(reference, f)| same_physical_expr(reference, &node).then_some(f))
                else {
                    if let Expr::OuterColumn { depth, .. } = &mut node {
                        *depth = original_depth;
                    }
                    return Ok(Transformed::no(node));
                };
                if level == 1 {
                    return Ok(Transformed::yes(col_ref(field)));
                }
                Ok(Transformed::yes(Expr::OuterColumn {
                    id: field.id.unwrap_or_default(),
                    qualifier: field.qualifier.clone(),
                    name: field.name.clone(),
                    data_type: field.data_type.clone(),
                    nullable: field.nullable,
                    depth: level - 1,
                }))
            }
            Expr::ScalarSubquery(q)
            | Expr::Exists { subquery: q, .. }
            | Expr::InSubquery { subquery: q, .. } => {
                **q = goose_ir::transform_plan_up(q.take(), &mut |plan| {
                    transform_plan_exprs(plan, &mut |e| self.rebind(e, level + 1))
                })?
                .data;
                Ok(Transformed::yes(node))
            }
            _ => Ok(Transformed::no(node)),
        })
    }

    // Each operator returns its original visible columns, followed by the binding tuple.
    #[stacksafe::stacksafe]
    fn push(&self, plan: LogicalPlan, rewrite: &mut Rewrite) -> Result<LogicalPlan, IrError> {
        let original = plan.schema();
        let mut references = Vec::new();
        collect_bindings(&plan, 1, &mut references);
        if !references.iter().any(|r| {
            self.bindings
                .iter()
                .any(|(binding, _)| same_physical_expr(binding, r))
        }) {
            return Ok(LogicalPlan::Join {
                left: Box::new(plan),
                right: Box::new(self.domain.clone()),
                kind: goose_ir::JoinKind::Regular(JoinType::Cross),
                condition: None,
                schema: self.extended(original),
            });
        }
        let mut plan = transform_plan_exprs(plan, &mut |expr| self.rebind(expr, 1))?.data;
        match &mut plan {
            LogicalPlan::Filter { input, .. } | LogicalPlan::Sort { input, .. } => {
                **input = self.push(input.take(), rewrite)?;
            }
            LogicalPlan::Unnest { input, .. } => {
                **input = self.push(input.take(), rewrite)?;
                let schema = self.extended(original.clone());
                let exprs = original
                    .fields
                    .iter()
                    .map(col_ref)
                    .chain(self.fields().map(|f| col_ref(&f)))
                    .collect();
                return Ok(LogicalPlan::Project {
                    input: Box::new(plan),
                    exprs,
                    schema,
                });
            }
            LogicalPlan::Limit { input, skip, fetch } => {
                if let LogicalPlan::Project { input: child, .. } = input.as_mut()
                    && matches!(**child, LogicalPlan::Sort { .. })
                {
                    **child = LogicalPlan::Limit {
                        input: Box::new(child.take()),
                        skip: *skip,
                        fetch: *fetch,
                    };
                    return self.push(input.take(), rewrite);
                }
                let (source, order) = if let LogicalPlan::Sort { input, exprs } = input.as_mut() {
                    for key in exprs.iter_mut() {
                        key.expr = self.rebind(key.expr.take(), 1)?.data;
                    }
                    (input.take(), std::mem::take(exprs))
                } else {
                    (input.take(), vec![])
                };
                let expanded = self.push(source, rewrite)?;
                return rewrite.rank_limit(
                    expanded,
                    self.fields().map(|f| col_ref(&f)).collect(),
                    order,
                    *skip,
                    *fetch,
                );
            }
            LogicalPlan::Project {
                input,
                exprs,
                schema,
            } => {
                **input = self.push(input.take(), rewrite)?;
                exprs.extend(self.fields().map(|f| col_ref(&f)));
                *schema = self.extended(original);
            }
            LogicalPlan::Union { inputs, schema } => {
                for branch in inputs {
                    *branch = self.push(branch.take(), rewrite)?;
                }
                *schema = self.extended(original);
            }
            LogicalPlan::Join {
                left,
                right,
                kind,
                condition,
                schema,
            } if !kind.is_asof() => {
                let Some(join_type) = kind.non_asof_join_type() else {
                    unreachable!("asof excluded above");
                };
                let right_visible = right.schema();
                let expanded_left = self.push(left.take(), rewrite)?;
                let expanded_right = self.push(right.take(), rewrite)?;
                // Each side owns a separate copy of the binding fields. In a FULL join,
                // an independent right row may be matched for one binding and padded for another.
                let mut right_fields = right_visible.fields;
                let mut right_exprs: Vec<_> = right_fields.iter().map(col_ref).collect();
                let mut aliases = std::collections::HashMap::new();
                // The binding equalities come first so the original condition only
                // evaluates on pairs that belong to the same binding.
                let mut conditions = Vec::new();
                let mut output: Vec<_> = original.fields.iter().map(col_ref).collect();
                for left_key in self.fields() {
                    let mut right_key = left_key.clone().with_id(next_column_id());
                    right_key.name = rewrite.fresh();
                    let l = col_ref(&left_key);
                    let r = col_ref(&right_key);
                    right_exprs.push(l.clone());
                    aliases.insert(left_key.column_id(), r.clone());
                    conditions.push(binary(l.clone(), BinaryOp::IsNotDistinctFrom, r.clone()));
                    output.push(match join_type {
                        JoinType::Full => conditional(is_null(l.clone()), r, l),
                        JoinType::Right => r,
                        _ => l,
                    });
                    right_fields.push(right_key);
                }
                conditions.extend(condition.take());
                if let goose_ir::JoinKind::MarkIn(spec) = kind {
                    spec.right_expr = super::substitute(spec.right_expr.take(), &aliases)?;
                }
                let right_schema = Schema::new(right_fields);
                **right = LogicalPlan::Project {
                    input: Box::new(expanded_right),
                    exprs: right_exprs,
                    schema: right_schema.clone(),
                };
                **left = expanded_left;
                if let goose_ir::JoinKind::Regular(jt) = kind
                    && *jt == JoinType::Cross
                {
                    *jt = JoinType::Inner;
                }
                *condition = combine_conjunction(conditions);
                let mut fields =
                    join_type.output_columns(left.schema().fields, right_schema.fields, |f| {
                        f.nullable = true
                    });
                if join_type.appends_subquery_value() {
                    fields.push(
                        original
                            .fields
                            .last()
                            .ok_or_else(|| IrError::invalid_plan("Missing subquery join output"))?
                            .clone(),
                    );
                }
                *schema = Schema::new(fields);
                return Ok(LogicalPlan::Project {
                    input: Box::new(plan),
                    exprs: output,
                    schema: self.extended(original),
                });
            }
            LogicalPlan::Window {
                input,
                window_exprs,
                schema,
                ..
            } => {
                **input = self.push(input.take(), rewrite)?;
                for window in window_exprs.iter_mut() {
                    window
                        .partition_by
                        .extend(self.fields().map(|f| col_ref(&f)));
                }
                let mut fields = input.schema().fields;
                fields.extend_from_slice(&original.fields[original.len() - window_exprs.len()..]);
                *schema = Schema::new(fields);
                return Ok(super::restore(plan, self.extended(original)));
            }
            LogicalPlan::Aggregate {
                input,
                group_exprs,
                grouping_sets,
                aggr_exprs,
                schema,
                default_groups,
            } => {
                // Push the binding domain first so `empty_groups` shares the rebound input
                // schema when grouping or aggregate expressions reference outer bindings.
                **input = self.push(input.take(), rewrite)?;
                // Reuse the engine's empty-input finalization, including repeated empty
                // grouping sets and the distinct set IDs generated by the binder.
                let empty_groups = (!default_groups.is_empty()).then(|| LogicalPlan::Aggregate {
                    default_groups: std::mem::take(default_groups),
                    input: Box::new(LogicalPlan::empty(input.schema())),
                    group_exprs: group_exprs.clone(),
                    grouping_sets: grouping_sets.clone(),
                    aggr_exprs: aggr_exprs.clone(),
                    schema: original.clone(),
                });
                let global = group_exprs.is_empty() && grouping_sets.is_empty();
                let group_count = group_exprs.len();
                let added_len = self.fields().count();
                group_exprs.extend(self.fields().map(|f| col_ref(&f)));
                for set in grouping_sets.iter_mut() {
                    set.keys.extend(group_count..group_count + added_len);
                }
                schema
                    .fields
                    .splice(group_count..group_count, self.fields());
                if let Some(empty_groups) = empty_groups {
                    return Ok(self.restore_grouping_sets(plan, empty_groups, original, rewrite));
                }
                if global {
                    let counts: Vec<_> = aggr_exprs
                        .iter()
                        .map(|a| {
                            matches!(
                                a,
                                Expr::Aggregate {
                                    func: AggFunc::Count | AggFunc::ApproxCountDistinct,
                                    ..
                                }
                            )
                        })
                        .collect();
                    return Ok(self.restore_missing_groups(plan, original, &counts, rewrite));
                }
                return Ok(super::restore(plan, self.extended(original)));
            }
            _ => {
                return Err(IrError::invalid_sql(
                    "Unsupported operator in dependent join",
                ));
            }
        }
        Ok(plan)
    }

    fn restore_grouping_sets(
        &self,
        plan: LogicalPlan,
        empty_groups: LogicalPlan,
        original: Schema,
        rewrite: &mut Rewrite,
    ) -> LogicalPlan {
        let schema = self.extended(original);
        let mut actual = super::restore(plan, schema.clone());
        rewrite.share_outer(&mut actual);
        let mut fields = Vec::new();
        let mut exprs = Vec::new();
        let mut conditions = Vec::new();
        for f in self.fields() {
            let mut right = f.clone().with_id(next_column_id());
            right.name = rewrite.fresh();
            exprs.push(col_ref(&f));
            conditions.push(binary(
                col_ref(&f),
                BinaryOp::IsNotDistinctFrom,
                col_ref(&right),
            ));
            fields.push(right);
        }
        let seen = LogicalPlan::Project {
            input: Box::new(actual.clone()),
            exprs,
            schema: Schema::new(fields),
        };
        let absent = LogicalPlan::Join {
            left: Box::new(self.domain.clone()),
            right: Box::new(seen),
            condition: combine_conjunction(conditions),
            kind: goose_ir::JoinKind::Regular(JoinType::LeftAnti),
            schema: self.domain.schema(),
        };
        let defaults = LogicalPlan::Join {
            left: Box::new(empty_groups),
            right: Box::new(absent),
            condition: None,
            kind: goose_ir::JoinKind::Regular(JoinType::Cross),
            schema: schema.clone(),
        };
        LogicalPlan::Union {
            inputs: vec![actual, defaults],
            schema,
        }
    }

    fn restore_missing_groups(
        &self,
        plan: LogicalPlan,
        original: Schema,
        counts: &[bool],
        rewrite: &mut Rewrite,
    ) -> LogicalPlan {
        let mut left_fields = Vec::new();
        let mut left_exprs = Vec::new();
        let mut keys = Vec::new();
        for field in self.fields() {
            let mut fresh = field.clone().with_id(next_column_id());
            fresh.name = rewrite.fresh();
            left_exprs.push(col_ref(&field));
            keys.push(binary(
                col_ref(&field),
                BinaryOp::IsNotDistinctFrom,
                col_ref(&fresh),
            ));
            left_fields.push(fresh);
        }
        let left_schema = Schema::new(left_fields);
        let left = LogicalPlan::Project {
            input: Box::new(self.domain.clone()),
            exprs: left_exprs,
            schema: left_schema.clone(),
        };
        let schema = Schema::new(JoinType::Left.output_columns(
            left_schema.fields.clone(),
            plan.schema().fields,
            |f| f.nullable = true,
        ));
        let joined = LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(plan),
            kind: goose_ir::JoinKind::Regular(JoinType::Left),
            condition: combine_conjunction(keys),
            schema,
        };
        let mut exprs: Vec<_> = original
            .fields
            .iter()
            .zip(counts)
            .map(|(field, count)| {
                if *count {
                    Expr::ScalarFunction {
                        func: ScalarFunc::Coalesce,
                        args: vec![col_ref(field), lit(0i64)],
                        data_type: DataType::Int64,
                    }
                } else {
                    col_ref(field)
                }
            })
            .collect();
        exprs.extend(left_schema.fields.iter().map(col_ref));
        LogicalPlan::Project {
            input: Box::new(joined),
            exprs,
            schema: self.extended(original),
        }
    }
}
