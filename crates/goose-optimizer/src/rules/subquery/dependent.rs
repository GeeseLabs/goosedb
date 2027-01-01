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
use goose_ir::transform_plan_up_infallible;

use crate::algebra::plan_is_infallible_subquery_mut;
use crate::rules::subquery::Pulled;
use crate::rules::subquery::Rewrite;
use crate::rules::subquery::conditional;
use crate::rules::subquery::correlation_key;
use crate::rules::subquery::has_outer;
use crate::rules::subquery::has_parent_reference;
use crate::rules::subquery::refers_to_left;
use crate::rules::subquery::restore;
use crate::support::bindings::resolved_col_ref;
use crate::support::bindings::same_physical_expr;
use crate::support::bindings::substitute_by_id;
use crate::support::bindings::wrap_filter;

pub struct DependentJoin {
    domain: LogicalPlan,
    bindings: Vec<(Expr, Field)>,
}

// Position of an expression relative to the boundary being eliminated: the scopes crossed on
// the way to it, and how many of those are the right input of a lateral join. A reference in a
// lateral input can count its own edge or, once an enclosing scope is lowered, omit it.
#[derive(Clone, Copy, Default)]
struct Scope {
    crossed: usize,
    lateral: usize,
}

impl Scope {
    fn subquery(self) -> Self {
        Self {
            crossed: self.crossed + 1,
            ..self
        }
    }

    fn lateral(self) -> Self {
        Self {
            crossed: self.crossed + 1,
            lateral: self.lateral + 1,
        }
    }

    fn reaches_boundary(self, depth: usize) -> bool {
        (self.crossed + 1 - self.lateral..=self.crossed + 1).contains(&depth)
    }
}

// Visit every reference that can reach the boundary being eliminated, with its recorded depth.
// Other query levels retain their own bindings, even when two levels use the same column name.
#[stacksafe::stacksafe]
fn visit_references(plan: &LogicalPlan, scope: Scope, visit: &mut dyn FnMut(&Expr, usize)) {
    plan.any_direct_expr(&mut |expr| {
        match expr {
            Expr::OuterColumn { depth, .. } if scope.reaches_boundary(*depth) => {
                visit(expr, *depth);
            }
            Expr::ScalarSubquery(q)
            | Expr::Exists { subquery: q, .. }
            | Expr::InSubquery { subquery: q, .. } => {
                visit_references(q, scope.subquery(), visit);
            }
            _ => {}
        }
        false
    });
    if let LogicalPlan::Join { left, right, .. } = plan
        && refers_to_left(right, left)
    {
        visit_references(left, scope, visit);
        visit_references(right, scope.lateral(), visit);
        return;
    }
    for child in plan.children() {
        visit_references(child, scope, visit);
    }
}

// Normalize each reference to a direct child of the boundary.
fn collect_bindings(plan: &LogicalPlan) -> Vec<Expr> {
    let mut out: Vec<Expr> = Vec::new();
    visit_references(plan, Scope::default(), &mut |expr, _| {
        let mut key = expr.clone();
        if let Expr::OuterColumn { depth, .. } = &mut key {
            *depth = 1;
        }
        if !out.iter().any(|e| same_physical_expr(e, &key)) {
            out.push(key);
        }
    });
    out
}

/// Whether `plan` reads `source` from a nested query or lateral input, which predicate lifting
/// cannot reach, or from the probe of an `IN` predicate.
pub(crate) fn has_deep_binding(plan: &LogicalPlan, source: &Schema) -> bool {
    let binds =
        |e: &Expr| matches!(e, Expr::OuterColumn { id, .. } if source.index_of_id(*id).is_some());
    let mut deep = false;
    visit_references(plan, Scope::default(), &mut |expr, depth| {
        deep |= depth > 1 && binds(expr);
    });
    deep || plan.any_expr(&mut |expr| {
        matches!(expr, Expr::InSubquery { expr: probe, .. } if probe.any_expr(&mut |e| {
            matches!(e, Expr::OuterColumn { depth: 1, .. }) && binds(e)
        }))
    })
}

// A correlated global aggregate has a row for every binding, including those without input.
// Predicate lifting supplies that row only above the join to the outer query, so an operator
// that reads it any earlier needs the binding domain.
fn yields_row_per_binding(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Aggregate {
            group_exprs,
            grouping_sets,
            ..
        } => group_exprs.is_empty() && grouping_sets.is_empty() && has_parent_reference(plan),
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::WithCtes { body: input, .. } => yields_row_per_binding(input),
        _ => false,
    }
}

// Lifting a predicate out of a join is sound only where every joined row survives, or where
// it reads just the preserved input of a semi, anti, mark or single join.
fn join_requires_domain(plan: &LogicalPlan) -> bool {
    let LogicalPlan::Join {
        left, right, kind, ..
    } = plan
    else {
        return false;
    };
    match kind.non_asof_join_type() {
        Some(JoinType::Inner | JoinType::Cross) => {
            yields_row_per_binding(left) || yields_row_per_binding(right)
        }
        Some(JoinType::Left | JoinType::Right | JoinType::Full | JoinType::RightSemi) | None => {
            has_parent_reference(plan)
        }
        Some(_) => {
            yields_row_per_binding(left)
                || has_parent_reference(right)
                || plan.any_direct_expr(&mut has_outer)
        }
    }
}

impl DependentJoin {
    #[stacksafe::stacksafe]
    pub fn required(plan: &LogicalPlan, above_aggregate: bool) -> bool {
        let aggregate = matches!(plan, LogicalPlan::Aggregate { .. });
        if let LogicalPlan::Aggregate {
            group_exprs,
            aggr_exprs,
            grouping_sets,
            ..
        } = plan
            && (group_exprs.iter().chain(aggr_exprs).any(has_outer)
                || (!grouping_sets.is_empty() && has_parent_reference(plan)))
        {
            return true;
        }
        if matches!(plan, LogicalPlan::Sort { exprs, .. } if exprs.iter().any(|key| has_outer(&key.expr)))
        {
            return true;
        }
        if matches!(plan, LogicalPlan::Project {exprs,..} if exprs.iter().any(has_outer)) {
            return true;
        }
        if matches!(plan, LogicalPlan::Filter { input, predicate } if has_outer(predicate) && yields_row_per_binding(input))
            || join_requires_domain(plan)
        {
            return true;
        }
        if (matches!(
            plan,
            LogicalPlan::Union { .. } | LogicalPlan::Window { .. } | LogicalPlan::Unnest { .. }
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
        let mut exprs = Vec::new();
        let mut bindings = Vec::new();
        for reference in collect_bindings(inner) {
            let Expr::OuterColumn { id, .. } = &reference else {
                unreachable!()
            };
            let Some(slot) = outer_schema.index_of_id(*id) else {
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
    fn rebind(&self, expr: Expr, scope: Scope) -> Result<Transformed<Expr>, IrError> {
        transform_expr_up(expr, &mut |mut node| match &mut node {
            Expr::OuterColumn { depth, .. } if scope.reaches_boundary(*depth) => {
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
                if scope.crossed == 0 {
                    return Ok(Transformed::yes(col_ref(field)));
                }
                Ok(Transformed::yes(Expr::OuterColumn {
                    id: field.id,
                    qualifier: field.qualifier.clone(),
                    name: field.name.clone(),
                    data_type: field.data_type.clone(),
                    nullable: field.nullable,
                    depth: scope.crossed,
                }))
            }
            Expr::ScalarSubquery(q)
            | Expr::Exists { subquery: q, .. }
            | Expr::InSubquery { subquery: q, .. } => {
                **q = self.rebind_plan(q.take(), scope.subquery())?;
                Ok(Transformed::yes(node))
            }
            _ => Ok(Transformed::no(node)),
        })
    }

    #[stacksafe::stacksafe]
    fn rebind_plan(&self, mut plan: LogicalPlan, scope: Scope) -> Result<LogicalPlan, IrError> {
        if let LogicalPlan::Join { left, right, .. } = &mut plan
            && refers_to_left(right, left)
        {
            **left = self.rebind_plan(left.take(), scope)?;
            **right = self.rebind_plan(right.take(), scope.lateral())?;
        } else {
            plan = goose_ir::map_plan_children(plan, |child| {
                self.rebind_plan(child, scope).map(Transformed::yes)
            })?
            .data;
        }
        Ok(transform_plan_exprs(plan, &mut |e| self.rebind(e, scope))?.data)
    }

    fn correlates(&self, plan: &LogicalPlan) -> bool {
        collect_bindings(plan).iter().any(|r| {
            self.bindings
                .iter()
                .any(|(binding, _)| same_physical_expr(binding, r))
        })
    }

    // Number the bindings when an operator accepts only plain equality keys. The number
    // identifies a binding with NULL components, which `=` on the components would drop.
    fn numbered(&self, rewrite: &mut Rewrite) -> Result<(Self, Field), IrError> {
        let mut domain = self.domain.clone();
        let number = rewrite.identify_join_rows(&mut domain)?;
        let mut bindings = self.bindings.clone();
        bindings.push((col_ref(&number), number.clone()));
        Ok((Self { domain, bindings }, number))
    }

    // Each operator returns its original visible columns, followed by the binding tuple.
    #[stacksafe::stacksafe]
    fn push(&self, plan: LogicalPlan, rewrite: &mut Rewrite) -> Result<LogicalPlan, IrError> {
        let original = plan.schema();
        if !self.correlates(&plan) {
            return Ok(LogicalPlan::Join {
                left: Box::new(plan),
                right: Box::new(self.domain.clone()),
                kind: goose_ir::JoinKind::Regular(JoinType::Cross),
                condition: None,
                schema: self.extended(original),
            });
        }
        let reads_binding = plan.any_direct_expr(&mut has_outer);
        let mut plan =
            transform_plan_exprs(plan, &mut |expr| self.rebind(expr, Scope::default()))?.data;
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
                        key.expr = self.rebind(key.expr.take(), Scope::default())?.data;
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
            } => {
                let join_type = kind.schema_join_type();
                // An uncorrelated input is the same for every binding. Carry the bindings on
                // the other input alone unless this input has unmatched rows to pad per binding.
                let bound_input = if refers_to_left(right, left) {
                    // A lateral input reads the bindings from the left row it is evaluated for.
                    **right = self.rebind_plan(right.take(), Scope::default().lateral())?;
                    Some(&mut *left)
                } else if reads_binding {
                    None
                } else if !self.correlates(right)
                    && !matches!(
                        join_type,
                        JoinType::Right | JoinType::Full | JoinType::RightSemi
                    )
                {
                    Some(&mut *left)
                } else if !self.correlates(left)
                    && matches!(kind.as_regular(), Some(JoinType::Inner | JoinType::Cross))
                {
                    Some(&mut *right)
                } else {
                    None
                };
                if let Some(input) = bound_input {
                    **input = self.push(input.take(), rewrite)?;
                    let mut fields = join_type.output_columns(
                        left.schema().fields,
                        right.schema().fields,
                        |f| f.nullable = true,
                    );
                    if join_type.appends_subquery_value() {
                        fields.extend(original.fields.last().cloned());
                    }
                    *schema = Schema::new(fields);
                    return Ok(restore(plan, self.extended(original)));
                }
                let right_visible = right.schema();
                let numbered = kind.is_asof().then(|| self.numbered(rewrite)).transpose()?;
                let (domain, number) = match &numbered {
                    Some((domain, number)) => (domain, Some(number)),
                    None => (self, None),
                };
                let expanded_left = domain.push(left.take(), rewrite)?;
                let expanded_right = domain.push(right.take(), rewrite)?;
                // Each side owns a separate copy of the binding fields. In a FULL join,
                // an independent right row may be matched for one binding and padded for another.
                let mut right_fields = right_visible.fields;
                let mut right_exprs: Vec<_> = right_fields.iter().map(col_ref).collect();
                let mut aliases = std::collections::HashMap::new();
                // The binding equalities come first so the original condition only
                // evaluates on pairs that belong to the same binding.
                let mut conditions = Vec::new();
                let mut output: Vec<_> = original.fields.iter().map(col_ref).collect();
                for left_key in domain.fields() {
                    let mut right_key = left_key.clone().with_id(next_column_id());
                    right_key.name = rewrite.fresh();
                    let l = col_ref(&left_key);
                    let r = col_ref(&right_key);
                    right_exprs.push(l.clone());
                    aliases.insert(left_key.column_id(), r.clone());
                    right_fields.push(right_key);
                    if let Some(number) = number {
                        if left_key.id == number.id {
                            conditions.push(l.eq(r));
                            continue;
                        }
                    } else {
                        conditions.push(binary(l.clone(), BinaryOp::IsNotDistinctFrom, r.clone()));
                    }
                    output.push(match join_type {
                        JoinType::Full => conditional(is_null(l.clone()), r, l),
                        JoinType::Right | JoinType::RightSemi => r,
                        _ => l,
                    });
                }
                conditions.extend(condition.take());
                match kind {
                    goose_ir::JoinKind::MarkIn(spec) => {
                        spec.right_expr = substitute_by_id(spec.right_expr.take(), &aliases);
                    }
                    goose_ir::JoinKind::Asof(spec) => {
                        spec.right_time = substitute_by_id(spec.right_time.take(), &aliases);
                    }
                    goose_ir::JoinKind::Regular(_) => {}
                }
                let right_schema = Schema::new(right_fields.into_vec());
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
                let mut fields = input.schema().fields.into_vec();
                fields.extend_from_slice(&original.fields[original.len() - window_exprs.len()..]);
                *schema = Schema::new(fields);
                return Ok(restore(plan, self.extended(original)));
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
                return Ok(restore(plan, self.extended(original)));
            }
            LogicalPlan::WithCtes { ctes, body } => {
                if ctes.iter().any(|c| self.correlates(&c.plan)) {
                    return Err(IrError::invalid_sql(
                        "Correlated CTE inside subquery is not supported",
                    ));
                }
                **body = self.push(body.take(), rewrite)?;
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
        let mut actual = restore(plan, schema.clone());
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

/// Returns `true` when `plan` has a non-equality correlation predicate below an `Aggregate` or
/// `Limit`, requiring distinct outer bindings (`DependentJoin`) to group or partition per binding.
#[stacksafe::stacksafe]
fn needs_binding_domain(plan: &LogicalPlan, per_binding: bool) -> bool {
    let per_binding = per_binding
        || matches!(
            plan,
            LogicalPlan::Aggregate { .. } | LogicalPlan::Limit { .. }
        );
    if per_binding {
        let needs = |predicate: &Expr, factor: bool| {
            let factored;
            let expr = if factor {
                factored =
                    crate::rules::predicate_pushdown::factor_common_conjuncts(predicate.clone())
                        .map(|t| t.data)
                        .unwrap_or_else(|_| predicate.clone());
                &factored
            } else {
                predicate
            };
            goose_ir::split_conjunction_ref(expr)
                .into_iter()
                .any(|p| has_outer(p) && correlation_key(p).is_none())
        };
        match plan {
            LogicalPlan::Filter { predicate, .. } if needs(predicate, true) => return true,
            LogicalPlan::Join {
                kind, condition, ..
            } if condition.as_ref().is_some_and(|c| needs(c, false))
                || kind.as_mark_in().is_some_and(|s| {
                    (has_outer(&s.left_expr) || has_outer(&s.right_expr))
                        && correlation_key(&s.left_expr.clone().eq(s.right_expr.clone())).is_none()
                }) =>
            {
                return true;
            }
            _ => {}
        }
    }
    plan.children()
        .into_iter()
        .any(|p| needs_binding_domain(p, per_binding))
}

/// Returns `true` when `plan` contains any equality correlation key that
/// `split_correlation_predicates_in` would separate from residual predicates.
#[stacksafe::stacksafe]
fn has_any_correlation_key(plan: &LogicalPlan) -> bool {
    let predicate_has_key = |predicate: &Expr| {
        let factored = crate::rules::predicate_pushdown::factor_common_conjuncts(predicate.clone())
            .map(|t| t.data)
            .unwrap_or_else(|_| predicate.clone());
        goose_ir::split_conjunction_ref(&factored)
            .into_iter()
            .any(|c| correlation_key(c).is_some())
    };
    let direct = match plan {
        LogicalPlan::Filter { predicate, .. } => predicate_has_key(predicate),
        LogicalPlan::Join {
            condition: Some(cond),
            ..
        } => predicate_has_key(cond),
        _ => false,
    };
    direct || plan.children().into_iter().any(has_any_correlation_key)
}

/// Returns `true` when `plan` is a correlated equality filter over an uncorrelated single-table
/// grouped `SUM` subquery (the `EXISTS` mirror of `is_plain_grouped_sum_in_subquery`), so bare
/// `JOIN` outer inputs keep `LeftSemi` unwrapped for `GroupedMembership` fusion.
fn is_plain_grouped_sum_correlated_exists(mut plan: &LogicalPlan) -> bool {
    while let LogicalPlan::Project { input, exprs, .. } = plan {
        if exprs.iter().any(|e| !e.is_infallible()) {
            return false;
        }
        plan = input;
    }
    let LogicalPlan::Filter { input, predicate } = plan else {
        return false;
    };
    if has_parent_reference(input) {
        return false;
    }
    let source = input.schema_ref();
    if !crate::algebra::expr_is_infallible_folded(predicate, &source, true) {
        return false;
    }
    let factored = crate::rules::predicate_pushdown::factor_common_conjuncts(predicate.clone())
        .map(|t| t.data)
        .unwrap_or_else(|_| predicate.clone());
    if !goose_ir::split_conjunction_ref(&factored)
        .into_iter()
        .all(|c| correlation_key(c).is_some())
    {
        return false;
    }
    crate::rules::subquery::attach::is_plain_grouped_sum_in_subquery(input)
}

/// Returns `true` when direct predicate lifting (`Rewrite::pull`) cannot introduce out-of-domain
/// evaluation errors for `plan`.
///
/// Compared with strict `plan_is_infallible_subquery_mut`, a correlated non-equi `Filter`
/// conjunct that sits outside any `Aggregate`/`Limit`/`Window` and in a subquery with no
/// equi-correlation keys (`under_key_consumer == false`) is lifted directly into the outer join's
/// residual filter, so it only runs on active `(outer, inner)` pairs in original conjunct order.
#[stacksafe::stacksafe]
fn correlated_subquery_is_direct_lift_safe(
    plan: &LogicalPlan,
    under_key_consumer: bool,
    scope: &mut crate::algebra::Scope,
) -> bool {
    if plan_is_infallible_subquery_mut(plan, scope) {
        return true;
    }
    if under_key_consumer {
        return false;
    }
    match plan {
        LogicalPlan::WithCtes { ctes, body } => {
            let mut undo = Vec::with_capacity(ctes.len());
            let mut safe = true;
            for def in ctes {
                let prev = scope.remove(&def.id);
                undo.push((def.id, prev));
                let def_safe = plan_is_infallible_subquery_mut(&def.plan, scope);
                safe &= def_safe;
                if def_safe {
                    scope.insert(
                        def.id,
                        goose_ir::properties::LogicalProperties {
                            infallible: true,
                            schema: Some(std::sync::Arc::new(def.plan.schema())),
                            ..goose_ir::properties::LogicalProperties::default()
                        },
                    );
                }
            }
            let body_safe = safe && correlated_subquery_is_direct_lift_safe(body, false, scope);
            crate::algebra::restore_scope(scope, undo);
            body_safe
        }
        LogicalPlan::Filter { input, predicate } => {
            let source = input.schema_ref();
            let factored =
                crate::rules::predicate_pushdown::factor_common_conjuncts(predicate.clone())
                    .map(|t| t.data)
                    .unwrap_or_else(|_| predicate.clone());
            let local_safe = goose_ir::split_conjunction_ref(&factored)
                .into_iter()
                .all(|c| {
                    has_outer(c)
                        || crate::algebra::expr_with_subqueries_infallible(c, &source, scope)
                });
            local_safe && correlated_subquery_is_direct_lift_safe(input, false, scope)
        }
        LogicalPlan::Project { input, exprs, .. } => {
            let source = input.schema_ref();
            exprs
                .iter()
                .all(|e| crate::algebra::expr_is_infallible_folded(e, &source, true))
                && correlated_subquery_is_direct_lift_safe(input, false, scope)
        }
        LogicalPlan::Sort { input, exprs } => {
            let source = input.schema_ref();
            exprs
                .iter()
                .all(|s| crate::algebra::expr_is_infallible_folded(&s.expr, &source, true))
                && correlated_subquery_is_direct_lift_safe(input, false, scope)
        }
        LogicalPlan::Join {
            left,
            right,
            condition,
            schema,
            kind: goose_ir::JoinKind::Regular(join_type),
        } if !matches!(join_type, JoinType::Single) => {
            let ls = left.schema_ref();
            let rs = right.schema_ref();
            let cond_ok = condition.as_ref().is_none_or(|c| {
                crate::algebra::infallibility::join_exprs_safe_with_output(
                    &ls,
                    &rs,
                    Some(schema),
                    Some(c),
                ) || crate::algebra::expr_is_infallible_folded(c, &ls.merge(&rs), true)
            });
            cond_ok
                && correlated_subquery_is_direct_lift_safe(left, false, scope)
                && correlated_subquery_is_direct_lift_safe(right, false, scope)
        }
        _ => false,
    }
}

impl Rewrite {
    /// Decorrelates `inner` against `outer`, routing guarded-fallible, non-equi-grouped, and
    /// structurally dependent subqueries through `DependentJoin` while keeping direct-lift-safe
    /// subqueries on predicate lifting.
    pub(crate) fn pull_for_outer(
        &mut self,
        outer: &mut LogicalPlan,
        inner: LogicalPlan,
        guard: Option<&Expr>,
        outputs: Option<Vec<&Expr>>,
    ) -> Result<Pulled, IrError> {
        let skip_grouped_sum = guard.is_none()
            && !matches!(outer, LogicalPlan::Filter { .. })
            && is_plain_grouped_sum_correlated_exists(&inner);
        let under_key_consumer = guard.is_some() || has_any_correlation_key(&inner);
        let needs_dependent = DependentJoin::required(&inner, false)
            || needs_binding_domain(&inner, false)
            || (!skip_grouped_sum
                && !correlated_subquery_is_direct_lift_safe(
                    &inner,
                    under_key_consumer,
                    &mut self.safe_ctes,
                ));
        if needs_dependent {
            self.share_outer(outer);
            let source = wrap_filter(outer.clone(), guard.cloned().into_iter().collect());
            return DependentJoin::new(source, &inner, self)?.eliminate(inner, self);
        }
        self.pull(inner, outputs)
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
