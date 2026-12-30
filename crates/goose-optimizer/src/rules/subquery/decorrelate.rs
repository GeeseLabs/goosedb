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

use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::is_null;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_ir::properties::SchemaSlotIndex;
use goose_ir::split_conjunction;

use crate::rules::predicate_pushdown::factor_common_conjuncts;
use crate::rules::subquery::InnerColumns;
use crate::rules::subquery::Pulled;
use crate::rules::subquery::Rewrite;
use crate::rules::subquery::bind_outer_in;
use crate::rules::subquery::conditional;
use crate::rules::subquery::correlation_key;
use crate::rules::subquery::has_outer;
use crate::rules::subquery::restore;
use crate::rules::subquery::split_correlation_predicates_in;
use crate::support::bindings::wrap_filter;

// `DependentJoin::required` routes these shapes to the binding domain before any predicate is
// lifted, so meeting one here means the two passes disagree about the plan.
fn unrouted(shape: &str) -> IrError {
    IrError::invalid_plan(format!(
        "Predicate lifting reached {shape} without a binding domain"
    ))
}

fn take_lateral_projection(plan: &mut LogicalPlan) -> Option<(LogicalPlan, Vec<Expr>)> {
    match plan {
        LogicalPlan::Project { input, exprs, .. } if exprs.iter().any(has_outer) => {
            Some((input.take(), std::mem::take(exprs)))
        }
        _ => None,
    }
}

// Rebind a lateral join condition in the merged left+right scope, substituting
// right slots with the pulled projection expressions.
fn lateral_conditions(
    condition: Option<Expr>,
    left: &Schema,
    right: &Schema,
    values: &[Expr],
) -> Result<Vec<Expr>, IrError> {
    let left_columns = InnerColumns::new(left);
    let from_left = |i| left_columns.source.resolved_col_ref(i);
    let from_right = |i| values.get(i).cloned();
    let mut predicates = Vec::new();
    if let Some(cond) = condition {
        let combined = left.merge(right);
        predicates.push(InnerColumns::new(&combined).rebind(cond, |i| {
            if i < left.len() {
                from_left(i)
            } else {
                from_right(i - left.len())
            }
        })?);
    }
    Ok(predicates)
}

impl Rewrite {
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
        let mut left = Box::new(left.take());
        let mut right = right.take();
        let left_schema = left.schema();
        // Correlated CTEs can append private binding columns to the left.
        // Measure the visible prefix before peeling off the right projection.
        let visible_left = schema
            .len()
            .checked_sub(right.schema_ref().len())
            .filter(|&n| n <= left_schema.len())
            .ok_or_else(|| IrError::invalid_plan("Invalid lateral join output width"))?;
        let output_schema = right.schema();
        let (right, projection) = match take_lateral_projection(&mut right) {
            Some((input, projection)) => (input, Some(projection)),
            None => (right, None),
        };
        // Resolve local references before pulling keys through the right input.
        // A global aggregate, for instance, prepends its new grouping keys.
        let local_schema = right.schema();
        let mut locals = InnerColumns::new(&local_schema);
        let local_slots = match &projection {
            Some(exprs) => locals.required(exprs)?,
            None => (0..local_schema.len()).collect(),
        };
        let Pulled {
            mut plan,
            mut predicates,
            empty,
            valid,
        } = self.pull_for_outer(
            &mut left,
            right,
            None,
            projection.as_ref().map(|p| p.iter().collect()),
        )?;
        let mut passes = None;
        let mut values = None;
        let mut extra = Vec::new();
        // Lifted residuals run against the merged schema, so bind their right slots
        // before binding the left.
        if projection.is_some()
            || empty.is_some()
            || predicates
                .iter()
                .any(|p| !matches!(correlation_key(p), Some((_, BinaryOp::Eq, _))))
        {
            let projection = match projection {
                Some(exprs) => exprs,
                None => (0..local_schema.len())
                    .map(|i| locals.column(i))
                    .collect::<Result<_, _>>()?,
            };
            let pulled_schema = plan.schema();
            let mut names = InnerColumns::new(&pulled_schema);
            let mut required = names.required(predicates.iter().chain(&valid))?;
            let mut slots = Vec::new();
            for i in local_slots {
                let slot = names
                    .slot(&locals.column(i)?)
                    .ok_or_else(|| IrError::invalid_plan("Missing lateral input column"))?;
                required.insert(slot);
                slots.push((i, slot));
            }
            plan = self.rename_subquery_fields(plan, required, None, &mut names)?;
            predicates = predicates
                .into_iter()
                .map(|e| names.substitute(e))
                .collect::<Result<_, _>>()?;
            let missing = if empty.is_some() || join_type == JoinType::Left {
                let (marked, present) = self.mark_lateral_presence(plan);
                plan = marked;
                Some(is_null(col_ref(&present)))
            } else {
                None
            };
            for (i, slot) in slots {
                let mut value = names.replacements[&slot].clone();
                if let (Some(defaults), Some(missing)) = (&empty, &missing) {
                    let default = defaults.get(slot).ok_or_else(|| {
                        IrError::invalid_plan("Missing lateral empty-group value")
                    })?;
                    let source_field = pulled_schema.field(slot);
                    value = if !source_field.nullable && !default.nullable(&Schema::empty()) {
                        Expr::ScalarFunction {
                            func: ScalarFunc::Coalesce,
                            args: vec![value, default.clone()],
                            data_type: source_field.data_type.clone(),
                        }
                    } else {
                        conditional(missing.clone(), default.clone(), value)
                    };
                }
                locals.replacements.insert(i, value);
            }
            // Bind outer references only after substituting the right-local
            // slots. The new right names cannot shadow any left reference.
            let projected = projection
                .into_iter()
                .map(|e| bind_outer_in(locals.substitute(e)?, Some(&left_schema)))
                .collect::<Result<Vec<_>, _>>()?;
            let mut tests =
                lateral_conditions(condition, &left_schema, &output_schema, &projected)?;
            if let Some(defaults) = &empty {
                if let (Some(test), Some(missing)) = (valid, missing) {
                    tests.push(conditional(
                        missing,
                        names.on_empty(test.clone(), defaults)?,
                        names.substitute(test)?,
                    ));
                }
                passes = combine_conjunction(tests);
            } else {
                extra = tests;
                passes = missing.map(|missing| goose_ir::unary(goose_ir::UnaryOp::Not, missing));
            }
            values = Some(projected);
        } else {
            extra.extend(condition);
        }
        let (keys, mut residual) = split_correlation_predicates_in(predicates, &left_schema)?;
        residual.extend(extra);
        // A global aggregate supplies a row even for an absent group. Apply
        // its ON condition after recovering that row's empty-input values.
        let kind = if empty.is_some() {
            JoinType::Left
        } else if join_type == JoinType::Cross && (!keys.is_empty() || !residual.is_empty()) {
            JoinType::Inner
        } else {
            join_type
        };
        let mut right_schema = plan.schema();
        for field in &mut right_schema.fields {
            field.nullable |= kind == JoinType::Left;
        }
        let joined = LogicalPlan::Join {
            left,
            right: Box::new(plan),
            kind: goose_ir::JoinKind::Regular(kind),
            condition: goose_ir::join_condition(keys, combine_conjunction(residual)),
            schema: left_schema.merge(&right_schema),
        };
        let Some(values) = values else {
            return Ok(restore(joined, schema));
        };
        let output = if join_type == JoinType::Left {
            joined
        } else {
            wrap_filter(joined, passes.take().into_iter().collect())
        };
        let left_columns = InnerColumns::new(&left_schema);
        let mut exprs = (0..visible_left)
            .map(|i| left_columns.column(i))
            .collect::<Result<Vec<_>, _>>()?;
        for (field, value) in schema.fields.iter().skip(visible_left).zip(values) {
            exprs.push(if let Some(test) = &passes {
                conditional(
                    test.clone(),
                    value,
                    lit(ScalarValue::Null(field.data_type.clone())),
                )
            } else {
                value
            });
        }
        Ok(LogicalPlan::Project {
            input: Box::new(output),
            exprs,
            schema,
        })
    }

    pub(crate) fn mark_lateral_presence(&mut self, plan: LogicalPlan) -> (LogicalPlan, Field) {
        let present = Field::new(self.fresh(), DataType::Boolean, false).with_id(next_column_id());
        let mut fields = plan.schema().fields;
        let mut exprs: Vec<_> = fields.iter().map(col_ref).collect();
        exprs.push(lit(true));
        fields.push(present.clone());
        (
            LogicalPlan::Project {
                input: Box::new(plan),
                exprs,
                schema: Schema::new(fields.into_vec()),
            },
            present,
        )
    }

    // None preserves the entire visible output. An empty list (EXISTS) needs
    // only the columns used inside the subtree and the lifted binding keys.
    pub(crate) fn pull(
        &mut self,
        mut node: LogicalPlan,
        outputs: Option<Vec<&Expr>>,
    ) -> Result<Pulled, IrError> {
        let mut refs = HashSet::new();
        node.outer_references(1, &mut refs);
        if refs.is_empty() {
            return Ok(Pulled::plain(node));
        }
        match &mut node {
            LogicalPlan::Limit { input, skip, fetch } => {
                self.pull_limit(input.take(), *skip, *fetch, outputs)
            }
            LogicalPlan::Filter { input, predicate } => self.pull_filter(input, predicate, outputs),
            LogicalPlan::Project {
                input,
                exprs,
                schema,
            } => self.pull_project(input, exprs, schema),
            LogicalPlan::Aggregate {
                default_groups,
                input,
                group_exprs,
                grouping_sets,
                aggr_exprs,
                schema,
            } => {
                if !grouping_sets.is_empty() {
                    return Err(unrouted("correlated grouping sets"));
                }
                if aggr_exprs.is_empty() && default_groups.is_empty() && !group_exprs.is_empty() {
                    let visible = input.schema();
                    let is_identity = group_exprs.len() == visible.len()
                        && schema.len() == visible.len()
                        && group_exprs
                            .iter()
                            .zip(&schema.fields)
                            .zip(&visible.fields)
                            .enumerate()
                            .all(|(i, ((expr, out_f), in_f))| {
                                matches!(
                                    expr,
                                    Expr::Column { id, name, qualifier, .. }
                                        if visible.resolve_column(*id, qualifier.as_deref(), name) == Some(i)
                                ) && out_f == in_f
                                    && out_f.qualifier == in_f.qualifier
                            });
                    if is_identity {
                        let mut child = self.pull(input.take(), None)?;
                        self.ensure_binding_keys(&mut child)?;
                        // Compute each binding key before DISTINCT. Its operands can differ even
                        // when two rows have identical visible values for the same outer binding.
                        let mut exprs = if child.empty.is_some() {
                            let columns = InnerColumns::new(&visible);
                            (0..visible.len())
                                .map(|i| columns.column(i))
                                .collect::<Result<Vec<_>, _>>()?
                        } else {
                            visible.fields.iter().map(col_ref).collect()
                        };
                        let mut fields = visible.fields;
                        let child_schema = child.plan.schema();
                        for predicate in &mut child.predicates {
                            let (outer, op, inner) =
                                correlation_key(predicate).ok_or_else(|| {
                                    IrError::invalid_plan("Expected a binding key below DISTINCT")
                                })?;
                            let key = inner;
                            let field = key
                                .to_named_field(&child_schema, self.fresh())?
                                .with_id(next_column_id());
                            *predicate = goose_ir::binary(outer, op, col_ref(&field));
                            fields.push(field);
                            exprs.push(key);
                        }
                        if let Some(valid) = &child.valid {
                            fields.push(valid.to_field(&child_schema)?);
                            exprs.push(valid.clone());
                        }
                        if child.empty.is_some() {
                            InnerColumns::new(&child_schema)
                                .project_defaults(&mut child.empty, &exprs)?;
                        }
                        child.plan = LogicalPlan::distinct(LogicalPlan::Project {
                            input: Box::new(child.plan),
                            exprs,
                            schema: Schema::new(fields.into_vec()),
                        });
                        return Ok(child);
                    }
                }
                self.pull_aggregate(default_groups, input, group_exprs, aggr_exprs, schema)
            }
            LogicalPlan::Join {
                left,
                right,
                kind: goose_ir::JoinKind::Regular(jt @ (JoinType::Inner | JoinType::Cross)),
                condition,
                ..
            } => self.pull_inner_join(*jt, left, right, condition, outputs),
            LogicalPlan::Join {
                left,
                right,
                kind,
                condition,
                schema,
            } if kind.non_asof_join_type().is_some_and(|join_type| {
                matches!(
                    join_type,
                    JoinType::Left
                        | JoinType::LeftSemi
                        | JoinType::LeftAnti
                        | JoinType::LeftMark
                        | JoinType::LeftMarkIn
                        | JoinType::Single
                )
            }) =>
            {
                self.pull_preserving_join(kind, left, right, condition, schema)
            }
            LogicalPlan::Sort { input, .. } => self.pull(input.take(), outputs),
            LogicalPlan::WithCtes { ctes, body } => {
                if ctes.iter().any(|c| {
                    c.plan
                        .any_expr(&mut |e| matches!(e, Expr::OuterColumn { .. }))
                }) {
                    return Err(IrError::invalid_sql(
                        "Correlated CTE inside subquery is not supported",
                    ));
                }
                let mut pulled = self.pull(body.take(), outputs)?;
                pulled.plan = LogicalPlan::WithCtes {
                    ctes: std::mem::take(ctes),
                    body: Box::new(pulled.plan),
                };
                Ok(pulled)
            }
            LogicalPlan::CteRef { .. } => Ok(Pulled::plain(node)),
            _ => Err(unrouted("a correlated operator that is not liftable")),
        }
    }

    fn pull_limit(
        &mut self,
        mut input: LogicalPlan,
        skip: usize,
        fetch: Option<usize>,
        outputs: Option<Vec<&Expr>>,
    ) -> Result<Pulled, IrError> {
        let empty = |schema| Pulled::plain(LogicalPlan::empty(schema));
        if fetch == Some(0) || skip >= i64::MAX as usize {
            return Ok(empty(input.schema()));
        }
        // Hidden ORDER BY keys are projected away above the sort. Keep the keys
        // through ranking and restore the visible projection after applying the limit.
        if let LogicalPlan::Project {
            input: child,
            exprs,
            schema,
        } = &mut input
            && matches!(&**child, LogicalPlan::Sort { .. })
        {
            let mut limit = LogicalPlan::Limit {
                input: Box::new(child.take()),
                skip,
                fetch,
            };
            return self.pull_project(&mut limit, exprs, schema);
        }
        let order_by = match &mut input {
            LogicalPlan::Sort {
                input: child,
                exprs,
            } => {
                let keys = std::mem::take(exprs);
                input = child.take();
                keys
            }
            _ => Vec::new(),
        };
        let needed = outputs.map(|exprs| {
            exprs
                .into_iter()
                .chain(order_by.iter().map(|k| &k.expr))
                .collect()
        });
        let mut pulled = self.pull(input, needed)?;
        if pulled.empty.is_some() {
            // A global scalar aggregate supplies at most one row for each outer row.
            return Ok(if skip == 0 {
                pulled
            } else {
                empty(pulled.plan.schema())
            });
        }
        self.ensure_binding_keys(&mut pulled)?;
        let partition_by = pulled
            .predicates
            .iter()
            .map(|expr| {
                correlation_key(expr)
                    .map(|(_, _, inner)| inner)
                    .ok_or_else(|| {
                        IrError::invalid_sql("Correlated LIMIT requires equality correlation keys")
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        if order_by.iter().any(|ord| has_outer(&ord.expr)) {
            return Err(unrouted("an outer reference in a LIMIT sort key"));
        }
        pulled.plan = self.rank_limit(pulled.plan, partition_by, order_by, skip, fetch)?;
        Ok(pulled)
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

    fn apply_guarded_conjuncts(
        &mut self,
        pulled: &mut Pulled,
        conjuncts: Vec<Expr>,
    ) -> Result<(), IrError> {
        let is_total = |e: &Expr, s: &Schema| {
            e.is_infallible_with(Some(s), true, &goose_function::scalar_is_total, None)
        };
        let mut active_guard: Option<Expr> = None;
        let mut post_keep: Vec<Expr> = Vec::new();
        for (idx, c) in conjuncts.iter().enumerate() {
            if has_outer(c) {
                pulled.predicates.push(c.clone());
                continue;
            }
            let cur_schema = pulled.plan.schema();
            let later_fallible_outer = conjuncts[idx + 1..]
                .iter()
                .any(|later| has_outer(later) && !is_total(later, &cur_schema));
            if !later_fallible_outer {
                post_keep.push(c.clone());
                continue;
            }
            if !pulled.predicates.is_empty() {
                active_guard = Some(self.join_binding_domain(pulled)?);
            } else if !is_total(c, &cur_schema) && active_guard.is_none() {
                let source = self.domain_source.clone().ok_or_else(|| {
                    IrError::invalid_sql("Missing binding domain for non-equality correlation")
                })?;
                let flag_field =
                    Field::new(self.fresh(), DataType::Boolean, false).with_id(next_column_id());
                let permission = LogicalPlan::Limit {
                    input: Box::new(LogicalPlan::Project {
                        input: Box::new(source),
                        exprs: vec![lit(true)],
                        schema: Schema::new(vec![flag_field.clone()]),
                    }),
                    skip: 0,
                    fetch: Some(1),
                };
                let perm_schema = cur_schema.merge(&permission.schema());
                pulled.plan = LogicalPlan::Join {
                    left: Box::new(pulled.plan.take()),
                    right: Box::new(permission),
                    kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                    condition: None,
                    schema: perm_schema,
                };
                active_guard = Some(col_ref(&flag_field));
            }
            let guard_schema = pulled.plan.schema();
            let pre_filter = if c.nullable(&guard_schema) {
                post_keep.push(c.clone());
                conditional(c.clone().eq(lit(false)), lit(false), lit(true))
            } else {
                c.clone()
            };
            let guarded = match (&active_guard, is_total(&pre_filter, &guard_schema)) {
                (Some(guard), false) => conditional(guard.clone(), pre_filter, lit(false)),
                _ => pre_filter,
            };
            pulled.plan = wrap_filter(pulled.plan.take(), vec![guarded]);
        }
        if !pulled.predicates.is_empty() {
            let matches = self.join_binding_domain(pulled)?;
            let post_schema = pulled.plan.schema();
            for p in &mut post_keep {
                if !is_total(p, &post_schema) {
                    *p = conditional(matches.clone(), p.take(), lit(false));
                }
            }
        } else if let Some(guard) = &active_guard {
            let post_schema = pulled.plan.schema();
            for p in &mut post_keep {
                if !is_total(p, &post_schema) {
                    *p = conditional(guard.clone(), p.take(), lit(false));
                }
            }
        }
        pulled.plan = wrap_filter(pulled.plan.take(), post_keep);
        Ok(())
    }

    fn pull_filter(
        &mut self,
        input: &mut LogicalPlan,
        predicate: &mut Expr,
        outputs: Option<Vec<&Expr>>,
    ) -> Result<Pulled, IrError> {
        let needed = outputs.map(|mut exprs| {
            exprs.push(&*predicate);
            exprs
        });
        let mut child = self.pull(input.take(), needed)?;
        let factored = factor_common_conjuncts(predicate.take())?.data;
        let conjuncts = split_conjunction(factored);
        if child.empty.is_some() && conjuncts.iter().any(has_outer) {
            return Err(unrouted("a correlated predicate above a scalar aggregate"));
        }
        let child_schema = child.plan.schema();
        let has_fallible_outer_after_local = self.guarded_domain
            && child.empty.is_none()
            && conjuncts.iter().enumerate().any(|(i, c)| {
                !has_outer(c)
                    && conjuncts[i + 1..].iter().any(|later| {
                        has_outer(later)
                            && !later.is_infallible_with(
                                Some(&child_schema),
                                true,
                                &goose_function::scalar_is_total,
                                None,
                            )
                    })
            });
        if has_fallible_outer_after_local {
            self.apply_guarded_conjuncts(&mut child, conjuncts)?;
            return Ok(child);
        }
        let (lift, mut keep): (Vec<_>, Vec<_>) = conjuncts.into_iter().partition(has_outer);
        child.predicates.extend(lift);
        // A scalar aggregate has already restricted its input. Joining again
        // above it would add binding columns without empty-group defaults.
        if self.guarded_domain && child.empty.is_none() && !child.predicates.is_empty() {
            let matches = self.join_binding_domain(&mut child)?;
            // These predicates may fail for an inner row that matches no active
            // binding. Keep evaluation above the matching join even after pushdown.
            for predicate in &mut keep {
                if !predicate.is_infallible() {
                    *predicate = conditional(matches.clone(), predicate.take(), lit(false));
                }
            }
        }
        if child.empty.is_some() {
            child.valid = combine_conjunction(child.valid.into_iter().chain(keep).collect());
        } else {
            child.plan = wrap_filter(child.plan, keep);
        }
        Ok(child)
    }

    fn pull_project(
        &mut self,
        input: &mut LogicalPlan,
        exprs: &mut Vec<Expr>,
        schema: &mut Schema,
    ) -> Result<Pulled, IrError> {
        if exprs.iter().any(has_outer) {
            return Err(unrouted("an outer reference in a projection"));
        }
        let mut exprs = std::mem::take(exprs);
        let mut child = self.pull(input.take(), Some(exprs.iter().collect()))?;
        // HAVING is carried as a validity column so a missing group can still
        // supply its defaults. Evaluate it once before any fallible select item.
        if let Some(guard) = &mut child.valid
            && exprs.iter().any(|e| !e.is_infallible())
        {
            if let Some(defaults) = &mut child.empty {
                let schema = child.plan.schema_ref();
                defaults.push(InnerColumns::new(&schema).on_empty(guard.clone(), defaults)?);
            }
            *guard = self.guard_slot(&mut child.plan, guard.take())?;
            for (expr, field) in exprs.iter_mut().zip(&mut schema.fields) {
                if !expr.is_infallible() {
                    let null = lit(ScalarValue::Null(field.data_type.clone()));
                    *expr = conditional(guard.clone(), expr.take(), null);
                    field.nullable = true;
                }
            }
        }
        let child_schema = child.plan.schema_ref();
        let mut rename = InnerColumns::new(&child_schema);
        let mut fields = std::mem::take(&mut schema.fields);
        for i in rename.required(&child.predicates)? {
            let e = rename.column(i)?;
            let f = e
                .to_named_field(&child_schema, self.fresh())?
                .with_id(next_column_id());
            rename.replacements.insert(i, col_ref(&f));
            fields.push(f);
            exprs.push(e);
        }
        if let Some(guard) = child.valid.take() {
            let key = self.fresh();
            let f = guard
                .to_named_field(&child_schema, &key)?
                .with_id(next_column_id());
            child.valid = Some(col_ref(&f));
            fields.push(f);
            exprs.push(guard);
        }
        rename.project_defaults(&mut child.empty, &exprs)?;
        child.predicates = child
            .predicates
            .into_iter()
            .map(|p| rename.substitute(p))
            .collect::<Result<_, _>>()?;
        child.plan = LogicalPlan::Project {
            input: Box::new(child.plan),
            exprs,
            schema: Schema::new(fields.into_vec()),
        };
        Ok(child)
    }

    fn pull_aggregate(
        &mut self,
        default_groups: &mut Vec<Vec<ScalarValue>>,
        input: &mut LogicalPlan,
        group_exprs: &mut Vec<Expr>,
        aggr_exprs: &mut Vec<Expr>,
        schema: &mut Schema,
    ) -> Result<Pulled, IrError> {
        let mut child = self.pull(
            input.take(),
            Some(group_exprs.iter().chain(aggr_exprs.iter()).collect()),
        )?;
        if !default_groups.is_empty()
            || child.empty.is_some()
            || group_exprs.iter().chain(aggr_exprs.iter()).any(has_outer)
        {
            return Err(unrouted("a nested correlated aggregate"));
        }
        let mut group_exprs = std::mem::take(group_exprs);
        let aggr_exprs = std::mem::take(aggr_exprs);
        let global = group_exprs.is_empty();
        let mut fields = std::mem::take(&mut schema.fields);
        let mut keys = Vec::new();
        self.ensure_binding_keys(&mut child)?;
        for pred in child.predicates {
            let (outer, op, inner) = correlation_key(&pred).ok_or_else(|| {
                IrError::invalid_sql("Correlated aggregate requires equality correlation keys")
            })?;
            let key = self.fresh();
            let expr = inner;
            let f = expr
                .to_named_field(&child.plan.schema(), &key)?
                .with_id(next_column_id());
            let key_ref = col_ref(&f);
            fields.insert(group_exprs.len(), f);
            group_exprs.push(expr);
            keys.push(goose_ir::binary(outer, op, key_ref));
        }
        if global {
            let mut defaults: Vec<_> = fields
                .iter()
                .map(|f| lit(ScalarValue::Null(f.data_type.clone())))
                .collect();
            for (a, default) in aggr_exprs.iter().zip(&mut defaults[group_exprs.len()..]) {
                if matches!(
                    a,
                    Expr::Aggregate {
                        func: AggFunc::Count | AggFunc::ApproxCountDistinct,
                        ..
                    }
                ) {
                    *default = lit(0i64);
                }
            }
            child.empty = Some(defaults);
        }
        child.predicates = keys;
        child.plan = LogicalPlan::Aggregate {
            default_groups: std::mem::take(default_groups),
            input: Box::new(child.plan),
            group_exprs,
            grouping_sets: Vec::new(),
            aggr_exprs,
            schema: Schema::new(fields.into_vec()),
        };
        Ok(child)
    }

    // A lifted input slot may have no unique spelling in the joined schema.
    // Give just those slots a private copy while the input is still in scope.
    fn bind_join_input<'a>(
        &mut self,
        plan: &mut LogicalPlan,
        columns: &mut InnerColumns<'_>,
        exprs: impl IntoIterator<Item = &'a Expr>,
        joined: &SchemaSlotIndex<'_>,
        offset: usize,
        outputs: Option<&[&Expr]>,
    ) -> Result<(), IrError> {
        let mut aliases = Vec::new();
        let mut retained = Vec::new();
        for i in columns.required(exprs)? {
            let column = match joined.resolved_col_ref(offset + i) {
                Some(column) => {
                    retained.push(i);
                    column
                }
                None => {
                    let expr = columns.column(i)?;
                    let field = expr
                        .to_named_field(columns.source.schema(), self.fresh())?
                        .with_id(next_column_id());
                    let column = col_ref(&field);
                    aliases.push((expr, field));
                    column
                }
            };
            columns.replacements.insert(i, column);
        }
        if !aliases.is_empty() {
            let mut slots = match outputs {
                Some(exprs) => columns.required(exprs.iter().copied())?,
                None => (0..columns.source.schema().len()).collect(),
            };
            slots.extend(retained);
            let mut schema = Schema::empty();
            let mut exprs = Vec::new();
            for i in slots {
                exprs.push(columns.column(i)?);
                schema.fields.push(columns.source.schema().field(i).clone());
            }
            for (expr, field) in aliases {
                exprs.push(expr);
                schema.fields.push(field);
            }
            *plan = LogicalPlan::Project {
                input: Box::new(plan.take()),
                exprs,
                schema,
            };
        }
        Ok(())
    }

    fn pull_inner_join(
        &mut self,
        join_type: JoinType,
        left: &mut LogicalPlan,
        right: &mut LogicalPlan,
        condition: &mut Option<Expr>,
        outputs: Option<Vec<&Expr>>,
    ) -> Result<Pulled, IrError> {
        let (left_outputs, right_outputs) = if let Some(outputs) = outputs {
            let left_width = left.schema_ref().len();
            let schema = left.schema().merge(&right.schema());
            let joined = InnerColumns::new(&schema);
            let (mut l, mut r) = (Vec::new(), Vec::new());
            for expr in outputs.into_iter().chain(condition.iter()) {
                expr.any_expr(&mut |e| {
                    if let Some(i) = joined.slot(e) {
                        if i < left_width {
                            l.push(e);
                        } else {
                            r.push(e);
                        }
                    }
                    false
                });
            }
            (Some(l), Some(r))
        } else {
            (None, None)
        };
        let mut l = self.pull(left.take(), left_outputs.clone())?;
        let mut r = self.pull(right.take(), right_outputs.clone())?;
        if l.empty.is_some() || r.empty.is_some() {
            return Err(unrouted("a joined correlated scalar aggregate"));
        }
        let left_schema = l.plan.schema();
        let right_schema = r.plan.schema();
        let schema = left_schema.merge(&right_schema);
        let joined = SchemaSlotIndex::new(&schema);
        let mut left_columns = InnerColumns::new(&left_schema);
        let mut right_columns = InnerColumns::new(&right_schema);
        self.bind_join_input(
            &mut l.plan,
            &mut left_columns,
            l.predicates.iter(),
            &joined,
            0,
            left_outputs.as_deref(),
        )?;
        self.bind_join_input(
            &mut r.plan,
            &mut right_columns,
            r.predicates.iter(),
            &joined,
            left_schema.len(),
            right_outputs.as_deref(),
        )?;
        let mut lifted = l
            .predicates
            .into_iter()
            .map(|p| left_columns.substitute(p))
            .chain(
                r.predicates
                    .into_iter()
                    .map(|p| right_columns.substitute(p)),
            )
            .collect::<Result<Vec<_>, _>>()?;
        let schema = l.plan.schema().merge(&r.plan.schema());
        let conjuncts: Vec<_> = condition
            .take()
            .into_iter()
            .flat_map(split_conjunction)
            .collect();
        let has_fallible_outer_after_local = self.guarded_domain
            && conjuncts.iter().enumerate().any(|(i, c)| {
                !has_outer(c)
                    && conjuncts[i + 1..].iter().any(|later| {
                        has_outer(later)
                            && !later.is_infallible_with(
                                Some(&schema),
                                true,
                                &goose_function::scalar_is_total,
                                None,
                            )
                    })
            });
        if has_fallible_outer_after_local {
            let mut join_local = Vec::new();
            let mut staged = Vec::new();
            let mut saw_fallible = false;
            for c in conjuncts {
                let total_c = c.is_infallible_with(
                    Some(&schema),
                    true,
                    &goose_function::scalar_is_total,
                    None,
                );
                if !has_outer(&c) && total_c && c.is_deterministic_scalar() && !saw_fallible {
                    join_local.push(c);
                } else {
                    saw_fallible |= !total_c;
                    staged.push(c);
                }
            }
            let plan = LogicalPlan::Join {
                left: Box::new(l.plan),
                right: Box::new(r.plan),
                kind: goose_ir::JoinKind::Regular(join_type),
                condition: combine_conjunction(join_local),
                schema,
            };
            let mut pulled = Pulled {
                plan,
                predicates: lifted,
                empty: None,
                valid: None,
            };
            self.apply_guarded_conjuncts(&mut pulled, staged)?;
            return Ok(pulled);
        }
        let (outer, mut local): (Vec<_>, Vec<_>) = conjuncts.into_iter().partition(has_outer);
        let correlated = !outer.is_empty();
        lifted.extend(outer);
        // Under a binding domain, a fallible residual runs only on rows that match it.
        let deferred = if self.guarded_domain && correlated {
            let (fallible, total): (Vec<_>, Vec<_>) =
                local.into_iter().partition(|p| !p.is_infallible());
            local = total;
            fallible
        } else {
            Vec::new()
        };
        let plan = LogicalPlan::Join {
            left: Box::new(l.plan),
            right: Box::new(r.plan),
            kind: goose_ir::JoinKind::Regular(join_type),
            condition: combine_conjunction(local),
            schema,
        };
        let mut pulled = Pulled {
            plan,
            predicates: lifted,
            empty: None,
            valid: None,
        };
        if self.guarded_domain && correlated {
            let matches = self.join_binding_domain(&mut pulled)?;
            let deferred = deferred
                .into_iter()
                .map(|p| conditional(matches.clone(), p, lit(false)))
                .collect();
            pulled.plan = wrap_filter(pulled.plan.take(), deferred);
        }
        Ok(pulled)
    }

    fn pull_preserving_join(
        &mut self,
        kind: &goose_ir::JoinKind,
        left: &mut LogicalPlan,
        right: &mut LogicalPlan,
        condition: &mut Option<Expr>,
        schema: &mut Schema,
    ) -> Result<Pulled, IrError> {
        // A correlation on the preserved input can cross this join. A correlation
        // on its build side would instead change existence or NULL padding.
        let outer = |e: &Expr| matches!(e, Expr::OuterColumn { .. });
        if right.any_expr(&mut |e| outer(e))
            || condition.as_ref().is_some_and(has_outer)
            || kind
                .as_mark_in()
                .is_some_and(|spec| has_outer(&spec.left_expr) || has_outer(&spec.right_expr))
        {
            return Err(unrouted("a correlated build side of a preserving join"));
        }
        let old_left = left.schema().len();
        let mut child = self.pull(left.take(), None)?;
        if child.empty.is_some() {
            return Err(unrouted(
                "a scalar aggregate on the probe side of a preserving join",
            ));
        }
        let mut fields = child.plan.schema().fields;
        fields.extend(
            std::mem::take(&mut schema.fields)
                .into_iter()
                .skip(old_left),
        );
        child.plan = LogicalPlan::Join {
            left: Box::new(child.plan),
            right: Box::new(right.take()),
            kind: kind.clone(),
            condition: condition.take(),
            schema: Schema::new(fields.into_vec()),
        };
        Ok(child)
    }
}
