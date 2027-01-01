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

//! Attach lifted `EXISTS`, `IN`, and scalar subqueries onto their outer relation as joins.

use std::collections::BTreeSet;
use std::collections::HashSet;

use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::CteDef;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::UnaryOp;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::is_null;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_ir::unary;

use crate::algebra::plan_is_infallible_subquery_mut;
use crate::rules::subquery::InnerColumns;
use crate::rules::subquery::Kind;
use crate::rules::subquery::Pulled;
use crate::rules::subquery::Rewrite;
use crate::rules::subquery::bind_outer_in;
use crate::rules::subquery::conditional;
use crate::rules::subquery::dependent::DependentJoin;
use crate::rules::subquery::dependent::has_deep_binding;
use crate::rules::subquery::has_outer;
use crate::rules::subquery::has_parent_reference;
use crate::rules::subquery::is_at_most_one_row_in_scope;
use crate::rules::subquery::project;
use crate::rules::subquery::split_correlation_predicates_in;
use crate::support::bindings::wrap_filter;

/// Returns `true` when `plan` contains any join operator.
fn contains_join(plan: &LogicalPlan) -> bool {
    let mut found = false;
    let _ = plan.try_visit(&mut |p| {
        if matches!(p, LogicalPlan::Join { .. }) {
            found = true;
            return Err(());
        }
        Ok(())
    });
    found
}

/// Returns `true` when `plan` is statically guaranteed to produce at least one row.
#[stacksafe::stacksafe]
fn is_guaranteed_non_empty(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Values { rows, .. } => !rows.is_empty(),
        LogicalPlan::Aggregate {
            group_exprs,
            grouping_sets,
            ..
        } => group_exprs.is_empty() && grouping_sets.is_empty(),
        LogicalPlan::Project { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::WithCtes { body: input, .. } => is_guaranteed_non_empty(input),
        LogicalPlan::Limit {
            input,
            skip: 0,
            fetch,
        } => fetch.is_none_or(|n| n >= 1) && is_guaranteed_non_empty(input),
        LogicalPlan::Join {
            left,
            kind:
                goose_ir::JoinKind::Regular(
                    JoinType::Left | JoinType::Single | JoinType::LeftMark | JoinType::LeftMarkIn,
                ),
            ..
        } => is_guaranteed_non_empty(left),
        _ => false,
    }
}

/// Returns `true` when `plan` contains an embedded `WithCtes` block.
fn contains_with_ctes(plan: &LogicalPlan) -> bool {
    let mut found = false;
    let _ = plan.try_visit(&mut |p| {
        if matches!(p, LogicalPlan::WithCtes { .. }) {
            found = true;
            return Err(());
        }
        Ok(())
    });
    found
}

/// Returns `true` when an uncorrelated `IN` subquery is a single-table grouped aggregate whose
/// expressions are infallible except for potential `SUM` accumulation overflow, so bare `JOIN`
/// inputs stay unwrapped for `GroupedMembership` fusion.
pub(crate) fn is_plain_grouped_sum_in_subquery(mut plan: &LogicalPlan) -> bool {
    while let LogicalPlan::Project { input, exprs, .. } = plan {
        if exprs.iter().any(|e| !e.is_infallible()) {
            return false;
        }
        plan = input;
    }
    while let LogicalPlan::Filter { input, predicate } = plan {
        if !predicate.is_infallible() {
            return false;
        }
        plan = input;
    }
    let LogicalPlan::Aggregate {
        input,
        group_exprs,
        aggr_exprs,
        ..
    } = plan
    else {
        return false;
    };
    if group_exprs.is_empty() || group_exprs.iter().any(|e| !e.is_infallible()) {
        return false;
    }
    let aggs_ok = aggr_exprs.iter().all(|agg| match agg {
        Expr::Aggregate {
            func: AggFunc::Sum, ..
        } => !agg.any_child(|c| !c.is_infallible()),
        _ => agg.is_infallible(),
    });
    if !aggs_ok {
        return false;
    }
    let mut src = input.as_ref();
    while let LogicalPlan::Filter { input, predicate } = src {
        if !predicate.is_infallible() {
            return false;
        }
        src = input;
    }
    matches!(
        src,
        LogicalPlan::TableScan(scan) if scan.filters.iter().all(Expr::is_infallible)
    )
}

impl Rewrite {
    /// Returns `true` when an uncorrelated subquery of `kind` is infallible and cannot raise a
    /// scalar-subquery cardinality error, so it may be lifted without a domain gate.
    fn uncorrelated_subquery_is_safe(&mut self, inner: &LogicalPlan, kind: Kind) -> bool {
        let cardinality_safe =
            kind != Kind::Scalar || is_at_most_one_row_in_scope(inner, &self.safe_ctes);
        cardinality_safe && plan_is_infallible_subquery_mut(inner, &mut self.safe_ctes)
    }

    /// Optimistically gates an infallible uncorrelated scalar subquery whose only possible error
    /// is `MaxOneRow` cardinality (`COUNT(*) > 1`), without materializing `left` into a CTE so
    /// join reordering, eager partial aggregation, and exact runtime filter pushdown remain intact.
    fn build_optimistic_scalar_gate(
        &mut self,
        left: &LogicalPlan,
        right: LogicalPlan,
        guard: Option<&Expr>,
    ) -> (LogicalPlan, Field) {
        let right_field = right.schema().field(0).clone();
        let s_id = self.alloc_cte_id();
        let s_plan = LogicalPlan::Limit {
            input: Box::new(right),
            skip: 0,
            fetch: Some(2),
        };
        let s_schema = s_plan.schema();
        self.lifted_ctes.push(CteDef {
            materialized: true,
            id: s_id,
            plan: s_plan,
        });
        let s_ref = LogicalPlan::CteRef {
            id: s_id,
            schema: s_schema,
        };

        let cnt_field = Field::new(self.fresh(), DataType::Int64, false).with_id(next_column_id());
        let c_id = self.alloc_cte_id();
        let c_plan = LogicalPlan::Aggregate {
            input: Box::new(s_ref.clone()),
            group_exprs: Vec::new(),
            aggr_exprs: vec![goose_ir::count_star()],
            grouping_sets: Vec::new(),
            default_groups: Vec::new(),
            schema: Schema::new(vec![cnt_field.clone()]),
        };
        let c_schema = c_plan.schema();
        self.lifted_ctes.push(CteDef {
            materialized: true,
            id: c_id,
            plan: c_plan,
        });
        let c_ref = LogicalPlan::CteRef {
            id: c_id,
            schema: c_schema,
        };

        let ok_flag = Field::new(self.fresh(), DataType::Boolean, false).with_id(next_column_id());
        let ok_gate = LogicalPlan::Project {
            input: Box::new(wrap_filter(
                c_ref.clone(),
                vec![binary(col_ref(&cnt_field), BinaryOp::LtEq, lit(1_i64))],
            )),
            exprs: vec![lit(true)],
            schema: Schema::new(vec![ok_flag]),
        };

        let over = wrap_filter(
            c_ref,
            vec![binary(col_ref(&cnt_field), BinaryOp::Gt, lit(1_i64))],
        );
        let active_outer = match guard {
            Some(mask) => wrap_filter(left.clone(), vec![mask.clone()]),
            None => left.clone(),
        };
        let outer_schema = active_outer.schema();
        let err_flag = Field::new(self.fresh(), DataType::Boolean, false).with_id(next_column_id());
        let err_gate = LogicalPlan::Limit {
            input: Box::new(LogicalPlan::Project {
                input: Box::new(LogicalPlan::Join {
                    left: Box::new(active_outer),
                    right: Box::new(over),
                    kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
                    condition: None,
                    schema: outer_schema,
                }),
                exprs: vec![lit(true)],
                schema: Schema::new(vec![err_flag]),
            }),
            skip: 0,
            fetch: Some(1),
        };

        let union_flag =
            Field::new(self.fresh(), DataType::Boolean, false).with_id(next_column_id());
        let gate = LogicalPlan::Limit {
            input: Box::new(LogicalPlan::Union {
                inputs: vec![ok_gate, err_gate],
                schema: Schema::new(vec![union_flag.clone()]),
            }),
            skip: 0,
            fetch: Some(1),
        };

        let out_field = right_field.with_nullable(true);
        let single = LogicalPlan::Join {
            left: Box::new(gate),
            right: Box::new(s_ref),
            kind: goose_ir::JoinKind::Regular(JoinType::Single),
            condition: None,
            schema: Schema::new(vec![union_flag, out_field.clone()]),
        };
        let gated_scalar = LogicalPlan::Project {
            input: Box::new(single),
            exprs: vec![col_ref(&out_field)],
            schema: Schema::new(vec![out_field.clone()]),
        };
        (gated_scalar, out_field)
    }

    pub(crate) fn attach(
        &mut self,
        left: LogicalPlan,
        inner: LogicalPlan,
        kind: Kind,
        negative: bool,
        probe: Option<Expr>,
        top: bool,
    ) -> Result<(LogicalPlan, Expr), IrError> {
        self.attach_selected(left, inner, kind, negative, probe, (top, None))
    }

    pub(crate) fn attach_selected(
        &mut self,
        mut left: LogicalPlan,
        mut inner: LogicalPlan,
        kind: Kind,
        negative: bool,
        probe: Option<Expr>,
        usage: (bool, Option<&Expr>),
    ) -> Result<(LogicalPlan, Expr), IrError> {
        let (top, guard) = usage;
        let initially_correlated =
            has_parent_reference(&inner) || has_deep_binding(&inner, &left.schema());
        if initially_correlated {
            inner = self.lift_subquery_ctes(inner, &mut left, guard)?;
        }
        // LIMIT and OFFSET observe row counts only. Drop the select list before
        // lifting any nested scalar subqueries or their cardinality checks.
        if kind == Kind::Exists {
            let mut node = &mut inner;
            while let LogicalPlan::Limit { input, .. } | LogicalPlan::WithCtes { body: input, .. } =
                node
            {
                node = input;
            }
            if let LogicalPlan::Project { input, .. } = node {
                *node = input.take();
            }
        }
        let original = inner.schema();
        let (inner, deep_keys) = if initially_correlated {
            let (inner, deep_keys) = if has_deep_binding(&inner, &left.schema()) {
                self.share_outer(&mut left);
                let source = wrap_filter(left.clone(), guard.cloned().into_iter().collect());
                let binding = DependentJoin::new(source, &inner, self)?;
                let lowered = binding.eliminate(inner, self)?;
                (lowered.plan, Some(lowered.predicates))
            } else {
                (inner, None)
            };
            let inner = self.plan(inner)?;
            let inner = self.lift_subquery_ctes(inner, &mut left, guard)?;
            (inner, deep_keys)
        } else {
            // Keep CTEs synthesized while planning an uncorrelated subquery scoped inside that
            // subquery so an enclosing Domain Gate short-circuits them cleanly when empty.
            let saved_ctes = std::mem::take(&mut self.lifted_ctes);
            let planned = self.plan(inner);
            let inner_ctes = std::mem::replace(&mut self.lifted_ctes, saved_ctes);
            let planned = planned?;
            let inner = if inner_ctes.is_empty() {
                planned
            } else {
                crate::rules::inline_cte::wrap_or_merge_ctes(planned, inner_ctes)
            };
            (inner, None)
        };
        if kind != Kind::Exists && original.len() != 1 {
            return Err(IrError::invalid_sql(
                "Subquery requires exactly one output column",
            ));
        }
        let out_col = original.fields.first().map(Field::column_id);
        if let (None, Kind::Scalar, LogicalPlan::Project { input, exprs, .. }) =
            (&deep_keys, kind, &inner)
        {
            let [expression] = exprs.as_slice() else {
                return Err(IrError::invalid_plan(
                    "Invalid scalar subquery projection width",
                ));
            };
            if has_outer(expression) {
                return self.attach_scalar_correlated_project(
                    left,
                    input,
                    expression.clone(),
                    original.field(0).data_type.clone(),
                    guard,
                );
            }
        }
        let mut outer = HashSet::new();
        inner.outer_references(1, &mut outer);
        let correlated = !outer.is_empty() || deep_keys.is_some();
        let outer_always_active = guard.is_none() && is_guaranteed_non_empty(&left);
        let inner_infallible = !correlated
            && kind == Kind::Scalar
            && plan_is_infallible_subquery_mut(&inner, &mut self.safe_ctes);
        let scalar_needs_gate = !correlated
            && kind == Kind::Scalar
            && !outer_always_active
            && !self.uncorrelated_subquery_is_safe(&inner, kind)
            && (guard.is_some()
                || (!left.any_expr(&mut has_outer)
                    && (!inner_infallible
                        || contains_join(&left)
                        || matches!(left, LogicalPlan::Filter { .. }))));
        if scalar_needs_gate {
            let inner_schema = inner.schema();
            let mut names = InnerColumns::new(&inner_schema);
            let value_slot = inner_schema
                .fields
                .iter()
                .position(|f| Some(f.column_id()) == out_col)
                .ok_or_else(|| IrError::invalid_plan("Missing subquery result column"))?;
            let required = BTreeSet::from([value_slot]);
            let right =
                self.rename_subquery_fields(inner, required, Some(value_slot), &mut names)?;
            let (gated_scalar, out_field) = if inner_infallible
                && !left.any_expr(&mut has_outer)
                && left.volatility() != goose_ir::Volatility::Volatile
                && !contains_with_ctes(&left)
            {
                self.build_optimistic_scalar_gate(&left, right, guard)
            } else {
                let gate = self.build_domain_gate(&mut left, guard);
                let out_field = right.schema().field(0).clone().with_nullable(true);
                let gated_scalar = LogicalPlan::Join {
                    left: Box::new(gate),
                    right: Box::new(right),
                    kind: goose_ir::JoinKind::Regular(JoinType::Single),
                    condition: None,
                    schema: Schema::new(vec![out_field.clone()]),
                };
                (gated_scalar, out_field)
            };
            let mut fields = left.schema().fields.into_vec();
            fields.push(out_field.clone());
            let join = LogicalPlan::Join {
                left: Box::new(left),
                right: Box::new(gated_scalar),
                kind: goose_ir::JoinKind::Regular(JoinType::Left),
                condition: None,
                schema: Schema::new(fields),
            };
            return Ok((join, col_ref(&out_field)));
        }
        let (plan, predicates, empty, valid, residual_guard) = if let Some(predicates) = deep_keys {
            (inner, predicates, None, None, guard.cloned())
        } else if correlated {
            let outputs = (kind == Kind::Exists).then(Vec::new);
            let Pulled {
                plan,
                predicates,
                empty,
                valid,
            } = self.pull_for_outer(&mut left, inner, guard, outputs)?;
            (plan, predicates, empty, valid, guard.cloned())
        } else {
            let safe = self.uncorrelated_subquery_is_safe(&inner, kind);
            let plan = match kind {
                Kind::Scalar => inner,
                Kind::Exists => {
                    let limited = LogicalPlan::Limit {
                        input: Box::new(inner),
                        skip: 0,
                        fetch: Some(1),
                    };
                    if !safe && let Some(mask) = guard {
                        let gate = self.build_domain_gate(&mut left, Some(mask));
                        LogicalPlan::Join {
                            left: Box::new(gate),
                            right: Box::new(limited),
                            kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
                            condition: None,
                            schema: Schema::empty(),
                        }
                    } else {
                        limited
                    }
                }
                Kind::In => {
                    let skip_grouped_sum = guard.is_none()
                        && !matches!(left, LogicalPlan::Filter { .. })
                        && is_plain_grouped_sum_in_subquery(&inner);
                    let needs_gate = !safe
                        && !outer_always_active
                        && !skip_grouped_sum
                        && (guard.is_some()
                            || (!left.any_expr(&mut has_outer)
                                && !matches!(
                                    left,
                                    LogicalPlan::TableScan(_)
                                        | LogicalPlan::Values { .. }
                                        | LogicalPlan::CteRef { .. }
                                )));
                    if needs_gate {
                        let gate = self.build_domain_gate(&mut left, guard);
                        self.gate_plan_with_domain(inner, gate)
                    } else {
                        inner
                    }
                }
            };
            (plan, Vec::new(), None, None, None)
        };
        let inner_schema = plan.schema();
        let mut names = InnerColumns::new(&inner_schema);
        let value_slot = if kind != Kind::Exists {
            Some(
                inner_schema
                    .fields
                    .iter()
                    .position(|f| Some(f.column_id()) == out_col)
                    .ok_or_else(|| IrError::invalid_plan("Missing subquery result column"))?,
            )
        } else {
            None
        };
        // Single joins read the value from slot zero. EXISTS observes only
        // the binding keys and any HAVING guard, even on a wide input.
        let mut required = names.required(predicates.iter().chain(&valid))?;
        required.extend(value_slot);
        let mut right = self.rename_subquery_fields(plan, required, value_slot, &mut names)?;
        let renamed_predicates = predicates
            .into_iter()
            .map(|pred| names.substitute(pred))
            .collect::<Result<Vec<_>, _>>()?;
        let left_schema = left.schema();
        let (mut keys, mut residual) =
            split_correlation_predicates_in(renamed_predicates, &left_schema)?;
        residual.extend(residual_guard);
        let right_value = value_slot.map(|i| names.replacements[&i].clone());
        let (join_kind, ty, output, mut result) = if let Some(defaults) = empty {
            let (ty, output, result) = self.attach_empty_group_defaults(
                &mut right,
                (kind, probe, value_slot, right_value),
                (&original, &names),
                &defaults,
                valid,
            )?;
            (goose_ir::JoinKind::Regular(ty), ty, output, result)
        } else {
            let ty = match (kind, top, negative) {
                (Kind::Exists, true, false) | (Kind::In, true, false) => JoinType::LeftSemi,
                (Kind::Exists, true, true) => JoinType::LeftAnti,
                (Kind::Exists, ..) => JoinType::LeftMark,
                (Kind::In, ..) => JoinType::LeftMarkIn,
                (Kind::Scalar, ..) => JoinType::Single,
            };
            let join_kind = if ty == JoinType::LeftMarkIn {
                let probe = probe.ok_or_else(|| IrError::invalid_plan("Missing IN probe"))?;
                let right_value =
                    right_value.ok_or_else(|| IrError::invalid_plan("Missing IN value"))?;
                goose_ir::JoinKind::mark_in(probe, right_value)
            } else {
                if let Some(probe) = probe {
                    keys.push((
                        probe,
                        right_value.ok_or_else(|| IrError::invalid_plan("Missing IN value"))?,
                    ));
                }
                goose_ir::JoinKind::Regular(ty)
            };
            if ty.appends_subquery_value() {
                let field = if ty == JoinType::Single {
                    right.schema().field(0).clone().with_nullable(true)
                } else {
                    Field::new(self.fresh(), DataType::Boolean, ty == JoinType::LeftMarkIn)
                        .with_id(next_column_id())
                };
                let value = col_ref(&field);
                (join_kind, ty, vec![field], value)
            } else {
                (join_kind, ty, vec![], lit(true))
            }
        };
        let mut fields = left_schema.fields.into_vec();
        fields.extend(output);
        let mut join = LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            kind: join_kind,
            condition: goose_ir::join_condition(keys, combine_conjunction(residual)),
            schema: Schema::new(fields),
        };
        if negative && ty != JoinType::LeftAnti {
            result = unary(UnaryOp::Not, result);
        }
        if top && ty == JoinType::Left {
            join = wrap_filter(join, vec![result]);
            result = lit(true);
        }
        Ok((join, result))
    }

    // The projected expression can depend on both scopes. Fetch its inner arguments
    // under the same cardinality check, then evaluate it at the probe row. A
    // separate presence bit distinguishes an empty relation from a single NULL row.
    fn attach_scalar_correlated_project(
        &mut self,
        left: LogicalPlan,
        input: &LogicalPlan,
        expression: Expr,
        out_type: DataType,
        guard: Option<&Expr>,
    ) -> Result<(LogicalPlan, Expr), IrError> {
        let in_schema = input.schema();
        let mut columns = InnerColumns::new(&in_schema);
        let left_schema = left.schema();
        let required: Vec<usize> = columns
            .required(std::slice::from_ref(&expression))?
            .into_iter()
            .collect();
        let mut base = left;
        let volatile = input.volatility() == goose_ir::Volatility::Volatile && !required.is_empty();
        let flag = if volatile && has_parent_reference(input) {
            let left_id = self.identify_join_rows(&mut base)?;
            let active_base = wrap_filter(base.clone(), guard.cloned().into_iter().collect());
            let active_width = active_base.schema_ref().len();
            let mut sub_exprs = Vec::with_capacity(required.len() + 1);
            for &idx in &required {
                sub_exprs.push(columns.column(idx)?);
            }
            sub_exprs.push(lit(true));
            let sub_proj = project(input.clone(), sub_exprs)?;
            let lat_schema = active_base.schema().merge(&sub_proj.schema());
            let mut lateral_pairs = self.lateral(LogicalPlan::Join {
                left: Box::new(active_base),
                right: Box::new(sub_proj),
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                condition: None,
                schema: lat_schema,
            })?;
            self.share_outer(&mut lateral_pairs);
            let lat_out_schema = lateral_pairs.schema();
            let mut attach_slot = |slot_offset: usize| -> Expr {
                let src_field = lat_out_schema.field(active_width + slot_offset);
                let val_field = Field::new(
                    self.fresh(),
                    src_field.data_type.clone(),
                    src_field.nullable,
                )
                .with_id(next_column_id());
                let key_field =
                    Field::new(self.fresh(), DataType::Int64, false).with_id(next_column_id());
                let right_proj = LogicalPlan::Project {
                    input: Box::new(lateral_pairs.clone()),
                    exprs: vec![col_ref(src_field), col_ref(&left_id)],
                    schema: Schema::new(vec![val_field.clone(), key_field.clone()]),
                };
                let out_field = val_field.with_nullable(true);
                let mut join_fields = base.schema().fields.to_vec();
                join_fields.push(out_field.clone());
                base = LogicalPlan::Join {
                    left: Box::new(base.take()),
                    right: Box::new(right_proj),
                    kind: goose_ir::JoinKind::Regular(JoinType::Single),
                    condition: Some(col_ref(&left_id).eq(col_ref(&key_field))),
                    schema: Schema::new(join_fields),
                };
                col_ref(&out_field)
            };
            for (pos, idx) in required.into_iter().enumerate() {
                let value = attach_slot(pos);
                columns.replacements.insert(idx, value);
            }
            attach_slot(columns.replacements.len())
        } else {
            // A volatile input is evaluated once and shared by every read.
            let source = if volatile {
                let mut shared = match guard {
                    Some(mask) => {
                        let gate = self.build_domain_gate(&mut base, Some(mask));
                        self.gate_plan_with_domain(input.clone(), gate)
                    }
                    None => input.clone(),
                };
                self.share_outer(&mut shared);
                shared
            } else {
                input.clone()
            };
            for idx in required {
                let projected = project(source.clone(), vec![columns.column(idx)?])?;
                let (plan, value) = self.attach_selected(
                    base,
                    projected,
                    Kind::Scalar,
                    false,
                    None,
                    (false, guard),
                )?;
                base = plan;
                columns.replacements.insert(idx, value);
            }
            let present = project(source, vec![lit(true)])?;
            let (plan, flag) =
                self.attach_selected(base, present, Kind::Scalar, false, None, (false, guard))?;
            base = plan;
            flag
        };
        let expression = bind_outer_in(columns.substitute(expression)?, Some(&left_schema))?;
        Ok((
            base,
            conditional(flag, expression, lit(ScalarValue::Null(out_type))),
        ))
    }

    pub(crate) fn rename_subquery_fields(
        &mut self,
        plan: LogicalPlan,
        slots: BTreeSet<usize>,
        value_slot: Option<usize>,
        names: &mut InnerColumns<'_>,
    ) -> Result<LogicalPlan, IrError> {
        let schema = names.source.schema();
        // Keep generated names tied to source positions even when a slot is
        // pruned. Only the scalar result trades positions with the first slot.
        let first = value_slot.unwrap_or(0);
        let position = |i| {
            if i == first {
                0
            } else if i == 0 {
                first
            } else {
                i
            }
        };
        let mut order: Vec<_> = slots.into_iter().map(|i| (position(i), i)).collect();
        order.sort_unstable();
        let mut proj_exprs = Vec::with_capacity(order.len());
        let mut proj_fields = Vec::with_capacity(order.len());
        let mut next = 0;
        for (position, i) in order {
            self.next += position - next;
            next = position + 1;
            let f = schema.field(i);
            let name = self.fresh();
            let id = next_column_id();
            let out_field = Field::new(&name, f.data_type.clone(), f.nullable).with_id(id);
            names.replacements.insert(i, col_ref(&out_field));
            proj_exprs.push(names.column(i)?);
            proj_fields.push(out_field);
        }
        self.next += schema.len() - next;
        if proj_exprs.is_empty() {
            return project(plan, vec![lit(true)]);
        }
        Ok(LogicalPlan::Project {
            input: Box::new(plan),
            exprs: proj_exprs,
            schema: Schema::new(proj_fields),
        })
    }

    fn attach_empty_group_defaults(
        &mut self,
        right: &mut LogicalPlan,
        (kind, probe, value_slot, right_value): (Kind, Option<Expr>, Option<usize>, Option<Expr>),
        (original, names): (&Schema, &InnerColumns<'_>),
        defaults: &[Expr],
        valid: Option<Expr>,
    ) -> Result<(JoinType, Vec<Field>, Expr), IrError> {
        let (marked, present_field) = self.mark_lateral_presence(right.take());
        *right = marked;
        let missing = is_null(col_ref(&present_field));
        let valid = match valid {
            Some(guard) => conditional(
                missing.clone(),
                names.on_empty(guard.clone(), defaults)?,
                names.substitute(guard)?,
            ),
            None => lit(true),
        };
        let result = if kind == Kind::Exists {
            conditional(valid, lit(true), lit(false))
        } else {
            let fallback = value_slot
                .and_then(|i| defaults.get(i))
                .ok_or_else(|| IrError::invalid_plan("Missing empty-group value"))?
                .clone();
            let value = conditional(missing, fallback, right_value.unwrap());
            match probe {
                Some(probe) => conditional(valid, probe.eq(value), lit(false)),
                None => conditional(
                    valid,
                    value,
                    lit(ScalarValue::Null(original.field(0).data_type.clone())),
                ),
            }
        };
        let output = right
            .schema()
            .fields
            .into_iter()
            .map(|f| f.with_nullable(true))
            .collect::<Vec<_>>();
        Ok((JoinType::Left, output, result))
    }
}
