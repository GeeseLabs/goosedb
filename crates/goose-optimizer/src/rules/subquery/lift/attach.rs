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

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::UnaryOp;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::is_null;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_ir::unary;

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
use crate::rules::subquery::project;
use crate::rules::subquery::split_correlation_predicates_in;
use crate::support::bindings::wrap_filter;

impl Rewrite {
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
        inner: LogicalPlan,
        kind: Kind,
        negative: bool,
        probe: Option<Expr>,
        usage: (bool, Option<&Expr>),
    ) -> Result<(LogicalPlan, Expr), IrError> {
        let (top, guard) = usage;
        let mut inner = self.lift_subquery_ctes(inner, &mut left, guard)?;
        // LIMIT and OFFSET observe row counts only. Drop the select list before
        // lifting any nested scalar subqueries or their cardinality checks.
        if kind == Kind::Exists {
            let mut node = &mut inner;
            while let LogicalPlan::Limit { input, .. } = node {
                node = input;
            }
            if let LogicalPlan::Project { input, .. } = node {
                *node = input.take();
            }
        }
        let original = inner.schema();
        let (inner, deep_keys) = if has_deep_binding(&inner, &left.schema()) {
            self.share_outer(&mut left);
            let source = wrap_filter(left.clone(), guard.cloned().into_iter().collect());
            let binding = DependentJoin::new(source, &inner, self)?;
            let lowered = binding.eliminate(inner, self)?;
            (lowered.plan, Some(lowered.predicates))
        } else {
            (inner, None)
        };
        let inner = self.plan_unshared(inner)?;
        let inner = self.lift_subquery_ctes(inner, &mut left, guard)?;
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
            if has_outer(expression) || (guard.is_some() && !expression.is_infallible()) {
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
        let Pulled {
            mut plan,
            predicates,
            empty,
            valid,
        } = if let Some(predicates) = deep_keys {
            Pulled {
                predicates,
                ..Pulled::plain(inner)
            }
        } else if correlated {
            let outputs = (kind == Kind::Exists).then(Vec::new);
            self.pull_for_outer(&mut left, inner, guard, outputs)?
        } else {
            Pulled::plain(match guard {
                Some(mask) => {
                    let evaluated = self.guard_evaluation(inner, &mut left, mask)?;
                    if kind == Kind::Scalar {
                        self.share_outer(&mut left);
                        let schema = evaluated.schema();
                        LogicalPlan::Join {
                            left: Box::new(evaluated),
                            right: Box::new(wrap_filter(left.clone(), vec![mask.clone()])),
                            kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
                            condition: None,
                            schema,
                        }
                    } else {
                        evaluated
                    }
                }
                None => inner,
            })
        };
        if kind == Kind::Exists && !correlated {
            plan = LogicalPlan::Limit {
                input: Box::new(plan),
                skip: 0,
                fetch: Some(1),
            };
        }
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
        residual.extend(guard.cloned());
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
                    Some(mask) => self.guard_evaluation(input.clone(), &mut base, mask)?,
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
