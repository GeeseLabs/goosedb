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

//! A scope-independent quantified comparison needs one global RHS summary.
use goose_ir::BinaryOp;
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
use goose_ir::count;
use goose_ir::count_star;
use goose_ir::is_null;
use goose_ir::lit;
use goose_ir::max;
use goose_ir::min;
use goose_ir::next_column_id;
use goose_ir::unary;

use crate::rules::subquery::Rewrite;
use crate::rules::subquery::conditional;
use crate::rules::subquery::has_outer;

impl Rewrite {
    pub(crate) fn summarize_quantified(
        &mut self,
        input: &mut LogicalPlan,
        mut probe: Expr,
        right: LogicalPlan,
        op: BinaryOp,
        negated: bool,
        guard: Option<&Expr>,
    ) -> Result<Expr, IrError> {
        let saved_ctes = std::mem::take(&mut self.lifted_ctes);
        let planned = self.plan(right);
        let inner_ctes = std::mem::replace(&mut self.lifted_ctes, saved_ctes);
        let planned = planned?;
        let mut right = if inner_ctes.is_empty() {
            planned
        } else {
            crate::rules::inline_cte::wrap_or_merge_ctes(planned, inner_ctes)
        };
        if let Some(mask) = guard {
            let null = lit(ScalarValue::Null(probe.get_type()));
            probe = conditional(mask.clone(), probe, null);
        }
        let infallible =
            crate::algebra::plan_is_infallible_subquery_mut(&right, &mut self.safe_ctes);
        let needs_gate = !infallible
            && (guard.is_some()
                || (!input.any_expr(&mut has_outer)
                    && !matches!(
                        input,
                        LogicalPlan::TableScan(_)
                            | LogicalPlan::Values { .. }
                            | LogicalPlan::CteRef { .. }
                    )));
        if needs_gate {
            let gate = self.build_domain_gate(input, guard);
            right = self.gate_plan_with_domain(right, gate);
        }
        let probe = self.guard_slot(input, probe)?;
        let value = col_ref(right.schema().field(0));
        let mut aggregates = Vec::new();
        let mut fields = Vec::new();
        let mut state = |expr: Expr, nullable| {
            let field =
                Field::new(self.fresh(), expr.get_type(), nullable).with_id(next_column_id());
            let read = col_ref(&field);
            fields.push(field);
            aggregates.push(expr);
            read
        };
        let rows = state(count_star(), false);
        let known = state(count(value.clone()), false);
        let extreme = match op {
            BinaryOp::Gt | BinaryOp::GtEq | BinaryOp::NotEq => min(value.clone()),
            BinaryOp::Lt | BinaryOp::LtEq => max(value.clone()),
            _ => {
                return Err(IrError::invalid_plan(
                    "Expected an inequality for quantified reduction",
                ));
            }
        };
        let first = binary(probe.clone(), op, state(extreme, true));
        let matched = if op == BinaryOp::NotEq {
            first.or(binary(probe.clone(), op, state(max(value), true)))
        } else {
            first
        };
        let schema = Schema::new(fields);
        let joined = input.schema().merge(&schema);
        let summary = LogicalPlan::Aggregate {
            input: Box::new(right),
            group_exprs: vec![],
            grouping_sets: vec![],
            aggr_exprs: aggregates,
            default_groups: vec![],
            schema,
        };
        *input = LogicalPlan::Join {
            left: Box::new(input.take()),
            right: Box::new(summary),
            kind: goose_ir::JoinKind::Regular(JoinType::Cross),
            condition: None,
            schema: joined,
        };
        let unknown = is_null(probe).or(binary(known, BinaryOp::Lt, rows.clone()));
        let no_match = conditional(
            unknown,
            lit(ScalarValue::Null(DataType::Boolean)),
            lit(false),
        );
        let result = conditional(
            rows.eq(lit(0i64)),
            lit(false),
            conditional(matched, lit(true), no_match),
        );
        Ok(if negated {
            unary(UnaryOp::Not, result)
        } else {
            result
        })
    }
}
