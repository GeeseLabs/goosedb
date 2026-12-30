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

//! Evaluate subqueries in ON against candidate pairs before adding unmatched rows.
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_ir::split_conjunction;

use crate::rules::subquery::Rewrite;
use crate::rules::subquery::is_subquery;
use crate::rules::subquery::refers_to_left;
use crate::rules::subquery::restore;
use crate::support::bindings::wrap_filter;

impl Rewrite {
    pub(crate) fn identify_join_rows(&mut self, plan: &mut LogicalPlan) -> Result<Field, IrError> {
        let field = Field::new(self.fresh(), DataType::Int64, false).with_id(next_column_id());
        let mut schema = plan.schema();
        schema.fields.push(field.clone());
        *plan = LogicalPlan::Window {
            input: Box::new(plan.take()),
            window_exprs: vec![WindowExpr {
                func: WindowFunc::RowNumber,
                args: vec![],
                partition_by: vec![],
                order_by: vec![],
                frame: None,
                filter: None,
                ignore_nulls: false,
                data_type: DataType::Int64,
            }],
            partition_limit: None,
            schema,
        };
        self.share_outer(plan);
        Ok(field)
    }

    // Keep (LeftSemi) or reject (LeftAnti) the numbered rows that appear in the joined pairs.
    fn match_joined_rows(
        &mut self,
        side: LogicalPlan,
        pairs: LogicalPlan,
        id: &Field,
        join_type: JoinType,
    ) -> LogicalPlan {
        let alias = Field::new(self.fresh(), DataType::Int64, false).with_id(next_column_id());
        let seen = LogicalPlan::Project {
            input: Box::new(pairs),
            exprs: vec![col_ref(id)],
            schema: Schema::new(vec![alias.clone()]),
        };
        LogicalPlan::Join {
            schema: side.schema(),
            left: Box::new(side),
            right: Box::new(seen),
            condition: Some(col_ref(id).eq(col_ref(&alias))),
            kind: goose_ir::JoinKind::Regular(join_type),
        }
    }

    pub(crate) fn lift_join_on(&mut self, mut node: LogicalPlan) -> Result<LogicalPlan, IrError> {
        let LogicalPlan::Join {
            left,
            right,
            condition,
            kind: goose_ir::JoinKind::Regular(join_type),
            schema,
        } = &mut node
        else {
            unreachable!()
        };
        let filters_left = matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti);
        let left_id = (filters_left || matches!(join_type, JoinType::Left | JoinType::Full))
            .then(|| self.identify_join_rows(left))
            .transpose()?;
        let right_id = matches!(join_type, JoinType::Right | JoinType::Full)
            .then(|| self.identify_join_rows(right))
            .transpose()?;
        let pair_schema = left.schema().merge(&right.schema());
        let conjuncts: Vec<_> = condition
            .take()
            .into_iter()
            .flat_map(split_conjunction)
            .collect();
        let all_infallible = conjuncts.iter().all(|e| {
            crate::algebra::expr_with_subqueries_infallible(e, &pair_schema, &mut self.safe_ctes)
        });
        let (join_plain, staged) = if all_infallible {
            let (nested, plain): (Vec<_>, Vec<_>) = conjuncts
                .into_iter()
                .partition(|e| e.any_expr(&mut is_subquery));
            (plain, nested)
        } else {
            let mut join_plain = Vec::new();
            let mut staged = Vec::new();
            let mut saw_fallible = false;
            for e in conjuncts {
                let has_sub = e.any_expr(&mut is_subquery);
                let is_infallible = if has_sub {
                    crate::algebra::expr_with_subqueries_infallible(
                        &e,
                        &pair_schema,
                        &mut self.safe_ctes,
                    )
                } else {
                    goose_function::expr_is_infallible(&e, Some(&pair_schema))
                };
                if !has_sub && is_infallible && e.is_deterministic_scalar() && !saw_fallible {
                    join_plain.push(e);
                } else {
                    saw_fallible |= !is_infallible;
                    staged.push(e);
                }
            }
            (join_plain, staged)
        };
        let mut pairs = LogicalPlan::Join {
            schema: pair_schema,
            left: left.clone(),
            right: right.clone(),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: combine_conjunction(join_plain),
        };
        // The right input of LATERAL is evaluated for each left row before ON
        // decides which candidate pairs satisfy the outer join.
        if refers_to_left(right, left) {
            pairs = self.lateral(pairs)?;
        }
        let mut iter = staged.into_iter();
        while let Some(predicate) = iter.next() {
            let cur_schema = pairs.schema();
            let rest_has_fallible = iter.as_slice().iter().any(|e| {
                !crate::algebra::expr_with_subqueries_infallible(
                    e,
                    &cur_schema,
                    &mut self.safe_ctes,
                )
            });
            if rest_has_fallible && predicate.nullable(&cur_schema) {
                let mut remaining = vec![predicate];
                remaining.extend(iter);
                let guarded = self.guarded_expr(
                    combine_conjunction(remaining).unwrap(),
                    &mut pairs,
                    Some(&lit(true)),
                )?;
                pairs = wrap_filter(pairs, vec![guarded]);
                break;
            }
            let predicate = self.guarded_expr(predicate, &mut pairs, Some(&lit(true)))?;
            pairs = wrap_filter(pairs, vec![predicate]);
        }
        if left_id.is_none() && right_id.is_none() {
            return Ok(restore(pairs, schema.clone()));
        }
        if filters_left && let Some(id) = left_id {
            let kept = self.match_joined_rows(left.take(), pairs, &id, *join_type);
            return Ok(restore(kept, schema.clone()));
        }
        self.share_outer(&mut pairs);
        let mut branches = vec![restore(pairs.clone(), schema.clone())];
        for (side, id) in [(left, left_id), (right, right_id)] {
            let Some(id) = id else { continue };
            let retained = side.schema();
            let unmatched =
                self.match_joined_rows(side.take(), pairs.clone(), &id, JoinType::LeftAnti);
            let exprs = schema
                .fields
                .iter()
                .map(|f| {
                    if retained.index_of_id(f.column_id()).is_some() {
                        col_ref(f)
                    } else {
                        lit(ScalarValue::Null(f.data_type.clone()))
                    }
                })
                .collect();
            branches.push(LogicalPlan::Project {
                input: Box::new(unmatched),
                exprs,
                schema: schema.clone(),
            });
        }
        Ok(LogicalPlan::Union {
            inputs: branches,
            schema: schema.clone(),
        })
    }
}
