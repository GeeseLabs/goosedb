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

//! Test-only helper for assigning `ColumnId`s and binding `Expr::Column` / `Expr::OuterColumn`
//! references in hand-constructed `LogicalPlan` trees.

use std::collections::HashSet;

use goose_types::ColumnId;
use goose_types::Field;
use goose_types::Schema;
use goose_types::next_column_id;

use crate::Expr;
use crate::JoinType;
use crate::LogicalPlan;
use crate::SortExpr;
use crate::Transformed;
use crate::WindowExpr;
use crate::col_ref;
use crate::transform_expr_up_infallible;

fn ensure_field_id(field: &mut Field) {
    if !field.id.is_bound() {
        field.id = next_column_id();
    }
}

fn ensure_schema_ids(schema: &mut Schema) {
    for field in &mut schema.fields {
        ensure_field_id(field);
    }
}

/// Stamps missing `ColumnId`s onto hand-built `LogicalPlan` schemas and resolves unbound
/// `Expr::Column` / `Expr::OuterColumn` references bottom-up. Already-bound `ColumnId`s are
/// preserved verbatim.
pub fn bind_test_plan(mut plan: LogicalPlan) -> LogicalPlan {
    let mut outer = Vec::new();
    let mut lateral = Vec::new();
    bind_plan_in_place(&mut plan, &mut outer, &mut lateral);
    plan
}

fn bind_expr(expr: Expr, schema: &Schema, outer: &mut Vec<Schema>, lateral: &[Schema]) -> Expr {
    transform_expr_up_infallible(expr, &mut |mut e| {
        match &mut e {
            Expr::Column {
                id,
                qualifier,
                name,
                ..
            } if !id.is_bound() => {
                if let Some(idx) = schema.resolve_column(*id, qualifier.as_deref(), name) {
                    return Transformed::yes(col_ref(schema.field(idx)));
                }
            }
            Expr::OuterColumn {
                id,
                qualifier,
                name,
                data_type,
                nullable,
                depth,
            } if !id.is_bound() => {
                let resolved = if *depth == 1 {
                    lateral
                        .iter()
                        .rev()
                        .find_map(|lat| {
                            lat.resolve_column(*id, qualifier.as_deref(), name)
                                .map(|col_idx| lat.field(col_idx))
                        })
                        .or_else(|| {
                            let outer_schema = outer.last()?;
                            outer_schema
                                .resolve_column(*id, qualifier.as_deref(), name)
                                .map(|col_idx| outer_schema.field(col_idx))
                        })
                } else {
                    depth
                        .checked_sub(1)
                        .and_then(|back| outer.len().checked_sub(1 + back))
                        .and_then(|idx| {
                            let outer_schema = &outer[idx];
                            outer_schema
                                .resolve_column(*id, qualifier.as_deref(), name)
                                .map(|col_idx| outer_schema.field(col_idx))
                        })
                };
                if let Some(field) = resolved {
                    *id = field.column_id();
                    if qualifier.is_none() {
                        *qualifier = field.qualifier.clone();
                    }
                    *name = field.name.clone();
                    *data_type = field.data_type.clone();
                    *nullable = field.nullable;
                    return Transformed::yes(e);
                }
            }
            _ => {
                if let Some(sub) = e.subquery_plan_mut() {
                    outer.push(schema.clone());
                    let mut sub_lateral = Vec::new();
                    bind_plan_in_place(sub, outer, &mut sub_lateral);
                    outer.pop();
                    return Transformed::yes(e);
                }
            }
        }
        Transformed::no(e)
    })
    .data
}

fn bind_exprs(exprs: &mut [Expr], schema: &Schema, outer: &mut Vec<Schema>, lateral: &[Schema]) {
    for expr in exprs {
        let taken = std::mem::replace(expr, crate::lit(false));
        *expr = bind_expr(taken, schema, outer, lateral);
    }
}

fn bind_sorts(
    exprs: &mut [SortExpr],
    schema: &Schema,
    outer: &mut Vec<Schema>,
    lateral: &[Schema],
) {
    for sort in exprs {
        let taken = std::mem::replace(&mut sort.expr, crate::lit(false));
        sort.expr = bind_expr(taken, schema, outer, lateral);
    }
}

fn bind_window(
    window: &mut WindowExpr,
    schema: &Schema,
    outer: &mut Vec<Schema>,
    lateral: &[Schema],
) {
    bind_exprs(&mut window.args, schema, outer, lateral);
    bind_exprs(&mut window.partition_by, schema, outer, lateral);
    bind_sorts(&mut window.order_by, schema, outer, lateral);
    if let Some(filter) = &mut window.filter {
        let taken = std::mem::replace(filter.as_mut(), crate::lit(false));
        **filter = bind_expr(taken, schema, outer, lateral);
    }
}

fn copy_or_stamp_ids(schema: &mut Schema, source_fields: &[Field]) {
    for (i, field) in schema.fields.iter_mut().enumerate() {
        if !field.id.is_bound() {
            if let Some(src) = source_fields.get(i)
                && src.id.is_bound()
            {
                field.id = src.id;
            } else {
                field.id = next_column_id();
            }
        }
    }
}

#[stacksafe::stacksafe]
fn bind_plan_in_place(plan: &mut LogicalPlan, outer: &mut Vec<Schema>, lateral: &mut Vec<Schema>) {
    match plan {
        LogicalPlan::TableScan(spec) => {
            ensure_schema_ids(&mut spec.schema);
            let schema = spec.schema.clone();
            bind_exprs(&mut spec.filters, &schema, outer, lateral);
        }
        LogicalPlan::Values { schema, .. } | LogicalPlan::CteRef { schema, .. } => {
            ensure_schema_ids(schema);
        }
        LogicalPlan::WithCtes { ctes, body } => {
            for cte in ctes {
                bind_plan_in_place(&mut cte.plan, outer, lateral);
            }
            bind_plan_in_place(body, outer, lateral);
        }
        LogicalPlan::Filter { input, predicate } => {
            bind_plan_in_place(input, outer, lateral);
            let in_schema = input.schema();
            let taken = std::mem::replace(predicate, crate::lit(false));
            *predicate = bind_expr(taken, &in_schema, outer, lateral);
        }
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            bind_plan_in_place(input, outer, lateral);
            let in_schema = input.schema();
            bind_exprs(exprs, &in_schema, outer, lateral);
            let mut used: HashSet<ColumnId> =
                schema.fields.iter().filter_map(|f| f.id.bound()).collect();
            for (expr, field) in exprs.iter().zip(&mut schema.fields) {
                if !field.id.is_bound() {
                    if let Expr::Column { id, .. } = expr
                        && id.is_bound()
                        && used.insert(*id)
                    {
                        field.id = *id;
                    } else {
                        let fresh = next_column_id();
                        used.insert(fresh);
                        field.id = fresh;
                    }
                }
            }
            ensure_schema_ids(schema);
        }
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            aggr_exprs,
            schema,
            ..
        } => {
            bind_plan_in_place(input, outer, lateral);
            let in_schema = input.schema();
            bind_exprs(group_exprs, &in_schema, outer, lateral);
            bind_exprs(aggr_exprs, &in_schema, outer, lateral);
            let mut used: HashSet<ColumnId> =
                schema.fields.iter().filter_map(|f| f.id.bound()).collect();
            for (i, field) in schema.fields.iter_mut().enumerate() {
                if !field.id.is_bound() {
                    if i < group_exprs.len()
                        && let Expr::Column { id, .. } = &group_exprs[i]
                        && id.is_bound()
                        && used.insert(*id)
                    {
                        field.id = *id;
                    } else {
                        let fresh = next_column_id();
                        used.insert(fresh);
                        field.id = fresh;
                    }
                }
            }
        }
        LogicalPlan::Join {
            left,
            right,
            kind,
            condition,
            schema,
        } => {
            bind_plan_in_place(left, outer, lateral);
            let ls = left.schema();
            lateral.push(ls.clone());
            bind_plan_in_place(right, outer, lateral);
            lateral.pop();
            let rs = right.schema();
            let combined = ls.merge(&rs);
            match kind {
                crate::JoinKind::Regular(_) => {}
                crate::JoinKind::Asof(asof) => {
                    let lt = std::mem::replace(&mut asof.left_time, crate::lit(false));
                    asof.left_time = bind_expr(lt, &ls, outer, lateral);
                    let rt = std::mem::replace(&mut asof.right_time, crate::lit(false));
                    asof.right_time = bind_expr(rt, &rs, outer, lateral);
                }
                crate::JoinKind::MarkIn(spec) => {
                    let lt = std::mem::replace(&mut spec.left_expr, crate::lit(false));
                    spec.left_expr = bind_expr(lt, &ls, outer, lateral);
                    let rt = std::mem::replace(&mut spec.right_expr, crate::lit(false));
                    spec.right_expr = bind_expr(rt, &rs, outer, lateral);
                }
            }
            if let Some(cond) = condition {
                let taken = std::mem::replace(cond, crate::lit(false));
                *cond = bind_expr(taken, &combined, outer, lateral);
            }
            let source_fields: &[Field] = match kind.schema_join_type() {
                JoinType::LeftSemi
                | JoinType::LeftAnti
                | JoinType::LeftMark
                | JoinType::LeftMarkIn => &ls.fields,
                JoinType::RightSemi => &rs.fields,
                _ => &combined.fields,
            };
            copy_or_stamp_ids(schema, source_fields);
        }
        LogicalPlan::Sort { input, exprs } => {
            bind_plan_in_place(input, outer, lateral);
            let in_schema = input.schema();
            bind_sorts(exprs, &in_schema, outer, lateral);
        }
        LogicalPlan::Limit { input, .. } => {
            bind_plan_in_place(input, outer, lateral);
        }
        LogicalPlan::Window {
            input,
            window_exprs,
            schema,
            ..
        } => {
            bind_plan_in_place(input, outer, lateral);
            let in_schema = input.schema();
            for window in window_exprs {
                bind_window(window, &in_schema, outer, lateral);
            }
            copy_or_stamp_ids(schema, &in_schema.fields);
        }
        LogicalPlan::Unnest {
            outer_on,
            input,
            exprs,
            fields,
            ..
        } => {
            bind_plan_in_place(input, outer, lateral);
            let in_schema = input.schema();
            bind_exprs(exprs, &in_schema, outer, lateral);
            for field in fields.iter_mut() {
                ensure_field_id(field);
            }
            if let Some(pred) = outer_on {
                let out_schema = in_schema.merge(&Schema::new(fields.clone()));
                let taken = std::mem::replace(pred, crate::lit(false));
                *pred = bind_expr(taken, &out_schema, outer, lateral);
            }
        }
        LogicalPlan::Union { inputs, schema } => {
            for input in inputs.iter_mut() {
                bind_plan_in_place(input, outer, lateral);
            }
            let first = inputs.first().map(LogicalPlan::schema);
            copy_or_stamp_ids(schema, first.as_ref().map_or(&[], |s| &s.fields));
        }
    }
}
