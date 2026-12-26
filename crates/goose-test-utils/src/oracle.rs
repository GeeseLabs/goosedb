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

mod aggregate;
mod expr;
pub(crate) mod scalar_ref;
mod window;

use std::cmp::Ordering;
use std::collections::HashMap;

use goose_dataframe::SessionContext;
use goose_ir::AsofJoinType;
use goose_ir::DataType;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;

use self::aggregate::eval_oracle_agg;
use self::expr::eval_expr;
pub use self::expr::eval_oracle_expr;
use self::window::oracle_windows;
use crate::TestUtilError;
use crate::fixtures::batches_to_rows;

thread_local! {
    static ORACLE_CTES: std::cell::RefCell<HashMap<u64, Vec<Vec<ScalarValue>>>> =
        std::cell::RefCell::new(HashMap::new());
}

fn oracle_cte_lookup(id: u64) -> exn::Result<Vec<Vec<ScalarValue>>, TestUtilError> {
    ORACLE_CTES.with(|cell| {
        cell.borrow().get(&id).cloned().ok_or_else(|| {
            exn::Exn::new(TestUtilError::internal(format!(
                "Oracle: missing CTE definition {id}"
            )))
        })
    })
}

/// Simple, obviously-correct row-by-row reference evaluator on raw `LogicalPlan`
/// (bypasses optimizer, physical planner, and vectorized kernels) for differential testing.
#[stacksafe::stacksafe]
pub fn eval_oracle(
    plan: &LogicalPlan,
    ctx: &SessionContext,
) -> exn::Result<Vec<Vec<ScalarValue>>, TestUtilError> {
    match plan {
        LogicalPlan::TableScan(spec) => {
            let ts = ctx.catalog().get(&spec.table_name).ok_or_else(|| {
                TestUtilError::table_not_found(format!(
                    "Oracle: table '{}' not found",
                    spec.table_name
                ))
            })?;
            // The logical scan can address virtual columns beyond the source's visible schema.
            // Keep the scan's column order while leaving predicate evaluation to the oracle.
            let projection = spec
                .projection
                .clone()
                .unwrap_or_else(|| (0..spec.schema.len()).collect());
            let (morsels, _) = ts
                .plan_morsels(goose_vector::ScanPlanRequest::new(
                    Some(&projection),
                    &[],
                    65_536,
                ))
                .map_err(TestUtilError::from_io)?;
            let mut rows = Vec::new();
            for m in &morsels {
                let batches = ts.read_morsel(m, 4096).map_err(TestUtilError::from_io)?;
                rows.extend(batches_to_rows(&batches));
            }
            if let Some(lim) = spec.limit {
                rows.truncate(lim);
            }
            Ok(rows)
        }
        LogicalPlan::Values { rows, .. } => Ok(rows.clone()),
        LogicalPlan::Unnest {
            mode,
            outer_on,
            input,
            exprs,
            fields,
        } => {
            use goose_ir::variant::VariantRef;
            let schema = input.schema();
            let mut out = Vec::new();
            let output_schema = plan.schema();
            let flatten = *mode == goose_ir::UnnestMode::Flatten;
            for row in eval_oracle(input, ctx)? {
                let start = out.len();
                let values = exprs
                    .iter()
                    .map(|expr| eval_expr(Some(ctx), expr, &schema, &row))
                    .collect::<Result<Vec<_>, _>>()?;
                if flatten {
                    if let ScalarValue::Variant(v) = &values[0] {
                        match v.as_ref() {
                            VariantRef::Array(array) => {
                                for (index, elem) in array.iter().enumerate() {
                                    let mut expanded = row.clone();
                                    expanded.push(ScalarValue::Null(DataType::Utf8));
                                    expanded.push(ScalarValue::Int64(index as i64));
                                    expanded.push(ScalarValue::Variant(elem.to_owned()));
                                    if let Some(on) = outer_on
                                        && eval_expr(Some(ctx), on, &output_schema, &expanded)?
                                            != ScalarValue::Boolean(true)
                                    {
                                        continue;
                                    }
                                    out.push(expanded);
                                }
                            }
                            VariantRef::Object(object) => {
                                for (k, elem) in object.iter() {
                                    let mut expanded = row.clone();
                                    expanded.push(ScalarValue::Utf8(k.to_owned()));
                                    expanded.push(ScalarValue::Null(DataType::Int64));
                                    expanded.push(ScalarValue::Variant(elem.to_owned()));
                                    if let Some(on) = outer_on
                                        && eval_expr(Some(ctx), on, &output_schema, &expanded)?
                                            != ScalarValue::Boolean(true)
                                    {
                                        continue;
                                    }
                                    out.push(expanded);
                                }
                            }
                            _ => {}
                        }
                    }
                    if outer_on.is_some() && out.len() == start {
                        let mut expanded = row;
                        expanded.extend(
                            fields
                                .iter()
                                .map(|f| ScalarValue::Null(f.data_type.clone())),
                        );
                        out.push(expanded);
                    }
                    continue;
                }
                let arrays = values
                    .iter()
                    .map(|value| match value {
                        ScalarValue::Variant(v) => match v.as_ref() {
                            VariantRef::Array(array) => Ok(Some(array)),
                            VariantRef::JsonNull => Ok(None),
                            _ => Err(TestUtilError::type_mismatch("UNNEST expects array values")),
                        },
                        ScalarValue::Null(_) => Ok(None),
                        _ => Err(TestUtilError::type_mismatch("UNNEST expects array values")),
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let len = arrays.iter().flatten().map(|a| a.len()).max().unwrap_or(0);
                for index in 0..len {
                    let mut expanded = row.clone();
                    expanded.extend(arrays.iter().map(|array| {
                        array
                            .as_ref()
                            .and_then(|a| a.get(index))
                            .map_or(ScalarValue::Null(DataType::Variant), |v| {
                                ScalarValue::Variant(v.to_owned())
                            })
                    }));
                    if fields.len() > arrays.len() {
                        expanded.push(ScalarValue::Int64((index + 1) as i64));
                    }
                    if let Some(on) = outer_on
                        && eval_expr(Some(ctx), on, &output_schema, &expanded)?
                            != ScalarValue::Boolean(true)
                    {
                        continue;
                    }
                    out.push(expanded);
                }
                if outer_on.is_some() && out.len() == start {
                    let mut expanded = row;
                    expanded.extend(
                        fields
                            .iter()
                            .map(|f| ScalarValue::Null(f.data_type.clone())),
                    );
                    out.push(expanded);
                }
            }
            Ok(out)
        }
        LogicalPlan::Window {
            input,
            window_exprs,
            partition_limit,
            ..
        } => {
            let rows = eval_oracle(input, ctx)?;
            oracle_windows(ctx, rows, &input.schema(), window_exprs, *partition_limit)
        }
        LogicalPlan::WithCtes { ctes, body } => {
            struct Restore(Vec<(u64, Option<Vec<Vec<ScalarValue>>>)>);
            impl Drop for Restore {
                fn drop(&mut self) {
                    ORACLE_CTES.with(|cell| {
                        let mut map = cell.borrow_mut();
                        for (id, prev) in self.0.drain(..).rev() {
                            if let Some(rows) = prev {
                                map.insert(id, rows);
                            } else {
                                map.remove(&id);
                            }
                        }
                    });
                }
            }
            let mut guard = Restore(Vec::with_capacity(ctes.len()));
            for cte in ctes {
                let rows = eval_oracle(&cte.plan, ctx)?;
                let prev = ORACLE_CTES.with(|cell| cell.borrow_mut().insert(cte.id, rows));
                guard.0.push((cte.id, prev));
            }
            eval_oracle(body, ctx)
        }
        LogicalPlan::CteRef { id, .. } => oracle_cte_lookup(*id),
        LogicalPlan::Filter { input, predicate } => {
            let in_schema = input.schema();
            let rows = eval_oracle(input, ctx)?;
            let mut out = Vec::new();
            for r in rows {
                if matches!(
                    eval_expr(Some(ctx), predicate, &in_schema, &r)?,
                    ScalarValue::Boolean(true)
                ) {
                    out.push(r);
                }
            }
            Ok(out)
        }
        LogicalPlan::Project { input, exprs, .. } => {
            let in_schema = input.schema();
            let rows = eval_oracle(input, ctx)?;
            let mut out = Vec::with_capacity(rows.len());
            for r in rows {
                let mut pr = Vec::with_capacity(exprs.len());
                for e in exprs {
                    pr.push(eval_expr(Some(ctx), e, &in_schema, &r)?);
                }
                out.push(pr);
            }
            Ok(out)
        }
        LogicalPlan::Aggregate {
            default_groups,
            input,
            group_exprs,
            grouping_sets,
            aggr_exprs,
            schema,
        } => {
            let in_schema = input.schema();
            let rows = eval_oracle(input, ctx)?;
            if group_exprs.is_empty() && grouping_sets.is_empty() {
                let mut out_row = Vec::with_capacity(aggr_exprs.len());
                for a in aggr_exprs {
                    out_row.push(eval_oracle_agg(ctx, a, &in_schema, &rows)?);
                }
                return Ok(vec![out_row]);
            }
            let mut groups: Vec<(Vec<ScalarValue>, Vec<Vec<ScalarValue>>)> = Vec::new();
            let mut key_to_idx: HashMap<Vec<ScalarValue>, usize> = HashMap::new();
            if grouping_sets.is_empty() {
                for r in rows {
                    let mut gk = Vec::with_capacity(group_exprs.len());
                    for g in group_exprs {
                        gk.push(eval_expr(Some(ctx), g, &in_schema, &r)?);
                    }
                    if let Some(&idx) = key_to_idx.get(&gk) {
                        groups[idx].1.push(r);
                    } else {
                        let idx = groups.len();
                        key_to_idx.insert(gk.clone(), idx);
                        groups.push((gk, vec![r]));
                    }
                }
            } else {
                let nulls: Vec<ScalarValue> = (0..group_exprs.len())
                    .map(|i| ScalarValue::Null(schema.field(i).data_type.clone()))
                    .collect();
                for r in rows {
                    for set in grouping_sets {
                        let mut gk = Vec::with_capacity(group_exprs.len() + 1);
                        for (i, g) in group_exprs.iter().enumerate() {
                            if set.keys.contains(&i) {
                                gk.push(eval_expr(Some(ctx), g, &in_schema, &r)?);
                            } else {
                                gk.push(nulls[i].clone());
                            }
                        }
                        gk.push(ScalarValue::Int64(set.id));
                        if let Some(&idx) = key_to_idx.get(&gk) {
                            groups[idx].1.push(r.clone());
                        } else {
                            let idx = groups.len();
                            key_to_idx.insert(gk.clone(), idx);
                            groups.push((gk, vec![r.clone()]));
                        }
                    }
                }
            }
            for key in default_groups {
                if !key_to_idx.contains_key(key) {
                    groups.push((key.clone(), vec![]));
                }
            }
            let mut out = Vec::with_capacity(groups.len());
            for (gk, grp_rows) in groups {
                let mut out_row = gk;
                for a in aggr_exprs {
                    out_row.push(eval_oracle_agg(ctx, a, &in_schema, &grp_rows)?);
                }
                out.push(out_row);
            }
            Ok(out)
        }
        LogicalPlan::Join {
            left,
            right,
            kind: goose_ir::JoinKind::Asof(asof),
            condition,
            ..
        } => {
            let goose_ir::AsofJoinSpec {
                join_type,
                left_time,
                right_time,
                match_op,
            } = asof.as_ref();
            let ls = left.schema();
            let rs = right.schema();
            let combined_schema = ls.merge(&rs);
            let left = eval_oracle(left, ctx)?;
            let right = eval_oracle(right, ctx)?;
            let mut rows = Vec::new();
            for mut l in left {
                let lt = eval_expr(Some(ctx), left_time, &ls, &l)?;
                let mut best: Option<(&Vec<ScalarValue>, ScalarValue)> = None;
                for r in &right {
                    let rt = eval_expr(Some(ctx), right_time, &rs, r)?;
                    if !lt.sql_partial_cmp(&rt).is_some_and(|o| match_op.matches(o)) {
                        continue;
                    }
                    let equal = match condition {
                        Some(cond) => {
                            let combined = [l.as_slice(), r.as_slice()].concat();
                            matches!(
                                eval_expr(Some(ctx), cond, &combined_schema, &combined)?,
                                ScalarValue::Boolean(true)
                            )
                        }
                        None => true,
                    };
                    let improves = best.as_ref().is_none_or(|(_, bt)| {
                        rt.sql_partial_cmp(bt).is_some_and(|o| {
                            if match_op.is_backward() {
                                o.is_gt()
                            } else {
                                o.is_lt()
                            }
                        })
                    });
                    if equal && improves {
                        best = Some((r, rt));
                    }
                }
                if let Some((matched, _)) = best {
                    l.extend(matched.iter().cloned());
                    rows.push(l);
                } else if *join_type == AsofJoinType::Left {
                    l.extend(
                        rs.fields
                            .iter()
                            .map(|f| ScalarValue::Null(f.data_type.clone())),
                    );
                    rows.push(l);
                }
            }
            Ok(rows)
        }
        LogicalPlan::Join {
            left,
            right,
            kind,
            condition,
            ..
        } => {
            let Some(join_type) = kind.non_asof_join_type() else {
                unreachable!("asof handled above");
            };
            let l_schema = left.schema();
            let r_schema = right.schema();
            let combined_schema = l_schema.merge(&r_schema);
            let l_rows = eval_oracle(left, ctx)?;
            let r_rows = eval_oracle(right, ctx)?;
            let mut out = Vec::new();
            let mut r_matched = vec![false; r_rows.len()];

            if join_type.appends_subquery_value() {
                for left in &l_rows {
                    let mut matches = Vec::new();
                    let mut unknown = false;
                    for right in &r_rows {
                        let combined = [left.as_slice(), right.as_slice()].concat();
                        let domain = condition
                            .as_ref()
                            .map(|f| eval_expr(Some(ctx), f, &combined_schema, &combined))
                            .transpose()?
                            .is_none_or(|v| v == ScalarValue::Boolean(true));
                        if domain {
                            let membership = if let Some(spec) = kind.as_mark_in() {
                                let lv = eval_expr(Some(ctx), &spec.left_expr, &l_schema, left)?;
                                let rv = eval_expr(Some(ctx), &spec.right_expr, &r_schema, right)?;
                                lv.sql_partial_cmp(&rv).map(|o| o.is_eq())
                            } else {
                                Some(true)
                            };
                            unknown |= membership.is_none();
                            if membership == Some(true) {
                                matches.push(right);
                            }
                        }
                    }
                    let result = match join_type {
                        JoinType::Single => match matches.as_slice() {
                            [] => ScalarValue::Null(r_schema.field(0).data_type.clone()),
                            [r] => r[0].clone(),
                            _ => {
                                return Err(TestUtilError::invalid_sql(
                                    "Scalar subquery returned more than one row",
                                )
                                .into());
                            }
                        },
                        JoinType::LeftMarkIn if matches.is_empty() && unknown => {
                            ScalarValue::Null(DataType::Boolean)
                        }
                        _ => ScalarValue::Boolean(!matches.is_empty()),
                    };
                    let mut row = left.clone();
                    row.push(result);
                    out.push(row);
                }
                return Ok(out);
            }
            for lr in &l_rows {
                let mut l_any = false;
                for (ri, rr) in r_rows.iter().enumerate() {
                    let mut comb = lr.clone();
                    comb.extend(rr.iter().cloned());
                    let flt_ok = match condition {
                        Some(f) => matches!(
                            eval_expr(Some(ctx), f, &combined_schema, &comb)?,
                            ScalarValue::Boolean(true)
                        ),
                        None => true,
                    };
                    if !flt_ok {
                        continue;
                    }
                    l_any = true;
                    r_matched[ri] = true;
                    match join_type {
                        JoinType::Full
                        | JoinType::Inner
                        | JoinType::Left
                        | JoinType::Right
                        | JoinType::Cross => {
                            out.push(comb);
                        }
                        JoinType::LeftSemi => {
                            out.push(lr.clone());
                            break;
                        }
                        JoinType::LeftAnti => break,
                        JoinType::RightSemi => {}
                        JoinType::Single | JoinType::LeftMarkIn | JoinType::LeftMark => {
                            unreachable!()
                        }
                    }
                }
                if !l_any {
                    match join_type {
                        JoinType::Full | JoinType::Left => {
                            let mut row = lr.clone();
                            for f in &r_schema.fields {
                                row.push(ScalarValue::Null(f.data_type.clone()));
                            }
                            out.push(row);
                        }
                        JoinType::LeftAnti => out.push(lr.clone()),
                        _ => {}
                    }
                }
            }

            if matches!(join_type, JoinType::Right | JoinType::Full) {
                for (ri, rr) in r_rows.iter().enumerate() {
                    if !r_matched[ri] {
                        let mut row: Vec<ScalarValue> = l_schema
                            .fields
                            .iter()
                            .map(|f| ScalarValue::Null(f.data_type.clone()))
                            .collect();
                        row.extend(rr.iter().cloned());
                        out.push(row);
                    }
                }
            }
            if join_type == JoinType::RightSemi {
                out.extend(
                    r_rows
                        .iter()
                        .zip(&r_matched)
                        .filter(|&(_, &matched)| matched)
                        .map(|(rr, _)| rr.clone()),
                );
            }
            Ok(out)
        }
        LogicalPlan::Sort { input, exprs } => {
            let schema = input.schema();
            let rows = eval_oracle(input, ctx)?;
            sort_oracle_rows(ctx, rows, &schema, exprs)
        }
        LogicalPlan::Limit { input, skip, fetch } => {
            let rows = eval_oracle(input, ctx)?;
            let iter = rows.into_iter().skip(*skip);
            Ok(match fetch {
                Some(f) => iter.take(*f).collect(),
                None => iter.collect(),
            })
        }
        LogicalPlan::Union { inputs, .. } => {
            let mut out = Vec::new();
            for inp in inputs {
                out.extend(eval_oracle(inp, ctx)?);
            }
            Ok(out)
        }
    }
}

fn sort_oracle_rows(
    ctx: &SessionContext,
    mut rows: Vec<Vec<ScalarValue>>,
    schema: &Schema,
    exprs: &[SortExpr],
) -> exn::Result<Vec<Vec<ScalarValue>>, TestUtilError> {
    let mut keyed: Vec<(Vec<ScalarValue>, Vec<ScalarValue>)> = Vec::with_capacity(rows.len());
    for r in rows.drain(..) {
        let mut keys = Vec::with_capacity(exprs.len());
        for s in exprs {
            keys.push(eval_expr(Some(ctx), &s.expr, schema, &r)?);
        }
        keyed.push((keys, r));
    }
    keyed.sort_by(|(ka, _), (kb, _)| compare_order_keys(ka, kb, exprs));
    Ok(keyed.into_iter().map(|(_, r)| r).collect())
}

fn compare_order_keys(ka: &[ScalarValue], kb: &[ScalarValue], exprs: &[SortExpr]) -> Ordering {
    for (i, se) in exprs.iter().enumerate() {
        let ord = match (ka[i].is_null(), kb[i].is_null()) {
            (true, true) => Ordering::Equal,
            (true, false) => {
                if se.nulls_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (false, true) => {
                if se.nulls_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (false, false) => {
                let base = ka[i]
                    .sql_partial_cmp(&kb[i])
                    .unwrap_or_else(|| ka[i].cmp(&kb[i]));
                if se.asc { base } else { base.reverse() }
            }
        };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}
