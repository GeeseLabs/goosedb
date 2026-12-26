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
pub(crate) mod scalar_ref;

use std::cmp::Ordering;
use std::collections::HashMap;

use goose_dataframe::SessionContext;
use goose_function::FuncRegistry;
use goose_ir::AsofJoinType;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::UnaryOp;

use self::aggregate::eval_oracle_agg;
use crate::TestUtilError;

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
                for b in batches {
                    let c = b.compact();
                    for r in 0..c.num_rows {
                        rows.push(c.get_row(r));
                    }
                }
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

// Every finite binary64 has at most 309 integer and 1074 fractional decimal
// digits. Fixed precision therefore gives its exact expansion, including subnormals.
fn mixed_range_cmp(
    candidate: &ScalarValue,
    current: &ScalarValue,
    offset: &ScalarValue,
    subtract: bool,
) -> Ordering {
    const SCALE: usize = 1074;
    let mut digits = [0i8; SCALE + 309];
    for (value, sign) in [
        (candidate, 1),
        (current, -1),
        (offset, if subtract { 1 } else { -1 }),
    ] {
        let (text, start) = if let Some((n, scale)) = goose_ir::decimal::coefficient(value) {
            (n.to_string(), SCALE - scale as usize)
        } else {
            let f = match value {
                ScalarValue::Float32(x) => f64::from(*x),
                ScalarValue::Float64(x) => *x,
                _ => unreachable!("numeric RANGE operand"),
            };
            if !f.is_finite() {
                // Offsets are finite, so the boundary keeps the current key's order.
                return candidate.cmp(current);
            }
            (format!("{f:.1074}"), 0)
        };
        let sign = if text.starts_with('-') { -sign } else { sign };
        for (slot, digit) in digits[start..]
            .iter_mut()
            .zip(text.bytes().rev().filter(u8::is_ascii_digit))
        {
            *slot += sign * (digit - b'0') as i8;
        }
    }
    // Each of the three remaining fractional tails has magnitude below one.
    let mut prefix = 0;
    for digit in digits.into_iter().rev() {
        prefix = 10 * prefix + digit;
        if prefix.abs() >= 3 {
            break;
        }
    }
    prefix.cmp(&0)
}

// Independent row-by-row comparison with an inclusive numeric boundary.
fn range_cmp(
    candidate: &ScalarValue,
    current: &ScalarValue,
    bound: goose_ir::FrameBound<goose_ir::RangeOffset>,
    asc: bool,
) -> Ordering {
    use goose_ir::FrameBound as B;
    use goose_ir::decimal;
    let reverse = |cmp: Ordering| if asc { cmp } else { cmp.reverse() };
    let (offset, is_preceding) = match bound {
        B::UnboundedPreceding => return Ordering::Greater,
        B::UnboundedFollowing => return Ordering::Less,
        B::CurrentRow => return reverse(candidate.cmp(current)),
        B::Preceding(offset) => (offset, true),
        B::Following(offset) => (offset, false),
    };
    let subtract = is_preceding == asc;
    if let goose_ir::RangeOffset::Interval { months, micros } = offset {
        let to_micros = |v: &ScalarValue| match v {
            ScalarValue::Date32(d) => {
                i128::from(*d) * i128::from(goose_function::temporal::MICROS_PER_DAY)
            }
            ScalarValue::TimestampMicros(t) => i128::from(*t),
            _ => unreachable!("temporal ORDER BY key"),
        };
        let cur = to_micros(current);
        let cand = to_micros(candidate);
        let shifted = if months != 0 {
            let signed = if subtract { -months } else { months };
            match goose_function::temporal::date_add(
                goose_ir::types::TemporalUnit::Month,
                signed,
                cur,
            ) {
                Ok(v) => v,
                Err(_) => {
                    return reverse(if subtract {
                        Ordering::Greater
                    } else {
                        Ordering::Less
                    });
                }
            }
        } else {
            cur
        };
        let target = if subtract {
            shifted - i128::from(micros)
        } else {
            shifted + i128::from(micros)
        };
        return reverse(cand.cmp(&target));
    }
    let offset = offset.scalar();
    if let (Some((a, s)), Some((b, _))) = (
        decimal::coefficient(candidate),
        decimal::coefficient(current),
    ) {
        let Some((n, t)) = decimal::coefficient(&offset) else {
            return reverse(mixed_range_cmp(candidate, current, &offset, subtract));
        };
        let delta = if subtract { -n } else { n };
        if let Some(diff) = a.checked_sub(b) {
            return reverse(decimal::compare(diff, s, delta, t));
        }
        // Opposite 38-digit extremes can exceed the signed coefficient range.
        if s <= t || (a < b) != subtract {
            return reverse(a.cmp(&b));
        }
        let cmp = a
            .abs_diff(b)
            .cmp(&(n as u128).saturating_mul(10u128.pow((s - t) as u32)));
        return reverse(if subtract { cmp.reverse() } else { cmp });
    }
    let float = |v: &ScalarValue| match v.cast_to(&DataType::Float64).unwrap() {
        ScalarValue::Float64(x) => x,
        _ => unreachable!(),
    };
    let ScalarValue::Float64(n) = offset else {
        return reverse(mixed_range_cmp(candidate, current, &offset, subtract));
    };
    let target = float(current) + if subtract { -n } else { n };
    reverse(
        candidate
            .sql_partial_cmp(&ScalarValue::Float64(target))
            .unwrap(),
    )
}

fn oracle_windows(
    ctx: &SessionContext,
    rows: Vec<Vec<ScalarValue>>,
    schema: &Schema,
    windows: &[goose_ir::WindowExpr],
    limit: Option<usize>,
) -> exn::Result<Vec<Vec<ScalarValue>>, TestUtilError> {
    use goose_ir::FrameBound as B;
    use goose_ir::WindowFrame;
    use goose_ir::WindowFunc;
    let mut output = rows.clone();
    let mut keep = vec![true; rows.len()];
    let prefix = goose_ir::WindowExpr::prefix_function(windows);
    for w in windows {
        let mut groups: HashMap<Vec<ScalarValue>, Vec<(Vec<ScalarValue>, usize)>> = HashMap::new();
        for (i, row) in rows.iter().enumerate() {
            let eval = |e: &Expr| eval_expr(Some(ctx), e, schema, row);
            let partition = w
                .partition_by
                .iter()
                .map(eval)
                .collect::<Result<Vec<_>, _>>()?;
            let order = w
                .order_by
                .iter()
                .map(|s| eval(&s.expr))
                .collect::<Result<Vec<_>, _>>()?;
            groups.entry(partition).or_default().push((order, i));
        }
        for sorted in groups.values_mut() {
            sorted.sort_by(|a, b| compare_order_keys(&a.0, &b.0, &w.order_by));
            let total = sorted.len();
            let mut rank = 1;
            let mut dense = 1;
            for (i, (key, id)) in sorted.iter().enumerate() {
                if i > 0
                    && compare_order_keys(&sorted[i - 1].0, key, &w.order_by) != Ordering::Equal
                {
                    rank = i + 1;
                    dense += 1;
                }
                let value = if w.func == WindowFunc::Ntile {
                    match eval_expr(Some(ctx), &w.args[0], schema, &rows[*id])? {
                        ScalarValue::Null(_) => ScalarValue::Null(DataType::Int64),
                        v => {
                            let Some(n) = v.as_integer().filter(|&n| n > 0) else {
                                exn::bail!(TestUtilError::invalid_sql(
                                    "NTILE bucket count must be positive"
                                ));
                            };
                            let buckets = n as u128;
                            let total_u = total as u128;
                            let idx = i as u128;
                            let base = total_u / buckets;
                            let rem = total_u % buckets;
                            let split = rem * (base + 1);
                            let bucket = if idx < split {
                                idx / (base + 1) + 1
                            } else {
                                rem + (idx - split) / base + 1
                            };
                            ScalarValue::Int64(bucket as i64)
                        }
                    }
                } else if w.func.is_distribution() {
                    let mut peer_end = i + 1;
                    while peer_end < total
                        && compare_order_keys(&sorted[peer_end].0, key, &w.order_by)
                            == Ordering::Equal
                    {
                        peer_end += 1;
                    }
                    let val = match w.func {
                        WindowFunc::PercentRank => {
                            if total <= 1 {
                                0.0
                            } else {
                                ((rank - 1) as f64) / ((total - 1) as f64)
                            }
                        }
                        WindowFunc::CumeDist => (peer_end as f64) / (total as f64),
                        _ => unreachable!(),
                    };
                    ScalarValue::Float64(val)
                } else if w.func.is_offset() {
                    let offset = w
                        .args
                        .get(1)
                        .map(|arg| eval_expr(Some(ctx), arg, schema, &rows[*id]))
                        .transpose()?
                        .unwrap_or(ScalarValue::Int64(1));
                    match offset {
                        ScalarValue::Int64(n) if n >= 0 => {
                            let step = n as usize;
                            let found = if !w.ignore_nulls {
                                let out = if w.func == WindowFunc::Lag {
                                    i.checked_sub(step)
                                } else {
                                    i.checked_add(step)
                                };
                                match out.and_then(|pos| sorted.get(pos)) {
                                    Some((_, source)) => Some(eval_expr(
                                        Some(ctx),
                                        &w.args[0],
                                        schema,
                                        &rows[*source],
                                    )?),
                                    None => None,
                                }
                            } else if step == 0 {
                                Some(eval_expr(Some(ctx), &w.args[0], schema, &rows[*id])?)
                            } else if w.func == WindowFunc::Lag {
                                let mut remaining = step;
                                let mut found_val = None;
                                for pos in (0..i).rev() {
                                    let cand = eval_expr(
                                        Some(ctx),
                                        &w.args[0],
                                        schema,
                                        &rows[sorted[pos].1],
                                    )?;
                                    if !cand.is_null() {
                                        remaining -= 1;
                                        if remaining == 0 {
                                            found_val = Some(cand);
                                            break;
                                        }
                                    }
                                }
                                found_val
                            } else {
                                let mut remaining = step;
                                let mut found_val = None;
                                for pos in (i + 1)..sorted.len() {
                                    let cand = eval_expr(
                                        Some(ctx),
                                        &w.args[0],
                                        schema,
                                        &rows[sorted[pos].1],
                                    )?;
                                    if !cand.is_null() {
                                        remaining -= 1;
                                        if remaining == 0 {
                                            found_val = Some(cand);
                                            break;
                                        }
                                    }
                                }
                                found_val
                            };
                            if let Some(val) = found {
                                val
                            } else if let Some(default) = w.args.get(2) {
                                eval_expr(Some(ctx), default, schema, &rows[*id])?
                            } else {
                                ScalarValue::Null(w.get_type())
                            }
                        }
                        ScalarValue::Null(_) => ScalarValue::Null(w.get_type()),
                        _ => exn::bail!(TestUtilError::invalid_sql(
                            "Window offset must be non-negative"
                        )),
                    }
                } else if !w.func.is_rank() {
                    let mut frame_rows = Vec::new();
                    // For RANGE, compare each candidate to the current row in sort order.
                    // For ROWS, test signed distances directly, including off-partition bounds.
                    let delta = |b: B<u64>| match b {
                        B::CurrentRow => 0,
                        B::Preceding(n) => -i128::from(n),
                        B::Following(n) => i128::from(n),
                        B::UnboundedPreceding => i128::MIN,
                        B::UnboundedFollowing => i128::MAX,
                    };
                    for (j, (key_j, id_j)) in sorted.iter().enumerate() {
                        let included = match w.frame {
                            Some(WindowFrame::Range { start, end })
                                if start.offset().is_some() || end.offset().is_some() =>
                            {
                                let (v, k) = (&key_j[0], &key[0]);
                                if v.is_null() || k.is_null() {
                                    v.is_null() && k.is_null()
                                } else {
                                    let cmp = |b| range_cmp(v, k, b, w.order_by[0].asc);
                                    cmp(start).is_ge() && cmp(end).is_le()
                                }
                            }
                            Some(WindowFrame::Rows { start, end }) => {
                                (delta(start)..=delta(end)).contains(&(j as i128 - i as i128))
                            }
                            Some(WindowFrame::Range { start, end }) => {
                                let ord = compare_order_keys(key_j, key, &w.order_by);
                                (start == B::UnboundedPreceding || ord.is_ge())
                                    && (end == B::UnboundedFollowing || ord.is_le())
                            }
                            None => compare_order_keys(key_j, key, &w.order_by).is_le(),
                        };
                        if included {
                            frame_rows.push(rows[*id_j].clone());
                        }
                    }
                    if let Some(func) = w.func.aggregate() {
                        eval_oracle_agg(
                            ctx,
                            &Expr::Aggregate {
                                func,
                                args: w.args.clone(),
                                order_by: Vec::new(),
                                distinct: false,
                                ignore_nulls: false,
                                limit: None,
                                filter: w.filter.clone(),
                                data_type: w.get_type(),
                            },
                            schema,
                            &frame_rows,
                        )?
                    } else {
                        let mut values = Vec::with_capacity(frame_rows.len());
                        for row in &frame_rows {
                            let v = eval_expr(Some(ctx), &w.args[0], schema, row)?;
                            if !w.ignore_nulls || !v.is_null() {
                                values.push(v);
                            }
                        }
                        match w.func {
                            WindowFunc::FirstValue => values
                                .into_iter()
                                .next()
                                .unwrap_or_else(|| ScalarValue::Null(w.get_type())),
                            WindowFunc::LastValue => values
                                .into_iter()
                                .next_back()
                                .unwrap_or_else(|| ScalarValue::Null(w.get_type())),
                            WindowFunc::NthValue => {
                                match eval_expr(Some(ctx), &w.args[1], schema, &rows[*id])? {
                                    ScalarValue::Null(_) => ScalarValue::Null(w.get_type()),
                                    v => {
                                        let Some(n) = v.as_integer().filter(|&n| n > 0) else {
                                            exn::bail!(TestUtilError::invalid_sql(
                                                "NTH_VALUE index must be positive"
                                            ));
                                        };
                                        usize::try_from(n - 1)
                                            .ok()
                                            .and_then(|idx| values.into_iter().nth(idx))
                                            .unwrap_or_else(|| ScalarValue::Null(w.get_type()))
                                    }
                                }
                            }
                            _ => unreachable!(),
                        }
                    }
                } else {
                    let number = match w.func {
                        WindowFunc::RowNumber => i + 1,
                        WindowFunc::Rank => rank,
                        WindowFunc::DenseRank => dense,
                        _ => unreachable!(),
                    };
                    let boundary = match prefix {
                        Some(WindowFunc::DenseRank) => dense,
                        Some(WindowFunc::Rank) => rank,
                        _ => i + 1,
                    };
                    if limit.is_some_and(|k| boundary > k) {
                        keep[*id] = false;
                    }
                    ScalarValue::Int64(number as i64)
                };
                output[*id].push(value);
            }
        }
    }
    Ok(output
        .into_iter()
        .zip(keep)
        .filter_map(|(r, keep)| keep.then_some(r))
        .collect())
}

fn bind_oracle_outer(
    plan: &LogicalPlan,
    schema: &Schema,
    row: &[ScalarValue],
    depth: usize,
) -> exn::Result<LogicalPlan, TestUtilError> {
    use goose_ir::IrError;
    use goose_ir::Transformed;
    use goose_ir::transform_expr_up;
    use goose_ir::transform_plan_exprs;
    use goose_ir::transform_plan_up;
    Ok(transform_plan_up(plan.clone(), &mut |p| {
        transform_plan_exprs(p, &mut |e| {
            transform_expr_up(e, &mut |mut node| {
                let mut changed = false;
                match &mut node {
                    Expr::OuterColumn {
                        id,
                        qualifier,
                        name,
                        depth: d,
                        ..
                    } if *d == depth => {
                        let idx = schema
                            .resolve_column(*id, qualifier.as_deref(), name)
                            .ok_or_else(|| IrError::ColumnNotFound(name.clone()))?;
                        node = Expr::Literal(row[idx].clone());
                        changed = true;
                    }
                    Expr::ScalarSubquery(p) => {
                        **p = bind_oracle_outer(p, schema, row, depth + 1)
                            .map_err(|err| IrError::InvalidPlan(err.message.clone()))?;
                        changed = true;
                    }
                    Expr::Exists { subquery, .. } | Expr::InSubquery { subquery, .. } => {
                        **subquery = bind_oracle_outer(subquery, schema, row, depth + 1)
                            .map_err(|err| IrError::InvalidPlan(err.message.clone()))?;
                        changed = true;
                    }
                    _ => {}
                }
                Ok(if changed {
                    Transformed::yes(node)
                } else {
                    Transformed::no(node)
                })
            })
        })
    })
    .map_err(TestUtilError::from_ir)?
    .data)
}

pub fn eval_oracle_expr(
    expr: &Expr,
    schema: &Schema,
    row: &[ScalarValue],
) -> exn::Result<ScalarValue, TestUtilError> {
    eval_expr(None, expr, schema, row)
}

fn scalar_boolean(value: &ScalarValue) -> exn::Result<Option<bool>, TestUtilError> {
    match value {
        ScalarValue::Boolean(value) => Ok(Some(*value)),
        ScalarValue::Null(_) => Ok(None),
        _ => exn::bail!(TestUtilError::type_mismatch("Expected Boolean")),
    }
}

fn scalar_unary(op: UnaryOp, value: ScalarValue) -> exn::Result<ScalarValue, TestUtilError> {
    let data_type = value.data_type();
    if value.is_null() {
        return Ok(ScalarValue::Null(if op == UnaryOp::Not {
            DataType::Boolean
        } else {
            data_type
        }));
    }
    match (op, value) {
        (UnaryOp::Not, ScalarValue::Boolean(value)) => Ok(ScalarValue::Boolean(!value)),
        (UnaryOp::Neg, ScalarValue::Float32(value)) => Ok(ScalarValue::Float32(-value)),
        (UnaryOp::Neg, ScalarValue::Float64(value)) => Ok(ScalarValue::Float64(-value)),
        (UnaryOp::Neg, ScalarValue::Decimal128(value, p, s)) => {
            let negated = value
                .checked_neg()
                .ok_or_else(|| TestUtilError::overflow("Decimal negation overflow"))?;
            goose_ir::decimal::checked(negated, p, s).map_err(TestUtilError::from_ir)
        }
        (UnaryOp::Neg, value) if data_type.is_signed_integer() => {
            ScalarValue::from_integer(-value.as_integer().unwrap(), &data_type)
                .map_err(TestUtilError::from_ir)
        }
        (UnaryOp::BitNot, value) if data_type.is_integer() => {
            let bits = data_type.integer_bits().unwrap();
            let value = !value.as_integer().unwrap();
            let value = if data_type.is_unsigned_integer() {
                value & ((1i128 << bits) - 1)
            } else {
                value
            };
            ScalarValue::from_integer(value, &data_type).map_err(TestUtilError::from_ir)
        }
        (_, value) => exn::bail!(TestUtilError::type_mismatch(format!(
            "Unsupported unary operand {value} for {op}"
        ))),
    }
}

fn scalar_integer_binary(
    op: BinaryOp,
    a: i128,
    b: i128,
    data_type: &DataType,
) -> exn::Result<ScalarValue, TestUtilError> {
    use BinaryOp::*;
    let bits = data_type.integer_bits().unwrap();
    let signed = data_type.is_signed_integer();
    let overflow = || TestUtilError::overflow("Integer arithmetic overflow");
    let result = match op {
        Add => a + b,
        Sub => a - b,
        Mul => a.checked_mul(b).ok_or_else(overflow)?,
        IntDiv | Mod => {
            if b == 0 {
                exn::bail!(TestUtilError::division_by_zero(if op == IntDiv {
                    "Division by zero"
                } else {
                    "Modulo by zero"
                }));
            }
            if op == IntDiv && signed && a == -(1i128 << (bits - 1)) && b == -1 {
                exn::bail!(overflow());
            }
            if op == IntDiv { a / b } else { a % b }
        }
        BitAnd => a & b,
        BitOr => a | b,
        BitXor => a ^ b,
        ShiftLeft | ShiftRight => {
            let shift = u32::try_from(b)
                .ok()
                .filter(|&n| n < bits)
                .ok_or_else(overflow)?;
            if op == ShiftRight {
                a >> shift
            } else {
                let modulus = 1i128 << bits;
                let shifted = (a << shift) & (modulus - 1);
                if signed && shifted >= modulus / 2 {
                    shifted - modulus
                } else {
                    shifted
                }
            }
        }
        _ => unreachable!("integer arithmetic or bitwise operation"),
    };
    ScalarValue::from_integer(result, data_type).map_err(TestUtilError::from_ir)
}

fn scalar_binary(
    op: BinaryOp,
    left: &ScalarValue,
    right: &ScalarValue,
    data_type: &DataType,
) -> exn::Result<ScalarValue, TestUtilError> {
    use BinaryOp::*;
    if op.is_logical() {
        let lhs = scalar_boolean(left)?;
        let rhs = scalar_boolean(right)?;
        let result = match (op, lhs, rhs) {
            (And, Some(false), _) | (And, _, Some(false)) => Some(false),
            (Or, Some(true), _) | (Or, _, Some(true)) => Some(true),
            (_, Some(a), Some(_)) => Some(a),
            _ => None,
        };
        return Ok(result.map_or(ScalarValue::Null(DataType::Boolean), ScalarValue::Boolean));
    }
    if op.is_distinct_comparison() {
        let equal = if left.is_null() || right.is_null() {
            left.is_null() && right.is_null()
        } else {
            left.sql_partial_cmp(right)
                .ok_or_else(|| TestUtilError::type_mismatch("Incomparable DISTINCT operands"))?
                .is_eq()
        };
        return Ok(ScalarValue::Boolean(equal == (op == IsNotDistinctFrom)));
    }
    if op.is_comparison() {
        if left.is_null() || right.is_null() {
            return Ok(ScalarValue::Null(DataType::Boolean));
        }
        let Some(ord) = left.sql_partial_cmp(right) else {
            exn::bail!(TestUtilError::type_mismatch(format!(
                "Cannot compare {left} and {right}"
            )));
        };
        return Ok(ScalarValue::Boolean(match op {
            Eq => ord.is_eq(),
            NotEq => ord.is_ne(),
            Lt => ord.is_lt(),
            LtEq => ord.is_le(),
            Gt => ord.is_gt(),
            GtEq => ord.is_ge(),
            _ => unreachable!("comparison operation"),
        }));
    }

    let dt = if *data_type == DataType::Null {
        goose_ir::decimal::arithmetic_type(&left.data_type(), op, &right.data_type())
            .ok_or_else(|| TestUtilError::type_mismatch("Incompatible arithmetic operands"))?
    } else {
        data_type.clone()
    };
    if left.is_null() || right.is_null() {
        return Ok(ScalarValue::Null(dt));
    }
    if op == Div
        && goose_ir::decimal::coefficient(left).is_some()
        && goose_ir::decimal::coefficient(right).is_some_and(|(c, _)| c == 0)
    {
        exn::bail!(TestUtilError::division_by_zero("Division by zero"));
    }
    if let DataType::Decimal(p, s) = dt {
        let coefficient = |value: &ScalarValue| {
            goose_ir::decimal::coefficient(value)
                .ok_or_else(|| TestUtilError::type_mismatch("Expected fixed-point operand"))
        };
        let result =
            goose_ir::decimal::fixed_arithmetic(coefficient(left)?, op, coefficient(right)?, p, s)
                .map_err(TestUtilError::from_ir)?;
        return Ok(ScalarValue::Decimal128(result, p, s));
    }

    let a = left.cast_to(&dt).map_err(TestUtilError::from_ir)?;
    let b = right.cast_to(&dt).map_err(TestUtilError::from_ir)?;
    if dt.is_integer() {
        return scalar_integer_binary(op, a.as_integer().unwrap(), b.as_integer().unwrap(), &dt);
    }
    macro_rules! float_arithmetic {
        ($a:expr, $b:expr) => {
            match op {
                Add => $a + $b,
                Sub => $a - $b,
                Mul => $a * $b,
                Div => $a / $b,
                Mod => $a % $b,
                _ => exn::bail!(TestUtilError::type_mismatch("Expected float arithmetic")),
            }
        };
    }
    match (a, b) {
        (ScalarValue::Float32(a), ScalarValue::Float32(b)) => {
            Ok(ScalarValue::Float32(float_arithmetic!(a, b)))
        }
        (ScalarValue::Float64(a), ScalarValue::Float64(b)) => {
            Ok(ScalarValue::Float64(float_arithmetic!(a, b)))
        }
        _ => exn::bail!(TestUtilError::type_mismatch("Expected numeric operands")),
    }
}

fn scalar_round(
    values: &[ScalarValue],
    target: &DataType,
) -> exn::Result<ScalarValue, TestUtilError> {
    if values.iter().any(ScalarValue::is_null) {
        return Ok(ScalarValue::Null(target.clone()));
    }
    let digits = match values.get(1) {
        Some(ScalarValue::Int64(value)) => *value,
        None => 0,
        _ => exn::bail!(TestUtilError::type_mismatch("ROUND digits must be BIGINT")),
    };
    let source = &values[0];
    if let Some((value, scale)) = goose_ir::decimal::coefficient(source) {
        let places = i64::from(scale).saturating_sub(digits);
        if places <= 0 {
            return source.cast_to(target).map_err(TestUtilError::from_ir);
        }
        let (rounded, units) = if places > 38 {
            (0, 0)
        } else {
            let step = 10i128.pow(places as u32);
            let q = value / step;
            let increment = (value % step).unsigned_abs() * 2 >= step as u128;
            (q + i128::from(increment) * value.signum(), digits)
        };
        let out_scale = match target {
            DataType::Decimal(_, scale) => *scale,
            _ => 0,
        };
        let coefficient = if rounded == 0 {
            0
        } else if units < 0 {
            let multiplier = 10i128
                .checked_pow((i64::from(out_scale) - units) as u32)
                .ok_or_else(|| TestUtilError::overflow("ROUND overflow"))?;
            rounded
                .checked_mul(multiplier)
                .ok_or_else(|| TestUtilError::overflow("ROUND overflow"))?
        } else {
            goose_ir::decimal::rescale(rounded, units as i8, out_scale)
                .map_err(TestUtilError::from_ir)?
        };
        return if let DataType::Decimal(p, s) = target {
            goose_ir::decimal::checked(coefficient, *p, *s).map_err(TestUtilError::from_ir)
        } else {
            ScalarValue::from_integer(coefficient, target).map_err(TestUtilError::from_ir)
        };
    }
    let ScalarValue::Float64(value) = source
        .cast_to(&DataType::Float64)
        .map_err(TestUtilError::from_ir)?
    else {
        unreachable!("numeric ROUND input");
    };
    let magnitude = value.abs();
    // NaN and infinities round to themselves at every precision.
    let result = if digits > 308 || !value.is_finite() {
        magnitude
    } else if digits < -308 {
        0.0
    } else {
        let factor = 10f64.powi(digits.unsigned_abs() as i32);
        let scaled = if digits >= 0 {
            magnitude * factor
        } else {
            magnitude / factor
        };
        if !scaled.is_finite() {
            magnitude
        } else {
            let floor = scaled.floor();
            let half = floor + 0.5;
            let up = if scaled != half {
                scaled > half
            } else if digits >= 0 {
                magnitude.mul_add(factor, -half) >= 0.0
            } else {
                (-half).mul_add(factor, magnitude) >= 0.0
            };
            let rounded = floor + f64::from(u8::from(up));
            if digits >= 0 {
                rounded / factor
            } else {
                rounded * factor
            }
        }
    };
    ScalarValue::Float64(result.copysign(value))
        .cast_to(target)
        .map_err(TestUtilError::from_ir)
}

pub(crate) fn scalar_kernel_function(
    func: ScalarFunc,
    values: &[ScalarValue],
    target: &DataType,
) -> exn::Result<Option<ScalarValue>, TestUtilError> {
    use ScalarFunc::*;
    if func == Round {
        return scalar_round(values, target).map(Some);
    }
    if !matches!(
        func,
        Upper | Lower | Length | OctetLength | StartsWith | EndsWith | Contains
    ) {
        return scalar_ref::reference_scalar(func, values, target);
    }
    if values.iter().any(ScalarValue::is_null) {
        return Ok(Some(ScalarValue::Null(target.clone())));
    }
    let result = match (func, values) {
        (Upper, [ScalarValue::Utf8(value)]) => ScalarValue::Utf8(value.to_uppercase()),
        (Lower, [ScalarValue::Utf8(value)]) => ScalarValue::Utf8(value.to_lowercase()),
        (Length, [ScalarValue::Utf8(value)]) => ScalarValue::Int32(value.chars().count() as i32),
        (OctetLength, [ScalarValue::Utf8(value)]) => ScalarValue::Int32(value.len() as i32),
        (Length | OctetLength, [ScalarValue::Binary(value)]) => {
            ScalarValue::Int32(value.len() as i32)
        }
        (StartsWith, [ScalarValue::Utf8(value), ScalarValue::Utf8(needle)]) => {
            ScalarValue::Boolean(value.starts_with(needle))
        }
        (EndsWith, [ScalarValue::Utf8(value), ScalarValue::Utf8(needle)]) => {
            ScalarValue::Boolean(value.ends_with(needle))
        }
        (Contains, [ScalarValue::Utf8(value), ScalarValue::Utf8(needle)]) => {
            ScalarValue::Boolean(value.contains(needle))
        }
        _ => exn::bail!(TestUtilError::type_mismatch(format!(
            "Invalid arguments for {func}"
        ))),
    };
    Ok(Some(result))
}

#[stacksafe::stacksafe]
fn eval_expr(
    ctx: Option<&SessionContext>,
    expr: &Expr,
    schema: &Schema,
    row: &[ScalarValue],
) -> exn::Result<ScalarValue, TestUtilError> {
    match expr {
        Expr::Exists { subquery, negated } => {
            let plan = bind_oracle_outer(subquery, schema, row, 1)?;
            let rows = eval_oracle(
                &plan,
                ctx.ok_or_else(|| {
                    TestUtilError::invalid_sql("Subquery requires an oracle session")
                })?,
            )?;
            Ok(ScalarValue::Boolean(*negated == rows.is_empty()))
        }
        Expr::ScalarSubquery(subquery) => {
            let plan = bind_oracle_outer(subquery, schema, row, 1)?;
            let rows = eval_oracle(
                &plan,
                ctx.ok_or_else(|| {
                    TestUtilError::invalid_sql("Subquery requires an oracle session")
                })?,
            )?;
            match rows.as_slice() {
                [] => Ok(ScalarValue::Null(
                    subquery.schema().field(0).data_type.clone(),
                )),
                [one] => Ok(one[0].clone()),
                _ => Err(
                    TestUtilError::invalid_sql("Scalar subquery returned more than one row").into(),
                ),
            }
        }
        Expr::InSubquery {
            comparison,
            expr,
            subquery,
            negated,
        } => {
            let probe = eval_expr(ctx, expr, schema, row)?;
            let plan = bind_oracle_outer(subquery, schema, row, 1)?;
            let mut unknown = false;
            for item in eval_oracle(
                &plan,
                ctx.ok_or_else(|| {
                    TestUtilError::invalid_sql("Subquery requires an oracle session")
                })?,
            )? {
                let result = scalar_binary(*comparison, &probe, &item[0], &DataType::Boolean)?;
                unknown |= result.is_null();
                if result == ScalarValue::Boolean(true) {
                    return Ok(ScalarValue::Boolean(!negated));
                }
            }
            Ok(if unknown {
                ScalarValue::Null(DataType::Boolean)
            } else {
                ScalarValue::Boolean(*negated)
            })
        }
        Expr::Column {
            id,
            qualifier,
            name,
            ..
        } => {
            let idx = schema
                .resolve_column(*id, qualifier.as_deref(), name)
                .ok_or_else(|| {
                    TestUtilError::invalid_sql(format!(
                        "Oracle: column '{name}' not found in {schema}"
                    ))
                })?;
            Ok(row[idx].clone())
        }
        Expr::Literal(sv) => Ok(sv.clone()),
        // Integer, float-to-integer and text-to-number casts use the reference rules; all other
        // casts use `ScalarValue::cast_to`, which the engine shares.
        Expr::Cast { expr, data_type } => {
            scalar_ref::cast(&eval_expr(ctx, expr, schema, row)?, data_type)
        }
        Expr::TryCast { expr, data_type } => Ok(scalar_ref::cast(
            &eval_expr(ctx, expr, schema, row)?,
            data_type,
        )
        .unwrap_or_else(|_| ScalarValue::Null(data_type.clone()))),
        Expr::Try(inner) => {
            let data_type = inner.data_type(schema).map_err(TestUtilError::from_ir)?;
            match eval_expr(ctx, inner, schema, row) {
                Err(error) if error.code.is_try_recoverable() => Ok(ScalarValue::Null(data_type)),
                result => result,
            }
        }
        Expr::IsNull(e) => Ok(ScalarValue::Boolean(
            eval_expr(ctx, e, schema, row)?.is_null(),
        )),
        Expr::IsNotNull(e) => Ok(ScalarValue::Boolean(
            !eval_expr(ctx, e, schema, row)?.is_null(),
        )),
        Expr::UnaryExpr { op, expr, .. } => scalar_unary(*op, eval_expr(ctx, expr, schema, row)?),
        Expr::BinaryExpr {
            left,
            op,
            right,
            data_type,
        } => {
            let lv = eval_expr(ctx, left, schema, row)?;
            if matches!(
                (op, &lv),
                (BinaryOp::And, ScalarValue::Boolean(false))
                    | (BinaryOp::Or, ScalarValue::Boolean(true))
            ) {
                return Ok(lv);
            }
            let rv = eval_expr(ctx, right, schema, row)?;
            scalar_binary(*op, &lv, &rv, data_type)
        }
        Expr::Between {
            expr,
            negated,
            low,
            high,
        } => {
            let v = eval_expr(ctx, expr, schema, row)?;
            let lo = eval_expr(ctx, low, schema, row)?;
            let hi = eval_expr(ctx, high, schema, row)?;
            let ge = scalar_binary(BinaryOp::GtEq, &v, &lo, &DataType::Boolean)?;
            let le = scalar_binary(BinaryOp::LtEq, &v, &hi, &DataType::Boolean)?;
            let res = scalar_binary(BinaryOp::And, &ge, &le, &DataType::Boolean)?;
            if *negated {
                scalar_unary(UnaryOp::Not, res)
            } else {
                Ok(res)
            }
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let v = eval_expr(ctx, expr, schema, row)?;
            if v.is_null() {
                return Ok(ScalarValue::Null(DataType::Boolean));
            }
            let mut saw_null = false;
            for item in list {
                let iv = eval_expr(ctx, item, schema, row)?;
                if iv.is_null() {
                    saw_null = true;
                } else if v.sql_partial_cmp(&iv).is_some_and(|o| o.is_eq()) {
                    return Ok(ScalarValue::Boolean(!*negated));
                }
            }
            if saw_null {
                Ok(ScalarValue::Null(DataType::Boolean))
            } else {
                Ok(ScalarValue::Boolean(*negated))
            }
        }
        Expr::Case {
            operand,
            when_then,
            else_expr,
            data_type,
        } => {
            let op_v = match operand {
                Some(op) => Some(eval_expr(ctx, op, schema, row)?),
                None => None,
            };
            for (w, t) in when_then {
                let wv = eval_expr(ctx, w, schema, row)?;
                let matched = match &op_v {
                    Some(ov) => {
                        !ov.is_null()
                            && !wv.is_null()
                            && ov.sql_partial_cmp(&wv).is_some_and(|o| o.is_eq())
                    }
                    None => matches!(wv, ScalarValue::Boolean(true)),
                };
                if matched {
                    return eval_expr(ctx, t, schema, row);
                }
            }
            match else_expr {
                Some(el) => eval_expr(ctx, el, schema, row),
                None => Ok(ScalarValue::Null(data_type.clone())),
            }
        }
        Expr::ScalarFunction {
            func: ScalarFunc::Coalesce,
            args,
            data_type,
        } => {
            for arg in args {
                let value = eval_expr(ctx, arg, schema, row)?;
                if !value.is_null() {
                    return if *data_type == DataType::Null {
                        Ok(value)
                    } else {
                        value
                            .cast_to(data_type)
                            .map_err(|e| TestUtilError::from(e).into())
                    };
                }
            }
            Ok(ScalarValue::Null(data_type.clone()))
        }
        Expr::ScalarFunction {
            func,
            args,
            data_type,
        } => {
            let values = args
                .iter()
                .map(|a| eval_expr(ctx, a, schema, row))
                .collect::<exn::Result<Vec<_>, TestUtilError>>()?;
            let dt = if *data_type != DataType::Null {
                data_type.clone()
            } else {
                expr.data_type(schema).map_err(TestUtilError::from_ir)?
            };
            if let Some(result) = scalar_kernel_function(*func, &values, &dt)? {
                return Ok(result);
            }
            // Functions and argument types without a reference share the engine's kernels.
            // The `scalar_ref` tests list which binder-produced inputs still reach this path.
            FuncRegistry::get()
                .eval_scalar_func(*func, &values, &dt)
                .map_err(TestUtilError::from_function)
        }
        other => {
            Err(TestUtilError::invalid_sql(format!("Oracle unsupported expr: {other}")).into())
        }
    }
}
