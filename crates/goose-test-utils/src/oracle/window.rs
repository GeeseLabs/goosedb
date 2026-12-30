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

use std::cmp::Ordering;
use std::collections::HashMap;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;

use crate::TestUtilError;
use crate::oracle::OracleScope;
use crate::oracle::aggregate::eval_oracle_agg;
use crate::oracle::compare_order_keys;
use crate::oracle::expr::eval_expr;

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

pub(crate) fn oracle_windows(
    scope: OracleScope<'_>,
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
            let eval = |e: &Expr| eval_expr(Some(scope), e, schema, row);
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
                    match eval_expr(Some(scope), &w.args[0], schema, &rows[*id])? {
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
                        .map(|arg| eval_expr(Some(scope), arg, schema, &rows[*id]))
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
                                        Some(scope),
                                        &w.args[0],
                                        schema,
                                        &rows[*source],
                                    )?),
                                    None => None,
                                }
                            } else if step == 0 {
                                Some(eval_expr(Some(scope), &w.args[0], schema, &rows[*id])?)
                            } else if w.func == WindowFunc::Lag {
                                let mut remaining = step;
                                let mut found_val = None;
                                for pos in (0..i).rev() {
                                    let cand = eval_expr(
                                        Some(scope),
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
                                        Some(scope),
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
                                eval_expr(Some(scope), default, schema, &rows[*id])?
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
                            scope,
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
                            let v = eval_expr(Some(scope), &w.args[0], schema, row)?;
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
                                match eval_expr(Some(scope), &w.args[1], schema, &rows[*id])? {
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
