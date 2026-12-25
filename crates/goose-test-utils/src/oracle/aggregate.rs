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

use goose_dataframe::SessionContext;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::VariantBuilderExt;

use super::eval_expr;
use crate::TestUtilError;

pub(super) fn eval_oracle_agg(
    ctx: &SessionContext,
    expr: &Expr,
    schema: &Schema,
    rows: &[Vec<ScalarValue>],
) -> exn::Result<ScalarValue, TestUtilError> {
    let Expr::Aggregate {
        func,
        args,
        distinct,
        ignore_nulls,
        limit,
        order_by,
        filter,
        ..
    } = expr
    else {
        return Err(TestUtilError::invalid_sql(format!("Expected aggregate, got {expr}")).into());
    };
    let mut vals = Vec::new();
    let mut extras = Vec::new();
    let mut selected = 0_i64;
    let mut input = Vec::new();
    for r in rows {
        if let Some(predicate) = filter
            && eval_expr(Some(ctx), predicate, schema, r)? != ScalarValue::Boolean(true)
        {
            continue;
        }
        let keys = order_by
            .iter()
            .map(|key| eval_expr(Some(ctx), &key.expr, schema, r))
            .collect::<exn::Result<Vec<_>, _>>()?;
        input.push((keys, r));
    }
    if !order_by.is_empty() {
        input.sort_by(|(a, _), (b, _)| {
            for ((a, b), order) in a.iter().zip(b).zip(order_by) {
                let cmp = if a.is_null() || b.is_null() {
                    if order.nulls_first {
                        b.is_null().cmp(&a.is_null())
                    } else {
                        a.is_null().cmp(&b.is_null())
                    }
                } else if order.asc {
                    a.cmp(b)
                } else {
                    b.cmp(a)
                };
                if !cmp.is_eq() {
                    return cmp;
                }
            }
            std::cmp::Ordering::Equal
        });
    }
    for (_, r) in input {
        selected += 1;
        if let Some(arg) = args.first() {
            let v = eval_expr(Some(ctx), arg, schema, r)?;
            let keep_null = matches!(func, AggFunc::ArgMax | AggFunc::ArgMin)
                || (*func == AggFunc::ArrayAgg && !*ignore_nulls);
            if let Some(extra) = args.get(1) {
                let value = eval_expr(Some(ctx), extra, schema, r)?;
                if !v.is_null() || keep_null {
                    extras.push(value);
                }
            }
            if !v.is_null() || keep_null {
                vals.push(v);
            }
        }
    }
    if *func == AggFunc::Count && args.is_empty() {
        return Ok(ScalarValue::Int64(selected));
    }
    if *distinct {
        let mut seen = HashSet::new();
        vals.retain(|v| seen.insert(v.clone()));
    }
    let out_dt = expr.data_type(schema).map_err(TestUtilError::from_ir)?;
    match func {
        AggFunc::AnyValue => Ok(vals.into_iter().next().unwrap_or(ScalarValue::Null(out_dt))),
        AggFunc::BoolAnd | AggFunc::BoolOr if vals.is_empty() => Ok(ScalarValue::Null(out_dt)),
        AggFunc::BoolAnd => Ok(ScalarValue::Boolean(
            vals.iter().all(|v| *v == ScalarValue::Boolean(true)),
        )),
        AggFunc::BoolOr => Ok(ScalarValue::Boolean(
            vals.contains(&ScalarValue::Boolean(true)),
        )),
        AggFunc::ArgMax | AggFunc::ArgMin => {
            let mut best: Option<(ScalarValue, ScalarValue)> = None;
            for (value, key) in vals.into_iter().zip(extras) {
                if !key.is_null()
                    && best.as_ref().is_none_or(|(_, current)| {
                        if *func == AggFunc::ArgMin {
                            key < *current
                        } else {
                            key > *current
                        }
                    })
                {
                    best = Some((value, key));
                }
            }
            Ok(best.map_or(ScalarValue::Null(out_dt), |(value, _)| value))
        }
        AggFunc::StringAgg if vals.is_empty() => Ok(ScalarValue::Null(out_dt)),
        AggFunc::StringAgg => {
            let mut output = String::new();
            for (i, value) in vals.into_iter().enumerate() {
                if i > 0 {
                    match extras.get(i) {
                        Some(ScalarValue::Utf8(sep)) => output.push_str(sep),
                        None => output.push(','),
                        _ => {}
                    }
                }
                if let ScalarValue::Utf8(s) = value {
                    output.push_str(&s);
                }
            }
            Ok(ScalarValue::Utf8(output))
        }
        AggFunc::ArrayAgg if vals.is_empty() => Ok(ScalarValue::Null(out_dt)),
        AggFunc::ArrayAgg => {
            let mut result = goose_ir::VariantBuilder::new();
            result.begin_array();
            let take = limit
                .map(|n| usize::try_from(n).unwrap_or(usize::MAX))
                .unwrap_or(usize::MAX);
            for val in vals.into_iter().take(take) {
                result.add_scalar(&val).unwrap();
            }
            result.end_array().unwrap();
            Ok(ScalarValue::Variant(result.finish().unwrap()))
        }
        AggFunc::JsonObjectAgg => {
            let mut entries = std::collections::BTreeMap::new();
            for (k, v) in vals.into_iter().zip(extras) {
                if let ScalarValue::Utf8(key) = k {
                    if *ignore_nulls && v.is_null() {
                        continue;
                    }
                    entries.insert(key, v);
                }
            }
            if entries.is_empty() {
                return Ok(ScalarValue::Null(out_dt));
            }
            let mut result = goose_ir::VariantBuilder::new();
            result.begin_object();
            for (k, v) in entries {
                result.add_string(&k).unwrap();
                result.add_scalar(&v).unwrap();
            }
            result.end_object().unwrap();
            Ok(ScalarValue::Variant(result.finish().unwrap()))
        }
        AggFunc::BitAndAgg | AggFunc::BitOrAgg | AggFunc::BitXorAgg => {
            let mut acc: Option<u64> = None;
            for v in vals {
                let bits = match v {
                    ScalarValue::Int8(x) => x as u64,
                    ScalarValue::Int16(x) => x as u64,
                    ScalarValue::Int32(x) => x as u64,
                    ScalarValue::Int64(x) => x as u64,
                    ScalarValue::UInt8(x) => u64::from(x),
                    ScalarValue::UInt16(x) => u64::from(x),
                    ScalarValue::UInt32(x) => u64::from(x),
                    ScalarValue::UInt64(x) => x,
                    _ => continue,
                };
                acc = Some(match acc {
                    None => bits,
                    Some(prev) => match func {
                        AggFunc::BitAndAgg => prev & bits,
                        AggFunc::BitOrAgg => prev | bits,
                        AggFunc::BitXorAgg => prev ^ bits,
                        _ => unreachable!(),
                    },
                });
            }
            let Some(bits) = acc else {
                return Ok(ScalarValue::Null(out_dt));
            };
            Ok(match out_dt {
                DataType::Int8 => ScalarValue::Int8(bits as i8),
                DataType::Int16 => ScalarValue::Int16(bits as i16),
                DataType::Int32 => ScalarValue::Int32(bits as i32),
                DataType::Int64 => ScalarValue::Int64(bits as i64),
                DataType::UInt8 => ScalarValue::UInt8(bits as u8),
                DataType::UInt16 => ScalarValue::UInt16(bits as u16),
                DataType::UInt32 => ScalarValue::UInt32(bits as u32),
                DataType::UInt64 => ScalarValue::UInt64(bits),
                _ => ScalarValue::Null(out_dt),
            })
        }
        AggFunc::ApproxQuantiles => {
            let Some(ScalarValue::Variant(qv)) = extras.first() else {
                return Ok(ScalarValue::Null(out_dt));
            };
            let goose_ir::VariantRef::Array(qitems) = qv.as_ref() else {
                return Ok(ScalarValue::Null(out_dt));
            };
            let mut values = vals
                .iter()
                .filter_map(|v| match v.cast_to(&DataType::Float64).ok()? {
                    ScalarValue::Float64(f) if f.is_finite() => Some(f),
                    _ => None,
                })
                .collect::<Vec<_>>();
            values.sort_unstable_by(f64::total_cmp);
            if values.is_empty() {
                return Ok(ScalarValue::Null(out_dt));
            }
            let mut result = goose_ir::VariantBuilder::new();
            result.begin_array();
            for qref in qitems.iter() {
                let q = match qref {
                    goose_ir::VariantRef::Int(n) => n as f64,
                    goose_ir::VariantRef::UInt(n) => n as f64,
                    goose_ir::VariantRef::Float(f) => f,
                    goose_ir::VariantRef::Decimal(v, s) => (v as f64) / 10f64.powi(i32::from(s)),
                    _ => 0.5,
                };
                let rank = q * (values.len() - 1) as f64;
                let lo = values[rank.floor() as usize];
                let hi = values[rank.ceil() as usize];
                result.add_f64(lo * (1.0 - rank.fract()) + hi * rank.fract());
            }
            result.end_array().unwrap();
            Ok(ScalarValue::Variant(result.finish().unwrap()))
        }
        AggFunc::ApproxCountDistinct => {
            // Use exact distinct cardinality as the reference for approximate estimates.
            Ok(ScalarValue::Int64(
                vals.into_iter().collect::<HashSet<_>>().len() as i64,
            ))
        }
        AggFunc::PercentileDisc => {
            if vals.is_empty() || extras.first().is_some_and(ScalarValue::is_null) {
                return Ok(ScalarValue::Null(out_dt));
            }
            let Some(ScalarValue::Float64(q)) = extras.first() else {
                exn::bail!(TestUtilError::invalid_sql("Expected a discrete quantile"));
            };
            let index = (1..=vals.len())
                .position(|rank| rank as f64 / vals.len() as f64 >= *q)
                .unwrap_or(vals.len() - 1);
            Ok(vals[index].clone())
        }
        AggFunc::Mode => {
            let mut winner = ScalarValue::Null(out_dt);
            let mut max = 0;
            for group in vals.chunk_by(|a, b| a == b) {
                if group.len() > max {
                    max = group.len();
                    winner = group[0].clone();
                }
            }
            Ok(winner)
        }
        AggFunc::Median
        | AggFunc::PercentileCont
        | AggFunc::ApproxPercentile
        | AggFunc::ApproxQuantile => {
            if extras.first().is_some_and(ScalarValue::is_null) {
                return Ok(ScalarValue::Null(out_dt));
            }
            let mut values = vals
                .iter()
                .filter_map(|v| match v.cast_to(&DataType::Float64).ok()? {
                    ScalarValue::Float64(f) if f.is_finite() => Some(f),
                    _ => None,
                })
                .collect::<Vec<_>>();
            values.sort_unstable_by(f64::total_cmp);
            if values.is_empty() {
                return Ok(ScalarValue::Null(out_dt));
            }
            let q = match extras.first() {
                Some(ScalarValue::Float64(q)) => *q,
                _ => 0.5,
            };
            let rank = q * (values.len() - 1) as f64;
            let lo = values[rank.floor() as usize];
            let hi = values[rank.ceil() as usize];
            Ok(ScalarValue::Float64(
                lo * (1.0 - rank.fract()) + hi * rank.fract(),
            ))
        }
        AggFunc::Count => Ok(ScalarValue::Int64(vals.len() as i64)),
        AggFunc::Sum => {
            if vals.is_empty() {
                return Ok(ScalarValue::Null(out_dt));
            }
            match out_dt {
                DataType::Decimal(p, s) => {
                    let sum = vals.iter().try_fold(0i128, |a, v| {
                        if let ScalarValue::Decimal128(c, ..) = v {
                            a.checked_add(*c)
                                .ok_or_else(|| TestUtilError::overflow("SUM overflow"))
                        } else {
                            Err(TestUtilError::type_mismatch("Expected decimal"))
                        }
                    })?;
                    goose_ir::decimal::checked(sum, p, s).map_err(TestUtilError::from_ir)
                }
                DataType::UInt64 => {
                    let sum = vals.iter().try_fold(0u64, |sum, value| {
                        let next = value
                            .as_integer()
                            .and_then(|n| u64::try_from(n).ok())
                            .ok_or_else(|| {
                                TestUtilError::type_mismatch("Expected unsigned integer")
                            })?;
                        sum.checked_add(next)
                            .ok_or_else(|| TestUtilError::overflow("Unsigned SUM overflow"))
                    })?;
                    Ok(ScalarValue::UInt64(sum))
                }
                DataType::Int64 | DataType::Int32 => {
                    let sum = vals.into_iter().try_fold(0i128, |sum, value| {
                        let add = value.as_integer().ok_or_else(|| {
                            TestUtilError::type_mismatch("Expected signed integer")
                        })?;
                        Ok::<_, TestUtilError>(sum.saturating_add(add))
                    })?;
                    let sum = i64::try_from(sum)
                        .map_err(|_| TestUtilError::overflow("Integer SUM overflow"))?;
                    Ok(ScalarValue::Int64(sum))
                }
                _ => {
                    let s: f64 = vals
                        .into_iter()
                        .map(|v| match v {
                            ScalarValue::Decimal128(x, _, s) => x as f64 / 10f64.powi(s.into()),
                            ScalarValue::Float64(x) => x,
                            ScalarValue::Float32(x) => x as f64,
                            ScalarValue::Int64(x) => x as f64,
                            ScalarValue::Int32(x) => x as f64,
                            _ => v.as_integer().map_or(0.0, |n| n as f64),
                        })
                        .sum();
                    Ok(ScalarValue::Float64(s))
                }
            }
        }
        AggFunc::StddevSampCentered
        | AggFunc::StddevPop
        | AggFunc::SkewnessSamp
        | AggFunc::SkewnessPop
        | AggFunc::KurtosisSamp
        | AggFunc::KurtosisPop
        | AggFunc::VarSamp
        | AggFunc::VarPop
        | AggFunc::Corr
        | AggFunc::CovarPop
        | AggFunc::CovarSamp => {
            let raw: Vec<_> = vals
                .iter()
                .enumerate()
                .filter_map(|(i, x)| {
                    let y = if func.uses_pairs() { extras.get(i)? } else { x };
                    (!y.is_null()).then_some((x, y))
                })
                .collect();
            let Some(&(ox, oy)) = raw.first() else {
                return Ok(ScalarValue::Null(out_dt));
            };
            let relative = |v: &ScalarValue, origin: &ScalarValue| -> Option<f64> {
                let difference = |a: i128, b: i128| {
                    if a >= b {
                        a.abs_diff(b) as f64
                    } else {
                        -(b.abs_diff(a) as f64)
                    }
                };
                match (v, origin) {
                    (ScalarValue::Decimal128(a, _, s), ScalarValue::Decimal128(b, _, t))
                        if s == t =>
                    {
                        Some(difference(*a, *b) / 10_f64.powi(i32::from(*s)))
                    }
                    _ if v.as_integer().is_some() => {
                        Some(difference(v.as_integer()?, origin.as_integer()?))
                    }
                    _ => match v.cast_to(&DataType::Float64).ok()? {
                        ScalarValue::Float64(x) => Some(x),
                        _ => None,
                    },
                }
            };
            let pairs: Vec<_> = raw
                .into_iter()
                .filter_map(|(x, y)| Some((relative(x, ox)?, relative(y, oy)?)))
                .collect();
            let n = pairs.len() as f64;
            if pairs.is_empty() {
                return Ok(ScalarValue::Null(out_dt));
            }
            let x = pairs.iter().map(|p| p.0).sum::<f64>() / n;
            let y = pairs.iter().map(|p| p.1).sum::<f64>() / n;
            let xx = pairs.iter().map(|p| (p.0 - x).powi(2)).sum::<f64>();
            let yy = pairs.iter().map(|p| (p.1 - y).powi(2)).sum::<f64>();
            let xy = pairs.iter().map(|p| (p.0 - x) * (p.1 - y)).sum::<f64>();
            let result = match func {
                AggFunc::StddevSampCentered if n > 1.0 => (xx / (n - 1.0)).sqrt(),
                AggFunc::StddevPop => (xx / n).sqrt(),
                AggFunc::VarPop => xx / n,
                f if f.uses_higher_moments() && xx > 0.0 => {
                    let z = |power| {
                        pairs
                            .iter()
                            .map(|p| ((p.0 - x) / (xx / n).sqrt()).powi(power))
                            .sum::<f64>()
                            / n
                    };
                    match f {
                        AggFunc::SkewnessPop => z(3),
                        AggFunc::SkewnessSamp if n >= 3.0 => {
                            z(3) * (n * (n - 1.0)).sqrt() / (n - 2.0)
                        }
                        AggFunc::KurtosisPop => z(4) - 3.0,
                        AggFunc::KurtosisSamp if n >= 4.0 => {
                            (n - 1.0) * ((n + 1.0) * (z(4) - 3.0) + 6.0) / ((n - 2.0) * (n - 3.0))
                        }
                        _ => return Ok(ScalarValue::Null(out_dt)),
                    }
                }
                AggFunc::CovarPop => xy / n,
                AggFunc::VarSamp if n > 1.0 => xx / (n - 1.0),
                AggFunc::CovarSamp if n > 1.0 => xy / (n - 1.0),
                AggFunc::Corr if n > 1.0 && xx > 0.0 && yy > 0.0 => xy / xx.sqrt() / yy.sqrt(),
                _ => return Ok(ScalarValue::Null(out_dt)),
            };
            Ok(ScalarValue::Float64(result))
        }
        AggFunc::StddevSamp => {
            if vals.len() < 2 {
                return Ok(ScalarValue::Null(DataType::Float64));
            }
            let xs = vals
                .iter()
                .map(|x| {
                    match x
                        .cast_to(&DataType::Float64)
                        .map_err(TestUtilError::from_ir)?
                    {
                        ScalarValue::Float64(x) => Ok(x),
                        _ => Err(TestUtilError::type_mismatch("Expected number").into()),
                    }
                })
                .collect::<exn::Result<Vec<_>, TestUtilError>>()?;
            let mean = xs.iter().sum::<f64>() / xs.len() as f64;
            Ok(ScalarValue::Float64(
                (xs.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / (xs.len() - 1) as f64).sqrt(),
            ))
        }
        AggFunc::Avg => {
            if vals.is_empty() {
                return Ok(ScalarValue::Null(DataType::Float64));
            }
            if let Some(ScalarValue::Decimal128(_, _, scale)) = vals.first() {
                const BASE: i128 = 100_000_000_000_000_000_000;
                let mut high = 0i128;
                let mut low = 0i128;
                for value in &vals {
                    let ScalarValue::Decimal128(coefficient, _, value_scale) = value else {
                        exn::bail!(TestUtilError::type_mismatch(
                            "Expected all decimals for AVG"
                        ));
                    };
                    if value_scale != scale {
                        exn::bail!(TestUtilError::type_mismatch(
                            "AVG decimal input scales differ"
                        ));
                    }
                    high += *coefficient / BASE;
                    low += *coefficient % BASE;
                    high += low / BASE;
                    low %= BASE;
                }
                if high > 0 && low < 0 {
                    high -= 1;
                    low += BASE;
                } else if high < 0 && low > 0 {
                    high += 1;
                    low -= BASE;
                }
                // The exact decimal sum rounds to DOUBLE once and divides by `count * 10^scale`
                // once, so the average carries no intermediate rounding of the sum's scale.
                let sum = high as f64 * BASE as f64 + low as f64;
                return Ok(ScalarValue::Float64(
                    sum / (vals.len() as f64 * 10f64.powi(i32::from(*scale))),
                ));
            }
            let cnt = vals.len() as f64;
            let s: f64 = vals
                .into_iter()
                .map(|v| match v {
                    ScalarValue::Decimal128(x, _, s) => x as f64 / 10f64.powi(s.into()),
                    ScalarValue::Float64(x) => x,
                    ScalarValue::Float32(x) => x as f64,
                    ScalarValue::Int64(x) => x as f64,
                    ScalarValue::Int32(x) => x as f64,
                    _ => v.as_integer().map_or(0.0, |n| n as f64),
                })
                .sum();
            Ok(ScalarValue::Float64(s / cnt))
        }
        AggFunc::Min => Ok(vals
            .into_iter()
            .min_by(|a, b| a.sql_partial_cmp(b).unwrap_or_else(|| a.cmp(b)))
            .unwrap_or(ScalarValue::Null(out_dt))),
        AggFunc::Max => Ok(vals
            .into_iter()
            .max_by(|a, b| a.sql_partial_cmp(b).unwrap_or_else(|| a.cmp(b)))
            .unwrap_or(ScalarValue::Null(out_dt))),
    }
}
