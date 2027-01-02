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

//! Proven domain widening/derivation and integer/decimal arithmetic interval bounds.

use crate::BinaryOp;
use crate::DataType;
use crate::Expr;
use crate::ScalarFunc;
use crate::ScalarValue;
use crate::Schema;
use crate::UnaryOp;
use crate::decimal;
use crate::domain::DomainCut;
use crate::domain::NumericBound;
use crate::domain::ProvenDomain;
use crate::domain::ValueDomain;
use crate::domain::ValueRange;
use crate::properties::LogicalProperties;
use crate::properties::column_slot;

/// Maximum fragmentation carried between successive property updates.
pub const MAX_DOMAIN_RANGES: usize = 64;
const MAX_BATCH_UNION_RANGES: usize = MAX_DOMAIN_RANGES * 16;

pub(crate) fn non_null_domain(dt: &DataType) -> ProvenDomain {
    ProvenDomain::null_only(dt.clone()).complement()
}

pub(crate) fn nullable_domain(d: &ProvenDomain) -> ProvenDomain {
    d.union(&ProvenDomain::null_only(d.data_type().clone()))
}

fn extend_hull(hull: &mut Option<(DomainCut, DomainCut)>, start: &DomainCut, end: &DomainCut) {
    match hull {
        Some((lo, hi)) => {
            if start.cmp_cut(lo).is_lt() {
                *lo = start.clone();
            }
            if end.cmp_cut(hi).is_gt() {
                *hi = end.clone();
            }
        }
        None => *hull = Some((start.clone(), end.clone())),
    }
}

/// Retain the outer bounds and NULL and NaN membership when there are too many
/// ranges to carry through subsequent intersections.
pub fn widen_domain(d: ProvenDomain, max_ranges: usize) -> ProvenDomain {
    let ranges = d.ranges();
    if ranges.len() <= max_ranges {
        return d;
    }
    let Some(hull) = ValueRange::new(
        ranges.first().expect("non-empty").start().clone(),
        ranges.last().expect("non-empty").end().clone(),
    ) else {
        return ProvenDomain::all(d.data_type().clone());
    };
    ValueDomain::try_from_parts(
        d.data_type().clone(),
        vec![hull],
        d.may_be_null(),
        d.may_be_nan(),
    )
    .map(ProvenDomain::new)
    .unwrap_or_else(|_| ProvenDomain::all(d.data_type().clone()))
}

pub(crate) fn union_domains(
    dt: &DataType,
    domains: impl IntoIterator<Item = ProvenDomain>,
) -> ProvenDomain {
    let (mut may_be_null, mut may_be_nan) = (false, false);
    let mut ranges = Vec::new();
    let mut hull: Option<(DomainCut, DomainCut)> = None;
    let mut hull_only = false;
    for d in domains {
        if d.data_type() != dt {
            return ProvenDomain::all(dt.clone());
        }
        may_be_null |= d.may_be_null();
        may_be_nan |= d.may_be_nan();
        let src = d.ranges();
        if let (Some(first), Some(last)) = (src.first(), src.last()) {
            extend_hull(&mut hull, first.start(), last.end());
        }
        if !hull_only {
            if ranges.len().saturating_add(src.len()) > MAX_BATCH_UNION_RANGES {
                ranges.clear();
                hull_only = true;
            } else {
                ranges.extend(src.iter().cloned());
            }
        }
    }
    if hull_only {
        let Some((lo, hi)) = hull else {
            return ValueDomain::try_from_parts(dt.clone(), Vec::new(), may_be_null, may_be_nan)
                .map(ProvenDomain::new)
                .unwrap_or_else(|_| ProvenDomain::all(dt.clone()));
        };
        let Some(enclosing) = ValueRange::new(lo, hi) else {
            return ProvenDomain::all(dt.clone());
        };
        return ValueDomain::try_from_parts(dt.clone(), vec![enclosing], may_be_null, may_be_nan)
            .map(ProvenDomain::new)
            .unwrap_or_else(|_| ProvenDomain::all(dt.clone()));
    }
    ValueDomain::try_from_parts(dt.clone(), ranges, may_be_null, may_be_nan)
        .map(ProvenDomain::new)
        .map(|d| widen_domain(d, MAX_DOMAIN_RANGES))
        .unwrap_or_else(|_| ProvenDomain::all(dt.clone()))
}

pub(crate) fn scalar_domain<'a>(
    dt: &DataType,
    values: impl Iterator<Item = &'a ScalarValue>,
) -> Option<ProvenDomain> {
    let (mut null, mut nan) = (false, false);
    let mut ranges = Vec::new();
    let mut hull: Option<(DomainCut, DomainCut)> = None;
    let mut hull_only = false;
    for v in values {
        match v {
            ScalarValue::Null(_) => null = true,
            ScalarValue::Float32(x) if x.is_nan() => nan = true,
            ScalarValue::Float64(x) if x.is_nan() => nan = true,
            _ => {
                let point = ValueRange::point(v.clone())?;
                extend_hull(&mut hull, point.start(), point.end());
                if !hull_only {
                    if ranges.len() >= MAX_BATCH_UNION_RANGES {
                        ranges.clear();
                        hull_only = true;
                    } else {
                        ranges.push(point);
                    }
                }
            }
        }
    }
    if hull_only {
        let (lo, hi) = hull?;
        let enclosing = ValueRange::new(lo, hi)?;
        return ValueDomain::try_from_parts(dt.clone(), vec![enclosing], null, nan)
            .ok()
            .map(ProvenDomain::new);
    }
    ValueDomain::try_from_parts(dt.clone(), ranges, null, nan)
        .ok()
        .map(ProvenDomain::new)
        .map(|d| widen_domain(d, MAX_DOMAIN_RANGES))
}

// Integer ranges normalize to closed endpoints. Reject the entire mapping on any overflow.
fn map_integer(d: &ProvenDomain, dt: &DataType, delta: i128) -> Option<ProvenDomain> {
    if !dt.is_integer() || !d.data_type().is_integer() {
        return None;
    }
    let shift =
        |v: &ScalarValue| ScalarValue::from_integer(v.as_integer()?.checked_add(delta)?, dt).ok();
    let ranges = d
        .ranges()
        .iter()
        .map(|r| ValueRange::closed(shift(r.start().value()?)?, shift(r.end().value()?)?))
        .collect::<Option<_>>()?;
    ValueDomain::try_from_parts(dt.clone(), ranges, d.may_be_null(), false)
        .ok()
        .map(ProvenDomain::new)
}

#[stacksafe::stacksafe]
pub(crate) fn derive_expr_domain(
    expr: &Expr,
    schema: &Schema,
    props: &LogicalProperties,
    resolve: &impl Fn(&Expr) -> Option<usize>,
) -> (bool, Option<ProvenDomain>) {
    let derive = |e: &Expr| derive_expr_domain(e, schema, props, resolve);
    let unknown = (false, None);
    match expr {
        e @ Expr::Column { .. } => resolve(e).map_or(unknown, |i| {
            (props.is_non_null(i), props.domain(i).cloned())
        }),
        Expr::Literal(v) => (
            !v.is_null(),
            scalar_domain(&v.data_type(), std::iter::once(v)),
        ),
        Expr::BinaryExpr {
            left,
            op: op @ (BinaryOp::Add | BinaryOp::Sub),
            right,
            data_type,
        } => {
            let (ln, ld) = derive(left);
            let (rn, rd) = derive(right);
            let dt = if *data_type == DataType::Null {
                expr.data_type(schema).unwrap_or(DataType::Null)
            } else {
                data_type.clone()
            };
            let domain = match (left.as_ref(), op, right.as_ref()) {
                (_, BinaryOp::Add, Expr::Literal(v)) => ld.zip(v.as_integer()),
                (Expr::Literal(v), BinaryOp::Add, _) => rd.zip(v.as_integer()),
                (_, BinaryOp::Sub, Expr::Literal(v)) => {
                    ld.zip(v.as_integer().and_then(i128::checked_neg))
                }
                _ => None,
            }
            .and_then(|(d, delta)| map_integer(&d, &dt, delta));
            (ln && rn, domain)
        }
        Expr::Cast { expr, data_type } => {
            let Ok(src) = expr.data_type(schema) else {
                return unknown;
            };
            if src == *data_type {
                return derive(expr);
            }
            if src.is_integer() && data_type.is_integer() && src.widens_to(data_type) {
                let (nn, d) = derive(expr);
                return (nn, d.and_then(|d| map_integer(&d, data_type, 0)));
            }
            unknown
        }
        Expr::Case {
            operand: None,
            when_then,
            else_expr,
            data_type,
        } => {
            let (mut nn, first) = else_expr.as_deref().map_or_else(
                || (false, Some(ProvenDomain::null_only(data_type.clone()))),
                derive,
            );
            let mut branches = Vec::with_capacity(when_then.len() + 1);
            let mut all_known = true;
            if let Some(d) = first.filter(|d| d.data_type() == data_type) {
                branches.push(d);
            } else {
                all_known = false;
            }
            for (_, e) in when_then {
                let (present, d) = derive(e);
                nn &= present;
                if all_known {
                    if let Some(d) = d.filter(|d| d.data_type() == data_type) {
                        branches.push(d);
                    } else {
                        all_known = false;
                    }
                }
            }
            (nn, all_known.then(|| union_domains(data_type, branches)))
        }
        Expr::ScalarFunction {
            func: ScalarFunc::Coalesce,
            args,
            data_type,
        } if !args.is_empty() => {
            let mut branches = Vec::with_capacity(args.len());
            let mut all_known = true;
            for e in args {
                let (nn, d) = derive(e);
                if all_known {
                    if let Some(d) = d.filter(|d| d.data_type() == data_type) {
                        branches.push(d);
                    } else {
                        all_known = false;
                    }
                }
                if nn {
                    return (
                        true,
                        all_known.then(|| {
                            union_domains(data_type, branches)
                                .intersect(&non_null_domain(data_type))
                        }),
                    );
                }
            }
            (false, all_known.then(|| union_domains(data_type, branches)))
        }
        _ => unknown,
    }
}

pub(crate) fn count_domain(lo: i64, max_rows: Option<usize>) -> ProvenDomain {
    let Some(hi) = max_rows.and_then(|n| i64::try_from(n).ok()) else {
        // Without a proven <= i64::MAX row bound, COUNT/rank accumulation via
        // `u64 as i64` is still strictly non-null but its sign is unproven.
        return non_null_domain(&DataType::Int64);
    };
    let ranges = ValueRange::closed(lo.into(), hi.into())
        .into_iter()
        .collect();
    ProvenDomain::new(
        ValueDomain::try_from_parts(DataType::Int64, ranges, false, false)
            .expect("valid count bounds"),
    )
}

pub type ColBound<'a> = &'a dyn Fn(usize) -> Option<NumericBound>;

/// Accept an inclusive interval only if both endpoints fit the declared integer type.
pub(crate) fn checked_integer_bound(lo: i128, hi: i128, ty: &DataType) -> Option<NumericBound> {
    (lo <= hi
        && ScalarValue::from_integer(lo, ty).is_ok()
        && ScalarValue::from_integer(hi, ty).is_ok())
    .then_some(NumericBound::Integer(lo, hi))
}

pub(crate) fn integer_arithmetic_bound(
    (a_lo, a_hi): (i128, i128),
    op: BinaryOp,
    (b_lo, b_hi): (i128, i128),
    ty: &DataType,
) -> Option<NumericBound> {
    if matches!(op, BinaryOp::Div | BinaryOp::IntDiv | BinaryOp::Mod)
        && ((b_lo..=b_hi).contains(&0)
            || (ty.is_signed_integer()
                && (b_lo..=b_hi).contains(&-1)
                && (a_lo..=a_hi).contains(&-(1_i128 << (ty.integer_bits()? - 1)))))
    {
        return None;
    }
    let (lo, hi) = match op {
        BinaryOp::Add => (a_lo.checked_add(b_lo)?, a_hi.checked_add(b_hi)?),
        BinaryOp::Sub => (a_lo.checked_sub(b_hi)?, a_hi.checked_sub(b_lo)?),
        BinaryOp::Mod => {
            // Truncating remainder has the dividend's sign.
            let limit = b_lo.checked_abs()?.max(b_hi.checked_abs()?) - 1;
            (a_lo.clamp(-limit, 0), a_hi.clamp(0, limit))
        }
        BinaryOp::Mul | BinaryOp::IntDiv | BinaryOp::Div => {
            // With a fixed divisor sign, truncation preserves the corner extrema.
            let apply = if op == BinaryOp::Mul {
                i128::checked_mul
            } else {
                i128::checked_div
            };
            let corners = [
                apply(a_lo, b_lo)?,
                apply(a_lo, b_hi)?,
                apply(a_hi, b_lo)?,
                apply(a_hi, b_hi)?,
            ];
            (*corners.iter().min()?, *corners.iter().max()?)
        }
        _ => return None,
    };
    checked_integer_bound(lo, hi, ty)
}

/// Evaluate a numeric bound using only proven column domains.
pub fn expr_proven_numeric_bound(
    expr: &Expr,
    schema: &Schema,
    props: &LogicalProperties,
    allow_decimal: bool,
) -> Option<NumericBound> {
    expr_numeric_bound(expr, schema, allow_decimal, &|i| {
        props.domain(i)?.to_numeric_bound()
    })
}

/// Check the entire expression without requesting any column domains.
pub fn expr_supports_numeric_bound(expr: &Expr, schema: &Schema, decimal_types: bool) -> bool {
    numeric_bound_type(expr, schema, decimal_types).is_some()
}

fn bound_result_type(
    declared: &DataType,
    lhs: &DataType,
    op: BinaryOp,
    rhs: &DataType,
) -> Option<DataType> {
    match declared {
        DataType::Null => decimal::arithmetic_type(lhs, op, rhs),
        ty => Some(ty.clone()),
    }
}

// Infer bottom-up so untyped expressions never have to re-type their subtrees.
#[stacksafe::stacksafe]
fn numeric_bound_type(expr: &Expr, schema: &Schema, decimal_types: bool) -> Option<DataType> {
    let child = |e| numeric_bound_type(e, schema, decimal_types);
    match expr {
        Expr::Literal(v) => {
            literal_bound(v)?;
            Some(v.data_type())
        }
        Expr::Column { .. } => {
            let ty = &schema.field(column_slot(expr, schema)?).data_type;
            (ty.is_integer() || matches!(ty, DataType::Decimal(..))).then(|| ty.clone())
        }
        Expr::Cast { expr, data_type } if data_type.is_integer() => {
            child(expr)?.is_integer().then(|| data_type.clone())
        }
        Expr::UnaryExpr {
            op: UnaryOp::Neg,
            expr,
            data_type,
        } => {
            let ty = child(expr)?;
            (ty.is_signed_integer() && (*data_type == DataType::Null || *data_type == ty))
                .then_some(ty)
        }
        Expr::BinaryExpr {
            left,
            op,
            right,
            data_type,
        } if op.is_arithmetic() => {
            let lhs = child(left)?;
            let rhs = child(right)?;
            let out = bound_result_type(data_type, &lhs, *op, &rhs)?;
            let decimal_op = matches!(out, DataType::Decimal(..))
                && matches!(op, BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul);
            if !out.is_integer() && !decimal_op {
                return None;
            }
            if decimal_types && decimal_op {
                // Fixed-point projections can set a narrower result precision
                // or combine scales. fixed_arithmetic checks that exact target.
                let fixed = |e: &Expr, ty: &DataType| {
                    matches!(ty, DataType::Decimal(..))
                        || (ty.is_integer() && matches!(e, Expr::Literal(_)))
                };
                if !fixed(left, &lhs) || !fixed(right, &rhs) {
                    return None;
                }
            } else if lhs != out || rhs != out {
                return None;
            }
            Some(out)
        }
        _ => None,
    }
}

fn literal_bound(value: &ScalarValue) -> Option<NumericBound> {
    if let ScalarValue::Decimal128(c, p, s) = value {
        let mag = c.checked_abs()?;
        return (mag < 10_i128.checked_pow((*p).into())?).then_some(NumericBound::Decimal(mag, *s));
    }
    let n = value.as_integer()?;
    checked_integer_bound(n, n, &value.data_type())
}

/// Evaluate a sound numeric bound for `expr` and every intermediate value.
pub fn expr_numeric_bound(
    expr: &Expr,
    schema: &Schema,
    decimal_types: bool,
    col_bound: &impl Fn(usize) -> Option<NumericBound>,
) -> Option<NumericBound> {
    // A lookup can scan an entire in-memory column. Reject unsupported siblings
    // before reading the first column, then evaluate in one more traversal.
    if !expr_supports_numeric_bound(expr, schema, decimal_types) {
        return None;
    }
    Some(expr_numeric_bound_inner(expr, schema, decimal_types, col_bound)?.1)
}

#[stacksafe::stacksafe]
fn expr_numeric_bound_inner(
    expr: &Expr,
    schema: &Schema,
    decimal_types: bool,
    col_bound: &impl Fn(usize) -> Option<NumericBound>,
) -> Option<(DataType, NumericBound)> {
    let child = |e| expr_numeric_bound_inner(e, schema, decimal_types, col_bound);
    let to_dec = |b| match b {
        NumericBound::Decimal(m, s) => Some((m, s)),
        NumericBound::Integer(lo, hi) => Some((lo.checked_abs()?.max(hi.checked_abs()?), 0)),
    };
    match expr {
        Expr::Literal(v) => Some((v.data_type(), literal_bound(v)?)),
        Expr::Column { .. } => {
            let slot = column_slot(expr, schema)?;
            let ty = &schema.field(slot).data_type;
            let bound = match col_bound(slot) {
                Some(NumericBound::Integer(lo, hi)) if ty.is_integer() => {
                    checked_integer_bound(lo, hi, ty)?
                }
                Some(b @ NumericBound::Decimal(m, s))
                    if m >= 0 && matches!(decimal::parts(ty), Some((_, ts)) if ts == s) =>
                {
                    b
                }
                _ => {
                    let (p, s) = decimal_types.then(|| decimal::parts(ty)).flatten()?;
                    NumericBound::Decimal(10_i128.checked_pow(p.into())? - 1, s)
                }
            };
            Some((ty.clone(), bound))
        }
        Expr::Cast { expr, data_type } => {
            let (_, NumericBound::Integer(lo, hi)) = child(expr)? else {
                return None;
            };
            Some((data_type.clone(), checked_integer_bound(lo, hi, data_type)?))
        }
        Expr::UnaryExpr {
            op: UnaryOp::Neg,
            expr,
            ..
        } => {
            let (ty, NumericBound::Integer(lo, hi)) = child(expr)? else {
                return None;
            };
            let bound = checked_integer_bound(hi.checked_neg()?, lo.checked_neg()?, &ty)?;
            Some((ty, bound))
        }
        Expr::BinaryExpr {
            left,
            op,
            right,
            data_type,
        } => {
            let (lhs, lb) = child(left)?;
            let (rhs, rb) = child(right)?;
            let ty = bound_result_type(data_type, &lhs, *op, &rhs)?;
            let bound = match (lb, rb, &ty) {
                (NumericBound::Integer(a, b), NumericBound::Integer(c, d), t) if t.is_integer() => {
                    integer_arithmetic_bound((a, b), *op, (c, d), t)?
                }
                (a, b, DataType::Decimal(p, s)) => {
                    let op = if *op == BinaryOp::Sub {
                        BinaryOp::Add
                    } else {
                        *op
                    };
                    NumericBound::Decimal(
                        decimal::fixed_arithmetic(to_dec(a)?, op, to_dec(b)?, *p, *s).ok()?,
                        *s,
                    )
                }
                _ => return None,
            };
            Some((ty, bound))
        }
        _ => None,
    }
}

/// Prove that `SUM(input)` into `output` cannot overflow over at most `max_rows` inputs.
pub fn sum_bound(input: &DataType, output: &DataType, max_rows: u64) -> Option<NumericBound> {
    let rows = i128::from(max_rows);
    match (input, output) {
        (_, DataType::Int64) if input.is_signed_integer() => {
            let half = 1_i128 << (input.integer_bits()? - 1);
            checked_integer_bound(
                rows.checked_mul(-half)?,
                rows.checked_mul(half - 1)?,
                output,
            )
        }
        (_, DataType::UInt64) if input.is_unsigned_integer() => {
            let max = (1_i128 << input.integer_bits()?) - 1;
            checked_integer_bound(0, rows.checked_mul(max)?, output)
        }
        (_, DataType::Decimal(out_p, out_s)) => {
            let (in_mag, scale) = match input {
                DataType::Decimal(p, s) => (10_u128.checked_pow(u32::from(*p))? - 1, *s),
                _ if input.is_signed_integer() => (1_u128 << (input.integer_bits()? - 1), 0),
                _ if input.is_unsigned_integer() => ((1_u128 << input.integer_bits()?) - 1, 0),
                _ => return None,
            };
            let out_mag = (*out_s == scale)
                .then(|| 10_u128.checked_pow(u32::from(*out_p)).map(|v| v - 1))
                .flatten()?;
            let total = u128::from(max_rows).checked_mul(in_mag)?;
            (total <= out_mag).then_some(NumericBound::Decimal(total as i128, *out_s))
        }
        _ => None,
    }
}

/// Prove that `SUM(arg)` into `output` cannot overflow over at most `max_rows` inputs,
/// refining [`sum_bound`] with an optional certified per-row `input_bound`.
pub(crate) fn sum_expr_bound(
    input_bound: Option<NumericBound>,
    input: &DataType,
    output: &DataType,
    max_rows: u64,
) -> Option<NumericBound> {
    if let Some(bound) = input_bound {
        let rows = i128::from(max_rows);
        match (bound, output) {
            (NumericBound::Integer(lo, hi), dt) if dt.is_integer() => {
                let (min_sum, max_sum) = if max_rows == 0 {
                    (Some(0), Some(0))
                } else {
                    (
                        if lo < 0 {
                            rows.checked_mul(lo)
                        } else {
                            Some(lo)
                        },
                        if hi > 0 {
                            rows.checked_mul(hi)
                        } else {
                            Some(hi)
                        },
                    )
                };
                if let (Some(min_sum), Some(max_sum)) = (min_sum, max_sum)
                    && let Some(proved) = checked_integer_bound(min_sum, max_sum, dt)
                {
                    return Some(proved);
                }
            }
            (NumericBound::Integer(lo, hi), DataType::Decimal(out_p, 0)) => {
                let mag = lo.unsigned_abs().max(hi.unsigned_abs());
                if let Some(out_mag) = 10_u128.checked_pow(u32::from(*out_p)).map(|v| v - 1)
                    && let Some(total) = u128::from(max_rows).checked_mul(mag)
                    && total <= out_mag
                {
                    return Some(NumericBound::Decimal(total as i128, 0));
                }
            }
            (NumericBound::Decimal(mag, scale), DataType::Decimal(out_p, out_s))
                if *out_s == scale && mag >= 0 =>
            {
                if let Some(out_mag) = 10_u128.checked_pow(u32::from(*out_p)).map(|v| v - 1)
                    && let Some(total) = u128::from(max_rows).checked_mul(mag as u128)
                    && total <= out_mag
                {
                    return Some(NumericBound::Decimal(total as i128, *out_s));
                }
            }
            _ => {}
        }
    }
    sum_bound(input, output, max_rows)
}
