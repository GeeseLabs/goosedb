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

//! Formal algebraic expression properties.
//!
//! Replaces ad-hoc recursive boolean checks (`is_deterministic`, `expr_is_infallible`,
//! `contains_subquery`, `is_reorder_safe`, ...) with a single orthogonal property lattice:
//! - [`Volatility`]: totally ordered join-semilattice (`Immutable < Stable < Volatile`)
//! - [`Fallibility`]: totally ordered join-semilattice (`Infallible < Fallible`)
//! - [`ExprEffects`]: bitwise-OR join-semilattice of structural and scope effects
//!
//! All properties are derived in a single `#[stacksafe]` bottom-up algebraic fold over every
//! variant of [`Expr`] (exhaustive match, no wildcard fallback). Transformation-safety queries
//! (`can_speculate`, `can_cse`, `can_reorder`, `can_constant_fold`, `can_cache_result`) are
//! one-line conjunctions of these orthogonal axes so rules cannot accidentally omit volatility,
//! totality, or scope checks.

use std::ops::BitOr;
use std::ops::BitOrAssign;

use goose_types::DataType;
use goose_value::ScalarValue;
use stacksafe::stacksafe;

use crate::AggFunc;
use crate::BinaryOp;
use crate::Expr;
use crate::LogicalPlan;
use crate::ScalarFunc;
use crate::Schema;
use crate::UnaryOp;
use crate::properties::ColBound;
use crate::types::TemporalUnit;

/// Evaluation stability of an expression with respect to repeated invocations.
///
/// Forms a totally ordered join-semilattice: `Immutable < Stable < Volatile`.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Default,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
pub enum Volatility {
    /// Pure function of its argument values alone; identical inputs always yield identical
    /// outputs across rows, batches, and queries.
    #[default]
    Immutable,
    /// Constant within a single query snapshot, but may vary across distinct queries.
    /// Safe to CSE, reorder, or speculate within one query; must not be cached across queries.
    Stable,
    /// May return different outputs on repeated evaluation even for identical arguments
    /// within the same row or query (e.g. `RANDOM()`, `UUID()`, `UUID_V7()`, `SAMPLE_PRIORITY`).
    Volatile,
}

impl Volatility {
    /// Least upper bound in the `Immutable < Stable < Volatile` lattice.
    #[inline]
    pub const fn join(self, other: Self) -> Self {
        if (self as u8) >= (other as u8) {
            self
        } else {
            other
        }
    }
}

/// Runtime error totality of an expression over valid values of its input types.
///
/// Forms a totally ordered join-semilattice: `Infallible < Fallible`.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Default,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
pub enum Fallibility {
    /// Guaranteed never to raise a runtime error on any value of its input types.
    #[default]
    Infallible,
    /// May raise a runtime error (e.g. division by zero, overflow, invalid cast/parse,
    /// subquery cardinality error).
    Fallible,
}

impl Fallibility {
    /// Least upper bound in the `Infallible < Fallible` lattice.
    #[inline]
    pub const fn join(self, other: Self) -> Self {
        if (self as u8) >= (other as u8) {
            self
        } else {
            other
        }
    }
}

/// Bitset of structural and lexical-scope effects present anywhere inside an expression.
///
/// Forms a join-semilattice under bitwise OR (`|`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct ExprEffects(u16);

impl ExprEffects {
    pub const EMPTY: Self = Self(0);
    /// References at least one local input column (`Expr::Column`).
    pub const COLUMN: Self = Self(1 << 0);
    /// References an enclosing query column (`Expr::OuterColumn`).
    pub const OUTER_REF: Self = Self(1 << 1);
    /// Contains an aggregate call (`Expr::Aggregate`).
    pub const AGGREGATE: Self = Self(1 << 2);
    /// Contains a nested subquery (`ScalarSubquery`, `Exists`, `InSubquery`).
    pub const SUBQUERY: Self = Self(1 << 3);
    /// Contains a set-returning / row-multiplying call (`ScalarFunc::Unnest`).
    pub const SET_RETURNING: Self = Self(1 << 4);
    /// Contains internal sampling priority (`ScalarFunc::SamplePriority`).
    pub const SAMPLE_PRIORITY: Self = Self(1 << 5);
    /// Contains an explicit error-suppressing `Expr::Try` wrapper.
    pub const TRY: Self = Self(1 << 6);
    pub const EXTERNAL: Self = Self(1 << 7);

    /// Effects that disqualify an expression from being a plain local scalar.
    pub const NON_SCALAR: Self =
        Self(Self::OUTER_REF.0 | Self::AGGREGATE.0 | Self::SUBQUERY.0 | Self::SET_RETURNING.0);

    #[inline]
    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    #[inline]
    pub const fn contains(self, other: Self) -> bool {
        (self.0 & other.0) == other.0
    }

    #[inline]
    pub const fn intersects(self, other: Self) -> bool {
        (self.0 & other.0) != 0
    }

    #[inline]
    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    #[inline]
    pub const fn without(self, other: Self) -> Self {
        Self(self.0 & !other.0)
    }
}

impl BitOr for ExprEffects {
    type Output = Self;

    #[inline]
    fn bitor(self, rhs: Self) -> Self::Output {
        self.union(rhs)
    }
}

impl BitOrAssign for ExprEffects {
    #[inline]
    fn bitor_assign(&mut self, rhs: Self) {
        self.0 |= rhs.0;
    }
}

/// Complete orthogonal algebraic summary of an [`Expr`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct ExprProperties {
    pub volatility: Volatility,
    pub fallibility: Fallibility,
    pub effects: ExprEffects,
}

impl ExprProperties {
    /// Bottom element of the product lattice: immutable, infallible, zero effects.
    pub const PURE: Self = Self {
        volatility: Volatility::Immutable,
        fallibility: Fallibility::Infallible,
        effects: ExprEffects::EMPTY,
    };

    /// Least upper bound in the product lattice `(Volatility, Fallibility, ExprEffects)`.
    #[inline]
    pub const fn join(self, other: Self) -> Self {
        Self {
            volatility: self.volatility.join(other.volatility),
            fallibility: self.fallibility.join(other.fallibility),
            effects: self.effects.union(other.effects),
        }
    }

    /// True when the expression contains no volatile or set-returning calls (including inside
    /// nested expression subqueries).
    #[inline]
    pub const fn is_deterministic(self) -> bool {
        !matches!(self.volatility, Volatility::Volatile)
            && !self.effects.contains(ExprEffects::SET_RETURNING)
    }

    /// True when the expression is a deterministic local scalar function of its input columns
    /// (no volatility, outer refs, aggregates, subqueries, or set-returning calls).
    #[inline]
    pub const fn is_deterministic_scalar(self) -> bool {
        !matches!(self.volatility, Volatility::Volatile)
            && !self.effects.intersects(ExprEffects::NON_SCALAR)
    }

    /// True when the expression is guaranteed not to error on valid values of its input types.
    #[inline]
    pub const fn is_infallible(self) -> bool {
        matches!(self.fallibility, Fallibility::Infallible)
    }

    /// True when the expression can safely be speculated onto additional rows (e.g. pushed
    /// below a join, evaluated ahead of a short-circuit filter, or hoisted across cardinality
    /// changes) without introducing errors, changing volatile draws, or altering
    /// scope/multiplicity.
    #[inline]
    pub const fn can_speculate(self) -> bool {
        self.is_deterministic_scalar()
            && self.is_infallible()
            && !self.effects.contains(ExprEffects::EXTERNAL)
    }

    /// True when identical expressions within one query can safely be deduplicated via CSE
    /// (`ExprKey`). Deterministic aggregates and outer references may share keys when their
    /// scope matches; volatile functions, nested subqueries, and set-returning calls never
    /// share keys.
    #[inline]
    pub const fn can_cse(self) -> bool {
        self.is_deterministic()
            && !self
                .effects
                .intersects(ExprEffects::SUBQUERY.union(ExprEffects::EXTERNAL))
    }

    /// True when the expression can safely be reordered or deduplicated inside associative /
    /// commutative chains without altering short-circuit errors, volatility, or subquery semantics.
    #[inline]
    pub const fn can_reorder(self) -> bool {
        self.can_speculate()
    }

    /// True when the expression depends on no columns, scope, or volatile/stable state and can
    /// be folded to a constant (caller still handles any fallibility during evaluation).
    #[inline]
    pub const fn can_constant_fold(self) -> bool {
        matches!(self.volatility, Volatility::Immutable)
            && !self.effects.intersects(
                ExprEffects::COLUMN
                    .union(ExprEffects::NON_SCALAR)
                    .union(ExprEffects::EXTERNAL),
            )
    }

    /// True when the expression's volatility (including nested expression subqueries) permits
    /// cross-query result caching. Correlated outer references (`OUTER_REF`) are deterministic
    /// relative to their enclosing query.
    #[inline]
    pub const fn can_cache_result(self) -> bool {
        matches!(self.volatility, Volatility::Immutable)
    }
}

impl LogicalPlan {
    /// Worst-case evaluation volatility across every expression in this relational tree
    /// (including nested expression subqueries, window expressions, join keys, and CTEs).
    #[stacksafe]
    pub fn volatility(&self) -> Volatility {
        let mut vol = Volatility::Immutable;
        let _ = self.try_visit(&mut |node| -> Result<(), ()> {
            let _ = node.try_for_each_expression(|expr| -> Result<(), ()> {
                vol = vol.join(expr.intrinsic_properties().volatility);
                if vol == Volatility::Volatile {
                    Err(())
                } else {
                    Ok(())
                }
            });
            if vol == Volatility::Volatile {
                Err(())
            } else {
                Ok(())
            }
        });
        vol
    }
}

struct TotalityCtx<'a, F> {
    schema: Option<&'a Schema>,
    outer_in_scope: bool,
    scalar_is_total: &'a F,
    bounds: Option<(bool, Option<ColBound<'a>>)>,
}

impl<'a, F: Fn(ScalarFunc) -> bool> TotalityCtx<'a, F> {
    fn ty(&self, expr: &Expr) -> DataType {
        let t = expr.get_type();
        if let Some(s) = self.schema
            && (t == DataType::Null || matches!(expr, Expr::Column { .. }))
        {
            return expr.data_type(s).unwrap_or(DataType::Null);
        }
        t
    }

    fn bounded(&self, expr: &Expr) -> bool {
        self.schema.zip(self.bounds).is_some_and(|(s, (dec, cb))| {
            crate::properties::expr_numeric_bound(expr, s, dec, &|i| cb.and_then(|f| f(i)))
                .is_some()
        })
    }

    fn cast_is_total(&self, expr: &Expr, dest: &DataType) -> bool {
        let src = self.ty(expr);
        use DataType::*;
        // Null is also the placeholder for an unresolved column. Only trust
        // it when the input schema confirms the type or the value is literal.
        src.widens_to(dest)
            || (src == Null
                && self
                    .schema
                    .is_some_and(|s| matches!(expr.data_type(s), Ok(Null))))
            || matches!(
                (&src, dest),
                (TimestampMicros, Date32 | Int64)
                    | (Date32, Int32 | Int64)
                    | (Int32, Date32)
                    | (Int64, TimestampMicros)
                    | (Boolean, Float32 | Float64)
            )
            || (src == Boolean && dest.is_integer())
            || (*dest == Utf8
                && (src.is_numeric() || matches!(src, Boolean | Date32 | TimestampMicros)))
            || (src.is_numeric() && *dest == DataType::Float64)
            || matches!(expr, Expr::Literal(v) if v.is_null()
                || (src.is_numeric() && dest.is_numeric() && v.cast_to(dest).is_ok()))
    }
}

#[stacksafe]
fn fold_properties<F: Fn(ScalarFunc) -> bool>(
    expr: &Expr,
    totality: Option<&TotalityCtx<'_, F>>,
) -> ExprProperties {
    let mut props = match expr {
        Expr::Column { .. } => ExprProperties {
            volatility: Volatility::Immutable,
            fallibility: Fallibility::Infallible,
            effects: ExprEffects::COLUMN,
        },
        Expr::Literal(_) => ExprProperties::PURE,
        Expr::OuterColumn { .. } => ExprProperties {
            volatility: Volatility::Immutable,
            fallibility: if totality.is_some_and(|ctx| ctx.outer_in_scope) {
                Fallibility::Infallible
            } else {
                Fallibility::Fallible
            },
            effects: ExprEffects::OUTER_REF,
        },
        Expr::ScalarSubquery(plan) | Expr::Exists { subquery: plan, .. } => ExprProperties {
            volatility: plan.volatility(),
            fallibility: Fallibility::Fallible,
            effects: ExprEffects::SUBQUERY,
        },
        Expr::InSubquery {
            expr: lhs,
            subquery,
            ..
        } => {
            let lhs_props = fold_properties(lhs, totality);
            lhs_props.join(ExprProperties {
                volatility: subquery.volatility(),
                fallibility: Fallibility::Fallible,
                effects: ExprEffects::SUBQUERY,
            })
        }
        Expr::Try(inner) => {
            // `Try` is an algebraic effect handler: it discharges runtime fallibility when no
            // subquery or out-of-scope outer reference is nested inside, while preserving
            // volatility and structural/scope effects unchanged.
            let mut inner_props = fold_properties(inner, totality);
            inner_props.effects |= ExprEffects::TRY;
            let handled = totality.is_some_and(|ctx| {
                !inner_props.effects.contains(ExprEffects::SUBQUERY)
                    && (ctx.outer_in_scope || !inner_props.effects.contains(ExprEffects::OUTER_REF))
            });
            inner_props.fallibility = if handled {
                Fallibility::Infallible
            } else {
                Fallibility::Fallible
            };
            inner_props
        }
        Expr::IsNull(inner) | Expr::IsNotNull(inner) | Expr::TryCast { expr: inner, .. } => {
            fold_properties(inner, totality)
        }
        Expr::UnaryExpr {
            op, expr: inner, ..
        } => {
            let mut inner_props = fold_properties(inner, totality);
            match op {
                UnaryOp::Not | UnaryOp::BitNot => {}
                UnaryOp::Neg => {
                    inner_props.fallibility = Fallibility::Fallible;
                }
            }
            inner_props
        }
        Expr::Cast {
            expr: inner,
            data_type,
        } => {
            let mut inner_props = fold_properties(inner, totality);
            if let Some(ctx) = totality {
                let total = (ctx.cast_is_total(inner, data_type) && inner_props.is_infallible())
                    || ctx.bounded(expr);
                inner_props.fallibility = if total {
                    Fallibility::Infallible
                } else {
                    Fallibility::Fallible
                };
            }
            inner_props
        }
        Expr::BinaryExpr {
            left,
            op,
            right,
            data_type,
        } => {
            let mut combined =
                fold_properties(left, totality).join(fold_properties(right, totality));
            if let Some(ctx) = totality {
                let total = if matches!(op, BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul)
                    && ctx.bounded(expr)
                {
                    true
                } else if combined.is_infallible() {
                    binary_op_is_total(ctx, left, *op, right, data_type)
                } else {
                    false
                };
                combined.fallibility = if total {
                    Fallibility::Infallible
                } else {
                    Fallibility::Fallible
                };
            }
            combined
        }
        Expr::Between {
            expr: target,
            low,
            high,
            ..
        } => {
            let mut combined = fold_properties(target, totality)
                .join(fold_properties(low, totality))
                .join(fold_properties(high, totality));
            if let Some(ctx) = totality {
                let value = ctx.ty(target);
                let total = combined.is_infallible()
                    && [low, high].into_iter().all(|bound| {
                        let bound_ty = ctx.ty(bound);
                        bound_ty == value || (bound_ty.is_numeric() && value.is_numeric())
                    });
                combined.fallibility = if total {
                    Fallibility::Infallible
                } else {
                    Fallibility::Fallible
                };
            }
            combined
        }
        Expr::InList {
            expr: target, list, ..
        } => {
            let mut combined = fold_properties(target, totality);
            for item in list {
                combined = combined.join(fold_properties(item, totality));
            }
            if let Some(ctx) = totality {
                let value = ctx.ty(target);
                let total = combined.is_infallible()
                    && list.iter().all(|item| {
                        let t = ctx.ty(item);
                        t == value || t == DataType::Null || (t.is_numeric() && value.is_numeric())
                    });
                combined.fallibility = if total {
                    Fallibility::Infallible
                } else {
                    Fallibility::Fallible
                };
            }
            combined
        }
        Expr::Case {
            operand,
            when_then,
            else_expr,
            ..
        } => {
            let mut combined = operand
                .as_deref()
                .map_or(ExprProperties::PURE, |op| fold_properties(op, totality));
            for (when, then) in when_then {
                combined = combined
                    .join(fold_properties(when, totality))
                    .join(fold_properties(then, totality));
            }
            if let Some(else_e) = else_expr.as_deref() {
                combined = combined.join(fold_properties(else_e, totality));
            }
            if let Some(ctx) = totality {
                let when_type = operand
                    .as_deref()
                    .map_or(DataType::Boolean, |op| ctx.ty(op));
                let output = ctx.ty(expr);
                let total = combined.is_infallible()
                    && when_then
                        .iter()
                        .all(|(w, t)| ctx.ty(w) == when_type && ctx.cast_is_total(t, &output))
                    && else_expr
                        .as_deref()
                        .is_none_or(|e| ctx.cast_is_total(e, &output));
                combined.fallibility = if total {
                    Fallibility::Infallible
                } else {
                    Fallibility::Fallible
                };
            }
            combined
        }
        Expr::ExternalScalar { udf, args } => args.iter().fold(
            ExprProperties {
                volatility: udf.volatility,
                fallibility: udf.fallibility,
                effects: ExprEffects::EXTERNAL,
            },
            |props, arg| props.join(fold_properties(arg, totality)),
        ),
        Expr::ScalarFunction { func, args, .. } => {
            let mut combined = ExprProperties {
                volatility: func.volatility(),
                fallibility: Fallibility::Infallible,
                effects: func.effects(),
            };
            for arg in args {
                combined = combined.join(fold_properties(arg, totality));
            }
            if let Some(ctx) = totality {
                let total =
                    combined.is_infallible() && scalar_call_is_total(ctx, expr, *func, args);
                combined.fallibility = if total {
                    Fallibility::Infallible
                } else {
                    Fallibility::Fallible
                };
            }
            combined
        }
        Expr::Aggregate {
            func,
            args,
            order_by,
            filter,
            ..
        } => {
            let mut combined = ExprProperties {
                volatility: Volatility::Immutable,
                fallibility: Fallibility::Infallible,
                effects: ExprEffects::AGGREGATE,
            };
            for child in args
                .iter()
                .chain(filter.as_deref())
                .chain(order_by.iter().map(|s| &s.expr))
            {
                combined = combined.join(fold_properties(child, totality));
            }
            if let Some(ctx) = totality {
                let agg_total = func
                    .accumulation_is_infallible(&ctx.ty(expr), args.first().map(|arg| ctx.ty(arg)));
                combined.fallibility = if combined.is_infallible() && agg_total {
                    Fallibility::Infallible
                } else {
                    Fallibility::Fallible
                };
            }
            combined
        }
    };
    if totality.is_none() {
        props.fallibility = Fallibility::Fallible;
    }
    props
}

impl AggFunc {
    /// Whether valid inputs can be accumulated and finalized without error.
    /// The caller checks argument, filter and ordering expressions separately.
    pub fn accumulation_is_infallible(self, output: &DataType, input: Option<DataType>) -> bool {
        match self {
            Self::Count
            | Self::Min
            | Self::Max
            | Self::AnyValue
            | Self::BoolAnd
            | Self::BoolOr
            | Self::ArgMax
            | Self::ArgMin
            | Self::ArrayAgg
            | Self::BitAndAgg
            | Self::BitOrAgg
            | Self::BitXorAgg => true,
            Self::Sum => {
                *output == DataType::Float64
                    || matches!(
                        (input, output),
                        (Some(DataType::Decimal(p, in_s)), DataType::Decimal(38, out_s))
                            if p <= 18 && in_s == *out_s
                    )
            }
            Self::Avg | Self::StddevSamp => matches!(
                input,
                Some(DataType::Int32 | DataType::Int64 | DataType::Float32 | DataType::Float64)
            ),
            _ => false,
        }
    }
}

fn binary_op_is_total<F: Fn(ScalarFunc) -> bool>(
    ctx: &TotalityCtx<'_, F>,
    left: &Expr,
    op: BinaryOp,
    right: &Expr,
    data_type: &DataType,
) -> bool {
    let a = ctx.ty(left);
    let b = ctx.ty(right);
    let untyped_null =
        |expr: &Expr| matches!(expr, Expr::Literal(ScalarValue::Null(DataType::Null)));
    if op.is_comparison() || op.is_distinct_comparison() {
        a == b || (a.is_numeric() && b.is_numeric()) || untyped_null(left) || untyped_null(right)
    } else if op.is_logical() {
        (a == DataType::Boolean || untyped_null(left))
            && (b == DataType::Boolean || untyped_null(right))
    } else {
        let native = crate::decimal::arithmetic_type(&a, op, &b);
        let output_matches = *data_type == DataType::Null || Some(data_type) == native.as_ref();
        output_matches
            && match op {
                BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul => matches!(
                    native,
                    Some(DataType::Float32 | DataType::Float64 | DataType::Decimal(1..=37, _))
                ),
                BinaryOp::IntDiv if matches!(native, Some(DataType::Decimal(..))) => {
                    match (crate::decimal::parts(&a), &native, right) {
                        (
                            Some((p @ 1..=38, sx)),
                            Some(DataType::Decimal(q, s)),
                            Expr::Literal(v),
                        ) => {
                            let limit = 10_i128.pow(u32::from(p)) - 1;
                            crate::decimal::coefficient(v).is_some_and(|denominator| {
                                crate::decimal::fixed_arithmetic(
                                    (limit, sx),
                                    op,
                                    denominator,
                                    *q,
                                    *s,
                                )
                                .is_ok()
                            })
                        }
                        _ => false,
                    }
                }
                BinaryOp::Div if native == Some(DataType::Float64) => {
                    matches!(right, Expr::Literal(v) if matches!(
                        v.cast_to(&DataType::Float64),
                        Ok(ScalarValue::Float64(n)) if n.is_finite() && n != 0.0
                    ))
                }
                BinaryOp::IntDiv | BinaryOp::Mod
                    if native.as_ref().is_some_and(DataType::is_integer) =>
                {
                    matches!(right, Expr::Literal(v) if v.as_integer().is_some_and(|x| x != 0 && x != -1))
                }
                BinaryOp::BitAnd | BinaryOp::BitOr | BinaryOp::BitXor => a.is_integer() && a == b,
                _ => false,
            }
    }
}

fn scalar_call_is_total<F: Fn(ScalarFunc) -> bool>(
    ctx: &TotalityCtx<'_, F>,
    expr: &Expr,
    func: ScalarFunc,
    args: &[Expr],
) -> bool {
    let total = (ctx.scalar_is_total)(func)
        && (func != ScalarFunc::Coalesce || {
            let output = ctx.ty(expr);
            args.iter().all(|arg| ctx.cast_is_total(arg, &output))
        });
    let literal_total = match (func, args) {
        (ScalarFunc::DatePart, [Expr::Literal(ScalarValue::Utf8(unit)), date])
            if ctx.ty(date) == DataType::Date32 =>
        {
            TemporalUnit::parse(unit).is_some()
                || ["isodow", "dow", "dayofweek", "doy", "dayofyear"]
                    .iter()
                    .any(|p| unit.trim().eq_ignore_ascii_case(p))
        }
        (ScalarFunc::DateTrunc, [Expr::Literal(ScalarValue::Utf8(unit)), date])
            if ctx.ty(date) == DataType::Date32 && ctx.ty(expr) == DataType::Date32 =>
        {
            TemporalUnit::parse(unit).is_some_and(|u| {
                u == TemporalUnit::Day
                    || (u.is_calendar()
                        && matches!(date, Expr::Cast { expr: inner, .. } if ctx.ty(inner) == DataType::TimestampMicros))
            })
        }
        (ScalarFunc::JsonExtractScalar, [value, Expr::Literal(ScalarValue::Utf8(path))])
            if ctx.ty(value) == DataType::Variant =>
        {
            crate::VariantPath::parse_strict_json_path(path).is_ok()
        }
        _ => false,
    };
    total
        || literal_total
        || (matches!(func, ScalarFunc::Length | ScalarFunc::OctetLength)
            && matches!(args, [Expr::Literal(v)] if match v {
                ScalarValue::Binary(bytes) => i32::try_from(bytes.len()).is_ok(),
                ScalarValue::Utf8(text) => i32::try_from(text.len()).is_ok(),
                ScalarValue::Null(_) => true,
                _ => false,
            }))
        || (func == ScalarFunc::Like
            && crate::expr::like_pattern_is_total(args)
            && args.iter().all(|arg| ctx.ty(arg) == DataType::Utf8))
        || (matches!(
            func,
            ScalarFunc::ArrayElement
                | ScalarFunc::ArraySlice
                | ScalarFunc::VariantGetField
                | ScalarFunc::VariantGetFieldStr
        ) && args
            .first()
            .is_some_and(|arg| matches!(ctx.ty(arg), DataType::Variant | DataType::Null)))
        || (matches!(
            func,
            ScalarFunc::VariantGet
                | ScalarFunc::VariantGetStr
                | ScalarFunc::JsonExtract
                | ScalarFunc::JsonExtractString
        ) && args
            .first()
            .is_some_and(|arg| matches!(ctx.ty(arg), DataType::Variant | DataType::Null))
            && args.get(1).is_some_and(|key| match key {
                Expr::Literal(ScalarValue::Utf8(path)) => crate::VariantPath::parse(path).is_ok(),
                _ => ctx.ty(key).is_integer() || ctx.ty(key) == DataType::Null,
            }))
}

impl Expr {
    /// Derives intrinsic (schema-free) volatility and structural/scope effects in a single
    /// exhaustive bottom-up fold (including volatility of nested expression subqueries).
    ///
    /// Fallibility is set conservatively to [`Fallibility::Fallible`] because proving totality
    /// requires type/registry context; use [`Expr::properties_with`] (or
    /// `goose_function::expr_properties`) when totality is needed.
    pub fn intrinsic_properties(&self) -> ExprProperties {
        type ScalarTotalFn = fn(ScalarFunc) -> bool;
        let no_totality: Option<&TotalityCtx<'_, ScalarTotalFn>> = None;
        fold_properties(self, no_totality)
    }

    /// Derives the complete [`ExprProperties`] — volatility, totality, and structural/scope
    /// effects — in a single exhaustive bottom-up algebraic fold.
    pub fn properties_with(
        &self,
        schema: Option<&Schema>,
        outer_in_scope: bool,
        scalar_is_total: &impl Fn(ScalarFunc) -> bool,
        bounds: Option<(bool, Option<ColBound<'_>>)>,
    ) -> ExprProperties {
        let ctx = TotalityCtx {
            schema,
            outer_in_scope,
            scalar_is_total,
            bounds,
        };
        fold_properties(self, Some(&ctx))
    }
}
