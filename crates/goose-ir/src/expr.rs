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

pub mod decimal;
mod ops;
mod walk;

use std::hash::Hash;
use std::hash::Hasher;

pub use ops::*;
use stacksafe::stacksafe;
pub(crate) use walk::DropWorklist;
pub(crate) use walk::expr_children;
pub(crate) use walk::impl_expr_walk;

use crate::IrError;
use crate::types::ColumnId;
use crate::types::DataType;
use crate::types::Field;
use crate::types::ScalarValue;
use crate::types::Schema;
use crate::types::TemporalUnit;

#[derive(Debug, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(
    serialize_bounds(
        __S: rkyv::ser::Writer + rkyv::ser::Allocator,
        __S::Error: rkyv::rancor::Source,
    ),
    deserialize_bounds(
        __D::Error: rkyv::rancor::Source,
    ),
    bytecheck(bounds(
        __C: rkyv::validation::ArchiveContext,
        __C::Error: rkyv::rancor::Source,
    ))
)]
pub enum Expr {
    /// Resolved lexical reference. Depth one denotes the immediately enclosing query.
    OuterColumn {
        id: ColumnId,
        qualifier: Option<String>,
        name: String,
        data_type: DataType,
        nullable: bool,
        depth: usize,
    },
    ScalarSubquery(#[rkyv(with = crate::rkyv_ext::UnserializableLogical)] Box<crate::LogicalPlan>),
    Exists {
        #[rkyv(with = crate::rkyv_ext::UnserializableLogical)]
        subquery: Box<crate::LogicalPlan>,
        negated: bool,
    },
    InSubquery {
        comparison: BinaryOp,
        #[rkyv(omit_bounds)]
        expr: Box<Expr>,
        #[rkyv(with = crate::rkyv_ext::UnserializableLogical)]
        subquery: Box<crate::LogicalPlan>,
        negated: bool,
    },
    Column {
        id: ColumnId,
        qualifier: Option<String>,
        name: String,
        data_type: DataType,
    },
    Literal(ScalarValue),
    BinaryExpr {
        #[rkyv(omit_bounds)]
        left: Box<Expr>,
        op: BinaryOp,
        #[rkyv(omit_bounds)]
        right: Box<Expr>,
        data_type: DataType,
    },
    UnaryExpr {
        op: UnaryOp,
        #[rkyv(omit_bounds)]
        expr: Box<Expr>,
        data_type: DataType,
    },
    Cast {
        #[rkyv(omit_bounds)]
        expr: Box<Expr>,
        data_type: DataType,
    },
    TryCast {
        #[rkyv(omit_bounds)]
        expr: Box<Expr>,
        data_type: DataType,
    },
    Try(#[rkyv(omit_bounds)] Box<Expr>),
    Aggregate {
        func: AggFunc,
        #[rkyv(omit_bounds)]
        args: Vec<Expr>,
        #[rkyv(omit_bounds)]
        order_by: Vec<crate::SortExpr>,
        distinct: bool,
        ignore_nulls: bool,
        limit: Option<u64>,
        #[rkyv(omit_bounds)]
        filter: Option<Box<Expr>>,
        data_type: DataType,
    },
    ScalarFunction {
        func: ScalarFunc,
        #[rkyv(omit_bounds)]
        args: Vec<Expr>,
        data_type: DataType,
    },
    Case {
        #[rkyv(omit_bounds)]
        operand: Option<Box<Expr>>,
        #[rkyv(omit_bounds)]
        when_then: Vec<(Expr, Expr)>,
        #[rkyv(omit_bounds)]
        else_expr: Option<Box<Expr>>,
        data_type: DataType,
    },
    IsNull(#[rkyv(omit_bounds)] Box<Expr>),
    IsNotNull(#[rkyv(omit_bounds)] Box<Expr>),
    Between {
        #[rkyv(omit_bounds)]
        expr: Box<Expr>,
        negated: bool,
        #[rkyv(omit_bounds)]
        low: Box<Expr>,
        #[rkyv(omit_bounds)]
        high: Box<Expr>,
    },
    InList {
        #[rkyv(omit_bounds)]
        expr: Box<Expr>,
        #[rkyv(omit_bounds)]
        list: Vec<Expr>,
        negated: bool,
    },
}

fn col_identity_eq(
    ida: ColumnId,
    qa: &Option<String>,
    na: &str,
    idb: ColumnId,
    qb: &Option<String>,
    nb: &str,
) -> bool {
    if ida.is_bound() || idb.is_bound() {
        ida == idb
    } else {
        qa == qb && na == nb
    }
}

fn col_identity_hash<H: Hasher>(
    id: ColumnId,
    qualifier: &Option<String>,
    name: &str,
    state: &mut H,
) {
    if id.is_bound() {
        1u8.hash(state);
        id.hash(state);
    } else {
        0u8.hash(state);
        qualifier.hash(state);
        name.hash(state);
    }
}

// Generate an exhaustive field-wise clone while preserving stack growth on recursive edges.
macro_rules! impl_node_clone {
    ($ty:ident; $($tuple:ident),*; $($variant:ident { $($field:ident),+ }),*) => {
        impl Clone for $ty {
            #[stacksafe::stacksafe]
            fn clone(&self) -> Self {
                match self {
                    $(Self::$tuple(inner) => Self::$tuple(inner.clone()),)*
                    $(Self::$variant { $($field),+ } => Self::$variant {
                        $($field: $field.clone()),+
                    },)*
                }
            }
        }
    };
}

// Bound expressions cache the result type of operators. Untyped expressions share their shape.
macro_rules! impl_ir_clone {
    ($ty:ident $(, $result_type:ident)? $(; $located:ident, $json_cast:ident)?) => {
        $crate::expr::impl_node_clone! {
            $ty;
            ScalarSubquery, Literal, Try, IsNull, IsNotNull;
            $($located { expr, span }, $json_cast { expr, try_cast },)?
            OuterColumn { id, qualifier, name, data_type, nullable, depth },
            Exists { subquery, negated },
            InSubquery { expr, subquery, negated, comparison },
            Column { id, qualifier, name $(, $result_type)? },
            BinaryExpr { left, op, right $(, $result_type)? },
            UnaryExpr { op, expr $(, $result_type)? },
            Cast { expr, data_type },
            TryCast { expr, data_type },
            Aggregate { func, args, order_by, distinct, ignore_nulls, limit, filter $(, $result_type)? },
            ScalarFunction { func, args $(, $result_type)? },
            Case { operand, when_then, else_expr $(, $result_type)? },
            Between { expr, negated, low, high },
            InList { expr, list, negated }
        }
    };
}
pub(crate) use impl_ir_clone;
pub(crate) use impl_node_clone;

impl_ir_clone!(Expr, data_type);

// Equality and hashing must use the same semantic fields. Bound columns are identified
// by ID, and the result type cached on an operator is not part of its identity.
// Keep each field's existing hash order for consumers that fingerprint expressions.
macro_rules! impl_expr_identity {
    ($($tuple:ident),*; $($variant:ident { $($field:ident),+ } $(ignoring $cached:ident)?),*) => {
        impl PartialEq for Expr {
            #[stacksafe]
            fn eq(&self, other: &Self) -> bool {
                match self {
                    Self::Column { id, qualifier, name, .. } => matches!(other,
                        Self::Column { id: other_id, qualifier: q, name: n, .. }
                            if col_identity_eq(*id, qualifier, name, *other_id, q, n)),
                    Self::OuterColumn { id, qualifier, name, depth, .. } => matches!(other,
                        Self::OuterColumn { id: other_id, qualifier: q, name: n, depth: d, .. }
                            if depth == d && col_identity_eq(*id, qualifier, name, *other_id, q, n)),
                    // Equal decimal values can have different output types and text forms.
                    // Substitution (e.g. a GROUP BY key) must preserve the literal's type.
                    Self::Literal(ScalarValue::Decimal128(v, p, s)) => matches!(other,
                        Self::Literal(ScalarValue::Decimal128(w, q, t)) if (v, p, s) == (w, q, t)),
                    // SQL equality collapses signed zeros, but division observes the sign.
                    Self::Literal(ScalarValue::Float32(v)) => matches!(other,
                        Self::Literal(ScalarValue::Float32(w)) if v.to_bits() == w.to_bits()),
                    Self::Literal(ScalarValue::Float64(v)) => matches!(other,
                        Self::Literal(ScalarValue::Float64(w)) if v.to_bits() == w.to_bits()),
                    Self::Literal(left) => matches!(other, Self::Literal(right) if left == right),
                    $(Self::$tuple(left) => matches!(other, Self::$tuple(right) if left == right),)*
                    $(Self::$variant { $($field),+ $(, $cached: _)? } => {
                        let left = ($($field,)+);
                        matches!(other, Self::$variant { $($field),+ $(, $cached: _)? }
                            if left == ($($field,)+))
                    },)*
                }
            }
        }

        impl Hash for Expr {
            #[stacksafe]
            fn hash<H: Hasher>(&self, state: &mut H) {
                std::mem::discriminant(self).hash(state);
                match self {
                    Self::Column { id, qualifier, name, .. } => col_identity_hash(*id, qualifier, name, state),
                    Self::OuterColumn { id, qualifier, name, depth, .. } => {
                        col_identity_hash(*id, qualifier, name, state);
                        depth.hash(state);
                    }
                    Self::Literal(value) => {
                        value.hash(state);
                        match value {
                            ScalarValue::Decimal128(_, precision, scale) => (precision, scale).hash(state),
                            ScalarValue::Float32(v) => v.to_bits().hash(state),
                            ScalarValue::Float64(v) => v.to_bits().hash(state),
                            _ => {}
                        }
                    }
                    $(Self::$tuple(inner) => inner.hash(state),)*
                    $(Self::$variant { $($field),+ $(, $cached: _)? } => { $($field.hash(state);)+ },)*
                }
            }
        }
    };
}

impl_expr_identity! {
    ScalarSubquery, Try, IsNull, IsNotNull;
    Exists { subquery, negated },
    InSubquery { expr, subquery, negated, comparison },
    BinaryExpr { left, op, right } ignoring data_type,
    UnaryExpr { op, expr } ignoring data_type,
    Cast { expr, data_type },
    TryCast { expr, data_type },
    Aggregate { order_by, func, filter, args, distinct, ignore_nulls, limit } ignoring data_type,
    ScalarFunction { func, args } ignoring data_type,
    Case { operand, when_then, else_expr } ignoring data_type,
    Between { expr, negated, low, high },
    InList { expr, list, negated }
}

impl Eq for Expr {}

impl Default for Expr {
    fn default() -> Self {
        Self::Literal(ScalarValue::Null(DataType::Null))
    }
}

// LIKE has no implicit escape. With a single explicit escape character, only
// an unpaired escape at the very end of the pattern can make matching fail.
fn like_pattern_is_total(args: &[Expr]) -> bool {
    match args {
        [_, _] => true,
        [_, pattern, Expr::Literal(ScalarValue::Utf8(escape))] => {
            let mut chars = escape.chars();
            let Some(c) = chars.next() else { return true };
            chars.next().is_none()
                && matches!(pattern, Expr::Literal(ScalarValue::Utf8(p))
                if p.chars().rev().take_while(|&ch| ch == c).count().is_multiple_of(2))
        }
        _ => false,
    }
}

fn check_arg_types(args: &[Expr], schema: &Schema) -> Result<(), IrError> {
    for arg in args {
        arg.data_type(schema)?;
    }
    Ok(())
}

fn coerce_non_null(out: &mut DataType, next: DataType, context: &str) -> Result<(), IrError> {
    if next == DataType::Null {
        return Ok(());
    }
    if *out == DataType::Null {
        *out = next;
        return Ok(());
    }
    *out = DataType::coerce(out, &next).ok_or_else(|| {
        IrError::type_mismatch(format!("Incompatible types in {context}: {out} and {next}"))
    })?;
    Ok(())
}

impl Expr {
    /// Replaces `self` with a cheap null literal placeholder and returns the previous value.
    /// Useful when moving out of an `Expr` behind `&mut` (since `Expr` implements iterative
    /// `Drop`).
    pub fn take(&mut self) -> Self {
        std::mem::take(self)
    }

    /// Returns the resolved [`DataType`] of this expression in O(1) without a schema lookup.
    #[stacksafe]
    pub fn get_type(&self) -> DataType {
        match self {
            Expr::OuterColumn { data_type, .. }
            | Expr::Column { data_type, .. }
            | Expr::BinaryExpr { data_type, .. }
            | Expr::UnaryExpr { data_type, .. }
            | Expr::Cast { data_type, .. }
            | Expr::TryCast { data_type, .. }
            | Expr::Aggregate { data_type, .. }
            | Expr::ScalarFunction { data_type, .. }
            | Expr::Case { data_type, .. } => data_type.clone(),
            Expr::ScalarSubquery(plan) => plan
                .schema()
                .fields
                .first()
                .map(|f| f.data_type.clone())
                .unwrap_or(DataType::Null),
            Expr::Exists { .. }
            | Expr::InSubquery { .. }
            | Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::Between { .. }
            | Expr::InList { .. } => DataType::Boolean,
            Expr::Literal(v) => v.data_type(),
            Expr::Try(expr) => expr.get_type(),
        }
    }

    /// Literal object-member reads from the root outward. Only the final read may
    /// request text: formatting and reparsing an intermediate string is observable.
    pub fn exact_variant_path(&self) -> Option<(&Expr, Vec<String>, bool)> {
        use crate::variant::PathSegment;
        use crate::variant::VariantPath;
        let mut fields = Vec::new();
        let mut node = self;
        let mut text = false;
        while let Self::ScalarFunction { func, args, .. } = node {
            let [input, Self::Literal(ScalarValue::Utf8(key))] = args.as_slice() else {
                break;
            };
            let (exact, as_text) = match func {
                ScalarFunc::VariantGetField => (true, false),
                ScalarFunc::VariantGetFieldStr => (true, true),
                ScalarFunc::VariantGet | ScalarFunc::JsonExtract => (false, false),
                ScalarFunc::VariantGetStr | ScalarFunc::JsonExtractString => (false, true),
                _ => break,
            };
            if as_text && !fields.is_empty() {
                break;
            }
            if exact {
                fields.push(key.clone());
            } else {
                let Ok(path) = VariantPath::parse(key) else {
                    break;
                };
                if path.segments().is_empty()
                    || path
                        .segments()
                        .iter()
                        .any(|s| matches!(s, PathSegment::Index(_)))
                {
                    break;
                }
                fields.extend(path.segments().iter().rev().filter_map(|s| match s {
                    PathSegment::Field(name) => Some(name.clone()),
                    PathSegment::Index(_) => None,
                }));
            }
            text |= as_text;
            node = input;
        }
        fields.reverse();
        (!fields.is_empty()).then_some((node, fields, text))
    }

    /// Whether this expression is a pure deterministic scalar function of its input columns
    /// (excluding subqueries, outer references, aggregates, window functions, set-returning
    /// calls, and non-deterministic functions).
    #[stacksafe]
    pub fn is_deterministic_scalar(&self) -> bool {
        match self {
            Expr::Column { .. } | Expr::Literal(_) => true,
            Expr::UnaryExpr { expr, .. }
            | Expr::Cast { expr, .. }
            | Expr::TryCast { expr, .. }
            | Expr::Try(expr)
            | Expr::IsNull(expr)
            | Expr::IsNotNull(expr) => expr.is_deterministic_scalar(),
            Expr::BinaryExpr { left, right, .. } => {
                left.is_deterministic_scalar() && right.is_deterministic_scalar()
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                expr.is_deterministic_scalar()
                    && low.is_deterministic_scalar()
                    && high.is_deterministic_scalar()
            }
            Expr::InList { expr, list, .. } => {
                expr.is_deterministic_scalar() && list.iter().all(Expr::is_deterministic_scalar)
            }
            Expr::Case {
                operand,
                when_then,
                else_expr,
                ..
            } => {
                operand.as_deref().is_none_or(Expr::is_deterministic_scalar)
                    && when_then
                        .iter()
                        .all(|(w, t)| w.is_deterministic_scalar() && t.is_deterministic_scalar())
                    && else_expr
                        .as_deref()
                        .is_none_or(Expr::is_deterministic_scalar)
            }
            Expr::ScalarFunction { func, args, .. } => {
                func.is_deterministic() && args.iter().all(Expr::is_deterministic_scalar)
            }
            Expr::OuterColumn { .. }
            | Expr::ScalarSubquery(_)
            | Expr::Exists { .. }
            | Expr::InSubquery { .. }
            | Expr::Aggregate { .. } => false,
        }
    }

    /// Whether this bound expression can safely be evaluated on additional rows.
    /// Only expressions known to succeed for every value of their input types qualify.
    pub fn is_infallible(&self) -> bool {
        self.is_infallible_with(
            None,
            true,
            &|f| matches!(f, ScalarFunc::ExtractEpoch | ScalarFunc::TryStrptime),
            None,
        )
    }

    /// Proves totality of a bound expression. The input schema supplies column types when
    /// available. Set `outer_in_scope` only when evaluation preserves the enclosing query
    /// bindings. Pass `bounds` to discharge bounded integer/decimal arithmetic.
    #[stacksafe]
    pub fn is_infallible_with(
        &self,
        schema: Option<&Schema>,
        outer_in_scope: bool,
        scalar_is_total: &impl Fn(ScalarFunc) -> bool,
        bounds: Option<(bool, Option<crate::properties::ColBound<'_>>)>,
    ) -> bool {
        let safe = |e: &Expr| e.is_infallible_with(schema, outer_in_scope, scalar_is_total, bounds);
        let bounded = || {
            schema.zip(bounds).is_some_and(|(s, (dec, cb))| {
                crate::properties::expr_numeric_bound(self, s, dec, &|i| cb.and_then(|f| f(i)))
                    .is_some()
            })
        };
        let ty = |expr: &Expr| {
            let t = expr.get_type();
            if let Some(s) = schema
                && (t == DataType::Null || matches!(expr, Self::Column { .. }))
            {
                return expr.data_type(s).unwrap_or(DataType::Null);
            }
            t
        };
        let cast_is_total = |expr: &Expr, dest: &DataType| {
            let src = ty(expr);
            use DataType::*;
            // Null is also the placeholder for an unresolved column. Only trust
            // it when the input schema confirms the type or the value is literal.
            src.widens_to(dest)
                || (src == Null && schema.is_some_and(|s| matches!(expr.data_type(s), Ok(Null))))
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
                || matches!(expr, Self::Literal(v) if v.is_null()
                    || (src.is_numeric() && dest.is_numeric() && v.cast_to(dest).is_ok()))
        };
        match self {
            Self::Column { .. } | Self::Literal(_) => true,
            Self::OuterColumn { .. } => outer_in_scope,
            Self::Try(expr) => !expr.any_expr(&mut |node| {
                matches!(
                    node,
                    Self::ScalarSubquery(_) | Self::Exists { .. } | Self::InSubquery { .. }
                ) || (!outer_in_scope && matches!(node, Self::OuterColumn { .. }))
            }),
            Self::IsNull(expr)
            | Self::IsNotNull(expr)
            | Self::TryCast { expr, .. }
            | Self::UnaryExpr {
                op: UnaryOp::Not | UnaryOp::BitNot,
                expr,
                ..
            } => safe(expr),
            Self::Cast { expr, data_type } => {
                (cast_is_total(expr, data_type) && safe(expr)) || bounded()
            }
            Self::BinaryExpr {
                left,
                op,
                right,
                data_type,
            } => {
                if matches!(op, BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul) && bounded() {
                    return true;
                }
                let a = ty(left);
                let b = ty(right);
                let untyped_null =
                    |expr: &Expr| matches!(expr, Self::Literal(ScalarValue::Null(DataType::Null)));
                let total = if op.is_comparison() || op.is_distinct_comparison() {
                    a == b
                        || (a.is_numeric() && b.is_numeric())
                        || untyped_null(left)
                        || untyped_null(right)
                } else if op.is_logical() {
                    (a == DataType::Boolean || untyped_null(left))
                        && (b == DataType::Boolean || untyped_null(right))
                } else {
                    let native = crate::decimal::arithmetic_type(&a, *op, &b);
                    let output_matches =
                        *data_type == DataType::Null || Some(data_type) == native.as_ref();
                    output_matches
                        && match op {
                            BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul => matches!(
                                native,
                                Some(
                                    DataType::Float32
                                        | DataType::Float64
                                        | DataType::Decimal(1..=37, _)
                                )
                            ),
                            BinaryOp::IntDiv if matches!(native, Some(DataType::Decimal(..))) => {
                                match (crate::decimal::parts(&a), &native, right.as_ref()) {
                                    (
                                        Some((p @ 1..=38, sx)),
                                        Some(DataType::Decimal(q, s)),
                                        Self::Literal(v),
                                    ) => {
                                        // For a fixed divisor the largest input magnitude also
                                        // gives the largest output magnitude.
                                        let limit = 10_i128.pow(u32::from(p)) - 1;
                                        crate::decimal::coefficient(v).is_some_and(|denominator| {
                                            crate::decimal::fixed_arithmetic(
                                                (limit, sx),
                                                *op,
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
                                matches!(right.as_ref(), Self::Literal(v) if matches!(
                                    v.cast_to(&DataType::Float64),
                                    Ok(ScalarValue::Float64(n)) if n.is_finite() && n != 0.0
                                ))
                            }
                            BinaryOp::IntDiv | BinaryOp::Mod
                                if native.as_ref().is_some_and(DataType::is_integer) =>
                            {
                                matches!(right.as_ref(), Self::Literal(v) if v.as_integer().is_some_and(|x| x != 0 && x != -1))
                            }
                            BinaryOp::BitAnd | BinaryOp::BitOr | BinaryOp::BitXor => {
                                a.is_integer() && a == b
                            }
                            _ => false,
                        }
                };
                total && safe(left) && safe(right)
            }
            Self::Between {
                expr, low, high, ..
            } => {
                // BETWEEN evaluates two ordered comparisons; mixed numeric operands
                // use the same exact comparison path as >= and <=.
                let value = ty(expr);
                [low, high].into_iter().all(|bound| {
                    let bound_ty = ty(bound);
                    (bound_ty == value || (bound_ty.is_numeric() && value.is_numeric()))
                        && safe(bound)
                }) && safe(expr)
            }
            Self::InList { expr, list, .. } => {
                let value = ty(expr);
                safe(expr)
                    && list.iter().all(|item| {
                        let t = ty(item);
                        safe(item)
                            && (t == value
                                || t == DataType::Null
                                || (t.is_numeric() && value.is_numeric()))
                    })
            }
            Self::Case {
                operand,
                when_then,
                else_expr,
                ..
            } => {
                let when_type = operand.as_deref().map_or(DataType::Boolean, ty);
                let output = ty(self);
                let safe_result = |e: &Expr| safe(e) && cast_is_total(e, &output);
                operand.as_deref().is_none_or(safe)
                    && when_then
                        .iter()
                        .all(|(w, t)| safe(w) && ty(w) == when_type && safe_result(t))
                    && else_expr.as_deref().is_none_or(safe_result)
            }
            Self::ScalarFunction { func, args, .. } => {
                let total = scalar_is_total(*func)
                    && (*func != ScalarFunc::Coalesce || {
                        let output = ty(self);
                        args.iter().all(|arg| cast_is_total(arg, &output))
                    });
                let literal_total = match (func, args.as_slice()) {
                    (ScalarFunc::DatePart, [Self::Literal(ScalarValue::Utf8(unit)), date])
                        if ty(date) == DataType::Date32 =>
                    {
                        TemporalUnit::parse(unit).is_some()
                            || ["isodow", "dow", "dayofweek", "doy", "dayofyear"]
                                .iter()
                                .any(|p| unit.trim().eq_ignore_ascii_case(p))
                    }
                    (ScalarFunc::DateTrunc, [Self::Literal(ScalarValue::Utf8(unit)), date])
                        if ty(date) == DataType::Date32 && ty(self) == DataType::Date32 =>
                    {
                        // Earlier calendar boundaries can precede Date32::MIN.
                        // A timestamp converted to days has ample headroom.
                        TemporalUnit::parse(unit).is_some_and(|u| u == TemporalUnit::Day ||
                            (u.is_calendar() && matches!(date, Self::Cast { expr, .. } if ty(expr) == DataType::TimestampMicros)))
                    }
                    (
                        ScalarFunc::JsonExtractScalar,
                        [value, Self::Literal(ScalarValue::Utf8(path))],
                    ) if ty(value) == DataType::Variant => {
                        crate::VariantPath::parse_strict_json_path(path).is_ok()
                    }
                    _ => false,
                };
                (total
                    || literal_total
                    || (matches!(func, ScalarFunc::Length | ScalarFunc::OctetLength)
                        && matches!(args.as_slice(), [Self::Literal(v)] if match v {
                            ScalarValue::Binary(bytes) => i32::try_from(bytes.len()).is_ok(),
                            ScalarValue::Utf8(text) => i32::try_from(text.len()).is_ok(),
                            ScalarValue::Null(_) => true,
                            _ => false,
                        }))
                    || (*func == ScalarFunc::Like
                        && like_pattern_is_total(args)
                        && args.iter().all(|arg| ty(arg) == DataType::Utf8))
                    || (matches!(
                        func,
                        ScalarFunc::ArrayElement
                            | ScalarFunc::ArraySlice
                            | ScalarFunc::VariantGetField
                            | ScalarFunc::VariantGetFieldStr
                    ) && args
                        .first()
                        .is_some_and(|arg| matches!(ty(arg), DataType::Variant | DataType::Null)))
                    || (matches!(
                        func,
                        ScalarFunc::VariantGet
                            | ScalarFunc::VariantGetStr
                            | ScalarFunc::JsonExtract
                            | ScalarFunc::JsonExtractString
                    ) && args
                        .first()
                        .is_some_and(|arg| matches!(ty(arg), DataType::Variant | DataType::Null))
                        && args.get(1).is_some_and(|key| match key {
                            Self::Literal(ScalarValue::Utf8(path)) => {
                                crate::VariantPath::parse(path).is_ok()
                            }
                            _ => ty(key).is_integer() || ty(key) == DataType::Null,
                        })))
                    && args.iter().all(safe)
            }
            Self::Aggregate {
                func,
                args,
                order_by,
                data_type,
                filter,
                ..
            } => {
                let total = match func {
                    AggFunc::Count | AggFunc::Min | AggFunc::Max => true,
                    AggFunc::Sum => *data_type == DataType::Float64,
                    AggFunc::Avg | AggFunc::StddevSamp => args.first().is_some_and(|arg| {
                        matches!(
                            ty(arg),
                            DataType::Int32
                                | DataType::Int64
                                | DataType::Float32
                                | DataType::Float64
                        )
                    }),
                    _ => false,
                };
                total
                    && args
                        .iter()
                        .chain(filter.as_deref())
                        .chain(order_by.iter().map(|s| &s.expr))
                        .all(safe)
            }
            _ => false,
        }
    }

    #[stacksafe]
    pub fn data_type(&self, schema: &Schema) -> Result<DataType, IrError> {
        match self {
            Expr::OuterColumn { data_type, .. } => Ok(data_type.clone()),
            Expr::ScalarSubquery(plan) => match plan.schema().fields.as_slice() {
                [field] => Ok(field.data_type.clone()),
                _ => Err(IrError::invalid_sql("Scalar subquery requires one column")),
            },
            Expr::InSubquery { .. }
            | Expr::Exists { .. }
            | Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::Between { .. }
            | Expr::InList { .. } => Ok(DataType::Boolean),
            Expr::Column {
                id,
                qualifier,
                name,
                ..
            } => {
                let idx = schema
                    .resolve_column(*id, qualifier.as_deref(), name)
                    .ok_or_else(|| {
                        let full = match qualifier {
                            Some(q) => format!("{q}.{name}"),
                            None => name.clone(),
                        };
                        IrError::column_not_found(format!(
                            "Column '{full}' not found in schema: [{}]",
                            schema
                                .fields
                                .iter()
                                .map(|f| f.name.as_str())
                                .collect::<Vec<_>>()
                                .join(", ")
                        ))
                    })?;
                Ok(schema.field(idx).data_type.clone())
            }
            Expr::Literal(v) => Ok(v.data_type()),
            Expr::BinaryExpr {
                left,
                op,
                right,
                data_type,
            } => {
                let lt = left.data_type(schema)?;
                let rt = right.data_type(schema)?;
                if op.is_comparison() || op.is_logical() || op.is_distinct_comparison() {
                    Ok(DataType::Boolean)
                } else {
                    let native =
                        crate::decimal::arithmetic_type(&lt, *op, &rt).ok_or_else(|| {
                            IrError::type_mismatch(format!(
                                "Cannot apply binary op {op:?} to {lt:?} and {rt:?}"
                            ))
                        })?;
                    // Honor bound fixed-point decimal precision annotations matching the native
                    // scale (e.g. `UInt64 + Int64 -> Decimal(20, 0)` after operand coercion),
                    // matching `ExprCompiler` and `eval_binary`.
                    if matches!(
                        op,
                        BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Mod
                    ) && let (DataType::Decimal(dp, ds), DataType::Decimal(_, ns)) =
                        (data_type, &native)
                        && ds == ns
                        && crate::decimal::decimal_type((*dp).into(), (*ds).into()).is_ok()
                    {
                        return Ok(DataType::Decimal(*dp, *ds));
                    }
                    Ok(native)
                }
            }
            Expr::UnaryExpr { op, expr, .. } => match op {
                UnaryOp::Not => {
                    let _ = expr.data_type(schema)?;
                    Ok(DataType::Boolean)
                }
                UnaryOp::Neg | UnaryOp::BitNot => expr.data_type(schema),
            },
            Expr::Cast { expr, data_type } | Expr::TryCast { expr, data_type } => {
                let _ = expr.data_type(schema)?;
                Ok(data_type.clone())
            }
            Expr::Try(expr) => expr.data_type(schema),
            Expr::Aggregate {
                func,
                args,
                filter,
                order_by,
                data_type,
                ..
            } => {
                for key in order_by {
                    key.expr.data_type(schema)?;
                }
                if let Some(filter) = filter {
                    filter.data_type(schema)?;
                }
                match func {
                    AggFunc::Count => {
                        check_arg_types(args, schema)?;
                        Ok(DataType::Int64)
                    }
                    AggFunc::Sum => {
                        let arg_t = args
                            .first()
                            .ok_or_else(|| IrError::invalid_sql("SUM requires 1 argument"))?
                            .data_type(schema)?;
                        Ok(ops::sum_output_type(arg_t))
                    }
                    AggFunc::Min | AggFunc::Max => args
                        .first()
                        .ok_or_else(|| {
                            IrError::invalid_sql(format!("{func:?} requires 1 argument"))
                        })?
                        .data_type(schema),
                    AggFunc::Avg | AggFunc::StddevSamp => {
                        check_arg_types(args, schema)?;
                        Ok(DataType::Float64)
                    }
                    _ => {
                        check_arg_types(args, schema)?;
                        Ok(data_type.clone())
                    }
                }
            }
            Expr::ScalarFunction { func, args, .. } => match func {
                ScalarFunc::Round => {
                    let dt = args
                        .first()
                        .ok_or_else(|| IrError::invalid_sql("ROUND expects a number"))?
                        .data_type(schema)?;
                    if let DataType::Decimal(p, s) = dt {
                        Ok(DataType::Decimal(p, ops::round_decimal_scale(args, s)))
                    } else {
                        Ok(dt)
                    }
                }
                ScalarFunc::NullIf => args
                    .first()
                    .ok_or_else(|| IrError::invalid_sql("Missing argument"))?
                    .data_type(schema),
                ScalarFunc::Abs => args
                    .first()
                    .ok_or_else(|| IrError::invalid_sql("ABS requires 1 argument"))?
                    .data_type(schema),
                ScalarFunc::Coalesce => {
                    let mut out = DataType::Null;
                    for arg in args {
                        coerce_non_null(&mut out, arg.data_type(schema)?, "COALESCE")?;
                    }
                    Ok(out)
                }
                // These depend on the bound input types or unit, which may have
                // been supplied explicitly by the SQL or DataFrame binder.
                ScalarFunc::TimeBucket
                | ScalarFunc::DateTrunc
                | ScalarFunc::DateAdd
                | ScalarFunc::Floor
                | ScalarFunc::Ceil
                | ScalarFunc::Trunc
                | ScalarFunc::Greatest
                | ScalarFunc::Least => {
                    check_arg_types(args, schema)?;
                    Ok(self.get_type())
                }
                _ => {
                    check_arg_types(args, schema)?;
                    Ok(ops::scalar_result_type(*func, args))
                }
            },
            Expr::Case {
                operand,
                when_then,
                else_expr,
                ..
            } => {
                if let Some(op) = operand {
                    let _ = op.data_type(schema)?;
                }
                let mut out = DataType::Null;
                for (when_expr, then_expr) in when_then {
                    let _ = when_expr.data_type(schema)?;
                    coerce_non_null(&mut out, then_expr.data_type(schema)?, "CASE")?;
                }
                if let Some(el) = else_expr {
                    coerce_non_null(&mut out, el.data_type(schema)?, "CASE")?;
                }
                Ok(out)
            }
        }
    }

    #[stacksafe]
    pub fn nullable(&self, schema: &Schema) -> bool {
        match self {
            Expr::Exists { .. } | Expr::IsNull(_) | Expr::IsNotNull(_) => false,
            Expr::OuterColumn { nullable, .. } => *nullable,
            Expr::ScalarSubquery(_)
            | Expr::InSubquery { .. }
            | Expr::TryCast { .. }
            | Expr::Try(_) => true,
            Expr::Column {
                id,
                qualifier,
                name,
                ..
            } => schema
                .resolve_column(*id, qualifier.as_deref(), name)
                .map(|i| schema.field(i).nullable)
                .unwrap_or(true),
            Expr::Literal(v) => v.is_null(),
            Expr::BinaryExpr {
                left, op, right, ..
            } => match op {
                BinaryOp::Div | BinaryOp::IntDiv | BinaryOp::Mod => true,
                BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom => false,
                _ => left.nullable(schema) || right.nullable(schema),
            },
            Expr::UnaryExpr { expr, .. } => expr.nullable(schema),
            Expr::Cast { expr, data_type } => {
                expr.nullable(schema)
                    || (expr.get_type() == DataType::Variant && *data_type != DataType::Variant)
            }
            Expr::Aggregate { func, .. } => {
                !matches!(func, AggFunc::Count | AggFunc::ApproxCountDistinct)
            }
            Expr::ScalarFunction { func, args, .. } => match func {
                ScalarFunc::NullIf
                | ScalarFunc::NullIfZero
                | ScalarFunc::TryParseJson
                | ScalarFunc::TryStrptime
                | ScalarFunc::TryBase64Decode
                | ScalarFunc::VariantGet
                | ScalarFunc::VariantGetStr
                | ScalarFunc::VariantGetField
                | ScalarFunc::VariantGetFieldStr
                | ScalarFunc::JsonExtract
                | ScalarFunc::JsonExtractString
                | ScalarFunc::JsonExtractScalar
                | ScalarFunc::ArrayElement
                | ScalarFunc::ArraySlice
                | ScalarFunc::ArrayLength
                | ScalarFunc::ArrayPosition
                | ScalarFunc::ObjectKeys => true,
                ScalarFunc::MakeArray
                | ScalarFunc::JsonObject
                | ScalarFunc::Concat
                | ScalarFunc::TypeOf
                | ScalarFunc::Xxhash64
                | ScalarFunc::Uuid
                | ScalarFunc::UuidV7
                | ScalarFunc::Random
                | ScalarFunc::Pi
                | ScalarFunc::ZeroIfNull => false,
                ScalarFunc::Coalesce | ScalarFunc::Greatest | ScalarFunc::Least => {
                    args.iter().all(|a| a.nullable(schema))
                }
                ScalarFunc::ConcatWs => args.first().is_none_or(|sep| sep.nullable(schema)),
                _ => args.iter().any(|a| a.nullable(schema)),
            },
            Expr::Case {
                when_then,
                else_expr,
                ..
            } => {
                when_then.iter().any(|(_, v)| v.nullable(schema))
                    || else_expr.as_ref().is_none_or(|v| v.nullable(schema))
            }
            Expr::Between {
                expr, low, high, ..
            } => expr.nullable(schema) || low.nullable(schema) || high.nullable(schema),
            Expr::InList { expr, list, .. } => {
                expr.nullable(schema) || list.iter().any(|e| e.nullable(schema))
            }
        }
    }

    #[stacksafe]
    pub fn output_name(&self) -> String {
        match self {
            Expr::Column { name, .. } => name.clone(),
            Expr::Literal(v) => format!("{v}"),
            Expr::Aggregate {
                func,
                args,
                distinct,
                ignore_nulls,
                limit,
                order_by,
                filter,
                ..
            } => {
                if !order_by.is_empty() || *ignore_nulls || limit.is_some() {
                    return self.to_string();
                }
                let inputs = if args.is_empty() {
                    "*".to_owned()
                } else {
                    let names: Vec<_> = args.iter().map(Expr::output_name).collect();
                    let distinct = if *distinct { "DISTINCT " } else { "" };
                    format!("{distinct}{}", names.join(", "))
                };
                let mut name = format!("{func}({inputs})");
                if let Some(predicate) = filter {
                    use std::fmt::Write;
                    let _ = write!(name, " FILTER (WHERE {predicate})");
                }
                name
            }
            Expr::ScalarFunction { func, args, .. } => {
                let fname = func.to_string();
                let arg_s: Vec<String> = args.iter().map(|a| a.output_name()).collect();
                format!("{fname}({})", arg_s.join(", "))
            }
            _ => format!("{self}"),
        }
    }

    pub fn to_field(&self, schema: &Schema) -> Result<Field, IrError> {
        let mut field = Field::new(
            self.output_name(),
            self.data_type(schema)?,
            self.nullable(schema),
        );
        if let Expr::Column {
            id,
            qualifier,
            name,
            ..
        } = self
        {
            if id.is_bound() {
                field = field.with_id(*id);
            } else if let Some(idx) = schema.index_of_column(qualifier.as_deref(), name) {
                field = field.with_id_opt(schema.field(idx).id);
            }
        }
        Ok(field)
    }

    /// Derive a [`Field`] from this expression with an explicit output column name.
    pub fn to_named_field(
        &self,
        schema: &Schema,
        name: impl Into<String>,
    ) -> Result<Field, IrError> {
        let mut field = self.to_field(schema)?;
        field.name = name.into();
        Ok(field)
    }
}
