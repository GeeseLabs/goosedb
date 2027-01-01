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

use crate::expr::AggFunc;
use crate::expr::BinaryOp;
use crate::expr::Expr;
use crate::expr::ScalarFunc;
use crate::expr::UnaryOp;
use crate::types::ColumnId;
use crate::types::DataType;
use crate::types::Field;
use crate::types::ScalarValue;

macro_rules! expr_bin_methods {
    ($($method:ident => $op:ident),* $(,)?) => {
        impl Expr {
            $(
                pub fn $method(self, other: Expr) -> Expr {
                    binary(self, BinaryOp::$op, other)
                }
            )*
        }
    };
}

macro_rules! expr_arith_ops {
    ($($method:ident, $Trait:ident => $op:ident);* $(;)?) => {
        #[expect(
            clippy::should_implement_trait,
            reason = "Fluent expression builders also implement all five std::ops traits below"
        )]
        impl Expr {
            $(
                pub fn $method(self, other: Expr) -> Expr {
                    binary(self, BinaryOp::$op, other)
                }
            )*
        }

        $(
            impl std::ops::$Trait for Expr {
                type Output = Expr;
                fn $method(self, rhs: Expr) -> Expr {
                    Expr::$method(self, rhs)
                }
            }
        )*
    };
}

expr_bin_methods! {
    eq => Eq,
    neq => NotEq,
    lt => Lt,
    lte => LtEq,
    gt => Gt,
    gte => GtEq,
    and => And,
    or => Or,
}

expr_arith_ops! {
    add, Add => Add;
    sub, Sub => Sub;
    mul, Mul => Mul;
    div, Div => Div;
    rem, Rem => Mod;
}

impl std::ops::Neg for Expr {
    type Output = Expr;
    fn neg(self) -> Expr {
        unary(UnaryOp::Neg, self)
    }
}

pub fn col(name: impl Into<String>) -> Expr {
    col_with_id(ColumnId::UNBOUND, None, name, DataType::Null)
}

pub fn col_typed(qualifier: Option<String>, name: impl Into<String>, data_type: DataType) -> Expr {
    col_with_id(ColumnId::UNBOUND, qualifier, name, data_type)
}

pub fn col_with_id(
    id: ColumnId,
    qualifier: Option<String>,
    name: impl Into<String>,
    data_type: DataType,
) -> Expr {
    Expr::Column {
        id,
        qualifier,
        name: name.into(),
        data_type,
    }
}

pub fn col_ref(field: &Field) -> Expr {
    col_with_id(
        field.column_id(),
        None,
        field.name.clone(),
        field.data_type.clone(),
    )
}

#[cfg(feature = "test-utils")]
pub fn qualified_col(qualifier: impl Into<String>, name: impl Into<String>) -> Expr {
    col_with_id(
        ColumnId::UNBOUND,
        Some(qualifier.into()),
        name,
        DataType::Null,
    )
}

pub fn lit(val: impl Into<ScalarValue>) -> Expr {
    Expr::Literal(val.into())
}

pub fn binary(left: Expr, op: BinaryOp, right: Expr) -> Expr {
    let data_type = if op.is_comparison() || op.is_logical() || op.is_distinct_comparison() {
        DataType::Boolean
    } else {
        let lt = left.get_type();
        let rt = right.get_type();
        if lt != DataType::Null && rt != DataType::Null {
            crate::decimal::arithmetic_type(&lt, op, &rt).unwrap_or(DataType::Null)
        } else {
            DataType::Null
        }
    };
    Expr::BinaryExpr {
        left: Box::new(left),
        op,
        right: Box::new(right),
        data_type,
    }
}

pub fn unary(op: UnaryOp, expr: Expr) -> Expr {
    let data_type = match op {
        UnaryOp::Not => DataType::Boolean,
        UnaryOp::Neg | UnaryOp::BitNot => expr.get_type(),
    };
    Expr::UnaryExpr {
        op,
        expr: Box::new(expr),
        data_type,
    }
}

pub fn cast(expr: Expr, data_type: DataType) -> Expr {
    Expr::Cast {
        expr: Box::new(expr),
        data_type,
    }
}

pub fn try_cast(expr: Expr, data_type: DataType) -> Expr {
    Expr::TryCast {
        expr: Box::new(expr),
        data_type,
    }
}

fn agg_expr(func: AggFunc, args: Vec<Expr>, distinct: bool, data_type: DataType) -> Expr {
    Expr::Aggregate {
        func,
        args,
        order_by: Vec::new(),
        distinct,
        ignore_nulls: false,
        limit: None,
        filter: None,
        data_type,
    }
}

pub(crate) fn sum_output_type(arg_type: DataType) -> DataType {
    match arg_type {
        DataType::Decimal(_, s) => DataType::Decimal(38, s),
        dt if dt.is_signed_integer() => DataType::Int64,
        dt if dt.is_unsigned_integer() => DataType::UInt64,
        DataType::Float32 | DataType::Float64 => DataType::Float64,
        other => other,
    }
}

pub fn sum(expr: Expr) -> Expr {
    let data_type = sum_output_type(expr.get_type());
    agg_expr(AggFunc::Sum, vec![expr], false, data_type)
}

pub fn count(expr: Expr) -> Expr {
    agg_expr(AggFunc::Count, vec![expr], false, DataType::Int64)
}

pub fn count_distinct(expr: Expr) -> Expr {
    agg_expr(AggFunc::Count, vec![expr], true, DataType::Int64)
}

pub fn count_star() -> Expr {
    agg_expr(AggFunc::Count, vec![], false, DataType::Int64)
}

pub fn min(expr: Expr) -> Expr {
    let data_type = expr.get_type();
    agg_expr(AggFunc::Min, vec![expr], false, data_type)
}

pub fn max(expr: Expr) -> Expr {
    let data_type = expr.get_type();
    agg_expr(AggFunc::Max, vec![expr], false, data_type)
}

pub fn avg(expr: Expr) -> Expr {
    agg_expr(AggFunc::Avg, vec![expr], false, DataType::Float64)
}

fn temporal_unit_output(unit: Option<&Expr>, input: DataType) -> DataType {
    if input == DataType::Date32
        && matches!(
            unit,
            Some(Expr::Literal(ScalarValue::Utf8(s)))
                if crate::types::TemporalUnit::parse(s)
                    .is_some_and(crate::types::TemporalUnit::is_calendar)
        )
    {
        DataType::Date32
    } else {
        DataType::TimestampMicros
    }
}

pub(crate) fn round_decimal_scale(args: &[Expr], s: i8) -> i8 {
    match args.get(1) {
        None => 0,
        Some(Expr::Literal(ScalarValue::Int64(n))) => (*n).clamp(0, i64::from(s)) as i8,
        Some(Expr::UnaryExpr {
            op: UnaryOp::Neg,
            expr,
            ..
        }) if matches!(expr.as_ref(), Expr::Literal(ScalarValue::Int64(_))) => 0,
        _ => s,
    }
}

pub(crate) fn scalar_result_type(func: ScalarFunc, args: &[Expr]) -> DataType {
    match func {
        ScalarFunc::Upper
        | ScalarFunc::Chr
        | ScalarFunc::Lower
        | ScalarFunc::Substring
        | ScalarFunc::Concat
        | ScalarFunc::ConcatStrict
        | ScalarFunc::ToJson
        | ScalarFunc::VariantGetStr
        | ScalarFunc::VariantGetFieldStr
        | ScalarFunc::JsonExtractString
        | ScalarFunc::JsonExtractScalar
        | ScalarFunc::VariantTypeof
        | ScalarFunc::Strftime
        | ScalarFunc::Trim
        | ScalarFunc::Ltrim
        | ScalarFunc::Rtrim
        | ScalarFunc::Replace
        | ScalarFunc::Translate
        | ScalarFunc::SplitPart
        | ScalarFunc::Lpad
        | ScalarFunc::Rpad
        | ScalarFunc::Left
        | ScalarFunc::Right
        | ScalarFunc::Reverse
        | ScalarFunc::Repeat
        | ScalarFunc::ConcatWs
        | ScalarFunc::RegexpExtract
        | ScalarFunc::RegexpReplace
        | ScalarFunc::TypeOf
        | ScalarFunc::Hex
        | ScalarFunc::Md5
        | ScalarFunc::Sha256
        | ScalarFunc::Base64Encode
        | ScalarFunc::Uuid
        | ScalarFunc::UuidV7
        | ScalarFunc::ArrayToString
        | ScalarFunc::CurrentSetting => DataType::Utf8,
        ScalarFunc::Unhex | ScalarFunc::Base64Decode | ScalarFunc::TryBase64Decode => {
            DataType::Binary
        }
        ScalarFunc::Unnest
        | ScalarFunc::ParseJson
        | ScalarFunc::TryParseJson
        | ScalarFunc::VariantGet
        | ScalarFunc::VariantGetField
        | ScalarFunc::JsonExtract
        | ScalarFunc::ArrayElement
        | ScalarFunc::ArraySlice
        | ScalarFunc::StringSplit
        | ScalarFunc::GenerateSeries
        | ScalarFunc::Range
        | ScalarFunc::MakeMap
        | ScalarFunc::MakeArray
        | ScalarFunc::ObjectKeys
        | ScalarFunc::JsonObject
        | ScalarFunc::JsonSet
        | ScalarFunc::JsonRemove
        | ScalarFunc::StripNullValues
        | ScalarFunc::ArrayConcat
        | ScalarFunc::ArrayCompact
        | ScalarFunc::ArrayDistinct
        | ScalarFunc::ArraySort => DataType::Variant,
        ScalarFunc::SamplePriority
        | ScalarFunc::ArrayLength
        | ScalarFunc::ArrayPosition
        | ScalarFunc::DateDiff
        | ScalarFunc::DatePart
        | ScalarFunc::Strpos
        | ScalarFunc::EpochMs
        | ScalarFunc::Xxhash64
        | ScalarFunc::WidthBucket => DataType::Int64,
        ScalarFunc::Length
        | ScalarFunc::Ascii
        | ScalarFunc::OctetLength
        | ScalarFunc::ExtractYear
        | ScalarFunc::ExtractMonth
        | ScalarFunc::ExtractDay
        | ScalarFunc::Sign => DataType::Int32,
        ScalarFunc::Like
        | ScalarFunc::IsNullValue
        | ScalarFunc::StartsWith
        | ScalarFunc::EndsWith
        | ScalarFunc::Contains
        | ScalarFunc::RegexpMatches
        | ScalarFunc::IsNan
        | ScalarFunc::IsInf
        | ScalarFunc::JsonValid
        | ScalarFunc::ArrayContains
        | ScalarFunc::ArraysOverlap
        | ScalarFunc::QuantifiedArray => DataType::Boolean,
        ScalarFunc::ExtractEpoch
        | ScalarFunc::Power
        | ScalarFunc::Sqrt
        | ScalarFunc::Exp
        | ScalarFunc::Ln
        | ScalarFunc::Log10
        | ScalarFunc::Log2
        | ScalarFunc::Log
        | ScalarFunc::Div0
        | ScalarFunc::Random
        | ScalarFunc::Cbrt
        | ScalarFunc::Pi
        | ScalarFunc::Sin
        | ScalarFunc::Cos
        | ScalarFunc::Tan
        | ScalarFunc::Asin
        | ScalarFunc::Acos
        | ScalarFunc::Atan
        | ScalarFunc::Atan2
        | ScalarFunc::Degrees
        | ScalarFunc::Radians => DataType::Float64,
        ScalarFunc::ToDate | ScalarFunc::MakeDate | ScalarFunc::LastDay => DataType::Date32,
        ScalarFunc::Strptime
        | ScalarFunc::TryStrptime
        | ScalarFunc::DateParse
        | ScalarFunc::FromUnixtime
        | ScalarFunc::ConvertTimezone
        | ScalarFunc::ToTimestamp
        | ScalarFunc::MakeTimestamp => DataType::TimestampMicros,
        ScalarFunc::DateBin => DataType::TimestampMicros,
        ScalarFunc::TimeBucket
            if args
                .get(3)
                .is_some_and(|origin| origin.get_type() == DataType::TimestampMicros) =>
        {
            DataType::TimestampMicros
        }
        ScalarFunc::TimeBucket => temporal_unit_output(
            args.first(),
            args.get(2).map_or(DataType::Null, Expr::get_type),
        ),
        ScalarFunc::DateTrunc if args.len() == 3 => DataType::TimestampMicros,
        ScalarFunc::DateAdd | ScalarFunc::DateTrunc => {
            let input = if func == ScalarFunc::DateAdd { 2 } else { 1 };
            temporal_unit_output(
                args.first(),
                args.get(input).map_or(DataType::Null, Expr::get_type),
            )
        }
        ScalarFunc::ZeroIfNull => match args.first().map(Expr::get_type) {
            Some(DataType::Null) | None => DataType::Int64,
            Some(dt) => dt,
        },
        ScalarFunc::Abs | ScalarFunc::NullIf | ScalarFunc::NullIfZero => {
            args.first().map(Expr::get_type).unwrap_or(DataType::Null)
        }
        ScalarFunc::Floor | ScalarFunc::Ceil | ScalarFunc::Trunc => {
            match args.first().map(Expr::get_type) {
                Some(DataType::Decimal(p, _)) => DataType::Decimal(p, 0),
                Some(dt) => dt,
                None => DataType::Null,
            }
        }
        ScalarFunc::Greatest | ScalarFunc::Least => args
            .iter()
            .map(Expr::get_type)
            .find(|t| *t != DataType::Null)
            .unwrap_or(DataType::Null),
        ScalarFunc::Round => match args.first().map(Expr::get_type) {
            Some(DataType::Decimal(p, s)) => DataType::Decimal(p, round_decimal_scale(args, s)),
            Some(dt) => dt,
            None => DataType::Null,
        },
        ScalarFunc::Coalesce => {
            let mut out = DataType::Null;
            for a in args {
                let t = a.get_type();
                if t != DataType::Null {
                    out = if out == DataType::Null {
                        t
                    } else {
                        DataType::super_type(&out, &t).unwrap_or(DataType::Null)
                    };
                }
            }
            out
        }
    }
}

pub fn scalar_fn(func: ScalarFunc, args: Vec<Expr>) -> Expr {
    Expr::ScalarFunction {
        data_type: scalar_result_type(func, &args),
        func,
        args,
    }
}

pub fn is_null(expr: Expr) -> Expr {
    Expr::IsNull(Box::new(expr))
}

pub fn is_not_null(expr: Expr) -> Expr {
    Expr::IsNotNull(Box::new(expr))
}

/// Flatten AND nodes in evaluation order, leaving all other subtrees intact.
fn conjuncts<T>(expr: T, split: impl Fn(&mut T) -> Option<(T, T)>) -> Vec<T> {
    let mut out = Vec::new();
    let mut pending = Vec::new();
    let mut current = expr;
    loop {
        while let Some((left, right)) = split(&mut current) {
            pending.push(right);
            current = left;
        }
        out.push(current);
        let Some(next) = pending.pop() else {
            return out;
        };
        current = next;
    }
}

pub fn split_conjunction(expr: Expr) -> Vec<Expr> {
    conjuncts(expr, |e| match e {
        Expr::BinaryExpr {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => Some((left.take(), right.take())),
        _ => None,
    })
}

/// Borrow the terms of a conjunction from left to right without copying subtrees.
pub fn split_conjunction_ref(expr: &Expr) -> Vec<&Expr> {
    conjuncts(expr, |e| match *e {
        Expr::BinaryExpr {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => Some((left.as_ref(), right.as_ref())),
        _ => None,
    })
}

pub fn combine_conjunction(exprs: Vec<Expr>) -> Option<Expr> {
    exprs.into_iter().reduce(|acc, e| acc.and(e))
}
