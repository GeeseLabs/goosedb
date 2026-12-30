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

use crate::expr::Expr;
use crate::types::ColumnId;
use crate::types::DataType;
use crate::types::Field;
use crate::types::ScalarValue;

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub enum BinaryOp {
    Add,
    Sub,
    Mul,
    Div,
    IntDiv,
    Mod,
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    And,
    Or,
    BitAnd,
    BitOr,
    BitXor,
    ShiftLeft,
    ShiftRight,
    IsDistinctFrom,
    IsNotDistinctFrom,
}

impl BinaryOp {
    pub fn is_comparison(self) -> bool {
        matches!(
            self,
            BinaryOp::Eq
                | BinaryOp::NotEq
                | BinaryOp::Lt
                | BinaryOp::LtEq
                | BinaryOp::Gt
                | BinaryOp::GtEq
        )
    }

    pub fn is_distinct_comparison(self) -> bool {
        matches!(self, Self::IsDistinctFrom | Self::IsNotDistinctFrom)
    }

    pub fn is_arithmetic(self) -> bool {
        matches!(
            self,
            BinaryOp::Add
                | BinaryOp::Sub
                | BinaryOp::Mul
                | BinaryOp::Div
                | BinaryOp::IntDiv
                | BinaryOp::Mod
        )
    }

    pub fn is_bitwise(self) -> bool {
        matches!(
            self,
            Self::BitAnd | Self::BitOr | Self::BitXor | Self::ShiftLeft | Self::ShiftRight
        )
    }

    pub fn is_logical(self) -> bool {
        matches!(self, BinaryOp::And | BinaryOp::Or)
    }

    pub fn flip_comparison(self) -> Option<BinaryOp> {
        match self {
            BinaryOp::Eq => Some(BinaryOp::Eq),
            BinaryOp::NotEq => Some(BinaryOp::NotEq),
            BinaryOp::Lt => Some(BinaryOp::Gt),
            BinaryOp::LtEq => Some(BinaryOp::GtEq),
            BinaryOp::Gt => Some(BinaryOp::Lt),
            BinaryOp::GtEq => Some(BinaryOp::LtEq),
            _ => None,
        }
    }
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub enum UnaryOp {
    Not,
    Neg,
    BitNot,
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub enum AggFunc {
    Count,
    Sum,
    Min,
    Max,
    Avg,
    StddevSamp,
    /// STDDEV_SAMP with exact numeric origins in the partial state.
    StddevSampCentered,
    StddevPop,
    VarSamp,
    VarPop,
    Corr,
    CovarPop,
    CovarSamp,

    AnyValue,
    BoolAnd,
    BoolOr,
    ArgMax,
    ArgMin,
    StringAgg,
    ArrayAgg,
    JsonObjectAgg,
    ApproxCountDistinct,
    ApproxPercentile,
    ApproxQuantiles,
    BitAndAgg,
    BitOrAgg,
    BitXorAgg,
    Median,
    PercentileCont,
    PercentileDisc,
    Mode,
    /// Quantile estimate whose partial states merge to the same bits in any order.
    ApproxQuantile,
    SkewnessSamp,
    SkewnessPop,
    KurtosisSamp,
    KurtosisPop,
}

impl AggFunc {
    pub fn accepts_order_by(self) -> bool {
        matches!(
            self,
            Self::ArrayAgg | Self::StringAgg | Self::Mode | Self::PercentileDisc
        )
    }

    pub fn supports_ignore_nulls(self) -> bool {
        matches!(self, Self::ArrayAgg | Self::JsonObjectAgg)
    }

    pub fn supports_limit(self) -> bool {
        matches!(self, Self::ArrayAgg)
    }

    pub fn uses_higher_moments(self) -> bool {
        matches!(
            self,
            Self::SkewnessSamp | Self::SkewnessPop | Self::KurtosisSamp | Self::KurtosisPop
        )
    }

    pub fn uses_moments(self) -> bool {
        self.uses_higher_moments()
            || matches!(
                self,
                Self::StddevSampCentered
                    | Self::StddevPop
                    | Self::VarSamp
                    | Self::VarPop
                    | Self::Corr
                    | Self::CovarPop
                    | Self::CovarSamp
            )
    }
    pub fn uses_pairs(self) -> bool {
        matches!(self, Self::Corr | Self::CovarPop | Self::CovarSamp)
    }
    /// Ordered-set aggregates operate on exactly their WITHIN GROUP sort key.
    pub fn valid_ordered_set(self, args: &[Expr], order: &[crate::SortExpr]) -> bool {
        let argc = match self {
            Self::Mode => 1,
            Self::PercentileDisc => 2,
            _ => return true,
        };
        args.len() == argc && matches!(order, [sort] if sort.expr == args[0])
    }

    pub fn is_holistic(self) -> bool {
        matches!(
            self,
            Self::Median | Self::PercentileCont | Self::PercentileDisc | Self::Mode
        )
    }

    pub fn is_extended(self) -> bool {
        !matches!(
            self,
            Self::Count | Self::Sum | Self::Min | Self::Max | Self::Avg | Self::StddevSamp
        )
    }

    pub fn partial_width(self) -> usize {
        if matches!(self, Self::ArgMax | Self::ArgMin | Self::StringAgg) {
            2
        } else {
            1
        }
    }
}

macro_rules! scalar_functions {
    ($($variant:ident => $name:literal),+ $(,)?) => {
        #[derive(
            Debug,
            Clone,
            Copy,
            PartialEq,
            Eq,
            Hash,
            rkyv::Archive,
            rkyv::Serialize,
            rkyv::Deserialize,
        )]
        pub enum ScalarFunc { $($variant),+ }

        impl ScalarFunc {
            /// Every scalar function, in declaration order.
            pub const ALL: &'static [Self] = &[$(Self::$variant),+];

            pub const fn name(self) -> &'static str {
                match self { $(Self::$variant => $name),+ }
            }

            /// Looks up a canonical IR name, including internal functions.
            pub fn from_name(name: &str) -> Option<Self> {
                match name { $($name => Some(Self::$variant),)+ _ => None }
            }
        }
    };
}

impl ScalarFunc {
    /// Evaluation stability in the `Immutable < Stable < Volatile` lattice.
    ///
    /// Note that `UNNEST` is `Immutable` with [`crate::ExprEffects::SET_RETURNING`] rather than
    /// `Volatile`, keeping volatility orthogonal to set-returning multiplicity.
    pub const fn volatility(self) -> crate::Volatility {
        match self {
            Self::SamplePriority | Self::Uuid | Self::UuidV7 | Self::Random => {
                crate::Volatility::Volatile
            }
            Self::Unnest
            | Self::Upper
            | Self::Lower
            | Self::Length
            | Self::Abs
            | Self::Coalesce
            | Self::ExtractYear
            | Self::Substring
            | Self::Concat
            | Self::ConcatStrict
            | Self::Like
            | Self::Round
            | Self::NullIf
            | Self::DateAdd
            | Self::ExtractMonth
            | Self::ExtractDay
            | Self::ParseJson
            | Self::TryParseJson
            | Self::ToJson
            | Self::VariantGet
            | Self::VariantGetStr
            | Self::VariantGetField
            | Self::VariantGetFieldStr
            | Self::JsonExtract
            | Self::JsonExtractString
            | Self::DateParse
            | Self::FromUnixtime
            | Self::JsonExtractScalar
            | Self::VariantTypeof
            | Self::MakeArray
            | Self::MakeMap
            | Self::ArrayElement
            | Self::ArraySlice
            | Self::StringSplit
            | Self::GenerateSeries
            | Self::Range
            | Self::TypeOf
            | Self::DateBin
            | Self::TimeBucket
            | Self::ArrayLength
            | Self::ObjectKeys
            | Self::IsNullValue
            | Self::DateTrunc
            | Self::DateDiff
            | Self::DatePart
            | Self::ExtractEpoch
            | Self::Strftime
            | Self::Strptime
            | Self::TryStrptime
            | Self::Trim
            | Self::Ltrim
            | Self::Rtrim
            | Self::Replace
            | Self::SplitPart
            | Self::StartsWith
            | Self::EndsWith
            | Self::Contains
            | Self::Strpos
            | Self::Lpad
            | Self::Rpad
            | Self::Reverse
            | Self::Left
            | Self::Right
            | Self::Repeat
            | Self::ConcatWs
            | Self::RegexpMatches
            | Self::RegexpExtract
            | Self::RegexpReplace
            | Self::Floor
            | Self::Ceil
            | Self::Trunc
            | Self::Power
            | Self::Sqrt
            | Self::Exp
            | Self::Ln
            | Self::Log10
            | Self::Log2
            | Self::Log
            | Self::Sign
            | Self::Greatest
            | Self::Least
            | Self::Ascii
            | Self::Chr
            | Self::OctetLength
            | Self::Hex
            | Self::Unhex
            | Self::ConvertTimezone
            | Self::ToDate
            | Self::ToTimestamp
            | Self::EpochMs
            | Self::MakeDate
            | Self::MakeTimestamp
            | Self::LastDay
            | Self::Xxhash64
            | Self::Md5
            | Self::Sha256
            | Self::Base64Encode
            | Self::Base64Decode
            | Self::TryBase64Decode
            | Self::Div0
            | Self::ZeroIfNull
            | Self::NullIfZero
            | Self::Cbrt
            | Self::Pi
            | Self::Sin
            | Self::Cos
            | Self::Tan
            | Self::Asin
            | Self::Acos
            | Self::Atan
            | Self::Atan2
            | Self::Degrees
            | Self::Radians
            | Self::IsNan
            | Self::IsInf
            | Self::WidthBucket
            | Self::JsonObject
            | Self::JsonSet
            | Self::JsonRemove
            | Self::StripNullValues
            | Self::JsonValid
            | Self::ArrayContains
            | Self::ArrayPosition
            | Self::ArrayConcat
            | Self::ArrayCompact
            | Self::ArrayDistinct
            | Self::ArraySort
            | Self::ArrayToString
            | Self::ArraysOverlap
            | Self::QuantifiedArray => crate::Volatility::Immutable,
        }
    }

    /// Structural effects carried by this scalar function (orthogonal to volatility).
    pub const fn effects(self) -> crate::ExprEffects {
        match self {
            Self::Unnest => crate::ExprEffects::SET_RETURNING,
            Self::SamplePriority => crate::ExprEffects::SAMPLE_PRIORITY,
            _ => crate::ExprEffects::EMPTY,
        }
    }

    /// Returns true when repeated evaluations with identical argument values are guaranteed
    /// to yield identical outputs and scalar multiplicity (neither volatile nor set-returning).
    pub const fn is_deterministic(self) -> bool {
        !matches!(self.volatility(), crate::Volatility::Volatile)
            && !self.effects().contains(crate::ExprEffects::SET_RETURNING)
    }

    /// Single source of truth for whether this scalar function never raises a runtime error on
    /// valid typed inputs (independent of argument fallibility, which callers check separately).
    ///
    /// Both [`crate::Expr::is_infallible`] and the `goose-function` builtin registry derive from
    /// this exhaustive table so `goose-ir`, `goose-function`, and `goose-optimizer` never drift.
    pub const fn is_total(self) -> bool {
        match self {
            Self::Ascii
            | Self::Coalesce
            | Self::ExtractYear
            | Self::ExtractMonth
            | Self::ExtractDay
            | Self::ExtractEpoch
            | Self::EpochMs
            | Self::TryStrptime
            | Self::Xxhash64
            | Self::Md5
            | Self::Sha256
            | Self::TryBase64Decode
            | Self::Uuid
            | Self::UuidV7
            | Self::TypeOf
            | Self::Trim
            | Self::Ltrim
            | Self::Rtrim
            | Self::SplitPart
            | Self::StartsWith
            | Self::EndsWith
            | Self::Contains
            | Self::Strpos
            | Self::Left
            | Self::Right
            | Self::Reverse
            | Self::Substring
            | Self::Exp
            | Self::Div0
            | Self::ZeroIfNull
            | Self::NullIfZero
            | Self::Random
            | Self::Cbrt
            | Self::Pi
            | Self::Sin
            | Self::Cos
            | Self::Tan
            | Self::Atan
            | Self::Atan2
            | Self::Degrees
            | Self::Radians
            | Self::IsNan
            | Self::IsInf
            | Self::Sign
            | Self::Greatest
            | Self::Least
            | Self::TryParseJson
            | Self::VariantTypeof
            | Self::ArrayLength
            | Self::IsNullValue
            | Self::JsonValid => true,
            Self::Upper
            | Self::Lower
            | Self::Length
            | Self::OctetLength
            | Self::Chr
            | Self::Hex
            | Self::Unhex
            | Self::Abs
            | Self::DateBin
            | Self::TimeBucket
            | Self::DateAdd
            | Self::DateTrunc
            | Self::DateDiff
            | Self::DatePart
            | Self::Strftime
            | Self::Strptime
            | Self::DateParse
            | Self::FromUnixtime
            | Self::ConvertTimezone
            | Self::ToDate
            | Self::ToTimestamp
            | Self::MakeDate
            | Self::MakeTimestamp
            | Self::LastDay
            | Self::Base64Encode
            | Self::Base64Decode
            | Self::JsonExtractScalar
            | Self::StringSplit
            | Self::GenerateSeries
            | Self::Range
            | Self::Replace
            | Self::Lpad
            | Self::Rpad
            | Self::Repeat
            | Self::ConcatWs
            | Self::RegexpMatches
            | Self::RegexpExtract
            | Self::RegexpReplace
            | Self::Floor
            | Self::Ceil
            | Self::Trunc
            | Self::Power
            | Self::Sqrt
            | Self::Ln
            | Self::Log10
            | Self::Log2
            | Self::Log
            | Self::Asin
            | Self::Acos
            | Self::WidthBucket
            | Self::Unnest
            | Self::Round
            | Self::Concat
            | Self::ConcatStrict
            | Self::Like
            | Self::NullIf
            | Self::ParseJson
            | Self::ToJson
            | Self::ArrayElement
            | Self::ArraySlice
            | Self::VariantGet
            | Self::VariantGetStr
            | Self::VariantGetField
            | Self::VariantGetFieldStr
            | Self::JsonExtract
            | Self::JsonExtractString
            | Self::SamplePriority
            | Self::MakeMap
            | Self::MakeArray
            | Self::ObjectKeys
            | Self::JsonObject
            | Self::JsonSet
            | Self::JsonRemove
            | Self::StripNullValues
            | Self::ArrayContains
            | Self::ArrayPosition
            | Self::ArrayConcat
            | Self::ArrayCompact
            | Self::ArrayDistinct
            | Self::ArraySort
            | Self::ArrayToString
            | Self::ArraysOverlap
            | Self::QuantifiedArray => false,
        }
    }
}

scalar_functions! {
    Upper => "UPPER",
    Lower => "LOWER",
    Length => "LENGTH",
    Abs => "ABS",
    Coalesce => "COALESCE",
    ExtractYear => "EXTRACT_YEAR",
    Substring => "SUBSTRING",
    Concat => "CONCAT",
    ConcatStrict => "||",
    Like => "LIKE",
    Round => "ROUND",
    NullIf => "NULLIF",
    DateAdd => "DATE_ADD",
    ExtractMonth => "EXTRACT_MONTH",
    ExtractDay => "EXTRACT_DAY",
    ParseJson => "PARSE_JSON",
    TryParseJson => "TRY_PARSE_JSON",
    ToJson => "TO_JSON",
    VariantGet => "VARIANT_GET",
    VariantGetStr => "VARIANT_GET_STR",
    VariantGetField => "VARIANT_GET_FIELD",
    VariantGetFieldStr => "VARIANT_GET_FIELD_STR",
    JsonExtract => "JSON_EXTRACT",
    JsonExtractString => "JSON_EXTRACT_STRING",
    DateParse => "DATE_PARSE",
    FromUnixtime => "FROM_UNIXTIME",
    JsonExtractScalar => "JSON_EXTRACT_SCALAR",
    VariantTypeof => "VARIANT_TYPEOF",
    SamplePriority => "SAMPLE_PRIORITY",
    MakeArray => "MAKE_ARRAY",
    MakeMap => "MAP",
    ArrayElement => "ARRAY_ELEMENT",
    ArraySlice => "ARRAY_SLICE",
    StringSplit => "STRING_SPLIT",
    GenerateSeries => "GENERATE_SERIES",
    Range => "RANGE",
    TypeOf => "TYPEOF",
    DateBin => "DATE_BIN",
    TimeBucket => "TIME_BUCKET",
    ArrayLength => "ARRAY_LENGTH",
    ObjectKeys => "OBJECT_KEYS",
    IsNullValue => "IS_NULL_VALUE",
    DateTrunc => "DATE_TRUNC",
    DateDiff => "DATE_DIFF",
    DatePart => "DATE_PART",
    ExtractEpoch => "EXTRACT_EPOCH",
    Strftime => "STRFTIME",
    Strptime => "STRPTIME",
    TryStrptime => "TRY_STRPTIME",
    Trim => "TRIM",
    Ltrim => "LTRIM",
    Rtrim => "RTRIM",
    Replace => "REPLACE",
    SplitPart => "SPLIT_PART",
    StartsWith => "STARTS_WITH",
    EndsWith => "ENDS_WITH",
    Contains => "CONTAINS",
    Strpos => "STRPOS",
    Lpad => "LPAD",
    Rpad => "RPAD",
    Reverse => "REVERSE",
    Left => "LEFT",
    Right => "RIGHT",
    Repeat => "REPEAT",
    ConcatWs => "CONCAT_WS",
    RegexpMatches => "REGEXP_MATCHES",
    RegexpExtract => "REGEXP_EXTRACT",
    RegexpReplace => "REGEXP_REPLACE",
    Floor => "FLOOR",
    Ceil => "CEIL",
    Trunc => "TRUNC",
    Power => "POWER",
    Sqrt => "SQRT",
    Exp => "EXP",
    Ln => "LN",
    Log10 => "LOG10",
    Log2 => "LOG2",
    Log => "LOG",
    Sign => "SIGN",
    Greatest => "GREATEST",
    Least => "LEAST",
    Unnest => "UNNEST",
    OctetLength => "OCTET_LENGTH",
    Hex => "HEX",
    Unhex => "UNHEX",
    ConvertTimezone => "CONVERT_TIMEZONE",
    ToDate => "TO_DATE",
    ToTimestamp => "TO_TIMESTAMP",
    EpochMs => "EPOCH_MS",
    MakeDate => "MAKE_DATE",
    MakeTimestamp => "MAKE_TIMESTAMP",
    LastDay => "LAST_DAY",
    Xxhash64 => "XXHASH64",
    Md5 => "MD5",
    Sha256 => "SHA256",
    Base64Encode => "BASE64_ENCODE",
    Base64Decode => "BASE64_DECODE",
    TryBase64Decode => "TRY_BASE64_DECODE",
    Uuid => "UUID",
    UuidV7 => "UUID_V7",
    Div0 => "DIV0",
    ZeroIfNull => "ZEROIFNULL",
    NullIfZero => "NULLIFZERO",
    Random => "RANDOM",
    Cbrt => "CBRT",
    Pi => "PI",
    Sin => "SIN",
    Cos => "COS",
    Tan => "TAN",
    Asin => "ASIN",
    Acos => "ACOS",
    Atan => "ATAN",
    Atan2 => "ATAN2",
    Degrees => "DEGREES",
    Radians => "RADIANS",
    IsNan => "IS_NAN",
    IsInf => "IS_INF",
    WidthBucket => "WIDTH_BUCKET",
    JsonObject => "JSON_OBJECT",
    JsonSet => "JSON_SET",
    JsonRemove => "JSON_REMOVE",
    StripNullValues => "STRIP_NULL_VALUES",
    JsonValid => "JSON_VALID",
    ArrayContains => "ARRAY_CONTAINS",
    ArrayPosition => "ARRAY_POSITION",
    ArrayConcat => "ARRAY_CONCAT",
    ArrayCompact => "ARRAY_COMPACT",
    ArrayDistinct => "ARRAY_DISTINCT",
    ArraySort => "ARRAY_SORT",
    ArrayToString => "ARRAY_TO_STRING",
    ArraysOverlap => "ARRAYS_OVERLAP",
    Ascii => "ASCII",
    Chr => "CHR",
    QuantifiedArray => "QUANTIFIED_ARRAY",
}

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

pub(super) fn round_decimal_scale(args: &[Expr], s: i8) -> i8 {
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

pub(super) fn scalar_result_type(func: ScalarFunc, args: &[Expr]) -> DataType {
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
        | ScalarFunc::ArrayToString => DataType::Utf8,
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
