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

/// How SQL `NULL` arguments affect the output of a [`ScalarFunc`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ScalarNullBehavior {
    /// Returns `NULL` whenever any argument is `NULL`.
    Strict,
    /// Returns `NULL` iff every argument is `NULL` (`COALESCE`, `GREATEST`, `LEAST`).
    AllNull,
    /// Non-strict, partially strict, nullary, or set-returning.
    NonStrict,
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
            | Self::Translate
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
            | Self::QuantifiedArray
            | Self::CurrentSetting => crate::Volatility::Immutable,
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
            | Self::Translate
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
            | Self::QuantifiedArray
            | Self::CurrentSetting => false,
        }
    }

    /// Exhaustive, wildcard-free table of how SQL `NULL` arguments affect this scalar function.
    ///
    /// Serves as the single source of truth for outer-join null-rejection proofs so newly added
    /// scalar functions cannot silently drift out of sync.
    pub const fn null_behavior(self) -> ScalarNullBehavior {
        match self {
            Self::Coalesce | Self::Greatest | Self::Least => ScalarNullBehavior::AllNull,
            Self::Concat
            | Self::ConcatWs
            | Self::NullIf
            | Self::ZeroIfNull
            | Self::TypeOf
            | Self::Xxhash64
            | Self::MakeArray
            | Self::JsonObject
            | Self::JsonSet
            | Self::QuantifiedArray
            | Self::SamplePriority
            | Self::Unnest
            | Self::Uuid
            | Self::UuidV7
            | Self::Random
            | Self::Pi => ScalarNullBehavior::NonStrict,
            Self::Upper
            | Self::Lower
            | Self::Length
            | Self::OctetLength
            | Self::Ascii
            | Self::Chr
            | Self::Hex
            | Self::Unhex
            | Self::Abs
            | Self::ExtractYear
            | Self::ExtractMonth
            | Self::ExtractDay
            | Self::ExtractEpoch
            | Self::EpochMs
            | Self::Substring
            | Self::ConcatStrict
            | Self::Like
            | Self::Round
            | Self::DateAdd
            | Self::DateBin
            | Self::TimeBucket
            | Self::DateTrunc
            | Self::DateDiff
            | Self::DatePart
            | Self::Strftime
            | Self::Strptime
            | Self::TryStrptime
            | Self::DateParse
            | Self::FromUnixtime
            | Self::ConvertTimezone
            | Self::ToDate
            | Self::ToTimestamp
            | Self::MakeDate
            | Self::MakeTimestamp
            | Self::LastDay
            | Self::ParseJson
            | Self::TryParseJson
            | Self::ToJson
            | Self::VariantGet
            | Self::VariantGetStr
            | Self::VariantGetField
            | Self::VariantGetFieldStr
            | Self::JsonExtract
            | Self::JsonExtractString
            | Self::JsonExtractScalar
            | Self::VariantTypeof
            | Self::MakeMap
            | Self::ArrayElement
            | Self::ArraySlice
            | Self::StringSplit
            | Self::GenerateSeries
            | Self::Range
            | Self::ArrayLength
            | Self::ObjectKeys
            | Self::IsNullValue
            | Self::Trim
            | Self::Ltrim
            | Self::Rtrim
            | Self::Replace
            | Self::Translate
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
            | Self::Md5
            | Self::Sha256
            | Self::Base64Encode
            | Self::Base64Decode
            | Self::TryBase64Decode
            | Self::Div0
            | Self::NullIfZero
            | Self::Cbrt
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
            | Self::CurrentSetting => ScalarNullBehavior::Strict,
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
    Translate => "TRANSLATE",
    CurrentSetting => "CURRENT_SETTING",
}
