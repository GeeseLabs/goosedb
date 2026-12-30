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

//! Builtin scalar, binary, unary, aggregate, and window function registration tables.

use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::UnaryOp;
use goose_ir::WindowFunc;
use goose_vector::Int64;
use goose_vector::Int64Type;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use crate::aggr::AggregateDescriptor;
use crate::aggr::WindowDescriptor;
use crate::crypto;
use crate::error::FunctionError;
use crate::kernels;
use crate::math;
use crate::registry::ArgumentType;
use crate::registry::BinaryEvalFn;
use crate::registry::BinaryOpEntry;
use crate::registry::BinaryRangeFn;
use crate::registry::DictPolicy;
use crate::registry::FuncRegistry;
use crate::registry::FunctionSig;
use crate::registry::ScalarArguments;
use crate::registry::ScalarFuncEntry;
use crate::registry::UnaryOpEntry;
use crate::registry::special;
use crate::string;
use crate::temporal;
use crate::temporal::interval;
use crate::variant;

const TEXT_OR_BYTES: ScalarArguments = ScalarArguments::Overloads {
    signatures: &[&[DataType::Utf8], &[DataType::Binary]],
    null_defaults: &[DataType::Utf8],
};

const HEX_OVERLOADS: ScalarArguments = ScalarArguments::Overloads {
    null_defaults: &[DataType::Utf8],
    signatures: &[
        &[DataType::Utf8],
        &[DataType::Binary],
        &[DataType::Int8],
        &[DataType::Int16],
        &[DataType::Int32],
        &[DataType::Int64],
        &[DataType::UInt8],
        &[DataType::UInt16],
        &[DataType::UInt32],
        &[DataType::UInt64],
    ],
};

const JSON_KEYS: ScalarArguments = ScalarArguments::Overloads {
    null_defaults: &[DataType::Variant, DataType::Utf8],
    signatures: &[
        &[DataType::Variant, DataType::Utf8],
        &[DataType::Variant, DataType::Int64],
        &[DataType::Utf8, DataType::Utf8],
        &[DataType::Utf8, DataType::Int64],
    ],
};

const TEXT_ONLY: ScalarArguments = ScalarArguments::Overloads {
    signatures: &[&[DataType::Utf8]],
    null_defaults: &[DataType::Utf8],
};

macro_rules! fn_sig {
    ($name:expr, ($min:expr, $max:expr), $fallible:expr) => {
        FunctionSig {
            name: $name,
            min_args: $min,
            max_args: $max,
            fallible: $fallible,
        }
    };
}

macro_rules! scalar_entry {
    ($func:ident, $args:expr, $arity:tt, $fallible:expr, $eval:expr) => {
        ScalarFuncEntry {
            func: ScalarFunc::$func,
            arguments: $args,
            sig: fn_sig!(ScalarFunc::$func.name(), $arity, $fallible),
            sql_callable: is_sql_callable(ScalarFunc::$func),
            aliases: scalar_aliases(ScalarFunc::$func),
            dict_policy: scalar_dict_policy(ScalarFunc::$func),
            eval: $eval,
            eval_range: |_, _| None,
        }
    };
    ($func:ident, $args:expr, $arity:tt, $fallible:expr, $eval:expr, range) => {
        ScalarFuncEntry {
            func: ScalarFunc::$func,
            arguments: $args,
            sig: fn_sig!(ScalarFunc::$func.name(), $arity, $fallible),
            sql_callable: is_sql_callable(ScalarFunc::$func),
            aliases: scalar_aliases(ScalarFunc::$func),
            dict_policy: scalar_dict_policy(ScalarFunc::$func),
            eval: $eval,
            eval_range: |args, out| {
                interval::eval_range_scalar_builtin(ScalarFunc::$func, args, out)
            },
        }
    };
    (string $func:ident, $args:expr, $arity:tt, $fallible:expr $(, $range:ident)?) => {
        scalar_entry!($func, $args, $arity, $fallible, |args, active, out, len| {
            string::eval_generic_string_func(ScalarFunc::$func, args, active, out, len)
        } $(, $range)?)
    };
    (regex $func:ident, $args:expr, $arity:tt $(, $range:ident)?) => {
        scalar_entry!($func, $args, $arity, true, |args, active, out, len| {
            string::eval_regex(ScalarFunc::$func, args, active, out, len)
        } $(, $range)?)
    };
    (numeric $func:ident, $args:expr, $arity:tt, $fallible:expr) => {
        scalar_entry!($func, $args, $arity, $fallible, |args, active, out, len| {
            math::eval_numeric_func(ScalarFunc::$func, args, active, out, len)
        })
    };
}

const fn is_sql_callable(func: ScalarFunc) -> bool {
    !matches!(
        func,
        ScalarFunc::ExtractYear
            | ScalarFunc::ExtractMonth
            | ScalarFunc::ExtractDay
            | ScalarFunc::ExtractEpoch
            | ScalarFunc::SamplePriority
            | ScalarFunc::MakeArray
            | ScalarFunc::ConcatStrict
            | ScalarFunc::Like
            | ScalarFunc::TimeBucket
            | ScalarFunc::DateParse
            | ScalarFunc::VariantGet
            | ScalarFunc::VariantGetStr
            | ScalarFunc::VariantGetField
            | ScalarFunc::VariantGetFieldStr
            | ScalarFunc::IsNullValue
            | ScalarFunc::JsonExtractString
            | ScalarFunc::JsonExtractScalar
            | ScalarFunc::QuantifiedArray
    )
}

const fn scalar_aliases(func: ScalarFunc) -> &'static [&'static str] {
    match func {
        ScalarFunc::Length => &["CHAR_LENGTH"],
        ScalarFunc::Strpos => &["INSTR"],
        ScalarFunc::RegexpMatches => &["REGEXP_LIKE"],
        ScalarFunc::Ceil => &["CEILING"],
        ScalarFunc::Power => &["POW"],
        ScalarFunc::Substring => &["SUBSTR"],
        _ => &[],
    }
}

const fn scalar_dict_policy(func: ScalarFunc) -> DictPolicy {
    match func {
        ScalarFunc::Concat => DictPolicy::IfNoNulls,
        ScalarFunc::Upper
        | ScalarFunc::Lower
        | ScalarFunc::Hex
        | ScalarFunc::Unhex
        | ScalarFunc::Md5
        | ScalarFunc::Sha256
        | ScalarFunc::Base64Encode
        | ScalarFunc::Base64Decode
        | ScalarFunc::TryBase64Decode
        | ScalarFunc::Left
        | ScalarFunc::Right
        | ScalarFunc::Substring
        | ScalarFunc::Trim
        | ScalarFunc::Ltrim
        | ScalarFunc::Rtrim
        | ScalarFunc::Replace
        | ScalarFunc::SplitPart
        | ScalarFunc::Strpos
        | ScalarFunc::Lpad
        | ScalarFunc::Rpad
        | ScalarFunc::Reverse
        | ScalarFunc::Repeat
        | ScalarFunc::ConcatStrict
        | ScalarFunc::ConcatWs
        | ScalarFunc::StringSplit
        | ScalarFunc::ParseJson
        | ScalarFunc::TryParseJson
        | ScalarFunc::ToJson
        | ScalarFunc::VariantTypeof
        | ScalarFunc::VariantGet
        | ScalarFunc::VariantGetField
        | ScalarFunc::VariantGetStr
        | ScalarFunc::VariantGetFieldStr
        | ScalarFunc::JsonExtract
        | ScalarFunc::JsonExtractString
        | ScalarFunc::JsonExtractScalar
        | ScalarFunc::ArrayElement
        | ScalarFunc::ArraySlice
        | ScalarFunc::ArrayLength
        | ScalarFunc::ObjectKeys
        | ScalarFunc::JsonRemove
        | ScalarFunc::StripNullValues
        | ScalarFunc::JsonValid
        | ScalarFunc::ArrayContains
        | ScalarFunc::ArrayPosition
        | ScalarFunc::ArrayCompact
        | ScalarFunc::ArrayDistinct
        | ScalarFunc::ArraySort
        | ScalarFunc::ArrayToString
        | ScalarFunc::ArraysOverlap
        | ScalarFunc::Strftime
        | ScalarFunc::Strptime
        | ScalarFunc::TryStrptime
        | ScalarFunc::DateParse => DictPolicy::Strict,
        _ => DictPolicy::Never,
    }
}

fn eval_sample_priority(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    _out_type: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    let ordinals = args[0]
        .view::<Int64Type>()
        .ok_or_else(|| FunctionError::type_mismatch("Sampling requires integer ordinals"))?;
    if len == 0 {
        return Ok(Vector::new_null(DataType::Int64, 0));
    }
    let (ScalarValue::Int64(block), ScalarValue::Int64(seed)) =
        (args[1].get_scalar(0), args[2].get_scalar(0))
    else {
        exn::bail!(FunctionError::invalid_sql(
            "Expected a sample block size and seed"
        ));
    };
    if block <= 0 {
        exn::bail!(FunctionError::invalid_sql("Invalid sample block size"));
    }
    Ok(crate::vectorize::vectorize_1::<Int64Type, Int64Type, _>(
        ordinals,
        active,
        (),
        |ordinal| {
            let index = (ordinal.0.saturating_sub(1) as u64) / (block as u64);
            Int64(
                (goose_ir::sample_bits(index ^ goose_ir::sample_bits(seed as u64)) ^ (1u64 << 63))
                    as i64,
            )
        },
    ))
}

impl FuncRegistry {
    pub(super) fn register_default_binaries(&mut self) {
        let mut insert_bin = |op: BinaryOp,
                              name: &'static str,
                              fallible: bool,
                              eval: BinaryEvalFn,
                              eval_range: BinaryRangeFn| {
            self.binaries.insert(
                op,
                BinaryOpEntry {
                    op,
                    sig: fn_sig!(name, (2, Some(2)), fallible),
                    eval,
                    eval_range,
                },
            );
        };
        for (op, name, fallible) in [
            (BinaryOp::Add, "ADD", true),
            (BinaryOp::Sub, "SUB", true),
            (BinaryOp::Mul, "MUL", true),
            (BinaryOp::Div, "DIVIDE", true),
            (BinaryOp::IntDiv, "DIV", true),
            (BinaryOp::Mod, "MOD", true),
        ] {
            insert_bin(
                op,
                name,
                fallible,
                kernels::eval_binary_arith,
                interval::eval_range_arith,
            );
        }
        for (op, name, fallible) in [
            (BinaryOp::BitAnd, "BIT_AND", false),
            (BinaryOp::BitOr, "BIT_OR", false),
            (BinaryOp::BitXor, "BIT_XOR", false),
            (BinaryOp::ShiftLeft, "SHIFT_LEFT", true),
            (BinaryOp::ShiftRight, "SHIFT_RIGHT", true),
        ] {
            insert_bin(
                op,
                name,
                fallible,
                kernels::eval_binary_arith,
                |_, _, _, _| None,
            );
        }
        for (op, name) in [
            (BinaryOp::Eq, "EQ"),
            (BinaryOp::NotEq, "NEQ"),
            (BinaryOp::Lt, "LT"),
            (BinaryOp::LtEq, "LTE"),
            (BinaryOp::Gt, "GT"),
            (BinaryOp::GtEq, "GTE"),
        ] {
            insert_bin(
                op,
                name,
                false,
                |op, l, r, active, _| kernels::eval_cmp_or_logic(op, l, r, active),
                |op, l, r, _| interval::eval_range_cmp(op, l, r),
            );
        }
        for (op, name) in [
            (BinaryOp::IsDistinctFrom, "IS DISTINCT FROM"),
            (BinaryOp::IsNotDistinctFrom, "IS NOT DISTINCT FROM"),
        ] {
            insert_bin(
                op,
                name,
                false,
                |op, l, r, active, _| kernels::eval_distinct(op, l, r, active),
                |op, l, r, _| interval::eval_range_distinct(op, l, r),
            );
        }
        for (op, name) in [(BinaryOp::And, "AND"), (BinaryOp::Or, "OR")] {
            insert_bin(
                op,
                name,
                false,
                |op, l, r, active, _| kernels::eval_cmp_or_logic(op, l, r, active),
                |op, l, r, _| match op {
                    BinaryOp::And => interval::eval_range_and(Some(l), Some(r)),
                    BinaryOp::Or => interval::eval_range_or(Some(l), Some(r)),
                    _ => None,
                },
            );
        }
    }

    pub(super) fn register_default_unaries(&mut self) {
        self.unaries.insert(
            UnaryOp::Not,
            UnaryOpEntry {
                op: UnaryOp::Not,
                sig: fn_sig!("NOT", (1, Some(1)), false),
                eval: |_, arg, active, _| kernels::eval_not(arg, active),
                eval_range: |_, arg, _| interval::eval_range_not(arg),
            },
        );
        self.unaries.insert(
            UnaryOp::BitNot,
            UnaryOpEntry {
                op: UnaryOp::BitNot,
                sig: fn_sig!("BIT_NOT", (1, Some(1)), false),
                eval: |_, arg, active, _| kernels::eval_bit_not_active(arg, active),
                eval_range: |_, _, _| None,
            },
        );
        self.unaries.insert(
            UnaryOp::Neg,
            UnaryOpEntry {
                op: UnaryOp::Neg,
                sig: fn_sig!("NEG", (1, Some(1)), true),
                eval: |_, arg, active, _| kernels::eval_unary_neg_active(arg, active),
                eval_range: |_, arg, _| interval::eval_range_neg(arg),
            },
        );
    }

    pub(super) fn register_default_scalars(&mut self) {
        let entries = [
            scalar_entry!(
                Upper,
                ScalarArguments::Coerce(&[ArgumentType::NullableText]),
                (1, Some(1)),
                true,
                |args, active, _, _| string::eval_upper_lower(args[0], true, active)
            ),
            scalar_entry!(
                Lower,
                ScalarArguments::Coerce(&[ArgumentType::NullableText]),
                (1, Some(1)),
                true,
                |args, active, _, _| string::eval_upper_lower(args[0], false, active)
            ),
            scalar_entry!(
                Length,
                ScalarArguments::Coerce(&[ArgumentType::TextUnlessBinary]),
                (1, Some(1)),
                true,
                |args, active, _, _| string::eval_length(args[0], active)
            ),
            scalar_entry!(
                OctetLength,
                TEXT_OR_BYTES,
                (1, Some(1)),
                true,
                |args, active, _, _| string::eval_octet_length(args[0], active)
            ),
            scalar_entry!(
                Ascii,
                TEXT_ONLY,
                (1, Some(1)),
                false,
                |args, active, _, _| { string::eval_ascii(args[0], active) }
            ),
            scalar_entry!(
                Chr,
                ScalarArguments::Overloads {
                    signatures: &[&[DataType::Int32], &[DataType::Int64]],
                    null_defaults: &[DataType::Int64],
                },
                (1, Some(1)),
                true,
                |args, active, _, _| string::eval_chr(args[0], active)
            ),
            scalar_entry!(
                Hex,
                HEX_OVERLOADS,
                (1, Some(1)),
                true,
                |args, active, _, _| string::eval_hex(args[0], active)
            ),
            scalar_entry!(
                Unhex,
                TEXT_ONLY,
                (1, Some(1)),
                true,
                |args, active, _, _| { string::eval_unhex(args[0], active) }
            ),
            scalar_entry!(
                Abs,
                ScalarArguments::Numeric,
                (1, Some(1)),
                true,
                |args, active, _, _| kernels::eval_abs_active(args[0], active),
                range
            ),
            scalar_entry!(
                Coalesce,
                ScalarArguments::Common,
                (1, None),
                false,
                special::eval_coalesce
            ),
            scalar_entry!(
                ExtractYear,
                ScalarArguments::Coerce(&[ArgumentType::NullableDate]),
                (1, Some(1)),
                false,
                |args, active, _, _| {
                    temporal::eval_extract_part(ScalarFunc::ExtractYear, args[0], active)
                },
                range
            ),
            scalar_entry!(
                ExtractMonth,
                ScalarArguments::Coerce(&[ArgumentType::NullableDate]),
                (1, Some(1)),
                false,
                |args, active, _, _| {
                    temporal::eval_extract_part(ScalarFunc::ExtractMonth, args[0], active)
                },
                range
            ),
            scalar_entry!(
                ExtractDay,
                ScalarArguments::Coerce(&[ArgumentType::NullableDate]),
                (1, Some(1)),
                false,
                |args, active, _, _| {
                    temporal::eval_extract_part(ScalarFunc::ExtractDay, args[0], active)
                },
                range
            ),
            scalar_entry!(
                DateBin,
                ScalarArguments::Coerce(&[
                    ArgumentType::Text,
                    ArgumentType::BigInt,
                    ArgumentType::Temporal,
                ]),
                (4, Some(4)),
                true,
                |args, active, out, len| temporal::eval_bucket(args, active, out, len, false)
            ),
            scalar_entry!(
                TimeBucket,
                ScalarArguments::Coerce(&[
                    ArgumentType::Text,
                    ArgumentType::BigInt,
                    ArgumentType::Temporal,
                ]),
                (3, Some(4)),
                true,
                |args, active, out, len| temporal::eval_bucket(args, active, out, len, true)
            ),
            scalar_entry!(
                DateAdd,
                ScalarArguments::Coerce(&[
                    ArgumentType::Text,
                    ArgumentType::BigInt,
                    ArgumentType::Temporal,
                ]),
                (3, Some(3)),
                true,
                temporal::eval_date_add
            ),
            scalar_entry!(
                DateTrunc,
                ScalarArguments::Coerce(&[
                    ArgumentType::Text,
                    ArgumentType::Temporal,
                    ArgumentType::Text,
                ]),
                (2, Some(3)),
                true,
                temporal::eval_date_trunc
            ),
            scalar_entry!(
                DateDiff,
                ScalarArguments::Coerce(&[ArgumentType::Text, ArgumentType::Temporal]),
                (3, Some(3)),
                true,
                temporal::eval_date_diff
            ),
            scalar_entry!(
                DatePart,
                ScalarArguments::Coerce(&[ArgumentType::Text, ArgumentType::Temporal]),
                (2, Some(2)),
                true,
                temporal::eval_date_part
            ),
            scalar_entry!(
                ExtractEpoch,
                ScalarArguments::Coerce(&[ArgumentType::Temporal]),
                (1, Some(1)),
                false,
                temporal::eval_epoch
            ),
            scalar_entry!(
                Strftime,
                ScalarArguments::Coerce(&[ArgumentType::Temporal, ArgumentType::Text]),
                (2, Some(2)),
                true,
                temporal::eval_strftime
            ),
            scalar_entry!(
                Strptime,
                ScalarArguments::Coerce(&[ArgumentType::Text]),
                (2, Some(2)),
                true,
                temporal::eval_strptime
            ),
            scalar_entry!(
                TryStrptime,
                ScalarArguments::Coerce(&[ArgumentType::Text]),
                (2, Some(2)),
                false,
                temporal::eval_try_strptime
            ),
            scalar_entry!(
                DateParse,
                ScalarArguments::Coerce(&[ArgumentType::Text]),
                (2, Some(2)),
                true,
                temporal::eval_date_parse
            ),
            scalar_entry!(
                FromUnixtime,
                ScalarArguments::Numeric,
                (1, Some(1)),
                true,
                temporal::eval_from_unixtime
            ),
            scalar_entry!(
                ConvertTimezone,
                ScalarArguments::ConvertTimezone,
                (2, Some(3)),
                true,
                temporal::eval_convert_timezone
            ),
            scalar_entry!(
                ToDate,
                ScalarArguments::Coerce(&[ArgumentType::Text]),
                (1, Some(2)),
                true,
                temporal::eval_to_date
            ),
            scalar_entry!(
                ToTimestamp,
                ScalarArguments::ToTimestamp,
                (1, Some(2)),
                true,
                temporal::eval_to_timestamp
            ),
            scalar_entry!(
                EpochMs,
                ScalarArguments::Coerce(&[ArgumentType::Temporal]),
                (1, Some(1)),
                false,
                temporal::eval_epoch_ms
            ),
            scalar_entry!(
                MakeDate,
                ScalarArguments::Coerce(&[ArgumentType::BigInt]),
                (3, Some(3)),
                true,
                temporal::eval_make_date
            ),
            scalar_entry!(
                MakeTimestamp,
                ScalarArguments::Coerce(&[
                    ArgumentType::BigInt,
                    ArgumentType::BigInt,
                    ArgumentType::BigInt,
                    ArgumentType::BigInt,
                    ArgumentType::BigInt,
                    ArgumentType::Double,
                ]),
                (6, Some(6)),
                true,
                temporal::eval_make_timestamp
            ),
            scalar_entry!(
                LastDay,
                ScalarArguments::Coerce(&[ArgumentType::Temporal, ArgumentType::Text]),
                (1, Some(2)),
                true,
                temporal::eval_last_day
            ),
            scalar_entry!(
                Xxhash64,
                ScalarArguments::Any,
                (1, None),
                false,
                crypto::eval_xxhash64
            ),
            scalar_entry!(Md5, TEXT_OR_BYTES, (1, Some(1)), false, crypto::eval_md5),
            scalar_entry!(
                Sha256,
                TEXT_OR_BYTES,
                (1, Some(1)),
                false,
                crypto::eval_sha256
            ),
            scalar_entry!(
                Base64Encode,
                TEXT_OR_BYTES,
                (1, Some(1)),
                true,
                crypto::eval_base64_encode
            ),
            scalar_entry!(
                Base64Decode,
                TEXT_ONLY,
                (1, Some(1)),
                true,
                |args, active, _, len| crypto::eval_base64_decode(args, active, len, false)
            ),
            scalar_entry!(
                TryBase64Decode,
                TEXT_ONLY,
                (1, Some(1)),
                false,
                |args, active, _, len| crypto::eval_base64_decode(args, active, len, true)
            ),
            scalar_entry!(
                Uuid,
                ScalarArguments::Any,
                (0, Some(0)),
                false,
                crypto::eval_uuid
            ),
            scalar_entry!(
                UuidV7,
                ScalarArguments::Any,
                (0, Some(0)),
                false,
                crypto::eval_uuid_v7
            ),
            scalar_entry!(
                JsonExtractScalar,
                ScalarArguments::JsonScalar,
                (2, Some(2)),
                true,
                variant::eval_json_extract_scalar
            ),
            scalar_entry!(
                StringSplit,
                ScalarArguments::Coerce(&[ArgumentType::Text]),
                (2, Some(2)),
                true,
                variant::eval_string_split
            ),
            scalar_entry!(
                GenerateSeries,
                ScalarArguments::Series,
                (2, Some(3)),
                true,
                |args, active, _, len| variant::eval_series(args, active, len, true)
            ),
            scalar_entry!(
                Range,
                ScalarArguments::Series,
                (2, Some(3)),
                true,
                |args, active, _, len| variant::eval_series(args, active, len, false)
            ),
            scalar_entry!(
                TypeOf,
                ScalarArguments::Any,
                (1, Some(1)),
                false,
                |args, _, _, len| {
                    Ok(Vector::new_constant(
                        ScalarValue::Utf8(args[0].data_type().to_string()),
                        len,
                    ))
                }
            ),
            scalar_entry!(
                string Trim,
                ScalarArguments::Coerce(&[ArgumentType::Text]),
                (1, Some(2)),
                false
            ),
            scalar_entry!(
                string Ltrim,
                ScalarArguments::Coerce(&[ArgumentType::Text]),
                (1, Some(2)),
                false
            ),
            scalar_entry!(
                string Rtrim,
                ScalarArguments::Coerce(&[ArgumentType::Text]),
                (1, Some(2)),
                false
            ),
            scalar_entry!(
                string Replace,
                ScalarArguments::Coerce(&[ArgumentType::Text]),
                (3, Some(3)),
                true
            ),
            scalar_entry!(
                string SplitPart,
                ScalarArguments::Coerce(&[
                    ArgumentType::Text,
                    ArgumentType::Text,
                    ArgumentType::BigInt,
                ]),
                (3, Some(3)),
                false
            ),
            scalar_entry!(
                string StartsWith,
                ScalarArguments::Coerce(&[ArgumentType::Text]),
                (2, Some(2)),
                false,
                range
            ),
            scalar_entry!(
                string EndsWith,
                ScalarArguments::Coerce(&[ArgumentType::Text]),
                (2, Some(2)),
                false
            ),
            scalar_entry!(
                string Contains,
                ScalarArguments::Coerce(&[ArgumentType::Text]),
                (2, Some(2)),
                false
            ),
            scalar_entry!(
                string Strpos,
                ScalarArguments::Coerce(&[ArgumentType::Text]),
                (2, Some(2)),
                false
            ),
            scalar_entry!(
                string Lpad,
                ScalarArguments::Coerce(&[
                    ArgumentType::Text,
                    ArgumentType::BigInt,
                    ArgumentType::Text,
                ]),
                (2, Some(3)),
                true
            ),
            scalar_entry!(
                string Rpad,
                ScalarArguments::Coerce(&[
                    ArgumentType::Text,
                    ArgumentType::BigInt,
                    ArgumentType::Text,
                ]),
                (2, Some(3)),
                true
            ),
            scalar_entry!(
                string Left,
                ScalarArguments::Coerce(&[
                    ArgumentType::NullableText,
                    ArgumentType::NullableBigInt,
                ]),
                (2, Some(2)),
                false
            ),
            scalar_entry!(
                string Right,
                ScalarArguments::Coerce(&[
                    ArgumentType::NullableText,
                    ArgumentType::NullableBigInt,
                ]),
                (2, Some(2)),
                false
            ),
            scalar_entry!(
                string Reverse,
                ScalarArguments::Coerce(&[ArgumentType::Text]),
                (1, Some(1)),
                false
            ),
            scalar_entry!(
                string Repeat,
                ScalarArguments::Coerce(&[ArgumentType::Text, ArgumentType::BigInt]),
                (2, Some(2)),
                true
            ),
            scalar_entry!(
                string ConcatWs,
                ScalarArguments::Coerce(&[ArgumentType::Text]),
                (1, None),
                true
            ),
            scalar_entry!(
                regex RegexpMatches,
                ScalarArguments::Coerce(&[ArgumentType::Text]),
                (2, Some(3)),
                range
            ),
            scalar_entry!(
                regex RegexpExtract,
                ScalarArguments::Coerce(&[
                    ArgumentType::Text,
                    ArgumentType::Text,
                    ArgumentType::BigInt,
                    ArgumentType::Text,
                ]),
                (2, Some(4))
            ),
            scalar_entry!(
                regex RegexpReplace,
                ScalarArguments::Coerce(&[ArgumentType::Text]),
                (3, Some(4))
            ),
            scalar_entry!(numeric Floor, ScalarArguments::Numeric, (1, Some(1)), true),
            scalar_entry!(numeric Ceil, ScalarArguments::Numeric, (1, Some(1)), true),
            scalar_entry!(numeric Trunc, ScalarArguments::Numeric, (1, Some(1)), true),
            scalar_entry!(
                numeric Power,
                ScalarArguments::Coerce(&[ArgumentType::Double]),
                (2, Some(2)),
                true
            ),
            scalar_entry!(
                numeric Sqrt,
                ScalarArguments::Coerce(&[ArgumentType::Double]),
                (1, Some(1)),
                true
            ),
            scalar_entry!(
                numeric Exp,
                ScalarArguments::Coerce(&[ArgumentType::Double]),
                (1, Some(1)),
                false
            ),
            scalar_entry!(
                numeric Ln,
                ScalarArguments::Coerce(&[ArgumentType::Double]),
                (1, Some(1)),
                true
            ),
            scalar_entry!(
                numeric Log10,
                ScalarArguments::Coerce(&[ArgumentType::Double]),
                (1, Some(1)),
                true
            ),
            scalar_entry!(
                numeric Log2,
                ScalarArguments::Coerce(&[ArgumentType::Double]),
                (1, Some(1)),
                true
            ),
            scalar_entry!(
                numeric Log,
                ScalarArguments::Coerce(&[ArgumentType::Double]),
                (2, Some(2)),
                true
            ),
            scalar_entry!(
                numeric Div0,
                ScalarArguments::Coerce(&[ArgumentType::Double]),
                (2, Some(2)),
                false
            ),
            scalar_entry!(
                numeric ZeroIfNull,
                ScalarArguments::Numeric,
                (1, Some(1)),
                false
            ),
            scalar_entry!(
                numeric NullIfZero,
                ScalarArguments::Numeric,
                (1, Some(1)),
                false
            ),
            scalar_entry!(numeric Random, ScalarArguments::Any, (0, Some(0)), false),
            scalar_entry!(
                numeric Cbrt,
                ScalarArguments::Coerce(&[ArgumentType::Double]),
                (1, Some(1)),
                false
            ),
            scalar_entry!(numeric Pi, ScalarArguments::Any, (0, Some(0)), false),
            scalar_entry!(
                numeric Sin,
                ScalarArguments::Coerce(&[ArgumentType::Double]),
                (1, Some(1)),
                false
            ),
            scalar_entry!(
                numeric Cos,
                ScalarArguments::Coerce(&[ArgumentType::Double]),
                (1, Some(1)),
                false
            ),
            scalar_entry!(
                numeric Tan,
                ScalarArguments::Coerce(&[ArgumentType::Double]),
                (1, Some(1)),
                false
            ),
            scalar_entry!(
                numeric Asin,
                ScalarArguments::Coerce(&[ArgumentType::Double]),
                (1, Some(1)),
                true
            ),
            scalar_entry!(
                numeric Acos,
                ScalarArguments::Coerce(&[ArgumentType::Double]),
                (1, Some(1)),
                true
            ),
            scalar_entry!(
                numeric Atan,
                ScalarArguments::Coerce(&[ArgumentType::Double]),
                (1, Some(1)),
                false
            ),
            scalar_entry!(
                numeric Atan2,
                ScalarArguments::Coerce(&[ArgumentType::Double]),
                (2, Some(2)),
                false
            ),
            scalar_entry!(
                numeric Degrees,
                ScalarArguments::Coerce(&[ArgumentType::Double]),
                (1, Some(1)),
                false
            ),
            scalar_entry!(
                numeric Radians,
                ScalarArguments::Coerce(&[ArgumentType::Double]),
                (1, Some(1)),
                false
            ),
            scalar_entry!(numeric IsNan, ScalarArguments::Numeric, (1, Some(1)), false),
            scalar_entry!(numeric IsInf, ScalarArguments::Numeric, (1, Some(1)), false),
            scalar_entry!(
                numeric WidthBucket,
                ScalarArguments::Coerce(&[
                    ArgumentType::Double,
                    ArgumentType::Double,
                    ArgumentType::Double,
                    ArgumentType::BigInt,
                ]),
                (4, Some(4)),
                true
            ),
            scalar_entry!(numeric Sign, ScalarArguments::Numeric, (1, Some(1)), false),
            scalar_entry!(numeric Greatest, ScalarArguments::Common, (1, None), false),
            scalar_entry!(numeric Least, ScalarArguments::Common, (1, None), false),
            scalar_entry!(
                Unnest,
                ScalarArguments::Array,
                (1, Some(1)),
                true,
                |_, _, _, _| {
                    exn::bail!(FunctionError::invalid_sql(
                        "UNNEST must expand rows in a projection or FROM clause"
                    ))
                }
            ),
            scalar_entry!(
                Round,
                ScalarArguments::Round,
                (1, Some(2)),
                true,
                math::eval_round
            ),
            scalar_entry!(
                string Substring,
                ScalarArguments::Coerce(&[
                    ArgumentType::NullableText,
                    ArgumentType::NullableBigInt,
                ]),
                (2, Some(3)),
                false
            ),
            scalar_entry!(string Concat, ScalarArguments::Any, (0, None), true),
            scalar_entry!(
                string ConcatStrict,
                ScalarArguments::StringConcat,
                (2, None),
                true
            ),
            scalar_entry!(
                string Like,
                ScalarArguments::Coerce(&[ArgumentType::NullableText]),
                (2, Some(3)),
                true,
                range
            ),
            scalar_entry!(
                NullIf,
                ScalarArguments::NullIf,
                (2, Some(2)),
                true,
                special::eval_nullif
            ),
            scalar_entry!(
                ParseJson,
                ScalarArguments::ParseJson,
                (1, Some(1)),
                true,
                |args, active, _, _| variant::eval_parse_json(args[0], active, true)
            ),
            scalar_entry!(
                TryParseJson,
                ScalarArguments::ParseJson,
                (1, Some(1)),
                false,
                |args, active, _, _| variant::eval_parse_json(args[0], active, false)
            ),
            scalar_entry!(
                ToJson,
                ScalarArguments::Any,
                (1, Some(1)),
                true,
                |args, active, _, _| variant::eval_to_json(args[0], active)
            ),
            scalar_entry!(
                ArrayElement,
                ScalarArguments::Subscript,
                (2, Some(2)),
                true,
                variant::eval_subscript
            ),
            scalar_entry!(
                ArraySlice,
                ScalarArguments::Subscript,
                (3, Some(3)),
                true,
                variant::eval_subscript
            ),
            scalar_entry!(
                VariantGet,
                JSON_KEYS,
                (2, Some(2)),
                true,
                |args, active, _, len| variant::eval_variant_get(args, active, false, false, len)
            ),
            scalar_entry!(
                VariantGetStr,
                JSON_KEYS,
                (2, Some(2)),
                true,
                |args, active, _, len| variant::eval_variant_get(args, active, true, false, len)
            ),
            scalar_entry!(
                VariantGetField,
                JSON_KEYS,
                (2, Some(2)),
                true,
                |args, active, _, len| variant::eval_variant_get(args, active, false, true, len)
            ),
            scalar_entry!(
                VariantGetFieldStr,
                JSON_KEYS,
                (2, Some(2)),
                true,
                |args, active, _, len| variant::eval_variant_get(args, active, true, true, len)
            ),
            scalar_entry!(
                JsonExtract,
                JSON_KEYS,
                (2, Some(2)),
                true,
                |args, active, _, len| variant::eval_variant_get(args, active, false, false, len)
            ),
            scalar_entry!(
                JsonExtractString,
                JSON_KEYS,
                (2, Some(2)),
                true,
                |args, active, _, len| variant::eval_variant_get(args, active, true, false, len)
            ),
            scalar_entry!(
                VariantTypeof,
                ScalarArguments::Coerce(&[ArgumentType::NullableVariant]),
                (1, Some(1)),
                false,
                |args, active, _, _| variant::eval_variant_typeof(args[0], active)
            ),
            scalar_entry!(
                ArrayLength,
                ScalarArguments::Coerce(&[ArgumentType::NullableVariant]),
                (1, Some(1)),
                false,
                |args, active, _, _| variant::eval_array_length(args[0], active)
            ),
            scalar_entry!(
                SamplePriority,
                ScalarArguments::Priority,
                (3, Some(3)),
                true,
                eval_sample_priority
            ),
            scalar_entry!(
                MakeMap,
                ScalarArguments::Map,
                (2, Some(2)),
                true,
                |args, active, _, len| variant::eval_map(args[0], args[1], active, len)
            ),
            scalar_entry!(
                MakeArray,
                ScalarArguments::Any,
                (0, None),
                true,
                |args, active, _, len| variant::eval_make_array(args, active, len)
            ),
            scalar_entry!(
                ObjectKeys,
                ScalarArguments::Coerce(&[ArgumentType::NullableVariant]),
                (1, Some(1)),
                true,
                |args, active, _, _| variant::eval_object_keys(args[0], active)
            ),
            scalar_entry!(
                IsNullValue,
                ScalarArguments::Coerce(&[ArgumentType::NullableVariant]),
                (1, Some(1)),
                false,
                |args, active, _, _| variant::eval_is_null_value(args[0], active)
            ),
            scalar_entry!(
                JsonObject,
                ScalarArguments::JsonObject,
                (0, None),
                true,
                |args, active, _, len| variant::object::eval_json_object(args, active, len)
            ),
            scalar_entry!(
                JsonSet,
                ScalarArguments::JsonSet,
                (3, None),
                true,
                |args, active, _, len| variant::object::eval_json_set(args, active, len)
            ),
            scalar_entry!(
                JsonRemove,
                ScalarArguments::JsonRemove,
                (2, None),
                true,
                |args, active, _, len| variant::object::eval_json_remove(args, active, len)
            ),
            scalar_entry!(
                StripNullValues,
                ScalarArguments::StrictVariant,
                (1, Some(1)),
                true,
                |args, active, _, len| variant::object::eval_strip_null_values(
                    args[0], active, len
                )
            ),
            scalar_entry!(
                JsonValid,
                ScalarArguments::Overloads {
                    signatures: &[&[DataType::Utf8], &[DataType::Variant]],
                    null_defaults: &[DataType::Utf8],
                },
                (1, Some(1)),
                false,
                |args, active, _, len| variant::object::eval_json_valid(args[0], active, len)
            ),
            scalar_entry!(
                ArrayContains,
                ScalarArguments::ArrayLookup,
                (2, Some(2)),
                true,
                |args, active, _, len| variant::array::eval_array_contains(args, active, len)
            ),
            scalar_entry!(
                ArrayPosition,
                ScalarArguments::ArrayLookup,
                (2, Some(2)),
                true,
                |args, active, _, len| variant::array::eval_array_position(args, active, len)
            ),
            scalar_entry!(
                QuantifiedArray,
                ScalarArguments::QuantifiedArray,
                (4, Some(4)),
                true,
                |args, active, _, len| variant::array::eval_quantified_array(args, active, len)
            ),
            scalar_entry!(
                ArrayConcat,
                ScalarArguments::StrictVariant,
                (2, None),
                true,
                |args, active, _, len| variant::array::eval_array_concat(args, active, len)
            ),
            scalar_entry!(
                ArrayCompact,
                ScalarArguments::StrictVariant,
                (1, Some(1)),
                true,
                |args, active, _, len| variant::array::eval_array_compact(args[0], active, len)
            ),
            scalar_entry!(
                ArrayDistinct,
                ScalarArguments::StrictVariant,
                (1, Some(1)),
                true,
                |args, active, _, len| variant::array::eval_array_distinct(args[0], active, len)
            ),
            scalar_entry!(
                ArraySort,
                ScalarArguments::ArraySort,
                (1, Some(2)),
                true,
                |args, active, _, len| variant::array::eval_array_sort(args, active, len)
            ),
            scalar_entry!(
                ArrayToString,
                ScalarArguments::ArrayToString,
                (2, Some(2)),
                true,
                |args, active, _, len| variant::array::eval_array_to_string(args, active, len)
            ),
            scalar_entry!(
                ArraysOverlap,
                ScalarArguments::StrictVariant,
                (2, Some(2)),
                true,
                |args, active, _, len| variant::array::eval_arrays_overlap(args, active, len)
            ),
        ];

        for entry in entries {
            let func = entry.func;
            if entry.sql_callable {
                let prev = self.sql_scalar_names.insert(entry.sig.name, func);
                debug_assert!(
                    prev.is_none(),
                    "duplicate SQL scalar name {}",
                    entry.sig.name
                );
                for &alias in entry.aliases {
                    let prev = self.sql_scalar_names.insert(alias, func);
                    debug_assert!(prev.is_none(), "duplicate SQL scalar alias {alias}");
                }
            }
            self.scalars.insert(func, entry);
        }
    }

    pub(super) fn register_default_aggregates(&mut self) {
        const NONE: &[&str] = &[];
        for (func, name, sql_callable, aliases) in [
            (AggFunc::Count, "COUNT", true, NONE),
            (AggFunc::Sum, "SUM", true, NONE),
            (AggFunc::Min, "MIN", true, NONE),
            (AggFunc::Max, "MAX", true, NONE),
            (AggFunc::Avg, "AVG", true, NONE),
            (AggFunc::StddevPop, "STDDEV_POP", true, NONE),
            (AggFunc::VarSamp, "VAR_SAMP", true, &["VARIANCE"][..]),
            (AggFunc::SkewnessSamp, "SKEWNESS_SAMP", true, &["SKEWNESS"]),
            (AggFunc::SkewnessPop, "SKEWNESS_POP", true, NONE),
            (AggFunc::KurtosisSamp, "KURTOSIS_SAMP", true, &["KURTOSIS"]),
            (AggFunc::KurtosisPop, "KURTOSIS_POP", true, NONE),
            (AggFunc::VarPop, "VAR_POP", true, NONE),
            (AggFunc::Corr, "CORR", true, NONE),
            (AggFunc::CovarPop, "COVAR_POP", true, NONE),
            (AggFunc::CovarSamp, "COVAR_SAMP", true, NONE),
            (AggFunc::StddevSamp, "STDDEV_SAMP", true, &["STDDEV"]),
            (AggFunc::StddevSampCentered, "STDDEV_SAMP", false, NONE),
            (AggFunc::AnyValue, "ANY_VALUE", true, NONE),
            (AggFunc::BoolAnd, "BOOL_AND", true, &["EVERY"]),
            (AggFunc::BoolOr, "BOOL_OR", true, NONE),
            (AggFunc::ArgMax, "ARG_MAX", true, &["MAX_BY"]),
            (AggFunc::ArgMin, "ARG_MIN", true, &["MIN_BY"]),
            (AggFunc::StringAgg, "STRING_AGG", true, &["LISTAGG"]),
            (AggFunc::ArrayAgg, "ARRAY_AGG", true, &["JSON_ARRAYAGG"]),
            (AggFunc::JsonObjectAgg, "JSON_OBJECT_AGG", true, NONE),
            (
                AggFunc::ApproxCountDistinct,
                "APPROX_COUNT_DISTINCT",
                true,
                NONE,
            ),
            (AggFunc::ApproxPercentile, "APPROX_PERCENTILE", true, NONE),
            (AggFunc::ApproxQuantile, "APPROX_QUANTILE", true, NONE),
            (AggFunc::ApproxQuantiles, "APPROX_QUANTILES", true, NONE),
            (AggFunc::BitAndAgg, "BIT_AND_AGG", true, NONE),
            (AggFunc::BitOrAgg, "BIT_OR_AGG", true, NONE),
            (AggFunc::BitXorAgg, "BIT_XOR_AGG", true, NONE),
            (AggFunc::Median, "MEDIAN", true, NONE),
            (AggFunc::Mode, "MODE", true, NONE),
            (AggFunc::PercentileDisc, "PERCENTILE_DISC", true, NONE),
            (AggFunc::PercentileCont, "PERCENTILE_CONT", true, NONE),
        ] {
            if sql_callable {
                let prev = self.sql_aggregate_names.insert(name, func);
                debug_assert!(prev.is_none(), "duplicate SQL aggregate name {name}");
                for &alias in aliases {
                    let prev = self.sql_aggregate_names.insert(alias, func);
                    debug_assert!(prev.is_none(), "duplicate SQL aggregate alias {alias}");
                }
            }
            self.aggregates.insert(
                func,
                AggregateDescriptor {
                    func,
                    name,
                    sql_callable,
                    aliases,
                },
            );
        }
    }

    pub(super) fn register_default_windows(&mut self) {
        const NONE: &[&str] = &[];
        for (func, name, aliases) in [
            (WindowFunc::RowNumber, "ROW_NUMBER", NONE),
            (WindowFunc::Rank, "RANK", NONE),
            (WindowFunc::DenseRank, "DENSE_RANK", NONE),
            (WindowFunc::Ntile, "NTILE", NONE),
            (WindowFunc::PercentRank, "PERCENT_RANK", NONE),
            (WindowFunc::CumeDist, "CUME_DIST", NONE),
            (WindowFunc::Count, "COUNT", NONE),
            (WindowFunc::Sum, "SUM", NONE),
            (WindowFunc::Avg, "AVG", NONE),
            (WindowFunc::StddevSamp, "STDDEV_SAMP", &["STDDEV"][..]),
            (WindowFunc::SkewnessSamp, "SKEWNESS_SAMP", &["SKEWNESS"]),
            (WindowFunc::SkewnessPop, "SKEWNESS_POP", NONE),
            (WindowFunc::KurtosisSamp, "KURTOSIS_SAMP", &["KURTOSIS"]),
            (WindowFunc::KurtosisPop, "KURTOSIS_POP", NONE),
            (WindowFunc::Min, "MIN", NONE),
            (WindowFunc::Max, "MAX", NONE),
            (WindowFunc::Lag, "LAG", NONE),
            (WindowFunc::Lead, "LEAD", NONE),
            (WindowFunc::FirstValue, "FIRST_VALUE", NONE),
            (WindowFunc::LastValue, "LAST_VALUE", NONE),
            (WindowFunc::NthValue, "NTH_VALUE", NONE),
        ] {
            let prev = self.sql_window_names.insert(name, func);
            debug_assert!(prev.is_none(), "duplicate SQL window name {name}");
            for &alias in aliases {
                let prev = self.sql_window_names.insert(alias, func);
                debug_assert!(prev.is_none(), "duplicate SQL window alias {alias}");
            }
            self.windows.insert(
                func,
                WindowDescriptor {
                    func,
                    name,
                    aliases,
                },
            );
        }
    }
}
