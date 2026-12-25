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

//! Unified [`FuncRegistry`] backed by a static `OnceLock` singleton.
//!
//! Single source of truth for:
//! - Function/operator signatures, arity, coercion, fallibility, and nullability
//! - Active-lane-aware vectorized evaluation over `goose-vector`
//! - Co-located `eval_range` zone-map interval propagation
//! - 1-row constant folding and reference-oracle scalar evaluation
//! - Aggregate and window descriptors (including partial state schemas)

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::OnceLock;

use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::UnaryOp;
use goose_ir::WindowFunc;
use goose_vector::Bitmap;
use goose_vector::DataRange;
use goose_vector::DictionaryVector;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use goose_vector::eval_memory::EvalScratchGuard;
use stacksafe::stacksafe;

use crate::aggr::AggregateDescriptor;
use crate::aggr::WindowDescriptor;
use crate::arith;
use crate::cast;
use crate::cast_vector_with_active;
use crate::cmp;
use crate::crypto;
use crate::error::FunctionError;
use crate::interval;
use crate::regex;
use crate::string;
use crate::temporal;
use crate::variant;
use crate::variant_ops;

/// Signature metadata for a registered function or operator.
#[derive(Debug, Clone)]
pub struct FunctionSig {
    pub name: &'static str,
    pub min_args: usize,
    pub max_args: Option<usize>,
    pub fallible: bool,
}

type ScalarEvalFn = fn(
    &[&Vector],
    Option<&SelectivityVector>,
    &DataType,
    usize,
) -> exn::Result<Vector, FunctionError>;

type ScalarRangeFn = fn(&[&DataRange], &DataType) -> Option<DataRange>;

type BinaryEvalFn = fn(
    BinaryOp,
    &Vector,
    &Vector,
    Option<&SelectivityVector>,
    &DataType,
) -> exn::Result<Vector, FunctionError>;

type BinaryRangeFn = fn(BinaryOp, &DataRange, &DataRange, &DataType) -> Option<DataRange>;

type UnaryEvalFn = fn(
    UnaryOp,
    &Vector,
    Option<&SelectivityVector>,
    &DataType,
) -> exn::Result<Vector, FunctionError>;

type UnaryRangeFn = fn(UnaryOp, &DataRange, &DataType) -> Option<DataRange>;

#[derive(Clone, Copy)]
pub(crate) enum ArgumentType {
    Text,
    BigInt,
    Double,
    Temporal,
    // These functions preserve an untyped NULL instead of inserting a cast.
    NullableText,
    TextUnlessBinary,
    NullableBigInt,
    NullableDate,
    NullableVariant,
}

#[derive(Clone, Copy)]
pub(crate) enum ScalarArguments {
    /// Use the last position for remaining arguments of a variadic function.
    Coerce(&'static [ArgumentType]),
    Any,
    StringConcat,
    Overloads {
        signatures: &'static [&'static [DataType]],
        null_defaults: &'static [DataType],
    },
    Numeric,
    Common,
    NullIf,
    Round,
    Series,
    JsonScalar,
    ParseJson,
    Subscript,
    Map,
    Array,
    Priority,
    ConvertTimezone,
    ToTimestamp,
    JsonObject,
    JsonSet,
    JsonRemove,
    StrictVariant,
    ArrayLookup,
    ArraySort,
    ArrayToString,
}

pub struct ScalarFuncEntry {
    pub func: ScalarFunc,
    pub(crate) arguments: ScalarArguments,
    pub sig: FunctionSig,
    pub eval: ScalarEvalFn,
    pub eval_range: ScalarRangeFn,
}

impl ScalarFuncEntry {
    /// Each eligible function maps a NULL first argument to NULL, and the
    /// remaining arguments must be constant. Predicates keep their bitmap
    /// output so filters can consume it directly. Cheap length kernels keep
    /// their flat output and avoid the extra pass over the codes.
    pub fn eval_dictionary(
        &self,
        dict: &DictionaryVector,
        rest: &[&Vector],
        active: Option<&SelectivityVector>,
        out: &DataType,
    ) -> exn::Result<Option<Vector>, FunctionError> {
        self.eval_dictionary_inner(dict, rest, active, out, true)
    }

    /// Evaluate directly on dictionary values whenever any entry is reused
    /// (`count < rows`), independent of the half-density threshold. Used on
    /// bounded-memory retry slices to prevent flattening amplification.
    pub fn eval_dictionary_any_density(
        &self,
        dict: &DictionaryVector,
        rest: &[&Vector],
        active: Option<&SelectivityVector>,
        out: &DataType,
    ) -> exn::Result<Option<Vector>, FunctionError> {
        self.eval_dictionary_inner(dict, rest, active, out, false)
    }

    fn eval_dictionary_inner(
        &self,
        dict: &DictionaryVector,
        rest: &[&Vector],
        active: Option<&SelectivityVector>,
        out: &DataType,
        require_half_density: bool,
    ) -> exn::Result<Option<Vector>, FunctionError> {
        use ScalarFunc::*;

        let count = dict.values.len();
        let rows = active.map_or_else(|| dict.indices.len(), SelectivityVector::active_count);
        let too_dense = if require_half_density {
            count > rows / 2
        } else {
            count >= rows
        };
        // Require at least two rows per entry by default to amortize marking the
        // used codes and reading the result through a level of indirection.
        if count == 0
            || too_dense
            || !(matches!(
                self.func,
                Upper
                    | Lower
                    | Hex
                    | Unhex
                    | Md5
                    | Sha256
                    | Base64Encode
                    | Base64Decode
                    | TryBase64Decode
                    | Left
                    | Right
                    | Substring
                    | Trim
                    | Ltrim
                    | Rtrim
                    | Replace
                    | SplitPart
                    | Strpos
                    | Lpad
                    | Rpad
                    | Reverse
                    | Repeat
                    | ConcatStrict
                    | StringSplit
                    | ParseJson
                    | TryParseJson
                    | ToJson
                    | VariantTypeof
                    | VariantGet
                    | VariantGetField
                    | VariantGetStr
                    | VariantGetFieldStr
                    | JsonExtract
                    | JsonExtractString
                    | JsonExtractScalar
                    | ArrayElement
                    | ArraySlice
                    | ArrayLength
                    | ObjectKeys
                    | JsonRemove
                    | StripNullValues
                    | JsonValid
                    | ArrayContains
                    | ArrayPosition
                    | ArrayCompact
                    | ArrayDistinct
                    | ArraySort
                    | ArrayToString
                    | ArraysOverlap
                    | Strftime
                    | Strptime
                    | TryStrptime
                    | DateParse
            ) || (self.func == Concat && dict.nulls.is_none()))
            || !rest
                .iter()
                .all(|v| matches!(v, Vector::Constant(c) if c.len >= count && !c.value().is_null()))
        {
            return Ok(None);
        }
        let mask = active.and_then(SelectivityVector::bitmap);
        let bitmap_bytes = |n: usize| n.div_ceil(64) * size_of::<u64>();
        let mut validity = EvalScratchGuard::default();
        if dict.nulls.is_some() && mask.is_some() {
            validity
                .try_reserve_total(bitmap_bytes(dict.indices.len()))
                .map_err(FunctionError::from_vector)?;
        }
        let mut codes = EvalScratchGuard::default();
        codes
            .try_reserve_total(bitmap_bytes(count))
            .map_err(FunctionError::from_vector)?;
        let (valid, used) = dict.active_codes(mask);
        let used = SelectivityVector::from_bitmap(used);
        if used.is_all_selected() {
            drop(codes);
        }
        let selection = (!used.is_all_selected()).then_some(&used);
        let input_vec = dict.values.to_vector();
        let input = &input_vec;
        // On recoverable error, let the ordinary evaluator report the first failing input
        // row (physical dictionary order need not match logical row order). Non-recoverable
        // errors such as `MemoryLimitExceeded` propagate immediately without flattening.
        let mark = goose_vector::eval_memory::held_bytes();
        let eval_res = if rest.is_empty() {
            (self.eval)(&[input], selection, out, count)
        } else if matches!(self.func, Concat | ConcatStrict | ConcatWs) {
            // The density check above guarantees every broadcast has at least
            // count rows. The concat kernel reads only those rows.
            let args: Vec<_> = std::iter::once(input).chain(rest.iter().copied()).collect();
            (self.eval)(&args, selection, out, count)
        } else {
            let constants: Vec<_> = rest.iter().map(|v| v.slice(0, count)).collect();
            let args: Vec<_> = std::iter::once(input).chain(&constants).collect();
            (self.eval)(&args, selection, out, count)
        };
        let values = match eval_res {
            Ok(v) => v,
            Err(err) if !err.code.is_try_recoverable() => return Err(err),
            Err(_) => {
                let now = goose_vector::eval_memory::held_bytes();
                goose_vector::eval_memory::release_eval_bytes(now.saturating_sub(mark));
                return Ok(None);
            }
        };
        validity.transfer_to_scope();
        let out_vec = Vector::from_dictionary(dict.indices.clone(), values, valid)
            .map_err(FunctionError::from_vector)?;
        Ok(Some(out_vec))
    }

    /// Preserve the SQL argument spans used by common-type and overload diagnostics.
    pub fn needs_argument_spans(&self) -> bool {
        matches!(
            self.arguments,
            ScalarArguments::Common
                | ScalarArguments::StringConcat
                | ScalarArguments::Overloads { .. }
        )
    }
}

pub struct BinaryOpEntry {
    pub op: BinaryOp,
    pub sig: FunctionSig,
    pub eval: BinaryEvalFn,
    pub eval_range: BinaryRangeFn,
}

pub struct UnaryOpEntry {
    pub op: UnaryOp,
    pub sig: FunctionSig,
    pub eval: UnaryEvalFn,
    pub eval_range: UnaryRangeFn,
}

pub struct FuncRegistry {
    scalars: HashMap<ScalarFunc, ScalarFuncEntry>,
    binaries: HashMap<BinaryOp, BinaryOpEntry>,
    unaries: HashMap<UnaryOp, UnaryOpEntry>,
    aggregates: HashMap<AggFunc, AggregateDescriptor>,
    windows: HashMap<WindowFunc, WindowDescriptor>,
}

static REGISTRY: OnceLock<FuncRegistry> = OnceLock::new();

macro_rules! scalar_sig {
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
            sig: scalar_sig!(ScalarFunc::$func.name(), $arity, $fallible),
            eval: $eval,
            eval_range: |_, _| None,
        }
    };
    ($func:ident, $args:expr, $arity:tt, $fallible:expr, $eval:expr, range) => {
        ScalarFuncEntry {
            func: ScalarFunc::$func,
            arguments: $args,
            sig: scalar_sig!(ScalarFunc::$func.name(), $arity, $fallible),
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
            regex::eval_regex(ScalarFunc::$func, args, active, out, len)
        } $(, $range)?)
    };
    (numeric $func:ident, $args:expr, $arity:tt, $fallible:expr) => {
        scalar_entry!($func, $args, $arity, $fallible, |args, active, out, len| {
            arith::eval_numeric_func(ScalarFunc::$func, args, active, out, len)
        })
    };
}

impl FuncRegistry {
    /// Returns the process-wide immutable function registry.
    pub fn get() -> &'static FuncRegistry {
        REGISTRY.get_or_init(Self::build_default)
    }

    fn build_default() -> Self {
        let mut reg = Self {
            scalars: HashMap::new(),
            binaries: HashMap::new(),
            unaries: HashMap::new(),
            aggregates: HashMap::new(),
            windows: HashMap::new(),
        };
        reg.register_default_binaries();
        reg.register_default_unaries();
        reg.register_default_scalars();
        reg.register_default_aggregates();
        reg.register_default_windows();
        reg
    }

    fn register_default_binaries(&mut self) {
        let mut insert_bin = |op: BinaryOp,
                              name: &'static str,
                              fallible: bool,
                              eval: BinaryEvalFn,
                              eval_range: BinaryRangeFn| {
            self.binaries.insert(
                op,
                BinaryOpEntry {
                    op,
                    sig: scalar_sig!(name, (2, Some(2)), fallible),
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
                arith::eval_binary_arith,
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
                arith::eval_binary_arith,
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
                |op, l, r, active, _| cmp::eval_cmp_or_logic(op, l, r, active),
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
                |op, l, r, active, _| cmp::eval_distinct(op, l, r, active),
                |_, _, _, _| None,
            );
        }
        for (op, name) in [(BinaryOp::And, "AND"), (BinaryOp::Or, "OR")] {
            insert_bin(
                op,
                name,
                false,
                |op, l, r, active, _| cmp::eval_cmp_or_logic(op, l, r, active),
                |op, l, r, _| match op {
                    BinaryOp::And => interval::eval_range_and(Some(l), Some(r)),
                    BinaryOp::Or => interval::eval_range_or(Some(l), Some(r)),
                    _ => None,
                },
            );
        }
    }

    fn register_default_unaries(&mut self) {
        self.unaries.insert(
            UnaryOp::Not,
            UnaryOpEntry {
                op: UnaryOp::Not,
                sig: scalar_sig!("NOT", (1, Some(1)), false),
                eval: |_, arg, active, _| cmp::eval_not(arg, active),
                eval_range: |_, arg, _| interval::eval_range_not(arg),
            },
        );
        self.unaries.insert(
            UnaryOp::BitNot,
            UnaryOpEntry {
                op: UnaryOp::BitNot,
                sig: scalar_sig!("BIT_NOT", (1, Some(1)), false),
                eval: |_, arg, active, _| arith::eval_bit_not(arg, active),
                eval_range: |_, _, _| None,
            },
        );
        self.unaries.insert(
            UnaryOp::Neg,
            UnaryOpEntry {
                op: UnaryOp::Neg,
                sig: scalar_sig!("NEG", (1, Some(1)), true),
                eval: |_, arg, active, _| arith::eval_unary_neg(arg, active),
                eval_range: |_, arg, _| interval::eval_range_neg(arg),
            },
        );
    }

    fn register_default_scalars(&mut self) {
        use ArgumentType::*;
        use DataType::Binary;
        use DataType::Int8;
        use DataType::Int16;
        use DataType::Int32;
        use DataType::Int64;
        use DataType::UInt8;
        use DataType::UInt16;
        use DataType::UInt32;
        use DataType::UInt64;
        use DataType::Utf8;
        use DataType::Variant;
        use ScalarArguments::*;
        const TEXT_OR_BYTES: ScalarArguments = Overloads {
            signatures: &[&[Utf8], &[Binary]],
            null_defaults: &[Utf8],
        };
        const HEX: ScalarArguments = Overloads {
            null_defaults: &[Utf8],
            signatures: &[
                &[Utf8],
                &[Binary],
                &[Int8],
                &[Int16],
                &[Int32],
                &[Int64],
                &[UInt8],
                &[UInt16],
                &[UInt32],
                &[UInt64],
            ],
        };
        const JSON_KEYS: ScalarArguments = Overloads {
            null_defaults: &[Variant, Utf8],
            signatures: &[
                &[Variant, Utf8],
                &[Variant, Int64],
                &[Utf8, Utf8],
                &[Utf8, Int64],
            ],
        };
        let entries = [
            scalar_entry!(
                Upper,
                Coerce(&[NullableText]),
                (1, Some(1)),
                true,
                |args, active, _, _| { string::eval_upper_lower(args[0], true, active) }
            ),
            scalar_entry!(
                Lower,
                Coerce(&[NullableText]),
                (1, Some(1)),
                true,
                |args, active, _, _| { string::eval_upper_lower(args[0], false, active) }
            ),
            scalar_entry!(
                Length,
                Coerce(&[TextUnlessBinary]),
                (1, Some(1)),
                true,
                |args, active, _, _| { string::eval_length(args[0], active) }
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
                Overloads {
                    signatures: &[&[Utf8]],
                    null_defaults: &[Utf8]
                },
                (1, Some(1)),
                false,
                |args, active, _, _| string::eval_ascii(args[0], active)
            ),
            scalar_entry!(
                Chr,
                Overloads {
                    signatures: &[&[Int32], &[Int64]],
                    null_defaults: &[Int64]
                },
                (1, Some(1)),
                true,
                |args, active, _, _| string::eval_chr(args[0], active)
            ),
            scalar_entry!(Hex, HEX, (1, Some(1)), true, |args, active, _, _| {
                string::eval_hex(args[0], active)
            }),
            scalar_entry!(
                Unhex,
                Overloads {
                    signatures: &[&[Utf8]],
                    null_defaults: &[Utf8]
                },
                (1, Some(1)),
                true,
                |args, active, _, _| { string::eval_unhex(args[0], active) }
            ),
            scalar_entry!(
                Abs,
                Numeric,
                (1, Some(1)),
                true,
                |args, active, _, _| { arith::eval_abs(args[0], active) },
                range
            ),
            scalar_entry!(Coalesce, Common, (1, None), false, eval_coalesce),
            scalar_entry!(
                ExtractYear,
                Coerce(&[NullableDate]),
                (1, Some(1)),
                false,
                |args, active, _, _| {
                    temporal::eval_extract_part(ScalarFunc::ExtractYear, args[0], active)
                },
                range
            ),
            scalar_entry!(
                ExtractMonth,
                Coerce(&[NullableDate]),
                (1, Some(1)),
                false,
                |args, active, _, _| {
                    temporal::eval_extract_part(ScalarFunc::ExtractMonth, args[0], active)
                },
                range
            ),
            scalar_entry!(
                ExtractDay,
                Coerce(&[NullableDate]),
                (1, Some(1)),
                false,
                |args, active, _, _| {
                    temporal::eval_extract_part(ScalarFunc::ExtractDay, args[0], active)
                },
                range
            ),
            scalar_entry!(
                DateBin,
                Coerce(&[Text, BigInt, Temporal]),
                (4, Some(4)),
                true,
                |args, active, out, len| temporal::eval_bucket(args, active, out, len, false)
            ),
            scalar_entry!(
                TimeBucket,
                Coerce(&[Text, BigInt, Temporal]),
                (3, Some(4)),
                true,
                |args, active, out, len| temporal::eval_bucket(args, active, out, len, true)
            ),
            scalar_entry!(
                DateAdd,
                Coerce(&[Text, BigInt, Temporal]),
                (3, Some(3)),
                true,
                temporal::eval_date_add
            ),
            scalar_entry!(
                DateTrunc,
                Coerce(&[Text, Temporal, Text]),
                (2, Some(3)),
                true,
                temporal::eval_date_trunc
            ),
            scalar_entry!(
                DateDiff,
                Coerce(&[Text, Temporal]),
                (3, Some(3)),
                true,
                temporal::eval_date_diff
            ),
            scalar_entry!(
                DatePart,
                Coerce(&[Text, Temporal]),
                (2, Some(2)),
                true,
                temporal::eval_date_part
            ),
            scalar_entry!(
                ExtractEpoch,
                Coerce(&[Temporal]),
                (1, Some(1)),
                false,
                temporal::eval_epoch
            ),
            scalar_entry!(
                Strftime,
                Coerce(&[Temporal, Text]),
                (2, Some(2)),
                true,
                temporal::eval_strftime
            ),
            scalar_entry!(
                Strptime,
                Coerce(&[Text]),
                (2, Some(2)),
                true,
                temporal::eval_strptime
            ),
            scalar_entry!(
                TryStrptime,
                Coerce(&[Text]),
                (2, Some(2)),
                false,
                temporal::eval_try_strptime
            ),
            scalar_entry!(
                DateParse,
                Coerce(&[Text]),
                (2, Some(2)),
                true,
                temporal::eval_date_parse
            ),
            scalar_entry!(
                FromUnixtime,
                Numeric,
                (1, Some(1)),
                true,
                temporal::eval_from_unixtime
            ),
            scalar_entry!(
                ConvertTimezone,
                ConvertTimezone,
                (2, Some(3)),
                true,
                temporal::eval_convert_timezone
            ),
            scalar_entry!(
                ToDate,
                Coerce(&[Text]),
                (1, Some(2)),
                true,
                temporal::eval_to_date
            ),
            scalar_entry!(
                ToTimestamp,
                ToTimestamp,
                (1, Some(2)),
                true,
                temporal::eval_to_timestamp
            ),
            scalar_entry!(
                EpochMs,
                Coerce(&[Temporal]),
                (1, Some(1)),
                false,
                temporal::eval_epoch_ms
            ),
            scalar_entry!(
                MakeDate,
                Coerce(&[BigInt]),
                (3, Some(3)),
                true,
                temporal::eval_make_date
            ),
            scalar_entry!(
                MakeTimestamp,
                Coerce(&[BigInt, BigInt, BigInt, BigInt, BigInt, Double]),
                (6, Some(6)),
                true,
                temporal::eval_make_timestamp
            ),
            scalar_entry!(
                LastDay,
                Coerce(&[Temporal, Text]),
                (1, Some(2)),
                true,
                temporal::eval_last_day
            ),
            scalar_entry!(Xxhash64, Any, (1, None), false, crypto::eval_xxhash64),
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
                Overloads {
                    signatures: &[&[Utf8]],
                    null_defaults: &[Utf8]
                },
                (1, Some(1)),
                true,
                |args, active, _, len| crypto::eval_base64_decode(args, active, len, false)
            ),
            scalar_entry!(
                TryBase64Decode,
                Overloads {
                    signatures: &[&[Utf8]],
                    null_defaults: &[Utf8]
                },
                (1, Some(1)),
                false,
                |args, active, _, len| crypto::eval_base64_decode(args, active, len, true)
            ),
            scalar_entry!(Uuid, Any, (0, Some(0)), false, crypto::eval_uuid),
            scalar_entry!(UuidV7, Any, (0, Some(0)), false, crypto::eval_uuid_v7),
            scalar_entry!(
                JsonExtractScalar,
                JsonScalar,
                (2, Some(2)),
                true,
                variant::eval_json_extract_scalar
            ),
            scalar_entry!(
                StringSplit,
                Coerce(&[Text]),
                (2, Some(2)),
                true,
                variant::eval_string_split
            ),
            scalar_entry!(
                GenerateSeries,
                Series,
                (2, Some(3)),
                true,
                |args, active, _, len| variant::eval_series(args, active, len, true)
            ),
            scalar_entry!(Range, Series, (2, Some(3)), true, |args, active, _, len| {
                variant::eval_series(args, active, len, false)
            }),
            scalar_entry!(TypeOf, Any, (1, Some(1)), false, |args, _, _, len| {
                Ok(Vector::new_constant(
                    ScalarValue::Utf8(args[0].data_type().to_string()),
                    len,
                ))
            }),
            scalar_entry!(string Trim, Coerce(&[Text]), (1, Some(2)), false),
            scalar_entry!(string Ltrim, Coerce(&[Text]), (1, Some(2)), false),
            scalar_entry!(string Rtrim, Coerce(&[Text]), (1, Some(2)), false),
            scalar_entry!(string Replace, Coerce(&[Text]), (3, Some(3)), true),
            scalar_entry!(string SplitPart, Coerce(&[Text,Text,BigInt]), (3, Some(3)), false),
            scalar_entry!(string StartsWith, Coerce(&[Text]), (2, Some(2)), false, range),
            scalar_entry!(string EndsWith, Coerce(&[Text]), (2, Some(2)), false),
            scalar_entry!(string Contains, Coerce(&[Text]), (2, Some(2)), false),
            scalar_entry!(string Strpos, Coerce(&[Text]), (2, Some(2)), false),
            scalar_entry!(string Lpad, Coerce(&[Text,BigInt,Text]), (2, Some(3)), true),
            scalar_entry!(string Rpad, Coerce(&[Text,BigInt,Text]), (2, Some(3)), true),
            scalar_entry!(string Left, Coerce(&[NullableText, NullableBigInt]), (2, Some(2)), false),
            scalar_entry!(string Right, Coerce(&[NullableText, NullableBigInt]), (2, Some(2)), false),
            scalar_entry!(string Reverse, Coerce(&[Text]), (1, Some(1)), false),
            scalar_entry!(string Repeat, Coerce(&[Text,BigInt,Text]), (2, Some(2)), true),
            scalar_entry!(string ConcatWs, Coerce(&[Text]), (1, None), true),
            scalar_entry!(regex RegexpMatches, Coerce(&[Text]), (2, Some(3)), range),
            scalar_entry!(regex RegexpExtract, Coerce(&[Text,Text,BigInt,Text]), (2, Some(4))),
            scalar_entry!(regex RegexpReplace, Coerce(&[Text]), (3, Some(4))),
            scalar_entry!(numeric Floor, Numeric, (1, Some(1)), true),
            scalar_entry!(numeric Ceil, Numeric, (1, Some(1)), true),
            scalar_entry!(numeric Trunc, Numeric, (1, Some(1)), true),
            scalar_entry!(numeric Power, Coerce(&[Double]), (2, Some(2)), true),
            scalar_entry!(numeric Sqrt, Coerce(&[Double]), (1, Some(1)), true),
            scalar_entry!(numeric Exp, Coerce(&[Double]), (1, Some(1)), false),
            scalar_entry!(numeric Ln, Coerce(&[Double]), (1, Some(1)), true),
            scalar_entry!(numeric Log10, Coerce(&[Double]), (1, Some(1)), true),
            scalar_entry!(numeric Log2, Coerce(&[Double]), (1, Some(1)), true),
            scalar_entry!(numeric Log, Coerce(&[Double]), (2, Some(2)), true),
            scalar_entry!(numeric Div0, Coerce(&[Double]), (2, Some(2)), false),
            scalar_entry!(numeric ZeroIfNull, Numeric, (1, Some(1)), false),
            scalar_entry!(numeric NullIfZero, Numeric, (1, Some(1)), false),
            scalar_entry!(numeric Random, Any, (0, Some(0)), false),
            scalar_entry!(numeric Cbrt, Coerce(&[Double]), (1, Some(1)), false),
            scalar_entry!(numeric Pi, Any, (0, Some(0)), false),
            scalar_entry!(numeric Sin, Coerce(&[Double]), (1, Some(1)), false),
            scalar_entry!(numeric Cos, Coerce(&[Double]), (1, Some(1)), false),
            scalar_entry!(numeric Tan, Coerce(&[Double]), (1, Some(1)), false),
            scalar_entry!(numeric Asin, Coerce(&[Double]), (1, Some(1)), true),
            scalar_entry!(numeric Acos, Coerce(&[Double]), (1, Some(1)), true),
            scalar_entry!(numeric Atan, Coerce(&[Double]), (1, Some(1)), false),
            scalar_entry!(numeric Atan2, Coerce(&[Double]), (2, Some(2)), false),
            scalar_entry!(numeric Degrees, Coerce(&[Double]), (1, Some(1)), false),
            scalar_entry!(numeric Radians, Coerce(&[Double]), (1, Some(1)), false),
            scalar_entry!(numeric IsNan, Numeric, (1, Some(1)), false),
            scalar_entry!(numeric IsInf, Numeric, (1, Some(1)), false),
            scalar_entry!(
                numeric WidthBucket,
                Coerce(&[Double, Double, Double, BigInt]),
                (4, Some(4)),
                true
            ),
            scalar_entry!(numeric Sign, Numeric, (1, Some(1)), false),
            scalar_entry!(numeric Greatest, Common, (1, None), false),
            scalar_entry!(numeric Least, Common, (1, None), false),
            scalar_entry!(Unnest, Array, (1, Some(1)), true, |_, _, _, _| {
                exn::bail!(FunctionError::invalid_sql(
                    "UNNEST must expand rows in a projection or FROM clause"
                ))
            }),
            scalar_entry!(Round, Round, (1, Some(2)), true, arith::eval_round),
            scalar_entry!(string Substring, Coerce(&[NullableText,NullableBigInt]), (2, Some(3)), false),
            scalar_entry!(string Concat, Any, (0, None), true),
            scalar_entry!(string ConcatStrict, StringConcat, (2, Some(2)), true),
            scalar_entry!(string Like, Coerce(&[NullableText]), (2, Some(3)), true, range),
            scalar_entry!(NullIf, NullIf, (2, Some(2)), true, eval_nullif),
            scalar_entry!(
                ParseJson,
                ParseJson,
                (1, Some(1)),
                true,
                |args, active, _, _| { variant::eval_parse_json(args[0], active, true) }
            ),
            scalar_entry!(
                TryParseJson,
                ParseJson,
                (1, Some(1)),
                false,
                |args, active, _, _| { variant::eval_parse_json(args[0], active, false) }
            ),
            scalar_entry!(ToJson, Any, (1, Some(1)), true, |args, active, _, _| {
                variant::eval_to_json(args[0], active)
            }),
            scalar_entry!(
                ArrayElement,
                Subscript,
                (2, Some(2)),
                true,
                variant::eval_subscript
            ),
            scalar_entry!(
                ArraySlice,
                Subscript,
                (3, Some(3)),
                true,
                variant::eval_subscript
            ),
            scalar_entry!(
                VariantGet,
                JSON_KEYS,
                (2, Some(2)),
                true,
                |args, active, _, len| {
                    variant::eval_variant_get(args, active, false, false, len)
                }
            ),
            scalar_entry!(
                VariantGetStr,
                JSON_KEYS,
                (2, Some(2)),
                true,
                |args, active, _, len| {
                    variant::eval_variant_get(args, active, true, false, len)
                }
            ),
            scalar_entry!(
                VariantGetField,
                JSON_KEYS,
                (2, Some(2)),
                true,
                |args, active, _, len| {
                    variant::eval_variant_get(args, active, false, true, len)
                }
            ),
            scalar_entry!(
                VariantGetFieldStr,
                JSON_KEYS,
                (2, Some(2)),
                true,
                |args, active, _, len| { variant::eval_variant_get(args, active, true, true, len) }
            ),
            scalar_entry!(
                JsonExtract,
                JSON_KEYS,
                (2, Some(2)),
                true,
                |args, active, _, len| {
                    variant::eval_variant_get(args, active, false, false, len)
                }
            ),
            scalar_entry!(
                JsonExtractString,
                JSON_KEYS,
                (2, Some(2)),
                true,
                |args, active, _, len| {
                    variant::eval_variant_get(args, active, true, false, len)
                }
            ),
            scalar_entry!(
                VariantTypeof,
                Coerce(&[NullableVariant]),
                (1, Some(1)),
                false,
                |args, active, _, _| { variant::eval_variant_typeof(args[0], active) }
            ),
            scalar_entry!(
                ArrayLength,
                Coerce(&[NullableVariant]),
                (1, Some(1)),
                false,
                |args, active, _, _| { variant::eval_array_length(args[0], active) }
            ),
            scalar_entry!(
                SamplePriority,
                Priority,
                (3, Some(3)),
                true,
                |args, active, _, len| {
                    use goose_vector::Int64;
                    use goose_vector::Int64Type;
                    let ordinals = args[0].view::<Int64Type>().ok_or_else(|| {
                        FunctionError::type_mismatch("Sampling requires integer ordinals")
                    })?;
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
                                (goose_ir::sample_bits(index ^ goose_ir::sample_bits(seed as u64))
                                    ^ (1u64 << 63)) as i64,
                            )
                        },
                    ))
                }
            ),
            scalar_entry!(MakeMap, Map, (2, Some(2)), true, |args, active, _, len| {
                variant::eval_map(args[0], args[1], active, len)
            }),
            scalar_entry!(MakeArray, Any, (0, None), true, |args, active, _, len| {
                variant::eval_make_array(args, active, len)
            }),
            scalar_entry!(
                ObjectKeys,
                Coerce(&[NullableVariant]),
                (1, Some(1)),
                true,
                |args, active, _, _| { variant::eval_object_keys(args[0], active) }
            ),
            scalar_entry!(
                IsNullValue,
                Coerce(&[NullableVariant]),
                (1, Some(1)),
                false,
                |args, active, _, _| { variant::eval_is_null_value(args[0], active) }
            ),
            scalar_entry!(
                JsonObject,
                JsonObject,
                (0, None),
                true,
                |args, active, _, len| variant_ops::eval_json_object(args, active, len)
            ),
            scalar_entry!(JsonSet, JsonSet, (3, None), true, |args, active, _, len| {
                variant_ops::eval_json_set(args, active, len)
            }),
            scalar_entry!(
                JsonRemove,
                JsonRemove,
                (2, None),
                true,
                |args, active, _, len| variant_ops::eval_json_remove(args, active, len)
            ),
            scalar_entry!(
                StripNullValues,
                StrictVariant,
                (1, Some(1)),
                true,
                |args, active, _, len| variant_ops::eval_strip_null_values(args[0], active, len)
            ),
            scalar_entry!(
                JsonValid,
                Overloads {
                    signatures: &[&[Utf8], &[Variant]],
                    null_defaults: &[Utf8],
                },
                (1, Some(1)),
                false,
                |args, active, _, len| variant_ops::eval_json_valid(args[0], active, len)
            ),
            scalar_entry!(
                ArrayContains,
                ArrayLookup,
                (2, Some(2)),
                true,
                |args, active, _, len| variant_ops::eval_array_contains(args, active, len)
            ),
            scalar_entry!(
                ArrayPosition,
                ArrayLookup,
                (2, Some(2)),
                true,
                |args, active, _, len| variant_ops::eval_array_position(args, active, len)
            ),
            scalar_entry!(
                ArrayConcat,
                StrictVariant,
                (2, None),
                true,
                |args, active, _, len| variant_ops::eval_array_concat(args, active, len)
            ),
            scalar_entry!(
                ArrayCompact,
                StrictVariant,
                (1, Some(1)),
                true,
                |args, active, _, len| variant_ops::eval_array_compact(args[0], active, len)
            ),
            scalar_entry!(
                ArrayDistinct,
                StrictVariant,
                (1, Some(1)),
                true,
                |args, active, _, len| variant_ops::eval_array_distinct(args[0], active, len)
            ),
            scalar_entry!(
                ArraySort,
                ArraySort,
                (1, Some(2)),
                true,
                |args, active, _, len| variant_ops::eval_array_sort(args, active, len)
            ),
            scalar_entry!(
                ArrayToString,
                ArrayToString,
                (2, Some(2)),
                true,
                |args, active, _, len| variant_ops::eval_array_to_string(args, active, len)
            ),
            scalar_entry!(
                ArraysOverlap,
                StrictVariant,
                (2, Some(2)),
                true,
                |args, active, _, len| variant_ops::eval_arrays_overlap(args, active, len)
            ),
        ];

        for entry in entries {
            self.scalars.insert(entry.func, entry);
        }
    }

    fn register_default_aggregates(&mut self) {
        for (func, name, nullable) in [
            (AggFunc::Count, "COUNT", false),
            (AggFunc::Sum, "SUM", true),
            (AggFunc::Min, "MIN", true),
            (AggFunc::Max, "MAX", true),
            (AggFunc::Avg, "AVG", true),
            (AggFunc::StddevPop, "STDDEV_POP", true),
            (AggFunc::VarSamp, "VAR_SAMP", true),
            (AggFunc::SkewnessSamp, "SKEWNESS_SAMP", true),
            (AggFunc::SkewnessPop, "SKEWNESS_POP", true),
            (AggFunc::KurtosisSamp, "KURTOSIS_SAMP", true),
            (AggFunc::KurtosisPop, "KURTOSIS_POP", true),
            (AggFunc::VarPop, "VAR_POP", true),
            (AggFunc::Corr, "CORR", true),
            (AggFunc::CovarPop, "COVAR_POP", true),
            (AggFunc::CovarSamp, "COVAR_SAMP", true),
            (AggFunc::StddevSamp, "STDDEV_SAMP", true),
            (AggFunc::StddevSampCentered, "STDDEV_SAMP", true),
            (AggFunc::AnyValue, "ANY_VALUE", true),
            (AggFunc::BoolAnd, "BOOL_AND", true),
            (AggFunc::BoolOr, "BOOL_OR", true),
            (AggFunc::ArgMax, "ARG_MAX", true),
            (AggFunc::ArgMin, "ARG_MIN", true),
            (AggFunc::StringAgg, "STRING_AGG", true),
            (AggFunc::ArrayAgg, "ARRAY_AGG", true),
            (AggFunc::JsonObjectAgg, "JSON_OBJECT_AGG", true),
            (AggFunc::ApproxCountDistinct, "APPROX_COUNT_DISTINCT", false),
            (AggFunc::ApproxPercentile, "APPROX_PERCENTILE", true),
            (AggFunc::ApproxQuantile, "APPROX_QUANTILE", true),
            (AggFunc::ApproxQuantiles, "APPROX_QUANTILES", true),
            (AggFunc::BitAndAgg, "BIT_AND_AGG", true),
            (AggFunc::BitOrAgg, "BIT_OR_AGG", true),
            (AggFunc::BitXorAgg, "BIT_XOR_AGG", true),
            (AggFunc::Median, "MEDIAN", true),
            (AggFunc::Mode, "MODE", true),
            (AggFunc::PercentileDisc, "PERCENTILE_DISC", true),
            (AggFunc::PercentileCont, "PERCENTILE_CONT", true),
        ] {
            self.aggregates.insert(
                func,
                AggregateDescriptor {
                    func,
                    name,
                    nullable,
                },
            );
        }
    }

    fn register_default_windows(&mut self) {
        for (func, name, nullable) in [
            (WindowFunc::RowNumber, "ROW_NUMBER", false),
            (WindowFunc::Rank, "RANK", false),
            (WindowFunc::DenseRank, "DENSE_RANK", false),
            (WindowFunc::Ntile, "NTILE", true),
            (WindowFunc::PercentRank, "PERCENT_RANK", false),
            (WindowFunc::CumeDist, "CUME_DIST", false),
            (WindowFunc::Count, "COUNT", false),
            (WindowFunc::Sum, "SUM", true),
            (WindowFunc::Avg, "AVG", true),
            (WindowFunc::StddevSamp, "STDDEV_SAMP", true),
            (WindowFunc::SkewnessSamp, "SKEWNESS_SAMP", true),
            (WindowFunc::SkewnessPop, "SKEWNESS_POP", true),
            (WindowFunc::KurtosisSamp, "KURTOSIS_SAMP", true),
            (WindowFunc::KurtosisPop, "KURTOSIS_POP", true),
            (WindowFunc::Min, "MIN", true),
            (WindowFunc::Max, "MAX", true),
            (WindowFunc::Lag, "LAG", true),
            (WindowFunc::Lead, "LEAD", true),
            (WindowFunc::FirstValue, "FIRST_VALUE", true),
            (WindowFunc::LastValue, "LAST_VALUE", true),
            (WindowFunc::NthValue, "NTH_VALUE", true),
        ] {
            self.windows.insert(
                func,
                WindowDescriptor {
                    func,
                    name,
                    nullable,
                },
            );
        }
    }

    pub fn scalar(&self, func: ScalarFunc) -> Option<&ScalarFuncEntry> {
        self.scalars.get(&func)
    }

    pub fn binary(&self, op: BinaryOp) -> Option<&BinaryOpEntry> {
        self.binaries.get(&op)
    }

    pub fn unary(&self, op: UnaryOp) -> Option<&UnaryOpEntry> {
        self.unaries.get(&op)
    }

    pub fn aggregate(&self, func: AggFunc) -> Option<&AggregateDescriptor> {
        self.aggregates.get(&func)
    }

    pub fn aggregates(&self) -> impl Iterator<Item = &AggregateDescriptor> {
        self.aggregates.values()
    }

    pub fn windows(&self) -> impl Iterator<Item = &WindowDescriptor> {
        self.windows.values()
    }

    pub fn window(&self, func: WindowFunc) -> Option<&WindowDescriptor> {
        self.windows.get(&func)
    }

    pub fn eval_binary(
        &self,
        op: BinaryOp,
        lhs: &Vector,
        rhs: &Vector,
        active: Option<&SelectivityVector>,
        out_type: &DataType,
    ) -> exn::Result<Vector, FunctionError> {
        let entry = self
            .binary(op)
            .ok_or_else(|| FunctionError::invalid_sql(format!("Unregistered binary op: {op}")))?;
        (entry.eval)(op, lhs, rhs, active, out_type)
    }

    pub fn eval_unary(
        &self,
        op: UnaryOp,
        arg: &Vector,
        active: Option<&SelectivityVector>,
        out_type: &DataType,
    ) -> exn::Result<Vector, FunctionError> {
        let entry = self
            .unary(op)
            .ok_or_else(|| FunctionError::invalid_sql(format!("Unregistered unary op: {op}")))?;
        (entry.eval)(op, arg, active, out_type)
    }

    pub fn eval_cast(
        &self,
        arg: &Vector,
        active: Option<&SelectivityVector>,
        target: &DataType,
    ) -> exn::Result<Vector, FunctionError> {
        cast::eval_cast(arg, active, target)
    }

    pub fn eval_try_cast(
        &self,
        arg: &Vector,
        active: Option<&SelectivityVector>,
        target: &DataType,
    ) -> exn::Result<Vector, FunctionError> {
        cast::eval_try_cast(arg, active, target)
    }

    pub fn eval_scalar(
        &self,
        func: ScalarFunc,
        args: &[&Vector],
        active: Option<&SelectivityVector>,
        out_type: &DataType,
        len: usize,
    ) -> exn::Result<Vector, FunctionError> {
        let entry = self.scalar(func).ok_or_else(|| {
            FunctionError::invalid_sql(format!("Unregistered scalar function: {func}"))
        })?;
        if args.len() < entry.sig.min_args || entry.sig.max_args.is_some_and(|max| args.len() > max)
        {
            exn::bail!(FunctionError::invalid_sql(format!(
                "Invalid argument count {} for {}",
                args.len(),
                entry.sig.name
            )));
        }
        if let [Vector::Dictionary(dict), rest @ ..] = args
            && let Some(result) = entry.eval_dictionary(dict, rest, active, out_type)?
        {
            return Ok(result);
        }
        let result = (entry.eval)(args, active, out_type, len)?;
        // Specialized scalar kernels may fold a batch to one broadcast value.
        // The registry exposes the same result validity as nonconstant inputs.
        if matches!(&result, Vector::Constant(c) if !c.value().is_null()) {
            return result
                .with_active_rows(active.and_then(SelectivityVector::bitmap))
                .map_err(FunctionError::from_vector);
        }
        Ok(result)
    }

    pub fn eval_range_binary(
        &self,
        op: BinaryOp,
        lhs: &DataRange,
        rhs: &DataRange,
        out_type: &DataType,
    ) -> Option<DataRange> {
        let entry = self.binary(op)?;
        (entry.eval_range)(op, lhs, rhs, out_type)
    }

    pub fn eval_range_unary(
        &self,
        op: UnaryOp,
        arg: &DataRange,
        out_type: &DataType,
    ) -> Option<DataRange> {
        let entry = self.unary(op)?;
        (entry.eval_range)(op, arg, out_type)
    }

    pub fn eval_range_cast(&self, arg: &DataRange, target: &DataType) -> Option<DataRange> {
        interval::eval_range_cast(arg, target)
    }

    pub fn eval_range_scalar(
        &self,
        func: ScalarFunc,
        args: &[&DataRange],
        out_type: &DataType,
    ) -> Option<DataRange> {
        let entry = self.scalar(func)?;
        (entry.eval_range)(args, out_type)
    }

    pub fn eval_scalar_cast(
        &self,
        arg: &ScalarValue,
        target: &DataType,
    ) -> exn::Result<ScalarValue, FunctionError> {
        let v = Vector::new_constant(arg.clone(), 1);
        let out = self.eval_cast(&v, None, target)?;
        Ok(out.get_scalar(0))
    }

    pub fn eval_scalar_try_cast(
        &self,
        arg: &ScalarValue,
        target: &DataType,
    ) -> exn::Result<ScalarValue, FunctionError> {
        let v = Vector::new_constant(arg.clone(), 1);
        let out = self.eval_try_cast(&v, None, target)?;
        Ok(out.get_scalar(0))
    }

    pub fn eval_scalar_func(
        &self,
        func: ScalarFunc,
        args: &[ScalarValue],
        out_type: &DataType,
    ) -> exn::Result<ScalarValue, FunctionError> {
        let vecs: Vec<Vector> = args
            .iter()
            .map(|sv| Vector::new_constant(sv.clone(), 1))
            .collect();
        let refs: Vec<&Vector> = vecs.iter().collect();
        let out = self.eval_scalar(func, &refs, None, out_type, 1)?;
        Ok(out.get_scalar(0))
    }

    /// Evaluates a pure constant [`Expr`] on a 1-row dummy [`RowVector`] through `FuncRegistry`.
    ///
    /// Returns `None` if the expression references columns/subqueries/aggregates or raises a
    /// runtime error (e.g. `1 / 0` inside an unselected `CASE` arm must not fail at plan time).
    #[stacksafe]
    pub fn eval_constant_expr(&self, expr: &Expr) -> Option<ScalarValue> {
        // Construct a canonical 1-row empty-schema RowVector to anchor 1-row evaluation.
        let one_row = RowVector::new_with_rows(Arc::new(Schema::empty()), Vec::new(), 1).ok()?;
        let vec = self.eval_const_vec_result(expr, &one_row).ok()??;
        Some(vec.get_scalar(0))
    }

    #[stacksafe]
    fn eval_const_vec_result(
        &self,
        expr: &Expr,
        batch: &RowVector,
    ) -> exn::Result<Option<Vector>, FunctionError> {
        macro_rules! child {
            ($expr:expr) => {
                match self.eval_const_vec_result($expr, batch)? {
                    Some(vector) => vector,
                    None => return Ok(None),
                }
            };
        }

        let n = batch.num_rows;
        let result = match expr {
            Expr::Literal(v) => Vector::new_constant(v.clone(), n),
            Expr::Try(expr) => {
                if expr.any_expr(&mut |node| {
                    matches!(
                        node,
                        Expr::Column { .. }
                            | Expr::OuterColumn { .. }
                            | Expr::ScalarSubquery(_)
                            | Expr::InSubquery { .. }
                            | Expr::Exists { .. }
                            | Expr::Aggregate { .. }
                    )
                }) {
                    return Ok(None);
                }
                let data_type = expr
                    .data_type(&batch.schema)
                    .map_err(FunctionError::from_ir)?;
                return match self.eval_const_vec_result(expr, batch) {
                    Err(error) if error.code.is_try_recoverable() => {
                        Ok(Some(Vector::new_null(data_type, n)))
                    }
                    result => result,
                };
            }
            Expr::Cast { expr, data_type } => self.eval_cast(&child!(expr), None, data_type)?,
            Expr::TryCast { expr, data_type } => {
                self.eval_try_cast(&child!(expr), None, data_type)?
            }
            Expr::UnaryExpr {
                op,
                expr,
                data_type,
            } => self.eval_unary(*op, &child!(expr), None, data_type)?,
            Expr::BinaryExpr {
                left,
                op,
                right,
                data_type,
            } => {
                let left = child!(left);
                let short_circuit = op.is_logical()
                    && matches!(
                        (op, left.get_scalar(0)),
                        (BinaryOp::And, ScalarValue::Boolean(false))
                            | (BinaryOp::Or, ScalarValue::Boolean(true))
                    );
                if short_circuit {
                    return Ok(Some(left));
                }
                self.eval_binary(*op, &left, &child!(right), None, data_type)?
            }
            Expr::IsNull(inner) => crate::eval_is_null(&child!(inner), false),
            Expr::IsNotNull(inner) => crate::eval_is_null(&child!(inner), true),
            Expr::InList {
                expr,
                list,
                negated,
            } if !list.is_empty() => {
                let lhs = child!(expr);
                if lhs.get_scalar(0).is_null() {
                    Vector::new_null(DataType::Boolean, n)
                } else {
                    let mut found = false;
                    let mut saw_null = false;
                    for item in list {
                        let rhs = child!(item);
                        let eq =
                            self.eval_binary(BinaryOp::Eq, &lhs, &rhs, None, &DataType::Boolean)?;
                        match eq.get_scalar(0) {
                            ScalarValue::Boolean(true) => {
                                found = true;
                                break;
                            }
                            ScalarValue::Null(_) => saw_null = true,
                            _ => {}
                        }
                    }
                    let out = if found {
                        ScalarValue::Boolean(!*negated)
                    } else if saw_null {
                        ScalarValue::Null(DataType::Boolean)
                    } else {
                        ScalarValue::Boolean(*negated)
                    };
                    Vector::new_constant(out, n)
                }
            }
            Expr::ScalarFunction {
                func: ScalarFunc::Coalesce,
                args,
                data_type,
            } => {
                for arg in args {
                    let value = child!(arg);
                    if !value.get_scalar(0).is_null() {
                        let result =
                            if *data_type == DataType::Null || value.data_type() == *data_type {
                                value
                            } else {
                                self.eval_cast(&value, None, data_type)?
                            };
                        return Ok(Some(result));
                    }
                }
                Vector::new_null(data_type.clone(), n)
            }
            Expr::ScalarFunction {
                func,
                args,
                data_type,
            } => {
                if !func.is_deterministic() {
                    return Ok(None);
                }
                let mut vectors = Vec::with_capacity(args.len());
                for arg in args {
                    vectors.push(child!(arg));
                }
                let refs: Vec<&Vector> = vectors.iter().collect();
                let out_dt = if *data_type != DataType::Null {
                    data_type.clone()
                } else {
                    expr.data_type(&batch.schema)
                        .map_err(FunctionError::from_ir)?
                };
                self.eval_scalar(*func, &refs, None, &out_dt, n)?
            }
            _ => return Ok(None),
        };
        Ok(Some(result))
    }
}

fn eval_coalesce(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out_type: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    let mut target_dt = out_type.clone();
    if target_dt == DataType::Null {
        for a in args {
            let t = a.data_type();
            if t != DataType::Null {
                target_dt = if target_dt == DataType::Null {
                    t
                } else {
                    DataType::super_type(&target_dt, &t).unwrap_or(target_dt)
                };
            }
        }
    }
    if len == 0 || target_dt == DataType::Null || active.is_some_and(|s| s.active_count() == 0) {
        return Ok(Vector::new_null(target_dt, len));
    }
    let mask = active.and_then(SelectivityVector::bitmap);
    if mask.is_none()
        && let Some(first) = args.first().filter(|first| !first.may_have_nulls())
    {
        return cast_vector_with_active(first, None, &target_dt, false)
            .map_err(FunctionError::from_vector);
    }
    if let Some(first) = args
        .iter()
        .find(|v| !matches!(v, Vector::Constant(c) if c.value().is_null()))
        && matches!(first, Vector::Constant(_))
    {
        return cast_vector_with_active(first, mask, &target_dt, false)
            .map_err(FunctionError::from_vector);
    }

    // Two inputs with the same numeric type need neither casts nor a gather
    // permutation. Mixed types still cast only rows that need the next value.
    if let [left, right] = args
        && left.data_type() == target_dt
        && right.data_type() == target_dt
    {
        goose_vector::with_number_types!(|T| {
            if target_dt == <T as goose_vector::ConcreteType>::default_data_type() {
                return Ok(crate::vectorize::vectorize_2_nullable::<T, T, T, _>(
                    left.view::<T>().expect("common numeric type"),
                    right.view::<T>().expect("common numeric type"),
                    active,
                    (),
                    Option::or,
                ));
            }
        });
    }

    let mut remaining = mask.cloned().unwrap_or_else(|| Bitmap::new_all_set(len));
    let mut order = vec![u32::MAX; len];
    let mut parts = Vec::new();
    let mut written = 0u32;
    for &arg in args {
        if matches!(arg, Vector::Constant(c) if c.value().is_null()) {
            continue;
        }
        let valid = arg.null_bitmap();
        let chosen = valid
            .as_ref()
            .map_or_else(|| remaining.clone(), |valid| remaining.bitwise_and(valid));
        if !chosen.any_set() {
            continue;
        }
        let input = if arg.data_type() == target_dt {
            std::borrow::Cow::Borrowed(arg)
        } else {
            std::borrow::Cow::Owned(
                cast_vector_with_active(arg, Some(&chosen), &target_dt, false)
                    .map_err(FunctionError::from_vector)?,
            )
        };
        let mut rows = Vec::with_capacity(chosen.count_ones());
        for row in chosen.iter_set_bits() {
            rows.push(row as u32);
            order[row] = written;
            written += 1;
        }
        parts.push(input.take_shared(&rows));
        let Some(valid) = valid else { break };
        remaining = remaining.bitwise_and(&valid.bitwise_not());
        if !remaining.any_set() {
            break;
        }
    }
    if parts.is_empty() {
        return Ok(Vector::new_null(target_dt, len));
    }
    if parts.len() == 1 && written as usize == len {
        return Ok(parts.pop().unwrap());
    }
    if written as usize != len {
        parts.push(Vector::new_null(target_dt.clone(), 1));
        for row in &mut order {
            if *row == u32::MAX {
                *row = written;
            }
        }
    }
    let parts: Vec<_> = parts.iter().collect();
    let result = Vector::concat(&target_dt, &parts).map_err(FunctionError::from_vector)?;
    Ok(result.take_shared(&order))
}

fn nullif_pair(
    a: &ScalarValue,
    b: &ScalarValue,
    target_dt: &DataType,
) -> exn::Result<ScalarValue, FunctionError> {
    if a.is_null() {
        return Ok(ScalarValue::Null(target_dt.clone()));
    }
    if b.is_null() {
        return if a.data_type() == *target_dt || *target_dt == DataType::Null {
            Ok(a.clone())
        } else {
            Ok(a.cast_to(target_dt).map_err(FunctionError::from_ir)?)
        };
    }
    let ta = a.data_type();
    let tb = b.data_type();
    let equal = if ta == tb || (ta.is_numeric() && tb.is_numeric()) {
        a.sql_partial_cmp(b).is_some_and(|o| o.is_eq())
    } else {
        let common = DataType::super_type(&ta, &tb).ok_or_else(|| {
            FunctionError::type_mismatch(format!("Incompatible types in NULLIF: {ta} and {tb}"))
        })?;
        let ac = a.cast_to(&common).map_err(FunctionError::from_ir)?;
        let bc = b.cast_to(&common).map_err(FunctionError::from_ir)?;
        ac.sql_partial_cmp(&bc).is_some_and(|o| o.is_eq())
    };
    if equal {
        Ok(ScalarValue::Null(target_dt.clone()))
    } else if a.data_type() == *target_dt || *target_dt == DataType::Null {
        Ok(a.clone())
    } else {
        Ok(a.cast_to(target_dt).map_err(FunctionError::from_ir)?)
    }
}

/// Active rows on which same-type NULLIF preserves the left operand,
/// including its existing validity. A NULL right operand never matches.
pub fn nullif_keep(
    left: &Vector,
    right: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<SelectivityVector, FunctionError> {
    let equal = crate::kernels::eval_cmp_selection_with_active(left, BinaryOp::Eq, right, active)
        .map_err(FunctionError::from_vector)?;
    Ok(active
        .cloned()
        .unwrap_or_else(|| SelectivityVector::all(left.len()))
        .difference(&equal))
}

fn eval_nullif(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out_type: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if args.len() != 2 {
        exn::bail!(FunctionError::invalid_sql(format!(
            "NULLIF expects 2 arguments, got {}",
            args.len()
        )));
    }
    let target_dt = if *out_type != DataType::Null {
        out_type.clone()
    } else {
        args[0].data_type()
    };
    if matches!(args[0], Vector::Constant(c) if c.value().is_null()) {
        return Ok(Vector::new_null(target_dt, len));
    }
    // Reuse the left payload and clear exactly the rows where equality is true.
    // A NULL right operand must leave the left value intact.
    if args[0].data_type() == target_dt
        && args[1].data_type() == target_dt
        && !matches!(target_dt, DataType::Null | DataType::Variant)
        && args.iter().any(|v| !matches!(v, Vector::Constant(_)))
    {
        let keep = nullif_keep(args[0], args[1], active)?;
        if keep.is_empty_selection() {
            return Ok(Vector::new_null(target_dt, len));
        }
        if let Vector::Constant(c) = args[0] {
            // A masked Boolean owns a values bitmap and borrows the keep mask.
            // Other non-null broadcasts store one copy and a code per row.
            let payload = match c.value() {
                ScalarValue::Utf8(s) => s.len(),
                ScalarValue::Binary(b) => b.len(),
                _ => 0,
            };
            let broadcast = args[0].cast_workspace(&target_dt, !keep.is_all_selected());
            goose_vector::eval_memory::try_reserve_eval_bytes(payload.saturating_add(broadcast))
                .map_err(FunctionError::from_vector)?;
        }
        return args[0]
            .clone()
            .with_active_rows(keep.bitmap())
            .map_err(FunctionError::from_vector);
    }
    crate::vectorize::eval_masked_scalar(args, active, &target_dt, len, |row| {
        nullif_pair(&row[0], &row[1], &target_dt)
    })
}

/// Helper to construct a 1-row [`RowVector`] from scalar values (useful for tests and
/// constant evaluation).
pub fn single_row_batch(
    fields: Vec<Field>,
    values: Vec<ScalarValue>,
) -> exn::Result<RowVector, FunctionError> {
    let cols = values
        .into_iter()
        .map(|sv| Vector::new_constant(sv, 1))
        .collect();
    RowVector::new_with_rows(Arc::new(Schema::new(fields)), cols, 1)
        .map_err(FunctionError::from_vector)
}
