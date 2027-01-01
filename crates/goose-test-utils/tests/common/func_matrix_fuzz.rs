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

//! Universal `FuncRegistry` x Vector-Encoding Matrix Differential Fuzzer.
//!
//! Compares every deterministic `ScalarFunc`, `BinaryOp`, `UnaryOp`, `Cast`/`TryCast`,
//! selection/hash/structural/decimal-product/variant-path kernel, and `AggFunc` kernel across
//! adversarial vector encodings (`Flat`, `FlatSliced`, `Constant`, `ConstantSliced`, `Dictionary`,
//! `DictionarySliced`, `SharedDictWithCol0`) and `SelectivityVector` masks against a contiguous
//! `Flat` active-only golden reference. Poison values are injected into inactive rows, sliced-out
//! prefix/suffix regions, and unreferenced dictionary slots.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;

use goose_exec::HashAggMode;
use goose_exec::OperatorMetrics;
use goose_exec::test_utils::operators::hash_agg::HashAggExec;
use goose_function::FuncRegistry;
use goose_function::eval_between_selection;
use goose_function::eval_cmp_selection_with_active;
use goose_function::eval_distinct_selection;
use goose_function::eval_is_null;
use goose_function::hash_key_column;
use goose_function::hash_key_row;
use goose_function::hash_vector;
use goose_function::kernels::try_adjusted_decimal_product_selected;
use goose_function::select_boolean;
use goose_function::type_check;
use goose_function::variant::eval_variant_field_path;
use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::DataType as DT;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::ScalarFunc as SF;
use goose_ir::ScalarValue as V;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::UnaryOp;
use goose_ir::UntypedExpr;
use goose_ir::variant::parse_json;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::GooseFrame;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

const DEFAULT_FUZZ_CASES: usize = 1_500;
const DEFAULT_BASE_SEED: u64 = 0x7a3f_9c1b_4e2d_8051;

const SINT_TYPES: &[DT] = &[DT::Int8, DT::Int16, DT::Int32, DT::Int64];
const INT_TYPES: &[DT] = &[
    DT::Int8,
    DT::Int16,
    DT::Int32,
    DT::Int64,
    DT::UInt8,
    DT::UInt16,
    DT::UInt32,
    DT::UInt64,
];
const DEC_TYPES: &[DT] = &[
    DT::Decimal(10, 2),
    DT::Decimal(18, 4),
    DT::Decimal(28, 6),
    DT::Decimal(38, 2),
];
const NUM_TYPES: &[DT] = &[
    DT::Int8,
    DT::Int16,
    DT::Int32,
    DT::Int64,
    DT::UInt8,
    DT::UInt16,
    DT::UInt32,
    DT::UInt64,
    DT::Float32,
    DT::Float64,
    DT::Decimal(10, 2),
    DT::Decimal(18, 4),
    DT::Decimal(38, 2),
];
const ORD_TYPES: &[DT] = &[
    DT::Boolean,
    DT::Int8,
    DT::Int32,
    DT::Int64,
    DT::UInt64,
    DT::Float32,
    DT::Float64,
    DT::Decimal(10, 2),
    DT::Decimal(18, 4),
    DT::Decimal(38, 2),
    DT::Date32,
    DT::TimestampMicros,
    DT::Utf8,
    DT::Binary,
];
const ALL_TYPES: &[DT] = &[
    DT::Boolean,
    DT::Int8,
    DT::Int16,
    DT::Int32,
    DT::Int64,
    DT::UInt8,
    DT::UInt16,
    DT::UInt32,
    DT::UInt64,
    DT::Float32,
    DT::Float64,
    DT::Decimal(10, 2),
    DT::Decimal(18, 4),
    DT::Decimal(38, 2),
    DT::Date32,
    DT::TimestampMicros,
    DT::Utf8,
    DT::Binary,
    DT::Variant,
];
const ALL_BINARY_OPS: &[BinaryOp] = &[
    BinaryOp::Add,
    BinaryOp::Sub,
    BinaryOp::Mul,
    BinaryOp::Div,
    BinaryOp::IntDiv,
    BinaryOp::Mod,
    BinaryOp::BitAnd,
    BinaryOp::BitOr,
    BinaryOp::BitXor,
    BinaryOp::ShiftLeft,
    BinaryOp::ShiftRight,
    BinaryOp::Eq,
    BinaryOp::NotEq,
    BinaryOp::Lt,
    BinaryOp::LtEq,
    BinaryOp::Gt,
    BinaryOp::GtEq,
    BinaryOp::IsDistinctFrom,
    BinaryOp::IsNotDistinctFrom,
    BinaryOp::And,
    BinaryOp::Or,
];
const ALL_AGG_FUNCS: &[AggFunc] = &[
    AggFunc::Count,
    AggFunc::Sum,
    AggFunc::Avg,
    AggFunc::Min,
    AggFunc::Max,
    AggFunc::BoolAnd,
    AggFunc::BoolOr,
    AggFunc::BitAndAgg,
    AggFunc::BitOrAgg,
    AggFunc::BitXorAgg,
    AggFunc::StddevSamp,
    AggFunc::StddevPop,
    AggFunc::VarSamp,
    AggFunc::VarPop,
    AggFunc::SkewnessSamp,
    AggFunc::SkewnessPop,
    AggFunc::KurtosisSamp,
    AggFunc::KurtosisPop,
    AggFunc::Corr,
    AggFunc::CovarPop,
    AggFunc::CovarSamp,
    AggFunc::ArgMin,
    AggFunc::ArgMax,
    AggFunc::StringAgg,
    AggFunc::ArrayAgg,
    AggFunc::ApproxQuantile,
    AggFunc::ApproxCountDistinct,
    AggFunc::Median,
];

#[derive(Clone)]
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed | 1)
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn gen_range(&mut self, upper: usize) -> usize {
        if upper == 0 {
            0
        } else {
            (self.next_u64() as usize) % upper
        }
    }

    fn gen_bool(&mut self, num: usize, den: usize) -> bool {
        self.gen_range(den) < num
    }

    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.gen_range(items.len())]
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ValueDomain {
    General,
    SmallInt,
    PosSmallInt,
    PosNonZeroInt,
    SmallShift,
    UnitFloat,
    PosFloat,
    DateUnit,
    StrftimeFmt,
    Timezone,
    DateStr,
    TsStr,
    JsonText,
    JsonPath,
    RegexPat,
    RegexFlags,
    LikePat,
    EscapeChar,
    HexText,
    Base64Text,
    SortDir,
    QuantOp,
    QuantKind,
    Separator,
    VarArray,
    VarObject,
    VarKeyArray,
}

#[derive(Clone, Debug)]
enum FuzzOp {
    Scalar {
        func: SF,
        arg_types: Vec<DT>,
        out_type: DT,
        domains: Vec<ValueDomain>,
    },
    Binary {
        op: BinaryOp,
        lhs_type: DT,
        rhs_type: DT,
        out_type: DT,
        rhs_domain: ValueDomain,
    },
    Unary {
        op: UnaryOp,
        arg_type: DT,
        out_type: DT,
    },
    Cast {
        src_type: DT,
        dst_type: DT,
        try_mode: bool,
        src_domain: ValueDomain,
    },
    CmpSelection {
        op: BinaryOp,
        lhs_type: DT,
        rhs_type: DT,
    },
    DistinctSelection {
        op: BinaryOp,
        lhs_type: DT,
        rhs_type: DT,
    },
    BetweenSelection {
        arg_type: DT,
        low: V,
        high: V,
    },
    IsNull {
        arg_type: DT,
        negated: bool,
    },
    SelectBoolean {
        expected: bool,
    },
    HashVector {
        arg_types: Vec<DT>,
    },
    VectorStructural {
        arg_type: DT,
    },
    DecimalProduct {
        factor_type: DT,
        input_type: DT,
        literal: V,
        adj_op: BinaryOp,
        literal_left: bool,
        intermediate: DT,
        output: DT,
    },
    VariantFieldPath {
        src_type: DT,
        fields: Vec<String>,
        as_text: bool,
    },
    Aggregate {
        func: AggFunc,
        grouped: bool,
        distinct: bool,
        group_type: Option<DT>,
        arg_types: Vec<DT>,
        domains: Vec<ValueDomain>,
        const_extra: Option<V>,
    },
}

impl FuzzOp {
    fn arg_types(&self) -> Vec<DT> {
        match self {
            Self::Scalar { arg_types, .. } | Self::HashVector { arg_types } => arg_types.clone(),
            Self::Binary {
                lhs_type, rhs_type, ..
            }
            | Self::CmpSelection {
                lhs_type, rhs_type, ..
            }
            | Self::DistinctSelection {
                lhs_type, rhs_type, ..
            } => {
                vec![lhs_type.clone(), rhs_type.clone()]
            }
            Self::DecimalProduct {
                factor_type,
                input_type,
                ..
            } => {
                vec![factor_type.clone(), input_type.clone()]
            }
            Self::Unary { arg_type, .. }
            | Self::BetweenSelection { arg_type, .. }
            | Self::IsNull { arg_type, .. }
            | Self::VectorStructural { arg_type } => vec![arg_type.clone()],
            Self::Cast { src_type, .. } | Self::VariantFieldPath { src_type, .. } => {
                vec![src_type.clone()]
            }
            Self::SelectBoolean { .. } => vec![DT::Boolean],
            Self::Aggregate {
                grouped,
                group_type,
                arg_types,
                ..
            } => {
                let mut all = Vec::new();
                if *grouped && let Some(gt) = group_type {
                    all.push(gt.clone());
                }
                all.extend(arg_types.iter().cloned());
                all
            }
        }
    }

    fn arg_domains(&self) -> Vec<ValueDomain> {
        use ValueDomain as D;
        match self {
            Self::Scalar { domains, .. } => domains.clone(),
            Self::Binary { rhs_domain, .. } => vec![D::General, *rhs_domain],
            Self::Cast { src_domain, .. } => vec![*src_domain],
            Self::VariantFieldPath { src_type, .. } => vec![if *src_type == DT::Utf8 {
                D::JsonText
            } else {
                D::VarObject
            }],
            Self::Aggregate {
                grouped, domains, ..
            } => {
                let mut all = if *grouped {
                    vec![D::SmallInt]
                } else {
                    Vec::new()
                };
                all.extend(domains.iter().copied());
                all
            }
            _ => vec![D::General; self.arg_types().len()],
        }
    }
}

#[derive(Clone, Debug)]
enum EncodingPlan {
    Flat,
    FlatSliced {
        prefix: usize,
        suffix: usize,
    },
    Constant,
    ConstantSliced {
        prefix: usize,
        suffix: usize,
    },
    Dictionary {
        unused_poison_entries: usize,
        null_mode: DictNullMode,
        permuted: bool,
        slice: Option<(usize, usize)>,
    },
    SharedDictWithCol0 {
        null_mode: DictNullMode,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DictNullMode {
    IndexNulls,
    ValueNulls,
    Mixed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SelKind {
    None,
    All,
    Empty,
    Bitmap,
    BitmapSliced { prefix: usize },
    Indices,
}

#[derive(Clone, Debug)]
struct FuzzCase {
    op: FuzzOp,
    len: usize,
    active_mask: Vec<bool>,
    sel_kind: SelKind,
    columns: Vec<Vec<V>>,
    encodings: Vec<EncodingPlan>,
    salt: u64,
}

fn var_json(s: &str) -> V {
    V::Variant(parse_json(s).expect("valid test json"))
}

fn decimal_max(precision: u8) -> i128 {
    10i128.pow(u32::from(precision)) - 1
}

fn gen_poison_value(dt: &DT, domain: ValueDomain, rng: &mut Rng) -> V {
    match dt {
        DT::Null => V::Null(DT::Null),
        DT::Boolean => V::Boolean(rng.gen_bool(1, 2)),
        DT::Int8 => V::Int8(*rng.pick(&[0, i8::MIN, i8::MAX, -1])),
        DT::Int16 => V::Int16(*rng.pick(&[0, i16::MIN, i16::MAX, -1])),
        DT::Int32 => V::Int32(*rng.pick(&[0, i32::MIN, i32::MAX, -1])),
        DT::Int64 => V::Int64(*rng.pick(match domain {
            ValueDomain::PosSmallInt | ValueDomain::PosNonZeroInt => {
                &[0, -1, i64::MIN, i64::MAX][..]
            }
            _ => &[0, i64::MIN, i64::MAX, -1, 1_000_000_000][..],
        })),
        DT::UInt8 => V::UInt8(*rng.pick(&[0, u8::MAX])),
        DT::UInt16 => V::UInt16(*rng.pick(&[0, u16::MAX])),
        DT::UInt32 => V::UInt32(*rng.pick(&[0, u32::MAX])),
        DT::UInt64 => V::UInt64(*rng.pick(&[0, u64::MAX])),
        DT::Float32 => V::Float32(*rng.pick(&[
            0.0,
            -0.0,
            -1.0,
            f32::NAN,
            f32::INFINITY,
            f32::NEG_INFINITY,
            f32::MAX,
        ])),
        DT::Float64 => V::Float64(*rng.pick(&[
            0.0,
            -0.0,
            -1.0,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::MAX,
            -1e300,
        ])),
        DT::Decimal(p, s) => {
            let max = decimal_max(*p);
            V::Decimal128(*rng.pick(&[0i128, max, -max, -1, 1]), *p, *s)
        }
        DT::Date32 => V::Date32(*rng.pick(&[i32::MIN, i32::MAX, -999_999_999])),
        DT::TimestampMicros => V::TimestampMicros(*rng.pick(&[i64::MIN, i64::MAX, 0])),
        DT::Utf8 => V::Utf8(
            (*rng.pick(&[
                "not_a_number",
                "[unclosed_regex",
                "invalid{json",
                "!not_base64!",
                "ZZZ_not_hex",
                "invalid_date_unit_poison_long_string",
                "Invalid/Timezone_Name",
                "bad_escape_long_payload_over_12_bytes",
                "%Q%Z%invalid_fmt",
                "",
            ]))
            .to_owned(),
        ),
        DT::Binary => V::Binary(vec![0xff, 0xfe, 0x00, 0x80, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10]),
        DT::Variant => var_json(rng.pick(&[
            "null",
            "\"not_an_array_or_object_poison\"",
            "12345",
            "{\"poison\":true}",
        ])),
        _ => V::Null(dt.clone()),
    }
}

fn gen_value(dt: &DT, domain: ValueDomain, allow_null: bool, rng: &mut Rng) -> V {
    use ValueDomain as D;
    if *dt == DT::Null || (allow_null && rng.gen_bool(1, 5)) {
        return V::Null(dt.clone());
    }
    match dt {
        DT::Null => V::Null(DT::Null),
        DT::Boolean => V::Boolean(rng.gen_bool(1, 2)),
        DT::Int8 => V::Int8(*rng.pick(match domain {
            D::SmallInt => &[-3, -1, 0, 1, 2, 5][..],
            D::SmallShift => &[0, 1, 2, 7, 8, -1][..],
            _ => &[0, 1, -1, 2, 63, 64, i8::MIN, i8::MAX][..],
        })),
        DT::Int16 => V::Int16(*rng.pick(match domain {
            D::SmallInt => &[-3, -1, 0, 1, 2, 5][..],
            D::SmallShift => &[0, 1, 7, 15, 16, -1][..],
            _ => &[0, 1, -1, 42, -99, i16::MIN, i16::MAX][..],
        })),
        DT::Int32 => V::Int32(*rng.pick(match domain {
            D::SmallInt => &[-3, -1, 0, 1, 2, 5, 12][..],
            D::PosSmallInt => &[0, 1, 2, 4, 65, 97, 0x2603][..],
            D::SmallShift => &[0, 1, 15, 31, 32, -1][..],
            _ => &[0, 1, -1, 7, 65, 1000, i32::MIN, i32::MAX][..],
        })),
        DT::Int64 => V::Int64(*rng.pick(match domain {
            D::SmallInt => &[-4, -1, 0, 1, 2, 3, 5, 12][..],
            D::PosSmallInt => &[-1, 0, 1, 2, 4, 12, 16][..],
            D::PosNonZeroInt => &[-1, 0, 1, 2, 3, 5, 10][..],
            D::SmallShift => &[0, 1, 7, 31, 63, 64, -1][..],
            _ => &[
                0,
                1,
                -1,
                2,
                -13,
                65,
                100,
                1_000_000,
                i32::MIN as i64,
                i32::MAX as i64,
                i64::MIN,
                i64::MAX,
            ][..],
        })),
        DT::UInt8 => V::UInt8(*rng.pick(match domain {
            D::SmallShift => &[0, 1, 7, 8][..],
            _ => &[0, 1, 2, 63, 64, u8::MAX - 1, u8::MAX][..],
        })),
        DT::UInt16 => V::UInt16(*rng.pick(match domain {
            D::SmallShift => &[0, 1, 15, 16][..],
            _ => &[0, 1, 42, 255, u16::MAX - 1, u16::MAX][..],
        })),
        DT::UInt32 => V::UInt32(*rng.pick(match domain {
            D::SmallShift => &[0, 1, 31, 32][..],
            _ => &[0, 1, 42, 1000, u32::MAX - 1, u32::MAX][..],
        })),
        DT::UInt64 => V::UInt64(*rng.pick(match domain {
            D::SmallShift => &[0, 1, 63, 64][..],
            _ => &[0, 1, 42, u32::MAX as u64, u64::MAX - 1, u64::MAX][..],
        })),
        DT::Float32 => V::Float32(*rng.pick(&[
            -0.0,
            0.0,
            1.0,
            -1.0,
            0.5,
            -2.5,
            f32::NAN,
            f32::INFINITY,
            f32::NEG_INFINITY,
            f32::MIN_POSITIVE / 2.0,
        ])),
        DT::Float64 => V::Float64(*rng.pick(match domain {
            D::UnitFloat => &[-2.0, -1.0, -0.5, -0.0, 0.0, 0.5, 1.0, 2.0, f64::NAN][..],
            D::PosFloat => &[
                -1.0,
                -0.0,
                0.0,
                0.25,
                0.5,
                1.0,
                2.0,
                10.0,
                f64::NAN,
                f64::INFINITY,
            ][..],
            D::SmallInt => &[-3.0, -1.0, -0.0, 0.0, 1.0, 2.5, 5.0][..],
            _ => &[
                -0.0,
                0.0,
                1.0,
                -1.0,
                0.5,
                -2.5,
                10.0,
                f64::NAN,
                f64::INFINITY,
                f64::NEG_INFINITY,
                f64::MIN_POSITIVE / 2.0,
            ][..],
        })),
        DT::Decimal(p, s) => {
            let max = decimal_max(*p);
            let unit = 10i128.pow((*s).max(0) as u32);
            let sample = 12345 % (max + 1);
            V::Decimal128(
                *rng.pick(&[
                    0,
                    1,
                    -1,
                    unit,
                    -unit,
                    unit / 2,
                    sample,
                    -sample,
                    max,
                    -max,
                    max - 1,
                ]),
                *p,
                *s,
            )
        }
        DT::Date32 => V::Date32(*rng.pick(&[0, -1, 1, 19_782, 19_723, -365, 20_088, 10_957])),
        DT::TimestampMicros => V::TimestampMicros(*rng.pick(&[
            0,
            -1,
            1,
            1_000_000,
            86_400_000_000,
            1_709_208_000_000_000,
            1_704_067_200_123_456,
            -86_400_000_000,
        ])),
        DT::Utf8 => V::Utf8(
            (*rng.pick(match domain {
                D::DateUnit => &[
                    "day", "month", "year", "hour", "minute", "second", "bad_unit",
                ][..],
                D::StrftimeFmt => &["%Y-%m-%d", "%Y/%m/%d %H:%M:%S", "%Y", "%invalid"][..],
                D::Timezone => &[
                    "UTC",
                    "+08:00",
                    "-05:00",
                    "America/New_York",
                    "Invalid/Zone",
                ][..],
                D::DateStr => &["2024-02-29", "1970-01-01", "2000-12-31", "not-a-date"][..],
                D::TsStr => &[
                    "2024-02-29 12:34:56",
                    "1970-01-01 00:00:00",
                    "2024-01-15 08:09:10.123456",
                    "not-a-ts",
                ][..],
                D::JsonText => &[
                    "null",
                    "true",
                    "42",
                    "\"hello_world_long_string\"",
                    "[1,2,3]",
                    "{\"a\":1,\"b\":\"long_nested_string_value\",\"c\":null}",
                    "{}",
                    "bad{json",
                    "{\"a\":1,\"b\":bad}",
                ][..],
                D::JsonPath => &["$.a", "$.b", "$.missing", "$[0]", "a", "$", "$bad["][..],
                D::RegexPat => &["a+", "[0-9]+", "([a-z]+)", "^hello", "[unclosed"][..],
                D::RegexFlags => &["", "i", "m", "s", "z"][..],
                D::LikePat => &["%a%", "hello%", "_b_", "exact_12byte", "%long_heap%", ""][..],
                D::EscapeChar => &["\\", "!", "#", "ab"][..],
                D::HexText => &[
                    "",
                    "00",
                    "deadbeef",
                    "48656c6c6f576f726c6431323334",
                    "ZZZ",
                    "abc",
                ][..],
                D::Base64Text => &[
                    "",
                    "YQ==",
                    "SGVsbG8=",
                    "bG9uZ19oZWFwX3BheWxvYWRfMTIzNDU=",
                    "!not_base64!",
                ][..],
                D::SortDir => &["ASC", "DESC", "asc", "desc", "SIDEWAYS"][..],
                D::QuantOp => &["=", "<>", "<", "<=", ">", ">="][..],
                D::QuantKind => &["ANY", "SOME", "ALL"][..],
                D::Separator => &[",", "-", "::", ""][..],
                _ => &[
                    "",
                    "a",
                    "A",
                    "0",
                    "-1",
                    "42",
                    "3.14",
                    "true",
                    "  trim me  ",
                    "hello_world",
                    "exact_12byte",
                    "thirteen_byte",
                    "long_heap_string_with_more_than_12_bytes_payload",
                    "日本語テスト文字列_long_utf8",
                    "ß",
                    "🔥🚀a",
                    "foo,bar,baz",
                ][..],
            }))
            .to_owned(),
        ),
        DT::Binary => V::Binary(
            (*rng.pick(&[
                &b""[..],
                b"a",
                b"0123456789a",
                b"0123456789ab",
                b"0123456789abc",
                b"long_binary_payload_over_12_bytes_\x00\xff",
            ]))
            .to_vec(),
        ),
        DT::Variant => var_json(rng.pick(match domain {
            D::VarArray => &[
                "[]",
                "[1,2,3]",
                "[1,null,\"x\",1]",
                "[\"long_elem_over_12_bytes\",\"a\",null,\"a\"]",
                "null",
                "123",
                "{\"not\":\"array\"}",
            ][..],
            D::VarKeyArray => &[
                "[]",
                "[\"a\",\"b\"]",
                "[\"k1\",\"long_key_over_12_bytes\"]",
                "[1,2]",
                "123",
            ][..],
            D::VarObject => &[
                "{}",
                "{\"a\":1,\"b\":null,\"c\":\"long_nested_string_value\"}",
                "{\"a\":{\"x\":10},\"b\":[1,2]}",
                "null",
                "123",
                "[1,2]",
            ][..],
            _ => &[
                "null",
                "true",
                "0",
                "-1",
                "1.5",
                "\"long_variant_string_over_12_bytes\"",
                "[1,null,\"x\",[2,3]]",
                "{\"a\":1,\"b\":null,\"c\":{\"d\":\"long_nested_string_value\"}}",
            ][..],
        })),
        _ => V::Null(dt.clone()),
    }
}

fn gen_sig(types: &[DT]) -> (Vec<DT>, Vec<ValueDomain>) {
    (types.to_vec(), vec![ValueDomain::General; types.len()])
}

fn dom_sig(types: &[DT], domains: &[ValueDomain]) -> (Vec<DT>, Vec<ValueDomain>) {
    (types.to_vec(), domains.to_vec())
}

fn build_scalar_signatures_for(func: SF, rng: &mut Rng) -> Vec<(Vec<DT>, Vec<ValueDomain>)> {
    use ValueDomain as D;
    let dec = rng.pick(DEC_TYPES).clone();
    let int_dt = rng.pick(INT_TYPES).clone();
    let sint_dt = rng.pick(SINT_TYPES).clone();
    let flt_dt = rng.pick(&[DT::Float32, DT::Float64]).clone();
    let num_dt = rng.pick(NUM_TYPES).clone();
    let tmp_dt = rng.pick(&[DT::Date32, DT::TimestampMicros]).clone();
    let ord_dt = rng.pick(ORD_TYPES).clone();
    let any_dt = rng.pick(ALL_TYPES).clone();

    match func {
        SF::Upper | SF::Lower | SF::Reverse | SF::Ascii => vec![gen_sig(&[DT::Utf8])],
        SF::Length | SF::OctetLength | SF::Md5 | SF::Sha256 | SF::Base64Encode => {
            vec![gen_sig(&[DT::Utf8]), gen_sig(&[DT::Binary])]
        }
        SF::Chr => vec![
            dom_sig(&[DT::Int32], &[D::PosSmallInt]),
            dom_sig(&[DT::Int64], &[D::PosSmallInt]),
        ],
        SF::Hex => vec![
            gen_sig(&[DT::Utf8]),
            gen_sig(&[DT::Binary]),
            gen_sig(&[int_dt]),
        ],
        SF::Unhex => vec![dom_sig(&[DT::Utf8], &[D::HexText])],
        SF::Base64Decode | SF::TryBase64Decode => vec![dom_sig(&[DT::Utf8], &[D::Base64Text])],
        SF::Abs => vec![gen_sig(&[sint_dt]), gen_sig(&[flt_dt]), gen_sig(&[dec])],
        SF::Coalesce => vec![
            gen_sig(&[any_dt.clone(), any_dt.clone()]),
            gen_sig(&[any_dt.clone(), any_dt.clone(), any_dt]),
        ],
        SF::NullIf => vec![
            gen_sig(&[any_dt.clone(), any_dt]),
            gen_sig(&[DT::Int64, DT::Float64]),
            gen_sig(&[DT::Decimal(10, 2), DT::Decimal(18, 4)]),
        ],
        SF::Greatest | SF::Least => vec![
            gen_sig(&[ord_dt.clone(), ord_dt.clone()]),
            gen_sig(&[ord_dt.clone(), ord_dt.clone(), ord_dt]),
        ],
        SF::ExtractYear | SF::ExtractMonth | SF::ExtractDay | SF::ExtractEpoch | SF::EpochMs => {
            vec![gen_sig(&[tmp_dt])]
        }
        SF::DateAdd => {
            vec![dom_sig(
                &[DT::Utf8, DT::Int64, tmp_dt],
                &[D::DateUnit, D::SmallInt, D::General],
            )]
        }
        SF::DateTrunc => vec![
            dom_sig(&[DT::Utf8, tmp_dt.clone()], &[D::DateUnit, D::General]),
            dom_sig(
                &[DT::Utf8, tmp_dt, DT::Utf8],
                &[D::DateUnit, D::General, D::Timezone],
            ),
        ],
        SF::DateDiff => {
            vec![dom_sig(
                &[DT::Utf8, tmp_dt.clone(), tmp_dt],
                &[D::DateUnit, D::General, D::General],
            )]
        }
        SF::DatePart => vec![dom_sig(&[DT::Utf8, tmp_dt], &[D::DateUnit, D::General])],
        SF::DateBin => vec![dom_sig(
            &[DT::Utf8, DT::Int64, tmp_dt.clone(), tmp_dt],
            &[D::DateUnit, D::PosNonZeroInt, D::General, D::General],
        )],
        SF::TimeBucket => vec![
            dom_sig(
                &[DT::Utf8, DT::Int64, tmp_dt.clone()],
                &[D::DateUnit, D::PosNonZeroInt, D::General],
            ),
            dom_sig(
                &[DT::Utf8, DT::Int64, tmp_dt.clone(), tmp_dt],
                &[D::DateUnit, D::PosNonZeroInt, D::General, D::General],
            ),
        ],
        SF::Strftime => vec![dom_sig(&[tmp_dt, DT::Utf8], &[D::General, D::StrftimeFmt])],
        SF::Strptime | SF::TryStrptime | SF::DateParse => {
            vec![dom_sig(
                &[DT::Utf8, DT::Utf8],
                &[D::DateStr, D::StrftimeFmt],
            )]
        }
        SF::FromUnixtime => vec![
            dom_sig(&[DT::Int64], &[D::SmallInt]),
            dom_sig(&[DT::Float64], &[D::SmallInt]),
        ],
        SF::ConvertTimezone => vec![
            dom_sig(&[DT::Utf8, tmp_dt.clone()], &[D::Timezone, D::General]),
            dom_sig(
                &[DT::Utf8, DT::Utf8, tmp_dt],
                &[D::Timezone, D::Timezone, D::General],
            ),
        ],
        SF::ToDate => vec![
            dom_sig(&[DT::Utf8], &[D::DateStr]),
            dom_sig(&[DT::Utf8, DT::Utf8], &[D::DateStr, D::StrftimeFmt]),
        ],
        SF::ToTimestamp => vec![
            dom_sig(&[DT::Utf8], &[D::TsStr]),
            dom_sig(&[DT::Int64], &[D::SmallInt]),
            gen_sig(&[DT::Date32]),
            dom_sig(&[DT::Utf8, DT::Utf8], &[D::TsStr, D::StrftimeFmt]),
        ],
        SF::MakeDate => vec![dom_sig(
            &[DT::Int64, DT::Int64, DT::Int64],
            &[D::PosNonZeroInt, D::PosNonZeroInt, D::PosNonZeroInt],
        )],
        SF::MakeTimestamp => vec![dom_sig(
            &[
                DT::Int64,
                DT::Int64,
                DT::Int64,
                DT::Int64,
                DT::Int64,
                DT::Float64,
            ],
            &[
                D::PosNonZeroInt,
                D::PosNonZeroInt,
                D::PosNonZeroInt,
                D::PosSmallInt,
                D::PosSmallInt,
                D::PosFloat,
            ],
        )],
        SF::LastDay => {
            vec![
                gen_sig(std::slice::from_ref(&tmp_dt)),
                dom_sig(&[tmp_dt, DT::Utf8], &[D::General, D::DateUnit]),
            ]
        }
        SF::Trim | SF::Ltrim | SF::Rtrim => {
            vec![gen_sig(&[DT::Utf8]), gen_sig(&[DT::Utf8, DT::Utf8])]
        }
        SF::Replace | SF::Translate => vec![gen_sig(&[DT::Utf8, DT::Utf8, DT::Utf8])],
        SF::SplitPart => {
            vec![dom_sig(
                &[DT::Utf8, DT::Utf8, DT::Int64],
                &[D::General, D::Separator, D::SmallInt],
            )]
        }
        SF::StartsWith | SF::EndsWith | SF::Contains | SF::Strpos => {
            vec![gen_sig(&[DT::Utf8, DT::Utf8])]
        }
        SF::Lpad | SF::Rpad => vec![
            dom_sig(&[DT::Utf8, DT::Int64], &[D::General, D::PosSmallInt]),
            dom_sig(
                &[DT::Utf8, DT::Int64, DT::Utf8],
                &[D::General, D::PosSmallInt, D::General],
            ),
        ],
        SF::Left | SF::Right => vec![dom_sig(&[DT::Utf8, DT::Int64], &[D::General, D::SmallInt])],
        SF::Repeat => vec![dom_sig(
            &[DT::Utf8, DT::Int64],
            &[D::General, D::PosSmallInt],
        )],
        SF::Substring => vec![
            dom_sig(&[DT::Utf8, DT::Int64], &[D::General, D::SmallInt]),
            dom_sig(
                &[DT::Utf8, DT::Int64, DT::Int64],
                &[D::General, D::SmallInt, D::PosSmallInt],
            ),
        ],
        SF::Concat => vec![
            gen_sig(&[DT::Utf8, DT::Utf8]),
            gen_sig(&[DT::Utf8, DT::Int64, DT::Utf8]),
        ],
        SF::ConcatStrict => vec![
            gen_sig(&[DT::Utf8, DT::Utf8]),
            gen_sig(&[DT::Utf8, DT::Utf8, DT::Utf8]),
        ],
        SF::ConcatWs => vec![
            dom_sig(
                &[DT::Utf8, DT::Utf8, DT::Utf8],
                &[D::Separator, D::General, D::General],
            ),
            dom_sig(
                &[DT::Utf8, DT::Utf8, DT::Utf8, DT::Utf8],
                &[D::Separator, D::General, D::General, D::General],
            ),
        ],
        SF::Like => vec![
            dom_sig(&[DT::Utf8, DT::Utf8], &[D::General, D::LikePat]),
            dom_sig(
                &[DT::Utf8, DT::Utf8, DT::Utf8],
                &[D::General, D::LikePat, D::EscapeChar],
            ),
        ],
        SF::RegexpMatches => vec![
            dom_sig(&[DT::Utf8, DT::Utf8], &[D::General, D::RegexPat]),
            dom_sig(
                &[DT::Utf8, DT::Utf8, DT::Utf8],
                &[D::General, D::RegexPat, D::RegexFlags],
            ),
        ],
        SF::RegexpExtract => vec![
            dom_sig(&[DT::Utf8, DT::Utf8], &[D::General, D::RegexPat]),
            dom_sig(
                &[DT::Utf8, DT::Utf8, DT::Int64],
                &[D::General, D::RegexPat, D::PosSmallInt],
            ),
            dom_sig(
                &[DT::Utf8, DT::Utf8, DT::Int64, DT::Utf8],
                &[D::General, D::RegexPat, D::PosSmallInt, D::RegexFlags],
            ),
        ],
        SF::RegexpReplace => vec![
            dom_sig(
                &[DT::Utf8, DT::Utf8, DT::Utf8],
                &[D::General, D::RegexPat, D::General],
            ),
            dom_sig(
                &[DT::Utf8, DT::Utf8, DT::Utf8, DT::Utf8],
                &[D::General, D::RegexPat, D::General, D::RegexFlags],
            ),
        ],
        SF::Floor | SF::Ceil | SF::Trunc | SF::Sign => vec![gen_sig(&[num_dt]), gen_sig(&[dec])],
        SF::Round => vec![
            gen_sig(std::slice::from_ref(&num_dt)),
            dom_sig(&[num_dt, DT::Int64], &[D::General, D::SmallInt]),
            dom_sig(&[dec, DT::Int64], &[D::General, D::SmallInt]),
        ],
        SF::ZeroIfNull | SF::NullIfZero | SF::IsNan | SF::IsInf => vec![gen_sig(&[num_dt])],
        SF::Power => vec![dom_sig(
            &[DT::Float64, DT::Float64],
            &[D::PosFloat, D::SmallInt],
        )],
        SF::Sqrt | SF::Ln | SF::Log10 | SF::Log2 => vec![dom_sig(&[DT::Float64], &[D::PosFloat])],
        SF::Log => vec![dom_sig(
            &[DT::Float64, DT::Float64],
            &[D::PosFloat, D::PosFloat],
        )],
        SF::Exp | SF::Cbrt | SF::Sin | SF::Cos | SF::Tan | SF::Atan | SF::Degrees | SF::Radians => {
            vec![gen_sig(&[DT::Float64])]
        }
        SF::Asin | SF::Acos => vec![dom_sig(&[DT::Float64], &[D::UnitFloat])],
        SF::Atan2 | SF::Div0 => vec![gen_sig(&[DT::Float64, DT::Float64])],
        SF::Pi => vec![gen_sig(&[])],
        SF::WidthBucket => vec![dom_sig(
            &[DT::Float64, DT::Float64, DT::Float64, DT::Int64],
            &[D::General, D::SmallInt, D::PosFloat, D::PosNonZeroInt],
        )],
        SF::Xxhash64 => vec![
            gen_sig(std::slice::from_ref(&any_dt)),
            gen_sig(&[any_dt, DT::Utf8]),
        ],
        SF::TypeOf | SF::ToJson => vec![gen_sig(&[any_dt])],
        SF::ParseJson | SF::TryParseJson | SF::JsonValid => {
            vec![
                dom_sig(&[DT::Utf8], &[D::JsonText]),
                gen_sig(&[DT::Variant]),
            ]
        }
        SF::VariantTypeof | SF::IsNullValue => vec![gen_sig(&[DT::Variant])],
        SF::ArrayLength | SF::ArrayCompact | SF::ArrayDistinct => {
            vec![dom_sig(&[DT::Variant], &[D::VarArray])]
        }
        SF::ObjectKeys | SF::StripNullValues => vec![dom_sig(&[DT::Variant], &[D::VarObject])],
        SF::VariantGet
        | SF::VariantGetStr
        | SF::VariantGetField
        | SF::VariantGetFieldStr
        | SF::JsonExtract
        | SF::JsonExtractString => vec![
            dom_sig(&[DT::Variant, DT::Utf8], &[D::VarObject, D::JsonPath]),
            dom_sig(&[DT::Variant, DT::Int64], &[D::VarArray, D::SmallInt]),
            dom_sig(&[DT::Utf8, DT::Utf8], &[D::JsonText, D::JsonPath]),
        ],
        SF::JsonExtractScalar => vec![
            dom_sig(&[DT::Variant, DT::Utf8], &[D::VarObject, D::JsonPath]),
            dom_sig(&[DT::Utf8, DT::Utf8], &[D::JsonText, D::JsonPath]),
        ],
        SF::StringSplit => vec![dom_sig(&[DT::Utf8, DT::Utf8], &[D::General, D::Separator])],
        SF::GenerateSeries | SF::Range => vec![
            dom_sig(&[DT::Int64, DT::Int64], &[D::SmallInt, D::SmallInt]),
            dom_sig(
                &[DT::Int64, DT::Int64, DT::Int64],
                &[D::SmallInt, D::SmallInt, D::PosNonZeroInt],
            ),
        ],
        SF::MakeArray => vec![gen_sig(&[]), gen_sig(&[any_dt.clone(), any_dt])],
        SF::MakeMap => vec![dom_sig(
            &[DT::Variant, DT::Variant],
            &[D::VarKeyArray, D::VarArray],
        )],
        SF::ArrayElement | SF::ArrayContains | SF::ArrayPosition => {
            vec![dom_sig(
                &[DT::Variant, DT::Int64],
                &[D::VarArray, D::SmallInt],
            )]
        }
        SF::ArraySlice => {
            vec![dom_sig(
                &[DT::Variant, DT::Int64, DT::Int64],
                &[D::VarArray, D::SmallInt, D::SmallInt],
            )]
        }
        SF::JsonObject => {
            vec![
                gen_sig(&[]),
                gen_sig(&[DT::Utf8, any_dt.clone(), DT::Utf8, any_dt]),
            ]
        }
        SF::JsonSet => {
            vec![dom_sig(
                &[DT::Variant, DT::Utf8, any_dt],
                &[D::VarObject, D::JsonPath, D::General],
            )]
        }
        SF::JsonRemove => vec![dom_sig(
            &[DT::Variant, DT::Utf8],
            &[D::VarObject, D::JsonPath],
        )],
        SF::ArrayConcat | SF::ArraysOverlap => {
            vec![dom_sig(
                &[DT::Variant, DT::Variant],
                &[D::VarArray, D::VarArray],
            )]
        }
        SF::ArraySort => vec![
            dom_sig(&[DT::Variant], &[D::VarArray]),
            dom_sig(&[DT::Variant, DT::Utf8], &[D::VarArray, D::SortDir]),
        ],
        SF::ArrayToString => vec![dom_sig(
            &[DT::Variant, DT::Utf8],
            &[D::VarArray, D::Separator],
        )],
        SF::QuantifiedArray => vec![dom_sig(
            &[any_dt, DT::Variant, DT::Utf8, DT::Utf8],
            &[D::General, D::VarArray, D::QuantOp, D::QuantKind],
        )],
        SF::CurrentSetting => vec![dom_sig(
            &[DT::Utf8, DT::Boolean, DT::Variant],
            &[D::General, D::General, D::VarObject],
        )],
        SF::Random | SF::Uuid | SF::UuidV7 | SF::SamplePriority | SF::Unnest => vec![],
    }
}

fn col_untyped(schema: &Schema, idx: usize) -> UntypedExpr {
    let f = schema.field(idx);
    UntypedExpr::Column {
        id: f.column_id(),
        qualifier: None,
        name: f.name().to_owned(),
    }
}

fn resolve_scalar_out_type(func: SF, arg_types: &[DT]) -> Option<(Vec<DT>, DT)> {
    let schema = Schema::new(
        arg_types
            .iter()
            .enumerate()
            .map(|(i, dt)| Field::new(format!("c{i}"), dt.clone(), true))
            .collect(),
    );
    let args = (0..arg_types.len())
        .map(|i| {
            if func == SF::QuantifiedArray && i == 2 {
                UntypedExpr::Literal(V::Utf8("=".into()))
            } else if func == SF::QuantifiedArray && i == 3 {
                UntypedExpr::Literal(V::Utf8("ANY".into()))
            } else {
                col_untyped(&schema, i)
            }
        })
        .collect();
    let expr = type_check(UntypedExpr::ScalarFunction { func, args }, &schema).ok()?;
    let out_type = expr.data_type(&schema).ok()?;
    let Expr::ScalarFunction { args: typed, .. } = &expr else {
        return None;
    };
    Some((typed.iter().map(Expr::get_type).collect(), out_type))
}

fn resolve_binary_out_type(op: BinaryOp, lhs: &DT, rhs: &DT) -> Option<(DT, DT, DT)> {
    let schema = Schema::new(vec![
        Field::new("l", lhs.clone(), true),
        Field::new("r", rhs.clone(), true),
    ]);
    let expr = type_check(
        UntypedExpr::BinaryExpr {
            left: Box::new(col_untyped(&schema, 0)),
            op,
            right: Box::new(col_untyped(&schema, 1)),
        },
        &schema,
    )
    .ok()?;
    let out = expr.data_type(&schema).ok()?;
    let Expr::BinaryExpr { left, right, .. } = &expr else {
        return None;
    };
    Some((left.get_type(), right.get_type(), out))
}

fn make_scalar_op(func: SF, rng: &mut Rng) -> FuzzOp {
    let sigs = build_scalar_signatures_for(func, rng);
    let (arg_types, domains) = rng.pick(&sigs).clone();
    let (coerced, out_type) = resolve_scalar_out_type(func, &arg_types)
        .unwrap_or_else(|| panic!("failed to type-check {func:?}({arg_types:?})"));
    FuzzOp::Scalar {
        func,
        arg_types: coerced,
        out_type,
        domains,
    }
}

fn gen_random_op(rng: &mut Rng, deterministic_scalars: &[SF]) -> FuzzOp {
    use ValueDomain as D;
    match rng.gen_range(100) {
        0..=44 => make_scalar_op(*rng.pick(deterministic_scalars), rng),
        45..=64 => {
            let op = *rng.pick(ALL_BINARY_OPS);
            let (l, r, rd) = if op.is_logical() {
                (DT::Boolean, DT::Boolean, D::General)
            } else if op.is_bitwise() {
                let t = rng.pick(INT_TYPES).clone();
                let rd = if matches!(op, BinaryOp::ShiftLeft | BinaryOp::ShiftRight) {
                    D::SmallShift
                } else {
                    D::General
                };
                (t.clone(), t, rd)
            } else if op.is_arithmetic() {
                let l = if op == BinaryOp::IntDiv {
                    let pool = if rng.gen_bool(2, 3) {
                        INT_TYPES
                    } else {
                        DEC_TYPES
                    };
                    rng.pick(pool).clone()
                } else {
                    rng.pick(NUM_TYPES).clone()
                };
                let r = if matches!(l, DT::Decimal(..)) && rng.gen_bool(1, 2) {
                    if rng.gen_bool(3, 4) {
                        rng.pick(DEC_TYPES).clone()
                    } else {
                        DT::Int64
                    }
                } else if l == DT::Int32 && rng.gen_bool(1, 3) {
                    DT::Int64
                } else if l == DT::Int64 && op != BinaryOp::IntDiv && rng.gen_bool(1, 4) {
                    rng.pick(&[DT::Float64, DT::Decimal(10, 2)]).clone()
                } else {
                    l.clone()
                };
                (l, r, D::General)
            } else {
                let l = rng.pick(ALL_TYPES).clone();
                let r = if matches!(l, DT::Decimal(..)) && rng.gen_bool(1, 2) {
                    rng.pick(&[DT::Decimal(18, 4), DT::Int64]).clone()
                } else if l == DT::Int64 && rng.gen_bool(1, 3) {
                    rng.pick(&[DT::Float64, DT::UInt64, DT::Int32]).clone()
                } else if l == DT::Date32 && rng.gen_bool(1, 3) {
                    DT::TimestampMicros
                } else {
                    l.clone()
                };
                (l, r, D::General)
            };
            let (cl, cr, out_type) = resolve_binary_out_type(op, &l, &r).unwrap_or_else(|| {
                let out = if op.is_comparison() || op.is_distinct_comparison() || op.is_logical() {
                    DT::Boolean
                } else {
                    l.clone()
                };
                (l.clone(), l, out)
            });
            FuzzOp::Binary {
                op,
                lhs_type: cl,
                rhs_type: cr,
                out_type,
                rhs_domain: rd,
            }
        }
        65..=69 => {
            let op = *rng.pick(&[UnaryOp::Not, UnaryOp::Neg, UnaryOp::BitNot]);
            let arg_type = match op {
                UnaryOp::Not => DT::Boolean,
                UnaryOp::Neg => match rng.gen_range(3) {
                    0 => rng.pick(SINT_TYPES).clone(),
                    1 => rng.pick(&[DT::Float32, DT::Float64]).clone(),
                    _ => rng.pick(DEC_TYPES).clone(),
                },
                UnaryOp::BitNot => rng.pick(INT_TYPES).clone(),
            };
            FuzzOp::Unary {
                op,
                out_type: arg_type.clone(),
                arg_type,
            }
        }
        70..=78 => loop {
            let src = rng.pick(ALL_TYPES).clone();
            let dst = rng.pick(ALL_TYPES).clone();
            if src != dst && goose_ir::is_cast_supported(&src, &dst) {
                let src_domain = match (&src, &dst) {
                    (DT::Utf8, DT::Date32) => D::DateStr,
                    (DT::Utf8, DT::TimestampMicros) => D::TsStr,
                    (DT::Utf8, DT::Variant) => D::JsonText,
                    _ => D::General,
                };
                return FuzzOp::Cast {
                    src_type: src,
                    dst_type: dst,
                    try_mode: rng.gen_bool(1, 2),
                    src_domain,
                };
            }
        },
        79..=88 => match rng.gen_range(8) {
            0 => {
                let op = *rng.pick(&[
                    BinaryOp::Eq,
                    BinaryOp::NotEq,
                    BinaryOp::Lt,
                    BinaryOp::LtEq,
                    BinaryOp::Gt,
                    BinaryOp::GtEq,
                ]);
                let l = rng.pick(ORD_TYPES).clone();
                let r = if matches!(l, DT::Decimal(..)) && rng.gen_bool(1, 3) {
                    DT::Decimal(18, 4)
                } else if l == DT::Int64 && rng.gen_bool(1, 3) {
                    rng.pick(&[DT::Float64, DT::Int32, DT::UInt64]).clone()
                } else if l == DT::Date32 && rng.gen_bool(1, 3) {
                    DT::TimestampMicros
                } else {
                    l.clone()
                };
                FuzzOp::CmpSelection {
                    op,
                    lhs_type: l,
                    rhs_type: r,
                }
            }
            1 => {
                let op = *rng.pick(&[BinaryOp::IsDistinctFrom, BinaryOp::IsNotDistinctFrom]);
                let l = rng.pick(ALL_TYPES).clone();
                let r = if matches!(l, DT::Decimal(..)) && rng.gen_bool(1, 3) {
                    DT::Decimal(18, 4)
                } else {
                    l.clone()
                };
                FuzzOp::DistinctSelection {
                    op,
                    lhs_type: l,
                    rhs_type: r,
                }
            }
            2 => {
                let arg_type = rng.pick(&ORD_TYPES[1..]).clone();
                let bound_type = if arg_type == DT::Int32 && rng.gen_bool(1, 3) {
                    DT::Int64
                } else if matches!(arg_type, DT::Decimal(..)) && rng.gen_bool(1, 3) {
                    rng.pick(&[DT::Int64, DT::Decimal(18, 4)]).clone()
                } else {
                    arg_type.clone()
                };
                FuzzOp::BetweenSelection {
                    arg_type,
                    low: gen_value(&bound_type, D::General, false, rng),
                    high: gen_value(&bound_type, D::General, false, rng),
                }
            }
            3 => {
                if rng.gen_bool(1, 2) {
                    FuzzOp::IsNull {
                        arg_type: rng.pick(ALL_TYPES).clone(),
                        negated: rng.gen_bool(1, 2),
                    }
                } else {
                    FuzzOp::SelectBoolean {
                        expected: rng.gen_bool(1, 2),
                    }
                }
            }
            4 => FuzzOp::HashVector {
                arg_types: (0..1 + rng.gen_range(3))
                    .map(|_| rng.pick(ALL_TYPES).clone())
                    .collect(),
            },
            5 => FuzzOp::VectorStructural {
                arg_type: rng.pick(ALL_TYPES).clone(),
            },
            6 => {
                let (fp, fs) = *rng.pick(&[(10u8, 2i8), (12, 2), (18, 4)]);
                let (ip, is) = *rng.pick(&[(10u8, 2i8), (12, 2), (15, 2)]);
                let inter_p = (ip + 1).min(38);
                let out_p = (fp + inter_p).min(38);
                FuzzOp::DecimalProduct {
                    factor_type: DT::Decimal(fp, fs),
                    input_type: DT::Decimal(ip, is),
                    literal: V::Decimal128(*rng.pick(&[0i128, 1, -1, 100, -100, 10_000]), ip, is),
                    adj_op: *rng.pick(&[BinaryOp::Add, BinaryOp::Sub]),
                    literal_left: rng.gen_bool(1, 2),
                    intermediate: DT::Decimal(inter_p, is),
                    output: DT::Decimal(out_p, fs + is),
                }
            }
            _ => {
                let paths: &[&[&str]] = &[&["a"], &["b"], &["a", "x"], &["missing"]];
                FuzzOp::VariantFieldPath {
                    src_type: if rng.gen_bool(1, 2) {
                        DT::Variant
                    } else {
                        DT::Utf8
                    },
                    fields: rng.pick(paths).iter().map(|s| (*s).to_owned()).collect(),
                    as_text: rng.gen_bool(1, 2),
                }
            }
        },
        _ => gen_random_agg_op(rng),
    }
}

fn gen_random_agg_op(rng: &mut Rng) -> FuzzOp {
    use ValueDomain as D;
    let func = *rng.pick(ALL_AGG_FUNCS);
    let grouped = rng.gen_bool(1, 2);
    let group_type = grouped.then(|| {
        rng.pick(&[
            DT::Int32,
            DT::Int64,
            DT::Utf8,
            DT::Date32,
            DT::Float64,
            DT::Decimal(10, 2),
        ])
        .clone()
    });
    let (arg_types, domains, const_extra) = match func {
        AggFunc::Count if rng.gen_bool(1, 4) => (vec![], vec![], None),
        AggFunc::Count | AggFunc::Min | AggFunc::Max => {
            (vec![rng.pick(ORD_TYPES).clone()], vec![D::General], None)
        }
        AggFunc::Sum
        | AggFunc::Avg
        | AggFunc::StddevSamp
        | AggFunc::StddevPop
        | AggFunc::VarSamp
        | AggFunc::VarPop
        | AggFunc::SkewnessSamp
        | AggFunc::SkewnessPop
        | AggFunc::KurtosisSamp
        | AggFunc::KurtosisPop => (vec![rng.pick(NUM_TYPES).clone()], vec![D::SmallInt], None),
        AggFunc::Corr | AggFunc::CovarPop | AggFunc::CovarSamp => {
            let dt = rng.pick(&[DT::Int64, DT::Float64]).clone();
            (vec![dt.clone(), dt], vec![D::SmallInt, D::SmallInt], None)
        }
        AggFunc::BoolAnd | AggFunc::BoolOr => (vec![DT::Boolean], vec![D::General], None),
        AggFunc::BitAndAgg | AggFunc::BitOrAgg | AggFunc::BitXorAgg => {
            (vec![rng.pick(INT_TYPES).clone()], vec![D::General], None)
        }
        AggFunc::ArgMin | AggFunc::ArgMax => (
            vec![
                rng.pick(&[DT::Int64, DT::Utf8, DT::Decimal(10, 2)]).clone(),
                rng.pick(&[DT::Int64, DT::Float64, DT::Utf8, DT::Date32])
                    .clone(),
            ],
            vec![D::General, D::General],
            None,
        ),
        AggFunc::StringAgg => (
            vec![DT::Utf8],
            vec![D::General],
            Some(V::Utf8((*rng.pick(&[",", "|", ""])).to_owned())),
        ),
        AggFunc::ArrayAgg => (
            vec![
                rng.pick(&[DT::Int64, DT::Utf8, DT::Boolean, DT::Float64])
                    .clone(),
            ],
            vec![D::General],
            None,
        ),
        AggFunc::ApproxQuantile => (
            vec![rng.pick(&[DT::Int64, DT::Float64]).clone()],
            vec![D::SmallInt],
            Some(V::Float64(*rng.pick(&[0.0, 0.25, 0.5, 0.75, 1.0]))),
        ),
        AggFunc::ApproxCountDistinct => (
            vec![rng.pick(&[DT::Int64, DT::Utf8, DT::Decimal(10, 2)]).clone()],
            vec![D::General],
            None,
        ),
        AggFunc::Median => (
            vec![rng.pick(&[DT::Int64, DT::Float64, DT::Date32]).clone()],
            vec![D::SmallInt],
            None,
        ),
        _ => unreachable!(),
    };
    let distinct = !arg_types.is_empty()
        && matches!(
            func,
            AggFunc::Count | AggFunc::Sum | AggFunc::Avg | AggFunc::Min | AggFunc::Max
        )
        && rng.gen_bool(1, 5);
    FuzzOp::Aggregate {
        func,
        grouped,
        distinct,
        group_type,
        arg_types,
        domains,
        const_extra,
    }
}

fn build_selection(active_mask: &[bool], sel_kind: SelKind) -> Option<SelectivityVector> {
    let n = active_mask.len();
    match sel_kind {
        SelKind::None => None,
        SelKind::All => Some(SelectivityVector::all(n)),
        SelKind::Empty => Some(SelectivityVector::empty(n)),
        SelKind::Bitmap => Some(SelectivityVector::from_bitmap(Bitmap::from_bools(
            active_mask,
        ))),
        SelKind::BitmapSliced { prefix } => {
            let mut bits: Vec<bool> = (0..prefix).map(|i| i % 2 == 0).collect();
            bits.extend_from_slice(active_mask);
            bits.extend((0..7).map(|i| i % 2 == 1));
            Some(SelectivityVector::from_bitmap(
                Bitmap::from_bools(&bits).slice(prefix, n),
            ))
        }
        SelKind::Indices => {
            let idx: Vec<u32> = active_mask
                .iter()
                .enumerate()
                .filter_map(|(i, &on)| on.then_some(i as u32))
                .collect();
            Some(SelectivityVector::from_sorted_u32_indices(n, &idx))
        }
    }
}

fn active_row_indices(active_mask: &[bool], sel_kind: SelKind) -> Vec<usize> {
    match sel_kind {
        SelKind::None | SelKind::All => (0..active_mask.len()).collect(),
        SelKind::Empty => Vec::new(),
        SelKind::Bitmap | SelKind::BitmapSliced { .. } | SelKind::Indices => active_mask
            .iter()
            .enumerate()
            .filter_map(|(i, &on)| on.then_some(i))
            .collect(),
    }
}

fn scalar_exact_key(v: &V) -> String {
    match v {
        V::Float32(x) => format!("f32:{:08x}", x.to_bits()),
        V::Float64(x) => format!("f64:{:016x}", x.to_bits()),
        V::Decimal128(d, p, s) => format!("dec:{d}:{p}:{s}"),
        V::Variant(val) => format!("var:{:?}", val.as_bytes()),
        other => format!("{other:?}"),
    }
}

fn build_encoded_columns(case: &FuzzCase) -> Vec<Vector> {
    let arg_types = case.op.arg_types();
    let domains = case.op.arg_domains();
    let mut rng = Rng::new(case.salt);
    let mut out: Vec<Vector> = Vec::with_capacity(arg_types.len());

    for (col_idx, ((dt, &domain), (vals, plan))) in arg_types
        .iter()
        .zip(domains.iter())
        .zip(case.columns.iter().zip(case.encodings.iter()))
        .enumerate()
    {
        let n = vals.len();
        let vec = match plan {
            EncodingPlan::Flat => Vector::from_scalars(dt, vals).expect("flat"),
            EncodingPlan::FlatSliced { prefix, suffix } => {
                let mut padded = Vec::with_capacity(prefix + n + suffix);
                padded.extend((0..*prefix).map(|_| gen_poison_value(dt, domain, &mut rng)));
                padded.extend_from_slice(vals);
                padded.extend((0..*suffix).map(|_| gen_poison_value(dt, domain, &mut rng)));
                Vector::from_scalars(dt, &padded)
                    .expect("padded flat")
                    .slice(*prefix, n)
            }
            EncodingPlan::Constant => Vector::new_constant(
                vals.first().cloned().unwrap_or_else(|| V::Null(dt.clone())),
                n,
            ),
            EncodingPlan::ConstantSliced { prefix, suffix } => Vector::new_constant(
                vals.first().cloned().unwrap_or_else(|| V::Null(dt.clone())),
                prefix + n + suffix,
            )
            .slice(*prefix, n),
            EncodingPlan::Dictionary {
                unused_poison_entries,
                null_mode,
                permuted,
                slice,
            } => build_dictionary_vector(
                dt,
                domain,
                vals,
                *unused_poison_entries,
                *null_mode,
                *permuted,
                *slice,
                &mut rng,
            ),
            EncodingPlan::SharedDictWithCol0 { null_mode } => {
                if col_idx > 0
                    && let Vector::Dictionary(d0) = &out[0]
                    && d0.indices.len() == n
                {
                    let dlen = d0.values.len();
                    let mut entries = vec![gen_poison_value(dt, domain, &mut rng); dlen];
                    let mut nulls_mb = MutableBitmap::new_all_set(n);
                    let mut has_idx_null = false;
                    let mut assigned = vec![false; dlen];
                    let mut compatible = true;
                    for (row, val) in vals.iter().enumerate() {
                        let code = d0.indices[row] as usize;
                        if val.is_null() {
                            let use_idx = matches!(null_mode, DictNullMode::IndexNulls)
                                || (matches!(null_mode, DictNullMode::Mixed) && row % 2 == 0)
                                || (assigned[code] && !entries[code].is_null());
                            if use_idx {
                                nulls_mb.unset(row);
                                has_idx_null = true;
                            } else if !assigned[code] {
                                entries[code] = V::Null(dt.clone());
                                assigned[code] = true;
                            }
                        } else if !assigned[code] {
                            entries[code] = val.clone();
                            assigned[code] = true;
                        } else if !scalar_bit_exact_eq(&entries[code], val) {
                            compatible = false;
                            break;
                        }
                    }
                    if compatible {
                        Vector::Dictionary(DictionaryVector {
                            indices: d0.indices.clone(),
                            values: Arc::new(
                                Vector::from_scalars(dt, &entries)
                                    .expect("shared dict vals")
                                    .to_flat(),
                            ),
                            nulls: has_idx_null.then(|| nulls_mb.freeze()),
                        })
                    } else {
                        build_dictionary_vector(
                            dt, domain, vals, 1, *null_mode, true, None, &mut rng,
                        )
                    }
                } else {
                    Vector::from_scalars(dt, vals).expect("fallback flat")
                }
            }
        };
        out.push(vec);
    }
    out
}

#[expect(
    clippy::too_many_arguments,
    reason = "Adversarial dictionary builder configures null modes, permutation, poison slots, and slicing"
)]
fn build_dictionary_vector(
    dt: &DT,
    domain: ValueDomain,
    vals: &[V],
    unused_poison_entries: usize,
    null_mode: DictNullMode,
    permuted: bool,
    slice: Option<(usize, usize)>,
    rng: &mut Rng,
) -> Vector {
    let n = vals.len();
    let mut unique_vals = Vec::new();
    let mut key_to_slot = HashMap::new();
    let mut raw_slots = Vec::with_capacity(n);

    for (row, v) in vals.iter().enumerate() {
        let via_index_null = v.is_null()
            && match null_mode {
                DictNullMode::IndexNulls => true,
                DictNullMode::ValueNulls => false,
                DictNullMode::Mixed => row % 2 == 0,
            };
        if via_index_null {
            raw_slots.push(None);
        } else {
            let slot = *key_to_slot.entry(scalar_exact_key(v)).or_insert_with(|| {
                let idx = unique_vals.len();
                unique_vals.push(v.clone());
                idx
            });
            raw_slots.push(Some(slot));
        }
    }

    let extra = unused_poison_entries.max(usize::from(unique_vals.is_empty()));
    let first_poison = unique_vals.len();
    unique_vals.extend((0..extra).map(|_| gen_poison_value(dt, domain, rng)));

    let dlen = unique_vals.len();
    let mut perm: Vec<usize> = (0..dlen).collect();
    if permuted && dlen > 1 {
        for i in (1..dlen).rev() {
            let j = rng.gen_range(i + 1);
            perm.swap(i, j);
        }
    }
    let mut inv_perm = vec![0usize; dlen];
    let mut dict_entries = vec![V::Null(dt.clone()); dlen];
    for (old_idx, &new_idx) in perm.iter().enumerate() {
        inv_perm[old_idx] = new_idx;
        dict_entries[new_idx] = unique_vals[old_idx].clone();
    }
    let poison_code = if extra > 0 {
        inv_perm[first_poison] as u32
    } else {
        0
    };

    let (prefix, suffix) = slice.unwrap_or((0, 0));
    let total = prefix + n + suffix;
    let mut indices = Vec::with_capacity(total);
    let mut nulls_mb = MutableBitmap::new_all_set(total);
    let mut has_idx_null = false;
    indices.resize(prefix, poison_code);
    for (i, slot) in raw_slots.iter().enumerate() {
        match slot {
            Some(s) => indices.push(inv_perm[*s] as u32),
            None => {
                indices.push(poison_code);
                nulls_mb.unset(prefix + i);
                has_idx_null = true;
            }
        }
    }
    indices.resize(total, poison_code);

    let dict = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&indices),
        values: Arc::new(
            Vector::from_scalars(dt, &dict_entries)
                .expect("dict flat")
                .to_flat(),
        ),
        nulls: has_idx_null.then(|| nulls_mb.freeze()),
    });
    if slice.is_some() {
        dict.slice(prefix, n)
    } else {
        dict
    }
}

fn generate_case_from_seed(case_seed: u64, deterministic_scalars: &[SF]) -> FuzzCase {
    let mut rng = Rng::new(case_seed);
    // Even seeds cycle deterministically through every deterministic ScalarFunc so any sweep of
    // >= 2 * N_scalars cases achieves 100% ScalarFunc coverage with self-contained seed replay.
    let op = if case_seed.is_multiple_of(2) {
        let func = deterministic_scalars[((case_seed / 2) as usize) % deterministic_scalars.len()];
        make_scalar_op(func, &mut rng)
    } else {
        gen_random_op(&mut rng, deterministic_scalars)
    };
    let len = if matches!(op, FuzzOp::DecimalProduct { .. }) {
        *rng.pick(&[32usize, 63, 64, 65, 128])
    } else {
        *rng.pick(&[0, 1, 2, 3, 7, 8, 15, 16, 31, 32, 63, 64, 65, 127, 128, 129])
    };
    let sel_kind = match rng.gen_range(9) {
        0 => SelKind::None,
        1 => SelKind::All,
        2 => SelKind::Empty,
        3 | 4 => SelKind::Bitmap,
        5 | 6 => SelKind::BitmapSliced {
            prefix: *rng.pick(&[1, 3, 7, 13, 63, 65]),
        },
        _ => SelKind::Indices,
    };

    let mut active_mask = vec![true; len];
    match sel_kind {
        SelKind::None | SelKind::All => {}
        SelKind::Empty => active_mask.fill(false),
        SelKind::Bitmap | SelKind::BitmapSliced { .. } | SelKind::Indices if len > 0 => {
            match rng.gen_range(5) {
                0 => {
                    active_mask.fill(false);
                    let pos = rng.gen_range(len);
                    active_mask[pos] = true;
                }
                1 => {
                    active_mask.fill(false);
                    for idx in [0, 62, 63, 64, 65, len - 1] {
                        if idx < len {
                            active_mask[idx] = true;
                        }
                    }
                }
                2 => active_mask.fill(false),
                _ => active_mask.iter_mut().for_each(|b| *b = rng.gen_bool(2, 5)),
            }
        }
        _ => {}
    }

    let arg_types = op.arg_types();
    let domains = op.arg_domains();
    let mut columns = Vec::with_capacity(arg_types.len());
    let mut encodings = Vec::with_capacity(arg_types.len());

    let active_count = active_mask.iter().filter(|&&b| b).count();
    let want_dict_fast = matches!(
        op,
        FuzzOp::Scalar { .. } | FuzzOp::Binary { .. } | FuzzOp::CmpSelection { .. }
    ) && active_count >= 8
        && rng.gen_bool(1, 3);
    let want_shared_dict = !want_dict_fast
        && matches!(op, FuzzOp::Binary { .. })
        && arg_types.len() == 2
        && len >= 6
        && rng.gen_bool(1, 3);
    let shared_codes: Vec<usize> = if want_shared_dict {
        let card = (len / 4).clamp(1, 3);
        (0..len).map(|_| rng.gen_range(card)).collect()
    } else {
        Vec::new()
    };

    let is_dec_prod = matches!(op, FuzzOp::DecimalProduct { .. });
    let force_all_null_col0 =
        !is_dec_prod && !arg_types.is_empty() && len > 0 && rng.gen_bool(1, 10);
    let null_modes = [
        DictNullMode::IndexNulls,
        DictNullMode::ValueNulls,
        DictNullMode::Mixed,
    ];

    for (col_idx, (dt, &domain)) in arg_types.iter().zip(domains.iter()).enumerate() {
        let is_quant_meta = matches!(
            op,
            FuzzOp::Scalar {
                func: SF::QuantifiedArray,
                ..
            }
        ) && col_idx >= 2;
        let allow_col_null = !is_dec_prod && !is_quant_meta;
        let force_constant = is_quant_meta
            || ((!force_all_null_col0 || col_idx > 0)
                && ((want_dict_fast && col_idx > 0) || rng.gen_bool(1, 5)));
        let vals: Vec<V> = if force_all_null_col0 && col_idx == 0 {
            active_mask
                .iter()
                .map(|&on| {
                    if !on && rng.gen_bool(1, 2) {
                        gen_poison_value(dt, domain, &mut rng)
                    } else {
                        V::Null(dt.clone())
                    }
                })
                .collect()
        } else if force_constant {
            let allow_null = allow_col_null && !(want_dict_fast && col_idx > 0);
            let c = if !is_quant_meta && sel_kind == SelKind::Empty && rng.gen_bool(1, 2) {
                gen_poison_value(dt, domain, &mut rng)
            } else {
                gen_value(dt, domain, allow_null, &mut rng)
            };
            vec![c; len]
        } else if want_shared_dict {
            let pool: Vec<V> = (0..(len / 4).clamp(1, 3))
                .map(|_| gen_value(dt, domain, false, &mut rng))
                .collect();
            shared_codes
                .iter()
                .map(|&code| pool[code].clone())
                .collect()
        } else {
            let low_card = (want_dict_fast && col_idx == 0) || rng.gen_bool(1, 2);
            let card = if want_dict_fast && col_idx == 0 {
                (active_count / 4).clamp(1, 3)
            } else {
                (len / 3).clamp(1, 6)
            };
            let pool: Vec<V> = if low_card {
                (0..card)
                    .map(|_| gen_value(dt, domain, allow_col_null, &mut rng))
                    .collect()
            } else {
                Vec::new()
            };
            let poison_num = if want_dict_fast && col_idx == 0 { 2 } else { 3 };
            active_mask
                .iter()
                .map(|&on| {
                    if !on && rng.gen_bool(poison_num, 4) {
                        gen_poison_value(dt, domain, &mut rng)
                    } else if low_card {
                        rng.pick(&pool).clone()
                    } else {
                        gen_value(dt, domain, allow_col_null, &mut rng)
                    }
                })
                .collect()
        };

        let plan = if force_constant {
            if rng.gen_bool(1, 3) {
                EncodingPlan::ConstantSliced {
                    prefix: *rng.pick(&[1, 5, 63]),
                    suffix: *rng.pick(&[1, 4]),
                }
            } else {
                EncodingPlan::Constant
            }
        } else if want_shared_dict && col_idx == 0 {
            EncodingPlan::Dictionary {
                unused_poison_entries: 1 + rng.gen_range(3),
                null_mode: *rng.pick(&null_modes),
                permuted: rng.gen_bool(1, 2),
                slice: None,
            }
        } else if want_shared_dict && col_idx == 1 {
            EncodingPlan::SharedDictWithCol0 {
                null_mode: *rng.pick(&null_modes),
            }
        } else if want_dict_fast && col_idx == 0 {
            EncodingPlan::Dictionary {
                unused_poison_entries: 1 + rng.gen_range(3),
                null_mode: *rng.pick(&null_modes),
                permuted: true,
                slice: rng
                    .gen_bool(1, 3)
                    .then(|| (*rng.pick(&[1, 3, 7, 63]), *rng.pick(&[1, 5]))),
            }
        } else {
            match rng.gen_range(5) {
                0 => EncodingPlan::Flat,
                1 => EncodingPlan::FlatSliced {
                    prefix: *rng.pick(&[1, 3, 7, 13, 63, 64, 65]),
                    suffix: *rng.pick(&[1, 3, 9]),
                },
                2 | 3 => EncodingPlan::Dictionary {
                    unused_poison_entries: rng.gen_range(4),
                    null_mode: *rng.pick(&null_modes),
                    permuted: rng.gen_bool(2, 3),
                    slice: rng
                        .gen_bool(1, 2)
                        .then(|| (*rng.pick(&[1, 3, 7, 13, 63, 65]), *rng.pick(&[1, 4]))),
                },
                _ if !vals.is_empty() && vals.iter().all(|v| scalar_bit_exact_eq(v, &vals[0])) => {
                    EncodingPlan::Constant
                }
                _ => EncodingPlan::FlatSliced {
                    prefix: *rng.pick(&[1, 7, 63]),
                    suffix: 2,
                },
            }
        };

        columns.push(vals);
        encodings.push(plan);
    }

    if matches!(
        encodings.get(1),
        Some(EncodingPlan::SharedDictWithCol0 { .. })
    ) && columns.len() >= 2
    {
        let mut map: HashMap<String, V> = HashMap::new();
        for r in 0..len {
            let k = scalar_exact_key(&columns[0][r]);
            if let Some(prev) = map.get(&k) {
                columns[1][r] = prev.clone();
            } else {
                map.insert(k, columns[1][r].clone());
            }
        }
        for slot in columns[1].iter_mut().take(len) {
            if rng.gen_bool(1, 6) {
                *slot = V::Null(arg_types[1].clone());
            }
        }
    }

    FuzzCase {
        op,
        len,
        active_mask,
        sel_kind,
        columns,
        encodings,
        salt: rng.next_u64(),
    }
}

fn scalar_bit_exact_eq(a: &V, b: &V) -> bool {
    match (a, b) {
        (V::Float32(x), V::Float32(y)) => (x.is_nan() && y.is_nan()) || x.to_bits() == y.to_bits(),
        (V::Float64(x), V::Float64(y)) => (x.is_nan() && y.is_nan()) || x.to_bits() == y.to_bits(),
        (V::Decimal128(va, pa, sa), V::Decimal128(vb, pb, sb)) => va == vb && pa == pb && sa == sb,
        (V::Variant(va), V::Variant(vb)) => va == vb,
        (V::Null(da), V::Null(db)) => da == db,
        _ => a == b,
    }
}

fn eval_vector_op(
    op: &FuzzOp,
    args: &[Vector],
    active: Option<&SelectivityVector>,
    len: usize,
) -> Result<Vector, (ErrorCode, String)> {
    let reg = FuncRegistry::get();
    match op {
        FuzzOp::Scalar { func, out_type, .. } => {
            let refs: Vec<&Vector> = args.iter().collect();
            reg.eval_scalar(*func, &refs, active, out_type, len)
                .map_err(|e| (e.code, e.message.clone()))
        }
        FuzzOp::Binary { op, out_type, .. } => reg
            .eval_binary(*op, &args[0], &args[1], active, out_type)
            .map_err(|e| (e.code, e.message.clone())),
        FuzzOp::Unary { op, out_type, .. } => reg
            .eval_unary(*op, &args[0], active, out_type)
            .map_err(|e| (e.code, e.message.clone())),
        FuzzOp::Cast {
            dst_type, try_mode, ..
        } => if *try_mode {
            reg.eval_try_cast(&args[0], active, dst_type)
        } else {
            reg.eval_cast(&args[0], active, dst_type)
        }
        .map_err(|e| (e.code, e.message.clone())),
        FuzzOp::IsNull { negated, .. } => Ok(eval_is_null(&args[0], *negated)),
        FuzzOp::VariantFieldPath {
            fields, as_text, ..
        } => eval_variant_field_path(&args[0], fields, *as_text, active)
            .map_err(|e| (e.code, e.message.clone())),
        _ => unreachable!(),
    }
}

fn eval_agg_op(
    op: &FuzzOp,
    args: &[Vector],
    active: Option<&SelectivityVector>,
    len: usize,
) -> Result<Vec<Vec<V>>, (ErrorCode, String)> {
    let FuzzOp::Aggregate {
        func,
        grouped,
        distinct,
        group_type,
        arg_types,
        const_extra,
        ..
    } = op
    else {
        unreachable!()
    };

    let mut fields = Vec::new();
    let group_exprs = if *grouped {
        let f = Field::new("g", group_type.clone().expect("group_type"), true);
        let e = goose_ir::col_ref(&f);
        fields.push(f);
        vec![e]
    } else {
        vec![]
    };
    let mut agg_args = Vec::new();
    for (i, dt) in arg_types.iter().enumerate() {
        let f = Field::new(format!("a{i}"), dt.clone(), true);
        agg_args.push(goose_ir::col_ref(&f));
        fields.push(f);
    }
    if let Some(extra) = const_extra {
        agg_args.push(Expr::Literal(extra.clone()));
    }
    let input_schema = Arc::new(Schema::new(fields));
    let mut batch = if args.is_empty() {
        RowVector::new_with_rows(Arc::clone(&input_schema), vec![], len)
            .map_err(|e| (e.code, e.message.clone()))?
    } else {
        RowVector::new(Arc::clone(&input_schema), args.to_vec())
            .map_err(|e| (e.code, e.message.clone()))?
    };
    if let Some(sel) = active {
        batch = batch.with_selection(sel.clone());
    }

    let agg_arg_types: Vec<DT> = agg_args
        .iter()
        .map(|e| e.data_type(&input_schema))
        .collect::<Result<_, _>>()
        .map_err(|e| (e.code(), e.to_string()))?;
    let agg_out_dt = FuncRegistry::get()
        .aggregate(*func)
        .ok_or_else(|| (ErrorCode::InvalidSql, format!("unregistered agg {func:?}")))?
        .resolve_return_type(&agg_arg_types)
        .map_err(|e| (e.code, e.message.clone()))?;
    let agg_expr = Expr::Aggregate {
        func: *func,
        args: agg_args,
        distinct: *distinct,
        ignore_nulls: false,
        limit: None,
        order_by: Vec::<SortExpr>::new(),
        filter: None,
        data_type: agg_out_dt.clone(),
    };
    let mut out_fields = if *grouped {
        vec![input_schema.field(0).clone()]
    } else {
        Vec::new()
    };
    out_fields.push(Field::new("agg_out", agg_out_dt, true));
    let exec = HashAggExec::new(
        group_exprs,
        std::slice::from_ref(&agg_expr),
        &input_schema,
        HashAggMode::Single,
        Arc::new(Schema::new(out_fields)),
        4,
        OperatorMetrics::new_arc(),
    )
    .map_err(|e| (e.code, e.message.clone()))?;
    let mut state = exec.new_driver_state();
    exec.ingest_batch(&mut state, &batch)
        .map_err(|e| (e.code, e.message.clone()))?;
    let out_batches = exec
        .finalize_parallel(vec![state], 1, 1024)
        .map_err(|e| (e.code, e.message.clone()))?;

    let mut rows: Vec<Vec<V>> = out_batches
        .into_iter()
        .flat_map(|b| b.active_indices().map(|r| b.get_row(r)).collect::<Vec<_>>())
        .collect();
    rows.sort_by_key(|row| row.iter().map(scalar_exact_key).collect::<Vec<_>>());
    Ok(rows)
}

fn verify_case(case: &FuzzCase) -> Result<(), String> {
    let active_rows = active_row_indices(&case.active_mask, case.sel_kind);
    let active_sel = build_selection(&case.active_mask, case.sel_kind);
    let arg_types = case.op.arg_types();

    let golden_args: Vec<Vector> = arg_types
        .iter()
        .zip(case.columns.iter())
        .map(|(dt, col)| {
            let active_vals: Vec<V> = active_rows.iter().map(|&r| col[r].clone()).collect();
            Vector::from_scalars(dt, &active_vals).expect("golden flat")
        })
        .collect();
    let encoded_args = build_encoded_columns(case);

    for (ci, (enc, col)) in encoded_args.iter().zip(case.columns.iter()).enumerate() {
        assert_eq!(enc.len(), case.len, "encoded col {ci} len mismatch");
        for &r in &active_rows {
            let got = enc.get_scalar(r);
            if !scalar_bit_exact_eq(&got, &col[r]) {
                return Err(format!(
                    "vector decode bug on col {ci} row {r}: expected {:?}, got {got:?}",
                    col[r]
                ));
            }
        }
    }

    match &case.op {
        FuzzOp::CmpSelection { op, .. } => compare_selections(
            eval_cmp_selection_with_active(&golden_args[0], *op, &golden_args[1], None)
                .map_err(|e| (e.code, e.message.clone())),
            eval_cmp_selection_with_active(
                &encoded_args[0],
                *op,
                &encoded_args[1],
                active_sel.as_ref(),
            )
            .map_err(|e| (e.code, e.message.clone())),
            &active_rows,
            case.len,
        ),
        FuzzOp::DistinctSelection { op, .. } => compare_selections(
            eval_distinct_selection(*op, &golden_args[0], &golden_args[1], None)
                .map_err(|e| (e.code, e.message.clone())),
            eval_distinct_selection(*op, &encoded_args[0], &encoded_args[1], active_sel.as_ref())
                .map_err(|e| (e.code, e.message.clone())),
            &active_rows,
            case.len,
        ),
        FuzzOp::BetweenSelection { low, high, .. } => compare_selections(
            eval_between_selection(&golden_args[0], low, high, None)
                .map_err(|e| (e.code, e.message.clone())),
            eval_between_selection(&encoded_args[0], low, high, active_sel.as_ref())
                .map_err(|e| (e.code, e.message.clone())),
            &active_rows,
            case.len,
        ),
        FuzzOp::SelectBoolean { expected } => compare_selections(
            select_boolean(&golden_args[0], *expected, None)
                .map_err(|e| (e.code, e.message.clone())),
            select_boolean(&encoded_args[0], *expected, active_sel.as_ref())
                .map_err(|e| (e.code, e.message.clone())),
            &active_rows,
            case.len,
        ),
        FuzzOp::HashVector { .. } => {
            let width = golden_args.len();
            let mut ref_h = vec![0u64; active_rows.len()];
            let mut enc_h = vec![0u64; case.len];
            if width == 1 {
                hash_vector(&golden_args[0], &mut ref_h, false);
                hash_vector(&encoded_args[0], &mut enc_h, false);
            } else {
                for (i, (g, e)) in golden_args.iter().zip(encoded_args.iter()).enumerate() {
                    hash_key_column(g, &mut ref_h, i, width);
                    hash_key_column(e, &mut enc_h, i, width);
                }
            }
            for (i, &row) in active_rows.iter().enumerate() {
                if ref_h[i] != enc_h[row] || hash_key_row(&encoded_args, row) != enc_h[row] {
                    return Err(format!("hash mismatch at lane {i} (row {row})"));
                }
            }
            Ok(())
        }
        FuzzOp::VectorStructural { arg_type } => {
            let (enc, gold) = (&encoded_args[0], &golden_args[0]);
            let active_u32: Vec<u32> = active_rows.iter().map(|&r| r as u32).collect();
            let (taken, taken_shared) = (enc.take(&active_u32), enc.take_shared(&active_u32));
            for i in 0..active_rows.len() {
                let exp = gold.get_scalar(i);
                if !scalar_bit_exact_eq(&exp, &taken.get_scalar(i))
                    || !scalar_bit_exact_eq(&exp, &taken_shared.get_scalar(i))
                {
                    return Err(format!("take/take_shared mismatch at {i}: exp={exp:?}"));
                }
            }
            let masked = enc
                .clone()
                .with_active_rows(active_sel.as_ref().and_then(SelectivityVector::bitmap))
                .map_err(|e| format!("with_active_rows: {e}"))?;
            let repacked = masked
                .repack_sparse_slabs_opt()
                .unwrap_or_else(|| masked.clone());
            for (i, &row) in active_rows.iter().enumerate() {
                if !scalar_bit_exact_eq(&gold.get_scalar(i), &repacked.get_scalar(row)) {
                    return Err(format!("with_active_rows/repack mismatch at row {row}"));
                }
            }
            let c_ref =
                Vector::concat(arg_type, &[gold, gold]).map_err(|e| format!("concat ref: {e}"))?;
            let c_enc = Vector::concat(arg_type, &[&taken, &taken_shared])
                .map_err(|e| format!("concat enc: {e}"))?;
            for i in 0..c_ref.len() {
                if !scalar_bit_exact_eq(&c_ref.get_scalar(i), &c_enc.get_scalar(i)) {
                    return Err(format!("concat mismatch at {i}"));
                }
            }
            if case.len > 0 {
                let rev: Vec<u32> = active_rows.iter().rev().map(|&r| r as u32).collect();
                let mut outer_nulls = MutableBitmap::new_all_set(rev.len());
                let mut has_null = false;
                for i in (0..rev.len()).step_by(3) {
                    outer_nulls.unset(i);
                    has_null = true;
                }
                let composed = Vector::from_dictionary(
                    AlignedBuffer::from_slice(&rev),
                    enc.clone(),
                    has_null.then(|| outer_nulls.freeze()),
                )
                .map_err(|e| format!("from_dictionary: {e}"))?;
                for (i, &src_row) in rev.iter().enumerate() {
                    let exp = if i % 3 == 0 {
                        V::Null(arg_type.clone())
                    } else {
                        enc.get_scalar(src_row as usize)
                    };
                    if !scalar_bit_exact_eq(&exp, &composed.get_scalar(i)) {
                        return Err(format!("from_dictionary composition mismatch at {i}"));
                    }
                }
            }
            let schema = Arc::new(Schema::new(vec![Field::new("c", arg_type.clone(), true)]));
            let mut batch =
                RowVector::new(schema, vec![enc.clone()]).map_err(|e| format!("RowVector: {e}"))?;
            if let Some(sel) = active_sel.as_ref() {
                batch = batch.with_selection(sel.clone());
            }
            let mounted = GooseFrame::mount_slab(GooseFrame::encode_batch_aligned(&batch))
                .map_err(|e| format!("GooseFrame::mount_slab: {e}"))?;
            let got_rows: Vec<V> = mounted
                .active_indices()
                .map(|r| mounted.columns[0].get_scalar(r))
                .collect();
            if got_rows.len() != active_rows.len()
                || got_rows
                    .iter()
                    .enumerate()
                    .any(|(i, v)| !scalar_bit_exact_eq(&gold.get_scalar(i), v))
            {
                return Err("GooseFrame encode/mount_slab round-trip mismatch".to_owned());
            }
            Ok(())
        }
        FuzzOp::DecimalProduct {
            literal,
            adj_op,
            literal_left,
            intermediate,
            output,
            ..
        } => {
            let reg = FuncRegistry::get();
            let lit_gold = Vector::new_constant(literal.clone(), active_rows.len());
            let inner = if *literal_left {
                reg.eval_binary(*adj_op, &lit_gold, &golden_args[1], None, intermediate)
            } else {
                reg.eval_binary(*adj_op, &golden_args[1], &lit_gold, None, intermediate)
            };
            let ref_res = inner
                .and_then(|v| reg.eval_binary(BinaryOp::Mul, &golden_args[0], &v, None, output));
            if let Some(fast_vec) = try_adjusted_decimal_product_selected(
                &encoded_args[0],
                &encoded_args[1],
                literal,
                (*adj_op, *literal_left),
                intermediate,
                output,
                active_sel.as_ref().and_then(SelectivityVector::bitmap),
            ) {
                match ref_res {
                    Ok(ref_vec) => {
                        for (i, &row) in active_rows.iter().enumerate() {
                            if !scalar_bit_exact_eq(
                                &ref_vec.get_scalar(i),
                                &fast_vec.get_scalar(row),
                            ) {
                                return Err(format!(
                                    "DecimalProduct mismatch at lane {i} (row {row}): ref={:?} vs fast={:?}",
                                    ref_vec.get_scalar(i),
                                    fast_vec.get_scalar(row)
                                ));
                            }
                        }
                    }
                    Err(err) => {
                        return Err(format!(
                            "DecimalProduct succeeded when golden failed with {:?}",
                            err.code
                        ));
                    }
                }
            }
            Ok(())
        }
        FuzzOp::Aggregate { .. } => {
            let ref_res = eval_agg_op(&case.op, &golden_args, None, active_rows.len());
            let enc_res = eval_agg_op(&case.op, &encoded_args, active_sel.as_ref(), case.len);
            match (ref_res, enc_res) {
                (Ok(r_rows), Ok(e_rows)) => {
                    if r_rows.len() != e_rows.len()
                        || r_rows.iter().zip(e_rows.iter()).any(|(rr, er)| {
                            rr.len() != er.len()
                                || rr
                                    .iter()
                                    .zip(er.iter())
                                    .any(|(rv, ev)| !scalar_bit_exact_eq(rv, ev))
                        })
                    {
                        return Err(format!("agg mismatch: ref={r_rows:?} vs enc={e_rows:?}"));
                    }
                    Ok(())
                }
                (Err((rc, _)), Err((ec, _))) if rc == ec => Ok(()),
                (r, e) => Err(format!("agg outcome mismatch: ref={r:?} vs enc={e:?}")),
            }
        }
        _ => {
            let ref_res = eval_vector_op(&case.op, &golden_args, None, active_rows.len());
            let enc_res = eval_vector_op(&case.op, &encoded_args, active_sel.as_ref(), case.len);
            match (ref_res, enc_res) {
                (Ok(ref_vec), Ok(enc_vec)) => {
                    if enc_vec.len() != case.len {
                        return Err(format!("len mismatch: {} vs {}", case.len, enc_vec.len()));
                    }
                    if !active_rows.is_empty() && ref_vec.data_type() != enc_vec.data_type() {
                        return Err(format!(
                            "type mismatch: {:?} vs {:?}",
                            ref_vec.data_type(),
                            enc_vec.data_type()
                        ));
                    }
                    let enc_flat = enc_vec.to_flat();
                    let enc_nbm = enc_vec.null_bitmap();
                    for (i, &row) in active_rows.iter().enumerate() {
                        let rv = ref_vec.get_scalar(i);
                        let ev = enc_vec.get_scalar(row);
                        if !scalar_bit_exact_eq(&rv, &ev)
                            || !scalar_bit_exact_eq(&rv, &enc_flat.get_scalar(row))
                            || enc_vec.is_null(row) != rv.is_null()
                            || enc_nbm.as_ref().is_some_and(|bm| !bm.is_set(row)) != rv.is_null()
                        {
                            return Err(format!(
                                "active lane {i} (row {row}) mismatch: ref={rv:?} vs enc={ev:?}"
                            ));
                        }
                    }
                    if !matches!(case.op, FuzzOp::IsNull { .. })
                        && let Some(sel) = active_sel.as_ref()
                        && !sel.is_all_selected()
                    {
                        for r in 0..case.len {
                            if !sel.is_selected(r) && !enc_vec.is_null(r) {
                                return Err(format!(
                                    "inactive row {r} leaked non-null {:?}",
                                    enc_vec.get_scalar(r)
                                ));
                            }
                        }
                    }
                    if let FuzzOp::Scalar { func, out_type, .. } = &case.op
                        && let [Vector::Dictionary(dict), rest @ ..] = encoded_args.as_slice()
                        && let Some(entry) = FuncRegistry::get().scalar(*func)
                    {
                        let rest_refs: Vec<&Vector> = rest.iter().collect();
                        match entry.eval_dictionary_any_density(
                            dict,
                            &rest_refs,
                            active_sel.as_ref(),
                            out_type,
                        ) {
                            Ok(Some(dict_vec)) => {
                                for (i, &row) in active_rows.iter().enumerate() {
                                    if !scalar_bit_exact_eq(
                                        &ref_vec.get_scalar(i),
                                        &dict_vec.get_scalar(row),
                                    ) {
                                        return Err(format!(
                                            "eval_dictionary_any_density mismatch at row {row}"
                                        ));
                                    }
                                }
                            }
                            Ok(None) => {}
                            Err(e) => {
                                return Err(format!(
                                    "eval_dictionary_any_density unexpected Err({:?}, {})",
                                    e.code, e.message
                                ));
                            }
                        }
                    }
                    Ok(())
                }
                (Err((rc, _)), Err((ec, _))) if rc == ec => Ok(()),
                (r, e) => Err(format!("outcome mismatch: ref={r:?} vs enc={e:?}")),
            }
        }
    }
}

fn compare_selections(
    ref_res: Result<SelectivityVector, (ErrorCode, String)>,
    enc_res: Result<SelectivityVector, (ErrorCode, String)>,
    active_rows: &[usize],
    len: usize,
) -> Result<(), String> {
    match (ref_res, enc_res) {
        (Ok(ref_sel), Ok(enc_sel)) => {
            if enc_sel.len() != len {
                return Err(format!(
                    "selection len mismatch: {len} vs {}",
                    enc_sel.len()
                ));
            }
            let mut active_set = vec![false; len];
            for &r in active_rows {
                active_set[r] = true;
            }
            for (r, &on) in active_set.iter().enumerate() {
                if !on && enc_sel.is_selected(r) {
                    return Err(format!("inactive row {r} spuriously selected"));
                }
            }
            for (i, &row) in active_rows.iter().enumerate() {
                if ref_sel.is_selected(i) != enc_sel.is_selected(row) {
                    return Err(format!("selection mismatch at lane {i} (row {row})"));
                }
            }
            Ok(())
        }
        (Err((rc, _)), Err((ec, _))) if rc == ec => Ok(()),
        (r, e) => Err(format!(
            "selection outcome mismatch: ref={r:?} vs enc={e:?}"
        )),
    }
}

fn shrink_case(orig: &FuzzCase) -> (FuzzCase, String) {
    let mut best = orig.clone();
    let mut best_err = verify_case(&best).expect_err("shrink_case called on passing case");

    for ci in 0..best.encodings.len() {
        let cands = match &best.encodings[ci] {
            EncodingPlan::Flat => vec![],
            EncodingPlan::FlatSliced { .. }
            | EncodingPlan::Constant
            | EncodingPlan::SharedDictWithCol0 { .. } => vec![EncodingPlan::Flat],
            EncodingPlan::ConstantSliced { .. } => vec![EncodingPlan::Constant, EncodingPlan::Flat],
            EncodingPlan::Dictionary {
                unused_poison_entries,
                null_mode,
                permuted,
                slice,
            } => {
                let mut v = vec![EncodingPlan::Flat];
                if slice.is_some() {
                    v.push(EncodingPlan::Dictionary {
                        unused_poison_entries: *unused_poison_entries,
                        null_mode: *null_mode,
                        permuted: *permuted,
                        slice: None,
                    });
                }
                if *unused_poison_entries > 0 {
                    v.push(EncodingPlan::Dictionary {
                        unused_poison_entries: 0,
                        null_mode: *null_mode,
                        permuted: *permuted,
                        slice: *slice,
                    });
                }
                v
            }
        };
        for enc in cands {
            let mut trial = best.clone();
            trial.encodings[ci] = enc;
            if let Err(e) = verify_case(&trial) {
                best = trial;
                best_err = e;
            }
        }
    }

    for sel in [
        SelKind::None,
        SelKind::All,
        SelKind::Bitmap,
        SelKind::Indices,
    ] {
        if sel == best.sel_kind {
            continue;
        }
        let mut trial = best.clone();
        trial.sel_kind = sel;
        if let Err(e) = verify_case(&trial) {
            best = trial;
            best_err = e;
            break;
        }
    }

    let mut step = best.len / 2;
    while step >= 1 && best.len > 1 {
        let mut changed = false;
        let mut start = 0;
        while start < best.len && best.len > 1 {
            let end = (start + step).min(best.len);
            if end - start == best.len {
                break;
            }
            let mut trial = best.clone();
            trial.active_mask.drain(start..end);
            trial.columns.iter_mut().for_each(|col| {
                col.drain(start..end);
            });
            trial.len = trial.active_mask.len();
            if let Err(e) = verify_case(&trial) {
                best = trial;
                best_err = e;
                changed = true;
            } else {
                start += step;
            }
        }
        if !changed {
            step /= 2;
        }
    }
    (best, best_err)
}

fn format_failure_report(seed: u64, case_idx: usize, shrunk: &FuzzCase, err: &str) -> String {
    let active_rows = active_row_indices(&shrunk.active_mask, shrunk.sel_kind);
    let mut out = format!(
        "replay=GOOSE_FUNC_FUZZ_SEED={seed} GOOSE_FUNC_FUZZ_CASES=1 cargo test --locked -p goose-test-utils --test primitives_differential_oracle universal_func_registry_vector_encoding_fuzz -- --nocapture\n\
         === Universal FuncRegistry x Vector-Encoding Fuzz Failure ===\n\
         Case index: {case_idx} | Seed: {seed}\n\
         Operation: {:?}\n\
         Shrunk len: {} | sel_kind: {:?} | active_rows: {active_rows:?}\n\
         Encodings: {:?}\n",
        shrunk.op, shrunk.len, shrunk.sel_kind, shrunk.encodings
    );
    for (i, col) in shrunk.columns.iter().enumerate() {
        out.push_str(&format!("  col[{i}]: {col:?}\n"));
    }
    out.push_str(&format!("Mismatch: {err}\n"));
    out
}

pub fn run_universal_func_registry_fuzz() {
    let ctx = GlobalContext::current();
    let total_cases = ctx
        .env_var("GOOSE_FUNC_FUZZ_CASES")
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_FUZZ_CASES);
    let base_seed = ctx
        .env_var("GOOSE_FUNC_FUZZ_SEED")
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(DEFAULT_BASE_SEED);
    let collect_all = ctx.env_var("GOOSE_FUNC_FUZZ_COLLECT").as_deref() == Some("1");

    let reg = FuncRegistry::get();
    let deterministic_scalars: Vec<SF> = SF::ALL
        .iter()
        .copied()
        .filter(|f| f.is_deterministic() && reg.scalar(*f).is_some())
        .collect();

    let mut check_rng = Rng::new(1);
    for &func in &deterministic_scalars {
        assert!(
            !build_scalar_signatures_for(func, &mut check_rng).is_empty(),
            "deterministic ScalarFunc::{func:?} missing from fuzzer signature generator"
        );
    }

    let (mut scalars, mut binaries, mut unaries, mut aggs, mut encodings, mut sels) = (
        BTreeSet::new(),
        BTreeSet::new(),
        BTreeSet::new(),
        BTreeSet::new(),
        BTreeSet::new(),
        BTreeSet::new(),
    );
    let (mut total_casts, mut total_specials, mut total_failures) = (0usize, 0usize, 0usize);
    let mut distinct_failures: BTreeMap<String, String> = BTreeMap::new();

    for case_idx in 0..total_cases {
        let case_seed = base_seed.wrapping_add(case_idx as u64);
        let case = generate_case_from_seed(case_seed, &deterministic_scalars);

        match &case.op {
            FuzzOp::Scalar { func, .. } => {
                scalars.insert(func.name());
            }
            FuzzOp::Binary { op, .. } => {
                binaries.insert(format!("{op:?}"));
            }
            FuzzOp::Unary { op, .. } => {
                unaries.insert(format!("{op:?}"));
            }
            FuzzOp::Aggregate { func, .. } => {
                aggs.insert(format!("{func:?}"));
            }
            FuzzOp::Cast { .. } => total_casts += 1,
            _ => total_specials += 1,
        }
        for enc in &case.encodings {
            encodings.insert(match enc {
                EncodingPlan::Flat => "Flat",
                EncodingPlan::FlatSliced { .. } => "FlatSliced",
                EncodingPlan::Constant => "Constant",
                EncodingPlan::ConstantSliced { .. } => "ConstantSliced",
                EncodingPlan::Dictionary { slice: Some(_), .. } => "DictSliced",
                EncodingPlan::Dictionary { slice: None, .. } => "Dict",
                EncodingPlan::SharedDictWithCol0 { .. } => "SharedDict",
            });
        }
        sels.insert(match case.sel_kind {
            SelKind::None => "None",
            SelKind::All => "All",
            SelKind::Empty => "Empty",
            SelKind::Bitmap => "Bitmap",
            SelKind::BitmapSliced { .. } => "BitmapSliced",
            SelKind::Indices => "Indices",
        });

        if verify_case(&case).is_err() {
            total_failures += 1;
            let op_key = format!("{:?}", case.op);
            if !collect_all {
                let (shrunk, err) = shrink_case(&case);
                panic!(
                    "{}",
                    format_failure_report(case_seed, case_idx, &shrunk, &err)
                );
            }
            distinct_failures.entry(op_key).or_insert_with(|| {
                let (shrunk, err) = shrink_case(&case);
                let report = format_failure_report(case_seed, case_idx, &shrunk, &err);
                eprintln!("{report}");
                report
            });
        }
    }

    if !distinct_failures.is_empty() {
        panic!(
            "Universal FuncRegistry fuzz found {total_failures} failures across {} distinct op signatures",
            distinct_failures.len()
        );
    }

    if total_cases >= DEFAULT_FUZZ_CASES {
        eprintln!(
            "universal_func_registry_vector_encoding_fuzz: swept {total_cases} cases | scalars={} binaries={} unaries={} aggs={} casts={total_casts} specials={total_specials} encodings={} sel_modes={}",
            scalars.len(),
            binaries.len(),
            unaries.len(),
            aggs.len(),
            encodings.len(),
            sels.len(),
        );
        assert_eq!(scalars.len(), deterministic_scalars.len());
        assert!(binaries.len() >= 18);
        assert_eq!(unaries.len(), 3);
        assert!(aggs.len() >= 20);
    }
}
