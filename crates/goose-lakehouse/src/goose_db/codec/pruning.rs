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

use goose_format::paged::PageEntry;
use goose_format::paged::PageMinMax;
use goose_format::schema::micros_to_nanos;
use goose_format::schema::micros_to_nanos_i128;
use goose_function::predicate::EarlyPredicate;
use goose_function::predicate::sparse_keys_exclude;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::IntFilterWidth;
use goose_vector::RuntimeFilter;
use goose_vector::RuntimeFilterKind;

use crate::goose_db::codec::fsst::literal_like_prefix;

#[inline]
fn scalar_as_i64(s: &ScalarValue, data_type: &DataType) -> Option<i64> {
    match (s, data_type) {
        (ScalarValue::TimestampMicros(v), DataType::TimestampMicros) => micros_to_nanos(*v).ok(),
        (ScalarValue::TimestampMicros(_), _) | (_, DataType::TimestampMicros) => None,
        (ScalarValue::Int8(v), _) => Some(i64::from(*v)),
        (ScalarValue::Int16(v), _) => Some(i64::from(*v)),
        (ScalarValue::Int32(v) | ScalarValue::Date32(v), _) => Some(i64::from(*v)),
        (ScalarValue::Int64(v), _) => Some(*v),
        (ScalarValue::UInt8(v), _) => Some(i64::from(*v)),
        (ScalarValue::UInt16(v), _) => Some(i64::from(*v)),
        (ScalarValue::UInt32(v), _) => Some(i64::from(*v)),
        _ => None,
    }
}

#[inline]
fn scalar_as_f64(s: &ScalarValue) -> Option<f64> {
    match s {
        ScalarValue::Float32(v) if !v.is_nan() => Some(f64::from(*v)),
        ScalarValue::Float64(v) if !v.is_nan() => Some(*v),
        _ => None,
    }
}

#[inline]
fn cmp_range_pruned<T: PartialOrd>(lo: T, hi: T, op: BinaryOp, lit: T) -> bool {
    match op {
        BinaryOp::Eq => lit < lo || lit > hi,
        BinaryOp::NotEq => lo == hi && lo == lit,
        BinaryOp::Lt => lo >= lit,
        BinaryOp::LtEq => lo > lit,
        BinaryOp::Gt => hi <= lit,
        BinaryOp::GtEq => hi < lit,
        _ => false,
    }
}

fn single_pred_prunes_page(entry: &PageEntry, data_type: &DataType, pred: &EarlyPredicate) -> bool {
    let all_null = entry.null_count == entry.num_rows;
    let col_dec_scale = match data_type {
        DataType::Decimal(_, s) => Some(*s),
        _ => None,
    };
    match pred {
        EarlyPredicate::IsNull => entry.null_count == 0,
        EarlyPredicate::IsNotNull => all_null,
        EarlyPredicate::Cmp { op, lit } => {
            if all_null || lit.is_null() {
                return true;
            }
            match (&entry.min_max, lit) {
                (PageMinMax::I64(lo, hi), s) if col_dec_scale.is_none() => {
                    scalar_as_i64(s, data_type).is_some_and(|v| cmp_range_pruned(*lo, *hi, *op, v))
                }
                (PageMinMax::U64(lo, hi), ScalarValue::UInt64(v)) => {
                    cmp_range_pruned(*lo, *hi, *op, *v)
                }
                (PageMinMax::I128(lo, hi), ScalarValue::Decimal128(v, _, s))
                    if col_dec_scale == Some(*s) =>
                {
                    cmp_range_pruned(*lo, *hi, *op, *v)
                }
                (PageMinMax::I128(lo, hi), ScalarValue::TimestampMicros(v))
                    if *data_type == DataType::TimestampMicros =>
                {
                    cmp_range_pruned(*lo, *hi, *op, micros_to_nanos_i128(*v))
                }
                (PageMinMax::F64(lo, hi), s) => {
                    scalar_as_f64(s).is_some_and(|v| cmp_range_pruned(*lo, *hi, *op, v))
                }
                (PageMinMax::Bool(lo, hi), ScalarValue::Boolean(v)) => {
                    cmp_range_pruned(*lo, *hi, *op, *v)
                }
                (
                    PageMinMax::Bytes {
                        lo,
                        hi,
                        truncated_flags,
                    },
                    ScalarValue::Utf8(s),
                ) if *truncated_flags == 0 => {
                    cmp_range_pruned(lo.as_slice(), hi.as_slice(), *op, s.as_bytes())
                }
                _ => false,
            }
        }
        EarlyPredicate::Between { low, high } => {
            if all_null || low.is_null() || high.is_null() {
                return true;
            }
            match (&entry.min_max, low, high) {
                (PageMinMax::I64(lo, hi), a, b) if col_dec_scale.is_none() => {
                    match (scalar_as_i64(a, data_type), scalar_as_i64(b, data_type)) {
                        (Some(al), Some(bh)) => *hi < al || *lo > bh,
                        _ => false,
                    }
                }
                (PageMinMax::U64(lo, hi), ScalarValue::UInt64(al), ScalarValue::UInt64(bh)) => {
                    *hi < *al || *lo > *bh
                }
                (
                    PageMinMax::I128(lo, hi),
                    ScalarValue::Decimal128(al, _, sl),
                    ScalarValue::Decimal128(bh, _, sh),
                ) if col_dec_scale == Some(*sl) && col_dec_scale == Some(*sh) => {
                    *hi < *al || *lo > *bh
                }
                (
                    PageMinMax::I128(lo, hi),
                    ScalarValue::TimestampMicros(al),
                    ScalarValue::TimestampMicros(bh),
                ) if *data_type == DataType::TimestampMicros => {
                    *hi < micros_to_nanos_i128(*al) || *lo > micros_to_nanos_i128(*bh)
                }
                (PageMinMax::F64(lo, hi), a, b) => scalar_as_f64(a)
                    .zip(scalar_as_f64(b))
                    .is_some_and(|(al, bh)| *hi < al || *lo > bh),
                (
                    PageMinMax::Bytes {
                        lo,
                        hi,
                        truncated_flags,
                    },
                    ScalarValue::Utf8(al),
                    ScalarValue::Utf8(bh),
                ) if *truncated_flags == 0 => {
                    hi.as_slice() < al.as_bytes() || lo.as_slice() > bh.as_bytes()
                }
                _ => false,
            }
        }
        EarlyPredicate::InSet(values) => {
            if all_null {
                return true;
            }
            if values.is_empty() {
                return true;
            }
            values.iter().all(|v| {
                single_pred_prunes_page(
                    entry,
                    data_type,
                    &EarlyPredicate::Cmp {
                        op: BinaryOp::Eq,
                        lit: v.clone(),
                    },
                )
            })
        }
        EarlyPredicate::Like(pattern) => {
            if all_null {
                return true;
            }
            if let (
                PageMinMax::Bytes {
                    lo,
                    hi,
                    truncated_flags,
                },
                Some(prefix),
            ) = (&entry.min_max, literal_like_prefix(pattern))
                && !prefix.is_empty()
                && *truncated_flags == 0
            {
                if hi.as_slice() < prefix {
                    return true;
                }
                // Upper bound: increment prefix lexically.
                let mut upper = prefix.to_vec();
                while let Some(&last) = upper.last() {
                    if last < 0xFF {
                        *upper.last_mut().unwrap() = last + 1;
                        return lo.as_slice() >= upper.as_slice();
                    }
                    upper.pop();
                }
            }
            false
        }
        EarlyPredicate::NotLike(_) => all_null,
        EarlyPredicate::Runtime(rf) => runtime_filter_prunes_page(entry, data_type, rf),
    }
}

fn runtime_filter_prunes_page(entry: &PageEntry, data_type: &DataType, rf: &RuntimeFilter) -> bool {
    if entry.null_count == entry.num_rows {
        return true;
    }
    if let (PageMinMax::I64(lo, hi), Some(keys)) =
        (&entry.min_max, rf.sorted_integer_keys(data_type))
        && sparse_keys_exclude(keys, *lo, *hi)
    {
        return true;
    }
    let rf_type_matches = |expected_dec: bool| -> bool {
        if expected_dec {
            matches!(
                (data_type, rf.logical_type()),
                (DataType::Decimal(_, s1), Some(DataType::Decimal(_, s2))) if s1 == s2
            )
        } else {
            !matches!(data_type, DataType::Decimal(..) | DataType::TimestampMicros)
                && rf.logical_type().is_none_or(|lt| {
                    !matches!(lt, DataType::Decimal(..) | DataType::TimestampMicros)
                })
        }
    };
    match (&entry.min_max, &rf.kind) {
        (_, RuntimeFilterKind::Empty) => true,
        (
            PageMinMax::I64(lo, hi),
            RuntimeFilterKind::Int {
                width: IntFilterWidth::Int64,
                min,
                max,
                ..
            },
        ) if *data_type == DataType::TimestampMicros
            && rf.logical_type() == Some(&DataType::TimestampMicros) =>
        {
            match (micros_to_nanos(*min).ok(), micros_to_nanos(*max).ok()) {
                (Some(min_ns), Some(max_ns)) => *hi < min_ns || *lo > max_ns,
                _ => false,
            }
        }
        (PageMinMax::I64(lo, hi), RuntimeFilterKind::Int { min, max, .. })
            if rf_type_matches(false) =>
        {
            *hi < *min || *lo > *max
        }
        (
            PageMinMax::I128(lo, hi),
            RuntimeFilterKind::Int {
                width: IntFilterWidth::Int64,
                min,
                max,
                ..
            },
        ) if *data_type == DataType::TimestampMicros
            && rf.logical_type() == Some(&DataType::TimestampMicros) =>
        {
            *hi < micros_to_nanos_i128(*min) || *lo > micros_to_nanos_i128(*max)
        }
        (
            PageMinMax::I128(lo, hi),
            RuntimeFilterKind::Int {
                width: IntFilterWidth::Int64,
                min,
                max,
                ..
            },
        ) if rf_type_matches(true) => *hi < i128::from(*min) || *lo > i128::from(*max),
        (
            PageMinMax::Bytes {
                lo,
                hi,
                truncated_flags,
            },
            RuntimeFilterKind::Utf8 { min, max, .. },
        ) if *truncated_flags == 0 => {
            hi.as_slice() < min.as_bytes() || lo.as_slice() > max.as_bytes()
        }
        (_, RuntimeFilterKind::Range { min, max }) => single_pred_prunes_page(
            entry,
            data_type,
            &EarlyPredicate::Between {
                low: min.clone(),
                high: max.clone(),
            },
        ),
        _ => false,
    }
}

pub fn page_pruned_by_predicates(
    entry: &PageEntry,
    data_type: &DataType,
    preds: &[EarlyPredicate],
) -> bool {
    preds
        .iter()
        .any(|p| single_pred_prunes_page(entry, data_type, p))
}

// =============================================================================
// Encoding helpers (FOR / Delta / RLE / Dict / Plain / FSST / Frame)
// =============================================================================
