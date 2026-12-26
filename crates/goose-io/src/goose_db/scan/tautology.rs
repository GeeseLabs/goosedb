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

//! Stripe-level and page-level zone-map tautology certificates for `.goose` scans.

use goose_function::predicate::EarlyPredicate;
use goose_function::stats::ColumnStats;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::runtime_filter::RuntimeFilterKind;

use crate::goose_db::fsst::literal_like_prefix;
use crate::goose_db::paged::PageIndex;
use crate::goose_db::paged::page_pruned_by_predicates;

// =============================================================================
// 1. Stripe-Level & Page-Level Always-True Predicate Certificates
// =============================================================================

#[inline]
fn exact_ordered_scalar_cmp(
    a: &ScalarValue,
    b: &ScalarValue,
    data_type: &DataType,
) -> Option<std::cmp::Ordering> {
    match (data_type, a, b) {
        (DataType::Boolean, ScalarValue::Boolean(x), ScalarValue::Boolean(y)) => Some(x.cmp(y)),
        (DataType::Int8, ScalarValue::Int8(x), ScalarValue::Int8(y)) => Some(x.cmp(y)),
        (DataType::Int16, ScalarValue::Int16(x), ScalarValue::Int16(y)) => Some(x.cmp(y)),
        (DataType::Int32, ScalarValue::Int32(x), ScalarValue::Int32(y))
        | (DataType::Date32, ScalarValue::Date32(x), ScalarValue::Date32(y)) => Some(x.cmp(y)),
        (DataType::Int64, ScalarValue::Int64(x), ScalarValue::Int64(y))
        | (
            DataType::TimestampMicros,
            ScalarValue::TimestampMicros(x),
            ScalarValue::TimestampMicros(y),
        ) => Some(x.cmp(y)),
        (DataType::UInt8, ScalarValue::UInt8(x), ScalarValue::UInt8(y)) => Some(x.cmp(y)),
        (DataType::UInt16, ScalarValue::UInt16(x), ScalarValue::UInt16(y)) => Some(x.cmp(y)),
        (DataType::UInt32, ScalarValue::UInt32(x), ScalarValue::UInt32(y)) => Some(x.cmp(y)),
        (DataType::UInt64, ScalarValue::UInt64(x), ScalarValue::UInt64(y)) => Some(x.cmp(y)),
        (
            DataType::Decimal(_, s),
            ScalarValue::Decimal128(x, _, sx),
            ScalarValue::Decimal128(y, _, sy),
        ) if sx == s && sy == s => Some(x.cmp(y)),
        (DataType::Utf8, ScalarValue::Utf8(x), ScalarValue::Utf8(y)) => Some(x.cmp(y)),
        (DataType::Binary, ScalarValue::Binary(x), ScalarValue::Binary(y)) => Some(x.cmp(y)),
        _ => None,
    }
}

/// Pure literal prefix pattern `"{prefix}%"` with no interior `%`, `_`, or `\` escapes.
#[inline]
fn pure_like_prefix(pattern: &str) -> Option<&[u8]> {
    let prefix = literal_like_prefix(pattern)?;
    let pat_bytes = pattern.as_bytes();
    let ok = pat_bytes.len() == prefix.len() + 1
        && pat_bytes.last() == Some(&b'%')
        && !prefix.contains(&b'%')
        && !prefix.contains(&b'_')
        && !prefix.contains(&b'\\');
    ok.then_some(prefix)
}

fn single_pred_always_true_stats(
    stats: &ColumnStats,
    num_rows: u64,
    data_type: &DataType,
    pred: &EarlyPredicate,
) -> bool {
    match pred {
        EarlyPredicate::IsNotNull => stats.null_count == Some(0),
        EarlyPredicate::IsNull => stats.null_count == Some(num_rows),
        EarlyPredicate::Cmp { op, lit } => {
            if stats.null_count != Some(0) || lit.is_null() {
                return false;
            }
            let (Some(lo), Some(hi)) = (stats.min.as_ref(), stats.max.as_ref()) else {
                return false;
            };
            let (Some(ord_lo), Some(ord_hi)) = (
                exact_ordered_scalar_cmp(lo, lit, data_type),
                exact_ordered_scalar_cmp(hi, lit, data_type),
            ) else {
                return false;
            };
            match op {
                BinaryOp::Eq => ord_lo.is_eq() && ord_hi.is_eq(),
                BinaryOp::NotEq => ord_hi.is_lt() || ord_lo.is_gt(),
                BinaryOp::Lt => ord_hi.is_lt(),
                BinaryOp::LtEq => ord_hi.is_le(),
                BinaryOp::Gt => ord_lo.is_gt(),
                BinaryOp::GtEq => ord_lo.is_ge(),
                _ => false,
            }
        }
        EarlyPredicate::Between { low, high } => {
            single_pred_always_true_stats(
                stats,
                num_rows,
                data_type,
                &EarlyPredicate::Cmp {
                    op: BinaryOp::GtEq,
                    lit: low.clone(),
                },
            ) && single_pred_always_true_stats(
                stats,
                num_rows,
                data_type,
                &EarlyPredicate::Cmp {
                    op: BinaryOp::LtEq,
                    lit: high.clone(),
                },
            )
        }
        EarlyPredicate::InSet(vals) => {
            if stats.null_count != Some(0) || vals.is_empty() {
                return false;
            }
            let (Some(lo), Some(hi)) = (stats.min.as_ref(), stats.max.as_ref()) else {
                return false;
            };
            if exact_ordered_scalar_cmp(lo, hi, data_type) != Some(std::cmp::Ordering::Equal) {
                return false;
            }
            vals.iter().any(|v| {
                exact_ordered_scalar_cmp(lo, v, data_type) == Some(std::cmp::Ordering::Equal)
            })
        }
        EarlyPredicate::Like(pattern) => {
            if stats.null_count != Some(0) || *data_type != DataType::Utf8 {
                return false;
            }
            let Some(prefix) = pure_like_prefix(pattern) else {
                return false;
            };
            match (stats.min.as_ref(), stats.max.as_ref()) {
                (Some(ScalarValue::Utf8(lo)), Some(ScalarValue::Utf8(hi))) => {
                    lo.as_bytes().starts_with(prefix) && hi.as_bytes().starts_with(prefix)
                }
                _ => false,
            }
        }
        EarlyPredicate::NotLike(_) => false,
        EarlyPredicate::Runtime(rf) => match &rf.kind {
            RuntimeFilterKind::Range { min, max } => single_pred_always_true_stats(
                stats,
                num_rows,
                data_type,
                &EarlyPredicate::Between {
                    low: min.clone(),
                    high: max.clone(),
                },
            ),
            _ => false,
        },
    }
}

/// Sound certificate returning `true` only when every row in a stripe of `num_rows` rows is
/// guaranteed to satisfy all `preds` without reading or decoding the column.
pub fn stripe_always_true_by_predicates(
    stats: &ColumnStats,
    num_rows: u64,
    data_type: &DataType,
    preds: &[EarlyPredicate],
) -> bool {
    if preds.is_empty() || num_rows == 0 {
        return true;
    }
    preds
        .iter()
        .all(|p| single_pred_always_true_stats(stats, num_rows, data_type, p))
}

fn single_pred_always_true_page(
    index: &PageIndex,
    page_idx: usize,
    data_type: &DataType,
    pred: &EarlyPredicate,
) -> bool {
    let Some(entry) = index.pages.get(page_idx) else {
        return false;
    };
    if entry.num_rows == 0 {
        return true;
    }
    if matches!(data_type, DataType::Float32 | DataType::Float64) {
        return matches!(pred, EarlyPredicate::IsNotNull if entry.null_count == 0)
            || matches!(pred, EarlyPredicate::IsNull if entry.null_count == entry.num_rows);
    }
    match pred {
        EarlyPredicate::IsNotNull => entry.null_count == 0,
        EarlyPredicate::IsNull => entry.null_count == entry.num_rows,
        EarlyPredicate::Cmp { op, lit } => {
            if entry.null_count != 0 || lit.is_null() {
                return false;
            }
            let complement = match op {
                BinaryOp::Eq => BinaryOp::NotEq,
                BinaryOp::NotEq => BinaryOp::Eq,
                BinaryOp::Lt => BinaryOp::GtEq,
                BinaryOp::LtEq => BinaryOp::Gt,
                BinaryOp::Gt => BinaryOp::LtEq,
                BinaryOp::GtEq => BinaryOp::Lt,
                _ => return false,
            };
            page_pruned_by_predicates(
                entry,
                data_type,
                &[EarlyPredicate::Cmp {
                    op: complement,
                    lit: lit.clone(),
                }],
            )
        }
        EarlyPredicate::Between { low, high } => {
            single_pred_always_true_page(
                index,
                page_idx,
                data_type,
                &EarlyPredicate::Cmp {
                    op: BinaryOp::GtEq,
                    lit: low.clone(),
                },
            ) && single_pred_always_true_page(
                index,
                page_idx,
                data_type,
                &EarlyPredicate::Cmp {
                    op: BinaryOp::LtEq,
                    lit: high.clone(),
                },
            )
        }
        EarlyPredicate::InSet(vals) => {
            if entry.null_count != 0 || vals.is_empty() {
                return false;
            }
            vals.iter().any(|v| {
                !v.is_null()
                    && page_pruned_by_predicates(
                        entry,
                        data_type,
                        &[EarlyPredicate::Cmp {
                            op: BinaryOp::NotEq,
                            lit: v.clone(),
                        }],
                    )
            })
        }
        EarlyPredicate::Like(pattern) => {
            if entry.null_count != 0 || *data_type != DataType::Utf8 {
                return false;
            }
            let Some(prefix) = pure_like_prefix(pattern) else {
                return false;
            };
            let Ok(prefix_str) = std::str::from_utf8(prefix) else {
                return false;
            };
            let Some(&last_b) = prefix.last() else {
                return false;
            };
            // Construct strict ASCII lexicographic successor `next_prefix` (`"PROMO"` ->
            // `"PROMP"`).
            if last_b >= 0x7F {
                return false;
            }
            let mut next_bytes = prefix.to_vec();
            *next_bytes.last_mut().expect("non-empty prefix") = last_b + 1;
            let Ok(next_prefix) = String::from_utf8(next_bytes) else {
                return false;
            };
            page_pruned_by_predicates(
                entry,
                data_type,
                &[EarlyPredicate::Cmp {
                    op: BinaryOp::Lt,
                    lit: ScalarValue::Utf8(prefix_str.to_owned()),
                }],
            ) && page_pruned_by_predicates(
                entry,
                data_type,
                &[EarlyPredicate::Cmp {
                    op: BinaryOp::GtEq,
                    lit: ScalarValue::Utf8(next_prefix),
                }],
            )
        }
        EarlyPredicate::NotLike(_) => false,
        EarlyPredicate::Runtime(rf) => match &rf.kind {
            RuntimeFilterKind::Range { min, max } => single_pred_always_true_page(
                index,
                page_idx,
                data_type,
                &EarlyPredicate::Between {
                    low: min.clone(),
                    high: max.clone(),
                },
            ),
            _ => false,
        },
    }
}

/// Sound page-level certificate returning `true` when every row in `index.pages[page_idx]` is
/// guaranteed to satisfy all `preds` from `PGI1` zone-map bounds alone (zero page data I/O).
pub(in crate::goose_db) fn page_always_true_in_index(
    index: &PageIndex,
    page_idx: usize,
    data_type: &DataType,
    preds: &[EarlyPredicate],
) -> bool {
    if preds.is_empty() {
        return true;
    }
    preds
        .iter()
        .all(|p| single_pred_always_true_page(index, page_idx, data_type, p))
}
