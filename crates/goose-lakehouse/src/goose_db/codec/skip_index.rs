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

//! Engine build and predicate evaluation over `.goose` advisory skip indexes.

use std::borrow::Cow;
use std::collections::HashSet;

use bytes::Bytes;
use goose_format::skip_index::MAX_BLOOM_KEYS;
use goose_format::skip_index::MIN_BLOOM_VALUES;
use goose_format::skip_index::build_page_dict_masks_with;
use goose_format::skip_index::decode_bloom;
use goose_format::skip_index::encode_bloom;
use goose_function::predicate::EarlyPredicate;
use goose_function::predicate::MAX_BLOOM_PROBES;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::hash::hash_bytes;
use goose_vector::Bitmap;
use goose_vector::FlatVector;

pub fn build_page_dict_masks(
    codes: &[u32],
    nulls: Option<&Bitmap>,
    page_rows: usize,
    dict_len: usize,
) -> Option<Bytes> {
    build_page_dict_masks_with(
        codes,
        |row| nulls.is_none_or(|b| b.is_set(row)),
        page_rows,
        dict_len,
    )
}

pub(crate) fn bloom_supported(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int32
            | DataType::Date32
            | DataType::Int64
            | DataType::UInt64
            | DataType::Decimal(..)
            | DataType::Utf8
            | DataType::Binary
    )
}

fn hash_row(data_type: &DataType, flat: &FlatVector, row: usize) -> Option<u64> {
    Some(match (data_type, flat) {
        (DataType::Int32, FlatVector::Int32 { values, .. })
        | (DataType::Date32, FlatVector::Date32 { values, .. }) => {
            hash_bytes(&i64::from(values.as_slice()[row]).to_le_bytes())
        }
        (DataType::Int64, FlatVector::Int64 { values, .. }) => {
            hash_bytes(&values.as_slice()[row].to_le_bytes())
        }
        (DataType::UInt64, FlatVector::UInt64 { values, .. }) => {
            hash_bytes(&values.as_slice()[row].to_le_bytes())
        }
        (DataType::Decimal(..), FlatVector::Decimal128 { values, .. }) => {
            hash_bytes(&values.as_slice()[row].to_le_bytes())
        }
        (DataType::Utf8, FlatVector::Utf8 { views, buffers, .. }) => {
            hash_bytes(views.as_slice()[row].as_bytes(buffers))
        }
        (DataType::Binary, FlatVector::Binary { views, buffers, .. }) => {
            hash_bytes(views.as_slice()[row].0.as_bytes(buffers))
        }
        _ => return None,
    })
}

/// Builds a stripe Bloom filter for a non-dictionary column chunk of a supported type.
pub fn build_flat_bloom(
    data_type: &DataType,
    flat: &FlatVector,
    nulls: Option<&Bitmap>,
) -> Option<Bytes> {
    if !bloom_supported(data_type) {
        return None;
    }
    let rows = flat.len();
    let non_null = nulls.map_or(rows, Bitmap::count_ones);
    if non_null < MIN_BLOOM_VALUES {
        return None;
    }
    let mut hashes = HashSet::with_capacity(non_null.min(MAX_BLOOM_KEYS + 1));
    for row in 0..rows {
        if nulls.is_some_and(|b| !b.is_set(row)) {
            continue;
        }
        hashes.insert(hash_row(data_type, flat, row)?);
        if hashes.len() > MAX_BLOOM_KEYS {
            return None;
        }
    }
    if hashes.len() < 2 {
        return None;
    }
    Some(encode_bloom(hashes.into_iter()))
}

/// True when every predicate is false for a NULL value, so a NULL row can never be selected.
pub fn predicates_reject_nulls(preds: &[EarlyPredicate]) -> bool {
    !preds.is_empty()
        && preds.iter().all(|p| match p {
            EarlyPredicate::IsNull => false,
            EarlyPredicate::Cmp { op, .. } => op.is_comparison(),
            EarlyPredicate::IsNotNull
            | EarlyPredicate::Runtime(_)
            | EarlyPredicate::Between { .. }
            | EarlyPredicate::InSet(_)
            | EarlyPredicate::Like(_)
            | EarlyPredicate::NotLike(_) => true,
        })
}

fn hash_literal(value: &ScalarValue) -> Option<u64> {
    Some(match value {
        ScalarValue::Int32(v) | ScalarValue::Date32(v) => hash_bytes(&i64::from(*v).to_le_bytes()),
        ScalarValue::Int64(v) => hash_bytes(&v.to_le_bytes()),
        ScalarValue::UInt64(v) => hash_bytes(&v.to_le_bytes()),
        ScalarValue::Decimal128(v, ..) => hash_bytes(&v.to_le_bytes()),
        ScalarValue::Utf8(s) => hash_bytes(s.as_bytes()),
        ScalarValue::Binary(b) => hash_bytes(b),
        _ => return None,
    })
}

fn bloom_candidates<'a>(
    data_type: &'a DataType,
    preds: &'a [EarlyPredicate],
) -> impl Iterator<Item = Cow<'a, [ScalarValue]>> {
    let eligible = bloom_supported(data_type) && predicates_reject_nulls(preds);
    let candidates = if eligible { preds } else { &[] };
    candidates
        .iter()
        .filter_map(move |pred| pred.bloom_probes(data_type, MAX_BLOOM_PROBES))
}

pub fn bloom_can_prune(data_type: &DataType, preds: &[EarlyPredicate]) -> bool {
    bloom_candidates(data_type, preds).next().is_some()
}

pub fn bloom_excludes(filter: &[u8], data_type: &DataType, preds: &[EarlyPredicate]) -> bool {
    let Some(filter) = decode_bloom(filter) else {
        return false;
    };
    bloom_candidates(data_type, preds).any(|values| {
        values
            .iter()
            .all(|v| hash_literal(v).is_some_and(|h| !filter.might_contain(h)))
    })
}
