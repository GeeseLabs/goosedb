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

//! Engine predicate evaluation over `.goose` advisory skip indexes (Bloom filters & page masks).

use std::borrow::Cow;

use goose_format::skip_index::bloom_supported;
use goose_format::skip_index::decode_bloom;
use goose_function::predicate::EarlyPredicate;
use goose_function::predicate::MAX_BLOOM_PROBES;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::hash::hash_bytes;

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

/// Hashes a normalized probe exactly as the stripe Bloom writer hashes an equal column value.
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

/// True when a filter of a `data_type` column could prune a stripe for `preds`: the type is
/// supported, no predicate can select NULL rows, and some conjunct is an equality or a bounded
/// `IN` list. Planning reads a stripe's filter only when this holds.
pub fn bloom_can_prune(data_type: &DataType, preds: &[EarlyPredicate]) -> bool {
    bloom_candidates(data_type, preds).next().is_some()
}

/// True when some conjunct is an equality or `IN` list whose every literal is definitely absent
/// from the stripe. Never prunes when a predicate can select NULL rows, the type is unsupported,
/// a literal does not convert exactly, or the filter is malformed.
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
