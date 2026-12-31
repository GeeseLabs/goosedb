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

//! Operator algorithms and state. The planner chooses an implementation,
//! the engine drives it, and the kernels in `primitives/` process vector data.

pub(crate) mod distinct;
pub mod exchange;
pub(crate) mod filter;
pub mod hash_agg;
pub mod hash_join;
pub(crate) mod limit;
pub(crate) mod project;
pub mod sort;

pub(crate) mod asof_join;
pub(crate) mod ie_join;
pub(crate) mod join_emit;
pub(crate) mod merge_join;
pub(crate) mod not_in;
pub(crate) mod ordered_agg;
pub(crate) mod semi_filter;
pub mod subquery_join;
pub(crate) mod witness;
pub(crate) mod witness_groups;

pub(crate) mod expand;
pub(crate) mod unnest;
pub(crate) mod window;

pub mod ordering;

/// Returns a cancellation error when either cancellation flag is set or the active
/// `QueryDeadline` has expired.
#[inline]
pub fn check_cancelled(
    cancelled: Option<&std::sync::atomic::AtomicBool>,
    parent_cancelled: Option<&std::sync::atomic::AtomicBool>,
    message: &'static str,
) -> exn::Result<(), crate::error::ExecError> {
    if cancelled.is_some_and(|c| c.load(std::sync::atomic::Ordering::Relaxed))
        || parent_cancelled.is_some_and(|c| c.load(std::sync::atomic::Ordering::Relaxed))
    {
        exn::bail!(crate::error::ExecError::cancelled(message));
    }
    if goose_vector::QueryDeadline::current().remaining_ms() == Some(0) {
        exn::bail!(crate::error::ExecError::cancelled(message));
    }
    Ok(())
}

/// Extracts the distinct non-null dictionary codes referenced by active rows in `batch`.
pub(crate) fn active_dict_codes(
    dict: &goose_vector::DictionaryVector,
    batch: &goose_vector::RowVector,
) -> Vec<u32> {
    let dict_len = dict.values.len();
    let mut seen = vec![0u64; dict_len.div_ceil(64)];
    let mut used = Vec::new();
    let indices = dict.indices.as_slice();
    for row in batch.active_indices() {
        if dict.nulls.as_ref().is_some_and(|n| !n.is_set(row)) {
            continue;
        }
        let code = indices[row] as usize;
        if code < dict_len {
            let bit = 1u64 << (code & 63);
            if (seen[code >> 6] & bit) == 0 {
                seen[code >> 6] |= bit;
                used.push(code as u32);
            }
        }
    }
    used
}

/// A short input sample chooses whether to combine adjacent equal keys. The
/// chosen kernel must still compare the actual key before folding a row.
pub(crate) fn has_clustered_prefix<K: Copy + Eq>(keys: impl Iterator<Item = K>) -> bool {
    let mut previous = None;
    keys.take(16)
        .filter(|&key| previous.replace(key) == Some(key))
        .nth(3)
        .is_some()
}
