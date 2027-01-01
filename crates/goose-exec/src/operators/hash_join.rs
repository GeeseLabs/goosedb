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

pub(crate) mod advisory;
pub(crate) mod assemble;
pub(crate) mod build;
pub(crate) mod filter;
pub(crate) mod lookup;
pub(crate) mod probe;
mod range_join;
pub(crate) mod spill;
pub(crate) mod table;
pub(crate) mod tuple_store;

use goose_ir::JoinType;

pub(crate) use self::assemble::take_with_null_sentinel;
pub(crate) use self::build::ExactRfTarget;
pub(crate) use self::build::HashJoinBuildSpec;
pub(crate) use self::build::InputCharge;
pub(crate) use self::table::DirectIntKey;
pub(crate) use self::table::EMPTY_BUCKET;
pub(crate) use self::table::HashJoinTable;
pub(crate) use self::table::JoinKeys;
pub(crate) use self::table::JoinProbeScratch;
pub(crate) use self::table::NULL_ROW_SENTINEL;
pub(crate) use self::table::PARALLEL_INIT_MIN_ELEMS;
pub(crate) use self::table::ProbeSpec;
pub(crate) use self::table::RF_DEFAULT_SELECTIVITY;
pub(crate) use self::table::RF_MAX_SELECTIVITY;
pub(crate) use self::table::alloc_empty_buckets;
pub(crate) use self::table::alloc_unmatched_flags;
pub(crate) use self::table::direct_memory_budget_for_host;
pub(crate) use self::table::direct_memory_budget_from_pool;
pub(crate) use self::table::hash_bucket_count;
pub(crate) use self::table::hash_u64;
pub(crate) use self::table::membership_budget;
pub(crate) use self::table::rf_memory_budget_for_host;
pub(crate) use self::table::rf_memory_budget_from_pool;

/// Outer joins emit unmatched build rows and right semi joins emit matched build
/// rows after every probe row has been seen, so each tracks a flag per build row.
pub fn emits_build_after_probe(join_type: JoinType) -> bool {
    matches!(
        join_type,
        JoinType::Right | JoinType::Full | JoinType::RightSemi
    )
}

/// The consumer also needs working space to replay its probe. Use the
/// same floor when deciding whether to move replayable exchange frames.
pub(crate) const REPLAY_HEADROOM_DIVISOR: usize = 10;

/// Estimate a regular salted-directory lookup, excluding optional parallel scratch.
/// Direct and bitset lookups can be smaller. This only guides cache eviction.
pub fn estimated_replay_join_bytes(rows: usize, row_width: usize) -> Option<usize> {
    let slots = lookup::salted_bucket_count(rows).ok()?;
    let index = slots.checked_mul(size_of::<u64>())?;
    let entry = row_width.checked_add(size_of::<lookup::EntryU64>())?;
    let table = rows.checked_mul(entry)?.checked_add(index)?;
    table.checked_add(table.div_ceil(REPLAY_HEADROOM_DIVISOR - 1))
}
