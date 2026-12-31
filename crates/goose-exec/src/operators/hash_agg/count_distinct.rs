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

//! Memory-bounded open-addressed distinct-set accumulators for `COUNT/SUM/AVG(DISTINCT)`.

mod counts;
mod sets;
mod sums;

pub use self::counts::DistinctCounts;
#[cfg(feature = "test-utils")]
pub use self::sets::FlatSet;
pub use self::sets::FlatSetBytes;
pub use self::sets::FlatSetU32;
pub use self::sets::FlatSetU64;
pub use self::sets::FlatSetU128;
#[cfg(feature = "test-utils")]
pub use self::sets::FlatSlot;
#[cfg(feature = "test-utils")]
pub use self::sets::SlotU32;
#[cfg(feature = "test-utils")]
pub use self::sets::SlotU64;
#[cfg(feature = "test-utils")]
pub use self::sets::SlotU128;
pub use self::sums::DistinctSums;
use crate::operators::hash_agg::table::MergeBuffers;

/// During admission a missing group has no target yet. Every pair in
/// such a group is new. Commit receives the complete group map.
pub(crate) enum DistinctMerge<'a> {
    Admit {
        hits: &'a [u32],
        buffers: &'a mut MergeBuffers,
    },
    Apply(&'a [u32]),
}
