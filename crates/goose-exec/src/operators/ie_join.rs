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

//! Inequality and interval-overlap join (`IEJoin` / `PiecewiseMergeJoin`).
//!
//! Replaces `O(N * M)` nested-loop evaluation for non-equi or equi-partitioned range/interval
//! joins (`a.ts BETWEEN b.start AND b.end`, `a.x < b.y AND a.p > b.q`, `a.start <= b.end AND
//! a.end >= b.start`) across `Inner`, `Left`, `LeftSemi`, and `LeftAnti` joins.
//!
//! Both inputs are externally sorted by `(equi_keys ASC NULLS LAST, ineq1 dir1 NULLS LAST)` under
//! the query's `MemoryPool` budget. For two-inequality joins, each right-hand group (or
//! memory-bounded piece when a group exceeds available pool headroom) is indexed in ascending
//! `ineq2` order alongside a 3-level 64-ary hierarchical bitset (`BitTree`). As left rows sweep
//! monotonically forward, newly eligible right rows activate their bit in `O(1)` and matching
//! rows in the active `ineq2` range are visited directly via `trailing_zeros()`, yielding
//! `O((N + M) log(N + M) + K)` time with exact SQL `<` / `<=` / `>` / `>=`, `NULL`, and
//! canonical float (`OrderedF32` / `OrderedF64`) semantics.

mod plan;
mod sweep;

pub use self::plan::IeJoinPlan;
#[cfg(feature = "test-utils")]
pub use self::plan::IePredicate;
pub use self::plan::InequalityOp;
pub(crate) use self::sweep::IeJoinExecSpec;
#[cfg(feature = "test-utils")]
pub use self::sweep::SecondaryIndex;
#[cfg(feature = "test-utils")]
pub use self::sweep::build_r2_index;
pub(crate) use self::sweep::execute_ie_join;
