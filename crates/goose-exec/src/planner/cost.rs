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

//! Cumulative cost and the ordering used for candidate selection and pruning.

use std::fmt;

/// Unified weighted scalar accumulative physical cost.
///
/// Retains the three component dimensions (`exchange_bytes`, `work_bytes`, `state_bytes`)
/// for diagnostics and additive accumulation, while ordering plans by a single bandwidth-
/// weighted scalar total ([`Self::weighted_total`]) so disk-spill penalties and large
/// compute deltas properly trade off against network traffic. Exact scalar ties break
/// deterministically by `(exchange_bytes, work_bytes, state_bytes)` to stay consistent
/// with `Eq`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct PhysicalCost {
    /// Cross-worker network Shuffle / Broadcast bytes.
    pub exchange_bytes: u64,
    /// Operator processing bytes (hash build/probe, sort, agg, scan, spill-penalized work).
    pub work_bytes: u64,
    /// Peak memory state footprint (hash table / sort buffer).
    pub state_bytes: u64,
}

impl PhysicalCost {
    pub const ZERO: Self = Self {
        exchange_bytes: 0,
        work_bytes: 0,
        state_bytes: 0,
    };

    pub const MAX: Self = Self {
        exchange_bytes: u64::MAX,
        work_bytes: u64::MAX,
        state_bytes: u64::MAX,
    };

    pub const fn new(exchange_bytes: u64, work_bytes: u64, state_bytes: u64) -> Self {
        Self {
            exchange_bytes,
            work_bytes,
            state_bytes,
        }
    }

    pub const fn movement(exchange_bytes: u64, work_bytes: u64) -> Self {
        Self {
            exchange_bytes,
            work_bytes,
            state_bytes: 0,
        }
    }

    pub const fn exchange(bytes: u64) -> Self {
        Self::movement(bytes, 0)
    }

    pub const fn broadcast(exchange_cost: u64, build_bytes: u64, workers: usize) -> Self {
        let eff_workers = if workers == 0 { 1 } else { workers };
        let cluster_build = build_bytes.saturating_mul(eff_workers as u64);
        Self {
            exchange_bytes: exchange_cost,
            work_bytes: cluster_build,
            state_bytes: cluster_build,
        }
    }

    pub const fn repartition(exchange_cost: u64, build_bytes: u64) -> Self {
        Self {
            exchange_bytes: exchange_cost,
            work_bytes: build_bytes,
            state_bytes: build_bytes,
        }
    }

    pub const fn state(state_bytes: u64) -> Self {
        Self {
            exchange_bytes: 0,
            work_bytes: 0,
            state_bytes,
        }
    }

    /// Lexicographic comparison key (`exchange_bytes`, `work_bytes`, `state_bytes`)
    /// used by local single-operator strategy selectors.
    #[inline]
    pub const fn lex_key(self) -> (u64, u64, u64) {
        (self.exchange_bytes, self.work_bytes, self.state_bytes)
    }

    /// Bandwidth-weighted scalar total cost in baseline scan-work byte units.
    #[inline]
    pub const fn weighted_total(self) -> u128 {
        (self.exchange_bytes as u128)
            .saturating_mul(super::cost_profile::PHYSICAL_EXCHANGE_WEIGHT)
            .saturating_add(
                (self.work_bytes as u128).saturating_mul(super::cost_profile::PHYSICAL_WORK_WEIGHT),
            )
            .saturating_add(
                (self.state_bytes as u128)
                    .saturating_mul(super::cost_profile::PHYSICAL_STATE_WEIGHT),
            )
    }

    /// Accumulate child or enforcer cost without overflow.
    pub const fn saturating_add(self, other: Self) -> Self {
        Self {
            exchange_bytes: self.exchange_bytes.saturating_add(other.exchange_bytes),
            work_bytes: self.work_bytes.saturating_add(other.work_bytes),
            state_bytes: self.state_bytes.saturating_add(other.state_bytes),
        }
    }

    /// Returns `true` when `self` meets or exceeds a finite `upper_bound`.
    /// `PhysicalCost::MAX` is the unbounded sentinel and never prunes a candidate,
    /// even when an operator's estimated cost saturates `u64::MAX`.
    pub fn exceeds(self, upper_bound: Self) -> bool {
        upper_bound != Self::MAX && self >= upper_bound
    }

    /// Remaining scalar budget for child subtrees given `self` already spent against `upper_bound`.
    /// Returns `None` when `self` has already reached or exceeded `upper_bound`.
    pub fn remaining_budget(self, upper_bound: Self) -> Option<Self> {
        if upper_bound == Self::MAX {
            return Some(Self::MAX);
        }
        if self >= upper_bound {
            return None;
        }
        let rem_scalar = upper_bound
            .weighted_total()
            .saturating_sub(self.weighted_total());
        // Construct the minimal tie-break cost with `weighted_total == rem_scalar + 1` so
        // every child with `child.weighted_total() <= rem_scalar` stays strictly below the
        // budget (no false prunes) while any child exceeding `rem_scalar` is pruned early.
        let ceiling = rem_scalar.saturating_add(1);
        if ceiling >= Self::MAX.weighted_total() {
            return Some(Self::MAX);
        }
        let state_bytes = ceiling.min(u64::MAX as u128) as u64;
        let rem_after_state = ceiling - state_bytes as u128;
        let work_bytes = rem_after_state.min(u64::MAX as u128) as u64;
        let rem_after_work = rem_after_state - work_bytes as u128;
        let exchange_bytes = rem_after_work
            .div_ceil(super::cost_profile::PHYSICAL_EXCHANGE_WEIGHT)
            .min(u64::MAX as u128) as u64;
        Some(Self {
            exchange_bytes,
            work_bytes,
            state_bytes,
        })
    }
}

impl PartialOrd for PhysicalCost {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for PhysicalCost {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.weighted_total()
            .cmp(&other.weighted_total())
            .then_with(|| self.exchange_bytes.cmp(&other.exchange_bytes))
            .then_with(|| self.work_bytes.cmp(&other.work_bytes))
            .then_with(|| self.state_bytes.cmp(&other.state_bytes))
    }
}

/// Format byte sizes cleanly for trace & EXPLAIN readability (`B` / `KiB` / `MiB` / `GiB`).
pub fn format_bytes_human(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if bytes < 1024 {
        format!("{bytes} B")
    } else if b < MIB {
        format!("{:.1} KiB", b / KIB)
    } else if b < GIB {
        format!("{:.1} MiB", b / MIB)
    } else {
        format!("{:.2} GiB", b / GIB)
    }
}

impl fmt::Display for PhysicalCost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "cost(net={}, work={}, state={})",
            format_bytes_human(self.exchange_bytes),
            format_bytes_human(self.work_bytes),
            format_bytes_human(self.state_bytes)
        )
    }
}
