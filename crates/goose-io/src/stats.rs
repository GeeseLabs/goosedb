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

pub use goose_function::stats::ColumnStats;
pub use goose_function::stats::can_prune_with_filters;
pub(crate) use goose_function::stats::can_prune_with_stats;
pub(crate) use goose_function::stats::integer_domain_span;
pub(crate) use goose_function::stats::planning_stats;

/// Accumulates [`goose_vector::TableSource::estimated_key_spread`] over storage units.
#[derive(Default)]
pub(crate) struct KeySpread {
    domain: Option<(i128, i128)>,
    rows: f64,
    weighted_span: f64,
}

impl KeySpread {
    /// Returns `None` when a unit with non-null keys has no integer bounds.
    pub(crate) fn add(&mut self, rows: u64, stats: &ColumnStats) -> Option<()> {
        if rows == 0 || stats.null_count == Some(rows) {
            return Some(());
        }
        let (lo, hi) = (
            stats.min.as_ref()?.as_integer()?,
            stats.max.as_ref()?.as_integer()?,
        );
        let (min, max) = self.domain.unwrap_or((lo, hi));
        self.domain = Some((min.min(lo), max.max(hi)));
        self.rows += rows as f64;
        self.weighted_span += rows as f64 * integer_domain_span(lo, hi)? as f64;
        Some(())
    }

    pub(crate) fn finish(self) -> Option<f64> {
        let (min, max) = self.domain?;
        Some(self.weighted_span / self.rows / integer_domain_span(min, max)? as f64)
    }
}

/// Deterministic 128-bit FNV-1a fingerprint used to derive zero-I/O table statistics versions
/// from resident metadata.
pub(crate) struct StatsFingerprint {
    lo: u64,
    hi: u64,
}

impl StatsFingerprint {
    pub(crate) fn new(tag: &str) -> Self {
        let mut fp = Self {
            lo: 0xcbf2_9ce4_8422_2325,
            hi: 0xaf63_dc4c_8601_ec8c,
        };
        fp.str(tag);
        fp
    }

    pub(crate) fn bytes(&mut self, bytes: &[u8]) {
        self.u64(bytes.len() as u64);
        for &b in bytes {
            self.lo = (self.lo ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3);
            self.hi = (self.hi ^ u64::from(b.wrapping_add(0x9e))).wrapping_mul(0x0100_0000_01b3);
        }
    }

    pub(crate) fn str(&mut self, s: &str) {
        self.bytes(s.as_bytes());
    }

    pub(crate) fn u64(&mut self, n: u64) {
        for b in n.to_le_bytes() {
            self.lo = (self.lo ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3);
            self.hi = (self.hi ^ u64::from(b.wrapping_add(0x37))).wrapping_mul(0x0100_0000_01b3);
        }
    }

    pub(crate) fn opt_u64(&mut self, n: Option<u64>) {
        match n {
            Some(v) => {
                self.u64(1);
                self.u64(v);
            }
            None => self.u64(0),
        }
    }

    pub(crate) fn opt_i64(&mut self, n: Option<i64>) {
        match n {
            Some(v) => {
                self.u64(1);
                self.u64(v as u64);
            }
            None => self.u64(0),
        }
    }

    pub(crate) fn finish(self, prefix: &str) -> String {
        format!("{prefix}:{:016x}{:016x}", self.lo, self.hi)
    }
}
