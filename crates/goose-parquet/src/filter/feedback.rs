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

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use crate::pruning::ADAPTIVE_BAILOUT_PROBES;
use crate::pruning::AtomicProbeBailout;

#[derive(Debug, Default)]
struct FilterSample {
    rows_in: u64,
    rows_out: u64,
    eval_ns: u64,
}

/// Single-source wire-byte savings gate for Parquet sparse page reading (`>= 25%` saved:
/// `saved_bytes * 4 >= full_bytes`, equivalently `sparse_bytes * 4 <= full_bytes * 3`).
#[inline]
pub fn sparse_meets_savings_threshold(full_bytes: u64, sparse_bytes: u64) -> bool {
    let saved = full_bytes.saturating_sub(sparse_bytes);
    full_bytes > 0 && u128::from(saved) * 4 >= u128::from(full_bytes)
}

/// Lock-free adaptive bailout counter for late sparse-page payload deferral.
///
/// Publishes `saved_bytes` before `full_bytes` and `full_bytes` before `probes` with `Release`
/// ordering; readers observe `probes` before `full_bytes` before `saved_bytes` with `Acquire`
/// ordering so a concurrent in-flight probe can never cause a spurious under-count of
/// `saved_bytes` relative to `full_bytes`.
#[derive(Debug, Default)]
struct AtomicSparseBailout {
    probes: AtomicU64,
    full_bytes: AtomicU64,
    saved_bytes: AtomicU64,
}

impl AtomicSparseBailout {
    #[inline]
    fn record(&self, full_bytes: u64, sparse_bytes: u64) {
        if full_bytes == 0 {
            return;
        }
        let saved = full_bytes.saturating_sub(sparse_bytes);
        if saved > 0 {
            self.saved_bytes.fetch_add(saved, Ordering::Release);
        }
        self.full_bytes.fetch_add(full_bytes, Ordering::Release);
        self.probes.fetch_add(1, Ordering::Release);
    }

    #[inline]
    fn is_disabled(&self, min_probes: u64) -> bool {
        if self.probes.load(Ordering::Acquire) < min_probes {
            return false;
        }
        let full = self.full_bytes.load(Ordering::Acquire);
        let saved = self.saved_bytes.load(Ordering::Acquire);
        full > 0 && !sparse_meets_savings_threshold(full, full.saturating_sub(saved))
    }
}

#[derive(Debug, Default)]
pub struct ColumnFilterFeedback {
    sample: parking_lot::Mutex<FilterSample>,
    throttled: AtomicBool,
    calls: AtomicU64,
    dict_bailout: AtomicProbeBailout,
    sparse_bailout: AtomicSparseBailout,
}

/// Scan-scoped adaptive filter feedback shared across all morsels of one Parquet/Iceberg scan.
///
/// Tracks per-column observed selectivity and evaluation time so subsequent morsels can:
/// 1. Dynamically reorder filter stages by empirical cost per eliminated row;
/// 2. Automatically disable unprojected advisory runtime filters whose observed pass-through rate
///    remains high (`>= 88%` over `>= 131,072` tested rows), avoiding redundant column decode.
#[derive(Debug)]
pub struct AdaptiveFilterFeedback {
    cols: Vec<ColumnFilterFeedback>,
}

impl AdaptiveFilterFeedback {
    /// Minimum observed rows before reordering a stage based on empirical throughput.
    pub const REORDER_WARMUP_ROWS: u64 = 65_536;
    /// Minimum observed rows before disabling an ineffective unprojected advisory runtime filter.
    pub const DISABLE_WARMUP_ROWS: u64 = 131_072;
    /// Dictionary-first probes of a filter column on object storage that rejected no morsel
    /// before later morsels stop issuing a separate dictionary read for it. Each probe is a
    /// synchronous GET ahead of the column chunk read.
    pub const DICT_BAILOUT_PROBES: u32 = ADAPTIVE_BAILOUT_PROBES as u32;
    /// Minimum on-demand sparse-page payload probes before bailing out of sparse deferral
    /// when cumulative wire-byte savings stay below 25%.
    pub const SPARSE_BAILOUT_PROBES: u64 = 4;

    pub fn new(num_columns: usize) -> Arc<Self> {
        Arc::new(Self {
            cols: (0..num_columns)
                .map(|_| ColumnFilterFeedback::default())
                .collect(),
        })
    }

    #[inline]
    pub fn should_skip_advisory(&self, col_idx: usize) -> bool {
        self.cols.get(col_idx).is_some_and(|c| {
            c.throttled.load(Ordering::Relaxed)
                && c.calls.fetch_add(1, Ordering::Relaxed) % 16 != 15
        })
    }

    /// Records whether a dictionary-first probe of `col_idx` proved that a morsel has no match.
    #[inline]
    pub fn record_dict_probe(&self, col_idx: usize, pruned: bool) {
        if let Some(c) = self.cols.get(col_idx) {
            c.dict_bailout.record(pruned);
        }
    }

    /// Whether dictionary-first probes of `col_idx` have stopped rejecting morsels, so its
    /// dictionary is read together with the rest of the column chunk.
    #[inline]
    pub fn should_skip_dict_first(&self, col_idx: usize) -> bool {
        self.cols.get(col_idx).is_some_and(|c| {
            c.dict_bailout
                .is_disabled(Self::DICT_BAILOUT_PROBES as usize)
        })
    }

    /// Records the baseline compressed column bytes (`full_bytes`) and planned sparse-page
    /// wire bytes (`sparse_bytes`) observed during an on-demand sparse payload probe of
    /// `col_idx`.
    #[inline]
    pub fn record_sparse_probe(&self, col_idx: usize, full_bytes: u64, sparse_bytes: u64) {
        if let Some(c) = self.cols.get(col_idx) {
            c.sparse_bailout.record(full_bytes, sparse_bytes);
        }
    }

    /// Whether on-demand sparse-page payload deferral for `col_idx` has failed to achieve
    /// `>= 25%` cumulative wire-byte savings across at least `SPARSE_BAILOUT_PROBES` probes,
    /// so subsequent morsels should skip per-RG `OffsetIndex` reads and promote `col_idx`
    /// into `MorselPrefetchHub`.
    #[inline]
    pub fn should_skip_sparse_defer(&self, col_idx: usize) -> bool {
        self.cols
            .get(col_idx)
            .is_some_and(|c| c.sparse_bailout.is_disabled(Self::SPARSE_BAILOUT_PROBES))
    }

    /// Observed pass rate (`rows_out / rows_in`) once warmup rows have been sampled for `col_idx`.
    #[inline]
    pub fn observed_pass_rate(&self, col_idx: usize) -> Option<f64> {
        let c = self.cols.get(col_idx)?;
        let sample = c.sample.lock();
        if sample.rows_in < Self::REORDER_WARMUP_ROWS {
            return None;
        }
        Some((sample.rows_out as f64 / sample.rows_in as f64).clamp(0.0, 1.0))
    }

    #[inline]
    pub fn record(
        &self,
        col_idx: usize,
        rows_in: u64,
        rows_out: u64,
        eval_ns: u64,
        can_disable_advisory: bool,
    ) {
        let Some(c) = self.cols.get(col_idx) else {
            return;
        };
        if rows_in == 0 {
            return;
        }
        let mut sample = c.sample.lock();
        if sample.rows_in >= Self::DISABLE_WARMUP_ROWS {
            sample.rows_in /= 2;
            sample.rows_out /= 2;
            sample.eval_ns /= 2;
        }
        sample.rows_in = sample.rows_in.saturating_add(rows_in);
        sample.rows_out = sample.rows_out.saturating_add(rows_out);
        sample.eval_ns = sample.eval_ns.saturating_add(eval_ns.max(1));
        if can_disable_advisory {
            let throttled = if c.throttled.load(Ordering::Relaxed) {
                rows_out.saturating_mul(100) >= rows_in.saturating_mul(88)
            } else {
                sample.rows_in >= Self::DISABLE_WARMUP_ROWS
                    && sample.rows_out.saturating_mul(100) >= sample.rows_in.saturating_mul(88)
            };
            if c.throttled.swap(throttled, Ordering::Relaxed) != throttled {
                c.calls.store(0, Ordering::Relaxed);
                if !throttled {
                    sample.rows_in = rows_in;
                    sample.rows_out = rows_out;
                    sample.eval_ns = eval_ns.max(1);
                }
            }
        }
    }

    /// Returns empirical nanoseconds spent per eliminated row once warmed up, or `None` while
    /// warming up. Lower scores run earlier.
    #[inline]
    pub fn cost_per_eliminated_ns(&self, col_idx: usize) -> Option<u64> {
        let c = self.cols.get(col_idx)?;
        let sample = c.sample.lock();
        let rows_in = sample.rows_in;
        if rows_in < Self::REORDER_WARMUP_ROWS {
            return None;
        }
        let rows_out = sample.rows_out.min(rows_in);
        let eval_ns = sample.eval_ns.max(1);
        let eliminated = rows_in.saturating_sub(rows_out);
        // Scale by 1024 to preserve sub-nanosecond resolution in integer comparison.
        Some(
            eval_ns
                .saturating_mul(1024)
                .checked_div(eliminated)
                .unwrap_or(u64::MAX / 2),
        )
    }
}
