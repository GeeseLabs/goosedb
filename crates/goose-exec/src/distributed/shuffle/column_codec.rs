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

//! Single-pass O(N) zero-trial column encoding selection and per-driver sticky state machine
//! for distributed shuffle frames (`FastPath::ShuffleColumnEncoding`).

use goose_vector::Bitmap;
use goose_vector::ColEncodeReport;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;
use goose_vector::WireColumnEncoding;

use crate::FastPath;
use crate::FastPathSwitches;

/// Minimum raw value bytes required before probing or updating sticky column state so tiny
/// scatter slices do not poison encoding decisions for the rest of an exchange.
const MIN_STICKY_PROBE_BYTES: usize = 32;
/// Maximum rows eligible for PFOR patching (`u16` exception row indices).
const MAX_PFOR_PATCHED_ROWS: usize = 1 << 16;
/// Minimum rows where PFOR outlier patching pays off over plain FOR.
const MIN_PFOR_ROWS: usize = 64;
/// Consecutive low-savings (`< 6.25%`) batches before a locked column reverts to `FLAT`.
const MAX_LOW_SAVINGS_STREAK: u8 = 2;

#[inline]
const fn bit_width_u64(v: u64) -> u8 {
    (64 - v.leading_zeros()) as u8
}

#[inline]
const fn zigzag_encode(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

struct SignedColStats {
    num_rows: usize,
    non_null: usize,
    min_v: i64,
    max_v: i64,
    adjacent_delta_or: u64,
    run_changes: usize,
}

/// Evaluates exact PFOR body size from a `min_v`-referenced unsigned delta bit-width histogram
/// (`hist[w]` = count of rows with `bit_width_u64((v as u64).wrapping_sub(min_v as u64)) == w`),
/// matching `goose-format`'s `encode_pfor_body` baseline and exception cap (`n / 16`).
fn estimate_pfor_bytes(hist: &[u32; 65], n: usize) -> usize {
    let bw_max = hist.iter().rposition(|&c| c > 0).unwrap_or(0);
    let max_exc = if n <= MAX_PFOR_PATCHED_ROWS {
        n / 16
    } else {
        0
    };
    let size = |bw: usize, exc: usize| {
        let lanes = n.saturating_mul(bw).div_ceil(8);
        let exc_bytes = if exc == 0 {
            0
        } else {
            1usize
                .saturating_add(exc.saturating_mul(2))
                .saturating_add(exc.saturating_mul(bw_max.saturating_sub(bw)).div_ceil(8))
        };
        11usize.saturating_add(lanes).saturating_add(exc_bytes)
    };
    let mut best = size(bw_max, 0);
    let mut exc = 0usize;
    for bw in (0..bw_max).rev() {
        exc = exc.saturating_add(hist[bw + 1] as usize);
        if exc > max_exc {
            break;
        }
        best = best.min(size(bw, exc));
    }
    best
}

fn choose_from_signed_stats(
    stats: &SignedColStats,
    elem_bytes: usize,
    build_pfor_hist: impl FnOnce(i64) -> [u32; 65],
) -> Option<WireColumnEncoding> {
    let n = stats.num_rows;
    let raw_bytes = n.checked_mul(elem_bytes)?;
    if raw_bytes < MIN_STICKY_PROBE_BYTES {
        return None;
    }
    if stats.non_null == 0 {
        // All-null column compresses to a 9-byte FOR header with 0 packed bytes.
        return (9 * 8 <= raw_bytes * 7).then_some(WireColumnEncoding::ForBitPack);
    }

    let full_range = (stats.max_v as u64).wrapping_sub(stats.min_v as u64);
    let full_bw = usize::from(bit_width_u64(full_range));
    let for_est = 9usize.saturating_add(n.saturating_mul(full_bw).div_ceil(8));

    let delta_bw = usize::from(bit_width_u64(stats.adjacent_delta_or));
    let delta_est = 9usize.saturating_add(n.saturating_sub(1).saturating_mul(delta_bw).div_ceil(8));

    let runs = stats.run_changes.saturating_add(1);
    let rle_est = if runs.saturating_mul(4) <= n {
        // 4B nruns + 4B vlen + 9B FOR header + packed run values + ~2B varint/run.
        17usize
            .saturating_add(runs.saturating_mul(full_bw).div_ceil(8))
            .saturating_add(runs.saturating_mul(2))
    } else {
        usize::MAX
    };

    // Only build the L1-resident `min_v`-referenced PFOR bit-width histogram when RLE does not
    // already dominate and the column has enough rows and bit-width spread for patching to pay off.
    let pfor_est = if runs.saturating_mul(4) > n
        && (MIN_PFOR_ROWS..=MAX_PFOR_PATCHED_ROWS).contains(&n)
        && full_bw > 2
    {
        let hist = build_pfor_hist(stats.min_v);
        estimate_pfor_bytes(&hist, n)
    } else {
        usize::MAX
    };

    // Pick the smallest estimated candidate; prefer simpler decoders on ties and require PFOR
    // to beat plain FOR by at least 6.25% before paying exception-patching overhead.
    let mut best_enc = WireColumnEncoding::ForBitPack;
    let mut best_est = for_est;

    if rle_est < best_est {
        best_enc = WireColumnEncoding::Rle;
        best_est = rle_est;
    }
    if delta_est < best_est {
        best_enc = WireColumnEncoding::DeltaBitPack;
        best_est = delta_est;
    }
    if pfor_est < best_est && pfor_est.saturating_mul(16) <= for_est.saturating_mul(15) {
        best_enc = WireColumnEncoding::PforFastLanes1024;
        best_est = pfor_est;
    }

    // Require at least 12.5% expected savings (`best_est <= 7/8 * raw_bytes`).
    (best_est.saturating_mul(8) <= raw_bytes.saturating_mul(7)).then_some(best_enc)
}

fn scan_signed_slice<T: Copy>(
    vals: &[T],
    nulls: Option<&Bitmap>,
    elem_bytes: usize,
    to_i64: impl Fn(T) -> i64 + Copy,
) -> Option<WireColumnEncoding> {
    let n = vals.len();
    if n.checked_mul(elem_bytes)? < MIN_STICKY_PROBE_BYTES {
        return None;
    }

    let mut min_v = i64::MAX;
    let mut max_v = i64::MIN;
    let mut adjacent_delta_or = 0u64;
    let mut run_changes = 0usize;
    let mut non_null = 0usize;
    let mut prev = 0i64;
    let mut has_prev = false;

    for (i, &raw) in vals.iter().enumerate() {
        if nulls.is_some_and(|b| !b.is_set(i)) {
            continue;
        }
        let v = to_i64(raw);
        non_null += 1;
        min_v = min_v.min(v);
        max_v = max_v.max(v);
        if has_prev {
            if v != prev {
                run_changes += 1;
                adjacent_delta_or |= zigzag_encode(v.wrapping_sub(prev));
            }
        } else {
            has_prev = true;
        }
        prev = v;
    }

    choose_from_signed_stats(
        &SignedColStats {
            num_rows: n,
            non_null,
            min_v,
            max_v,
            adjacent_delta_or,
            run_changes,
        },
        elem_bytes,
        |base| {
            let mut hist = [0u32; 65];
            for (i, &raw) in vals.iter().enumerate() {
                let d = if nulls.is_none_or(|b| b.is_set(i)) {
                    (to_i64(raw) as u64).wrapping_sub(base as u64)
                } else {
                    0
                };
                hist[usize::from(bit_width_u64(d))] += 1;
            }
            hist
        },
    )
}

fn scan_decimal128(vals: &[i128], nulls: Option<&Bitmap>) -> Option<WireColumnEncoding> {
    let n = vals.len();
    if n.checked_mul(16)? < MIN_STICKY_PROBE_BYTES {
        return None;
    }

    let mut min_v = i64::MAX;
    let mut max_v = i64::MIN;
    let mut adjacent_delta_or = 0u64;
    let mut run_changes = 0usize;
    let mut non_null = 0usize;
    let mut prev = 0i64;
    let mut has_prev = false;

    for (i, &raw) in vals.iter().enumerate() {
        if nulls.is_some_and(|b| !b.is_set(i)) {
            continue;
        }
        // Fail fast if any valid Decimal128 value cannot be losslessly narrowed to i64.
        let v = i64::try_from(raw).ok()?;
        non_null += 1;
        min_v = min_v.min(v);
        max_v = max_v.max(v);
        if has_prev {
            if v != prev {
                run_changes += 1;
                adjacent_delta_or |= zigzag_encode(v.wrapping_sub(prev));
            }
        } else {
            has_prev = true;
        }
        prev = v;
    }

    choose_from_signed_stats(
        &SignedColStats {
            num_rows: n,
            non_null,
            min_v,
            max_v,
            adjacent_delta_or,
            run_changes,
        },
        16,
        |base| {
            let mut hist = [0u32; 65];
            for (i, &raw) in vals.iter().enumerate() {
                let d = if nulls.is_none_or(|b| b.is_set(i)) {
                    ((raw as i64) as u64).wrapping_sub(base as u64)
                } else {
                    0
                };
                hist[usize::from(bit_width_u64(d))] += 1;
            }
            hist
        },
    )
}

fn scan_u64(vals: &[u64], nulls: Option<&Bitmap>) -> Option<WireColumnEncoding> {
    let n = vals.len();
    let raw_bytes = n.checked_mul(8)?;
    if raw_bytes < MIN_STICKY_PROBE_BYTES {
        return None;
    }
    let mut min_v = u64::MAX;
    let mut max_v = 0u64;
    let mut any = false;
    for (i, &v) in vals.iter().enumerate() {
        if nulls.is_none_or(|b| b.is_set(i)) {
            min_v = min_v.min(v);
            max_v = max_v.max(v);
            any = true;
        }
    }
    let bw = if any {
        usize::from(bit_width_u64(max_v - min_v))
    } else {
        0
    };
    let est = 9usize.saturating_add(n.saturating_mul(bw).div_ceil(8));
    (est.saturating_mul(8) <= raw_bytes.saturating_mul(7)).then_some(WireColumnEncoding::ForBitPack)
}

/// Single-pass O(N) zero-trial encoding selector over a [`FlatVector`].
pub fn select_wire_column_encoding(flat: &FlatVector) -> Option<WireColumnEncoding> {
    match flat {
        FlatVector::Int8 { values, nulls } => {
            scan_signed_slice(values.as_slice(), nulls.as_ref(), 1, i64::from)
        }
        FlatVector::Int16 { values, nulls } => {
            scan_signed_slice(values.as_slice(), nulls.as_ref(), 2, i64::from)
        }
        FlatVector::Int32 { values, nulls } | FlatVector::Date32 { values, nulls } => {
            scan_signed_slice(values.as_slice(), nulls.as_ref(), 4, i64::from)
        }
        FlatVector::Int64 { values, nulls } | FlatVector::TimestampMicros { values, nulls } => {
            scan_signed_slice(values.as_slice(), nulls.as_ref(), 8, |v| v)
        }
        FlatVector::UInt8 { values, nulls } => {
            scan_signed_slice(values.as_slice(), nulls.as_ref(), 1, i64::from)
        }
        FlatVector::UInt16 { values, nulls } => {
            scan_signed_slice(values.as_slice(), nulls.as_ref(), 2, i64::from)
        }
        FlatVector::UInt32 { values, nulls } => {
            scan_signed_slice(values.as_slice(), nulls.as_ref(), 4, i64::from)
        }
        FlatVector::UInt64 { values, nulls } => scan_u64(values.as_slice(), nulls.as_ref()),
        FlatVector::Decimal128 { values, nulls, .. } => {
            scan_decimal128(values.as_slice(), nulls.as_ref())
        }
        _ => None,
    }
}

fn flat_numeric_bytes(flat: &FlatVector) -> Option<usize> {
    let width = match flat {
        FlatVector::Int8 { .. } | FlatVector::UInt8 { .. } => 1,
        FlatVector::Int16 { .. } | FlatVector::UInt16 { .. } => 2,
        FlatVector::Int32 { .. } | FlatVector::UInt32 { .. } | FlatVector::Date32 { .. } => 4,
        FlatVector::Int64 { .. }
        | FlatVector::UInt64 { .. }
        | FlatVector::TimestampMicros { .. } => 8,
        FlatVector::Decimal128 { .. } => 16,
        _ => return None,
    };
    flat.len().checked_mul(width)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StickyColState {
    Probing,
    Locked {
        encoding: WireColumnEncoding,
        low_savings_streak: u8,
    },
    Flat,
}

/// Per-driver sticky column encoding selector for one shuffle exchange.
///
/// Probes each eligible numeric column once via a single O(N) stats scan (no trial encoding),
/// locks in only when actual encoded savings reach `>= 12.5%`, and reverts to `FLAT` after
/// 2 consecutive chunks with savings `< 6.25%`.
#[derive(Debug, Default)]
pub(super) struct StickyColumnSelector {
    states: Vec<StickyColState>,
}

impl StickyColumnSelector {
    pub(super) fn prepare_hints(
        &mut self,
        batch: &RowVector,
        hints: &mut Vec<Option<WireColumnEncoding>>,
    ) {
        let ncols = batch.columns.len();
        hints.clear();
        hints.reserve(ncols);
        if self.states.len() != ncols {
            self.states.clear();
            self.states.resize(ncols, StickyColState::Probing);
        }
        if batch.selection.is_some() || batch.num_rows == 0 {
            hints.resize(ncols, None);
            return;
        }
        for (state, col) in self.states.iter_mut().zip(&batch.columns) {
            let hint = match *state {
                StickyColState::Flat => None,
                StickyColState::Locked { encoding, .. } => Some(encoding),
                StickyColState::Probing => match col {
                    Vector::Flat(flat) => {
                        if let Some(raw_bytes) = flat_numeric_bytes(flat) {
                            if raw_bytes >= MIN_STICKY_PROBE_BYTES {
                                let picked = select_wire_column_encoding(flat);
                                if picked.is_none() {
                                    *state = StickyColState::Flat;
                                }
                                picked
                            } else {
                                None
                            }
                        } else {
                            *state = StickyColState::Flat;
                            None
                        }
                    }
                    _ => None,
                },
            };
            hints.push(hint);
        }
    }

    pub(super) fn observe_reports(
        &mut self,
        reports: &[ColEncodeReport],
        fast_paths: Option<&FastPathSwitches>,
    ) {
        let mut used_any = false;
        for (state, report) in self.states.iter_mut().zip(reports) {
            if report.raw_bytes < MIN_STICKY_PROBE_BYTES {
                continue;
            }
            match state {
                StickyColState::Probing => {
                    if let Some(enc) = report.used_encoding
                        && report.encoded_bytes.saturating_mul(8)
                            <= report.raw_bytes.saturating_mul(7)
                    {
                        *state = StickyColState::Locked {
                            encoding: enc,
                            low_savings_streak: 0,
                        };
                        used_any = true;
                    } else {
                        *state = StickyColState::Flat;
                    }
                }
                StickyColState::Locked {
                    low_savings_streak, ..
                } => {
                    if report.used_encoding.is_some()
                        && report.encoded_bytes.saturating_mul(16)
                            <= report.raw_bytes.saturating_mul(15)
                    {
                        *low_savings_streak = 0;
                        used_any = true;
                    } else {
                        *low_savings_streak = low_savings_streak.saturating_add(1);
                        if *low_savings_streak >= MAX_LOW_SAVINGS_STREAK {
                            *state = StickyColState::Flat;
                        }
                    }
                }
                StickyColState::Flat => {}
            }
        }
        if used_any && let Some(fp) = fast_paths {
            fp.record(FastPath::ShuffleColumnEncoding);
        }
    }
}
