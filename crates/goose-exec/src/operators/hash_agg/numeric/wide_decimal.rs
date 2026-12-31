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

//! 192-bit signed decimal accumulator arithmetic and small-decimal staging helpers.

use goose_vector::Bitmap;

use crate::error::ExecError;

/// The sum of at most u64::MAX signed i128 coefficients fits in 192 bits.
#[derive(Clone, Copy, Debug, Default)]
pub struct WideDecimal {
    low: u128,
    high: i64,
}

impl WideDecimal {
    pub(crate) const RADIX: u128 = 10_000_000_000_000_000_000;

    #[inline(always)]
    pub(crate) const fn from_raw(low: u128, high: i64) -> Self {
        Self { low, high }
    }

    pub(crate) const fn raw_parts(self) -> (u128, i64) {
        (self.low, self.high)
    }

    #[inline]
    pub fn add(&mut self, value: i128) {
        self.merge(Self {
            low: value as u128,
            high: (value >> 127) as i64,
        });
    }

    #[inline]
    pub fn sub(&mut self, value: i128) {
        let (low, borrow) = self.low.overflowing_sub(value as u128);
        self.low = low;
        self.high = self
            .high
            .wrapping_sub((value >> 127) as i64)
            .wrapping_sub(i64::from(borrow));
    }

    #[inline]
    pub fn merge(&mut self, other: Self) {
        let (low, carry) = self.low.overflowing_add(other.low);
        self.low = low;
        self.high = self
            .high
            .wrapping_add(other.high)
            .wrapping_add(i64::from(carry));
    }

    fn negated(self) -> Self {
        let low = self.low.wrapping_neg();
        Self {
            low,
            high: (!self.high).wrapping_add(i64::from(low == 0)),
        }
    }

    pub fn narrow(self) -> Option<i128> {
        let v = self.low as i128;
        (self.high == (v >> 127) as i64).then_some(v)
    }

    pub fn sum(self) -> exn::Result<i128, ExecError> {
        self.narrow()
            .filter(|v| v.unsigned_abs() < 10u128.pow(38))
            .ok_or_else(|| exn::Exn::new(ExecError::overflow("Decimal SUM overflow")))
    }

    #[cfg(feature = "test-utils")]
    pub fn coefficient(self) -> f64 {
        if let Some(v) = self.narrow() {
            return v as f64;
        }
        let negative = self.high < 0;
        let mag = if negative { self.negated() } else { self };
        let value = (mag.high as u64 as f64) * 2f64.powi(128) + mag.low as f64;
        if negative { -value } else { value }
    }

    // Preserve the existing two DECIMAL(38) columns on the wire. Common small
    // coefficients bypass long division in both directions.
    pub fn parts(self) -> (i128, i128) {
        if let Some(v) = self.narrow() {
            if v.unsigned_abs() < Self::RADIX {
                return (v, 0);
            }
            return (v % Self::RADIX as i128, v / Self::RADIX as i128);
        }
        let negative = self.high < 0;
        let mag = if negative { self.negated() } else { self };
        let mut rem = mag.high as u64 as u128;
        let mut quotient = 0u128;
        for limb in [(mag.low >> 64) as u64, mag.low as u64] {
            let word = (rem << 64) | u128::from(limb);
            quotient = (quotient << 64) | (word / Self::RADIX);
            rem = word % Self::RADIX;
        }
        let sign = if negative { -1 } else { 1 };
        (rem as i128 * sign, quotient as i128 * sign)
    }

    pub fn from_parts(low: i128, high: i128) -> Self {
        let mut sum = Self::default();
        if high != 0 {
            let mag = high.unsigned_abs();
            let bottom = u128::from(mag as u64) * Self::RADIX;
            let top = (mag >> 64) * Self::RADIX + (bottom >> 64);
            sum = Self {
                low: (top << 64) | u128::from(bottom as u64),
                high: (top >> 64) as i64,
            };
            if high < 0 {
                sum = sum.negated();
            }
        }
        sum.add(low);
        sum
    }
}

// Independent partials let a driver work on repeated group IDs without waiting
// for the carry chain of the preceding row. All partials use the full width.
pub(crate) const SMALL_DECIMAL_GROUPS: usize = 16;
pub(crate) type DecimalGroupCounts = [u64; SMALL_DECIMAL_GROUPS];

pub(crate) fn update_small_decimal_groups<T: Copy + Default, V: Copy>(
    totals: &mut [WideDecimal],
    counts: &mut [u64],
    values: &[V],
    rows: impl Iterator<Item = (usize, usize)>,
    add: impl Fn(&mut T, V),
    merge: impl Fn(&mut WideDecimal, T),
) {
    const LANES: usize = 4;
    let mut sums = [T::default(); SMALL_DECIMAL_GROUPS * LANES];
    let mut seen = [0_u64; SMALL_DECIMAL_GROUPS * LANES];
    for (position, (group, row)) in rows.enumerate() {
        let slot = group * LANES + position % LANES;
        add(&mut sums[slot], values[row]);
        seen[slot] += 1;
    }
    for (group, (sum, count)) in totals.iter_mut().zip(counts).enumerate() {
        for lane in 0..LANES {
            let slot = group * LANES + lane;
            merge(sum, sums[slot]);
            *count += seen[slot];
        }
    }
}

pub const SUM_VALID: u8 = 1;
pub const SUM_OVERFLOW: u8 = 2;

pub(crate) fn add_sum(sum: &mut i128, flags: &mut u8, value: i128) {
    let (next, wrapped) = sum.overflowing_add(value);
    *sum = next;
    *flags |= SUM_VALID | if wrapped { SUM_OVERFLOW } else { 0 };
}

/// Upper bound on the magnitude of every 64-bit coefficient.
pub(crate) fn narrow_magnitude_bound(values: &[i64]) -> u128 {
    u128::from(values.iter().fold(0u64, |max, v| max.max(v.unsigned_abs())))
}

/// Visit every non-NULL selected row of `gids` in order, adding its coefficient
/// to a staged per-group sum. Returns whether any prefix of a group wrapped.
pub(crate) fn stage_decimal_pair(
    next: &mut [i128; SMALL_DECIMAL_GROUPS],
    seen: &mut [u64; SMALL_DECIMAL_GROUPS],
    gids: &[u32],
    rows: &[usize],
    nulls: Option<&Bitmap>,
    value: impl Fn(usize) -> i128,
) -> bool {
    let mut wrapped = false;
    for (i, &group) in gids.iter().enumerate() {
        let row = if rows.is_empty() { i } else { rows[i] };
        if nulls.is_some_and(|mask| !mask.is_set(row)) {
            continue;
        }
        let g = group as usize;
        let (total, overflow) = next[g].overflowing_add(value(row));
        next[g] = total;
        wrapped |= overflow;
        seen[g] += 1;
    }
    wrapped
}

pub(crate) fn add_extreme(dst: &mut i128, valid: &mut u8, min: bool, value: i128) {
    if *valid == 0 || (min && value < *dst) || (!min && value > *dst) {
        *dst = value;
        *valid = 1;
    }
}
