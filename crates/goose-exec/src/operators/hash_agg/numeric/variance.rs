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

//! Online Welford/Chan variance and origin-centered integer variance helpers.

pub fn add_variance(n: &mut u64, mean: &mut f64, m2: &mut f64, value: f64) {
    let next = *n + 1;
    *n = next;
    if next == 1 && value.is_finite() {
        *mean = value + 0.0;
        return;
    }
    let non_finite_input = !value.is_finite() || !(*mean).is_finite();
    let delta = value - *mean;
    *mean += match next {
        2 => delta * 0.5,
        4 => delta * 0.25,
        _ => delta / next as f64,
    };
    if non_finite_input {
        *m2 = f64::NAN;
        return;
    }
    // Merge a singleton with Chan's weight. The updated mean can round to value.
    *m2 += weighted_product(delta, delta, (next - 1) as f64 / next as f64);
}

pub fn nonnegative_variance(value: f64) -> f64 {
    if value <= 0.0 { 0.0 } else { value }
}

/// Apply the merge weight before forming a product that can overflow or underflow.
pub(crate) fn weighted_product(a: f64, b: f64, weight: f64) -> f64 {
    if (a.abs() > b.abs()) == (weight < 1.0) {
        (a * weight) * b
    } else {
        a * (b * weight)
    }
}

pub fn merge_variance(n: &mut u64, mean: &mut f64, m2: &mut f64, b: u64, bm: f64, bs: f64) {
    if *n == 0 {
        *n = b;
        *mean = bm;
        *m2 = bs;
    } else if b != 0 {
        let total = *n + b;
        let delta = bm - *mean;
        let right = b as f64 / total as f64;
        *m2 += bs + weighted_product(delta, delta, *n as f64 * right);
        *mean += delta * right;
        *n = total;
    }
}

#[inline(always)]
pub(super) fn add_centered_i64(
    n: &mut u64,
    origin: &mut i64,
    mean: &mut f64,
    m2: &mut f64,
    value: i64,
) {
    let next = *n + 1;
    *n = next;
    if next == 1 {
        *origin = value;
        return;
    }
    let x = (i128::from(value) - i128::from(*origin)) as f64;
    let delta = x - *mean;
    *mean += match next {
        2 => delta * 0.5,
        4 => delta * 0.25,
        _ => delta / next as f64,
    };
    *m2 += delta * (x - *mean);
}

#[inline(always)]
pub(super) fn add_centered_narrow(
    n: &mut u64,
    origin: &mut i64,
    mean: &mut f64,
    m2: &mut f64,
    value: i64,
) {
    let next = *n + 1;
    *n = next;
    if next == 1 {
        *origin = value;
        return;
    }
    // Narrow integer inputs (Int8..Int32, UInt8..UInt32) never overflow i64 subtraction.
    let x = (value - *origin) as f64;
    let delta = x - *mean;
    *mean += match next {
        2 => delta * 0.5,
        4 => delta * 0.25,
        _ => delta / next as f64,
    };
    *m2 += delta * (x - *mean);
}

#[derive(Clone, Copy)]
pub(super) struct CenteredVariance {
    pub(super) n: u64,
    pub(super) origin: i64,
    pub(super) mean: f64,
    pub(super) m2: f64,
}

pub(super) fn merge_centered_i64(
    n: &mut u64,
    origin: &mut i64,
    mean: &mut f64,
    m2: &mut f64,
    other: CenteredVariance,
) {
    if other.n == 0 {
        return;
    }
    if *n == 0 {
        *n = other.n;
        *origin = other.origin;
        *mean = other.mean;
        *m2 = other.m2;
        return;
    }
    let total = *n + other.n;
    let right = other.n as f64 / total as f64;
    let weight = *n as f64 * right;
    let dx = (i128::from(other.origin) - i128::from(*origin)) as f64 + (other.mean - *mean);
    *m2 += other.m2 + weighted_product(dx, dx, weight);
    *mean += dx * right;
    *n = total;
}
