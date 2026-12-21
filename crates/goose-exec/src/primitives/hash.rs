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

//! Deterministic, branchless, SIMT-friendly 64-bit and 128-bit hash mixers.
//!
//! The mixing formula matches `LaneInst::HashMix64` and the emitted CUDA C device
//! helper bit-for-bit.

use crate::primitives::span::Wide128;

/// Default initial hash seed for packed key hashing.
pub const DEFAULT_HASH_SEED: u64 = 0x9e37_79b9_7f4a_7c15;

/// Deterministic 64-bit avalanche mixer (SplitMix64 finalizer).
#[inline(always)]
pub const fn hash_mix64(value: u64, seed: u64) -> u64 {
    let mut z = value.wrapping_add(seed);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Deterministic 128-bit hash mixer folding `(lo, hi)` into one 64-bit hash.
#[inline(always)]
pub const fn hash_mix128(value: Wide128, seed: u64) -> u64 {
    let h_lo = hash_mix64(value.lo, seed);
    hash_mix64(value.hi as u64, h_lo ^ 0x517c_c1b7_2722_0a95)
}

/// Computes hashes for a batch of packed 64-bit keys into pre-allocated `out_hashes`.
#[inline]
pub fn hash_batch_u64(keys: &[u64], seed: u64, out_hashes: &mut [u64]) {
    debug_assert!(out_hashes.len() >= keys.len());
    for (dst, &k) in out_hashes.iter_mut().zip(keys.iter()) {
        *dst = hash_mix64(k, seed);
    }
}

/// Computes hashes for a batch of packed 128-bit keys into pre-allocated `out_hashes`.
#[inline]
pub fn hash_batch_u128(keys: &[Wide128], seed: u64, out_hashes: &mut [u64]) {
    debug_assert!(out_hashes.len() >= keys.len());
    for (dst, &k) in out_hashes.iter_mut().zip(keys.iter()) {
        *dst = hash_mix128(k, seed);
    }
}
