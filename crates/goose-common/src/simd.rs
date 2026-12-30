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

//! Safe multi-version auto-vectorization dispatch boundary.
//!
//! This module is the sole policy-exempt entry point in the core engine allowed to probe
//! target CPU feature tiers (`target_arch`, `target_feature`, `is_x86_feature_detected!`).
//! Raw architecture intrinsics (`std::arch`, `core::arch`) and inline assembly (`asm!`) remain
//! strictly prohibited here and across all core crates: callers write portable scalar loops in
//! [`SimdKernel::run`] (marked `#[inline(always)]`) and LLVM monomorphizes and auto-vectorizes
//! them under the active feature tier.

/// Portable scalar kernel eligible for runtime CPU feature-tier specialization.
///
/// Implementors should mark [`SimdKernel::run`] with `#[inline(always)]` so that specialized
/// target-feature entry points inline the loop body and emit wide vector instructions without
/// calling into architecture-specific intrinsics.
pub trait SimdKernel {
    /// Result produced by the kernel.
    type Output;

    /// Executes the portable kernel body.
    fn run(self) -> Self::Output;
}

#[cfg(target_arch = "x86_64")]
mod imp {
    use std::sync::atomic::AtomicU8;
    use std::sync::atomic::Ordering;

    use crate::simd::SimdKernel;

    const UNPROBED: u8 = 0;
    const BASELINE: u8 = 1;
    const X86_64_V3: u8 = 2;

    static TIER_CACHE: AtomicU8 = AtomicU8::new(UNPROBED);

    #[inline]
    pub(crate) fn has_x86_v3() -> bool {
        match TIER_CACHE.load(Ordering::Relaxed) {
            X86_64_V3 => true,
            BASELINE => false,
            _ => probe_x86_v3(),
        }
    }

    #[cold]
    fn probe_x86_v3() -> bool {
        let supported = std::is_x86_feature_detected!("avx2")
            && std::is_x86_feature_detected!("fma")
            && std::is_x86_feature_detected!("bmi1")
            && std::is_x86_feature_detected!("bmi2")
            && std::is_x86_feature_detected!("sse4.2")
            && std::is_x86_feature_detected!("popcnt");
        TIER_CACHE.store(
            if supported { X86_64_V3 } else { BASELINE },
            Ordering::Relaxed,
        );
        supported
    }

    #[target_feature(enable = "avx2,fma,bmi1,bmi2,sse4.2,popcnt")]
    unsafe fn call_x86_v3<K: SimdKernel>(kernel: K) -> K::Output {
        kernel.run()
    }

    #[inline]
    pub(crate) fn dispatch<K: SimdKernel>(kernel: K) -> K::Output {
        if has_x86_v3() {
            // SAFETY: `has_x86_v3` verified via `std::is_x86_feature_detected!` that this CPU
            // supports AVX2, FMA, BMI1, BMI2, SSE4.2, and POPCNT before invoking `call_x86_v3`.
            unsafe { call_x86_v3(kernel) }
        } else {
            kernel.run()
        }
    }

    #[inline]
    pub(crate) fn active_tier() -> &'static str {
        if has_x86_v3() {
            "x86_64-v3"
        } else {
            "baseline"
        }
    }
}

#[cfg(not(target_arch = "x86_64"))]
mod imp {
    use crate::simd::SimdKernel;

    #[inline]
    pub(crate) fn dispatch<K: SimdKernel>(kernel: K) -> K::Output {
        kernel.run()
    }

    #[inline]
    pub(crate) fn active_tier() -> &'static str {
        "baseline"
    }
}

/// Dispatches `kernel` under the highest safe auto-vectorization tier supported by the current
/// CPU (`x86_64-v3` on capable `x86_64` hosts; portable baseline elsewhere).
#[inline]
pub fn dispatch<K: SimdKernel>(kernel: K) -> K::Output {
    imp::dispatch(kernel)
}

/// Returns the active runtime auto-vectorization dispatch tier label (`"x86_64-v3"` or
/// `"baseline"`).
#[inline]
pub fn active_dispatch_tier() -> &'static str {
    imp::active_tier()
}
