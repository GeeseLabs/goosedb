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

/// Independent random streams. A subsystem that draws more or fewer values does not
/// shift the values seen by any other subsystem under the same seed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum EntropyDomain {
    /// Which runnable driver runs next and how long its quantum lasts.
    Scheduler,
    /// Seeds for process-local hash tables.
    Hash,
    /// Job, worker, and generation identifiers.
    Ids,
    /// Whether an injected fault fires.
    Faults,
    /// Simulated network delivery, delay, and loss.
    Network,
    /// Simulated storage latency and errors.
    Storage,
    /// Generated workloads and inputs.
    Workload,
    /// A stream owned by a component outside this list.
    Named(&'static str),
}

impl EntropyDomain {
    pub fn name(self) -> &'static str {
        match self {
            Self::Scheduler => "scheduler",
            Self::Hash => "hash",
            Self::Ids => "ids",
            Self::Faults => "faults",
            Self::Network => "network",
            Self::Storage => "storage",
            Self::Workload => "workload",
            Self::Named(name) => name,
        }
    }

    /// The stream seed for this domain. Depends only on the master seed and the name.
    pub fn derive_seed(self, master: u64) -> u64 {
        SplitMix64::mix(master ^ SplitMix64::mix(fnv1a(self.name().as_bytes())))
    }
}

/// The SplitMix64 generator: a 64-bit counter passed through a bijective finalizer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    const GAMMA: u64 = 0x9e37_79b9_7f4a_7c15;

    pub const fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    /// The finalizer applied to `state + GAMMA`; it matches `goose_common::sample_bits`.
    pub const fn mix(value: u64) -> u64 {
        let x = value.wrapping_add(Self::GAMMA);
        let x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        x ^ (x >> 31)
    }

    pub fn next_u64(&mut self) -> u64 {
        let value = Self::mix(self.state);
        self.state = self.state.wrapping_add(Self::GAMMA);
        value
    }

    /// A value in `0..bound` by multiply-shift reduction. Returns 0 for a zero bound.
    pub fn below(&mut self, bound: u64) -> u64 {
        ((u128::from(self.next_u64()) * u128::from(bound)) >> 64) as u64
    }

    /// True with probability `per_million / 1_000_000`.
    pub fn chance(&mut self, per_million: u32) -> bool {
        per_million > 0 && self.below(1_000_000) < u64::from(per_million)
    }
}

/// 64-bit FNV-1a. Used only to turn stable names into stream tags.
pub(crate) fn fnv1a(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |hash, &byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}
