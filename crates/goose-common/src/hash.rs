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

//! XXH3 for query keys, filters, routing and process-local hash tables.
use std::hash::BuildHasher;
use std::hash::Hash;
use std::sync::LazyLock;

pub use hashcrew::xxhash::Xxh3_64;
use hashcrew::xxhash::Xxh3_64Builder;
pub use hashcrew::xxhash::xxh3_64 as hash_bytes;
pub use hashcrew::xxhash::xxh3_64_with_seed as hash_bytes_with_seed;
/// XXH64 for wire formats that specify the original hash algorithm.
pub use hashcrew::xxhash::xxh64;

/// Workers encode integer keys identically regardless of host endianness.
#[inline]
pub fn hash_u64(value: u64) -> u64 {
    hash_bytes(&value.to_le_bytes())
}

/// Use the value's canonical Rust Hash implementation, including typed Variant semantics.
pub fn hash_value(value: impl Hash) -> u64 {
    let mut hasher = Xxh3_64::new();
    value.hash(&mut hasher);
    hasher.digest()
}

/// Seed for process-local tables: random per process, or derived from the master seed
/// when the calling thread runs under a simulation runtime.
fn ambient_seed() -> Option<u64> {
    if !crate::runtime::simulation_installed() {
        return None;
    }
    crate::GlobalContext::current()
        .simulation()
        .map(|runtime| runtime.hash_seed())
}

fn process_builder() -> &'static Xxh3_64Builder {
    static BUILDER: LazyLock<Xxh3_64Builder> = LazyLock::new(|| {
        let current = crate::GlobalContext::current();
        let seed = match current.simulation() {
            Some(runtime) => runtime.hash_seed(),
            None => current.entropy_u64(crate::runtime::EntropyDomain::Hash),
        };
        Xxh3_64Builder::with_seed(seed)
    });
    &BUILDER
}

fn seeded_hasher(seed: Option<u64>) -> Xxh3_64 {
    match seed {
        None => process_builder().build_hasher(),
        Some(seed) => {
            // Deriving the XXH3 secret is costly, so keep the last simulation seed's builder.
            thread_local! {
                static SEEDED: std::cell::Cell<Option<(u64, Xxh3_64Builder)>> =
                    const { std::cell::Cell::new(None) };
            }
            SEEDED.with(|cached| {
                let builder = match cached.get() {
                    Some((cached_seed, builder)) if cached_seed == seed => builder,
                    _ => {
                        let builder = Xxh3_64Builder::with_seed(seed);
                        cached.set(Some((seed, builder)));
                        builder
                    }
                };
                builder.build_hasher()
            })
        }
    }
}

/// Hashes with the process seed, which never changes for the life of the process.
/// A map, probe table or fingerprint built under one context therefore agrees with
/// lookups from any other context, including one with a simulation runtime. Being a
/// unit value it cannot carry a simulation seed, so use it only where the seed never
/// reaches a result (lookups and equality). Tables whose iteration order is observable
/// use [`TableHashState`], which captures a simulation's seed at construction.
#[derive(Clone, Copy, Debug, Default)]
pub struct TableHashBuilder;

impl BuildHasher for TableHashBuilder {
    type Hasher = Xxh3_64;

    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        process_builder().build_hasher()
    }
}

/// Table hasher captured at construction: the process seed, or the simulation seed
/// when the table was created under a simulation runtime. A table never changes
/// hashers after construction, even if it moves to another thread or context.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TableHashState {
    /// Zero selects the process seed; simulation seeds are never zero.
    seed: u64,
}

impl Default for TableHashState {
    fn default() -> Self {
        Self {
            seed: ambient_seed().unwrap_or(0),
        }
    }
}

impl BuildHasher for TableHashState {
    type Hasher = Xxh3_64;

    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        seeded_hasher((self.seed != 0).then_some(self.seed))
    }
}

pub type TableMap<K, V> = std::collections::HashMap<K, V, TableHashState>;
pub type TableSet<K> = std::collections::HashSet<K, TableHashState>;
