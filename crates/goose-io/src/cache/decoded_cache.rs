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

//! Bounded instance cache for immutable decode results. Local reads are keyed by
//! the open descriptor's identity. For remote data use the version of the
//! complete input slice we just fetched, avoiding extra HEAD requests. Never
//! substitute a URI and length alone for an object version.

use std::collections::HashMap;
use std::collections::VecDeque;
use std::hash::Hasher;
use std::sync::Arc;

use goose_vector::Vector;
use parking_lot::Mutex;
use parquet::file::metadata::ParquetMetaData;

#[derive(Clone, Copy, Hash, PartialEq, Eq)]
pub struct Key(blake3::Hash);

impl Key {
    pub fn new(uri: &str, len: u64, version: &[u8], context: impl std::hash::Hash) -> Self {
        let mut hash = blake3::Hasher::new();
        hash.update(&(uri.len() as u64).to_le_bytes());
        hash.update(uri.as_bytes());
        hash.update(&len.to_le_bytes());
        // Encode the decoding parameters (type, ordinal, codec) separately
        // from the bytes, so identical pages with different meanings never mix.
        let mut params = std::hash::DefaultHasher::new();
        context.hash(&mut params);
        hash.update(&params.finish().to_le_bytes());
        hash.update(version);
        Self(hash.finalize())
    }
}

struct Entries<T> {
    map: HashMap<Key, (T, goose_vector::RetainedBuffer)>,
    order: VecDeque<(Key, usize)>,
    bytes: usize,
}

pub struct Cache<T> {
    entries: Mutex<Entries<T>>,
    capacity: usize,
    memory: Option<goose_vector::ContainerMemory>,
}

#[derive(Clone)]
pub struct DecodedCaches {
    metadata: Arc<Cache<Arc<ParquetMetaData>>>,
    dictionaries: Arc<Cache<Vector>>,
    goose_views: Arc<Cache<Arc<crate::goose_db::GooseFileView>>>,
}

impl DecodedCaches {
    pub(crate) fn for_host(host: &goose_ir::GlobalContext) -> Self {
        // Reserve a quarter for each kind, including symbol tables and `.goose` views.
        let budget = host
            .memory_capacity_bytes()
            .map_or(64 << 20, |m| (m / 32).min(2 << 30));
        let memory = goose_vector::ContainerMemory::current_for_host(host);
        Self {
            metadata: Cache::new(budget / 4, memory.clone()),
            dictionaries: Cache::new(budget / 4, memory.clone()),
            goose_views: Cache::new(budget / 4, memory),
        }
    }

    pub fn of(io: &crate::IoGlobalContext) -> &Self {
        &io.decoded
    }

    pub fn current() -> Self {
        crate::object_store::default_io().decoded.clone()
    }

    pub fn metadata(&self) -> &Arc<Cache<Arc<ParquetMetaData>>> {
        &self.metadata
    }

    pub fn dictionaries(&self) -> &Arc<Cache<Vector>> {
        &self.dictionaries
    }

    pub fn goose_views(&self) -> &Arc<Cache<Arc<crate::goose_db::GooseFileView>>> {
        &self.goose_views
    }
}

impl Cache<Vector> {
    pub fn current() -> Arc<Self> {
        Arc::clone(DecodedCaches::current().dictionaries())
    }
}

impl<T: Clone> Cache<T> {
    pub fn new(capacity: usize, memory: Option<goose_vector::ContainerMemory>) -> Arc<Self> {
        Arc::new(Self {
            entries: Mutex::new(Entries {
                map: HashMap::new(),
                order: VecDeque::new(),
                bytes: 0,
            }),
            capacity,
            memory,
        })
    }

    pub fn get(&self, key: Key) -> Option<T> {
        self.entries.lock().map.get(&key).map(|(v, _)| v.clone())
    }

    pub fn insert(&self, key: Key, value: T, size: usize) {
        let charge = size.saturating_add(256 + size_of::<T>());
        if charge > self.capacity / 4 {
            return;
        }
        let mut entries = self.entries.lock();
        if entries.map.contains_key(&key) {
            return;
        }
        while entries.bytes + charge > self.capacity || entries.map.len() >= 16384 {
            let (victim, cost) = entries.order.pop_front().expect("nonempty cache");
            entries.map.remove(&victim);
            entries.bytes -= cost;
        }
        let Some(retained) =
            goose_vector::ContainerMemory::try_retain_buffer(self.memory.clone(), charge)
        else {
            return;
        };
        entries.order.push_back((key, charge));
        entries.map.insert(key, (value, retained));
        entries.bytes += charge;
    }
}

pub fn insert_dictionary(key: Key, vector: &Vector) {
    let mut bytes = 0usize;
    vector.visit_allocations(&mut |_, size| bytes = bytes.saturating_add(size));
    Cache::<Vector>::current().insert(key, vector.clone(), bytes);
}

pub fn insert_dictionary_in(io: &crate::IoGlobalContext, key: Key, vector: &Vector) {
    let mut bytes = 0usize;
    vector.visit_allocations(&mut |_, size| bytes = bytes.saturating_add(size));
    DecodedCaches::of(io)
        .dictionaries()
        .insert(key, vector.clone(), bytes);
}
