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

pub(crate) mod assemble;
pub mod build;
pub mod filter;
pub mod lookup;
pub(crate) mod lookup_pack;
pub mod probe;
pub mod spill;
pub(crate) mod tuple_store;

use std::mem::MaybeUninit;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

pub use assemble::take_with_null_sentinel;
pub use build::InputCharge;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use lookup::Lookup;
use parking_lot::Mutex;

use crate::config::FastPathSwitches;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::pool::MorselThreadPool;

pub const EMPTY_BUCKET: u32 = u32::MAX;
pub(super) const NULL_ROW_SENTINEL: u32 = u32::MAX;
pub const PARALLEL_INIT_MIN_ELEMS: usize = 65_536;
pub(super) const DEFAULT_RF_MEMORY_BUDGET_BYTES: usize = 128 * 1024 * 1024;
pub(crate) const RF_MAX_SELECTIVITY: f64 = 0.90;
pub(crate) const RF_DEFAULT_SELECTIVITY: f64 = 0.25;

pub fn rf_memory_budget_from_pool(pool: Option<&Arc<MemoryPool>>) -> usize {
    match pool.filter(|p| p.is_bounded()).map(|p| p.limit_bytes()) {
        Some(limit) => (limit / 32).clamp(256 * 1024, 512 * 1024 * 1024),
        None => match goose_ir::GlobalContext::current().memory_capacity_bytes() {
            Some(capacity) => (capacity / 32).clamp(256 * 1024, 512 * 1024 * 1024),
            None => DEFAULT_RF_MEMORY_BUDGET_BYTES,
        },
    }
}

/// Optional probe-side membership must leave working space for the build scan.
pub(crate) fn membership_budget(pool: Option<&Arc<MemoryPool>>, retained: usize) -> usize {
    rf_memory_budget_from_pool(pool)
        .saturating_sub(retained)
        .min(pool.map_or(usize::MAX, |p| p.available_bytes() / 4))
}

pub fn direct_memory_budget_from_pool(pool: Option<&Arc<MemoryPool>>) -> usize {
    match pool.filter(|p| p.is_bounded()) {
        // Lookup checks key density and reserves space for duplicate links before allocation.
        Some(p) => p.available_bytes() / 2,
        None => match goose_ir::GlobalContext::current().memory_capacity_bytes() {
            Some(capacity) => (capacity / 16)
                .clamp(16 * 1024 * 1024, 512 * 1024 * 1024)
                .min((capacity / 2).max(1)),
            None => lookup::DEFAULT_MAX_DIRECT_BYTES,
        },
    }
}

pub use goose_ir::hash::hash_u64;

/// Outer joins emit unmatched build rows and right semi joins emit matched build
/// rows after every probe row has been seen, so each tracks a flag per build row.
pub fn emits_build_after_probe(join_type: JoinType) -> bool {
    matches!(
        join_type,
        JoinType::Right | JoinType::Full | JoinType::RightSemi
    )
}

/// The consumer also needs working space to replay its probe. Use the
/// same floor when deciding whether to move replayable exchange frames.
pub(crate) const REPLAY_HEADROOM_DIVISOR: usize = 10;

/// Estimate a regular salted-directory lookup, excluding optional parallel scratch.
/// Direct and bitset lookups can be smaller. This only guides cache eviction.
pub fn estimated_replay_join_bytes(rows: usize, row_width: usize) -> Option<usize> {
    let slots = lookup::salted_bucket_count(rows).ok()?;
    let index = slots.checked_mul(size_of::<u64>())?;
    let entry = row_width.checked_add(size_of::<lookup::EntryU64>())?;
    let table = rows.checked_mul(entry)?.checked_add(index)?;
    table.checked_add(table.div_ceil(REPLAY_HEADROOM_DIVISOR - 1))
}

pub fn hash_bucket_count(rows: usize) -> exn::Result<usize, ExecError> {
    rows.checked_mul(2)
        .and_then(|count| count.max(16).checked_next_power_of_two())
        .ok_or_else(|| exn::Exn::new(ExecError::overflow("Hash join bucket count overflow")))
}

/// Allocate `len` bucket slots initialized to `EMPTY_BUCKET`. Large tables fill
/// disjoint chunks across `workers` so page faults and writes run in parallel
/// without single-threaded pre-zeroing.
pub(super) fn alloc_empty_buckets(len: usize, workers: usize) -> Vec<u32> {
    if workers <= 1 || len < PARALLEL_INIT_MIN_ELEMS {
        return vec![EMPTY_BUCKET; len];
    }
    let mut buckets = Vec::<u32>::with_capacity(len);
    let chunk = len.div_ceil(workers);
    let pieces: Vec<_> = buckets.spare_capacity_mut()[..len]
        .chunks_mut(chunk)
        .map(Mutex::new)
        .collect();
    MorselThreadPool::global().scope(pieces.len(), &|i| {
        pieces[i].lock().fill(MaybeUninit::new(EMPTY_BUCKET));
    });
    // SAFETY: Every element in `0..len` belongs to one disjoint chunk in `pieces`
    // and was initialized to `EMPTY_BUCKET` before `scope` returned.
    unsafe {
        buckets.set_len(len);
    }
    buckets
}

/// Allocate `len` build-row match flags initialized to `false`. Large outer/right-semi
/// builds populate disjoint chunks across `workers` so page faults and writes run in
/// parallel instead of faulting hundreds of megabytes on one thread.
pub fn alloc_unmatched_flags(len: usize, workers: usize) -> Vec<AtomicBool> {
    if workers <= 1 || len < PARALLEL_INIT_MIN_ELEMS {
        return (0..len).map(|_| AtomicBool::new(false)).collect();
    }
    let mut flags = Vec::<AtomicBool>::with_capacity(len);
    let chunk = len.div_ceil(workers);
    let pieces: Vec<_> = flags.spare_capacity_mut()[..len]
        .chunks_mut(chunk)
        .map(Mutex::new)
        .collect();
    MorselThreadPool::global().scope(pieces.len(), &|i| {
        pieces[i]
            .lock()
            .fill_with(|| MaybeUninit::new(AtomicBool::new(false)));
    });
    // SAFETY: Every element in `0..len` belongs to one disjoint chunk in `pieces`
    // and was initialized to `AtomicBool::new(false)` before `scope` returned.
    unsafe {
        flags.set_len(len);
    }
    flags
}

pub(super) enum DirectIntKey<'a> {
    I32(&'a [i32], Option<&'a Bitmap>),
    I64(&'a [i64], Option<&'a Bitmap>),
}

impl<'a> DirectIntKey<'a> {
    pub fn from_flat(flat: &'a FlatVector, build_dt: &DataType) -> Option<Self> {
        match (flat, build_dt) {
            (FlatVector::Int32 { values, nulls }, DataType::Int32)
            | (FlatVector::Date32 { values, nulls }, DataType::Date32)
            | (FlatVector::Int32 { values, nulls }, DataType::Int64) => {
                Some(Self::I32(values.as_slice(), nulls.as_ref()))
            }
            (FlatVector::Int64 { values, nulls }, DataType::Int64)
            | (FlatVector::TimestampMicros { values, nulls }, DataType::TimestampMicros)
            | (FlatVector::Int64 { values, nulls }, DataType::Int32) => {
                Some(Self::I64(values.as_slice(), nulls.as_ref()))
            }
            _ => None,
        }
    }
}

/// Reusable per-driver scratch buffers for `HashJoinTable::probe_with_scratch`,
/// avoiding per-batch heap allocations across streaming pipeline iterations.
#[derive(Default)]
pub struct JoinProbeScratch {
    pub out_probe_indices: Vec<u32>,
    pub out_build_indices: Vec<u32>,
    pub probe_hashes: Vec<u64>,
    pub packed_wide: Vec<u128>,
}

/// Parameters describing a single `HashJoinTable::probe_with_scratch` invocation.
pub struct ProbeSpec<'a> {
    pub probe_keys: &'a [Expr],
    pub residual_filter: Option<&'a Expr>,
    pub output_schema: &'a Arc<Schema>,
    pub output_projection: Option<&'a (Vec<usize>, Vec<usize>)>,
    pub batch_size: usize,
}

/// One admitted copy of a side's keys shared by the pipeline, collectors
/// and recursive Grace writers. The last owner returns the charge.
#[derive(Clone)]
pub struct JoinKeys(pub Arc<(Vec<Expr>, MemoryReservation)>);

impl std::ops::Deref for JoinKeys {
    type Target = Vec<Expr>;

    fn deref(&self) -> &Self::Target {
        &self.0.0
    }
}

impl From<Vec<Expr>> for JoinKeys {
    fn from(keys: Vec<Expr>) -> Self {
        Self(Arc::new((keys, MemoryReservation::new(None, "Join keys"))))
    }
}

/// Compact, lock-free read-only join index backed by `Lookup` (supporting direct-mapped
/// integer keys, chainless salted-tag hashed packed 64/128-bit keys, and generic
/// multi-column / string keys) with paged row-store build tuple payload storage.
pub struct HashJoinTable {
    pub build_batch: RowVector,
    pub(super) tuple_store: Option<tuple_store::TupleContainer>,
    probe_programs: std::sync::OnceLock<crate::operators::exchange::KeyPrograms>,
    probe_pool: Option<Arc<MemoryPool>>,
    residual: crate::operators::exchange::PreparedFilter,
    pub right_col_map: Option<Vec<usize>>,
    pub index: Option<Lookup>,
    pub(super) composite_bloom: Option<filter::CompositeBloomFilter>,
    pub rf_reservation: Mutex<MemoryReservation>,
    pub(super) rf_pool: Option<Arc<MemoryPool>>,
    pub(super) build_key_col: Option<usize>,
    pub matched_build: Vec<AtomicBool>,
    pub(super) unmatched_build: Option<AtomicUsize>,
    pub(super) drivers: usize,
    pub rf_memory_budget: usize,
    pub(super) fast_paths: FastPathSwitches,
    pub join_type: JoinType,
    pub metrics: Arc<OperatorMetrics>,
    pub _reservation: MemoryReservation,
}

impl HashJoinTable {
    /// Returns the local multi-column composite-key Bloom filter if built for this table.
    #[cfg(feature = "test-utils")]
    pub fn composite_bloom(&self) -> Option<&filter::CompositeBloomFilter> {
        self.composite_bloom.as_ref()
    }

    #[cfg(feature = "test-utils")]
    pub fn uses_tuple_store(&self) -> bool {
        self.tuple_store.is_some()
    }

    pub(super) fn payload_memory_bytes(&self) -> usize {
        self.tuple_store.as_ref().map_or_else(
            || self.build_batch.approx_memory_bytes(),
            tuple_store::TupleContainer::approx_memory_bytes,
        )
    }

    pub fn set_probe_pool(&mut self, pool: Option<&Arc<MemoryPool>>) {
        self.probe_pool = pool.cloned();
        self.residual = crate::operators::exchange::PreparedFilter::new(pool);
    }

    #[cfg(feature = "test-utils")]
    pub fn build_pool_limit(&self) -> usize {
        self._reservation.pool().unwrap().limit_bytes()
    }

    pub fn retained_bytes(&self) -> usize {
        self._reservation
            .bytes()
            .saturating_add(self.rf_reservation.lock().bytes())
    }

    /// Returns `true` when this is a `RightSemi` join whose matchable build rows
    /// have all been matched, so no further probe rows can change its output.
    pub(crate) fn is_right_semi_exhausted(&self) -> bool {
        self.unmatched_build
            .as_ref()
            .is_some_and(|rem| rem.load(Ordering::Acquire) == 0)
    }

    /// A spillable build has its own child pool for both payload and filter state.
    pub fn pool_charge(&self) -> usize {
        self.rf_pool
            .as_ref()
            .map_or(usize::MAX, |p| p.reserved_bytes())
    }
}
