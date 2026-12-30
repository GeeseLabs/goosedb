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

//! Producer-side streaming shuffle scattering and chunk emission into pull-based
//! `ShufflePartitionStore` or object-store `packed::Publisher`.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_ir::Partitioning;
use goose_vector::ColEncodeReport;
use goose_vector::RowVector;
use goose_vector::RowVectorChunkEncoder;
use goose_vector::WireColumnEncoding;
use parking_lot::Mutex;
use parking_lot::RwLock;
use parking_lot::RwLockWriteGuard;

use crate::FastPath;
use crate::FastPathSwitches;
use crate::distributed::DistributedError;
use crate::distributed::protocol::BucketStat;
use crate::distributed::protocol::KeyRange;
use crate::distributed::protocol::OutgoingExchange;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::SharedSlabs;
use crate::metrics::shuffle::ShuffleMetric as M;
use crate::metrics::shuffle::{self};

mod column_codec;
mod summary;
mod writer;

#[cfg(feature = "test-utils")]
pub use column_codec::select_wire_column_encoding;

pub const COMMITTED_CHUNK_TARGET_BYTES: usize = 512 * 1024;
/// A membership above 128 KiB is one Bloom shared by every driver of a producer.
/// Smaller ones stay per-driver exact rings that can still prune range gaps.
pub const DIRECT_BLOOM_MIN_WORDS: usize = 16_384;
/// A shared Bloom whose producer observed at most this many key values (apart
/// from consecutive repeats) is rebuilt as an exact ring when their span fits,
/// so a build that turns out tiny stays exact.
pub const EXACT_REPLAY_KEYS: usize = 1_024;
// Wire input, inflated frames and mounted rows coexist during decoding.
const DECODE_WINDOW_BYTES: usize = 5 * COMMITTED_CHUNK_TARGET_BYTES;

pub(crate) fn decode_headroom(limit: usize, drivers: usize) -> usize {
    (limit / 4).min(DECODE_WINDOW_BYTES.saturating_mul(drivers.max(1)))
}

pub(crate) fn encode_headroom(limit: usize, drivers: usize) -> usize {
    (limit / 6).min(COMMITTED_CHUNK_TARGET_BYTES.saturating_mul(drivers.max(1).saturating_mul(2)))
}

pub(crate) fn decode_windows(limit: usize) -> usize {
    (limit / 4 / DECODE_WINDOW_BYTES).max(1)
}

#[derive(Default)]
pub struct Chunk {
    encoder: RowVectorChunkEncoder,
    pub rows: usize,
}

pub struct StreamingShuffle<'a> {
    encoding: Vec<shuffle::PeerCounters>,
    codec_workspace: Option<RwLock<()>>,
    retain_local: Option<&'a RetainLocal<'a>>,
    retain: &'a RetainFrame<'a>,
    chunk_seq: &'a [AtomicU64],
    key_ranges: Mutex<Vec<(u32, KeyRange)>>,
    membership_words: Vec<usize>,
    /// One Bloom per large filter key, written concurrently by every driver.
    shared_blooms: Vec<&'a [AtomicU64]>,
    /// Keys observed for each shared Bloom until they exceed `EXACT_REPLAY_KEYS`.
    observed_keys: Mutex<Vec<Option<Vec<i64>>>>,
    composite_key_blooms: Mutex<Vec<(Vec<u32>, KeyRange)>>,
    composite_membership_words: Vec<usize>,
    composite_shared_blooms: Vec<&'a [AtomicU64]>,
    sort_sampler: Mutex<Option<crate::distributed::range_sort::SortKeySampler>>,
    next_driver_seed: AtomicU64,
    exchange: &'a OutgoingExchange,
    fast_paths: Option<&'a FastPathSwitches>,
    producer_worker_id: usize,
    num_buckets: usize,
    decode_budget: Option<usize>,
    chunk_max_rows: usize,
    chunk_max_bytes: usize,
    scatter_pool: Arc<MemoryPool>,
    pool: &'a Arc<MemoryPool>,
    partitioning: crate::operators::exchange::CompiledPartitioning,
    round_robin: AtomicUsize,
    bucket_digest: Vec<AtomicU64>,
    bucket_rows: Vec<AtomicU64>,
    bucket_bytes: Vec<AtomicU64>,
    cancelled: &'a AtomicBool,
    failed: &'a AtomicBool,
    error: &'a Mutex<Option<DistributedError>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ScatterColSharing {
    None,
    SharedDict,
    SharedConst,
}

pub struct DriverShuffleWriter<'a> {
    pub pending: Vec<RowVector>,
    pub pending_rows: usize,
    pub scatter_charge: MemoryReservation,
    scatter_slabs: SharedSlabs,
    scatter_private: usize,
    scatter_col_decoded: Vec<usize>,
    scatter_col_sharing: Vec<ScatterColSharing>,
    key_ranges: Vec<KeyRange>,
    observed_keys: Vec<Option<Vec<i64>>>,
    composite_key_blooms: Vec<KeyRange>,
    sort_sampler: Option<crate::distributed::range_sort::SortKeySampler>,
    _key_charge: MemoryReservation,
    shuffle: &'a StreamingShuffle<'a>,
    pub chunks: Vec<Chunk>,
    hash_scratch: Option<Box<[u64; 2048]>>,
    col_selector: column_codec::StickyColumnSelector,
    col_hints: Vec<Option<WireColumnEncoding>>,
    col_reports: Vec<ColEncodeReport>,
    pub charge: MemoryReservation,
}

pub(crate) type RetainLocal<'a> =
    dyn Fn(u16, &AtomicU64, &RowVector) -> Result<bool, DistributedError> + Sync + 'a;

pub(crate) type RetainFrame<'a> =
    dyn Fn(u16, u64, Arc<Vec<u8>>) -> Result<(), DistributedError> + Sync + 'a;

pub struct ShuffleTransport<'a> {
    pub(crate) profile: Option<&'a shuffle::ShuffleRecorder>,
    pub(crate) fast_paths: Option<&'a FastPathSwitches>,
    pub(crate) retain_local: Option<&'a RetainLocal<'a>>,
    pub(crate) stage_limit: usize,
    pub(crate) pool: &'a Arc<MemoryPool>,
    pub(crate) retain: Option<&'a RetainFrame<'a>>,
    pub(crate) producer_worker_id: usize,
    pub(crate) shuffle_store: Option<&'a Arc<dyn goose_vector::ShuffleStore>>,
}

#[cfg(feature = "test-utils")]
impl<'a> ShuffleTransport<'a> {
    pub fn with_fast_paths(mut self, fast_paths: &'a FastPathSwitches) -> Self {
        self.fast_paths = Some(fast_paths);
        self
    }
}

pub fn with_streaming_shuffle_with_transport<T>(
    exchange: &OutgoingExchange,
    job: u64,
    cancelled: &AtomicBool,
    transport: ShuffleTransport<'_>,
    produce: impl FnOnce(&StreamingShuffle<'_>) -> exn::Result<T, ExecError>,
) -> Result<
    (
        T,
        Vec<BucketStat>,
        Option<crate::distributed::packed::SealedSegment>,
    ),
    DistributedError,
> {
    let stage_limit = transport.stage_limit;
    let producer_worker_id = transport.producer_worker_id;
    let n = exchange.target_addrs.len();
    if n == 0 {
        return Err(DistributedError::internal("Shuffle needs a destination"));
    }
    let num_buckets = if matches!(exchange.partitioning, Partitioning::Broadcast) {
        1usize
    } else {
        usize::from(exchange.num_buckets.max(1))
    };
    if !matches!(exchange.partitioning, Partitioning::Broadcast)
        && exchange.bucket_owners.len() != num_buckets
    {
        return Err(DistributedError::internal(
            "OutgoingExchange bucket_owners length does not match num_buckets",
        ));
    }

    let segment = if let Some(store) = transport.shuffle_store {
        let attempt = exchange
            .attempt
            .ok_or_else(|| DistributedError::internal("Missing object shuffle attempt"))?;
        // Every target reads the single broadcast bucket, so one owner groups it.
        let bucket_owners: &[u16] = if matches!(exchange.partitioning, Partitioning::Broadcast) {
            &[0]
        } else {
            &exchange.bucket_owners
        };
        Some(Mutex::new(
            crate::distributed::packed::Publisher::open_with_owners(
                store,
                job,
                attempt,
                producer_worker_id,
                bucket_owners,
                transport.pool,
            )?,
        ))
    } else {
        None
    };
    if segment.is_none() && transport.retain.is_none() {
        return Err(DistributedError::internal(
            "Shuffle producer requires a partition store or object shuffle store",
        ));
    }

    let failed = AtomicBool::new(false);
    let error: Mutex<Option<DistributedError>> = Mutex::new(None);
    let chunk_seq: Vec<AtomicU64> = (0..num_buckets).map(|_| AtomicU64::new(0)).collect();
    let (chunk_max_rows, mut chunk_max_bytes) = if exchange.stream_overlap {
        (4_096, 64 * 1024)
    } else {
        (16_384, COMMITTED_CHUNK_TARGET_BYTES)
    };
    if transport.pool.is_bounded() {
        chunk_max_bytes = chunk_max_bytes
            .min((transport.pool.limit_bytes() / num_buckets.max(1) / 2).max(4 * 1024));
    }
    let bucket_rows: Vec<AtomicU64> = (0..num_buckets).map(|_| AtomicU64::new(0)).collect();
    let bucket_bytes: Vec<AtomicU64> = (0..num_buckets).map(|_| AtomicU64::new(0)).collect();

    let mut filter_summary = summary::ShuffleFilterSummary::allocate(exchange, transport.pool);

    let emit_segment = |bucket: u16, seq: u64, bytes: Arc<Vec<u8>>| {
        segment
            .as_ref()
            .expect("object-store segment publisher")
            .lock()
            .append(bucket, seq, Arc::unwrap_or_clone(bytes))
    };
    let retain: &RetainFrame<'_> = if segment.is_some() {
        &emit_segment
    } else if let Some(retain) = transport.retain {
        retain
    } else {
        return Err(DistributedError::internal(
            "Shuffle producer has no partition store or object shuffle store",
        ));
    };

    let (result, _finish_wait) = {
        let seen_null_key = exchange
            .track_null_key
            .then(|| Arc::new(AtomicBool::new(false)));
        let mut partitioning =
            crate::operators::exchange::CompiledPartitioning::new(&exchange.partitioning)
                .with_pool(Some(transport.pool));
        if let Some(flag) = &seen_null_key {
            partitioning = partitioning.with_null_key_tracker(Arc::clone(flag));
        }
        let shuffle = StreamingShuffle {
            encoding: transport
                .profile
                .map(|profile| {
                    (0..num_buckets)
                        .map(|bucket| {
                            profile.peer(shuffle::ShuffleEdge {
                                exchange: exchange.exchange_id,
                                sender: Some(producer_worker_id as u32),
                                receiver: exchange.profile_receiver(bucket),
                            })
                        })
                        .collect()
                })
                .unwrap_or_default(),
            codec_workspace: transport.pool.is_bounded().then(RwLock::default),
            retain_local: transport.retain_local,
            retain,
            chunk_seq: &chunk_seq,
            key_ranges: Mutex::new(std::mem::take(&mut filter_summary.initial_ranges)),
            membership_words: std::mem::take(&mut filter_summary.membership_words),
            shared_blooms: filter_summary
                .shared_words
                .iter_mut()
                .map(|words| AtomicU64::from_mut_slice(words) as &[AtomicU64])
                .collect(),
            observed_keys: Mutex::new(std::mem::take(&mut filter_summary.observed_keys)),
            composite_key_blooms: Mutex::new(std::mem::take(
                &mut filter_summary.initial_composites,
            )),
            composite_membership_words: std::mem::take(
                &mut filter_summary.composite_membership_words,
            ),
            composite_shared_blooms: filter_summary
                .composite_shared_words
                .iter_mut()
                .map(|words| AtomicU64::from_mut_slice(words) as &[AtomicU64])
                .collect(),
            sort_sampler: Mutex::new((!exchange.sort_sample_exprs.is_empty()).then(|| {
                crate::distributed::range_sort::SortKeySampler::new(
                    crate::distributed::range_sort::MAX_SORT_SAMPLES_PER_WORKER,
                    // Reserve driver zero for the worker merge stream.
                    (producer_worker_id as u64) << 32,
                    transport.pool,
                )
            })),
            next_driver_seed: AtomicU64::new(1),
            exchange,
            fast_paths: transport.fast_paths,
            producer_worker_id,
            num_buckets,
            decode_budget: (stage_limit / 4 <= DECODE_WINDOW_BYTES).then_some(stage_limit / 4),
            chunk_max_rows,
            chunk_max_bytes,
            // All drivers share the staging allowance, leaving room for encoders and spill.
            scatter_pool: transport.pool.child(transport.pool.available_bytes() / 8),
            pool: transport.pool,
            cancelled,
            failed: &failed,
            error: &error,
            partitioning,
            round_robin: 0.into(),
            bucket_digest: (0..num_buckets).map(|_| AtomicU64::new(0)).collect(),
            bucket_rows,
            bucket_bytes,
        };
        let r = produce(&shuffle);
        let finish_wait = goose_ir::task_path::wait(goose_ir::task_path::Wait::ExchangeFinish);
        if let Err(e) = &r {
            record_shuffle_error(&error, &failed, (**e).clone());
        }
        let mut stats: Vec<BucketStat> = (0..num_buckets)
            .filter_map(|b| {
                let rows = shuffle.bucket_rows[b].load(Ordering::Relaxed);
                let bytes = shuffle.bucket_bytes[b].load(Ordering::Relaxed);
                (rows > 0 || bytes > 0).then_some(BucketStat {
                    bucket_id: b as u16,
                    output: None,
                    key_ranges: Vec::new(),
                    composite_key_blooms: Vec::new(),
                    sort_samples: Vec::new(),
                    digest: shuffle.bucket_digest[b].load(Ordering::Relaxed),
                    rows,
                    bytes,
                    has_null_key: false,
                })
            })
            .collect();
        if seen_null_key
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire))
            && let Some(stat) = stats.iter_mut().find(|s| s.rows > 0)
        {
            stat.has_null_key = true;
        }
        if let Some(stat) = stats
            .first_mut()
            .filter(|_| !exchange.filter_keys.is_empty())
        {
            stat.key_ranges = std::mem::take(&mut *shuffle.key_ranges.lock());
        }
        if let Some(stat) = stats
            .first_mut()
            .filter(|_| !exchange.composite_filter_keys.is_empty())
        {
            stat.composite_key_blooms = std::mem::take(&mut *shuffle.composite_key_blooms.lock());
        }
        if let Some(stat) = stats
            .first_mut()
            .filter(|_| !exchange.sort_sample_exprs.is_empty())
            && let Some(sampler) = shuffle.sort_sampler.lock().take()
        {
            stat.sort_samples = sampler.into_samples();
        }
        let observed = std::mem::take(&mut *shuffle.observed_keys.lock());
        (r.map(|val| (val, stats, observed)), finish_wait)
    };
    if let Some(e) = error.into_inner() {
        return Err(e);
    }
    if cancelled.load(Ordering::Acquire) {
        return Err(DistributedError::cancelled("Worker job cancelled"));
    }
    let (value, mut stats, observed) = result.map_err(|e| (*e).clone())?;
    filter_summary.finalize_into_stats(&mut stats, observed);
    let sealed = segment
        .map(|segment| segment.into_inner().finish())
        .transpose()?;
    if let Some(attempt) = exchange.attempt {
        for stat in &mut stats {
            stat.output = Some(crate::distributed::protocol::ChunkRun {
                attempt,
                fragment: producer_worker_id as u32,
                bucket: stat.bucket_id,
                count: chunk_seq[usize::from(stat.bucket_id)].load(Ordering::Relaxed),
            });
        }
    }
    Ok((value, stats, sealed))
}

fn record_shuffle_error(
    slot: &Mutex<Option<DistributedError>>,
    failed: &AtomicBool,
    err: DistributedError,
) {
    slot.lock().get_or_insert(err);
    failed.store(true, Ordering::Release);
}

impl StreamingShuffle<'_> {
    pub(crate) fn needs_reproducible_output(&self) -> bool {
        self.exchange.attempt.is_some() && self.exchange.object_store.is_none()
    }

    /// Committed hash buckets replay by row multiset. Keep order-dependent
    /// partitioners and pipelined exchanges on their single writer.
    pub fn concurrent_writers(&self) -> bool {
        self.needs_reproducible_output()
            && !self.exchange.stream_overlap
            && matches!(self.exchange.partitioning, Partitioning::Hash(..))
    }

    pub fn writer_capacity(&self) -> usize {
        // Allow a chunk per bucket plus staging and encoding space. Actual
        // allocations are still subject to the shared pool's reservations.
        let keys = self
            .membership_words
            .iter()
            .chain(&self.composite_membership_words)
            .fold(0usize, |n, &words| {
                n.saturating_add(words.saturating_mul(8))
            });
        let bytes = self
            .chunk_max_bytes
            .saturating_mul(self.num_buckets.saturating_add(2))
            .saturating_add(keys)
            .saturating_add(
                self.shared_blooms
                    .iter()
                    .filter(|b| !b.is_empty())
                    .count()
                    .saturating_mul(EXACT_REPLAY_KEYS * 8),
            );
        self.pool.available_bytes() / bytes.max(1)
    }

    fn is_remote_bucket(&self, bucket: usize) -> bool {
        if matches!(self.exchange.partitioning, Partitioning::Broadcast) {
            self.exchange.target_addrs.len() > 1 || self.exchange.local_target_idx.is_none()
        } else {
            let owner = self.exchange.bucket_owners[bucket] as usize;
            Some(owner) != self.exchange.local_target_idx
        }
    }

    fn should_column_encode_bucket(&self, bucket: usize) -> bool {
        if self
            .fast_paths
            .is_some_and(|fp| !fp.enabled(FastPath::ShuffleColumnEncoding))
        {
            return false;
        }
        match self.exchange.wire_compression {
            crate::ShuffleWireCompression::Always => true,
            crate::ShuffleWireCompression::Auto => self.is_remote_bucket(bucket),
            crate::ShuffleWireCompression::Never => false,
        }
    }

    fn should_compress_bucket(&self, _bucket: usize) -> bool {
        // Under `Auto`, cross-host TCP relies on zero-trial lightweight column encoding and
        // avoids outer whole-chunk LZ4; outer LZ4 runs only under `Always` (including
        // object-store).
        matches!(
            self.exchange.wire_compression,
            crate::ShuffleWireCompression::Always
        )
    }

    fn emit_frame(
        &self,
        bucket: u16,
        seq: u64,
        bytes: Arc<Vec<u8>>,
    ) -> Result<(), DistributedError> {
        (self.retain)(bucket, seq, bytes)
    }

    pub fn writer(&self) -> DriverShuffleWriter<'_> {
        let mut key_charge =
            MemoryReservation::new(Some(self.pool.clone()), "Shuffle key membership");
        let key_ranges: Vec<KeyRange> = self
            .membership_words
            .iter()
            .map(|&words| {
                let mut range = KeyRange::default();
                if words > 0 && key_charge.try_grow(words * 8).is_ok() {
                    range.words = vec![0; words];
                }
                range
            })
            .collect();
        let observed_keys = self
            .shared_blooms
            .iter()
            .map(|words| {
                (!words.is_empty() && key_charge.try_grow(EXACT_REPLAY_KEYS * 8).is_ok())
                    .then(Vec::new)
            })
            .collect();
        let composite_key_blooms: Vec<KeyRange> = self
            .composite_membership_words
            .iter()
            .map(|&words| {
                let mut range = KeyRange::default();
                if words > 0 && key_charge.try_grow(words * 8).is_ok() {
                    range.words = vec![0; words];
                    range.is_bloom = true;
                }
                range
            })
            .collect();
        let driver_seed = self.next_driver_seed.fetch_add(1, Ordering::Relaxed);
        let sort_sampler = (!self.exchange.sort_sample_exprs.is_empty()).then(|| {
            crate::distributed::range_sort::SortKeySampler::new(
                crate::distributed::range_sort::MAX_SORT_SAMPLES_PER_WORKER,
                ((self.producer_worker_id as u64) << 32) ^ driver_seed,
                self.pool,
            )
        });
        DriverShuffleWriter {
            pending: Vec::new(),
            pending_rows: 0,
            scatter_charge: MemoryReservation::new(
                Some(self.scatter_pool.clone()),
                "Shuffle scatter",
            ),
            scatter_slabs: SharedSlabs::default(),
            scatter_private: 0,
            scatter_col_decoded: Vec::new(),
            scatter_col_sharing: Vec::new(),
            key_ranges,
            observed_keys,
            composite_key_blooms,
            sort_sampler,
            _key_charge: key_charge,
            shuffle: self,
            hash_scratch: None,
            col_selector: column_codec::StickyColumnSelector::default(),
            col_hints: Vec::new(),
            col_reports: Vec::new(),
            chunks: (0..self.num_buckets).map(|_| Chunk::default()).collect(),
            charge: MemoryReservation::new(Some(self.pool.clone()), "Shuffle writer"),
        }
    }
}

impl Drop for StreamingShuffle<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.failed.store(true, Ordering::Release);
        }
    }
}

impl crate::stage::StageShuffleSink for StreamingShuffle<'_> {
    fn concurrent_writers(&self) -> bool {
        StreamingShuffle::concurrent_writers(self)
    }

    fn writer_capacity(&self) -> usize {
        StreamingShuffle::writer_capacity(self)
    }

    fn needs_reproducible_output(&self) -> bool {
        StreamingShuffle::needs_reproducible_output(self)
    }

    fn boxed_writer<'a>(&'a self) -> Box<dyn crate::stage::StageDriverWriter + 'a> {
        Box::new(self.writer())
    }
}
