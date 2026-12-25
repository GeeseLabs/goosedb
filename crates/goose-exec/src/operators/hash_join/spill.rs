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

//! Two-level radix-partitioned Grace Hash Join spill (`Inner`, `Left`, `Right`, `Full`,
//! `LeftSemi`, `LeftAnti`, `RightSemi`, `LeftMark`, `LeftMarkIn`, `Single`) backed by
//! [`crate::primitives::radix_scatter`] with 64B write-combining scatter, `P1=64 -> P2=4..=64`
//! orthogonal radix levels, and `Chao1` / `max_key_freq` extreme-skew chunked fallback.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use fastant::Instant;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;
use goose_vector::SpillRuntime;
use goose_vector::Vector;
use parking_lot::Mutex;
use parking_lot::RwLock;

use super::HashJoinTable;
use super::JoinKeys;
use super::JoinProbeScratch;
use super::NULL_ROW_SENTINEL;
use super::ProbeSpec;
use super::assemble::projected_batch;
use super::assemble::take_with_null_sentinel;
use super::lookup::Lookup;
use super::lookup::equal_value;
use crate::config::FastPathSwitches;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::operators::exchange::KeyPrograms;
use crate::operators::exchange::PreparedFilter;
use crate::primitives::radix_scatter::MAX_RADIX_DEPTH;
use crate::primitives::radix_scatter::RadixIndexScatter;
use crate::primitives::radix_scatter::SkewDecision;
use crate::primitives::radix_scatter::SkewDetector;
use crate::primitives::radix_scatter::SkewReport;
use crate::primitives::radix_scatter::choose_level1_fanout;
use crate::spill_arbiter::CheckCancelled;
use crate::spill_arbiter::SpillWork;
use crate::spill_buffer::spill_decode_scratch;
use crate::spill_buffer::spill_working_bytes;
/// Fallback input bytes packed into one chunked-join table when neither a memory pool nor host
/// memory capacity is available.
const UNPOOLED_CHUNK_BYTES: usize = 64 << 20;

/// Global build-side facts accumulated across all radix partitions for spilled subquery joins
/// (`LeftMarkIn` uncorrelated three-valued NULL semantics).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SubqueryGraceFacts {
    /// True when the entire build side across all partitions contained zero active rows.
    pub build_is_empty: bool,
    /// True when any build row across any partition carried a `NULL` membership key.
    pub build_has_null: bool,
}

#[inline]
pub(crate) fn is_subquery_join(join_type: JoinType) -> bool {
    matches!(
        join_type,
        JoinType::LeftMark | JoinType::LeftMarkIn | JoinType::Single
    )
}

/// Returns the key slice used to radix-partition a Grace join.
///
/// For correlated `LeftMarkIn` (`keys.len() >= 2`), partitioning uses only the leading
/// correlation domain keys (`keys[..keys.len() - 1]`) so every build row in a probe row's
/// correlated domain—including rows whose membership key is `NULL`—lands in the same
/// partition. All other join types partition on the full key list.
pub fn grace_partition_keys(join_type: JoinType, keys: &[Expr]) -> &[Expr] {
    if join_type == JoinType::LeftMarkIn && keys.len() >= 2 {
        &keys[..keys.len() - 1]
    } else {
        keys
    }
}

fn vector_has_null(vec: &Vector) -> bool {
    match vec {
        Vector::Flat(f) => f.nulls().is_some_and(|bm| bm.count_ones() < f.len()),
        Vector::Constant(c) => c.len > 0 && c.value().is_null(),
        Vector::Dictionary(d) => {
            if d.nulls
                .as_ref()
                .is_some_and(|bm| bm.count_ones() < d.indices.len())
            {
                return true;
            }
            if let Some(vnulls) = d.values.nulls() {
                for (i, &idx) in d.indices.iter().enumerate() {
                    if d.nulls.as_ref().is_none_or(|bm| bm.is_set(i))
                        && !vnulls.is_set(idx as usize)
                    {
                        return true;
                    }
                }
            }
            false
        }
    }
}

fn unpooled_chunk_bytes() -> usize {
    match goose_ir::GlobalContext::current().memory_capacity_bytes() {
        Some(capacity) => (capacity / 64)
            .clamp(8 << 20, 128 << 20)
            .min((capacity / 4).max(1)),
        None => UNPOOLED_CHUNK_BYTES,
    }
}

#[inline]
pub fn check_cancelled(
    cancelled: Option<&AtomicBool>,
    parent_cancelled: Option<&AtomicBool>,
) -> exn::Result<(), ExecError> {
    if goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
        || cancelled.is_some_and(|c| c.load(Ordering::Relaxed))
        || parent_cancelled.is_some_and(|c| c.load(Ordering::Relaxed))
    {
        return Err(exn::Exn::new(ExecError::cancelled("Query cancelled")));
    }
    Ok(())
}

/// Returns whether a hash join supports Grace hash spill.
///
/// Requires non-empty equijoin keys, a hash-partitionable join type (all standard joins plus
/// `LeftMark`, `LeftMarkIn`, and `Single`, excluding `Cross`), and hash-compatible coerced
/// key types on every join pair so build and probe rows with equal keys always map to the
/// same radix partition.
///
/// Uncorrelated `LeftMarkIn` (`on.len() == 1`) with a `residual_filter` is explicitly
/// excluded because a residual predicate can reference non-key columns and interact with
/// `NULL` build rows across partitions, breaking hash-partitioned three-valued semantics.
pub fn can_grace_spill(
    join_type: JoinType,
    on: &[(Expr, Expr)],
    residual_filter: Option<&Expr>,
    left_schema: &Schema,
    right_schema: &Schema,
    probe_keys: &[Expr],
    build_keys: &[Expr],
) -> bool {
    if on.is_empty()
        || (join_type == JoinType::LeftMarkIn && on.len() == 1 && residual_filter.is_some())
        || !matches!(
            join_type,
            JoinType::Inner
                | JoinType::Left
                | JoinType::Right
                | JoinType::Full
                | JoinType::LeftSemi
                | JoinType::LeftAnti
                | JoinType::RightSemi
                | JoinType::LeftMark
                | JoinType::LeftMarkIn
                | JoinType::Single
        )
    {
        return false;
    }
    probe_keys.iter().zip(build_keys).all(|(pk, bk)| {
        match (pk.data_type(left_schema), bk.data_type(right_schema)) {
            (Ok(lt), Ok(rt)) => {
                lt == rt
                    || lt.is_decimal_float_pair(&rt)
                    || matches!((lt, rt), (DataType::Decimal(..), DataType::Decimal(..)))
            }
            _ => false,
        }
    })
}

fn ensure_subquery_spill_supported(params: &GraceJoinParams<'_>) -> exn::Result<(), ExecError> {
    if params.join_type == JoinType::LeftMarkIn
        && params.build_keys.len() == 1
        && params.residual_filter.is_some()
    {
        exn::bail!(ExecError::internal(
            "Uncorrelated LeftMarkIn with residual filter cannot use Grace hash spill"
        ));
    }
    Ok(())
}

#[cfg(feature = "test-utils")]
static LEVEL2_IN_MEMORY_JOINS: AtomicUsize = AtomicUsize::new(0);

#[cfg(feature = "test-utils")]
pub fn reset_level2_in_memory_join_count() {
    LEVEL2_IN_MEMORY_JOINS.store(0, Ordering::SeqCst);
}

#[cfg(feature = "test-utils")]
pub fn level2_in_memory_join_count() -> usize {
    LEVEL2_IN_MEMORY_JOINS.load(Ordering::SeqCst)
}

/// Observed only while partitioning a spilled build. The range becomes usable
/// once every writer has finished, including batches retained before the spill.
pub struct SpillKeyRange {
    key: usize,
    target: Field,
    low: AtomicI64,
    high: AtomicI64,
}

impl SpillKeyRange {
    pub fn new(key: usize, target: &Field, build_type: &DataType) -> Option<Arc<Self>> {
        if target.data_type != *build_type
            || !matches!(
                build_type,
                DataType::Int32 | DataType::Int64 | DataType::Date32 | DataType::TimestampMicros
            )
        {
            return None;
        }
        Some(Arc::new(Self {
            key,
            target: target.clone(),
            low: AtomicI64::new(i64::MAX),
            high: AtomicI64::new(i64::MIN),
        }))
    }

    fn observe(&self, vector: &Vector) {
        fn bounds<T: Copy + Into<i64>>(values: &[T]) -> Option<(i64, i64)> {
            let (first, rest) = values.split_first()?;
            Some(
                rest.iter()
                    .fold(((*first).into(), (*first).into()), |(lo, hi), &v| {
                        (lo.min(v.into()), hi.max(v.into()))
                    }),
            )
        }
        // Including physical values under nulls or unreferenced dictionary
        // entries can widen an advisory range, and can never exclude a match.
        let limits = match vector {
            Vector::Dictionary(d) => return self.observe(&d.values.to_vector()),
            Vector::Flat(FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. }) => {
                bounds(values)
            }
            Vector::Flat(
                FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. },
            ) => bounds(values),
            Vector::Constant(c) => match c.value() {
                goose_ir::ScalarValue::Int32(v) | goose_ir::ScalarValue::Date32(v) => {
                    Some((i64::from(*v), i64::from(*v)))
                }
                goose_ir::ScalarValue::Int64(v) | goose_ir::ScalarValue::TimestampMicros(v) => {
                    Some((*v, *v))
                }
                _ => None,
            },
            _ => unreachable!("key type checked when building the filter"),
        };
        if let Some((lo, hi)) = limits {
            self.low.fetch_min(lo, Ordering::Relaxed);
            self.high.fetch_max(hi, Ordering::Relaxed);
        }
    }

    pub fn finish(&self, join_id: u64) -> RuntimeFilter {
        let (lo, hi) = (
            self.low.load(Ordering::Relaxed),
            self.high.load(Ordering::Relaxed),
        );
        let rf = if lo > hi {
            RuntimeFilter::empty_for_type(self.target.name.as_str(), &self.target.data_type)
        } else {
            RuntimeFilter::from_int_domain(
                self.target.name.as_str(),
                &self.target.data_type,
                lo,
                hi,
                None,
                1.,
            )
            .expect("SpillKeyRange only tracks integer-domain join keys")
        };
        rf.with_producer_join_id(join_id).advisory()
    }
}

fn partition_scratch(rows: usize, parts: usize) -> usize {
    rows.saturating_mul(size_of::<u64>() + size_of::<u32>())
        .saturating_add(parts.saturating_mul(size_of::<usize>() + size_of::<Vec<u32>>()))
}

#[cfg(feature = "test-utils")]
pub fn partition_batch_by_exprs(
    batch: &RowVector,
    keys: (&KeyPrograms, &[Expr]),
    seed: u64,
    filter: Option<&SpillKeyRange>,
    parts: usize,
) -> exn::Result<Vec<Vec<u32>>, ExecError> {
    let (buckets, _) = partition_batch_by_exprs_observed(batch, keys, seed, filter, parts, None)?;
    Ok(buckets)
}

fn partition_batch_by_exprs_observed(
    batch: &RowVector,
    keys: (&KeyPrograms, &[Expr]),
    seed: u64,
    filter: Option<&SpillKeyRange>,
    parts: usize,
    skew: Option<&mut SkewDetector>,
) -> exn::Result<(Vec<Vec<u32>>, bool), ExecError> {
    let n = batch.num_rows;
    let key_vecs = keys.0.eval(keys.1, batch)?;
    if let Some(filter) = filter {
        filter.observe(&key_vecs[filter.key]);
    }
    let saw_null_last = key_vecs.last().is_some_and(vector_has_null);
    let mut hash_buf = vec![0; n];
    for (ki, kv) in key_vecs.iter().enumerate() {
        goose_function::hash_key_column(kv, &mut hash_buf, ki, key_vecs.len());
    }
    let mut scatter = RadixIndexScatter::new(parts);
    let buckets = scatter.scatter(&hash_buf, seed as u8, skew);
    Ok((buckets, saw_null_last))
}

/// Coalesce the radix slices of one partition into frames of about this many rows.
const STAGE_ROWS: usize = 2048;
/// Upper bound on the rows staged for one partition, in bytes.
const STAGE_BYTES: usize = 512 << 10;

/// One radix partition's spill file and the slices not yet written to it.
///
/// A 64-way split leaves about 64 rows of a 4,096-row batch in each partition,
/// and a recursive split leaves about one. Writing each slice as its own frame
/// multiplies frame headers and index entries, so slices accumulate until they
/// fill a frame. A pool charges the staged rows, and the partitions of one writer
/// set stage at most an eighth of its limit. A refused charge writes at once.
pub struct StagedSpillPartition {
    pub(crate) writer: Option<Box<dyn SpillFileWriter>>,
    staged: Vec<RowVector>,
    staged_rows: usize,
    staged_bytes: usize,
    byte_target: usize,
    rows: usize,
    reservation: MemoryReservation,
}

/// Writes one coalesced frame, opening the partition's file on first use.
pub(crate) type WriteFrame<'a> =
    dyn FnMut(&mut Option<Box<dyn SpillFileWriter>>, &RowVector) -> exn::Result<(), ExecError> + 'a;

impl StagedSpillPartition {
    pub fn new(pool: Option<Arc<MemoryPool>>, parts: usize, label: &'static str) -> Self {
        let byte_target = pool.as_deref().map_or(STAGE_BYTES, |pool| {
            (pool.limit_bytes() / parts.max(1) / 8).min(STAGE_BYTES)
        });
        Self {
            writer: None,
            staged: Vec::new(),
            staged_rows: 0,
            staged_bytes: 0,
            byte_target,
            rows: 0,
            reservation: MemoryReservation::new(pool, label),
        }
    }

    /// Rows routed to this partition, staged or written.
    pub(crate) fn rows(&self) -> usize {
        self.rows
    }

    /// Stages `rows`. A full frame, a refused charge or `direct` writes them
    /// together with the rows staged before them, preserving their order.
    pub fn push(
        &mut self,
        rows: RowVector,
        direct: bool,
        write: &mut WriteFrame<'_>,
    ) -> exn::Result<(), ExecError> {
        let bytes = rows.approx_memory_bytes();
        let charged = !direct
            && self.has_staging_headroom(bytes)
            && match self.reservation.try_grow(bytes) {
                Ok(()) => true,
                Err(err) if err.code == ErrorCode::MemoryLimitExceeded => false,
                Err(err) => return Err(err),
            };
        self.rows += rows.num_rows;
        self.staged_rows += rows.num_rows;
        self.staged.push(rows);
        if charged {
            self.staged_bytes += bytes;
            if self.staged_rows < STAGE_ROWS && self.staged_bytes < self.byte_target {
                return Ok(());
            }
        }
        self.flush(write)
    }

    /// Staging is opportunistic: it borrows up to `limit / 8` across all partitions
    /// while leaving at least a quarter of the query pool free, so radix slices coalesce
    /// into full frames during spills without crowding out operator state.
    fn has_staging_headroom(&self, bytes: usize) -> bool {
        self.reservation.pool().is_none_or(|pool| {
            !pool.is_bounded()
                || pool.available_bytes().saturating_sub(bytes) >= pool.limit_bytes() / 4
        })
    }

    /// Writes the staged rows as one frame and releases their charge.
    pub fn flush(&mut self, write: &mut WriteFrame<'_>) -> exn::Result<(), ExecError> {
        let mut staged = std::mem::take(&mut self.staged);
        self.staged_rows = 0;
        self.staged_bytes = 0;
        let frame = match staged.len() {
            0 => Ok(None),
            1 => Ok(staged.pop()),
            _ => RowVector::concat(Arc::clone(&staged[0].schema), &staged)
                .map(Some)
                .map_err(ExecError::from_vector),
        };
        drop(staged);
        let result = frame.and_then(|frame| match frame {
            Some(frame) => write(&mut self.writer, &frame),
            None => Ok(()),
        });
        self.reservation.clear();
        result
    }
}

/// A sealed partition and the number of rows written to it.
type CountedPartition = (Option<Box<dyn SpillFileReader>>, usize);

/// Thread-safe radix spill writer set for one side (build or probe) of a Grace join.
pub struct GracePartitionWriters {
    tag_prefix: &'static str,
    pub key_exprs: JoinKeys,
    pub compiled: std::sync::OnceLock<KeyPrograms>,
    pub pool: Option<Arc<MemoryPool>>,
    spill_runtime: Arc<dyn SpillRuntime>,
    metrics: Arc<OperatorMetrics>,
    pub writers: Vec<Mutex<StagedSpillPartition>>,
    pub seed: u64,
    pub computed_retry_gate: RwLock<()>,
    pub publishing_scratch: RwLock<()>,
    pub first_partition: AtomicUsize,
    drivers: usize,
    filter: Option<Arc<SpillKeyRange>>,
    total_rows: AtomicUsize,
    saw_null_last_key: AtomicBool,
    skew: Mutex<SkewDetector>,
}

impl GracePartitionWriters {
    pub fn new(
        tag_prefix: &'static str,
        key_exprs: impl Into<JoinKeys>,
        spill_runtime: Arc<dyn SpillRuntime>,
        metrics: Arc<OperatorMetrics>,
        seed: u64,
        parts: usize,
    ) -> Self {
        Self {
            tag_prefix,
            key_exprs: key_exprs.into(),
            compiled: Default::default(),
            pool: None,
            spill_runtime,
            metrics,
            writers: Self::partitions(None, parts),
            seed,
            computed_retry_gate: RwLock::new(()),
            publishing_scratch: RwLock::new(()),
            first_partition: AtomicUsize::new(0),
            drivers: 1,
            filter: None,
            total_rows: AtomicUsize::new(0),
            saw_null_last_key: AtomicBool::new(false),
            skew: Mutex::new(SkewDetector::new()),
        }
    }

    /// Total active rows routed through this writer set across all partitions.
    #[cfg(feature = "test-utils")]
    pub fn observed_rows(&self) -> usize {
        self.total_rows.load(Ordering::Acquire)
    }

    /// Whether any active row routed through this writer set had a `NULL` last key column.
    #[cfg(feature = "test-utils")]
    pub fn observed_null_key(&self) -> bool {
        self.saw_null_last_key.load(Ordering::Acquire)
    }

    /// Global empty/NULL membership facts for spilled uncorrelated `LeftMarkIn` builds.
    #[cfg(feature = "test-utils")]
    pub fn subquery_facts(&self) -> SubqueryGraceFacts {
        SubqueryGraceFacts {
            build_is_empty: self.observed_rows() == 0,
            build_has_null: self.observed_null_key(),
        }
    }

    /// Snapshot of deterministic `Chao1` / `max_key_freq` skew statistics across written rows.
    pub fn skew_report(&self) -> SkewReport {
        self.skew.lock().report()
    }

    fn partitions(pool: Option<Arc<MemoryPool>>, parts: usize) -> Vec<Mutex<StagedSpillPartition>> {
        (0..parts)
            .map(|_| {
                Mutex::new(StagedSpillPartition::new(
                    pool.clone(),
                    parts,
                    "GraceSpillStaging",
                ))
            })
            .collect()
    }

    /// Charges rows staged for coalescing to `pool`. Call before the first write.
    pub fn with_memory_pool(mut self, pool: Option<Arc<MemoryPool>>) -> Self {
        self.pool = pool.clone();
        self.writers = Self::partitions(pool, self.writers.len());
        self
    }

    pub fn with_drivers(mut self, drivers: usize) -> Self {
        self.drivers = drivers.max(1);
        self
    }

    pub fn min_slice_scratch(&self) -> usize {
        partition_scratch(1, self.writers.len()).saturating_add(size_of::<u32>())
    }

    #[cfg(feature = "test-utils")]
    pub fn write_batch(&self, batch: RowVector) -> exn::Result<(), ExecError> {
        self.write_batch_checking(batch, &|| check_cancelled(None, None))
    }

    pub fn write_batch_checking(
        &self,
        batch: RowVector,
        check: CheckCancelled<'_>,
    ) -> exn::Result<(), ExecError> {
        let mut scratch = MemoryReservation::new(self.pool.clone(), "Grace partition scratch");
        self.write_batch_with_budget(batch, check, &mut scratch)
    }

    fn write_frame(
        &self,
        slot: &mut Option<Box<dyn SpillFileWriter>>,
        part: usize,
        frame: &RowVector,
        work: Option<&mut SpillWork>,
    ) -> exn::Result<(), ExecError> {
        let before = work
            .as_ref()
            .and(slot.as_ref())
            .map_or(0, |w| w.retained_bytes());
        if slot.is_none() {
            let tag = format!("{}_d{}_p{}", self.tag_prefix, self.seed, part);
            let w = self
                .spill_runtime
                .create_spill_file(&tag)
                .map_err(ExecError::from_io)?;
            self.metrics.add_spill_files(1);
            *slot = Some(w);
        }
        let writer = slot.as_mut().expect("spill writer initialized");
        let written = writer
            .write_streaming_batch(frame)
            .map_err(ExecError::from_io)?;
        self.metrics.add_spilled_bytes(written);
        if let Some(work) = work {
            work.record(written, before, writer.retained_bytes())?;
        }
        Ok(())
    }

    pub fn keys(&self, batch: &RowVector) -> &KeyPrograms {
        self.compiled.get_or_init(|| {
            KeyPrograms::new(&self.key_exprs, &batch.schema).with_pool(self.pool.as_ref())
        })
    }

    pub(crate) fn computed_keys(&self) -> bool {
        self.key_exprs
            .iter()
            .any(|e| !matches!(e, Expr::Column { .. }))
    }

    // Validate in key order before switching to slice-major hashing. A key
    // with competing errors of its own must stay whole.
    pub fn validate_key(
        &self,
        batch: &RowVector,
        i: usize,
        key: &Expr,
        check: CheckCancelled<'_>,
    ) -> exn::Result<(), ExecError> {
        let pool = self.pool.as_ref();
        let ops = crate::operators::sort::count_fallible_ops(key, &batch.schema);
        if ops == 0 {
            return Ok(());
        }
        let mut start = 0;
        let mut len = batch.num_rows;
        while start < batch.num_rows {
            check()?;
            len = len.min(batch.num_rows - start);
            let (slice, _charge) =
                match crate::operators::sort::spill_slice(batch, start, len, pool) {
                    Err(err) if len > 1 && err.code == ErrorCode::MemoryLimitExceeded => {
                        len = len.div_ceil(2);
                        continue;
                    }
                    other => other?,
                };
            let _scope = pool.and_then(MemoryPool::enter_eval_memory_scope);
            match self.keys(batch).eval_one(i, key, &slice) {
                Err(err) if ops == 1 && len > 1 && err.code == ErrorCode::MemoryLimitExceeded => {
                    len = len.div_ceil(2);
                }
                Err(err) => return Err(err),
                Ok(_) => start += len,
            }
        }
        Ok(())
    }

    // Check earlier keys across every buffered batch before switching to
    // batch-major (possibly parallel) partitioning.
    pub(crate) fn validate_batches<'a>(
        &self,
        batches: impl Iterator<Item = &'a RowVector> + Clone,
        check: CheckCancelled<'_>,
    ) -> exn::Result<(), ExecError> {
        // Even an infallible last key may need matcher admission. Only
        // the final key itself can wait for ordinary partition evaluation.
        let Some((_, prefix)) = self.key_exprs.split_last() else {
            return Ok(());
        };
        for (i, key) in prefix.iter().enumerate() {
            if matches!(key, Expr::Column { .. }) {
                continue;
            }
            for batch in batches.clone() {
                self.validate_key(batch, i, key, check)?;
            }
        }
        Ok(())
    }

    pub fn write_batch_with_budget(
        &self,
        batch: RowVector,
        check: CheckCancelled<'_>,
        scratch: &mut MemoryReservation,
    ) -> exn::Result<(), ExecError> {
        self.write_partitions(batch, None, check, scratch, None)
    }

    /// A forced spill (`work`) must return memory, so it writes its slices at once.
    pub fn write_partitions(
        &self,
        batch: RowVector,
        mut work: Option<&mut SpillWork>,
        check: CheckCancelled<'_>,
        scratch: &mut MemoryReservation,
        mut wait_for_drain: Option<CheckCancelled<'_>>,
    ) -> exn::Result<(), ExecError> {
        let batch = batch.compact();
        if batch.num_rows == 0 {
            return Ok(());
        }
        let t0 = Instant::now();
        let pool = self.pool.as_ref().filter(|p| p.is_bounded());
        let keys = self.keys(&batch);
        let parts = self.writers.len();
        let base = scratch.bytes();
        let broadcast = batch
            .columns
            .iter()
            .any(|col| matches!(col, Vector::Constant(_)) && col.data_type().is_variable_width());
        let mut start = 0;
        let mut step = batch.num_rows;
        let mut validated = false;
        let computed = pool.is_some() && self.computed_keys();
        let mut retry = false;
        while start < batch.num_rows {
            check()?;
            let mut len = if retry {
                1
            } else {
                step.min(batch.num_rows - start)
            };
            if let Some(pool) = pool {
                // Leave room for sibling writers and the next scan morsel.
                let budget = (pool.available_bytes() / self.drivers.saturating_add(2))
                    .max(self.min_slice_scratch());
                let per_row = size_of::<u64>() + size_of::<u32>() * (1 + usize::from(broadcast));
                let rows = budget.saturating_sub(partition_scratch(0, parts)) / per_row;
                len = len.min(rows.max(1));
            }
            let mut attempt = || -> exn::Result<_, ExecError> {
                if len < batch.num_rows && !validated {
                    if self
                        .key_exprs
                        .iter()
                        .map(|key| crate::operators::sort::count_fallible_ops(key, &batch.schema))
                        .sum::<usize>()
                        > 1
                    {
                        for (i, key) in self.key_exprs.iter().enumerate() {
                            self.validate_key(&batch, i, key, check)?;
                        }
                    }
                    validated = true;
                }
                let slice = crate::operators::sort::spill_slice_with_budget(
                    &batch,
                    start,
                    len,
                    scratch,
                    partition_scratch(len, parts),
                )?;
                let _scope = pool.and_then(MemoryPool::enter_eval_memory_scope);
                let mut local_skew = SkewDetector::new();
                let (buckets, saw_null_last) = partition_batch_by_exprs_observed(
                    &slice,
                    (keys, &self.key_exprs),
                    self.seed,
                    self.filter.as_deref(),
                    parts,
                    Some(&mut local_skew),
                )?;
                if saw_null_last {
                    self.saw_null_last_key.store(true, Ordering::Release);
                }
                if local_skew.total_rows() > 0 {
                    self.skew.lock().merge_from(&local_skew);
                }
                Ok((slice, buckets))
            };
            // Lock order is retry gate -> publication. Register a successful
            // slice before releasing the gate. Publishers never reacquire it,
            // and neither writer callbacks nor drain waits run under it.
            let result = {
                let _exclusive = retry.then(|| self.computed_retry_gate.write());
                let _shared = (computed && !retry).then(|| self.computed_retry_gate.read());
                if retry {
                    // No new publisher can enter while this attempt is exclusive.
                    drop(self.publishing_scratch.write());
                    check()?;
                }
                match attempt() {
                    Ok((slice, buckets)) => {
                        // Only bucket storage and any shared broadcast indices
                        // survive partitioning. Preserve the worker's permit.
                        let retired = len * size_of::<u64>() + parts * size_of::<usize>();
                        scratch.shrink(retired.min(scratch.bytes() - base));
                        Ok((
                            slice,
                            buckets,
                            computed.then(|| self.publishing_scratch.read()),
                        ))
                    }
                    Err(err) => {
                        scratch.shrink(scratch.bytes() - base);
                        Err(err)
                    }
                }
            };
            // Only the unpublished slice may retry. A writer error can
            // follow partial publication and must remain terminal.
            match result {
                Ok((slice, buckets, publication)) => {
                    let slice_rows = slice.num_rows;
                    let written = self.write_buckets(slice, buckets, work.as_deref_mut());
                    scratch.shrink(scratch.bytes() - base);
                    drop(publication);
                    written?;
                    self.total_rows.fetch_add(slice_rows, Ordering::Release);
                    retry = false;
                    start += len;
                }
                Err(e) if pool.is_some() && e.code == ErrorCode::MemoryLimitExceeded => {
                    if len > 1 {
                        step = len.div_ceil(2);
                    } else if let Some(wait) = wait_for_drain.take() {
                        wait()?;
                    } else if computed && !retry {
                        retry = true;
                    } else {
                        return Err(e);
                    }
                }
                Err(e) => return Err(e),
            }
        }
        self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        Ok(())
    }

    fn write_buckets(
        &self,
        batch: RowVector,
        buckets: Vec<Vec<u32>>,
        mut work: Option<&mut SpillWork>,
    ) -> exn::Result<(), ExecError> {
        // Drivers enter the partition writers at different points to avoid a convoy on shard 0.
        let first = self.first_partition.fetch_add(1, Ordering::Relaxed) % buckets.len();
        let direct = work.is_some();
        for (part, rows) in buckets
            .iter()
            .enumerate()
            .skip(first)
            .chain(buckets.iter().enumerate().take(first))
        {
            if rows.is_empty() {
                continue;
            }
            let sub = if rows.len() == batch.num_rows {
                batch.clone()
            } else {
                batch.take(rows)
            };
            self.writers[part]
                .lock()
                .push(sub, direct, &mut |slot, frame| {
                    self.write_frame(slot, part, frame, work.as_deref_mut())
                })?;
        }
        Ok(())
    }

    pub fn finish(self) -> exn::Result<Vec<Option<Box<dyn SpillFileReader>>>, ExecError> {
        Ok(self
            .finish_counted()?
            .into_iter()
            .map(|(reader, _)| reader)
            .collect())
    }

    /// Writes the staged rows and seals every partition, also returning its row count.
    pub fn finish_counted(mut self) -> exn::Result<Vec<CountedPartition>, ExecError> {
        let slots = std::mem::take(&mut self.writers);
        let mut readers = Vec::with_capacity(slots.len());
        for (part, slot) in slots.into_iter().enumerate() {
            let mut slot = slot.into_inner();
            slot.flush(&mut |writer, frame| self.write_frame(writer, part, frame, None))?;
            let reader = slot
                .writer
                .take()
                .map(|writer| writer.finish().map_err(ExecError::from_io))
                .transpose()?;
            readers.push((reader, slot.rows()));
        }
        Ok(readers)
    }
}

enum CollectorState {
    InMemory {
        batches: Vec<RowVector>,
        seen_allocs: goose_ir::hash::TableSet<usize>,
        reservation: MemoryReservation,
        scratch: MemoryReservation,
    },
    Spilled,
    Failed(ExecError),
}

impl CollectorState {
    fn check_live(&self) -> exn::Result<(), ExecError> {
        match self {
            Self::Failed(error) => Err(exn::Exn::new(error.clone())),
            _ => Ok(()),
        }
    }
}

/// Outcome of collecting the build side through [`GraceBuildCollector`].
pub enum GraceBuildOutcome {
    InMemory {
        batches: Vec<RowVector>,
        writers: Box<GracePartitionWriters>,
        reservation: MemoryReservation,
        scratch: MemoryReservation,
    },
    Spilled(Vec<Option<Box<dyn SpillFileReader>>>),
}

/// Streaming build-side collector that stays in RAM when within `MemoryPool` and transitions
/// smoothly into 16-way radix spill files the moment the build side exceeds memory.
pub struct GraceBuildCollector {
    spilled: AtomicBool,
    state: Mutex<CollectorState>,
    // Arbitration must observe the old charge released; new input may write concurrently.
    drain: Mutex<()>,
    pub writers: GracePartitionWriters,
}

impl crate::spill_arbiter::SpillConsumer for GraceBuildCollector {
    fn reclaimable_bytes(&self) -> usize {
        let _drain = self.drain.lock();
        match &*self.state.lock() {
            CollectorState::InMemory {
                batches,
                reservation,
                ..
            } => reservation.releasable_batch_bytes(batches),
            CollectorState::Spilled | CollectorState::Failed(_) => 0,
        }
    }
    fn spill(&self, work: &mut SpillWork) -> exn::Result<usize, ExecError> {
        let check = work.cancellation();
        self.spill_buffered(Some(work), None, check)
    }
}

impl GraceBuildCollector {
    pub fn new(
        build_keys: impl Into<JoinKeys>,
        spill_runtime: Arc<dyn SpillRuntime>,
        metrics: Arc<OperatorMetrics>,
        memory_pool: Option<Arc<MemoryPool>>,
        volume: usize,
        drivers: usize,
    ) -> Self {
        let parts = choose_level1_fanout(volume, memory_pool.as_deref(), drivers);
        Self {
            spilled: AtomicBool::new(false),
            drain: Mutex::new(()),
            state: Mutex::new(CollectorState::InMemory {
                batches: Vec::new(),
                seen_allocs: goose_ir::hash::TableSet::default(),
                reservation: MemoryReservation::new(memory_pool.clone(), "HashJoinBuildCollect"),
                scratch: MemoryReservation::new(memory_pool.clone(), "Grace partition scratch"),
            }),
            writers: GracePartitionWriters::new(
                "grace_build",
                build_keys,
                spill_runtime,
                metrics,
                0,
                parts,
            )
            .with_memory_pool(memory_pool)
            .with_drivers(drivers),
        }
    }

    /// Global empty/NULL membership facts observed across spilled build rows.
    #[cfg(feature = "test-utils")]
    pub fn subquery_facts(&self) -> SubqueryGraceFacts {
        self.writers.subquery_facts()
    }

    /// Snapshot of deterministic `Chao1` / `max_key_freq` skew statistics on spilled rows.
    #[cfg(feature = "test-utils")]
    pub fn skew_report(&self) -> SkewReport {
        self.writers.skew_report()
    }

    pub(crate) fn with_spill_filter(mut self, filter: Option<Arc<SpillKeyRange>>) -> Self {
        self.writers.filter = filter;
        self
    }

    pub fn write_spilled_batch(
        &self,
        batch: RowVector,
        work: Option<&mut SpillWork>,
        check: CheckCancelled<'_>,
        drain_scratch: Option<&mut MemoryReservation>,
    ) -> exn::Result<(), ExecError> {
        self.state.lock().check_live()?;
        let wait = || {
            drop(self.drain.lock());
            self.state.lock().check_live()
        };
        let concurrent = drain_scratch.is_none() && self.drain.is_locked();
        let mut local =
            MemoryReservation::new(self.writers.pool.clone(), "Grace partition scratch");
        let result = self.writers.write_partitions(
            batch,
            work,
            check,
            drain_scratch.unwrap_or(&mut local),
            concurrent.then_some(&wait as CheckCancelled<'_>),
        );
        let mut state = self.state.lock();
        state.check_live()?;
        if let Err(error) = result {
            *state = CollectorState::Failed((*error).clone());
            return Err(error);
        }
        Ok(())
    }

    #[cfg(feature = "test-utils")]
    pub fn ingest_batch(&self, batch: RowVector) -> exn::Result<(), ExecError> {
        self.ingest_batch_checking(batch, 0, &|| check_cancelled(None, None))
    }

    pub fn ingest_batch_checking(
        &self,
        batch: RowVector,
        input_overhead: usize,
        check: CheckCancelled<'_>,
    ) -> exn::Result<(), ExecError> {
        let batch = batch.compact();
        if batch.num_rows == 0 {
            return self.state.lock().check_live();
        }
        if self.spilled.load(Ordering::Acquire) {
            return self.write_spilled_batch(batch, None, check, None);
        }
        // The first spill must not compile a matcher against an already full pool.
        if self.writers.computed_keys() {
            self.writers.keys(&batch).prepare(&self.writers.key_exprs)?;
        }
        // Visiting nested dictionary buffers can be expensive. Collect their unique sizes
        // outside the lock; only publication and deduplication across batches must serialize.
        let mut allocations = Vec::new();
        batch.visit_allocations(|id, bytes| allocations.push((id, bytes)));
        allocations.sort_unstable_by_key(|entry| entry.0);
        allocations.dedup_by_key(|entry| entry.0);
        let mut guard = self.state.lock();
        match &mut *guard {
            CollectorState::Failed(error) => return Err(exn::Exn::new(error.clone())),
            CollectorState::Spilled => {
                drop(guard);
                return self.write_spilled_batch(batch, None, check, None);
            }
            CollectorState::InMemory {
                batches,
                seen_allocs,
                reservation,
                scratch,
            } => {
                let mut bytes = std::mem::size_of::<RowVector>().saturating_add(
                    batch
                        .columns
                        .capacity()
                        .saturating_mul(std::mem::size_of::<Vector>()),
                );
                allocations.retain(|(id, _)| !seen_allocs.contains(id));
                for (_, size) in &allocations {
                    bytes = bytes.saturating_add(*size);
                }
                // Leave room for a Boolean matcher result and DAG bookkeeping.
                let headroom = if self.writers.computed_keys() {
                    batch
                        .num_rows
                        .div_ceil(8)
                        .saturating_mul(2)
                        .saturating_add(4096)
                } else {
                    0
                };
                // The scan may need more than its prepaid decoder slot. Allow
                // sibling drivers the same excess while retaining this batch.
                let headroom = headroom.saturating_add(
                    input_overhead
                        .saturating_add(self.writers.min_slice_scratch())
                        .saturating_mul(self.writers.drivers),
                );
                let keep =
                    if batches.is_empty() && reservation.pool().is_some_and(|p| p.is_bounded()) {
                        self.writers.min_slice_scratch()
                    } else {
                        0
                    };
                match reservation.try_grow(bytes.saturating_add(headroom).saturating_add(keep)) {
                    Ok(()) => {
                        scratch.take_charge(reservation, keep)?;
                        reservation.shrink(headroom);
                        seen_allocs.extend(allocations.into_iter().map(|(id, _)| id));
                        batches.push(batch);
                        return Ok(());
                    }
                    Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {}
                    Err(err) => return Err(err),
                }
            }
        }
        drop(guard);
        self.spill_buffered(None, Some(&batch), check)?;
        self.write_spilled_batch(batch, None, check, None)
    }

    /// Move the retained build input to its existing partition writers. Wait for any
    /// concurrent transition to finish releasing its input reservations.
    pub fn spill_buffered(
        &self,
        mut work: Option<&mut SpillWork>,
        pending: Option<&RowVector>,
        check: CheckCancelled<'_>,
    ) -> exn::Result<usize, ExecError> {
        let _drain = self.drain.lock();
        let mut guard = self.state.lock();
        guard.check_live()?;
        let CollectorState::InMemory {
            batches,
            mut reservation,
            mut seen_allocs,
            mut scratch,
        } = std::mem::replace(&mut *guard, CollectorState::Spilled)
        else {
            return Ok(0);
        };
        // Don't publish the transition until validation finishes. Otherwise
        // a concurrent writer could compile a later matcher first.
        if let Err(err) = self
            .writers
            .validate_batches(batches.iter().chain(pending), check)
        {
            *guard = CollectorState::Failed((*err).clone());
            return Err(err);
        }
        self.spilled.store(true, Ordering::Release);
        drop(guard);
        let freed = reservation
            .releasable_charge()
            .saturating_add(scratch.bytes());
        // Assign each shared slab to its last consumer without reordering rows.
        let mut release = vec![0usize; batches.len()];
        for (batch, bytes) in batches.iter().zip(&mut release).rev() {
            *bytes = size_of::<RowVector>() + batch.columns.capacity() * size_of::<Vector>();
            batch.visit_allocations(|id, size| {
                if seen_allocs.remove(&id) {
                    *bytes = bytes.saturating_add(size);
                }
            });
        }
        for (batch, bytes) in batches.into_iter().zip(release) {
            self.write_spilled_batch(batch, work.as_deref_mut(), check, Some(&mut scratch))?;
            reservation.shrink(bytes);
        }
        drop(reservation);
        Ok(freed)
    }

    pub fn into_outcome(self) -> exn::Result<GraceBuildOutcome, ExecError> {
        match self.state.into_inner() {
            CollectorState::Failed(error) => Err(exn::Exn::new(error)),
            CollectorState::InMemory {
                batches,
                reservation,
                scratch,
                ..
            } => Ok(GraceBuildOutcome::InMemory {
                batches,
                writers: Box::new(self.writers),
                reservation,
                scratch,
            }),
            CollectorState::Spilled => Ok(GraceBuildOutcome::Spilled(self.writers.finish()?)),
        }
    }
}

/// The sealed build and probe partitions form a source. A driver opens its
/// partition only after its downstream operators and sink are ready for rows.
pub struct GraceSource {
    pub partitions: Vec<JoinPartition>,
    pub join_type: JoinType,
    pub probe_schema: Arc<Schema>,
    pub build_schema: Arc<Schema>,
    pub output_schema: Arc<Schema>,
    pub probe_keys: JoinKeys,
    pub build_keys: JoinKeys,
    pub null_equals_null: Vec<bool>,
    pub residual_filter: Option<Expr>,
    pub output_projection: Option<(Vec<usize>, Vec<usize>)>,
    pub subquery_facts: Option<SubqueryGraceFacts>,
    pub metrics: Arc<OperatorMetrics>,
    pub spill_runtime: Arc<dyn SpillRuntime>,
}

pub(crate) type JoinPartition = (
    Option<Box<dyn SpillFileReader>>,
    Option<Box<dyn SpillFileReader>>,
);

impl GraceSource {
    pub(crate) fn drivers(&self, max: usize, pool: Option<&MemoryPool>) -> usize {
        let headroom = pool.map_or(usize::MAX, MemoryPool::available_bytes);
        let largest = self
            .partitions
            .iter()
            .try_fold(0, |peak, (build, probe)| {
                let build = build
                    .as_ref()
                    .map_or(Some(0), |r| spill_working_bytes(r.as_ref(), 3))?;
                let probe = probe
                    .as_ref()
                    .map_or(Some(0), |r| spill_decode_scratch(r.as_ref()))?;
                Some(peak.max(build.saturating_add(probe)))
            })
            .unwrap_or(usize::MAX);
        (headroom / largest.max(1))
            .min(self.partitions.len())
            .clamp(1, max.max(1))
    }

    pub(crate) fn push_partition(
        &self,
        (build, probe): JoinPartition,
        ctx: &GracePartitionContext<'_>,
        parallel: bool,
        emit: &mut Emit<'_>,
    ) -> exn::Result<Option<JoinPartition>, ExecError> {
        let params = GraceJoinParams {
            plan: self,
            batch_size: ctx.batch_size,
            drivers: if parallel { 1 } else { ctx.num_drivers },
            memory_pool: ctx.memory_pool.clone(),
            cancelled: ctx.cancelled,
            parent_cancelled: ctx.parent_cancelled,
            fast_paths: ctx.fast_paths,
        };
        check_cancelled(params.cancelled, params.parent_cancelled)?;
        execute_single_partition_with_facts(
            build,
            probe,
            0,
            parallel,
            &params,
            self.subquery_facts,
            emit,
        )
    }

    /// Executes every sealed partition in `self` with optional global [`SubqueryGraceFacts`],
    /// supporting all standard join types as well as `LeftMark`, `LeftMarkIn`, and `Single`.
    #[cfg(feature = "test-utils")]
    #[expect(
        clippy::too_many_arguments,
        reason = "Test/driver entrypoint forwarding Grace execution parameters and global subquery facts"
    )]
    pub fn execute_all_with_facts(
        mut self,
        batch_size: usize,
        drivers: usize,
        memory_pool: Option<Arc<MemoryPool>>,
        cancelled: Option<&AtomicBool>,
        fast_paths: &FastPathSwitches,
        facts: Option<SubqueryGraceFacts>,
        emit: &mut Emit<'_>,
    ) -> exn::Result<(), ExecError> {
        let effective_facts = facts.or(self.subquery_facts);
        let partitions = std::mem::take(&mut self.partitions);
        let params = GraceJoinParams {
            plan: &self,
            batch_size,
            drivers: drivers.max(1),
            memory_pool,
            cancelled,
            parent_cancelled: None,
            fast_paths,
        };
        for (build, probe) in partitions {
            check_cancelled(params.cancelled, params.parent_cancelled)?;
            execute_single_partition_with_facts(
                build,
                probe,
                0,
                false,
                &params,
                effective_facts,
                emit,
            )?;
        }
        Ok(())
    }
}

pub(crate) struct GracePartitionContext<'a> {
    pub(crate) batch_size: usize,
    pub(crate) num_drivers: usize,
    pub(crate) memory_pool: Option<Arc<MemoryPool>>,
    pub(crate) cancelled: Option<&'a AtomicBool>,
    pub(crate) parent_cancelled: Option<&'a AtomicBool>,
    pub(crate) fast_paths: &'a FastPathSwitches,
}

type Emit<'a> = dyn FnMut(RowVector) -> exn::Result<(), ExecError> + 'a;

pub struct GraceJoinParams<'a> {
    pub plan: &'a GraceSource,
    pub batch_size: usize,
    pub drivers: usize,
    pub memory_pool: Option<Arc<MemoryPool>>,
    pub cancelled: Option<&'a AtomicBool>,
    pub parent_cancelled: Option<&'a AtomicBool>,
    pub fast_paths: &'a FastPathSwitches,
}
impl std::ops::Deref for GraceJoinParams<'_> {
    type Target = GraceSource;
    fn deref(&self) -> &GraceSource {
        self.plan
    }
}

impl GraceJoinParams<'_> {
    fn read_batches(
        &self,
        reader: &dyn SpillFileReader,
        start: usize,
        mut visit: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        for idx in start..reader.num_batches() {
            check_cancelled(self.cancelled, self.parent_cancelled)?;
            visit(reader.read_batch(idx).map_err(ExecError::from_io)?)?;
        }
        Ok(())
    }

    fn probe_partition(
        &self,
        table: &HashJoinTable,
        reader: Box<dyn SpillFileReader>,
        out: &mut Emit<'_>,
    ) -> exn::Result<(), ExecError> {
        let spec = ProbeSpec {
            probe_keys: &self.probe_keys,
            residual_filter: self.residual_filter.as_ref(),
            output_schema: &self.output_schema,
            output_projection: self.output_projection.as_ref(),
            batch_size: self.batch_size,
        };
        let mut scratch = JoinProbeScratch::default();
        self.read_batches(reader.as_ref(), 0, |batch| {
            table.probe_with_scratch(&batch, &spec, &mut scratch, &mut *out)
        })?;
        drop(reader);
        self.emit_unmatched(table, out)
    }

    fn emit_unmatched(
        &self,
        table: &HashJoinTable,
        out: &mut Emit<'_>,
    ) -> exn::Result<(), ExecError> {
        table.for_each_unmatched_right(
            &self.probe_schema,
            &self.output_schema,
            self.output_projection.as_ref(),
            self.batch_size,
            || check_cancelled(self.cancelled, self.parent_cancelled),
            out,
        )
    }
}

fn emit_unmatched_build_only(
    build_reader: Box<dyn SpillFileReader>,
    params: &GraceJoinParams<'_>,
    out_batches: &mut Emit<'_>,
) -> exn::Result<(), ExecError> {
    let t0 = Instant::now();
    params.read_batches(build_reader.as_ref(), 0, |build_batch| {
        let n = build_batch.num_rows;
        if n == 0 {
            return Ok(());
        }
        let combined = projected_batch(
            &params.output_schema,
            n,
            params.output_projection.as_ref(),
            params.probe_schema.len(),
            Some(build_batch.columns.len()),
            |i| Vector::new_null(params.probe_schema.field(i).data_type.clone(), n),
            |i| build_batch.columns[i].clone(),
        )?;
        params.metrics.add_rows_in(n as u64);
        params.metrics.add_rows_out(n as u64);
        params.metrics.add_batches_out(1);
        out_batches(combined)
    })?;
    params.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
    Ok(())
}

#[cfg(feature = "test-utils")]
pub fn execute_single_partition(
    build_opt: Option<Box<dyn SpillFileReader>>,
    probe_opt: Option<Box<dyn SpillFileReader>>,
    depth: u8,
    parallel: bool,
    params: &GraceJoinParams<'_>,
    out_batches: &mut Emit<'_>,
) -> exn::Result<Option<JoinPartition>, ExecError> {
    execute_single_partition_with_facts(
        build_opt,
        probe_opt,
        depth,
        parallel,
        params,
        None,
        out_batches,
    )
}

/// Samples raw key hashes from buffered build batches to detect extreme single-key skew
/// (`Chao1` / `max_key_freq`) before deciding whether to repartition or jump directly
/// to chunked streaming fallback.
fn sample_build_skew(
    batches: &[RowVector],
    build_schema: &Arc<Schema>,
    partition_keys: &[Expr],
) -> SkewReport {
    let mut detector = SkewDetector::new();
    if batches.is_empty() || partition_keys.is_empty() {
        return detector.report();
    }
    let programs = KeyPrograms::new(partition_keys, build_schema);
    let mut hash_buf = Vec::new();
    for batch in batches {
        let n = batch.num_rows;
        if n == 0 {
            continue;
        }
        let Ok(key_vecs) = programs.eval(partition_keys, batch) else {
            break;
        };
        hash_buf.clear();
        hash_buf.resize(n, 0u64);
        for (ki, kv) in key_vecs.iter().enumerate() {
            goose_function::hash_key_column(kv, &mut hash_buf, ki, key_vecs.len());
        }
        detector.observe_slice(&hash_buf);
    }
    detector.report()
}

pub fn execute_single_partition_with_facts(
    build_opt: Option<Box<dyn SpillFileReader>>,
    probe_opt: Option<Box<dyn SpillFileReader>>,
    depth: u8,
    parallel: bool,
    params: &GraceJoinParams<'_>,
    facts: Option<SubqueryGraceFacts>,
    out_batches: &mut Emit<'_>,
) -> exn::Result<Option<JoinPartition>, ExecError> {
    if is_subquery_join(params.join_type) {
        return execute_subquery_partition(
            build_opt,
            probe_opt,
            depth,
            parallel,
            params,
            facts,
            out_batches,
        );
    }
    let right_output_indices = if params.residual_filter.is_none() {
        if matches!(params.join_type, JoinType::LeftSemi | JoinType::LeftAnti) {
            Some(&[][..])
        } else {
            params.output_projection.as_ref().map(|(_, r)| r.as_slice())
        }
    } else {
        None
    };

    // Each driver owns at most one live reader decode while probing its table.
    let mut decode = MemoryReservation::new(params.memory_pool.clone(), "GraceJoinDecode");
    if parallel {
        let scratch = [build_opt.as_deref(), probe_opt.as_deref()]
            .into_iter()
            .flatten()
            .filter_map(spill_decode_scratch)
            .max()
            .unwrap_or(0);
        if decode.try_grow(scratch).is_err() {
            return Ok(Some((build_opt, probe_opt)));
        }
    }
    match (build_opt, probe_opt) {
        (None, None) => Ok(None),
        (None, Some(probe_reader)) => {
            if !matches!(
                params.join_type,
                JoinType::Left | JoinType::Full | JoinType::LeftAnti
            ) {
                return Ok(None);
            }
            let empty_table = HashJoinTable::build_with_drivers_and_pool(
                Vec::new(),
                Arc::clone(&params.build_schema),
                &params.build_keys,
                params.join_type,
                right_output_indices,
                Arc::clone(&params.metrics),
                1,
                None,
                &params.null_equals_null,
            )?;
            drop(decode);
            params.probe_partition(&empty_table, probe_reader, out_batches)?;
            Ok(None)
        }
        (Some(build_reader), None) => {
            drop(decode);
            if matches!(params.join_type, JoinType::Right | JoinType::Full) {
                emit_unmatched_build_only(build_reader, params, out_batches)?;
            }
            Ok(None)
        }
        (Some(build_reader), Some(probe_reader)) => {
            let mut part_build = Vec::new();
            let mut load_res =
                MemoryReservation::new(params.memory_pool.clone(), "GraceJoinLoadPartition");
            let mut overflow_next_idx: Option<usize> = None;

            let num_build_batches = build_reader.num_batches();
            for idx in 0..num_build_batches {
                check_cancelled(params.cancelled, params.parent_cancelled)?;
                let batch = build_reader.read_batch(idx).map_err(ExecError::from_io)?;
                if batch.num_rows == 0 {
                    continue;
                }
                let bytes = batch.approx_memory_bytes();
                match load_res.try_grow(bytes) {
                    Ok(()) => part_build.push(batch),
                    Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {
                        part_build.push(batch);
                        overflow_next_idx = Some(idx + 1);
                        break;
                    }
                    Err(err) => return Err(err),
                }
            }
            // Avoid consuming and discarding already-decoded `part_build` batches in a
            // doomed build attempt when the loaded payload plus hash index overhead clearly
            // exceeds a bounded query pool on serial replay.
            let likely_overflow = !parallel
                && params.memory_pool.as_deref().is_some_and(|pool| {
                    pool.is_bounded() && load_res.bytes().saturating_mul(2) > pool.limit_bytes()
                });
            let table = if overflow_next_idx.is_none() && !likely_overflow {
                match HashJoinTable::build_with_input_charge(
                    std::mem::take(&mut part_build),
                    Arc::clone(&params.build_schema),
                    &params.build_keys,
                    params.join_type,
                    right_output_indices,
                    Arc::clone(&params.metrics),
                    params.drivers,
                    params.memory_pool.clone(),
                    Some(super::InputCharge {
                        reservation: &mut load_res,
                        retained: false,
                    }),
                    &params.null_equals_null,
                    params.fast_paths,
                ) {
                    Ok(table) => Some(table),
                    // A partition beyond the row-ID range repartitions like one
                    // beyond memory; a chunked join bounds each table's rows.
                    Err(err)
                        if matches!(
                            err.code,
                            ErrorCode::MemoryLimitExceeded | ErrorCode::Overflow
                        ) =>
                    {
                        // The build consumed the buffered batches, so repartitioning
                        // replays the whole partition from its spill file.
                        overflow_next_idx = Some(0);
                        None
                    }
                    Err(err) => return Err(err),
                }
            } else {
                None
            };
            drop(decode);
            let Some(table) = table else {
                if parallel {
                    return Ok(Some((Some(build_reader), Some(probe_reader))));
                }
                let observed = crate::memory_pool::estimate_batches_bytes(&part_build);
                // Inspect key-hash skew (Chao1 / max_key_freq) before rewriting to disk.
                let skew_report = if !part_build.is_empty() {
                    sample_build_skew(&part_build, &params.build_schema, &params.build_keys)
                } else {
                    // Build consumed `part_build` before failing; sample first frames directly.
                    let mut sample_batches = Vec::new();
                    for idx in 0..build_reader.num_batches().min(4) {
                        if let Ok(b) = build_reader.read_batch(idx) {
                            sample_batches.push(b);
                        }
                    }
                    sample_build_skew(&sample_batches, &params.build_schema, &params.build_keys)
                };
                match skew_report.decide(depth, observed, params.memory_pool.as_deref(), None) {
                    SkewDecision::ChunkedFallback(_) => {
                        part_build.clear();
                        drop(load_res);
                        chunked_join(&*build_reader, &*probe_reader, params, out_batches)?;
                        return Ok(None);
                    }
                    SkewDecision::Repartition { next_depth, fanout } => {
                        // A full partition loan may leave no room even for one
                        // radix slice. Release it and replay the original file.
                        if let Some(pool) = &params.memory_pool
                            && pool.available_bytes() < partition_scratch(1, fanout)
                        {
                            part_build.clear();
                            load_res.clear();
                            overflow_next_idx = Some(0);
                        }
                        let remaining = overflow_next_idx.map(|next| (build_reader, next));
                        repartition_partition_with_facts(
                            part_build,
                            remaining,
                            probe_reader,
                            next_depth,
                            fanout,
                            params,
                            facts,
                            out_batches,
                            load_res,
                        )?;
                        return Ok(None);
                    }
                }
            };
            drop(load_res);
            drop(build_reader);
            #[cfg(feature = "test-utils")]
            if depth >= 1 {
                LEVEL2_IN_MEMORY_JOINS.fetch_add(1, Ordering::Relaxed);
            }
            params.probe_partition(&table, probe_reader, out_batches)?;
            Ok(None)
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Repartitioning carries buffered build frames, remaining spill cursor, probe reader, radix depth/fanout, and subquery facts"
)]
fn repartition_partition_with_facts(
    buffered_build: Vec<RowVector>,
    remaining_build: Option<(Box<dyn SpillFileReader>, usize)>,
    probe_reader: Box<dyn SpillFileReader>,
    next_depth: u8,
    parts: usize,
    params: &GraceJoinParams<'_>,
    facts: Option<SubqueryGraceFacts>,
    out_batches: &mut Emit<'_>,
    input_charge: MemoryReservation,
) -> exn::Result<(), ExecError> {
    let seed = next_depth as u64;
    let build_part_keys: JoinKeys = grace_partition_keys(params.join_type, &params.build_keys)
        .to_vec()
        .into();
    let probe_part_keys: JoinKeys = grace_partition_keys(params.join_type, &params.probe_keys)
        .to_vec()
        .into();
    let writers = |label, keys: JoinKeys| {
        GracePartitionWriters::new(
            label,
            keys,
            Arc::clone(&params.spill_runtime),
            Arc::clone(&params.metrics),
            seed,
            parts,
        )
        .with_memory_pool(params.memory_pool.clone())
    };
    let sub_build = writers("grace_build", build_part_keys);
    let sub_probe = writers("grace_probe", probe_part_keys);

    let check = || check_cancelled(params.cancelled, params.parent_cancelled);
    let mut input_charge = input_charge;
    for batch in buffered_build {
        check()?;
        let released = batch.approx_memory_bytes().min(input_charge.bytes());
        sub_build.write_batch_checking(batch, &check)?;
        input_charge.shrink(released);
    }
    drop(input_charge);
    if let Some((reader, start_idx)) = remaining_build {
        params.read_batches(reader.as_ref(), start_idx, |batch| {
            sub_build.write_batch_checking(batch, &check)
        })?;
    }
    params.read_batches(probe_reader.as_ref(), 0, |batch| {
        sub_probe.write_batch_checking(batch, &check)
    })?;
    drop(probe_reader);

    let build_skew = sub_build.skew_report();
    let build_readers = sub_build.finish_counted()?;
    let probe_readers = sub_probe.finish()?;
    let total_rows = build_readers.iter().map(|(_, rows)| rows).sum::<usize>();
    let no_progress = build_readers.iter().filter(|(r, _)| r.is_some()).count() <= 1
        || next_depth >= MAX_RADIX_DEPTH;
    // Do not call `build_skew.decide(next_depth, ...)` here: at `next_depth == 1`, `decide`
    // checks whether *another* split (`next_depth + 1 >= MAX_RADIX_DEPTH`) is allowed, which
    // would skip in-memory execution of newly split Level-2 sub-partitions! Only force
    // `chunked_join` upfront when this split itself made no progress or detected extreme skew;
    // otherwise try the in-memory hash join first and fall back to chunked only on overflow.
    let sample_skewed = (build_skew.sample_rows >= 64 && build_skew.max_key_freq >= 0.50)
        || (build_skew.sample_rows >= 256
            && build_skew.chao1_distinct <= 2.0
            && build_skew.max_key_freq >= 0.35);
    for ((b_opt, rows), p_opt) in build_readers.into_iter().zip(probe_readers) {
        check_cancelled(params.cancelled, params.parent_cancelled)?;
        let share = if total_rows > 1 {
            Some(rows as f64 / total_rows as f64)
        } else {
            None
        };
        let force_chunked = no_progress || sample_skewed || share.is_some_and(|s| s >= 0.85);
        match (b_opt, p_opt) {
            (Some(build), Some(probe)) if force_chunked => {
                if is_subquery_join(params.join_type) {
                    chunked_subquery_join(&*build, &*probe, params, facts, out_batches)?;
                } else {
                    chunked_join(&*build, &*probe, params, out_batches)?;
                }
            }
            (b, p) => {
                execute_single_partition_with_facts(
                    b,
                    p,
                    next_depth,
                    false,
                    params,
                    facts,
                    out_batches,
                )?;
            }
        }
    }
    Ok(())
}

/// Replay one probe frame at a time against each bounded build chunk. A chunk
/// packs consecutive build frames up to a third of the pool headroom and at most
/// `EMPTY_BUCKET` rows, halving its rows when the table does not fit. Probe
/// matches survive between passes in a one-bit-per-row spill stream. Right-side
/// matches live only as long as the current build table.
pub fn chunked_join(
    build: &dyn SpillFileReader,
    probe: &dyn SpillFileReader,
    params: &GraceJoinParams<'_>,
    out: &mut Emit<'_>,
) -> exn::Result<(), ExecError> {
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_vector::Bitmap;
    use goose_vector::FlatVector;
    let left_only = matches!(params.join_type, JoinType::LeftSemi | JoinType::LeftAnti);
    let track = left_only || matches!(params.join_type, JoinType::Left | JoinType::Full);
    // A right semi join marks build rows of the current chunk and emits them before the next.
    let kind = if left_only {
        JoinType::LeftSemi
    } else if matches!(params.join_type, JoinType::Right | JoinType::Full) {
        JoinType::Right
    } else if params.join_type == JoinType::RightSemi {
        JoinType::RightSemi
    } else {
        JoinType::Inner
    };
    let probe_width = params.probe_schema.len();
    let mut tagged = (*params.probe_schema).clone();
    let mut row_name = String::from("probe row");
    while (tagged.fields.iter())
        .chain(&params.build_schema.fields)
        .any(|f| f.name == row_name)
    {
        row_name.push('_');
    }
    tagged
        .fields
        .push(Field::new(row_name, DataType::Int64, false).with_id(goose_ir::next_column_id()));
    let tagged = Arc::new(tagged);
    let joined = if left_only {
        tagged.clone()
    } else {
        Arc::new(tagged.merge(&params.build_schema))
    };
    let flag_schema = Arc::new(Schema::new(vec![Field::new(
        "matched",
        DataType::Boolean,
        false,
    )]));
    let mut flags: Option<Box<dyn SpillFileReader>> = None;
    let mut built = false;
    // Reserve room for the largest probe frame and its row tags/flags before any
    // output is emitted, so tight pools halve the build chunk instead of failing
    // mid-probe.
    let probe_view_cols = params
        .probe_schema
        .fields
        .iter()
        .filter(|f| {
            matches!(
                f.data_type,
                DataType::Utf8 | DataType::Binary | DataType::Variant
            )
        })
        .count();
    let probe_align_slack = params.probe_schema.len().saturating_mul(64);
    let probe_reserve = (0..probe.num_batches())
        .filter_map(|pi| {
            let frame = probe.decoded_batch_bytes(pi)?;
            let rows = probe.batch_rows(pi).unwrap_or(0);
            let views = rows
                .saturating_mul(probe_view_cols)
                .saturating_mul(size_of::<[u64; 2]>());
            let row_meta = rows.saturating_mul(size_of::<i64>() + size_of::<bool>());
            Some(
                frame
                    .saturating_add(probe_align_slack)
                    .saturating_add(views)
                    .saturating_add(row_meta),
            )
        })
        .max()
        .unwrap_or(0);
    // The next build row to join, as a frame index and a row offset within it.
    let mut cursor = (0, 0);
    let mut row_limit = super::EMPTY_BUCKET as usize;
    loop {
        check_cancelled(params.cancelled, params.parent_cancelled)?;
        // Pack consecutive frames into one table so each probe pass covers as
        // many build rows as the pool admits, leaving room for the hash index
        // and the probe pass.
        let budget = params
            .memory_pool
            .as_deref()
            .filter(|pool| pool.is_bounded())
            .map_or_else(unpooled_chunk_bytes, |pool| {
                pool.available_bytes().saturating_sub(probe_reserve) / 3
            });
        let start = cursor;
        let mut charge = MemoryReservation::new(params.memory_pool.clone(), "GraceChunkBuild");
        let mut probe_charge =
            MemoryReservation::new(params.memory_pool.clone(), "GraceChunkProbe");
        let mut rows = 0;
        let table = pack_build_chunk(
            build,
            params,
            &mut cursor,
            row_limit,
            budget,
            &mut charge,
            &mut rows,
        )
        .and_then(|pieces| {
            if pieces.is_empty() {
                return Ok(None);
            }
            let table = HashJoinTable::build_with_input_charge(
                pieces,
                params.build_schema.clone(),
                &params.build_keys,
                kind,
                None,
                params.metrics.clone(),
                1,
                params.memory_pool.clone(),
                Some(super::InputCharge {
                    reservation: &mut charge,
                    retained: false,
                }),
                &params.null_equals_null,
                params.fast_paths,
            )?;
            charge.shrink(charge.bytes());
            probe_charge.try_grow(probe_reserve)?;
            Ok(Some(table))
        });
        let table = match table {
            Ok(Some(table)) => table,
            Ok(None) => break,
            Err(e) if e.code == ErrorCode::MemoryLimitExceeded && rows > 1 => {
                row_limit = rows.div_ceil(2);
                cursor = start;
                continue;
            }
            Err(e) => return Err(e),
        };
        drop(charge);
        let last = cursor.0 == build.num_batches();
        let mut next = if track && !last {
            params.metrics.add_spill_files(1);
            Some(
                params
                    .spill_runtime
                    .create_spill_file("grace_probe_matches")
                    .map_err(ExecError::from_io)?,
            )
        } else {
            None
        };
        let mut scratch = JoinProbeScratch::default();
        let mut cached_row_ids: Option<goose_vector::AlignedBuffer<i64>> = None;
        let mut matches_buf: Vec<bool> = Vec::new();
        for pi in 0..probe.num_batches() {
            check_cancelled(params.cancelled, params.parent_cancelled)?;
            let p = probe.read_batch(pi).map_err(ExecError::from_io)?;
            let n = p.num_rows;
            // The decoded frame, its row tags and match flags live for this pass only.
            let needed = p.approx_memory_bytes().saturating_add(if track {
                n.saturating_mul(size_of::<i64>() + size_of::<bool>())
            } else {
                0
            });
            let mut extra_probe_charge =
                MemoryReservation::new(params.memory_pool.clone(), "GraceChunkProbe");
            if needed > probe_charge.bytes() {
                extra_probe_charge.try_grow(needed - probe_charge.bytes())?;
            }
            if !track {
                let spec = ProbeSpec {
                    probe_keys: &params.probe_keys,
                    residual_filter: params.residual_filter.as_ref(),
                    output_schema: &params.output_schema,
                    output_projection: params.output_projection.as_ref(),
                    batch_size: params.batch_size,
                };
                table.probe_with_scratch(&p, &spec, &mut scratch, &mut *out)?;
                continue;
            }
            if let Some(previous) = &flags {
                let stored = previous.read_batch(pi).map_err(ExecError::from_io)?;
                let FlatVector::Boolean { values, .. } = stored.column(0).to_flat() else {
                    unreachable!()
                };
                matches_buf.clear();
                matches_buf.extend((0..n).map(|i| values.is_set(i)));
            } else {
                matches_buf.clear();
                matches_buf.resize(n, false);
            }
            let row_ids = match cached_row_ids.as_ref() {
                Some(buf) if buf.len() >= n => buf.slice(0, n),
                _ => {
                    let built_ids =
                        goose_vector::AlignedBuffer::from((0..n as i64).collect::<Vec<_>>());
                    let sliced = built_ids.slice(0, n);
                    cached_row_ids = Some(built_ids);
                    sliced
                }
            };
            let mut cols = p.columns.clone();
            cols.push(Vector::Flat(FlatVector::Int64 {
                values: row_ids,
                nulls: None,
            }));
            let tagged_batch = RowVector::new_with_rows(tagged.clone(), cols, n)
                .map_err(ExecError::from_vector)?;
            let spec = ProbeSpec {
                probe_keys: &params.probe_keys,
                residual_filter: params.residual_filter.as_ref(),
                output_schema: &joined,
                output_projection: None,
                batch_size: params.batch_size,
            };
            table.probe_with_scratch(&tagged_batch, &spec, &mut scratch, |result| {
                // A semi chunk returns its whole probe batch with only the
                // matched rows selected, so only active rows record a match.
                for r in result.active_indices() {
                    let ScalarValue::Int64(index) = result.column(probe_width).get_scalar(r) else {
                        unreachable!()
                    };
                    matches_buf[index as usize] = true;
                }
                if !left_only {
                    out(projected_batch(
                        &params.output_schema,
                        result.num_rows,
                        params.output_projection.as_ref(),
                        probe_width,
                        Some(params.build_schema.len()),
                        |i| result.columns[i].clone(),
                        |i| result.columns[probe_width + 1 + i].clone(),
                    )?)?;
                }
                Ok(())
            })?;
            if let Some(writer) = next.as_mut() {
                let bits = Vector::Flat(FlatVector::Boolean {
                    values: Bitmap::from_bools(&matches_buf),
                    len: n,
                    nulls: None,
                });
                let b = RowVector::new(flag_schema.clone(), vec![bits])
                    .map_err(ExecError::from_vector)?;
                params
                    .metrics
                    .add_spilled_bytes(writer.write_batch(&b).map_err(ExecError::from_io)?);
            } else if track {
                emit_probe_outcome(&p, &matches_buf, params, out)?;
            }
        }
        flags = next
            .map(|w| w.finish().map_err(ExecError::from_io))
            .transpose()?;
        built = true;
        params.emit_unmatched(&table, out)?;
    }
    // Trailing empty build batches leave the last chunk's flags pending, and an
    // empty build never probes at all; settle every probe row either way.
    if track && (flags.is_some() || !built) {
        for pi in 0..probe.num_batches() {
            check_cancelled(params.cancelled, params.parent_cancelled)?;
            let p = probe.read_batch(pi).map_err(ExecError::from_io)?;
            let matches = match &flags {
                Some(previous) => {
                    let stored = previous.read_batch(pi).map_err(ExecError::from_io)?;
                    let FlatVector::Boolean { values, .. } = stored.column(0).to_flat() else {
                        unreachable!()
                    };
                    (0..p.num_rows).map(|i| values.is_set(i)).collect()
                }
                None => vec![false; p.num_rows],
            };
            emit_probe_outcome(&p, &matches, params, out)?;
        }
    }
    Ok(())
}

/// Copies build rows from `cursor` into compact batches charged to `charge`, up to
/// `row_limit` rows and `budget` bytes after the first batch. A frame is decoded
/// under its own transient charge, so rows left for a later chunk never pin its
/// buffers. `rows` also counts a batch whose charge failed.
fn pack_build_chunk(
    build: &dyn SpillFileReader,
    params: &GraceJoinParams<'_>,
    cursor: &mut (usize, usize),
    row_limit: usize,
    budget: usize,
    charge: &mut MemoryReservation,
    rows: &mut usize,
) -> exn::Result<Vec<RowVector>, ExecError> {
    let mut pieces = Vec::new();
    let mut bytes = 0usize;
    while *rows < row_limit && cursor.0 < build.num_batches() {
        check_cancelled(params.cancelled, params.parent_cancelled)?;
        let (frame, offset) = *cursor;
        let batch = build.read_batch(frame).map_err(ExecError::from_io)?;
        let len = batch.num_rows;
        if len == 0 {
            *cursor = (frame + 1, 0);
            continue;
        }
        let mut decode = MemoryReservation::new(params.memory_pool.clone(), "GraceChunkDecode");
        if let Err(err) = decode.try_grow(batch.approx_memory_bytes()) {
            if err.code == ErrorCode::MemoryLimitExceeded && !pieces.is_empty() {
                break;
            }
            return Err(err);
        }
        let take = (len - offset).min(row_limit - *rows);
        let piece = if take == len {
            batch
        } else {
            batch.take(&(offset as u32..(offset + take) as u32).collect::<Vec<_>>())
        };
        let size = piece.approx_memory_bytes();
        if !pieces.is_empty() && bytes.saturating_add(size) > budget {
            break;
        }
        let charge_res = if take == len {
            charge.take_charge(&mut decode, size)
        } else {
            charge.try_grow(size)
        };
        if let Err(err) = charge_res {
            if err.code == ErrorCode::MemoryLimitExceeded && !pieces.is_empty() {
                break;
            }
            *rows += take;
            return Err(err);
        }
        *rows += take;
        bytes = bytes.saturating_add(size);
        *cursor = if offset + take == len {
            (frame + 1, 0)
        } else {
            (frame, offset + take)
        };
        pieces.push(piece);
    }
    Ok(pieces)
}

/// Emits the probe rows whose final match state selects them: matched rows for a
/// semi join, unmatched rows (padded with NULL build columns) otherwise.
fn emit_probe_outcome(
    p: &RowVector,
    matches: &[bool],
    params: &GraceJoinParams<'_>,
    out: &mut Emit<'_>,
) -> exn::Result<(), ExecError> {
    let left_only = matches!(params.join_type, JoinType::LeftSemi | JoinType::LeftAnti);
    let rows: Vec<_> = matches
        .iter()
        .enumerate()
        .filter(|(_, m)| **m == (params.join_type == JoinType::LeftSemi))
        .map(|(i, _)| i as u32)
        .collect();
    if rows.is_empty() {
        return Ok(());
    }
    let selected = p.take(&rows);
    out(projected_batch(
        &params.output_schema,
        rows.len(),
        params.output_projection.as_ref(),
        params.probe_schema.len(),
        (!left_only).then_some(params.build_schema.len()),
        |i| selected.columns[i].clone(),
        |i| Vector::new_null(params.build_schema.field(i).data_type.clone(), rows.len()),
    )?)
}

fn single_scalar_type(params: &GraceJoinParams<'_>) -> exn::Result<DataType, ExecError> {
    params
        .output_schema
        .fields
        .last()
        .map(|f| f.data_type.clone())
        .ok_or_else(|| exn::Exn::new(ExecError::internal("Missing Single join output column")))
}

fn emit_subquery_batch(
    probe: &RowVector,
    trailing: Vector,
    params: &GraceJoinParams<'_>,
    out: &mut Emit<'_>,
) -> exn::Result<(), ExecError> {
    let n = probe.num_rows;
    if n == 0 {
        return Ok(());
    }
    let batch = if let Some(proj) = params.output_projection.as_ref() {
        projected_batch(
            &params.output_schema,
            n,
            Some(proj),
            params.probe_schema.len(),
            Some(1),
            |i| probe.columns[i].clone(),
            |_| trailing.clone(),
        )?
    } else {
        let mut cols = Vec::with_capacity(probe.columns.len() + 1);
        cols.extend(probe.columns.iter().cloned());
        cols.push(trailing);
        RowVector::new_with_rows(Arc::clone(&params.output_schema), cols, n)
            .map_err(ExecError::from_vector)?
    };
    params.metrics.add_rows_out(n as u64);
    params.metrics.add_batches_out(1);
    out(batch)
}

fn build_mark_vector(matched: &[bool], unknown: Option<&[bool]>) -> Vector {
    let n = matched.len();
    match unknown {
        None => Vector::Flat(FlatVector::Boolean {
            values: Bitmap::from_bools(matched),
            nulls: None,
            len: n,
        }),
        Some(unk) => {
            let mut vals = MutableBitmap::with_capacity(n);
            let mut nulls = MutableBitmap::with_capacity(n);
            let mut any_null = false;
            for i in 0..n {
                if matched[i] {
                    vals.push(true);
                    nulls.push(true);
                } else if unk[i] {
                    vals.push(false);
                    nulls.push(false);
                    any_null = true;
                } else {
                    vals.push(false);
                    nulls.push(true);
                }
            }
            Vector::Flat(FlatVector::Boolean {
                values: vals.freeze(),
                nulls: any_null.then(|| nulls.freeze()),
                len: n,
            })
        }
    }
}

fn emit_subquery_empty_build(
    probe_reader: Box<dyn SpillFileReader>,
    params: &GraceJoinParams<'_>,
    facts: Option<SubqueryGraceFacts>,
    out: &mut Emit<'_>,
) -> exn::Result<(), ExecError> {
    let t0 = goose_ir::GlobalContext::current().monotonic_ns();
    let uncorrelated_in = params.join_type == JoinType::LeftMarkIn && params.build_keys.len() == 1;
    let probe_programs =
        uncorrelated_in.then(|| KeyPrograms::new(&params.probe_keys, &params.probe_schema));
    let scalar_dt = (params.join_type == JoinType::Single)
        .then(|| single_scalar_type(params))
        .transpose()?;
    params.read_batches(probe_reader.as_ref(), 0, |raw_probe| {
        let p = raw_probe.compact();
        let n = p.num_rows;
        if n == 0 {
            return Ok(());
        }
        params.metrics.add_rows_in(n as u64);
        let trailing = match params.join_type {
            JoinType::LeftMark => Vector::new_constant(ScalarValue::Boolean(false), n),
            JoinType::Single => {
                Vector::new_null(scalar_dt.clone().expect("scalar type checked"), n)
            }
            JoinType::LeftMarkIn => {
                if !uncorrelated_in || facts.is_none_or(|f| f.build_is_empty) {
                    Vector::new_constant(ScalarValue::Boolean(false), n)
                } else if facts.is_some_and(|f| f.build_has_null) {
                    Vector::new_null(DataType::Boolean, n)
                } else {
                    let key_vecs = probe_programs
                        .as_ref()
                        .expect("probe programs compiled")
                        .eval(&params.probe_keys, &p)?;
                    let flat = key_vecs[0].to_flat();
                    let matched = vec![false; n];
                    let unknown: Vec<bool> = (0..n).map(|r| flat.is_null(r)).collect();
                    build_mark_vector(&matched, Some(&unknown))
                }
            }
            _ => unreachable!(),
        };
        emit_subquery_batch(&p, trailing, params, out)
    })?;
    params.metrics.add_wall_ns(
        goose_ir::GlobalContext::current()
            .monotonic_ns()
            .saturating_sub(t0),
    );
    Ok(())
}

struct SubqueryPartitionTable {
    build: RowVector,
    build_keys_flat: Vec<FlatVector>,
    domain_len: usize,
    lookup: Lookup,
    local_build_has_null: bool,
    combined_schema: Arc<Schema>,
    residual: PreparedFilter,
    _charge: MemoryReservation,
}

impl SubqueryPartitionTable {
    fn build(
        batches: Vec<RowVector>,
        params: &GraceJoinParams<'_>,
        load_res: &mut MemoryReservation,
    ) -> exn::Result<Self, ExecError> {
        ensure_subquery_spill_supported(params)?;
        let mut charge = MemoryReservation::new(params.memory_pool.clone(), "GraceSubqueryBuild");
        let build = match batches.len() {
            0 => RowVector::empty(Arc::clone(&params.build_schema)),
            1 => batches.into_iter().next().unwrap().compact(),
            _ => {
                let compact: Vec<RowVector> = batches.into_iter().map(|b| b.compact()).collect();
                let est = crate::memory_pool::estimate_batches_bytes(&compact);
                charge.try_grow(est)?;
                RowVector::concat(Arc::clone(&params.build_schema), &compact)
                    .map_err(ExecError::from_vector)?
            }
        };
        let build_bytes = build.approx_memory_bytes();
        load_res.clear();
        charge.try_resize(build_bytes)?;

        let build_programs = KeyPrograms::new(&params.build_keys, &params.build_schema)
            .with_pool(params.memory_pool.as_ref());
        let build_key_vecs = build_programs.eval(&params.build_keys, &build)?;
        let build_keys_flat: Vec<FlatVector> =
            build_key_vecs.into_iter().map(|v| v.to_flat()).collect();

        let local_build_has_null = build_keys_flat
            .last()
            .is_some_and(|k| k.nulls().is_some_and(|bm| bm.count_ones() < k.len()));

        let uncorrelated_in =
            params.join_type == JoinType::LeftMarkIn && params.build_keys.len() == 1;
        let domain_len = if params.join_type == JoinType::LeftMarkIn && !uncorrelated_in {
            params.build_keys.len() - 1
        } else {
            params.build_keys.len()
        };
        let lookup_keys = build_keys_flat[..domain_len].to_vec();
        let lookup_null_eq: Vec<bool> = if uncorrelated_in {
            vec![false]
        } else {
            params
                .null_equals_null
                .iter()
                .copied()
                .take(domain_len)
                .collect()
        };
        let base_bytes = charge.bytes();
        let lookup = Lookup::build_reserved(
            lookup_keys,
            build.num_rows,
            params.drivers,
            super::direct_memory_budget_from_pool(params.memory_pool.as_ref()),
            &lookup_null_eq,
            |extra| charge.try_resize(base_bytes.saturating_add(extra)),
            params.fast_paths,
        )?;
        let combined_schema = Arc::new(params.probe_schema.merge(&params.build_schema));
        let residual = PreparedFilter::new(params.memory_pool.as_ref());
        Ok(Self {
            build,
            build_keys_flat,
            domain_len,
            lookup,
            local_build_has_null,
            combined_schema,
            residual,
            _charge: charge,
        })
    }

    fn eval_residual_pairs(
        &self,
        probe: &RowVector,
        flt: &Expr,
        cand_p: &[u32],
        cand_b: &[u32],
    ) -> exn::Result<Vec<(u32, u32)>, ExecError> {
        if cand_p.is_empty() {
            return Ok(Vec::new());
        }
        let mut cols = Vec::with_capacity(probe.columns.len() + self.build.columns.len());
        for col in &probe.columns {
            cols.push(col.take(cand_p));
        }
        for col in &self.build.columns {
            cols.push(col.take(cand_b));
        }
        let cand_batch =
            RowVector::new_with_rows(Arc::clone(&self.combined_schema), cols, cand_p.len())
                .map_err(ExecError::from_vector)?;
        let sel = self.residual.eval(flt, &cand_batch)?;
        let mut out = Vec::with_capacity(sel.active_count());
        for idx in sel.iter_selected() {
            out.push((cand_p[idx], cand_b[idx]));
        }
        Ok(out)
    }

    /// Probes `probe` against this build table chunk and updates `matched` / `unknown` /
    /// `chunk_single_ids` in place.
    #[expect(
        clippy::too_many_arguments,
        reason = "Shared by single-partition and chunked subquery spill without duplicating state"
    )]
    fn probe_into_state(
        &self,
        probe: &RowVector,
        probe_programs: &KeyPrograms,
        params: &GraceJoinParams<'_>,
        facts: Option<SubqueryGraceFacts>,
        matched: &mut [bool],
        mut unknown: Option<&mut [bool]>,
        mut chunk_single_ids: Option<&mut [u32]>,
    ) -> exn::Result<(), ExecError> {
        let n = probe.num_rows;
        if n == 0 {
            return Ok(());
        }
        let probe_key_vecs = probe_programs.eval(&params.probe_keys, probe)?;
        let probe_keys_flat: Vec<FlatVector> =
            probe_key_vecs.into_iter().map(|v| v.to_flat()).collect();

        let uncorrelated_in =
            params.join_type == JoinType::LeftMarkIn && params.build_keys.len() == 1;
        let effective_empty = facts.map_or(self.build.num_rows == 0, |f| f.build_is_empty);

        if uncorrelated_in && effective_empty {
            return Ok(());
        }

        let mut h64 = Vec::new();
        let mut h128 = Vec::new();
        let probe_handle = self.lookup.probe(
            &probe_keys_flat[..self.domain_len],
            n,
            (&mut h64, &mut h128),
        );

        let residual_flt = params.residual_filter.as_ref();
        let mut cand_p = Vec::new();
        let mut cand_b = Vec::new();

        let flush_residual = |cand_p: &mut Vec<u32>,
                              cand_b: &mut Vec<u32>,
                              matched: &mut [bool],
                              unknown: &mut Option<&mut [bool]>,
                              chunk_single_ids: &mut Option<&mut [u32]>|
         -> exn::Result<(), ExecError> {
            let Some(flt) = residual_flt else {
                return Ok(());
            };
            if cand_p.is_empty() {
                return Ok(());
            }
            let qualifying = self.eval_residual_pairs(probe, flt, cand_p, cand_b)?;
            cand_p.clear();
            cand_b.clear();
            for (pr, br) in qualifying {
                let r = pr as usize;
                match params.join_type {
                    JoinType::LeftMark => {
                        matched[r] = true;
                    }
                    JoinType::Single => {
                        if matched[r] {
                            exn::bail!(ExecError::invalid_sql(
                                "Scalar subquery returned more than one row"
                            ));
                        }
                        matched[r] = true;
                        if let Some(ids) = chunk_single_ids.as_deref_mut() {
                            ids[r] = br;
                        }
                    }
                    JoinType::LeftMarkIn => {
                        if matched[r] {
                            continue;
                        }
                        if uncorrelated_in {
                            matched[r] = true;
                        } else {
                            let pm = &probe_keys_flat[self.domain_len];
                            let bm = &self.build_keys_flat[self.domain_len];
                            if pm.is_null(r) || bm.is_null(br as usize) {
                                if let Some(u) = unknown.as_deref_mut() {
                                    u[r] = true;
                                }
                            } else if equal_value(pm, r, bm, br as usize) {
                                matched[r] = true;
                            }
                        }
                    }
                    _ => unreachable!(),
                }
            }
            Ok(())
        };

        let cand_cap = params.batch_size.max(256);
        let mut dup_err = false;
        for r in 0..n {
            if uncorrelated_in && probe_keys_flat[0].is_null(r) {
                if let Some(u) = unknown.as_deref_mut() {
                    u[r] = true;
                }
                continue;
            }
            if matched[r] && params.join_type != JoinType::Single {
                continue;
            }
            if residual_flt.is_some() {
                probe_handle.visit(r, |br| {
                    cand_p.push(r as u32);
                    cand_b.push(br);
                    true
                });
                if cand_p.len() >= cand_cap {
                    flush_residual(
                        &mut cand_p,
                        &mut cand_b,
                        matched,
                        &mut unknown,
                        &mut chunk_single_ids,
                    )?;
                }
            } else {
                match params.join_type {
                    JoinType::LeftMark => {
                        if probe_handle.contains(r) {
                            matched[r] = true;
                        }
                    }
                    JoinType::Single => {
                        probe_handle.visit(r, |br| {
                            if matched[r] {
                                dup_err = true;
                                return false;
                            }
                            matched[r] = true;
                            if let Some(ids) = chunk_single_ids.as_deref_mut() {
                                ids[r] = br;
                            }
                            true
                        });
                        if dup_err {
                            exn::bail!(ExecError::invalid_sql(
                                "Scalar subquery returned more than one row"
                            ));
                        }
                    }
                    JoinType::LeftMarkIn => {
                        if uncorrelated_in {
                            if probe_handle.contains(r) {
                                matched[r] = true;
                            } else if facts.map_or(self.local_build_has_null, |f| f.build_has_null)
                                && let Some(u) = unknown.as_deref_mut()
                            {
                                u[r] = true;
                            }
                        } else {
                            let pm = &probe_keys_flat[self.domain_len];
                            let bm = &self.build_keys_flat[self.domain_len];
                            let p_null = pm.is_null(r);
                            probe_handle.visit(r, |br| {
                                if p_null {
                                    if let Some(u) = unknown.as_deref_mut() {
                                        u[r] = true;
                                    }
                                    return false;
                                }
                                if bm.is_null(br as usize) {
                                    if let Some(u) = unknown.as_deref_mut() {
                                        u[r] = true;
                                    }
                                    return true;
                                }
                                if equal_value(pm, r, bm, br as usize) {
                                    matched[r] = true;
                                    return false;
                                }
                                true
                            });
                        }
                    }
                    _ => unreachable!(),
                }
            }
        }
        flush_residual(
            &mut cand_p,
            &mut cand_b,
            matched,
            &mut unknown,
            &mut chunk_single_ids,
        )?;
        Ok(())
    }
}

fn merge_single_payload(
    prev: Option<&Vector>,
    build_col: &Vector,
    chunk_row_ids: &[u32],
    dt: &DataType,
) -> exn::Result<Vector, ExecError> {
    let n = chunk_row_ids.len();
    let Some(prev_vec) = prev else {
        return Ok(take_with_null_sentinel(build_col, chunk_row_ids, dt));
    };
    if chunk_row_ids.iter().all(|&id| id == NULL_ROW_SENTINEL) {
        return Ok(prev_vec.clone());
    }
    let chunk_vec = take_with_null_sentinel(build_col, chunk_row_ids, dt);
    let col_schema = Arc::new(Schema::new(vec![Field::new("s", dt.clone(), true)]));
    let b0 = RowVector::new_with_rows(Arc::clone(&col_schema), vec![prev_vec.clone()], n)
        .map_err(ExecError::from_vector)?;
    let b1 = RowVector::new_with_rows(Arc::clone(&col_schema), vec![chunk_vec], n)
        .map_err(ExecError::from_vector)?;
    let both = RowVector::concat(col_schema, &[b0, b1]).map_err(ExecError::from_vector)?;
    let pick: Vec<u32> = chunk_row_ids
        .iter()
        .enumerate()
        .map(|(r, &id)| {
            if id == NULL_ROW_SENTINEL {
                r as u32
            } else {
                (n + r) as u32
            }
        })
        .collect();
    Ok(both.columns[0].take(&pick))
}

fn execute_subquery_partition(
    build_opt: Option<Box<dyn SpillFileReader>>,
    probe_opt: Option<Box<dyn SpillFileReader>>,
    depth: u8,
    parallel: bool,
    params: &GraceJoinParams<'_>,
    facts: Option<SubqueryGraceFacts>,
    out_batches: &mut Emit<'_>,
) -> exn::Result<Option<JoinPartition>, ExecError> {
    ensure_subquery_spill_supported(params)?;
    match (build_opt, probe_opt) {
        (None, None) | (Some(_), None) => Ok(None),
        (None, Some(probe_reader)) => {
            emit_subquery_empty_build(probe_reader, params, facts, out_batches)?;
            Ok(None)
        }
        (Some(build_reader), Some(probe_reader)) => {
            let mut part_build = Vec::new();
            let mut load_res =
                MemoryReservation::new(params.memory_pool.clone(), "GraceSubqueryLoad");
            let mut overflow_next_idx: Option<usize> = None;

            for idx in 0..build_reader.num_batches() {
                check_cancelled(params.cancelled, params.parent_cancelled)?;
                let batch = build_reader.read_batch(idx).map_err(ExecError::from_io)?;
                if batch.num_rows == 0 {
                    continue;
                }
                let bytes = batch.approx_memory_bytes();
                match load_res.try_grow(bytes) {
                    Ok(()) => part_build.push(batch),
                    Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {
                        part_build.push(batch);
                        overflow_next_idx = Some(idx + 1);
                        break;
                    }
                    Err(err) => return Err(err),
                }
            }

            let table = if overflow_next_idx.is_none() {
                match SubqueryPartitionTable::build(
                    std::mem::take(&mut part_build),
                    params,
                    &mut load_res,
                ) {
                    Ok(t) => Some(t),
                    Err(err)
                        if matches!(
                            err.code,
                            ErrorCode::MemoryLimitExceeded | ErrorCode::Overflow
                        ) =>
                    {
                        load_res.clear();
                        overflow_next_idx = Some(0);
                        None
                    }
                    Err(err) => return Err(err),
                }
            } else {
                None
            };

            let Some(table) = table else {
                if parallel {
                    return Ok(Some((Some(build_reader), Some(probe_reader))));
                }
                let part_keys = grace_partition_keys(params.join_type, &params.build_keys);
                let observed = crate::memory_pool::estimate_batches_bytes(&part_build);
                let skew_report = if !part_build.is_empty() {
                    sample_build_skew(&part_build, &params.build_schema, part_keys)
                } else {
                    let mut sample_batches = Vec::new();
                    for idx in 0..build_reader.num_batches().min(4) {
                        if let Ok(b) = build_reader.read_batch(idx) {
                            sample_batches.push(b);
                        }
                    }
                    sample_build_skew(&sample_batches, &params.build_schema, part_keys)
                };
                match skew_report.decide(depth, observed, params.memory_pool.as_deref(), None) {
                    SkewDecision::ChunkedFallback(_) => {
                        part_build.clear();
                        drop(load_res);
                        chunked_subquery_join(
                            &*build_reader,
                            &*probe_reader,
                            params,
                            facts,
                            out_batches,
                        )?;
                        return Ok(None);
                    }
                    SkewDecision::Repartition { next_depth, fanout } => {
                        if let Some(pool) = &params.memory_pool
                            && pool.available_bytes() < partition_scratch(1, fanout)
                        {
                            part_build.clear();
                            load_res.clear();
                            overflow_next_idx = Some(0);
                        }
                        let remaining = overflow_next_idx.map(|next| (build_reader, next));
                        repartition_partition_with_facts(
                            part_build,
                            remaining,
                            probe_reader,
                            next_depth,
                            fanout,
                            params,
                            facts,
                            out_batches,
                            load_res,
                        )?;
                        return Ok(None);
                    }
                }
            };

            drop(load_res);
            drop(build_reader);

            let t0 = goose_ir::GlobalContext::current().monotonic_ns();
            let probe_programs = KeyPrograms::new(&params.probe_keys, &params.probe_schema)
                .with_pool(params.memory_pool.as_ref());
            let scalar_dt = (params.join_type == JoinType::Single)
                .then(|| single_scalar_type(params))
                .transpose()?;
            params.read_batches(probe_reader.as_ref(), 0, |raw_probe| {
                let p = raw_probe.compact();
                let n = p.num_rows;
                if n == 0 {
                    return Ok(());
                }
                params.metrics.add_rows_in(n as u64);
                let mut matched = vec![false; n];
                let mut unknown =
                    (params.join_type == JoinType::LeftMarkIn).then(|| vec![false; n]);
                let mut single_ids =
                    (params.join_type == JoinType::Single).then(|| vec![NULL_ROW_SENTINEL; n]);
                table.probe_into_state(
                    &p,
                    &probe_programs,
                    params,
                    facts,
                    &mut matched,
                    unknown.as_deref_mut(),
                    single_ids.as_deref_mut(),
                )?;
                let trailing = match params.join_type {
                    JoinType::LeftMark => build_mark_vector(&matched, None),
                    JoinType::LeftMarkIn => build_mark_vector(&matched, unknown.as_deref()),
                    JoinType::Single => {
                        let dt = scalar_dt.as_ref().expect("scalar type checked");
                        let col = table.build.columns.first().ok_or_else(|| {
                            ExecError::internal("Missing scalar payload column on Single build")
                        })?;
                        take_with_null_sentinel(col, single_ids.as_deref().unwrap(), dt)
                    }
                    _ => unreachable!(),
                };
                emit_subquery_batch(&p, trailing, params, out_batches)
            })?;
            params.metrics.add_wall_ns(
                goose_ir::GlobalContext::current()
                    .monotonic_ns()
                    .saturating_sub(t0),
            );
            Ok(None)
        }
    }
}

/// Chunked streaming fallback for spilled `LeftMark`, `LeftMarkIn`, and `Single` joins.
///
/// Packs bounded build chunks, tracks per-probe-row state (`matched`, optional `unknown` or
/// `Single` scalar payload) across chunks in temporary spill files, enforces cross-chunk
/// `Single` cardinality errors immediately, and releases 100% of reservations on exit,
/// error, or cancellation.
pub fn chunked_subquery_join(
    build: &dyn SpillFileReader,
    probe: &dyn SpillFileReader,
    params: &GraceJoinParams<'_>,
    facts: Option<SubqueryGraceFacts>,
    out: &mut Emit<'_>,
) -> exn::Result<(), ExecError> {
    ensure_subquery_spill_supported(params)?;
    let scalar_dt = (params.join_type == JoinType::Single)
        .then(|| single_scalar_type(params))
        .transpose()?;
    let state_schema = match params.join_type {
        JoinType::LeftMark => Arc::new(Schema::new(vec![Field::new(
            "matched",
            DataType::Boolean,
            false,
        )])),
        JoinType::LeftMarkIn => Arc::new(Schema::new(vec![
            Field::new("matched", DataType::Boolean, false),
            Field::new("unknown", DataType::Boolean, false),
        ])),
        JoinType::Single => Arc::new(Schema::new(vec![
            Field::new("matched", DataType::Boolean, false),
            Field::new(
                "payload",
                scalar_dt.clone().expect("scalar type checked"),
                true,
            ),
        ])),
        _ => unreachable!(),
    };
    let probe_programs = KeyPrograms::new(&params.probe_keys, &params.probe_schema)
        .with_pool(params.memory_pool.as_ref());

    let probe_reserve = (0..probe.num_batches())
        .filter_map(|pi| {
            let frame = probe.decoded_batch_bytes(pi)?;
            let rows = probe.batch_rows(pi).unwrap_or(0);
            Some(frame.saturating_add(rows.saturating_mul(size_of::<u32>() * 2)))
        })
        .max()
        .unwrap_or(0);

    let mut state_reader: Option<Box<dyn SpillFileReader>> = None;
    let mut built = false;
    let mut cursor = (0usize, 0usize);
    let mut row_limit = super::EMPTY_BUCKET as usize;

    loop {
        check_cancelled(params.cancelled, params.parent_cancelled)?;
        let budget = params
            .memory_pool
            .as_deref()
            .filter(|pool| pool.is_bounded())
            .map_or_else(unpooled_chunk_bytes, |pool| {
                pool.available_bytes().saturating_sub(probe_reserve) / 3
            });
        let start = cursor;
        let mut charge = MemoryReservation::new(params.memory_pool.clone(), "GraceSubqueryChunk");
        let mut rows = 0usize;
        let table = pack_build_chunk(
            build,
            params,
            &mut cursor,
            row_limit,
            budget,
            &mut charge,
            &mut rows,
        )
        .and_then(|pieces| {
            if pieces.is_empty() {
                return Ok(None);
            }
            SubqueryPartitionTable::build(pieces, params, &mut charge).map(Some)
        });
        let table = match table {
            Ok(Some(t)) => t,
            Ok(None) => break,
            Err(e) if e.code == ErrorCode::MemoryLimitExceeded && rows > 1 => {
                row_limit = rows.div_ceil(2);
                cursor = start;
                continue;
            }
            Err(e) => return Err(e),
        };
        drop(charge);
        let last = cursor.0 == build.num_batches();
        let mut next_state_writer = if !last {
            params.metrics.add_spill_files(1);
            Some(
                params
                    .spill_runtime
                    .create_spill_file("grace_subquery_state")
                    .map_err(ExecError::from_io)?,
            )
        } else {
            None
        };

        for pi in 0..probe.num_batches() {
            check_cancelled(params.cancelled, params.parent_cancelled)?;
            let p = probe.read_batch(pi).map_err(ExecError::from_io)?.compact();
            let n = p.num_rows;
            let prev_batch = state_reader
                .as_ref()
                .map(|r| r.read_batch(pi).map_err(ExecError::from_io))
                .transpose()?;
            let mut matched = if let Some(prev) = &prev_batch {
                let FlatVector::Boolean { values, .. } = prev.column(0).to_flat() else {
                    unreachable!()
                };
                (0..n).map(|i| values.is_set(i)).collect::<Vec<_>>()
            } else {
                vec![false; n]
            };
            let mut unknown = (params.join_type == JoinType::LeftMarkIn).then(|| {
                if let Some(prev) = &prev_batch {
                    let FlatVector::Boolean { values, .. } = prev.column(1).to_flat() else {
                        unreachable!()
                    };
                    (0..n).map(|i| values.is_set(i)).collect::<Vec<_>>()
                } else {
                    vec![false; n]
                }
            });
            let mut chunk_single_ids =
                (params.join_type == JoinType::Single).then(|| vec![NULL_ROW_SENTINEL; n]);

            table.probe_into_state(
                &p,
                &probe_programs,
                params,
                facts,
                &mut matched,
                unknown.as_deref_mut(),
                chunk_single_ids.as_deref_mut(),
            )?;

            let merged_single = if params.join_type == JoinType::Single {
                let dt = scalar_dt.as_ref().expect("scalar type checked");
                let build_col = table.build.columns.first().ok_or_else(|| {
                    ExecError::internal("Missing scalar payload column on Single build")
                })?;
                let prev_payload = prev_batch.as_ref().map(|b| &b.columns[1]);
                Some(merge_single_payload(
                    prev_payload,
                    build_col,
                    chunk_single_ids.as_deref().unwrap(),
                    dt,
                )?)
            } else {
                None
            };

            if let Some(writer) = next_state_writer.as_mut() {
                let state_cols = match params.join_type {
                    JoinType::LeftMark => vec![Vector::Flat(FlatVector::Boolean {
                        values: Bitmap::from_bools(&matched),
                        nulls: None,
                        len: n,
                    })],
                    JoinType::LeftMarkIn => vec![
                        Vector::Flat(FlatVector::Boolean {
                            values: Bitmap::from_bools(&matched),
                            nulls: None,
                            len: n,
                        }),
                        Vector::Flat(FlatVector::Boolean {
                            values: Bitmap::from_bools(unknown.as_deref().unwrap()),
                            nulls: None,
                            len: n,
                        }),
                    ],
                    JoinType::Single => vec![
                        Vector::Flat(FlatVector::Boolean {
                            values: Bitmap::from_bools(&matched),
                            nulls: None,
                            len: n,
                        }),
                        merged_single.unwrap(),
                    ],
                    _ => unreachable!(),
                };
                let state_batch =
                    RowVector::new_with_rows(Arc::clone(&state_schema), state_cols, n)
                        .map_err(ExecError::from_vector)?;
                let written = writer
                    .write_batch(&state_batch)
                    .map_err(ExecError::from_io)?;
                params.metrics.add_spilled_bytes(written);
            } else {
                let trailing = match params.join_type {
                    JoinType::LeftMark => build_mark_vector(&matched, None),
                    JoinType::LeftMarkIn => build_mark_vector(&matched, unknown.as_deref()),
                    JoinType::Single => merged_single.unwrap(),
                    _ => unreachable!(),
                };
                emit_subquery_batch(&p, trailing, params, out)?;
            }
        }
        state_reader = next_state_writer
            .map(|w| w.finish().map_err(ExecError::from_io))
            .transpose()?;
        built = true;
    }

    // Settle probe rows if the build had zero active rows or trailing empty frames.
    if state_reader.is_some() || !built {
        let uncorrelated_in =
            params.join_type == JoinType::LeftMarkIn && params.build_keys.len() == 1;
        for pi in 0..probe.num_batches() {
            check_cancelled(params.cancelled, params.parent_cancelled)?;
            let p = probe.read_batch(pi).map_err(ExecError::from_io)?.compact();
            let n = p.num_rows;
            if n == 0 {
                continue;
            }
            let trailing = if let Some(reader) = &state_reader {
                let prev = reader.read_batch(pi).map_err(ExecError::from_io)?;
                match params.join_type {
                    JoinType::LeftMark => prev.columns[0].clone(),
                    JoinType::LeftMarkIn => {
                        let FlatVector::Boolean { values: m_bits, .. } = prev.column(0).to_flat()
                        else {
                            unreachable!()
                        };
                        let FlatVector::Boolean { values: u_bits, .. } = prev.column(1).to_flat()
                        else {
                            unreachable!()
                        };
                        let matched: Vec<bool> = (0..n).map(|i| m_bits.is_set(i)).collect();
                        let unknown: Vec<bool> = (0..n).map(|i| u_bits.is_set(i)).collect();
                        build_mark_vector(&matched, Some(&unknown))
                    }
                    JoinType::Single => prev.columns[1].clone(),
                    _ => unreachable!(),
                }
            } else {
                match params.join_type {
                    JoinType::LeftMark => Vector::new_constant(ScalarValue::Boolean(false), n),
                    JoinType::Single => {
                        Vector::new_null(scalar_dt.clone().expect("scalar type checked"), n)
                    }
                    JoinType::LeftMarkIn => {
                        if !uncorrelated_in || facts.is_none_or(|f| f.build_is_empty) {
                            Vector::new_constant(ScalarValue::Boolean(false), n)
                        } else if facts.is_some_and(|f| f.build_has_null) {
                            Vector::new_null(DataType::Boolean, n)
                        } else {
                            let key_vecs = probe_programs.eval(&params.probe_keys, &p)?;
                            let flat = key_vecs[0].to_flat();
                            let matched = vec![false; n];
                            let unknown: Vec<bool> = (0..n).map(|r| flat.is_null(r)).collect();
                            build_mark_vector(&matched, Some(&unknown))
                        }
                    }
                    _ => unreachable!(),
                }
            };
            emit_subquery_batch(&p, trailing, params, out)?;
        }
    }
    Ok(())
}
