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

mod partition;
mod subquery;
mod writers;

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::Ordering;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::SpillFileReader;
use goose_vector::SpillRuntime;
use goose_vector::Vector;

#[cfg(feature = "test-utils")]
pub use self::partition::chunked_join;
#[cfg(feature = "test-utils")]
pub use self::partition::execute_single_partition;
pub use self::partition::execute_single_partition_with_facts;
pub use self::subquery::chunked_subquery_join;
pub use self::writers::GraceBuildCollector;
pub use self::writers::GraceBuildOutcome;
pub use self::writers::GracePartitionWriters;
pub use self::writers::StagedSpillPartition;
use crate::config::FastPathSwitches;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::metrics::OperatorMetrics;
use crate::operators::exchange::KeyPrograms;
use crate::operators::hash_join::HashJoinTable;
use crate::operators::hash_join::JoinKeys;
use crate::operators::hash_join::JoinProbeScratch;
use crate::operators::hash_join::ProbeSpec;
use crate::operators::subquery_join::BuildDomainFacts;
use crate::primitives::radix_scatter::RadixIndexScatter;
use crate::primitives::radix_scatter::SkewDetector;
use crate::spill_buffer::spill_decode_scratch;
use crate::spill_buffer::spill_working_bytes;
/// Fallback input bytes packed into one chunked-join table when neither a memory pool nor host
/// memory capacity is available.
const UNPOOLED_CHUNK_BYTES: usize = 64 << 20;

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

fn unpooled_chunk_bytes(host: &goose_ir::GlobalContext) -> usize {
    match host.memory_capacity_bytes() {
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
    crate::operators::check_cancelled(cancelled, parent_cancelled, "Query cancelled")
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
pub fn reset_level2_in_memory_join_count() {
    crate::ExecGlobalContext::current()
        .level2_in_memory_joins
        .store(0, Ordering::SeqCst);
}

#[cfg(feature = "test-utils")]
pub fn level2_in_memory_join_count() -> usize {
    crate::ExecGlobalContext::current()
        .level2_in_memory_joins
        .load(Ordering::SeqCst)
}

/// Observed only while partitioning a spilled build. Tracks both integer `[min, max]` bounds
/// and a compact lock-free Bloom filter so selective spilled builds retain high-selectivity
/// probe-side Parquet scan pruning without unbounded memory growth.
pub struct SpillKeyRange {
    key: usize,
    target: Field,
    low: AtomicI64,
    high: AtomicI64,
    bloom: Option<Box<[std::sync::atomic::AtomicU64]>>,
}

impl SpillKeyRange {
    pub fn new(
        key: usize,
        target: &Field,
        build_type: &DataType,
        pool_limit_bytes: Option<usize>,
    ) -> Option<Arc<Self>> {
        if target.data_type != *build_type
            || !matches!(
                build_type,
                DataType::Int32 | DataType::Int64 | DataType::Date32 | DataType::TimestampMicros
            )
        {
            return None;
        }
        // Keep the lock-free Bloom array strictly bounded (`<= 256 KiB` and `<= pool_limit / 128`).
        let budget = pool_limit_bytes
            .filter(|&lim| lim < usize::MAX)
            .map_or(64 << 10, |lim| (lim / 128).min(256 << 10));
        let bloom = if budget >= 4096 {
            let words = (budget / size_of::<u64>())
                .next_power_of_two()
                .min(256 * 1024 / size_of::<u64>());
            let words = if words * size_of::<u64>() > budget {
                (words / 2).max(64)
            } else {
                words.max(64)
            };
            Some(
                (0..words)
                    .map(|_| std::sync::atomic::AtomicU64::new(0))
                    .collect::<Vec<_>>()
                    .into_boxed_slice(),
            )
        } else {
            None
        };
        Some(Arc::new(Self {
            key,
            target: target.clone(),
            low: AtomicI64::new(i64::MAX),
            high: AtomicI64::new(i64::MIN),
            bloom,
        }))
    }

    fn observe(&self, vector: &Vector) {
        fn observe_slice<T: Copy + Into<i64>>(
            values: &[T],
            bloom: Option<&[std::sync::atomic::AtomicU64]>,
        ) -> Option<(i64, i64)> {
            let (first, rest) = values.split_first()?;
            let first_v: i64 = (*first).into();
            if let Some(blocks) = bloom {
                goose_vector::BloomFilter::insert_i64_atomic(blocks, first_v);
                let mut lo = first_v;
                let mut hi = first_v;
                for &v in rest {
                    let iv: i64 = v.into();
                    lo = lo.min(iv);
                    hi = hi.max(iv);
                    goose_vector::BloomFilter::insert_i64_atomic(blocks, iv);
                }
                Some((lo, hi))
            } else {
                Some(rest.iter().fold((first_v, first_v), |(lo, hi), &v| {
                    let iv: i64 = v.into();
                    (lo.min(iv), hi.max(iv))
                }))
            }
        }
        let bloom = self.bloom.as_deref();
        // Including physical values under nulls or unreferenced dictionary
        // entries can widen an advisory range, and can never exclude a match.
        let limits = match vector {
            Vector::Dictionary(d) => return self.observe(&d.values.to_vector()),
            Vector::Flat(FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. }) => {
                observe_slice(values, bloom)
            }
            Vector::Flat(
                FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. },
            ) => observe_slice(values, bloom),
            Vector::Constant(c) => match c.value() {
                goose_ir::ScalarValue::Int32(v) | goose_ir::ScalarValue::Date32(v) => {
                    let iv = i64::from(*v);
                    if let Some(blocks) = bloom {
                        goose_vector::BloomFilter::insert_i64_atomic(blocks, iv);
                    }
                    Some((iv, iv))
                }
                goose_ir::ScalarValue::Int64(v) | goose_ir::ScalarValue::TimestampMicros(v) => {
                    if let Some(blocks) = bloom {
                        goose_vector::BloomFilter::insert_i64_atomic(blocks, *v);
                    }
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
        let mut rf = if lo > hi {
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
        if lo <= hi
            && let Some(blocks) = self.bloom.as_deref()
        {
            let words: Vec<u64> = blocks
                .iter()
                .map(|word| word.load(Ordering::Relaxed))
                .collect();
            let set_bits: u64 = words.iter().map(|w| u64::from(w.count_ones())).sum();
            let total_bits = (words.len() as u64).saturating_mul(64);
            // Attach the Bloom filter only when non-empty and not saturated (< 75% bit density),
            // preserving ~90%+ probe pruning on selective spilled builds while avoiding probe
            // overhead on high-cardinality full-table builds.
            if set_bits > 0 && set_bits.saturating_mul(4) < total_bits.saturating_mul(3) {
                let bloom = goose_vector::BloomFilter::from_built_blocks(words, None);
                if let Some(with_bf) = rf.clone().with_bloom(bloom) {
                    rf = with_bf;
                }
            }
        }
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
    pub subquery_facts: Option<BuildDomainFacts>,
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

    fn build_params<'a>(
        &'a self,
        ctx: &GracePartitionContext<'a>,
        drivers: usize,
    ) -> GraceJoinParams<'a> {
        let host = ctx
            .memory_pool
            .as_ref()
            .and_then(|p| p.host().cloned())
            .unwrap_or_else(goose_ir::GlobalContext::current);
        GraceJoinParams {
            plan: self,
            host,
            batch_size: ctx.batch_size,
            drivers,
            memory_pool: ctx.memory_pool.clone(),
            cancelled: ctx.cancelled,
            parent_cancelled: ctx.parent_cancelled,
            fast_paths: ctx.fast_paths,
        }
    }

    pub(crate) fn push_partition(
        &self,
        (build, probe): JoinPartition,
        ctx: &GracePartitionContext<'_>,
        parallel: bool,
        emit: &mut Emit<'_>,
    ) -> exn::Result<Option<JoinPartition>, ExecError> {
        let params = self.build_params(ctx, if parallel { 1 } else { ctx.num_drivers });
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

    /// Executes every sealed partition in `self` with optional global [`BuildDomainFacts`],
    /// supporting all standard join types as well as `LeftMark`, `LeftMarkIn`, and `Single`.
    #[cfg(feature = "test-utils")]
    pub fn execute_all_with_facts(
        mut self,
        ctx: &GracePartitionContext<'_>,
        facts: Option<BuildDomainFacts>,
        emit: &mut Emit<'_>,
    ) -> exn::Result<(), ExecError> {
        let effective_facts = facts.or(self.subquery_facts);
        let partitions = std::mem::take(&mut self.partitions);
        let params = self.build_params(ctx, ctx.num_drivers.max(1));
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

pub struct GracePartitionContext<'a> {
    pub batch_size: usize,
    pub num_drivers: usize,
    pub memory_pool: Option<Arc<MemoryPool>>,
    pub cancelled: Option<&'a AtomicBool>,
    pub parent_cancelled: Option<&'a AtomicBool>,
    pub fast_paths: &'a FastPathSwitches,
}

type Emit<'a> = dyn FnMut(RowVector) -> exn::Result<(), ExecError> + 'a;

pub struct GraceJoinParams<'a> {
    pub plan: &'a GraceSource,
    pub host: Arc<goose_ir::GlobalContext>,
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
