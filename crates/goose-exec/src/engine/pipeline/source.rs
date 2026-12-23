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

//! Pipeline sources: table scans with pushed projections and runtime filters, unions,
//! and materialized children.

use std::collections::HashSet;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_vector::Bitmap;
use goose_vector::BloomFilter;
use goose_vector::IoError;
use goose_vector::IoMorsel;
use goose_vector::MorselBatchCursor;
use goose_vector::MorselCursor;
use goose_vector::MorselPoll;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::RuntimeFilterKind;
use goose_vector::ScanMorsels;
use goose_vector::SelectivityVector;
use goose_vector::TableSource;
use goose_vector::Vector;
use parking_lot::Mutex;

use super::Rank;
use super::join_filters::UnionSemiFilterSpec;
use super::union::execute_filtered_union;
use crate::ProfileOperatorKind as Kind;
use crate::ProfileRuntimeFilterMeta as RfMeta;
use crate::config::ExecutionConfig;
use crate::config::StageScanBloom;
use crate::config::WorkLeaseUnitKind;
use crate::distributed::work_lease::ControlLaneWorkLeaseFetcher;
use crate::distributed::work_lease::DynamicWorkLeaseClient;
use crate::distributed::work_lease::LeaseConfig;
use crate::engine::ExecutionContext;
use crate::engine::buffer_batches;
use crate::engine::execute_node_stream;
use crate::engine::grouping::GroupingRequest;
use crate::engine::grouping::compute_step_needed_cols;
use crate::engine::grouping::execute_grouping_filtered;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::sort::SplitRank;
use crate::operators::sort::TopNCutoff;
use crate::planner::PhysicalPlan;

/// Push join-key-only drops through the initial chain of probes to the scan.
fn fold_elided_join_projections(
    spec: &TableScanSpec,
    steps: &mut [StreamStep],
) -> exn::Result<Option<Vec<usize>>, ExecError> {
    let mut has_drop = false;
    let prefix = steps
        .iter()
        .take_while(|step| match step {
            StreamStep::ElidedJoinProject { left_indices, .. } => {
                has_drop |= left_indices.is_some();
                true
            }
            StreamStep::HashJoinProbe {
                table,
                residual_filter: None,
                ..
            } => !crate::operators::hash_join::emits_build_after_probe(table.join_type),
            _ => false,
        })
        .count();
    if !has_drop {
        return Ok(spec.projection.clone());
    }
    let scan = spec.try_projected_schema().map_err(ExecError::from)?;
    let schema_at = |after: usize| -> &Schema {
        if after == 0 {
            return &scan;
        }
        match &steps[after - 1] {
            StreamStep::ElidedJoinProject { output_schema, .. }
            | StreamStep::HashJoinProbe { output_schema, .. } => output_schema,
            _ => unreachable!(),
        }
    };
    let mut needed: Vec<usize> = (0..schema_at(prefix).len()).collect();
    let mut rewrites = Vec::with_capacity(prefix);
    for i in (0..prefix).rev() {
        let input = schema_at(i);
        let mut left_out = Vec::new();
        let mut right_out = Vec::new();
        let (keys, full_right) = match &steps[i] {
            StreamStep::ElidedJoinProject { left_indices, .. } => {
                left_out.extend(
                    needed
                        .iter()
                        .map(|&slot| left_indices.as_ref().map_or(slot, |l| l[slot])),
                );
                (&[][..], Some(0))
            }
            StreamStep::HashJoinProbe {
                table,
                probe_keys,
                probe_schema,
                output_projection,
                ..
            } => {
                for &slot in &needed {
                    let (left, right) = crate::planner::properties::join_input_slots(
                        slot,
                        probe_schema.len(),
                        output_projection.as_ref(),
                    );
                    left_out.extend(left);
                    right_out.extend(right);
                }
                let full_right =
                    if matches!(table.join_type, JoinType::LeftSemi | JoinType::LeftAnti) {
                        Some(0)
                    } else {
                        table
                            .right_col_map
                            .is_none()
                            .then_some(table.build_batch.columns.len())
                    };
                (probe_keys.as_slice(), full_right)
            }
            _ => unreachable!(),
        };
        let output = Arc::new(schema_at(i + 1).project(&needed).map_err(ExecError::from)?);
        needed.clone_from(&left_out);
        let mut refs = HashSet::new();
        for key in keys {
            key.referenced_ids_in(input, &mut refs);
        }
        for key in refs {
            let Some(slot) = input.index_of_id(key) else {
                return Ok(spec.projection.clone());
            };
            needed.push(slot);
        }
        needed.sort_unstable();
        needed.dedup();
        let mut positions = vec![0; input.len()];
        for (position, &slot) in needed.iter().enumerate() {
            positions[slot] = position;
        }
        for slot in &mut left_out {
            *slot = positions[*slot];
        }
        let identity = left_out.iter().copied().eq(0..needed.len())
            && full_right.is_some_and(|n| right_out.iter().copied().eq(0..n));
        let projection = (!identity).then_some((left_out, right_out));
        rewrites.push((
            input.project(&needed).map_err(ExecError::from)?,
            output,
            projection,
        ));
    }
    // Commit only after every probe key resolved, so a refused fold keeps the original chain.
    for (step, (input, output, projection)) in steps.iter_mut().zip(rewrites.into_iter().rev()) {
        match step {
            StreamStep::ElidedJoinProject {
                left_indices,
                output_schema,
                ..
            } => {
                *left_indices = projection.map(|(left, _)| left);
                *output_schema = output;
            }
            StreamStep::HashJoinProbe {
                probe_schema,
                output_schema,
                output_projection,
                ..
            } => {
                *probe_schema = input;
                *output_schema = output;
                *output_projection = projection;
            }
            _ => unreachable!(),
        }
    }
    if let Some(original) = &spec.projection {
        for slot in &mut needed {
            *slot = original[*slot];
        }
    }
    Ok((!needed.iter().copied().eq(0..spec.schema.len())).then_some(needed))
}

/// A whole file of a scan, placed like a storage range before the file is opened.
#[derive(Debug)]
struct WholeFile {
    index: usize,
    name: String,
    bytes: u64,
}

impl goose_vector::CustomMorsel for WholeFile {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn estimated_storage_bytes(&self) -> Option<u64> {
        Some(self.bytes)
    }

    fn locality_key(&self) -> Option<&str> {
        Some(&self.name)
    }
}

/// A whole file holds at most this multiple of one worker's average bytes. Placement fills
/// owners to 125% of the average before any overflows, so an owner exceeds that by at most
/// one such file, while every worker opens only its own files instead of every footer.
const MAX_WHOLE_FILE_SKEW: u128 = 2;

/// Which of `files` this worker owns, placed with the stage's range placement as ranges
/// that are never subdivided. Every worker computes the same owners from the same listing,
/// so the owners partition the files. Declines a listing with fewer files than workers,
/// which would leave a worker idle, or with a file larger than `MAX_WHOLE_FILE_SKEW`
/// workers' average share.
pub fn owned_whole_files(
    files: &[(&str, u64)],
    ring: &[u64],
    shard: usize,
    shared_cache: bool,
    pool: Option<Arc<crate::memory_pool::MemoryPool>>,
) -> exn::Result<Option<Vec<bool>>, ExecError> {
    let bytes = |size: u64| u128::from(size.max(1));
    let total: u128 = files.iter().map(|&(_, size)| bytes(size)).sum();
    let largest = files.iter().map(|&(_, size)| bytes(size)).max();
    if files.len() < ring.len()
        || largest.is_none_or(|largest| largest * ring.len() as u128 > total * MAX_WHOLE_FILE_SKEW)
    {
        return Ok(None);
    }
    let mut units: Vec<IoMorsel> = files
        .iter()
        .enumerate()
        .map(|(index, &(name, bytes))| {
            IoMorsel::custom(WholeFile {
                index,
                name: name.to_owned(),
                bytes,
            })
        })
        .collect();
    let Some(placements) =
        crate::engine::affinity::Placements::inventory(&units, 1, ring.len(), false, pool)?
    else {
        return Ok(None);
    };
    placements.retain(&mut units, ring, shard, shared_cache)?;
    let mut owned = vec![false; files.len()];
    for unit in &units {
        if let Some(file) = unit.downcast_custom::<WholeFile>() {
            owned[file.index] = true;
        }
    }
    Ok(Some(owned))
}

/// The scan column carrying a global TopN's primary key, with the cutoff its drivers share.
pub struct ScanTopN {
    output: usize,
    cutoff: Arc<TopNCutoff>,
}

impl ScanTopN {
    /// Follows the primary key from the TopN input back through filters and plain column
    /// projections to a scan output column. Any other step may change or add rows.
    ///
    /// A skipped split also skips every error its rows would raise, so the scan filters,
    /// every step expression and every ordering key must be infallible over their inputs.
    fn new(
        cutoff: &Arc<TopNCutoff>,
        steps: &[StreamStep],
        scan: &Schema,
        infallible_filters: bool,
    ) -> Option<Self> {
        if !infallible_filters {
            return None;
        }
        let infallible =
            |expr: &Expr, schema: &Schema| goose_function::expr_is_infallible(expr, Some(schema));
        let mut schema = scan;
        for step in steps {
            match step {
                StreamStep::RuntimeFilter { .. } => {}
                StreamStep::Filter { op, .. } if infallible(&op.predicate, schema) => {}
                StreamStep::Project { op, .. }
                    if op.exprs.iter().all(|expr| infallible(expr, schema)) =>
                {
                    schema = op.output_schema.as_ref();
                }
                _ => return None,
            }
        }
        if !cutoff
            .order()
            .iter()
            .all(|key| infallible(&key.expr, schema))
        {
            return None;
        }
        let primary = cutoff.primary();
        let mut expr = &primary.expr;
        for step in steps.iter().rev() {
            if let StreamStep::Project { op, .. } = step {
                let index = column_index(expr, &op.output_schema)?;
                expr = op.exprs.get(index)?;
            }
        }
        let output = column_index(expr, scan)?;
        (scan.field(output).data_type == primary.expr.get_type()).then(|| Self {
            output,
            cutoff: Arc::clone(cutoff),
        })
    }

    /// Orders splits by the best primary key their statistics allow, so the first splits
    /// read tighten the cutoff that lets later ones be skipped. The order is stable. Splits
    /// keep their planned order when none has bounds or the ranking cannot be charged.
    /// Cancellation is checked at least every 256 splits ranked, compared, merged, wrapped
    /// in a check or moved; a cancelled schedule leaves every split in `splits`.
    ///
    /// Returns, per reordered split, a check that holds once the cutoff dominates it, so
    /// read-ahead can pass over it; empty when the splits keep their planned order. The
    /// workspace stays charged for the ranks, the checks and the read-ahead plan the
    /// source builds from them, all sized by the retained splits.
    pub fn schedule(
        &self,
        source: &dyn TableSource,
        splits: &mut [IoMorsel],
        pool: Option<Arc<MemoryPool>>,
        check_cancelled: &dyn Fn() -> exn::Result<(), ExecError>,
    ) -> exn::Result<Vec<Option<goose_vector::SplitSkipCheck>>, ExecError> {
        /// Units of work between cancellation checks.
        const CHECK_EVERY: usize = 256;
        let len = splits.len();
        let mut steps = 0usize;
        let mut tick = || {
            steps += 1;
            if steps.is_multiple_of(CHECK_EVERY) {
                check_cancelled()
            } else {
                Ok(())
            }
        };
        let rank = std::mem::size_of::<SplitRank>();
        let index = std::mem::size_of::<usize>();
        let check = std::mem::size_of::<Option<goose_vector::SplitSkipCheck>>()
            // The check's shared allocation: two counts, three captured handles and the
            // split's index.
            .saturating_add(2 * index + 3 * index + index);
        // A source's read-ahead plan per split: an entry in the order, in the set of planned
        // slots and with its check, both while the plan is built and as it is kept.
        let plan = index
            .saturating_mul(3)
            .saturating_add(std::mem::size_of::<goose_vector::SplitSkipCheck>())
            .saturating_mul(2);
        let retained_per_split = rank.saturating_add(check).saturating_add(plan);
        let mut workspace = MemoryReservation::new(pool, "TopNScanSchedule");
        // The ranks, the order and its merge buffer, the checks and the read-ahead plan.
        let fixed = len.saturating_mul(index.saturating_mul(2).saturating_add(retained_per_split));
        if workspace.try_grow(fixed).is_err() {
            return Ok(Vec::new());
        }
        check_cancelled()?;
        let mut ranks = Vec::with_capacity(len);
        let mut known = false;
        let mut value_bytes = 0usize;
        for split in splits.iter() {
            tick()?;
            // Bound bytes are charged before they are copied and stay charged with the rank.
            let mut refused = false;
            let bounds = source.split_sort_bounds(split, self.output, &mut |bytes| {
                refused = workspace.try_grow(bytes).is_err();
                value_bytes = value_bytes.saturating_add(bytes);
                !refused
            });
            if refused {
                return Ok(Vec::new());
            }
            let rank = self.cutoff.split_order(bounds);
            known |= !matches!(rank, SplitRank::Unknown);
            ranks.push(rank);
        }
        if !known {
            return Ok(Vec::new());
        }

        // A bottom-up stable merge sort of split indices: short runs, then merge passes
        // that check for cancellation as they place each index.
        let before = |a: usize, b: usize| self.cutoff.rank_cmp(&ranks[a], &ranks[b]).is_lt();
        let mut order: Vec<usize> = Vec::with_capacity(len);
        for split in 0..len {
            tick()?;
            order.push(split);
        }
        for run in order.chunks_mut(CHECK_EVERY) {
            check_cancelled()?;
            run.sort_by(|&a, &b| self.cutoff.rank_cmp(&ranks[a], &ranks[b]));
        }
        let mut merged = vec![0usize; len];
        let mut width = CHECK_EVERY;
        while width < len {
            for start in (0..len).step_by(width.saturating_mul(2)) {
                let middle = start.saturating_add(width).min(len);
                let end = middle.saturating_add(width).min(len);
                let (mut left, mut right) = (start, middle);
                for slot in &mut merged[start..end] {
                    tick()?;
                    let take_right =
                        right < end && (left == middle || before(order[right], order[left]));
                    let from = if take_right { &mut right } else { &mut left };
                    *slot = order[*from];
                    *from += 1;
                }
            }
            std::mem::swap(&mut order, &mut merged);
            width = width.saturating_mul(2);
        }
        drop(merged);

        // Every split keeps its rank behind one shared allocation, and the workspace stays
        // charged while any check can still run.
        let mut checks = Vec::with_capacity(len);
        let ranks = Arc::new(ranks);
        let retained = len
            .saturating_mul(retained_per_split)
            .saturating_add(value_bytes);
        if retained < workspace.bytes() {
            workspace.shrink(workspace.bytes() - retained);
        }
        let charge = Arc::new(workspace);
        for &split in &order {
            tick()?;
            if matches!(ranks[split], SplitRank::Unknown) {
                checks.push(None);
                continue;
            }
            let cutoff = Arc::clone(&self.cutoff);
            let ranks = Arc::clone(&ranks);
            let charge = Arc::clone(&charge);
            let check: goose_vector::SplitSkipCheck = Arc::new(move || {
                let _charge = &charge;
                cutoff.dominates_rank(&ranks[split])
            });
            checks.push(Some(check));
        }

        // Move each split to its place by following the permutation's cycles. A cancelled
        // move leaves every split in `splits`, in some order.
        const PLACED: usize = usize::MAX;
        for start in 0..len {
            let mut at = start;
            loop {
                let from = std::mem::replace(&mut order[at], PLACED);
                if from == PLACED || from == start {
                    break;
                }
                tick()?;
                splits.swap(at, from);
                at = from;
            }
        }
        Ok(checks)
    }

    /// Reads `split`'s bounds with their bytes charged, and decides on them. Bounds whose
    /// charge is refused are unknown, so the split is kept.
    fn decide(
        &self,
        source: &dyn TableSource,
        split: &IoMorsel,
        decide: impl FnOnce(&TopNCutoff, Option<&goose_vector::SplitSortBounds>) -> bool,
    ) -> bool {
        if self.cutoff.version() == 0 {
            return false;
        }
        let mut charge =
            MemoryReservation::new(self.cutoff.memory_pool().cloned(), "TopNScanProbe");
        let bounds = source.split_sort_bounds(split, self.output, &mut |bytes| {
            charge.try_grow(bytes).is_ok()
        });
        decide(&self.cutoff, bounds.as_ref())
    }

    /// Whether no row of `split` can reach the TopN result, checked before it is read.
    /// Counts the split as pruned; the caller must then skip it.
    pub(in crate::engine) fn excludes(&self, source: &dyn TableSource, split: &IoMorsel) -> bool {
        self.decide(source, split, TopNCutoff::excludes_split)
    }

    /// [`Self::excludes`] without counting, for readiness probes and lookahead that must
    /// neither wait on nor start reads of a split that will be skipped.
    pub(in crate::engine) fn would_exclude(
        &self,
        source: &dyn TableSource,
        split: &IoMorsel,
    ) -> bool {
        self.decide(source, split, TopNCutoff::dominates)
    }
}

fn column_index(expr: &Expr, schema: &Schema) -> Option<usize> {
    match expr {
        Expr::Column {
            id,
            qualifier,
            name,
            ..
        } => schema.resolve_column(*id, qualifier.as_deref(), name),
        _ => None,
    }
}

/// Converts a committed exchange [`goose_ir::ScanKeySet`] into a typed [`RuntimeFilter`]
/// supporting `Int32`, `Int64`, `Date32`, `TimestampMicros`, and `i64`-fitting `Decimal`.
pub(crate) fn runtime_filter_from_scan_key_set(
    field: &goose_ir::Field,
    set: &goose_ir::ScanKeySet,
) -> Option<RuntimeFilter> {
    if matches!(field.data_type, DataType::Int32 | DataType::Int64) {
        return Some(RuntimeFilter::from_exchange_keys(field, set));
    }
    if !matches!(
        field.data_type,
        DataType::Date32 | DataType::TimestampMicros | DataType::Decimal(..)
    ) {
        return None;
    }
    let span = set.max.abs_diff(set.base);
    let capacity = (set.words.len() as u64).saturating_mul(64);
    let is_bloom = set.is_bloom || span >= capacity;
    let occupied: u64 = set.words.iter().map(|w| u64::from(w.count_ones())).sum();
    let domain = if is_bloom {
        capacity
    } else {
        span.saturating_add(1).min(capacity)
    };
    let density = occupied as f64 / domain.max(1) as f64;
    let (bitset, sel) = if is_bloom {
        (None, density.powi(3))
    } else {
        (Some(set.words.clone().into()), density)
    };
    let mut rf = RuntimeFilter::from_int_domain(
        &field.name,
        &field.data_type,
        set.base,
        set.max,
        bitset,
        sel,
    )?;
    if is_bloom
        && let RuntimeFilterKind::Int32 { bloom, .. } | RuntimeFilterKind::Int64 { bloom, .. } =
            &mut rf.kind
    {
        *bloom = Some(Arc::new(BloomFilter::from_blocks(set.words.clone())));
    }
    Some(rf)
}

/// Converts a single-column `Utf8` [`StageScanBloom`] with bounds into a native
/// `RuntimeFilterKind::Utf8` so storage readers can prune dictionaries and pages directly.
pub(crate) fn utf8_runtime_filter_from_scan_bloom(
    field: &goose_ir::Field,
    bloom: &StageScanBloom,
) -> Option<RuntimeFilter> {
    if bloom.is_empty {
        return Some(RuntimeFilter::empty_for_type(&field.name, &field.data_type));
    }
    if field.data_type != DataType::Utf8 || bloom.words.is_empty() {
        return None;
    }
    let (min, max) = bloom.utf8_bounds.as_ref()?;
    let mut rf = RuntimeFilter::empty(&field.name).with_selectivity(0.25);
    rf.kind = RuntimeFilterKind::Utf8 {
        min: min.clone(),
        max: max.clone(),
        bloom: Arc::new(BloomFilter::from_blocks(Arc::clone(&bloom.words))),
    };
    Some(rf)
}

struct CompiledScanBloom {
    projected_slots: Vec<usize>,
    bloom: Arc<BloomFilter>,
    is_empty: bool,
}

impl CompiledScanBloom {
    fn filter_batch(&self, batch: RowVector) -> Option<RowVector> {
        let len = batch.num_rows;
        if len == 0 {
            return None;
        }
        if self.is_empty {
            return None;
        }
        if let Some(sel) = &batch.selection
            && sel.active_count() == 0
        {
            return None;
        }
        let width = self.projected_slots.len();
        if width == 0 {
            return Some(batch);
        }
        let mut hashes = vec![0u64; len];
        for (idx, &slot) in self.projected_slots.iter().enumerate() {
            let col = batch.columns.get(slot)?;
            goose_function::hash_key_column(col, &mut hashes, idx, width);
        }
        let existing_bm = batch.selection.as_ref().and_then(|s| s.as_bitmap());
        let num_words = len.div_ceil(64);
        let mut out_words = MutableBuffer::<u64>::with_capacity(num_words);
        let mut kept = 0usize;
        for w in 0..num_words {
            let base = w * 64;
            let end = (base + 64).min(len);
            let active_word = match existing_bm {
                Some(bm) => bm.get_word(w),
                None => {
                    if end - base == 64 {
                        u64::MAX
                    } else {
                        (1u64 << (end - base)) - 1
                    }
                }
            };
            if active_word == 0 {
                out_words.push(0);
                continue;
            }
            let mut word = 0u64;
            let mut rem = active_word;
            while rem != 0 {
                let bit = rem.trailing_zeros() as usize;
                rem &= rem - 1;
                let row = base + bit;
                let any_null = self
                    .projected_slots
                    .iter()
                    .any(|&slot| batch.columns[slot].is_null(row));
                if !any_null && self.bloom.might_contain_hash(hashes[row]) {
                    word |= 1u64 << bit;
                    kept += 1;
                }
            }
            out_words.push(word);
        }
        if kept == 0 {
            return None;
        }
        if kept == len && batch.selection.is_none() {
            return Some(batch);
        }
        Some(
            batch.with_selection(SelectivityVector::from_bitmap(Bitmap::from_raw_words(
                out_words.freeze(),
                len,
            ))),
        )
    }
}

struct BloomFilterMorselCursor {
    inner: Box<dyn MorselBatchCursor>,
    blooms: Arc<[CompiledScanBloom]>,
}

impl MorselBatchCursor for BloomFilterMorselCursor {
    fn poll_next_batch(&mut self) -> exn::Result<MorselPoll, IoError> {
        loop {
            match self.inner.poll_next_batch()? {
                MorselPoll::Batch(batch) => {
                    if let Some(filtered) = self
                        .blooms
                        .iter()
                        .try_fold(batch, |b, bloom| bloom.filter_batch(b))
                    {
                        return Ok(MorselPoll::Batch(filtered));
                    }
                }
                other => return Ok(other),
            }
        }
    }
}

struct FallbackBloomMorselCursor {
    source: Arc<dyn TableSource>,
    morsel: IoMorsel,
    batch_size: usize,
    headroom: usize,
    batches: Option<VecDeque<RowVector>>,
    blooms: Arc<[CompiledScanBloom]>,
}

impl MorselBatchCursor for FallbackBloomMorselCursor {
    fn poll_next_batch(&mut self) -> exn::Result<MorselPoll, IoError> {
        if self.batches.is_none() {
            if let Some((signal, observed)) = self.morsel.pending_io_signal() {
                return Ok(MorselPoll::PendingIo { signal, observed });
            }
            let mut queue = VecDeque::new();
            let blooms = &self.blooms;
            self.source.read_morsel_streaming(
                &self.morsel,
                self.batch_size,
                self.headroom,
                &mut |mut batch| {
                    for bloom in blooms.iter() {
                        match bloom.filter_batch(batch) {
                            Some(next) => batch = next,
                            None => return Ok(true),
                        }
                    }
                    queue.push_back(batch);
                    Ok(true)
                },
            )?;
            self.batches = Some(queue);
        }
        Ok(match self.batches.as_mut().unwrap().pop_front() {
            Some(batch) => MorselPoll::Batch(batch),
            None => MorselPoll::Done,
        })
    }
}

struct BloomFilteredTableSource {
    inner: Arc<dyn TableSource>,
    blooms: Arc<[CompiledScanBloom]>,
}

impl TableSource for BloomFilteredTableSource {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn supports_stable_rescan(&self) -> bool {
        self.inner.supports_stable_rescan()
    }

    fn prefers_cache_affinity(&self) -> bool {
        self.inner.prefers_cache_affinity()
    }

    fn host_page_cache(&self) -> bool {
        self.inner.host_page_cache()
    }

    fn scan_tail_rows(&self, split: &IoMorsel) -> usize {
        self.inner.scan_tail_rows(split)
    }

    fn split_scan_tail(
        &self,
        split: &IoMorsel,
        grain: usize,
    ) -> exn::Result<Option<(IoMorsel, IoMorsel)>, IoError> {
        self.inner.split_scan_tail(split, grain)
    }

    fn name(&self) -> &str {
        self.inner.name()
    }

    fn schema(&self) -> &Schema {
        self.inner.schema()
    }

    fn scan_schema(&self) -> &Schema {
        self.inner.scan_schema()
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        self.inner.estimated_size_bytes()
    }

    fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
        self.inner.estimated_row_count()
    }

    fn row_count_upper_bound(&self) -> Option<u64> {
        self.inner.row_count_upper_bound()
    }

    fn estimated_scan_input_bytes(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
    ) -> Option<u64> {
        self.inner.estimated_scan_input_bytes(projection, filters)
    }

    fn estimated_key_spread(&self, column: &str, filters: &[Expr]) -> Option<f64> {
        self.inner.estimated_key_spread(column, filters)
    }

    fn replayable_integer_bounds(&self, morsel: &IoMorsel, output: usize) -> Option<(i64, i64)> {
        self.inner.replayable_integer_bounds(morsel, output)
    }

    fn supports_exact_filter(&self, expr: &Expr) -> bool {
        self.inner.supports_exact_filter(expr)
    }

    fn supports_exact_runtime_filter(&self, rf: &RuntimeFilter) -> bool {
        self.inner.supports_exact_runtime_filter(rf)
    }

    fn supports_unprojected_filters(&self) -> bool {
        self.inner.supports_unprojected_filters()
    }

    fn split_scan_bytes_from_ranges(&self) -> bool {
        self.inner.split_scan_bytes_from_ranges()
    }

    fn split_sort_bounds(
        &self,
        split: &IoMorsel,
        output: usize,
        charge: &mut dyn FnMut(usize) -> bool,
    ) -> Option<goose_vector::SplitSortBounds> {
        self.inner.split_sort_bounds(split, output, charge)
    }

    fn arm_morsels(&self, morsels: &[IoMorsel]) {
        self.inner.arm_morsels(morsels);
    }

    fn arm_morsels_ranked(
        &self,
        morsels: &[IoMorsel],
        skip: &[Option<goose_vector::SplitSkipCheck>],
        cancelled: &dyn Fn() -> bool,
    ) {
        self.inner.arm_morsels_ranked(morsels, skip, cancelled);
    }

    fn plan_morsels(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        morsel_size: usize,
    ) -> exn::Result<(Vec<IoMorsel>, goose_vector::ScanPlanStats), IoError> {
        self.inner.plan_morsels(projection, filters, morsel_size)
    }

    fn estimated_split_count(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        morsel_size: usize,
    ) -> exn::Result<usize, IoError> {
        self.inner
            .estimated_split_count(projection, filters, morsel_size)
    }

    fn plan_morsels_with_runtime_filters(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        morsel_size: usize,
    ) -> exn::Result<(Vec<IoMorsel>, goose_vector::ScanPlanStats), IoError> {
        self.inner.plan_morsels_with_runtime_filters(
            projection,
            filters,
            runtime_filters,
            morsel_size,
        )
    }

    fn plan_morsels_for_drivers(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        morsel_size: usize,
        drivers: usize,
    ) -> exn::Result<(Vec<IoMorsel>, goose_vector::ScanPlanStats), IoError> {
        self.inner.plan_morsels_for_drivers(
            projection,
            filters,
            runtime_filters,
            morsel_size,
            drivers,
        )
    }

    fn plan_local_morsels(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        morsel_size: usize,
        drivers: usize,
    ) -> exn::Result<(ScanMorsels, goose_vector::ScanPlanStats), IoError> {
        self.inner
            .plan_local_morsels(projection, filters, runtime_filters, morsel_size, drivers)
    }

    fn plan_worker_files(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        shared_filters: usize,
        morsel_size: usize,
        drivers: usize,
        assign: &mut goose_vector::source::FileOwners<'_>,
    ) -> exn::Result<Option<(Vec<IoMorsel>, goose_vector::ScanPlanStats)>, IoError> {
        self.inner.plan_worker_files(
            projection,
            filters,
            runtime_filters,
            shared_filters,
            morsel_size,
            drivers,
            assign,
        )
    }

    fn read_morsel_streaming(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
    ) -> exn::Result<(), IoError> {
        let blooms = &self.blooms;
        self.inner
            .read_morsel_streaming(morsel, batch_size, max_window_bytes, &mut |batch| {
                if let Some(filtered) = blooms
                    .iter()
                    .try_fold(batch, |b, bloom| bloom.filter_batch(b))
                {
                    on_batch(filtered)
                } else {
                    Ok(true)
                }
            })
    }

    fn open_morsel_cursor(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        max_bytes: usize,
    ) -> exn::Result<Option<Box<dyn MorselBatchCursor>>, IoError> {
        match self
            .inner
            .open_morsel_cursor(morsel, batch_size, max_bytes)?
        {
            Some(cursor) => Ok(Some(Box::new(BloomFilterMorselCursor {
                inner: cursor,
                blooms: Arc::clone(&self.blooms),
            }))),
            None => Ok(Some(Box::new(FallbackBloomMorselCursor {
                source: Arc::clone(&self.inner),
                morsel: morsel.clone(),
                batch_size,
                headroom: max_bytes,
                batches: None,
                blooms: Arc::clone(&self.blooms),
            }))),
        }
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        let batches = self.inner.read_morsel(morsel, batch_size)?;
        let mut out = Vec::with_capacity(batches.len());
        for batch in batches {
            if let Some(filtered) = self
                .blooms
                .iter()
                .try_fold(batch, |b, bloom| bloom.filter_batch(b))
            {
                out.push(filtered);
            }
        }
        Ok(out)
    }
}

struct LeasedMorselCursor {
    source: Arc<dyn TableSource>,
    slots: Vec<Mutex<Vec<IoMorsel>>>,
    client: DynamicWorkLeaseClient<u32>,
    buffered: Mutex<VecDeque<IoMorsel>>,
    estimated: usize,
}

impl MorselCursor for LeasedMorselCursor {
    fn estimated_splits(&self) -> usize {
        self.estimated.max(1)
    }

    fn next(
        &self,
        _driver: usize,
        _max_window_bytes: usize,
        cancelled: &dyn Fn() -> bool,
    ) -> exn::Result<Option<(IoMorsel, usize)>, IoError> {
        loop {
            if cancelled() {
                return Err(exn::Exn::new(IoError::new(
                    goose_ir::ErrorCode::Cancelled,
                    "Dynamic scan cancelled",
                )));
            }
            if let Some(morsel) = self.buffered.lock().pop_front() {
                return Ok(Some((morsel, 0)));
            }
            let Some(unit_id) = self
                .client
                .next_unit()
                .map_err(|e| exn::Exn::new(IoError::new(e.code, e.message.clone())))?
            else {
                return Ok(None);
            };
            let Some(slot) = self.slots.get(unit_id as usize) else {
                continue;
            };
            let mut unit_morsels = std::mem::take(&mut *slot.lock());
            if !unit_morsels.is_empty() {
                self.source.arm_morsels(&unit_morsels);
                let mut iter = unit_morsels.drain(..);
                if let Some(first) = iter.next() {
                    let mut buf = self.buffered.lock();
                    for rest in iter {
                        buf.push_back(rest);
                    }
                    return Ok(Some((first, 0)));
                }
            }
        }
    }
}

struct LeasedFileCursor {
    source: Arc<dyn TableSource>,
    projection: Option<Vec<usize>>,
    filters: Vec<Expr>,
    runtime_filters: Vec<RuntimeFilter>,
    shared_count: usize,
    morsel_size: usize,
    target_drivers: usize,
    total_files: usize,
    client: DynamicWorkLeaseClient<u32>,
    buffered: Mutex<VecDeque<IoMorsel>>,
    estimated: usize,
}

impl MorselCursor for LeasedFileCursor {
    fn estimated_splits(&self) -> usize {
        self.estimated.max(1)
    }

    fn next(
        &self,
        _driver: usize,
        _max_window_bytes: usize,
        cancelled: &dyn Fn() -> bool,
    ) -> exn::Result<Option<(IoMorsel, usize)>, IoError> {
        loop {
            if cancelled() {
                return Err(exn::Exn::new(IoError::new(
                    goose_ir::ErrorCode::Cancelled,
                    "Dynamic scan cancelled",
                )));
            }
            if let Some(morsel) = self.buffered.lock().pop_front() {
                return Ok(Some((morsel, 0)));
            }
            let leased = self
                .client
                .next_batch(16)
                .map_err(|e| exn::Exn::new(IoError::new(e.code, e.message.clone())))?;
            if leased.is_empty() {
                return Ok(None);
            }
            let mut mask = vec![false; self.total_files];
            let mut any = false;
            for idx in leased {
                if let Some(slot) = mask.get_mut(idx as usize) {
                    *slot = true;
                    any = true;
                }
            }
            if !any {
                continue;
            }
            let opened = self.source.plan_worker_files(
                self.projection.as_deref(),
                &self.filters,
                &self.runtime_filters,
                self.shared_count,
                self.morsel_size,
                self.target_drivers,
                &mut |files| (files.len() == mask.len()).then(|| mask.clone()),
            )?;
            let Some((morsels, _)) = opened else {
                continue;
            };
            if morsels.is_empty() {
                continue;
            }
            self.source.arm_morsels(&morsels);
            let mut buf = self.buffered.lock();
            let mut iter = morsels.into_iter();
            let first = iter.next();
            buf.extend(iter);
            if let Some(morsel) = first {
                return Ok(Some((morsel, 0)));
            }
        }
    }
}

pub fn build_scan_source(
    spec: &TableScanSpec,
    steps: &mut Vec<StreamStep>,
    mut runtime_filters: Vec<RuntimeFilter>,
    cutoff: Option<&Arc<TopNCutoff>>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<PipelineSource<'static>, ExecError> {
    let _prefetch = ctx
        .memory_pool
        .as_ref()
        .filter(|p| p.is_bounded())
        .map(|p| goose_vector::source::PrefetchLimit::enter(p.limit_bytes() / 8));
    for set in &spec.key_sets {
        if let Some(filter) = runtime_filter_from_scan_key_set(spec.schema.field(set.slot), set) {
            // Local join IDs start at one. Zero marks a completed exchange in scan feedback.
            runtime_filters.push(filter.with_producer_join_id(0).advisory());
        }
    }
    let mut deferred_blooms: Vec<&StageScanBloom> = Vec::new();
    if let Some(policy) = &ctx.stage_split_policy {
        for bloom in &policy.extended_scan_blooms {
            if bloom.table_name != spec.table_name {
                continue;
            }
            if bloom.col_slots.len() == 1
                && let Some(field) = spec.schema.fields.get(bloom.col_slots[0] as usize)
                && let Some(rf) = utf8_runtime_filter_from_scan_bloom(field, bloom)
            {
                runtime_filters.push(rf.with_producer_join_id(0).advisory());
            } else {
                deferred_blooms.push(bloom);
            }
        }
    }
    let _deadline = ctx.config.query_deadline.enter();
    let metrics = OperatorMetrics::new_arc();
    ctx.register_flow_scan(spec, &metrics);
    let _flow_op = crate::flow::enter_op(&metrics);
    let ts = ctx.catalog.get(&spec.table_name).ok_or_else(|| {
        ExecError::table_not_found(format!("Table '{}' not found in catalog", spec.table_name))
    })?;
    // Only the committed exchange domain and static predicates are shared
    // across shards. Keep them together for scan sizing and ownership.
    runtime_filters.sort_by_key(|rf| rf.producer_join_id != Some(0));
    let shared_count = runtime_filters.partition_point(|rf| rf.producer_join_id == Some(0));
    let active_work_lease = ctx
        .stage_split_policy
        .as_ref()
        .and_then(|p| p.work_lease.as_ref())
        .filter(|l| !l.is_static)
        .filter(|_| ctx.worker_shard.is_some_and(|(_, width)| width > 1));
    // Dynamic Morsels work-leasing with worker-local runtime filters may replan
    // boundary-shifted subdivisions under shared filters and apply local RFs in
    // `StreamStep::RuntimeFilter`. Keep elided-join key columns in the scan
    // output so stream-level exact RFs can resolve them before `ElidedJoinProject`.
    let preserve_elided_rf_cols = active_work_lease
        .is_some_and(|l| l.unit_kind == WorkLeaseUnitKind::Morsels)
        && runtime_filters.len() > shared_count;
    let effective_proj = if ts.supports_unprojected_filters() && !preserve_elided_rf_cols {
        fold_elided_join_projections(spec, steps)?
    } else {
        spec.projection.clone()
    };
    // Sources may expose extra columns only when a projection is explicit.
    let visible = (ts.schema().len() != spec.schema.len())
        .then(|| (0..spec.schema.len()).collect::<Vec<_>>());
    let shared_projection = spec.projection.as_deref().or(visible.as_deref());

    let has_filters = !spec.filters.is_empty() || !runtime_filters.is_empty();
    let projection = effective_proj.as_deref().or(visible.as_deref());
    // Map extended scalar and composite Bloom column slots onto the scan's projected output.
    let compiled_blooms: Vec<CompiledScanBloom> = deferred_blooms
        .into_iter()
        .filter_map(|b| {
            if b.is_empty {
                return Some(CompiledScanBloom {
                    projected_slots: Vec::new(),
                    bloom: Arc::new(BloomFilter::with_expected_keys(1)),
                    is_empty: true,
                });
            }
            if b.words.is_empty() {
                return None;
            }
            let projected_slots: Option<Vec<usize>> = b
                .col_slots
                .iter()
                .map(|&s| {
                    let s = s as usize;
                    match projection {
                        Some(proj) => proj.iter().position(|&p| p == s),
                        None => (s < spec.schema.len()).then_some(s),
                    }
                })
                .collect();
            Some(CompiledScanBloom {
                projected_slots: projected_slots?,
                bloom: Arc::new(BloomFilter::from_blocks(Arc::clone(&b.words))),
                is_empty: false,
            })
        })
        .collect();
    let shared_filters = &runtime_filters[..shared_count];
    let (morsel_size, target_drivers) = match &ctx.stage_split_policy {
        Some(policy) => (
            ExecutionConfig::morsel_size_for_policy(
                policy,
                &spec.schema,
                shared_projection,
                !spec.filters.is_empty() || !shared_filters.is_empty(),
            ),
            policy.target_drivers.max(1),
        ),
        None => (
            ctx.config
                .effective_morsel_size(&spec.schema, projection, has_filters),
            ctx.config.num_drivers.max(1),
        ),
    };

    let mut name = format!("MorselScanExec ({})", spec.table_name);
    if !runtime_filters.is_empty() {
        let routed = runtime_filters
            .iter()
            .map(|rf| {
                let kind = match &rf.kind {
                    RuntimeFilterKind::Empty => "empty",
                    RuntimeFilterKind::Int32 {
                        exact_bitset: Some(_),
                        ..
                    }
                    | RuntimeFilterKind::Int64 {
                        exact_bitset: Some(_),
                        ..
                    } => "exact",
                    RuntimeFilterKind::Int32 { bloom: Some(_), .. }
                    | RuntimeFilterKind::Int64 { bloom: Some(_), .. }
                    | RuntimeFilterKind::Utf8 { .. } => "bloom",
                    _ => "range",
                };
                format!("{} {kind}", rf.column_name)
            })
            .collect::<Vec<_>>()
            .join(", ");
        name.push_str(&format!(" [runtime filters: {routed}]"));
    }
    let mut rf_meta = RfMeta::applied(&runtime_filters);
    // Morsel-level Blooms also originate from a committed exchange.
    if !compiled_blooms.is_empty() && shared_count == 0 {
        rf_meta.applied_producer_join_ids.insert(0, 0);
    }
    let scan_output_schema = match projection {
        Some(indices) => Arc::new(spec.schema.project(indices).map_err(ExecError::from)?),
        None => Arc::new(spec.schema.clone()),
    };
    let infallible_filters = spec
        .filters
        .iter()
        .all(|e| goose_function::expr_is_infallible(e, Some(&spec.schema)));

    let effective_source: Arc<dyn TableSource> = if compiled_blooms.is_empty() {
        Arc::clone(ts)
    } else {
        Arc::new(BloomFilteredTableSource {
            inner: Arc::clone(ts),
            blooms: compiled_blooms.into(),
        })
    };

    if let Some(lease) = active_work_lease {
        let (shard, _) = ctx.worker_shard.expect("checked worker_shard");
        let cancelled = ctx
            .shared_cancelled
            .clone()
            .unwrap_or_else(|| Arc::new(AtomicBool::new(false)));
        let fetcher = ControlLaneWorkLeaseFetcher::new(
            &lease.server_addr,
            lease.job_id,
            lease.stage_id,
            crate::distributed::transport::current_rpc_auth(),
        );
        let client = DynamicWorkLeaseClient::new(
            shard as u32,
            lease.initial_units.clone(),
            lease.is_static,
            LeaseConfig::default(),
            fetcher,
            cancelled,
        );
        let is_memory_source = ts.as_any().is::<goose_vector::MemoryTableSource>();
        let mut needs_stream_rf =
            !runtime_filters.is_empty() && (!ts.supports_unprojected_filters() || is_memory_source);
        let (morsels, scan_stats) = match lease.unit_kind {
            WorkLeaseUnitKind::Files => {
                let cursor = LeasedFileCursor {
                    source: Arc::clone(ts),
                    projection: projection.map(|p| p.to_vec()),
                    filters: spec.filters.clone(),
                    runtime_filters: runtime_filters.clone(),
                    shared_count,
                    morsel_size,
                    target_drivers,
                    total_files: lease.total_units as usize,
                    client,
                    buffered: Mutex::new(VecDeque::new()),
                    estimated: lease.initial_units.len().max(1),
                };
                (
                    ScanMorsels::Deferred(Box::new(cursor)),
                    goose_vector::ScanPlanStats::default(),
                )
            }
            WorkLeaseUnitKind::Morsels => {
                let total = lease.total_units as usize;
                let has_local_change =
                    runtime_filters.len() > shared_count || projection != shared_projection;
                let (slots, mut stats): (Vec<Mutex<Vec<IoMorsel>>>, goose_vector::ScanPlanStats) =
                    if !has_local_change {
                        let (planned, stats) = ts
                            .plan_morsels_for_drivers(
                                projection,
                                &spec.filters,
                                &runtime_filters,
                                morsel_size,
                                target_drivers,
                            )
                            .map_err(ExecError::from_io)?;
                        let mut grouped: Vec<Vec<IoMorsel>> =
                            (0..total).map(|_| Vec::new()).collect();
                        for (idx, m) in planned.into_iter().enumerate() {
                            grouped[idx % total].push(m);
                        }
                        (grouped.into_iter().map(Mutex::new).collect(), stats)
                    } else {
                        let (shared_inv, _) = ts
                            .plan_morsels_for_drivers(
                                shared_projection,
                                &spec.filters,
                                shared_filters,
                                morsel_size,
                                target_drivers,
                            )
                            .map_err(ExecError::from_io)?;
                        let (pruned, pruned_stats) = ts
                            .plan_morsels_for_drivers(
                                projection,
                                &spec.filters,
                                &runtime_filters,
                                morsel_size,
                                target_drivers,
                            )
                            .map_err(ExecError::from_io)?;
                        // Keep lease-slot ownership 100% consistent across workers whether or not
                        // a worker applies local runtime filters (e.g. when a peer spilled or
                        // skipped its local RF):
                        // - For an un-subdivided storage group (1 lease slot), all surviving pruned
                        //   sub-morsels of that group belong exclusively to that slot.
                        // - For a subdivided storage group (K > 1 lease slots), never collapse all
                        //   subdivisions onto the group's first lease slot:
                        //     * If RF pruned the entire group, every slot gets empty.
                        //     * If RF preserved exact 1-to-1 `(locality_offset, estimated_rows)`
                        //       subdivisions, map each slot to its own matching subdivision.
                        //     * If RF changed subdivision count/boundaries, fall back for those
                        //       slots to the shared-filter plan (identical spans across workers)
                        //       and apply worker-local RFs in `StreamStep::RuntimeFilter`.
                        let subdivision_span = |m: &IoMorsel| -> (u64, usize) {
                            let offset = match m {
                                IoMorsel::Custom(c) => c.locality_offset(),
                                IoMorsel::Memory(mem) => mem.offset as u64,
                            };
                            (offset, m.estimated_rows())
                        };
                        let can_group_map = shared_inv.len() == total
                            && shared_inv
                                .iter()
                                .all(|m| crate::engine::affinity::key(m, false).is_some())
                            && pruned
                                .iter()
                                .all(|m| crate::engine::affinity::key(m, false).is_some());
                        let mapped = if can_group_map {
                            let mut shared_group_slots: std::collections::HashMap<u64, Vec<usize>> =
                                std::collections::HashMap::new();
                            for (idx, sm) in shared_inv.iter().enumerate() {
                                let k = crate::engine::affinity::key(sm, false)
                                    .expect("checked is_some");
                                shared_group_slots.entry(k).or_default().push(idx);
                            }
                            let mut by_group: std::collections::HashMap<u64, Vec<IoMorsel>> =
                                std::collections::HashMap::new();
                            for m in pruned {
                                let k = crate::engine::affinity::key(&m, false)
                                    .expect("checked is_some");
                                by_group.entry(k).or_default().push(m);
                            }
                            let mut grouped: Vec<Vec<IoMorsel>> =
                                (0..total).map(|_| Vec::new()).collect();
                            let mut replan_slots: Vec<usize> = Vec::new();
                            for (k, slot_indices) in &shared_group_slots {
                                let pruned_group = by_group.remove(k).unwrap_or_default();
                                if slot_indices.len() == 1 {
                                    grouped[slot_indices[0]] = pruned_group;
                                } else if pruned_group.is_empty() {
                                    // Whole subdivided row group pruned by RF: all K slots stay
                                    // empty.
                                } else if pruned_group.len() == slot_indices.len() {
                                    let mut by_span: std::collections::HashMap<
                                        (u64, usize),
                                        IoMorsel,
                                    > = std::collections::HashMap::with_capacity(
                                        pruned_group.len(),
                                    );
                                    let mut unique_spans = true;
                                    for m in pruned_group {
                                        if by_span.insert(subdivision_span(&m), m).is_some() {
                                            unique_spans = false;
                                            break;
                                        }
                                    }
                                    let exact_subdivisions = unique_spans
                                        && slot_indices.iter().all(|&slot_idx| {
                                            by_span.contains_key(&subdivision_span(
                                                &shared_inv[slot_idx],
                                            ))
                                        });
                                    if exact_subdivisions {
                                        for &slot_idx in slot_indices {
                                            let span = subdivision_span(&shared_inv[slot_idx]);
                                            grouped[slot_idx].push(
                                                by_span
                                                    .remove(&span)
                                                    .expect("checked contains_key"),
                                            );
                                        }
                                    } else {
                                        replan_slots.extend_from_slice(slot_indices);
                                    }
                                } else {
                                    replan_slots.extend_from_slice(slot_indices);
                                }
                            }
                            if !by_group.is_empty() {
                                None
                            } else if replan_slots.is_empty() {
                                Some(grouped)
                            } else {
                                let (fallback, _) = ts
                                    .plan_morsels_for_drivers(
                                        projection,
                                        &spec.filters,
                                        shared_filters,
                                        morsel_size,
                                        target_drivers,
                                    )
                                    .map_err(ExecError::from_io)?;
                                let fallback_matches = fallback.len() == total
                                    && replan_slots.iter().all(|&slot_idx| {
                                        crate::engine::affinity::key(&fallback[slot_idx], false)
                                            == crate::engine::affinity::key(
                                                &shared_inv[slot_idx],
                                                false,
                                            )
                                            && subdivision_span(&fallback[slot_idx])
                                                == subdivision_span(&shared_inv[slot_idx])
                                    });
                                if fallback_matches {
                                    let mut fallback_opts: Vec<Option<IoMorsel>> =
                                        fallback.into_iter().map(Some).collect();
                                    for slot_idx in replan_slots {
                                        if let Some(m) = fallback_opts[slot_idx].take() {
                                            grouped[slot_idx].push(m);
                                        }
                                    }
                                    if runtime_filters.len() > shared_count {
                                        needs_stream_rf = true;
                                    }
                                    Some(grouped)
                                } else {
                                    None
                                }
                            }
                        } else {
                            None
                        };
                        if let Some(grouped) = mapped {
                            (grouped.into_iter().map(Mutex::new).collect(), pruned_stats)
                        } else {
                            // Safe fallback: plan under coordinator-shared filters so 0..total
                            // maps deterministically without dropping re-split morsels, and
                            // evaluate worker-local runtime filters in `StreamStep::RuntimeFilter`.
                            let (fallback, fallback_stats) = ts
                                .plan_morsels_for_drivers(
                                    projection,
                                    &spec.filters,
                                    shared_filters,
                                    morsel_size,
                                    target_drivers,
                                )
                                .map_err(ExecError::from_io)?;
                            if runtime_filters.len() > shared_count {
                                needs_stream_rf = true;
                            }
                            let mut grouped: Vec<Vec<IoMorsel>> =
                                (0..total).map(|_| Vec::new()).collect();
                            for (idx, m) in fallback.into_iter().enumerate() {
                                grouped[idx % total].push(m);
                            }
                            (
                                grouped.into_iter().map(Mutex::new).collect(),
                                fallback_stats,
                            )
                        }
                    };
                if shard != 0 {
                    stats = Default::default();
                }
                let cursor = LeasedMorselCursor {
                    source: Arc::clone(ts),
                    slots,
                    client,
                    buffered: Mutex::new(VecDeque::new()),
                    estimated: lease.initial_units.len().max(1),
                };
                (ScanMorsels::Deferred(Box::new(cursor)), stats)
            }
        };
        if needs_stream_rf {
            let rf_names: Vec<String> = runtime_filters
                .iter()
                .map(|r| r.column_name.clone())
                .collect();
            let col_slots = runtime_filters
                .iter()
                .map(|r| scan_output_schema.index_of(&r.column_name))
                .collect();
            steps.insert(
                0,
                StreamStep::RuntimeFilter {
                    filters: Arc::new(runtime_filters),
                    col_slots,
                    metrics: OperatorMetrics::new_arc(),
                    name: format!("RuntimeFilterExec ([{}])", rf_names.join(", ")),
                },
            );
        }
        let scan_pass = ctx.scan_occurrences.as_ref().map(|scans| {
            scans.open(
                std::ptr::from_ref(spec) as usize,
                &ctx.config.scan_byte_budget,
                || None,
            )
        });
        metrics.add_scan_stats(&scan_stats);
        return Ok(PipelineSource::Table {
            scan_table: spec.table_name.clone(),
            scan_pass,
            rf_meta,
            source: effective_source,
            morsels,
            output_schema: scan_output_schema,
            infallible_filters,
            metrics,
            name,
            topn: None,
        });
    }

    // A distributed worker places storage ranges on the stage's worker ring. With file
    // owners chosen before any file opens, it plans only its own files and nothing remains
    // to place.
    let ring = ctx
        .stage_split_policy
        .as_ref()
        .map(|p| p.worker_ring.as_ref())
        .unwrap_or_default();
    // On one host, native file owners share the kernel page cache. Scan-only
    // stages have identical split lists and can stripe their morsels directly.
    let shared_cache = ctx
        .stage_split_policy
        .as_ref()
        .is_some_and(|p| p.all_loopback)
        && ts.host_page_cache();
    let places_ranges = (!shared_cache || !ctx.stage_can_subdivide_scan_ranges)
        && !ring.is_empty()
        && ts.prefers_cache_affinity();
    let mut placement_error = None;
    let owned_files = match ctx.worker_shard {
        Some((shard, width)) if places_ranges && width > 1 && ring.len() == width => ts
            .plan_worker_files(
                projection,
                &spec.filters,
                &runtime_filters,
                shared_count,
                morsel_size,
                target_drivers,
                &mut |files| {
                    owned_whole_files(files, ring, shard, shared_cache, ctx.memory_pool.clone())
                        .unwrap_or_else(|error| {
                            placement_error = Some(error);
                            None
                        })
                },
            )
            .map_err(ExecError::from_io)?,
        _ => None,
    };
    if let Some(error) = placement_error {
        return Err(error);
    }
    let placed_files = owned_files.is_some();
    let (mut morsels, mut scan_stats) = match owned_files {
        Some((morsels, stats)) => (ScanMorsels::Fixed(morsels), stats),
        None if ctx.worker_shard.is_none() && ctx.stage_split_policy.is_none() => ts
            .plan_local_morsels(
                projection,
                &spec.filters,
                &runtime_filters,
                morsel_size,
                target_drivers,
            )
            .map_err(ExecError::from_io)?,
        None => ts
            .plan_morsels_for_drivers(
                projection,
                &spec.filters,
                &runtime_filters,
                morsel_size,
                target_drivers,
            )
            .map(|(morsels, stats)| (ScanMorsels::Fixed(morsels), stats))
            .map_err(ExecError::from_io)?,
    };
    let split_shard = ctx
        .worker_shard
        .filter(|&(_, width)| !placed_files && width > 1);
    // Attribute bytes per retained range consistently across local, single-worker,
    // whole-file, and split scans for columnar sources whose ranges all carry weights
    // (preserving source-reported totals for incomplete weights and overhead-bearing sources).
    let mut use_range_bytes = ts.split_scan_bytes_from_ranges();
    if let Some((shard, width)) = split_shard {
        let ScanMorsels::Fixed(fixed) = &mut morsels else {
            unreachable!("Distributed scans plan indexed morsels");
        };
        let mut placements = None;
        let shared_inventory;
        let splits = if places_ranges {
            if ring.len() != width {
                return Err(exn::Exn::new(ExecError::internal(
                    "Scan affinity ring does not match the stage width",
                )));
            }
            // Even a shard with no surviving splits needs the shared inventory.
            // A local rejection of a shared file only skips this shard's row groups.
            if shared_count < runtime_filters.len() || projection != shared_projection {
                (shared_inventory, scan_stats) = ts
                    .plan_morsels_for_drivers(
                        shared_projection,
                        &spec.filters,
                        shared_filters,
                        morsel_size,
                        target_drivers,
                    )
                    .map_err(ExecError::from_io)?;
                &shared_inventory
            } else {
                &*fixed
            }
        } else {
            &*fixed
        };
        // Decide byte accounting consistently across all workers from the shared split
        // inventory so every shard agrees when any range lacks a weight.
        use_range_bytes = use_range_bytes
            && splits
                .iter()
                .all(|range| range.planned_scan_bytes().is_some());
        if places_ranges && !splits.is_empty() {
            placements = crate::engine::affinity::Placements::inventory(
                splits,
                spec.schema.nominal_row_bytes().max(1),
                width,
                ctx.stage_can_subdivide_scan_ranges,
                ctx.memory_pool.clone(),
            )?;
        }
        // Shard zero reports exclusions from shared predicates once. Each owner
        // adds the groups that disappeared under its local filters.
        if shard != 0 {
            scan_stats = Default::default();
        }
        if let Some(placements) = placements {
            scan_stats.pruned_row_groups += placements.retain(fixed, ring, shard, shared_cache)?;
        } else {
            let mut index = 0;
            fixed.retain(|_| {
                let keep = index % width == shard;
                index += 1;
                keep
            });
        }
    }
    let needs_stream_rf = !runtime_filters.is_empty()
        && (!ts.supports_unprojected_filters()
            || matches!(&morsels, ScanMorsels::Fixed(fixed) if matches!(fixed.first(), Some(IoMorsel::Memory(_)))));
    if needs_stream_rf {
        let rf_names: Vec<String> = runtime_filters
            .iter()
            .map(|r| r.column_name.clone())
            .collect();
        let col_slots = runtime_filters
            .iter()
            .map(|r| scan_output_schema.index_of(&r.column_name))
            .collect();
        steps.insert(
            0,
            StreamStep::RuntimeFilter {
                filters: Arc::new(runtime_filters),
                col_slots,
                metrics: OperatorMetrics::new_arc(),
                name: format!("RuntimeFilterExec ([{}])", rf_names.join(", ")),
            },
        );
    }
    let topn = cutoff
        .and_then(|cutoff| ScanTopN::new(cutoff, steps, &scan_output_schema, infallible_filters));
    let mut skip = Vec::new();
    if let (Some(topn), ScanMorsels::Fixed(fixed)) = (&topn, &mut morsels) {
        skip = topn.schedule(ts.as_ref(), fixed, ctx.memory_pool.clone(), &|| {
            ctx.check_cancelled()
        })?;
    }
    if let ScanMorsels::Fixed(fixed) = &morsels {
        if skip.is_empty() {
            ts.arm_morsels(fixed);
        } else {
            ts.arm_morsels_ranked(fixed, &skip, &|| ctx.check_cancelled().is_err());
        }
    }
    // Progress and split owners use the same projected bytes after all pruning and placement.
    let range_bytes = std::cell::LazyCell::new(|| match &morsels {
        ScanMorsels::Fixed(fixed) => fixed.iter().try_fold(0_u64, |sum, range| {
            sum.checked_add(range.planned_scan_bytes()?)
        }),
        ScanMorsels::Deferred(_) => None,
    });
    if use_range_bytes && let Some(bytes) = *range_bytes {
        scan_stats.bytes_scanned = bytes;
    }
    let scan_pass = ctx.scan_occurrences.as_ref().map(|scans| {
        scans.open(
            std::ptr::from_ref(spec) as usize,
            &ctx.config.scan_byte_budget,
            || *range_bytes,
        )
    });
    metrics.add_scan_stats(&scan_stats);
    Ok(PipelineSource::Table {
        scan_table: spec.table_name.clone(),
        scan_pass,
        rf_meta,
        source: effective_source,
        morsels,
        output_schema: scan_output_schema,
        infallible_filters,
        metrics,
        name,
        topn,
    })
}

pub(super) fn build_pipeline_source<'plan>(
    plan: &'plan PhysicalPlan,
    steps: &mut Vec<StreamStep>,
    runtime_filters: Vec<RuntimeFilter>,
    grouped: Option<&std::collections::HashMap<String, String>>,
    rank: Option<Rank<'_>>,
    semi_filter: Option<UnionSemiFilterSpec>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<PipelineSource<'plan>, ExecError> {
    match plan {
        PhysicalPlan::Scan { spec } => build_scan_source(
            spec,
            steps,
            runtime_filters,
            rank.and_then(|rank| rank.cutoff),
            ctx,
        ),
        PhysicalPlan::Values { schema, rows } => {
            let (worker, workers) = ctx.worker_shard.unwrap_or((0, 1));
            let rows: Vec<_> = rows.iter().skip(worker).step_by(workers.max(1)).collect();
            let mut batches = Vec::new();
            if !rows.is_empty() {
                let mut cols = Vec::with_capacity(schema.len());
                for (ci, f) in schema.fields.iter().enumerate() {
                    let scalars: Vec<_> = rows.iter().map(|r| r[ci].clone()).collect();
                    cols.push(
                        Vector::from_scalars(&f.data_type, &scalars)
                            .map_err(ExecError::from_vector)?,
                    );
                }
                batches.push(
                    RowVector::new_with_rows(Arc::new(schema.clone()), cols, rows.len())
                        .map_err(ExecError::from_vector)?,
                );
            }
            let metrics = OperatorMetrics::new_arc();
            ctx.register_flow_plan(plan, &metrics);
            Ok(PipelineSource::Materialized {
                batches: buffer_batches(batches, ctx, &metrics, "Values")?,
                schema: schema.clone(),
                metrics,
                preserved_metrics: None,
                profile_kind: Kind::Values,
                rf_meta: Default::default(),
                name: "ValuesExec".to_string(),
                children_profiles: vec![],
            })
        }
        PhysicalPlan::EmptyRelation {
            produce_one_row,
            schema,
        } => {
            let batches = if *produce_one_row && ctx.worker_shard.is_none_or(|(id, _)| id == 0) {
                vec![
                    RowVector::new_with_rows(Arc::new(schema.clone()), vec![], 1)
                        .map_err(ExecError::from_vector)?,
                ]
            } else {
                vec![]
            };
            let metrics = OperatorMetrics::new_arc();
            ctx.register_flow_plan(plan, &metrics);
            Ok(PipelineSource::Materialized {
                batches: buffer_batches(batches, ctx, &metrics, "EmptyRelation")?,
                schema: schema.clone(),
                metrics,
                preserved_metrics: None,
                profile_kind: Kind::EmptyRelation,
                rf_meta: Default::default(),
                name: "EmptyRelationExec".to_string(),
                children_profiles: vec![],
            })
        }
        PhysicalPlan::ExchangeSource {
            exchange_id,
            schema,
            ..
        } => {
            let metrics = OperatorMetrics::new_arc();
            ctx.register_flow_plan(plan, &metrics);
            let stream = ctx
                .exchange_stream_override
                .as_ref()
                .map(|open| open(plan))
                .transpose()?
                .flatten();
            if let Some(stream) = stream {
                Ok(PipelineSource::ExchangeStream {
                    exchange_id: *exchange_id,
                    stream,
                    output_schema: Arc::new(schema.clone()),
                    metrics,
                    name: format!("ExchangeSourceExec ({exchange_id})"),
                })
            } else {
                let batches = ctx
                    .exchange_override
                    .as_ref()
                    .and_then(|f| f(plan))
                    .unwrap_or_default();
                Ok(PipelineSource::Materialized {
                    batches: buffer_batches(batches, ctx, &metrics, "ExchangeInput")?,
                    schema: schema.clone(),
                    metrics,
                    preserved_metrics: None,
                    profile_kind: Kind::ExchangeSource {
                        exchange_id: *exchange_id,
                    },
                    rf_meta: Default::default(),
                    name: format!("ExchangeSourceExec ({exchange_id})"),
                    children_profiles: vec![],
                })
            }
        }
        PhysicalPlan::Union { inputs, schema } if crate::engine::union_streams(plan) => Ok(
            PipelineSource::Union(inputs, Arc::new(schema.clone()), runtime_filters),
        ),
        PhysicalPlan::Union { inputs, schema } => {
            let (batches, profile) =
                execute_filtered_union(inputs, schema, &runtime_filters, ctx, &mut None)?;
            Ok(PipelineSource::replay(batches, schema.clone(), profile))
        }
        PhysicalPlan::AsofJoin { .. } => build_asof_source(plan, ctx),
        PhysicalPlan::HashJoin { .. } if plan.ie_join_plan().is_some() => {
            build_ie_join_source(plan, ctx)
        }
        PhysicalPlan::HashJoin { .. }
            if should_use_merge_join(
                plan,
                ctx,
                steps.iter().any(|s| matches!(s, StreamStep::Limit { .. }))
                    && plan.merge_join_delivered_ordering().is_some(),
            ) =>
        {
            build_merge_join_source(plan, ctx)
        }
        other => {
            let (batches, child_prof) = match other {
                PhysicalPlan::HashAgg {
                    default_key_positions,
                    default_groups,
                    input,
                    group_exprs,
                    aggr_exprs,
                    mode,
                    schema,
                } if default_groups.is_empty()
                    && (*mode == HashAggMode::Single
                        || (*mode == HashAggMode::Final && runtime_filters.is_empty())) =>
                {
                    let needed = compute_step_needed_cols(steps, schema);
                    let filters = runtime_filters
                        .into_iter()
                        .filter_map(|mut rf| {
                            if !rf.is_advisory() {
                                return None;
                            }
                            rf.column_name = grouped?.get(&rf.column_name)?.clone();
                            Some(rf)
                        })
                        .collect();
                    match execute_grouping_filtered(
                        GroupingRequest {
                            plan: Some(other),
                            input,
                            group_exprs: group_exprs.clone(),
                            aggr_exprs,
                            mode: mode.clone(),
                            schema,
                            default_groups,
                            default_key_positions,
                            operator: format!("HashAggExec ({mode:?})"),
                            needed_output_cols: needed.as_deref(),
                            positional_input: None,
                        },
                        ctx,
                        filters,
                        steps,
                        rank.map(|rank| (rank.fetch, rank.order)),
                        semi_filter,
                    )? {
                        crate::engine::grouping::GroupingOutput::Complete(rows, profile) => {
                            (rows, profile)
                        }
                        crate::engine::grouping::GroupingOutput::Pipeline(source, mut prefix) => {
                            prefix.append(steps);
                            *steps = prefix;
                            return Ok(source);
                        }
                    }
                }
                PhysicalPlan::Window {
                    input,
                    window_exprs,
                    partition_limit,
                    schema,
                    ..
                } if !crate::engine::steps::streams_row_numbers(other) => {
                    let post_filter = match steps.first() {
                        Some(StreamStep::Filter { op, .. })
                            if op.can_filter_final_groups(schema) =>
                        {
                            match steps.remove(0) {
                                StreamStep::Filter { op, name } => Some((op, name)),
                                _ => unreachable!(),
                            }
                        }
                        _ => None,
                    };
                    crate::engine::execute_window(
                        other,
                        input,
                        window_exprs,
                        *partition_limit,
                        schema,
                        post_filter,
                        ctx,
                    )?
                }
                _ => execute_node_stream(other, ctx, &mut None)?,
            };
            Ok(PipelineSource::replay(batches, other.schema(), child_prof))
        }
    }
}

fn build_asof_source(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<PipelineSource<'static>, ExecError> {
    let PhysicalPlan::AsofJoin {
        left,
        right,
        join_type,
        on,
        left_time,
        right_time,
        match_op,
        schema,
        output_projection,
    } = plan
    else {
        unreachable!("ASOF source requires AsofJoin")
    };
    let (left_keys, right_keys): (Vec<_>, Vec<_>) = on.iter().cloned().unzip();
    let left_sort = crate::operators::asof_join::sort_order(&left_keys, left_time, *match_op);
    let right_sort = crate::operators::asof_join::sort_order(&right_keys, right_time, *match_op);
    // With a finite pool and spill available, release the left sort footprint before
    // reserving space for the right sort.
    let (sorted_left, lp) =
        crate::engine::execute_sort_node_with_spill_output(left, &left_sort, ctx, true)?;
    // Equal right times select the first matching input row. Keep source ranges
    // in order as the sorted runs are built, even when drivers finish out of order.
    let (sorted_right, rp) = crate::engine::run_sort(
        right,
        &right_sort,
        ctx,
        crate::engine::SortOutput::Buffer,
        true,
        0..usize::MAX,
        OperatorMetrics::new_arc(),
    )?;
    let metrics = OperatorMetrics::new_arc();
    ctx.register_flow_plan(plan, &metrics);
    metrics.add_rows_in(
        sorted_left
            .num_rows()
            .saturating_add(sorted_right.num_rows()) as u64,
    );
    metrics.add_batches_in(
        sorted_left
            .num_batches()
            .saturating_add(sorted_right.num_batches()) as u64,
    );

    let batches =
        crate::operators::asof_join::merge_stream(crate::operators::asof_join::AsofMergeSpec {
            sorted_left,
            sorted_right,
            left_keys,
            right_keys,
            left_time: left_time.clone(),
            right_time: right_time.clone(),
            left_schema: left.schema(),
            right_schema: right.schema(),
            output_schema: Arc::new(schema.clone()),
            output_projection: output_projection.clone(),
            join_type: *join_type,
            match_op: *match_op,
            pool: ctx.memory_pool.clone(),
            batch_size: ctx.config.batch_size,
        });
    Ok(PipelineSource::Materialized {
        batches,
        schema: schema.clone(),
        metrics,
        profile_kind: crate::ProfileOperatorKind::AsofJoin,
        rf_meta: Default::default(),
        preserved_metrics: None,
        name: format!("AsofJoinExec ({join_type:?})"),
        children_profiles: vec![lp, rp],
    })
}

fn build_ie_join_source(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<PipelineSource<'static>, ExecError> {
    let PhysicalPlan::HashJoin {
        left,
        right,
        join_type,
        schema,
        output_projection,
        ..
    } = plan
    else {
        unreachable!("IEJoin source requires HashJoin")
    };
    let ie_plan = plan.ie_join_plan().expect("verified IEJoin plan");
    let left_sort = ie_plan.left_sort_order();
    let right_sort = ie_plan.right_sort_order();
    let (sorted_left, lp) =
        crate::engine::execute_sort_node_with_spill_output(left, &left_sort, ctx, true)?;
    let (sorted_right, rp) =
        crate::engine::execute_sort_node_with_spill_output(right, &right_sort, ctx, true)?;
    let metrics = OperatorMetrics::new_join();
    ctx.register_flow_plan(plan, &metrics);
    let start_ns = goose_ir::GlobalContext::current().monotonic_ns();
    metrics.add_rows_in(
        sorted_left
            .num_rows()
            .saturating_add(sorted_right.num_rows()) as u64,
    );
    metrics.add_batches_in(
        sorted_left
            .num_batches()
            .saturating_add(sorted_right.num_batches()) as u64,
    );

    let batches = crate::operators::ie_join::execute_ie_join(
        crate::operators::ie_join::IeJoinExecSpec {
            plan: ie_plan,
            sorted_left,
            sorted_right,
            left_schema: Arc::new(left.schema()),
            right_schema: Arc::new(right.schema()),
            output_schema: Arc::new(schema.clone()),
            output_projection: output_projection.clone(),
            join_type: *join_type,
            batch_size: ctx.config.batch_size,
            drivers: ctx.config.num_drivers,
            pool: ctx.memory_pool.clone(),
            spill: ctx.spill_runtime.clone(),
            metrics: Arc::clone(&metrics),
        },
        &|| ctx.check_cancelled(),
    )?;
    metrics.add_rows_out(batches.num_rows() as u64);
    metrics.add_batches_out(batches.num_batches() as u64);
    metrics.add_wall_ns(
        goose_ir::GlobalContext::current()
            .monotonic_ns()
            .saturating_sub(start_ns),
    );
    Ok(PipelineSource::Materialized {
        batches,
        schema: schema.clone(),
        metrics,
        profile_kind: crate::ProfileOperatorKind::HashJoin,
        rf_meta: Default::default(),
        preserved_metrics: None,
        name: format!("IEJoinExec ({join_type})"),
        children_profiles: vec![lp, rp],
    })
}

/// Estimates the input byte footprint of a join's build subtree from base catalog statistics.
fn estimate_subtree_bytes(
    plan: &PhysicalPlan,
    catalog: &std::collections::HashMap<String, Arc<dyn TableSource>>,
) -> Option<u64> {
    let mut total = 0u64;
    let mut any = false;
    plan.visit(&mut |node| {
        if let PhysicalPlan::Scan { spec } = node
            && let Some(src) = catalog.get(&spec.table_name)
            && let Some(bytes) = src.estimated_size_bytes()
        {
            total = total.saturating_add(bytes);
            any = true;
        }
    });
    any.then_some(total)
}

/// Gates streaming single-stream `SortMergeJoinExec` to net-win scenarios:
/// 1. Single-driver execution (`num_drivers <= 1`);
/// 2. A downstream consumer (`Sort` bypass, `OrderedAgg`, `OrderedLimit`, outer `SortMergeJoin`)
///    consumes the join's preserved output order to eliminate a sort or hash table;
/// 3. Tight `MemoryPool` where building a full hash table risks spilling (estimated build-table
///    footprint `> avail / 2`, or pool headroom `< 8 MiB` per driver).
///
/// Under multi-driver wide-memory execution with no downstream order consumer, keep parallel
/// `HashJoin` to preserve multi-core throughput.
pub(crate) fn should_use_merge_join(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    downstream_needs_order: bool,
) -> bool {
    if plan.compatible_merge_join_order().is_none() {
        return false;
    }
    if ctx.config.num_drivers <= 1 {
        return true;
    }
    if downstream_needs_order || ctx.require_merge_join_order {
        return true;
    }
    if let Some(pool) = ctx.memory_pool.as_ref().filter(|pool| pool.is_bounded()) {
        let avail = pool.available_bytes();
        let tight_per_driver = avail < ctx.config.num_drivers.saturating_mul(8 << 20);
        let build_risks_spill = if let PhysicalPlan::HashJoin {
            build_side,
            left,
            right,
            ..
        } = plan
        {
            let build_plan = match build_side {
                crate::planner::BuildSide::Left(_) => left.as_ref(),
                crate::planner::BuildSide::Right => right.as_ref(),
            };
            estimate_subtree_bytes(build_plan, ctx.catalog).is_some_and(|bytes| {
                usize::try_from(bytes.saturating_mul(2)).unwrap_or(usize::MAX) > avail / 2
            })
        } else {
            false
        };
        if tight_per_driver || build_risks_spill {
            return true;
        }
    }
    false
}

fn build_merge_join_source(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<PipelineSource<'static>, ExecError> {
    let PhysicalPlan::HashJoin {
        left,
        right,
        join_type,
        filter,
        schema,
        output_projection,
        ..
    } = plan
    else {
        unreachable!("SortMergeJoin source requires HashJoin")
    };
    let (left_keys, right_keys, key_orders) = plan
        .compatible_merge_join_order()
        .expect("verified SortMergeJoin order");
    let ordered_ctx = ctx.with_require_merge_join_order(true);
    let (left_stream, lp) = crate::engine::execute_node_stream(left, &ordered_ctx, &mut None)?;
    let (right_stream, rp) = crate::engine::execute_node_stream(right, &ordered_ctx, &mut None)?;
    let metrics = OperatorMetrics::new_join();
    ctx.register_flow_plan(plan, &metrics);
    let start_ns = goose_ir::GlobalContext::current().monotonic_ns();
    metrics.add_rows_in(
        left_stream
            .num_rows()
            .saturating_add(right_stream.num_rows()) as u64,
    );
    metrics.add_batches_in(
        left_stream
            .num_batches()
            .saturating_add(right_stream.num_batches()) as u64,
    );

    let batches = crate::operators::merge_join::execute_merge_join(
        crate::operators::merge_join::MergeJoinSpec {
            left: left_stream,
            right: right_stream,
            left_keys,
            right_keys,
            key_orders,
            residual: filter.clone(),
            left_schema: Arc::new(left.schema()),
            right_schema: Arc::new(right.schema()),
            output_schema: Arc::new(schema.clone()),
            output_projection: output_projection.clone(),
            join_type: *join_type,
            batch_size: ctx.config.batch_size,
            pool: ctx.memory_pool.clone(),
            spill: ctx.spill_runtime.clone(),
            metrics: Arc::clone(&metrics),
        },
        &|| ctx.check_cancelled(),
    )?;
    metrics.add_rows_out(batches.num_rows() as u64);
    metrics.add_batches_out(batches.num_batches() as u64);
    metrics.add_wall_ns(
        goose_ir::GlobalContext::current()
            .monotonic_ns()
            .saturating_sub(start_ns),
    );
    Ok(PipelineSource::Materialized {
        batches,
        schema: schema.clone(),
        metrics,
        profile_kind: crate::ProfileOperatorKind::HashJoin,
        rf_meta: Default::default(),
        preserved_metrics: None,
        name: format!("SortMergeJoinExec ({join_type})"),
        children_profiles: vec![lp, rp],
    })
}
