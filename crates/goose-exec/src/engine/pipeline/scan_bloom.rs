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

//! Cross-stage scan runtime filters and deferred blocked-Bloom table source wrappers.

use std::collections::VecDeque;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Schema;
use goose_vector::Bitmap;
use goose_vector::BloomFilter;
use goose_vector::IoError;
use goose_vector::IoMorsel;
use goose_vector::MorselBatchCursor;
use goose_vector::MorselPoll;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::RuntimeFilterKind;
use goose_vector::ScanMorsels;
use goose_vector::SelectivityVector;
use goose_vector::TableSource;

use crate::distributed::dispatch::StageScanBloom;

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
    if is_bloom && let RuntimeFilterKind::Int { membership, .. } = &mut rf.kind {
        *membership = goose_vector::IntMembership::Bloom(Arc::new(BloomFilter::from_blocks(
            set.words.clone(),
        )));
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

pub(super) struct CompiledScanBloom {
    pub(super) projected_slots: Vec<usize>,
    pub(super) bloom: Arc<BloomFilter>,
    pub(super) is_empty: bool,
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
        let existing_bm = batch.selection.as_ref().and_then(|s| s.bitmap());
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

pub(super) struct BloomFilteredTableSource {
    pub(super) inner: Arc<dyn TableSource>,
    pub(super) blooms: Arc<[CompiledScanBloom]>,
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
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, goose_vector::ScanPlanStats), IoError> {
        self.inner.plan_morsels(req)
    }

    fn estimated_split_count(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<usize, IoError> {
        self.inner.estimated_split_count(req)
    }

    fn plan_local_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(ScanMorsels, goose_vector::ScanPlanStats), IoError> {
        self.inner.plan_local_morsels(req)
    }

    fn plan_worker_files(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
        shared_filters: usize,
        assign: &mut goose_vector::source::FileOwners<'_>,
    ) -> exn::Result<Option<(Vec<IoMorsel>, goose_vector::ScanPlanStats)>, IoError> {
        self.inner.plan_worker_files(req, shared_filters, assign)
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
