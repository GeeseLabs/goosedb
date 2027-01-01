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

//! Per-driver columnar TopN state, spill fallback, and global TopN merging.

use std::sync::Arc;

use fastant::Instant;
use goose_ir::ErrorCode;
use goose_ir::Schema;
#[cfg(feature = "test-utils")]
use goose_ir::SortExpr;
use goose_vector::RowVector;
use goose_vector::SpillRuntime;

use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::TopNCounters;
use crate::operators::sort::SortPrograms;
use crate::operators::sort::count_fallible_ops;
use crate::operators::sort::cutoff;
use crate::operators::sort::cutoff::TopNCutoff;
use crate::operators::sort::exprs_referenced_columns;
use crate::operators::sort::merge;
use crate::operators::sort::merge::FinishSortParams;
use crate::operators::sort::merge::LocalSortState;
use crate::operators::sort::merge::finish_sort_states;
use crate::operators::sort::spill_slice;
use crate::operators::sort::topn;
use crate::operators::sort::validate_fallible_keys_in_order;
use crate::spill_buffer::BatchStream;

/// Marks a refused charge as one a smaller input slice may avoid.
pub(crate) fn note_key_oom<T>(
    result: exn::Result<T, ExecError>,
    key_oom: &mut bool,
) -> exn::Result<T, ExecError> {
    if let Err(err) = &result
        && err.code == ErrorCode::MemoryLimitExceeded
    {
        *key_oom = true;
    }
    result
}

/// Estimated per-row columnar memory footprint for a buffered TopN candidate (row columns,
/// evaluated flat sort keys, and packed radix-selection scratch).
pub(crate) fn topn_candidate_bytes(schema: &Schema, keys: usize) -> usize {
    schema
        .nominal_row_bytes()
        .saturating_add(keys.saturating_mul(8))
        .saturating_add(32)
}

/// Per-driver bounded columnar Top-K state merged across drivers at the end of the pipeline.
pub struct LocalTopNState {
    compiled: Arc<SortPrograms>,
    fetch: usize,
    columnar: topn::ColumnarTopN,
    /// Retained columnar chunk bytes currently charged to the query memory pool.
    pub reservation: MemoryReservation,
    fallback: Option<Box<LocalSortState>>,
    pub sorting: bool,
    cancelled: Option<Arc<std::sync::atomic::AtomicBool>>,
    cutoff: Option<Arc<TopNCutoff>>,
    /// The shared cutoff as of `cutoff_version`, cached to avoid locking per batch.
    pub global: Option<Arc<cutoff::PublishedCutoff>>,
    cutoff_version: u64,
    pub counters: TopNCounters,
}

impl LocalTopNState {
    #[cfg(feature = "test-utils")]
    pub fn new(fetch: usize, sort_exprs: Arc<Vec<SortExpr>>) -> Self {
        Self::new_with_pool(fetch, SortPrograms::new(sort_exprs), None)
    }

    pub fn new_with_pool(
        fetch: usize,
        compiled: Arc<SortPrograms>,
        memory_pool: Option<Arc<MemoryPool>>,
    ) -> Self {
        Self {
            fetch,
            compiled,
            columnar: topn::ColumnarTopN::new(),
            reservation: MemoryReservation::new(memory_pool, "TopNExec"),
            fallback: None,
            sorting: false,
            cancelled: None,
            cutoff: None,
            global: None,
            cutoff_version: 0,
            counters: TopNCounters::default(),
        }
    }

    pub fn with_cancellation(
        mut self,
        cancelled: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> Self {
        self.cancelled = cancelled;
        self
    }

    pub fn with_fallback(mut self, sort: Option<LocalSortState>) -> Self {
        self.fallback = sort.map(Box::new);
        self
    }

    /// Share this driver's `fetch`-th primary key with the other drivers and scans of the
    /// same TopN, and skip rows that sort after theirs.
    pub fn with_cutoff(mut self, cutoff: Option<Arc<TopNCutoff>>) -> Self {
        self.cutoff = cutoff;
        self
    }

    #[cfg(feature = "test-utils")]
    pub fn retained_len(&self) -> usize {
        self.columnar.total_rows()
    }

    #[cfg(feature = "test-utils")]
    pub fn retained_chunk_bytes(&self) -> usize {
        self.columnar.retained_bytes()
    }

    #[cfg(feature = "test-utils")]
    pub fn retained_rows(&self) -> Vec<Vec<goose_ir::ScalarValue>> {
        let mut out = Vec::with_capacity(self.columnar.total_rows());
        for chunk in self.columnar.chunks() {
            for r in 0..chunk.rows.num_rows {
                out.push(chunk.rows.get_row(r));
            }
        }
        out
    }

    #[cfg(feature = "test-utils")]
    pub fn retained_keys(&self) -> Vec<Vec<goose_ir::ScalarValue>> {
        let mut out = Vec::with_capacity(self.columnar.total_rows());
        for chunk in self.columnar.chunks() {
            for r in 0..chunk.rows.num_rows {
                out.push(chunk.keys.iter().map(|k| k.get_scalar(r)).collect());
            }
        }
        out
    }

    #[cfg(feature = "test-utils")]
    pub fn ingest_slice_once(&mut self, batch: &RowVector) -> exn::Result<bool, ExecError> {
        let referenced = vec![true; batch.schema.len()];
        let (mut evaluated_keys, mut key_oom) = (0, false);
        self.refresh_global_cutoff();
        let global = self.global.clone();
        let cutoff_out = self.cutoff.clone();
        let compiled = Arc::clone(&self.compiled);
        let fetch = self.fetch;
        self.columnar.ingest_slice(
            (batch, 0, batch.num_rows),
            &topn::TopNIngestSpec {
                fetch,
                compiled: &compiled,
                preserve_dictionaries: true,
                referenced: &referenced,
                global: global.as_deref(),
                cutoff_out: cutoff_out.as_ref(),
            },
            &mut self.reservation,
            &mut topn::TopNIngestStats {
                counters: &mut self.counters,
                evaluated_keys: &mut evaluated_keys,
                key_oom: &mut key_oom,
            },
        )?;
        Ok(key_oom)
    }

    fn refresh_global_cutoff(&mut self) {
        if let Some(cutoff) = &self.cutoff {
            let version = cutoff.version();
            if version != self.cutoff_version {
                self.cutoff_version = version;
                self.global = cutoff.current();
            }
        }
    }

    /// Ingestion is over: drop this driver's handles on the shared cutoff so the published
    /// value's charge is released before the final merge.
    fn release_cutoff(&mut self) {
        self.cutoff = None;
        self.global = None;
    }

    pub fn ingest(&mut self, batch: &RowVector) -> exn::Result<(), ExecError> {
        self.ingest_with(batch, None, None)
    }

    pub(crate) fn ingest_with(
        &mut self,
        batch: &RowVector,
        cancelled: Option<&std::sync::atomic::AtomicBool>,
        parent_cancelled: Option<&std::sync::atomic::AtomicBool>,
    ) -> exn::Result<(), ExecError> {
        if self.fetch == 0 || batch.active_rows() == 0 {
            return Ok(());
        }
        let start = Instant::now();
        let result = self.ingest_timed(batch, cancelled, parent_cancelled);
        self.counters.ingest_ns = self
            .counters
            .ingest_ns
            .saturating_add(start.elapsed().as_nanos() as u64);
        result
    }

    /// Moves every retained candidate chunk to the spill fallback, which takes the rest of the
    /// input.
    fn switch_to_sort(
        &mut self,
        cancelled: Option<&std::sync::atomic::AtomicBool>,
        parent_cancelled: Option<&std::sync::atomic::AtomicBool>,
    ) -> exn::Result<(), ExecError> {
        let sort = self.fallback.as_mut().expect("spill fallback");
        self.columnar
            .drain_to_sort(sort, &mut self.reservation, cancelled, parent_cancelled)?;
        self.sorting = true;
        Ok(())
    }

    fn ingest_timed(
        &mut self,
        batch: &RowVector,
        cancelled: Option<&std::sync::atomic::AtomicBool>,
        parent_cancelled: Option<&std::sync::atomic::AtomicBool>,
    ) -> exn::Result<(), ExecError> {
        let self_cancelled = self.cancelled.clone();
        let eff_cancelled = cancelled.or(self_cancelled.as_deref());
        merge::check_sort_cancelled(eff_cancelled, parent_cancelled)?;
        if self.sorting {
            return self
                .fallback
                .as_mut()
                .expect("TopN switched to Sort")
                .ingest_unmetered_with(batch.clone(), eff_cancelled, parent_cancelled);
        }

        let fallible_ops: Vec<usize> = self
            .compiled
            .exprs
            .iter()
            .map(|s| count_fallible_ops(&s.expr, &batch.schema))
            .collect();
        let compact;
        let batch = if batch.selection.is_some() && fallible_ops.iter().any(|&c| c > 0) {
            compact = batch.compact();
            &compact
        } else {
            batch
        };
        let referenced =
            exprs_referenced_columns(self.compiled.exprs.iter().map(|s| &s.expr), &batch.schema);
        let bounded = self.reservation.pool().is_some_and(|p| p.is_bounded());
        let mut slice_safe = fallible_ops.iter().sum::<usize>() <= 1;
        let mut start = 0;
        let mut step = batch.num_rows;
        while start < batch.num_rows {
            merge::check_sort_cancelled(eff_cancelled, parent_cancelled)?;
            let len = step.min(batch.num_rows - start);
            let is_full = start == 0 && len == batch.num_rows;
            let mut evaluated_keys = 0;
            let mut key_oom = false;
            // A refused slice leaves `columnar` unchanged, so retries or fallback resume at
            // `start`.
            self.refresh_global_cutoff();
            let global = self.global.clone();
            let cutoff_out = self.cutoff.clone();
            let compiled = Arc::clone(&self.compiled);
            let fetch = self.fetch;
            let slice_result = self.columnar.ingest_slice(
                (batch, start, len),
                &topn::TopNIngestSpec {
                    fetch,
                    compiled: &compiled,
                    preserve_dictionaries: bounded || !is_full,
                    referenced: &referenced,
                    global: global.as_deref(),
                    cutoff_out: cutoff_out.as_ref(),
                },
                &mut self.reservation,
                &mut topn::TopNIngestStats {
                    counters: &mut self.counters,
                    evaluated_keys: &mut evaluated_keys,
                    key_oom: &mut key_oom,
                },
            );
            match slice_result {
                Ok(()) => {
                    start += len;
                    step = len;
                }
                Err(error)
                    if error.code == ErrorCode::MemoryLimitExceeded && key_oom && len > 1 =>
                {
                    if !slice_safe && is_full {
                        let remaining_ops: usize = fallible_ops[evaluated_keys..].iter().sum();
                        if remaining_ops <= 1 {
                            slice_safe = true;
                        } else {
                            let mut validated = evaluated_keys;
                            match validate_fallible_keys_in_order(
                                &self.compiled,
                                std::slice::from_ref(batch),
                                &mut validated,
                                self.reservation.pool(),
                                &referenced,
                                eff_cancelled,
                                parent_cancelled,
                            ) {
                                Ok(()) => slice_safe = true,
                                Err(err) if err.code != ErrorCode::MemoryLimitExceeded => {
                                    return Err(err);
                                }
                                Err(_) => {}
                            }
                        }
                    }
                    if slice_safe {
                        step = (len / 2).max(1);
                    } else if self.fallback.is_some() {
                        self.switch_to_sort(eff_cancelled, parent_cancelled)?;
                        return ingest_fallback_suffix(
                            self.fallback.as_mut().expect("spill fallback"),
                            batch,
                            start,
                            self.reservation.pool(),
                            eff_cancelled,
                            parent_cancelled,
                        );
                    } else {
                        return Err(error);
                    }
                }
                Err(error)
                    if error.code == ErrorCode::MemoryLimitExceeded && self.fallback.is_some() =>
                {
                    self.switch_to_sort(eff_cancelled, parent_cancelled)?;
                    return ingest_fallback_suffix(
                        self.fallback.as_mut().expect("spill fallback"),
                        batch,
                        start,
                        self.reservation.pool(),
                        eff_cancelled,
                        parent_cancelled,
                    );
                }
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
}

fn ingest_fallback_suffix(
    sort: &mut LocalSortState,
    batch: &RowVector,
    resume: usize,
    pool: Option<&Arc<MemoryPool>>,
    cancelled: Option<&std::sync::atomic::AtomicBool>,
    parent_cancelled: Option<&std::sync::atomic::AtomicBool>,
) -> exn::Result<(), ExecError> {
    if resume >= batch.num_rows {
        return Ok(());
    }
    if resume == 0 {
        return sort.ingest_unmetered_with(batch.clone(), cancelled, parent_cancelled);
    }
    // `resume > 0` only happens after every key on the full batch has already
    // been validated (or `slice_safe` is true), so chunking the remaining suffix
    // preserves error precedence while bounding the broadcast zero-index buffer.
    let budget_rows = pool
        .map(|p| (p.limit_bytes() / 8 / size_of::<u32>()).max(1))
        .unwrap_or(usize::MAX);
    let max_chunk = sort.spill_batch_size().max(1).min(budget_rows);
    let mut pos = resume;
    let mut chunk = max_chunk;
    while pos < batch.num_rows {
        merge::check_sort_cancelled(cancelled, parent_cancelled)?;
        let len = chunk.min(batch.num_rows - pos);
        let (slice, _charge) = match spill_slice(batch, pos, len, pool) {
            Ok(sliced) => sliced,
            Err(err) if err.code == ErrorCode::MemoryLimitExceeded && len > 1 => {
                chunk = len.div_ceil(2);
                continue;
            }
            Err(err) => return Err(err),
        };
        sort.ingest_unmetered_with(slice, cancelled, parent_cancelled)?;
        pos += len;
        chunk = len.saturating_mul(2).min(max_chunk);
    }
    Ok(())
}

pub(crate) fn topn_sort_fallback(
    params: &FinishSortParams<'_>,
    runtime: Arc<dyn SpillRuntime>,
    compiled: Arc<SortPrograms>,
) -> LocalSortState {
    LocalSortState::with_programs(
        params.schema.clone(),
        compiled,
        params.batch_size,
        params.memory_pool.clone(),
        Some(runtime),
        params.metrics.clone(),
    )
}

/// The merged candidates, or sorts that finish a merge that spilled.
pub(crate) enum MergedTopN {
    Done(BatchStream),
    Spilled(Vec<LocalSortState>),
}

/// Merges the driver candidates and records the TopN work counters on `params.metrics`.
///
/// Driver ingestion and the merge, up to any spilled sort that finishes it, are this
/// operator's wall time, and the merge is measured once for both. A spilled merge adds the
/// time of the sort that finishes it.
pub fn merge_topn_states(
    mut states: Vec<LocalTopNState>,
    params: FinishSortParams<'_>,
) -> exn::Result<BatchStream, ExecError> {
    let start = crate::engine::ProfileStart::now();
    let metrics = Arc::clone(params.metrics);
    let mut counters = TopNCounters::default();
    for state in &mut states {
        counters.merge(&state.counters);
        state.release_cutoff();
    }
    let merged = merge_topn_candidates(states, &params, &mut counters);
    counters.merge_ns = start.elapsed_ns();
    metrics.add_wall_ns(counters.ingest_ns.saturating_add(counters.merge_ns));
    metrics.record_topn(&counters);
    match merged? {
        MergedTopN::Done(stream) => Ok(stream),
        MergedTopN::Spilled(sorts) => finish_sort_states(sorts, params),
    }
}

fn spill_topn_states(
    states: Vec<LocalTopNState>,
    params: &FinishSortParams<'_>,
    runtime: Option<&Arc<dyn SpillRuntime>>,
    compiled: &Arc<SortPrograms>,
) -> exn::Result<MergedTopN, ExecError> {
    let mut sort_states = Vec::with_capacity(states.len());
    for state in states {
        let LocalTopNState {
            mut columnar,
            fallback,
            mut reservation,
            ..
        } = state;
        let mut sort = match fallback {
            Some(sort) => *sort,
            None => {
                let runtime = runtime.expect("spilling TopN states requires a spill runtime");
                topn_sort_fallback(params, Arc::clone(runtime), Arc::clone(compiled))
            }
        };
        columnar.drain_to_sort(
            &mut sort,
            &mut reservation,
            params.cancelled,
            params.parent_cancelled,
        )?;
        sort_states.push(sort);
    }
    Ok(MergedTopN::Spilled(sort_states))
}

fn merge_topn_candidates(
    states: Vec<LocalTopNState>,
    params: &FinishSortParams<'_>,
    counters: &mut TopNCounters,
) -> exn::Result<MergedTopN, ExecError> {
    let fetch = params.fetch.expect("TopN always has a fetch bound");
    if fetch == 0 || states.is_empty() {
        return Ok(MergedTopN::Done(BatchStream::default()));
    }
    let check = || merge::check_sort_cancelled(params.cancelled, params.parent_cancelled);
    let compiled = states[0].compiled.clone();
    if states.iter().any(|state| state.sorting) {
        return spill_topn_states(states, params, params.spill_runtime.as_ref(), &compiled);
    }

    let mut charge = MemoryReservation::new(params.memory_pool.clone(), "TopNMerge");
    let mut chunks = Vec::new();
    let mut non_empty_drivers = 0usize;
    let mut last_single_sorted = false;
    for mut state in states {
        let bytes = state.reservation.bytes();
        charge.take_charge(&mut state.reservation, bytes)?;
        if !state.columnar.is_empty() {
            non_empty_drivers += 1;
            last_single_sorted = state.columnar.is_single_sorted_chunk();
            chunks.extend(state.columnar.take_chunks());
        }
    }
    let single_sorted = non_empty_drivers == 1 && last_single_sorted && chunks.len() == 1;
    topn::merge_columnar_chunks(
        chunks,
        single_sorted,
        charge,
        compiled,
        params,
        counters,
        &check,
    )
}
