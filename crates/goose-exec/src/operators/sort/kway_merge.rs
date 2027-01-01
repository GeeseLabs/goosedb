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

//! K-way loser-tree run merging and multi-pass external spill merge.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use fastant::Instant;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_vector::RowVector;
use goose_vector::SpillFileReader;
use goose_vector::SpillRuntime;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::operators::sort::FinishSortParams;
use crate::operators::sort::SortOutput;
use crate::operators::sort::SortPrograms;
use crate::operators::sort::merge::BatchRowBuilder;
use crate::operators::sort::merge::FRAME_BYTES;
use crate::operators::sort::merge::RunMinHeap;
use crate::operators::sort::merge::SortRunCursor;
use crate::operators::sort::merge::check_sort_cancelled;
use crate::operators::sort::merge::merge_layout_for_host;
use crate::operators::sort::merge::try_resize_with_arbiter;
use crate::operators::sort::merge_ranges as ranges;
use crate::pool::MorselThreadPool;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;
use crate::spill_buffer::spill_decode_scratch;

pub struct MergeGroupSpec<'a> {
    pub compiled: Arc<SortPrograms>,
    pub pool: Option<Arc<MemoryPool>>,
    pub schema: Arc<Schema>,
    pub out_batch_size: usize,
    pub fetch: Option<usize>,
    pub skip: usize,
    pub cancelled: Option<&'a AtomicBool>,
    pub parent_cancelled: Option<&'a AtomicBool>,
}

/// Suspends the final merge between output batches while retaining only the current
/// input frames, heap and their reservation. A reader advances only on demand.
pub struct MergeCursor {
    compiled: Arc<SortPrograms>,
    cursors: Vec<Option<SortRunCursor>>,
    heap: RunMinHeap,
    charge: MemoryReservation,
    live: usize,
    schema: Arc<Schema>,
    batch_size: usize,
    skip: usize,
    fetch: usize,
    visited: usize,
    reload: Option<usize>,
    variable_width: bool,
    #[cfg(feature = "test-utils")]
    pub copied_ranges: usize,
}

impl MergeCursor {
    pub fn open(
        runs: Vec<Box<dyn SpillFileReader>>,
        spec: &MergeGroupSpec<'_>,
    ) -> exn::Result<Self, ExecError> {
        let mut charge = MemoryReservation::new(spec.pool.clone(), "SortMerge");
        let mut live = 0usize;
        let mut cursors = Vec::with_capacity(runs.len());
        for reader in runs {
            check_sort_cancelled(spec.cancelled, spec.parent_cancelled)?;
            if let Some(cursor) = SortRunCursor::open(reader, &spec.compiled, &mut charge, || {
                check_sort_cancelled(spec.cancelled, spec.parent_cancelled)
            })? {
                live = live.saturating_add(cursor.batch_bytes);
                cursors.push(Some(cursor));
            }
        }
        let mut heap = RunMinHeap::with_capacity(cursors.len());
        for i in 0..cursors.len() {
            heap.push(i, &cursors, &spec.compiled.exprs);
        }
        Ok(Self {
            cursors,
            heap,
            charge,
            live,
            schema: spec.schema.clone(),
            compiled: spec.compiled.clone(),
            batch_size: spec.out_batch_size.max(1),
            skip: spec.skip,
            fetch: spec.fetch.unwrap_or(usize::MAX),
            visited: 0,
            reload: None,
            #[cfg(feature = "test-utils")]
            copied_ranges: 0,
            variable_width: spec
                .schema
                .fields
                .iter()
                .any(|f| f.data_type.is_variable_width()),
        })
    }

    pub fn next(
        &mut self,
        check: crate::spill_buffer::CheckCancelled<'_>,
    ) -> exn::Result<Option<RowVector>, ExecError> {
        check()?;
        if self.heap.items.is_empty() || self.visited >= self.fetch {
            return Ok(None);
        }
        let mut builder = BatchRowBuilder::with_capacity(self.schema.clone(), self.batch_size);
        try_resize_with_arbiter(
            &mut self.charge,
            self.live.saturating_add(builder.allocated_bytes()),
            check,
        )?;
        loop {
            if let Some(idx) = self.reload.take() {
                check()?;
                let cursor = self.cursors[idx].as_mut().expect("pending reader");
                if cursor.load_next_batch(&self.compiled, &mut self.charge, check)? {
                    self.live = self.live.saturating_add(cursor.batch_bytes);
                } else {
                    self.cursors[idx] = None;
                    self.heap.items.swap_remove(0);
                }
                self.heap.repair_root(&self.cursors, &self.compiled.exprs);
            }
            let Some(&idx) = self.heap.items.first() else {
                break;
            };
            if self.visited >= self.fetch {
                break;
            }
            let skip = self.skip.saturating_sub(self.visited);
            let capacity = if skip > 0 {
                skip
            } else {
                self.batch_size - builder.len
            };
            let cap = capacity.min(self.fetch - self.visited);
            let count = self
                .heap
                .winning_range(&self.cursors, &self.compiled.exprs, cap);
            let cursor = self.cursors[idx].as_mut().unwrap();
            let direct = skip == 0 && builder.len == 0 && count == cursor.num_rows;
            let batch = if direct {
                let cols = cursor
                    .flat_cols
                    .iter()
                    .take(self.schema.len())
                    .cloned()
                    .map(Vector::Flat)
                    .collect();
                Some(
                    RowVector::new_with_rows(self.schema.clone(), cols, count)
                        .map_err(ExecError::from_vector)?,
                )
            } else {
                if skip == 0 {
                    #[cfg(feature = "test-utils")]
                    {
                        self.copied_ranges += 1;
                    }
                    builder.push_range(&cursor.flat_cols, cursor.row_idx, count)?;
                }
                None
            };
            self.visited += count;
            cursor.row_idx += count;
            let exhausted = cursor.row_idx == cursor.num_rows || self.visited == self.fetch;
            if exhausted {
                check()?;
                self.live -= cursor.batch_bytes;
                if self.visited < self.fetch && cursor.next_batch_idx < cursor.reader.num_batches()
                {
                    cursor.flat_cols.clear();
                    cursor.key_cols.clear();
                    self.reload = Some(idx);
                } else {
                    self.cursors[idx] = None;
                    self.heap.items.swap_remove(0);
                }
            }
            if self.reload.is_none() {
                self.heap.repair_root(&self.cursors, &self.compiled.exprs);
            }
            if self.variable_width || exhausted {
                self.charge
                    .try_resize(self.live.saturating_add(builder.allocated_bytes()))?;
            }
            if let Some(batch) = batch {
                self.charge.try_resize(self.live)?;
                return Ok(Some(batch));
            }
            if builder.len == self.batch_size
                || self.visited == self.fetch
                || (builder.len > 0
                    && self.variable_width
                    && builder.allocated_bytes() >= FRAME_BYTES)
            {
                break;
            }
        }
        self.charge.try_resize(self.live)?;
        if builder.len > 0 {
            Ok(Some(builder.finish()?))
        } else {
            Ok(None)
        }
    }
}

pub fn merge_run_group_into_sink(
    runs: Vec<Box<dyn SpillFileReader>>,
    spec: &MergeGroupSpec<'_>,
    mut emit: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
) -> exn::Result<usize, ExecError> {
    let mut cursor = MergeCursor::open(runs, spec)?;
    let mut rows = 0;
    while let Some(batch) =
        cursor.next(&|| check_sort_cancelled(spec.cancelled, spec.parent_cancelled))?
    {
        rows += batch.num_rows;
        emit(batch)?;
    }
    Ok(rows)
}

struct RankedReader {
    reader: Box<dyn SpillFileReader>,
    rank: usize,
    schema: Arc<Schema>,
}

impl SpillFileReader for RankedReader {
    fn num_batches(&self) -> usize {
        self.reader.num_batches()
    }

    fn batch_rows(&self, idx: usize) -> Option<usize> {
        self.reader.batch_rows(idx)
    }

    fn decoded_batch_bytes(&self, idx: usize) -> Option<usize> {
        Some(
            self.reader
                .decoded_batch_bytes(idx)?
                .saturating_add(self.batch_rows(idx)?.saturating_mul(8)),
        )
    }

    fn read_working_bytes(&self, idx: usize) -> Option<usize> {
        Some(
            self.reader
                .read_working_bytes(idx)?
                .saturating_add(self.batch_rows(idx)?.saturating_mul(8)),
        )
    }

    fn read_batch(&self, idx: usize) -> exn::Result<RowVector, goose_vector::IoError> {
        let mut batch = self.reader.read_batch(idx)?;
        batch.schema = self.schema.clone();
        batch.columns.push(Vector::new_constant(
            ScalarValue::UInt64(self.rank as u64),
            batch.num_rows,
        ));
        Ok(batch)
    }
}

pub(crate) fn merge_passes(
    runs: Vec<Box<dyn SpillFileReader>>,
    fan: usize,
    drivers: usize,
    spec: &MergeGroupSpec<'_>,
    rt: &dyn SpillRuntime,
    metrics: &OperatorMetrics,
) -> exn::Result<Vec<Box<dyn SpillFileReader>>, ExecError> {
    let weight = |r: &dyn SpillFileReader| {
        (0..r.num_batches())
            .try_fold(0usize, |n, i| {
                Some(n.saturating_add(r.decoded_batch_bytes(i)?))
            })
            .unwrap_or(
                r.num_batches()
                    .saturating_mul(spec.out_batch_size)
                    .saturating_mul(spec.schema.nominal_row_bytes()),
            )
    };
    let mut pending = runs
        .into_iter()
        .map(|r| (weight(r.as_ref()), r))
        .collect::<Vec<_>>();
    while pending.len() > fan {
        pending.sort_unstable_by_key(|(weight, _)| std::cmp::Reverse(*weight));
        let mut groups = Vec::new();
        let mut lightest_output = usize::MAX;
        while pending.len() + groups.len() > fan {
            let count = (pending.len() + groups.len() - fan + 1).min(fan);
            if count > pending.len() || pending[pending.len() - count].0 > lightest_output {
                break;
            }
            let entries = pending.split_off(pending.len() - count);
            lightest_output = lightest_output.min(
                entries
                    .iter()
                    .fold(0usize, |sum, (n, _)| sum.saturating_add(*n)),
            );
            let group = entries.into_iter().map(|(_, r)| r).collect::<Vec<_>>();
            groups.push(group);
        }
        let largest = groups
            .iter()
            .map(|group| {
                group
                    .iter()
                    .try_fold(0usize, |sum, r| {
                        Some(sum.saturating_add(spill_decode_scratch(r.as_ref())?))
                    })
                    .unwrap_or(usize::MAX)
            })
            .max()
            .unwrap_or(1);
        let available = spec
            .pool
            .as_ref()
            .map_or(usize::MAX, |p| p.available_bytes());
        let workers = (available / largest.saturating_mul(2).max(1)).clamp(1, drivers.max(1));
        let merge = |group| -> exn::Result<_, ExecError> {
            let mut writer = rt
                .create_spill_file("sort_merge")
                .map_err(ExecError::from_io)?;
            merge_run_group_into_sink(group, spec, |batch| {
                metrics.add_spilled_bytes(writer.write_batch(&batch).map_err(ExecError::from_io)?);
                Ok(())
            })?;
            let run = writer.finish().map_err(ExecError::from_io)?;
            metrics.add_spill_files(1);
            Ok((weight(run.as_ref()), run))
        };
        if workers == 1 || groups.len() == 1 {
            for group in groups {
                pending.push(merge(group)?);
            }
        } else {
            let groups: Vec<Vec<_>> = groups
                .into_iter()
                .map(|group| group.into_iter().map(ranges::RangeReader::full).collect())
                .collect();
            let attempt = |i: usize| {
                merge(
                    groups[i]
                        .iter()
                        .cloned()
                        .map(|r| Box::new(r) as Box<dyn SpillFileReader>)
                        .collect(),
                )
            };
            let results = MorselThreadPool::current().map(groups.len(), workers, attempt);
            for (i, result) in results.into_iter().enumerate() {
                pending.push(match result {
                    Err(err) if err.code == ErrorCode::MemoryLimitExceeded => attempt(i)?,
                    other => other?,
                });
            }
        }
    }
    Ok(pending.into_iter().map(|(_, r)| r).collect())
}

pub fn finish_kway_merge(
    mut runs: Vec<Box<dyn SpillFileReader>>,
    compiled: Arc<SortPrograms>,
    params: FinishSortParams<'_>,
    t0: Instant,
    output: SortOutput,
) -> exn::Result<BatchStream, ExecError> {
    let host = MemoryPool::resolve_host(params.memory_pool.as_ref());
    // Size cursors from real frames, including decompression scratch. Leave
    // half the available pool for key evaluation, output and downstream writers.
    let mut fan = merge_layout_for_host(
        &params.schema,
        params.batch_size,
        params.memory_pool.as_ref(),
        host.as_deref(),
    )
    .1
    .min(runs.len().max(2));
    if let Some(pool) = &params.memory_pool {
        let largest = runs
            .iter()
            .flat_map(|run| {
                (0..run.num_batches()).filter_map(|i| {
                    run.read_working_bytes(i)
                        .or_else(|| run.decoded_batch_bytes(i))
                })
            })
            .max()
            .unwrap_or(0);
        fan = fan.min((pool.available_bytes() / 2 / largest.max(1)).max(2));
    }
    if fan == 2 || params.spill_runtime.is_none() || params.memory_pool.is_none() {
        return merge_attempt(runs, compiled, params, host.as_deref(), t0, output, fan);
    }
    // Keep handles, not decoded frames, until the output is ready. Never
    // restart a pull cursor once a consumer may have observed a row.
    let original: Vec<_> = runs.drain(..).map(ranges::RangeReader::full).collect();
    loop {
        let attempt = original
            .iter()
            .cloned()
            .map(|r| Box::new(r) as Box<dyn SpillFileReader>)
            .collect();
        match merge_attempt(
            attempt,
            compiled.clone(),
            params.clone(),
            host.as_deref(),
            t0,
            output,
            fan,
        ) {
            Err(err) if err.code == ErrorCode::MemoryLimitExceeded && fan > 2 => {
                fan = (fan / 2).max(2)
            }
            result => return result,
        }
    }
}

fn merge_attempt(
    mut runs: Vec<Box<dyn SpillFileReader>>,
    mut compiled: Arc<SortPrograms>,
    params: FinishSortParams<'_>,
    host: Option<&goose_ir::GlobalContext>,
    t0: Instant,
    output: SortOutput,
    max_fan: usize,
) -> exn::Result<BatchStream, ExecError> {
    let FinishSortParams {
        schema,
        batch_size,
        fetch,
        skip,
        memory_pool,
        spill_runtime,
        cancelled,
        parent_cancelled,
        metrics,
        ..
    } = params;
    let discarded = ranges::prune_run_prefixes(&mut runs, skip);
    let skip = skip.saturating_sub(discarded);
    let fetch = fetch.map(|n| n.saturating_sub(discarded));
    let (mut spill_bs, mut fan_in) =
        merge_layout_for_host(&schema, batch_size, memory_pool.as_ref(), host);
    fan_in = fan_in.min(max_fan);
    if runs.len() > fan_in {
        let rt = spill_runtime.as_deref().ok_or_else(|| {
            ExecError::internal("Multi-pass external sort merge requires SpillRuntime")
        })?;
        // Size-based grouping can mix nonadjacent runs. Carry their original rank
        // as the last sort key until the final merge projects the public schema.
        let mut intermediate = schema.as_ref().clone();
        let mut name = "__sort_run".to_owned();
        while intermediate.index_of(&name).is_some() {
            name.push('_');
        }
        let rank_field = goose_ir::Field::new(&name, DataType::UInt64, false)
            .with_id(goose_ir::next_column_id());
        intermediate.fields.push(rank_field.clone());
        // The augmented input has a different schema and one additional key.
        let mut merge_keys = compiled.exprs.as_ref().clone();
        merge_keys.push(SortExpr::new(goose_ir::col_ref(&rank_field), true, false));
        compiled = SortPrograms::new(Arc::new(merge_keys));
        // The ordinal occupies cursor and builder space throughout every pass.
        (spill_bs, fan_in) =
            merge_layout_for_host(&intermediate, batch_size, memory_pool.as_ref(), host);
        fan_in = fan_in.min(max_fan);
        let intermediate = Arc::new(intermediate);
        runs = runs
            .into_iter()
            .enumerate()
            .map(|(rank, reader)| {
                Box::new(RankedReader {
                    reader,
                    rank,
                    schema: intermediate.clone(),
                }) as Box<dyn SpillFileReader>
            })
            .collect();
        let spec = MergeGroupSpec {
            compiled: compiled.clone(),
            pool: memory_pool.clone(),
            schema: intermediate,
            out_batch_size: spill_bs,
            fetch,
            skip: 0,
            cancelled,
            parent_cancelled,
        };
        runs = merge_passes(runs, fan_in, params.drivers, &spec, rt, metrics)?;
    }

    let final_spec = MergeGroupSpec {
        compiled,
        pool: memory_pool.clone(),
        schema,
        out_batch_size: spill_bs,
        fetch,
        skip,
        cancelled,
        parent_cancelled,
    };
    if output == SortOutput::Pull {
        let mut cursor = MergeCursor::open(runs, &final_spec)?;
        let metrics = metrics.clone();
        metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        return Ok(BatchStream::from_pull(Box::new(move |check| {
            let start = Instant::now();
            let batch = cursor.next(check)?;
            if let Some(b) = &batch {
                if crate::flow::is_active() {
                    metrics.add_output_bytes(b.decoded_bytes() as u64);
                }
                metrics.add_rows_out(b.num_rows as u64);
                metrics.add_batches_out(1);
            }
            metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
            Ok(batch)
        })));
    }
    let spill_output = output == SortOutput::Spill;
    if let Some(stream) = ranges::try_merge(
        &mut runs,
        &final_spec,
        params.drivers,
        spill_runtime.clone(),
        metrics,
        spill_output,
    )? {
        metrics.add_rows_out(stream.num_rows() as u64);
        metrics.add_batches_out(stream.num_batches() as u64);
        metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        return Ok(stream);
    }
    let mut out = SpillableBatchBuffer::new(
        memory_pool.clone(),
        spill_runtime,
        Arc::clone(metrics),
        "SortMergeOutput",
    )
    .spill_output(spill_output);
    let out_rows = merge_run_group_into_sink(runs, &final_spec, |batch| {
        if crate::flow::is_active() {
            metrics.add_output_bytes(batch.decoded_bytes() as u64);
        }
        out.push(batch)
    })?;
    let stream = out.finish()?;
    metrics.add_rows_out(out_rows as u64);
    metrics.add_batches_out(stream.num_batches() as u64);
    metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
    Ok(stream)
}
