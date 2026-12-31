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

//! Disk-backed window partitions. A skewed partition is externally ordered and
//! evaluated with independently advancing cursors instead of loading it in RAM.

pub(crate) mod extrema;
pub(crate) mod frames;
pub(crate) mod ordered;
pub(crate) mod ranks;
pub(crate) mod runs;

use std::sync::atomic::AtomicBool;

use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::SortExpr;
use goose_ir::hash::TableSet;
use goose_vector::MutableBuffer;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;
use goose_vector::SpillRuntime;
use parking_lot::Mutex;

use self::frames::FrameState;
use crate::ExecError;
use crate::ExecutionConfig;
use crate::MemoryPool;
use crate::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::operators::ordering::concat_batches;
use crate::operators::sort::FinishSortParams;
use crate::operators::sort::LocalSortState;
use crate::operators::sort::finish_sort_states;
use crate::operators::window::Arc;
use crate::operators::window::FilterOp;
use crate::operators::window::RowVector;
use crate::operators::window::Schema;
use crate::operators::window::Vector;
use crate::operators::window::WindowExpr;
use crate::operators::window::WindowFunc;
use crate::operators::window::WindowOutput;
use crate::operators::window::competing_partition_keys;
use crate::operators::window::execute_charged;
use crate::operators::window::spill::ordered::OrderedWindow;
use crate::operators::window::spill::runs::RunWriter;
use crate::operators::window::spill::runs::SpillRun;
use crate::operators::window::spill::runs::WindowPartitionWriters;
use crate::operators::window::spill::runs::materialize_slice;
use crate::operators::window::spill::runs::sort_spill_reader_streaming;
use crate::operators::window::spill::runs::spill_slices;
use crate::operators::window::streaming_bounded_rank_prefilter;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::PartitionResult;
use crate::spill_buffer::SpillableBatchBuffer;
use crate::spill_buffer::charge_batch;
use crate::spill_buffer::finish_spill_partitions;

const MAX_SPILL_DEPTH: usize = 6;
/// Maximum free pool headroom a spillable in-memory window execution must leave for sibling
/// workers, local exchange readers, and spill writers before falling back to external spilling.
const WINDOW_SPILL_HEADROOM_MAX: usize = 16 * 1024 * 1024;

pub fn batch_unique_bytes(batch: &RowVector, seen: &mut TableSet<usize>) -> usize {
    let mut total = size_of::<RowVector>()
        .saturating_add(batch.columns.capacity().saturating_mul(size_of::<Vector>()));
    batch.visit_allocations(|id, bytes| {
        if seen.insert(id) {
            total = total.saturating_add(bytes);
        }
    });
    total
}

pub struct WindowStage<'a> {
    pub input_schema: Arc<Schema>,
    pub exprs: &'a [WindowExpr],
    pub limit: Option<usize>,
    pub schema: Arc<Schema>,
    pub config: &'a ExecutionConfig,
    pub pool: Option<Arc<MemoryPool>>,
    pub runtime: Option<Arc<dyn SpillRuntime>>,
    pub metrics: Arc<OperatorMetrics>,
    pub post_filter: Option<&'a FilterOp>,
    pub cancelled: Option<&'a AtomicBool>,
    pub parent_cancelled: Option<&'a AtomicBool>,
    pub check_cancelled: &'a (dyn Fn() -> exn::Result<(), ExecError> + Sync),
}

impl WindowStage<'_> {
    fn check(&self) -> exn::Result<(), ExecError> {
        (self.check_cancelled)()
    }

    pub fn available(&self) -> usize {
        self.pool
            .as_ref()
            .map_or(usize::MAX, |pool| pool.available_bytes())
    }

    fn in_memory_headroom(&self) -> usize {
        if self.runtime.is_none() {
            return 0;
        }
        self.pool
            .as_deref()
            .filter(|pool| pool.is_bounded())
            .map_or(0, |pool| {
                (pool.limit_bytes() / 4).min(WINDOW_SPILL_HEADROOM_MAX)
            })
    }

    pub fn charge(&self) -> MemoryReservation {
        MemoryReservation::new(self.pool.clone(), "WindowExec")
    }

    pub fn execute(&self, input: BatchStream) -> exn::Result<BatchStream, ExecError> {
        self.check()?;
        if input.num_rows() == 0 || self.limit == Some(0) {
            return Ok(BatchStream::default());
        }
        let keys = &self
            .exprs
            .first()
            .ok_or_else(|| ExecError::internal("Window stage has no functions"))?
            .partition_by;
        let competing = competing_partition_keys(keys, &self.input_schema);
        let same_pool = |res: &MemoryReservation| {
            res.pool()
                .zip(self.pool.as_ref())
                .is_some_and(|(a, b)| Arc::ptr_eq(a, b))
        };
        let mut out = SpillableBatchBuffer::new(
            self.pool.clone(),
            self.runtime.clone(),
            self.metrics.clone(),
            "WindowExec",
        );
        let headroom = self.runtime.is_some().then(|| {
            crate::spill_buffer::SpillHeadroomGuard::acquire(
                self.pool.clone(),
                "WindowSpillHeadroom",
            )
        });
        let mut buffered = Vec::new();
        let mut input_charges: Vec<MemoryReservation> = Vec::new();
        let mut seen_slabs = TableSet::default();
        let mut buffered_bytes = 0usize;
        let compact_rank = self.compact_ranking();
        let cap = if self.runtime.is_some() {
            self.available() / if compact_rank { 2 } else { 3 }
        } else {
            usize::MAX
        };
        // The prefix of the union is contained in the union of its prefixes.
        // Input order of surviving peers is preserved by the gather.
        let prefix = self
            .limit
            .zip(WindowExpr::prefix_function(self.exprs))
            .filter(|_| {
                !competing
                    && self.pool.as_ref().is_some_and(|pool| pool.is_bounded())
                    && self.exprs.iter().all(|expr| expr.func.is_rank())
            });
        let stride = self
            .config
            .batch_size
            .saturating_mul(self.config.num_drivers.max(1).saturating_mul(4))
            .min(self.available() / 512)
            .max(self.limit.unwrap_or(0).saturating_mul(64))
            .max(1);
        let watermark = self
            .pool
            .as_ref()
            .map_or(usize::MAX, |p| (p.limit_bytes() / 4).min(cap / 2))
            .max(1);
        let mut compact_bytes = watermark;
        let mut compact_at = stride;
        let mut rows = 0usize;
        let mut spill = false;
        while let Some((batch, existing_charge)) =
            input.next_batch_preserving_charge(&|| self.check())?
        {
            self.check()?;
            let delta = self
                .pool
                .as_ref()
                .map_or(0, |_| batch_unique_bytes(&batch, &mut seen_slabs));
            rows = rows.saturating_add(batch.active_rows());
            let same_pool_charge = existing_charge.filter(same_pool);
            if self.runtime.is_some() && buffered_bytes.saturating_add(delta) > cap {
                buffered.push(batch);
                if let Some(res) = same_pool_charge {
                    input_charges.push(res);
                }
                spill = true;
                break;
            }
            let charge = if let Some(res) = same_pool_charge {
                res
            } else {
                match charge_batch(&batch, self.pool.clone(), "WindowExec", None) {
                    Ok(res) => res,
                    Err(err)
                        if err.code == ErrorCode::MemoryLimitExceeded && self.runtime.is_some() =>
                    {
                        buffered.push(batch);
                        spill = true;
                        break;
                    }
                    Err(err) => return Err(err),
                }
            };
            buffered.push(batch);
            input_charges.push(charge);
            buffered_bytes = buffered_bytes.saturating_add(delta);
            if let Some((k, func)) =
                prefix.filter(|_| rows >= compact_at || buffered_bytes >= compact_bytes)
            {
                if self.compact_prefix(
                    &mut buffered,
                    &mut input_charges,
                    &mut seen_slabs,
                    &mut buffered_bytes,
                    k,
                    func,
                )? {
                    rows = buffered.iter().map(RowVector::active_rows).sum();
                }
                compact_bytes = buffered_bytes.saturating_add(watermark.max(buffered_bytes));
                // Back off when distinct partitions or peer ties retain most rows.
                compact_at = rows.saturating_add(stride.max(rows));
            }
        }
        if !spill {
            let mut work_charge = self.charge();
            let drop_input_early = (self.runtime.is_none() && !compact_rank)
                || self.pool.as_ref().is_none_or(|p| !p.is_bounded());
            let mut result =
                self.memory_result(&mut buffered, 0, drop_input_early, &mut work_charge);
            let mut already_filtered = true;
            if result
                .as_ref()
                .is_err_and(|err| err.code == ErrorCode::MemoryLimitExceeded)
                && compact_rank
                && !buffered.is_empty()
                && rows <= u32::MAX as usize
                && buffered.iter().all(|batch| batch.selection.is_none())
            {
                work_charge.clear();
                result = self
                    .rank_in_place(&buffered, &mut work_charge, self.config.num_drivers)
                    .map(|batches| WindowOutput {
                        pre_filter_rows: batches.iter().map(|b| b.active_rows() as u64).sum(),
                        pre_filter_batches: batches.len() as u64,
                        batches,
                    });
                already_filtered = false;
            }
            match result {
                Ok(result) => {
                    drop(buffered);
                    // Both `memory_result` (e.g. `unordered::decimal_window` or dictionary/view
                    // gathers) and `rank_in_place` can reuse input `Arc` slabs in `result`. Keep
                    // `input_charges` alive until `emit` transfers shared slab leases into `out`.
                    if already_filtered {
                        self.emit_window_output(result, &mut out, &mut work_charge)?;
                    } else {
                        self.emit(result.batches, &mut out, &mut work_charge)?;
                    }
                    drop(input_charges);
                    return out.finish();
                }
                Err(err)
                    if err.code == ErrorCode::MemoryLimitExceeded && self.runtime.is_some() =>
                {
                    drop(work_charge);
                }
                Err(err) => return Err(err),
            }
        }
        // Release pre-reserved spill headroom right before entering the spill transition so
        // `RunWriter` / `WindowPartitionWriters` have working budget even at 100% pool fill.
        if let Some(guard) = headroom {
            guard.release();
        }
        // Competing operations must see the entire stream before any
        // partition is published, including rows beyond the buffering cap.
        let mut writer = (keys.is_empty() || competing)
            .then(|| RunWriter::new(self, "window_input"))
            .transpose()?;
        let mut partitions = WindowPartitionWriters::new(self);
        let mut write = |batch: RowVector, existing: Option<MemoryReservation>| {
            self.check()?;
            let _charge = match existing {
                Some(charge) => charge,
                None if competing => charge_batch(&batch, self.pool.clone(), "WindowExec", None)?,
                None => self.hold_spill_input_charge(batch.approx_memory_bytes())?,
            };
            let result = if let Some(writer) = &mut writer {
                self.write_input(writer, &batch)
            } else {
                partitions.ingest_validated(&batch, keys, 0)
            };
            drop(batch);
            result
        };
        // Pop input charges alongside each drained batch so completed batches immediately return
        // their reservation to the pool instead of staying pinned behind the iterator.
        let mut charges: std::collections::VecDeque<MemoryReservation> = input_charges.into();
        for batch in buffered {
            write(batch, charges.pop_front())?;
        }
        drop(charges);
        while let Some((batch, charge)) = input.next_batch_preserving_charge(&|| self.check())? {
            let existing = charge.filter(same_pool);
            write(batch, existing)?;
        }
        if let Some(writer) = writer {
            let run = writer.finish()?;
            if keys.is_empty() {
                return self.evaluate_partitions(vec![run], 0);
            }
            for key in keys {
                run.validate_key(self, key)?;
            }
            for index in 0..run.reader.num_batches() {
                let (batch, _charge) = run.read_charged(self, index)?;
                partitions.ingest_validated(&batch, keys, 0)?;
            }
        }
        let (runs, _) = partitions.finish()?;
        self.evaluate_partitions(runs, 1)
    }

    pub fn compact_prefix(
        &self,
        batches: &mut Vec<RowVector>,
        charges: &mut Vec<MemoryReservation>,
        seen_slabs: &mut TableSet<usize>,
        buffered_bytes: &mut usize,
        k: usize,
        func: WindowFunc,
    ) -> exn::Result<bool, ExecError> {
        if batches.is_empty() {
            return Ok(false);
        }
        let mut scratch = self.charge();
        // A failed optional compaction leaves the original batches available to spill.
        if scratch.try_grow(*buffered_bytes).is_err() {
            return Ok(false);
        }
        let compact = {
            let dense: Vec<_> = batches.iter().map(RowVector::compact).collect();
            // Prune independent input batches concurrently before combining the candidates.
            // This bounds the serial merge by the number of surviving partition prefixes.
            let local = if dense.len() > 1 {
                streaming_bounded_rank_prefilter(
                    &dense,
                    &self.exprs[0],
                    self.exprs,
                    k,
                    func,
                    self.config.num_drivers.max(1),
                    self.pool.as_ref(),
                )?
            } else {
                None
            };
            let source = local.as_deref().unwrap_or(&dense);
            let dense = if source.len() == 1 {
                source[0].clone()
            } else {
                concat_batches(
                    self.input_schema.clone(),
                    source,
                    self.config.num_drivers.max(1),
                )?
            };
            let compact = streaming_bounded_rank_prefilter(
                std::slice::from_ref(&dense),
                &self.exprs[0],
                self.exprs,
                k,
                func,
                1,
                self.pool.as_ref(),
            )?;
            compact.or(local)
        };
        let Some(mut compact) = compact else {
            return Ok(false);
        };
        let mut next_seen = TableSet::default();
        let next_bytes: usize = compact
            .iter()
            .map(|b| batch_unique_bytes(b, &mut next_seen))
            .sum();
        if next_bytes > *buffered_bytes {
            return Ok(false);
        }
        let mut next_charges = Vec::with_capacity(compact.len());
        for batch in &compact {
            let Ok(charge) =
                charge_batch(batch, self.pool.clone(), "WindowExec", Some(&mut scratch))
            else {
                return Ok(false);
            };
            next_charges.push(charge);
        }
        drop(scratch);
        std::mem::swap(batches, &mut compact);
        drop(compact);
        *charges = next_charges;
        *seen_slabs = next_seen;
        *buffered_bytes = next_bytes;
        Ok(true)
    }

    fn spill_chunk_bytes(&self, headroom: usize) -> usize {
        self.pool.as_ref().map_or(usize::MAX, |pool| {
            (pool.limit_bytes() / 8).min(headroom).max(1)
        })
    }

    fn hold_spill_input_charge(&self, bytes: usize) -> exn::Result<MemoryReservation, ExecError> {
        let mut reservation = self.charge();
        let reserved = bytes.min(self.available().saturating_mul(3) / 4);
        reservation.try_grow(reserved)?;
        Ok(reservation)
    }

    fn write_input(
        &self,
        writer: &mut RunWriter<'_>,
        batch: &RowVector,
    ) -> exn::Result<(), ExecError> {
        spill_slices(
            batch,
            self.config.batch_size,
            // Leave room to reread the resulting block with its downstream scratch.
            || self.spill_chunk_bytes(self.available() / 4),
            |slice, bytes| {
                self.check()?;
                let mut scratch = self.charge();
                scratch.try_grow(bytes)?;
                writer.write(&materialize_slice(&slice)?)
            },
        )
    }

    fn memory_result(
        &self,
        batches: &mut Vec<RowVector>,
        input_bytes: usize,
        drop_input_early: bool,
        reservation: &mut MemoryReservation,
    ) -> exn::Result<WindowOutput, ExecError> {
        execute_charged(
            (batches, input_bytes, drop_input_early),
            &crate::operators::window::WindowBatchSpec {
                input: &self.input_schema,
                exprs: self.exprs,
                limit: self.limit,
                schema: &self.schema,
                config: self.config,
                memory_pool: self.pool.clone(),
            },
            reservation,
            self.in_memory_headroom(),
            self.post_filter,
            &|| self.check(),
        )
    }

    fn emit_window_output(
        &self,
        output: WindowOutput,
        out: &mut SpillableBatchBuffer,
        charge: &mut MemoryReservation,
    ) -> exn::Result<(), ExecError> {
        self.metrics.add_rows_out(output.pre_filter_rows);
        self.metrics.add_batches_out(output.pre_filter_batches);
        for batch in output.batches {
            out.push_with_charge(batch, Some(charge))?;
        }
        Ok(())
    }

    pub fn emit(
        &self,
        batches: Vec<RowVector>,
        out: &mut SpillableBatchBuffer,
        charge: &mut MemoryReservation,
    ) -> exn::Result<(), ExecError> {
        for batch in batches {
            self.metrics.add_rows_out(batch.active_rows() as u64);
            self.metrics.add_batches_out(1);
            if let Some(filter) = self.post_filter {
                if let Some(filtered) = filter.process(batch)? {
                    out.push_with_charge(filtered, Some(charge))?;
                }
            } else {
                out.push_with_charge(batch, Some(charge))?;
            }
        }
        Ok(())
    }

    pub fn evaluate_partitions(
        &self,
        runs: Vec<SpillRun>,
        depth: usize,
    ) -> exn::Result<BatchStream, ExecError> {
        finish_spill_partitions(
            runs,
            self.config.num_drivers,
            self.pool.as_deref(),
            |run| Some(run.working_bytes(self)),
            |run, parallel| self.evaluate_run(run, depth, parallel),
        )
    }

    fn evaluate_run(
        &self,
        run: SpillRun,
        depth: usize,
        parallel: bool,
    ) -> exn::Result<PartitionResult<SpillRun>, ExecError> {
        let first = self
            .exprs
            .first()
            .ok_or_else(|| ExecError::internal("Window stage has no functions"))?;
        let mut out = SpillableBatchBuffer::new(
            self.pool.clone(),
            self.runtime.clone(),
            self.metrics.clone(),
            "WindowExec",
        )
        .spill_output(true);
        let headroom = self.in_memory_headroom();
        if run.working_bytes(self).saturating_add(headroom) <= self.available() {
            let mut charge = self.charge();
            let attempt: exn::Result<(WindowOutput, bool), ExecError> = (|| {
                let mut batches = Vec::with_capacity(run.reader.num_batches());
                for i in 0..run.reader.num_batches() {
                    self.check()?;
                    let mut decode = self.charge();
                    if parallel {
                        decode.try_grow(
                            run.reader
                                .decoded_batch_bytes(i)
                                .unwrap_or(0)
                                .saturating_mul(2),
                        )?;
                    }
                    let batch = run.reader.read_batch(i).map_err(ExecError::from_io)?;
                    charge.take_charge(&mut decode, batch.approx_memory_bytes())?;
                    batches.push(batch);
                }
                if self.compact_ranking() && run.rows <= u32::MAX as usize {
                    let batches = self.rank_in_place(
                        &batches,
                        &mut charge,
                        if parallel { 1 } else { self.config.num_drivers },
                    )?;
                    return Ok((
                        WindowOutput {
                            pre_filter_rows: batches.iter().map(|b| b.active_rows() as u64).sum(),
                            pre_filter_batches: batches.len() as u64,
                            batches,
                        },
                        false,
                    ));
                }
                let loaded_bytes = charge.bytes();
                let out_val = if parallel {
                    let mut config = self.config.clone();
                    config.num_drivers = 1;
                    execute_charged(
                        (&mut batches, loaded_bytes, true),
                        &crate::operators::window::WindowBatchSpec {
                            input: &self.input_schema,
                            exprs: self.exprs,
                            limit: self.limit,
                            schema: &self.schema,
                            config: &config,
                            memory_pool: self.pool.clone(),
                        },
                        &mut charge,
                        headroom,
                        self.post_filter,
                        &|| self.check(),
                    )?
                } else {
                    self.memory_result(&mut batches, loaded_bytes, true, &mut charge)?
                };
                Ok((out_val, true))
            })();
            match attempt {
                Ok((output, already_filtered)) => {
                    if already_filtered {
                        self.emit_window_output(output, &mut out, &mut charge)?;
                    } else {
                        self.emit(output.batches, &mut out, &mut charge)?;
                    }
                    return Ok(PartitionResult::Complete(out.finish()?));
                }
                Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {}
                Err(err) => return Err(err),
            }
        }
        if parallel {
            return Ok(PartitionResult::Retry(run));
        }
        if !first.partition_by.is_empty() && depth < MAX_SPILL_DEPTH {
            let mut partitions = WindowPartitionWriters::new(self);
            for i in 0..run.reader.num_batches() {
                self.check()?;
                let batch = run.reader.read_batch(i).map_err(ExecError::from_io)?;
                partitions.ingest(batch, &first.partition_by, depth)?;
            }
            let (mut parts, mixed_hashes) = partitions.finish()?;
            drop(run);
            if parts.len() == 1 && !mixed_hashes {
                // A single hash cannot be made smaller by another partition pass.
                // The external ordering also separates distinct keys with equal hashes.
                self.evaluate_ordered(parts.pop().expect("one partition"), &mut out)?;
            } else {
                return Ok(PartitionResult::Complete(
                    self.evaluate_partitions(parts, depth + 1)?,
                ));
            }
        } else {
            self.evaluate_ordered(run, &mut out)?;
        }
        Ok(PartitionResult::Complete(out.finish()?))
    }

    fn batch_size(&self, run: &SpillRun) -> usize {
        let row_bytes = run.bytes.div_ceil(run.rows.max(1)).max(16);
        // Numeric RANGE scans the current key and both frame edges independently.
        let cursors = self.exprs.iter().fold(8usize, |count, expr| {
            count.saturating_add(if expr.frame.is_some_and(|f| f.has_range_offset()) {
                5
            } else {
                2
            })
        });
        self.config.batch_size.max(1).min(
            self.available()
                .saturating_div(cursors.saturating_mul(row_bytes).saturating_mul(4))
                .max(1),
        )
    }

    fn evaluate_ordered(
        &self,
        run: SpillRun,
        out: &mut SpillableBatchBuffer,
    ) -> exn::Result<(), ExecError> {
        let first = &self.exprs[0];
        let chunk_rows = self.batch_size(&run);
        let partition_by = first
            .partition_by
            .iter()
            .map(|expr| SortExpr::new(expr.clone(), true, true))
            .collect::<Vec<_>>();
        let order = partition_by
            .iter()
            .chain(&first.order_by)
            .cloned()
            .collect::<Vec<_>>();
        let ordered = sort_spill_reader_streaming(self, run, order, chunk_rows)?;
        let mut evaluator = OrderedWindow::new(
            self,
            &ordered,
            &partition_by,
            &first.order_by,
            out,
            chunk_rows,
        );
        evaluator.emit_all()
    }
}
