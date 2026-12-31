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

//! Radix-partitioned external spill for grouped `HashAggExec`.
//!
//! When a driver's partial aggregation table exceeds the query `MemoryPool` limit and a
//! `SpillRuntime` is configured (`--scratch-dir`), the driver flushes its accumulated partial
//! state into radix-partitioned LZ4-compressed `GooseFrame` spill files and resets its
//! in-memory hash table. After all input morsels finish, Phase 2 reads each partition
//! into independently budgeted partition tables (recursively re-partitioning up to
//! `MAX_SPILL_DEPTH` on skew) and emits the finalized aggregate batches.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use fastant::Instant;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;
use goose_vector::SpillRuntime;
use goose_vector::Vector;
use parking_lot::Mutex;

use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::spill_partitions;
use crate::metrics::OperatorMetrics;
use crate::operators::distinct::SetOp;
use crate::operators::distinct::SetOperation;
use crate::operators::hash_agg::DriverAggState;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::hash_agg::packed;
use crate::operators::hash_join::spill::StagedSpillPartition;
use crate::operators::sort::FinishSortParams;
use crate::operators::sort::LocalSortState;
use crate::operators::sort::finish_sort_states_with_spill_output;
use crate::primitives::radix_scatter::group_partition;
use crate::spill_arbiter::SpillWork;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::PartitionResult;
use crate::spill_buffer::SpillableBatchBuffer;
use crate::spill_buffer::charge_batch;
use crate::spill_buffer::finish_spill_partitions;
use crate::spill_buffer::spill_working_bytes;

/// Maximum recursive re-partitioning depth when a single skewed partition overflows memory.
const MAX_SPILL_DEPTH: u8 = 6;

#[inline]
pub fn check_cancelled(
    cancelled: Option<&AtomicBool>,
    parent_cancelled: Option<&AtomicBool>,
) -> exn::Result<(), ExecError> {
    crate::operators::check_cancelled(cancelled, parent_cancelled, "Query cancelled")
}

fn slice_partition_rows(batch: &RowVector, rows: &[u32]) -> RowVector {
    if rows.len() == batch.num_rows {
        batch.clone()
    } else {
        batch.take(rows)
    }
}

/// Recursive runs need fresh bits to divide a bucket that already overflowed.
#[inline]
fn spill_partition(hash: u64, depth: u64, fanout: usize) -> usize {
    let seed = depth.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    goose_ir::hash::hash_u64(hash ^ seed) as usize & (fanout - 1)
}

fn partition_batch_by_leading_keys(
    batch: &RowVector,
    key_types: &[DataType],
    seed: u64,
    hash_buf: &mut Vec<u64>,
    parts: usize,
) -> Vec<Vec<u32>> {
    let n = batch.num_rows;
    let keys = &batch.columns[..key_types.len()];
    if !packed::fill_static_hashes(key_types, keys, hash_buf) {
        hash_buf.resize(n, 0);
        packed::hash_columns(keys, hash_buf);
    }
    let mut buckets: Vec<Vec<u32>> = (0..parts).map(|_| Vec::new()).collect();
    for (row, &h) in hash_buf.iter().enumerate() {
        // Use the in-memory partition bits on the first pass. Partial batches
        // from an already-partitioned table can then go to one writer intact.
        // Recursive passes need independent bits to split oversized buckets.
        let part = if seed == 0 {
            group_partition(h, parts)
        } else {
            spill_partition(h, seed, parts)
        };
        buckets[part].push(row as u32);
    }
    buckets
}

/// Admit indexed frames before decoding. Readers without an index expose their
/// actual backing allocations immediately after the read.
fn read_partial(
    reader: &dyn SpillFileReader,
    schema: &Schema,
    index: usize,
    pool: Option<Arc<MemoryPool>>,
) -> exn::Result<(RowVector, MemoryReservation), ExecError> {
    let mut decode = MemoryReservation::new(pool.clone(), "HashAggSpillDecode");
    if let Some(bytes) = reader.read_working_bytes(index) {
        decode.try_grow(bytes)?;
    }
    let batch = reader.read_batch(index).map_err(ExecError::from_io)?;
    // Keys and accumulator words are positional in canonical partial frames.
    // Comparing just the physical types misses a swapped key and COUNT.
    if batch.schema.as_ref() != schema {
        exn::bail!(ExecError::data_corruption("Invalid aggregate spill schema"));
    }
    let charge = charge_batch(&batch, pool, "HashAggSpillInput", Some(&mut decode))?;
    Ok((batch, charge))
}

type EmitPartition<'a> = dyn FnMut(RowVector) -> exn::Result<(), ExecError> + 'a;

/// Upper bound on concurrent radix spill partitions so compact writer buffers (`16 KiB` each)
/// stay within a quarter of the container's dedicated `SpillWorkspace`.
fn container_spill_partition_cap(host: &goose_ir::GlobalContext) -> Option<usize> {
    goose_vector::ContainerMemory::current_for_host(host).map(|budget| {
        let max_writer_share = budget.spill_limit() / 4;
        let raw = (max_writer_share / (16 << 10)).max(2);
        (1usize << raw.ilog2()).clamp(2, 64)
    })
}

/// Count producer batches before a downstream sink can consume or transform
/// them. Keep their totals private until every partition and writer succeeds.
#[derive(Default)]
struct PendingOutput {
    rows: AtomicU64,
    batches: AtomicU64,
    bytes: AtomicU64,
}

impl PendingOutput {
    fn record(&self, batch: &RowVector) {
        if crate::flow::is_active() {
            self.bytes
                .fetch_add(batch.decoded_bytes() as u64, Ordering::Relaxed);
        }
        self.rows
            .fetch_add(batch.num_rows as u64, Ordering::Relaxed);
        self.batches.fetch_add(1, Ordering::Relaxed);
    }

    fn publish(self, metrics: &OperatorMetrics) {
        metrics.add_rows_out(self.rows.into_inner());
        metrics.add_batches_out(self.batches.into_inner());
        metrics.add_output_bytes(self.bytes.into_inner());
    }
}

/// Shared coordinator managing radix-partitioned spill files for a single `HashAggExec`.
pub struct AggSpillCoordinator {
    pub(crate) exec: Arc<HashAggExec>,
    pub(crate) partial_schema: Arc<Schema>,
    spill_runtime: Arc<dyn SpillRuntime>,
    pub(crate) batch_size: usize,
    writers: Vec<Mutex<StagedSpillPartition>>,
    drivers: usize,
    spilled: AtomicBool,
    /// Rotates the first partition each flush visits, so concurrent drivers
    /// start on different writer locks instead of queueing behind partition 0.
    next_start: AtomicUsize,
}

impl AggSpillCoordinator {
    pub fn new(
        exec: Arc<HashAggExec>,
        spill_runtime: Arc<dyn SpillRuntime>,
        batch_size: usize,
        pool: Option<&MemoryPool>,
        drivers: usize,
    ) -> Self {
        // Size initial radix fanout large enough that high-cardinality spills fit in memory
        // on the first replay pass and execute across all driver threads in parallel, while
        // capping partition count by `spill_limit / 4` (at 16 KiB/writer) so tiny containers
        // never exhaust the dedicated `SpillWorkspace`.
        let host = pool.and_then(|p| p.host()).unwrap_or(&exec.host);
        let spill_limit_cap = container_spill_partition_cap(host);
        let desired_min_parts = match pool.filter(|p| p.is_bounded()) {
            Some(p) if p.limit_bytes() >= 64 << 20 => {
                drivers.saturating_mul(8).clamp(32, 64).next_power_of_two()
            }
            Some(p) if p.limit_bytes() >= 16 << 20 => {
                drivers.saturating_mul(2).clamp(8, 16).next_power_of_two()
            }
            Some(_) => drivers.clamp(2, 4).next_power_of_two(),
            None => drivers.clamp(4, 64).next_power_of_two(),
        };
        let min_parts = spill_limit_cap.map_or(desired_min_parts, |cap| desired_min_parts.min(cap));
        let mut parts = spill_partitions(
            batch_size
                .saturating_mul(exec.est_entry_bytes)
                .saturating_mul(exec.num_partitions),
            pool,
        )
        .max(min_parts);
        if let Some(cap) = spill_limit_cap {
            parts = parts.min(cap);
        }
        let partial_schema = exec.partial_state_schema();
        let writers = (0..parts)
            .map(|_| {
                Mutex::new(StagedSpillPartition::new(
                    exec.memory_pool.clone(),
                    parts,
                    "HashAggSpillStaging",
                ))
            })
            .collect();
        Self {
            exec,
            partial_schema,
            spill_runtime,
            batch_size: batch_size.max(1),
            writers,
            drivers,
            spilled: AtomicBool::new(false),
            next_start: AtomicUsize::new(0),
        }
    }

    pub fn has_spilled(&self) -> bool {
        self.spilled.load(Ordering::Acquire)
    }

    /// Flushes already-sealed chunks from a `DriverRadixStage` directly to disk under memory
    /// pressure without discarding the driver's active radix staging layout.
    pub fn spill_radix_sealed(
        &self,
        stage: &mut crate::operators::hash_agg::shared::DriverRadixStage,
    ) -> exn::Result<bool, ExecError> {
        if stage.sealed_bytes() == 0 {
            return Ok(false);
        }
        let t0 = self.exec.host.monotonic_ns();
        let mut hash_buf = Vec::new();
        stage.spill_sealed_partials(
            &self.exec.agg_specs,
            &self.partial_schema,
            self.batch_size,
            |batch| self.write_radix_partial(batch, &mut hash_buf, None),
        )?;
        self.flush_staged()?;
        self.exec
            .metrics
            .add_wall_ns(self.exec.host.monotonic_ns().saturating_sub(t0));
        Ok(true)
    }

    /// Flushes a driver's accumulated partial hash table into the radix spill files.
    pub fn spill_driver_state(
        &self,
        state: DriverAggState,
        charge: &mut MemoryReservation,
        mut work: Option<&mut SpillWork>,
    ) -> exn::Result<(), ExecError> {
        let t0 = Instant::now();
        if state.has_groups() {
            let mut hash_buf = Vec::new();
            state.for_each_batch(
                &self.exec,
                &self.partial_schema,
                &HashAggMode::Partial,
                self.batch_size,
                charge,
                |batch, _| self.write_radix_partial(batch, &mut hash_buf, work.as_deref_mut()),
            )?;
        }
        if work.is_some() {
            // Both explicit flush and forced eviction must also release staged slices.
            self.flush_staged_with(work)?;
        }
        self.exec
            .metrics
            .add_wall_ns(t0.elapsed().as_nanos() as u64);
        Ok(())
    }

    /// Writes every partition's staged slices and releases their charge, so
    /// the query pool holds nothing for this aggregate but its live state.
    pub fn flush_staged(&self) -> exn::Result<(), ExecError> {
        self.flush_staged_with(None)
    }

    pub(crate) fn flush_staged_with(
        &self,
        mut work: Option<&mut SpillWork>,
    ) -> exn::Result<(), ExecError> {
        for (part, slot) in self.writers.iter().enumerate() {
            slot.lock().flush(&mut |writer, frame| {
                self.write_frame(writer, 0, part, frame, work.as_deref_mut())
            })?;
        }
        Ok(())
    }

    /// Streams a pre-aggregated partial batch (matching `partial_state_schema()`) directly into
    /// the radix spill files without building an intermediate `DriverAggState` in memory.
    pub(crate) fn spill_partial_batch(
        &self,
        batch: RowVector,
        hashes: &mut Vec<u64>,
        work: Option<&mut SpillWork>,
    ) -> exn::Result<(), ExecError> {
        self.write_radix_partial(batch, hashes, work)
    }

    pub(crate) fn write_radix_partial(
        &self,
        batch: RowVector,
        hashes: &mut Vec<u64>,
        work: Option<&mut SpillWork>,
    ) -> exn::Result<(), ExecError> {
        if batch.num_rows > 0 {
            self.write_partitioned_batch(&batch, self.exec.group_exprs.len(), 0, hashes, work)?;
            self.spilled.store(true, Ordering::Release);
        }
        Ok(())
    }

    pub fn handles_finalization(&self, states: &[(DriverAggState, MemoryReservation)]) -> bool {
        self.has_spilled()
            || (self.exec.memory_pool.is_some()
                && !self.exec.group_exprs.is_empty()
                && states
                    .iter()
                    .filter(|(s, _)| s.has_groups())
                    .nth(1)
                    .is_some())
            || states
                .iter()
                .any(|(state, _)| matches!(state, DriverAggState::Radix(_)))
    }

    pub fn finalize(
        &self,
        states: Vec<(DriverAggState, MemoryReservation)>,
        completed: Option<crate::operators::hash_agg::FinalGroupSink<'_>>,
        pool: Option<Arc<MemoryPool>>,
        cancelled: Option<&AtomicBool>,
        parent_cancelled: Option<&AtomicBool>,
    ) -> exn::Result<BatchStream, ExecError> {
        if self.has_spilled() {
            return self.finalize_spilled(
                states,
                completed,
                pool,
                cancelled,
                parent_cancelled,
                None,
            );
        }
        let t0 = Instant::now();
        let (states, charges): (Vec<_>, Vec<_>) = states.into_iter().unzip();
        let buffer = Mutex::new(SpillableBatchBuffer::new(
            pool.clone(),
            Some(self.spill_runtime.clone()),
            self.exec.metrics.clone(),
            "HashAggOutput",
        ));
        let spilling = AtomicBool::new(false);
        let pending = PendingOutput::default();
        let emit = |batch: RowVector| {
            check_cancelled(cancelled, parent_cancelled)?;
            pending.record(&batch);
            let batch = match completed {
                Some(sink) => sink(batch)?,
                None => Some(batch),
            };
            if let Some(batch) = batch {
                let precharged = if !spilling.load(Ordering::Relaxed) && batch.active_rows() > 0 {
                    crate::spill_buffer::try_precharge_batch(
                        batch,
                        pool.clone(),
                        "HashAggOutput",
                        true,
                        None,
                    )?
                } else {
                    crate::spill_buffer::PrechargedBatch::uncharged(batch)
                };
                let mut guard = buffer.lock();
                guard.push_precharged(precharged)?;
                if guard.is_spilling() {
                    spilling.store(true, Ordering::Relaxed);
                }
            }
            Ok(None)
        };
        self.exec.finish_reserved_groups(
            (states, charges),
            self.drivers,
            self.batch_size,
            Some(&emit),
            pool.as_ref(),
            Some(self),
        )?;
        let output = buffer.into_inner().finish()?;
        self.exec
            .metrics
            .add_wall_ns(t0.elapsed().as_nanos() as u64);
        check_cancelled(cancelled, parent_cancelled)?;
        let result = if self.has_spilled() {
            let external = self.finalize_spilled(
                Vec::new(),
                completed,
                pool,
                cancelled,
                parent_cancelled,
                None,
            )?;
            BatchStream::concat([output, external])
        } else {
            output
        };
        pending.publish(&self.exec.metrics);
        Ok(result)
    }

    fn open_spill_writer<'a>(
        &self,
        slot: &'a mut Option<Box<dyn SpillFileWriter>>,
        depth: u64,
        part: usize,
    ) -> exn::Result<&'a mut dyn SpillFileWriter, ExecError> {
        if slot.is_none() {
            let w = self
                .spill_runtime
                .create_spill_file(&format!("hash_agg_d{depth}_p{part}"))
                .map_err(ExecError::from_io)?;
            self.exec.metrics.add_spill_files(1);
            *slot = Some(w);
        }
        Ok(slot.as_mut().expect("spill writer initialized").as_mut())
    }

    fn write_partitioned_batch(
        &self,
        batch: &RowVector,
        num_keys: usize,
        seed: u64,
        hash_buf: &mut Vec<u64>,
        mut work: Option<&mut SpillWork>,
    ) -> exn::Result<(), ExecError> {
        self.exec
            .check_payloads(&batch.columns, batch, "spill partial")?;
        let buckets = partition_batch_by_leading_keys(
            batch,
            &self.exec.key_types[..num_keys],
            seed,
            hash_buf,
            self.writers.len(),
        );
        let start = self.next_start.fetch_add(1, Ordering::Relaxed) % buckets.len().max(1);
        let mut buckets: Vec<_> = buckets.into_iter().enumerate().collect();
        buckets.rotate_left(start);
        // A forced spill must return memory, so it writes its slices at once.
        let direct = work.as_deref().is_some_and(SpillWork::is_forced);
        for (part, rows) in buckets {
            if rows.is_empty() {
                continue;
            }
            let sub_batch = slice_partition_rows(batch, &rows);
            self.writers[part]
                .lock()
                .push(sub_batch, direct, &mut |slot, frame| {
                    self.write_frame(slot, seed, part, frame, work.as_deref_mut())
                })?;
        }
        Ok(())
    }

    fn write_frame(
        &self,
        slot: &mut Option<Box<dyn SpillFileWriter>>,
        depth: u64,
        part: usize,
        frame: &RowVector,
        mut work: Option<&mut SpillWork>,
    ) -> exn::Result<(), ExecError> {
        if frame.num_rows > 1
            && self.exec.memory_limit().is_some_and(|limit| {
                goose_vector::GooseFrame::encode_workspace_bound(frame) > limit
            })
        {
            // Split oversized frames for replay. Account for each successful write
            // and observe cancellation before attempting the next one.
            let mid = frame.num_rows / 2;
            for (start, len) in [(0, mid), (mid, frame.num_rows - mid)] {
                self.write_frame(
                    slot,
                    depth,
                    part,
                    &frame.slice(start, len),
                    work.as_deref_mut(),
                )?;
            }
            return Ok(());
        }
        let before = work
            .as_ref()
            .and(slot.as_ref())
            .map_or(0, |w| w.retained_bytes());
        let writer = self.open_spill_writer(slot, depth, part)?;
        let written = writer
            .write_streaming_batch(frame)
            .map_err(ExecError::from_io)?;
        self.exec.metrics.add_spilled_bytes(written);
        if let Some(work) = work {
            work.record(written, before, writer.retained_bytes())?;
        }
        Ok(())
    }

    /// Flushes any remaining driver states, seals all radix spill files, and merges each
    /// partition under the shared query memory budget.
    pub(crate) fn finalize_spilled(
        &self,
        remaining_states: Vec<(DriverAggState, MemoryReservation)>,
        completed: Option<crate::operators::hash_agg::FinalGroupSink<'_>>,
        memory_pool: Option<Arc<MemoryPool>>,
        cancelled: Option<&AtomicBool>,
        parent_cancelled: Option<&AtomicBool>,
        packed: Option<&crate::primitives::pipeline::PackedReplay<'_>>,
    ) -> exn::Result<BatchStream, ExecError> {
        let t0 = Instant::now();
        for (state, mut reservation) in remaining_states {
            check_cancelled(cancelled, parent_cancelled)?;
            if state.has_groups() {
                self.spill_driver_state(state, &mut reservation, None)?;
            }
            drop(reservation);
        }

        let mut readers = Vec::new();
        for (part, slot) in self.writers.iter().enumerate() {
            let mut slot = slot.lock();
            slot.flush(&mut |writer, frame| self.write_frame(writer, 0, part, frame, None))?;
            if let Some(writer) = slot.writer.take() {
                readers.push(writer.finish().map_err(ExecError::from_io)?);
            }
        }
        let count = readers.len();
        let pending = PendingOutput::default();
        let result = finish_spill_partitions(
            readers,
            self.drivers,
            memory_pool.as_deref(),
            |reader| spill_working_bytes(reader.as_ref(), 3),
            |reader, parallel| {
                check_cancelled(cancelled, parent_cancelled)?;
                let mut out = SpillableBatchBuffer::new(
                    memory_pool.clone(),
                    Some(self.spill_runtime.clone()),
                    self.exec.metrics.clone(),
                    "HashAggSpillOutput",
                )
                .split_budget(count);
                if let Some(reader) = self.process_partition(
                    reader,
                    SpillReplayCtx {
                        depth: 0,
                        pending: &pending,
                        packed,
                        parallel,
                        memory_pool: memory_pool.clone(),
                        cancelled,
                        parent_cancelled,
                    },
                    &mut |batch| {
                        let batch = match completed {
                            Some(consume) => consume(batch)?,
                            None => Some(batch),
                        };
                        if let Some(batch) = batch {
                            // The partition table remains live while it emits batches.
                            out.push(batch)?;
                        }
                        Ok(())
                    },
                )? {
                    return Ok(PartitionResult::Retry(reader));
                }
                Ok(PartitionResult::Complete(out.finish()?))
            },
        )?;
        check_cancelled(cancelled, parent_cancelled)?;
        pending.publish(&self.exec.metrics);
        self.exec
            .metrics
            .add_wall_ns(t0.elapsed().as_nanos() as u64);
        Ok(result)
    }

    fn process_partition(
        &self,
        reader: Box<dyn SpillFileReader>,
        ctx: SpillReplayCtx<'_>,
        emit: &mut EmitPartition<'_>,
    ) -> exn::Result<Option<Box<dyn SpillFileReader>>, ExecError> {
        enum Partition<'a> {
            Ordinary(DriverAggState),
            Packed(crate::primitives::pipeline::PackedPartition<'a>),
        }

        let SpillReplayCtx {
            pending,
            depth,
            parallel,
            ref memory_pool,
            cancelled,
            parent_cancelled,
            packed,
        } = ctx;
        let check = || check_cancelled(cancelled, parent_cancelled);
        let attempt = || -> exn::Result<_, ExecError> {
            let mut reservation =
                MemoryReservation::new(memory_pool.clone(), "HashAggSpillPartition");
            check()?;
            let mut state = match packed {
                Some(plan) => Partition::Packed(plan.start(&mut reservation)?),
                None => Partition::Ordinary(self.exec.new_spill_partition_state()),
            };
            for index in 0..reader.num_batches() {
                check()?;
                let (batch, _input_charge) = read_partial(
                    reader.as_ref(),
                    &self.partial_schema,
                    index,
                    memory_pool.clone(),
                )?;
                check()?;
                if batch.num_rows == 0 {
                    continue;
                }
                match &mut state {
                    Partition::Packed(table) => table.ingest(&batch, &mut reservation, &check)?,
                    Partition::Ordinary(state) => {
                        if parallel {
                            reservation.try_grow(
                                batch.num_rows.saturating_mul(self.exec.est_entry_bytes),
                            )?;
                        }
                        self.exec
                            .ingest_partial_batch(state, &batch, Some(&mut reservation))?;
                        state.charge_to(&mut reservation)?;
                    }
                }
            }
            Ok((state, reservation))
        };
        let (state, mut reservation) = match attempt() {
            Ok(ready) => ready,
            Err(error) if error.code != ErrorCode::MemoryLimitExceeded => return Err(error),
            Err(_) if parallel => return Ok(Some(reader)),
            Err(_) if depth < MAX_SPILL_DEPTH => {
                // No output has been published. Discard the failed table and its
                // lease together, then repartition the original immutable partials.
                self.repartition_and_process(
                    reader,
                    SpillReplayCtx {
                        depth: depth + 1,
                        ..ctx
                    },
                    emit,
                )?;
                return Ok(None);
            }
            Err(error) => return Err(error),
        };

        drop(reader);
        let mut output = |batch: RowVector| {
            check()?;
            pending.record(&batch);
            emit(batch)
        };
        match state {
            Partition::Packed(table) => table.emit(self.batch_size, &check, &mut output)?,
            Partition::Ordinary(state) if state.has_groups() => {
                let emit_mode = if self.exec.mode == HashAggMode::Partial {
                    HashAggMode::Partial
                } else {
                    HashAggMode::Final
                };
                state.for_each_batch(
                    &self.exec,
                    &self.exec.output_schema,
                    &emit_mode,
                    self.batch_size,
                    &mut reservation,
                    |batch, _| output(batch),
                )?;
            }
            Partition::Ordinary(_) => {}
        }
        drop(reservation);
        Ok(None)
    }

    fn repartition_and_process(
        &self,
        reader: Box<dyn SpillFileReader>,
        ctx: SpillReplayCtx<'_>,
        emit: &mut EmitPartition<'_>,
    ) -> exn::Result<(), ExecError> {
        let SpillReplayCtx {
            pending,
            depth: next_depth,
            packed,
            memory_pool,
            cancelled,
            parent_cancelled,
            ..
        } = ctx;
        let num_keys = self.exec.group_exprs.len();
        let seed = next_depth as u64;
        let mut parts = spill_partitions(
            spill_working_bytes(reader.as_ref(), 2).unwrap_or(0),
            memory_pool.as_deref(),
        );
        let host = memory_pool
            .as_deref()
            .and_then(|p| p.host())
            .unwrap_or(&self.exec.host);
        if let Some(cap) = container_spill_partition_cap(host) {
            parts = parts.min(cap);
        }
        let mut sub_writers: Vec<_> = (0..parts)
            .map(|_| StagedSpillPartition::new(memory_pool.clone(), parts, "HashAggSpillStaging"))
            .collect();
        let mut hash_buf = Vec::new();
        let write = |part: usize| {
            move |slot: &mut Option<Box<dyn SpillFileWriter>>, frame: &RowVector| {
                self.write_frame(slot, u64::from(next_depth), part, frame, None)
            }
        };

        for batch_idx in 0..reader.num_batches() {
            check_cancelled(cancelled, parent_cancelled)?;
            let (batch, _input_charge) = read_partial(
                reader.as_ref(),
                &self.partial_schema,
                batch_idx,
                memory_pool.clone(),
            )?;
            check_cancelled(cancelled, parent_cancelled)?;
            if batch.num_rows == 0 {
                continue;
            }
            let buckets = partition_batch_by_leading_keys(
                &batch,
                &self.exec.key_types[..num_keys],
                seed,
                &mut hash_buf,
                parts,
            );
            for (part, rows) in buckets.into_iter().enumerate() {
                if !rows.is_empty() {
                    let sub_batch = slice_partition_rows(&batch, &rows);
                    sub_writers[part].push(sub_batch, false, &mut write(part))?;
                }
            }
        }
        drop(reader);

        if sub_writers.iter().filter(|w| w.rows() > 0).count() <= 1 {
            exn::bail!(ExecError::memory_limit_exceeded(
                "Aggregate spill partition made no progress"
            ));
        }
        let mut sub_readers = Vec::with_capacity(parts);
        for (part, mut slot) in sub_writers.into_iter().enumerate() {
            slot.flush(&mut write(part))?;
            sub_readers.push(
                slot.writer
                    .take()
                    .map(|writer| writer.finish().map_err(ExecError::from_io))
                    .transpose()?,
            );
        }

        let active_readers: Vec<Box<dyn SpillFileReader>> =
            sub_readers.into_iter().flatten().collect();
        if self.drivers > 1 && active_readers.len() > 1 {
            let sub_count = active_readers.len();
            let stream = finish_spill_partitions(
                active_readers,
                self.drivers,
                memory_pool.as_deref(),
                |reader| spill_working_bytes(reader.as_ref(), 3),
                |sub_reader, parallel| {
                    check_cancelled(cancelled, parent_cancelled)?;
                    let mut out = SpillableBatchBuffer::new(
                        memory_pool.clone(),
                        Some(self.spill_runtime.clone()),
                        self.exec.metrics.clone(),
                        "HashAggSpillOutput",
                    )
                    .split_budget(sub_count);
                    if let Some(sub_reader) = self.process_partition(
                        sub_reader,
                        SpillReplayCtx {
                            depth: next_depth,
                            pending,
                            packed,
                            parallel,
                            memory_pool: memory_pool.clone(),
                            cancelled,
                            parent_cancelled,
                        },
                        &mut |batch| out.push(batch),
                    )? {
                        return Ok(PartitionResult::Retry(sub_reader));
                    }
                    Ok(PartitionResult::Complete(out.finish()?))
                },
            )?;
            while let Some((batch, _charge)) = stream.next_charged_batch_checking(
                memory_pool.clone(),
                "HashAggSubPartitionEmit",
                &|| check_cancelled(cancelled, parent_cancelled),
            )? {
                emit(batch)?;
            }
        } else {
            for sub_reader in active_readers {
                check_cancelled(cancelled, parent_cancelled)?;
                self.process_partition(
                    sub_reader,
                    SpillReplayCtx {
                        depth: next_depth,
                        pending,
                        packed,
                        parallel: false,
                        memory_pool: memory_pool.clone(),
                        cancelled,
                        parent_cancelled,
                    },
                    emit,
                )?;
            }
        }
        Ok(())
    }
}

struct SpillReplayCtx<'a> {
    pending: &'a PendingOutput,
    packed: Option<&'a crate::primitives::pipeline::PackedReplay<'a>>,
    depth: u8,
    parallel: bool,
    memory_pool: Option<Arc<MemoryPool>>,
    cancelled: Option<&'a AtomicBool>,
    parent_cancelled: Option<&'a AtomicBool>,
}

/// Replayable raw input is necessary because independently finalized DISTINCT
/// states cannot be added when their value sets overlap.
pub struct DistinctAggregation<'a> {
    pub exec: &'a HashAggExec,
    pub resources: crate::operators::distinct::SetResources,
    pub batch_size: usize,
    pub cancelled: Option<&'a AtomicBool>,
    pub parent_cancelled: Option<&'a AtomicBool>,
}
impl DistinctAggregation<'_> {
    fn replay(
        &self,
        input: &BatchStream,
        visit: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        input.visit_batches_checking(
            self.resources.pool.as_ref(),
            &|| check_cancelled(self.cancelled, self.parent_cancelled),
            visit,
        )
    }

    pub fn evaluate(
        &self,
        input: BatchStream,
        drivers: usize,
    ) -> exn::Result<BatchStream, ExecError> {
        let mut out = SpillableBatchBuffer::new(
            self.resources.pool.clone(),
            self.resources.spill.clone(),
            self.resources.metrics.clone(),
            "DistinctAggregationOutput",
        );
        if drivers > 1
            && let Some(batches) = input.memory_batches().filter(|b| b.len() > 1)
        {
            match self.aggregate_parallel(&batches, drivers) {
                Ok(result) => {
                    drop(input);
                    out.extend(result)?;
                    return out.finish();
                }
                Err(e) if e.code == ErrorCode::MemoryLimitExceeded => {}
                Err(e) => return Err(e),
            }
        }
        self.evaluate_into(input, 0, &mut out)?;
        out.finish()
    }

    /// The charged raw projection remains replayable until all private states merge.
    /// A budget miss can therefore switch to external aggregation without rescanning
    /// a table, repeating a volatile expression or exposing partial results.
    fn aggregate_parallel(
        &self,
        batches: &[RowVector],
        drivers: usize,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        let count = drivers.min(batches.len());
        let work = crate::pool::MorselThreadPool::global().map(count, count, |i| {
            let mut state = self.exec.new_spill_partition_state();
            let mut charge = MemoryReservation::new(self.resources.pool.clone(), "HashAggDistinct");
            for batch in &batches[i * batches.len() / count..(i + 1) * batches.len() / count] {
                check_cancelled(self.cancelled, self.parent_cancelled)?;
                self.exec.ingest_batch_impl(
                    &mut state,
                    batch,
                    false,
                    false,
                    true,
                    Some(&mut charge),
                )?;
                state.charge_to(&mut charge)?;
            }
            Ok((state, charge))
        });
        let pairs = work
            .into_iter()
            .collect::<exn::Result<Vec<_>, ExecError>>()?;
        let (states, charges): (Vec<_>, Vec<_>) = pairs.into_iter().unzip();
        let mut merge = MemoryReservation::new(self.resources.pool.clone(), "HashAggDistinctMerge");
        // Merging driver-local keys and accumulators can temporarily duplicate them.
        merge.try_resize(
            charges
                .iter()
                .fold(0usize, |n, charge| n.saturating_add(charge.bytes())),
        )?;
        check_cancelled(self.cancelled, self.parent_cancelled)?;
        self.exec.finalize_batches(states, count, self.batch_size)
    }

    fn evaluate_into(
        &self,
        input: BatchStream,
        depth: u32,
        out: &mut SpillableBatchBuffer,
    ) -> exn::Result<(), ExecError> {
        let headroom = self.resources.spill.is_some().then(|| {
            crate::spill_buffer::SpillHeadroomGuard::acquire(
                self.resources.pool.clone(),
                "DistinctAggSpillHeadroom",
            )
        });
        let mut state = self.exec.new_spill_partition_state();
        let mut charge = MemoryReservation::new(self.resources.pool.clone(), "HashAggDistinct");
        let attempt = self.replay(&input, |batch| {
            self.exec.ingest_batch_impl(
                &mut state,
                &batch,
                false,
                false,
                false,
                Some(&mut charge),
            )?;
            state.charge_to(&mut charge)
        });
        match attempt {
            Ok(()) => {
                match state {
                    DriverAggState::Global { accs, .. } => {
                        let columns = accs.emit_columns(0, 1, self.exec.mode.clone())?;
                        let row =
                            RowVector::new_with_rows(self.exec.output_schema.clone(), columns, 1)
                                .map_err(ExecError::from_vector)?;
                        out.push(row)?;
                    }
                    DriverAggState::Radix(_) => {
                        out.extend(
                            self.exec
                                .finalize_batches(vec![state], 1, self.batch_size)?,
                        )?;
                    }
                    _ => out.extend(state.emit_final_batches(
                        &self.exec.output_schema,
                        &self.exec.mode,
                        self.batch_size,
                    )?)?,
                }
                return Ok(());
            }
            Err(e) if e.code == ErrorCode::MemoryLimitExceeded => (),
            Err(e) => return Err(e),
        }
        let pool_ref = self.resources.pool.as_deref();
        let volume = state
            .approx_memory_bytes()
            .max(pool_ref.map_or(0, MemoryPool::limit_bytes));
        let min_fan = if pool_ref.is_some_and(|p| p.is_bounded() && p.limit_bytes() >= 64 << 20) {
            16
        } else {
            4
        };
        let fan = spill_partitions(volume, pool_ref).max(min_fan);
        drop(state);
        drop(charge);
        if let Some(guard) = headroom {
            guard.release();
        }
        if self.exec.group_exprs.is_empty() {
            return out.push(self.finish_group(&input, &[])?);
        }
        let mut children = (0..fan)
            .map(|_| self.resources.collector(fan).spill_output(true))
            .collect::<Vec<_>>();
        let mut first = None;
        let mut single_group = true;
        while let Some((batch, existing_charge)) = input.next_batch_preserving_charge(&|| {
            check_cancelled(self.cancelled, self.parent_cancelled)
        })? {
            check_cancelled(self.cancelled, self.parent_cancelled)?;
            let batch = batch.compact();
            if batch.num_rows == 0 {
                drop(batch);
                drop(existing_charge);
                continue;
            }
            let keys = self.exec.eval_group_exprs(&batch)?;
            let mut hash = vec![0; batch.num_rows];
            packed::hash_columns(&keys, &mut hash);
            let mut rows = vec![Vec::new(); fan];
            for (r, h) in hash.into_iter().enumerate() {
                if single_group {
                    let key: Vec<_> = keys.iter().map(|v| v.get_scalar(r)).collect();
                    if let Some(ref previous) = first {
                        single_group = previous == &key;
                    } else {
                        first = Some(key);
                    }
                }
                let p = spill_partition(h, depth.into(), fan);
                rows[p].push(r as u32);
            }
            for (part, indices) in children.iter_mut().zip(rows) {
                if !indices.is_empty() {
                    part.push(slice_partition_rows(&batch, &indices))?;
                }
            }
            drop(batch);
            drop(existing_charge);
        }
        drop(input);
        if !single_group && depth >= u32::from(MAX_SPILL_DEPTH) {
            exn::bail!(ExecError::memory_limit_exceeded(
                "Distinct aggregate spill could not separate group keys"
            ));
        }
        for part in children {
            let part = part.finish()?;
            if part.num_rows() == 0 {
                continue;
            }
            if single_group {
                out.push(self.finish_group(&part, first.as_deref().unwrap_or_default())?)?;
            } else {
                self.evaluate_into(part, depth + 1, out)?;
            }
        }
        Ok(())
    }

    pub fn finish_group(
        &self,
        raw: &BatchStream,
        key: &[goose_ir::ScalarValue],
    ) -> exn::Result<RowVector, ExecError> {
        let mut columns = key
            .iter()
            .map(|v| Vector::new_constant(v.clone(), 1))
            .collect::<Vec<_>>();
        for original in self.exec.agg_specs.iter() {
            if original.func.is_holistic() && !original.distinct {
                let sample = match original.func {
                    goose_ir::AggFunc::Mode | goose_ir::AggFunc::PercentileDisc => {
                        self.spilled_ordered_set(raw, original)?
                    }
                    _ => self.spilled_quantile(raw, original)?,
                };
                columns.push(Vector::new_constant(sample, 1));
                continue;
            }
            let specs = Arc::new(vec![original.clone()]);
            let mut accs = crate::operators::hash_agg::ColumnarAccs::new(specs);
            accs.push_group();
            let mut charge = MemoryReservation::new(self.resources.pool.clone(), "HashAggReplay");
            let distinct = if original.distinct {
                // Deduplicate the argument tuple (value, extra argument, ORDER BY keys),
                // then replay it through the ordinary accumulator.
                if original.arg_expr.is_none() {
                    exn::bail!(ExecError::internal("Missing distinct argument"));
                }
                let include_extra =
                    original.extra_arg.is_some() && !original.capabilities().config_extra_arg;
                let exprs = original
                    .arg_expr
                    .iter()
                    .chain(
                        include_extra
                            .then_some(original.extra_arg.as_ref())
                            .flatten(),
                    )
                    .chain(original.ordering().iter().map(|s| &s.expr))
                    .collect::<Vec<_>>();
                let tuple_schema = |types: Vec<DataType>| {
                    Arc::new(Schema::new(
                        types
                            .into_iter()
                            .enumerate()
                            .map(|(i, dt)| goose_ir::Field::new(format!("__distinct{i}"), dt, true))
                            .collect(),
                    ))
                };
                let prepared_exprs: Vec<_> = exprs
                    .iter()
                    .map(|_| {
                        crate::operators::exchange::PreparedValue::new(self.resources.pool.as_ref())
                    })
                    .collect();
                let mut schema = None;
                let mut values = self.resources.collector(1);
                self.replay(raw, |b| {
                    let b = select_input(b, original)?;
                    if b.num_rows == 0 {
                        return Ok(());
                    }
                    let columns = exprs
                        .iter()
                        .zip(&prepared_exprs)
                        .map(|(expr, prepared)| {
                            let column = prepared.eval(expr, &b, b.selection.as_ref())?;
                            Ok(match &column {
                                Vector::Flat(_) => column,
                                other => Vector::Flat(other.to_flat()),
                            })
                        })
                        .collect::<exn::Result<Vec<_>, ExecError>>()?;
                    let schema = schema.get_or_insert_with(|| {
                        tuple_schema(columns.iter().map(|c| c.data_type()).collect())
                    });
                    values.push(
                        RowVector::new_with_rows(schema.clone(), columns, b.num_rows)
                            .map_err(ExecError::from_vector)?,
                    )
                })?;
                let schema = schema.unwrap_or_else(|| {
                    tuple_schema(
                        std::iter::once(original.input_type.clone())
                            .chain(include_extra.then(|| original.extra_type.clone()))
                            .chain(original.ordering().iter().map(|s| s.expr.get_type()))
                            .collect(),
                    )
                });
                let fields = &schema.fields;
                let mut spec = original.after_dedup();
                spec.filter_expr = None;
                spec.arg_expr = Some(goose_ir::col_ref(&fields[0]));
                let keys = if include_extra {
                    spec.extra_arg = Some(goose_ir::col_ref(&fields[1]));
                    2
                } else {
                    1
                };
                if !spec.ordering().is_empty() {
                    spec.order_by = spec
                        .order_by
                        .iter()
                        .zip(&fields[keys..])
                        .map(|(sort, field)| {
                            goose_ir::SortExpr::new(
                                goose_ir::col_ref(field),
                                sort.asc,
                                sort.nulls_first,
                            )
                        })
                        .collect();
                }
                let dedup = SetOperation {
                    cancelled: self.cancelled,
                    parent_cancelled: self.parent_cancelled,
                    resources: self.resources.clone(),
                    schema,
                    op: SetOp::Except,
                    all: false,
                    batch_size: self.batch_size,
                };
                let empty = self.resources.collector(1).finish()?;
                // Replay reserves no ranking scratch, so ARG_MIN / ARG_MAX
                // below compare borrowed keys row by row.
                accs = crate::operators::hash_agg::ColumnarAccs::new(Arc::new(vec![spec]));
                accs.push_group();
                Some(dedup.evaluate(values.finish()?, empty, 0)?)
            } else {
                None
            };
            self.replay(distinct.as_ref().unwrap_or(raw), |b| {
                let b = b.compact();
                let args = crate::operators::hash_agg::filtered::arguments(&accs.specs, &b)?;
                crate::operators::hash_agg::filtered::update_with(
                    &mut accs,
                    b.num_rows,
                    None,
                    &[],
                    &args,
                    false,
                );
                charge.try_resize(accs.approx_memory_bytes())
            })?;
            drop(distinct);
            columns.extend(accs.cols[0].emit_slice(0, 1, &accs.specs[0], HashAggMode::Single)?);
        }
        RowVector::new(self.exec.output_schema.clone(), columns).map_err(ExecError::from_vector)
    }

    fn spilled_ordered_set(
        &self,
        raw: &BatchStream,
        spec: &crate::operators::hash_agg::AggSpec,
    ) -> exn::Result<ScalarValue, ExecError> {
        let null = ScalarValue::Null(spec.output_type.clone());
        let q = spec.quantile();
        if spec.func == goose_ir::AggFunc::PercentileDisc && q.is_none() {
            return Ok(null);
        }
        let arg = spec
            .arg_expr
            .as_ref()
            .ok_or_else(|| ExecError::invalid_sql("Missing ordered-set argument"))?;
        let [sort] = &*spec.order_by else {
            exn::bail!(ExecError::invalid_sql("Expected a single WITHIN GROUP key"));
        };
        let field = goose_ir::Field::new("value", spec.input_type.clone(), false);
        let order = Arc::new(vec![goose_ir::SortExpr::new(
            goose_ir::col_ref(&field),
            sort.asc,
            sort.nulls_first,
        )]);
        let schema = Arc::new(Schema::new(vec![field]));
        let mut sorter = LocalSortState::new(
            schema.clone(),
            order.clone(),
            self.batch_size,
            self.resources.pool.clone(),
            self.resources.spill.clone(),
            self.resources.metrics.clone(),
        );
        let prepared_arg =
            crate::operators::exchange::PreparedValue::new(self.resources.pool.as_ref());
        let mut count = 0;
        self.replay(raw, |batch| {
            let batch = select_input(batch, spec)?;
            let values = prepared_arg.eval(arg, &batch, batch.selection.as_ref())?;
            let indices = (0..values.len())
                .filter(|&i| !values.is_null(i))
                .map(|i| i as u32)
                .collect::<Vec<_>>();
            if indices.is_empty() {
                return Ok(());
            }
            count += indices.len();
            let values = if indices.len() == values.len() {
                values
            } else {
                values.take(&indices)
            };
            sorter.ingest(
                RowVector::new(schema.clone(), vec![values]).map_err(ExecError::from_vector)?,
            )
        })?;
        if count == 0 {
            return Ok(null);
        }
        let sorted = finish_sort_states_with_spill_output(
            vec![sorter],
            FinishSortParams {
                schema,
                skip: 0,
                sort_exprs: &order,
                batch_size: self.batch_size,
                drivers: 1,
                fetch: None,
                memory_pool: self.resources.pool.clone(),
                spill_runtime: self.resources.spill.clone(),
                cancelled: self.cancelled,
                parent_cancelled: self.parent_cancelled,
                metrics: &self.resources.metrics,
            },
            true,
        )?;
        let mut answer = null;
        let mut offset = 0;
        let mut current = None;
        let mut run = 0;
        let mut longest = 0;
        let rank = q.map(|q| crate::operators::hash_agg::ordered::discrete_index(count, q));
        self.replay(&sorted, |batch| {
            let values = batch.column(0);
            if let Some(rank) = rank {
                if (offset..offset + batch.num_rows).contains(&rank) {
                    answer = values.get_scalar(rank - offset);
                }
                offset += batch.num_rows;
            } else {
                for row in 0..batch.num_rows {
                    let value = values.get_scalar(row);
                    if current.as_ref() == Some(&value) {
                        run += 1;
                    } else {
                        current = Some(value.clone());
                        run = 1;
                    }
                    if run > longest {
                        longest = run;
                        answer = value;
                    }
                }
            }
            Ok(())
        })?;
        Ok(answer)
    }

    fn spilled_quantile(
        &self,
        raw: &BatchStream,
        spec: &crate::operators::hash_agg::AggSpec,
    ) -> exn::Result<ScalarValue, ExecError> {
        let Some(q) = spec.quantile() else {
            return Ok(ScalarValue::Null(spec.output_type.clone()));
        };
        // Fixed-width radix selection locates both adjacent ranks in replayable spill
        // input without growing state with the size of a skewed group.
        let mut charge = MemoryReservation::new(self.resources.pool.clone(), "QuantileRanks");
        charge.try_grow(2 * 256 * std::mem::size_of::<usize>())?;
        let mut counts = [[0_usize; 256]; 2];
        let mut prefixes = [0_u64; 2];
        let mut ranks = [0_usize; 2];
        let mut fraction = 0.0;
        let expr = spec
            .arg_expr
            .as_ref()
            .ok_or_else(|| ExecError::internal("Missing quantile argument"))?;
        let prepared_arg =
            crate::operators::exchange::PreparedValue::new(self.resources.pool.as_ref());
        for shift in (0..=56).rev().step_by(8) {
            counts.iter_mut().for_each(|b| b.fill(0));
            self.replay(raw, |batch| {
                let batch = select_input(batch, spec)?;
                if batch.num_rows == 0 {
                    return Ok(());
                }
                let values = prepared_arg.eval(expr, &batch, batch.selection.as_ref())?;
                for row in 0..values.len() {
                    let Some(key) = crate::operators::hash_agg::extended::quantile_sample(
                        &values.get_scalar(row),
                    ) else {
                        continue;
                    };
                    let head = (key >> shift) & !0xff;
                    let byte = ((key >> shift) & 0xff) as usize;
                    for (idx, prefix) in prefixes.iter().enumerate() {
                        if head == (*prefix >> shift) {
                            counts[idx][byte] += 1;
                        }
                    }
                }
                Ok(())
            })?;
            if shift == 56 {
                let total = counts[0].iter().sum();
                if total == 0 {
                    return Ok(ScalarValue::Null(spec.output_type.clone()));
                }
                let (lo, hi, t) = crate::operators::hash_agg::extended::quantile_index(total, q);
                ranks = [lo, hi];
                fraction = t;
            }
            for ((prefix, rank), count) in prefixes.iter_mut().zip(&mut ranks).zip(counts.iter()) {
                for (byte, &n) in count.iter().enumerate() {
                    if *rank < n {
                        *prefix |= (byte as u64) << shift;
                        break;
                    }
                    *rank -= n;
                }
            }
        }
        Ok(crate::operators::hash_agg::extended::quantile_result(
            &spec.output_type,
            prefixes[0],
            prefixes[1],
            fraction,
        ))
    }
}

fn select_input(
    batch: RowVector,
    spec: &crate::operators::hash_agg::AggSpec,
) -> exn::Result<RowVector, ExecError> {
    if let Some(pred) = &spec.filter_expr {
        let selected = crate::operators::hash_agg::filtered::strict_selection(pred, &batch)?;
        Ok(batch.with_selection(selected).compact())
    } else {
        Ok(batch.compact())
    }
}
