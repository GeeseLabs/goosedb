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

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_ir::Schema;
use goose_vector::Bitmap;
use goose_vector::RowVector;
use parking_lot::Mutex;

use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::SharedSlabs;
use crate::operators::hash_agg::exec::HashAggExec;
use crate::operators::hash_agg::shared;
use crate::operators::hash_agg::slot::AggSpec;
use crate::operators::hash_agg::slot::ColumnarAccs;
use crate::operators::hash_agg::slot::HashAggMode;
use crate::operators::hash_agg::table::AggHashTable;
use crate::operators::hash_agg::table::GroupKeyStore;
use crate::operators::hash_agg::table::I64KeyStore;
use crate::operators::hash_agg::table::RowKeyStore;
use crate::operators::hash_agg::table::Utf8KeyStore;
use crate::pool::MorselThreadPool;

/// Target per-driver L2 working-set budget (~192 KiB for hash slots, keys, and accumulators,
/// leaving headroom inside a 256 KiB+ L2 cache for input batches and scratch buffers).
pub(crate) const TARGET_LOCAL_L2_BYTES: usize = 192 * 1024;

/// Scatters batch row indices into per-partition buffers using the high bits of each row's hash,
/// pinning null keys to partition 0 when single-column null routing is enabled.
pub(crate) fn scatter_partition_rows(
    part_rows: &mut [Vec<usize>],
    hash_buf: &[u64],
    active_indices: &[usize],
    num_rows: usize,
    nulls: Option<&Bitmap>,
    const_null: bool,
    num_partitions: usize,
) {
    let p_mask = num_partitions - 1;
    for pr in part_rows.iter_mut() {
        pr.clear();
    }
    if const_null {
        if active_indices.is_empty() {
            part_rows[0].extend(0..num_rows);
        } else {
            part_rows[0].extend_from_slice(active_indices);
        }
        return;
    }
    if let Some(bm) = nulls {
        if active_indices.is_empty() {
            for (r, &h) in hash_buf.iter().enumerate() {
                let p = if bm.is_set(r) {
                    ((h >> 48) as usize) & p_mask
                } else {
                    0
                };
                part_rows[p].push(r);
            }
        } else {
            for &r in active_indices {
                let p = if bm.is_set(r) {
                    ((hash_buf[r] >> 48) as usize) & p_mask
                } else {
                    0
                };
                part_rows[p].push(r);
            }
        }
    } else if active_indices.is_empty() {
        for (r, &h) in hash_buf.iter().enumerate() {
            part_rows[((h >> 48) as usize) & p_mask].push(r);
        }
    } else {
        for &r in active_indices {
            part_rows[((hash_buf[r] >> 48) as usize) & p_mask].push(r);
        }
    }
}

pub enum AdaptiveState<K: GroupKeyStore> {
    Local {
        table: AggHashTable<K>,
        hash_buf: Vec<u64>,
        gids_buf: Vec<u32>,
        rows_seen: usize,
    },
    Partitioned {
        partitions: Vec<AggHashTable<K>>,
        hash_buf: Vec<u64>,
        part_rows: Vec<Vec<usize>>,
        part_gids: Vec<Vec<u32>>,
        rows_seen: usize,
        radix_decided: bool,
    },
}

impl<K: GroupKeyStore> AdaptiveState<K> {
    /// Rejects a batch of `rows` before any table could exhaust its group IDs.
    pub(crate) fn check_group_capacity(
        &self,
        rows: usize,
    ) -> exn::Result<(), crate::error::ExecError> {
        match self {
            Self::Local { table, .. } => table.check_group_capacity(rows),
            Self::Partitioned { partitions, .. } => partitions
                .iter()
                .try_for_each(|table| table.check_group_capacity(rows)),
        }
    }

    pub fn approx_memory_bytes(&self) -> usize {
        self.approx_memory_bytes_dedup(&mut SharedSlabs::default())
    }

    pub fn approx_memory_bytes_dedup(&self, slabs: &mut SharedSlabs) -> usize {
        match self {
            Self::Local {
                table,
                hash_buf,
                gids_buf,
                ..
            } => table
                .approx_memory_bytes_dedup(slabs)
                .saturating_add(hash_buf.capacity().saturating_mul(8))
                .saturating_add(gids_buf.capacity().saturating_mul(4)),
            Self::Partitioned {
                partitions,
                hash_buf,
                part_rows,
                part_gids,
                ..
            } => {
                fn nested_bytes<T>(buffers: &Vec<Vec<T>>) -> usize {
                    buffers
                        .iter()
                        .fold(buffers.capacity() * size_of::<Vec<T>>(), |n, v| {
                            n.saturating_add(v.capacity().saturating_mul(size_of::<T>()))
                        })
                }
                let scratch = hash_buf
                    .capacity()
                    .saturating_mul(size_of::<u64>())
                    .saturating_add(
                        partitions
                            .capacity()
                            .saturating_mul(size_of::<AggHashTable<K>>()),
                    )
                    .saturating_add(nested_bytes(part_rows))
                    .saturating_add(nested_bytes(part_gids));
                partitions.iter().fold(scratch, |n, p| {
                    n.saturating_add(p.approx_memory_bytes_dedup(slabs))
                })
            }
        }
    }

    fn release_probe_scratch(&mut self) {
        match self {
            Self::Local {
                hash_buf, gids_buf, ..
            } => {
                *hash_buf = Vec::new();
                *gids_buf = Vec::new();
            }
            Self::Partitioned {
                hash_buf,
                part_rows,
                part_gids,
                ..
            } => {
                *hash_buf = Vec::new();
                *part_rows = Vec::new();
                *part_gids = Vec::new();
            }
        }
    }

    pub(crate) fn new_local(cfg: &K::Config, specs: Arc<Vec<AggSpec>>) -> Self {
        Self::Local {
            table: AggHashTable::with_config(cfg, specs, 64),
            hash_buf: Vec::new(),
            gids_buf: Vec::new(),
            rows_seen: 0,
        }
    }

    pub(crate) fn has_groups(&self) -> bool {
        match self {
            Self::Local { table, .. } => table.num_groups > 0,
            Self::Partitioned { partitions, .. } => partitions.iter().any(|p| p.num_groups > 0),
        }
    }

    fn for_each_batch(
        self,
        schema: &Arc<Schema>,
        mode: &HashAggMode,
        batch_size: usize,
        reservation: &mut MemoryReservation,
        mut on_batch: impl FnMut(RowVector, &mut MemoryReservation) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        match self {
            Self::Local {
                table,
                hash_buf,
                gids_buf,
                ..
            } => {
                drop((hash_buf, gids_buf));
                shrink_to_tables(reservation, std::slice::from_ref(&table));
                table.emit_batches_with(schema, mode, batch_size, |batch| {
                    on_batch(batch, reservation)
                })
            }
            Self::Partitioned {
                partitions,
                hash_buf,
                part_rows,
                part_gids,
                ..
            } => {
                drop((hash_buf, part_rows, part_gids));
                let mut partitions = partitions.into_iter();
                shrink_to_tables(reservation, partitions.as_slice());
                while let Some(table) = partitions.next() {
                    table.emit_batches_with(schema, mode, batch_size, |batch| {
                        on_batch(batch, reservation)
                    })?;
                    shrink_to_tables(reservation, partitions.as_slice());
                }
                Ok(())
            }
        }
    }

    fn emit_final_batches(
        self,
        output_schema: &Arc<Schema>,
        mode: &HashAggMode,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        match self {
            Self::Local { table, .. } => table.emit_batches(output_schema, mode, batch_size),
            Self::Partitioned { partitions, .. } => {
                let mut out = Vec::new();
                for table in partitions {
                    out.extend(table.emit_batches(output_schema, mode, batch_size)?);
                }
                Ok(out)
            }
        }
    }

    fn is_partitioned(&self) -> bool {
        matches!(self, Self::Partitioned { .. })
    }

    fn partition_count(&self) -> usize {
        match self {
            Self::Local { .. } => 1,
            Self::Partitioned { partitions, .. } => partitions.len(),
        }
    }

    fn local_groups(&self) -> usize {
        match self {
            Self::Local { table, .. } => table.num_groups,
            Self::Partitioned { .. } => unreachable!(),
        }
    }

    pub fn promote_if_needed(&mut self, num_partitions: usize, threshold: usize) {
        if num_partitions <= 1 {
            return;
        }
        if matches!(self, Self::Local { table, .. } if table.num_groups > threshold || table.approx_memory_bytes() > TARGET_LOCAL_L2_BYTES)
        {
            self.force_promote(num_partitions);
        }
    }

    pub fn force_promote(&mut self, num_partitions: usize) {
        if self.is_partitioned() {
            return;
        }
        let dummy = Self::Partitioned {
            partitions: Vec::new(),
            hash_buf: Vec::new(),
            part_rows: Vec::new(),
            part_gids: Vec::new(),
            rows_seen: 0,
            radix_decided: false,
        };
        if let Self::Local {
            table,
            hash_buf,
            rows_seen,
            ..
        } = std::mem::replace(self, dummy)
        {
            *self = Self::Partitioned {
                partitions: table.split_into_partitions(num_partitions),
                hash_buf,
                part_rows: vec![Vec::new(); num_partitions],
                part_gids: vec![Vec::new(); num_partitions],
                rows_seen,
                radix_decided: false,
            };
        }
    }

    /// Expands an already-`Partitioned` state to a larger power-of-two `target_partitions`
    /// by splitting each existing partition independently into `target_partitions / old_parts`
    /// sub-partitions, dropping each old partition immediately to bound peak memory.
    pub fn repartition_to(&mut self, target_partitions: usize) {
        let Self::Partitioned {
            partitions,
            part_rows,
            part_gids,
            ..
        } = self
        else {
            self.force_promote(target_partitions);
            return;
        };
        let old_parts = partitions.len();
        if old_parts >= target_partitions {
            return;
        }
        debug_assert!(old_parts.is_power_of_two() && target_partitions.is_power_of_two());
        let old = std::mem::take(partitions);
        let mut new_parts: Vec<Option<AggHashTable<K>>> =
            (0..target_partitions).map(|_| None).collect();
        for (p, tbl) in old.into_iter().enumerate() {
            for (sub, sub_tbl) in tbl
                .split_into_sub_partitions(old_parts, target_partitions)
                .into_iter()
                .enumerate()
            {
                new_parts[p + sub * old_parts] = Some(sub_tbl);
            }
        }
        *partitions = new_parts.into_iter().map(Option::unwrap).collect();
        part_rows.resize_with(target_partitions, Vec::new);
        part_gids.resize_with(target_partitions, Vec::new);
    }

    fn ensure_partitioned(&mut self, target_partitions: usize) {
        match self {
            Self::Local { .. } => self.force_promote(target_partitions),
            Self::Partitioned { partitions, .. } if partitions.len() < target_partitions => {
                self.repartition_to(target_partitions);
            }
            Self::Partitioned { .. } => {}
        }
    }

    pub fn mark_radix_decided(&mut self) {
        if let Self::Partitioned { radix_decided, .. } = self {
            *radix_decided = true;
        }
    }

    pub(crate) fn finalize_all(
        (states, mut charges): (Vec<Self>, Vec<MemoryReservation>),
        exec: &HashAggExec,
        spill: Option<&crate::operators::hash_agg::spill::AggSpillCoordinator>,
        num_drivers: usize,
        batch_size: usize,
        sink: Option<crate::operators::hash_agg::FinalGroupSink<'_>>,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        let pool = exec.memory_pool.as_ref();
        if states.is_empty() {
            return Ok(vec![]);
        }
        if !states.iter().any(Self::is_partitioned) {
            let mut states: Vec<_> = states
                .into_iter()
                .map(|s| {
                    (
                        s,
                        MemoryReservation::new(pool.cloned(), "HashAggMergeSlots"),
                    )
                })
                .collect();
            let merge = |mut a: (Self, MemoryReservation),
                         mut b: (Self, MemoryReservation)|
             -> exn::Result<_, ExecError> {
                if b.0.local_groups() > a.0.local_groups() {
                    std::mem::swap(&mut a, &mut b);
                }
                let (Self::Local { table, .. }, Self::Local { table: rhs, .. }) = (&mut a.0, b.0)
                else {
                    unreachable!()
                };
                merge_or_spill(table, rhs, &mut a.1, spill)?;
                Ok(a)
            };
            let base = take_largest(&mut states, |(state, _)| state.local_groups()).unwrap();
            let (Self::Local { table, .. }, _charge) = states
                .into_iter()
                .filter(|(s, _)| s.local_groups() > 0)
                .try_fold(base, merge)?
            else {
                unreachable!()
            };
            // A spilled donor can overlap any survivor of the parallel reduction.
            // Send the last survivor through the same partition replay before emitting.
            if let Some(spill) = spill.filter(|s| s.has_spilled()) {
                spill.spill_table(table)?;
                return Ok(Vec::new());
            }
            return table.emit_final_batches(&exec.output_schema, &exec.mode, batch_size, sink);
        }

        let target_parts = states
            .iter()
            .map(Self::partition_count)
            .max()
            .unwrap_or(1)
            .max(exec.initial_partition_count());
        let locked: Vec<_> = states.into_iter().map(|s| Mutex::new(Some(s))).collect();
        let promoted = MorselThreadPool::global().map(locked.len(), num_drivers, |i| {
            let mut st = locked[i].lock().take().unwrap();
            st.ensure_partitioned(target_parts);
            st
        });
        let mut per_part: Vec<Vec<AggHashTable<K>>> =
            (0..target_parts).map(|_| Vec::new()).collect();
        for st in promoted {
            let Self::Partitioned { partitions, .. } = st else {
                unreachable!()
            };
            for (p, tbl) in partitions.into_iter().enumerate() {
                if tbl.num_groups > 0 {
                    per_part[p].push(tbl);
                }
            }
        }
        let tasks: Vec<_> = per_part.into_iter().filter(|v| !v.is_empty()).collect();
        let tasks = tasks
            .into_iter()
            .map(|tables| {
                let charge = partition_charge(&mut charges, &tables, 0)?;
                Ok((tables, charge))
            })
            .collect::<exn::Result<Vec<_>, ExecError>>()?;
        run_partition_merge_tasks(tasks, num_drivers, |(mut tbls, _input_charge)| {
            let mut base = take_largest(&mut tbls, |table| table.num_groups).unwrap();
            let mut charge = MemoryReservation::new(pool.cloned(), "HashAggMergeSlots");
            let mut iter = tbls.into_iter();
            let mut spilled = false;
            if let Some(first) = iter.next() {
                let before = base.num_groups;
                let first_groups = first.num_groups;
                spilled = merge_or_spill(&mut base, first, &mut charge, spill)?;
                let added = base.num_groups - before;
                let remaining: usize = iter.as_slice().iter().map(|t| t.num_groups).sum();
                if pool.is_none() {
                    let estimate = estimate_remaining_groups(added, first_groups, remaining);
                    if estimate > 0 {
                        base.reserve_for_additional(estimate);
                    }
                }
                for other in iter {
                    spilled |= merge_or_spill(&mut base, other, &mut charge, spill)?;
                }
            }
            if spilled {
                spill.expect("spilled donor").spill_table(base)?;
                return Ok(Vec::new());
            }
            base.emit_final_batches(&exec.output_schema, &exec.mode, batch_size, sink)
        })
    }
}

pub(crate) fn estimate_remaining_groups(
    added: usize,
    first_rows: usize,
    remaining_rows: usize,
) -> usize {
    if first_rows == 0 || added == 0 || remaining_rows == 0 {
        return 0;
    }
    let est =
        ((remaining_rows as u128).saturating_mul(added as u128) / (first_rows as u128)) as usize;
    est.saturating_add(est / 10).min(remaining_rows)
}

/// Keep the same base and donor order across local, partitioned and radix merges.
pub(crate) fn take_largest<T>(inputs: &mut Vec<T>, group_count: impl Fn(&T) -> usize) -> Option<T> {
    let (index, _) = inputs
        .iter()
        .enumerate()
        .max_by_key(|(_, input)| group_count(input))?;
    Some(inputs.swap_remove(index))
}

// Slot admission runs before merging any group. On denial, the donor still
// contains the entire partial state, including string views into sealed slabs.
fn merge_or_spill<K: GroupKeyStore>(
    base: &mut AggHashTable<K>,
    mut donor: AggHashTable<K>,
    charge: &mut MemoryReservation,
    spill: Option<&crate::operators::hash_agg::spill::AggSpillCoordinator>,
) -> exn::Result<bool, ExecError> {
    match base.merge_from(&mut donor, charge) {
        Ok(()) => Ok(false),
        Err(error) => {
            let Some(spill) =
                spill.filter(|_| error.code == goose_ir::ErrorCode::MemoryLimitExceeded)
            else {
                return Err(error);
            };
            spill.spill_table(donor)?;
            Ok(true)
        }
    }
}

// Move private bytes to the task that owns them. Shared string slabs remain
// pinned by the drivers until all partitions using their views have finished.
pub(crate) fn partition_charge<K: GroupKeyStore>(
    donors: &mut [MemoryReservation],
    tables: &[AggHashTable<K>],
    staged: usize,
) -> exn::Result<MemoryReservation, ExecError> {
    let pool = donors.first().and_then(|r| r.pool()).cloned();
    let mut charge = MemoryReservation::new(pool, "HashAgg partition inputs");
    if charge.pool().is_some() {
        let mut slabs = SharedSlabs::default();
        let total = tables
            .iter()
            .map(|t| t.approx_memory_bytes_dedup(&mut slabs))
            .fold(staged, usize::saturating_add);
        let mut remaining = total.saturating_sub(slabs.values().sum());
        for donor in donors {
            let bytes = remaining.min(donor.bytes());
            charge.take_charge(donor, bytes)?;
            remaining -= bytes;
            if remaining == 0 {
                break;
            }
        }
    }
    Ok(charge)
}

fn shrink_to_tables<K: GroupKeyStore>(
    reservation: &mut MemoryReservation,
    tables: &[AggHashTable<K>],
) {
    let mut slabs = SharedSlabs::default();
    let bytes = tables
        .iter()
        .map(|table| table.approx_memory_bytes_dedup(&mut slabs))
        .fold(0usize, usize::saturating_add);
    let private = bytes.saturating_sub(slabs.values().copied().sum::<usize>());
    reservation.shrink_to(private, slabs);
}

/// Thread-local hash aggregation state for one driver thread.
/// Starts in unpartitioned L1/L2-resident `Local` mode (1 flat hash table per driver)
/// with flat typed columnar accumulators, and seamlessly spills to `P` partitions or
/// lock-free radix scatter when distinct groups exceed the operator's L2 byte threshold.
pub enum DriverAggState {
    Global { accs: ColumnarAccs, has_rows: bool },

    I64(AdaptiveState<I64KeyStore>),
    Utf8(AdaptiveState<Utf8KeyStore>),
    Row(AdaptiveState<RowKeyStore>),

    Perfect(Box<crate::operators::hash_agg::perfect::PerfectAggState>),
    Radix(Box<shared::DriverRadixStage>),
}

macro_rules! on_adaptive {
    ($state:expr, $s:ident => $body:expr) => {
        match $state {
            Self::I64($s) => $body,
            Self::Utf8($s) => $body,
            Self::Row($s) => $body,
            _ => unreachable!(),
        }
    };
}

impl DriverAggState {
    pub fn charge_to(&self, reservation: &mut MemoryReservation) -> exn::Result<(), ExecError> {
        let (private, slabs) = self.memory_breakdown();
        reservation.resize_state(private, slabs)
    }

    pub fn finish_ingest(&mut self, driver: &mut MemoryReservation) -> exn::Result<(), ExecError> {
        match self {
            Self::Radix(s) => return s.finish_ingest(driver),
            Self::Global { .. } => return Ok(()),
            Self::Perfect(p) => p.release_probe_scratch(),
            _ => on_adaptive!(self, s => s.release_probe_scratch()),
        }
        if driver.pool().is_some() {
            let (private, slabs) = self.memory_breakdown();
            driver.shrink_to(private, slabs);
        }
        Ok(())
    }

    pub fn memory_breakdown(&self) -> (usize, SharedSlabs) {
        let mut slabs = SharedSlabs::default();
        let total = match self {
            Self::Utf8(s) => s.approx_memory_bytes_dedup(&mut slabs),
            Self::Row(s) => s.approx_memory_bytes_dedup(&mut slabs),
            Self::Radix(s) => s.memory_with_slabs(&mut slabs),
            other => other.approx_memory_bytes(),
        };
        (total.saturating_sub(slabs.values().sum()), slabs)
    }

    pub fn approx_memory_bytes(&self) -> usize {
        match self {
            Self::Global { accs, .. } => accs.approx_memory_bytes(),
            Self::Perfect(p) => p.approx_memory_bytes(),
            Self::Radix(s) => s.approx_memory_bytes(),
            _ => on_adaptive!(self, s => s.approx_memory_bytes()),
        }
    }

    pub fn has_groups(&self) -> bool {
        match self {
            Self::Global { has_rows, .. } => *has_rows,
            Self::Perfect(p) => p.has_groups(),
            Self::Radix(s) => s.has_groups(),
            _ => on_adaptive!(self, s => s.has_groups()),
        }
    }

    pub fn for_each_batch(
        self,
        exec: &HashAggExec,
        schema: &Arc<Schema>,
        mode: &HashAggMode,
        batch_size: usize,
        reservation: &mut MemoryReservation,
        mut on_batch: impl FnMut(RowVector, &mut MemoryReservation) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        match self {
            Self::Global { accs, .. } => {
                let cols = accs.emit_columns(0, 1, mode.clone())?;
                drop(accs);
                on_batch(
                    RowVector::new_with_rows(Arc::clone(schema), cols, 1)
                        .map_err(ExecError::from_vector)?,
                    reservation,
                )
            }
            Self::Radix(stage) if *mode == HashAggMode::Partial => {
                stage.spill_partials(&exec.agg_specs, schema, batch_size, |batch| {
                    on_batch(batch, reservation)
                })
            }
            // Streaming partial aggregation builds no radix state. Still preserve it
            // if a caller with a pre-existing radix table requests partial output.
            Self::Radix(stage) => {
                let params = shared::RadixFinalizeParams {
                    pool: None,
                    spill: None,
                    stats: None,
                    key_types: &exec.key_types,
                    specs: &exec.agg_specs,
                    radix_partitions: stage.num_partitions(),
                    num_drivers: 1,
                    sink: None,
                    output_schema: schema,
                    mode,
                    batch_size,
                };
                for batch in shared::finalize_radix(vec![Self::Radix(stage)], &params, Vec::new())?
                {
                    on_batch(batch, reservation)?;
                }
                Ok(())
            }
            Self::Perfect(p) => {
                for batch in p.emit_batches(schema, mode, batch_size)? {
                    on_batch(batch, reservation)?;
                }
                Ok(())
            }
            other => {
                on_adaptive!(other, s => s.for_each_batch(schema, mode, batch_size, reservation, on_batch))
            }
        }
    }

    pub(crate) fn emit_final_batches(
        self,
        output_schema: &Arc<Schema>,
        mode: &HashAggMode,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        match self {
            Self::Global { .. } | Self::Radix(_) => Ok(Vec::new()),
            Self::Perfect(p) => p.emit_batches(output_schema, mode, batch_size),
            other => {
                on_adaptive!(other, s => s.emit_final_batches(output_schema, mode, batch_size))
            }
        }
    }

    pub fn promote_if_needed(&mut self, num_partitions: usize, threshold: usize) {
        match self {
            Self::Global { .. } | Self::Perfect(_) | Self::Radix(_) => {}
            other => on_adaptive!(other, s => s.promote_if_needed(num_partitions, threshold)),
        }
    }

    pub fn force_promote(&mut self, num_partitions: usize) {
        match self {
            Self::Global { .. } | Self::Perfect(_) | Self::Radix(_) => {}
            other => on_adaptive!(other, s => s.force_promote(num_partitions)),
        }
    }

    pub fn repartition_to(&mut self, target_partitions: usize) {
        match self {
            Self::Global { .. } | Self::Perfect(_) | Self::Radix(_) => {}
            other => on_adaptive!(other, s => s.repartition_to(target_partitions)),
        }
    }

    pub fn mark_radix_decided(&mut self) {
        match self {
            Self::Global { .. } | Self::Perfect(_) | Self::Radix(_) => {}
            other => on_adaptive!(other, s => s.mark_radix_decided()),
        }
    }
}

pub(crate) fn run_partition_merge_tasks<T, U, F>(
    tasks: Vec<T>,
    num_drivers: usize,
    work: F,
) -> exn::Result<Vec<U>, ExecError>
where
    T: Send + Sync,
    U: Send,
    F: Fn(T) -> exn::Result<Vec<U>, ExecError> + Sync,
{
    if tasks.is_empty() {
        return Ok(Vec::new());
    }
    let eff = num_drivers.max(1).min(tasks.len());
    if eff == 1 {
        let mut out = Vec::new();
        for t in tasks {
            out.extend(work(t)?);
        }
        return Ok(out);
    }

    let slots: Vec<Mutex<Option<T>>> = tasks.into_iter().map(|t| Mutex::new(Some(t))).collect();
    let next_idx = AtomicUsize::new(0);
    let driver_outs: Vec<Mutex<exn::Result<Vec<U>, ExecError>>> =
        (0..eff).map(|_| Mutex::new(Ok(Vec::new()))).collect();

    MorselThreadPool::global().scope(eff, &|d| {
        let mut local = Vec::new();
        let mut err: Option<exn::Exn<ExecError>> = None;
        loop {
            let idx = next_idx.fetch_add(1, Ordering::Relaxed);
            if idx >= slots.len() {
                break;
            }
            if let Some(task) = slots[idx].lock().take() {
                match work(task) {
                    Ok(bs) => local.extend(bs),
                    Err(e) => {
                        err = Some(e);
                        break;
                    }
                }
            }
        }
        *driver_outs[d].lock() = match err {
            Some(e) => Err(e),
            None => Ok(local),
        };
    });

    let mut out = Vec::new();
    for slot in driver_outs {
        out.extend(slot.into_inner()?);
    }
    Ok(out)
}
