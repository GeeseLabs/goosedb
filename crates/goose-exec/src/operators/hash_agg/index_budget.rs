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

//! Admit a slot replacement before any group in the input batch is accumulated.
//! An upper bound skips the lookup pass whenever all incoming rows could fit.

use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::operators::hash_agg::adaptive::AdaptiveState;
use crate::operators::hash_agg::adaptive::DriverAggState;
use crate::operators::hash_agg::table::AggHashTable;
use crate::operators::hash_agg::table::GroupKeyStore;
use crate::operators::hash_agg::table::KeyColReader;
use crate::primitives::radix_scatter::group_partition;

// A batch can rehash several times or grow radix stage partitions. Reserve the
// largest simultaneous old/new pair upfront, then transfer actual retained growth
// and release excess transient headroom.
pub struct SlotCredit {
    pub(crate) charge: MemoryReservation,
    old_slots: usize,
    old_charge: usize,
    radix: bool,
}

impl SlotCredit {
    pub(crate) fn settle(
        mut self,
        state: &DriverAggState,
        retained: &mut MemoryReservation,
    ) -> exn::Result<(), ExecError> {
        if self.radix {
            let DriverAggState::Radix(stage) = state else {
                return Ok(());
            };
            let growth = stage.approx_memory_bytes().saturating_sub(self.old_slots);
            let transfer = growth.min(self.charge.bytes());
            if transfer > 0 {
                retained.take_charge(&mut self.charge, transfer)?;
            }
            return Ok(());
        }
        fn bytes<K: GroupKeyStore>(state: &AdaptiveState<K>) -> usize {
            tables(state)
                .iter()
                .map(|t| size_of_val(t.slots.as_slice()))
                .sum()
        }
        let slots = match state {
            DriverAggState::Row(s) => bytes(s),
            DriverAggState::I64(s) => bytes(s),
            DriverAggState::Utf8(s) => bytes(s),
            _ => unreachable!("only adaptive tables borrow slot credit"),
        };
        let growth = slots - self.old_slots;
        let optional = retained.bytes() - self.old_charge;
        let mandatory = growth.saturating_sub(optional);
        debug_assert!(mandatory <= self.charge.bytes());
        retained.take_charge(&mut self.charge, mandatory)
    }
}

pub fn tables<K: GroupKeyStore>(state: &AdaptiveState<K>) -> &[AggHashTable<K>] {
    match state {
        AdaptiveState::Local { table, .. } => std::slice::from_ref(table),
        AdaptiveState::Partitioned { partitions, .. } => partitions,
    }
}

pub fn admit(
    state: &mut DriverAggState,
    columns: &[Vector],
    batch: &RowVector,
    charge: Option<&mut MemoryReservation>,
) -> exn::Result<Option<SlotCredit>, ExecError> {
    let Some(charge) = charge.filter(|r| r.pool().is_some()) else {
        return Ok(None);
    };
    match state {
        DriverAggState::Row(s) => admit_table(s, columns, batch, charge),
        DriverAggState::I64(s) => admit_table(s, columns, batch, charge),
        DriverAggState::Utf8(s) => admit_table(s, columns, batch, charge),
        DriverAggState::Radix(stage) => admit_radix(stage, columns, batch, charge),
        _ => Ok(None),
    }
}

fn admit_radix(
    stage: &crate::operators::hash_agg::shared::DriverRadixStage,
    columns: &[Vector],
    batch: &RowVector,
    charge: &mut MemoryReservation,
) -> exn::Result<Option<SlotCredit>, ExecError> {
    let Some(pool) = charge.pool().filter(|p| p.is_bounded()) else {
        return Ok(None);
    };
    let limit = pool.limit_bytes();
    if pool.available_bytes() >= limit / 2 {
        return Ok(None);
    }
    let growth = stage.estimate_scatter_growth_bytes(batch.active_rows(), columns);
    if growth == 0 {
        return Ok(None);
    }
    let old_bytes = stage.approx_memory_bytes();
    let mut credit = MemoryReservation::new(Some(std::sync::Arc::clone(pool)), "HashAggRadixBatch");
    credit.try_grow(growth)?;
    Ok(Some(SlotCredit {
        charge: credit,
        old_slots: old_bytes,
        old_charge: charge.bytes(),
        radix: true,
    }))
}

fn admit_table<K: GroupKeyStore>(
    state: &mut AdaptiveState<K>,
    columns: &[Vector],
    batch: &RowVector,
    charge: &mut MemoryReservation,
) -> exn::Result<Option<SlotCredit>, ExecError> {
    let tables = tables(state);
    let rows = batch.active_rows();
    let count = columns.iter().fold(1usize, |product, col| {
        let domain = match col {
            Vector::Dictionary(d) => d.values.len() + usize::from(d.nulls.is_some()),
            Vector::Constant(_) => 1,
            Vector::Flat(_) => rows,
        };
        product.saturating_mul(domain).min(rows)
    });
    let mut peak = 0usize;
    for table in tables {
        if table.needs_slots(count) {
            let cap = table.slot_target(count);
            peak = peak.saturating_add((cap + cap / 2 - table.slots.len()) * size_of::<u32>());
        }
    }
    if peak == 0 {
        return Ok(None);
    }
    let old_slots = tables.iter().map(|t| size_of_val(t.slots.as_slice())).sum();
    if old_slots > charge.bytes() {
        charge.try_resize(old_slots)?;
    }
    let mut credit = MemoryReservation::new(charge.pool().cloned(), "HashAggBatchSlots");
    // Leave room for the native sparse-row index as well. Transfer its charge
    // before the kernel starts so the speculative reservation cannot starve it.
    if batch
        .selection
        .as_ref()
        .is_some_and(|s| !s.is_all_selected())
    {
        peak = peak.saturating_add(rows * size_of::<usize>());
    }
    if credit.try_grow(peak).is_ok() {
        return Ok(Some(SlotCredit {
            charge: credit,
            old_slots,
            old_charge: charge.bytes(),
            radix: false,
        }));
    }

    let all = SelectivityVector::all(batch.num_rows);
    let selected = batch.selection.as_ref().unwrap_or(&all);
    let tables = match state {
        AdaptiveState::Local { table, .. } => std::slice::from_mut(table),
        AdaptiveState::Partitioned { partitions, .. } => partitions.as_mut_slice(),
    };
    admit_selected(tables, columns, selected, count, charge)?;
    Ok(None)
}

// The common case scans the selection once. Batching the partition counts on
// the stack also lets us free every temporary reservation before rehashing.
fn admit_selected<K: GroupKeyStore>(
    tables: &mut [AggHashTable<K>],
    columns: &[Vector],
    selected: &SelectivityVector,
    upper: usize,
    retained: &mut MemoryReservation,
) -> exn::Result<(), ExecError> {
    const COUNTERS: usize = 64;
    let fanout = tables.len();
    let static_layout = tables.first().and_then(|t| t.keys.static_packed_layout());
    for (block, tables) in tables.chunks_mut(COUNTERS).enumerate() {
        let first = block * COUNTERS;
        let mut additional = [0usize; COUNTERS];
        {
            let mut scratch =
                MemoryReservation::new(retained.pool().cloned(), "HashAggAdmissionMisses");
            let mut misses: Vec<(u64, usize)> = Vec::new();
            for row in selected.iter_selected() {
                if K::SEPARATE_NULL && columns[0].is_null(row) {
                    continue;
                }
                let hash = match static_layout.as_ref() {
                    Some(layout) => layout.hash_input_row(columns, row),
                    None => goose_function::hash_key_row(columns, row),
                };
                let part = group_partition(hash, fanout);
                let Some(table) = part.checked_sub(first).and_then(|i| tables.get(i)) else {
                    continue;
                };
                if !table.needs_slots(upper)
                    || table.contains_key(hash, |gid| table.keys.equals_input(gid, columns, row))
                {
                    continue;
                }
                if misses.len() == misses.capacity() {
                    let old = misses.capacity();
                    let target = old.max(1).saturating_mul(2);
                    let entry = size_of::<(u64, usize)>();
                    scratch.try_resize(target.saturating_add(old).saturating_mul(entry))?;
                    misses.reserve_exact(target - old);
                    scratch.shrink(old * entry);
                }
                misses.push((hash, row));
            }
            misses.sort_unstable_by_key(|&(hash, _)| hash);
            for bucket in misses.chunk_by_mut(|a, b| a.0 == b.0) {
                let part = group_partition(bucket[0].0, fanout);
                let mut unique = 1;
                for i in 1..bucket.len() {
                    if !bucket[..unique].iter().any(|&(_, prior)| {
                        columns.iter().all(|c| same_input(c, prior, bucket[i].1))
                    }) {
                        bucket.swap(unique, i);
                        unique += 1;
                    }
                }
                additional[part - first] += unique;
            }
        }
        for (table, count) in tables.iter_mut().zip(additional) {
            table.admit_groups(count, retained)?;
        }
    }
    Ok(())
}

fn same_input(column: &Vector, a: usize, b: usize) -> bool {
    // Non-null indices from the same column resolve to the same leaf vector.
    match (column.decoded_row(a), column.decoded_row(b)) {
        (None, None) | (Some(goose_vector::DecodedRow::Constant(_)), Some(_)) => true,
        (
            Some(goose_vector::DecodedRow::Flat(flat, a)),
            Some(goose_vector::DecodedRow::Flat(_, b)),
        ) => match KeyColReader::from_flat(flat) {
            KeyColReader::Utf8 { views, buffers, .. } => {
                views[a].as_bytes(buffers) == views[b].as_bytes(buffers)
            }
            KeyColReader::Variant { slices, arena, .. } => {
                slices[a].as_variant(arena) == slices[b].as_variant(arena)
            }
            fixed => fixed.word(a) == fixed.word(b),
        },
        _ => false,
    }
}
