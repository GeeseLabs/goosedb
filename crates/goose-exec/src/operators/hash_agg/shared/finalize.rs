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

//! Partition-independent radix finalization and spill merge integration.

use super::super::packed;
use crate::ExecError;
use crate::HashAggMode;
use crate::MemoryPool;
use crate::MemoryReservation;
use crate::operators::hash_agg::AggSpec;
use crate::operators::hash_agg::Arc;
use crate::operators::hash_agg::ColumnarAccs;
use crate::operators::hash_agg::DataType;
use crate::operators::hash_agg::DriverAggState;
use crate::operators::hash_agg::GenericAggTable;
use crate::operators::hash_agg::RowVector;
use crate::operators::hash_agg::Schema;
use crate::operators::hash_agg::Vector;
use crate::operators::hash_agg::run_partition_merge_tasks;
use crate::operators::hash_agg::shared::AdaptiveState;
use crate::operators::hash_agg::shared::AtomicU64;
use crate::operators::hash_agg::shared::Ordering;
use crate::operators::hash_agg::shared::PartitionPiece;
use crate::operators::hash_agg::shared::SavedLocal;
use crate::operators::hash_agg::shared::SharedSlabs;
use crate::operators::hash_agg::shared::StageCol;
use crate::operators::hash_agg::shared::StagePart;
use crate::operators::hash_agg::shared::StringBuffer;
use crate::operators::hash_agg::shared::fill_row_hashes;
use crate::operators::hash_agg::shared::pre_adopt_partition_utf8_slabs;
use crate::operators::hash_agg::table::AggHashTable;
use crate::operators::hash_agg::table::GroupKeyStore;
use crate::operators::hash_agg::table::I64AggTable;
use crate::operators::hash_agg::table::KeyColReader;
use crate::operators::hash_agg::table::ResolvedKeyVec;
use crate::operators::hash_agg::table::StoredKeyCol;
use crate::operators::hash_agg::table::StringArena;
use crate::operators::hash_agg::table::Utf8AggTable;
#[derive(Default)]
pub(in crate::operators) struct RadixFinalizeStats {
    parts: AtomicU64,
    rehashes: AtomicU64,
    alloc_bytes: AtomicU64,
}

impl RadixFinalizeStats {
    pub(in crate::operators) fn record_partition(&self, rehashes: u64, alloc_bytes: usize) {
        self.parts.fetch_add(1, Ordering::Relaxed);
        self.rehashes.fetch_add(rehashes, Ordering::Relaxed);
        self.alloc_bytes
            .fetch_add(alloc_bytes as u64, Ordering::Relaxed);
    }

    pub(in super::super) fn note(&self) -> Option<String> {
        let parts = self.parts.load(Ordering::Relaxed);
        if parts == 0 {
            return None;
        }
        let rehashes = self.rehashes.load(Ordering::Relaxed);
        let alloc_bytes = self.alloc_bytes.load(Ordering::Relaxed);
        Some(format!(
            "radix_finalize: parts={parts}, rehashes={rehashes}, alloc_bytes={alloc_bytes}"
        ))
    }
}

pub(in super::super) struct RadixFinalizeParams<'a> {
    pub(in super::super) pool: Option<&'a Arc<MemoryPool>>,
    pub(in super::super) spill: Option<&'a crate::operators::hash_agg::spill::AggSpillCoordinator>,
    pub(in super::super) sink: Option<crate::operators::hash_agg::FinalGroupSink<'a>>,
    pub(in super::super) stats: Option<&'a RadixFinalizeStats>,
    pub(in super::super) key_types: &'a [DataType],
    pub(in super::super) specs: &'a Arc<Vec<AggSpec>>,
    pub(in super::super) radix_partitions: usize,
    pub(in super::super) num_drivers: usize,
    pub(in super::super) output_schema: &'a Arc<Schema>,
    pub(in super::super) mode: &'a HashAggMode,
    pub(in super::super) batch_size: usize,
}

pub(in crate::operators) struct RadixPartitionSpec<'a> {
    pub(in crate::operators) key_types: &'a [DataType],
    pub(in crate::operators) specs: &'a Arc<Vec<AggSpec>>,
    pub(in crate::operators) p1_unique_ratio: f64,
    pub(in crate::operators) pool: Option<&'a Arc<MemoryPool>>,
    pub(in crate::operators) spill:
        Option<&'a crate::operators::hash_agg::spill::AggSpillCoordinator>,
    pub(in crate::operators) stats: Option<&'a RadixFinalizeStats>,
}

/// Merges one radix partition's saved local tables and staged pieces into a single
/// [`AggHashTable`]. Returns `Ok(None)` if memory pressure spilled this partition to `spec.spill`.
pub(in crate::operators) fn merge_radix_partition<K, P, F>(
    mut locals: Vec<AggHashTable<K>>,
    stages: Vec<PartitionPiece>,
    cfg: &K::Config,
    spec: &RadixPartitionSpec<'_>,
    charge: &mut MemoryReservation,
    prepare_part: P,
    probe_piece: F,
) -> exn::Result<Option<AggHashTable<K>>, ExecError>
where
    K: GroupKeyStore,
    P: Fn(&mut AggHashTable<K>, &[PartitionPiece]),
    F: Fn(&mut AggHashTable<K>, &mut Vec<u32>, PartitionPiece) -> StagePart,
{
    let total_staged: usize = stages.iter().map(|s| s.part.num_rows).sum();
    let p1_raw_groups: usize = locals.iter().map(|t| t.num_groups).sum();
    let mut tbl =
        crate::operators::hash_agg::adaptive::take_largest(&mut locals, |table| table.num_groups)
            .unwrap_or_else(|| AggHashTable::with_config(cfg, Arc::clone(spec.specs), 16));
    let mut locals = locals.into_iter();
    while let Some(mut other) = locals.next() {
        if let Err(error) = tbl.merge_from(&mut other, charge) {
            let Some(spill) = spec
                .spill
                .filter(|_| error.code == goose_ir::ErrorCode::MemoryLimitExceeded)
            else {
                return Err(error);
            };
            // The donor has not been consumed. Spill both sides and every remaining piece.
            spill.spill_radix_inputs([tbl, other].into_iter().chain(locals), [stages])?;
            return Ok(None);
        }
    }
    let cross_driver_survival = (p1_raw_groups > 0)
        .then(|| (tbl.num_groups as f64 / p1_raw_groups as f64).clamp(0.05, 1.0));
    let rehashes_before = tbl.rehash_count;
    prepare_part(&mut tbl, &stages);
    let mut gids = Vec::new();
    let mut pieces = stages.into_iter();
    let entry_bytes =
        crate::operators::hash_agg::exec::est_agg_entry_bytes(spec.key_types, spec.specs);
    let logical_entry_bytes =
        crate::operators::hash_agg::exec::est_table_logical_entry_bytes(spec.key_types, spec.specs);
    // Conservative estimate for speculative partition pre-sizing: covers exact power-of-two
    // slot allocation plus worst-case packed word widening (u128/U192) and per-key null bytes.
    let packed_extra = match spec.key_types.len() {
        0..=1 => 0usize,
        2 => 8,
        _ => 16,
    };
    let speculative_entry_bytes = logical_entry_bytes
        .saturating_add(packed_extra)
        .saturating_add(spec.key_types.len());
    let speculative_reserve_bytes = |cur_groups: usize, extra: usize| -> usize {
        let target_slots = ((cur_groups.saturating_add(extra)) * 10 / 7 + 1).next_power_of_two();
        extra
            .saturating_mul(speculative_entry_bytes)
            .saturating_add(target_slots.saturating_mul(size_of::<u32>()))
    };
    let mut seen_pieces = 0usize;
    let mut consumed_rows = 0usize;
    let mut extrapolated = false;
    loop {
        if spec.pool.is_some() {
            let mut slabs = SharedSlabs::default();
            let size = tbl
                .approx_memory_bytes_dedup(&mut slabs)
                .saturating_add(gids.capacity() * size_of::<u32>());
            let private = size.saturating_sub(slabs.values().sum());
            let next = pieces.as_slice().first().map_or(0, |p| p.part.num_rows);
            let private =
                private.saturating_add(next.saturating_mul(entry_bytes + size_of::<u32>()));
            if let Err(error) = charge.resize_state(private, slabs) {
                let Some(spill) = spec
                    .spill
                    .filter(|_| error.code == goose_ir::ErrorCode::MemoryLimitExceeded)
                else {
                    return Err(error);
                };
                // No group from this partition has reached the sink. The table
                // contains exactly the consumed prefix, followed by untouched pieces.
                spill.spill_radix_inputs([tbl], [pieces])?;
                return Ok(None);
            }
        }
        let Some(piece) = pieces.next() else {
            break;
        };
        let groups_before = tbl.num_groups;
        let n = piece.part.num_rows;
        let piece_final_stage = piece.final_stage;
        if seen_pieces == 0 {
            if !piece_final_stage {
                // Raw-row Radix carries a measured Phase-1 uniqueness ratio (>= 0.75).
                // When Phase-1 cross-driver merges also stayed mostly disjoint (with
                // observed Phase-1 groups in this partition), reserve for the whole
                // partition in one step to avoid a throwaway piece-0 rehash.
                let full_hint = match cross_driver_survival {
                    Some(survival) if spec.p1_unique_ratio >= 0.75 && survival >= 0.5 => {
                        ((total_staged as f64) * spec.p1_unique_ratio * survival * 1.05)
                            .ceil()
                            .min(total_staged as f64) as usize
                    }
                    _ => 0,
                };
                if full_hint > n
                    && (spec.pool.is_none()
                        || charge
                            .try_grow(speculative_reserve_bytes(tbl.num_groups, full_hint))
                            .is_ok())
                {
                    tbl.reserve_for_additional(full_hint);
                    extrapolated = true;
                } else {
                    let hint = ((n as f64) * spec.p1_unique_ratio * 1.1)
                        .ceil()
                        .min(n as f64) as usize;
                    tbl.reserve_for_additional(hint);
                }
            } else if tbl.num_groups == 0 {
                // Pre-aggregated pieces (`piece_final_stage`) may still carry cross-flush
                // duplicates within a driver and cross-driver duplicates across pieces, so
                // reserve a bounded initial fraction of piece 0's staged row count `n`
                // (capped at 16,384 groups) to avoid 7-8 doubling rehashes from cap=16
                // before piece 1 measures true cross-driver marginal growth.
                let hint = (n.saturating_mul(3) / 4).min(16_384);
                if hint > 0
                    && (spec.pool.is_none()
                        || charge.try_grow(hint.saturating_mul(entry_bytes)).is_ok())
                {
                    tbl.reserve_for_additional(hint);
                }
            }
        }
        let arg_utf8_bufs = Arc::clone(&piece.arg_utf8_bufs);
        let done_part = probe_piece(&mut tbl, &mut gids, piece);
        update_accs_from_stage(
            &mut tbl.accs,
            &gids,
            done_part.arg_cols,
            &arg_utf8_bufs,
            piece_final_stage,
        )?;
        consumed_rows = consumed_rows.saturating_add(n);
        if !extrapolated && (!piece_final_stage || seen_pieces >= 1) {
            extrapolated = true;
            let extra = crate::operators::hash_agg::adaptive::estimate_remaining_groups(
                tbl.num_groups - groups_before,
                n,
                total_staged.saturating_sub(consumed_rows),
            );
            // This is only a speculative capacity hint. Budget pressure can skip
            // the hint and admit real pieces one at a time.
            if extra > 0
                && (spec.pool.is_none()
                    || charge
                        .try_grow(speculative_reserve_bytes(tbl.num_groups, extra))
                        .is_ok())
            {
                tbl.reserve_for_additional(extra);
            }
        }
        seen_pieces += 1;
    }
    if let Some(stats) = spec.stats {
        stats.record_partition(
            tbl.rehash_count.saturating_sub(rehashes_before),
            tbl.approx_memory_bytes(),
        );
    }
    Ok(Some(tbl))
}

struct RadixKindInput<K: GroupKeyStore> {
    charges: Vec<MemoryReservation>,
    locals: Vec<AggHashTable<K>>,
    per_part_stages: Vec<Vec<PartitionPiece>>,
    radix_partitions: usize,
    p1_unique_ratio: f64,
}

fn finalize_radix_kind<K, P, F>(
    input: RadixKindInput<K>,
    cfg: &K::Config,
    params: &RadixFinalizeParams<'_>,
    prepare_part: P,
    probe_piece: F,
) -> exn::Result<Vec<RowVector>, ExecError>
where
    K: GroupKeyStore,
    K::Config: Sync,
    P: Fn(&mut AggHashTable<K>, &[PartitionPiece]) + Sync,
    F: Fn(&mut AggHashTable<K>, &mut Vec<u32>, PartitionPiece) -> StagePart + Sync,
{
    let RadixKindInput {
        mut charges,
        locals,
        per_part_stages,
        radix_partitions,
        p1_unique_ratio,
    } = input;
    let mut split_charge = MemoryReservation::new(params.pool.cloned(), "HashAggRadixSplit");
    // Splitting saved local tables first allocates a table per radix bucket. Keep
    // that allocation separate from the live driver input and partition workspaces.
    if let Some(spill) = params.spill {
        let mut slabs = SharedSlabs::default();
        let saved = locals
            .iter()
            .map(|t| t.approx_memory_bytes_dedup(&mut slabs))
            .fold(0usize, usize::saturating_add)
            .saturating_sub(slabs.values().sum());
        let fanout = locals
            .iter()
            .map(|t| t.num_groups.min(radix_partitions))
            .fold(0usize, usize::saturating_add)
            .saturating_mul(size_of::<AggHashTable<K>>() + 128);
        let estimate = saved.saturating_mul(2).saturating_add(fanout);
        if let Err(err) = split_charge.try_resize(estimate) {
            if err.code != goose_ir::ErrorCode::MemoryLimitExceeded {
                return Err(err);
            }
            spill.spill_radix_inputs(locals, per_part_stages)?;
            return Ok(Vec::new());
        }
    }
    let locals = split_locals_parallel(locals, params.num_drivers, radix_partitions)?;
    if let Some(spill) = params.spill {
        let mut slabs = SharedSlabs::default();
        let bytes = locals
            .iter()
            .flatten()
            .map(|t| t.approx_memory_bytes_dedup(&mut slabs))
            .fold(0usize, usize::saturating_add);
        if let Err(err) =
            split_charge.resize_state(bytes.saturating_sub(slabs.values().sum()), slabs)
        {
            if err.code != goose_ir::ErrorCode::MemoryLimitExceeded {
                return Err(err);
            }
            spill.spill_radix_inputs(locals.into_iter().flatten(), per_part_stages)?;
            return Ok(Vec::new());
        }
    }
    let part_spec = RadixPartitionSpec {
        key_types: params.key_types,
        specs: params.specs,
        p1_unique_ratio,
        pool: params.pool,
        spill: params.spill,
        stats: params.stats,
    };
    let tasks: Vec<_> = locals
        .into_iter()
        .zip(per_part_stages)
        .filter(|(ls, ss)| !ls.is_empty() || !ss.is_empty())
        .map(|(locals, stages)| {
            let staged = stages
                .iter()
                .map(|piece| piece.part.allocated_bytes())
                .sum();
            let charge = super::super::adaptive::partition_charge(&mut charges, &locals, staged)?;
            Ok((locals, stages, charge))
        })
        .collect::<exn::Result<_, ExecError>>()?;
    run_partition_merge_tasks(
        tasks,
        params.num_drivers,
        |(locals, stages, _input_charge)| {
            let mut charge = MemoryReservation::new(params.pool.cloned(), "HashAggRadixPartition");
            let Some(tbl) = merge_radix_partition(
                locals,
                stages,
                cfg,
                &part_spec,
                &mut charge,
                &prepare_part,
                &probe_piece,
            )?
            else {
                return Ok(Vec::new());
            };
            tbl.emit_final_batches(
                params.output_schema,
                params.mode,
                params.batch_size,
                params.sink,
            )
        },
    )
}

impl crate::operators::hash_agg::spill::AggSpillCoordinator {
    pub(in super::super) fn spill_table<K: GroupKeyStore>(
        &self,
        table: AggHashTable<K>,
    ) -> exn::Result<(), ExecError> {
        let mut hashes = Vec::new();
        table.emit_batches_with(
            &self.partial_schema,
            &HashAggMode::Partial,
            self.batch_size,
            &mut |batch| self.write_radix_partial(batch, &mut hashes, None),
        )
    }

    fn spill_radix_inputs<K: GroupKeyStore>(
        &self,
        tables: impl IntoIterator<Item = AggHashTable<K>>,
        pieces: impl IntoIterator<Item = impl IntoIterator<Item = PartitionPiece>>,
    ) -> exn::Result<(), ExecError> {
        for table in tables {
            self.spill_table(table)?;
        }
        let mut hashes = Vec::new();
        let mut emit = |batch| self.write_radix_partial(batch, &mut hashes, None);
        for piece in pieces.into_iter().flatten() {
            let final_stage = piece.final_stage;
            piece.for_each_partial(
                &self.exec.agg_specs,
                &self.partial_schema,
                final_stage,
                self.batch_size,
                &mut emit,
            )?;
        }
        Ok(())
    }
}

/// Executes Phase 2 of lock-free two-phase radix aggregation.
pub(in super::super) fn finalize_radix(
    driver_states: Vec<DriverAggState>,
    params: &RadixFinalizeParams<'_>,
    charges: Vec<MemoryReservation>,
) -> exn::Result<Vec<RowVector>, ExecError> {
    enum KeyKind {
        I64(DataType),
        Utf8,
        Row(Vec<DataType>),
    }
    let kind = if params.key_types.len() == 1 {
        match &params.key_types[0] {
            dt if crate::operators::hash_agg::table::integral_group_key(dt) => {
                KeyKind::I64(params.key_types[0].clone())
            }
            DataType::Utf8 => KeyKind::Utf8,
            _ => KeyKind::Row(params.key_types.to_vec()),
        }
    } else {
        KeyKind::Row(params.key_types.to_vec())
    };

    let radix_partitions = params.radix_partitions.max(2).next_power_of_two();
    let mut total_p1_groups = 0usize;
    let mut total_p1_rows = 0usize;
    let mut local_i64: Vec<I64AggTable> = Vec::new();
    let mut local_utf8: Vec<Utf8AggTable> = Vec::new();
    let mut local_row: Vec<GenericAggTable> = Vec::new();
    let mut per_part_stages: Vec<Vec<PartitionPiece>> =
        (0..radix_partitions).map(|_| Vec::new()).collect();

    for st in driver_states {
        match st {
            DriverAggState::Radix(mut stage) => {
                total_p1_rows = total_p1_rows.saturating_add(stage.local_rows_seen);
                if let Some(saved) = stage.saved_local.take() {
                    match saved {
                        SavedLocal::I64(ts) => {
                            for t in ts {
                                if t.num_groups > 0 {
                                    total_p1_groups = total_p1_groups.saturating_add(t.num_groups);
                                    local_i64.push(t);
                                }
                            }
                        }
                        SavedLocal::Utf8(ts) => {
                            for t in ts {
                                if t.num_groups > 0 {
                                    total_p1_groups = total_p1_groups.saturating_add(t.num_groups);
                                    local_utf8.push(t);
                                }
                            }
                        }
                        SavedLocal::Row(ts) => {
                            for t in ts {
                                if t.num_groups > 0 {
                                    total_p1_groups = total_p1_groups.saturating_add(t.num_groups);
                                    local_row.push(t);
                                }
                            }
                        }
                    }
                }
                for (p, piece) in stage.into_pieces() {
                    per_part_stages[p].push(piece);
                }
            }
            DriverAggState::I64(AdaptiveState::Local {
                table, rows_seen, ..
            }) if table.num_groups > 0 => {
                total_p1_groups = total_p1_groups.saturating_add(table.num_groups);
                total_p1_rows = total_p1_rows.saturating_add(rows_seen);
                local_i64.push(table);
            }
            DriverAggState::Utf8(AdaptiveState::Local {
                table, rows_seen, ..
            }) if table.num_groups > 0 => {
                total_p1_groups = total_p1_groups.saturating_add(table.num_groups);
                total_p1_rows = total_p1_rows.saturating_add(rows_seen);
                local_utf8.push(table);
            }
            DriverAggState::Row(AdaptiveState::Local {
                table, rows_seen, ..
            }) if table.num_groups > 0 => {
                total_p1_groups = total_p1_groups.saturating_add(table.num_groups);
                total_p1_rows = total_p1_rows.saturating_add(rows_seen);
                local_row.push(table);
            }
            DriverAggState::I64(AdaptiveState::Partitioned {
                partitions,
                rows_seen,
                ..
            }) => {
                total_p1_rows = total_p1_rows.saturating_add(rows_seen);
                for t in partitions {
                    if t.num_groups > 0 {
                        total_p1_groups = total_p1_groups.saturating_add(t.num_groups);
                        local_i64.push(t);
                    }
                }
            }
            DriverAggState::Utf8(AdaptiveState::Partitioned {
                partitions,
                rows_seen,
                ..
            }) => {
                total_p1_rows = total_p1_rows.saturating_add(rows_seen);
                for t in partitions {
                    if t.num_groups > 0 {
                        total_p1_groups = total_p1_groups.saturating_add(t.num_groups);
                        local_utf8.push(t);
                    }
                }
            }
            DriverAggState::Row(AdaptiveState::Partitioned {
                partitions,
                rows_seen,
                ..
            }) => {
                total_p1_rows = total_p1_rows.saturating_add(rows_seen);
                for t in partitions {
                    if t.num_groups > 0 {
                        total_p1_groups = total_p1_groups.saturating_add(t.num_groups);
                        local_row.push(t);
                    }
                }
            }
            _ => {}
        }
    }

    let p1_unique_ratio = if total_p1_rows > 0 {
        (total_p1_groups as f64 / total_p1_rows as f64).clamp(0.01, 1.0)
    } else {
        0.5
    };

    let headroom = || StringArena::headroom(params.pool.map(Arc::as_ref));
    match kind {
        KeyKind::I64(dt) => finalize_radix_kind(
            RadixKindInput {
                charges,
                locals: local_i64,
                per_part_stages,
                radix_partitions,
                p1_unique_ratio,
            },
            &dt,
            params,
            |_, _| {},
            |tbl, gids, mut piece| {
                let key_vec = piece.part.key_cols.remove(0).into_vector(None);
                let Vector::Flat(flat) = &key_vec else {
                    unreachable!()
                };
                tbl.probe_integer_batch(flat, None, &[], gids);
                piece.part
            },
        ),
        KeyKind::Utf8 => finalize_radix_kind(
            RadixKindInput {
                charges,
                locals: local_utf8,
                per_part_stages,
                radix_partitions,
                p1_unique_ratio,
            },
            &(),
            params,
            |tbl, stages| {
                pre_adopt_partition_utf8_slabs(&mut tbl.keys.arena, stages, 0, headroom())
            },
            |tbl, gids, mut piece| {
                let key_vec = piece
                    .part
                    .key_cols
                    .remove(0)
                    .into_vector(piece.key_utf8_bufs[0].as_ref());
                let hashes = std::mem::take(&mut piece.part.hashes);
                gids.clear();
                gids.reserve(hashes.len());
                let Vector::Flat(flat) = &key_vec else {
                    unreachable!()
                };
                tbl.probe_utf8_batch(
                    flat,
                    super::super::table::Utf8ProbeCtx {
                        hashes: &hashes,
                        selected: None,
                        check_nulls: true,
                        headroom: headroom(),
                        active_partitions: radix_partitions,
                    },
                    gids,
                );
                piece.part
            },
        ),
        KeyKind::Row(types) => {
            let static_layout = packed::Layout::static_fixed(&types);
            finalize_radix_kind(
                RadixKindInput {
                    charges,
                    locals: local_row,
                    per_part_stages,
                    radix_partitions,
                    p1_unique_ratio,
                },
                &types,
                params,
                |tbl, stages| {
                    if tbl.num_groups == 0
                        && tbl.keys.packed.is_none()
                        && let Some(layout) = static_layout.as_ref()
                    {
                        tbl.keys.packed = Some(packed::Packed::empty_static(layout.clone()));
                    }
                    if static_layout.is_none() {
                        for (ci, col) in tbl.keys.key_cols.iter().enumerate() {
                            if matches!(col, StoredKeyCol::Bytes { .. }) {
                                pre_adopt_partition_utf8_slabs(
                                    &mut tbl.keys.row_store.var_arena,
                                    stages,
                                    ci,
                                    headroom(),
                                );
                            }
                        }
                    }
                },
                |tbl, gids, mut piece| {
                    let key_vecs: Vec<Vector> = std::mem::take(&mut piece.part.key_cols)
                        .into_iter()
                        .enumerate()
                        .map(|(ki, c)| c.into_vector(piece.key_utf8_bufs[ki].as_ref()))
                        .collect();
                    let resolved: Vec<ResolvedKeyVec<'_>> =
                        key_vecs.iter().map(ResolvedKeyVec::from_vector).collect();
                    let readers: Vec<KeyColReader<'_>> =
                        resolved.iter().map(ResolvedKeyVec::as_reader).collect();
                    let num_rows = piece.part.num_rows;
                    gids.clear();
                    gids.reserve(num_rows);
                    tbl.keys.prepare_batch_readers(&readers, headroom());
                    let reuse = tbl.keys.batch_scratch.take();
                    let packed = if let Some(layout) = static_layout.as_ref() {
                        Some(packed::Packed::batch_static(
                            layout.clone(),
                            &readers,
                            num_rows,
                            reuse,
                        ))
                    } else {
                        packed::Packed::batch(std::slice::from_ref(tbl), &readers, num_rows, reuse)
                    };
                    let hashes = fill_row_hashes(
                        &mut piece.part,
                        packed.as_ref(),
                        static_layout.is_some(),
                        &key_vecs,
                    );
                    tbl.probe_batch(packed.as_ref(), &readers, &hashes, &[], gids);
                    tbl.keys.batch_scratch = packed;
                    piece.part
                },
            )
        }
    }
}

pub(in crate::operators) fn split_locals_parallel<K: GroupKeyStore>(
    locals: Vec<AggHashTable<K>>,
    num_drivers: usize,
    radix_partitions: usize,
) -> exn::Result<Vec<Vec<AggHashTable<K>>>, ExecError> {
    let mut per_part: Vec<Vec<AggHashTable<K>>> =
        (0..radix_partitions).map(|_| Vec::new()).collect();
    if locals.is_empty() {
        return Ok(per_part);
    }
    let split_all = run_partition_merge_tasks(locals, num_drivers, |tbl| {
        Ok(vec![tbl.split_into_partitions_nonempty(radix_partitions)])
    })?;
    for parts in split_all {
        for (p, t) in parts {
            if t.num_groups > 0 {
                per_part[p].push(t);
            }
        }
    }
    Ok(per_part)
}

pub(in crate::operators) fn update_accs_from_stage(
    accs: &mut ColumnarAccs,
    gids: &[u32],
    arg_cols: Vec<Option<StageCol>>,
    arg_utf8_bufs: &[Option<Arc<Vec<StringBuffer>>>],
    final_stage: bool,
) -> exn::Result<(), ExecError> {
    if final_stage {
        let partials: Vec<Vector> = arg_cols
            .into_iter()
            .enumerate()
            .map(|(ai, c)| {
                c.expect("partial state StageCol")
                    .into_vector(arg_utf8_bufs[ai].as_ref())
            })
            .collect();
        accs.merge_partials(gids, &[], &partials)?;
    } else {
        for ((col, spec), (ai, stage_arg)) in accs
            .cols
            .iter_mut()
            .zip(accs.specs.iter())
            .zip(arg_cols.into_iter().enumerate())
        {
            match stage_arg {
                None => col.update_grouped(spec, gids, &[], None),
                Some(sc) => {
                    let v = sc.into_vector(arg_utf8_bufs[ai].as_ref());
                    col.update_grouped(spec, gids, &[], Some(&v));
                }
            }
        }
    }
    Ok(())
}
