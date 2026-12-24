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

//! Co-partitioned hash join over two radix-partitioned `HashAgg(Single)` inputs sharing
//! the exact same join keys and hash function.
//!
//! Each partition `p in 0..P` finalizes its local `right` and `left` `AggHashTable`s in
//! L2/L3-sized working memory, probes `left` groups directly against `right`'s already-built
//! hash table using precomputed hashes (and packed key words when layouts match), streams
//! joined batches directly into the downstream pipeline, and drops both partition tables
//! before moving to the next partition.

use std::sync::Arc;

use fastant::Instant;
use goose_ir::DataType;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_vector::AlignedBuffer;
use goose_vector::BinaryView;
use goose_vector::FixedColumnRef;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;
use parking_lot::Mutex;

use super::hash_agg::adaptive::AdaptiveState;
use super::hash_agg::adaptive::DriverAggState;
use super::hash_agg::exec::HashAggExec;
use super::hash_agg::exec::est_agg_entry_bytes;
use super::hash_agg::exec::est_table_logical_entry_bytes;
use super::hash_agg::packed;
use super::hash_agg::shared::PartitionPiece;
use super::hash_agg::shared::RadixFinalizeStats;
use super::hash_agg::shared::SavedLocal;
use super::hash_agg::shared::fill_row_hashes;
use super::hash_agg::shared::pre_adopt_partition_utf8_slabs;
use super::hash_agg::shared::split_locals_parallel;
use super::hash_agg::shared::update_accs_from_stage;
use super::hash_agg::slot::AggSpec;
use super::hash_agg::slot::HashAggMode;
use super::hash_agg::table::AggHashTable;
use super::hash_agg::table::GenericAggTable;
use super::hash_agg::table::GroupKeyStore;
use super::hash_agg::table::I64AggTable;
use super::hash_agg::table::I64KeyStore;
use super::hash_agg::table::KeyColReader;
use super::hash_agg::table::ResolvedKeyVec;
use super::hash_agg::table::RowKeyStore;
use super::hash_agg::table::StoredKeyCol;
use super::hash_agg::table::StringArena;
use super::hash_agg::table::Utf8AggTable;
use super::hash_agg::table::Utf8KeyStore;
use super::hash_agg::table::integral_group_key;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::SharedSlabs;
use crate::metrics::OperatorMetrics;

pub(crate) struct CoPartitionedJoinSpec {
    pub(crate) join_type: JoinType,
    pub(crate) null_equals_null: Vec<bool>,
    pub(crate) output_schema: Arc<Schema>,
    /// Output column indices read from `left_exec` output (`0..num_keys` keys, `num_keys..` aggs).
    pub(crate) left_out_cols: Vec<usize>,
    /// Output column indices read from `right_exec` output (`0..num_keys` keys, `num_keys..`
    /// aggs).
    pub(crate) right_out_cols: Vec<usize>,
    pub(crate) left_exec: Arc<HashAggExec>,
    pub(crate) right_exec: Arc<HashAggExec>,
    pub(crate) join_metrics: Arc<OperatorMetrics>,
}

struct SidePartition<K: GroupKeyStore> {
    locals: Vec<AggHashTable<K>>,
    stages: Vec<PartitionPiece>,
}

impl<K: GroupKeyStore> SidePartition<K> {
    fn is_empty(&self) -> bool {
        self.locals.is_empty() && self.stages.is_empty()
    }
}

type PartitionSlot<K> = Mutex<Option<(SidePartition<K>, SidePartition<K>)>>;

enum PreparedKind {
    I64 {
        dt: DataType,
        parts: Vec<PartitionSlot<I64KeyStore>>,
    },
    Utf8 {
        parts: Vec<PartitionSlot<Utf8KeyStore>>,
    },
    Row {
        types: Vec<DataType>,
        static_layout: Option<packed::Layout>,
        parts: Vec<PartitionSlot<RowKeyStore>>,
    },
}

pub(crate) struct CoPartitionedJoinTables {
    spec: CoPartitionedJoinSpec,
    kind: PreparedKind,
    num_partitions: usize,
    left_p1_unique_ratio: f64,
    right_p1_unique_ratio: f64,
    _left_reservations: Vec<MemoryReservation>,
    _right_reservations: Vec<MemoryReservation>,
    _split_charge: MemoryReservation,
}

struct ExtractedStates<K: GroupKeyStore> {
    locals: Vec<AggHashTable<K>>,
    per_part_stages: Vec<Vec<PartitionPiece>>,
    p1_unique_ratio: f64,
}

fn extract_side_states_i64(
    states: Vec<DriverAggState>,
    radix_partitions: usize,
) -> exn::Result<ExtractedStates<I64KeyStore>, ExecError> {
    let mut total_p1_groups = 0usize;
    let mut total_p1_rows = 0usize;
    let mut locals = Vec::new();
    let mut per_part_stages: Vec<Vec<PartitionPiece>> =
        (0..radix_partitions).map(|_| Vec::new()).collect();
    for st in states {
        match st {
            DriverAggState::Radix(mut stage) => {
                total_p1_rows = total_p1_rows.saturating_add(stage.local_rows_seen);
                if let Some(SavedLocal::I64(ts)) = stage.saved_local.take() {
                    for t in ts {
                        if t.num_groups > 0 {
                            total_p1_groups = total_p1_groups.saturating_add(t.num_groups);
                            locals.push(t);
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
                locals.push(table);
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
                        locals.push(t);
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
    Ok(ExtractedStates {
        locals,
        per_part_stages,
        p1_unique_ratio,
    })
}

fn extract_side_states_utf8(
    states: Vec<DriverAggState>,
    radix_partitions: usize,
) -> exn::Result<ExtractedStates<Utf8KeyStore>, ExecError> {
    let mut total_p1_groups = 0usize;
    let mut total_p1_rows = 0usize;
    let mut locals = Vec::new();
    let mut per_part_stages: Vec<Vec<PartitionPiece>> =
        (0..radix_partitions).map(|_| Vec::new()).collect();
    for st in states {
        match st {
            DriverAggState::Radix(mut stage) => {
                total_p1_rows = total_p1_rows.saturating_add(stage.local_rows_seen);
                if let Some(SavedLocal::Utf8(ts)) = stage.saved_local.take() {
                    for t in ts {
                        if t.num_groups > 0 {
                            total_p1_groups = total_p1_groups.saturating_add(t.num_groups);
                            locals.push(t);
                        }
                    }
                }
                for (p, piece) in stage.into_pieces() {
                    per_part_stages[p].push(piece);
                }
            }
            DriverAggState::Utf8(AdaptiveState::Local {
                table, rows_seen, ..
            }) if table.num_groups > 0 => {
                total_p1_groups = total_p1_groups.saturating_add(table.num_groups);
                total_p1_rows = total_p1_rows.saturating_add(rows_seen);
                locals.push(table);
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
                        locals.push(t);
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
    Ok(ExtractedStates {
        locals,
        per_part_stages,
        p1_unique_ratio,
    })
}

fn extract_side_states_row(
    states: Vec<DriverAggState>,
    radix_partitions: usize,
) -> exn::Result<ExtractedStates<RowKeyStore>, ExecError> {
    let mut total_p1_groups = 0usize;
    let mut total_p1_rows = 0usize;
    let mut locals = Vec::new();
    let mut per_part_stages: Vec<Vec<PartitionPiece>> =
        (0..radix_partitions).map(|_| Vec::new()).collect();
    for st in states {
        match st {
            DriverAggState::Radix(mut stage) => {
                total_p1_rows = total_p1_rows.saturating_add(stage.local_rows_seen);
                if let Some(SavedLocal::Row(ts)) = stage.saved_local.take() {
                    for t in ts {
                        if t.num_groups > 0 {
                            total_p1_groups = total_p1_groups.saturating_add(t.num_groups);
                            locals.push(t);
                        }
                    }
                }
                for (p, piece) in stage.into_pieces() {
                    per_part_stages[p].push(piece);
                }
            }
            DriverAggState::Row(AdaptiveState::Local {
                table, rows_seen, ..
            }) if table.num_groups > 0 => {
                total_p1_groups = total_p1_groups.saturating_add(table.num_groups);
                total_p1_rows = total_p1_rows.saturating_add(rows_seen);
                locals.push(table);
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
                        locals.push(t);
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
    Ok(ExtractedStates {
        locals,
        per_part_stages,
        p1_unique_ratio,
    })
}

fn split_both_sides<K: GroupKeyStore>(
    left: ExtractedStates<K>,
    right: ExtractedStates<K>,
    radix_partitions: usize,
    num_drivers: usize,
    split_charge: &mut MemoryReservation,
) -> exn::Result<Vec<PartitionSlot<K>>, ExecError> {
    let estimate_locals = |locals: &[AggHashTable<K>]| -> usize {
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
        saved.saturating_mul(2).saturating_add(fanout)
    };
    let est = estimate_locals(&left.locals).saturating_add(estimate_locals(&right.locals));
    if est > 0 {
        split_charge.try_resize(est)?;
    }
    let left_locals = split_locals_parallel(left.locals, num_drivers, radix_partitions)?;
    let right_locals = split_locals_parallel(right.locals, num_drivers, radix_partitions)?;
    if split_charge.pool().is_some() {
        let mut slabs = SharedSlabs::default();
        let bytes = left_locals
            .iter()
            .chain(right_locals.iter())
            .flatten()
            .map(|t| t.approx_memory_bytes_dedup(&mut slabs))
            .fold(0usize, usize::saturating_add);
        split_charge.resize_state(bytes.saturating_sub(slabs.values().sum()), slabs)?;
    }
    let parts = left_locals
        .into_iter()
        .zip(left.per_part_stages)
        .zip(right_locals.into_iter().zip(right.per_part_stages))
        .map(|((ll, ls), (rl, rs))| {
            Mutex::new(Some((
                SidePartition {
                    locals: ll,
                    stages: ls,
                },
                SidePartition {
                    locals: rl,
                    stages: rs,
                },
            )))
        })
        .collect();
    Ok(parts)
}

pub(crate) fn prepare_copartitioned_join(
    spec: CoPartitionedJoinSpec,
    left_parts: Vec<(DriverAggState, MemoryReservation)>,
    right_parts: Vec<(DriverAggState, MemoryReservation)>,
    radix_partitions: usize,
    num_drivers: usize,
    pool: Option<&Arc<MemoryPool>>,
) -> exn::Result<CoPartitionedJoinTables, ExecError> {
    let radix_partitions = radix_partitions.max(2).next_power_of_two();
    let key_types = spec.left_exec.key_types();
    debug_assert_eq!(key_types, spec.right_exec.key_types());

    let (left_states, left_reservations): (Vec<_>, Vec<_>) = left_parts.into_iter().unzip();
    let (right_states, right_reservations): (Vec<_>, Vec<_>) = right_parts.into_iter().unzip();
    let mut split_charge = MemoryReservation::new(pool.cloned(), "CoPartitionedJoinSplit");

    let (kind, left_p1_unique_ratio, right_p1_unique_ratio) =
        if key_types.len() == 1 && integral_group_key(&key_types[0]) {
            let dt = key_types[0].clone();
            let l = extract_side_states_i64(left_states, radix_partitions)?;
            let r = extract_side_states_i64(right_states, radix_partitions)?;
            let (lr, rr) = (l.p1_unique_ratio, r.p1_unique_ratio);
            let parts = split_both_sides(l, r, radix_partitions, num_drivers, &mut split_charge)?;
            (PreparedKind::I64 { dt, parts }, lr, rr)
        } else if key_types.len() == 1 && matches!(key_types[0], DataType::Utf8) {
            let l = extract_side_states_utf8(left_states, radix_partitions)?;
            let r = extract_side_states_utf8(right_states, radix_partitions)?;
            let (lr, rr) = (l.p1_unique_ratio, r.p1_unique_ratio);
            let parts = split_both_sides(l, r, radix_partitions, num_drivers, &mut split_charge)?;
            (PreparedKind::Utf8 { parts }, lr, rr)
        } else {
            let types = key_types.to_vec();
            let static_layout = packed::Layout::static_fixed(&types);
            let l = extract_side_states_row(left_states, radix_partitions)?;
            let r = extract_side_states_row(right_states, radix_partitions)?;
            let (lr, rr) = (l.p1_unique_ratio, r.p1_unique_ratio);
            let parts = split_both_sides(l, r, radix_partitions, num_drivers, &mut split_charge)?;
            (
                PreparedKind::Row {
                    types,
                    static_layout,
                    parts,
                },
                lr,
                rr,
            )
        };

    Ok(CoPartitionedJoinTables {
        spec,
        kind,
        num_partitions: radix_partitions,
        left_p1_unique_ratio,
        right_p1_unique_ratio,
        _left_reservations: left_reservations,
        _right_reservations: right_reservations,
        _split_charge: split_charge,
    })
}

#[expect(
    clippy::too_many_arguments,
    reason = "Finalizes one radix partition table mirroring finalize_radix_kind without emitting batches"
)]
fn finalize_side_partition<K, P, F>(
    part: SidePartition<K>,
    cfg: &K::Config,
    key_types: &[DataType],
    specs: &Arc<Vec<AggSpec>>,
    p1_unique_ratio: f64,
    pool: Option<&Arc<MemoryPool>>,
    stats: &RadixFinalizeStats,
    metrics: &OperatorMetrics,
    charge: &mut MemoryReservation,
    prepare_part: P,
    probe_piece: F,
) -> exn::Result<AggHashTable<K>, ExecError>
where
    K: GroupKeyStore,
    P: Fn(&mut AggHashTable<K>, &[PartitionPiece]),
    F: Fn(
        &mut AggHashTable<K>,
        &mut Vec<u32>,
        PartitionPiece,
    ) -> super::hash_agg::shared::StagePart,
{
    let t0 = Instant::now();
    let SidePartition { mut locals, stages } = part;
    let total_staged: usize = stages.iter().map(|s| s.part.num_rows).sum();
    let p1_raw_groups: usize = locals.iter().map(|t| t.num_groups).sum();
    let mut tbl = super::hash_agg::adaptive::take_largest(&mut locals, |table| table.num_groups)
        .unwrap_or_else(|| AggHashTable::with_config(cfg, Arc::clone(specs), 16));
    for mut other in locals {
        tbl.merge_from(&mut other, charge)?;
    }
    let cross_driver_survival = (p1_raw_groups > 0)
        .then(|| (tbl.num_groups as f64 / p1_raw_groups as f64).clamp(0.05, 1.0));
    let rehashes_before = tbl.rehash_count;
    prepare_part(&mut tbl, &stages);
    let mut gids = Vec::new();
    let entry_bytes = est_agg_entry_bytes(key_types, specs);
    let logical_entry_bytes = est_table_logical_entry_bytes(key_types, specs);
    let packed_extra = match key_types.len() {
        0..=1 => 0usize,
        2 => 8,
        _ => 16,
    };
    let speculative_entry_bytes = logical_entry_bytes
        .saturating_add(packed_extra)
        .saturating_add(key_types.len());
    let speculative_reserve_bytes = |cur_groups: usize, extra: usize| -> usize {
        let target_slots = ((cur_groups.saturating_add(extra)) * 10 / 7 + 1).next_power_of_two();
        extra
            .saturating_mul(speculative_entry_bytes)
            .saturating_add(target_slots.saturating_mul(size_of::<u32>()))
    };

    let mut seen_pieces = 0usize;
    let mut consumed_rows = 0usize;
    let mut extrapolated = false;
    let mut pieces = stages.into_iter();
    loop {
        if pool.is_some() {
            let mut slabs = SharedSlabs::default();
            let size = tbl
                .approx_memory_bytes_dedup(&mut slabs)
                .saturating_add(gids.capacity() * size_of::<u32>());
            let private = size.saturating_sub(slabs.values().sum());
            let next = pieces.as_slice().first().map_or(0, |p| p.part.num_rows);
            let private =
                private.saturating_add(next.saturating_mul(entry_bytes + size_of::<u32>()));
            charge.resize_state(private, slabs)?;
        }
        let Some(piece) = pieces.next() else {
            break;
        };
        let groups_before = tbl.num_groups;
        let n = piece.part.num_rows;
        let piece_final_stage = piece.final_stage;
        if seen_pieces == 0 {
            if !piece_final_stage {
                let full_hint = match cross_driver_survival {
                    Some(survival) if p1_unique_ratio >= 0.75 && survival >= 0.5 => {
                        ((total_staged as f64) * p1_unique_ratio * survival * 1.05)
                            .ceil()
                            .min(total_staged as f64) as usize
                    }
                    _ => 0,
                };
                if full_hint > n
                    && (pool.is_none()
                        || charge
                            .try_grow(speculative_reserve_bytes(tbl.num_groups, full_hint))
                            .is_ok())
                {
                    tbl.reserve_for_additional(full_hint);
                    extrapolated = true;
                } else {
                    let hint = ((n as f64) * p1_unique_ratio * 1.1).ceil().min(n as f64) as usize;
                    tbl.reserve_for_additional(hint);
                }
            } else if tbl.num_groups == 0 {
                let hint = (n.saturating_mul(3) / 4).min(16_384);
                if hint > 0
                    && (pool.is_none() || charge.try_grow(hint.saturating_mul(entry_bytes)).is_ok())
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
            let extra = super::hash_agg::adaptive::estimate_remaining_groups(
                tbl.num_groups - groups_before,
                n,
                total_staged.saturating_sub(consumed_rows),
            );
            if extra > 0
                && (pool.is_none()
                    || charge
                        .try_grow(speculative_reserve_bytes(tbl.num_groups, extra))
                        .is_ok())
            {
                tbl.reserve_for_additional(extra);
            }
        }
        seen_pieces += 1;
    }
    stats.record_partition(
        tbl.rehash_count.saturating_sub(rehashes_before),
        tbl.approx_memory_bytes(),
    );
    metrics.add_rows_out(tbl.num_groups as u64);
    metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
    Ok(tbl)
}

fn gather_stored_key_col(
    col: &StoredKeyCol,
    gids: &[u32],
    backing: &Arc<Vec<StringBuffer>>,
) -> exn::Result<Vector, ExecError> {
    let len = gids.len();
    if len == 0 {
        return col.emit_slice(0, 0, backing);
    }
    let first = gids[0] as usize;
    let last = gids[len - 1] as usize;
    let is_contiguous = last >= first
        && last - first + 1 == len
        && gids
            .iter()
            .enumerate()
            .all(|(i, &g)| g as usize == first + i);
    if is_contiguous {
        return col.emit_slice(first, len, backing);
    }

    Ok(match col {
        StoredKeyCol::Fixed { values, .. } => {
            let (raw, valid) = values.view();
            let nulls = valid.and_then(|bm| {
                let mut out = MutableBitmap::with_capacity(len);
                let mut any_null = false;
                for &g in gids {
                    let is_set = bm.is_set(g as usize);
                    any_null |= !is_set;
                    out.push(is_set);
                }
                any_null.then(|| out.freeze())
            });
            macro_rules! gather_prim {
                ($slice:expr, $variant:ident) => {{
                    let mut out = MutableBuffer::with_capacity(len);
                    for &g in gids {
                        out.push($slice[g as usize]);
                    }
                    Vector::Flat(FlatVector::$variant {
                        values: out.freeze(),
                        nulls,
                    })
                }};
            }
            match raw {
                FixedColumnRef::Null => Vector::new_null(DataType::Null, len),
                FixedColumnRef::Boolean(bm) => {
                    let mut out = MutableBitmap::with_capacity(len);
                    for &g in gids {
                        out.push(bm.is_set(g as usize));
                    }
                    Vector::Flat(FlatVector::Boolean {
                        values: out.freeze(),
                        nulls,
                        len,
                    })
                }
                FixedColumnRef::Int8(s) => gather_prim!(s, Int8),
                FixedColumnRef::Int16(s) => gather_prim!(s, Int16),
                FixedColumnRef::Int32(s) => gather_prim!(s, Int32),
                FixedColumnRef::Int64(s) => gather_prim!(s, Int64),
                FixedColumnRef::UInt8(s) => gather_prim!(s, UInt8),
                FixedColumnRef::UInt16(s) => gather_prim!(s, UInt16),
                FixedColumnRef::UInt32(s) => gather_prim!(s, UInt32),
                FixedColumnRef::UInt64(s) => gather_prim!(s, UInt64),
                FixedColumnRef::Float32(s) => gather_prim!(s, Float32),
                FixedColumnRef::Float64(s) => gather_prim!(s, Float64),
                FixedColumnRef::Date32(s) => gather_prim!(s, Date32),
                FixedColumnRef::TimestampMicros(s) => gather_prim!(s, TimestampMicros),
                FixedColumnRef::Decimal(s) => {
                    let DataType::Decimal(precision, scale) =
                        col.emit_slice(0, 0, backing)?.data_type()
                    else {
                        unreachable!()
                    };
                    let mut out = MutableBuffer::with_capacity(len);
                    for &g in gids {
                        out.push(s[g as usize]);
                    }
                    Vector::Flat(FlatVector::Decimal128 {
                        values: out.freeze(),
                        precision,
                        scale,
                        nulls,
                    })
                }
            }
        }
        StoredKeyCol::Bytes {
            dt,
            views,
            nulls,
            has_null,
            ..
        } => {
            let out_nulls = if *has_null {
                let mut bm = MutableBitmap::with_capacity(len);
                let mut any_null = false;
                for &g in gids {
                    let valid = nulls[g as usize] == 0;
                    any_null |= !valid;
                    bm.push(valid);
                }
                any_null.then(|| bm.freeze())
            } else {
                None
            };
            let buffers = Arc::clone(backing);
            if *dt == DataType::Variant {
                let mut builder = VariantVectorBuilder::with_capacity(len);
                for (row, &g) in gids.iter().enumerate() {
                    if out_nulls.as_ref().is_some_and(|b| !b.is_set(row)) {
                        builder.append_null();
                    } else {
                        builder
                            .try_append_variant_bytes(views[g as usize].as_bytes(&buffers))
                            .map_err(ExecError::from_vector)?;
                    }
                }
                Vector::Flat(builder.try_finish().map_err(ExecError::from_vector)?)
            } else if *dt == DataType::Binary {
                let mut out = MutableBuffer::with_capacity(len);
                for &g in gids {
                    out.push(BinaryView(views[g as usize]));
                }
                Vector::Flat(FlatVector::Binary {
                    views: out.freeze(),
                    buffers,
                    nulls: out_nulls,
                })
            } else {
                let mut out = MutableBuffer::with_capacity(len);
                for &g in gids {
                    out.push(views[g as usize]);
                }
                Vector::Flat(FlatVector::Utf8 {
                    views: out.freeze(),
                    buffers,
                    nulls: out_nulls,
                })
            }
        }
    })
}

struct TableEmitter<K: GroupKeyStore> {
    table: AggHashTable<K>,
    backing: K::EmitBacking,
    num_keys: usize,
    acc_cols: Option<Vec<Vector>>,
}

impl<K: GroupKeyStore> TableEmitter<K> {
    pub fn new(
        mut table: AggHashTable<K>,
        num_keys: usize,
        needs_aggs: bool,
    ) -> exn::Result<Self, ExecError> {
        let backing = table.keys.prepare_emit();
        let acc_cols = if needs_aggs && table.num_groups > 0 {
            Some(
                table
                    .accs
                    .emit_columns(0, table.num_groups, HashAggMode::Single)?,
            )
        } else {
            None
        };
        Ok(Self {
            table,
            backing,
            num_keys,
            acc_cols,
        })
    }

    fn emit_agg_col(&self, agg_idx: usize, gids: &[u32]) -> Vector {
        let col = &self
            .acc_cols
            .as_ref()
            .expect("aggregate columns emitted when projected")[agg_idx];
        let len = gids.len();
        if len == 0 {
            return col.slice(0, 0);
        }
        let first = gids[0] as usize;
        let last = gids[len - 1] as usize;
        let is_contiguous = last >= first
            && last - first + 1 == len
            && gids
                .iter()
                .enumerate()
                .all(|(i, &g)| g as usize == first + i);
        if is_contiguous {
            col.slice(first, len)
        } else {
            col.take(gids)
        }
    }
}

trait EmitKeyColumn: GroupKeyStore {
    fn emit_key_col(
        &self,
        col_idx: usize,
        gids: &[u32],
        backing: &Self::EmitBacking,
    ) -> exn::Result<Vector, ExecError>;
}

impl EmitKeyColumn for I64KeyStore {
    fn emit_key_col(
        &self,
        _col_idx: usize,
        gids: &[u32],
        backing: &(),
    ) -> exn::Result<Vector, ExecError> {
        let len = gids.len();
        if len == 0 {
            return Ok(self.emit_keys(0, 0, backing)?[0].clone());
        }
        let first = gids[0] as usize;
        let last = gids[len - 1] as usize;
        let is_contiguous = last >= first
            && last - first + 1 == len
            && gids
                .iter()
                .enumerate()
                .all(|(i, &g)| g as usize == first + i);
        if is_contiguous {
            return Ok(self.emit_keys(first, len, backing)?[0].clone());
        }
        let dt = self.config();
        let null_g = self.null_group();
        let nulls = null_g.and_then(|ng| {
            let mut bm = MutableBitmap::with_capacity(len);
            let mut any_null = false;
            for &g in gids {
                let valid = g != ng;
                any_null |= !valid;
                bm.push(valid);
            }
            any_null.then(|| bm.freeze())
        });
        macro_rules! gather_int {
            ($ty:ty, $variant:ident) => {{
                let mut out = MutableBuffer::<$ty>::with_capacity(len);
                for &g in gids {
                    out.push(self.keys[g as usize] as $ty);
                }
                Vector::Flat(FlatVector::$variant {
                    values: out.freeze(),
                    nulls,
                })
            }};
        }
        Ok(match dt {
            DataType::Int8 => gather_int!(i8, Int8),
            DataType::Int16 => gather_int!(i16, Int16),
            DataType::Int32 => gather_int!(i32, Int32),
            DataType::Int64 => gather_int!(i64, Int64),
            DataType::UInt8 => gather_int!(u8, UInt8),
            DataType::UInt16 => gather_int!(u16, UInt16),
            DataType::UInt32 => gather_int!(u32, UInt32),
            DataType::UInt64 => gather_int!(u64, UInt64),
            DataType::Date32 => gather_int!(i32, Date32),
            DataType::TimestampMicros => gather_int!(i64, TimestampMicros),
            _ => unreachable!("non-integral key in I64KeyStore"),
        })
    }
}

impl EmitKeyColumn for Utf8KeyStore {
    fn emit_key_col(
        &self,
        _col_idx: usize,
        gids: &[u32],
        backing: &Arc<Vec<StringBuffer>>,
    ) -> exn::Result<Vector, ExecError> {
        let len = gids.len();
        if len == 0 {
            return Ok(Vector::Flat(FlatVector::Utf8 {
                views: AlignedBuffer::from_slice(&[]),
                buffers: Arc::clone(backing),
                nulls: None,
            }));
        }
        let null_g = self.null_group();
        let nulls = null_g.and_then(|ng| {
            let mut bm = MutableBitmap::with_capacity(len);
            let mut any_null = false;
            for &g in gids {
                let valid = g != ng;
                any_null |= !valid;
                bm.push(valid);
            }
            any_null.then(|| bm.freeze())
        });
        let mut out = MutableBuffer::<StringView>::with_capacity(len);
        for &g in gids {
            out.push(self.views[g as usize]);
        }
        Ok(Vector::Flat(FlatVector::Utf8 {
            views: out.freeze(),
            buffers: Arc::clone(backing),
            nulls,
        }))
    }
}

impl EmitKeyColumn for RowKeyStore {
    fn emit_key_col(
        &self,
        col_idx: usize,
        gids: &[u32],
        backing: &Vec<Arc<Vec<StringBuffer>>>,
    ) -> exn::Result<Vector, ExecError> {
        gather_stored_key_col(&self.key_cols[col_idx], gids, &backing[col_idx])
    }
}

impl<K: EmitKeyColumn> TableEmitter<K> {
    pub fn emit_columns(
        &self,
        out_cols: &[usize],
        gids: &[u32],
    ) -> exn::Result<Vec<Vector>, ExecError> {
        out_cols
            .iter()
            .map(|&col| {
                if col < self.num_keys {
                    self.table.keys.emit_key_col(col, gids, &self.backing)
                } else {
                    Ok(self.emit_agg_col(col - self.num_keys, gids))
                }
            })
            .collect()
    }
}

#[inline]
fn find_i64_match(
    right: &I64AggTable,
    left: &I64AggTable,
    lg: usize,
    null_eq: bool,
) -> Option<usize> {
    if left.keys.null_group() == Some(lg as u32) {
        return if null_eq {
            right.keys.null_group().map(|g| g as usize)
        } else {
            None
        };
    }
    let key = left.keys.keys[lg];
    if !right.keys.index.is_empty()
        && let Some(&g) = right.keys.index.get(right.keys.index_slot(key))
    {
        return (g != u32::MAX).then_some(g as usize);
    }
    if right.num_groups == 0 {
        return None;
    }
    let hash = goose_ir::hash::hash_u64(key as u64);
    let mask = right.slots.len() - 1;
    let slot_key = AggHashTable::<I64KeyStore>::slot_key(hash);
    let (ids, tag) = AggHashTable::<I64KeyStore>::slot_bits(mask, slot_key);
    let mut slot = slot_key as usize & mask;
    loop {
        let entry = right.slots[slot];
        if entry == u32::MAX {
            return None;
        }
        let rg = (entry & ids) as usize;
        if entry & !ids == tag && right.keys.keys[rg] == key {
            return Some(rg);
        }
        slot = (slot + 1) & mask;
    }
}

#[inline]
fn find_utf8_match(
    right: &Utf8AggTable,
    right_bufs: &[StringBuffer],
    left: &Utf8AggTable,
    left_bufs: &[StringBuffer],
    lg: usize,
    null_eq: bool,
) -> Option<usize> {
    if left.keys.null_group() == Some(lg as u32) {
        return if null_eq {
            right.keys.null_group().map(|g| g as usize)
        } else {
            None
        };
    }
    if right.num_groups == 0 {
        return None;
    }
    let hash = left.hashes[lg];
    let sb = left.keys.views[lg];
    let mask = right.slots.len() - 1;
    let slot_key = AggHashTable::<Utf8KeyStore>::slot_key(hash);
    let (ids, tag) = AggHashTable::<Utf8KeyStore>::slot_bits(mask, slot_key);
    let mut slot = slot_key as usize & mask;
    loop {
        let entry = right.slots[slot];
        if entry == u32::MAX {
            return None;
        }
        let rg = (entry & ids) as usize;
        if entry & !ids == tag && right.hashes[rg] == hash {
            let sa = right.keys.views[rg];
            if sa.len == sb.len && sa.prefix_bytes() == sb.prefix_bytes() {
                let eq = if sa.is_inline() {
                    sa.eq_inline(&sb)
                } else {
                    let a = sa.as_bytes(right_bufs);
                    let b = sb.as_bytes(left_bufs);
                    a.as_ptr() == b.as_ptr() || a == b
                };
                if eq {
                    return Some(rg);
                }
            }
        }
        slot = (slot + 1) & mask;
    }
}

enum RowProbeMode<'a> {
    PackedSmall {
        left: &'a [u64],
        right: &'a [u64],
    },
    PackedGeneral {
        left: &'a packed::Packed,
        right: &'a packed::Packed,
    },
    Columns,
}

impl<'a> RowProbeMode<'a> {
    pub fn new(left: &'a GenericAggTable, right: &'a GenericAggTable) -> Self {
        if let (Some(lp), Some(rp)) = (left.keys.packed.as_ref(), right.keys.packed.as_ref())
            && lp.compatible(rp)
            && lp.len() == left.num_groups
            && rp.len() == right.num_groups
        {
            if let (Some(lw), Some(rw)) = (lp.small_words(), rp.small_words()) {
                return Self::PackedSmall {
                    left: lw,
                    right: rw,
                };
            }
            return Self::PackedGeneral {
                left: lp,
                right: rp,
            };
        }
        Self::Columns
    }

    #[inline(always)]
    fn find(
        &self,
        right_em: &TableEmitter<RowKeyStore>,
        left_em: &TableEmitter<RowKeyStore>,
        lg: usize,
        check_nulls: bool,
        null_equals_null: &[bool],
    ) -> Option<usize> {
        let right = &right_em.table;
        let left = &left_em.table;
        let right_bufs = &right_em.backing;
        let left_bufs = &left_em.backing;
        if check_nulls {
            for (i, col) in left.keys.key_cols.iter().enumerate() {
                let neq = null_equals_null.get(i).copied().unwrap_or(false);
                if !neq && col.is_null(lg) {
                    return None;
                }
            }
        }
        if right.num_groups == 0 {
            return None;
        }
        let hash = left.hashes[lg];
        let mask = right.slots.len() - 1;
        let slot_key = AggHashTable::<RowKeyStore>::slot_key(hash);
        let (ids, tag) = AggHashTable::<RowKeyStore>::slot_bits(mask, slot_key);
        let mut slot = slot_key as usize & mask;
        match self {
            Self::PackedSmall {
                left: lw,
                right: rw,
            } => {
                let target = lw[lg];
                loop {
                    let entry = right.slots[slot];
                    if entry == u32::MAX {
                        return None;
                    }
                    let rg = (entry & ids) as usize;
                    if entry & !ids == tag && right.hashes[rg] == hash && rw[rg] == target {
                        return Some(rg);
                    }
                    slot = (slot + 1) & mask;
                }
            }
            Self::PackedGeneral {
                left: lp,
                right: rp,
            } => loop {
                let entry = right.slots[slot];
                if entry == u32::MAX {
                    return None;
                }
                let rg = (entry & ids) as usize;
                if entry & !ids == tag && right.hashes[rg] == hash && rp.equal(rg, lp, lg) {
                    return Some(rg);
                }
                slot = (slot + 1) & mask;
            },
            Self::Columns => loop {
                let entry = right.slots[slot];
                if entry == u32::MAX {
                    return None;
                }
                let rg = (entry & ids) as usize;
                if entry & !ids == tag
                    && right.hashes[rg] == hash
                    && right.keys.compare_order.iter().all(|&i| {
                        right.keys.key_cols[i].eq_emitted(
                            rg,
                            &right_bufs[i],
                            &left.keys.key_cols[i],
                            lg,
                            &left_bufs[i],
                        )
                    })
                {
                    return Some(rg);
                }
                slot = (slot + 1) & mask;
            },
        }
    }
}

fn null_columns_for_slice(
    schema: &Schema,
    range: std::ops::Range<usize>,
    len: usize,
) -> Vec<Vector> {
    schema.fields[range]
        .iter()
        .map(|f| Vector::new_null(f.data_type.clone(), len))
        .collect()
}

fn emit_join_tables<K, P>(
    spec: &CoPartitionedJoinSpec,
    left_tbl: Option<AggHashTable<K>>,
    right_tbl: Option<AggHashTable<K>>,
    batch_size: usize,
    cancel: &dyn Fn() -> exn::Result<(), ExecError>,
    emit: &mut dyn FnMut(RowVector) -> exn::Result<(), ExecError>,
    probe_partition: P,
) -> exn::Result<(), ExecError>
where
    K: EmitKeyColumn,
    P: FnOnce(
        &TableEmitter<K>,
        &TableEmitter<K>,
        &mut dyn FnMut(usize, Option<usize>) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError>,
{
    let join_type = spec.join_type;
    let num_keys = spec.left_exec.key_types().len();
    let left_count = spec.left_out_cols.len();
    let right_count = spec.right_out_cols.len();
    let left_needs_aggs = spec.left_out_cols.iter().any(|&c| c >= num_keys);
    let right_needs_aggs = spec.right_out_cols.iter().any(|&c| c >= num_keys);
    let bs = batch_size.max(1);

    let t0 = Instant::now();
    let mut rows_in = 0u64;
    let mut rows_out = 0u64;
    let mut batches_out = 0u64;

    let mut send_batch = |batch: RowVector| -> exn::Result<(), ExecError> {
        let n = batch.active_rows() as u64;
        if n == 0 {
            return Ok(());
        }
        rows_out += n;
        batches_out += 1;
        emit(batch)
    };

    match (left_tbl, right_tbl) {
        (None, None) => return Ok(()),
        (Some(lt), None) => {
            rows_in += lt.num_groups as u64;
            if !matches!(
                join_type,
                JoinType::Left | JoinType::Full | JoinType::LeftAnti
            ) || lt.num_groups == 0
            {
                spec.join_metrics.add_rows_in(rows_in);
                spec.join_metrics
                    .add_wall_ns(t0.elapsed().as_nanos() as u64);
                return Ok(());
            }
            let left_em = TableEmitter::new(lt, num_keys, left_needs_aggs)?;
            let mut gids = Vec::with_capacity(bs);
            let mut start = 0usize;
            while start < left_em.table.num_groups {
                cancel()?;
                let end = (start + bs).min(left_em.table.num_groups);
                gids.clear();
                gids.extend((start as u32)..(end as u32));
                let mut cols = left_em.emit_columns(&spec.left_out_cols, &gids)?;
                if right_count > 0 {
                    cols.extend(null_columns_for_slice(
                        &spec.output_schema,
                        left_count..left_count + right_count,
                        gids.len(),
                    ));
                }
                let batch =
                    RowVector::new_with_rows(Arc::clone(&spec.output_schema), cols, gids.len())
                        .map_err(ExecError::from_vector)?;
                send_batch(batch)?;
                start = end;
            }
        }
        (None, Some(rt)) => {
            rows_in += rt.num_groups as u64;
            if !matches!(join_type, JoinType::Right | JoinType::Full) || rt.num_groups == 0 {
                spec.join_metrics.add_rows_in(rows_in);
                spec.join_metrics
                    .add_wall_ns(t0.elapsed().as_nanos() as u64);
                return Ok(());
            }
            let right_em = TableEmitter::new(rt, num_keys, right_needs_aggs)?;
            let mut gids = Vec::with_capacity(bs);
            let mut start = 0usize;
            while start < right_em.table.num_groups {
                cancel()?;
                let end = (start + bs).min(right_em.table.num_groups);
                gids.clear();
                gids.extend((start as u32)..(end as u32));
                let mut cols = if left_count > 0 {
                    null_columns_for_slice(&spec.output_schema, 0..left_count, gids.len())
                } else {
                    Vec::new()
                };
                cols.extend(right_em.emit_columns(&spec.right_out_cols, &gids)?);
                let batch =
                    RowVector::new_with_rows(Arc::clone(&spec.output_schema), cols, gids.len())
                        .map_err(ExecError::from_vector)?;
                send_batch(batch)?;
                start = end;
            }
        }
        (Some(lt), Some(rt)) => {
            rows_in += (lt.num_groups + rt.num_groups) as u64;
            let track_right = matches!(
                join_type,
                JoinType::Right | JoinType::Full | JoinType::RightSemi
            );
            let mut matched_right = if track_right {
                vec![0u64; rt.num_groups.div_ceil(64)]
            } else {
                Vec::new()
            };

            let left_em = TableEmitter::new(lt, num_keys, left_needs_aggs)?;
            let right_em = TableEmitter::new(rt, num_keys, right_needs_aggs)?;

            let mut matched_l: Vec<u32> = Vec::with_capacity(bs);
            let mut matched_r: Vec<u32> = Vec::with_capacity(bs);
            let mut left_only: Vec<u32> = Vec::with_capacity(bs);

            let flush_matched = |ml: &mut Vec<u32>,
                                 mr: &mut Vec<u32>,
                                 send: &mut dyn FnMut(RowVector) -> exn::Result<(), ExecError>|
             -> exn::Result<(), ExecError> {
                if ml.is_empty() {
                    return Ok(());
                }
                let len = ml.len();
                let mut cols = left_em.emit_columns(&spec.left_out_cols, ml)?;
                cols.extend(right_em.emit_columns(&spec.right_out_cols, mr)?);
                ml.clear();
                mr.clear();
                let batch = RowVector::new_with_rows(Arc::clone(&spec.output_schema), cols, len)
                    .map_err(ExecError::from_vector)?;
                send(batch)
            };

            let flush_left_only =
                |lo: &mut Vec<u32>,
                 send: &mut dyn FnMut(RowVector) -> exn::Result<(), ExecError>|
                 -> exn::Result<(), ExecError> {
                    if lo.is_empty() {
                        return Ok(());
                    }
                    let len = lo.len();
                    let mut cols = left_em.emit_columns(&spec.left_out_cols, lo)?;
                    if right_count > 0 {
                        cols.extend(null_columns_for_slice(
                            &spec.output_schema,
                            left_count..left_count + right_count,
                            len,
                        ));
                    }
                    lo.clear();
                    let batch =
                        RowVector::new_with_rows(Arc::clone(&spec.output_schema), cols, len)
                            .map_err(ExecError::from_vector)?;
                    send(batch)
                };

            probe_partition(&right_em, &left_em, &mut |lg, hit| {
                if lg & 0x3FFF == 0 {
                    cancel()?;
                }
                match hit {
                    Some(rg) => {
                        if track_right {
                            matched_right[rg >> 6] |= 1u64 << (rg & 63);
                        }
                        match join_type {
                            JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => {
                                matched_l.push(lg as u32);
                                matched_r.push(rg as u32);
                                if matched_l.len() == bs {
                                    flush_matched(&mut matched_l, &mut matched_r, &mut send_batch)?;
                                }
                            }
                            JoinType::LeftSemi => {
                                left_only.push(lg as u32);
                                if left_only.len() == bs {
                                    flush_left_only(&mut left_only, &mut send_batch)?;
                                }
                            }
                            JoinType::LeftAnti | JoinType::RightSemi => {}
                            _ => unreachable!(),
                        }
                    }
                    None => {
                        if matches!(
                            join_type,
                            JoinType::Left | JoinType::Full | JoinType::LeftAnti
                        ) {
                            left_only.push(lg as u32);
                            if left_only.len() == bs {
                                flush_left_only(&mut left_only, &mut send_batch)?;
                            }
                        }
                    }
                }
                Ok(())
            })?;
            flush_matched(&mut matched_l, &mut matched_r, &mut send_batch)?;
            flush_left_only(&mut left_only, &mut send_batch)?;

            if track_right {
                let want_matched = join_type == JoinType::RightSemi;
                let mut right_emit: Vec<u32> = Vec::with_capacity(bs);
                let flush_right_only =
                    |ro: &mut Vec<u32>,
                     send: &mut dyn FnMut(RowVector) -> exn::Result<(), ExecError>|
                     -> exn::Result<(), ExecError> {
                        if ro.is_empty() {
                            return Ok(());
                        }
                        let len = ro.len();
                        let mut cols = if left_count > 0 {
                            null_columns_for_slice(&spec.output_schema, 0..left_count, len)
                        } else {
                            Vec::new()
                        };
                        cols.extend(right_em.emit_columns(&spec.right_out_cols, ro)?);
                        ro.clear();
                        let batch =
                            RowVector::new_with_rows(Arc::clone(&spec.output_schema), cols, len)
                                .map_err(ExecError::from_vector)?;
                        send(batch)
                    };
                for rg in 0..right_em.table.num_groups {
                    if rg & 0x3FFF == 0 {
                        cancel()?;
                    }
                    let is_matched = ((matched_right[rg >> 6] >> (rg & 63)) & 1) != 0;
                    if is_matched == want_matched {
                        right_emit.push(rg as u32);
                        if right_emit.len() == bs {
                            flush_right_only(&mut right_emit, &mut send_batch)?;
                        }
                    }
                }
                flush_right_only(&mut right_emit, &mut send_batch)?;
            }
        }
    }

    spec.join_metrics.add_rows_in(rows_in);
    spec.join_metrics.add_rows_out(rows_out);
    spec.join_metrics.add_batches_out(batches_out);
    spec.join_metrics
        .add_wall_ns(t0.elapsed().as_nanos() as u64);
    Ok(())
}

impl CoPartitionedJoinTables {
    pub(crate) fn num_partitions(&self) -> usize {
        self.num_partitions
    }

    pub(crate) fn join_metrics(&self) -> &Arc<OperatorMetrics> {
        &self.spec.join_metrics
    }

    pub(crate) fn left_exec(&self) -> &Arc<HashAggExec> {
        &self.spec.left_exec
    }

    pub(crate) fn right_exec(&self) -> &Arc<HashAggExec> {
        &self.spec.right_exec
    }

    pub(crate) fn push_partition(
        &self,
        part_idx: usize,
        batch_size: usize,
        pool: Option<&Arc<MemoryPool>>,
        cancel: &dyn Fn() -> exn::Result<(), ExecError>,
        emit: &mut dyn FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        cancel()?;
        let jt = self.spec.join_type;
        let left_key_types = self.spec.left_exec.key_types();
        let right_key_types = self.spec.right_exec.key_types();
        let headroom = || StringArena::headroom(pool.map(Arc::as_ref));

        match &self.kind {
            PreparedKind::I64 { dt, parts } => {
                let Some((l_part, r_part)) = parts[part_idx].lock().take() else {
                    return Ok(());
                };
                if l_part.is_empty() && r_part.is_empty() {
                    return Ok(());
                }
                if l_part.is_empty() && !matches!(jt, JoinType::Right | JoinType::Full) {
                    return Ok(());
                }
                if r_part.is_empty()
                    && !matches!(jt, JoinType::Left | JoinType::Full | JoinType::LeftAnti)
                {
                    return Ok(());
                }
                let mut l_charge = MemoryReservation::new(pool.cloned(), "CoPartAggLeft");
                let mut r_charge = MemoryReservation::new(pool.cloned(), "CoPartAggRight");
                let probe_i64 =
                    |tbl: &mut I64AggTable, gids: &mut Vec<u32>, mut piece: PartitionPiece| {
                        let key_vec = piece.part.key_cols.remove(0).into_vector(None);
                        let Vector::Flat(flat) = &key_vec else {
                            unreachable!()
                        };
                        tbl.probe_integer_batch(flat, None, &[], gids);
                        piece.part
                    };
                let right_tbl = if r_part.is_empty() {
                    None
                } else {
                    Some(finalize_side_partition(
                        r_part,
                        dt,
                        right_key_types,
                        &self.spec.right_exec.agg_specs,
                        self.right_p1_unique_ratio,
                        pool,
                        self.spec.right_exec.radix_finalize_stats(),
                        &self.spec.right_exec.metrics,
                        &mut r_charge,
                        |_, _| {},
                        probe_i64,
                    )?)
                };
                let left_tbl = if l_part.is_empty() {
                    None
                } else {
                    Some(finalize_side_partition(
                        l_part,
                        dt,
                        left_key_types,
                        &self.spec.left_exec.agg_specs,
                        self.left_p1_unique_ratio,
                        pool,
                        self.spec.left_exec.radix_finalize_stats(),
                        &self.spec.left_exec.metrics,
                        &mut l_charge,
                        |_, _| {},
                        probe_i64,
                    )?)
                };
                let null_eq = self.spec.null_equals_null.first().copied().unwrap_or(false);
                emit_join_tables(
                    &self.spec,
                    left_tbl,
                    right_tbl,
                    batch_size,
                    cancel,
                    emit,
                    |r, l, on_row| {
                        for lg in 0..l.table.num_groups {
                            on_row(lg, find_i64_match(&r.table, &l.table, lg, null_eq))?;
                        }
                        Ok(())
                    },
                )
            }
            PreparedKind::Utf8 { parts } => {
                let Some((l_part, r_part)) = parts[part_idx].lock().take() else {
                    return Ok(());
                };
                if l_part.is_empty() && r_part.is_empty() {
                    return Ok(());
                }
                if l_part.is_empty() && !matches!(jt, JoinType::Right | JoinType::Full) {
                    return Ok(());
                }
                if r_part.is_empty()
                    && !matches!(jt, JoinType::Left | JoinType::Full | JoinType::LeftAnti)
                {
                    return Ok(());
                }
                let mut l_charge = MemoryReservation::new(pool.cloned(), "CoPartAggLeft");
                let mut r_charge = MemoryReservation::new(pool.cloned(), "CoPartAggRight");
                let probe_utf8 =
                    |tbl: &mut Utf8AggTable, gids: &mut Vec<u32>, mut piece: PartitionPiece| {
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
                            &hashes,
                            None,
                            true,
                            headroom(),
                            self.num_partitions,
                            gids,
                        );
                        piece.part
                    };
                let right_tbl = if r_part.is_empty() {
                    None
                } else {
                    Some(finalize_side_partition(
                        r_part,
                        &(),
                        right_key_types,
                        &self.spec.right_exec.agg_specs,
                        self.right_p1_unique_ratio,
                        pool,
                        self.spec.right_exec.radix_finalize_stats(),
                        &self.spec.right_exec.metrics,
                        &mut r_charge,
                        |tbl, stages| {
                            pre_adopt_partition_utf8_slabs(
                                &mut tbl.keys.arena,
                                stages,
                                0,
                                headroom(),
                            )
                        },
                        probe_utf8,
                    )?)
                };
                let left_tbl = if l_part.is_empty() {
                    None
                } else {
                    Some(finalize_side_partition(
                        l_part,
                        &(),
                        left_key_types,
                        &self.spec.left_exec.agg_specs,
                        self.left_p1_unique_ratio,
                        pool,
                        self.spec.left_exec.radix_finalize_stats(),
                        &self.spec.left_exec.metrics,
                        &mut l_charge,
                        |tbl, stages| {
                            pre_adopt_partition_utf8_slabs(
                                &mut tbl.keys.arena,
                                stages,
                                0,
                                headroom(),
                            )
                        },
                        probe_utf8,
                    )?)
                };
                let null_eq = self.spec.null_equals_null.first().copied().unwrap_or(false);
                emit_join_tables(
                    &self.spec,
                    left_tbl,
                    right_tbl,
                    batch_size,
                    cancel,
                    emit,
                    |r, l, on_row| {
                        for lg in 0..l.table.num_groups {
                            on_row(
                                lg,
                                find_utf8_match(
                                    &r.table, &r.backing, &l.table, &l.backing, lg, null_eq,
                                ),
                            )?;
                        }
                        Ok(())
                    },
                )
            }
            PreparedKind::Row {
                types,
                static_layout,
                parts,
            } => {
                let Some((l_part, r_part)) = parts[part_idx].lock().take() else {
                    return Ok(());
                };
                if l_part.is_empty() && r_part.is_empty() {
                    return Ok(());
                }
                if l_part.is_empty() && !matches!(jt, JoinType::Right | JoinType::Full) {
                    return Ok(());
                }
                if r_part.is_empty()
                    && !matches!(jt, JoinType::Left | JoinType::Full | JoinType::LeftAnti)
                {
                    return Ok(());
                }
                let mut l_charge = MemoryReservation::new(pool.cloned(), "CoPartAggLeft");
                let mut r_charge = MemoryReservation::new(pool.cloned(), "CoPartAggRight");
                let prepare_row = |tbl: &mut GenericAggTable, stages: &[PartitionPiece]| {
                    if tbl.num_groups == 0
                        && tbl.keys.packed.is_none()
                        && let Some(layout) = static_layout.as_ref()
                    {
                        tbl.keys.packed = Some(packed::Packed::empty_static(layout.clone()));
                    }
                    for (ci, col) in tbl.keys.key_cols.iter_mut().enumerate() {
                        if let StoredKeyCol::Bytes { arena, .. } = col {
                            pre_adopt_partition_utf8_slabs(arena, stages, ci, headroom());
                        }
                    }
                };
                let probe_row = |tbl: &mut GenericAggTable,
                                 gids: &mut Vec<u32>,
                                 mut piece: PartitionPiece| {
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
                };
                let right_tbl = if r_part.is_empty() {
                    None
                } else {
                    Some(finalize_side_partition(
                        r_part,
                        types,
                        right_key_types,
                        &self.spec.right_exec.agg_specs,
                        self.right_p1_unique_ratio,
                        pool,
                        self.spec.right_exec.radix_finalize_stats(),
                        &self.spec.right_exec.metrics,
                        &mut r_charge,
                        prepare_row,
                        probe_row,
                    )?)
                };
                let left_tbl = if l_part.is_empty() {
                    None
                } else {
                    Some(finalize_side_partition(
                        l_part,
                        types,
                        left_key_types,
                        &self.spec.left_exec.agg_specs,
                        self.left_p1_unique_ratio,
                        pool,
                        self.spec.left_exec.radix_finalize_stats(),
                        &self.spec.left_exec.metrics,
                        &mut l_charge,
                        prepare_row,
                        probe_row,
                    )?)
                };
                let check_nulls = left_tbl.as_ref().is_some_and(|lt| {
                    lt.keys.key_cols.iter().enumerate().any(|(i, col)| {
                        let neq = self.spec.null_equals_null.get(i).copied().unwrap_or(false);
                        !neq && col.has_nulls()
                    })
                });
                let neq = &self.spec.null_equals_null;
                emit_join_tables(
                    &self.spec,
                    left_tbl,
                    right_tbl,
                    batch_size,
                    cancel,
                    emit,
                    |r, l, on_row| {
                        let mode = RowProbeMode::new(&l.table, &r.table);
                        for lg in 0..l.table.num_groups {
                            let hit = mode.find(r, l, lg, check_nulls, neq);
                            on_row(lg, hit)?;
                        }
                        Ok(())
                    },
                )
            }
        }
    }
}
