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

//! Radix state extraction and per-partition finalization for co-partitioned aggregate joins.

use std::sync::Arc;

use goose_ir::DataType;
use goose_vector::BinaryView;
use goose_vector::FixedColumnRef;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::StringBuffer;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;
use parking_lot::Mutex;

use super::super::hash_agg::adaptive::AdaptiveState;
use super::super::hash_agg::adaptive::DriverAggState;
use super::super::hash_agg::packed;
use super::super::hash_agg::shared::PartitionPiece;
use super::super::hash_agg::shared::RadixPartitionSpec;
use super::super::hash_agg::shared::SavedLocal;
use super::super::hash_agg::shared::merge_radix_partition;
use super::super::hash_agg::shared::split_locals_parallel;
use super::super::hash_agg::table::AggHashTable;
use super::super::hash_agg::table::GroupKeyStore;
use super::super::hash_agg::table::I64KeyStore;
use super::super::hash_agg::table::RowKeyStore;
use super::super::hash_agg::table::StoredKeyCol;
use super::super::hash_agg::table::Utf8KeyStore;
use super::super::hash_agg::table::integral_group_key;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::SharedSlabs;
use crate::metrics::OperatorMetrics;
use crate::operators::copartition_join::CoPartitionedJoinSpec;
use crate::operators::copartition_join::CoPartitionedJoinTables;
use crate::operators::copartition_join::PartitionSlot;
use crate::operators::copartition_join::PreparedKind;
use crate::operators::copartition_join::SidePartition;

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

pub(super) struct SideFinalizeCtx<'a> {
    pub(super) spec: RadixPartitionSpec<'a>,
    pub(super) metrics: &'a OperatorMetrics,
}

pub(super) fn finalize_side_partition<K, P, F>(
    part: SidePartition<K>,
    cfg: &K::Config,
    ctx: &SideFinalizeCtx<'_>,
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
    ) -> super::super::hash_agg::shared::StagePart,
{
    let t0 = goose_ir::GlobalContext::current().monotonic_ns();
    let tbl = merge_radix_partition(
        part.locals,
        part.stages,
        cfg,
        &ctx.spec,
        charge,
        prepare_part,
        probe_piece,
    )?
    .expect("copartitioned finalize does not attach an agg spill coordinator");
    ctx.metrics.add_rows_out(tbl.num_groups as u64);
    ctx.metrics.add_wall_ns(
        goose_ir::GlobalContext::current()
            .monotonic_ns()
            .saturating_sub(t0),
    );
    Ok(tbl)
}

pub(super) fn gather_stored_key_col(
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
                    is_ascii: false,
                })
            }
        }
    })
}
