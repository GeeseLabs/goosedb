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

//! Multi-dictionary unification for cascading prefix rollup pipelines.

use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::hash::TableMap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::engine::grouping::dictionary::ExecutionContext;
use crate::engine::grouping::dictionary::bare_column_index;
use crate::engine::grouping::dictionary::table::ArenaStringTable;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::planner::grouping::dictionary::MAX_UNIQUE_BUILD_DICT_ROWS;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;

struct RollupDictCandidate {
    child_slot: usize,
    rollup_slot: usize,
    active: bool,
    saw_dict: bool,
    rows_seen: usize,
    last_dict: Option<(Arc<FlatVector>, Vec<bool>)>,
    table: ArenaStringTable,
    reservation: MemoryReservation,
}

impl RollupDictCandidate {
    fn new(
        child_slot: usize,
        rollup_slot: usize,
        pool: Option<Arc<crate::memory_pool::MemoryPool>>,
    ) -> Self {
        let mut reservation = MemoryReservation::new(pool, "RollupUnifiedDictionary");
        match ArenaStringTable::new(&mut reservation) {
            Some(table) => Self {
                child_slot,
                rollup_slot,
                active: true,
                saw_dict: false,
                rows_seen: 0,
                last_dict: None,
                table,
                reservation,
            },
            None => Self {
                child_slot,
                rollup_slot,
                active: false,
                saw_dict: false,
                rows_seen: 0,
                last_dict: None,
                table: ArenaStringTable::empty(),
                reservation,
            },
        }
    }

    fn abort(&mut self) {
        self.active = false;
        self.last_dict = None;
        self.table = ArenaStringTable::empty();
        self.reservation.clear();
    }

    fn observe(&mut self, batch: &RowVector) {
        if !self.active || batch.num_rows == 0 {
            return;
        }
        let active_rows = batch.active_rows();
        if active_rows == 0 {
            return;
        }
        self.rows_seen = self.rows_seen.saturating_add(active_rows);
        let col = batch.column(self.child_slot);
        match col {
            Vector::Dictionary(d) => {
                self.saw_dict = true;
                let FlatVector::Utf8 {
                    views,
                    buffers,
                    nulls: val_nulls,
                    ..
                } = d.values.as_ref()
                else {
                    self.abort();
                    return;
                };
                let values_len = views.len();
                let mut seen = match self.last_dict.take() {
                    Some((prev, seen)) if Arc::ptr_eq(&prev, &d.values) => seen,
                    _ => vec![false; values_len],
                };
                let indices = d.indices.as_slice();
                let outer_nulls = d.nulls.as_ref();
                let views_slice = views.as_slice();
                let mut visit_row = |row: usize| -> bool {
                    if outer_nulls.is_some_and(|bm| !bm.is_set(row)) {
                        return true;
                    }
                    let idx = indices[row] as usize;
                    if idx >= values_len {
                        return false;
                    }
                    if seen[idx] {
                        return true;
                    }
                    seen[idx] = true;
                    if val_nulls.as_ref().is_some_and(|bm| !bm.is_set(idx)) {
                        return true;
                    }
                    let label = views_slice[idx].as_str(buffers.as_slice()).as_bytes();
                    self.table
                        .intern(label, MAX_UNIQUE_BUILD_DICT_ROWS, &mut self.reservation)
                        .is_some()
                };
                let ok = match &batch.selection {
                    Some(sel) => sel.iter_selected().all(&mut visit_row),
                    None => (0..batch.num_rows).all(&mut visit_row),
                };
                if !ok {
                    self.abort();
                    return;
                }
                self.last_dict = Some((Arc::clone(&d.values), seen));
            }
            Vector::Flat(FlatVector::Utf8 {
                views,
                buffers,
                nulls,
                ..
            }) => {
                // Skip unifying purely flat columns that never arrive dictionary-encoded.
                if !self.saw_dict && self.rows_seen > 8_192 {
                    self.abort();
                    return;
                }
                let views_slice = views.as_slice();
                let mut visit_row = |row: usize| -> bool {
                    if nulls.as_ref().is_some_and(|bm| !bm.is_set(row)) {
                        return true;
                    }
                    let label = views_slice[row].as_str(buffers.as_slice()).as_bytes();
                    self.table
                        .intern(label, MAX_UNIQUE_BUILD_DICT_ROWS, &mut self.reservation)
                        .is_some()
                };
                let ok = match &batch.selection {
                    Some(sel) => sel.iter_selected().all(&mut visit_row),
                    None => (0..batch.num_rows).all(&mut visit_row),
                };
                if !ok {
                    self.abort();
                }
            }
            Vector::Constant(cv) => match cv.value() {
                ScalarValue::Null(_) => {}
                ScalarValue::Utf8(s) => {
                    if self
                        .table
                        .intern(
                            s.as_bytes(),
                            MAX_UNIQUE_BUILD_DICT_ROWS,
                            &mut self.reservation,
                        )
                        .is_none()
                    {
                        self.abort();
                    }
                }
                _ => self.abort(),
            },
            _ => self.abort(),
        }
    }
}

struct UnifiedRollupColumn {
    child_slot: usize,
    code_type: DataType,
    table: ArenaStringTable,
}

impl UnifiedRollupColumn {
    fn remap_column(
        &self,
        col: &Vector,
        selection: Option<&goose_vector::SelectivityVector>,
    ) -> exn::Result<Vector, ExecError> {
        let len = col.len();
        if let Vector::Constant(cv) = col {
            return match cv.value() {
                ScalarValue::Null(_) => Ok(Vector::new_constant(
                    ScalarValue::Null(self.code_type.clone()),
                    len,
                )),
                ScalarValue::Utf8(s) => {
                    let id = self.table.get(s.as_bytes()).ok_or_else(|| {
                        ExecError::internal("Unified rollup dictionary missing constant label")
                    })?;
                    let scalar = match self.code_type {
                        DataType::UInt8 => ScalarValue::UInt8(id as u8),
                        DataType::UInt16 => ScalarValue::UInt16(id as u16),
                        DataType::UInt32 => ScalarValue::UInt32(id),
                        _ => unreachable!("invalid unified dictionary code type"),
                    };
                    Ok(Vector::new_constant(scalar, len))
                }
                _ => Err(exn::Exn::new(ExecError::internal(
                    "Unexpected constant type in unified rollup dictionary",
                ))),
            };
        }

        let mut codes = MutableBuffer::<u32>::with_capacity(len);
        let mut nulls_bm: Option<MutableBitmap> = None;
        let mark_null = |row: usize, nulls_bm: &mut Option<MutableBitmap>| {
            let bm = nulls_bm.get_or_insert_with(|| {
                let mut bm = MutableBitmap::with_capacity(len);
                bm.append_range(None, row);
                bm
            });
            bm.push(false);
        };
        let mark_valid = |nulls_bm: &mut Option<MutableBitmap>| {
            if let Some(bm) = nulls_bm {
                bm.push(true);
            }
        };

        match col {
            Vector::Dictionary(d) => {
                let FlatVector::Utf8 {
                    views,
                    buffers,
                    nulls: val_nulls,
                    ..
                } = d.values.as_ref()
                else {
                    return Err(exn::Exn::new(ExecError::internal(
                        "Unexpected dictionary values type in unified rollup dictionary",
                    )));
                };
                let views_slice = views.as_slice();
                let indices = d.indices.as_slice();
                let outer_nulls = d.nulls.as_ref();
                // Compact per-batch dictionaries (views.len() <= len) reuse a dense Vec remap;
                // large shared parent dictionaries (local buckets) use a sparse TableMap cache.
                const UNMAPPED: u32 = u32::MAX;
                const INNER_NULL: u32 = u32::MAX - 1;
                let mut dense_remap = if views_slice.len() <= len {
                    vec![UNMAPPED; views_slice.len()]
                } else {
                    Vec::new()
                };
                let mut sparse_remap = if views_slice.len() > len && len >= 32 {
                    Some(TableMap::<u32, u32>::default())
                } else {
                    None
                };

                for (row, &raw_idx) in indices.iter().enumerate() {
                    if selection.is_some_and(|sel| !sel.is_selected(row)) {
                        codes.push(0);
                        mark_null(row, &mut nulls_bm);
                        continue;
                    }
                    if outer_nulls.is_some_and(|bm| !bm.is_set(row)) {
                        codes.push(0);
                        mark_null(row, &mut nulls_bm);
                        continue;
                    }
                    let idx = raw_idx as usize;
                    if idx >= views_slice.len() {
                        return Err(exn::Exn::new(ExecError::internal(
                            "Dictionary index out of bounds in unified rollup remap",
                        )));
                    }
                    let mapped = if !dense_remap.is_empty() {
                        let slot = &mut dense_remap[idx];
                        if *slot == UNMAPPED {
                            *slot = if val_nulls.as_ref().is_some_and(|bm| !bm.is_set(idx)) {
                                INNER_NULL
                            } else {
                                let label = views_slice[idx].as_str(buffers.as_slice()).as_bytes();
                                self.table.get(label).ok_or_else(|| {
                                    ExecError::internal(
                                        "Unified rollup dictionary missing dictionary label",
                                    )
                                })?
                            };
                        }
                        *slot
                    } else if let Some(cache) = sparse_remap.as_mut() {
                        if let Some(&cached) = cache.get(&raw_idx) {
                            cached
                        } else {
                            let val = if val_nulls.as_ref().is_some_and(|bm| !bm.is_set(idx)) {
                                INNER_NULL
                            } else {
                                let label = views_slice[idx].as_str(buffers.as_slice()).as_bytes();
                                self.table.get(label).ok_or_else(|| {
                                    ExecError::internal(
                                        "Unified rollup dictionary missing dictionary label",
                                    )
                                })?
                            };
                            cache.insert(raw_idx, val);
                            val
                        }
                    } else if val_nulls.as_ref().is_some_and(|bm| !bm.is_set(idx)) {
                        INNER_NULL
                    } else {
                        let label = views_slice[idx].as_str(buffers.as_slice()).as_bytes();
                        self.table.get(label).ok_or_else(|| {
                            ExecError::internal(
                                "Unified rollup dictionary missing dictionary label",
                            )
                        })?
                    };
                    if mapped == INNER_NULL {
                        codes.push(0);
                        mark_null(row, &mut nulls_bm);
                    } else {
                        codes.push(mapped);
                        mark_valid(&mut nulls_bm);
                    }
                }
            }
            Vector::Flat(FlatVector::Utf8 {
                views,
                buffers,
                nulls,
                ..
            }) => {
                let views_slice = views.as_slice();
                for (row, view) in views_slice.iter().enumerate() {
                    if selection.is_some_and(|sel| !sel.is_selected(row))
                        || nulls.as_ref().is_some_and(|bm| !bm.is_set(row))
                    {
                        codes.push(0);
                        mark_null(row, &mut nulls_bm);
                        continue;
                    }
                    let label = view.as_str(buffers.as_slice()).as_bytes();
                    let id = self.table.get(label).ok_or_else(|| {
                        ExecError::internal("Unified rollup dictionary missing flat label")
                    })?;
                    codes.push(id);
                    mark_valid(&mut nulls_bm);
                }
            }
            _ => {
                return Err(exn::Exn::new(ExecError::internal(
                    "Unexpected vector encoding in unified rollup remap",
                )));
            }
        }

        let out_nulls = nulls_bm.map(MutableBitmap::freeze);
        let out_vec = match self.code_type {
            DataType::UInt8 => {
                let mut narrow = MutableBuffer::<u8>::with_capacity(len);
                for &c in codes.as_slice() {
                    narrow.push(c as u8);
                }
                Vector::Flat(FlatVector::UInt8 {
                    values: narrow.freeze(),
                    nulls: out_nulls,
                })
            }
            DataType::UInt16 => {
                let mut narrow = MutableBuffer::<u16>::with_capacity(len);
                for &c in codes.as_slice() {
                    narrow.push(c as u16);
                }
                Vector::Flat(FlatVector::UInt16 {
                    values: narrow.freeze(),
                    nulls: out_nulls,
                })
            }
            DataType::UInt32 => Vector::Flat(FlatVector::UInt32 {
                values: codes.freeze(),
                nulls: out_nulls,
            }),
            _ => unreachable!("invalid unified dictionary code type"),
        };
        Ok(out_vec)
    }
}

pub struct UnifiedRollupInput {
    pub stream: BatchStream,
    pub schema: Schema,
    pub decode_slots: Vec<Option<Vector>>,
    pub reservations: Vec<MemoryReservation>,
}

/// Drains `source` into a spillable buffer for `CascadingRollupExec`. When passthrough `Utf8`
/// rollup keys arrive dictionary-encoded (for example across a distributed shuffle exchange),
/// unifies per-chunk dictionaries into compact per-worker integer codes (`UInt8`/`UInt16`/`UInt32`)
/// so rollup levels can use packed fixed-width keys and decode once on output.
pub fn drain_and_unify_rollup_input(
    source: BatchStream,
    orig_child_schema: &Schema,
    projections: &[Vec<Expr>],
    num_group_exprs: usize,
    default_groups: &[Vec<ScalarValue>],
    ctx: &ExecutionContext<'_>,
    metrics: &Arc<OperatorMetrics>,
) -> exn::Result<UnifiedRollupInput, ExecError> {
    let mut rollup_input_schema = orig_child_schema.clone();
    let mut decode_slots: Vec<Option<Vector>> = vec![None; num_group_exprs];
    let mut candidates = Vec::new();
    for (child_slot, field) in orig_child_schema.fields.iter().enumerate() {
        if field.data_type != DataType::Utf8 {
            continue;
        }
        let mut matching = projections[0][..num_group_exprs]
            .iter()
            .enumerate()
            .filter(|(_, e)| bare_column_index(e, orig_child_schema) == Some(child_slot))
            .map(|(j, _)| j);
        let rollup_slot = matching.next().filter(|_| matching.next().is_none());
        let used_in_states = projections[0][num_group_exprs..]
            .iter()
            .any(|e| bare_column_index(e, orig_child_schema) == Some(child_slot));
        let passthrough_ok = rollup_slot.is_some_and(|slot| {
            !used_in_states
                && projections.iter().all(|set| {
                    bare_column_index(&set[slot], orig_child_schema) == Some(child_slot)
                        || matches!(&set[slot], Expr::Literal(v) if v.is_null())
                })
                && default_groups.iter().all(|row| row[slot].is_null())
        });
        if let Some(slot) = rollup_slot.filter(|_| passthrough_ok) {
            candidates.push(RollupDictCandidate::new(
                child_slot,
                slot,
                ctx.memory_pool.clone(),
            ));
        }
    }

    let mut buffer = SpillableBatchBuffer::new(
        ctx.memory_pool.clone(),
        ctx.spill_runtime.clone(),
        metrics.clone(),
        "CascadingRollupInput",
    );
    if candidates.is_empty() {
        let buffered = source.into_buffer(buffer, &|| ctx.check_cancelled())?;
        return Ok(UnifiedRollupInput {
            stream: buffered,
            schema: rollup_input_schema,
            decode_slots,
            reservations: Vec::new(),
        });
    }

    while let Some((batch, mut charge)) = source.next_charged_batch_checking(
        ctx.memory_pool.clone(),
        "CascadingRollupInput",
        &|| ctx.check_cancelled(),
    )? {
        for cand in &mut candidates {
            if cand.active {
                cand.observe(&batch);
            }
        }
        buffer.push_with_charge(batch, Some(&mut charge))?;
    }
    let buffered = buffer.finish()?;

    let mut unified_cols = Vec::new();
    let mut reservations = Vec::new();
    for mut cand in candidates {
        cand.last_dict = None;
        if !cand.active || !cand.saw_dict || cand.table.is_empty() {
            cand.reservation.clear();
            continue;
        }
        let Some(labels) = cand.table.build_labels_vector(&mut cand.reservation) else {
            cand.reservation.clear();
            continue;
        };
        let n = cand.table.len();
        let code_type = if n <= u8::MAX as usize + 1 {
            DataType::UInt8
        } else if n <= u16::MAX as usize + 1 {
            DataType::UInt16
        } else {
            DataType::UInt32
        };
        rollup_input_schema.fields[cand.child_slot].data_type = code_type.clone();
        decode_slots[cand.rollup_slot] = Some(labels);
        reservations.push(cand.reservation);
        unified_cols.push(UnifiedRollupColumn {
            child_slot: cand.child_slot,
            code_type,
            table: cand.table,
        });
    }

    if unified_cols.is_empty() {
        return Ok(UnifiedRollupInput {
            stream: buffered,
            schema: rollup_input_schema,
            decode_slots,
            reservations,
        });
    }

    let unified = Arc::new(unified_cols);
    let remapped_schema = Arc::new(rollup_input_schema.clone());
    let inner = Arc::new(buffered);
    let batches = inner.num_batches();
    let rows = inner.num_rows();
    let pool = ctx.memory_pool.clone();
    let remapped = BatchStream::from_shared_pull(
        Arc::new(move |check_cancelled| {
            let Some((mut batch, _charge)) = inner.next_charged_batch_checking(
                pool.clone(),
                "CascadingRollupInput",
                check_cancelled,
            )?
            else {
                return Ok(None);
            };
            for col_map in unified.iter() {
                let encoded = col_map
                    .remap_column(batch.column(col_map.child_slot), batch.selection.as_ref())?;
                batch.columns[col_map.child_slot] = encoded;
            }
            batch.schema = Arc::clone(&remapped_schema);
            Ok(Some(batch))
        }),
        batches,
        rows,
    );
    Ok(UnifiedRollupInput {
        stream: remapped,
        schema: rollup_input_schema,
        decode_slots,
        reservations,
    })
}
