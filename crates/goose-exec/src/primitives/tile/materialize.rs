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

//! Batch sinks own all growable storage. Admission and output construction
//! happen outside the expression kernel, including sparse tail flushes.

use goose_ir::ErrorCode;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::eval_memory::EvalScratchGuard;

use super::TileProgram;
use crate::engine::steps::StreamStep;
use crate::error::ExecError;
use crate::primitives::compact::compact_tile_mask;
use crate::primitives::compact::decode_mask_lanes;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::TileSlice;
use crate::primitives::lane_ir::materializer::LaneMaterializer;
use crate::primitives::lane_ir::operators::KeptIndicesBuf;
use crate::primitives::lane_ir::operators::TileRegView;

pub(super) struct BatchMaterialize<'a> {
    plan: &'a TileProgram,
    max_rows: usize,
    len: usize,
    indices: Option<KeptIndicesBuf>,
    build_indices: Vec<KeptIndicesBuf>,
    columns: Option<Vec<LaneMaterializer>>,
    scratch: EvalScratchGuard,
}

impl<'a> BatchMaterialize<'a> {
    pub(super) fn new(
        plan: &'a TileProgram,
        batch: &RowVector,
        suffix: bool,
    ) -> exn::Result<Self, ExecError> {
        let max_rows = plan.output_cap.unwrap_or_else(|| {
            plan.steps()
                .iter()
                .fold(batch.active_rows(), |cap, step| match step {
                    StreamStep::Limit { op, .. } => op.fetch.map_or(cap, |n| cap.min(n)),
                    _ => cap,
                })
        });
        let mut scratch = EvalScratchGuard::default();
        let indices = if plan.projection.needs_kept_indices()
            && (suffix || batch.selection.is_some() || plan.changes_cardinality())
        {
            scratch
                .try_reserve_total(max_rows.saturating_mul(size_of::<u32>()))
                .map_err(ExecError::from_vector)?;
            Some(KeptIndicesBuf::take_sized(max_rows))
        } else {
            None
        };
        let build_indices = if plan.build_outputs.is_empty() {
            Vec::new()
        } else {
            scratch
                .try_reserve_additional(
                    max_rows
                        .saturating_mul(size_of::<u32>())
                        .saturating_mul(plan.build_outputs.len()),
                )
                .map_err(ExecError::from_vector)?;
            plan.build_outputs
                .iter()
                .map(|_| KeptIndicesBuf::take_sized(max_rows))
                .collect()
        };
        Ok(Self {
            plan,
            max_rows,
            build_indices,
            len: 0,
            indices,
            columns: None,
            scratch,
        })
    }

    pub(super) fn remaining(&self) -> usize {
        self.max_rows - self.len
    }

    pub(super) fn append(
        &mut self,
        slice: TileSlice<'_>,
        tile: TileRegView<'_>,
    ) -> exn::Result<(), ExecError> {
        let mask = slice.active_mask;
        let projection = &self.plan.projection;
        if projection.lane_outputs.is_empty()
            && slice.sel.is_none()
            && self.build_indices.is_empty()
        {
            self.len += match &mut self.indices {
                Some(rows) => compact_tile_mask(
                    mask,
                    slice.base_idx as u32,
                    slice.tile_len,
                    &mut rows.0,
                    self.len,
                ),
                None => mask.count_ones() as usize,
            };
            return Ok(());
        }

        let mut buf = [0_u8; TILE_LANES];
        let count = if mask == u64::MAX {
            TILE_LANES
        } else {
            decode_mask_lanes(mask, &mut buf)
        };
        let lanes = (mask != u64::MAX).then_some(&buf[..count]);
        if !projection.lane_outputs.is_empty() {
            let columns = match &mut self.columns {
                Some(columns) => columns,
                None => {
                    let cap = if count * 4 >= slice.tile_len {
                        self.max_rows
                    } else {
                        count.next_power_of_two().min(self.max_rows)
                    };
                    let values = match projection.try_materializers_metered(cap, &mut self.scratch)
                    {
                        Err(err) if err.code == ErrorCode::MemoryLimitExceeded && cap > count => {
                            projection.try_materializers_metered(count, &mut self.scratch)?
                        }
                        other => other?,
                    };
                    self.columns.insert(values)
                }
            };
            for (spec, column) in projection.lane_outputs.iter().zip(columns) {
                let nullable = tile.regs.valid[spec.reg.0 as usize] & mask != mask;
                column.ensure_append_metered(
                    &spec.data_type,
                    self.len + count,
                    self.max_rows,
                    nullable,
                    &mut self.scratch,
                )?;
                column.append_tile(self.len, mask, lanes, tile, spec.reg)?;
            }
        }
        for ((_, reg), rows) in self.plan.build_outputs.iter().zip(&mut self.build_indices) {
            let src = &tile.regs.lo[usize::from(reg.0)];
            for (i, row) in rows.0[self.len..self.len + count].iter_mut().enumerate() {
                *row = src[lanes.map_or(i, |l| usize::from(l[i]))] as u32;
            }
        }
        if let Some(rows) = &mut self.indices {
            let dst = &mut rows.0[self.len..self.len + count];
            if let (Some(indices), None) = (slice.sel, lanes) {
                dst.copy_from_slice(&indices[slice.base_idx..slice.base_idx + count]);
            } else {
                for (i, row) in dst.iter_mut().enumerate() {
                    *row = slice.row_id(lanes.map_or(i, |lanes| lanes[i] as usize));
                }
            }
        }
        self.len += count;
        Ok(())
    }

    pub(super) fn finish(mut self, batch: &RowVector) -> exn::Result<Option<RowVector>, ExecError> {
        if self.len == 0 {
            return Ok(None);
        }
        let projection = &self.plan.projection;
        let indices = self
            .indices
            .as_ref()
            .map(|rows| &rows.0[..self.len])
            .filter(|_| self.plan.output_cap.is_some() || self.len < batch.num_rows);
        let lazy = indices.filter(|_| {
            self.plan.output_cap.is_none()
                && projection.can_borrow_outputs(batch)
                && self.len as f64 >= self.plan.compaction_threshold * batch.num_rows as f64
        });
        let (rows, selection) = if let Some(indices) = lazy {
            let sel =
                SelectivityVector::try_from_sorted_u32_indices(batch.num_rows, indices, |bytes| {
                    self.scratch.try_reserve_additional(bytes)
                })
                .map_err(ExecError::from_vector)?;
            (batch.num_rows, Some(sel))
        } else {
            (self.len, None)
        };
        let cols = projection.assemble_with_build(
            rows,
            batch,
            indices.filter(|_| selection.is_none()),
            None,
            self.columns.unwrap_or_default(),
            |table_id, field| {
                let i = self
                    .plan
                    .build_outputs
                    .iter()
                    .position(|(id, _)| *id == table_id)
                    .expect("live build handle");
                self.plan.tables[usize::from(table_id)]
                    .gather_field(usize::from(field), &self.build_indices[i].0[..rows])
            },
        )?;
        let mut output = RowVector::new_with_rows(self.plan.output_schema.clone(), cols, rows)
            .map_err(ExecError::from_vector)?;
        if let Some(sel) = selection {
            output = output.with_selection(sel);
        }
        Ok(Some(output))
    }
}
