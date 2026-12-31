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

//! Repack the leading key columns of a spill frame and merge the stored
//! accumulator states. The original input filters and arguments have already run.

use goose_vector::RowVector;

use super::FusedAggPlan;
use super::GroupedOutput;
use super::PrimitiveDriverInner;
use super::PrimitiveMode;
use super::emit_grouped_chunks;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::operators::hash_agg::HashAggExec;
use crate::primitives::lane_ir::LaneLowerer;
use crate::primitives::lane_ir::LaneProgram;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::eval_tile;
use crate::primitives::lane_ir::lower::KeyRegisters;
use crate::primitives::lane_ir::lower::KeySource;
use crate::primitives::lane_ir::tile_mask_for_len;
use crate::primitives::open_addr::ProbeInput;
use crate::primitives::scatter_agg::probe_groups;
use crate::primitives::span::HostBatchView;
use crate::primitives::span::Wide128;
use crate::spill_arbiter::CheckCancelled;

/// Bound once for all partitions, including recursive repartitioning.
pub(crate) struct PackedReplay<'a> {
    plan: &'a FusedAggPlan,
    exec: &'a HashAggExec,
    program: LaneProgram,
    keys: KeyRegisters,
}

impl<'a> PackedReplay<'a> {
    pub(crate) fn try_new(plan: &'a FusedAggPlan, exec: &'a HashAggExec) -> Option<Self> {
        let layout = plan.key_layout()?;
        let mut lowerer = LaneLowerer::from_schema(exec.partial_state_schema());
        let keys = lowerer.lower_group_keys(layout, KeySource::Partial)?;
        Some(Self {
            plan,
            exec,
            program: lowerer.finish(),
            keys,
        })
    }

    pub(crate) fn start(
        &'a self,
        charge: &mut MemoryReservation,
    ) -> exn::Result<PackedPartition<'a>, ExecError> {
        let inner =
            PrimitiveDriverInner::admit_for_program(self.plan, &self.program, charge, None)?;
        Ok(PackedPartition {
            replay: self,
            inner,
        })
    }
}

pub(crate) struct PackedPartition<'a> {
    replay: &'a PackedReplay<'a>,
    inner: PrimitiveDriverInner,
}

impl PackedPartition<'_> {
    pub(crate) fn ingest(
        &mut self,
        batch: &RowVector,
        charge: &mut MemoryReservation,
        check: CheckCancelled<'_>,
    ) -> exn::Result<(), ExecError> {
        let replay = self.replay;
        let program = &replay.program;
        if !program.matches_input(batch) {
            exn::bail!(ExecError::data_corruption(
                "Incompatible packed aggregate spill schema"
            ));
        }
        let view = HostBatchView::from_row_vector(batch, Some(&program.used_cols))
            .ok_or_else(|| ExecError::data_corruption("Invalid packed aggregate spill keys"))?;
        let sel = view.sel_slice();
        let total = view.active_len() as usize;
        let plan = replay.plan;
        let columns = &batch.columns[replay.exec.key_types.len()..];
        let regs = &mut self.inner.regs;
        let kr = replay.keys.key.0 as usize;
        let hr = replay.keys.hash.0 as usize;
        let mut rows = [0usize; TILE_LANES];
        let mut groups = [0u32; TILE_LANES];
        for base in (0..total).step_by(TILE_LANES) {
            check()?;
            let len = (total - base).min(TILE_LANES);
            // SAFETY: the bound key program reads only validated columns in this live view.
            let outcome =
                unsafe { eval_tile(program, view.cols_slice(), &mut [], sel, base, len, regs) };
            if outcome.error_mask != 0 || !replay.keys.fits(regs, tile_mask_for_len(len)) {
                exn::bail!(ExecError::data_corruption(
                    "Spilled key does not fit its original group layout"
                ));
            }
            let hashes = &regs.lo[hr][..len];
            let valid_mask = replay.keys.validity(regs, outcome.active_mask);
            let gids = &mut groups[..len];
            let admit = |bytes, capacity| charge.try_resize(plan.grouped_bytes(bytes, capacity));
            let accs = match self.inner.mode.as_mut() {
                PrimitiveMode::Grouped64 { table, accs } => {
                    probe_groups(
                        table,
                        accs,
                        ProbeInput {
                            keys: &regs.lo[kr][..len],
                            hashes,
                            valid_mask,
                        },
                        gids,
                        admit,
                    )?;
                    accs
                }
                PrimitiveMode::Grouped128 { table, accs } => {
                    let mut keys = [Wide128::ZERO; TILE_LANES];
                    for (i, key) in keys[..len].iter_mut().enumerate() {
                        *key = Wide128 {
                            lo: regs.lo[kr][i],
                            hi: regs.hi[kr][i],
                        };
                    }
                    probe_groups(
                        table,
                        accs,
                        ProbeInput {
                            keys: &keys[..len],
                            hashes,
                            valid_mask,
                        },
                        gids,
                        admit,
                    )?;
                    accs
                }
                PrimitiveMode::Global { .. } => unreachable!("grouped replay"),
            };
            for (i, row) in rows[..len].iter_mut().enumerate() {
                *row = sel.map_or(base + i, |indices| indices[base + i] as usize);
            }
            accs.merge_partials(gids, &rows[..len], columns)?;
        }
        Ok(())
    }

    pub(crate) fn emit(
        self,
        batch_size: usize,
        check: CheckCancelled<'_>,
        emit: &mut dyn FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        let plan = self.replay.plan;
        let output = GroupedOutput::Final(self.replay.exec, batch_size);
        match *self.inner.into_mode() {
            PrimitiveMode::Grouped64 { table, accs } => {
                emit_grouped_chunks(&table, &accs, plan, output, check, emit)
            }
            PrimitiveMode::Grouped128 { table, accs } => {
                emit_grouped_chunks(&table, &accs, plan, output, check, emit)
            }
            PrimitiveMode::Global { .. } => unreachable!("grouped replay"),
        }
    }
}
