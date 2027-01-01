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

//! A streaming partial may emit repeated groups. When most groups would
//! cross the exchange as singletons, reuse the bounded arrays as an output
//! buffer and stop hashing. The input program and its cursor stay live.

use std::sync::Arc;

use goose_ir::ErrorCode;
use goose_vector::RowVector;

use super::AggregateDriver;
use super::DriverStateKind;
use super::FusedAggPlan;
use super::PartialChunks;
use super::PrimitiveDriverInner;
use super::PrimitiveMode;
use super::grouped_chunk;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::HashAggMode;
use crate::primitives::key_pack::PackedKey;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::TileFrame;
use crate::primitives::lane_ir::TileSlice;
use crate::primitives::open_addr::OpenAddrTable;
use crate::primitives::scatter_agg::scatter_agg_ordered;
use crate::spill_arbiter::CheckCancelled;

pub(crate) enum PartialBatch<'a> {
    Groups(RowVector, &'a mut MemoryReservation),
    Input(RowVector),
}

pub(super) struct ReductionStats {
    pub rows: usize,
    pub passthrough: bool,
    // The register frame remains live while a partial is emitted. Limit
    // table growth so even the last driver can still stage one row.
    pub table_limit: usize,
    table_and_output_limit: usize,
    batch_size: usize,
}

pub(super) struct StreamOutput<'a> {
    pub stats: &'a mut ReductionStats,
    pub send: &'a mut dyn FnMut(PartialBatch<'_>) -> exn::Result<(), ExecError>,
}

impl StreamOutput<'_> {
    /// Decide only on a capacity trap after a meaningful sample. Reusing
    /// the admitted columns avoids extra allocations on the switch.
    pub(super) fn poor_reduction(&self, groups: usize) -> bool {
        self.stats.rows >= 1024 && groups >= self.stats.rows - self.stats.rows / 8
    }

    pub(super) fn flush(
        &mut self,
        driver: &mut AggregateDriver,
        check: CheckCancelled<'_>,
    ) -> exn::Result<(), ExecError> {
        let DriverStateKind::Primitive(inner) = &mut driver.state else {
            return Ok(());
        };
        let mode = &mut inner.mode;
        if !mode.has_groups() {
            return Ok(());
        }
        let plan = driver.lanes.as_ref().expect("streaming plan");
        driver.reservation.flush_slack();
        let schema = &driver.exec.output_schema;
        let mut scratch =
            MemoryReservation::new(driver.reservation.pool().cloned(), "FusedAggPartial");
        let mut start = 0;
        while start < mode.num_groups() {
            check()?;
            // All drivers may flush before the pull consumer releases
            // a slot. Keep the table and its output in one driver budget.
            let room = self
                .stats
                .table_and_output_limit
                .saturating_sub(driver.reservation.bytes());
            let mut remaining = (mode.num_groups() - start)
                .min(self.stats.batch_size)
                .min(super::PARTIAL_CHUNK_GROUPS);
            while remaining > 1 && PartialChunks::bytes(schema, remaining) > room {
                remaining /= 2;
            }
            let len = PartialChunks::reserve(schema, &mut scratch, remaining, 0)?;
            let chunk = match mode {
                PrimitiveMode::Grouped64(table) => {
                    grouped_chunk(table, plan, schema, HashAggMode::Partial, start, len)?
                }
                PrimitiveMode::Grouped128(table) => {
                    grouped_chunk(table, plan, schema, HashAggMode::Partial, start, len)?
                }
                PrimitiveMode::Global { .. } => unreachable!("only grouped partials stream tiles"),
            };
            (self.send)(PartialBatch::Groups(chunk, &mut scratch))?;
            start += len;
        }
        let raw = self.stats.passthrough;
        match mode {
            PrimitiveMode::Grouped64(table) if raw => table.reset_unindexed(),
            PrimitiveMode::Grouped128(table) if raw => table.reset_unindexed(),
            PrimitiveMode::Grouped64(table) => table.truncate_groups(0),
            PrimitiveMode::Grouped128(table) => table.truncate_groups(0),
            PrimitiveMode::Global { .. } => unreachable!("only grouped partials stream tiles"),
        }
        self.stats.rows = 0;
        Ok(())
    }
}

pub(crate) struct StreamingPartial {
    driver: AggregateDriver,
    stats: ReductionStats,
}

impl StreamingPartial {
    pub(crate) fn new(
        exec: Arc<HashAggExec>,
        plan: Arc<FusedAggPlan>,
        pool: Option<Arc<MemoryPool>>,
        soft_limit: usize,
        batch_size: usize,
    ) -> exn::Result<Self, ExecError> {
        let mut reservation = MemoryReservation::new(pool, "HashAggStreamingPartial");
        let table_and_output_limit =
            soft_limit.saturating_sub(TileFrame::bytes_for_program(plan.program()));
        let table_limit =
            table_and_output_limit.saturating_sub(PartialChunks::bytes(&exec.output_schema, 1));
        let state = match PrimitiveDriverInner::admit(&plan, &mut reservation, None, None) {
            Ok(inner) if reservation.bytes() <= table_limit => DriverStateKind::Primitive(inner),
            Ok(_) => {
                reservation.clear();
                DriverStateKind::Ordinary(exec.new_driver_state())
            }
            // Preserve the compiled upstream steps even if the pool cannot
            // admit a minimum table. The ordinary consumer can split batches.
            Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {
                DriverStateKind::Ordinary(exec.new_driver_state())
            }
            Err(err) => return Err(err),
        };
        Ok(Self {
            driver: AggregateDriver {
                exec,
                lanes: Some(plan),
                state,
                reservation,
                spill: None,
            },
            stats: ReductionStats {
                rows: 0,
                passthrough: false,
                table_limit,
                table_and_output_limit,
                batch_size,
            },
        })
    }

    pub(crate) fn has_groups(&self) -> bool {
        matches!(&self.driver.state, DriverStateKind::Primitive(inner) if inner.mode.has_groups())
    }

    pub(crate) fn ingest(
        &mut self,
        batch: RowVector,
        check: CheckCancelled<'_>,
        send: &mut dyn FnMut(PartialBatch<'_>) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        let lanes = self.driver.lane_input(&batch)?;
        let mut output = StreamOutput {
            stats: &mut self.stats,
            send,
        };
        self.driver
            .ingest_terminal(batch, lanes, None, check, Some(&mut output))
    }

    pub(crate) fn flush(
        &mut self,
        check: CheckCancelled<'_>,
        send: &mut dyn FnMut(PartialBatch<'_>) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        StreamOutput {
            stats: &mut self.stats,
            send,
        }
        .flush(&mut self.driver, check)
    }
}

pub(super) fn singles<K: PackedKey>(
    table: &mut OpenAddrTable<K>,
    plan: &FusedAggPlan,
    regs: &TileFrame,
    tile: TileSlice<'_>,
    key: impl Fn(usize) -> K,
) -> bool {
    let start = table.num_groups();
    let n = tile.active_mask.count_ones() as usize;
    if !table.reserve_unindexed(n) {
        return false;
    }
    let mut lanes = [0u8; TILE_LANES];
    let mut gids = [0u32; TILE_LANES];
    let mut mask = tile.active_mask;
    for i in 0..n {
        let lane = mask.trailing_zeros() as usize;
        table.keys.values[start + i] = key(lane);
        gids[i] = (start + i) as u32;
        lanes[i] = lane as u8;
        mask &= mask - 1;
    }
    scatter_agg_ordered(
        &mut table.accs,
        &plan.agg_arg_regs,
        regs,
        &lanes[..n],
        &gids[..n],
        false,
    );
    true
}
