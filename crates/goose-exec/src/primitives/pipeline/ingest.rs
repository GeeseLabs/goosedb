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

//! Fixed-size aggregate sink. Growth is a host operation. A refused
//! probe cannot mutate the accumulators or the input program's counters.

use std::ops::Range;

use goose_ir::ErrorCode;
use goose_vector::RowVector;

use super::AfterSpill;
use super::AggregateDriver;
use super::DriverStateKind;
use super::FusedAggPlan;
use super::Grouping;
use super::PrimitiveMode;
use super::decimal::GlobalDecimalStage;
use super::decimal::SmallGroupDecimalStage;
use super::dictionary::SmallDictKeyLut;
use super::stream::PartialBatch;
use super::stream::StreamOutput;
use super::stream::singles;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::operators::hash_agg::numeric::wide_decimal::SMALL_DECIMAL_GROUPS as SMALL_GROUP_LIMIT;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::TileFrame;
use crate::primitives::lane_ir::TileSlice;
use crate::primitives::lane_ir::tile_mask_for_len;
use crate::primitives::open_addr::ProbeInput;
use crate::primitives::scatter_agg::TileGroupInput;
use crate::primitives::scatter_agg::global_reduce;
use crate::primitives::scatter_agg::ingest_tile_grouped_64;
use crate::primitives::scatter_agg::ingest_tile_grouped_128;
use crate::primitives::scatter_agg::scatter_agg_ordered;
use crate::primitives::span::HostBatchView;
use crate::primitives::tile::Reduction;
use crate::primitives::tile::TileTrap;
use crate::spill_arbiter::CheckCancelled;

struct FixedCapAgg<'a, 's> {
    stream: Option<&'a mut StreamOutput<'s>>,
    restore_index: bool,
    driver: &'a mut AggregateDriver,
    plan: &'a FusedAggPlan,
    check: CheckCancelled<'a>,
    global: GlobalDecimalStage,
    groups: SmallGroupDecimalStage,
    lut: Option<SmallDictKeyLut<'a>>,
    growth: Option<(usize, usize)>,
    spill_credit: usize,
    rows: u64,
}

impl FixedCapAgg<'_, '_> {
    fn flush(&mut self) {
        if let Some(sp) = &self.plan.decimal_stage
            && let DriverStateKind::Primitive(inner) = &mut self.driver.state
        {
            match &mut inner.mode {
                PrimitiveMode::Global { accs, .. } => self.global.flush(sp, accs),
                PrimitiveMode::Grouped64(table) => self.groups.flush(sp, &mut table.accs),
                PrimitiveMode::Grouped128(_) => {}
            }
        }
    }
}

impl Reduction for FixedCapAgg<'_, '_> {
    fn range(&self) -> Range<usize> {
        let end = if self.lut.is_some() {
            self.plan.arg_eval_end
        } else {
            self.plan.program().insts.len()
        };
        self.plan.start..end
    }

    fn ingest(&mut self, slice: TileSlice<'_>, regs: &TileFrame) -> TileTrap {
        const ALL_LANES: [u8; TILE_LANES] = {
            let mut arr = [0u8; TILE_LANES];
            let mut i = 0;
            while i < TILE_LANES {
                arr[i] = i as u8;
                i += 1;
            }
            arr
        };

        let plan = self.plan;
        let inner = self.driver.state.active();
        let global_stage = &mut self.global;
        let group_stage = &mut self.groups;
        let dict_lut = &mut self.lut;
        let active = slice.active_mask;
        let tile_len = slice.tile_len;
        if let Some(stream) = self.stream.as_mut()
            && stream.stats.passthrough
        {
            let group = plan.grouping.as_ref().expect("streamed group");
            if !group.keys.fits(regs, active) {
                return TileTrap::Materialize;
            }
            // An unindexed direct key has no room for a second NULL group.
            // Return to indexed output before admitting a nullable tile.
            if group.keys.validity(regs, active).is_some() {
                self.restore_index = true;
                return TileTrap::SinkFull { committed_mask: 0 };
            }
            let k = group.keys.key.0 as usize;
            let emitted = match &mut inner.mode {
                PrimitiveMode::Grouped64(table) => {
                    singles(table, plan, regs, slice, |i| regs.lo[k][i])
                }
                PrimitiveMode::Grouped128(table) => {
                    singles(table, plan, regs, slice, |i| regs.wide_lane(k, i))
                }
                PrimitiveMode::Global { .. } => unreachable!("streaming keys"),
            };
            if !emitted {
                return TileTrap::SinkFull { committed_mask: 0 };
            }
            self.rows += u64::from(active.count_ones());
            return TileTrap::Completed(active);
        }
        let input = |group: &Grouping| TileGroupInput {
            arg_regs: &plan.agg_arg_regs,
            regs,
            key_reg: group.keys.key,
            hash_reg: group.keys.hash,
            active_mask: active,
            tile_len,
            key_valid: group.keys.validity(regs, active),
        };
        // A packed probe rolls back before asking the host for more space.
        let admit = |bytes, groups| Err((bytes, groups));
        let result = match (&plan.grouping, &mut inner.mode) {
            (None, PrimitiveMode::Global { accs, has_rows }) => {
                *has_rows = true;
                let staged = plan.decimal_stage.as_ref().is_some_and(|sp| {
                    global_stage.try_ingest_tile(sp, accs, regs, active, tile_len)
                });
                if !staged {
                    if let Some(sp) = &plan.decimal_stage {
                        global_stage.flush(sp, accs);
                    }
                    global_reduce(accs, &plan.agg_arg_regs, regs, active, tile_len);
                }
                Ok(())
            }
            // A composite key with no spare tag needs the ordinary key store.
            (Some(group), _) if dict_lut.is_none() && !group.keys.fits(regs, active) => {
                return TileTrap::Materialize;
            }
            (Some(group), PrimitiveMode::Grouped64(table)) => {
                if let Some(lut) = dict_lut {
                    let mut lanes = [0u8; TILE_LANES];
                    let mut gids = [0u32; TILE_LANES];
                    match lut.resolve_tile(table, slice, active, &mut lanes, &mut gids, admit) {
                        Ok((n, ordered)) => {
                            let ng = table.num_groups();
                            let staged = ordered
                                && plan.decimal_stage.as_ref().is_some_and(|sp| {
                                    group_stage.try_ingest_ordered_tile(
                                        sp,
                                        &mut table.accs,
                                        ng,
                                        regs,
                                        &gids[..n],
                                        active,
                                    )
                                });
                            if !staged {
                                if let Some(sp) = &plan.decimal_stage {
                                    group_stage.flush(sp, &mut table.accs);
                                }
                                let lane_slice = if ordered {
                                    &ALL_LANES[..n]
                                } else {
                                    &lanes[..n]
                                };
                                scatter_agg_ordered(
                                    &mut table.accs,
                                    &plan.agg_arg_regs,
                                    regs,
                                    lane_slice,
                                    &gids[..n],
                                    ordered,
                                );
                            }
                            Ok(())
                        }
                        Err(err) => Err(err),
                    }
                } else if let Some(sp) = &plan.decimal_stage
                    && table.num_groups() <= SMALL_GROUP_LIMIT
                    && active == tile_mask_for_len(tile_len)
                {
                    let kr = group.keys.key.0 as usize;
                    let hr = group.keys.hash.0 as usize;
                    let vmask = group
                        .keys
                        .validity(regs, active)
                        .and_then(|kv| (kv != active).then_some(kv));
                    let mut gids = [0u32; TILE_LANES];
                    match table.probe_groups(
                        ProbeInput {
                            keys: &regs.lo[kr][..tile_len],
                            hashes: &regs.lo[hr][..tile_len],
                            valid_mask: vmask,
                        },
                        &mut gids[..tile_len],
                        admit,
                    ) {
                        Ok(()) => {
                            let ng = table.num_groups();
                            if !group_stage.try_ingest_ordered_tile(
                                sp,
                                &mut table.accs,
                                ng,
                                regs,
                                &gids[..tile_len],
                                active,
                            ) {
                                group_stage.flush(sp, &mut table.accs);
                                scatter_agg_ordered(
                                    &mut table.accs,
                                    &plan.agg_arg_regs,
                                    regs,
                                    &ALL_LANES[..tile_len],
                                    &gids[..tile_len],
                                    true,
                                );
                            }
                            Ok(())
                        }
                        Err(err) => Err(err),
                    }
                } else {
                    if !group_stage.is_empty()
                        && let Some(sp) = &plan.decimal_stage
                    {
                        group_stage.flush(sp, &mut table.accs);
                    }
                    ingest_tile_grouped_64(table, input(group), group.allow_segmented, admit)
                }
            }
            (Some(group), PrimitiveMode::Grouped128(table)) => {
                ingest_tile_grouped_128(table, input(group), admit)
            }
            _ => unreachable!("aggregate state does not match its grouping plan"),
        };
        match result {
            Ok(()) => {
                self.rows += u64::from(active.count_ones());
                if let Some(stream) = self.stream.as_mut() {
                    stream.stats.rows += active.count_ones() as usize;
                }
                TileTrap::Completed(active)
            }
            Err(request) => {
                self.growth = Some(request);
                TileTrap::SinkFull { committed_mask: 0 }
            }
        }
    }

    #[cold]
    fn resume(&mut self, lanes: usize) -> exn::Result<usize, ExecError> {
        if let Some(stream) = &self.stream {
            let groups = self.driver.state.active().mode.num_groups();
            let bypass = self.lut.is_none() && stream.poor_reduction(groups);
            if stream.stats.passthrough || bypass {
                self.flush();
                let stream = self.stream.as_mut().expect("streaming target");
                stream.flush(self.driver, self.check)?;
                stream.stats.passthrough = !self.restore_index;
                self.restore_index = false;
                self.growth = None;
                return Ok(lanes);
            }
        }
        let (bytes, capacity) = self.growth.take().expect("pending growth");
        let plan = self.plan;
        let charge = plan.grouped_bytes(bytes, capacity);
        // Give the exchange and other drivers their share of the pool.
        // A stream can always publish repeated keys across partial batches.
        if self
            .stream
            .as_ref()
            .is_some_and(|s| charge > s.stats.table_limit)
        {
            if !self.driver.state.active().mode.has_groups() {
                if lanes > 1 {
                    return Ok(lanes / 2);
                }
            } else {
                self.flush();
                self.stream
                    .as_mut()
                    .expect("streaming target")
                    .flush(self.driver, self.check)?;
                if let Some(lut) = &mut self.lut {
                    lut.reset();
                }
                return Ok(lanes);
            }
        }
        let err = match self.driver.reservation.try_resize(charge) {
            Ok(()) => {
                match &mut self.driver.state.active().mode {
                    PrimitiveMode::Grouped64(table) => table.grant_growth(bytes, capacity),
                    PrimitiveMode::Grouped128(table) => table.grant_growth(bytes, capacity),
                    PrimitiveMode::Global { .. } => unreachable!("fixed global state"),
                }
                return Ok(lanes);
            }
            Err(err) => err,
        };
        self.flush();
        let driver = &mut self.driver;
        if let Some(stream) = &mut self.stream
            && err.code == ErrorCode::MemoryLimitExceeded
        {
            if !driver.state.active().mode.has_groups() {
                return if lanes > 1 { Ok(lanes / 2) } else { Err(err) };
            }
            stream.flush(driver, self.check)?;
            if let Some(lut) = &mut self.lut {
                lut.reset();
            }
            return Ok(lanes);
        }
        let Some(spill) = driver
            .spill
            .as_ref()
            .filter(|_| err.code == ErrorCode::MemoryLimitExceeded)
        else {
            return Err(err);
        };
        let inner = driver.state.active();
        if !inner.mode.has_groups() {
            return if lanes > 1 { Ok(lanes / 2) } else { Err(err) };
        }
        driver.reservation.flush_slack();
        match inner
            .mode
            .spill_tail(plan, &driver.reservation, spill, self.check)
        {
            Ok(true) => {}
            Ok(false) => driver.state.spill_all(
                plan,
                &mut driver.reservation,
                spill,
                self.check,
                AfterSpill::RetryTile(self.spill_credit),
            )?,
            Err(err) => {
                driver.state = DriverStateKind::Failed((*err).clone());
                driver.reservation.clear();
                return Err(err);
            }
        }
        if let Some(lut) = &mut self.lut {
            lut.reset();
        }
        Ok(lanes)
    }

    fn deopt(&mut self) {
        self.flush();
    }

    fn fallback(&mut self, batch: RowVector) -> exn::Result<(), ExecError> {
        if let Some(stream) = &mut self.stream {
            stream.flush(self.driver, self.check)?;
            return (stream.send)(PartialBatch::Input(batch));
        }
        self.driver.transition_to_fallback(&batch, self.check)?;
        self.driver.ingest_ordinary(&batch, None)
    }
}

impl AggregateDriver {
    pub(crate) fn ingest(
        &mut self,
        batch: RowVector,
        lanes: Option<(HostBatchView, u64)>,
        flow_bytes: Option<u64>,
        check: CheckCancelled<'_>,
    ) -> exn::Result<(), ExecError> {
        self.ingest_terminal(batch, lanes, flow_bytes, check, None)
    }

    pub(super) fn ingest_terminal(
        &mut self,
        batch: RowVector,
        lanes: Option<(HostBatchView, u64)>,
        flow_bytes: Option<u64>,
        check: CheckCancelled<'_>,
        mut stream: Option<&mut StreamOutput<'_>>,
    ) -> exn::Result<(), ExecError> {
        let Some(plan) = self.lanes.clone() else {
            return self.ingest_ordinary(&batch, flow_bytes);
        };
        let Some((view, start)) = lanes else {
            if batch.active_rows() == 0 {
                return Ok(());
            }
            return plan.tile.upstream(batch, check, |out| {
                if let Some(target) = &mut stream {
                    target.flush(self, check)?;
                    return (target.send)(PartialBatch::Input(out));
                }
                self.transition_to_fallback(&out, check)?;
                self.ingest_ordinary(
                    &out,
                    if plan.tile.steps().is_empty() {
                        flow_bytes
                    } else {
                        None
                    },
                )
            });
        };
        let bytes = crate::flow::is_active()
            .then(|| flow_bytes.unwrap_or_else(|| batch.decoded_bytes() as u64));
        let lut = plan
            .grouping
            .as_ref()
            .filter(|_| !stream.as_ref().is_some_and(|s| s.stats.passthrough))
            .and_then(|g| g.bare_key_cols.map(|cols| (&g.layout, cols)))
            .and_then(|(layout, cols)| SmallDictKeyLut::try_new(&batch, layout, cols));

        // The frame lives across host traps. An in-flight spill can reuse the
        // retired index, but it cannot borrow the suspended frame's charge.
        let inner = self.state.active();
        let mut frame = std::mem::take(&mut inner.regs);
        let charge = std::mem::replace(
            &mut inner.register_charge,
            MemoryReservation::new(None, "FusedPrimitivesAgg"),
        );
        let mut sink = FixedCapAgg {
            stream: stream.as_deref_mut(),
            restore_index: false,
            plan: &plan,
            driver: self,
            check,
            global: GlobalDecimalStage::new(),
            groups: SmallGroupDecimalStage::new(),
            lut,
            growth: None,
            spill_credit: charge
                .bytes()
                .saturating_sub(TileFrame::bytes_for_program(plan.program())),
            rows: 0,
        };
        let result = plan
            .tile
            .reduce(&batch, &view, &mut frame, &mut sink, check, bytes);
        sink.flush();
        let rows = sink.rows;
        if let DriverStateKind::Primitive(inner) = &mut self.state {
            inner.regs = frame;
            inner.register_charge = charge;
        }
        let remainder = result?;
        let metrics = &self.exec.metrics;
        metrics.add_wall_ns(crate::pool::monotonic_ns(plan.host.as_deref()).saturating_sub(start));
        if rows != 0 {
            metrics.add_rows_in(rows);
            if remainder.is_none() {
                metrics.add_batches_in(1);
            }
            if let Some(bytes) = bytes {
                let amount = bytes.saturating_mul(rows) / (batch.active_rows() as u64).max(1);
                metrics.add_bytes_in(amount);
                if let Some(last) = plan.tile.steps().last() {
                    last.profile_label().1.add_output_bytes(amount);
                }
            }
        }
        if let Some(out) = remainder {
            if let Some(stream) = stream {
                stream.flush(self, check)?;
                return (stream.send)(PartialBatch::Input(out));
            }
            self.transition_to_fallback(&out, check)?;
            self.ingest_ordinary(&out, None)?;
        }
        if let DriverStateKind::Primitive(inner) = &self.state {
            debug_assert_eq!(self.reservation.bytes(), inner.mode.approx_memory_bytes());
        }
        Ok(())
    }
}
