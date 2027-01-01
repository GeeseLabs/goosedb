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

//! A morsel borrows source buffers until its last deferred gather. A sparse
//! connector lives on this stack only. Its tail is consumed before returning,
//! so it cannot hold a row handle (or a source owner) across morsels.

use std::ops::ControlFlow;
use std::ops::Range;
use std::sync::atomic::Ordering;

use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use super::Compress;
use super::TileCompiler;
use super::TileInst;
use super::TileProgram;
use super::expand::Expansion;
use super::materialize::BatchMaterialize;
use super::probe::ProbeInput;
use super::source::sparse_selection;
use crate::engine::steps::StreamStep;
use crate::error::ExecError;
use crate::operators::hash_join::lookup::BoundProbe;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::TileFrame;
use crate::primitives::lane_ir::TileHostEnv;
use crate::primitives::lane_ir::TileOutcome;
use crate::primitives::lane_ir::TileSlice;
use crate::primitives::lane_ir::TileVecFile;
use crate::primitives::lane_ir::WIDE_DEC64_BOUND;
use crate::primitives::lane_ir::eval::TileState;
use crate::primitives::lane_ir::eval::eval_range;
use crate::primitives::lane_ir::load::load_col_tile;
use crate::primitives::lane_ir::operators::TileEvalRelease;
use crate::primitives::lane_ir::operators::TileRegView;
use crate::primitives::lane_ir::operators::with_tile_frame;
use crate::primitives::lane_ir::predicate::TestDictBitset;
use crate::primitives::lane_ir::tile_mask_for_len;
use crate::primitives::span::HostBatchView;

/// A pending partial tile plus one complete input tile always fits. When
/// dense input follows sparse input the tail must be drained first.
struct CompressRing {
    rows: [u32; 2 * TILE_LANES],
    len: usize,
}

impl CompressRing {
    fn push(&mut self, tile: TileSlice<'_>) {
        let mut mask = tile.active_mask;
        while mask != 0 {
            self.rows[self.len] = tile.row_id(mask.trailing_zeros() as usize);
            self.len += 1;
            mask &= mask - 1;
        }
    }

    fn drain(
        &mut self,
        run: &mut Morsel<'_>,
        edge: &Compress,
        driver: &mut Dispatch<'_>,
    ) -> exn::Result<(), ExecError> {
        let n = self.len.min(TILE_LANES);
        if n == 0 {
            return Ok(());
        }
        let slice = TileSlice {
            sel: Some(&self.rows[..n]),
            base_idx: 0,
            tile_len: n,
            active_mask: tile_mask_for_len(n),
        };
        run.reload(edge, slice);
        run.drive(&edge.consumer.insts, slice, true, driver)?;
        self.rows.copy_within(n..self.len, 0);
        self.len -= n;
        Ok(())
    }
}

pub(super) enum TileTrap {
    Completed(u64),
    SqlFault(TileOutcome),
    Expand { join: usize, next: usize, mask: u64 },
    OutputBatchReady,
    EarlyStop,
}

type Output<'a> = dyn FnMut(RowVector) -> exn::Result<ControlFlow<()>, ExecError> + 'a;

pub(super) struct Dispatch<'a> {
    pub check: &'a dyn Fn() -> exn::Result<(), ExecError>,
    pub pairs: Option<Range<usize>>,
    pub stopped: bool,
    pub tiles: usize,
    emit: &'a mut Output<'a>,
}

pub(super) struct Morsel<'a> {
    pub plan: &'a TileProgram,
    pub bindings: &'a [Option<BoundProbe<'a>>],
    pub expansions: Vec<Option<Expansion<'a>>>,
    input: &'a RowVector,
    view: &'a HostBatchView,
    pub frame: &'a mut TileFrame,
    state: TileState<'a>,
    pub vecs: Option<TileVecFile>,
    dict: Option<TestDictBitset<'a>>,
    runtime: Vec<Option<SelectivityVector>>,
    output: Option<BatchMaterialize<'a>>,
}

fn first_bits(mut mask: u64, count: usize) -> u64 {
    if count >= mask.count_ones() as usize {
        return mask;
    }
    if mask & mask.wrapping_add(1) == 0 {
        return tile_mask_for_len(count);
    }
    let all = mask;
    for _ in 0..count {
        mask &= mask - 1;
    }
    all ^ mask
}

fn restrict(slice: TileSlice<'_>, accepts: impl Fn(usize) -> bool) -> u64 {
    let mut mask = slice.active_mask;
    let mut keep = 0;
    while mask != 0 {
        let lane = mask.trailing_zeros() as usize;
        if accepts(slice.row_id(lane) as usize) {
            keep |= 1 << lane;
        }
        mask &= mask - 1;
    }
    keep
}

impl Morsel<'_> {
    fn reload(&mut self, edge: &Compress, slice: TileSlice<'_>) {
        for load in &edge.residuals {
            let bounds = self.view.dec64_bounds_opt();
            // SAFETY: The ring contains row handles from this morsel, and
            // the source and destination were checked when binding the tile.
            unsafe {
                load_col_tile(
                    &self.view.cols_slice()[load.col],
                    load.ty,
                    slice,
                    bounds.map_or(WIDE_DEC64_BOUND, |b| b[load.col]),
                    self.frame,
                    usize::from(load.dst.0),
                );
            }
        }
    }

    #[inline]
    pub(super) fn expressions(
        &mut self,
        range: std::ops::Range<usize>,
        tile: TileSlice<'_>,
    ) -> TileOutcome {
        let mut host = self.vecs.as_mut().map(|vecs| TileHostEnv {
            batch: self.input,
            vecs,
        });
        // SAFETY: The view owns the checked spans. The ring stores
        // only indices from this same view, in survivor order.
        unsafe {
            eval_range(
                &self.plan.projection.program,
                self.view,
                &mut self.state,
                range,
                tile,
                self.frame,
                host.as_mut(),
            )
        }
    }

    #[inline]
    fn eval(&mut self, block: &[TileInst], mut tile: TileSlice<'_>) -> TileTrap {
        for (pc, inst) in block.iter().enumerate() {
            if tile.active_mask == 0 {
                break;
            }
            match *inst {
                TileInst::Evaluate { start: 0, .. } if self.dict.is_some() => {
                    let dict = self.dict.as_ref().unwrap();
                    tile.active_mask = restrict(tile, |row| dict.accepts(row));
                    self.state.counts[0] += u64::from(tile.active_mask.count_ones());
                }
                TileInst::Evaluate { start, end } => {
                    let out = self.expressions(start..end, tile);
                    if out.error_mask != 0 {
                        return TileTrap::SqlFault(out);
                    }
                    tile.active_mask = out.active_mask;
                }
                TileInst::ExpandMultiJoin { index } => {
                    return TileTrap::Expand {
                        join: index,
                        next: pc + 1,
                        mask: tile.active_mask,
                    };
                }
                TileInst::Probe { index } => {
                    let plan = &self.plan.probes[index];
                    let binding = self.bindings.get(index).and_then(Option::as_ref);
                    let mut mask = plan.candidates(self.plan.steps(), binding, self.frame, tile);
                    if mask != 0 && !plan.residual.is_empty() {
                        let out = self.expressions(
                            plan.residual.clone(),
                            TileSlice {
                                active_mask: mask,
                                ..tile
                            },
                        );
                        if out.error_mask != 0 {
                            return TileTrap::SqlFault(out);
                        }
                        mask = out.active_mask;
                    }
                    tile.active_mask =
                        plan.confirm(self.plan.steps(), self.frame, tile.active_mask, mask);
                }
                TileInst::EvalRuntimeFilter { step, .. } => {
                    if let Some(sel) = &self.runtime[step] {
                        if tile.sel.is_none()
                            && tile.base_idx.is_multiple_of(TILE_LANES)
                            && let Some(bm) = sel.bitmap()
                        {
                            tile.active_mask &= bm.get_word(tile.base_idx / TILE_LANES);
                        } else {
                            tile.active_mask = restrict(tile, |row| sel.is_selected(row));
                        }
                    }
                }
                TileInst::AssignRowNumber { step, dst } => {
                    let StreamStep::RowNumbers { next, .. } = &self.plan.steps()[step] else {
                        unreachable!()
                    };
                    let n = u64::from(tile.active_mask.count_ones());
                    let Ok(first) = next.try_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                        v.checked_add(n).filter(|end| *end <= i64::MAX as u64 + 1)
                    }) else {
                        return TileTrap::SqlFault(TileOutcome::overflow(tile.active_mask));
                    };
                    let d = usize::from(dst.0);
                    self.frame.valid[d] = tile.active_mask;
                    let mut mask = tile.active_mask;
                    let mut value = first;
                    while mask != 0 {
                        self.frame.lo[d][mask.trailing_zeros() as usize] = value;
                        value += 1;
                        mask &= mask - 1;
                    }
                }
                TileInst::TruncateActivePrefix { step } => {
                    let StreamStep::Limit { op, .. } = &self.plan.steps()[step] else {
                        unreachable!()
                    };
                    let range = op.claim(tile.active_mask.count_ones() as usize);
                    tile.active_mask = first_bits(tile.active_mask, range.end)
                        & !first_bits(tile.active_mask, range.start);
                }
                TileInst::CountActive { step } => {
                    self.state.counts[step] += u64::from(tile.active_mask.count_ones());
                }
            }
        }
        TileTrap::Completed(tile.active_mask)
    }

    #[cold]
    pub(super) fn diagnose(
        &mut self,
        tile: TileSlice<'_>,
        fault: TileOutcome,
    ) -> exn::Result<(), ExecError> {
        if let Some(err) = fault.sql_error_with_host(
            &self.plan.projection.program,
            self.frame,
            self.vecs.as_mut(),
        ) {
            return Err(err);
        }
        let Some(pc) = fault.fault_pc else {
            exn::bail!(ExecError::overflow("Row number exceeds BIGINT"));
        };
        let lane = fault.error_mask.trailing_zeros() as usize;
        self.plan.replay(
            self.input.slice(tile.row_id(lane) as usize, 1),
            self.frame,
            lane,
            pc as usize,
        )?;
        exn::bail!(fault.error_kind.into_exec_error())
    }

    #[inline]
    pub(super) fn drive(
        &mut self,
        block: &[TileInst],
        mut tile: TileSlice<'_>,
        emit: bool,
        driver: &mut Dispatch<'_>,
    ) -> exn::Result<u64, ExecError> {
        let mark = self
            .vecs
            .as_ref()
            .map(|_| goose_vector::eval_memory::held_bytes());
        self.state.suspended = false;
        let trap = self.eval(block, tile);
        let _release = TileEvalRelease(mark.map_or(0, |m| {
            goose_vector::eval_memory::held_bytes().saturating_sub(m)
        }));
        match trap {
            TileTrap::Completed(mask) => tile.active_mask = mask,
            TileTrap::SqlFault(fault) => self.diagnose(tile, fault)?,
            TileTrap::Expand { join, next, mask } => {
                debug_assert!(emit);
                tile.active_mask = mask;
                self.expand(join, &block[next..], tile, driver)?;
                tile.active_mask = 0;
            }
            TileTrap::OutputBatchReady | TileTrap::EarlyStop => unreachable!("sink trap"),
        }
        let publish = emit && !self.state.suspended;
        if publish && tile.active_mask != 0 {
            self.publish(tile, driver)?;
        }
        if let Some(vecs) = &mut self.vecs {
            vecs.clear_tile();
        }
        Ok(if publish { 0 } else { tile.active_mask })
    }

    fn publish(
        &mut self,
        mut tile: TileSlice<'_>,
        driver: &mut Dispatch<'_>,
    ) -> exn::Result<(), ExecError> {
        while tile.active_mask != 0 {
            if self.output.is_none() {
                self.output = Some(BatchMaterialize::new(self.plan, self.input)?);
            }
            let output = self.output.as_mut().expect("open output");
            let mask = if self.plan.output_cap.is_some() {
                first_bits(tile.active_mask, output.remaining())
            } else {
                tile.active_mask
            };
            output.append(
                TileSlice {
                    active_mask: mask,
                    ..tile
                },
                TileRegView {
                    program: &self.plan.projection.program,
                    regs: self.frame,
                    vecs: self.vecs.as_ref(),
                },
            )?;
            tile.active_mask &= !mask;
            if self.plan.output_cap.is_some() && output.remaining() == 0 {
                let full = self.output.take().expect("filled output");
                if let Some(batch) = full.finish(self.input)? {
                    match driver.forward(batch)? {
                        TileTrap::EarlyStop => break,
                        TileTrap::OutputBatchReady => {}
                        _ => unreachable!("batch forwarding"),
                    }
                }
            }
        }
        Ok(())
    }

    fn execute(&mut self, driver: &mut Dispatch<'_>) -> exn::Result<(), ExecError> {
        let plan = self.plan;
        let mut ring = CompressRing {
            rows: [0; 2 * TILE_LANES],
            len: 0,
        };
        let min_fill = plan.compress.as_ref().map_or(0, |c| {
            plan.steps().iter().fold(c.min_fill, |n, s| match s {
                StreamStep::Limit {
                    ordered_input: true,
                    op,
                    ..
                } => n.min(op.remaining()),
                _ => n,
            })
        });
        // A pending sparse tail must precede a dense bypass. When there is
        // no tail, one interpreter invocation covers both expression ranges.
        let through = plan.compress.as_ref().and_then(|edge| {
            let [TileInst::Evaluate { start: 0, end: cut }] = plan.entry.insts.as_slice() else {
                return None;
            };
            let [TileInst::Evaluate { start, end }] = edge.consumer.insts.as_slice() else {
                return None;
            };
            if self.dict.is_some() || start != cut {
                return None;
            }
            self.state.cut = *cut;
            self.state.min_fill = min_fill;
            Some([TileInst::Evaluate {
                start: 0,
                end: *end,
            }])
        });
        for tile in self.view.tiles(self.input.selection.as_ref()) {
            if driver.stopped || (plan.output_cap.is_some() && plan.exhausted()) {
                break;
            }
            if tile.base_idx.is_multiple_of(64 * TILE_LANES) {
                (driver.check)()?;
            }
            if tile.active_mask == 0 {
                continue;
            }
            let mask = if ring.len == 0
                && let Some(range) = &through
            {
                self.drive(range, tile, true, driver)?
            } else {
                self.drive(&plan.entry.insts, tile, plan.compress.is_none(), driver)?
            };
            if let Some(c) = &plan.compress
                && mask != 0
            {
                let survivors = TileSlice {
                    active_mask: mask,
                    ..tile
                };
                if mask.count_ones() as usize >= min_fill {
                    let reload = ring.len != 0 || self.dict.is_some();
                    if ring.len != 0 {
                        ring.drain(self, c, driver)?;
                    }
                    if reload {
                        self.reload(c, survivors);
                    }
                    self.drive(&c.consumer.insts, survivors, true, driver)?;
                } else {
                    ring.push(survivors);
                    if ring.len >= TILE_LANES {
                        ring.drain(self, c, driver)?;
                    }
                }
            }
        }
        if !driver.stopped
            && let Some(c) = &plan.compress
        {
            ring.drain(self, c, driver)?;
        }
        Ok(())
    }
}

impl Dispatch<'_> {
    fn forward(&mut self, batch: RowVector) -> exn::Result<TileTrap, ExecError> {
        self.stopped = (self.emit)(batch)?.is_break();
        Ok(if self.stopped {
            TileTrap::EarlyStop
        } else {
            TileTrap::OutputBatchReady
        })
    }
}

impl TileProgram {
    pub(crate) fn expands(&self) -> bool {
        self.output_cap.is_some()
    }

    pub(crate) fn process(
        &self,
        batch: RowVector,
        check: &dyn Fn() -> exn::Result<(), ExecError>,
    ) -> exn::Result<Option<RowVector>, ExecError> {
        debug_assert!(!self.expands());
        self.process_bound(
            batch,
            &mut Dispatch {
                check,
                pairs: None,
                tiles: 0,
                stopped: false,
                emit: &mut |_| unreachable!("single output"),
            },
            true,
        )
    }

    pub(crate) fn feed(
        &self,
        batch: RowVector,
        pairs: Option<Range<usize>>,
        check: &dyn Fn() -> exn::Result<(), ExecError>,
        mut emit: impl FnMut(RowVector) -> exn::Result<ControlFlow<()>, ExecError>,
    ) -> exn::Result<(), ExecError> {
        // VALUES and replays can exceed the configured probe batch.
        // Limit non-expanding input too, including a late-bound probe.
        if let Some(cap) = self.probe_chunk(batch.active_rows()) {
            for start in (0..batch.num_rows).step_by(cap) {
                if self.exhausted() {
                    break;
                }
                check()?;
                let part = batch.slice(start, cap.min(batch.num_rows - start));
                if let Some(out) = self.process(part, check)?
                    && emit(out)?.is_break()
                {
                    break;
                }
            }
            return Ok(());
        }
        let mut driver = Dispatch {
            check,
            pairs,
            tiles: 0,
            stopped: false,
            emit: &mut emit,
        };
        if let Some(last) = self.process_bound(batch, &mut driver, true)?
            && !driver.stopped
        {
            driver.forward(last)?;
        }
        Ok(())
    }

    fn process_bound(
        &self,
        batch: RowVector,
        driver: &mut Dispatch<'_>,
        may_rebind: bool,
    ) -> exn::Result<Option<RowVector>, ExecError> {
        let program = &self.projection.program;
        let input = batch.active_rows();
        let start = crate::pool::monotonic_ns(self.host.as_deref());
        let mut counts = vec![0; self.steps().len()];
        let avg_bytes =
            crate::flow::is_active().then(|| (batch.decoded_bytes() / input.max(1)) as u64);
        if input == 0 {
            self.record(0, &counts, 0, avg_bytes, false);
            return Ok(None);
        }
        let simple =
            program.insts.is_empty() && !self.changes_cardinality() && !self.has_row_numbers();
        if simple
            || (matches!(self.steps(), [StreamStep::Project { .. }])
                && self.projection.encoded_domain(&batch))
        {
            if !program.matches_input(&batch) {
                return self.unbound(batch, driver, may_rebind);
            }
            let cols = if simple {
                self.projection
                    .assemble(batch.num_rows, &batch, None, vec![])?
            } else {
                self.projection
                    .eval_resolved(&batch, batch.selection.as_ref(), false, false)?
            };
            let mut out =
                RowVector::new_with_rows(self.output_schema.clone(), cols, batch.num_rows)
                    .map_err(ExecError::from_vector)?;
            out.selection = batch.selection;
            self.record(
                input as u64,
                &counts,
                crate::pool::monotonic_ns(self.host.as_deref()).saturating_sub(start),
                avg_bytes,
                false,
            );
            return Ok(Some(out));
        }
        let selection = sparse_selection(batch.selection.as_ref(), batch.num_rows);
        let Some(view) = HostBatchView::for_program_with_selection(&batch, program, selection)
        else {
            return self.unbound(batch, driver, may_rebind);
        };
        let dict = if let Some(col) = self.dict_prefix
            && let Vector::Dictionary(dict) = &batch.columns[col]
            && !dict.values.is_empty()
            && dict.values.len() <= batch.num_rows / 4
            && let StreamStep::Filter { op, .. } = &self.steps()[0]
            && let Some(bound) = op.compiled_program(&batch.schema)
        {
            bound
                .checked_filter()?
                .dictionary(col, dict, batch.selection.as_ref())
                .transpose()?
        } else {
            None
        };
        let mut runtime = Vec::new();
        for block in std::iter::once(&self.entry).chain(self.compress.iter().map(|c| &c.consumer)) {
            for inst in &block.insts {
                if let TileInst::EvalRuntimeFilter { step, slots } = inst {
                    let StreamStep::RuntimeFilter { filters, .. } = &self.steps()[*step] else {
                        unreachable!()
                    };
                    runtime.resize(*step + 1, None);
                    for (filter, slot) in filters.iter().zip(slots) {
                        if let Some(i) = slot {
                            runtime[*step] = Some(filter.eval_on_vector(
                                &batch.columns[*i],
                                runtime[*step].as_ref().or(batch.selection.as_ref()),
                            ));
                        }
                    }
                }
            }
        }
        let mut inputs = ProbeInput::bind(self, &batch)?;
        let bindings = ProbeInput::prepare(&mut inputs, self, batch.num_rows);
        let result = with_tile_frame(program.num_regs(), self.wide, |frame| {
            let mut run = Morsel {
                plan: self,
                input: &batch,
                view: &view,
                frame,
                bindings: &bindings,
                expansions: if self.expands() {
                    self.probes
                        .iter()
                        .map(|probe| {
                            probe
                                .expand
                                .as_ref()
                                .map(|edge| Expansion::new(edge, program))
                                .transpose()
                        })
                        .collect::<exn::Result<Vec<_>, ExecError>>()?
                } else {
                    Vec::new()
                },
                state: TileState {
                    tables: &self.tables,
                    ..TileState::new(self.extra_masks, std::mem::take(&mut counts))
                },
                vecs: program
                    .has_host_ops()
                    .then(|| TileVecFile::for_program(program)),
                dict,
                runtime,
                output: None,
            };
            run.execute(driver)?;
            counts = run.state.counts;
            match run.output {
                Some(output) => output.finish(&batch),
                None => Ok(None),
            }
        })?;
        self.record(
            input as u64,
            &counts,
            crate::pool::monotonic_ns(self.host.as_deref()).saturating_sub(start),
            avg_bytes,
            driver.pairs.is_some(),
        );
        Ok(result)
    }

    /// Rebind expressions against an unexpected input layout before taking
    /// any stateful action. No typed span has been consumed at this point.
    fn unbound(
        &self,
        mut batch: RowVector,
        driver: &mut Dispatch<'_>,
        may_rebind: bool,
    ) -> exn::Result<Option<RowVector>, ExecError> {
        if !self.probes.is_empty()
            || self
                .steps()
                .iter()
                .any(|s| matches!(s, StreamStep::ElidedJoinProject { .. }))
        {
            if may_rebind && let Some(bound) = TileCompiler::rebind(self, batch.schema.clone()) {
                return bound.process_bound(batch, driver, false);
            }
            exn::bail!(ExecError::type_mismatch(
                "Input does not match the join's probe schema"
            ));
        }
        for step in self.steps() {
            let Some(out) = step.apply_single(batch)? else {
                return Ok(None);
            };
            batch = out;
        }
        Ok(Some(batch))
    }
}
