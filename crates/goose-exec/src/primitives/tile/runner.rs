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
use super::timing::TileClock;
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
pub(super) struct CompressRing {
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
        if run.clock.sampling {
            run.clock.enter(edge.consumer_step);
        }
        run.reload(edge, slice);
        run.drive(&edge.consumer.insts, slice, true, driver)?;
        self.rows.copy_within(n..self.len, 0);
        self.len -= n;
        Ok(())
    }
}

pub(in crate::primitives) enum TileTrap {
    SinkFull { committed_mask: u64 },
    Materialize,
    Completed(u64),
    SqlFault(TileOutcome),
    Expand { join: usize, next: usize, mask: u64 },
    OutputBatchReady,
    EarlyStop,
}

type Output<'a> = dyn FnMut(RowVector) -> exn::Result<ControlFlow<()>, ExecError> + 'a;

/// Fixed-capacity reductions can refuse a tile without changing any
/// accumulator. Only the host may grant storage or publish spilled frames.
pub(in crate::primitives) trait Reduction {
    fn range(&self) -> Range<usize>;
    fn ingest(&mut self, tile: TileSlice<'_>, frame: &TileFrame) -> TileTrap;
    fn resume(&mut self, lanes: usize) -> exn::Result<usize, ExecError>;
    fn deopt(&mut self);
    fn fallback(&mut self, batch: RowVector) -> exn::Result<(), ExecError>;
}

pub(in crate::primitives) enum TileSink<'a> {
    BatchMaterialize(&'a mut Output<'a>),
    /// A fused driver still holds its aggregate lock during fallback.
    AggregateInput(&'a mut Output<'a>),
    FixedCapAgg(&'a mut dyn Reduction),
    RadixScatter(crate::primitives::radix_scatter::RadixScatter<'a>),
}

impl TileSink<'_> {
    /// A partition can fill halfway through a tile under skew. Grow just
    /// that partition on the host, then resume at the first pending row.
    #[inline]
    pub(in crate::primitives) fn route(&mut self, mut tile: TileSlice<'_>, hashes: &[u64]) {
        let Self::RadixScatter(sink) = self else {
            unreachable!("radix target")
        };
        loop {
            match sink.append(tile, hashes) {
                TileTrap::Completed(_) => break,
                TileTrap::SinkFull { committed_mask } => {
                    tile.active_mask &= !committed_mask;
                    sink.grow();
                }
                _ => unreachable!("radix trap"),
            }
        }
    }
}

pub(super) struct Dispatch<'a> {
    pub check: &'a dyn Fn() -> exn::Result<(), ExecError>,
    pub pairs: Option<Range<usize>>,
    pub stopped: bool,
    pub tiles: usize,
    sink: TileSink<'a>,
}

pub(super) struct Morsel<'a> {
    pub(super) clock: TileClock<'a>,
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
    /// Prepared once per input, since a dictionary can supply the key.
    /// Clearing this after a deoptimization also skips any later arguments.
    reduction: Option<Range<usize>>,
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
    pub(super) fn expressions<const SAMPLE: bool>(
        &mut self,
        range: std::ops::Range<usize>,
        tile: TileSlice<'_>,
    ) -> TileOutcome {
        if SAMPLE && !range.is_empty() {
            return self.sample_spans(range, tile);
        }
        self.eval_span(range, tile)
    }

    // Each step starts at a balanced mask stack. Sample at those boundaries
    // and share the same interpreter body and register frame as ordinary
    // tiles. A suspended connector or fault still ends the range immediately.
    #[inline(never)]
    fn sample_spans(&mut self, range: Range<usize>, mut tile: TileSlice<'_>) -> TileOutcome {
        let mut start = range.start;
        let mut step = self.plan.lane_step(start);
        loop {
            self.clock.enter(step);
            let end = self
                .plan
                .lane_starts
                .get(step + 1)
                .copied()
                .unwrap_or(range.end)
                .min(range.end);
            let out = self.eval_span(start..end, tile);
            if end == range.end
                || out.active_mask == 0
                || out.error_mask != 0
                || self.state.suspended
            {
                return out;
            }
            tile.active_mask = out.active_mask;
            start = end;
            step += 1;
            while self.plan.lane_starts.get(step + 1) == Some(&start) {
                step += 1;
            }
        }
    }

    #[inline]
    fn eval_span(&mut self, range: Range<usize>, tile: TileSlice<'_>) -> TileOutcome {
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
    fn eval<const SAMPLE: bool>(
        &mut self,
        block: &[TileInst],
        mut tile: TileSlice<'_>,
        emit: bool,
    ) -> TileTrap {
        for (pc, inst) in block.iter().enumerate() {
            if tile.active_mask == 0 {
                break;
            }
            if SAMPLE {
                self.clock.enter(inst.step(self.plan));
            }
            match *inst {
                TileInst::Evaluate { start: 0, .. } if self.dict.is_some() => {
                    let dict = self.dict.as_ref().unwrap();
                    tile.active_mask = restrict(tile, |row| dict.accepts(row));
                    self.state.counts[0] += u64::from(tile.active_mask.count_ones());
                }
                TileInst::Evaluate { start, end } => {
                    // The last straight-line span and the sink arguments
                    // share a frame, an active mask and the same interpreter.
                    if emit
                        && pc + 1 == block.len()
                        && let Some(args) = &self.reduction
                        && args.start == end
                    {
                        return self.terminal::<SAMPLE>(start..args.end, tile);
                    }
                    let out = self.expressions::<SAMPLE>(start..end, tile);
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
                        let out = self.expressions::<SAMPLE>(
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
        if emit
            && tile.active_mask != 0
            && let Some(args) = &self.reduction
            && !args.is_empty()
        {
            return self.terminal::<SAMPLE>(args.clone(), tile);
        }
        TileTrap::Completed(tile.active_mask)
    }

    #[inline]
    fn terminal<const SAMPLE: bool>(
        &mut self,
        range: Range<usize>,
        tile: TileSlice<'_>,
    ) -> TileTrap {
        let out = self.expressions::<SAMPLE>(range, tile);
        if out.error_mask == 0 {
            TileTrap::Completed(out.active_mask)
        } else {
            TileTrap::SqlFault(out)
        }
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

    #[inline(never)]
    fn eval_tile_sampled(
        &mut self,
        block: &[TileInst],
        tile: TileSlice<'_>,
        emit: bool,
    ) -> TileTrap {
        self.eval::<true>(block, tile, emit)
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
        let trap = if self.clock.sampling {
            self.eval_tile_sampled(block, tile, emit)
        } else {
            self.eval::<false>(block, tile, emit)
        };
        let _release = TileEvalRelease(mark.map_or(0, |m| {
            goose_vector::eval_memory::held_bytes().saturating_sub(m)
        }));
        match trap {
            TileTrap::Completed(mask) => tile.active_mask = mask,
            TileTrap::SqlFault(fault) => {
                if let (Some(args), Some(pc), TileSink::FixedCapAgg(sink)) =
                    (&self.reduction, fault.fault_pc, &mut driver.sink)
                    && args.contains(&(pc as usize))
                {
                    if let Some(err) =
                        fault.sql_error_with_host(self.plan.lanes(), self.frame, self.vecs.as_mut())
                    {
                        return Err(err);
                    }
                    // Predicate semantics may require ordinary evaluation.
                    // Only the surviving outer lanes are still uncommitted.
                    sink.deopt();
                    self.reduction = None;
                    tile.active_mask = fault.active_mask;
                } else {
                    self.diagnose(tile, fault)?;
                }
            }
            TileTrap::Expand { join, next, mask } => {
                debug_assert!(emit);
                tile.active_mask = mask;
                self.expand(join, &block[next..], tile, driver)?;
                tile.active_mask = 0;
            }
            TileTrap::OutputBatchReady
            | TileTrap::EarlyStop
            | TileTrap::Materialize
            | TileTrap::SinkFull { .. } => unreachable!("sink trap"),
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
        if self.clock.sampling {
            self.clock.enter(self.plan.lane_starts.len() - 1);
        }
        if self.reduction.is_some()
            && let TileSink::FixedCapAgg(sink) = &mut driver.sink
        {
            // Arguments stay live across every retry and partial commit.
            let mut width = TILE_LANES;
            while tile.active_mask != 0 {
                let mask = first_bits(tile.active_mask, width);
                match sink.ingest(
                    TileSlice {
                        active_mask: mask,
                        ..tile
                    },
                    self.frame,
                ) {
                    TileTrap::Completed(_) => tile.active_mask &= !mask,
                    TileTrap::SinkFull { committed_mask } => {
                        debug_assert_eq!(committed_mask & !mask, 0);
                        tile.active_mask &= !committed_mask;
                        width = sink.resume(mask.count_ones() as usize)?;
                    }
                    TileTrap::Materialize => {
                        sink.deopt();
                        self.reduction = None;
                        break;
                    }
                    _ => unreachable!("reduction trap"),
                }
            }
        }
        while tile.active_mask != 0 {
            if self.output.is_none() {
                self.output = Some(BatchMaterialize::new(
                    self.plan,
                    self.input,
                    matches!(driver.sink, TileSink::FixedCapAgg(_)),
                )?);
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
                    match self.clock.outside(|| driver.forward(batch))? {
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
            self.clock.begin();
            if tile.active_mask == 0 {
                self.clock.end();
                continue;
            }
            let mask = if ring.len == 0
                && let Some(range) = &through
            {
                let step = plan
                    .compress
                    .as_ref()
                    .expect("combined block")
                    .consumer_step
                    - 1;
                let before = self.state.counts[step];
                let mask = self.drive(range, tile, true, driver)?;
                self.clock.bypass +=
                    u64::from(!self.state.suspended && self.state.counts[step] > before);
                mask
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
                if self.clock.sampling {
                    self.clock.enter(c.consumer_step);
                }
                if mask.count_ones() as usize >= min_fill {
                    self.clock.bypass += 1;
                    let reload = ring.len != 0 || self.dict.is_some();
                    if ring.len != 0 {
                        ring.drain(self, c, driver)?;
                    }
                    if reload {
                        self.reload(c, survivors);
                    }
                    self.drive(&c.consumer.insts, survivors, true, driver)?;
                } else {
                    self.clock.packed += 1;
                    ring.push(survivors);
                    if ring.len >= TILE_LANES {
                        ring.drain(self, c, driver)?;
                    }
                }
            }
            self.clock.end();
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
        self.stopped = match &mut self.sink {
            TileSink::BatchMaterialize(emit) | TileSink::AggregateInput(emit) => {
                emit(batch)?.is_break()
            }
            TileSink::RadixScatter(_) => unreachable!("partition output is a row handle"),
            TileSink::FixedCapAgg(sink) => {
                sink.fallback(batch)?;
                false
            }
        };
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
                sink: TileSink::BatchMaterialize(&mut |_| unreachable!("single output")),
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
        self.feed_output(batch, pairs, check, TileSink::BatchMaterialize(&mut emit))
    }

    fn feed_output<'a>(
        &self,
        batch: RowVector,
        pairs: Option<Range<usize>>,
        check: &'a dyn Fn() -> exn::Result<(), ExecError>,
        sink: TileSink<'a>,
    ) -> exn::Result<(), ExecError> {
        let mut driver = Dispatch {
            check,
            pairs,
            tiles: 0,
            stopped: false,
            sink,
        };
        // VALUES and replays can exceed the configured probe batch.
        // Limit non-expanding input too, including a late-bound probe.
        if let Some(cap) = self.probe_chunk(batch.active_rows()) {
            for start in (0..batch.num_rows).step_by(cap) {
                if self.exhausted() || driver.stopped {
                    break;
                }
                check()?;
                let part = batch.slice(start, cap.min(batch.num_rows - start));
                if let Some(out) = self.process_bound(part, &mut driver, true)? {
                    driver.forward(out)?;
                }
            }
            return Ok(());
        }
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
        let start = self
            .profile
            .is_none()
            .then(|| crate::pool::monotonic_ns(self.host.as_deref()));
        let wall = || {
            start.map_or(0, |t| {
                crate::pool::monotonic_ns(self.host.as_deref()).saturating_sub(t)
            })
        };
        let mut counts = vec![0; self.steps().len()];
        let avg_bytes =
            crate::flow::is_active().then(|| (batch.decoded_bytes() / input.max(1)) as u64);
        if input == 0 {
            self.record(0, &counts, 0, avg_bytes, false);
            return Ok(None);
        }
        let simple =
            program.insts.is_empty() && !self.changes_cardinality() && !self.has_row_numbers();
        if simple || (self.standalone_project && self.projection.encoded_domain(&batch)) {
            if !program.matches_input(&batch) {
                return self.unbound(batch, driver, may_rebind);
            }
            let clock = TileClock::new(self, 0);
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
            clock.flush(input as u64);
            self.record(input as u64, &counts, wall(), avg_bytes, false);
            return Ok(Some(out));
        }
        let selection = sparse_selection(batch.selection.as_ref(), batch.num_rows);
        let Some(view) = HostBatchView::for_program_with_selection(&batch, program, selection)
        else {
            return self.unbound(batch, driver, may_rebind);
        };
        let result = with_tile_frame(program.num_regs(), self.wide, |frame| {
            self.run_bound(&batch, &view, frame, driver, &mut counts)
        })?;
        self.record(
            input as u64,
            &counts,
            wall(),
            avg_bytes,
            driver.pairs.is_some(),
        );
        Ok(result)
    }

    /// A bound aggregate borrows the driver's charged frame. No intermediate
    /// batch or output builder is needed while the packed layout fits.
    pub(in crate::primitives) fn reduce(
        &self,
        batch: &RowVector,
        view: &HostBatchView,
        frame: &mut TileFrame,
        sink: &mut dyn Reduction,
        check: &dyn Fn() -> exn::Result<(), ExecError>,
        bytes: Option<u64>,
    ) -> exn::Result<Option<RowVector>, ExecError> {
        let mut counts = vec![0; self.steps().len()];
        let mut driver = Dispatch {
            check,
            pairs: None,
            stopped: false,
            tiles: 0,
            sink: TileSink::FixedCapAgg(sink),
        };
        let last = self.run_bound(batch, view, frame, &mut driver, &mut counts)?;
        let rows = batch.active_rows() as u64;
        let width = bytes.map(|b| b / rows.max(1));
        if let Some(bytes) = bytes
            && let Some(first) = self.steps().first()
        {
            first.profile_label().1.add_bytes_in(bytes);
        }
        self.record(rows, &counts, 0, width, false);
        Ok(last)
    }

    fn run_bound(
        &self,
        batch: &RowVector,
        view: &HostBatchView,
        frame: &mut TileFrame,
        driver: &mut Dispatch<'_>,
        counts: &mut Vec<u64>,
    ) -> exn::Result<Option<RowVector>, ExecError> {
        let clock = TileClock::new(self, (view.active_len() as usize).div_ceil(TILE_LANES));
        let program = self.lanes();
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
        // Arbitration visits all registered sinks. It must run before taking
        // any sink lock, including when a fallback splits an oversized batch.
        let reclaim = matches!(driver.sink, TileSink::BatchMaterialize(_)).then_some(driver.check);
        let mut inputs = ProbeInput::bind(self, batch, reclaim)?;
        let bindings = ProbeInput::prepare(&mut inputs, self, batch.num_rows);

        let mut run = Morsel {
            clock,
            plan: self,
            input: batch,
            view,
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
                ..TileState::new(self.extra_masks, std::mem::take(counts))
            },
            vecs: program
                .has_host_ops()
                .then(|| TileVecFile::for_program(program)),
            dict,
            runtime,
            output: None,
            reduction: match &driver.sink {
                TileSink::FixedCapAgg(sink) => Some(sink.range()),
                _ => None,
            },
        };
        run.execute(driver)?;
        *counts = run.state.counts;
        let result = match run.output {
            Some(output) => output.finish(batch),
            None => Ok(None),
        };
        run.clock.flush(batch.active_rows() as u64);
        result
    }

    /// A different batch representation can still run the upstream steps
    /// against the actual layout. Only the reduction switches to ordinary
    /// ingestion and it sees each surviving row exactly once.
    pub(in crate::primitives) fn upstream(
        &self,
        batch: RowVector,
        check: &dyn Fn() -> exn::Result<(), ExecError>,
        mut emit: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        if self.steps().is_empty() {
            return emit(batch);
        }
        // The sink's argument range is outside the producer blocks. A
        // materializing dispatch runs the same prefix without evaluating
        // that range or compiling a new program for every fallback batch.
        self.feed_output(
            batch,
            None,
            check,
            TileSink::AggregateInput(&mut |out| {
                emit(out)?;
                Ok(ControlFlow::Continue(()))
            }),
        )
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
