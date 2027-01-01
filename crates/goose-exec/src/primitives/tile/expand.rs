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

//! Bounded fanout between two blocks. Each live probe lane owns a lookup
//! cursor and one lookahead. The successor always consumes a complete tile
//! before another candidate can replace its handles.

use std::ops::Range;

use goose_ir::JoinType;
use goose_vector::eval_memory::EvalScratchGuard;

use super::TileInst;
use super::join::ExpandMultiJoin;
use super::join::ProbeKey;
use super::join::ProbePlan;
use super::runner::Dispatch;
use super::runner::Morsel;
use crate::engine::steps::StreamStep;
use crate::error::ExecError;
use crate::operators::hash_join::NULL_ROW_SENTINEL as MISSING;
use crate::operators::hash_join::lookup::BoundProbe;
use crate::operators::hash_join::lookup::MatchCursor;
use crate::operators::hash_join::lookup::Storage;
use crate::primitives::lane_ir::LaneProgram;
use crate::primitives::lane_ir::LaneType;
use crate::primitives::lane_ir::Reg;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::TileFrame;
use crate::primitives::lane_ir::TileSlice;
use crate::primitives::lane_ir::TileVecFile;
use crate::primitives::lane_ir::host_call::TileVecValue;
use crate::primitives::lane_ir::operators::TileEvalRelease;
use crate::primitives::lane_ir::tile_mask_for_len;

struct Lane<'a> {
    cursor: MatchCursor<'a>,
    head: u32,
    next: u32,
}

impl<'a> Lane<'a> {
    fn open(mut cursor: MatchCursor<'a>) -> Self {
        let head = cursor.next().unwrap_or(MISSING);
        let next = if head == MISSING {
            MISSING
        } else {
            cursor.next().unwrap_or(MISSING)
        };
        Self { cursor, head, next }
    }

    fn advance(&mut self) -> bool {
        self.head = self.next;
        if self.next == MISSING {
            return false;
        }
        self.next = self.cursor.next().unwrap_or(MISSING);
        true
    }
}

struct Carried {
    reg: Reg,
    lo: [u64; TILE_LANES],
    hi: Option<Box<[i64; TILE_LANES]>>,
    valid: u64,
    bound: u64,
    vector: TileVecValue,
}

impl Carried {
    fn capture(&mut self, program: &LaneProgram, frame: &TileFrame, vecs: Option<&TileVecFile>) {
        let d = usize::from(self.reg.0);
        self.lo = frame.lo[d];
        self.valid = frame.valid[d];
        self.bound = frame.dec64_bound[d];
        if let Some(hi) = &mut self.hi {
            **hi = frame.hi[d];
        }
        if program.reg_types[d] == LaneType::Vector {
            self.vector = vecs.expect("live vector").slots[program.vec_slot(self.reg)].clone();
        }
    }

    fn restore(
        &self,
        program: &LaneProgram,
        frame: &mut TileFrame,
        vecs: Option<&mut TileVecFile>,
        lanes: &[u8],
    ) {
        let d = usize::from(self.reg.0);
        let ty = program.reg_types[d];
        let mut valid = 0;
        let mut bools = 0;
        for (i, &lane) in lanes.iter().enumerate() {
            valid |= ((self.valid >> lane) & 1) << i;
            if ty == LaneType::Bool {
                bools |= ((self.lo[0] >> lane) & 1) << i;
            } else {
                frame.lo[d][i] = self.lo[usize::from(lane)];
            }
            if let Some(hi) = &self.hi {
                frame.hi[d][i] = hi[usize::from(lane)];
            }
        }
        frame.valid[d] = valid;
        frame.dec64_bound[d] = self.bound;
        if ty == LaneType::Bool {
            frame.lo[d][0] = bools;
        }
        if ty == LaneType::Vector {
            let file = vecs.expect("host expression");
            let slot = program.vec_slot(self.reg);
            file.slots[slot] = self.expand_vector(lanes);
            file.slot_bytes[slot] = 0;
        }
    }

    // Only a computed vector (e.g. a volatile scalar result) needs
    // remapping. Ordinary variable-width columns still carry row ids.
    fn expand_vector(&self, lanes: &[u8]) -> TileVecValue {
        let (values, covered, exact_nulls) = match &self.vector {
            TileVecValue::Dense {
                values,
                exact_nulls,
            } => (values, u64::MAX, *exact_nulls),
            TileVecValue::Sparse {
                values,
                lanes_mask,
                exact_nulls,
            } => (values, *lanes_mask, *exact_nulls),
            other => return other.clone(),
        };
        let mut rows = [0; TILE_LANES];
        let mut mask = 0_u64;
        for (i, &lane) in lanes.iter().enumerate() {
            if covered & (1 << lane) != 0 {
                rows[mask.count_ones() as usize] =
                    (covered & tile_mask_for_len(usize::from(lane))).count_ones();
                mask |= 1 << i;
            }
        }
        if mask == 0 {
            return TileVecValue::AllNull;
        }
        TileVecValue::Sparse {
            lanes_mask: mask,
            values: values.take_shared(&rows[..mask.count_ones() as usize]),
            exact_nulls,
        }
    }
}

pub(super) struct Expansion<'a> {
    lanes: Vec<Lane<'a>>,
    carried: Vec<Carried>,
    pending: u64,
    matched: u64,
    _charge: EvalScratchGuard,
}

struct Candidates {
    source: [u8; TILE_LANES],
    rows: [u32; TILE_LANES],
    end: u64,
    valid: u64,
    len: usize,
}

impl<'a> Expansion<'a> {
    pub fn new(edge: &ExpandMultiJoin, program: &LaneProgram) -> exn::Result<Self, ExecError> {
        let mut charge = EvalScratchGuard::default();
        let mut bytes = size_of::<Lane<'a>>() * TILE_LANES;
        for reg in &edge.carried {
            bytes += size_of::<Carried>();
            if program.reg_types[usize::from(reg.0)] == LaneType::Wide128 {
                bytes += size_of::<[i64; TILE_LANES]>();
            }
        }
        charge
            .try_reserve_total(bytes)
            .map_err(ExecError::from_vector)?;
        let carried = edge
            .carried
            .iter()
            .map(|&reg| Carried {
                reg,
                lo: [0; TILE_LANES],
                hi: (program.reg_types[usize::from(reg.0)] == LaneType::Wide128)
                    .then(|| Box::new([0; TILE_LANES])),
                valid: 0,
                bound: 0,
                vector: TileVecValue::AllNull,
            })
            .collect();
        Ok(Self {
            lanes: (0..TILE_LANES)
                .map(|_| Lane::open(MatchCursor::default()))
                .collect(),
            carried,
            pending: 0,
            matched: 0,
            _charge: charge,
        })
    }

    /// Test the first two matches before changing lane domains. A table
    /// may have duplicates but not for any of this tile's keys.
    fn open(
        &mut self,
        plan: &ProbePlan,
        steps: &'a [StreamStep],
        binding: Option<&'a BoundProbe<'a>>,
        frame: &mut TileFrame,
        tile: TileSlice<'_>,
        pairs: Option<&Range<usize>>,
    ) -> Option<u64> {
        let handle = plan.slot.expect("build handle");
        let slot = usize::from(handle.0);
        let index = plan.index(steps);
        let mut active = tile.active_mask;
        let mut multiple = 0;
        let mut valid = 0;
        if binding.is_none()
            && let ProbeKey::Word(key) = plan.key
        {
            active &= frame.valid[usize::from(key.0)];
            if let Storage::Direct {
                min, buckets, next, ..
            } = &index.expect("integer key").storage
            {
                // Independent directory loads cover the common zero/one
                // case. Only duplicate chains require an actual cursor.
                valid = super::probe::direct(frame, key, handle, active, *min as u64, buckets);
                active = 0;
                if !next.is_empty() {
                    let mut hits = valid;
                    while hits != 0 {
                        let lane = hits.trailing_zeros() as usize;
                        hits &= hits - 1;
                        if next[frame.lo[slot][lane] as usize] != MISSING {
                            active |= 1 << lane;
                        }
                    }
                }
            }
        }
        while active != 0 {
            let i = active.trailing_zeros() as usize;
            active &= active - 1;
            let row = tile.row_id(i) as usize;
            let cursor = if let Some(input) = binding {
                if let ProbeKey::Packed(regs) = &plan.key {
                    input.packed(regs.iter().map(|reg| {
                        let r = usize::from(reg.0);
                        (frame.valid[r] & (1 << i) != 0).then(|| frame.lo[r][i])
                    }))
                } else {
                    input.cursor(row)
                }
            } else {
                match plan.key {
                    ProbeKey::Cross(n) => {
                        let span = if let Some(range) = pairs {
                            let base = row * n;
                            range.start.saturating_sub(base).min(n)
                                ..range.end.saturating_sub(base).min(n)
                        } else {
                            0..n
                        };
                        MatchCursor::rows(span)
                    }
                    ProbeKey::Word(reg) => {
                        let r = usize::from(reg.0);
                        if frame.valid[r] & (1 << i) == 0 {
                            MatchCursor::default()
                        } else {
                            MatchCursor::word(index.expect("integer key"), frame.lo[r][i])
                        }
                    }
                    _ => unreachable!("bound multiple-match key"),
                }
            };
            let lane = Lane::open(cursor);
            if lane.head != MISSING {
                valid |= 1 << i;
                frame.lo[slot][i] = u64::from(lane.head);
                if lane.next != MISSING {
                    multiple |= 1 << i;
                    self.lanes[i] = lane;
                }
            }
        }
        frame.valid[slot] = valid;
        if multiple == 0
            && tile.active_mask.count_ones() as usize
                <= plan.expand.as_ref().expect("fanout").batch_size
        {
            return Some(valid);
        }
        self.matched = 0;
        self.pending = if matches!(&steps[plan.step], StreamStep::HashJoinProbe { table, .. }
             if matches!(table.join_type, JoinType::Left | JoinType::Full | JoinType::LeftAnti))
        {
            tile.active_mask
        } else {
            valid
        };
        // Singletons need only a head. Delay even these two stores until
        // the tile actually has to change lane domains.
        let mut singles = self.pending & !multiple;
        while singles != 0 {
            let i = singles.trailing_zeros() as usize;
            singles &= singles - 1;
            self.lanes[i].head = if valid & (1 << i) == 0 {
                MISSING
            } else {
                frame.lo[slot][i] as u32
            };
            self.lanes[i].next = MISSING;
        }
        None
    }

    fn next(
        &mut self,
        tile: TileSlice<'_>,
        dst: &mut [u64; TILE_LANES],
        join: JoinType,
        cap: usize,
    ) -> Candidates {
        let mut out = Candidates {
            source: [0; TILE_LANES],
            rows: [0; TILE_LANES],
            end: 0,
            valid: 0,
            len: 0,
        };
        while self.pending != 0 && out.len < cap {
            let i = self.pending.trailing_zeros() as usize;
            let lane = &mut self.lanes[i];
            if (lane.head == MISSING
                && !matches!(join, JoinType::Left | JoinType::Full | JoinType::LeftAnti))
                || (matches!(join, JoinType::LeftSemi | JoinType::LeftAnti)
                    && self.matched & (1 << i) != 0)
            {
                self.pending &= self.pending - 1;
                continue;
            }
            let j = out.len;
            out.source[j] = i as u8;
            out.rows[j] = tile.row_id(i);
            dst[j] = u64::from(lane.head);
            out.valid |= u64::from(lane.head != MISSING) << j;
            if !lane.advance() {
                out.end |= 1 << j;
                self.pending &= self.pending - 1;
            }
            out.len += 1;
        }
        out
    }

    /// A rejected candidate is not an unmatched row until its *last*
    /// possible match has failed. The matched bits refer to input lanes,
    /// so a bucket can cross any number of output suspensions.
    fn accepted(&mut self, chunk: &Candidates, join: JoinType, accepted: u64) -> (u64, u64) {
        if !matches!(
            join,
            JoinType::Left | JoinType::Full | JoinType::LeftSemi | JoinType::LeftAnti
        ) {
            return (accepted, accepted);
        }
        let mut keep = 0;
        let mut unmatched = 0;
        for j in 0..chunk.len {
            let input = 1 << chunk.source[j];
            let bit = 1 << j;
            if accepted & bit != 0 {
                if self.matched & input == 0
                    || !matches!(join, JoinType::LeftSemi | JoinType::LeftAnti)
                {
                    keep |= bit;
                }
                self.matched |= input;
            } else if chunk.end & bit != 0 && self.matched & input == 0 {
                unmatched |= bit;
            }
        }
        (keep | unmatched, keep)
    }
}

impl<'a> Morsel<'a> {
    fn residual(&mut self, plan: &ProbePlan, tile: TileSlice<'_>) -> exn::Result<u64, ExecError> {
        if tile.active_mask == 0 || plan.residual.is_empty() {
            return Ok(tile.active_mask);
        }
        // Residual temporaries have no users past the join. Even a
        // completely rejected bucket must return their charge before
        // visiting the next candidates.
        let mark = self
            .vecs
            .as_ref()
            .map(|_| goose_vector::eval_memory::held_bytes());
        let out = self.expressions::<false>(plan.residual.clone(), tile);
        let _release = TileEvalRelease(mark.map_or(0, |m| {
            goose_vector::eval_memory::held_bytes().saturating_sub(m)
        }));
        if out.error_mask != 0 {
            self.diagnose(tile, out)?;
        }
        Ok(out.active_mask)
    }

    pub(super) fn expand(
        &mut self,
        index: usize,
        tail: &[TileInst],
        tile: TileSlice<'_>,
        driver: &mut Dispatch<'_>,
    ) -> exn::Result<(), ExecError> {
        let program = self.plan;
        let steps = program.steps();
        let plan = &program.probes[index];
        let edge = plan.expand.as_ref().expect("expansion descriptor");
        let StreamStep::HashJoinProbe { table, .. } = &steps[plan.step] else {
            unreachable!()
        };
        let join = table.join_type;
        let mut state = self.expansions[index].take().expect("acyclic expansion");
        let slot = usize::from(plan.slot.expect("handle").0);
        let binding = self.bindings.get(index).and_then(Option::as_ref);
        let pairs = if plan.step == 0 {
            driver.pairs.as_ref()
        } else {
            None
        };
        let single = state.open(plan, steps, binding, self.frame, tile, pairs);
        let cap = edge.batch_size.min(TILE_LANES);
        if let Some(valid) = single {
            let accepted = self.residual(
                plan,
                TileSlice {
                    active_mask: valid,
                    ..tile
                },
            )?;
            let active_mask = plan.confirm(steps, self.frame, tile.active_mask, accepted);
            if active_mask != 0 {
                self.drive(
                    tail,
                    TileSlice {
                        active_mask,
                        ..tile
                    },
                    true,
                    driver,
                )?;
                if self.clock.sampling {
                    self.clock.enter(plan.step);
                }
            }
        } else {
            let code = &program.projection.program;
            for reg in &mut state.carried {
                reg.capture(code, self.frame, self.vecs.as_ref());
            }
            while state.pending != 0 && !driver.stopped {
                // An upstream limit already admitted this row. Only this
                // probe and its suffix can stop the remaining matches.
                if program.exhausted_from(plan.step) {
                    break;
                }
                let chunk = state.next(tile, &mut self.frame.lo[slot], join, cap);
                if chunk.len == 0 {
                    break;
                }
                for reg in &state.carried {
                    reg.restore(
                        code,
                        self.frame,
                        self.vecs.as_mut(),
                        &chunk.source[..chunk.len],
                    );
                }
                self.frame.valid[slot] = chunk.valid;
                let slice = TileSlice {
                    sel: Some(&chunk.rows[..chunk.len]),
                    base_idx: 0,
                    tile_len: chunk.len,
                    active_mask: chunk.valid,
                };
                let accepted = self.residual(plan, slice)?;
                let (active, matched) = state.accepted(&chunk, join, accepted);
                let active_mask = plan.confirm(steps, self.frame, active, matched);
                if active_mask != 0 {
                    self.drive(
                        tail,
                        TileSlice {
                            active_mask,
                            ..slice
                        },
                        true,
                        driver,
                    )?;
                    if self.clock.sampling {
                        self.clock.enter(plan.step);
                    }
                } else if let Some(vecs) = &mut self.vecs {
                    vecs.clear_tile();
                }
                driver.tiles += 1;
                if driver.tiles.is_multiple_of(64) {
                    let _poll = goose_ir::timeline::phase("ExpandMultiJoin checkpoint");
                    (driver.check)()?;
                }
            }
            for reg in &mut state.carried {
                reg.vector = TileVecValue::AllNull;
            }
        }
        self.expansions[index] = Some(state);
        Ok(())
    }
}
