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

//! Fixed-size accumulators for narrow decimal reductions.

use goose_ir::AggFunc;
use goose_ir::DataType;

use crate::operators::hash_agg::AggSpec;
use crate::operators::hash_agg::ColumnarAccs;
use crate::operators::hash_agg::numeric::NumericAcc;
use crate::operators::hash_agg::numeric::wide_decimal::SMALL_DECIMAL_GROUPS as SMALL_GROUP_LIMIT;
use crate::operators::hash_agg::numeric::wide_decimal::add_sum;
use crate::operators::hash_agg::slot::TypedAccCol;
use crate::primitives::lane_ir::Reg;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::TileRegisterFile;
use crate::primitives::lane_ir::tile_mask_for_len;

/// Maximum deduplicated decimal argument registers staged together in a batch.
pub(in crate::primitives::pipeline) const MAX_STAGED_REGS: usize = 8;

/// Maximum rows accumulated into 64-bit staged partials before flushing to `ColumnarAccs`.
pub(in crate::primitives::pipeline) const MAX_STAGED_ROWS: usize = 4096;

/// Per-row magnitude ceiling guaranteeing that any prefix sum of up to `MAX_STAGED_ROWS`
/// narrow decimal values stays strictly inside signed `i64` (`<= i64::MAX`).
pub(in crate::primitives::pipeline) const BATCH_STAGE_LIMIT: u64 =
    (i64::MAX as u64) / (MAX_STAGED_ROWS as u64);

const DECIMAL_SUM_HEADROOM_LIMIT: u128 = (i128::MAX - i64::MAX as i128) as u128;
const PARTIALS: usize = 4;

#[derive(Clone, Copy)]
pub(in crate::primitives::pipeline) enum StagedAggTarget {
    Decimal(u8),
    CountStar,
}

/// Deduplicated register-to-accumulator mapping for batch-level narrow decimal staging.
pub(in crate::primitives::pipeline) struct DecimalStagePlan {
    pub(in crate::primitives::pipeline) regs: [usize; MAX_STAGED_REGS],
    pub(in crate::primitives::pipeline) num_regs: usize,
    pub(in crate::primitives::pipeline) targets: Vec<StagedAggTarget>,
}

impl DecimalStagePlan {
    pub(in crate::primitives::pipeline) fn try_build(
        agg_specs: &[AggSpec],
        agg_arg_regs: &[Option<Reg>],
    ) -> Option<Self> {
        if agg_specs.len() != agg_arg_regs.len() || agg_specs.is_empty() {
            return None;
        }
        let mut regs = [0usize; MAX_STAGED_REGS];
        let mut num_regs = 0usize;
        let mut targets = Vec::with_capacity(agg_specs.len());

        for (spec, &arg_reg) in agg_specs.iter().zip(agg_arg_regs) {
            if spec.filter_expr.is_some() || spec.distinct || spec.func.is_extended() {
                return None;
            }
            if spec.func == AggFunc::Count && spec.arg_expr.is_none() {
                targets.push(StagedAggTarget::CountStar);
                continue;
            }
            if !matches!(spec.func, AggFunc::Sum | AggFunc::Avg)
                || !matches!(spec.input_type, DataType::Decimal(1..=38, _))
            {
                return None;
            }
            let r = arg_reg?.0 as usize;
            let slot = match regs[..num_regs].iter().position(|&existing| existing == r) {
                Some(idx) => idx,
                None => {
                    if num_regs >= MAX_STAGED_REGS {
                        return None;
                    }
                    let idx = num_regs;
                    regs[idx] = r;
                    num_regs += 1;
                    idx
                }
            };
            targets.push(StagedAggTarget::Decimal(slot as u8));
        }

        (num_regs > 0).then_some(Self {
            regs,
            num_regs,
            targets,
        })
    }

    #[inline(always)]
    fn regs_ready(&self, regs: &TileRegisterFile, full_mask: u64) -> bool {
        for &r in &self.regs[..self.num_regs] {
            if regs.valid[r] != full_mask || regs.dec64_bound[r] > BATCH_STAGE_LIMIT {
                return false;
            }
        }
        true
    }
}

#[inline]
fn accs_have_stage_headroom(accs: &ColumnarAccs, num_groups: usize) -> bool {
    for col in &accs.cols {
        match col {
            TypedAccCol::Count(_) => {}
            TypedAccCol::Numeric(NumericAcc::DecimalLimbs { .. }) => {}
            TypedAccCol::Numeric(NumericAcc::DecimalSum { sums, .. }) => {
                if sums[..num_groups]
                    .iter()
                    .any(|s| s.unsigned_abs() > DECIMAL_SUM_HEADROOM_LIMIT)
                {
                    return false;
                }
            }
            _ => return false,
        }
    }
    true
}

/// Batch-level narrow decimal staging for global (`num_groups == 1`) aggregation.
pub(in crate::primitives::pipeline) struct GlobalDecimalStage {
    sums: [i64; MAX_STAGED_REGS],
    rows: u64,
}

impl GlobalDecimalStage {
    #[inline]
    pub(in crate::primitives::pipeline) fn new() -> Self {
        Self {
            sums: [0; MAX_STAGED_REGS],
            rows: 0,
        }
    }

    #[inline]
    pub(in crate::primitives::pipeline) fn try_ingest_tile(
        &mut self,
        plan: &DecimalStagePlan,
        accs: &mut ColumnarAccs,
        regs: &TileRegisterFile,
        active_mask: u64,
        tile_len: usize,
    ) -> bool {
        let full_mask = tile_mask_for_len(tile_len);
        if active_mask != full_mask || !plan.regs_ready(regs, full_mask) {
            return false;
        }
        if self.rows == 0 && !accs_have_stage_headroom(accs, 1) {
            return false;
        }
        if self.rows as usize + tile_len > MAX_STAGED_ROWS {
            self.flush(plan, accs);
            if !accs_have_stage_headroom(accs, 1) {
                return false;
            }
        }
        if tile_len == TILE_LANES {
            for (s, &r) in plan.regs[..plan.num_regs].iter().enumerate() {
                let tile_sum: i64 = regs.lo[r].iter().map(|&v| v as i64).sum();
                self.sums[s] = self.sums[s].wrapping_add(tile_sum);
            }
        } else {
            for (s, &r) in plan.regs[..plan.num_regs].iter().enumerate() {
                let tile_sum: i64 = regs.lo[r][..tile_len].iter().map(|&v| v as i64).sum();
                self.sums[s] = self.sums[s].wrapping_add(tile_sum);
            }
        }
        self.rows += tile_len as u64;
        true
    }

    #[inline]
    pub(in crate::primitives::pipeline) fn flush(
        &mut self,
        plan: &DecimalStagePlan,
        accs: &mut ColumnarAccs,
    ) {
        if self.rows == 0 {
            return;
        }
        let rows = self.rows;
        for (col, &target) in accs.cols.iter_mut().zip(&plan.targets) {
            match (col, target) {
                (TypedAccCol::Count(counts), StagedAggTarget::CountStar) => {
                    counts[0] += rows;
                }
                (
                    TypedAccCol::Numeric(NumericAcc::DecimalSum { sums, flags }),
                    StagedAggTarget::Decimal(s),
                ) => {
                    add_sum(
                        &mut sums[0],
                        &mut flags[0],
                        i128::from(self.sums[s as usize]),
                    );
                }
                (
                    TypedAccCol::Numeric(NumericAcc::DecimalLimbs { totals, counts, .. }),
                    StagedAggTarget::Decimal(s),
                ) => {
                    totals[0].add_i64(self.sums[s as usize]);
                    counts[0] += rows;
                }
                _ => unreachable!("DecimalStagePlan verified target column kinds"),
            }
        }
        self.sums[..plan.num_regs].fill(0);
        self.rows = 0;
    }
}

/// Batch-level narrow decimal staging for small-group (`<= 16` groups) aggregation.
/// Eliminates per-tile partial-buffer zeroing, `DeltaCache` copies, and repeated `gids`
/// scans by fusing up to `MAX_STAGED_REGS` unique registers into one 4-lane scatter loop.
pub(in crate::primitives::pipeline) struct SmallGroupDecimalStage {
    sums: [[[i64; PARTIALS]; SMALL_GROUP_LIMIT]; MAX_STAGED_REGS],
    counts: [[u32; PARTIALS]; SMALL_GROUP_LIMIT],
    rows: u64,
    max_groups: usize,
}

impl SmallGroupDecimalStage {
    #[inline]
    pub(in crate::primitives::pipeline) fn new() -> Self {
        Self {
            sums: [[[0; PARTIALS]; SMALL_GROUP_LIMIT]; MAX_STAGED_REGS],
            counts: [[0; PARTIALS]; SMALL_GROUP_LIMIT],
            rows: 0,
            max_groups: 0,
        }
    }

    #[inline]
    pub(in crate::primitives::pipeline) fn is_empty(&self) -> bool {
        self.rows == 0
    }

    #[inline]
    pub(in crate::primitives::pipeline) fn try_ingest_ordered_tile(
        &mut self,
        plan: &DecimalStagePlan,
        accs: &mut ColumnarAccs,
        num_groups: usize,
        regs: &TileRegisterFile,
        gids: &[u32],
        active_mask: u64,
    ) -> bool {
        let tile_len = gids.len();
        let full_mask = tile_mask_for_len(tile_len);
        if num_groups == 0
            || num_groups > SMALL_GROUP_LIMIT
            || tile_len == 0
            || tile_len > TILE_LANES
            || active_mask != full_mask
            || !plan.regs_ready(regs, full_mask)
        {
            return false;
        }
        if self.rows == 0 && !accs_have_stage_headroom(accs, num_groups) {
            return false;
        }
        if self.rows as usize + tile_len > MAX_STAGED_ROWS {
            self.flush(plan, accs);
            if !accs_have_stage_headroom(accs, num_groups) {
                return false;
            }
        }
        self.max_groups = self.max_groups.max(num_groups);
        let group_mask = SMALL_GROUP_LIMIT - 1;
        const { assert!(SMALL_GROUP_LIMIT.is_power_of_two()) }
        macro_rules! scatter_n {
            ($n:expr, $(($idx:tt, $s:ident, $r:ident)),+) => {{
                $(let $r = &regs.lo[plan.regs[$idx]];)+
                let [$($s,)+ ..] = &mut self.sums;
                for pos in 0..$n {
                    let g = (gids[pos] as usize) & group_mask;
                    debug_assert!((gids[pos] as usize) < num_groups);
                    let lane = pos & (PARTIALS - 1);
                    self.counts[g][lane] += 1;
                    $($s[g][lane] = $s[g][lane].wrapping_add($r[pos] as i64);)+
                }
            }};
        }
        if tile_len == TILE_LANES {
            match plan.num_regs {
                1 => scatter_n!(TILE_LANES, (0, s0, r0)),
                2 => scatter_n!(TILE_LANES, (0, s0, r0), (1, s1, r1)),
                3 => scatter_n!(TILE_LANES, (0, s0, r0), (1, s1, r1), (2, s2, r2)),
                4 => scatter_n!(
                    TILE_LANES,
                    (0, s0, r0),
                    (1, s1, r1),
                    (2, s2, r2),
                    (3, s3, r3)
                ),
                5 => scatter_n!(
                    TILE_LANES,
                    (0, s0, r0),
                    (1, s1, r1),
                    (2, s2, r2),
                    (3, s3, r3),
                    (4, s4, r4)
                ),
                n_regs => {
                    for pos in 0..TILE_LANES {
                        let g = (gids[pos] as usize) & group_mask;
                        let lane = pos & (PARTIALS - 1);
                        self.counts[g][lane] += 1;
                        for (s, &r) in plan.regs[..n_regs].iter().enumerate() {
                            self.sums[s][g][lane] =
                                self.sums[s][g][lane].wrapping_add(regs.lo[r][pos] as i64);
                        }
                    }
                }
            }
        } else {
            for pos in 0..tile_len {
                let g = (gids[pos] as usize) & group_mask;
                let lane = pos & (PARTIALS - 1);
                self.counts[g][lane] += 1;
                for (s, &r) in plan.regs[..plan.num_regs].iter().enumerate() {
                    self.sums[s][g][lane] =
                        self.sums[s][g][lane].wrapping_add(regs.lo[r][pos] as i64);
                }
            }
        }
        self.rows += tile_len as u64;
        true
    }

    #[inline]
    pub(in crate::primitives::pipeline) fn flush(
        &mut self,
        plan: &DecimalStagePlan,
        accs: &mut ColumnarAccs,
    ) {
        if self.rows == 0 {
            return;
        }
        let ng = self.max_groups;
        let mut group_counts = [0u64; SMALL_GROUP_LIMIT];
        for (dst, lanes) in group_counts[..ng]
            .iter_mut()
            .zip(self.counts[..ng].iter_mut())
        {
            *dst = u64::from(lanes[0])
                + u64::from(lanes[1])
                + u64::from(lanes[2])
                + u64::from(lanes[3]);
            *lanes = [0; PARTIALS];
        }
        let mut collapsed = [[0i128; SMALL_GROUP_LIMIT]; MAX_STAGED_REGS];
        for (dst_reg, src_reg) in collapsed[..plan.num_regs]
            .iter_mut()
            .zip(self.sums[..plan.num_regs].iter_mut())
        {
            for (dst, lanes) in dst_reg[..ng].iter_mut().zip(src_reg[..ng].iter_mut()) {
                *dst = i128::from(lanes[0])
                    + i128::from(lanes[1])
                    + i128::from(lanes[2])
                    + i128::from(lanes[3]);
                *lanes = [0; PARTIALS];
            }
        }
        for (col, &target) in accs.cols.iter_mut().zip(&plan.targets) {
            match (col, target) {
                (TypedAccCol::Count(counts), StagedAggTarget::CountStar) => {
                    for (dst, &n) in counts[..ng].iter_mut().zip(&group_counts[..ng]) {
                        *dst += n;
                    }
                }
                (
                    TypedAccCol::Numeric(NumericAcc::DecimalSum { sums, flags }),
                    StagedAggTarget::Decimal(s),
                ) => {
                    let deltas = &collapsed[s as usize];
                    for (g, &n) in group_counts[..ng].iter().enumerate() {
                        if n != 0 {
                            add_sum(&mut sums[g], &mut flags[g], deltas[g]);
                        }
                    }
                }
                (
                    TypedAccCol::Numeric(NumericAcc::DecimalLimbs { totals, counts, .. }),
                    StagedAggTarget::Decimal(s),
                ) => {
                    let deltas = &collapsed[s as usize];
                    for (g, &n) in group_counts[..ng].iter().enumerate() {
                        if n != 0 {
                            totals[g].add(deltas[g]);
                            counts[g] += n;
                        }
                    }
                }
                _ => unreachable!("DecimalStagePlan verified target column kinds"),
            }
        }
        self.rows = 0;
        self.max_groups = 0;
    }
}
