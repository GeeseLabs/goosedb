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

//! Batch-level narrow-decimal staging (`GlobalDecimalStage`, `SmallGroupDecimalStage`)
//! and small-dictionary packed-key LUT resolution (`SmallDictKeyLut`) for fused tile
//! aggregation.

use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::types::canonical_f32_bits;
use goose_ir::types::canonical_f64_bits;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::operators::hash_agg::AggSpec;
use crate::operators::hash_agg::ColumnarAccs;
use crate::operators::hash_agg::numeric::NumericAcc;
use crate::operators::hash_agg::numeric::wide_decimal::SMALL_DECIMAL_GROUPS as SMALL_GROUP_LIMIT;
use crate::operators::hash_agg::numeric::wide_decimal::add_sum;
use crate::operators::hash_agg::slot::TypedAccCol;
use crate::primitives::hash::DEFAULT_HASH_SEED;
use crate::primitives::hash::hash_mix64;
use crate::primitives::key_pack::KeyPackLayout;
use crate::primitives::key_pack::PackedKeyKind;
use crate::primitives::key_pack::PackedKeyWidth;
use crate::primitives::key_pack::layout::PackedKeyField;
use crate::primitives::lane_ir::Reg;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::TileRegisterFile;
use crate::primitives::lane_ir::TileSlice;
use crate::primitives::lane_ir::tile_mask_for_len;
use crate::primitives::open_addr::EMPTY_SLOT;
use crate::primitives::open_addr::OpenAddrTable64;
use crate::primitives::open_addr::ProbeInput;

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
const SMALL_DICT_LUT_MAX: usize = 64;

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

/// Bare input column slots backing a 1- or 2-key 64-bit packed grouping.
#[derive(Clone, Copy)]
pub(in crate::primitives::pipeline) enum BareKeyCols {
    One(usize),
    Two(usize, usize),
}

enum DictIndices<'a> {
    One(&'a [u32]),
    Two(&'a [u32], &'a [u32], usize),
}

/// Lazily populated per-batch lookup table mapping small non-null dictionary group-key codes
/// directly to `OpenAddrTable64` group IDs without per-row string packing, key packing, or
/// hashing.
pub(in crate::primitives::pipeline) struct SmallDictKeyLut<'a> {
    indices: DictIndices<'a>,
    keys: [u64; SMALL_DICT_LUT_MAX],
    hashes: [u64; SMALL_DICT_LUT_MAX],
    gids_lut: [u32; SMALL_DICT_LUT_MAX],
}

fn encode_dict_field_entries(
    values: &FlatVector,
    kind: PackedKeyKind,
    field: &PackedKeyField,
    out: &mut [u64; SMALL_DICT_LUT_MAX],
) -> Option<usize> {
    let n = values.len();
    if n == 0 || n > SMALL_DICT_LUT_MAX || values.nulls().is_some() {
        return None;
    }
    if field.inline_str_max_bytes > 0 {
        let FlatVector::Utf8 { views, buffers, .. } = values else {
            return None;
        };
        let max_b = field.inline_str_max_bytes;
        let bits = field.bit_width;
        let mask = if bits >= 64 {
            u64::MAX
        } else {
            (1u64 << bits) - 1
        };
        for (dst, view) in out[..n].iter_mut().zip(views.as_slice()) {
            if view.len as usize > max_b as usize {
                return None;
            }
            let raw = KeyPackLayout::encode_inline_str(view.as_bytes(buffers), max_b)?;
            *dst = (raw & mask) << field.bit_offset;
        }
        return Some(n);
    }

    let is_direct = kind == PackedKeyKind::Direct64;
    let payload_bits = field.payload_bits();
    let mask = if payload_bits >= 64 {
        u64::MAX
    } else {
        (1u64 << payload_bits) - 1
    };
    let null_bit = if !is_direct && field.has_null_bit {
        1u64 << payload_bits
    } else {
        0
    };
    let pack = |raw: u64| -> u64 {
        if is_direct {
            raw
        } else {
            ((raw & mask) | null_bit) << field.bit_offset
        }
    };

    match values {
        FlatVector::Int8 { values, .. } => {
            for (dst, &v) in out[..n].iter_mut().zip(values.as_slice()) {
                *dst = pack((v as i64) as u64);
            }
        }
        FlatVector::Int16 { values, .. } => {
            for (dst, &v) in out[..n].iter_mut().zip(values.as_slice()) {
                *dst = pack((v as i64) as u64);
            }
        }
        FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. } => {
            for (dst, &v) in out[..n].iter_mut().zip(values.as_slice()) {
                *dst = pack((v as i64) as u64);
            }
        }
        FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. } => {
            for (dst, &v) in out[..n].iter_mut().zip(values.as_slice()) {
                *dst = pack(v as u64);
            }
        }
        FlatVector::UInt8 { values, .. } => {
            for (dst, &v) in out[..n].iter_mut().zip(values.as_slice()) {
                *dst = pack(u64::from(v));
            }
        }
        FlatVector::UInt16 { values, .. } => {
            for (dst, &v) in out[..n].iter_mut().zip(values.as_slice()) {
                *dst = pack(u64::from(v));
            }
        }
        FlatVector::UInt32 { values, .. } => {
            for (dst, &v) in out[..n].iter_mut().zip(values.as_slice()) {
                *dst = pack(u64::from(v));
            }
        }
        FlatVector::UInt64 { values, .. } => {
            for (dst, &v) in out[..n].iter_mut().zip(values.as_slice()) {
                *dst = pack(v);
            }
        }
        FlatVector::Boolean { values, .. } => {
            for (i, dst) in out[..n].iter_mut().enumerate() {
                *dst = pack(u64::from(values.is_set(i)));
            }
        }
        FlatVector::Float32 { values, .. } => {
            for (dst, &v) in out[..n].iter_mut().zip(values.as_slice()) {
                *dst = pack(u64::from(canonical_f32_bits(v)));
            }
        }
        FlatVector::Float64 { values, .. } => {
            for (dst, &v) in out[..n].iter_mut().zip(values.as_slice()) {
                *dst = pack(canonical_f64_bits(v));
            }
        }
        FlatVector::Decimal128 { values, .. } if field.data_type.is_narrow_decimal() => {
            for (dst, &v) in out[..n].iter_mut().zip(values.as_slice()) {
                let narrow = i64::try_from(v).ok()?;
                *dst = pack(narrow as u64);
            }
        }
        _ => return None,
    }
    Some(n)
}

impl<'a> SmallDictKeyLut<'a> {
    pub(in crate::primitives::pipeline) fn try_new(
        batch: &'a RowVector,
        layout: &KeyPackLayout,
        cols: BareKeyCols,
    ) -> Option<Self> {
        if layout.width() != PackedKeyWidth::U64 {
            return None;
        }
        let mut keys = [0u64; SMALL_DICT_LUT_MAX];
        let mut hashes = [0u64; SMALL_DICT_LUT_MAX];
        let indices = match cols {
            BareKeyCols::One(s0) => {
                if layout.fields.len() != 1 {
                    return None;
                }
                let Vector::Dictionary(d0) = batch.columns.get(s0)? else {
                    return None;
                };
                if d0.nulls.is_some() || d0.indices.len() != batch.num_rows {
                    return None;
                }
                let mut p0 = [0u64; SMALL_DICT_LUT_MAX];
                let n0 = encode_dict_field_entries(
                    d0.values.as_ref(),
                    layout.kind,
                    &layout.fields[0],
                    &mut p0,
                )?;
                let idx0 = d0.indices.as_slice();
                if !idx0.is_empty() && (idx0.iter().fold(0u32, |m, &c| m.max(c)) as usize) >= n0 {
                    return None;
                }
                for i in 0..n0 {
                    keys[i] = p0[i];
                    hashes[i] = hash_mix64(p0[i], DEFAULT_HASH_SEED);
                }
                DictIndices::One(idx0)
            }
            BareKeyCols::Two(s0, s1) => {
                if layout.fields.len() != 2 {
                    return None;
                }
                let (Vector::Dictionary(d0), Vector::Dictionary(d1)) =
                    (batch.columns.get(s0)?, batch.columns.get(s1)?)
                else {
                    return None;
                };
                if d0.nulls.is_some()
                    || d1.nulls.is_some()
                    || d0.indices.len() != batch.num_rows
                    || d1.indices.len() != batch.num_rows
                {
                    return None;
                }
                let n0 = d0.values.len();
                let n1 = d1.values.len();
                if n0 == 0 || n1 == 0 || n0.saturating_mul(n1) > SMALL_DICT_LUT_MAX {
                    return None;
                }
                let mut p0 = [0u64; SMALL_DICT_LUT_MAX];
                let mut p1 = [0u64; SMALL_DICT_LUT_MAX];
                encode_dict_field_entries(
                    d0.values.as_ref(),
                    layout.kind,
                    &layout.fields[0],
                    &mut p0,
                )?;
                encode_dict_field_entries(
                    d1.values.as_ref(),
                    layout.kind,
                    &layout.fields[1],
                    &mut p1,
                )?;
                let idx0 = d0.indices.as_slice();
                let idx1 = d1.indices.as_slice();
                if !idx0.is_empty()
                    && ((idx0.iter().fold(0u32, |m, &c| m.max(c)) as usize) >= n0
                        || (idx1.iter().fold(0u32, |m, &c| m.max(c)) as usize) >= n1)
                {
                    return None;
                }
                for (i, &k0) in p0[..n0].iter().enumerate() {
                    let row_off = i * n1;
                    for (j, &k1) in p1[..n1].iter().enumerate() {
                        let key = k0 | k1;
                        keys[row_off + j] = key;
                        hashes[row_off + j] = hash_mix64(key, DEFAULT_HASH_SEED);
                    }
                }
                DictIndices::Two(idx0, idx1, n1)
            }
        };
        Some(Self {
            indices,
            keys,
            hashes,
            gids_lut: [EMPTY_SLOT; SMALL_DICT_LUT_MAX],
        })
    }

    /// Invalidates cached group IDs after a mid-batch table truncation or eviction.
    #[inline]
    pub(in crate::primitives::pipeline) fn reset(&mut self) {
        self.gids_lut.fill(EMPTY_SLOT);
    }

    #[cold]
    #[inline(never)]
    fn resolve_misses<E>(
        &mut self,
        table: &mut OpenAddrTable64,
        mut miss_mask: u64,
        admit: impl FnMut(usize, usize) -> Result<(), E>,
    ) -> Result<(), E> {
        let mut idxs = [0u8; SMALL_DICT_LUT_MAX];
        let mut miss_keys = [0u64; SMALL_DICT_LUT_MAX];
        let mut miss_hashes = [0u64; SMALL_DICT_LUT_MAX];
        let mut k = 0usize;
        while miss_mask != 0 {
            let idx = miss_mask.trailing_zeros() as usize;
            idxs[k] = idx as u8;
            miss_keys[k] = self.keys[idx];
            miss_hashes[k] = self.hashes[idx];
            k += 1;
            miss_mask &= miss_mask - 1;
        }
        let mut miss_gids = [0u32; SMALL_DICT_LUT_MAX];
        table.probe_groups(
            ProbeInput {
                keys: &miss_keys[..k],
                hashes: &miss_hashes[..k],
                valid_mask: None,
            },
            &mut miss_gids[..k],
            admit,
        )?;
        for i in 0..k {
            self.gids_lut[idxs[i] as usize] = miss_gids[i];
        }
        Ok(())
    }

    /// Resolves group IDs for all active lanes of `slice` in one pass, probing `table`
    /// atomically only on first sight of each referenced dictionary combination.
    /// Returns `(count, ordered)`.
    #[inline]
    pub(in crate::primitives::pipeline) fn resolve_tile<E>(
        &mut self,
        table: &mut OpenAddrTable64,
        slice: TileSlice<'_>,
        active_mask: u64,
        out_lanes: &mut [u8; TILE_LANES],
        out_gids: &mut [u32; TILE_LANES],
        admit: impl FnMut(usize, usize) -> Result<(), E>,
    ) -> Result<(usize, bool), E> {
        let TileSlice {
            sel,
            base_idx,
            tile_len,
            ..
        } = slice;
        let full_mask = tile_mask_for_len(tile_len);
        let ordered = active_mask == full_mask;

        let n = if ordered {
            tile_len
        } else {
            let mut m = active_mask;
            let mut count = 0usize;
            while m != 0 {
                out_lanes[count] = m.trailing_zeros() as u8;
                count += 1;
                m &= m - 1;
            }
            count
        };

        let mut lut_idxs = [0u8; TILE_LANES];
        let mut miss_mask = 0u64;
        if ordered && sel.is_none() {
            match self.indices {
                DictIndices::One(idx0) => {
                    let s0 = &idx0[base_idx..base_idx + n];
                    for pos in 0..n {
                        let idx = s0[pos] as usize;
                        let gid = self.gids_lut[idx];
                        lut_idxs[pos] = idx as u8;
                        miss_mask |= u64::from(gid == EMPTY_SLOT) << idx;
                        out_gids[pos] = gid;
                    }
                }
                DictIndices::Two(idx0, idx1, n1) => {
                    let s0 = &idx0[base_idx..base_idx + n];
                    let s1 = &idx1[base_idx..base_idx + n];
                    for pos in 0..n {
                        let idx = s0[pos] as usize * n1 + s1[pos] as usize;
                        let gid = self.gids_lut[idx];
                        lut_idxs[pos] = idx as u8;
                        miss_mask |= u64::from(gid == EMPTY_SLOT) << idx;
                        out_gids[pos] = gid;
                    }
                }
            }
        } else {
            for pos in 0..n {
                let lane = if ordered {
                    pos
                } else {
                    out_lanes[pos] as usize
                };
                let row = match sel {
                    Some(indices) => indices[base_idx + lane] as usize,
                    None => base_idx + lane,
                };
                let idx = match self.indices {
                    DictIndices::One(idx0) => idx0[row] as usize,
                    DictIndices::Two(idx0, idx1, n1) => {
                        idx0[row] as usize * n1 + idx1[row] as usize
                    }
                };
                let gid = self.gids_lut[idx];
                lut_idxs[pos] = idx as u8;
                miss_mask |= u64::from(gid == EMPTY_SLOT) << idx;
                out_gids[pos] = gid;
            }
        }

        if miss_mask != 0 {
            self.resolve_misses(table, miss_mask, admit)?;
            for pos in 0..n {
                out_gids[pos] = self.gids_lut[lut_idxs[pos] as usize];
            }
        }
        Ok((n, ordered))
    }
}
