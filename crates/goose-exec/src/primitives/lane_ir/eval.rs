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

//! Exception-free 64-lane register-file CPU tile evaluator for [`LaneProgram`].

mod arith64;
mod cast_key;
mod cmp_logic;
mod decimal128;

use self::arith64::eval_add64;
use self::arith64::eval_div64;
use self::arith64::eval_integer_ratio;
use self::arith64::eval_mul64;
use self::arith64::eval_neg64;
use self::arith64::eval_rem64;
use self::arith64::eval_sub64;
use self::cast_key::eval_cast64;
use self::cast_key::eval_hash_mix64;
use self::cast_key::eval_narrow128_to_64;
use self::cast_key::eval_pack_key64;
use self::cast_key::eval_pack_key128;
use self::cast_key::eval_widen64_to_128;
use self::cmp_logic::eval_bit_and;
use self::cmp_logic::eval_bit_or;
use self::cmp_logic::eval_bit_xor;
use self::cmp_logic::eval_bool_and;
use self::cmp_logic::eval_bool_not;
use self::cmp_logic::eval_bool_or;
use self::cmp_logic::eval_cmp64;
use self::cmp_logic::eval_cmp128;
use self::cmp_logic::eval_is_null;
use self::cmp_logic::eval_select;
use self::decimal128::eval_add128;
use self::decimal128::eval_mul128;
use self::decimal128::eval_neg128;
use self::decimal128::eval_scale128;
use self::decimal128::eval_scaled_add_sub;
use self::decimal128::eval_sub128;
use crate::primitives::lane_ir::KernelErrorKind;
use crate::primitives::lane_ir::LaneInst;
use crate::primitives::lane_ir::LaneProgram;
use crate::primitives::lane_ir::LaneType;
use crate::primitives::lane_ir::MAX_MASK_STACK;
use crate::primitives::lane_ir::MaskPushMode;
use crate::primitives::lane_ir::Reg;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::TileOutcome;
use crate::primitives::lane_ir::TileRegisterFile;
use crate::primitives::lane_ir::TileSlice;
use crate::primitives::lane_ir::WIDE_DEC64_BOUND;
use crate::primitives::lane_ir::host_call::TileHostEnv;
use crate::primitives::lane_ir::host_call::eval_call_vector_fn;
use crate::primitives::lane_ir::host_call::eval_const_null_vec;
use crate::primitives::lane_ir::host_call::eval_const_vec;
use crate::primitives::lane_ir::host_call::eval_load_vec_col;
use crate::primitives::lane_ir::host_call::eval_select_vec;
use crate::primitives::lane_ir::load::load_col_tile;
use crate::primitives::lane_ir::load::load_str_pack64_tile;
#[cfg(feature = "test-utils")]
use crate::primitives::lane_ir::load::store_col_tile;
use crate::primitives::lane_ir::tile_mask_for_len;
use crate::primitives::span::ColumnSpan;
use crate::primitives::span::HostBatchView;
use crate::primitives::span::MutColumnSpan;

pub(crate) struct TileStepCtx<'a> {
    pub(crate) regs: &'a mut TileRegisterFile,
    pub(crate) tile_len: usize,
    pub(crate) active_mask: u64,
    pub(crate) errors: TileErrors,
}

#[derive(Default)]
pub(crate) struct TileErrors {
    pub(crate) mask: u64,
    kind: KernelErrorKind,
    fault_witness: Option<(Reg, u8)>,
}

impl TileErrors {
    #[inline(always)]
    fn record(
        &mut self,
        lane: usize,
        valid: u64,
        kind: KernelErrorKind,
        witness_dst: Option<usize>,
    ) {
        let witness = witness_dst.map(|dst| (Reg(dst as u16), lane as u8));
        self.record_mask(valid & (1_u64 << lane), kind, witness);
    }

    #[inline(always)]
    pub(crate) fn record_mask(
        &mut self,
        bits: u64,
        kind: KernelErrorKind,
        witness: Option<(Reg, u8)>,
    ) {
        // The final union cannot identify the lane that set the first kind.
        if bits != 0 && self.mask == 0 {
            self.kind = kind;
            self.fault_witness = witness;
        }
        self.mask |= bits;
    }
}

/// Returns disjoint references `(lhs, rhs, dst)` into a register-file lane array without
/// copying 512-byte `[T; 64]` tiles onto the stack.
///
/// Enforces SSA disjointness (`d != l && d != r`) and bounds checks at runtime so even
/// hand-constructed non-SSA programs cannot trigger mutable aliasing UB in release builds.
#[inline(always)]
pub(crate) fn reg_bin_refs<T>(
    slice: &mut [[T; TILE_LANES]],
    d: usize,
    l: usize,
    r: usize,
) -> (&[T; TILE_LANES], &[T; TILE_LANES], &mut [T; TILE_LANES]) {
    assert!(
        d != l && d != r && d < slice.len() && l < slice.len() && r < slice.len(),
        "LaneProgram SSA invariant violated: dst={d} lhs={l} rhs={r} len={}",
        slice.len()
    );
    let p = slice.as_mut_ptr();
    // SAFETY: The runtime assert above guarantees `d` is distinct from `l` and `r` and all
    // three indices are strictly within `slice`.
    unsafe { (&*p.add(l), &*p.add(r), &mut *p.add(d)) }
}

/// Returns disjoint references `(src, dst)` into a register-file lane array without copying.
///
/// Enforces SSA disjointness (`d != s`) and bounds checks at runtime.
#[inline(always)]
pub(crate) fn reg_un_refs<T>(
    slice: &mut [[T; TILE_LANES]],
    d: usize,
    s: usize,
) -> (&[T; TILE_LANES], &mut [T; TILE_LANES]) {
    assert!(
        d != s && d < slice.len() && s < slice.len(),
        "LaneProgram SSA invariant violated: dst={d} src={s} len={}",
        slice.len()
    );
    let p = slice.as_mut_ptr();
    // SAFETY: The runtime assert above guarantees `d != s` and both indices are within `slice`.
    unsafe { (&*p.add(s), &mut *p.add(d)) }
}

/// Evaluates `program` over one 64-lane tile (`base_idx..base_idx+tile_len` in `sel` or dense
/// rows).
///
/// # Safety
/// - All `ColumnSpan` pointers referenced by `program` and `MutColumnSpan` pointers in `outs` must
///   be valid for the row indices in `base_idx..base_idx+tile_len`.
/// - Every instruction in `program` must satisfy SSA register disjointness (`dst != lhs`, `dst !=
///   rhs`, `dst != src`), as enforced by `LaneLowerer`.
#[inline]
pub unsafe fn eval_tile(
    program: &LaneProgram,
    cols: &[ColumnSpan],
    outs: &mut [MutColumnSpan],
    sel: Option<&[u32]>,
    base_idx: usize,
    tile_len: usize,
    regs: &mut TileRegisterFile,
) -> TileOutcome {
    let tile_len = tile_len.min(TILE_LANES);
    // SAFETY: Caller satisfies `eval_tile_masked` preconditions.
    unsafe {
        eval_tile_masked(
            program,
            cols,
            outs,
            TileSlice {
                sel,
                base_idx,
                tile_len,
                active_mask: tile_mask_for_len(tile_len),
            },
            regs,
        )
    }
}

/// Evaluates `program` over one 64-lane tile with an explicit initial `init_active_mask`
/// (allowing dense contiguous loads/stores while isolating dead lanes from error masks).
///
/// # Safety
/// All `ColumnSpan` pointers referenced by `program` and `MutColumnSpan` pointers in `outs`
/// must be valid for the row indices in `base_idx..base_idx+tile_len`.
#[inline]
pub(crate) unsafe fn eval_tile_masked(
    program: &LaneProgram,
    cols: &[ColumnSpan],
    outs: &mut [MutColumnSpan],
    slice: TileSlice<'_>,
    regs: &mut TileRegisterFile,
) -> TileOutcome {
    // SAFETY: Caller satisfies `eval_tile_masked_with_host` preconditions.
    unsafe { eval_tile_masked_with_host(program, cols, outs, slice, regs, None) }
}

/// Scratch is sized once per morsel. At a compressible mask the dense
/// path continues in the same interpreter invocation. Only sparse tiles
/// need to yield row handles to the connector.
pub(in crate::primitives) struct TileState<'a> {
    pub tables: &'a [std::sync::Arc<crate::operators::hash_join::HashJoinTable>],
    pub counts: Vec<u64>,
    pub extra_masks: Vec<u64>,
    pub cut: usize,
    pub min_fill: usize,
    pub suspended: bool,
}

impl TileState<'_> {
    pub(in crate::primitives) fn new(extra_masks: usize, counts: Vec<u64>) -> Self {
        Self {
            counts,
            tables: &[],
            extra_masks: Vec::with_capacity(extra_masks),
            cut: 0,
            min_fill: 0,
            suspended: false,
        }
    }
}

struct TileEvalInput<'a, 't> {
    state: Option<&'a mut TileState<'t>>,
    program: &'a LaneProgram,
    cols: &'a [ColumnSpan],
    col_bounds: Option<&'a [u64]>,
    start: usize,
    inst_limit: usize,
}

/// Evaluates `program` over one 64-lane tile with an explicit initial `active_mask` and optional
/// [`TileHostEnv`] for host vector instructions (`LoadVecCol`, `ConstVec`, `CallVectorFn`).
///
/// # Safety
/// All `ColumnSpan` pointers referenced by `program` and `MutColumnSpan` pointers in `outs`
/// must be valid for the row indices in `slice.base_idx..slice.base_idx+slice.tile_len`.
#[inline]
pub(crate) unsafe fn eval_tile_masked_with_host(
    program: &LaneProgram,
    cols: &[ColumnSpan],
    outs: &mut [MutColumnSpan],
    slice: TileSlice<'_>,
    regs: &mut TileRegisterFile,
    host: Option<&mut TileHostEnv<'_>>,
) -> TileOutcome {
    // SAFETY: Caller guarantees `cols` and `outs` cover `slice`.
    unsafe {
        eval_tile_inner::<false>(
            TileEvalInput {
                state: None,
                program,
                cols,
                col_bounds: None,
                start: 0,
                inst_limit: program.insts.len(),
            },
            outs,
            slice,
            regs,
            host,
            |_| {},
        )
    }
}

/// Run one straight-line expression range between pipeline instructions.
/// The compiler splits only at a balanced mask stack.
///
/// # Safety
/// The borrowed spans must cover every row selected by the slice.
pub(in crate::primitives) unsafe fn eval_range(
    program: &LaneProgram,
    view: &HostBatchView,
    state: &mut TileState<'_>,
    (range, trace): (std::ops::Range<usize>, impl FnMut(usize)),
    slice: TileSlice<'_>,
    regs: &mut TileRegisterFile,
    host: Option<&mut TileHostEnv<'_>>,
) -> TileOutcome {
    // SAFETY: No StoreCol is emitted by a pipeline. The caller owns the spans.
    unsafe {
        eval_tile_inner::<true>(
            TileEvalInput {
                state: Some(state),
                program,
                cols: view.cols_slice(),
                col_bounds: view.dec64_bounds_opt(),
                start: range.start,
                inst_limit: range.end,
            },
            &mut [],
            slice,
            regs,
            host,
            trace,
        )
    }
}

#[inline(always)]
unsafe fn eval_tile_inner<const PIPELINE: bool>(
    input: TileEvalInput<'_, '_>,
    outs: &mut [MutColumnSpan],
    slice: TileSlice<'_>,
    regs: &mut TileRegisterFile,
    mut host: Option<&mut TileHostEnv<'_>>,
    mut trace: impl FnMut(usize),
) -> TileOutcome {
    let TileEvalInput {
        state,
        program,
        cols,
        col_bounds,
        start,
        inst_limit,
    } = input;
    debug_assert!(slice.tile_len <= TILE_LANES);
    let sel = slice.sel;
    let base_idx = slice.base_idx;
    let tile_len = slice.tile_len.min(TILE_LANES);
    let active_mask = slice.active_mask & tile_mask_for_len(tile_len);
    #[cfg(not(feature = "test-utils"))]
    let _ = outs;
    let mut mask_stack = [0u64; MAX_MASK_STACK];
    let mut extra_masks = Vec::new();
    let tables = state.as_deref().map_or(&[][..], |s| s.tables);
    let (overflow_stack, mut flow) = if let Some(state) = state {
        (
            &mut state.extra_masks,
            Some((
                &mut state.counts,
                state.cut,
                state.min_fill,
                &mut state.suspended,
            )),
        )
    } else {
        (&mut extra_masks, None)
    };
    overflow_stack.clear();
    let mut mask_sp = 0usize;

    if tile_len == 0 || active_mask == 0 {
        return TileOutcome {
            active_mask: 0,
            error_mask: 0,
            error_kind: KernelErrorKind::None,
            fault_witness: None,
            fault_pc: None,
        };
    }

    let mut ctx = TileStepCtx {
        regs,
        tile_len,
        active_mask,
        errors: TileErrors::default(),
    };

    let mut fault_pc = None;
    let insts = &program.insts[start..inst_limit.min(program.insts.len())];
    for (offset, inst) in insts.iter().enumerate() {
        let pc = start + offset;
        trace(pc);
        match *inst {
            LaneInst::GatherTuple {
                dst,
                table_id,
                slot,
                field,
                ty,
                pack,
            } => {
                let table = &tables[usize::from(table_id)];
                super::gather::TupleRead {
                    dst,
                    slot,
                    field: usize::from(field),
                    ty,
                    pack,
                }
                .eval(program, &mut ctx, host.as_deref_mut(), table);
            }
            LaneInst::LoadCol { dst, col_idx, ty } => {
                let d = dst.0 as usize;
                let ci = col_idx as usize;
                let span = &cols[ci];
                let batch_bound = col_bounds
                    .and_then(|b| b.get(ci).copied())
                    .unwrap_or(WIDE_DEC64_BOUND);
                // SAFETY: Caller guarantees `span` pointers are valid for the tile rows.
                unsafe {
                    load_col_tile(
                        span,
                        ty,
                        TileSlice {
                            sel,
                            base_idx,
                            tile_len: ctx.tile_len,
                            active_mask: ctx.active_mask,
                        },
                        batch_bound,
                        ctx.regs,
                        d,
                    );
                }
            }
            LaneInst::LoadStrPack64 {
                dst,
                col_idx,
                max_bytes,
            } => {
                let d = dst.0 as usize;
                let span = &cols[col_idx as usize];
                // SAFETY: Caller guarantees `span` pointers are valid for the tile rows.
                unsafe {
                    load_str_pack64_tile(
                        span,
                        max_bytes,
                        TileSlice {
                            sel,
                            base_idx,
                            tile_len: ctx.tile_len,
                            active_mask: ctx.active_mask,
                        },
                        &mut ctx.regs.lo[d],
                        &mut ctx.regs.valid[d],
                        &mut ctx.errors,
                    );
                }
            }
            LaneInst::Const64 { dst, bits, ty } => {
                let d = dst.0 as usize;
                if ty == LaneType::Bool {
                    ctx.regs.lo[d][0] = if bits != 0 {
                        tile_mask_for_len(ctx.tile_len)
                    } else {
                        0
                    };
                } else {
                    ctx.regs.lo[d].fill(bits);
                }
                ctx.regs.valid[d] = tile_mask_for_len(ctx.tile_len);
            }
            LaneInst::Const128 { dst, value } => {
                let d = dst.0 as usize;
                let lo_i = value.lo as i64;
                ctx.regs.lo[d][..ctx.tile_len].fill(value.lo);
                if value.hi == (lo_i >> 63) && lo_i != i64::MIN {
                    ctx.regs.dec64_bound[d] = lo_i.unsigned_abs();
                } else {
                    ctx.regs.hi[d][..ctx.tile_len].fill(value.hi);
                    ctx.regs.dec64_bound[d] = WIDE_DEC64_BOUND;
                }
                ctx.regs.valid[d] = tile_mask_for_len(ctx.tile_len);
            }
            LaneInst::ConstNull { dst, ty } => {
                if ty == LaneType::Vector {
                    let env = host
                        .as_deref_mut()
                        .expect("LaneProgram with vector registers requires TileHostEnv");
                    eval_const_null_vec(program, &mut ctx, env, dst);
                } else {
                    let d = dst.0 as usize;
                    if ty == LaneType::Wide128 {
                        ctx.regs.lo[d][..ctx.tile_len].fill(0);
                        ctx.regs.dec64_bound[d] = 0;
                    } else {
                        ctx.regs.lo[d][0] = 0;
                    }
                    ctx.regs.valid[d] = 0;
                }
            }
            LaneInst::Add64 {
                dst,
                lhs,
                rhs,
                ty,
                checked,
            } => eval_add64(&mut ctx, dst, lhs, rhs, ty, checked),
            LaneInst::Sub64 {
                dst,
                lhs,
                rhs,
                ty,
                checked,
            } => eval_sub64(&mut ctx, dst, lhs, rhs, ty, checked),
            LaneInst::Mul64 {
                dst,
                lhs,
                rhs,
                ty,
                checked,
            } => eval_mul64(&mut ctx, dst, lhs, rhs, ty, checked),
            LaneInst::Div64 {
                dst,
                lhs,
                rhs,
                ty,
                check_div_zero,
            } => eval_div64(&mut ctx, dst, lhs, rhs, ty, check_div_zero),
            LaneInst::IntegerRatio { dst, lhs, rhs } => {
                eval_integer_ratio(&mut ctx, &program.reg_types, dst, lhs, rhs)
            }
            LaneInst::Rem64 { dst, lhs, rhs, ty } => eval_rem64(&mut ctx, dst, lhs, rhs, ty),
            LaneInst::Neg64 {
                dst,
                src,
                ty,
                checked,
            } => eval_neg64(&mut ctx, dst, src, ty, checked),
            LaneInst::Add128 {
                dst,
                lhs,
                rhs,
                max_precision,
            } => eval_add128(&mut ctx, dst, lhs, rhs, max_precision),
            LaneInst::Sub128 {
                dst,
                lhs,
                rhs,
                max_precision,
            } => eval_sub128(&mut ctx, dst, lhs, rhs, max_precision),
            LaneInst::ScaledAddSub128 {
                dst,
                lhs,
                rhs,
                subtract,
                max_precision,
                target_scale,
            } => eval_scaled_add_sub(
                &mut ctx,
                dst,
                lhs,
                rhs,
                subtract,
                max_precision,
                target_scale,
            ),
            LaneInst::Mul128 {
                dst,
                lhs,
                rhs,
                scale_shift,
                max_precision,
            } => eval_mul128(&mut ctx, dst, lhs, rhs, scale_shift, max_precision),
            LaneInst::Scale128 {
                dst,
                src,
                from_scale,
                to_scale,
                max_precision,
                ..
            } => eval_scale128(&mut ctx, dst, src, (from_scale, to_scale), max_precision),
            LaneInst::Neg128 { dst, src } => eval_neg128(&mut ctx, dst, src),
            LaneInst::DatePart { dst, src, part } => {
                let (d, s) = (usize::from(dst.0), usize::from(src.0));
                let mut mask = ctx.active_mask & ctx.regs.valid[s];
                ctx.regs.valid[d] = mask;
                while mask != 0 {
                    let lane = mask.trailing_zeros() as usize;
                    mask &= mask - 1;
                    let (year, month, day) = goose_ir::civil_from_days(ctx.regs.lo[s][lane] as i32);
                    ctx.regs.lo[d][lane] = match part {
                        super::CalendarPart::Year => year as u64,
                        super::CalendarPart::Month => u64::from(month),
                        super::CalendarPart::Day => u64::from(day),
                    };
                }
            }
            LaneInst::Cmp64 {
                dst,
                op,
                lhs,
                rhs,
                ty,
            } => eval_cmp64(&mut ctx, dst, op, lhs, rhs, ty),
            LaneInst::Cmp128 { dst, op, lhs, rhs } => eval_cmp128(&mut ctx, dst, op, lhs, rhs),
            LaneInst::BitAnd { dst, lhs, rhs } => eval_bit_and(&mut ctx, dst, lhs, rhs),
            LaneInst::BitOr { dst, lhs, rhs } => eval_bit_or(&mut ctx, dst, lhs, rhs),
            LaneInst::BitXor { dst, lhs, rhs } => eval_bit_xor(&mut ctx, dst, lhs, rhs),
            LaneInst::BoolAnd { dst, lhs, rhs } => eval_bool_and(&mut ctx, dst, lhs, rhs),
            LaneInst::BoolOr { dst, lhs, rhs } => eval_bool_or(&mut ctx, dst, lhs, rhs),
            LaneInst::BoolNot { dst, src } => eval_bool_not(&mut ctx, dst, src),
            LaneInst::Select {
                dst,
                cond,
                then_val,
                else_val,
                ty,
            } => {
                if ty == LaneType::Vector {
                    let env = host
                        .as_deref_mut()
                        .expect("LaneProgram with vector Select requires TileHostEnv");
                    if eval_select_vec(program, &mut ctx, env, dst, cond, then_val, else_val) {
                        break;
                    }
                } else {
                    eval_select(&mut ctx, dst, cond, then_val, else_val, ty);
                }
            }
            LaneInst::IsNull { dst, src, negated } => eval_is_null(&mut ctx, dst, src, negated),
            LaneInst::Cast64 {
                dst,
                src,
                from,
                to,
                try_cast,
            } => eval_cast64(&mut ctx, dst, src, from, to, try_cast),
            LaneInst::Widen64To128 {
                dst,
                src,
                signed,
                scale_pow10,
            } => eval_widen64_to_128(&mut ctx, dst, src, signed, scale_pow10),
            LaneInst::Narrow128To64 {
                dst,
                src,
                to,
                decimal_scale,
                try_cast,
                ..
            } => eval_narrow128_to_64(&mut ctx, dst, src, to, decimal_scale, try_cast),
            LaneInst::PackKey64 { .. } => eval_pack_key64(&mut ctx, &program.reg_types, inst),
            LaneInst::PackKey128 {
                dst,
                lo_reg,
                hi_reg,
            } => eval_pack_key128(&mut ctx, dst, lo_reg, hi_reg),
            LaneInst::HashMix64 {
                dst,
                src,
                src_is_128,
                seed,
            } => eval_hash_mix64(&mut ctx, dst, src, src_is_128, seed),
            #[cfg(feature = "test-utils")]
            LaneInst::StoreCol { out_idx, src, ty } => {
                let s = src.0 as usize;
                let out = &mut outs[out_idx as usize];
                let vmask = ctx.regs.valid[s] & ctx.active_mask;
                // SAFETY: Caller guarantees `out` buffers cover `base_idx..base_idx+tile_len`.
                unsafe {
                    store_col_tile(out, ty, base_idx, ctx.tile_len, ctx.regs, s, vmask);
                }
            }
            LaneInst::EmitMask {
                src,
                compare,
                metric_slot,
            } => {
                ctx.active_mask &= if let Some((op, bits, ty)) = compare {
                    let i = src.0 as usize;
                    ctx.regs.valid[i] & cmp_logic::compare_literal(&ctx.regs.lo[i], op, bits, ty)
                } else {
                    ctx.regs.true_mask(src)
                };
                if ctx.active_mask == 0 && mask_sp == 0 {
                    break;
                }
                if PIPELINE
                    && let Some(step) = metric_slot
                    && let Some((counts, cut, min_fill, suspended)) = &mut flow
                {
                    let n = ctx.active_mask.count_ones();
                    counts[usize::from(step)] += u64::from(n);
                    if pc + 1 == *cut && (n as usize) < *min_fill {
                        **suspended = true;
                        break;
                    }
                }
            }
            LaneInst::PushMask { src, mode } => {
                if mask_sp < MAX_MASK_STACK {
                    mask_stack[mask_sp] = ctx.active_mask;
                } else {
                    overflow_stack.push(ctx.active_mask);
                }
                mask_sp += 1;
                let s = src.0 as usize;
                let sv = ctx.regs.valid[s];
                let sb = ctx.regs.lo[s][0];
                ctx.active_mask &= match mode {
                    MaskPushMode::TrueOnly => sv & sb,
                    MaskPushMode::NotTrue => !(sv & sb),
                    MaskPushMode::NotFalse => !(sv & !sb),
                    MaskPushMode::IsNull => !sv,
                };
            }
            LaneInst::SaveMask => {
                if mask_sp < MAX_MASK_STACK {
                    mask_stack[mask_sp] = ctx.active_mask;
                } else {
                    overflow_stack.push(ctx.active_mask);
                }
                mask_sp += 1;
            }
            LaneInst::NarrowMask { src, mode } => {
                let s = src.0 as usize;
                let sv = ctx.regs.valid[s];
                let sb = ctx.regs.lo[s][0];
                ctx.active_mask &= match mode {
                    MaskPushMode::TrueOnly => sv & sb,
                    MaskPushMode::NotTrue => !(sv & sb),
                    MaskPushMode::NotFalse => !(sv & !sb),
                    MaskPushMode::IsNull => !sv,
                };
            }
            LaneInst::PopMask => {
                assert!(mask_sp > 0, "LaneProgram mask stack underflow");
                mask_sp -= 1;
                ctx.active_mask = if mask_sp < MAX_MASK_STACK {
                    mask_stack[mask_sp]
                } else {
                    overflow_stack
                        .pop()
                        .expect("LaneProgram overflow mask stack underflow")
                };
            }
            LaneInst::LoadVecCol { dst, col_idx } => {
                let env = host
                    .as_deref_mut()
                    .expect("LaneProgram with LoadVecCol requires TileHostEnv");
                let cur_slice = TileSlice {
                    sel,
                    base_idx,
                    tile_len: ctx.tile_len,
                    active_mask: ctx.active_mask,
                };
                eval_load_vec_col(program, &mut ctx, env, dst, col_idx, cur_slice);
            }
            LaneInst::ConstVec { dst, const_idx } => {
                let env = host
                    .as_deref_mut()
                    .expect("LaneProgram with ConstVec requires TileHostEnv");
                eval_const_vec(program, &mut ctx, env, dst, const_idx);
            }
            LaneInst::CallVectorFn { dst, call_idx } => {
                let env = host
                    .as_deref_mut()
                    .expect("LaneProgram with CallVectorFn requires TileHostEnv");
                let cur_slice = TileSlice {
                    sel,
                    base_idx,
                    tile_len: ctx.tile_len,
                    active_mask: ctx.active_mask,
                };
                if eval_call_vector_fn(program, &mut ctx, env, cols, cur_slice, dst, call_idx) {
                    break;
                }
                let pc_u32 = pc as u32;
                let spec = &program.host_calls[usize::from(call_idx)];
                for arg in &spec.args {
                    if arg.lane_ty == LaneType::Vector {
                        let slot = program.vec_slot(arg.reg);
                        if program.vec_slot_last_use[slot] == pc_u32 {
                            env.vecs.retire_slot(slot);
                        }
                    }
                }
                if let crate::primitives::lane_ir::host_call::HostCallOp::TrySubprogram {
                    captured,
                    ..
                } = &spec.op
                {
                    for &(reg, ty, _) in captured {
                        if ty == LaneType::Vector {
                            let slot = program.vec_slot(reg);
                            if program.vec_slot_last_use[slot] == pc_u32 {
                                env.vecs.retire_slot(slot);
                            }
                        }
                    }
                }
            }
        }
        // Once a physical slot is reused the next instruction can no longer
        // provide a witness for this fault. Stop before a later instruction
        // reports another kind on an earlier lane.
        // A constant or dictionary projection can run an allocated
        // program outside the pipeline interpreter too.
        if ctx.errors.mask != 0
            && (PIPELINE || matches!(program.fault_boundary, super::FaultBoundary::Instruction(_)))
        {
            fault_pc = u32::try_from(pc).ok();
            // A deferred aggregate can re-evaluate the uncommitted input.
            // Its row set is the outer mask, not the current CASE arm.
            if PIPELINE && mask_sp != 0 {
                ctx.active_mask = mask_stack[0];
            }
            break;
        }
    }

    TileOutcome {
        active_mask: ctx.active_mask,
        error_mask: ctx.errors.mask,
        error_kind: ctx.errors.kind,
        fault_witness: ctx.errors.fault_witness,
        fault_pc,
    }
}

/// Runs a `LaneProgram` across an entire batch, writing `StoreCol` outputs and
/// returning the total count of surviving rows (via `EmitMask`), recording any
/// lane errors into `err_bits`.
///
/// # Safety
/// All column pointers in `cols`, `outs`, `sel`, and `err_bits` must be valid for `n` rows.
#[cfg(feature = "test-utils")]
pub unsafe fn run_program_batch(
    program: &LaneProgram,
    cols: &[ColumnSpan],
    outs: &mut [MutColumnSpan],
    sel: Option<&[u32]>,
    n: u32,
    err_bits: *mut u64,
    regs: &mut TileRegisterFile,
) -> (u32, KernelErrorKind) {
    regs.ensure_layout(program.num_regs(), program.num_regs());
    let total = n as usize;
    let mut surviving = 0u32;
    let mut first_err = KernelErrorKind::None;
    let mut base = 0usize;
    let mut word_idx = 0usize;
    while base < total {
        let tile_len = (total - base).min(TILE_LANES);
        // SAFETY: Caller guarantees `cols`, `outs`, `sel` cover `base..base+tile_len`.
        let out = unsafe { eval_tile(program, cols, outs, sel, base, tile_len, regs) };
        surviving += out.active_mask.count_ones();
        if out.error_mask != 0 {
            if !err_bits.is_null() {
                // SAFETY: Caller guarantees `err_bits` has `ceil(n / 64)` words.
                unsafe {
                    *err_bits.add(word_idx) |= out.error_mask;
                }
            }
            if first_err == KernelErrorKind::None {
                first_err = out.error_kind;
            }
        }
        base += tile_len;
        word_idx += 1;
    }
    (surviving, first_err)
}
