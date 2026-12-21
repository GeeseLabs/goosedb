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

//! Typed lane-level SSA micro-instruction IR (`LaneProgram`), C-ABI kernel contract,
//! and exception-free 64-lane register-file CPU executor.
//!
//! Inside the tile execution loop there is zero `exn::Result`, zero `ScalarValue`,
//! zero heap allocation, and zero intermediate `Vector` materialization: nullability
//! is carried as a 64-bit validity bitmask per SSA register and runtime arithmetic/cast
//! errors are recorded into a 64-byte-aligned `err_bits` bitmap for host inspection.

use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Arc;

use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::UnaryOp;
use goose_ir::types::canonical_f32_bits;
use goose_ir::types::canonical_f64_bits;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::StringView;
use goose_vector::Vector;
use goose_vector::eval_memory::EvalScratchGuard;

use crate::error::ExecError;
use crate::expr_compile::CompiledProgram;
use crate::expr_compile::ExprCompiler;
use crate::primitives::hash::DEFAULT_HASH_SEED;
use crate::primitives::hash::hash_mix64;
use crate::primitives::hash::hash_mix128;
use crate::primitives::key_pack::KeyPackLayout;
use crate::primitives::key_pack::PackedKeyWidth;
use crate::primitives::span::ColumnKind;
use crate::primitives::span::ColumnSpan;
use crate::primitives::span::HostBatchView;
use crate::primitives::span::MutColumnSpan;
use crate::primitives::span::Wide128;

/// Number of lanes processed per word-aligned CPU tile (1 bit per lane in `u64`).
pub const TILE_LANES: usize = 64;

/// Unified C-ABI function signature for compiled or specialized fused kernels.
///
/// Returns the number of surviving rows written (`<= n`), setting bits in `err_bits`
/// for any active lane that encountered a runtime arithmetic, cast, or overflow error.
pub type FusedKernelFn = unsafe extern "C" fn(
    cols: *const ColumnSpan,
    outs: *mut MutColumnSpan,
    sel: *const u32,
    n: u32,
    err_bits: *mut u64,
) -> u32;

/// Compact error classification recorded alongside `err_bits` by the tile executor.
#[repr(u8)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum KernelErrorKind {
    #[default]
    None = 0,
    DivisionByZero = 1,
    Overflow = 2,
    InvalidCast = 3,
    InlineStringTooLong = 4,
    DecimalOverflow = 5,
}

impl KernelErrorKind {
    pub fn into_exec_error(self) -> ExecError {
        match self {
            Self::None => ExecError::internal("No kernel error recorded"),
            Self::DivisionByZero => ExecError::division_by_zero("Division by zero"),
            Self::Overflow => ExecError::overflow("Integer arithmetic overflow"),
            Self::DecimalOverflow => ExecError::overflow("Decimal arithmetic overflow"),
            Self::InvalidCast => ExecError::type_mismatch("Invalid numeric cast"),
            Self::InlineStringTooLong => {
                ExecError::internal("String key exceeded inline packing width")
            }
        }
    }
}

/// SSA virtual register identifier inside a [`LaneProgram`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Reg(pub u16);

/// Physical lane register type.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LaneType {
    Bool = 0,
    I64 = 1,
    U64 = 2,
    F64 = 3,
    Wide128 = 4,
}

/// Scalar comparison operator for `Cmp64` and `Cmp128`.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CmpOp {
    Eq = 0,
    NotEq = 1,
    Lt = 2,
    LtEq = 3,
    Gt = 4,
    GtEq = 5,
}

impl CmpOp {
    pub fn from_binary_op(op: BinaryOp) -> Option<Self> {
        match op {
            BinaryOp::Eq => Some(Self::Eq),
            BinaryOp::NotEq => Some(Self::NotEq),
            BinaryOp::Lt => Some(Self::Lt),
            BinaryOp::LtEq => Some(Self::LtEq),
            BinaryOp::Gt => Some(Self::Gt),
            BinaryOp::GtEq => Some(Self::GtEq),
            _ => None,
        }
    }
}

/// Active-mask narrowing mode for [`LaneInst::PushMask`].
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MaskPushMode {
    /// Keep lanes where `src` is valid and `true` (`CASE WHEN cond THEN ...`).
    TrueOnly = 0,
    /// Keep lanes where `src` is NOT definitively `true` (i.e. `false` or `NULL`;
    /// used for `OR` RHS short-circuit and `CASE` remaining `WHEN`/`ELSE` branches).
    NotTrue = 1,
    /// Keep lanes where `src` is NOT definitively `false` (i.e. `true` or `NULL`;
    /// used for `AND` RHS short-circuit).
    NotFalse = 2,
}

/// Maximum nesting depth of [`LaneInst::PushMask`] / [`LaneInst::PopMask`] scopes.
pub const MAX_MASK_STACK: usize = 16;

/// Typed ~34-op lane-level SSA micro-instruction set.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LaneInst {
    /// Load fixed-width column `col_idx` into register `dst` (widening sub-64b scalars).
    LoadCol {
        dst: Reg,
        col_idx: u16,
        ty: LaneType,
    },
    /// Load an inline UTF-8 `StringView` column and pack up to `max_bytes` (3 or 7)
    /// into a `U64` key part with embedded length and non-null tag. Sets
    /// `KernelErrorKind::InlineStringTooLong` on active lanes exceeding `max_bytes`.
    LoadStrPack64 {
        dst: Reg,
        col_idx: u16,
        max_bytes: u8,
    },
    /// Broadcast 64-bit constant bits (`Bool`, `I64`, `U64`, `F64`).
    Const64 { dst: Reg, bits: u64, ty: LaneType },
    /// Broadcast 128-bit constant (`Wide128`).
    Const128 { dst: Reg, value: Wide128 },
    /// Broadcast typed SQL NULL (valid mask = 0).
    ConstNull { dst: Reg, ty: LaneType },
    /// 64-bit addition (`I64`, `U64`, `F64`).
    Add64 {
        dst: Reg,
        lhs: Reg,
        rhs: Reg,
        ty: LaneType,
        checked: bool,
    },
    /// 64-bit subtraction (`I64`, `U64`, `F64`).
    Sub64 {
        dst: Reg,
        lhs: Reg,
        rhs: Reg,
        ty: LaneType,
        checked: bool,
    },
    /// 64-bit multiplication (`I64`, `U64`, `F64`).
    Mul64 {
        dst: Reg,
        lhs: Reg,
        rhs: Reg,
        ty: LaneType,
        checked: bool,
    },
    /// 64-bit division (`I64` truncating, `U64`, `F64`). Records div-by-zero / overflow in
    /// `err_bits` when `check_div_zero` is `true` (integers check; IEEE-754 floats return
    /// `±Inf`/`NaN` without error).
    Div64 {
        dst: Reg,
        lhs: Reg,
        rhs: Reg,
        ty: LaneType,
        check_div_zero: bool,
    },
    /// 64-bit remainder (`I64`, `U64`). Records div-by-zero in `err_bits`.
    Rem64 {
        dst: Reg,
        lhs: Reg,
        rhs: Reg,
        ty: LaneType,
    },
    /// 64-bit unary negation (`I64`, `F64`).
    Neg64 {
        dst: Reg,
        src: Reg,
        ty: LaneType,
        checked: bool,
    },
    /// 128-bit signed addition with optional decimal precision limit (`max_precision` in `1..=38`,
    /// 0 = unchecked).
    Add128 {
        dst: Reg,
        lhs: Reg,
        rhs: Reg,
        max_precision: u8,
    },
    /// 128-bit signed subtraction with optional decimal precision limit.
    Sub128 {
        dst: Reg,
        lhs: Reg,
        rhs: Reg,
        max_precision: u8,
    },
    /// 128-bit signed multiplication with optional power-of-10 `scale_shift` (`to - (sx + sy)`)
    /// and decimal precision check.
    Mul128 {
        dst: Reg,
        lhs: Reg,
        rhs: Reg,
        scale_shift: i8,
        max_precision: u8,
    },
    /// Rescale 128-bit signed decimal coefficient by `to_scale - from_scale` with
    /// half-away-from-zero rounding.
    Scale128 {
        dst: Reg,
        src: Reg,
        from_scale: i8,
        to_scale: i8,
        max_precision: u8,
    },
    /// 128-bit signed negation.
    Neg128 { dst: Reg, src: Reg },
    /// 64-bit comparison (`Bool`, `I64`, `U64`, `F64`) producing `Bool` register.
    Cmp64 {
        dst: Reg,
        op: CmpOp,
        lhs: Reg,
        rhs: Reg,
        ty: LaneType,
    },
    /// 128-bit signed comparison producing `Bool` register.
    Cmp128 {
        dst: Reg,
        op: CmpOp,
        lhs: Reg,
        rhs: Reg,
    },
    /// Bitwise AND on 64-bit values.
    BitAnd { dst: Reg, lhs: Reg, rhs: Reg },
    /// Bitwise OR on 64-bit values.
    BitOr { dst: Reg, lhs: Reg, rhs: Reg },
    /// Bitwise XOR on 64-bit values.
    BitXor { dst: Reg, lhs: Reg, rhs: Reg },
    /// Bitwise NOT on 64-bit values.
    BitNot { dst: Reg, src: Reg },
    /// SQL three-valued AND (`FALSE AND NULL = FALSE`).
    BoolAnd { dst: Reg, lhs: Reg, rhs: Reg },
    /// SQL three-valued OR (`TRUE OR NULL = TRUE`).
    BoolOr { dst: Reg, lhs: Reg, rhs: Reg },
    /// SQL three-valued NOT.
    BoolNot { dst: Reg, src: Reg },
    /// Branchless per-lane select (`cond == true && cond_valid ? then_val : else_val`).
    Select {
        dst: Reg,
        cond: Reg,
        then_val: Reg,
        else_val: Reg,
        ty: LaneType,
    },
    /// Intersect validity masks of two registers (keeping `lhs` payload).
    ValidAnd { dst: Reg, lhs: Reg, rhs: Reg },
    /// Always-valid SQL `IS NULL` (`negated == false`) or `IS NOT NULL` (`negated == true`).
    IsNull { dst: Reg, src: Reg, negated: bool },
    /// Numeric / date / float / decimal cast between 64-bit lane types.
    Cast64 {
        dst: Reg,
        src: Reg,
        from: LaneType,
        to: LaneType,
        try_cast: bool,
    },
    /// Widen 64-bit integer (`I64` or `U64`) into `Wide128` with optional `10^scale_pow10`
    /// multiplier.
    Widen64To128 {
        dst: Reg,
        src: Reg,
        signed: bool,
        scale_pow10: i8,
    },
    /// Narrow `Wide128` into `I64`, `U64`, or `F64` (applying `10^(-decimal_scale)` when casting to
    /// `F64`).
    Narrow128To64 {
        dst: Reg,
        src: Reg,
        to: LaneType,
        decimal_scale: i8,
        try_cast: bool,
    },
    /// Pack 1..=4 key-part `U64` registers into a single `U64` packed key word.
    PackKey64 {
        dst: Reg,
        parts: [Reg; 4],
        shifts: [u8; 4],
        payload_masks: [u64; 4],
        null_bits: [u64; 4],
        is_float: [u8; 4], // 0 = int/str, 1 = f32, 2 = f64
        count: u8,
    },
    /// Pack two 64-bit halves `(lo_reg, hi_reg)` into a `Wide128` packed key.
    PackKey128 { dst: Reg, lo_reg: Reg, hi_reg: Reg },
    /// Deterministic 64-bit hash mix of a `U64` or `Wide128` register.
    HashMix64 {
        dst: Reg,
        src: Reg,
        src_is_128: bool,
        seed: u64,
    },
    /// Store register `src` into output column slot `out_idx` (used by standalone C-ABI kernels).
    StoreCol {
        out_idx: u16,
        src: Reg,
        ty: LaneType,
    },
    /// Apply boolean predicate register `src` to the tile's active mask (`active &= valid & val`).
    /// Subsequent instructions only check errors on surviving active lanes.
    EmitMask { src: Reg },
    /// Save the current `active_mask` on the fixed-depth mask stack and narrow it using
    /// boolean register `src` under `mode`, preventing dead branches (`CASE`/`AND`/`OR`)
    /// from recording spurious errors into `err_bits`.
    PushMask { src: Reg, mode: MaskPushMode },
    /// Restore the saved `active_mask` from the top of the mask stack.
    PopMask,
}

/// Compiled sequence of typed SSA micro-instructions ready for CPU tile execution
/// or CUDA C code generation.
#[derive(Clone, Debug)]
pub struct LaneProgram {
    pub insts: Vec<LaneInst>,
    pub reg_types: Vec<LaneType>,
    pub used_cols: Vec<bool>,
    pub num_outputs: u16,
}

impl LaneProgram {
    #[inline]
    pub fn num_regs(&self) -> usize {
        self.reg_types.len()
    }
}

/// Reusable per-driver scratch register file for 64-lane CPU tile execution
/// (allocated once per driver, zero allocations per batch/tile).
pub struct TileRegisterFile {
    pub lo: Vec<[u64; TILE_LANES]>,
    pub hi: Vec<[i64; TILE_LANES]>,
    pub valid: Vec<u64>,
}

impl TileRegisterFile {
    pub fn for_program(program: &LaneProgram) -> Self {
        let n = program.num_regs().max(1);
        Self {
            lo: vec![[0u64; TILE_LANES]; n],
            hi: vec![[0i64; TILE_LANES]; n],
            valid: vec![0u64; n],
        }
    }

    #[inline]
    pub fn ensure_regs(&mut self, num_regs: usize) {
        if self.lo.len() < num_regs {
            self.lo.resize(num_regs, [0u64; TILE_LANES]);
            self.hi.resize(num_regs, [0i64; TILE_LANES]);
            self.valid.resize(num_regs, 0);
        }
    }
}

/// Result of evaluating one 64-lane tile.
#[derive(Clone, Copy, Debug)]
pub struct TileOutcome {
    /// Bitmask of lanes surviving all `EmitMask` filters (within `0..tile_len`).
    pub active_mask: u64,
    /// Bitmask of active lanes that encountered a runtime error.
    pub error_mask: u64,
    /// First error kind encountered in this tile (if `error_mask != 0`).
    pub error_kind: KernelErrorKind,
}

/// Abstraction over kernel execution or code-generation backends.
pub trait KernelBackend {
    type Compiled;

    fn compile(&self, program: &LaneProgram) -> Self::Compiled;
}

/// Exception-free 64-lane word-aligned CPU tile executor.
#[derive(Clone, Copy, Debug, Default)]
pub struct CpuTileBackend;

impl KernelBackend for CpuTileBackend {
    type Compiled = LaneProgram;

    fn compile(&self, program: &LaneProgram) -> Self::Compiled {
        program.clone()
    }
}

const POW10_U128: [u128; 39] = [
    1,
    10,
    100,
    1_000,
    10_000,
    100_000,
    1_000_000,
    10_000_000,
    100_000_000,
    1_000_000_000,
    10_000_000_000,
    100_000_000_000,
    1_000_000_000_000,
    10_000_000_000_000,
    100_000_000_000_000,
    1_000_000_000_000_000,
    10_000_000_000_000_000,
    100_000_000_000_000_000,
    1_000_000_000_000_000_000,
    10_000_000_000_000_000_000,
    100_000_000_000_000_000_000,
    1_000_000_000_000_000_000_000,
    10_000_000_000_000_000_000_000,
    100_000_000_000_000_000_000_000,
    1_000_000_000_000_000_000_000_000,
    10_000_000_000_000_000_000_000_000,
    100_000_000_000_000_000_000_000_000,
    1_000_000_000_000_000_000_000_000_000,
    10_000_000_000_000_000_000_000_000_000,
    100_000_000_000_000_000_000_000_000_000,
    1_000_000_000_000_000_000_000_000_000_000,
    10_000_000_000_000_000_000_000_000_000_000,
    100_000_000_000_000_000_000_000_000_000_000,
    1_000_000_000_000_000_000_000_000_000_000_000,
    10_000_000_000_000_000_000_000_000_000_000_000,
    100_000_000_000_000_000_000_000_000_000_000_000,
    1_000_000_000_000_000_000_000_000_000_000_000_000,
    10_000_000_000_000_000_000_000_000_000_000_000_000,
    100_000_000_000_000_000_000_000_000_000_000_000_000,
];

#[inline(always)]
fn pow10_u128(exp: u8) -> u128 {
    POW10_U128.get(exp as usize).copied().unwrap_or(0)
}

#[inline(always)]
fn tile_mask_for_len(tile_len: usize) -> u64 {
    if tile_len >= 64 {
        u64::MAX
    } else {
        (1u64 << tile_len) - 1
    }
}

/// Packs 64 `{0, 1}` bytes into a 64-bit word (lane `i` -> bit `i`) without branches or
/// variable shifts, allowing LLVM to auto-vectorize fixed-64 comparison loops cleanly.
#[inline(always)]
fn pack_bool64(flags: &[u8; TILE_LANES]) -> u64 {
    const PACK_MUL: u64 = 0x0102_0408_1020_4080;
    let chunks = flags.as_chunks::<8>().0;
    let b0 = u64::from_le_bytes(chunks[0]).wrapping_mul(PACK_MUL) >> 56;
    let b1 = u64::from_le_bytes(chunks[1]).wrapping_mul(PACK_MUL) >> 56;
    let b2 = u64::from_le_bytes(chunks[2]).wrapping_mul(PACK_MUL) >> 56;
    let b3 = u64::from_le_bytes(chunks[3]).wrapping_mul(PACK_MUL) >> 56;
    let b4 = u64::from_le_bytes(chunks[4]).wrapping_mul(PACK_MUL) >> 56;
    let b5 = u64::from_le_bytes(chunks[5]).wrapping_mul(PACK_MUL) >> 56;
    let b6 = u64::from_le_bytes(chunks[6]).wrapping_mul(PACK_MUL) >> 56;
    let b7 = u64::from_le_bytes(chunks[7]).wrapping_mul(PACK_MUL) >> 56;
    b0 | (b1 << 8) | (b2 << 16) | (b3 << 24) | (b4 << 32) | (b5 << 40) | (b6 << 48) | (b7 << 56)
}

#[inline(always)]
fn record_err(
    err_mask: &mut u64,
    err_kind: &mut KernelErrorKind,
    lane: usize,
    active_mask: u64,
    kind: KernelErrorKind,
) {
    let bit = 1u64 << lane;
    if (active_mask & bit) != 0 {
        *err_mask |= bit;
        if *err_kind == KernelErrorKind::None {
            *err_kind = kind;
        }
    }
}

/// Returns disjoint references `(lhs, rhs, dst)` into a register-file lane array without
/// copying 512-byte `[T; 64]` tiles onto the stack.
///
/// # Safety
/// Caller guarantees `d != l`, `d != r`, and `d, l, r < slice.len()`.
#[inline(always)]
unsafe fn reg_bin_refs<T>(
    slice: &mut [[T; TILE_LANES]],
    d: usize,
    l: usize,
    r: usize,
) -> (&[T; TILE_LANES], &[T; TILE_LANES], &mut [T; TILE_LANES]) {
    debug_assert!(d != l && d != r && d < slice.len() && l < slice.len() && r < slice.len());
    let p = slice.as_mut_ptr();
    // SAFETY: Caller guarantees `d` is distinct from `l` and `r` and all indices are in bounds.
    unsafe { (&*p.add(l), &*p.add(r), &mut *p.add(d)) }
}

/// Returns disjoint references `(src, dst)` into a register-file lane array without copying.
///
/// # Safety
/// Caller guarantees `d != s` and `d, s < slice.len()`.
#[inline(always)]
unsafe fn reg_un_refs<T>(
    slice: &mut [[T; TILE_LANES]],
    d: usize,
    s: usize,
) -> (&[T; TILE_LANES], &mut [T; TILE_LANES]) {
    debug_assert!(d != s && d < slice.len() && s < slice.len());
    let p = slice.as_mut_ptr();
    // SAFETY: Caller guarantees `d != s` and both indices are in bounds.
    unsafe { (&*p.add(s), &mut *p.add(d)) }
}

/// Evaluates `program` over one 64-lane tile (`base_idx..base_idx+tile_len` in `sel` or dense
/// rows).
///
/// # Safety
/// All `ColumnSpan` pointers referenced by `program` and `MutColumnSpan` pointers in `outs`
/// must be valid for the row indices in `base_idx..base_idx+tile_len`.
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
            sel,
            base_idx,
            tile_len,
            tile_mask_for_len(tile_len),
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
#[expect(
    clippy::too_many_arguments,
    reason = "Hot tile interpreter accepts raw batch spans, selection, initial active mask, and register file without intermediate wrapper overhead"
)]
#[inline]
pub(crate) unsafe fn eval_tile_masked(
    program: &LaneProgram,
    cols: &[ColumnSpan],
    outs: &mut [MutColumnSpan],
    sel: Option<&[u32]>,
    base_idx: usize,
    tile_len: usize,
    init_active_mask: u64,
    regs: &mut TileRegisterFile,
) -> TileOutcome {
    debug_assert!(tile_len <= TILE_LANES);
    let tile_len = tile_len.min(TILE_LANES);
    let mut active_mask = init_active_mask & tile_mask_for_len(tile_len);
    let mut mask_stack = [0u64; MAX_MASK_STACK];
    let mut mask_sp = 0usize;
    let mut err_mask = 0u64;
    let mut err_kind = KernelErrorKind::None;

    if tile_len == 0 || active_mask == 0 {
        return TileOutcome {
            active_mask: 0,
            error_mask: 0,
            error_kind: KernelErrorKind::None,
        };
    }

    for inst in &program.insts {
        match *inst {
            LaneInst::LoadCol { dst, col_idx, ty } => {
                let d = dst.0 as usize;
                let span = &cols[col_idx as usize];
                // SAFETY: Caller guarantees `span` pointers are valid for the tile rows.
                unsafe {
                    load_col_tile(
                        span,
                        ty,
                        sel,
                        base_idx,
                        tile_len,
                        active_mask,
                        &mut regs.lo[d],
                        &mut regs.hi[d],
                        &mut regs.valid[d],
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
                        sel,
                        base_idx,
                        tile_len,
                        active_mask,
                        &mut regs.lo[d],
                        &mut regs.valid[d],
                        &mut err_mask,
                        &mut err_kind,
                    );
                }
            }
            LaneInst::Const64 { dst, bits, ty } => {
                let d = dst.0 as usize;
                if ty == LaneType::Bool {
                    regs.lo[d][0] = if bits != 0 {
                        tile_mask_for_len(tile_len)
                    } else {
                        0
                    };
                } else {
                    regs.lo[d].fill(bits);
                }
                regs.valid[d] = tile_mask_for_len(tile_len);
            }
            LaneInst::Const128 { dst, value } => {
                let d = dst.0 as usize;
                regs.lo[d].fill(value.lo);
                regs.hi[d].fill(value.hi);
                regs.valid[d] = tile_mask_for_len(tile_len);
            }
            LaneInst::ConstNull { dst, .. } => {
                let d = dst.0 as usize;
                regs.lo[d][0] = 0;
                regs.valid[d] = 0;
            }
            LaneInst::Add64 {
                dst,
                lhs,
                rhs,
                ty,
                checked,
            } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                let vmask = regs.valid[l] & regs.valid[r] & active_mask;
                regs.valid[d] = vmask;
                // SAFETY: SSA guarantees `dst != lhs` and `dst != rhs`.
                let (al, ar, dst) = unsafe { reg_bin_refs(&mut regs.lo, d, l, r) };
                match ty {
                    LaneType::I64 => {
                        if !checked {
                            for i in 0..TILE_LANES {
                                dst[i] = (al[i] as i64).wrapping_add(ar[i] as i64) as u64;
                            }
                        } else {
                            // Two's-complement bitmask overflow accumulation unlocks SIMD vpaddq.
                            let mut ov_sign = 0u64;
                            for i in 0..TILE_LANES {
                                let a = al[i];
                                let b = ar[i];
                                let s = a.wrapping_add(b);
                                dst[i] = s;
                                ov_sign |= (s ^ a) & (s ^ b);
                            }
                            if (ov_sign as i64) < 0 {
                                for i in 0..tile_len {
                                    if (al[i] as i64).overflowing_add(ar[i] as i64).1 {
                                        record_err(
                                            &mut err_mask,
                                            &mut err_kind,
                                            i,
                                            vmask,
                                            KernelErrorKind::Overflow,
                                        );
                                    }
                                }
                            }
                        }
                    }
                    LaneType::U64 => {
                        if !checked {
                            for i in 0..TILE_LANES {
                                dst[i] = al[i].wrapping_add(ar[i]);
                            }
                        } else {
                            let mut ov_carry = 0u64;
                            for i in 0..TILE_LANES {
                                let a = al[i];
                                let b = ar[i];
                                let s = a.wrapping_add(b);
                                dst[i] = s;
                                ov_carry |= (a & b) | ((a | b) & !s);
                            }
                            if (ov_carry as i64) < 0 {
                                for i in 0..tile_len {
                                    if al[i].overflowing_add(ar[i]).1 {
                                        record_err(
                                            &mut err_mask,
                                            &mut err_kind,
                                            i,
                                            vmask,
                                            KernelErrorKind::Overflow,
                                        );
                                    }
                                }
                            }
                        }
                    }
                    LaneType::F64 => {
                        for i in 0..TILE_LANES {
                            let res = f64::from_bits(al[i]) + f64::from_bits(ar[i]);
                            dst[i] = res.to_bits();
                        }
                    }
                    _ => {}
                }
            }
            LaneInst::Sub64 {
                dst,
                lhs,
                rhs,
                ty,
                checked,
            } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                let vmask = regs.valid[l] & regs.valid[r] & active_mask;
                regs.valid[d] = vmask;
                // SAFETY: SSA guarantees `dst != lhs` and `dst != rhs`.
                let (al, ar, dst) = unsafe { reg_bin_refs(&mut regs.lo, d, l, r) };
                match ty {
                    LaneType::I64 => {
                        if !checked {
                            for i in 0..TILE_LANES {
                                dst[i] = (al[i] as i64).wrapping_sub(ar[i] as i64) as u64;
                            }
                        } else {
                            let mut ov_sign = 0u64;
                            for i in 0..TILE_LANES {
                                let a = al[i];
                                let b = ar[i];
                                let s = a.wrapping_sub(b);
                                dst[i] = s;
                                ov_sign |= (a ^ b) & (a ^ s);
                            }
                            if (ov_sign as i64) < 0 {
                                for i in 0..tile_len {
                                    if (al[i] as i64).overflowing_sub(ar[i] as i64).1 {
                                        record_err(
                                            &mut err_mask,
                                            &mut err_kind,
                                            i,
                                            vmask,
                                            KernelErrorKind::Overflow,
                                        );
                                    }
                                }
                            }
                        }
                    }
                    LaneType::U64 => {
                        if !checked {
                            for i in 0..TILE_LANES {
                                dst[i] = al[i].wrapping_sub(ar[i]);
                            }
                        } else {
                            let mut ov_borrow = 0u64;
                            for i in 0..TILE_LANES {
                                let a = al[i];
                                let b = ar[i];
                                let s = a.wrapping_sub(b);
                                dst[i] = s;
                                ov_borrow |= (!a & b) | ((!a | b) & s);
                            }
                            if (ov_borrow as i64) < 0 {
                                for i in 0..tile_len {
                                    if al[i].overflowing_sub(ar[i]).1 {
                                        record_err(
                                            &mut err_mask,
                                            &mut err_kind,
                                            i,
                                            vmask,
                                            KernelErrorKind::Overflow,
                                        );
                                    }
                                }
                            }
                        }
                    }
                    LaneType::F64 => {
                        for i in 0..TILE_LANES {
                            let res = f64::from_bits(al[i]) - f64::from_bits(ar[i]);
                            dst[i] = res.to_bits();
                        }
                    }
                    _ => {}
                }
            }
            LaneInst::Mul64 {
                dst,
                lhs,
                rhs,
                ty,
                checked,
            } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                let vmask = regs.valid[l] & regs.valid[r] & active_mask;
                regs.valid[d] = vmask;
                // SAFETY: SSA guarantees `dst != lhs` and `dst != rhs`.
                let (al, ar, dst) = unsafe { reg_bin_refs(&mut regs.lo, d, l, r) };
                match ty {
                    LaneType::I64 => {
                        if !checked {
                            for i in 0..TILE_LANES {
                                dst[i] = (al[i] as i64).wrapping_mul(ar[i] as i64) as u64;
                            }
                        } else {
                            let mut any_ov = 0u8;
                            for i in 0..TILE_LANES {
                                let (res, ov) = (al[i] as i64).overflowing_mul(ar[i] as i64);
                                dst[i] = res as u64;
                                any_ov |= u8::from(ov);
                            }
                            if any_ov != 0 {
                                for i in 0..tile_len {
                                    if (al[i] as i64).overflowing_mul(ar[i] as i64).1 {
                                        record_err(
                                            &mut err_mask,
                                            &mut err_kind,
                                            i,
                                            vmask,
                                            KernelErrorKind::Overflow,
                                        );
                                    }
                                }
                            }
                        }
                    }
                    LaneType::U64 => {
                        if !checked {
                            for i in 0..TILE_LANES {
                                dst[i] = al[i].wrapping_mul(ar[i]);
                            }
                        } else {
                            let mut any_ov = 0u8;
                            for i in 0..TILE_LANES {
                                let (res, ov) = al[i].overflowing_mul(ar[i]);
                                dst[i] = res;
                                any_ov |= u8::from(ov);
                            }
                            if any_ov != 0 {
                                for i in 0..tile_len {
                                    if al[i].overflowing_mul(ar[i]).1 {
                                        record_err(
                                            &mut err_mask,
                                            &mut err_kind,
                                            i,
                                            vmask,
                                            KernelErrorKind::Overflow,
                                        );
                                    }
                                }
                            }
                        }
                    }
                    LaneType::F64 => {
                        for i in 0..TILE_LANES {
                            let res = f64::from_bits(al[i]) * f64::from_bits(ar[i]);
                            dst[i] = res.to_bits();
                        }
                    }
                    _ => {}
                }
            }
            LaneInst::Div64 {
                dst,
                lhs,
                rhs,
                ty,
                check_div_zero,
            } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                let vmask = regs.valid[l] & regs.valid[r] & active_mask;
                regs.valid[d] = vmask;
                match ty {
                    LaneType::I64 => {
                        for i in 0..tile_len {
                            let a = regs.lo[l][i] as i64;
                            let b = regs.lo[r][i] as i64;
                            if b == 0 {
                                regs.lo[d][i] = 0;
                                if check_div_zero {
                                    record_err(
                                        &mut err_mask,
                                        &mut err_kind,
                                        i,
                                        vmask,
                                        KernelErrorKind::DivisionByZero,
                                    );
                                }
                            } else if a == i64::MIN && b == -1 {
                                regs.lo[d][i] = 0;
                                record_err(
                                    &mut err_mask,
                                    &mut err_kind,
                                    i,
                                    vmask,
                                    KernelErrorKind::Overflow,
                                );
                            } else {
                                regs.lo[d][i] = (a / b) as u64;
                            }
                        }
                    }
                    LaneType::U64 => {
                        for i in 0..tile_len {
                            match regs.lo[l][i].checked_div(regs.lo[r][i]) {
                                Some(q) => regs.lo[d][i] = q,
                                None => {
                                    regs.lo[d][i] = 0;
                                    if check_div_zero {
                                        record_err(
                                            &mut err_mask,
                                            &mut err_kind,
                                            i,
                                            vmask,
                                            KernelErrorKind::DivisionByZero,
                                        );
                                    }
                                }
                            }
                        }
                    }
                    LaneType::F64 => {
                        // SAFETY: SSA guarantees `dst != lhs` and `dst != rhs`.
                        let (al, ar, dst) = unsafe { reg_bin_refs(&mut regs.lo, d, l, r) };
                        if check_div_zero {
                            let mut any_dz = 0u8;
                            for i in 0..TILE_LANES {
                                let b = f64::from_bits(ar[i]);
                                let is_zero = b == 0.0;
                                any_dz |= u8::from(is_zero);
                                dst[i] = if is_zero {
                                    0
                                } else {
                                    (f64::from_bits(al[i]) / b).to_bits()
                                };
                            }
                            if any_dz != 0 {
                                for (i, &bits) in ar.iter().enumerate().take(tile_len) {
                                    if f64::from_bits(bits) == 0.0 {
                                        record_err(
                                            &mut err_mask,
                                            &mut err_kind,
                                            i,
                                            vmask,
                                            KernelErrorKind::DivisionByZero,
                                        );
                                    }
                                }
                            }
                        } else {
                            for i in 0..TILE_LANES {
                                let res = f64::from_bits(al[i]) / f64::from_bits(ar[i]);
                                dst[i] = res.to_bits();
                            }
                        }
                    }
                    _ => {}
                }
            }
            LaneInst::Rem64 { dst, lhs, rhs, ty } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                let vmask = regs.valid[l] & regs.valid[r] & active_mask;
                regs.valid[d] = vmask;
                match ty {
                    LaneType::I64 => {
                        for i in 0..tile_len {
                            let a = regs.lo[l][i] as i64;
                            let b = regs.lo[r][i] as i64;
                            if b == 0 {
                                regs.lo[d][i] = 0;
                                record_err(
                                    &mut err_mask,
                                    &mut err_kind,
                                    i,
                                    vmask,
                                    KernelErrorKind::DivisionByZero,
                                );
                            } else {
                                regs.lo[d][i] = a.wrapping_rem(b) as u64;
                            }
                        }
                    }
                    LaneType::U64 => {
                        for i in 0..tile_len {
                            let b = regs.lo[r][i];
                            if b == 0 {
                                regs.lo[d][i] = 0;
                                record_err(
                                    &mut err_mask,
                                    &mut err_kind,
                                    i,
                                    vmask,
                                    KernelErrorKind::DivisionByZero,
                                );
                            } else {
                                regs.lo[d][i] = regs.lo[l][i] % b;
                            }
                        }
                    }
                    _ => {}
                }
            }
            LaneInst::Neg64 {
                dst,
                src,
                ty,
                checked,
            } => {
                let (d, s) = (dst.0 as usize, src.0 as usize);
                let vmask = regs.valid[s] & active_mask;
                regs.valid[d] = vmask;
                // SAFETY: SSA guarantees `dst != src`.
                let (src_lo, dst) = unsafe { reg_un_refs(&mut regs.lo, d, s) };
                match ty {
                    LaneType::I64 => {
                        if !checked {
                            for i in 0..TILE_LANES {
                                dst[i] = (src_lo[i] as i64).wrapping_neg() as u64;
                            }
                        } else {
                            let mut any_ov = 0u8;
                            for i in 0..TILE_LANES {
                                let a = src_lo[i];
                                dst[i] = (a as i64).wrapping_neg() as u64;
                                any_ov |= u8::from(a == (i64::MIN as u64));
                            }
                            if any_ov != 0 {
                                for (i, &bits) in src_lo.iter().enumerate().take(tile_len) {
                                    if bits == (i64::MIN as u64) {
                                        record_err(
                                            &mut err_mask,
                                            &mut err_kind,
                                            i,
                                            vmask,
                                            KernelErrorKind::Overflow,
                                        );
                                    }
                                }
                            }
                        }
                    }
                    LaneType::F64 => {
                        for i in 0..TILE_LANES {
                            dst[i] = (-f64::from_bits(src_lo[i])).to_bits();
                        }
                    }
                    _ => {}
                }
            }
            LaneInst::Add128 {
                dst,
                lhs,
                rhs,
                max_precision,
            } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                let vmask = regs.valid[l] & regs.valid[r] & active_mask;
                regs.valid[d] = vmask;
                let narrow = is_tile_narrow64(&regs.lo[l], &regs.hi[l], tile_len)
                    && is_tile_narrow64(&regs.lo[r], &regs.hi[r], tile_len);
                if narrow {
                    let limit = if max_precision > 0 && max_precision <= 18 {
                        pow10_u128(max_precision) as u64
                    } else {
                        0
                    };
                    let al = regs.lo[l];
                    let ar = regs.lo[r];
                    let dl = &mut regs.lo[d];
                    let dh = &mut regs.hi[d];
                    let mut mag_or = 0u64;
                    let mut ov_sign = 0u64;
                    for i in 0..tile_len {
                        let a = al[i];
                        let b = ar[i];
                        let s = a.wrapping_add(b);
                        let si = s as i64;
                        dl[i] = s;
                        dh[i] = si >> 63;
                        mag_or |= si.unsigned_abs();
                        ov_sign |= (s ^ a) & (s ^ b);
                    }
                    if (ov_sign as i64) < 0 || (limit != 0 && mag_or >= limit) {
                        let wide_limit = if max_precision > 0 {
                            pow10_u128(max_precision)
                        } else {
                            0
                        };
                        for i in 0..tile_len {
                            let a = Wide128 {
                                lo: regs.lo[l][i],
                                hi: regs.hi[l][i],
                            };
                            let b = Wide128 {
                                lo: regs.lo[r][i],
                                hi: regs.hi[r][i],
                            };
                            match a.checked_add(b) {
                                Some(res) if wide_limit == 0 || res.unsigned_abs() < wide_limit => {
                                    regs.lo[d][i] = res.lo;
                                    regs.hi[d][i] = res.hi;
                                }
                                _ => {
                                    regs.lo[d][i] = 0;
                                    regs.hi[d][i] = 0;
                                    record_err(
                                        &mut err_mask,
                                        &mut err_kind,
                                        i,
                                        vmask,
                                        KernelErrorKind::DecimalOverflow,
                                    );
                                }
                            }
                        }
                    }
                } else {
                    let limit = if max_precision > 0 {
                        pow10_u128(max_precision)
                    } else {
                        0
                    };
                    for i in 0..tile_len {
                        let a = Wide128 {
                            lo: regs.lo[l][i],
                            hi: regs.hi[l][i],
                        };
                        let b = Wide128 {
                            lo: regs.lo[r][i],
                            hi: regs.hi[r][i],
                        };
                        match a.checked_add(b) {
                            Some(res) if limit == 0 || res.unsigned_abs() < limit => {
                                regs.lo[d][i] = res.lo;
                                regs.hi[d][i] = res.hi;
                            }
                            _ => {
                                regs.lo[d][i] = 0;
                                regs.hi[d][i] = 0;
                                record_err(
                                    &mut err_mask,
                                    &mut err_kind,
                                    i,
                                    vmask,
                                    KernelErrorKind::DecimalOverflow,
                                );
                            }
                        }
                    }
                }
            }
            LaneInst::Sub128 {
                dst,
                lhs,
                rhs,
                max_precision,
            } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                let vmask = regs.valid[l] & regs.valid[r] & active_mask;
                regs.valid[d] = vmask;
                let narrow = is_tile_narrow64(&regs.lo[l], &regs.hi[l], tile_len)
                    && is_tile_narrow64(&regs.lo[r], &regs.hi[r], tile_len);
                if narrow {
                    let limit = if max_precision > 0 && max_precision <= 18 {
                        pow10_u128(max_precision) as u64
                    } else {
                        0
                    };
                    let al = regs.lo[l];
                    let ar = regs.lo[r];
                    let dl = &mut regs.lo[d];
                    let dh = &mut regs.hi[d];
                    let mut mag_or = 0u64;
                    let mut ov_sign = 0u64;
                    for i in 0..tile_len {
                        let a = al[i];
                        let b = ar[i];
                        let s = a.wrapping_sub(b);
                        let si = s as i64;
                        dl[i] = s;
                        dh[i] = si >> 63;
                        mag_or |= si.unsigned_abs();
                        ov_sign |= (a ^ b) & (a ^ s);
                    }
                    if (ov_sign as i64) < 0 || (limit != 0 && mag_or >= limit) {
                        let wide_limit = if max_precision > 0 {
                            pow10_u128(max_precision)
                        } else {
                            0
                        };
                        for i in 0..tile_len {
                            let a = Wide128 {
                                lo: regs.lo[l][i],
                                hi: regs.hi[l][i],
                            };
                            let b = Wide128 {
                                lo: regs.lo[r][i],
                                hi: regs.hi[r][i],
                            };
                            match a.checked_sub(b) {
                                Some(res) if wide_limit == 0 || res.unsigned_abs() < wide_limit => {
                                    regs.lo[d][i] = res.lo;
                                    regs.hi[d][i] = res.hi;
                                }
                                _ => {
                                    regs.lo[d][i] = 0;
                                    regs.hi[d][i] = 0;
                                    record_err(
                                        &mut err_mask,
                                        &mut err_kind,
                                        i,
                                        vmask,
                                        KernelErrorKind::DecimalOverflow,
                                    );
                                }
                            }
                        }
                    }
                } else {
                    let limit = if max_precision > 0 {
                        pow10_u128(max_precision)
                    } else {
                        0
                    };
                    for i in 0..tile_len {
                        let a = Wide128 {
                            lo: regs.lo[l][i],
                            hi: regs.hi[l][i],
                        };
                        let b = Wide128 {
                            lo: regs.lo[r][i],
                            hi: regs.hi[r][i],
                        };
                        match a.checked_sub(b) {
                            Some(res) if limit == 0 || res.unsigned_abs() < limit => {
                                regs.lo[d][i] = res.lo;
                                regs.hi[d][i] = res.hi;
                            }
                            _ => {
                                regs.lo[d][i] = 0;
                                regs.hi[d][i] = 0;
                                record_err(
                                    &mut err_mask,
                                    &mut err_kind,
                                    i,
                                    vmask,
                                    KernelErrorKind::DecimalOverflow,
                                );
                            }
                        }
                    }
                }
            }
            LaneInst::Mul128 {
                dst,
                lhs,
                rhs,
                scale_shift,
                max_precision,
            } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                let vmask = regs.valid[l] & regs.valid[r] & active_mask;
                regs.valid[d] = vmask;
                let limit = if max_precision > 0 {
                    pow10_u128(max_precision)
                } else {
                    0
                };
                if scale_shift == 0
                    && is_tile_narrow64(&regs.lo[l], &regs.hi[l], tile_len)
                    && is_tile_narrow64(&regs.lo[r], &regs.hi[r], tile_len)
                {
                    // If the combined bit-width of |lhs| and |rhs| is <= 62 bits, their signed
                    // i64 product cannot overflow (|p| < 2^62 < 10^19) and needs zero 128-bit ops.
                    let mut l_or = 0u64;
                    let mut r_or = 0u64;
                    for i in 0..tile_len {
                        l_or |= (regs.lo[l][i] as i64).unsigned_abs();
                        r_or |= (regs.lo[r][i] as i64).unsigned_abs();
                    }
                    let fits_i64 = (l_or.leading_zeros() + r_or.leading_zeros()) >= 66;
                    if fits_i64 && (max_precision == 0 || max_precision >= 19) {
                        for i in 0..tile_len {
                            let p = (regs.lo[l][i] as i64).wrapping_mul(regs.lo[r][i] as i64);
                            regs.lo[d][i] = p as u64;
                            regs.hi[d][i] = p >> 63;
                        }
                    } else if max_precision == 0 || max_precision == 38 {
                        // Two sign-extended i64 operands satisfy |a * b| <= 2^126 < 10^38.
                        for i in 0..tile_len {
                            let prod =
                                i128::from(regs.lo[l][i] as i64) * i128::from(regs.lo[r][i] as i64);
                            let w = Wide128::from_i128(prod);
                            regs.lo[d][i] = w.lo;
                            regs.hi[d][i] = w.hi;
                        }
                    } else {
                        for i in 0..tile_len {
                            let prod =
                                i128::from(regs.lo[l][i] as i64) * i128::from(regs.lo[r][i] as i64);
                            if prod.unsigned_abs() < limit {
                                let w = Wide128::from_i128(prod);
                                regs.lo[d][i] = w.lo;
                                regs.hi[d][i] = w.hi;
                            } else {
                                regs.lo[d][i] = 0;
                                regs.hi[d][i] = 0;
                                record_err(
                                    &mut err_mask,
                                    &mut err_kind,
                                    i,
                                    vmask,
                                    KernelErrorKind::DecimalOverflow,
                                );
                            }
                        }
                    }
                } else {
                    for i in 0..tile_len {
                        let a = Wide128 {
                            lo: regs.lo[l][i],
                            hi: regs.hi[l][i],
                        };
                        let b = Wide128 {
                            lo: regs.lo[r][i],
                            hi: regs.hi[r][i],
                        };
                        let scaled = a
                            .to_i128()
                            .checked_mul(b.to_i128())
                            .and_then(|p| rescale_i128(p, i16::from(scale_shift)));
                        match scaled {
                            Some(v) if limit == 0 || v.unsigned_abs() < limit => {
                                let w = Wide128::from_i128(v);
                                regs.lo[d][i] = w.lo;
                                regs.hi[d][i] = w.hi;
                            }
                            _ => {
                                regs.lo[d][i] = 0;
                                regs.hi[d][i] = 0;
                                record_err(
                                    &mut err_mask,
                                    &mut err_kind,
                                    i,
                                    vmask,
                                    KernelErrorKind::DecimalOverflow,
                                );
                            }
                        }
                    }
                }
            }
            LaneInst::Scale128 {
                dst,
                src,
                from_scale,
                to_scale,
                max_precision,
            } => {
                let (d, s) = (dst.0 as usize, src.0 as usize);
                let vmask = regs.valid[s] & active_mask;
                regs.valid[d] = vmask;
                let shift = i16::from(to_scale) - i16::from(from_scale);
                let limit = if max_precision > 0 {
                    pow10_u128(max_precision)
                } else {
                    0
                };
                for i in 0..tile_len {
                    let v = Wide128 {
                        lo: regs.lo[s][i],
                        hi: regs.hi[s][i],
                    }
                    .to_i128();
                    match rescale_i128(v, shift) {
                        Some(res) if limit == 0 || res.unsigned_abs() < limit => {
                            let w = Wide128::from_i128(res);
                            regs.lo[d][i] = w.lo;
                            regs.hi[d][i] = w.hi;
                        }
                        _ => {
                            regs.lo[d][i] = 0;
                            regs.hi[d][i] = 0;
                            record_err(
                                &mut err_mask,
                                &mut err_kind,
                                i,
                                vmask,
                                KernelErrorKind::DecimalOverflow,
                            );
                        }
                    }
                }
            }
            LaneInst::Neg128 { dst, src } => {
                let (d, s) = (dst.0 as usize, src.0 as usize);
                let vmask = regs.valid[s] & active_mask;
                regs.valid[d] = vmask;
                for i in 0..tile_len {
                    let a = Wide128 {
                        lo: regs.lo[s][i],
                        hi: regs.hi[s][i],
                    };
                    match a.checked_neg() {
                        Some(w) => {
                            regs.lo[d][i] = w.lo;
                            regs.hi[d][i] = w.hi;
                        }
                        None => {
                            regs.lo[d][i] = 0;
                            regs.hi[d][i] = 0;
                            record_err(
                                &mut err_mask,
                                &mut err_kind,
                                i,
                                vmask,
                                KernelErrorKind::DecimalOverflow,
                            );
                        }
                    }
                }
            }
            LaneInst::Cmp64 {
                dst,
                op,
                lhs,
                rhs,
                ty,
            } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                let vmask = regs.valid[l] & regs.valid[r] & active_mask;
                regs.valid[d] = vmask;
                let mut bits = 0u64;
                match ty {
                    LaneType::Bool => {
                        let a = regs.lo[l][0];
                        let b = regs.lo[r][0];
                        bits = match op {
                            CmpOp::Eq => !(a ^ b),
                            CmpOp::NotEq => a ^ b,
                            CmpOp::Lt => (!a) & b,
                            CmpOp::LtEq => (!a) | b,
                            CmpOp::Gt => a & (!b),
                            CmpOp::GtEq => a | (!b),
                        } & tile_mask_for_len(tile_len);
                    }
                    LaneType::I64 => {
                        let al = &regs.lo[l];
                        let ar = &regs.lo[r];
                        let mut flags = [0u8; TILE_LANES];
                        match op {
                            CmpOp::Eq => {
                                for i in 0..TILE_LANES {
                                    flags[i] = u8::from((al[i] as i64) == (ar[i] as i64));
                                }
                            }
                            CmpOp::NotEq => {
                                for i in 0..TILE_LANES {
                                    flags[i] = u8::from((al[i] as i64) != (ar[i] as i64));
                                }
                            }
                            CmpOp::Lt => {
                                for i in 0..TILE_LANES {
                                    flags[i] = u8::from((al[i] as i64) < (ar[i] as i64));
                                }
                            }
                            CmpOp::LtEq => {
                                for i in 0..TILE_LANES {
                                    flags[i] = u8::from((al[i] as i64) <= (ar[i] as i64));
                                }
                            }
                            CmpOp::Gt => {
                                for i in 0..TILE_LANES {
                                    flags[i] = u8::from((al[i] as i64) > (ar[i] as i64));
                                }
                            }
                            CmpOp::GtEq => {
                                for i in 0..TILE_LANES {
                                    flags[i] = u8::from((al[i] as i64) >= (ar[i] as i64));
                                }
                            }
                        }
                        bits = pack_bool64(&flags);
                    }
                    LaneType::U64 => {
                        let al = &regs.lo[l];
                        let ar = &regs.lo[r];
                        let mut flags = [0u8; TILE_LANES];
                        match op {
                            CmpOp::Eq => {
                                for i in 0..TILE_LANES {
                                    flags[i] = u8::from(al[i] == ar[i]);
                                }
                            }
                            CmpOp::NotEq => {
                                for i in 0..TILE_LANES {
                                    flags[i] = u8::from(al[i] != ar[i]);
                                }
                            }
                            CmpOp::Lt => {
                                for i in 0..TILE_LANES {
                                    flags[i] = u8::from(al[i] < ar[i]);
                                }
                            }
                            CmpOp::LtEq => {
                                for i in 0..TILE_LANES {
                                    flags[i] = u8::from(al[i] <= ar[i]);
                                }
                            }
                            CmpOp::Gt => {
                                for i in 0..TILE_LANES {
                                    flags[i] = u8::from(al[i] > ar[i]);
                                }
                            }
                            CmpOp::GtEq => {
                                for i in 0..TILE_LANES {
                                    flags[i] = u8::from(al[i] >= ar[i]);
                                }
                            }
                        }
                        bits = pack_bool64(&flags);
                    }
                    LaneType::F64 => {
                        let al = &regs.lo[l];
                        let ar = &regs.lo[r];
                        let mut flags = [0u8; TILE_LANES];
                        match op {
                            CmpOp::Eq => {
                                for i in 0..TILE_LANES {
                                    let a = goose_vector::OrderedF64(f64::from_bits(al[i]));
                                    let b = goose_vector::OrderedF64(f64::from_bits(ar[i]));
                                    flags[i] = u8::from(a == b);
                                }
                            }
                            CmpOp::NotEq => {
                                for i in 0..TILE_LANES {
                                    let a = goose_vector::OrderedF64(f64::from_bits(al[i]));
                                    let b = goose_vector::OrderedF64(f64::from_bits(ar[i]));
                                    flags[i] = u8::from(a != b);
                                }
                            }
                            CmpOp::Lt => {
                                for i in 0..TILE_LANES {
                                    let a = goose_vector::OrderedF64(f64::from_bits(al[i]));
                                    let b = goose_vector::OrderedF64(f64::from_bits(ar[i]));
                                    flags[i] = u8::from(a < b);
                                }
                            }
                            CmpOp::LtEq => {
                                for i in 0..TILE_LANES {
                                    let a = goose_vector::OrderedF64(f64::from_bits(al[i]));
                                    let b = goose_vector::OrderedF64(f64::from_bits(ar[i]));
                                    flags[i] = u8::from(a <= b);
                                }
                            }
                            CmpOp::Gt => {
                                for i in 0..TILE_LANES {
                                    let a = goose_vector::OrderedF64(f64::from_bits(al[i]));
                                    let b = goose_vector::OrderedF64(f64::from_bits(ar[i]));
                                    flags[i] = u8::from(a > b);
                                }
                            }
                            CmpOp::GtEq => {
                                for i in 0..TILE_LANES {
                                    let a = goose_vector::OrderedF64(f64::from_bits(al[i]));
                                    let b = goose_vector::OrderedF64(f64::from_bits(ar[i]));
                                    flags[i] = u8::from(a >= b);
                                }
                            }
                        }
                        bits = pack_bool64(&flags);
                    }
                    LaneType::Wide128 => {}
                }
                regs.lo[d][0] = bits & vmask;
            }
            LaneInst::Cmp128 { dst, op, lhs, rhs } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                let vmask = regs.valid[l] & regs.valid[r] & active_mask;
                regs.valid[d] = vmask;
                let mut bits = 0u64;
                for i in 0..tile_len {
                    let a = Wide128 {
                        lo: regs.lo[l][i],
                        hi: regs.hi[l][i],
                    };
                    let b = Wide128 {
                        lo: regs.lo[r][i],
                        hi: regs.hi[r][i],
                    };
                    let ord = a.cmp_signed(b);
                    let pass = match op {
                        CmpOp::Eq => ord.is_eq(),
                        CmpOp::NotEq => ord.is_ne(),
                        CmpOp::Lt => ord.is_lt(),
                        CmpOp::LtEq => ord.is_le(),
                        CmpOp::Gt => ord.is_gt(),
                        CmpOp::GtEq => ord.is_ge(),
                    };
                    bits |= u64::from(pass) << i;
                }
                regs.lo[d][0] = bits & vmask;
            }
            LaneInst::BitAnd { dst, lhs, rhs } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                regs.valid[d] = regs.valid[l] & regs.valid[r] & active_mask;
                // SAFETY: SSA guarantees `dst != lhs` and `dst != rhs`.
                let (al, ar, dst) = unsafe { reg_bin_refs(&mut regs.lo, d, l, r) };
                for i in 0..TILE_LANES {
                    dst[i] = al[i] & ar[i];
                }
            }
            LaneInst::BitOr { dst, lhs, rhs } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                regs.valid[d] = regs.valid[l] & regs.valid[r] & active_mask;
                // SAFETY: SSA guarantees `dst != lhs` and `dst != rhs`.
                let (al, ar, dst) = unsafe { reg_bin_refs(&mut regs.lo, d, l, r) };
                for i in 0..TILE_LANES {
                    dst[i] = al[i] | ar[i];
                }
            }
            LaneInst::BitXor { dst, lhs, rhs } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                regs.valid[d] = regs.valid[l] & regs.valid[r] & active_mask;
                // SAFETY: SSA guarantees `dst != lhs` and `dst != rhs`.
                let (al, ar, dst) = unsafe { reg_bin_refs(&mut regs.lo, d, l, r) };
                for i in 0..TILE_LANES {
                    dst[i] = al[i] ^ ar[i];
                }
            }
            LaneInst::BitNot { dst, src } => {
                let (d, s) = (dst.0 as usize, src.0 as usize);
                regs.valid[d] = regs.valid[s] & active_mask;
                // SAFETY: SSA guarantees `dst != src`.
                let (src_lo, dst) = unsafe { reg_un_refs(&mut regs.lo, d, s) };
                for i in 0..TILE_LANES {
                    dst[i] = !src_lo[i];
                }
            }
            LaneInst::BoolAnd { dst, lhs, rhs } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                let lv = regs.valid[l];
                let rv = regs.valid[r];
                let lb = regs.lo[l][0];
                let rb = regs.lo[r][0];
                let l_false = lv & !lb;
                let r_false = rv & !rb;
                let both_true = (lv & lb) & (rv & rb);
                regs.valid[d] = (l_false | r_false | both_true) & active_mask;
                regs.lo[d][0] = both_true & active_mask;
            }
            LaneInst::BoolOr { dst, lhs, rhs } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                let lv = regs.valid[l];
                let rv = regs.valid[r];
                let lb = regs.lo[l][0];
                let rb = regs.lo[r][0];
                let l_true = lv & lb;
                let r_true = rv & rb;
                let both_false = (lv & !lb) & (rv & !rb);
                regs.valid[d] = (l_true | r_true | both_false) & active_mask;
                regs.lo[d][0] = (l_true | r_true) & active_mask;
            }
            LaneInst::BoolNot { dst, src } => {
                let (d, s) = (dst.0 as usize, src.0 as usize);
                let sv = regs.valid[s] & active_mask;
                regs.valid[d] = sv;
                regs.lo[d][0] = (!regs.lo[s][0]) & sv;
            }
            LaneInst::Select {
                dst,
                cond,
                then_val,
                else_val,
                ty,
            } => {
                let (d, c, t, e) = (
                    dst.0 as usize,
                    cond.0 as usize,
                    then_val.0 as usize,
                    else_val.0 as usize,
                );
                let take_then = regs.valid[c] & regs.lo[c][0] & active_mask;
                let take_else = (!take_then) & active_mask;
                regs.valid[d] = (take_then & regs.valid[t]) | (take_else & regs.valid[e]);
                if ty == LaneType::Bool {
                    regs.lo[d][0] = (take_then & regs.lo[t][0]) | (take_else & regs.lo[e][0]);
                } else {
                    // SAFETY: SSA guarantees `dst != then_val` and `dst != else_val`.
                    let (tl, el, dl) = unsafe { reg_bin_refs(&mut regs.lo, d, t, e) };
                    for i in 0..TILE_LANES {
                        let mask = 0u64.wrapping_sub((take_then >> i) & 1);
                        dl[i] = (tl[i] & mask) | (el[i] & !mask);
                    }
                    if ty == LaneType::Wide128 {
                        // SAFETY: SSA guarantees `dst != then_val` and `dst != else_val`.
                        let (th, eh, dh) = unsafe { reg_bin_refs(&mut regs.hi, d, t, e) };
                        for i in 0..TILE_LANES {
                            let mask = 0i64.wrapping_sub(((take_then >> i) & 1) as i64);
                            dh[i] = (th[i] & mask) | (eh[i] & !mask);
                        }
                    }
                }
            }
            LaneInst::ValidAnd { dst, lhs, rhs } => {
                let (d, l, r) = (dst.0 as usize, lhs.0 as usize, rhs.0 as usize);
                regs.valid[d] = regs.valid[l] & regs.valid[r] & active_mask;
                for i in 0..tile_len {
                    let lo_v = regs.lo[l][i];
                    let hi_v = regs.hi[l][i];
                    regs.lo[d][i] = lo_v;
                    regs.hi[d][i] = hi_v;
                }
            }
            LaneInst::IsNull { dst, src, negated } => {
                let (d, s) = (dst.0 as usize, src.0 as usize);
                let mask = tile_mask_for_len(tile_len) & active_mask;
                regs.valid[d] = mask;
                regs.lo[d][0] = if negated {
                    regs.valid[s] & mask
                } else {
                    (!regs.valid[s]) & mask
                };
            }
            LaneInst::Cast64 {
                dst,
                src,
                from,
                to,
                try_cast,
            } => {
                let (d, s) = (dst.0 as usize, src.0 as usize);
                let mut vmask = regs.valid[s] & active_mask;
                for i in 0..tile_len {
                    let ok = match (from, to) {
                        (LaneType::I64, LaneType::F64) => {
                            regs.lo[d][i] = (regs.lo[s][i] as i64 as f64).to_bits();
                            true
                        }
                        (LaneType::U64, LaneType::F64) => {
                            regs.lo[d][i] = (regs.lo[s][i] as f64).to_bits();
                            true
                        }
                        (LaneType::I64, LaneType::U64) => {
                            let v = regs.lo[s][i] as i64;
                            if v < 0 {
                                regs.lo[d][i] = 0;
                                false
                            } else {
                                regs.lo[d][i] = v as u64;
                                true
                            }
                        }
                        (LaneType::U64, LaneType::I64) => {
                            let v = regs.lo[s][i];
                            if v > i64::MAX as u64 {
                                regs.lo[d][i] = 0;
                                false
                            } else {
                                regs.lo[d][i] = v;
                                true
                            }
                        }
                        (LaneType::F64, LaneType::I64) => {
                            let f = f64::from_bits(regs.lo[s][i]);
                            if !f.is_finite() || f < (i64::MIN as f64) || f >= 9223372036854775808.0
                            {
                                regs.lo[d][i] = 0;
                                false
                            } else {
                                regs.lo[d][i] = (f.round() as i64) as u64;
                                true
                            }
                        }
                        _ => {
                            regs.lo[d][i] = regs.lo[s][i];
                            true
                        }
                    };
                    if !ok {
                        if try_cast {
                            vmask &= !(1u64 << i);
                        } else {
                            record_err(
                                &mut err_mask,
                                &mut err_kind,
                                i,
                                vmask,
                                KernelErrorKind::InvalidCast,
                            );
                        }
                    }
                }
                regs.valid[d] = vmask;
            }
            LaneInst::Widen64To128 {
                dst,
                src,
                signed,
                scale_pow10,
            } => {
                let (d, s) = (dst.0 as usize, src.0 as usize);
                let vmask = regs.valid[s] & active_mask;
                regs.valid[d] = vmask;
                if scale_pow10 == 0 {
                    if signed {
                        for i in 0..tile_len {
                            let v = regs.lo[s][i] as i64;
                            regs.lo[d][i] = v as u64;
                            regs.hi[d][i] = v >> 63;
                        }
                    } else {
                        for i in 0..tile_len {
                            regs.lo[d][i] = regs.lo[s][i];
                            regs.hi[d][i] = 0;
                        }
                    }
                } else {
                    for i in 0..tile_len {
                        let base = if signed {
                            i128::from(regs.lo[s][i] as i64)
                        } else {
                            i128::from(regs.lo[s][i])
                        };
                        match rescale_i128(base, i16::from(scale_pow10)) {
                            Some(v) => {
                                let w = Wide128::from_i128(v);
                                regs.lo[d][i] = w.lo;
                                regs.hi[d][i] = w.hi;
                            }
                            None => {
                                regs.lo[d][i] = 0;
                                regs.hi[d][i] = 0;
                                record_err(
                                    &mut err_mask,
                                    &mut err_kind,
                                    i,
                                    vmask,
                                    KernelErrorKind::DecimalOverflow,
                                );
                            }
                        }
                    }
                }
            }
            LaneInst::Narrow128To64 {
                dst,
                src,
                to,
                decimal_scale,
                try_cast,
            } => {
                let (d, s) = (dst.0 as usize, src.0 as usize);
                let mut vmask = regs.valid[s] & active_mask;
                let divisor = if to == LaneType::F64 {
                    10f64.powi(i32::from(decimal_scale))
                } else {
                    1.0
                };
                for i in 0..tile_len {
                    let v = Wide128 {
                        lo: regs.lo[s][i],
                        hi: regs.hi[s][i],
                    }
                    .to_i128();
                    let ok = match to {
                        LaneType::I64 => match i64::try_from(v) {
                            Ok(n) => {
                                regs.lo[d][i] = n as u64;
                                true
                            }
                            Err(_) => {
                                regs.lo[d][i] = 0;
                                false
                            }
                        },
                        LaneType::U64 => match u64::try_from(v) {
                            Ok(n) => {
                                regs.lo[d][i] = n;
                                true
                            }
                            Err(_) => {
                                regs.lo[d][i] = 0;
                                false
                            }
                        },
                        LaneType::F64 => {
                            regs.lo[d][i] = ((v as f64) / divisor).to_bits();
                            true
                        }
                        _ => {
                            regs.lo[d][i] = v as u64;
                            true
                        }
                    };
                    if !ok {
                        if try_cast {
                            vmask &= !(1u64 << i);
                        } else {
                            record_err(
                                &mut err_mask,
                                &mut err_kind,
                                i,
                                vmask,
                                KernelErrorKind::Overflow,
                            );
                        }
                    }
                }
                regs.valid[d] = vmask;
            }
            LaneInst::PackKey64 {
                dst,
                parts,
                shifts,
                payload_masks,
                null_bits,
                is_float,
                count,
            } => {
                let d = dst.0 as usize;
                regs.valid[d] = if count == 1 && null_bits[0] == 0 {
                    regs.valid[parts[0].0 as usize] & active_mask
                } else {
                    active_mask
                };
                regs.lo[d][..tile_len].fill(0);
                for p in 0..(count as usize) {
                    let src_r = parts[p].0 as usize;
                    let sv = regs.valid[src_r];
                    let shift = shifts[p];
                    let pmask = payload_masks[p];
                    let nbit = null_bits[p];
                    let fmode = is_float[p];
                    let is_bool_reg = program.reg_types[src_r] == LaneType::Bool;
                    if is_bool_reg {
                        let bbits = regs.lo[src_r][0];
                        for (i, dst_slot) in regs.lo[d][..tile_len].iter_mut().enumerate() {
                            if ((sv >> i) & 1) != 0 {
                                let v = ((bbits >> i) & 1) | nbit;
                                *dst_slot |= v << shift;
                            }
                        }
                    } else if (sv & active_mask) == active_mask && fmode == 0 {
                        let src_lanes = regs.lo[src_r];
                        for (dst_slot, &src_val) in regs.lo[d][..tile_len]
                            .iter_mut()
                            .zip(&src_lanes[..tile_len])
                        {
                            let v = (src_val & pmask) | nbit;
                            *dst_slot |= v << shift;
                        }
                    } else {
                        let src_lanes = regs.lo[src_r];
                        for (i, (dst_slot, &src_val)) in regs.lo[d][..tile_len]
                            .iter_mut()
                            .zip(&src_lanes[..tile_len])
                            .enumerate()
                        {
                            if ((sv >> i) & 1) != 0 {
                                let raw = match fmode {
                                    1 => u64::from(canonical_f32_bits(
                                        f64::from_bits(src_val) as f32
                                    )),
                                    2 => canonical_f64_bits(f64::from_bits(src_val)),
                                    _ => src_val,
                                };
                                let v = (raw & pmask) | nbit;
                                *dst_slot |= v << shift;
                            }
                        }
                    }
                }
            }
            LaneInst::PackKey128 {
                dst,
                lo_reg,
                hi_reg,
            } => {
                let (d, l, h) = (dst.0 as usize, lo_reg.0 as usize, hi_reg.0 as usize);
                regs.valid[d] = active_mask;
                for i in 0..tile_len {
                    regs.lo[d][i] = regs.lo[l][i];
                    regs.hi[d][i] = regs.lo[h][i] as i64;
                }
            }
            LaneInst::HashMix64 {
                dst,
                src,
                src_is_128,
                seed,
            } => {
                let (d, s) = (dst.0 as usize, src.0 as usize);
                regs.valid[d] = active_mask;
                if src_is_128 {
                    for i in 0..tile_len {
                        let w = Wide128 {
                            lo: regs.lo[s][i],
                            hi: regs.hi[s][i],
                        };
                        regs.lo[d][i] = hash_mix128(w, seed);
                    }
                } else {
                    for i in 0..tile_len {
                        regs.lo[d][i] = hash_mix64(regs.lo[s][i], seed);
                    }
                }
            }
            LaneInst::StoreCol { out_idx, src, ty } => {
                let s = src.0 as usize;
                let out = &mut outs[out_idx as usize];
                let vmask = regs.valid[s] & active_mask;
                // SAFETY: Caller guarantees `out` buffers cover `base_idx..base_idx+tile_len`.
                unsafe {
                    store_col_tile(out, ty, base_idx, tile_len, &regs.lo[s], &regs.hi[s], vmask);
                }
            }
            LaneInst::EmitMask { src } => {
                let s = src.0 as usize;
                active_mask &= regs.valid[s] & regs.lo[s][0];
                if active_mask == 0 && mask_sp == 0 {
                    break;
                }
            }
            LaneInst::PushMask { src, mode } => {
                assert!(mask_sp < MAX_MASK_STACK, "LaneProgram mask stack overflow");
                mask_stack[mask_sp] = active_mask;
                mask_sp += 1;
                let s = src.0 as usize;
                let sv = regs.valid[s];
                let sb = regs.lo[s][0];
                active_mask &= match mode {
                    MaskPushMode::TrueOnly => sv & sb,
                    MaskPushMode::NotTrue => !(sv & sb),
                    MaskPushMode::NotFalse => !(sv & !sb),
                };
            }
            LaneInst::PopMask => {
                assert!(mask_sp > 0, "LaneProgram mask stack underflow");
                mask_sp -= 1;
                active_mask = mask_stack[mask_sp];
            }
        }
    }

    TileOutcome {
        active_mask,
        error_mask: err_mask,
        error_kind: err_kind,
    }
}

#[inline(always)]
fn rescale_i128(value: i128, shift: i16) -> Option<i128> {
    if shift == 0 {
        return Some(value);
    }
    if shift > 0 {
        if shift > 38 {
            return (value == 0).then_some(0);
        }
        let factor = pow10_u128(shift as u8) as i128;
        value.checked_mul(factor)
    } else {
        let down = (-shift) as u16;
        if down > 38 {
            return Some(0);
        }
        let divisor = pow10_u128(down as u8) as i128;
        let rem = value % divisor;
        let round_up = rem.unsigned_abs() >= (divisor as u128) / 2;
        Some(value / divisor + if round_up { value.signum() } else { 0 })
    }
}

#[inline(always)]
fn is_tile_narrow64(lo: &[u64; TILE_LANES], hi: &[i64; TILE_LANES], tile_len: usize) -> bool {
    let mut diff = 0i64;
    for i in 0..tile_len {
        diff |= hi[i] ^ ((lo[i] as i64) >> 63);
    }
    diff == 0
}

#[expect(
    clippy::too_many_arguments,
    reason = "Tile column loader takes raw span, selection, and separate register-file lanes without allocating a parameter struct"
)]
#[inline]
unsafe fn load_col_tile(
    span: &ColumnSpan,
    ty: LaneType,
    sel: Option<&[u32]>,
    base_idx: usize,
    tile_len: usize,
    active_mask: u64,
    dst_lo: &mut [u64; TILE_LANES],
    dst_hi: &mut [i64; TILE_LANES],
    dst_valid: &mut u64,
) {
    let full_mask = tile_mask_for_len(tile_len) & active_mask;
    if span.is_all_null() {
        *dst_valid = 0;
        dst_lo[0] = 0;
        return;
    }
    let Some(kind) = span.kind_enum() else {
        *dst_valid = 0;
        return;
    };

    if span.is_constant() {
        *dst_valid = full_mask;
        // SAFETY: Constant spans point to an initialized 16-byte `[u64; 2]` slot.
        let slot = unsafe { &*(span.data as *const [u64; 2]) };
        match ty {
            LaneType::Bool => {
                dst_lo[0] = if slot[0] != 0 { full_mask } else { 0 };
            }
            LaneType::Wide128 => {
                let (lo, hi) = if kind == ColumnKind::Decimal128 {
                    (slot[0], slot[1] as i64)
                } else {
                    let v = slot[0] as i64;
                    (v as u64, v >> 63)
                };
                dst_lo[..tile_len].fill(lo);
                dst_hi[..tile_len].fill(hi);
            }
            LaneType::F64 => {
                let bits = if kind == ColumnKind::Float32 {
                    (f32::from_bits(slot[0] as u32) as f64).to_bits()
                } else {
                    slot[0]
                };
                dst_lo[..tile_len].fill(bits);
            }
            LaneType::I64 | LaneType::U64 => {
                dst_lo[..tile_len].fill(slot[0]);
            }
        }
        return;
    }

    // Load validity bitmap for this tile.
    let vmask = if span.valid_bits.is_null() {
        full_mask
    } else if let Some(indices) = sel {
        let mut m = 0u64;
        for i in 0..tile_len {
            let row = indices[base_idx + i] as usize;
            // SAFETY: `row < span.len` and `valid_bits` has `ceil(span.len / 64)` words.
            let w = unsafe { *span.valid_bits.add(row >> 6) };
            m |= ((w >> (row & 63)) & 1) << i;
        }
        m & full_mask
    } else {
        debug_assert!(base_idx.is_multiple_of(64));
        // SAFETY: `base_idx >> 6` is within the aligned bitmap word array.
        let w = unsafe { *span.valid_bits.add(base_idx >> 6) };
        w & full_mask
    };
    *dst_valid = vmask;

    if kind == ColumnKind::Bool {
        let words = span.data as *const u64;
        if let Some(indices) = sel {
            let mut bits = 0u64;
            for i in 0..tile_len {
                let row = indices[base_idx + i] as usize;
                // SAFETY: `row < span.len`.
                let w = unsafe { *words.add(row >> 6) };
                bits |= ((w >> (row & 63)) & 1) << i;
            }
            dst_lo[0] = bits & vmask;
        } else {
            // SAFETY: `base_idx >> 6` is in bounds for dense word-aligned tile loads.
            let w = unsafe { *words.add(base_idx >> 6) };
            dst_lo[0] = w & vmask;
        }
        return;
    }

    if span.is_dictionary() {
        let idx_ptr = span.data as *const u32;
        macro_rules! load_dict_typed {
            ($src_ty:ty, |$v:ident| $conv_lo:expr) => {{
                let val_ptr = span.aux as *const $src_ty;
                if let Some(indices) = sel {
                    for i in 0..tile_len {
                        let row = indices[base_idx + i] as usize;
                        // SAFETY: Caller guarantees `row < span.len` and `code < span.aux_len`.
                        let code = unsafe { *idx_ptr.add(row) } as usize;
                        let $v = unsafe { *val_ptr.add(code) };
                        dst_lo[i] = $conv_lo;
                    }
                } else {
                    // SAFETY: Caller guarantees `base_idx + tile_len <= span.len`.
                    let codes =
                        unsafe { std::slice::from_raw_parts(idx_ptr.add(base_idx), tile_len) };
                    for (i, &code) in codes.iter().enumerate() {
                        // SAFETY: `HostBatchView` verified `code < span.aux_len`.
                        let $v = unsafe { *val_ptr.add(code as usize) };
                        dst_lo[i] = $conv_lo;
                    }
                }
            }};
        }
        match (kind, ty) {
            (ColumnKind::Int8, LaneType::I64) => load_dict_typed!(i8, |v| (v as i64) as u64),
            (ColumnKind::Int16, LaneType::I64) => load_dict_typed!(i16, |v| (v as i64) as u64),
            (ColumnKind::Int32 | ColumnKind::Date32, LaneType::I64) => {
                load_dict_typed!(i32, |v| (v as i64) as u64)
            }
            (
                ColumnKind::Int64 | ColumnKind::TimestampMicros | ColumnKind::Decimal64,
                LaneType::I64,
            ) => load_dict_typed!(i64, |v| v as u64),
            (ColumnKind::UInt8, LaneType::U64) => load_dict_typed!(u8, |v| u64::from(v)),
            (ColumnKind::UInt16, LaneType::U64) => load_dict_typed!(u16, |v| u64::from(v)),
            (ColumnKind::UInt32, LaneType::U64) => load_dict_typed!(u32, |v| u64::from(v)),
            (ColumnKind::UInt64, LaneType::U64) => load_dict_typed!(u64, |v| v),
            (ColumnKind::Float32, LaneType::F64) => {
                load_dict_typed!(f32, |v| (v as f64).to_bits())
            }
            (ColumnKind::Float64, LaneType::F64) => load_dict_typed!(u64, |v| v),
            (ColumnKind::Decimal64 | ColumnKind::Int64, LaneType::Wide128) => {
                let val_ptr = span.aux as *const i64;
                if let Some(indices) = sel {
                    for i in 0..tile_len {
                        let row = indices[base_idx + i] as usize;
                        // SAFETY: `row < span.len` and `code < span.aux_len`.
                        let code = unsafe { *idx_ptr.add(row) } as usize;
                        let v = unsafe { *val_ptr.add(code) };
                        dst_lo[i] = v as u64;
                        dst_hi[i] = v >> 63;
                    }
                } else {
                    // SAFETY: `base_idx + tile_len <= span.len`.
                    let codes =
                        unsafe { std::slice::from_raw_parts(idx_ptr.add(base_idx), tile_len) };
                    for (i, &code) in codes.iter().enumerate() {
                        // SAFETY: `HostBatchView` verified `code < span.aux_len`.
                        let v = unsafe { *val_ptr.add(code as usize) };
                        dst_lo[i] = v as u64;
                        dst_hi[i] = v >> 63;
                    }
                }
            }
            (ColumnKind::Decimal128, LaneType::Wide128) => {
                let val_ptr = span.aux as *const i128;
                if let Some(indices) = sel {
                    for i in 0..tile_len {
                        let row = indices[base_idx + i] as usize;
                        // SAFETY: `row < span.len` and `code < span.aux_len`.
                        let code = unsafe { *idx_ptr.add(row) } as usize;
                        let w = Wide128::from_i128(unsafe { *val_ptr.add(code) });
                        dst_lo[i] = w.lo;
                        dst_hi[i] = w.hi;
                    }
                } else {
                    // SAFETY: `base_idx + tile_len <= span.len`.
                    let codes =
                        unsafe { std::slice::from_raw_parts(idx_ptr.add(base_idx), tile_len) };
                    for (i, &code) in codes.iter().enumerate() {
                        // SAFETY: `HostBatchView` verified `code < span.aux_len`.
                        let w = Wide128::from_i128(unsafe { *val_ptr.add(code as usize) });
                        dst_lo[i] = w.lo;
                        dst_hi[i] = w.hi;
                    }
                }
            }
            (ColumnKind::Decimal128, LaneType::I64) => {
                let val_ptr = span.aux as *const i128;
                if let Some(indices) = sel {
                    for i in 0..tile_len {
                        let row = indices[base_idx + i] as usize;
                        // SAFETY: `row < span.len` and `code < span.aux_len`.
                        let code = unsafe { *idx_ptr.add(row) } as usize;
                        dst_lo[i] = (unsafe { *val_ptr.add(code) } as i64) as u64;
                    }
                } else {
                    // SAFETY: `base_idx + tile_len <= span.len`.
                    let codes =
                        unsafe { std::slice::from_raw_parts(idx_ptr.add(base_idx), tile_len) };
                    for (i, &code) in codes.iter().enumerate() {
                        // SAFETY: `HostBatchView` verified `code < span.aux_len`.
                        dst_lo[i] = (unsafe { *val_ptr.add(code as usize) } as i64) as u64;
                    }
                }
            }
            _ => {}
        }
        return;
    }

    macro_rules! load_typed {
        ($src_ty:ty, |$v:ident| $conv_lo:expr) => {{
            let base_ptr = span.data as *const $src_ty;
            if let Some(indices) = sel {
                for i in 0..tile_len {
                    let row = indices[base_idx + i] as usize;
                    // SAFETY: Caller guarantees `row < span.len`.
                    let $v = unsafe { *base_ptr.add(row) };
                    dst_lo[i] = $conv_lo;
                }
            } else {
                // SAFETY: Caller guarantees `base_idx + tile_len <= span.len`.
                let slice = unsafe { std::slice::from_raw_parts(base_ptr.add(base_idx), tile_len) };
                for (i, &$v) in slice.iter().enumerate() {
                    dst_lo[i] = $conv_lo;
                }
            }
        }};
    }

    match (kind, ty) {
        (ColumnKind::Int8, LaneType::I64) => load_typed!(i8, |v| (v as i64) as u64),
        (ColumnKind::Int16, LaneType::I64) => load_typed!(i16, |v| (v as i64) as u64),
        (ColumnKind::Int32 | ColumnKind::Date32, LaneType::I64) => {
            load_typed!(i32, |v| (v as i64) as u64)
        }
        (
            ColumnKind::Int64 | ColumnKind::TimestampMicros | ColumnKind::Decimal64,
            LaneType::I64,
        )
        | (ColumnKind::UInt64, LaneType::U64)
        | (ColumnKind::Float64, LaneType::F64) => {
            let base_ptr = span.data as *const u64;
            if let Some(indices) = sel {
                for i in 0..tile_len {
                    let row = indices[base_idx + i] as usize;
                    // SAFETY: Caller guarantees `row < span.len`.
                    dst_lo[i] = unsafe { *base_ptr.add(row) };
                }
            } else if tile_len == TILE_LANES {
                // SAFETY: Caller guarantees `base_idx + TILE_LANES <= span.len`.
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        base_ptr.add(base_idx),
                        dst_lo.as_mut_ptr(),
                        TILE_LANES,
                    );
                }
            } else {
                // SAFETY: Caller guarantees `base_idx + tile_len <= span.len`.
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        base_ptr.add(base_idx),
                        dst_lo.as_mut_ptr(),
                        tile_len,
                    );
                }
            }
        }
        (ColumnKind::UInt8, LaneType::U64) => load_typed!(u8, |v| u64::from(v)),
        (ColumnKind::UInt16, LaneType::U64) => load_typed!(u16, |v| u64::from(v)),
        (ColumnKind::UInt32, LaneType::U64) => load_typed!(u32, |v| u64::from(v)),
        (ColumnKind::Float32, LaneType::F64) => load_typed!(f32, |v| (v as f64).to_bits()),
        (ColumnKind::Decimal64 | ColumnKind::Int64, LaneType::Wide128) => {
            let base_ptr = span.data as *const i64;
            if let Some(indices) = sel {
                for i in 0..tile_len {
                    let row = indices[base_idx + i] as usize;
                    // SAFETY: Caller guarantees `row < span.len`.
                    let v = unsafe { *base_ptr.add(row) };
                    dst_lo[i] = v as u64;
                    dst_hi[i] = v >> 63;
                }
            } else {
                // SAFETY: Caller guarantees `base_idx + tile_len <= span.len`.
                let slice = unsafe { std::slice::from_raw_parts(base_ptr.add(base_idx), tile_len) };
                for (i, &v) in slice.iter().enumerate() {
                    dst_lo[i] = v as u64;
                    dst_hi[i] = v >> 63;
                }
            }
        }
        (ColumnKind::Decimal128, LaneType::Wide128) => {
            let base_ptr = span.data as *const i128;
            if let Some(indices) = sel {
                for i in 0..tile_len {
                    let row = indices[base_idx + i] as usize;
                    // SAFETY: Caller guarantees `row < span.len`.
                    let w = Wide128::from_i128(unsafe { *base_ptr.add(row) });
                    dst_lo[i] = w.lo;
                    dst_hi[i] = w.hi;
                }
            } else {
                // SAFETY: Caller guarantees `base_idx + tile_len <= span.len`.
                let slice = unsafe { std::slice::from_raw_parts(base_ptr.add(base_idx), tile_len) };
                for (i, &v) in slice.iter().enumerate() {
                    let w = Wide128::from_i128(v);
                    dst_lo[i] = w.lo;
                    dst_hi[i] = w.hi;
                }
            }
        }
        (ColumnKind::Decimal128, LaneType::I64) => {
            let base_ptr = span.data as *const i128;
            if let Some(indices) = sel {
                for i in 0..tile_len {
                    let row = indices[base_idx + i] as usize;
                    // SAFETY: Caller guarantees `row < span.len`.
                    dst_lo[i] = (unsafe { *base_ptr.add(row) } as i64) as u64;
                }
            } else {
                // SAFETY: Caller guarantees `base_idx + tile_len <= span.len`.
                let slice = unsafe { std::slice::from_raw_parts(base_ptr.add(base_idx), tile_len) };
                for (i, &v) in slice.iter().enumerate() {
                    dst_lo[i] = (v as i64) as u64;
                }
            }
        }
        _ => {}
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Tile inline-string packer takes raw span, selection, output lanes, and error state directly"
)]
#[inline]
unsafe fn load_str_pack64_tile(
    span: &ColumnSpan,
    max_bytes: u8,
    sel: Option<&[u32]>,
    base_idx: usize,
    tile_len: usize,
    active_mask: u64,
    dst_lo: &mut [u64; TILE_LANES],
    dst_valid: &mut u64,
    err_mask: &mut u64,
    err_kind: &mut KernelErrorKind,
) {
    assert!(
        max_bytes <= 12,
        "LoadStrPack64 max_bytes ({max_bytes}) exceeds StringView inline capacity (12)"
    );
    let full_mask = tile_mask_for_len(tile_len) & active_mask;
    if span.is_all_null() {
        *dst_valid = 0;
        dst_lo[..tile_len].fill(0);
        return;
    }
    let sv = span.as_string_view();
    let vmask = if span.is_constant() || span.valid_bits.is_null() {
        full_mask
    } else if let Some(indices) = sel {
        let mut m = 0u64;
        for i in 0..tile_len {
            let row = indices[base_idx + i] as usize;
            // SAFETY: `row < span.len`.
            let w = unsafe { *span.valid_bits.add(row >> 6) };
            m |= ((w >> (row & 63)) & 1) << i;
        }
        m & full_mask
    } else {
        // SAFETY: `base_idx >> 6` is in bounds for dense tile loads.
        let w = unsafe { *span.valid_bits.add(base_idx >> 6) };
        w & full_mask
    };
    *dst_valid = vmask;

    let encode_view = |view: &StringView,
                       lane: usize,
                       vmask: u64,
                       err_mask: &mut u64,
                       err_kind: &mut KernelErrorKind|
     -> u64 {
        if ((vmask >> lane) & 1) == 0 {
            return 0;
        }
        let slen = view.len as usize;
        if slen > max_bytes as usize {
            record_err(
                err_mask,
                err_kind,
                lane,
                vmask,
                KernelErrorKind::InlineStringTooLong,
            );
            return 0;
        }
        // Inline bytes reside at bytes `[4..4+slen]` of `#[repr(C)] StringView`.
        let p = (view as *const StringView as *const u8).wrapping_add(4);
        // SAFETY: `slen <= max_bytes <= 7 <= StringView::INLINE_MAX`.
        let bytes = unsafe { std::slice::from_raw_parts(p, slen) };
        KeyPackLayout::encode_inline_str(bytes, max_bytes).unwrap_or(0)
    };

    if span.is_constant() {
        if vmask == 0 {
            dst_lo[..tile_len].fill(0);
            return;
        }
        // SAFETY: Constant string spans point to a valid `StringView`.
        let view = unsafe { &*sv.views_ptr };
        let slen = view.len as usize;
        if slen > max_bytes as usize {
            *err_mask |= vmask;
            if *err_kind == KernelErrorKind::None {
                *err_kind = KernelErrorKind::InlineStringTooLong;
            }
            dst_lo[..tile_len].fill(0);
            return;
        }
        let p = (view as *const StringView as *const u8).wrapping_add(4);
        // SAFETY: `slen <= max_bytes <= 12 == StringView::INLINE_MAX`.
        let bytes = unsafe { std::slice::from_raw_parts(p, slen) };
        let packed = KeyPackLayout::encode_inline_str(bytes, max_bytes).unwrap_or(0);
        dst_lo[..tile_len].fill(packed);
        return;
    }

    if span.is_dictionary() {
        let idx_ptr = span.data as *const u32;
        let dict_views = span.aux as *const StringView;
        let dict_len = span.aux_len as usize;
        if dict_len <= 16 && vmask == full_mask {
            let mut packed_dict = [0u64; 16];
            let mut all_inline_ok = true;
            for (c, slot) in packed_dict.iter_mut().enumerate().take(dict_len) {
                // SAFETY: `c < dict_len == span.aux_len`.
                let view = unsafe { &*dict_views.add(c) };
                let slen = view.len as usize;
                if slen > max_bytes as usize {
                    all_inline_ok = false;
                    break;
                }
                let p = (view as *const StringView as *const u8).wrapping_add(4);
                // SAFETY: `slen <= max_bytes <= 7 <= StringView::INLINE_MAX`.
                let bytes = unsafe { std::slice::from_raw_parts(p, slen) };
                *slot = KeyPackLayout::encode_inline_str(bytes, max_bytes).unwrap_or(0);
            }
            if all_inline_ok {
                if let Some(indices) = sel {
                    for i in 0..tile_len {
                        let row = indices[base_idx + i] as usize;
                        // SAFETY: `row < span.len` and `code < span.aux_len`.
                        let code = unsafe { *idx_ptr.add(row) } as usize;
                        dst_lo[i] = packed_dict[code];
                    }
                } else {
                    // SAFETY: `base_idx + tile_len <= span.len`.
                    let codes =
                        unsafe { std::slice::from_raw_parts(idx_ptr.add(base_idx), tile_len) };
                    for (i, &code) in codes.iter().enumerate() {
                        dst_lo[i] = packed_dict[code as usize];
                    }
                }
                return;
            }
        }
        if let Some(indices) = sel {
            for i in 0..tile_len {
                let row = indices[base_idx + i] as usize;
                // SAFETY: `row < span.len` and `code < span.aux_len`.
                let code = unsafe { *idx_ptr.add(row) } as usize;
                let view = unsafe { &*dict_views.add(code) };
                dst_lo[i] = encode_view(view, i, vmask, err_mask, err_kind);
            }
        } else {
            // SAFETY: `base_idx + tile_len <= span.len`.
            let codes = unsafe { std::slice::from_raw_parts(idx_ptr.add(base_idx), tile_len) };
            for (i, &code) in codes.iter().enumerate() {
                // SAFETY: `HostBatchView` verified `code < span.aux_len`.
                let view = unsafe { &*dict_views.add(code as usize) };
                dst_lo[i] = encode_view(view, i, vmask, err_mask, err_kind);
            }
        }
        return;
    }

    if let Some(indices) = sel {
        for i in 0..tile_len {
            let row = indices[base_idx + i] as usize;
            // SAFETY: Caller guarantees `row < span.len`.
            let view = unsafe { &*sv.views_ptr.add(row) };
            dst_lo[i] = encode_view(view, i, vmask, err_mask, err_kind);
        }
    } else {
        // SAFETY: Caller guarantees `base_idx + tile_len <= span.len`.
        let views = unsafe { std::slice::from_raw_parts(sv.views_ptr.add(base_idx), tile_len) };
        for (i, view) in views.iter().enumerate() {
            dst_lo[i] = encode_view(view, i, vmask, err_mask, err_kind);
        }
    }
}

#[inline]
unsafe fn store_col_tile(
    out: &mut MutColumnSpan,
    ty: LaneType,
    base_idx: usize,
    tile_len: usize,
    src_lo: &[u64; TILE_LANES],
    src_hi: &[i64; TILE_LANES],
    valid_mask: u64,
) {
    if !out.valid_bits.is_null() {
        debug_assert!(base_idx.is_multiple_of(64));
        // SAFETY: Caller guarantees `valid_bits` has room for `base_idx >> 6`.
        unsafe {
            *out.valid_bits.add(base_idx >> 6) = valid_mask;
        }
    }
    if out.data.is_null() {
        return;
    }
    match ty {
        LaneType::Bool => {
            debug_assert!(base_idx.is_multiple_of(64));
            let words = out.data as *mut u64;
            // SAFETY: Caller guarantees `words` has room for `base_idx >> 6`.
            unsafe {
                *words.add(base_idx >> 6) = src_lo[0] & valid_mask;
            }
        }
        LaneType::I64 | LaneType::U64 | LaneType::F64 => {
            let ptr = (out.data as *mut u64).wrapping_add(base_idx);
            // SAFETY: Caller guarantees `base_idx + tile_len <= out.len`.
            unsafe {
                std::ptr::copy_nonoverlapping(src_lo.as_ptr(), ptr, tile_len);
            }
        }
        LaneType::Wide128 => {
            let ptr = (out.data as *mut Wide128).wrapping_add(base_idx);
            for i in 0..tile_len {
                // SAFETY: Caller guarantees `base_idx + tile_len <= out.len`.
                unsafe {
                    *ptr.add(i) = Wide128 {
                        lo: src_lo[i],
                        hi: src_hi[i],
                    };
                }
            }
        }
    }
}

/// Runs a `LaneProgram` across an entire batch, writing `StoreCol` outputs and
/// returning the total count of surviving rows (via `EmitMask`), recording any
/// lane errors into `err_bits`.
///
/// # Safety
/// All column pointers in `cols`, `outs`, `sel`, and `err_bits` must be valid for `n` rows.
pub unsafe fn run_program_batch(
    program: &LaneProgram,
    cols: &[ColumnSpan],
    outs: &mut [MutColumnSpan],
    sel: Option<&[u32]>,
    n: u32,
    err_bits: *mut u64,
    regs: &mut TileRegisterFile,
) -> (u32, KernelErrorKind) {
    regs.ensure_regs(program.num_regs());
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

/// Reference C-ABI specialized kernel matching [`FusedKernelFn`] for computing
/// `outs[0] = cols[0] * cols[1]` (`Wide128` decimal product, as in TPC-H Q06)
/// with zero Rust exceptions and bitmask error reporting.
///
/// # Safety
/// `cols` must point to at least 2 valid `ColumnSpan`s (`Decimal64` or `Decimal128`),
/// `outs` must point to at least 1 `MutColumnSpan` (`Wide128` buffer of length `>= n`),
/// and `err_bits` must be null or point to at least `ceil(n / 64)` `u64` words.
pub unsafe extern "C" fn cabi_fused_decimal_mul_kernel(
    cols: *const ColumnSpan,
    outs: *mut MutColumnSpan,
    sel: *const u32,
    n: u32,
    err_bits: *mut u64,
) -> u32 {
    if n == 0 || cols.is_null() || outs.is_null() {
        return 0;
    }
    // SAFETY: Caller guarantees `cols` has 2 elements and `outs` has 1 element.
    let c0 = unsafe { &*cols };
    let c1 = unsafe { &*cols.add(1) };
    let out = unsafe { &mut *outs };
    let sel_slice = if sel.is_null() {
        None
    } else {
        // SAFETY: Caller guarantees `sel` has `n` elements when non-null.
        Some(unsafe { std::slice::from_raw_parts(sel, n as usize) })
    };
    let program = LaneProgram {
        insts: vec![
            LaneInst::LoadCol {
                dst: Reg(0),
                col_idx: 0,
                ty: LaneType::Wide128,
            },
            LaneInst::LoadCol {
                dst: Reg(1),
                col_idx: 1,
                ty: LaneType::Wide128,
            },
            LaneInst::Mul128 {
                dst: Reg(2),
                lhs: Reg(0),
                rhs: Reg(1),
                scale_shift: 0,
                max_precision: 38,
            },
            LaneInst::StoreCol {
                out_idx: 0,
                src: Reg(2),
                ty: LaneType::Wide128,
            },
        ],
        reg_types: vec![LaneType::Wide128, LaneType::Wide128, LaneType::Wide128],
        used_cols: vec![true, true],
        num_outputs: 1,
    };
    let mut regs = TileRegisterFile::for_program(&program);
    let cols_arr = [*c0, *c1];
    let mut outs_arr = [*out];
    // SAFETY: Forwarded from caller's C-ABI preconditions.
    let (count, _) = unsafe {
        run_program_batch(
            &program,
            &cols_arr,
            &mut outs_arr,
            sel_slice,
            n,
            err_bits,
            &mut regs,
        )
    };
    count
}

// Verify `cabi_fused_decimal_mul_kernel` matches the exact C-ABI function pointer contract.
const _: FusedKernelFn = cabi_fused_decimal_mul_kernel;

/// Typed SSA value emitted by [`LaneLowerer`], preserving logical `DataType` alongside register ID.
#[derive(Clone, Debug)]
pub struct LoweredVal {
    pub reg: Reg,
    pub lane_ty: LaneType,
    pub data_type: DataType,
}

/// Lowers `Filter* -> Project* -> (GroupExprs, AggArgExprs)` from `goose_ir::Expr` into
/// a single deduplicated [`LaneProgram`] with automatic CSE.
#[derive(Clone)]
pub struct LaneLowerer {
    insts: Vec<LaneInst>,
    reg_types: Vec<LaneType>,
    used_cols: Vec<bool>,
    /// Current logical column bindings (rebound across each `Project` step).
    env: Vec<Option<LoweredVal>>,
    /// Base input slot index for pass-through `Utf8` columns (survives column renames/swaps
    /// across `Project` steps).
    env_base_utf8: Vec<Option<usize>>,
    /// Base input schema (before any fused `Project` steps).
    base_schema: Schema,
    /// CSE cache for loaded columns and constant expressions in the current scope.
    col_cache: HashMap<(u16, LaneType), Reg>,
    str_pack_cache: HashMap<(u16, u8), Reg>,
    const64_cache: HashMap<(u64, LaneType), Reg>,
    const128_cache: HashMap<Wide128, Reg>,
    expr_cache: HashMap<(String, DataType), LoweredVal>,
    /// Incremented whenever `EmitMask` narrows the active lane set so fallible subexpressions
    /// are never hoisted across a filter boundary.
    filter_epoch: u32,
    /// Current `PushMask` nesting depth (caches are read-only while `mask_depth > 0`).
    mask_depth: usize,
}

impl LaneLowerer {
    pub fn new(base_schema: &Schema) -> Self {
        let n = base_schema.len();
        let env_base_utf8 = (0..n)
            .map(|i| (base_schema.field(i).data_type == DataType::Utf8).then_some(i))
            .collect();
        Self {
            insts: Vec::with_capacity(32),
            reg_types: Vec::with_capacity(32),
            used_cols: vec![false; n],
            env: vec![None; n],
            env_base_utf8,
            base_schema: base_schema.clone(),
            col_cache: HashMap::new(),
            str_pack_cache: HashMap::new(),
            const64_cache: HashMap::new(),
            const128_cache: HashMap::new(),
            expr_cache: HashMap::new(),
            filter_epoch: 0,
            mask_depth: 0,
        }
    }

    fn alloc_reg(&mut self, ty: LaneType) -> Option<Reg> {
        let id = u16::try_from(self.reg_types.len()).ok()?;
        self.reg_types.push(ty);
        Some(Reg(id))
    }

    fn emit(&mut self, inst: LaneInst) {
        self.insts.push(inst);
    }

    fn push_mask(&mut self, src: Reg, mode: MaskPushMode) -> Option<()> {
        if self.mask_depth >= MAX_MASK_STACK {
            return None;
        }
        self.emit(LaneInst::PushMask { src, mode });
        self.mask_depth += 1;
        Some(())
    }

    fn pop_mask(&mut self) {
        debug_assert!(self.mask_depth > 0);
        self.mask_depth -= 1;
        self.emit(LaneInst::PopMask);
    }

    fn const64(&mut self, bits: u64, ty: LaneType) -> Option<Reg> {
        if let Some(&r) = self.const64_cache.get(&(bits, ty)) {
            return Some(r);
        }
        let dst = self.alloc_reg(ty)?;
        self.emit(LaneInst::Const64 { dst, bits, ty });
        if self.mask_depth == 0 {
            self.const64_cache.insert((bits, ty), dst);
        }
        Some(dst)
    }

    fn const128(&mut self, value: Wide128) -> Option<Reg> {
        if let Some(&r) = self.const128_cache.get(&value) {
            return Some(r);
        }
        let dst = self.alloc_reg(LaneType::Wide128)?;
        self.emit(LaneInst::Const128 { dst, value });
        if self.mask_depth == 0 {
            self.const128_cache.insert(value, dst);
        }
        Some(dst)
    }

    /// Maps a GooseDB logical `DataType` to its lane register type.
    pub fn lane_type_of(dt: &DataType) -> Option<LaneType> {
        match dt {
            DataType::Boolean => Some(LaneType::Bool),
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Date32
            | DataType::TimestampMicros => Some(LaneType::I64),
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
                Some(LaneType::U64)
            }
            DataType::Float32 | DataType::Float64 => Some(LaneType::F64),
            DataType::Decimal(1..=38, _) => Some(LaneType::Wide128),
            _ => None,
        }
    }

    /// Lowers a filter predicate expression and appends `EmitMask`.
    /// Splits top-level `AND` conjunctions sequentially so earlier predicates narrow
    /// `active_mask` before later (potentially fallible) predicates execute.
    pub fn lower_filter(&mut self, predicate: &Expr, schema: &Schema) -> Option<()> {
        if let Expr::BinaryExpr {
            left,
            op: BinaryOp::And,
            right,
            ..
        } = predicate
        {
            self.lower_filter(left, schema)?;
            return self.lower_filter(right, schema);
        }
        let val = self.lower_expr(predicate, schema)?;
        if val.lane_ty != LaneType::Bool {
            return None;
        }
        self.emit(LaneInst::EmitMask { src: val.reg });
        self.filter_epoch += 1;
        self.expr_cache.clear();
        Some(())
    }

    /// Lowers a `Project` step by rebinding `self.env` to the lowered output expressions.
    pub fn lower_project(&mut self, exprs: &[Expr], input_schema: &Schema) -> Option<()> {
        let mut next_env = Vec::with_capacity(exprs.len());
        let mut next_utf8 = Vec::with_capacity(exprs.len());
        for expr in exprs {
            // Preserve bare inline UTF-8 column pass-throughs by original base column index
            // so column renames/swaps (`SELECT a AS b, b AS a`) never collide on name lookup.
            if let Expr::Column {
                id,
                qualifier,
                name,
                ..
            } = expr
            {
                let idx = input_schema.resolve_column(*id, qualifier.as_deref(), name)?;
                let dt = input_schema.field(idx).data_type.clone();
                if dt == DataType::Utf8 && self.env.get(idx).and_then(|v| v.as_ref()).is_none() {
                    let base_slot = self.env_base_utf8.get(idx).copied().flatten()?;
                    next_env.push(None);
                    next_utf8.push(Some(base_slot));
                    continue;
                }
            }
            let val = self.lower_expr(expr, input_schema)?;
            next_env.push(Some(val));
            next_utf8.push(None);
        }
        self.env = next_env;
        self.env_base_utf8 = next_utf8;
        self.expr_cache.clear();
        Some(())
    }

    /// Lowers an inline UTF-8 group key column (must trace to a base `Utf8` column).
    pub fn lower_str_key(
        &mut self,
        expr: &Expr,
        schema: &Schema,
        max_bytes: u8,
    ) -> Option<LoweredVal> {
        if max_bytes > 12 {
            return None;
        }
        let Expr::Column {
            id,
            qualifier,
            name,
            ..
        } = expr
        else {
            return None;
        };
        let slot = schema.resolve_column(*id, qualifier.as_deref(), name)?;
        let base_slot = self.env_base_utf8.get(slot).copied().flatten()?;
        if self.base_schema.field(base_slot).data_type != DataType::Utf8 {
            return None;
        }
        let col_idx = u16::try_from(base_slot).ok()?;
        self.used_cols[base_slot] = true;
        let reg = if let Some(&r) = self.str_pack_cache.get(&(col_idx, max_bytes)) {
            r
        } else {
            let dst = self.alloc_reg(LaneType::U64)?;
            self.emit(LaneInst::LoadStrPack64 {
                dst,
                col_idx,
                max_bytes,
            });
            if self.mask_depth == 0 {
                self.str_pack_cache.insert((col_idx, max_bytes), dst);
            }
            dst
        };
        Some(LoweredVal {
            reg,
            lane_ty: LaneType::U64,
            data_type: DataType::Utf8,
        })
    }

    /// Lowers a scalar expression against `schema` into an SSA register.
    pub fn lower_expr(&mut self, expr: &Expr, schema: &Schema) -> Option<LoweredVal> {
        let dt = expr.data_type(schema).ok()?;
        let cacheable = !matches!(expr, Expr::Column { .. });
        let cache_key = cacheable.then(|| (format!("{expr}"), dt.clone()));
        if let Some(key) = &cache_key
            && let Some(hit) = self.expr_cache.get(key)
        {
            return Some(hit.clone());
        }

        let lowered = match expr {
            Expr::Column {
                id,
                qualifier,
                name,
                ..
            } => {
                let idx = schema.resolve_column(*id, qualifier.as_deref(), name)?;
                if let Some(bound) = self.env.get(idx).and_then(|v| v.clone()) {
                    bound
                } else {
                    let base_idx =
                        self.base_schema
                            .resolve_column(*id, qualifier.as_deref(), name)?;
                    let lane_ty = Self::lane_type_of(&dt)?;
                    let col_idx = u16::try_from(base_idx).ok()?;
                    self.used_cols[base_idx] = true;
                    let reg = if let Some(&r) = self.col_cache.get(&(col_idx, lane_ty)) {
                        r
                    } else {
                        let dst = self.alloc_reg(lane_ty)?;
                        self.emit(LaneInst::LoadCol {
                            dst,
                            col_idx,
                            ty: lane_ty,
                        });
                        if self.mask_depth == 0 {
                            self.col_cache.insert((col_idx, lane_ty), dst);
                        }
                        dst
                    };
                    LoweredVal {
                        reg,
                        lane_ty,
                        data_type: dt.clone(),
                    }
                }
            }
            Expr::Literal(sv) => self.lower_literal(sv, &dt)?,
            Expr::IsNull(inner) => {
                let v = self.lower_expr(inner, schema)?;
                let dst = self.alloc_reg(LaneType::Bool)?;
                self.emit(LaneInst::IsNull {
                    dst,
                    src: v.reg,
                    negated: false,
                });
                LoweredVal {
                    reg: dst,
                    lane_ty: LaneType::Bool,
                    data_type: DataType::Boolean,
                }
            }
            Expr::IsNotNull(inner) => {
                let v = self.lower_expr(inner, schema)?;
                let dst = self.alloc_reg(LaneType::Bool)?;
                self.emit(LaneInst::IsNull {
                    dst,
                    src: v.reg,
                    negated: true,
                });
                LoweredVal {
                    reg: dst,
                    lane_ty: LaneType::Bool,
                    data_type: DataType::Boolean,
                }
            }
            Expr::UnaryExpr {
                op, expr: inner, ..
            } => {
                let v = self.lower_expr(inner, schema)?;
                match op {
                    UnaryOp::Not => {
                        if v.lane_ty != LaneType::Bool {
                            return None;
                        }
                        let dst = self.alloc_reg(LaneType::Bool)?;
                        self.emit(LaneInst::BoolNot { dst, src: v.reg });
                        LoweredVal {
                            reg: dst,
                            lane_ty: LaneType::Bool,
                            data_type: DataType::Boolean,
                        }
                    }
                    UnaryOp::Neg => match (&v.data_type, v.lane_ty) {
                        (DataType::Int64, LaneType::I64) | (DataType::Float64, LaneType::F64) => {
                            let dst = self.alloc_reg(v.lane_ty)?;
                            self.emit(LaneInst::Neg64 {
                                dst,
                                src: v.reg,
                                ty: v.lane_ty,
                                checked: v.lane_ty == LaneType::I64,
                            });
                            LoweredVal {
                                reg: dst,
                                lane_ty: v.lane_ty,
                                data_type: dt.clone(),
                            }
                        }
                        (DataType::Decimal(..), LaneType::Wide128) => {
                            let dst = self.alloc_reg(LaneType::Wide128)?;
                            self.emit(LaneInst::Neg128 { dst, src: v.reg });
                            LoweredVal {
                                reg: dst,
                                lane_ty: LaneType::Wide128,
                                data_type: dt.clone(),
                            }
                        }
                        _ => return None,
                    },
                    _ => return None,
                }
            }
            Expr::BinaryExpr {
                left,
                op,
                right,
                data_type: out_dt,
            } => self.lower_binary(left, *op, right, out_dt, schema)?,
            Expr::Between {
                expr: inner,
                negated,
                low,
                high,
            } => {
                let v = self.lower_expr(inner, schema)?;
                let lo = self.lower_expr(low, schema)?;
                let hi = self.lower_expr(high, schema)?;
                let ge = self.lower_cmp_vals(&v, CmpOp::GtEq, &lo)?;
                let le = self.lower_cmp_vals(&v, CmpOp::LtEq, &hi)?;
                let both = self.alloc_reg(LaneType::Bool)?;
                self.emit(LaneInst::BoolAnd {
                    dst: both,
                    lhs: ge.reg,
                    rhs: le.reg,
                });
                let final_reg = if *negated {
                    let n = self.alloc_reg(LaneType::Bool)?;
                    self.emit(LaneInst::BoolNot { dst: n, src: both });
                    n
                } else {
                    both
                };
                LoweredVal {
                    reg: final_reg,
                    lane_ty: LaneType::Bool,
                    data_type: DataType::Boolean,
                }
            }
            Expr::Cast {
                expr: inner,
                data_type: target_dt,
            } => {
                let v = self.lower_expr(inner, schema)?;
                self.lower_cast(&v, target_dt, false)?
            }
            Expr::TryCast {
                expr: inner,
                data_type: target_dt,
            } => {
                let v = self.lower_expr(inner, schema)?;
                self.lower_cast(&v, target_dt, true)?
            }
            Expr::Case {
                operand: None,
                when_then,
                else_expr,
                data_type: out_dt,
            } if !when_then.is_empty() => {
                if self.mask_depth + when_then.len() + 1 > MAX_MASK_STACK {
                    return None;
                }
                let target_lane = Self::lane_type_of(out_dt)?;
                // Evaluate WHEN/THEN branches left-to-right under narrowed active masks so
                // fallible expressions in unselected branches never write to `err_bits`.
                let mut branches: Vec<(Reg, Reg)> = Vec::with_capacity(when_then.len());
                let mut pushed_not_true = 0usize;
                for (cond_expr, then_expr) in when_then {
                    let cond = self.lower_expr(cond_expr, schema)?;
                    if cond.lane_ty != LaneType::Bool {
                        return None;
                    }
                    self.push_mask(cond.reg, MaskPushMode::TrueOnly)?;
                    let then_v = self.lower_expr(then_expr, schema)?;
                    let then_coerced = self.coerce_val(&then_v, out_dt)?;
                    self.pop_mask();
                    branches.push((cond.reg, then_coerced.reg));

                    self.push_mask(cond.reg, MaskPushMode::NotTrue)?;
                    pushed_not_true += 1;
                }
                let mut acc = match else_expr {
                    Some(e) => {
                        let ev = self.lower_expr(e, schema)?;
                        self.coerce_val(&ev, out_dt)?
                    }
                    None => {
                        let dst = self.alloc_reg(target_lane)?;
                        self.emit(LaneInst::ConstNull {
                            dst,
                            ty: target_lane,
                        });
                        LoweredVal {
                            reg: dst,
                            lane_ty: target_lane,
                            data_type: out_dt.clone(),
                        }
                    }
                };
                for _ in 0..pushed_not_true {
                    self.pop_mask();
                }
                for (cond_reg, then_reg) in branches.into_iter().rev() {
                    let dst = self.alloc_reg(target_lane)?;
                    self.emit(LaneInst::Select {
                        dst,
                        cond: cond_reg,
                        then_val: then_reg,
                        else_val: acc.reg,
                        ty: target_lane,
                    });
                    acc = LoweredVal {
                        reg: dst,
                        lane_ty: target_lane,
                        data_type: out_dt.clone(),
                    };
                }
                acc
            }
            _ => return None,
        };

        if self.mask_depth == 0
            && let Some(key) = cache_key
        {
            self.expr_cache.insert(key, lowered.clone());
        }
        Some(lowered)
    }

    fn lower_literal(&mut self, sv: &ScalarValue, dt: &DataType) -> Option<LoweredVal> {
        if sv.is_null() {
            let lane_ty = Self::lane_type_of(dt)?;
            let dst = self.alloc_reg(lane_ty)?;
            self.emit(LaneInst::ConstNull { dst, ty: lane_ty });
            return Some(LoweredVal {
                reg: dst,
                lane_ty,
                data_type: dt.clone(),
            });
        }
        match sv {
            ScalarValue::Boolean(b) => {
                let reg = self.const64(u64::from(*b), LaneType::Bool)?;
                Some(LoweredVal {
                    reg,
                    lane_ty: LaneType::Bool,
                    data_type: DataType::Boolean,
                })
            }
            ScalarValue::Int8(v) => {
                let reg = self.const64((*v as i64) as u64, LaneType::I64)?;
                Some(LoweredVal {
                    reg,
                    lane_ty: LaneType::I64,
                    data_type: dt.clone(),
                })
            }
            ScalarValue::Int16(v) => {
                let reg = self.const64((*v as i64) as u64, LaneType::I64)?;
                Some(LoweredVal {
                    reg,
                    lane_ty: LaneType::I64,
                    data_type: dt.clone(),
                })
            }
            ScalarValue::Int32(v) | ScalarValue::Date32(v) => {
                let reg = self.const64((*v as i64) as u64, LaneType::I64)?;
                Some(LoweredVal {
                    reg,
                    lane_ty: LaneType::I64,
                    data_type: dt.clone(),
                })
            }
            ScalarValue::Int64(v) | ScalarValue::TimestampMicros(v) => {
                let reg = self.const64(*v as u64, LaneType::I64)?;
                Some(LoweredVal {
                    reg,
                    lane_ty: LaneType::I64,
                    data_type: dt.clone(),
                })
            }
            ScalarValue::UInt8(v) => {
                let reg = self.const64(u64::from(*v), LaneType::U64)?;
                Some(LoweredVal {
                    reg,
                    lane_ty: LaneType::U64,
                    data_type: dt.clone(),
                })
            }
            ScalarValue::UInt16(v) => {
                let reg = self.const64(u64::from(*v), LaneType::U64)?;
                Some(LoweredVal {
                    reg,
                    lane_ty: LaneType::U64,
                    data_type: dt.clone(),
                })
            }
            ScalarValue::UInt32(v) => {
                let reg = self.const64(u64::from(*v), LaneType::U64)?;
                Some(LoweredVal {
                    reg,
                    lane_ty: LaneType::U64,
                    data_type: dt.clone(),
                })
            }
            ScalarValue::UInt64(v) => {
                let reg = self.const64(*v, LaneType::U64)?;
                Some(LoweredVal {
                    reg,
                    lane_ty: LaneType::U64,
                    data_type: dt.clone(),
                })
            }
            ScalarValue::Float32(v) => {
                let reg = self.const64((*v as f64).to_bits(), LaneType::F64)?;
                Some(LoweredVal {
                    reg,
                    lane_ty: LaneType::F64,
                    data_type: dt.clone(),
                })
            }
            ScalarValue::Float64(v) => {
                let reg = self.const64(v.to_bits(), LaneType::F64)?;
                Some(LoweredVal {
                    reg,
                    lane_ty: LaneType::F64,
                    data_type: dt.clone(),
                })
            }
            ScalarValue::Decimal128(v, p, s) => {
                let reg = self.const128(Wide128::from_i128(*v))?;
                Some(LoweredVal {
                    reg,
                    lane_ty: LaneType::Wide128,
                    data_type: DataType::Decimal(*p, *s),
                })
            }
            _ => None,
        }
    }

    fn lower_cast(
        &mut self,
        v: &LoweredVal,
        target_dt: &DataType,
        try_cast: bool,
    ) -> Option<LoweredVal> {
        if &v.data_type == target_dt {
            return Some(v.clone());
        }
        let target_lane = Self::lane_type_of(target_dt)?;
        match (&v.data_type, target_dt) {
            // Decimal -> Decimal rescale
            (DataType::Decimal(_, s1), DataType::Decimal(p2, s2)) => {
                if (i16::from(*s2) - i16::from(*s1)).unsigned_abs() > 38 {
                    return None;
                }
                if s1 == s2 && v.lane_ty == LaneType::Wide128 && *p2 >= 38 {
                    return Some(LoweredVal {
                        reg: v.reg,
                        lane_ty: LaneType::Wide128,
                        data_type: target_dt.clone(),
                    });
                }
                if try_cast {
                    return None;
                }
                let dst = self.alloc_reg(LaneType::Wide128)?;
                self.emit(LaneInst::Scale128 {
                    dst,
                    src: v.reg,
                    from_scale: *s1,
                    to_scale: *s2,
                    max_precision: *p2,
                });
                Some(LoweredVal {
                    reg: dst,
                    lane_ty: LaneType::Wide128,
                    data_type: target_dt.clone(),
                })
            }
            // Integer -> Decimal
            (dt_in, DataType::Decimal(p2, s2))
                if dt_in.is_integer() && matches!(v.lane_ty, LaneType::I64 | LaneType::U64) =>
            {
                if try_cast || s2.unsigned_abs() > 38 {
                    return None;
                }
                let dst = self.alloc_reg(LaneType::Wide128)?;
                self.emit(LaneInst::Widen64To128 {
                    dst,
                    src: v.reg,
                    signed: v.lane_ty == LaneType::I64,
                    scale_pow10: *s2,
                });
                if *p2 < 38 {
                    let checked = self.alloc_reg(LaneType::Wide128)?;
                    self.emit(LaneInst::Scale128 {
                        dst: checked,
                        src: dst,
                        from_scale: *s2,
                        to_scale: *s2,
                        max_precision: *p2,
                    });
                    return Some(LoweredVal {
                        reg: checked,
                        lane_ty: LaneType::Wide128,
                        data_type: target_dt.clone(),
                    });
                }
                Some(LoweredVal {
                    reg: dst,
                    lane_ty: LaneType::Wide128,
                    data_type: target_dt.clone(),
                })
            }
            // Decimal -> Float64 / Int64 / UInt64
            (DataType::Decimal(_, s1), DataType::Float64 | DataType::Int64 | DataType::UInt64) => {
                if *s1 != 0 && !matches!(target_dt, DataType::Float64) {
                    return None;
                }
                let dst = self.alloc_reg(target_lane)?;
                self.emit(LaneInst::Narrow128To64 {
                    dst,
                    src: v.reg,
                    to: target_lane,
                    decimal_scale: *s1,
                    try_cast,
                });
                Some(LoweredVal {
                    reg: dst,
                    lane_ty: target_lane,
                    data_type: target_dt.clone(),
                })
            }
            // Lossless integer widening within the same signedness
            (DataType::Int8 | DataType::Int16 | DataType::Int32, DataType::Int64)
            | (DataType::UInt8 | DataType::UInt16 | DataType::UInt32, DataType::UInt64)
            | (DataType::Float32, DataType::Float64) => Some(LoweredVal {
                reg: v.reg,
                lane_ty: target_lane,
                data_type: target_dt.clone(),
            }),
            // Numeric 64-bit casts (I64 <-> F64, U64 -> F64, I64 <-> U64)
            (
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64,
                DataType::Float64 | DataType::UInt64,
            )
            | (
                DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64,
                DataType::Float64 | DataType::Int64,
            )
            | (DataType::Float32 | DataType::Float64, DataType::Int64) => {
                let dst = self.alloc_reg(target_lane)?;
                self.emit(LaneInst::Cast64 {
                    dst,
                    src: v.reg,
                    from: v.lane_ty,
                    to: target_lane,
                    try_cast,
                });
                Some(LoweredVal {
                    reg: dst,
                    lane_ty: target_lane,
                    data_type: target_dt.clone(),
                })
            }
            _ => None,
        }
    }

    fn coerce_val(&mut self, v: &LoweredVal, target_dt: &DataType) -> Option<LoweredVal> {
        if &v.data_type == target_dt {
            return Some(v.clone());
        }
        self.lower_cast(v, target_dt, false)
    }

    fn lower_binary(
        &mut self,
        left: &Expr,
        op: BinaryOp,
        right: &Expr,
        out_dt: &DataType,
        schema: &Schema,
    ) -> Option<LoweredVal> {
        match op {
            BinaryOp::And => {
                let l = self.lower_expr(left, schema)?;
                if l.lane_ty != LaneType::Bool {
                    return None;
                }
                self.push_mask(l.reg, MaskPushMode::NotFalse)?;
                let r = self.lower_expr(right, schema)?;
                self.pop_mask();
                if r.lane_ty != LaneType::Bool {
                    return None;
                }
                let dst = self.alloc_reg(LaneType::Bool)?;
                self.emit(LaneInst::BoolAnd {
                    dst,
                    lhs: l.reg,
                    rhs: r.reg,
                });
                return Some(LoweredVal {
                    reg: dst,
                    lane_ty: LaneType::Bool,
                    data_type: DataType::Boolean,
                });
            }
            BinaryOp::Or => {
                let l = self.lower_expr(left, schema)?;
                if l.lane_ty != LaneType::Bool {
                    return None;
                }
                self.push_mask(l.reg, MaskPushMode::NotTrue)?;
                let r = self.lower_expr(right, schema)?;
                self.pop_mask();
                if r.lane_ty != LaneType::Bool {
                    return None;
                }
                let dst = self.alloc_reg(LaneType::Bool)?;
                self.emit(LaneInst::BoolOr {
                    dst,
                    lhs: l.reg,
                    rhs: r.reg,
                });
                return Some(LoweredVal {
                    reg: dst,
                    lane_ty: LaneType::Bool,
                    data_type: DataType::Boolean,
                });
            }
            _ => {}
        }

        let lv = self.lower_expr(left, schema)?;
        let rv = self.lower_expr(right, schema)?;

        if let Some(cmp_op) = CmpOp::from_binary_op(op) {
            return self.lower_cmp_vals(&lv, cmp_op, &rv);
        }

        // Arithmetic operators
        match out_dt {
            DataType::Decimal(p, s) => {
                let p = *p;
                let s = *s;
                match op {
                    BinaryOp::Add | BinaryOp::Sub => {
                        let lc = self.coerce_val(&lv, &DataType::Decimal(38, s))?;
                        let rc = self.coerce_val(&rv, &DataType::Decimal(38, s))?;
                        let dst = self.alloc_reg(LaneType::Wide128)?;
                        let inst = if op == BinaryOp::Add {
                            LaneInst::Add128 {
                                dst,
                                lhs: lc.reg,
                                rhs: rc.reg,
                                max_precision: p,
                            }
                        } else {
                            LaneInst::Sub128 {
                                dst,
                                lhs: lc.reg,
                                rhs: rc.reg,
                                max_precision: p,
                            }
                        };
                        self.emit(inst);
                        Some(LoweredVal {
                            reg: dst,
                            lane_ty: LaneType::Wide128,
                            data_type: DataType::Decimal(p, s),
                        })
                    }
                    BinaryOp::Mul => {
                        let lc = match lv.data_type {
                            DataType::Decimal(..) => lv,
                            _ => self.coerce_val(&lv, &DataType::Decimal(38, 0))?,
                        };
                        let rc = match rv.data_type {
                            DataType::Decimal(..) => rv,
                            _ => self.coerce_val(&rv, &DataType::Decimal(38, 0))?,
                        };
                        let (DataType::Decimal(_, sx), DataType::Decimal(_, sy)) =
                            (&lc.data_type, &rc.data_type)
                        else {
                            return None;
                        };
                        let raw_scale = i16::from(*sx) + i16::from(*sy);
                        let shift = i8::try_from(i16::from(s) - raw_scale).ok()?;
                        if shift.unsigned_abs() > 38 {
                            return None;
                        }
                        let dst = self.alloc_reg(LaneType::Wide128)?;
                        self.emit(LaneInst::Mul128 {
                            dst,
                            lhs: lc.reg,
                            rhs: rc.reg,
                            scale_shift: shift,
                            max_precision: p,
                        });
                        Some(LoweredVal {
                            reg: dst,
                            lane_ty: LaneType::Wide128,
                            data_type: DataType::Decimal(p, s),
                        })
                    }
                    _ => None,
                }
            }
            DataType::Int64 | DataType::UInt64 | DataType::Float64 => {
                let lc = self.coerce_val(&lv, out_dt)?;
                let rc = self.coerce_val(&rv, out_dt)?;
                let ty = Self::lane_type_of(out_dt)?;
                let dst = self.alloc_reg(ty)?;
                let checked = matches!(ty, LaneType::I64 | LaneType::U64);
                let inst = match op {
                    BinaryOp::Add => LaneInst::Add64 {
                        dst,
                        lhs: lc.reg,
                        rhs: rc.reg,
                        ty,
                        checked,
                    },
                    BinaryOp::Sub => LaneInst::Sub64 {
                        dst,
                        lhs: lc.reg,
                        rhs: rc.reg,
                        ty,
                        checked,
                    },
                    BinaryOp::Mul => LaneInst::Mul64 {
                        dst,
                        lhs: lc.reg,
                        rhs: rc.reg,
                        ty,
                        checked,
                    },
                    BinaryOp::Div if ty == LaneType::F64 => LaneInst::Div64 {
                        dst,
                        lhs: lc.reg,
                        rhs: rc.reg,
                        ty,
                        check_div_zero: !lv.data_type.is_float() && !rv.data_type.is_float(),
                    },
                    BinaryOp::IntDiv if matches!(ty, LaneType::I64 | LaneType::U64) => {
                        LaneInst::Div64 {
                            dst,
                            lhs: lc.reg,
                            rhs: rc.reg,
                            ty,
                            check_div_zero: true,
                        }
                    }
                    BinaryOp::Mod if matches!(ty, LaneType::I64 | LaneType::U64) => {
                        LaneInst::Rem64 {
                            dst,
                            lhs: lc.reg,
                            rhs: rc.reg,
                            ty,
                        }
                    }
                    BinaryOp::BitAnd if matches!(ty, LaneType::I64 | LaneType::U64) => {
                        LaneInst::BitAnd {
                            dst,
                            lhs: lc.reg,
                            rhs: rc.reg,
                        }
                    }
                    BinaryOp::BitOr if matches!(ty, LaneType::I64 | LaneType::U64) => {
                        LaneInst::BitOr {
                            dst,
                            lhs: lc.reg,
                            rhs: rc.reg,
                        }
                    }
                    BinaryOp::BitXor if matches!(ty, LaneType::I64 | LaneType::U64) => {
                        LaneInst::BitXor {
                            dst,
                            lhs: lc.reg,
                            rhs: rc.reg,
                        }
                    }
                    _ => return None,
                };
                self.emit(inst);
                Some(LoweredVal {
                    reg: dst,
                    lane_ty: ty,
                    data_type: out_dt.clone(),
                })
            }
            _ => None,
        }
    }

    fn lower_cmp_vals(
        &mut self,
        lv: &LoweredVal,
        op: CmpOp,
        rv: &LoweredVal,
    ) -> Option<LoweredVal> {
        let dst = self.alloc_reg(LaneType::Bool)?;
        match (&lv.data_type, &rv.data_type) {
            (DataType::Decimal(p1, s1), DataType::Decimal(p2, s2)) => {
                let target_scale = (*s1).max(*s2);
                let req_p1 = i16::from(*p1) + i16::from(target_scale) - i16::from(*s1);
                let req_p2 = i16::from(*p2) + i16::from(target_scale) - i16::from(*s2);
                if req_p1 > 38 || req_p2 > 38 {
                    return None;
                }
                let lc = self.coerce_val(lv, &DataType::Decimal(38, target_scale))?;
                let rc = self.coerce_val(rv, &DataType::Decimal(38, target_scale))?;
                self.emit(LaneInst::Cmp128 {
                    dst,
                    op,
                    lhs: lc.reg,
                    rhs: rc.reg,
                });
            }
            (DataType::Decimal(_, s), other) if other.is_integer() => {
                if *s < 0 || *s > 18 {
                    return None;
                }
                let rc = self.coerce_val(rv, &DataType::Decimal(38, *s))?;
                self.emit(LaneInst::Cmp128 {
                    dst,
                    op,
                    lhs: lv.reg,
                    rhs: rc.reg,
                });
            }
            (other, DataType::Decimal(_, s)) if other.is_integer() => {
                if *s < 0 || *s > 18 {
                    return None;
                }
                let lc = self.coerce_val(lv, &DataType::Decimal(38, *s))?;
                self.emit(LaneInst::Cmp128 {
                    dst,
                    op,
                    lhs: lc.reg,
                    rhs: rv.reg,
                });
            }
            _ if lv.lane_ty == rv.lane_ty && lv.lane_ty != LaneType::Wide128 => {
                // Only compare compatible types (same lane type and both
                // dates/timestamps/numbers/bool).
                let compatible = lv.data_type == rv.data_type
                    || (lv.data_type.is_integer() && rv.data_type.is_integer())
                    || (matches!(lv.data_type, DataType::Float32 | DataType::Float64)
                        && matches!(rv.data_type, DataType::Float32 | DataType::Float64));
                if !compatible {
                    return None;
                }
                self.emit(LaneInst::Cmp64 {
                    dst,
                    op,
                    lhs: lv.reg,
                    rhs: rv.reg,
                    ty: lv.lane_ty,
                });
            }
            _ => return None,
        }
        Some(LoweredVal {
            reg: dst,
            lane_ty: LaneType::Bool,
            data_type: DataType::Boolean,
        })
    }

    /// Emits `PackKey64` / `PackKey128` + `HashMix64` instructions for `key_vals` under `layout`.
    /// Returns `(key_reg, hash_reg)`.
    pub fn emit_key_pack_and_hash(
        &mut self,
        layout: &KeyPackLayout,
        key_vals: &[LoweredVal],
    ) -> Option<(Reg, Reg)> {
        if layout.direct_single_64 {
            let k = &key_vals[0];
            let key_reg = if matches!(k.data_type, DataType::Decimal(1..=18, _))
                && k.lane_ty == LaneType::Wide128
            {
                let dst = self.alloc_reg(LaneType::I64)?;
                self.emit(LaneInst::Narrow128To64 {
                    dst,
                    src: k.reg,
                    to: LaneType::I64,
                    decimal_scale: 0,
                    try_cast: false,
                });
                dst
            } else if k.data_type == DataType::Float64 {
                let dst = self.alloc_reg(LaneType::U64)?;
                self.emit(LaneInst::PackKey64 {
                    dst,
                    parts: [k.reg, Reg(0), Reg(0), Reg(0)],
                    shifts: [0; 4],
                    payload_masks: [u64::MAX, 0, 0, 0],
                    null_bits: [0; 4],
                    is_float: [2, 0, 0, 0],
                    count: 1,
                });
                dst
            } else {
                k.reg
            };
            let hash_reg = self.alloc_reg(LaneType::U64)?;
            self.emit(LaneInst::HashMix64 {
                dst: hash_reg,
                src: key_reg,
                src_is_128: false,
                seed: DEFAULT_HASH_SEED,
            });
            return Some((key_reg, hash_reg));
        }
        if layout.direct_single_128 {
            let k = &key_vals[0];
            let hash_reg = self.alloc_reg(LaneType::U64)?;
            self.emit(LaneInst::HashMix64 {
                dst: hash_reg,
                src: k.reg,
                src_is_128: true,
                seed: DEFAULT_HASH_SEED,
            });
            return Some((k.reg, hash_reg));
        }

        match layout.width {
            PackedKeyWidth::U64 => {
                let key_reg = self.emit_pack64_word(layout, key_vals, 0, 64)?;
                let hash_reg = self.alloc_reg(LaneType::U64)?;
                self.emit(LaneInst::HashMix64 {
                    dst: hash_reg,
                    src: key_reg,
                    src_is_128: false,
                    seed: DEFAULT_HASH_SEED,
                });
                Some((key_reg, hash_reg))
            }
            PackedKeyWidth::W128 => {
                let lo_reg = self.emit_pack64_word(layout, key_vals, 0, 64)?;
                let hi_reg = self.emit_pack64_word(layout, key_vals, 64, 128)?;
                let key_reg = self.alloc_reg(LaneType::Wide128)?;
                self.emit(LaneInst::PackKey128 {
                    dst: key_reg,
                    lo_reg,
                    hi_reg,
                });
                let hash_reg = self.alloc_reg(LaneType::U64)?;
                self.emit(LaneInst::HashMix64 {
                    dst: hash_reg,
                    src: key_reg,
                    src_is_128: true,
                    seed: DEFAULT_HASH_SEED,
                });
                Some((key_reg, hash_reg))
            }
        }
    }

    fn emit_pack64_word(
        &mut self,
        layout: &KeyPackLayout,
        key_vals: &[LoweredVal],
        min_bit: u8,
        max_bit: u8,
    ) -> Option<Reg> {
        let mut parts = [Reg(0); 4];
        let mut shifts = [0u8; 4];
        let mut payload_masks = [0u64; 4];
        let mut null_bits = [0u64; 4];
        let mut is_float = [0u8; 4];
        let mut count = 0usize;

        for (field, val) in layout.fields.iter().zip(key_vals.iter()) {
            if field.bit_offset < min_bit || field.bit_offset >= max_bit {
                continue;
            }
            if count >= 4 {
                return None;
            }
            let src_reg = if matches!(field.data_type, DataType::Decimal(1..=18, _))
                && val.lane_ty == LaneType::Wide128
            {
                let narrowed = self.alloc_reg(LaneType::I64)?;
                self.emit(LaneInst::Narrow128To64 {
                    dst: narrowed,
                    src: val.reg,
                    to: LaneType::I64,
                    decimal_scale: 0,
                    try_cast: false,
                });
                narrowed
            } else {
                val.reg
            };
            parts[count] = src_reg;
            shifts[count] = field.bit_offset - min_bit;
            if field.inline_str_max_bytes > 0 {
                // `LoadStrPack64` already embeds length + non-null tag.
                let w = field.bit_width;
                payload_masks[count] = if w >= 64 { u64::MAX } else { (1u64 << w) - 1 };
                null_bits[count] = 0;
            } else {
                let pbits = field.payload_bits();
                payload_masks[count] = if pbits >= 64 {
                    u64::MAX
                } else {
                    (1u64 << pbits) - 1
                };
                null_bits[count] = if field.has_null_bit { 1u64 << pbits } else { 0 };
            }
            is_float[count] = match field.data_type {
                DataType::Float32 => 1,
                DataType::Float64 => 2,
                _ => 0,
            };
            count += 1;
        }
        if count == 0 {
            return self.const64(0, LaneType::U64);
        }
        let dst = self.alloc_reg(LaneType::U64)?;
        self.emit(LaneInst::PackKey64 {
            dst,
            parts,
            shifts,
            payload_masks,
            null_bits,
            is_float,
            count: count as u8,
        });
        Some(dst)
    }

    pub fn emit_store(&mut self, out_idx: u16, src: Reg, ty: LaneType) {
        self.emit(LaneInst::StoreCol { out_idx, src, ty });
    }

    pub fn finish(self, num_outputs: u16) -> LaneProgram {
        LaneProgram {
            insts: self.insts,
            reg_types: self.reg_types,
            used_cols: self.used_cols,
            num_outputs,
        }
    }
}

// ---------------------------------------------------------------------------
// Standalone FilterOp & ProjectOp 64-lane L1 Tile Evaluators
// ---------------------------------------------------------------------------

thread_local! {
    static STANDALONE_LANE_REGS: RefCell<TileRegisterFile> = const {
        RefCell::new(TileRegisterFile {
            lo: Vec::new(),
            hi: Vec::new(),
            valid: Vec::new(),
        })
    };
}

#[inline]
fn with_lane_regs<R>(num_regs: usize, f: impl FnOnce(&mut TileRegisterFile) -> R) -> R {
    let mut f = Some(f);
    let reused = STANDALONE_LANE_REGS.try_with(|cell| {
        cell.try_borrow_mut().ok().map(|mut regs| {
            regs.ensure_regs(num_regs);
            (f.take().unwrap())(&mut regs)
        })
    });
    if let Ok(Some(result)) = reused {
        return result;
    }
    let mut fallback = TileRegisterFile {
        lo: vec![[0u64; TILE_LANES]; num_regs.max(1)],
        hi: vec![[0i64; TILE_LANES]; num_regs.max(1)],
        valid: vec![0u64; num_regs.max(1)],
    };
    (f.take().unwrap())(&mut fallback)
}

#[derive(Clone, Debug)]
struct UsedFieldSpec {
    index: usize,
    id: Option<ColumnId>,
    name: String,
    data_type: DataType,
}

fn collect_used_field_specs(schema: &Schema, used_cols: &[bool]) -> Vec<UsedFieldSpec> {
    used_cols
        .iter()
        .enumerate()
        .filter(|&(_, &used)| used)
        .map(|(index, _)| {
            let f = schema.field(index);
            UsedFieldSpec {
                index,
                id: f.id,
                name: f.name.clone(),
                data_type: f.data_type.clone(),
            }
        })
        .collect()
}

#[inline]
fn matches_used_fields(
    input_schema: &Arc<Schema>,
    used_fields: &[UsedFieldSpec],
    batch: &RowVector,
) -> bool {
    if Arc::ptr_eq(input_schema, &batch.schema) {
        return true;
    }
    if batch.schema.len() != input_schema.len() {
        return false;
    }
    used_fields.iter().all(|spec| {
        let f = batch.schema.field(spec.index);
        f.id == spec.id && f.name == spec.name && f.data_type == spec.data_type
    })
}

/// Compiled 64-lane register-tile evaluator for standalone [`crate::operators::filter::FilterOp`].
#[derive(Clone, Debug)]
pub(crate) struct LaneFilterEval {
    input_schema: Arc<Schema>,
    used_fields: Vec<UsedFieldSpec>,
    used_col_indices: Vec<usize>,
    program: LaneProgram,
    /// Single-column simple comparisons keep `CompiledFilter`'s `O(dict_size)` fast path when
    /// the column is dictionary-encoded.
    simple_single_col: bool,
}

impl LaneFilterEval {
    pub(crate) fn try_compile(predicate: &Expr, input_schema: Arc<Schema>) -> Option<Self> {
        let mut lowerer = LaneLowerer::new(&input_schema);
        lowerer.lower_filter(predicate, &input_schema)?;
        let program = lowerer.finish(0);
        if program.insts.is_empty() {
            return None;
        }
        let used_fields = collect_used_field_specs(&input_schema, &program.used_cols);
        let used_col_indices: Vec<usize> = used_fields.iter().map(|f| f.index).collect();
        let simple_single_col = used_col_indices.len() == 1 && program.insts.len() <= 5;
        Some(Self {
            input_schema,
            used_fields,
            used_col_indices,
            program,
            simple_single_col,
        })
    }

    pub(crate) fn try_eval(
        &self,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
    ) -> Option<exn::Result<SelectivityVector, ExecError>> {
        if !crate::primitives::pipeline::primitives_enabled() {
            return None;
        }
        if !matches_used_fields(&self.input_schema, &self.used_fields, batch) {
            return None;
        }
        if self.simple_single_col
            && matches!(
                batch.columns[self.used_col_indices[0]],
                Vector::Dictionary(_)
            )
        {
            return None;
        }
        if active.is_some_and(SelectivityVector::is_empty_selection) {
            return Some(Ok(SelectivityVector::empty(batch.num_rows)));
        }

        let n = batch.num_rows;
        let num_regs = self.program.num_regs();
        let dense_active_bm = active.and_then(|sel| {
            if sel.active_count().saturating_mul(4) >= n {
                sel.as_bitmap()
            } else {
                None
            }
        });
        let use_dense = active.is_none() || dense_active_bm.is_some();

        let scoped_holder;
        let view_batch = if use_dense {
            if batch.selection.is_none() {
                batch
            } else {
                let mut cloned = batch.clone();
                cloned.selection = None;
                scoped_holder = cloned;
                &scoped_holder
            }
        } else {
            let same_selection = match (active, batch.selection.as_ref()) {
                (Some(a), Some(b)) => std::ptr::eq(a, b),
                _ => false,
            };
            if same_selection {
                batch
            } else {
                let mut cloned = batch.clone();
                cloned.selection = active.cloned();
                scoped_holder = cloned;
                &scoped_holder
            }
        };
        let view = HostBatchView::from_row_vector(view_batch, Some(&self.program.used_cols))?;

        if let Some(sel_indices) = view.sel_slice() {
            let active_n = sel_indices.len();
            let mut scratch = EvalScratchGuard::default();
            if let Err(err) = scratch.try_reserve_total(active_n.saturating_mul(size_of::<u32>())) {
                return Some(Err(ExecError::from_vector(err)));
            }
            let mut out_indices = vec![0u32; active_n];
            let mut out_pos = 0usize;
            let had_error = with_lane_regs(num_regs, |regs| {
                let mut base = 0usize;
                while base < active_n {
                    let tile_len = (active_n - base).min(TILE_LANES);
                    // SAFETY: `view` borrows live column and selection slices for `0..active_n`.
                    let out = unsafe {
                        eval_tile(
                            &self.program,
                            view.cols_slice(),
                            &mut [],
                            Some(sel_indices),
                            base,
                            tile_len,
                            regs,
                        )
                    };
                    if out.error_mask != 0 {
                        return true;
                    }
                    let mask = out.active_mask;
                    if mask == u64::MAX && tile_len == TILE_LANES {
                        out_indices[out_pos..out_pos + TILE_LANES]
                            .copy_from_slice(&sel_indices[base..base + TILE_LANES]);
                        out_pos += TILE_LANES;
                    } else if mask != 0 {
                        let mut m = mask;
                        while m != 0 {
                            let tz = m.trailing_zeros() as usize;
                            out_indices[out_pos] = sel_indices[base + tz];
                            out_pos += 1;
                            m &= m - 1;
                        }
                    }
                    base += tile_len;
                }
                false
            });
            if had_error {
                // Fall back to `CompiledFilter` so error code, formatted message, and error
                // precedence remain bit-for-bit identical to the canonical evaluator.
                return None;
            }
            out_indices.truncate(out_pos);
            Some(Ok(SelectivityVector::from_sorted_u32_indices(
                n,
                &out_indices,
            )))
        } else {
            let num_words = n.div_ceil(64);
            let mut scratch = EvalScratchGuard::default();
            if let Err(err) = scratch.try_reserve_total(num_words.saturating_mul(size_of::<u64>()))
            {
                return Some(Err(ExecError::from_vector(err)));
            }
            let mut words = MutableBuffer::<u64>::zeroed(num_words);
            let had_error = with_lane_regs(num_regs, |regs| {
                let mut base = 0usize;
                let mut word_idx = 0usize;
                while base < n {
                    let tile_len = (n - base).min(TILE_LANES);
                    let init_mask = match dense_active_bm {
                        Some(bm) => bm.get_word(word_idx) & tile_mask_for_len(tile_len),
                        None => tile_mask_for_len(tile_len),
                    };
                    if init_mask != 0 {
                        // SAFETY: `view` borrows live dense column slices for `0..n`.
                        let out = unsafe {
                            eval_tile_masked(
                                &self.program,
                                view.cols_slice(),
                                &mut [],
                                None,
                                base,
                                tile_len,
                                init_mask,
                                regs,
                            )
                        };
                        if out.error_mask != 0 {
                            return true;
                        }
                        words[word_idx] = out.active_mask;
                    }
                    base += tile_len;
                    word_idx += 1;
                }
                false
            });
            if had_error {
                return None;
            }
            let bm = Bitmap::from_raw_words(words.freeze(), n);
            Some(Ok(SelectivityVector::from_bitmap(bm)))
        }
    }
}

#[derive(Clone, Debug)]
enum ProjectSlot {
    PassThrough(usize),
    Constant(ScalarValue),
    LaneOut(usize),
    Fallback(usize),
}

#[derive(Clone, Debug)]
struct LaneOutSpec {
    reg: Reg,
    data_type: DataType,
}

fn supports_lane_materialization(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Date32
            | DataType::TimestampMicros
            | DataType::Decimal(1..=38, _)
    )
}

enum LaneOutBuf {
    Boolean(MutableBuffer<u64>),
    Int8(MutableBuffer<i8>),
    Int16(MutableBuffer<i16>),
    Int32(MutableBuffer<i32>),
    Int64(MutableBuffer<i64>),
    UInt8(MutableBuffer<u8>),
    UInt16(MutableBuffer<u16>),
    UInt32(MutableBuffer<u32>),
    UInt64(MutableBuffer<u64>),
    Float32(MutableBuffer<f32>),
    Float64(MutableBuffer<f64>),
    Date32(MutableBuffer<i32>),
    TimestampMicros(MutableBuffer<i64>),
    Decimal128 {
        values: MutableBuffer<i128>,
        precision: u8,
        scale: i8,
    },
}

struct MaterializedLaneOut {
    buf: LaneOutBuf,
    /// Lazily allocated only when at least one active lane produces NULL.
    valid: Option<MutableBuffer<u64>>,
    num_words: usize,
}

impl MaterializedLaneOut {
    fn new(dt: &DataType, num_rows: usize) -> Self {
        let num_words = num_rows.div_ceil(64);
        let buf = match *dt {
            DataType::Boolean => LaneOutBuf::Boolean(MutableBuffer::<u64>::zeroed(num_words)),
            DataType::Int8 => LaneOutBuf::Int8(MutableBuffer::<i8>::zeroed(num_rows)),
            DataType::Int16 => LaneOutBuf::Int16(MutableBuffer::<i16>::zeroed(num_rows)),
            DataType::Int32 => LaneOutBuf::Int32(MutableBuffer::<i32>::zeroed(num_rows)),
            DataType::Int64 => LaneOutBuf::Int64(MutableBuffer::<i64>::zeroed(num_rows)),
            DataType::UInt8 => LaneOutBuf::UInt8(MutableBuffer::<u8>::zeroed(num_rows)),
            DataType::UInt16 => LaneOutBuf::UInt16(MutableBuffer::<u16>::zeroed(num_rows)),
            DataType::UInt32 => LaneOutBuf::UInt32(MutableBuffer::<u32>::zeroed(num_rows)),
            DataType::UInt64 => LaneOutBuf::UInt64(MutableBuffer::<u64>::zeroed(num_rows)),
            DataType::Float32 => LaneOutBuf::Float32(MutableBuffer::<f32>::zeroed(num_rows)),
            DataType::Float64 => LaneOutBuf::Float64(MutableBuffer::<f64>::zeroed(num_rows)),
            DataType::Date32 => LaneOutBuf::Date32(MutableBuffer::<i32>::zeroed(num_rows)),
            DataType::TimestampMicros => {
                LaneOutBuf::TimestampMicros(MutableBuffer::<i64>::zeroed(num_rows))
            }
            DataType::Decimal(precision, scale) => LaneOutBuf::Decimal128 {
                values: MutableBuffer::<i128>::zeroed(num_rows),
                precision,
                scale,
            },
            _ => unreachable!("checked by supports_lane_materialization"),
        };
        Self {
            buf,
            valid: None,
            num_words,
        }
    }

    #[inline]
    fn write_dense_tile(
        &mut self,
        base: usize,
        word_idx: usize,
        tile_len: usize,
        active_mask: u64,
        regs: &TileRegisterFile,
        reg: usize,
    ) {
        let src_lo = &regs.lo[reg];
        let src_hi = &regs.hi[reg];
        let vmask = regs.valid[reg];
        let masked_valid = vmask & active_mask;
        if let Some(valid) = &mut self.valid {
            valid[word_idx] = masked_valid;
        } else if masked_valid != active_mask {
            let mut valid = MutableBuffer::<u64>::zeroed(self.num_words);
            valid.as_mut_slice()[..word_idx].fill(u64::MAX);
            valid[word_idx] = masked_valid;
            self.valid = Some(valid);
        }
        match &mut self.buf {
            LaneOutBuf::Boolean(words) => {
                words[word_idx] = src_lo[0] & masked_valid;
            }
            LaneOutBuf::Int8(vals) => {
                let dst = &mut vals.as_mut_slice()[base..base + tile_len];
                for i in 0..tile_len {
                    dst[i] = src_lo[i] as i8;
                }
            }
            LaneOutBuf::Int16(vals) => {
                let dst = &mut vals.as_mut_slice()[base..base + tile_len];
                for i in 0..tile_len {
                    dst[i] = src_lo[i] as i16;
                }
            }
            LaneOutBuf::Int32(vals) | LaneOutBuf::Date32(vals) => {
                let dst = &mut vals.as_mut_slice()[base..base + tile_len];
                for i in 0..tile_len {
                    dst[i] = src_lo[i] as i32;
                }
            }
            LaneOutBuf::Int64(vals) | LaneOutBuf::TimestampMicros(vals) => {
                let dst = &mut vals.as_mut_slice()[base..base + tile_len];
                if tile_len == TILE_LANES {
                    // SAFETY: `u64` and `i64` have identical size and alignment; `dst` has 64
                    // elems.
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            src_lo.as_ptr() as *const i64,
                            dst.as_mut_ptr(),
                            TILE_LANES,
                        );
                    }
                } else {
                    // SAFETY: `u64` and `i64` have identical size and alignment; `dst` has
                    // `tile_len`.
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            src_lo.as_ptr() as *const i64,
                            dst.as_mut_ptr(),
                            tile_len,
                        );
                    }
                }
            }
            LaneOutBuf::UInt8(vals) => {
                let dst = &mut vals.as_mut_slice()[base..base + tile_len];
                for i in 0..tile_len {
                    dst[i] = src_lo[i] as u8;
                }
            }
            LaneOutBuf::UInt16(vals) => {
                let dst = &mut vals.as_mut_slice()[base..base + tile_len];
                for i in 0..tile_len {
                    dst[i] = src_lo[i] as u16;
                }
            }
            LaneOutBuf::UInt32(vals) => {
                let dst = &mut vals.as_mut_slice()[base..base + tile_len];
                for i in 0..tile_len {
                    dst[i] = src_lo[i] as u32;
                }
            }
            LaneOutBuf::UInt64(vals) => {
                let dst = &mut vals.as_mut_slice()[base..base + tile_len];
                if tile_len == TILE_LANES {
                    dst.copy_from_slice(src_lo);
                } else {
                    dst.copy_from_slice(&src_lo[..tile_len]);
                }
            }
            LaneOutBuf::Float32(vals) => {
                let dst = &mut vals.as_mut_slice()[base..base + tile_len];
                for i in 0..tile_len {
                    dst[i] = f64::from_bits(src_lo[i]) as f32;
                }
            }
            LaneOutBuf::Float64(vals) => {
                let dst = &mut vals.as_mut_slice()[base..base + tile_len];
                if tile_len == TILE_LANES {
                    // SAFETY: `u64` and `f64` have identical size and alignment; `dst` has 64
                    // elems.
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            src_lo.as_ptr() as *const f64,
                            dst.as_mut_ptr(),
                            TILE_LANES,
                        );
                    }
                } else {
                    // SAFETY: `u64` and `f64` have identical size and alignment; `dst` has
                    // `tile_len`.
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            src_lo.as_ptr() as *const f64,
                            dst.as_mut_ptr(),
                            tile_len,
                        );
                    }
                }
            }
            LaneOutBuf::Decimal128 { values, .. } => {
                let dst = &mut values.as_mut_slice()[base..base + tile_len];
                for i in 0..tile_len {
                    dst[i] = Wide128 {
                        lo: src_lo[i],
                        hi: src_hi[i],
                    }
                    .to_i128();
                }
            }
        }
    }

    #[inline]
    fn write_sparse_tile(
        &mut self,
        sel_indices: &[u32],
        base: usize,
        tile_len: usize,
        full_mask: u64,
        regs: &TileRegisterFile,
        reg: usize,
    ) {
        let src_lo = &regs.lo[reg];
        let src_hi = &regs.hi[reg];
        let vmask = regs.valid[reg];
        let masked_valid = vmask & full_mask;
        if self.valid.is_some() || masked_valid != full_mask {
            let valid = self.valid.get_or_insert_with(|| {
                let mut buf = MutableBuffer::<u64>::zeroed(self.num_words);
                let s = buf.as_mut_slice();
                for &prev_row in &sel_indices[..base] {
                    let row = prev_row as usize;
                    s[row >> 6] |= 1u64 << (row & 63);
                }
                buf
            });
            let valid_slice = valid.as_mut_slice();
            let mut m = masked_valid;
            while m != 0 {
                let tz = m.trailing_zeros() as usize;
                let row = sel_indices[base + tz] as usize;
                valid_slice[row >> 6] |= 1u64 << (row & 63);
                m &= m - 1;
            }
        }
        match &mut self.buf {
            LaneOutBuf::Boolean(words) => {
                let mut m = src_lo[0] & masked_valid;
                let dst = words.as_mut_slice();
                while m != 0 {
                    let tz = m.trailing_zeros() as usize;
                    let row = sel_indices[base + tz] as usize;
                    dst[row >> 6] |= 1u64 << (row & 63);
                    m &= m - 1;
                }
            }
            LaneOutBuf::Int8(vals) => {
                let dst = vals.as_mut_slice();
                for i in 0..tile_len {
                    dst[sel_indices[base + i] as usize] = src_lo[i] as i8;
                }
            }
            LaneOutBuf::Int16(vals) => {
                let dst = vals.as_mut_slice();
                for i in 0..tile_len {
                    dst[sel_indices[base + i] as usize] = src_lo[i] as i16;
                }
            }
            LaneOutBuf::Int32(vals) | LaneOutBuf::Date32(vals) => {
                let dst = vals.as_mut_slice();
                for i in 0..tile_len {
                    dst[sel_indices[base + i] as usize] = src_lo[i] as i32;
                }
            }
            LaneOutBuf::Int64(vals) | LaneOutBuf::TimestampMicros(vals) => {
                let dst = vals.as_mut_slice();
                for i in 0..tile_len {
                    dst[sel_indices[base + i] as usize] = src_lo[i] as i64;
                }
            }
            LaneOutBuf::UInt8(vals) => {
                let dst = vals.as_mut_slice();
                for i in 0..tile_len {
                    dst[sel_indices[base + i] as usize] = src_lo[i] as u8;
                }
            }
            LaneOutBuf::UInt16(vals) => {
                let dst = vals.as_mut_slice();
                for i in 0..tile_len {
                    dst[sel_indices[base + i] as usize] = src_lo[i] as u16;
                }
            }
            LaneOutBuf::UInt32(vals) => {
                let dst = vals.as_mut_slice();
                for i in 0..tile_len {
                    dst[sel_indices[base + i] as usize] = src_lo[i] as u32;
                }
            }
            LaneOutBuf::UInt64(vals) => {
                let dst = vals.as_mut_slice();
                for i in 0..tile_len {
                    dst[sel_indices[base + i] as usize] = src_lo[i];
                }
            }
            LaneOutBuf::Float32(vals) => {
                let dst = vals.as_mut_slice();
                for i in 0..tile_len {
                    dst[sel_indices[base + i] as usize] = f64::from_bits(src_lo[i]) as f32;
                }
            }
            LaneOutBuf::Float64(vals) => {
                let dst = vals.as_mut_slice();
                for i in 0..tile_len {
                    dst[sel_indices[base + i] as usize] = f64::from_bits(src_lo[i]);
                }
            }
            LaneOutBuf::Decimal128 { values, .. } => {
                let dst = values.as_mut_slice();
                for i in 0..tile_len {
                    dst[sel_indices[base + i] as usize] = Wide128 {
                        lo: src_lo[i],
                        hi: src_hi[i],
                    }
                    .to_i128();
                }
            }
        }
    }

    fn into_vector(self, num_rows: usize) -> Vector {
        let nulls = self
            .valid
            .map(|v| Bitmap::from_raw_words(v.freeze(), num_rows));
        match self.buf {
            LaneOutBuf::Boolean(words) => Vector::Flat(FlatVector::Boolean {
                values: Bitmap::from_raw_words(words.freeze(), num_rows),
                nulls,
                len: num_rows,
            }),
            LaneOutBuf::Int8(values) => Vector::Flat(FlatVector::Int8 {
                values: values.freeze(),
                nulls,
            }),
            LaneOutBuf::Int16(values) => Vector::Flat(FlatVector::Int16 {
                values: values.freeze(),
                nulls,
            }),
            LaneOutBuf::Int32(values) => Vector::Flat(FlatVector::Int32 {
                values: values.freeze(),
                nulls,
            }),
            LaneOutBuf::Int64(values) => Vector::Flat(FlatVector::Int64 {
                values: values.freeze(),
                nulls,
            }),
            LaneOutBuf::UInt8(values) => Vector::Flat(FlatVector::UInt8 {
                values: values.freeze(),
                nulls,
            }),
            LaneOutBuf::UInt16(values) => Vector::Flat(FlatVector::UInt16 {
                values: values.freeze(),
                nulls,
            }),
            LaneOutBuf::UInt32(values) => Vector::Flat(FlatVector::UInt32 {
                values: values.freeze(),
                nulls,
            }),
            LaneOutBuf::UInt64(values) => Vector::Flat(FlatVector::UInt64 {
                values: values.freeze(),
                nulls,
            }),
            LaneOutBuf::Float32(values) => Vector::Flat(FlatVector::Float32 {
                values: values.freeze(),
                nulls,
            }),
            LaneOutBuf::Float64(values) => Vector::Flat(FlatVector::Float64 {
                values: values.freeze(),
                nulls,
            }),
            LaneOutBuf::Date32(values) => Vector::Flat(FlatVector::Date32 {
                values: values.freeze(),
                nulls,
            }),
            LaneOutBuf::TimestampMicros(values) => Vector::Flat(FlatVector::TimestampMicros {
                values: values.freeze(),
                nulls,
            }),
            LaneOutBuf::Decimal128 {
                values,
                precision,
                scale,
            } => Vector::Flat(FlatVector::Decimal128 {
                values: values.freeze(),
                precision,
                scale,
                nulls,
            }),
        }
    }
}

/// Compiled 64-lane register-tile evaluator for standalone
/// [`crate::operators::project::ProjectOp`], combining zero-copy pass-through columns, constant
/// literals, fused cross-column CSE `LaneProgram` evaluation, and seamless `CompiledProgram`
/// fallback for unsupported expressions.
#[derive(Clone, Debug)]
pub(crate) struct LaneProjectEval {
    input_schema: Arc<Schema>,
    used_fields: Vec<UsedFieldSpec>,
    used_col_indices: Vec<usize>,
    program: LaneProgram,
    lane_outputs: Vec<LaneOutSpec>,
    slots: Vec<ProjectSlot>,
    fallback_program: Option<CompiledProgram>,
    simple_single_dict_arith: bool,
}

impl LaneProjectEval {
    pub(crate) fn try_compile(
        exprs: &[Expr],
        input_schema: Arc<Schema>,
        output_schema: &Schema,
    ) -> Option<Self> {
        if exprs.len() != output_schema.fields.len() {
            return None;
        }
        let mut lowerer = LaneLowerer::new(&input_schema);
        let mut slots = Vec::with_capacity(exprs.len());
        let mut lane_outputs = Vec::new();
        let mut fallback_exprs = Vec::new();
        let mut checked_cols = vec![false; input_schema.len()];

        for (i, expr) in exprs.iter().enumerate() {
            let out_dt = &output_schema.field(i).data_type;
            if let Expr::Column {
                id,
                qualifier,
                name,
                ..
            } = expr
                && let Some(col_idx) = input_schema.resolve_column(*id, qualifier.as_deref(), name)
                && input_schema.field(col_idx).data_type == *out_dt
            {
                checked_cols[col_idx] = true;
                slots.push(ProjectSlot::PassThrough(col_idx));
                continue;
            }
            if let Expr::Literal(sv) = expr {
                if sv.is_null() {
                    slots.push(ProjectSlot::Constant(ScalarValue::Null(out_dt.clone())));
                    continue;
                }
                if sv.data_type() == *out_dt {
                    slots.push(ProjectSlot::Constant(sv.clone()));
                    continue;
                }
            }
            let checkpoint = lowerer.clone();
            if supports_lane_materialization(out_dt)
                && let Some(val) = lowerer.lower_expr(expr, &input_schema)
                && val.data_type == *out_dt
            {
                let idx = lane_outputs.len();
                lane_outputs.push(LaneOutSpec {
                    reg: val.reg,
                    data_type: out_dt.clone(),
                });
                slots.push(ProjectSlot::LaneOut(idx));
            } else {
                lowerer = checkpoint;
                let fb_idx = fallback_exprs.len();
                fallback_exprs.push(expr.clone());
                slots.push(ProjectSlot::Fallback(fb_idx));
            }
        }

        if lane_outputs.is_empty() {
            return None;
        }
        let program = lowerer.finish(0);
        for (idx, &used) in program.used_cols.iter().enumerate() {
            if used {
                checked_cols[idx] = true;
            }
        }
        let fallback_program = if fallback_exprs.is_empty() {
            None
        } else {
            checked_cols.fill(true);
            Some(ExprCompiler::compile_arc(&fallback_exprs, Arc::clone(&input_schema), None).ok()?)
        };
        let used_fields = collect_used_field_specs(&input_schema, &checked_cols);
        let used_col_indices: Vec<usize> = program
            .used_cols
            .iter()
            .enumerate()
            .filter_map(|(idx, &u)| u.then_some(idx))
            .collect();
        let simple_single_dict_arith = lane_outputs.len() == 1 && program.insts.len() <= 5;
        Some(Self {
            input_schema,
            used_fields,
            used_col_indices,
            program,
            lane_outputs,
            slots,
            fallback_program,
            simple_single_dict_arith,
        })
    }

    pub(crate) fn try_eval(
        &self,
        batch: &RowVector,
    ) -> Option<exn::Result<Vec<Vector>, ExecError>> {
        if !crate::primitives::pipeline::primitives_enabled() {
            return None;
        }
        if !matches_used_fields(&self.input_schema, &self.used_fields, batch) {
            return None;
        }
        if self.simple_single_dict_arith
            && self
                .used_col_indices
                .iter()
                .any(|&c| matches!(batch.columns[c], Vector::Dictionary(_)))
        {
            return None;
        }

        let num_rows = batch.num_rows;
        let num_regs = self.program.num_regs();
        let dense_sel_bm = batch.selection.as_ref().and_then(|sel| {
            if sel.active_count().saturating_mul(4) >= num_rows {
                sel.as_bitmap()
            } else {
                None
            }
        });
        let dense_holder;
        let view_batch = if dense_sel_bm.is_some() {
            let mut cloned = batch.clone();
            cloned.selection = None;
            dense_holder = cloned;
            &dense_holder
        } else {
            batch
        };
        let view = HostBatchView::from_row_vector(view_batch, Some(&self.program.used_cols))?;

        let num_words = num_rows.div_ceil(64);
        let mut est_bytes = 0usize;
        for spec in &self.lane_outputs {
            let val_bytes = match spec.data_type {
                DataType::Boolean => num_words.saturating_mul(size_of::<u64>()),
                DataType::Int8 | DataType::UInt8 => num_rows,
                DataType::Int16 | DataType::UInt16 => num_rows.saturating_mul(2),
                DataType::Int32 | DataType::UInt32 | DataType::Float32 | DataType::Date32 => {
                    num_rows.saturating_mul(4)
                }
                DataType::Int64
                | DataType::UInt64
                | DataType::Float64
                | DataType::TimestampMicros => num_rows.saturating_mul(8),
                DataType::Decimal(..) => num_rows.saturating_mul(16),
                _ => 0,
            };
            est_bytes = est_bytes
                .saturating_add(val_bytes)
                .saturating_add(num_words.saturating_mul(size_of::<u64>()));
        }
        let mut scratch = EvalScratchGuard::default();
        if let Err(err) = scratch.try_reserve_total(est_bytes) {
            return Some(Err(ExecError::from_vector(err)));
        }

        let mut mats: Vec<MaterializedLaneOut> = self
            .lane_outputs
            .iter()
            .map(|spec| MaterializedLaneOut::new(&spec.data_type, num_rows))
            .collect();

        let had_error = with_lane_regs(num_regs, |regs| {
            if let Some(sel_indices) = view.sel_slice() {
                let active_n = sel_indices.len();
                let mut base = 0usize;
                while base < active_n {
                    let tile_len = (active_n - base).min(TILE_LANES);
                    let full_mask = tile_mask_for_len(tile_len);
                    // SAFETY: `view` borrows live column and selection slices for `0..active_n`.
                    let out = unsafe {
                        eval_tile(
                            &self.program,
                            view.cols_slice(),
                            &mut [],
                            Some(sel_indices),
                            base,
                            tile_len,
                            regs,
                        )
                    };
                    if out.error_mask != 0 {
                        return true;
                    }
                    for (spec, mat) in self.lane_outputs.iter().zip(mats.iter_mut()) {
                        mat.write_sparse_tile(
                            sel_indices,
                            base,
                            tile_len,
                            full_mask,
                            regs,
                            spec.reg.0 as usize,
                        );
                    }
                    base += tile_len;
                }
            } else {
                let mut base = 0usize;
                let mut word_idx = 0usize;
                while base < num_rows {
                    let tile_len = (num_rows - base).min(TILE_LANES);
                    let full_mask = tile_mask_for_len(tile_len);
                    let init_mask = match dense_sel_bm {
                        Some(bm) => bm.get_word(word_idx) & full_mask,
                        None => full_mask,
                    };
                    if init_mask != 0 {
                        // SAFETY: `view` borrows live dense column slices for `0..num_rows`.
                        let out = unsafe {
                            eval_tile_masked(
                                &self.program,
                                view.cols_slice(),
                                &mut [],
                                None,
                                base,
                                tile_len,
                                init_mask,
                                regs,
                            )
                        };
                        if out.error_mask != 0 {
                            return true;
                        }
                        for (spec, mat) in self.lane_outputs.iter().zip(mats.iter_mut()) {
                            mat.write_dense_tile(
                                base,
                                word_idx,
                                tile_len,
                                init_mask,
                                regs,
                                spec.reg.0 as usize,
                            );
                        }
                    }
                    base += tile_len;
                    word_idx += 1;
                }
            }
            false
        });
        if had_error {
            // Fall back to `ProjectOp`'s `CompiledProgram` so error code, formatted message,
            // and lazy compact retry semantics stay 100% canonical.
            return None;
        }

        let mut fb_cols: Vec<Option<Vector>> = if let Some(fb) = &self.fallback_program {
            match fb.eval_checked_active(batch, batch.selection.as_ref()) {
                Ok(cols) => cols.into_iter().map(Some).collect(),
                Err(err)
                    if batch.selection.is_some()
                        && !fb.is_infallible()
                        && !matches!(
                            err.code,
                            goose_ir::ErrorCode::Cancelled
                                | goose_ir::ErrorCode::MemoryLimitExceeded
                        ) =>
                {
                    return None;
                }
                Err(err) => return Some(Err(err)),
            }
        } else {
            Vec::new()
        };

        let mut lane_vecs: Vec<Option<Vector>> = mats
            .into_iter()
            .map(|m| Some(m.into_vector(num_rows)))
            .collect();

        let mut cols = Vec::with_capacity(self.slots.len());
        for slot in &self.slots {
            match slot {
                ProjectSlot::PassThrough(col_idx) => cols.push(batch.columns[*col_idx].clone()),
                ProjectSlot::Constant(sv) => cols.push(Vector::new_constant(sv.clone(), num_rows)),
                ProjectSlot::LaneOut(idx) => {
                    cols.push(lane_vecs[*idx].take().expect("lane output slot used once"));
                }
                ProjectSlot::Fallback(idx) => {
                    cols.push(fb_cols[*idx].take().expect("fallback slot used once"));
                }
            }
        }
        Some(Ok(cols))
    }
}
