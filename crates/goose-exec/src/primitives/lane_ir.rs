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

pub(crate) mod allocation;
pub(crate) mod dictionary;
pub(crate) mod eval;
mod gather;
pub(crate) mod host_call;
pub(crate) mod load;
pub(crate) mod lower;
pub(crate) mod materializer;
pub(crate) mod operators;
pub(crate) mod predicate;
pub(crate) mod vec_materializer;

use std::sync::Arc;

pub use eval::eval_tile;
pub(crate) use eval::eval_tile_masked_with_bounds;
pub(crate) use eval::eval_tile_masked_with_host;
#[cfg(feature = "test-utils")]
pub use eval::run_program_batch;
use goose_function::FuncRegistry;
use goose_function::FunctionError;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::UnaryOp;
use goose_vector::RowVector;
use goose_vector::Vector;
pub use host_call::TileHostEnv;
pub use host_call::TileVecFile;
pub use lower::LaneLowerer;
pub(crate) use operators::LaneProjectEval;
pub(crate) use predicate::TilePredicate;

use crate::error::ExecError;
use crate::expr_compile::prepare::BoundSlot;
use crate::expr_compile::prepare::decimal_column_max_abs;
use crate::expr_compile::prepare::decimal_column_within_precision;
use crate::expr_compile::prepare::matches_input_bindings;
use crate::expr_compile::prepare::physical_type_compatible;
use crate::primitives::lane_ir::host_call::HostCallSpec;
use crate::primitives::span::Wide128;

/// Number of lanes processed per word-aligned CPU tile (1 bit per lane in `u64`).
pub const TILE_LANES: usize = 64;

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
    HostError = 6,
}

impl KernelErrorKind {
    pub fn into_exec_error(self) -> ExecError {
        match self {
            Self::None => ExecError::internal("No kernel error recorded"),
            Self::DivisionByZero => ExecError::division_by_zero("Division by zero"),
            Self::Overflow => ExecError::overflow("Integer arithmetic overflow"),
            Self::DecimalOverflow => ExecError::overflow("Decimal arithmetic overflow"),
            Self::InvalidCast => ExecError::overflow("Invalid numeric cast"),
            Self::InlineStringTooLong => {
                ExecError::internal("String key exceeded inline packing width")
            }
            Self::HostError => ExecError::internal("Host vector callout error"),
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
    /// Non-fixed-width (`Utf8`, `Binary`, `Variant`, `Null`) value stored in [`TileVecFile`],
    /// with its 64-lane validity bitmask mirrored in `TileRegisterFile::valid`.
    Vector = 5,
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
    /// Keep lanes where `src` is NULL (`valid[src] == 0`; used for `COALESCE` short-circuit).
    IsNull = 3,
}

/// Maximum nesting depth of [`LaneInst::PushMask`] / [`LaneInst::PopMask`] scopes.
pub const MAX_MASK_STACK: usize = 16;

/// Typed lane-level SSA instructions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LaneInst {
    /// Read only the referenced field of live build handles. String grouping
    /// keys can request an inline packed word instead of a vector.
    GatherTuple {
        dst: Reg,
        table_id: u16,
        slot: Reg,
        field: u16,
        ty: LaneType,
        pack: Option<u8>,
    },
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
    /// True division of integer inputs with a single rounding to Float64.
    IntegerRatio { dst: Reg, lhs: Reg, rhs: Reg },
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
    /// Align decimal operands as part of addition or subtraction. An explicit
    /// cast is a separate definition even if the requested scale is identical.
    ScaledAddSub128 {
        dst: Reg,
        lhs: (Reg, i8),
        rhs: (Reg, i8),
        subtract: bool,
        max_precision: u8,
        target_scale: i8,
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
        /// Only a decimal CAST expression carries its original precision.
        from_precision: Option<u8>,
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

    /// SQL three-valued AND (`FALSE AND NULL = FALSE`).
    BoolAnd { dst: Reg, lhs: Reg, rhs: Reg },
    /// SQL three-valued OR (`TRUE OR NULL = TRUE`).
    BoolOr { dst: Reg, lhs: Reg, rhs: Reg },
    /// SQL three-valued NOT.
    BoolNot { dst: Reg, src: Reg },

    /// Select the true branch only for valid, true conditions. A missing
    /// alternative makes the other lanes NULL without a dedicated register.
    Select {
        dst: Reg,
        cond: Reg,
        then_val: Reg,
        else_val: Option<Reg>,
        ty: LaneType,
    },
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
        /// Key packing narrows a coefficient without a SQL cast.
        from_precision: Option<u8>,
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
    #[cfg(feature = "test-utils")]
    StoreCol {
        out_idx: u16,
        src: Reg,
        ty: LaneType,
    },
    /// Apply boolean predicate register `src` to the tile's active mask (`active &= valid & val`).
    /// Subsequent instructions only check errors on surviving active lanes.
    /// The last conjunct can count survivors before physical register reuse.
    EmitMask {
        src: Reg,
        /// A terminal integer comparison can feed the mask directly without
        /// materializing a broadcast literal or a boolean destination.
        compare: Option<(CmpOp, u64, LaneType)>,
        metric_slot: Option<u16>,
    },

    /// Save the current `active_mask` on the mask stack and narrow it using
    /// register `src` under `mode`, preventing dead branches (`CASE`/`AND`/`OR`/`COALESCE`)
    /// from recording spurious errors into `err_bits` or invoking host kernels on inactive lanes.
    PushMask { src: Reg, mode: MaskPushMode },
    /// Save the current `active_mask` on the mask stack without modifying it (paired with
    /// [`LaneInst::NarrowMask`] and [`LaneInst::PopMask`] for constant-depth `CASE`/`COALESCE`).
    SaveMask,
    /// Narrow the current `active_mask` in-place using register `src` under `mode`.
    NarrowMask { src: Reg, mode: MaskPushMode },
    /// Restore the saved `active_mask` from the top of the mask stack.
    PopMask,

    /// Load a non-fixed-width (`Utf8`, `Binary`, `Variant`, `Null`) column from
    /// `TileHostEnv::batch` into vector register `dst`, honoring `active_mask`.
    LoadVecCol { dst: Reg, col_idx: u16 },
    /// Broadcast a non-fixed-width literal from `LaneProgram::const_vecs[const_idx]` into vector
    /// register `dst`.
    ConstVec { dst: Reg, const_idx: u16 },
    /// Invoke `LaneProgram::host_calls[call_idx]` strictly over the lanes set in `active_mask`,
    /// writing fixed-width results into `TileRegisterFile` or variable-width results into
    /// `TileVecFile`.
    CallVectorFn { dst: Reg, call_idx: u16 },
}

/// Typed SSA instructions and their input contract for CPU tile execution.
#[derive(Clone, Debug)]
pub struct LaneProgram {
    pub insts: Vec<LaneInst>,
    pub reg_types: Vec<LaneType>,
    pub used_cols: Vec<bool>,
    input_schema: Arc<Schema>,
    input_bindings: Vec<Arc<[BoundSlot]>>,
    checked_slots: Vec<usize>,
    intermediate_filters: Vec<Box<[Reg]>>,
    /// The SSA prefix whose definitions remain available for diagnostics.
    /// An allocated program must capture the failing instruction instead.
    direct_fault_regs: Option<usize>,
    /// Maps `Reg(r)` to its dense slot in [`TileVecFile::slots`] (`u16::MAX` for fixed regs).
    /// Empty when `vec_slot_types` is empty.
    reg_vec_slot: Vec<u16>,
    /// Logical data type of each [`LaneType::Vector`] slot.
    pub(crate) vec_slot_types: Vec<DataType>,
    /// Non-fixed literal table referenced by [`LaneInst::ConstVec`].
    pub(crate) const_vecs: Vec<ScalarValue>,
    /// Host vector callout table referenced by [`LaneInst::CallVectorFn`].
    pub(crate) host_calls: Vec<HostCallSpec>,
    /// Last instruction index that reads each vector slot (`u32::MAX` if live out).
    pub(crate) vec_slot_last_use: Vec<u32>,
    /// Base input column indices read via [`LaneInst::LoadVecCol`].
    loaded_vec_cols: Vec<usize>,
    /// True iff evaluating this program requires a [`TileHostEnv`].
    has_host_ops: bool,
}

impl LaneProgram {
    /// Validate the entire input binding once before exposing physical column spans.
    /// Decimal casts and guards may rely on the declared coefficient precision.
    pub(crate) fn matches_input(&self, batch: &RowVector) -> bool {
        matches_input_bindings(
            &self.input_schema,
            &batch.schema,
            self.input_bindings.iter().flat_map(|slots| slots.iter()),
        ) && self.matches_columns(batch)
    }

    /// Validate the entire input binding once and record per-column `Dec64` upper magnitude
    /// bounds for decimal columns checked by the contract.
    pub(crate) fn matches_input_with_bounds(
        &self,
        batch: &RowVector,
        bounds: &mut Vec<u64>,
    ) -> bool {
        if !matches_input_bindings(
            &self.input_schema,
            &batch.schema,
            self.input_bindings.iter().flat_map(|slots| slots.iter()),
        ) || self.input_schema.len() != batch.columns.len()
        {
            return false;
        }
        bounds.clear();
        bounds.resize(batch.columns.len(), WIDE_DEC64_BOUND);
        for &slot in &self.checked_slots {
            let dt = &self.input_schema.field(slot).data_type;
            let col = &batch.columns[slot];
            if !physical_type_compatible(col, dt) {
                return false;
            }
            if let DataType::Decimal(p, _) = dt {
                let Some(max_abs) = decimal_column_max_abs(col, *p) else {
                    return false;
                };
                bounds[slot] = max_abs;
            }
        }
        true
    }

    fn matches_columns(&self, batch: &RowVector) -> bool {
        self.input_schema.len() == batch.columns.len()
            && self.checked_slots.iter().all(|&slot| {
                let dt = &self.input_schema.field(slot).data_type;
                let col = &batch.columns[slot];
                physical_type_compatible(col, dt)
                    && match dt {
                        DataType::Decimal(p, _) => decimal_column_within_precision(col, *p),
                        _ => true,
                    }
            })
    }

    #[inline]
    pub fn num_regs(&self) -> usize {
        self.reg_types.len()
    }

    #[inline]
    pub fn has_host_ops(&self) -> bool {
        self.has_host_ops
    }

    #[inline]
    pub(crate) fn vec_slot(&self, reg: Reg) -> usize {
        let slot = self.reg_vec_slot[reg.0 as usize];
        debug_assert_ne!(slot, u16::MAX, "register {reg:?} is not a vector register");
        usize::from(slot)
    }

    pub(in crate::primitives) fn constant_inputs(&self, batch: &RowVector) -> bool {
        let constant = |i| matches!(batch.columns.get(i), Some(Vector::Constant(_)));
        self.used_cols
            .iter()
            .enumerate()
            .all(|(col, &used)| !used || constant(col))
            && self.loaded_vec_cols.iter().copied().all(constant)
    }

    pub(crate) fn all_loaded_cols(&self) -> Vec<usize> {
        let mut cols: Vec<usize> = self
            .used_cols
            .iter()
            .enumerate()
            .filter_map(|(i, &used)| used.then_some(i))
            .collect();
        if !self.loaded_vec_cols.is_empty() {
            cols.extend_from_slice(&self.loaded_vec_cols);
            cols.sort_unstable();
            cols.dedup();
        }
        cols
    }

    pub(crate) fn filter_counts(&self) -> FilterCounts<'_> {
        FilterCounts {
            predicates: &self.intermediate_filters,
            rows: vec![0; self.intermediate_filters.len()],
        }
    }
}

/// Per-batch output counts for filters preceding the final filter in a fused chain.
/// No scratch allocation for programs with at most one filter.
pub(crate) struct FilterCounts<'a> {
    predicates: &'a [Box<[Reg]>],
    rows: Vec<u64>,
}

impl FilterCounts<'_> {
    /// Read the predicate registers only after the consumer accepts the tile.
    pub(crate) fn record(&mut self, regs: &TileRegisterFile, mut active: u64) {
        for (predicates, count) in self.predicates.iter().zip(&mut self.rows) {
            for &src in predicates {
                active &= regs.true_mask(src);
                if active == 0 {
                    // The kernel can exit early. Later registers may belong to a prior tile.
                    return;
                }
            }
            *count += u64::from(active.count_ones());
        }
    }

    pub(crate) fn into_outputs(self, final_rows: u64) -> impl Iterator<Item = u64> + use<> {
        self.rows.into_iter().chain(std::iter::once(final_rows))
    }
}

/// Sentinel [`TileRegisterFile::dec64_bound`] value indicating full 128-bit `(lo, hi)` storage.
/// Any value `< (1 << 63)` means every lane in `0..tile_len` is held in `lo` as a signed `i64`
/// with `|v| <= dec64_bound`, and `hi` is omitted.
pub const WIDE_DEC64_BOUND: u64 = u64::MAX;

/// Reusable per-driver scratch register file for 64-lane CPU tile execution
/// (allocated once per driver, zero allocations per batch/tile).
#[repr(align(64))]
pub struct TileFrame {
    pub lo: Vec<[u64; TILE_LANES]>,
    pub hi: Vec<[i64; TILE_LANES]>,
    pub valid: Vec<u64>,
    pub dec64_bound: Vec<u64>,
}

pub use TileFrame as TileRegisterFile;

impl TileFrame {
    #[inline(always)]
    pub fn is_dec64(&self, reg: usize) -> bool {
        (self.dec64_bound[reg] as i64) >= 0
    }

    #[inline(always)]
    pub fn wide_lane(&self, reg: usize, lane: usize) -> Wide128 {
        let lo = self.lo[reg][lane];
        let hi = if self.is_dec64(reg) {
            (lo as i64) >> 63
        } else {
            self.hi[reg][lane]
        };
        Wide128 { lo, hi }
    }

    #[inline(always)]
    pub(crate) fn mark_wide(&mut self, reg: usize) {
        self.dec64_bound[reg] = WIDE_DEC64_BOUND;
    }

    #[inline]
    fn true_mask(&self, src: Reg) -> u64 {
        let idx = src.0 as usize;
        self.valid[idx] & self.lo[idx][0]
    }

    /// Heap storage retained by a driver with a fixed program. COUNT(*) alone
    /// needs no registers and all four vectors stay empty.
    pub(super) fn bytes_for_program(program: &LaneProgram) -> usize {
        let per_reg = size_of::<[u64; TILE_LANES]>()
            + size_of::<[i64; TILE_LANES]>()
            + size_of::<u64>()
            + size_of::<u64>();
        program.num_regs().saturating_mul(per_reg)
    }

    pub fn for_program(program: &LaneProgram) -> Self {
        let n = program.num_regs();
        Self {
            lo: vec![[0u64; TILE_LANES]; n],
            hi: vec![[0i64; TILE_LANES]; n],
            valid: vec![0u64; n],
            dec64_bound: vec![WIDE_DEC64_BOUND; n],
        }
    }

    #[inline]
    pub(super) fn ensure_layout(&mut self, num_regs: usize, wide: usize) {
        if self.hi.len() < wide {
            self.hi.resize(wide, [0i64; TILE_LANES]);
        }
        if self.lo.len() < num_regs {
            self.lo.resize(num_regs, [0u64; TILE_LANES]);
            self.valid.resize(num_regs, 0);
            self.dec64_bound.resize(num_regs, WIDE_DEC64_BOUND);
        }
    }
}

/// Slice window describing one 64-lane tile and its active-lane mask.
#[derive(Clone, Copy)]
pub(crate) struct TileSlice<'a> {
    pub sel: Option<&'a [u32]>,
    pub base_idx: usize,
    pub tile_len: usize,
    pub active_mask: u64,
}

impl TileSlice<'_> {
    #[inline]
    pub(in crate::primitives) fn row_id(&self, lane: usize) -> u32 {
        let pos = self.base_idx + lane;
        self.sel.map_or(pos as u32, |rows| rows[pos])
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
    // A physical slot may have several definitions. Only the instruction
    // that stopped the tile can read its still-live input operands.
    fault_witness: Option<(Reg, u8)>,
    pub(in crate::primitives) fault_pc: Option<u32>,
}

impl TileOutcome {
    pub(in crate::primitives) fn overflow(mask: u64) -> Self {
        Self {
            active_mask: mask,
            error_mask: mask,
            error_kind: KernelErrorKind::Overflow,
            fault_witness: None,
            fault_pc: None,
        }
    }

    /// Recover the ordinary diagnostic for the first live fault, returning exact host callout
    /// errors captured in `vecs` directly when present.
    #[cold]
    pub(crate) fn sql_error_with_host(
        &self,
        program: &LaneProgram,
        regs: &TileRegisterFile,
        vecs: Option<&mut TileVecFile>,
    ) -> Option<exn::Exn<ExecError>> {
        if self.error_kind == KernelErrorKind::HostError {
            return vecs.and_then(TileVecFile::take_host_error);
        }
        self.sql_error(program, regs)
    }

    /// Always recovers a concrete SQL [`ExecError`] for an active tile fault (`error_mask != 0`).
    #[cold]
    pub(crate) fn into_exec_error_with_host(
        self,
        program: &LaneProgram,
        regs: &TileRegisterFile,
        vecs: Option<&mut TileVecFile>,
    ) -> exn::Exn<ExecError> {
        self.sql_error_with_host(program, regs, vecs)
            .unwrap_or_else(|| exn::Exn::new(self.error_kind.into_exec_error()))
    }

    /// Recover the ordinary diagnostic for the first live arithmetic or cast fault.
    /// Call before reusing the registers, with the same checked program.
    #[cold]
    pub fn sql_error(
        &self,
        program: &LaneProgram,
        regs: &TileRegisterFile,
    ) -> Option<exn::Exn<ExecError>> {
        let (failed, lane) = self.fault_witness?;
        let candidates = if let Some(pc) = self.fault_pc {
            std::slice::from_ref(program.insts.get(pc as usize)?)
        } else if usize::from(failed.0) < program.direct_fault_regs? {
            program.insts.as_slice()
        } else {
            return None;
        };
        let expected = match self.error_kind {
            KernelErrorKind::DivisionByZero => ErrorCode::DivisionByZero,
            KernelErrorKind::Overflow
            | KernelErrorKind::InvalidCast
            | KernelErrorKind::DecimalOverflow => ErrorCode::Overflow,
            _ => return None,
        };

        // Virtual definitions are immutable. Physical operands are read
        // immediately before any later instruction can reuse their slots.
        let lane = usize::from(lane);
        let read = |reg: Reg| {
            let i = usize::from(reg.0);
            if regs.valid.get(i)? & (1_u64 << lane) == 0 {
                return None;
            }
            Some((i, regs.lo.get(i)?[lane]))
        };
        let operand = |reg| {
            let (i, bits) = read(reg)?;
            let value = match program.reg_types.get(i)? {
                LaneType::I64 => ScalarValue::Int64(bits as i64),
                LaneType::U64 => ScalarValue::UInt64(bits),
                // The ordinary Float32 cast also widens before rounding to an integer.
                LaneType::F64 => ScalarValue::Float64(f64::from_bits(bits)),
                _ => return None,
            };
            Some(Vector::new_constant(value, 1))
        };
        let decimal = |reg, precision, scale| {
            let (i, _) = read(reg)?;
            let coeff = regs.wide_lane(i, lane).to_i128();
            Some(Vector::new_constant(
                ScalarValue::Decimal128(coeff, precision, scale),
                1,
            ))
        };
        let integer_target = |to| match to {
            LaneType::I64 => Some(DataType::Int64),
            LaneType::U64 => Some(DataType::UInt64),
            _ => None,
        };
        let registry = FuncRegistry::get();
        let diagnostic = |result: exn::Result<Vector, FunctionError>| {
            let err = result.err()?;
            (err.code == expected).then(|| ExecError::from_function(err))
        };
        let cast = |arg: Vector, target| diagnostic(registry.eval_cast(&arg, None, &target));
        for inst in candidates {
            let (op, lhs, rhs) = match *inst {
                LaneInst::Add64 { dst, lhs, rhs, .. } if dst == failed => (BinaryOp::Add, lhs, rhs),
                LaneInst::Sub64 { dst, lhs, rhs, .. } if dst == failed => (BinaryOp::Sub, lhs, rhs),
                LaneInst::Mul64 { dst, lhs, rhs, .. } if dst == failed => (BinaryOp::Mul, lhs, rhs),
                LaneInst::Div64 { dst, lhs, rhs, .. } if dst == failed => {
                    (BinaryOp::IntDiv, lhs, rhs)
                }
                LaneInst::Rem64 { dst, lhs, rhs, .. } if dst == failed => (BinaryOp::Mod, lhs, rhs),
                LaneInst::IntegerRatio { dst, lhs, rhs } if dst == failed => {
                    (BinaryOp::Div, lhs, rhs)
                }
                LaneInst::Neg64 { dst, src, .. } if dst == failed => {
                    return diagnostic(registry.eval_unary(
                        UnaryOp::Neg,
                        &operand(src)?,
                        None,
                        &DataType::Int64,
                    ));
                }
                LaneInst::Cast64 {
                    dst,
                    src,
                    to,
                    try_cast: false,
                    ..
                } if dst == failed => return cast(operand(src)?, integer_target(to)?),
                LaneInst::Narrow128To64 {
                    dst,
                    src,
                    to,
                    from_precision: Some(precision),
                    decimal_scale: 0,
                    try_cast: false,
                } if dst == failed => {
                    return cast(decimal(src, precision, 0)?, integer_target(to)?);
                }
                LaneInst::Scale128 {
                    dst,
                    src,
                    from_precision: Some(precision),
                    from_scale,
                    to_scale,
                    max_precision,
                } if dst == failed => {
                    return cast(
                        decimal(src, precision, from_scale)?,
                        DataType::Decimal(max_precision, to_scale),
                    );
                }
                _ => continue,
            };
            let left = operand(lhs)?;
            let ty = if op == BinaryOp::Div {
                DataType::Float64
            } else {
                left.data_type()
            };
            return diagnostic(registry.eval_binary(op, &left, &operand(rhs)?, None, &ty));
        }
        None
    }
}

#[inline(always)]
pub(crate) fn tile_mask_for_len(tile_len: usize) -> u64 {
    if tile_len >= TILE_LANES {
        u64::MAX
    } else if tile_len == 0 {
        0
    } else {
        (1u64 << tile_len) - 1
    }
}
