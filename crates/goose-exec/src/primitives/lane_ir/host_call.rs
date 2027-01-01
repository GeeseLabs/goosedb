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

//! Host vector callout (`CallVectorFn`) metadata, side-car [`TileVecFile`] storage for
//! non-fixed-width SSA registers (`Utf8`, `Binary`, `Variant`, `Null`), and active-mask-isolated
//! tile execution dispatch.

mod convert;
mod try_eval;

use std::fmt;
use std::sync::Arc;

pub(crate) use convert::append_vec_lane_binary;
pub(crate) use convert::append_vec_lane_utf8;
use convert::build_merged_vec;
use convert::compute_dense_valid_mask;
use convert::compute_vec_valid_mask;
use convert::eval_dynamic_in;
use convert::eval_nullif_validity;
use convert::eval_scalar_host;
use convert::materialize_reg_lanes;
use convert::scatter_vec_to_reg;
pub(crate) use convert::variant_lane_bytes;
use goose_function::CompiledLikeMatcher;
use goose_function::CompiledRegexMatcher;
use goose_function::FuncRegistry;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::UnaryOp;
use goose_vector::DecodedRow;
use goose_vector::RowVector;
use goose_vector::Vector;
use try_eval::eval_try_subprogram;

use crate::error::ExecError;
use crate::expr_compile::dag::Binary;
use crate::expr_compile::dag::Scalar;
use crate::expr_compile::dag::Unary;
use crate::expr_compile::matchers::CompiledInSet;
use crate::expr_compile::matchers::CompiledShortPrefix;
use crate::primitives::compact::decode_mask_lanes;
use crate::primitives::lane_ir::KernelErrorKind;
use crate::primitives::lane_ir::LaneProgram;
use crate::primitives::lane_ir::LaneType;
use crate::primitives::lane_ir::Reg;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::TileSlice;
use crate::primitives::lane_ir::eval::TileStepCtx;
use crate::primitives::lane_ir::tile_mask_for_len;
use crate::primitives::span::ColumnSpan;

/// Input argument descriptor for [`HostCallSpec`].
#[derive(Clone, Debug)]
pub(crate) struct HostArg {
    pub(crate) reg: Reg,
    pub(crate) lane_ty: LaneType,
    pub(crate) data_type: DataType,
}

/// Host vector kernel invoked by [`crate::primitives::lane_ir::LaneInst::CallVectorFn`].
#[derive(Clone)]
pub(crate) enum HostCallOp {
    FinalizePartial {
        specs: Arc<Vec<crate::operators::hash_agg::AggSpec>>,
        index: usize,
    },
    Unary(Unary),
    Binary(Binary),
    Cast {
        try_cast: bool,
    },
    Between {
        negated: bool,
    },
    NullIfValidity {
        negated: bool,
    },
    ScalarFn(Scalar),
    VariantFieldPath {
        fields: Vec<String>,
        as_text: bool,
    },
    InList {
        negated: bool,
    },
    LiteralIn(CompiledInSet),
    ShortPrefixIn(CompiledShortPrefix),
    CompiledLike(CompiledLikeMatcher),
    CompiledRegex(CompiledRegexMatcher),
    TrySubprogram {
        program: Arc<LaneProgram>,
        result_reg: Reg,
        result_lane_ty: LaneType,
        result_dt: DataType,
        /// Outer registers copied into child registers `0..captured.len()`.
        captured: Box<[(Reg, LaneType, DataType)]>,
    },
}

impl fmt::Debug for HostCallOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unary(e) => f.debug_tuple("Unary").field(&e.op).finish(),
            Self::Binary(e) => f.debug_tuple("Binary").field(&e.op).finish(),
            Self::Cast { try_cast } => f.debug_struct("Cast").field("try_cast", try_cast).finish(),
            Self::Between { negated } => {
                f.debug_struct("Between").field("negated", negated).finish()
            }
            Self::NullIfValidity { negated } => f
                .debug_struct("NullIfValidity")
                .field("negated", negated)
                .finish(),
            Self::FinalizePartial { index, .. } => {
                f.debug_tuple("FinalizePartial").field(index).finish()
            }
            Self::ScalarFn(e) => f.debug_tuple("ScalarFn").field(&e.func).finish(),
            Self::VariantFieldPath { fields, as_text } => f
                .debug_struct("VariantFieldPath")
                .field("fields", fields)
                .field("as_text", as_text)
                .finish(),
            Self::InList { negated } => f.debug_struct("InList").field("negated", negated).finish(),
            Self::LiteralIn(_) => f.write_str("LiteralIn(..)"),
            Self::ShortPrefixIn(_) => f.write_str("ShortPrefixIn(..)"),
            Self::CompiledLike(_) => f.write_str("CompiledLike(..)"),
            Self::CompiledRegex(_) => f.write_str("CompiledRegex(..)"),
            Self::TrySubprogram {
                result_reg,
                result_dt,
                ..
            } => f
                .debug_struct("TrySubprogram")
                .field("result_reg", result_reg)
                .field("result_dt", result_dt)
                .finish(),
        }
    }
}

/// Metadata stored in [`LaneProgram`] for one
/// [`crate::primitives::lane_ir::LaneInst::CallVectorFn`].
#[derive(Clone, Debug)]
pub(crate) struct HostCallSpec {
    pub(crate) op: HostCallOp,
    pub(crate) args: Box<[HostArg]>,
    pub(crate) output_type: DataType,
    pub(crate) dst_lane_ty: LaneType,
}

/// Tile-scoped storage for one [`LaneType::Vector`] SSA register.
///
/// Invariant: every lane bit set in `TileRegisterFile::valid[reg]` is guaranteed to have a
/// non-null value addressable in this slot (`Constant` covers all lanes, `Dense` is indexed
/// directly by `lane in 0..tile_len`, `Sparse` is indexed by popcount of lower bits in
/// `lanes_mask` and satisfies `(valid[reg] & !lanes_mask) == 0`). When `exact_nulls` is `true`,
/// the backing [`Vector`]'s own null bitmap matches `TileRegisterFile::valid[reg]` on every
/// covered lane, enabling zero-copy pass-through into host kernels even when NULLs are present.
#[derive(Clone, Debug)]
pub(crate) enum TileVecValue {
    AllNull,
    Constant(ScalarValue),
    Dense {
        values: Vector,
        exact_nulls: bool,
    },
    Sparse {
        lanes_mask: u64,
        values: Vector,
        exact_nulls: bool,
    },
}

impl TileVecValue {
    #[inline]
    pub(crate) fn with_exact_nulls(mut self, keep: bool) -> Self {
        if !keep {
            match &mut self {
                Self::Dense { exact_nulls, .. } | Self::Sparse { exact_nulls, .. } => {
                    *exact_nulls = false;
                }
                Self::AllNull | Self::Constant(_) => {}
            }
        }
        self
    }

    #[inline]
    pub(crate) fn decoded_at(&self, lane: usize) -> Option<DecodedRow<'_>> {
        match self {
            Self::AllNull => None,
            Self::Constant(sv) => (!sv.is_null()).then_some(DecodedRow::Constant(sv)),
            Self::Dense { values, .. } => values.decoded_row(lane),
            Self::Sparse {
                lanes_mask, values, ..
            } => {
                if (*lanes_mask >> lane) & 1 == 0 {
                    return None;
                }
                let local = (*lanes_mask & ((1u64 << lane) - 1)).count_ones() as usize;
                values.decoded_row(local)
            }
        }
    }
}

/// Side-car register storage for [`LaneType::Vector`] slots and exact host callout errors.
///
/// Stays completely empty (`slots.is_empty()`) when a [`LaneProgram`] contains no vector
/// registers.
#[derive(Default)]
pub struct TileVecFile {
    pub(crate) slots: Vec<TileVecValue>,
    pub(crate) slot_bytes: Vec<usize>,
    pub(crate) pinned: Vec<bool>,
    pub(crate) host_error: Option<exn::Exn<ExecError>>,
    /// Reusable argument scratch buffer shared across `CallVectorFn` invocations to avoid
    /// per-tile heap allocations.
    pub(crate) args_scratch: Vec<Vector>,
}

impl TileVecFile {
    pub fn for_program(program: &LaneProgram) -> Self {
        let n = program.vec_slot_types.len();
        Self {
            slots: vec![TileVecValue::AllNull; n],
            slot_bytes: vec![0; n],
            pinned: vec![false; n],
            host_error: None,
            args_scratch: Vec::new(),
        }
    }

    /// Releases any temporary per-tile `Vector` allocations held in vector slots.
    #[inline]
    pub(crate) fn clear_tile(&mut self) {
        self.slots.fill(TileVecValue::AllNull);
        self.slot_bytes.fill(0);
        self.pinned.fill(false);
    }

    /// Drops a dead intermediate vector slot immediately after its last consuming host call,
    /// releasing its `eval_memory` charge unless pinned by a zero-copy aliasing downstream op.
    #[inline]
    pub(crate) fn retire_slot(&mut self, slot: usize) {
        if self.pinned[slot] {
            return;
        }
        self.slots[slot] = TileVecValue::AllNull;
        let bytes = std::mem::take(&mut self.slot_bytes[slot]);
        if bytes != 0 {
            goose_vector::eval_memory::release_eval_bytes(bytes);
        }
    }

    #[inline]
    pub(crate) fn take_host_error(&mut self) -> Option<exn::Exn<ExecError>> {
        self.host_error.take()
    }
}

/// Host execution context passed alongside [`crate::primitives::lane_ir::TileRegisterFile`] when
/// evaluating a [`LaneProgram`] that contains host vector instructions.
pub struct TileHostEnv<'a> {
    pub batch: &'a RowVector,
    pub vecs: &'a mut TileVecFile,
}

#[inline]
pub(crate) fn record_host_error(
    ctx: &mut TileStepCtx<'_>,
    vecs: &mut TileVecFile,
    err: exn::Exn<ExecError>,
) {
    if ctx.errors.mask == 0 {
        vecs.host_error = Some(err);
    }
    ctx.errors
        .record_mask(ctx.active_mask, KernelErrorKind::HostError, None);
}

/// Evaluates [`crate::primitives::lane_ir::LaneInst::LoadVecCol`].
pub(crate) fn eval_load_vec_col(
    program: &LaneProgram,
    ctx: &mut TileStepCtx<'_>,
    host: &mut TileHostEnv<'_>,
    dst: Reg,
    col_idx: u16,
    slice: TileSlice<'_>,
) {
    let d = dst.0 as usize;
    let slot = program.vec_slot(dst);
    let active = ctx.active_mask & tile_mask_for_len(ctx.tile_len);
    let col = host.batch.column(usize::from(col_idx));
    if active == 0 {
        ctx.regs.valid[d] = 0;
        host.vecs.slots[slot] = TileVecValue::AllNull;
        return;
    }

    if let Vector::Constant(cv) = col {
        let sv = cv.value();
        if sv.is_null() {
            ctx.regs.valid[d] = 0;
            host.vecs.slots[slot] = TileVecValue::AllNull;
        } else {
            ctx.regs.valid[d] = active;
            host.vecs.slots[slot] = TileVecValue::Constant(sv.clone());
        }
        return;
    }

    let full_mask = tile_mask_for_len(ctx.tile_len);
    if slice.sel.is_none() && active == full_mask {
        let sliced = col.slice(slice.base_idx, ctx.tile_len);
        let valid = compute_dense_valid_mask(&sliced, ctx.tile_len, active);
        ctx.regs.valid[d] = valid;
        host.vecs.slots[slot] = if valid == 0 {
            TileVecValue::AllNull
        } else {
            TileVecValue::Dense {
                values: sliced,
                exact_nulls: true,
            }
        };
        return;
    }

    let mut lane_buf = [0u8; TILE_LANES];
    let k = decode_mask_lanes(active, &mut lane_buf);
    let lanes = &lane_buf[..k];
    let mut row_ids = [0u32; TILE_LANES];
    match slice.sel {
        Some(indices) => {
            for (i, &lane) in lanes.iter().enumerate() {
                row_ids[i] = indices[slice.base_idx + lane as usize];
            }
        }
        None => {
            for (i, &lane) in lanes.iter().enumerate() {
                row_ids[i] = (slice.base_idx + lane as usize) as u32;
            }
        }
    }
    let gathered = col.take_shared(&row_ids[..k]);
    let valid = compute_vec_valid_mask(&gathered, lanes);
    ctx.regs.valid[d] = valid;
    host.vecs.slots[slot] = if valid == 0 {
        TileVecValue::AllNull
    } else {
        TileVecValue::Sparse {
            lanes_mask: active,
            values: gathered,
            exact_nulls: true,
        }
    };
}

/// Evaluates [`crate::primitives::lane_ir::LaneInst::ConstVec`].
pub(crate) fn eval_const_vec(
    program: &LaneProgram,
    ctx: &mut TileStepCtx<'_>,
    host: &mut TileHostEnv<'_>,
    dst: Reg,
    const_idx: u16,
) {
    let d = dst.0 as usize;
    let slot = program.vec_slot(dst);
    let sv = &program.const_vecs[usize::from(const_idx)];
    let active = ctx.active_mask & tile_mask_for_len(ctx.tile_len);
    if active == 0 || sv.is_null() {
        ctx.regs.valid[d] = 0;
        host.vecs.slots[slot] = TileVecValue::AllNull;
    } else {
        ctx.regs.valid[d] = active;
        host.vecs.slots[slot] = TileVecValue::Constant(sv.clone());
    }
}

/// Evaluates [`crate::primitives::lane_ir::LaneInst::ConstNull`] when `ty == LaneType::Vector`.
pub(crate) fn eval_const_null_vec(
    program: &LaneProgram,
    ctx: &mut TileStepCtx<'_>,
    host: &mut TileHostEnv<'_>,
    dst: Reg,
) {
    let d = dst.0 as usize;
    let slot = program.vec_slot(dst);
    ctx.regs.valid[d] = 0;
    host.vecs.slots[slot] = TileVecValue::AllNull;
}

/// Evaluates [`crate::primitives::lane_ir::LaneInst::Select`] when `ty == LaneType::Vector`.
/// Returns `true` when execution must abort early due to an error (e.g. OOM).
pub(crate) fn eval_select_vec(
    program: &LaneProgram,
    ctx: &mut TileStepCtx<'_>,
    host: &mut TileHostEnv<'_>,
    dst: Reg,
    cond: Reg,
    then_val: Reg,
    else_val: Option<Reg>,
) -> bool {
    let (d, c, t) = (dst.0 as usize, cond.0 as usize, then_val.0 as usize);
    let dst_slot = program.vec_slot(dst);
    let then_slot = program.vec_slot(then_val);
    let dt = &program.vec_slot_types[dst_slot];

    let active = ctx.active_mask & tile_mask_for_len(ctx.tile_len);
    let take_then = ctx.regs.valid[c] & ctx.regs.lo[c][0] & active;
    let then_valid = take_then & ctx.regs.valid[t];

    let (else_slot_opt, else_valid) = match else_val {
        Some(e_reg) => {
            let e = e_reg.0 as usize;
            let take_else = (!take_then) & active;
            (Some(program.vec_slot(e_reg)), take_else & ctx.regs.valid[e])
        }
        None => (None, 0),
    };

    let dst_valid = then_valid | else_valid;
    ctx.regs.valid[d] = dst_valid;

    if dst_valid == 0 {
        host.vecs.slots[dst_slot] = TileVecValue::AllNull;
        return false;
    }
    if else_valid == 0 {
        let keep_exact = dst_valid == ctx.regs.valid[t];
        host.vecs.slots[dst_slot] = host.vecs.slots[then_slot]
            .clone()
            .with_exact_nulls(keep_exact);
        return false;
    }
    if then_valid == 0
        && let Some(es) = else_slot_opt
    {
        let e = else_val.expect("else_slot_opt implies else_val").0 as usize;
        let keep_exact = dst_valid == ctx.regs.valid[e];
        host.vecs.slots[dst_slot] = host.vecs.slots[es].clone().with_exact_nulls(keep_exact);
        return false;
    }

    let else_slot = else_slot_opt.expect("else_valid != 0 requires else_val");
    let mut lane_buf = [0u8; TILE_LANES];
    let k = decode_mask_lanes(dst_valid, &mut lane_buf);
    let lanes = &lane_buf[..k];
    let then_ref = &host.vecs.slots[then_slot];
    let else_ref = &host.vecs.slots[else_slot];
    let merged = build_merged_vec(dt, lanes, |i| {
        let lane = lanes[i] as usize;
        if (then_valid >> lane) & 1 != 0 {
            Some((then_ref, lane))
        } else {
            Some((else_ref, lane))
        }
    });
    match merged {
        Ok(values) => {
            host.vecs.slots[dst_slot] = TileVecValue::Sparse {
                lanes_mask: dst_valid,
                values,
                exact_nulls: true,
            };
            false
        }
        Err(err) => {
            record_host_error(ctx, host.vecs, err);
            true
        }
    }
}

/// Evaluates [`crate::primitives::lane_ir::LaneInst::CallVectorFn`] strictly over
/// `ctx.active_mask`.
///
/// Inactive lanes are never materialized or passed to the host vector kernel.
/// Returns `true` when execution must abort the tile loop due to an active-lane error.
pub(crate) fn eval_call_vector_fn(
    program: &LaneProgram,
    ctx: &mut TileStepCtx<'_>,
    host: &mut TileHostEnv<'_>,
    cols: &[ColumnSpan],
    slice: TileSlice<'_>,
    dst: Reg,
    call_idx: u16,
) -> bool {
    let spec = &program.host_calls[usize::from(call_idx)];

    if let HostCallOp::TrySubprogram {
        program: sub_program,
        result_reg,
        result_lane_ty,
        captured,
        ..
    } = &spec.op
    {
        return eval_try_subprogram(
            program,
            ctx,
            host,
            cols,
            slice,
            dst,
            crate::primitives::lane_ir::host_call::try_eval::TrySubSpec {
                sub_program,
                result_reg: *result_reg,
                result_lane_ty: *result_lane_ty,
                result_dt: &spec.output_type,
                captured,
            },
        );
    }

    let active = ctx.active_mask & tile_mask_for_len(ctx.tile_len);
    let d = dst.0 as usize;
    if active == 0 {
        ctx.regs.valid[d] = 0;
        if spec.dst_lane_ty == LaneType::Vector {
            let slot = program.vec_slot(dst);
            host.vecs.slots[slot] = TileVecValue::AllNull;
        } else {
            ctx.regs.lo[d][0] = 0;
        }
        return false;
    }

    let mut lane_buf = [0u8; TILE_LANES];
    let k = decode_mask_lanes(active, &mut lane_buf);
    let lanes = &lane_buf[..k];

    let mut args = std::mem::take(&mut host.vecs.args_scratch);
    args.clear();
    if args.capacity() < spec.args.len() {
        args.reserve(spec.args.len() - args.len());
    }
    for arg in &spec.args {
        match materialize_reg_lanes(
            program,
            ctx.regs,
            host.vecs,
            arg,
            active,
            lanes,
            ctx.tile_len,
        ) {
            Ok(v) => args.push(v),
            Err(err) => {
                args.clear();
                host.vecs.args_scratch = args;
                record_host_error(ctx, host.vecs, err);
                return true;
            }
        }
    }

    let call_mark = goose_vector::eval_memory::held_bytes();
    let out_res: exn::Result<Vector, ExecError> = match &spec.op {
        HostCallOp::FinalizePartial { specs, index } => {
            specs[*index].finalize_partial_column(&args)
        }
        HostCallOp::Unary(entry) => (entry.eval)(entry.op, &args[0], None, &spec.output_type)
            .map_err(ExecError::from_function),
        HostCallOp::Binary(entry) => {
            (entry.eval)(entry.op, &args[0], &args[1], None, &spec.output_type)
                .map_err(ExecError::from_function)
        }
        HostCallOp::Cast { try_cast } => {
            if *try_cast {
                goose_function::eval_try_cast(&args[0], None, &spec.output_type)
                    .map_err(ExecError::from_function)
            } else {
                goose_function::eval_cast(&args[0], None, &spec.output_type)
                    .map_err(ExecError::from_function)
            }
        }
        HostCallOp::Between { negated } => {
            let reg = FuncRegistry::get();
            let ge_entry = reg.binary(BinaryOp::GtEq).expect("registered GtEq");
            let le_entry = reg.binary(BinaryOp::LtEq).expect("registered LtEq");
            let and_entry = reg.binary(BinaryOp::And).expect("registered And");
            (|| {
                let lower =
                    (ge_entry.eval)(BinaryOp::GtEq, &args[0], &args[1], None, &DataType::Boolean)
                        .map_err(ExecError::from_function)?;
                let upper =
                    (le_entry.eval)(BinaryOp::LtEq, &args[0], &args[2], None, &DataType::Boolean)
                        .map_err(ExecError::from_function)?;
                let both =
                    (and_entry.eval)(BinaryOp::And, &lower, &upper, None, &DataType::Boolean)
                        .map_err(ExecError::from_function)?;
                if *negated {
                    let not_entry = reg.unary(UnaryOp::Not).expect("registered Not");
                    (not_entry.eval)(UnaryOp::Not, &both, None, &DataType::Boolean)
                        .map_err(ExecError::from_function)
                } else {
                    Ok(both)
                }
            })()
        }
        HostCallOp::NullIfValidity { negated } => eval_nullif_validity(&args, *negated, k),
        HostCallOp::ScalarFn(entry) => eval_scalar_host(entry, &args, &spec.output_type, k),
        HostCallOp::VariantFieldPath { fields, as_text } => {
            goose_function::variant::eval_variant_field_path(&args[0], fields, *as_text, None)
                .map_err(ExecError::from_function)
        }
        HostCallOp::InList { negated } => Ok(eval_dynamic_in(&args, *negated, k)),
        HostCallOp::LiteralIn(set) => Ok(set.eval_vector(&args[0], None)),
        HostCallOp::ShortPrefixIn(prefix) => {
            if let Some(out) = prefix.eval_input(&args[0]) {
                Ok(out)
            } else if let Vector::Constant(cv) = &args[0] {
                if cv.value().is_null() {
                    Ok(Vector::new_null(DataType::Boolean, k))
                } else {
                    let one = Vector::Flat(Vector::new_constant(cv.value().clone(), 1).to_flat());
                    let res = prefix
                        .eval_input(&one)
                        .expect("flat utf8 constant supports short prefix probe");
                    Ok(Vector::new_constant(res.get_scalar(0), k))
                }
            } else {
                Err(exn::Exn::new(ExecError::type_mismatch(
                    "ShortPrefixIn requires Utf8 input",
                )))
            }
        }
        HostCallOp::CompiledLike(matcher) => matcher
            .eval(&args[0], None)
            .map_err(ExecError::from_function),
        HostCallOp::CompiledRegex(matcher) => matcher
            .eval(&args[0], None)
            .map_err(ExecError::from_function),
        HostCallOp::TrySubprogram { .. } => unreachable!("handled above"),
    };

    args.clear();
    host.vecs.args_scratch = args;

    let out_vec = match out_res {
        Ok(v) => v,
        Err(err) => {
            record_host_error(ctx, host.vecs, err);
            return true;
        }
    };

    if let Err(err) = scatter_vec_to_reg(
        program,
        ctx,
        host.vecs,
        (dst, spec.dst_lane_ty),
        out_vec,
        active,
        lanes,
    ) {
        record_host_error(ctx, host.vecs, err);
        return true;
    }
    let call_delta = goose_vector::eval_memory::held_bytes().saturating_sub(call_mark);
    if spec.dst_lane_ty == LaneType::Vector {
        let dst_slot = program.vec_slot(dst);
        host.vecs.slot_bytes[dst_slot] = call_delta;
        if call_delta == 0 {
            // A zero-allocation vector result may borrow buffers from its vector arguments;
            // keep those argument slots pinned until tile end so their charges stay live.
            for arg in &spec.args {
                if arg.lane_ty == LaneType::Vector {
                    host.vecs.pinned[program.vec_slot(arg.reg)] = true;
                }
            }
        }
    } else if call_delta != 0 {
        goose_vector::eval_memory::release_eval_bytes(call_delta);
    }
    false
}
