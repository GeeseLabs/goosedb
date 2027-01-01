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

//! Compile a bound expression DAG into lane registers. Start with
//! `LaneLowerer` for expressions and `keys` for aggregate key layouts.

mod cast;
mod flow;
mod host;
mod keys;
mod literal;

use std::collections::HashMap;
use std::sync::Arc;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::UnaryOp;
pub(in crate::primitives) use keys::KeyRegisters;
pub(in crate::primitives) use keys::KeySource;

use crate::expr_compile::CompiledProgram;
#[cfg(feature = "test-utils")]
use crate::expr_compile::ExprCompiler;
use crate::expr_compile::dag::DagBlock;
use crate::expr_compile::dag::ExactScalarKey;
use crate::expr_compile::dag::Op;
use crate::expr_compile::prepare::BoundSlot;
use crate::expr_compile::prepare::simple_predicate;
use crate::primitives::lane_ir::CmpOp;
use crate::primitives::lane_ir::LaneInst;
use crate::primitives::lane_ir::LaneProgram;
use crate::primitives::lane_ir::LaneType;
use crate::primitives::lane_ir::MAX_MASK_STACK;
use crate::primitives::lane_ir::MaskPushMode;
use crate::primitives::lane_ir::Reg;
use crate::primitives::lane_ir::host_call::HostCallOp;
use crate::primitives::lane_ir::host_call::HostCallSpec;
use crate::primitives::span::Wide128;

/// Typed SSA value emitted by [`LaneLowerer`], preserving logical `DataType` alongside register ID.
#[derive(Clone, Debug)]
pub struct LoweredVal {
    pub reg: Reg,
    pub lane_ty: LaneType,
    pub data_type: DataType,
}

/// Binding of a logical column slot in the current `(Filter | Project)+` pipeline schema.
#[derive(Clone, Debug)]
pub(in crate::primitives) enum EnvSlot {
    /// Unmodified pass-through of base input column `base_slot`.
    BaseCol {
        base_slot: usize,
        data_type: DataType,
    },
    /// A projected build column. Keep the row handle through filters and
    /// projections until a scalar expression or terminal sink consumes it.
    Build {
        table_id: u16,
        slot: Reg,
        field: u16,
        data_type: DataType,
    },
    /// Constant scalar value (materialized on demand without emitting unused register loads).
    Constant {
        value: ScalarValue,
        data_type: DataType,
    },
    /// Value already computed into SSA register `val`.
    Value(LoweredVal),
}

/// Each checked block has a separate SSA namespace. A nested guard can read
/// dominating inputs but its computed values cannot escape to a sibling.
pub(in crate::primitives) struct LaneRegion<'a> {
    block: &'a DagBlock,
    values: Vec<Option<LoweredVal>>,
}

impl<'a> LaneRegion<'a> {
    pub(in crate::primitives) fn new(block: &'a DagBlock) -> Self {
        Self {
            block,
            values: vec![None; block.nodes.len()],
        }
    }

    // The binder puts a fallible RHS in its own block. Infallible operands
    // share the current block, including any dominating values.
    fn binary(&self, id: usize) -> Option<(BinaryOp, usize, usize, Option<&'a DagBlock>)> {
        let node = self.block.nodes.get(id)?;
        match (node.op.as_ref(), node.inputs.as_slice()) {
            (Op::Binary(entry), &[left, right]) => Some((entry.op, left, right, None)),
            (Op::Guard(entry, rhs), &[left]) => {
                let [right] = rhs.outputs[..] else {
                    return None;
                };
                Some((entry.op, left, right, Some(rhs)))
            }
            _ => None,
        }
    }
}

/// Lower checked expression blocks into one tile program. The environment maps
/// the current pipeline schema to base columns or earlier projection registers.
pub struct LaneLowerer {
    insts: Vec<LaneInst>,
    reg_types: Vec<LaneType>,
    /// Current logical column bindings (rebound across each `Project` step).
    pub(in crate::primitives) env: Vec<EnvSlot>,
    /// Base input schema (before any fused `Project` steps).
    base_schema: Arc<Schema>,
    input_bindings: Vec<Arc<[BoundSlot]>>,
    projected: bool,
    /// CSE cache for loaded columns and constant expressions in the current scope.
    col_cache: HashMap<(u16, LaneType), Reg>,
    str_pack_cache: HashMap<(u16, u8), Reg>,
    const64_cache: HashMap<(u64, LaneType), Reg>,
    const128_cache: HashMap<Wide128, Reg>,
    last_filter: Option<usize>,
    intermediate_filters: Vec<Box<[Reg]>>,
    recheck_from: Option<usize>,
    /// Current `PushMask` nesting depth (caches are read-only while `mask_depth > 0`).
    mask_depth: usize,
    /// When `true`, non-fixed types and arbitrary `dag::Op`s lower via `CallVectorFn` /
    /// `LoadVecCol` / `ConstVec` instead of returning `None`.
    allow_host_calls: bool,
    reg_vec_slot: Vec<u16>,
    vec_slot_types: Vec<DataType>,
    const_vecs: Vec<ScalarValue>,
    host_calls: Vec<HostCallSpec>,
    vec_col_cache: HashMap<u16, Reg>,
    const_vec_cache: HashMap<ExactScalarKey, Reg>,
    extra_used_cols: Vec<bool>,
    extra_checked_slots: Vec<usize>,
    live_out_regs: Vec<Reg>,
}

impl LaneLowerer {
    pub fn new(base_schema: &Schema) -> Self {
        Self::from_schema(Arc::new(base_schema.clone()))
    }

    pub(in crate::primitives) fn from_schema(base_schema: Arc<Schema>) -> Self {
        let env = base_schema
            .fields
            .iter()
            .enumerate()
            .map(|(i, f)| EnvSlot::BaseCol {
                base_slot: i,
                data_type: f.data_type.clone(),
            })
            .collect();
        Self {
            insts: Vec::with_capacity(32),
            reg_types: Vec::with_capacity(32),
            env,
            base_schema,
            input_bindings: Vec::new(),
            projected: false,
            col_cache: HashMap::new(),
            str_pack_cache: HashMap::new(),
            const64_cache: HashMap::new(),
            const128_cache: HashMap::new(),
            last_filter: None,
            intermediate_filters: Vec::new(),
            recheck_from: None,
            mask_depth: 0,
            allow_host_calls: false,
            reg_vec_slot: Vec::new(),
            vec_slot_types: Vec::new(),
            const_vecs: Vec::new(),
            host_calls: Vec::new(),
            vec_col_cache: HashMap::new(),
            const_vec_cache: HashMap::new(),
            extra_used_cols: Vec::new(),
            extra_checked_slots: Vec::new(),
            live_out_regs: Vec::new(),
        }
    }

    pub(in crate::primitives) fn mark_live_out(&mut self, reg: Reg) {
        self.live_out_regs.push(reg);
    }

    #[inline]
    pub(in crate::primitives) fn insts_len(&self) -> usize {
        self.insts.len()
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
        if !self.allow_host_calls && self.mask_depth >= MAX_MASK_STACK {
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

    /// Filters keep the input schema. Once a projection defines a new one,
    /// its consumers refer to registers and must not resolve against the scan.
    pub(in crate::primitives) fn bound_block<'p>(
        &mut self,
        program: &'p CompiledProgram,
        schema: &Schema,
    ) -> Option<&'p DagBlock> {
        let block = program.block_for_schema(schema)?;
        if !self.projected {
            self.input_bindings.push(program.input_bindings());
        }
        Some(block)
    }

    #[cfg(feature = "test-utils")]
    pub fn lower_filter(&mut self, predicate: &Expr, schema: &Schema) -> Option<()> {
        let program = ExprCompiler::compile_filter(predicate, schema, None).ok()?;
        self.lower_bound_filter(&program, schema)
    }

    pub(in crate::primitives) fn lower_bound_filter(
        &mut self,
        program: &CompiledProgram,
        schema: &Schema,
    ) -> Option<()> {
        let block = self.bound_block(program, schema)?;
        let [id] = block.outputs[..] else {
            return None;
        };
        // One physical filter can emit several masks. Only an intermediate filter
        // needs separate outputs, since the tile already returns the final mask.
        if let Some(start) = self.last_filter.replace(self.insts.len()) {
            self.intermediate_filters.push(
                self.insts[start..]
                    .iter()
                    .filter_map(|inst| match inst {
                        LaneInst::EmitMask { src, .. } => Some(*src),
                        _ => None,
                    })
                    .collect(),
            );
        }
        self.lower_root(|this| this.lower_conjuncts(&mut LaneRegion::new(block), id))
    }

    // WHERE drops false and NULL before evaluating the next conjunct. A
    // projected AND uses the broader NotFalse mask to preserve three-valued logic.
    #[stacksafe::stacksafe]
    fn lower_conjuncts(&mut self, region: &mut LaneRegion<'_>, id: usize) -> Option<()> {
        if let Some((BinaryOp::And, left, right, guard)) = region.binary(id) {
            self.lower_conjuncts(region, left)?;
            return match guard {
                Some(rhs) => self.lower_conjuncts(&mut LaneRegion::new(rhs), right),
                None => self.lower_conjuncts(region, right),
            };
        }
        let src = self.lower_filter_mask(region, id, None)?;
        self.emit(LaneInst::EmitMask {
            src,
            compare: None,
            metric_slot: None,
        });
        Some(())
    }

    #[cfg(feature = "test-utils")]
    pub fn lower_project(&mut self, exprs: &[Expr], schema: &Schema) -> Option<()> {
        let program = ExprCompiler::compile(exprs, schema, None).ok()?;
        self.lower_bound_project(&program, schema)
    }

    /// Rebind only after every output is known. Pass-through base columns stay symbolic so
    /// downstream filters, projections, or inline UTF-8 group keys read the base slot directly.
    pub(in crate::primitives) fn lower_bound_project(
        &mut self,
        program: &CompiledProgram,
        schema: &Schema,
    ) -> Option<()> {
        let block = self.bound_block(program, schema)?;
        let mut region = LaneRegion::new(block);
        let mut next_env = Vec::with_capacity(block.outputs.len());
        for &id in &block.outputs {
            let node = &block.nodes[id];
            if let Op::Column(idx) = node.op.as_ref()
                && let Some(bound) = self.env.get(*idx)
            {
                if node.output_type == DataType::Utf8 {
                    let (EnvSlot::BaseCol { .. } | EnvSlot::Build { .. }) = bound else {
                        return None;
                    };
                    next_env.push(bound.clone());
                    continue;
                }
                let matches = match bound {
                    EnvSlot::BaseCol { data_type, .. }
                    | EnvSlot::Build { data_type, .. }
                    | EnvSlot::Constant { data_type, .. } => *data_type == node.output_type,
                    EnvSlot::Value(v) => v.data_type == node.output_type,
                };
                if matches {
                    next_env.push(bound.clone());
                    continue;
                }
            }
            next_env.push(EnvSlot::Value(self.lower_output(&mut region, id)?));
        }
        self.projected = true;
        self.env = next_env;
        Some(())
    }

    /// Rebinds the pipeline environment across a `Project` step with an explicit output schema.
    /// Pass-through base columns and constants stay symbolic (`EnvSlot::BaseCol` /
    /// `EnvSlot::Constant`) so unused columns never emit loads and final pass-throughs preserve
    /// zero-copy batch gathering.
    pub(in crate::primitives) fn lower_bound_project_with_schema(
        &mut self,
        program: &CompiledProgram,
        input_schema: &Schema,
        output_schema: &Schema,
    ) -> Option<()> {
        let block = self.bound_block(program, input_schema)?;
        if block.outputs.len() != output_schema.len() {
            return None;
        }
        if !self.projected {
            self.extra_checked_slots
                .extend_from_slice(&block.used_slots);
        }
        let mut region = LaneRegion::new(block);
        let mut next_env = Vec::with_capacity(block.outputs.len());
        for (i, &id) in block.outputs.iter().enumerate() {
            let out_dt = &output_schema.field(i).data_type;
            let node = &block.nodes[id];
            if let Op::Literal(sv) = node.op.as_ref() {
                if sv.is_null() {
                    next_env.push(EnvSlot::Constant {
                        value: ScalarValue::Null(out_dt.clone()),
                        data_type: out_dt.clone(),
                    });
                    continue;
                }
                if sv.data_type() == *out_dt {
                    next_env.push(EnvSlot::Constant {
                        value: sv.clone(),
                        data_type: out_dt.clone(),
                    });
                    continue;
                }
            }
            let passthrough_col = match node.op.as_ref() {
                Op::Column(idx) if node.output_type == *out_dt => Some(*idx),
                Op::Try(inner) if node.output_type == *out_dt => match inner.outputs[..] {
                    [inner_id] => match inner.nodes[inner_id].op.as_ref() {
                        Op::Column(idx) if inner.nodes[inner_id].output_type == *out_dt => {
                            Some(*idx)
                        }
                        _ => None,
                    },
                    _ => None,
                },
                _ => None,
            };
            if let Some(idx) = passthrough_col
                && let Some(bound) = self.env.get(idx)
            {
                let matches = match bound {
                    EnvSlot::BaseCol { data_type, .. }
                    | EnvSlot::Build { data_type, .. }
                    | EnvSlot::Constant { data_type, .. } => data_type == out_dt,
                    EnvSlot::Value(v) => &v.data_type == out_dt,
                };
                if matches {
                    next_env.push(bound.clone());
                    continue;
                }
            }
            let val = self.lower_output(&mut region, id)?;
            let val = if val.data_type == *out_dt {
                val
            } else if self.allow_host_calls {
                self.coerce_val_or_host(&val, out_dt)?
            } else {
                return None;
            };
            next_env.push(EnvSlot::Value(val));
        }
        self.projected = true;
        self.env = next_env;
        Some(())
    }

    /// Lowers an inline UTF-8 group key column (must trace to a base `Utf8` column).
    #[cfg(feature = "test-utils")]
    pub fn lower_str_key(
        &mut self,
        expr: &Expr,
        schema: &Schema,
        max_bytes: u8,
    ) -> Option<LoweredVal> {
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
        self.lower_str_column(slot, max_bytes)
    }

    fn lower_str_column(&mut self, slot: usize, max_bytes: u8) -> Option<LoweredVal> {
        if max_bytes > 12 {
            return None;
        }
        if let EnvSlot::Build {
            table_id,
            slot,
            field,
            data_type: DataType::Utf8,
        } = *self.env.get(slot)?
        {
            if max_bytes > 7 {
                return None;
            }
            let dst = self.alloc_reg(LaneType::U64)?;
            self.emit(LaneInst::GatherTuple {
                dst,
                table_id,
                slot,
                field,
                ty: LaneType::U64,
                pack: Some(max_bytes),
            });
            return Some(LoweredVal {
                reg: dst,
                lane_ty: LaneType::U64,
                data_type: DataType::Utf8,
            });
        }
        let EnvSlot::BaseCol {
            base_slot,
            data_type: DataType::Utf8,
        } = self.env.get(slot)?
        else {
            return None;
        };
        let base_slot = *base_slot;
        if self.base_schema.field(base_slot).data_type != DataType::Utf8 {
            return None;
        }
        let col_idx = u16::try_from(base_slot).ok()?;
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

    /// A deferred output can precede later register definitions on the same
    /// row. Earlier definitions keep their original evaluation order.
    pub(super) fn defer_output(&mut self) {
        self.recheck_from.get_or_insert(self.reg_types.len());
    }

    /// Commit a projection slot only when its result matches the requested output type.
    /// Scalar lowering appends instructions and registers without rebinding columns or filters.
    pub(in crate::primitives) fn try_lower_output(
        &mut self,
        region: &mut LaneRegion<'_>,
        id: usize,
        output: &DataType,
    ) -> Option<Reg> {
        let insts = self.insts.len();
        let regs = self.reg_types.len();
        let depth = self.mask_depth;
        let recheck_from = self.recheck_from;
        let vec_slots = self.vec_slot_types.len();
        let const_vecs = self.const_vecs.len();
        let host_calls = self.host_calls.len();
        let extra_checked = self.extra_checked_slots.len();
        let extra_used_cols = self.extra_used_cols.clone();
        if let Some(value) = self.lower_output(region, id) {
            if value.data_type == *output {
                self.live_out_regs.push(value.reg);
                return Some(value.reg);
            }
            if self.allow_host_calls
                && let Some(coerced) = self.coerce_val_or_host(&value, output)
            {
                self.live_out_regs.push(coerced.reg);
                return Some(coerced.reg);
            }
        }

        self.insts.truncate(insts);
        self.mask_depth = depth;
        self.recheck_from = recheck_from;
        self.vec_slot_types.truncate(vec_slots);
        self.const_vecs.truncate(const_vecs);
        self.host_calls.truncate(host_calls);
        self.extra_checked_slots.truncate(extra_checked);
        self.extra_used_cols = extra_used_cols;
        if self.reg_types.len() != regs {
            self.reg_types.truncate(regs);
            if self.reg_vec_slot.len() > regs {
                self.reg_vec_slot.truncate(regs);
            }
            self.col_cache.retain(|_, reg| usize::from(reg.0) < regs);
            self.vec_col_cache
                .retain(|_, reg| usize::from(reg.0) < regs);
            self.const64_cache
                .retain(|_, reg| usize::from(reg.0) < regs);
            self.const128_cache
                .retain(|_, reg| usize::from(reg.0) < regs);
            self.const_vec_cache
                .retain(|_, reg| usize::from(reg.0) < regs);
            for value in &mut region.values {
                if value.as_ref().is_some_and(|v| usize::from(v.reg.0) >= regs) {
                    *value = None;
                }
            }
        }
        None
    }

    #[cfg(feature = "test-utils")]
    pub fn lower_expr(&mut self, expr: &Expr, schema: &Schema) -> Option<LoweredVal> {
        let program = ExprCompiler::compile_one(expr, schema, None).ok()?;
        self.lower_checked(schema, None, &program)
    }

    /// Lower an already bound filter and single output without timing type checking.
    #[cfg(feature = "test-utils")]
    pub fn lower_checked(
        &mut self,
        schema: &Schema,
        filter: Option<&CompiledProgram>,
        output: &CompiledProgram,
    ) -> Option<LoweredVal> {
        if let Some(predicate) = filter {
            self.lower_bound_filter(predicate, schema)?;
        }
        let val = self.lower_root(|this| this.lower_single(output.block_for_schema(schema)?))?;
        self.live_out_regs.push(val.reg);
        Some(val)
    }

    fn lower_single(&mut self, block: &DagBlock) -> Option<LoweredVal> {
        let [id] = block.outputs[..] else {
            return None;
        };
        self.lower_node(&mut LaneRegion::new(block), id)
    }

    fn lower_column(&mut self, slot_idx: usize, dt: &DataType) -> Option<LoweredVal> {
        match self.env.get(slot_idx)?.clone() {
            EnvSlot::Value(bound) => (bound.data_type == *dt).then_some(bound),
            EnvSlot::Build {
                table_id,
                slot,
                field,
                data_type,
            } => {
                if data_type != *dt {
                    return None;
                }
                let (dst, lane_ty) = self.alloc_typed_reg(dt)?;
                self.emit(LaneInst::GatherTuple {
                    dst,
                    table_id,
                    slot,
                    field,
                    ty: lane_ty,
                    pack: None,
                });
                Some(LoweredVal {
                    reg: dst,
                    lane_ty,
                    data_type,
                })
            }
            EnvSlot::Constant { value, data_type } => {
                if data_type != *dt {
                    return None;
                }
                self.lower_literal(&value, dt)
                    .or_else(|| self.lower_vec_literal(&value, dt))
            }
            EnvSlot::BaseCol {
                base_slot,
                data_type,
            } => {
                if data_type != *dt || self.base_schema.fields.get(base_slot)?.data_type != *dt {
                    return None;
                }
                let Some(lane_ty) = Self::lane_type_of(dt) else {
                    return self.lower_vec_column(base_slot, dt);
                };
                let col_idx = u16::try_from(base_slot).ok()?;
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
                Some(LoweredVal {
                    reg,
                    lane_ty,
                    data_type: dt.clone(),
                })
            }
        }
    }

    /// Rechecking a speculative WHEN must include its entire output, including
    /// earlier sibling operands. Never widen the prefix past an earlier barrier.
    fn lower_root<T>(&mut self, lower: impl FnOnce(&mut Self) -> Option<T>) -> Option<T> {
        let start = self.reg_types.len();
        let value = lower(self)?;
        self.recheck_from = self.recheck_from.map(|first| first.min(start));
        Some(value)
    }

    pub(in crate::primitives) fn lower_output(
        &mut self,
        region: &mut LaneRegion<'_>,
        id: usize,
    ) -> Option<LoweredVal> {
        self.lower_root(|this| this.lower_node(region, id))
    }

    /// A FILTER can suppress errors in its argument. Reuse a dominating value,
    /// but never publish an expression evaluated on a subset to a sibling.
    pub(in crate::primitives) fn lower_filtered_argument(
        &mut self,
        region: &mut LaneRegion<'_>,
        arg: Option<usize>,
        predicate: usize,
        filter: &Expr,
    ) -> Option<Reg> {
        self.lower_root(|this| {
            let cond = this.lower_filter_mask(region, predicate, Some(filter))?;
            let (reg, ty) = if let Some(id) = arg {
                let node = region.block.nodes.get(id)?;
                if node.output_type != DataType::Int64 {
                    return None;
                }
                let value = if node.infallible || region.values[id].is_some() {
                    this.lower_node(region, id)?
                } else {
                    this.push_mask(cond, MaskPushMode::TrueOnly)?;
                    let value = this.lower_node(&mut LaneRegion::new(region.block), id)?;
                    this.pop_mask();
                    value
                };
                (value.reg, value.lane_ty)
            } else {
                // COUNT(*) FILTER needs a valid value only on true rows.
                (cond, LaneType::Bool)
            };
            this.emit_select(cond, reg, None, ty)
        })
    }

    fn lower_filter_mask(
        &mut self,
        region: &mut LaneRegion<'_>,
        id: usize,
        original: Option<&Expr>,
    ) -> Option<Reg> {
        let val = self.lower_filter_truth(region, id, original)?;
        if self.allow_host_calls {
            self.ensure_bool_reg(val)
        } else {
            (val.lane_ty == LaneType::Bool).then_some(val.reg)
        }
    }

    /// Filter predicates only need true rows through AND and OR. Scalar
    /// operands (including NOT) still need three-valued logic. Aggregate
    /// predicate_mask supplies the original expression for its leftmost path.
    #[stacksafe::stacksafe]
    fn lower_filter_truth(
        &mut self,
        region: &mut LaneRegion<'_>,
        id: usize,
        original: Option<&Expr>,
    ) -> Option<LoweredVal> {
        if region.block.nodes.get(id)?.infallible || region.values[id].is_some() {
            return self.lower_node(region, id);
        }
        let Some((op, left, right, guard)) = region.binary(id) else {
            return self.lower_node(region, id);
        };
        let (mode, left_expr) = match (op, original) {
            (
                BinaryOp::And,
                Some(Expr::BinaryExpr {
                    left,
                    op: BinaryOp::And,
                    ..
                }),
            ) => (MaskPushMode::TrueOnly, Some(left.as_ref())),
            (BinaryOp::And, None) => (MaskPushMode::TrueOnly, None),
            (BinaryOp::Or, _) if original.is_none_or(simple_predicate) => {
                (MaskPushMode::NotTrue, None)
            }
            _ => return self.lower_node(region, id),
        };
        let lhs = self.lower_filter_truth(region, left, left_expr)?;
        let rhs = if let Some(block) = guard {
            let l_reg = if self.allow_host_calls {
                self.ensure_bool_reg(lhs.clone())?
            } else {
                (lhs.lane_ty == LaneType::Bool).then_some(lhs.reg)?
            };
            self.push_mask(l_reg, mode)?;
            let rhs = self.lower_filter_truth(&mut LaneRegion::new(block), right, None);
            self.pop_mask();
            rhs?
        } else {
            self.lower_node(region, right)?
        };
        if self.allow_host_calls {
            self.lower_binary_or_host(lhs, op, rhs, &DataType::Boolean)
        } else {
            self.lower_binary(lhs, op, rhs, &DataType::Boolean)
        }
    }

    fn emit_null(&mut self, ty: LaneType) -> Option<Reg> {
        let dst = self.alloc_reg(ty)?;
        self.emit(LaneInst::ConstNull { dst, ty });
        Some(dst)
    }

    fn emit_select(
        &mut self,
        cond: Reg,
        then_val: Reg,
        else_val: Option<Reg>,
        ty: LaneType,
    ) -> Option<Reg> {
        let dst = self.alloc_reg(ty)?;
        self.emit(LaneInst::Select {
            dst,
            cond,
            then_val,
            else_val,
            ty,
        });
        Some(dst)
    }

    /// Lower only nodes reachable from demanded outputs. A register is reusable
    /// by node ID in this block, including when two names reference the same slot.
    #[stacksafe::stacksafe]
    fn lower_node(&mut self, region: &mut LaneRegion<'_>, id: usize) -> Option<LoweredVal> {
        if let Some(value) = region.values.get(id)? {
            return Some(value.clone());
        }
        let node = &region.block.nodes[id];
        let dt = &node.output_type;
        if node.inputs.iter().any(|&input| input >= id) {
            return None;
        }
        let lowered = match (node.op.as_ref(), node.inputs.as_slice()) {
            (Op::Column(slot), []) => self.lower_column(*slot, dt)?,
            (Op::Literal(sv), []) => self
                .lower_literal(sv, dt)
                .or_else(|| self.lower_vec_literal(sv, dt))?,
            (Op::IsNull(negated), &[input]) => {
                let v = self.lower_node(region, input)?;
                let dst = self.alloc_reg(LaneType::Bool)?;
                self.emit(LaneInst::IsNull {
                    dst,
                    src: v.reg,
                    negated: *negated,
                });
                LoweredVal {
                    reg: dst,
                    lane_ty: LaneType::Bool,
                    data_type: DataType::Boolean,
                }
            }
            (Op::Unary(entry), &[input]) => {
                let v = self.lower_node(region, input)?;
                match entry.op {
                    UnaryOp::Not if v.lane_ty == LaneType::Bool => {
                        let dst = self.alloc_reg(LaneType::Bool)?;
                        self.emit(LaneInst::BoolNot { dst, src: v.reg });
                        LoweredVal {
                            reg: dst,
                            lane_ty: LaneType::Bool,
                            data_type: DataType::Boolean,
                        }
                    }
                    UnaryOp::Neg
                        if matches!(
                            (&v.data_type, v.lane_ty),
                            (DataType::Int64, LaneType::I64) | (DataType::Float64, LaneType::F64)
                        ) =>
                    {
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
                    UnaryOp::Neg
                        if matches!(
                            (&v.data_type, v.lane_ty),
                            (DataType::Decimal(..), LaneType::Wide128)
                        ) =>
                    {
                        let dst = self.alloc_reg(LaneType::Wide128)?;
                        self.emit(LaneInst::Neg128 { dst, src: v.reg });
                        LoweredVal {
                            reg: dst,
                            lane_ty: LaneType::Wide128,
                            data_type: dt.clone(),
                        }
                    }
                    _ if self.allow_host_calls => {
                        self.emit_host_call(HostCallOp::Unary(entry), vec![v], dt)?
                    }
                    _ => return None,
                }
            }
            (Op::Binary(entry), &[left, right]) => {
                let lv = self.lower_node(region, left)?;
                let rv = self.lower_node(region, right)?;
                if self.allow_host_calls {
                    self.lower_binary_or_host(lv, entry.op, rv, dt)?
                } else {
                    self.lower_binary(lv, entry.op, rv, dt)?
                }
            }
            (Op::AdjustedDecimalProduct(adjust), &[factor, column]) => {
                let factor = self.lower_node(region, factor)?;
                let col = self.lower_node(region, column)?;
                let literal = self.lower_literal(&adjust.literal, &adjust.literal.data_type())?;
                let (lhs, rhs) = if adjust.left_constant {
                    (literal, col)
                } else {
                    (col, literal)
                };
                let adjusted = if self.allow_host_calls {
                    self.lower_binary_or_host(lhs, adjust.inner.op, rhs, &adjust.inner_type)?
                } else {
                    self.lower_binary(lhs, adjust.inner.op, rhs, &adjust.inner_type)?
                };
                let (lhs, rhs) = if adjust.factor_first {
                    (factor, adjusted)
                } else {
                    (adjusted, factor)
                };
                if self.allow_host_calls {
                    self.lower_binary_or_host(lhs, adjust.mul.op, rhs, dt)?
                } else {
                    self.lower_binary(lhs, adjust.mul.op, rhs, dt)?
                }
            }
            (Op::Guard(entry, rhs), &[left]) => {
                let mode = match entry.op {
                    BinaryOp::And => MaskPushMode::NotFalse,
                    BinaryOp::Or => MaskPushMode::NotTrue,
                    _ => return None,
                };
                let lv = self.lower_node(region, left)?;
                let l_reg = if self.allow_host_calls {
                    self.ensure_bool_reg(lv.clone())?
                } else {
                    (lv.lane_ty == LaneType::Bool).then_some(lv.reg)?
                };
                self.push_mask(l_reg, mode)?;
                let rv = self.lower_single(rhs);
                self.pop_mask();
                let rv = rv?;
                if self.allow_host_calls {
                    self.lower_binary_or_host(lv, entry.op, rv, dt)?
                } else {
                    self.lower_binary(lv, entry.op, rv, dt)?
                }
            }
            (Op::Between { negated }, &[input, low, high]) => {
                let v = self.lower_node(region, input)?;
                let lo = self.lower_node(region, low)?;
                let hi = self.lower_node(region, high)?;
                if self.allow_host_calls
                    && (v.lane_ty == LaneType::Vector
                        || lo.lane_ty == LaneType::Vector
                        || hi.lane_ty == LaneType::Vector)
                {
                    self.emit_host_call(
                        HostCallOp::Between { negated: *negated },
                        vec![v, lo, hi],
                        dt,
                    )?
                } else {
                    let ge = if self.allow_host_calls {
                        self.lower_binary_or_host(
                            v.clone(),
                            BinaryOp::GtEq,
                            lo,
                            &DataType::Boolean,
                        )?
                    } else {
                        self.lower_cmp_vals(&v, CmpOp::GtEq, &lo)?
                    };
                    let le = if self.allow_host_calls {
                        self.lower_binary_or_host(v, BinaryOp::LtEq, hi, &DataType::Boolean)?
                    } else {
                        self.lower_cmp_vals(&v, CmpOp::LtEq, &hi)?
                    };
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
            }
            (Op::Cast(try_cast), &[input]) => {
                let v = self.lower_node(region, input)?;
                let from_precision = match v.data_type {
                    DataType::Decimal(p, _) => Some(p),
                    _ => None,
                };
                match self.lower_cast(&v, dt, *try_cast, from_precision) {
                    Some(casted) => casted,
                    None if self.allow_host_calls => {
                        if v.data_type == DataType::Null {
                            self.emit_null_typed(dt)?
                        } else {
                            self.emit_host_call(
                                HostCallOp::Cast {
                                    try_cast: *try_cast,
                                },
                                vec![v],
                                dt,
                            )?
                        }
                    }
                    None => return None,
                }
            }
            (
                Op::Case {
                    operand,
                    branches: when_then,
                    otherwise: else_expr,
                    simple,
                },
                [],
            ) if self.allow_host_calls || (operand.is_none() && !when_then.is_empty()) => self
                .lower_case_general(operand.as_ref(), when_then, else_expr.as_ref(), *simple, dt)?,
            _ => self.lower_node_host_fallback(region, id)?,
        };

        if lowered.data_type != *dt {
            return None;
        }
        region.values[id] = Some(lowered.clone());
        Some(lowered)
    }

    fn lower_binary(
        &mut self,
        lv: LoweredVal,
        op: BinaryOp,
        rv: LoweredVal,
        out_dt: &DataType,
    ) -> Option<LoweredVal> {
        if matches!(op, BinaryOp::And | BinaryOp::Or) {
            if lv.lane_ty != LaneType::Bool || rv.lane_ty != LaneType::Bool {
                return None;
            }
            let dst = self.alloc_reg(LaneType::Bool)?;
            self.emit(if op == BinaryOp::And {
                LaneInst::BoolAnd {
                    dst,
                    lhs: lv.reg,
                    rhs: rv.reg,
                }
            } else {
                LaneInst::BoolOr {
                    dst,
                    lhs: lv.reg,
                    rhs: rv.reg,
                }
            });
            return Some(LoweredVal {
                reg: dst,
                lane_ty: LaneType::Bool,
                data_type: DataType::Boolean,
            });
        }
        if let Some(cmp_op) = CmpOp::from_binary_op(op) {
            return self.lower_cmp_vals(&lv, cmp_op, &rv);
        }

        // Integer true division rounds the exact ratio once. Div64 converts
        // both inputs to f64 first, which can round a wide integer too early.
        if op == BinaryOp::Div
            && *out_dt == DataType::Float64
            && let (Some(left), Some(right)) =
                (lv.data_type.integer_bits(), rv.data_type.integer_bits())
            && left.max(right) > f64::MANTISSA_DIGITS
        {
            let dst = self.alloc_reg(LaneType::F64)?;
            self.emit(LaneInst::IntegerRatio {
                dst,
                lhs: lv.reg,
                rhs: rv.reg,
            });
            return Some(LoweredVal {
                reg: dst,
                lane_ty: LaneType::F64,
                data_type: DataType::Float64,
            });
        }

        // Arithmetic operators
        match out_dt {
            DataType::Decimal(p, s) => {
                let left = match lv.data_type {
                    DataType::Decimal(..) => lv,
                    _ => self.coerce_val(&lv, &DataType::Decimal(38, 0))?,
                };
                let right = match rv.data_type {
                    DataType::Decimal(..) => rv,
                    _ => self.coerce_val(&rv, &DataType::Decimal(38, 0))?,
                };
                let (DataType::Decimal(_, sx), DataType::Decimal(_, sy)) =
                    (left.data_type, right.data_type)
                else {
                    return None;
                };
                let (p, s) = (*p, *s);
                let (lhs, rhs) = (left.reg, right.reg);
                let dst = self.alloc_reg(LaneType::Wide128)?;
                let inst = match op {
                    BinaryOp::Add | BinaryOp::Sub if sx != s || sy != s => {
                        // Only implicit alignment can be folded into the operation. A cast
                        // may also be read by a projection or aggregate outside this program.
                        if sx > s || sy > s || s.abs_diff(sx) > 38 || s.abs_diff(sy) > 38 {
                            return None;
                        }
                        LaneInst::ScaledAddSub128 {
                            dst,
                            lhs: (lhs, sx),
                            rhs: (rhs, sy),
                            subtract: op == BinaryOp::Sub,
                            max_precision: p,
                            target_scale: s,
                        }
                    }
                    BinaryOp::Add => LaneInst::Add128 {
                        dst,
                        lhs,
                        rhs,
                        max_precision: p,
                    },
                    BinaryOp::Sub => LaneInst::Sub128 {
                        dst,
                        lhs,
                        rhs,
                        max_precision: p,
                    },
                    BinaryOp::Mul => {
                        let raw_scale = i16::from(sx) + i16::from(sy);
                        let shift = i8::try_from(i16::from(s) - raw_scale).ok()?;
                        if shift.unsigned_abs() > 38 {
                            return None;
                        }
                        LaneInst::Mul128 {
                            dst,
                            lhs,
                            rhs,
                            scale_shift: shift,
                            max_precision: p,
                        }
                    }
                    _ => return None,
                };
                self.emit(inst);
                Some(LoweredVal {
                    reg: dst,
                    lane_ty: LaneType::Wide128,
                    data_type: out_dt.clone(),
                })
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
        let dst = match (&lv.data_type, &rv.data_type) {
            (DataType::Decimal(p1, s1), DataType::Decimal(p2, s2)) => {
                let target_scale = (*s1).max(*s2);
                let req_p1 = i16::from(*p1) + i16::from(target_scale) - i16::from(*s1);
                let req_p2 = i16::from(*p2) + i16::from(target_scale) - i16::from(*s2);
                if req_p1 > 38 || req_p2 > 38 {
                    return None;
                }
                let lc = self.coerce_val(lv, &DataType::Decimal(38, target_scale))?;
                let rc = self.coerce_val(rv, &DataType::Decimal(38, target_scale))?;
                let dst = self.alloc_reg(LaneType::Bool)?;
                self.emit(LaneInst::Cmp128 {
                    dst,
                    op,
                    lhs: lc.reg,
                    rhs: rc.reg,
                });
                dst
            }
            (DataType::Decimal(_, s), other) if other.is_integer() => {
                if *s < 0 || *s > 18 {
                    return None;
                }
                let rc = self.coerce_val(rv, &DataType::Decimal(38, *s))?;
                let dst = self.alloc_reg(LaneType::Bool)?;
                self.emit(LaneInst::Cmp128 {
                    dst,
                    op,
                    lhs: lv.reg,
                    rhs: rc.reg,
                });
                dst
            }
            (other, DataType::Decimal(_, s)) if other.is_integer() => {
                if *s < 0 || *s > 18 {
                    return None;
                }
                let lc = self.coerce_val(lv, &DataType::Decimal(38, *s))?;
                let dst = self.alloc_reg(LaneType::Bool)?;
                self.emit(LaneInst::Cmp128 {
                    dst,
                    op,
                    lhs: lc.reg,
                    rhs: rv.reg,
                });
                dst
            }
            _ if lv.lane_ty == rv.lane_ty
                && !matches!(lv.lane_ty, LaneType::Wide128 | LaneType::Vector) =>
            {
                // Only compare compatible types (same lane type and both
                // dates/timestamps/numbers/bool).
                let compatible = lv.data_type == rv.data_type
                    || (lv.data_type.is_integer() && rv.data_type.is_integer())
                    || (matches!(lv.data_type, DataType::Float32 | DataType::Float64)
                        && matches!(rv.data_type, DataType::Float32 | DataType::Float64));
                if !compatible {
                    return None;
                }
                let dst = self.alloc_reg(LaneType::Bool)?;
                self.emit(LaneInst::Cmp64 {
                    dst,
                    op,
                    lhs: lv.reg,
                    rhs: rv.reg,
                    ty: lv.lane_ty,
                });
                dst
            }
            _ => return None,
        };
        Some(LoweredVal {
            reg: dst,
            lane_ty: LaneType::Bool,
            data_type: DataType::Boolean,
        })
    }

    #[cfg(feature = "test-utils")]
    pub fn emit_store(&mut self, out_idx: u16, src: Reg, ty: LaneType) {
        self.emit(LaneInst::StoreCol { out_idx, src, ty });
    }

    fn loaded_columns(&self) -> impl Iterator<Item = usize> {
        self.insts.iter().filter_map(|inst| match inst {
            LaneInst::LoadCol { col_idx, .. } | LaneInst::LoadStrPack64 { col_idx, .. } => {
                Some(usize::from(*col_idx))
            }
            _ => None,
        })
    }

    fn loaded_vec_columns(&self) -> impl Iterator<Item = usize> {
        self.insts.iter().filter_map(|inst| match inst {
            LaneInst::LoadVecCol { col_idx, .. } => Some(usize::from(*col_idx)),
            _ => None,
        })
    }

    /// Inspect the filter prefix before projection loads can add more columns.
    pub(in crate::primitives) fn simple_filter_column(&self) -> Option<usize> {
        let mut cols = self.loaded_columns().chain(self.loaded_vec_columns());
        let first = cols.next()?;
        cols.all(|col| col == first).then_some(first)
    }

    pub fn finish(self) -> LaneProgram {
        self.finish_with_inputs(&[])
    }

    /// Include fallback and pass-through inputs in admission without adding loads.
    pub(in crate::primitives) fn finish_with_inputs(
        self,
        projection_inputs: &[usize],
    ) -> LaneProgram {
        let mut used_cols = vec![false; self.base_schema.len()];
        for col in self.loaded_columns() {
            used_cols[col] = true;
        }
        for (i, &used) in self.extra_used_cols.iter().enumerate() {
            if used && i < used_cols.len() {
                used_cols[i] = true;
            }
        }
        let mut loaded_vec_cols: Vec<usize> = self.loaded_vec_columns().collect();
        for spec in &self.host_calls {
            if let crate::primitives::lane_ir::host_call::HostCallOp::TrySubprogram {
                program,
                ..
            } = &spec.op
            {
                loaded_vec_cols.extend_from_slice(&program.loaded_vec_cols);
            }
        }
        loaded_vec_cols.sort_unstable();
        loaded_vec_cols.dedup();

        let mut checked_slots: Vec<_> = used_cols
            .iter()
            .enumerate()
            .filter_map(|(i, &used)| used.then_some(i))
            .collect();
        if !loaded_vec_cols.is_empty() {
            checked_slots.extend_from_slice(&loaded_vec_cols);
        }
        if !self.extra_checked_slots.is_empty() {
            checked_slots.extend_from_slice(&self.extra_checked_slots);
        }
        if !projection_inputs.is_empty() {
            checked_slots.extend_from_slice(projection_inputs);
        }
        checked_slots.sort_unstable();
        checked_slots.dedup();

        let has_host_ops = !self.vec_slot_types.is_empty()
            || !self.host_calls.is_empty()
            || !self.const_vecs.is_empty()
            || !loaded_vec_cols.is_empty();
        let vec_slot_last_use = self.compute_vec_slot_last_use();
        let mut reg_vec_slot = self.reg_vec_slot;
        if !self.vec_slot_types.is_empty() {
            reg_vec_slot.resize(self.reg_types.len(), u16::MAX);
        } else {
            reg_vec_slot.clear();
        }
        LaneProgram {
            input_schema: self.base_schema,
            input_bindings: self.input_bindings,
            checked_slots,
            insts: self.insts,
            direct_fault_regs: Some(self.recheck_from.unwrap_or(self.reg_types.len())),
            reg_types: self.reg_types,
            used_cols,
            intermediate_filters: self.intermediate_filters,
            reg_vec_slot,
            vec_slot_types: self.vec_slot_types,
            const_vecs: self.const_vecs,
            host_calls: self.host_calls,
            vec_slot_last_use,
            loaded_vec_cols,
            has_host_ops,
        }
    }
}
