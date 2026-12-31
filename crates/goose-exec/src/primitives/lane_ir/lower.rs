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

use std::collections::HashMap;
use std::sync::Arc;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::UnaryOp;

use crate::expr_compile::CompiledProgram;
#[cfg(feature = "test-utils")]
use crate::expr_compile::ExprCompiler;
use crate::expr_compile::dag::DagBlock;
use crate::expr_compile::dag::Op;
use crate::expr_compile::prepare::BoundSlot;
use crate::expr_compile::prepare::simple_predicate;
use crate::primitives::hash::DEFAULT_HASH_SEED;
use crate::primitives::key_pack::KeyPackLayout;
use crate::primitives::key_pack::PackedKeyKind;
use crate::primitives::key_pack::PackedKeyWidth;
use crate::primitives::lane_ir::CmpOp;
use crate::primitives::lane_ir::LaneInst;
use crate::primitives::lane_ir::LaneProgram;
use crate::primitives::lane_ir::LaneType;
use crate::primitives::lane_ir::MAX_MASK_STACK;
use crate::primitives::lane_ir::MaskPushMode;
use crate::primitives::lane_ir::Reg;
use crate::primitives::span::Wide128;

/// Typed SSA value emitted by [`LaneLowerer`], preserving logical `DataType` alongside register ID.
#[derive(Clone, Debug)]
pub struct LoweredVal {
    pub reg: Reg,
    pub lane_ty: LaneType,
    pub data_type: DataType,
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
    env: Vec<Option<LoweredVal>>,
    /// Base input slot index for pass-through `Utf8` columns (survives column renames/swaps
    /// across `Project` steps).
    env_base_utf8: Vec<Option<usize>>,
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
}

impl LaneLowerer {
    pub fn new(base_schema: &Schema) -> Self {
        Self::from_schema(Arc::new(base_schema.clone()))
    }

    pub(in crate::primitives) fn from_schema(base_schema: Arc<Schema>) -> Self {
        let n = base_schema.len();
        let env_base_utf8 = (0..n)
            .map(|i| (base_schema.field(i).data_type == DataType::Utf8).then_some(i))
            .collect();
        Self {
            insts: Vec::with_capacity(32),
            reg_types: Vec::with_capacity(32),
            env: vec![None; n],
            env_base_utf8,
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
                        LaneInst::EmitMask { src } => Some(*src),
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
        self.emit(LaneInst::EmitMask { src });
        Some(())
    }

    #[cfg(feature = "test-utils")]
    pub fn lower_project(&mut self, exprs: &[Expr], schema: &Schema) -> Option<()> {
        let program = ExprCompiler::compile(exprs, schema, None).ok()?;
        self.lower_bound_project(&program, schema)
    }

    /// Rebind only after every output is known. A renamed UTF-8 input still
    /// refers to its original column when packed as an inline group key.
    pub(in crate::primitives) fn lower_bound_project(
        &mut self,
        program: &CompiledProgram,
        schema: &Schema,
    ) -> Option<()> {
        let block = self.bound_block(program, schema)?;
        let mut region = LaneRegion::new(block);
        let mut next_env = Vec::with_capacity(block.outputs.len());
        let mut next_utf8 = Vec::with_capacity(block.outputs.len());
        for &id in &block.outputs {
            let node = &block.nodes[id];
            if let Op::Column(idx) = node.op.as_ref()
                && node.output_type == DataType::Utf8
            {
                let slot = self.env_base_utf8.get(*idx).copied().flatten()?;
                next_env.push(None);
                next_utf8.push(Some(slot));
                continue;
            }
            next_env.push(Some(self.lower_output(&mut region, id)?));
            next_utf8.push(None);
        }
        self.projected = true;
        self.env = next_env;
        self.env_base_utf8 = next_utf8;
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

    pub(in crate::primitives) fn lower_str_column(
        &mut self,
        slot: usize,
        max_bytes: u8,
    ) -> Option<LoweredVal> {
        if max_bytes > 12 {
            return None;
        }
        let base_slot = self.env_base_utf8.get(slot).copied().flatten()?;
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
        if let Some(value) = self.lower_output(region, id)
            && value.data_type == *output
        {
            return Some(value.reg);
        }

        self.insts.truncate(insts);
        self.mask_depth = depth;
        self.recheck_from = recheck_from;
        if self.reg_types.len() != regs {
            self.reg_types.truncate(regs);
            self.col_cache.retain(|_, reg| usize::from(reg.0) < regs);
            self.const64_cache
                .retain(|_, reg| usize::from(reg.0) < regs);
            self.const128_cache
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
        self.lower_root(|this| this.lower_single(output.block_for_schema(schema)?))
    }

    fn lower_single(&mut self, block: &DagBlock) -> Option<LoweredVal> {
        let [id] = block.outputs[..] else {
            return None;
        };
        self.lower_node(&mut LaneRegion::new(block), id)
    }

    pub(in crate::primitives) fn lower_column(
        &mut self,
        base_idx: usize,
        dt: &DataType,
    ) -> Option<LoweredVal> {
        if let Some(bound) = self.env.get(base_idx)? {
            return (bound.data_type == *dt).then(|| bound.clone());
        }
        if self.base_schema.fields.get(base_idx)?.data_type != *dt {
            return None;
        }
        let lane_ty = Self::lane_type_of(dt)?;
        let col_idx = u16::try_from(base_idx).ok()?;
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
        (val.lane_ty == LaneType::Bool).then_some(val.reg)
    }

    /// CompiledFilter only needs true rows through AND and OR. Scalar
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
            self.push_mask(lhs.reg, mode)?;
            let rhs = self.lower_filter_truth(&mut LaneRegion::new(block), right, None)?;
            self.pop_mask();
            rhs
        } else {
            self.lower_node(region, right)?
        };
        self.lower_binary(lhs, op, rhs, &DataType::Boolean)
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
            (Op::Literal(sv), []) => self.lower_literal(sv, dt)?,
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
            (Op::Binary(entry), &[left, right]) => {
                let lv = self.lower_node(region, left)?;
                let rv = self.lower_node(region, right)?;
                self.lower_binary(lv, entry.op, rv, dt)?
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
                let adjusted = self.lower_binary(lhs, adjust.inner.op, rhs, &adjust.inner_type)?;
                let (lhs, rhs) = if adjust.factor_first {
                    (factor, adjusted)
                } else {
                    (adjusted, factor)
                };
                self.lower_binary(lhs, adjust.mul.op, rhs, dt)?
            }
            (Op::Guard(entry, rhs), &[left]) => {
                let mode = match entry.op {
                    BinaryOp::And => MaskPushMode::NotFalse,
                    BinaryOp::Or => MaskPushMode::NotTrue,
                    _ => return None,
                };
                let lv = self.lower_node(region, left)?;
                self.push_mask(lv.reg, mode)?;
                let rv = self.lower_single(rhs)?;
                self.pop_mask();
                self.lower_binary(lv, entry.op, rv, dt)?
            }
            (Op::Between { negated }, &[input, low, high]) => {
                let v = self.lower_node(region, input)?;
                let lo = self.lower_node(region, low)?;
                let hi = self.lower_node(region, high)?;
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
            (Op::Cast(try_cast), &[input]) => {
                let v = self.lower_node(region, input)?;
                let from_precision = match v.data_type {
                    DataType::Decimal(p, _) => Some(p),
                    _ => None,
                };
                self.lower_cast(&v, dt, *try_cast, from_precision)?
            }
            (
                Op::Case {
                    operand: None,
                    branches: when_then,
                    otherwise: else_expr,
                    simple,
                },
                [],
            ) if !when_then.is_empty() => {
                if self.mask_depth + when_then.len() + 1 > MAX_MASK_STACK {
                    return None;
                }
                let out_dt = dt;
                let target_lane = Self::lane_type_of(out_dt)?;
                let mut branches: Vec<(Reg, Reg)> = Vec::with_capacity(when_then.len());
                let mut pushed_not_true = 0usize;
                for (cond_expr, then_expr) in when_then {
                    // Only the specialized CASE evaluates WHEN as a CompiledFilter.
                    let [id] = cond_expr.outputs[..] else {
                        return None;
                    };
                    // Searched CASE can retry as a scalar. Conditional aggregate
                    // arguments can also run WHEN through predicate_mask even
                    // when general expression evaluation uses a scalar condition.
                    if !cond_expr.nodes[id].infallible {
                        self.defer_output();
                    }
                    let cond = if simple.is_some() {
                        self.lower_filter_truth(&mut LaneRegion::new(cond_expr), id, None)?
                    } else {
                        self.lower_single(cond_expr)?
                    };
                    if cond.lane_ty != LaneType::Bool {
                        return None;
                    }
                    self.push_mask(cond.reg, MaskPushMode::TrueOnly)?;
                    let then_v = self.lower_single(then_expr)?;
                    let then_coerced = self.coerce_val(&then_v, out_dt)?;
                    self.pop_mask();
                    branches.push((cond.reg, then_coerced.reg));

                    self.push_mask(cond.reg, MaskPushMode::NotTrue)?;
                    pushed_not_true += 1;
                }
                let mut result = match else_expr {
                    Some(e) => {
                        let ev = self.lower_single(e)?;
                        Some(self.coerce_val(&ev, out_dt)?.reg)
                    }
                    None => None,
                };
                for _ in 0..pushed_not_true {
                    self.pop_mask();
                }
                for (cond, then_val) in branches.into_iter().rev() {
                    result = Some(self.emit_select(cond, then_val, result, target_lane)?);
                }
                LoweredVal {
                    reg: result?,
                    lane_ty: target_lane,
                    data_type: out_dt.clone(),
                }
            }
            _ => return None,
        };

        if lowered.data_type != *dt {
            return None;
        }
        region.values[id] = Some(lowered.clone());
        Some(lowered)
    }

    fn lower_literal(&mut self, sv: &ScalarValue, dt: &DataType) -> Option<LoweredVal> {
        if sv.is_null() {
            let lane_ty = Self::lane_type_of(dt)?;
            return Some(LoweredVal {
                reg: self.emit_null(lane_ty)?,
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
        from_precision: Option<u8>,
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
                    from_precision,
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
                if *p2 < 38 || *s2 > 18 {
                    let checked = self.alloc_reg(LaneType::Wide128)?;
                    self.emit(LaneInst::Scale128 {
                        dst: checked,
                        src: dst,
                        from_precision: None,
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
                    from_precision,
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

    pub(in crate::primitives) fn coerce_val(
        &mut self,
        v: &LoweredVal,
        target_dt: &DataType,
    ) -> Option<LoweredVal> {
        if &v.data_type == target_dt {
            return Some(v.clone());
        }
        // A temporary decimal alignment has no SQL CAST of its own.
        self.lower_cast(v, target_dt, false, None)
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
        if layout.kind == PackedKeyKind::Direct64 {
            let k = &key_vals[0];
            let key_reg = if k.data_type.is_narrow_decimal() && k.lane_ty == LaneType::Wide128 {
                let dst = self.alloc_reg(LaneType::I64)?;
                self.emit(LaneInst::Narrow128To64 {
                    dst,
                    src: k.reg,
                    to: LaneType::I64,
                    from_precision: None,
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
        if layout.kind == PackedKeyKind::Direct128 {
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

        match layout.width() {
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
            let src_reg = if field.data_type.is_narrow_decimal() && val.lane_ty == LaneType::Wide128
            {
                let narrowed = self.alloc_reg(LaneType::I64)?;
                self.emit(LaneInst::Narrow128To64 {
                    dst: narrowed,
                    src: val.reg,
                    to: LaneType::I64,
                    from_precision: None,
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

    /// Inspect the filter prefix before projection loads can add more columns.
    pub(in crate::primitives) fn simple_filter_column(&self) -> Option<usize> {
        if self.insts.len() > 5 {
            return None;
        }
        let mut cols = self.loaded_columns();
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
        let mut checked_slots: Vec<_> = used_cols
            .iter()
            .enumerate()
            .filter_map(|(i, &used)| used.then_some(i))
            .collect();
        if !projection_inputs.is_empty() {
            checked_slots.extend_from_slice(projection_inputs);
            checked_slots.sort_unstable();
            checked_slots.dedup();
        }
        LaneProgram {
            input_schema: self.base_schema,
            input_bindings: self.input_bindings,
            checked_slots,
            insts: self.insts,
            direct_fault_regs: self.recheck_from.unwrap_or(self.reg_types.len()),
            reg_types: self.reg_types,
            used_cols,
            intermediate_filters: self.intermediate_filters,
        }
    }
}
