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

//! Host vector callout (`CallVectorFn`) lowering for [`LaneLowerer`], achieving 100% coverage
//! over any valid bound [`DagBlock`] (strings, binary, variant, null, scalar functions, regex,
//! LIKE, IN lists, general casts, arbitrary-depth `CASE`, `COALESCE`, and `TRY`).

use std::sync::Arc;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;

use crate::expr_compile::dag::Block;
use crate::expr_compile::dag::DagBlock;
use crate::expr_compile::dag::ExactScalarKey;
use crate::expr_compile::dag::Op;
use crate::expr_compile::dag::binary as lookup_binary;
use crate::primitives::lane_ir::LaneInst;
use crate::primitives::lane_ir::LaneType;
use crate::primitives::lane_ir::MaskPushMode;
use crate::primitives::lane_ir::Reg;
use crate::primitives::lane_ir::host_call::HostArg;
use crate::primitives::lane_ir::host_call::HostCallOp;
use crate::primitives::lane_ir::host_call::HostCallSpec;
use crate::primitives::lane_ir::lower::EnvSlot;
use crate::primitives::lane_ir::lower::LaneLowerer;
use crate::primitives::lane_ir::lower::LaneRegion;
use crate::primitives::lane_ir::lower::LoweredVal;

impl LaneLowerer {
    /// Enables generic host vector callouts (`CallVectorFn`, `LoadVecCol`, `ConstVec`) so
    /// [`LaneLowerer`] lowers 100% of bound expressions without rejecting non-fixed-width ops.
    pub fn with_host_calls(mut self) -> Self {
        self.allow_host_calls = true;
        self
    }

    /// Terminal reductions may retry an uncommitted tile. Keep their argument
    /// region free of host callbacks and volatile expressions.
    pub(in crate::primitives) fn native_only(&mut self) {
        self.allow_host_calls = false;
    }

    #[inline]
    pub(crate) fn any_lane_type_of(dt: &DataType) -> LaneType {
        Self::lane_type_of(dt).unwrap_or(LaneType::Vector)
    }

    pub(crate) fn alloc_typed_reg(&mut self, dt: &DataType) -> Option<(Reg, LaneType)> {
        let lane_ty = Self::any_lane_type_of(dt);
        if lane_ty != LaneType::Vector {
            let reg = self.alloc_reg(lane_ty)?;
            return Some((reg, lane_ty));
        }
        if !self.allow_host_calls {
            return None;
        }
        let slot = u16::try_from(self.vec_slot_types.len()).ok()?;
        let reg = self.alloc_reg(LaneType::Vector)?;
        self.reg_vec_slot.resize(self.reg_types.len(), u16::MAX);
        self.reg_vec_slot[reg.0 as usize] = slot;
        self.vec_slot_types.push(dt.clone());
        Some((reg, LaneType::Vector))
    }

    pub(crate) fn emit_null_typed(&mut self, dt: &DataType) -> Option<LoweredVal> {
        let (dst, lane_ty) = self.alloc_typed_reg(dt)?;
        self.emit(LaneInst::ConstNull { dst, ty: lane_ty });
        Some(LoweredVal {
            reg: dst,
            lane_ty,
            data_type: dt.clone(),
        })
    }

    pub(crate) fn ensure_bool_reg(&mut self, val: LoweredVal) -> Option<Reg> {
        if val.lane_ty == LaneType::Bool {
            Some(val.reg)
        } else if val.data_type == DataType::Null {
            self.emit_null(LaneType::Bool)
        } else {
            None
        }
    }

    pub(crate) fn save_mask(&mut self) -> Option<()> {
        if !self.allow_host_calls && self.mask_depth >= crate::primitives::lane_ir::MAX_MASK_STACK {
            return None;
        }
        self.emit(LaneInst::SaveMask);
        self.mask_depth += 1;
        Some(())
    }

    pub(crate) fn narrow_mask(&mut self, src: Reg, mode: MaskPushMode) {
        self.emit(LaneInst::NarrowMask { src, mode });
    }

    pub(crate) fn lower_vec_column(
        &mut self,
        base_idx: usize,
        dt: &DataType,
    ) -> Option<LoweredVal> {
        if !self.allow_host_calls {
            return None;
        }
        if *dt == DataType::Null {
            self.extra_checked_slots.push(base_idx);
            return self.emit_null_typed(dt);
        }
        let col_idx = u16::try_from(base_idx).ok()?;
        let reg = if let Some(&r) = self.vec_col_cache.get(&col_idx) {
            r
        } else {
            let (dst, _) = self.alloc_typed_reg(dt)?;
            self.emit(LaneInst::LoadVecCol { dst, col_idx });
            if self.mask_depth == 0 {
                self.vec_col_cache.insert(col_idx, dst);
            }
            dst
        };
        Some(LoweredVal {
            reg,
            lane_ty: LaneType::Vector,
            data_type: dt.clone(),
        })
    }

    pub(crate) fn lower_vec_literal(
        &mut self,
        sv: &ScalarValue,
        dt: &DataType,
    ) -> Option<LoweredVal> {
        if !self.allow_host_calls {
            return None;
        }
        if sv.is_null() {
            return self.emit_null_typed(dt);
        }
        let key = ExactScalarKey::from(sv);
        let reg = if let Some(&r) = self.const_vec_cache.get(&key) {
            r
        } else {
            let const_idx = u16::try_from(self.const_vecs.len()).ok()?;
            let (dst, _) = self.alloc_typed_reg(dt)?;
            self.const_vecs.push(sv.clone());
            self.emit(LaneInst::ConstVec { dst, const_idx });
            if self.mask_depth == 0 {
                self.const_vec_cache.insert(key, dst);
            }
            dst
        };
        Some(LoweredVal {
            reg,
            lane_ty: LaneType::Vector,
            data_type: dt.clone(),
        })
    }

    pub(crate) fn emit_host_call(
        &mut self,
        op: HostCallOp,
        args: Vec<LoweredVal>,
        out_dt: &DataType,
    ) -> Option<LoweredVal> {
        if !self.allow_host_calls {
            return None;
        }
        let call_idx = u16::try_from(self.host_calls.len()).ok()?;
        let (dst, dst_lane_ty) = self.alloc_typed_reg(out_dt)?;
        let host_args = args
            .into_iter()
            .map(|a| HostArg {
                reg: a.reg,
                lane_ty: a.lane_ty,
                data_type: a.data_type,
            })
            .collect();
        self.host_calls.push(HostCallSpec {
            op,
            args: host_args,
            output_type: out_dt.clone(),
            dst_lane_ty,
        });
        self.emit(LaneInst::CallVectorFn { dst, call_idx });
        Some(LoweredVal {
            reg: dst,
            lane_ty: dst_lane_ty,
            data_type: out_dt.clone(),
        })
    }

    pub(crate) fn coerce_val_or_host(
        &mut self,
        v: &LoweredVal,
        target_dt: &DataType,
    ) -> Option<LoweredVal> {
        if &v.data_type == target_dt {
            return Some(v.clone());
        }
        if v.data_type == DataType::Null {
            return self.emit_null_typed(target_dt);
        }
        if let Some(inline) = self.coerce_val(v, target_dt) {
            return Some(inline);
        }
        self.emit_host_call(
            HostCallOp::Cast { try_cast: false },
            vec![v.clone()],
            target_dt,
        )
    }

    pub(crate) fn lower_binary_or_host(
        &mut self,
        lv: LoweredVal,
        op: BinaryOp,
        rv: LoweredVal,
        out_dt: &DataType,
    ) -> Option<LoweredVal> {
        if matches!(op, BinaryOp::And | BinaryOp::Or)
            && *out_dt == DataType::Boolean
            && (lv.data_type == DataType::Null || rv.data_type == DataType::Null)
        {
            let l_reg = self.ensure_bool_reg(lv)?;
            let r_reg = self.ensure_bool_reg(rv)?;
            let dst = self.alloc_reg(LaneType::Bool)?;
            self.emit(if op == BinaryOp::And {
                LaneInst::BoolAnd {
                    dst,
                    lhs: l_reg,
                    rhs: r_reg,
                }
            } else {
                LaneInst::BoolOr {
                    dst,
                    lhs: l_reg,
                    rhs: r_reg,
                }
            });
            return Some(LoweredVal {
                reg: dst,
                lane_ty: LaneType::Bool,
                data_type: DataType::Boolean,
            });
        }
        if let Some(inline) = self.lower_binary(lv.clone(), op, rv.clone(), out_dt) {
            return Some(inline);
        }
        let entry = lookup_binary(op);
        self.emit_host_call(HostCallOp::Binary(entry), vec![lv, rv], out_dt)
    }

    pub(crate) fn emit_select_typed(
        &mut self,
        cond: Reg,
        then_val: Reg,
        else_val: Option<Reg>,
        out_dt: &DataType,
    ) -> Option<Reg> {
        let (dst, lane_ty) = self.alloc_typed_reg(out_dt)?;
        self.emit(LaneInst::Select {
            dst,
            cond,
            then_val,
            else_val,
            ty: lane_ty,
        });
        Some(dst)
    }

    /// Lowers searched (`operand == None`) and simple (`operand == Some(..)`) `CASE` expressions
    /// of arbitrary branch count and output type using constant 2-slot mask stack depth.
    pub(crate) fn lower_case_general(
        &mut self,
        operand: Option<&Block>,
        when_then: &[(Block, Block)],
        else_expr: Option<&Block>,
        simple: bool,
        out_dt: &DataType,
    ) -> Option<LoweredVal> {
        let target_lane = if self.allow_host_calls {
            Self::any_lane_type_of(out_dt)
        } else {
            Self::lane_type_of(out_dt)?
        };
        if when_then.is_empty() {
            return match else_expr {
                Some(e) => {
                    let ev = self.lower_single(e)?;
                    self.coerce_val_or_host(&ev, out_dt)
                }
                None => self.emit_null_typed(out_dt),
            };
        }

        let op_val = match operand {
            Some(op_block) => Some(self.lower_single(op_block)?),
            None => None,
        };

        self.save_mask()?;
        let mut branches: Vec<(Reg, Reg)> = Vec::with_capacity(when_then.len());
        for (cond_expr, then_expr) in when_then {
            let [cond_id] = cond_expr.outputs[..] else {
                self.pop_mask();
                return None;
            };
            let cond_infallible = cond_expr.nodes[cond_id].infallible;
            if !self.allow_host_calls && !cond_infallible {
                self.defer_output();
            }
            let cond_reg = if let Some(ref op_v) = op_val {
                let Some(w_val) = self.lower_single(cond_expr) else {
                    self.pop_mask();
                    return None;
                };
                let Some(eq_val) = self.lower_binary_or_host(
                    op_v.clone(),
                    BinaryOp::Eq,
                    w_val,
                    &DataType::Boolean,
                ) else {
                    self.pop_mask();
                    return None;
                };
                let Some(reg) = self.ensure_bool_reg(eq_val) else {
                    self.pop_mask();
                    return None;
                };
                reg
            } else {
                let cond_val = if simple {
                    self.lower_filter_truth(&mut LaneRegion::new(cond_expr), cond_id, None)
                } else {
                    self.lower_single(cond_expr)
                };
                let Some(cond_val) = cond_val else {
                    self.pop_mask();
                    return None;
                };
                let Some(reg) = self.ensure_bool_reg(cond_val) else {
                    self.pop_mask();
                    return None;
                };
                reg
            };

            self.push_mask(cond_reg, MaskPushMode::TrueOnly)?;
            let then_res = self
                .lower_single(then_expr)
                .and_then(|v| self.coerce_val_or_host(&v, out_dt));
            self.pop_mask();
            let Some(then_coerced) = then_res else {
                self.pop_mask();
                return None;
            };
            branches.push((cond_reg, then_coerced.reg));
            self.narrow_mask(cond_reg, MaskPushMode::NotTrue);
        }

        let else_res = match else_expr {
            Some(e) => match self
                .lower_single(e)
                .and_then(|v| self.coerce_val_or_host(&v, out_dt))
            {
                Some(ev) => Some(ev.reg),
                None => {
                    self.pop_mask();
                    return None;
                }
            },
            None => None,
        };
        self.pop_mask();

        let mut result = else_res;
        for (cond_reg, then_reg) in branches.into_iter().rev() {
            result = Some(self.emit_select_typed(cond_reg, then_reg, result, out_dt)?);
        }
        Some(LoweredVal {
            reg: result?,
            lane_ty: target_lane,
            data_type: out_dt.clone(),
        })
    }

    pub(in crate::primitives) fn lower_coalesce(
        &mut self,
        region: &mut LaneRegion<'_>,
        first_id: usize,
        rest: &[Block],
        out_dt: &DataType,
    ) -> Option<LoweredVal> {
        let first_raw = self.lower_node(region, first_id)?;
        let first = self.coerce_val_or_host(&first_raw, out_dt)?;
        if rest.is_empty() {
            return Some(first);
        }
        let target_lane = first.lane_ty;
        let mut vals = Vec::with_capacity(1 + rest.len());
        vals.push(first.reg);

        self.save_mask()?;
        for block in rest {
            let prev = *vals.last().unwrap();
            self.narrow_mask(prev, MaskPushMode::IsNull);
            let next_res = self
                .lower_single(block)
                .and_then(|v| self.coerce_val_or_host(&v, out_dt));
            let Some(next_val) = next_res else {
                self.pop_mask();
                return None;
            };
            vals.push(next_val.reg);
        }
        self.pop_mask();

        let mut acc = vals.pop()?;
        for v in vals.into_iter().rev() {
            let is_valid = self.alloc_reg(LaneType::Bool)?;
            self.emit(LaneInst::IsNull {
                dst: is_valid,
                src: v,
                negated: true,
            });
            acc = self.emit_select_typed(is_valid, v, Some(acc), out_dt)?;
        }
        Some(LoweredVal {
            reg: acc,
            lane_ty: target_lane,
            data_type: out_dt.clone(),
        })
    }

    pub(crate) fn lower_try(&mut self, block: &DagBlock, out_dt: &DataType) -> Option<LoweredVal> {
        if !self.allow_host_calls {
            return None;
        }
        if let [inner_id] = block.outputs[..]
            && block.nodes[inner_id].infallible
        {
            let val = self.lower_single(block)?;
            return self.coerce_val_or_host(&val, out_dt);
        }
        let mut child = LaneLowerer::from_schema(Arc::clone(&self.base_schema)).with_host_calls();
        let mut captured = Vec::new();
        if self.projected {
            child.projected = true;
            child.env = Vec::with_capacity(self.env.len());
            for bound in &self.env {
                match bound {
                    EnvSlot::BaseCol { .. } | EnvSlot::Constant { .. } => {
                        child.env.push(bound.clone());
                    }
                    // A nested TRY owns a separate frame. Keep the operator
                    // boundary if it would capture a join handle.
                    EnvSlot::Build { .. } => return None,
                    EnvSlot::Value(val) => {
                        let (child_reg, child_lane_ty) = child.alloc_typed_reg(&val.data_type)?;
                        captured.push((val.reg, val.lane_ty, val.data_type.clone()));
                        child.env.push(EnvSlot::Value(LoweredVal {
                            reg: child_reg,
                            lane_ty: child_lane_ty,
                            data_type: val.data_type.clone(),
                        }));
                    }
                }
            }
        }
        let sub_val = child.lower_single(block)?;
        let sub_coerced = child.coerce_val_or_host(&sub_val, out_dt)?;
        let result_reg = sub_coerced.reg;
        let result_lane_ty = sub_coerced.lane_ty;
        child.mark_live_out(result_reg);
        let sub_program = child.finish();

        if self.extra_used_cols.len() < sub_program.used_cols.len() {
            self.extra_used_cols
                .resize(sub_program.used_cols.len(), false);
        }
        for (i, &used) in sub_program.used_cols.iter().enumerate() {
            if used {
                self.extra_used_cols[i] = true;
            }
        }
        self.extra_checked_slots
            .extend_from_slice(&sub_program.checked_slots);

        self.emit_host_call(
            HostCallOp::TrySubprogram {
                program: Arc::new(sub_program),
                result_reg,
                result_lane_ty,
                result_dt: out_dt.clone(),
                captured: captured.into_boxed_slice(),
            },
            Vec::new(),
            out_dt,
        )
    }

    /// Fallback lowering for any [`Op`] variant or type combination not lowered to inline
    /// fixed-width instructions.
    pub(in crate::primitives) fn lower_node_host_fallback(
        &mut self,
        region: &mut LaneRegion<'_>,
        id: usize,
    ) -> Option<LoweredVal> {
        if !self.allow_host_calls {
            return None;
        }
        let node = &region.block.nodes[id];
        let dt = &node.output_type;
        match (node.op.as_ref(), node.inputs.as_slice()) {
            (Op::Column(slot), []) => self.lower_vec_column(*slot, dt),
            (Op::Literal(sv), []) => self.lower_vec_literal(sv, dt),
            (Op::Unary(entry), &[input]) => {
                let v = self.lower_node(region, input)?;
                self.emit_host_call(HostCallOp::Unary(entry), vec![v], dt)
            }
            (Op::Binary(entry), &[left, right]) => {
                let lv = self.lower_node(region, left)?;
                let rv = self.lower_node(region, right)?;
                self.lower_binary_or_host(lv, entry.op, rv, dt)
            }
            (Op::AdjustedDecimalProduct(adjust), &[factor, column]) => {
                let factor = self.lower_node(region, factor)?;
                let col = self.lower_node(region, column)?;
                let lit_dt = adjust.literal.data_type();
                let literal = self
                    .lower_literal(&adjust.literal, &lit_dt)
                    .or_else(|| self.lower_vec_literal(&adjust.literal, &lit_dt))?;
                let (lhs, rhs) = if adjust.left_constant {
                    (literal, col)
                } else {
                    (col, literal)
                };
                let adjusted =
                    self.lower_binary_or_host(lhs, adjust.inner.op, rhs, &adjust.inner_type)?;
                let (lhs, rhs) = if adjust.factor_first {
                    (factor, adjusted)
                } else {
                    (adjusted, factor)
                };
                self.lower_binary_or_host(lhs, adjust.mul.op, rhs, dt)
            }
            (Op::Cast(try_cast), &[input]) => {
                let v = self.lower_node(region, input)?;
                if &v.data_type == dt {
                    return Some(v);
                }
                if v.data_type == DataType::Null {
                    return self.emit_null_typed(dt);
                }
                self.emit_host_call(
                    HostCallOp::Cast {
                        try_cast: *try_cast,
                    },
                    vec![v],
                    dt,
                )
            }
            (Op::NullIfValidity(negated), &[left, right]) => {
                let lv = self.lower_node(region, left)?;
                let rv = self.lower_node(region, right)?;
                self.emit_host_call(
                    HostCallOp::NullIfValidity { negated: *negated },
                    vec![lv, rv],
                    dt,
                )
            }
            (Op::Between { negated }, &[input, low, high]) => {
                let v = self.lower_node(region, input)?;
                let lo = self.lower_node(region, low)?;
                let hi = self.lower_node(region, high)?;
                self.emit_host_call(
                    HostCallOp::Between { negated: *negated },
                    vec![v, lo, hi],
                    dt,
                )
            }
            (Op::ScalarFn(entry), inputs) => {
                let mut args = Vec::with_capacity(inputs.len());
                for &in_id in inputs {
                    args.push(self.lower_node(region, in_id)?);
                }
                self.emit_host_call(HostCallOp::ScalarFn(entry), args, dt)
            }
            (Op::VariantFieldPath(fields, as_text), &[input]) => {
                let v = self.lower_node(region, input)?;
                self.emit_host_call(
                    HostCallOp::VariantFieldPath {
                        fields: fields.clone(),
                        as_text: *as_text,
                    },
                    vec![v],
                    dt,
                )
            }
            (Op::InList(negated), inputs) => {
                let mut args = Vec::with_capacity(inputs.len());
                for &in_id in inputs {
                    args.push(self.lower_node(region, in_id)?);
                }
                self.emit_host_call(HostCallOp::InList { negated: *negated }, args, dt)
            }
            (Op::LiteralIn(set), &[input]) => {
                let v = self.lower_node(region, input)?;
                self.emit_host_call(HostCallOp::LiteralIn(set.clone()), vec![v], dt)
            }
            (Op::ShortPrefixIn(prefix, _fallback), []) => {
                let v = self.lower_column(prefix.slot, &DataType::Utf8)?;
                self.emit_host_call(HostCallOp::ShortPrefixIn(prefix.clone()), vec![v], dt)
            }
            (Op::CompiledLike(matcher), &[input]) => {
                let v = self.lower_node(region, input)?;
                self.emit_host_call(HostCallOp::CompiledLike(matcher.clone()), vec![v], dt)
            }
            (Op::CompiledRegex(matcher), &[input]) => {
                let v = self.lower_node(region, input)?;
                self.emit_host_call(HostCallOp::CompiledRegex(matcher.clone()), vec![v], dt)
            }
            (Op::Guard(entry, rhs), &[left]) => {
                let mode = match entry.op {
                    BinaryOp::And => MaskPushMode::NotFalse,
                    BinaryOp::Or => MaskPushMode::NotTrue,
                    _ => return None,
                };
                let lv = self.lower_node(region, left)?;
                let l_reg = self.ensure_bool_reg(lv.clone())?;
                self.push_mask(l_reg, mode)?;
                let rv = self.lower_single(rhs);
                self.pop_mask();
                let rv = rv?;
                self.lower_binary_or_host(lv, entry.op, rv, dt)
            }
            (Op::Coalesce(rest), &[first]) => self.lower_coalesce(region, first, rest, dt),
            (Op::Try(block), []) => self.lower_try(block, dt),
            (
                Op::Case {
                    operand,
                    branches,
                    otherwise,
                    simple,
                },
                [],
            ) => {
                self.lower_case_general(operand.as_ref(), branches, otherwise.as_ref(), *simple, dt)
            }
            _ => None,
        }
    }

    /// Computes the last instruction index reading each vector register slot (`u32::MAX` for
    /// live-out results and slots aliased by vector `Select`) so dead intermediate buffers can
    /// be retired immediately after their last consuming host call.
    pub(in crate::primitives::lane_ir::lower) fn compute_vec_slot_last_use(&self) -> Vec<u32> {
        let num_slots = self.vec_slot_types.len();
        if num_slots == 0 {
            return Vec::new();
        }
        let mut last_use = vec![0u32; num_slots];
        for &reg in &self.live_out_regs {
            if let Some(&slot) = self.reg_vec_slot.get(reg.0 as usize)
                && slot != u16::MAX
            {
                last_use[usize::from(slot)] = u32::MAX;
            }
        }
        for (pc, inst) in self.insts.iter().enumerate() {
            let pc_u32 = pc as u32;
            match *inst {
                LaneInst::CallVectorFn { call_idx, .. } => {
                    let spec = &self.host_calls[usize::from(call_idx)];
                    for arg in &spec.args {
                        if arg.lane_ty == LaneType::Vector {
                            let slot = usize::from(self.reg_vec_slot[arg.reg.0 as usize]);
                            last_use[slot] = last_use[slot].max(pc_u32);
                        }
                    }
                    if let HostCallOp::TrySubprogram { captured, .. } = &spec.op {
                        for &(reg, ty, _) in captured {
                            if ty == LaneType::Vector {
                                let slot = usize::from(self.reg_vec_slot[reg.0 as usize]);
                                last_use[slot] = last_use[slot].max(pc_u32);
                            }
                        }
                    }
                }
                LaneInst::Select {
                    then_val,
                    else_val,
                    ty: LaneType::Vector,
                    ..
                } => {
                    let t_slot = usize::from(self.reg_vec_slot[then_val.0 as usize]);
                    last_use[t_slot] = last_use[t_slot].max(pc_u32);
                    if let Some(e) = else_val {
                        let e_slot = usize::from(self.reg_vec_slot[e.0 as usize]);
                        last_use[e_slot] = last_use[e_slot].max(pc_u32);
                    }
                }
                _ => {}
            }
        }
        for inst in self.insts.iter().rev() {
            if let LaneInst::Select {
                dst,
                then_val,
                else_val,
                ty: LaneType::Vector,
                ..
            } = *inst
            {
                let dst_end = last_use[usize::from(self.reg_vec_slot[dst.0 as usize])];
                let t_slot = usize::from(self.reg_vec_slot[then_val.0 as usize]);
                last_use[t_slot] = last_use[t_slot].max(dst_end);
                if let Some(e) = else_val {
                    let e_slot = usize::from(self.reg_vec_slot[e.0 as usize]);
                    last_use[e_slot] = last_use[e_slot].max(dst_end);
                }
            }
        }
        last_use
    }
}
