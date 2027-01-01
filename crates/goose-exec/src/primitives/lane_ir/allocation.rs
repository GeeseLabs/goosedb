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

//! Assign physical slots once, after lowering and before publishing a stage.
//! The scalar interpreter can then index the frame directly. A high word exists
//! only for the contiguous prefix of slots that can hold a wide value.

use super::LaneInst;
use super::LaneProgram;
use super::LaneType;
use super::Reg;
use super::host_call::HostCallOp;
use super::host_call::HostCallSpec;
use super::materializer::LaneOutSpec;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PhysReg(pub u8);

impl From<PhysReg> for Reg {
    fn from(value: PhysReg) -> Self {
        Self(value.0.into())
    }
}

/// One description of register operands serves both liveness and relocation.
/// Definitions and reads at the same PC overlap, including repeated operands.
impl LaneInst {
    fn registers(&mut self, calls: &mut [HostCallSpec], mut visit: impl FnMut(&mut Reg)) {
        match self {
            Self::LoadCol { dst, .. }
            | Self::LoadStrPack64 { dst, .. }
            | Self::LoadVecCol { dst, .. }
            | Self::ConstVec { dst, .. }
            | Self::ConstNull { dst, .. }
            | Self::Const64 { dst, .. }
            | Self::Const128 { dst, .. } => visit(dst),

            Self::GatherTuple { dst, slot: src, .. }
            | Self::Neg64 { dst, src, .. }
            | Self::Neg128 { dst, src }
            | Self::DatePart { dst, src, .. }
            | Self::BoolNot { dst, src }
            | Self::Scale128 { dst, src, .. }
            | Self::IsNull { dst, src, .. }
            | Self::Cast64 { dst, src, .. }
            | Self::Widen64To128 { dst, src, .. }
            | Self::Narrow128To64 { dst, src, .. }
            | Self::HashMix64 { dst, src, .. } => {
                visit(src);
                visit(dst);
            }

            Self::Add64 { dst, lhs, rhs, .. }
            | Self::Sub64 { dst, lhs, rhs, .. }
            | Self::Mul64 { dst, lhs, rhs, .. }
            | Self::Div64 { dst, lhs, rhs, .. }
            | Self::Rem64 { dst, lhs, rhs, .. }
            | Self::IntegerRatio { dst, lhs, rhs }
            | Self::Add128 { dst, lhs, rhs, .. }
            | Self::Sub128 { dst, lhs, rhs, .. }
            | Self::Mul128 { dst, lhs, rhs, .. }
            | Self::ScaledAddSub128 {
                dst,
                lhs: (lhs, _),
                rhs: (rhs, _),
                ..
            }
            | Self::Cmp64 { dst, lhs, rhs, .. }
            | Self::Cmp128 { dst, lhs, rhs, .. }
            | Self::BitAnd { dst, lhs, rhs }
            | Self::BitOr { dst, lhs, rhs }
            | Self::BitXor { dst, lhs, rhs }
            | Self::BoolAnd { dst, lhs, rhs }
            | Self::BoolOr { dst, lhs, rhs }
            | Self::PackKey128 {
                dst,
                lo_reg: lhs,
                hi_reg: rhs,
            } => {
                visit(lhs);
                visit(rhs);
                visit(dst);
            }
            Self::Select {
                dst,
                cond,
                then_val,
                else_val,
                ..
            } => {
                visit(cond);
                visit(then_val);
                if let Some(reg) = else_val {
                    visit(reg);
                }
                visit(dst);
            }
            Self::PackKey64 {
                dst, parts, count, ..
            } => {
                for part in &mut parts[..*count as usize] {
                    visit(part);
                }
                visit(dst);
            }
            #[cfg(feature = "test-utils")]
            Self::StoreCol { src, .. } => visit(src),
            Self::EmitMask { src, .. }
            | Self::PushMask { src, .. }
            | Self::NarrowMask { src, .. } => visit(src),
            Self::PopMask | Self::SaveMask => {}
            Self::CallVectorFn { dst, call_idx } => {
                let call = &mut calls[*call_idx as usize];
                for arg in &mut call.args {
                    visit(&mut arg.reg);
                }
                if let HostCallOp::TrySubprogram { captured, .. } = &mut call.op {
                    // Only the caller side of TRY lives in this register file.
                    for (reg, ..) in captured {
                        visit(reg);
                    }
                }
                visit(dst);
            }
        }
    }
}

/// A value available on a dense edge. Sparse edges reconstruct it from
/// the row handles only when it remains live in the next block.
pub(in crate::primitives) struct ResidualLoad {
    pub col: usize,
    pub ty: LaneType,
    pub dst: PhysReg,
}

pub(in crate::primitives) struct Allocation {
    pub map: Vec<PhysReg>,
    pub residuals: Vec<ResidualLoad>,
    pub extra_masks: usize,
}

impl LaneProgram {
    pub(in crate::primitives) fn wide_regs(&self) -> usize {
        // Physical slots put wide values first. Unallocated replay
        // programs may mix widths, so cover their last wide slot too.
        self.reg_types
            .iter()
            .rposition(|ty| *ty == LaneType::Wide128)
            .map_or(0, |i| i + 1)
    }

    /// Scalar SSA numbers increase in emission order. A register read at the
    /// sink stays live past the last instruction, even if it was also a source.
    pub(in crate::primitives) fn allocate(
        &mut self,
        outputs: &mut [LaneOutSpec],
        external: &[(usize, Reg)],
        cut: Option<usize>,
    ) -> Option<Allocation> {
        let mut intervals = vec![(usize::MAX, 0); self.num_regs()];
        let mut touch = |pc: usize, reg: Reg| {
            let (first, last) = &mut intervals[reg.0 as usize];
            *first = (*first).min(pc);
            *last = (*last).max(pc);
        };
        let mut depth = 0usize;
        let mut peak = 0usize;
        for (pc, inst) in self.insts.iter_mut().enumerate() {
            match inst {
                LaneInst::PushMask { .. } | LaneInst::SaveMask => {
                    depth += 1;
                    peak = peak.max(depth);
                }
                LaneInst::PopMask => depth -= 1,
                _ => {}
            }
            inst.registers(&mut self.host_calls, |reg| touch(pc, *reg));
        }
        for &(pc, reg) in external {
            touch(pc, reg);
        }
        for out in outputs.iter() {
            touch(self.insts.len(), out.reg);
        }

        let mut map = vec![PhysReg(0); self.num_regs()];
        let mut types = Vec::new();
        let mut slots = Vec::new();
        // Retain the logical type of each physical slot. Vector slots have
        // independent lifetimes managed by the host, including TRY captures.
        for ty in [
            LaneType::Wide128,
            LaneType::I64,
            LaneType::U64,
            LaneType::F64,
            LaneType::Bool,
            LaneType::Vector,
        ] {
            let mut live = Vec::<(usize, PhysReg)>::new();
            let mut free = Vec::new();
            for (id, &kind) in self.reg_types.iter().enumerate() {
                if kind != ty {
                    continue;
                }
                let (first, last) = intervals[id];
                if first == usize::MAX {
                    continue;
                }
                if ty != LaneType::Vector {
                    live.retain(|&(end, reg)| {
                        if end < first {
                            free.push(reg);
                        }
                        end >= first
                    });
                }
                let reg = if let Some(reg) = free.pop() {
                    reg
                } else {
                    let reg = PhysReg(u8::try_from(types.len()).ok()?);
                    types.push(ty);
                    if !self.reg_vec_slot.is_empty() {
                        slots.push(self.reg_vec_slot[id]);
                    }
                    reg
                };
                map[id] = reg;
                live.push((last, reg));
            }
        }
        let mut residuals = Vec::new();
        if let Some(pc) = cut {
            for inst in &self.insts[..pc] {
                if let LaneInst::LoadCol { dst, col_idx, ty } = *inst
                    && intervals[usize::from(dst.0)].1 >= pc
                {
                    residuals.push(ResidualLoad {
                        col: usize::from(col_idx),
                        ty,
                        dst: map[usize::from(dst.0)],
                    });
                }
            }
        }
        let relocate = |reg: &mut Reg| *reg = map[reg.0 as usize].into();
        for inst in &mut self.insts {
            inst.registers(&mut self.host_calls, relocate);
        }
        for out in outputs {
            relocate(&mut out.reg);
        }
        self.reg_types = types;
        self.reg_vec_slot = slots;
        // Keep the diagnostic boundary in program order when SSA
        // definitions start sharing slots. A later CASE condition may
        // need the aggregate's predicate semantics on a NULL left side.
        let super::FaultBoundary::VirtualReg(first) = self.fault_boundary else {
            unreachable!("already allocated")
        };
        let end = intervals[first..]
            .iter()
            .map(|&(pc, _)| pc)
            .min()
            .unwrap_or(self.insts.len());
        self.fault_boundary = super::FaultBoundary::Instruction(end);
        Some(Allocation {
            map,
            residuals,
            extra_masks: peak.saturating_sub(super::MAX_MASK_STACK),
        })
    }
}
