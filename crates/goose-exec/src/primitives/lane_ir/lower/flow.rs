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

//! Operations at boundaries between pipeline steps.

use super::DataType;
use super::EnvSlot;
use super::LaneInst;
use super::LaneLowerer;
use super::LaneType;
use super::LoweredVal;
use super::Reg;

impl LaneLowerer {
    /// Begin a new row domain. Symbolic columns and literals may cross this
    /// boundary, but their lane positions and cached loads may not.
    pub(in crate::primitives) fn reset_loads(&mut self, keep_fixed: bool) {
        if !keep_fixed {
            self.col_cache.clear();
        }
        self.str_pack_cache.clear();
        self.const64_cache.clear();
        self.const128_cache.clear();
        self.vec_col_cache.clear();
        self.const_vec_cache.clear();
    }

    pub(in crate::primitives) fn append_row_number(&mut self) -> Option<Reg> {
        let reg = self.alloc_reg(LaneType::I64)?;
        self.env.push(EnvSlot::Value(LoweredVal {
            reg,
            lane_ty: LaneType::I64,
            data_type: DataType::Int64,
        }));
        self.projected = true;
        Some(reg)
    }

    /// Only the last conjunct needs a count. A fresh RHS literal and
    /// its comparison result have no users outside this root. Evict the
    /// literal from the CSE cache so a later step can materialize it anew.
    pub(in crate::primitives) fn count_active(&mut self, step: usize) -> Option<()> {
        let slot = Some(step.try_into().ok()?);
        if let [
            ..,
            LaneInst::Const64 {
                dst: literal,
                bits,
                ty,
            },
            LaneInst::Cmp64 {
                dst,
                op,
                lhs,
                rhs,
                ty: cmp_ty,
            },
            LaneInst::EmitMask { src, .. },
        ] = *self.insts.as_slice()
            && matches!(ty, LaneType::I64 | LaneType::U64)
            && ty == cmp_ty
            && lhs != rhs
            && rhs == literal
            && src == dst
            && self.insts.len() >= self.last_filter? + 3
        {
            self.const64_cache.remove(&(bits, ty));
            self.insts.truncate(self.insts.len() - 3);
            self.emit(LaneInst::EmitMask {
                src: lhs,
                compare: Some((op, bits, ty)),
                metric_slot: slot,
            });
        } else {
            let LaneInst::EmitMask { metric_slot, .. } = self.insts.last_mut()? else {
                return None;
            };
            *metric_slot = slot;
        }
        Some(())
    }
}
