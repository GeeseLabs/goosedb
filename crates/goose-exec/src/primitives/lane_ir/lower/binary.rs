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

//! Native binary operations, including implicit type alignment for comparisons.

use goose_ir::BinaryOp;
use goose_ir::DataType;

use super::LaneLowerer;
use super::LoweredVal;
use crate::primitives::lane_ir::CmpOp;
use crate::primitives::lane_ir::LaneInst;
use crate::primitives::lane_ir::LaneType;

impl LaneLowerer {
    pub(super) fn lower_binary(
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

    pub(super) fn lower_cmp_vals(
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
}
