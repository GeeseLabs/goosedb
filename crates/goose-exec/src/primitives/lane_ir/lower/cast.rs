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

//! Inline numeric and decimal cast lowering for [`LaneLowerer`].

use goose_ir::DataType;

use crate::primitives::lane_ir::LaneInst;
use crate::primitives::lane_ir::LaneType;
use crate::primitives::lane_ir::lower::LaneLowerer;
use crate::primitives::lane_ir::lower::LoweredVal;

impl LaneLowerer {
    pub(crate) fn lower_cast(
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
                if try_cast {
                    return None;
                }
                if s1 == s2 && v.lane_ty == LaneType::Wide128 && *p2 >= 38 {
                    return Some(LoweredVal {
                        reg: v.reg,
                        lane_ty: LaneType::Wide128,
                        data_type: target_dt.clone(),
                    });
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
}
