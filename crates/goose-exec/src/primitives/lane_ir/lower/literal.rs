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

//! Materialize typed SQL constants in the register file.

use goose_ir::DataType;
use goose_ir::ScalarValue;

use crate::primitives::lane_ir::LaneType;
use crate::primitives::lane_ir::lower::LaneLowerer;
use crate::primitives::lane_ir::lower::LoweredVal;
use crate::primitives::span::Wide128;

impl LaneLowerer {
    /// Align an exact addend once when lowering (constant +/- column) * factor.
    /// Any potentially lossy or overflowing conversion stays in the masked
    /// expression, where it can only fault on an active non-null lane.
    pub(super) fn lower_adjustment(
        &mut self,
        value: &ScalarValue,
        inner: &DataType,
    ) -> Option<LoweredVal> {
        if let DataType::Decimal(p, scale) = *inner
            && let Some((n, from)) = goose_ir::decimal::coefficient(value)
            && from < scale
            && let Ok(n) = goose_ir::decimal::rescale(n, from, scale)
            && goose_ir::decimal::checked_coefficient(n, p, scale).is_ok()
        {
            return self.lower_literal(&ScalarValue::Decimal128(n, p, scale), inner);
        }
        self.lower_literal(value, &value.data_type())
    }

    pub(super) fn lower_literal(&mut self, sv: &ScalarValue, dt: &DataType) -> Option<LoweredVal> {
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
}
