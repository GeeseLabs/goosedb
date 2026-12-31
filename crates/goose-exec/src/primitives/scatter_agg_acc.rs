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

use std::sync::Arc;

use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::operators::hash_agg::AggSpec;
use crate::operators::hash_agg::ColumnarAccs;
use crate::primitives::lane_ir::LaneLowerer;
use crate::primitives::lane_ir::LaneType;

/// Input register constraints for aggregates supported by the tile kernels.
/// The original `AggSpec` determines storage, partial state and result types.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PrimitiveAccSpec {
    Count,
    Sum(LaneType),
    Extremum(LaneType),

    AvgI64,
    AvgDecimal,
    AvgF64,
}

impl PrimitiveAccSpec {
    pub fn from_agg_spec(spec: &AggSpec) -> Option<Self> {
        if spec.distinct
            || !spec.order_by.is_empty()
            || spec.extra_arg.is_some()
            || (spec.arg_expr.is_none() && spec.func != AggFunc::Count)
        {
            return None;
        }
        // A filtered COUNT(*) consumes a nullable predicate register.
        if spec.filter_expr.is_some()
            && (spec.input_type != DataType::Int64
                || !matches!(spec.func, AggFunc::Sum | AggFunc::Count))
        {
            return None;
        }
        match spec.func {
            AggFunc::Count => Some(Self::Count),
            AggFunc::Sum => match (&spec.input_type, &spec.output_type) {
                (DataType::Decimal(..), DataType::Decimal(..)) => {
                    Some(Self::Sum(LaneType::Wide128))
                }
                (ty, DataType::Int32 | DataType::Int64) if ty.is_signed_integer() => {
                    Some(Self::Sum(LaneType::I64))
                }
                (ty, DataType::UInt64) if ty.is_unsigned_integer() => {
                    Some(Self::Sum(LaneType::U64))
                }
                (DataType::Float32 | DataType::Float64, DataType::Float64) => {
                    Some(Self::Sum(LaneType::F64))
                }
                _ => None,
            },
            AggFunc::Avg if spec.has_int_avg_state() => Some(Self::AvgI64),
            AggFunc::Avg => match &spec.input_type {
                DataType::Decimal(..) => Some(Self::AvgDecimal),
                DataType::Float32 | DataType::Float64 | DataType::UInt64 => Some(Self::AvgF64),
                _ => None,
            },
            AggFunc::Min | AggFunc::Max => match LaneLowerer::lane_type_of(&spec.output_type)? {
                LaneType::Bool => None,
                ty => Some(Self::Extremum(ty)),
            },
            _ => None,
        }
    }

    pub fn supports_segmented_reduce(&self) -> bool {
        match self {
            Self::Count => true,
            Self::Sum(ty) | Self::Extremum(ty) => *ty != LaneType::F64,
            Self::AvgI64 | Self::AvgDecimal | Self::AvgF64 => false,
        }
    }
}

/// COUNT reads only the validity mask and accepts any register type.
pub fn required_arg_lane_type(spec: &PrimitiveAccSpec) -> Option<LaneType> {
    match spec {
        PrimitiveAccSpec::Count => None,
        PrimitiveAccSpec::Sum(ty) | PrimitiveAccSpec::Extremum(ty) => Some(*ty),
        PrimitiveAccSpec::AvgI64 => Some(LaneType::I64),
        PrimitiveAccSpec::AvgDecimal => Some(LaneType::Wide128),
        PrimitiveAccSpec::AvgF64 => Some(LaneType::F64),
    }
}

/// A single admitted group capacity covers every fixed-width accumulator buffer.
/// Tail rollback shortens the live prefix while retaining its reservation.
pub struct PrimitiveAccTable {
    pub columns: ColumnarAccs,
    pub num_groups: usize,
    capacity: usize,
}

impl PrimitiveAccTable {
    pub fn new(specs: &Arc<Vec<AggSpec>>, initial_cap: usize) -> Self {
        assert!(
            specs
                .iter()
                .all(|s| PrimitiveAccSpec::from_agg_spec(s).is_some()),
            "tile aggregation requires fixed-width aggregate inputs"
        );
        let mut columns = ColumnarAccs::unpaired(Arc::clone(specs));
        for col in &mut columns.cols {
            col.resize_fixed(0, initial_cap);
        }
        Self {
            columns,
            num_groups: 0,
            // GROUP BY without aggregates never grows accumulator storage.
            capacity: if specs.is_empty() {
                usize::MAX
            } else {
                initial_cap
            },
        }
    }

    pub(crate) fn header_bytes(spec_count: usize) -> usize {
        ColumnarAccs::header_bytes(spec_count)
    }

    #[inline]
    pub(super) fn group_capacity(&self) -> usize {
        self.capacity
    }

    pub(super) fn capacity_after(&self, groups: usize) -> usize {
        if groups <= self.capacity {
            self.capacity
        } else {
            groups.next_power_of_two()
        }
    }

    #[inline]
    pub fn resize_groups(&mut self, new_groups: usize) {
        if new_groups != self.num_groups {
            self.capacity = self.capacity_after(new_groups);
            for col in &mut self.columns.cols {
                col.resize_fixed(new_groups, self.capacity);
            }
            self.num_groups = new_groups;
        }
    }

    pub fn approx_memory_bytes(&self) -> usize {
        self.columns.approx_memory_bytes()
    }

    pub fn merge_partials(
        &mut self,
        gids: &[u32],
        selected: &[usize],
        columns: &[Vector],
    ) -> exn::Result<(), ExecError> {
        self.columns.merge_partials(gids, selected, columns)
    }

    #[inline]
    pub fn merge_group_from(&mut self, dst_gid: usize, other: &Self, src_gid: usize) {
        self.columns
            .merge_group_from(dst_gid, &other.columns, src_gid);
    }
}
