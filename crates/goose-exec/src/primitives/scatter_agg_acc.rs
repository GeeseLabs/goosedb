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

use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::operators::hash_agg::AggSpec;
use crate::operators::hash_agg::DecimalAverage;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::ordering::sql_cmp_f64;
use crate::primitives::lane_ir::LaneType;
use crate::primitives::span::Wide128;
use crate::primitives::span::Wide192;

/// Supported SoA fixed-width POD accumulator kinds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PrimitiveAccSpec {
    CountStar,
    CountCol,

    SumI64 { output_type: DataType },
    SumU64,
    SumDecimal { scale: i8, wide: bool },
    SumF64,

    AvgI64,
    AvgDecimal { scale: i8 },
    AvgF64,

    MinI64 { output_type: DataType },
    MaxI64 { output_type: DataType },
    MinU64 { output_type: DataType },
    MaxU64 { output_type: DataType },
    MinDecimal { precision: u8, scale: i8 },
    MaxDecimal { precision: u8, scale: i8 },
    MinF64 { output_type: DataType },
    MaxF64 { output_type: DataType },
}

impl PrimitiveAccSpec {
    /// Returns the primitive accumulator descriptor for an `AggSpec`, or `None` if
    /// the aggregate requires the general `HashAggExec` path.
    pub fn from_agg_spec(spec: &AggSpec) -> Option<Self> {
        if spec.distinct || !spec.order_by.is_empty() || spec.extra_arg.is_some() {
            return None;
        }
        // A filtered COUNT(*) counts a nullable predicate register. Only an
        // unfiltered COUNT(*) consumes every active row without an argument.
        if spec.filter_expr.is_some()
            && (spec.input_type != DataType::Int64
                || (spec.arg_expr.is_none() && spec.func != AggFunc::Count)
                || !matches!(spec.func, AggFunc::Sum | AggFunc::Count))
        {
            return None;
        }
        match spec.func {
            AggFunc::Count => {
                if spec.arg_expr.is_none() && spec.filter_expr.is_none() {
                    Some(Self::CountStar)
                } else {
                    Some(Self::CountCol)
                }
            }
            AggFunc::Sum => match (&spec.input_type, &spec.output_type) {
                (DataType::Decimal(_, s), DataType::Decimal(..)) => Some(Self::SumDecimal {
                    scale: *s,
                    wide: spec.wide_decimal_sum,
                }),
                (
                    DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64,
                    DataType::Int32 | DataType::Int64,
                ) => Some(Self::SumI64 {
                    output_type: spec.output_type.clone(),
                }),
                (
                    DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64,
                    DataType::UInt64,
                ) => Some(Self::SumU64),
                (DataType::Float32 | DataType::Float64, DataType::Float64) => Some(Self::SumF64),
                _ => None,
            },
            AggFunc::Avg => match &spec.input_type {
                DataType::Decimal(_, s) => Some(Self::AvgDecimal { scale: *s }),
                DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                    if spec.has_int_avg_state() =>
                {
                    Some(Self::AvgI64)
                }
                DataType::Float32 | DataType::Float64 | DataType::UInt64 => Some(Self::AvgF64),
                _ => None,
            },
            AggFunc::Min => match &spec.output_type {
                DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Date32
                | DataType::TimestampMicros => Some(Self::MinI64 {
                    output_type: spec.output_type.clone(),
                }),
                DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
                    Some(Self::MinU64 {
                        output_type: spec.output_type.clone(),
                    })
                }
                DataType::Decimal(p, s) => Some(Self::MinDecimal {
                    precision: *p,
                    scale: *s,
                }),
                DataType::Float32 | DataType::Float64 => Some(Self::MinF64 {
                    output_type: spec.output_type.clone(),
                }),
                _ => None,
            },
            AggFunc::Max => match &spec.output_type {
                DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Date32
                | DataType::TimestampMicros => Some(Self::MaxI64 {
                    output_type: spec.output_type.clone(),
                }),
                DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
                    Some(Self::MaxU64 {
                        output_type: spec.output_type.clone(),
                    })
                }
                DataType::Decimal(p, s) => Some(Self::MaxDecimal {
                    precision: *p,
                    scale: *s,
                }),
                DataType::Float32 | DataType::Float64 => Some(Self::MaxF64 {
                    output_type: spec.output_type.clone(),
                }),
                _ => None,
            },
            _ => None,
        }
    }

    /// True if consecutive equal keys can be folded in-register by [`segmented_reduce_64`].
    #[inline]
    pub fn supports_segmented_reduce(&self) -> bool {
        matches!(
            self,
            Self::CountStar
                | Self::CountCol
                | Self::SumI64 { .. }
                | Self::SumU64
                | Self::SumDecimal { .. }
                | Self::MinI64 { .. }
                | Self::MaxI64 { .. }
                | Self::MinU64 { .. }
                | Self::MaxU64 { .. }
                | Self::MinDecimal { .. }
                | Self::MaxDecimal { .. }
        )
    }

    /// Byte footprint per group for memory reservation estimates.
    #[inline]
    pub const fn bytes_per_group(&self) -> usize {
        match self {
            Self::CountStar | Self::CountCol => 8,
            Self::SumI64 { .. } | Self::SumU64 => 17,
            Self::SumDecimal { .. } => 25,
            Self::SumF64 => 9,
            Self::AvgI64 => 24,
            Self::AvgDecimal { .. } => 32,
            Self::AvgF64 => 16,
            Self::MinI64 { .. }
            | Self::MaxI64 { .. }
            | Self::MinU64 { .. }
            | Self::MaxU64 { .. }
            | Self::MinF64 { .. }
            | Self::MaxF64 { .. } => 9,
            Self::MinDecimal { .. } | Self::MaxDecimal { .. } => 17,
        }
    }
}

/// Pure SoA fixed-width POD accumulator column (one per aggregate expression).
pub enum PrimitiveAccCol {
    Count {
        counts: Vec<u64>,
        star: bool,
    },

    SumI64 {
        sums: Vec<Wide128>,
        has_val: Vec<u8>,
        output_type: DataType,
    },
    SumU64 {
        sums: Vec<Wide128>,
        has_val: Vec<u8>,
    },
    SumDecimal {
        sums: Vec<Wide192>,
        has_val: Vec<u8>,
        scale: i8,
        wide: bool,
    },
    SumF64 {
        sums: Vec<f64>,
        has_val: Vec<u8>,
    },

    AvgI64 {
        sums: Vec<Wide128>,
        counts: Vec<u64>,
    },
    AvgDecimal {
        sums: Vec<Wide192>,
        counts: Vec<u64>,
        scale: i8,
    },
    AvgF64 {
        sums: Vec<f64>,
        counts: Vec<u64>,
    },

    ExtremumI64 {
        vals: Vec<i64>,
        has_val: Vec<u8>,
        is_min: bool,
        output_type: DataType,
    },
    ExtremumU64 {
        vals: Vec<u64>,
        has_val: Vec<u8>,
        is_min: bool,
        output_type: DataType,
    },
    ExtremumDecimal {
        vals: Vec<Wide128>,
        has_val: Vec<u8>,
        is_min: bool,
        precision: u8,
        scale: i8,
    },
    ExtremumF64 {
        vals: Vec<f64>,
        has_val: Vec<u8>,
        is_min: bool,
        output_type: DataType,
    },
}

// All columns start with the same capacity and follow the same growth rule.
// Reserve explicitly so admission never has to predict Vec's growth policy.
#[inline]
fn group_capacity_after(current: usize, groups: usize) -> usize {
    if groups <= current {
        current
    } else {
        groups.next_power_of_two()
    }
}

#[inline]
fn resize_column<T: Clone>(values: &mut Vec<T>, groups: usize, fill: T) {
    if groups > values.capacity() {
        let capacity = group_capacity_after(values.capacity(), groups);
        values.reserve_exact(capacity - values.len());
    }
    values.resize(groups, fill);
}

impl PrimitiveAccCol {
    pub fn new(spec: &PrimitiveAccSpec, cap: usize) -> Self {
        match spec {
            PrimitiveAccSpec::CountStar => Self::Count {
                counts: Vec::with_capacity(cap),
                star: true,
            },
            PrimitiveAccSpec::CountCol => Self::Count {
                counts: Vec::with_capacity(cap),
                star: false,
            },
            PrimitiveAccSpec::SumI64 { output_type } => Self::SumI64 {
                sums: Vec::with_capacity(cap),
                has_val: Vec::with_capacity(cap),
                output_type: output_type.clone(),
            },
            PrimitiveAccSpec::SumU64 => Self::SumU64 {
                sums: Vec::with_capacity(cap),
                has_val: Vec::with_capacity(cap),
            },
            PrimitiveAccSpec::SumDecimal { scale, wide } => Self::SumDecimal {
                sums: Vec::with_capacity(cap),
                has_val: Vec::with_capacity(cap),
                scale: *scale,
                wide: *wide,
            },
            PrimitiveAccSpec::SumF64 => Self::SumF64 {
                sums: Vec::with_capacity(cap),
                has_val: Vec::with_capacity(cap),
            },
            PrimitiveAccSpec::AvgI64 => Self::AvgI64 {
                sums: Vec::with_capacity(cap),
                counts: Vec::with_capacity(cap),
            },
            PrimitiveAccSpec::AvgDecimal { scale } => Self::AvgDecimal {
                sums: Vec::with_capacity(cap),
                counts: Vec::with_capacity(cap),
                scale: *scale,
            },
            PrimitiveAccSpec::AvgF64 => Self::AvgF64 {
                sums: Vec::with_capacity(cap),
                counts: Vec::with_capacity(cap),
            },
            PrimitiveAccSpec::MinI64 { output_type } => Self::ExtremumI64 {
                vals: Vec::with_capacity(cap),
                has_val: Vec::with_capacity(cap),
                is_min: true,
                output_type: output_type.clone(),
            },
            PrimitiveAccSpec::MaxI64 { output_type } => Self::ExtremumI64 {
                vals: Vec::with_capacity(cap),
                has_val: Vec::with_capacity(cap),
                is_min: false,
                output_type: output_type.clone(),
            },
            PrimitiveAccSpec::MinU64 { output_type } => Self::ExtremumU64 {
                vals: Vec::with_capacity(cap),
                has_val: Vec::with_capacity(cap),
                is_min: true,
                output_type: output_type.clone(),
            },
            PrimitiveAccSpec::MaxU64 { output_type } => Self::ExtremumU64 {
                vals: Vec::with_capacity(cap),
                has_val: Vec::with_capacity(cap),
                is_min: false,
                output_type: output_type.clone(),
            },
            PrimitiveAccSpec::MinDecimal { precision, scale } => Self::ExtremumDecimal {
                vals: Vec::with_capacity(cap),
                has_val: Vec::with_capacity(cap),
                is_min: true,
                precision: *precision,
                scale: *scale,
            },
            PrimitiveAccSpec::MaxDecimal { precision, scale } => Self::ExtremumDecimal {
                vals: Vec::with_capacity(cap),
                has_val: Vec::with_capacity(cap),
                is_min: false,
                precision: *precision,
                scale: *scale,
            },
            PrimitiveAccSpec::MinF64 { output_type } => Self::ExtremumF64 {
                vals: Vec::with_capacity(cap),
                has_val: Vec::with_capacity(cap),
                is_min: true,
                output_type: output_type.clone(),
            },
            PrimitiveAccSpec::MaxF64 { output_type } => Self::ExtremumF64 {
                vals: Vec::with_capacity(cap),
                has_val: Vec::with_capacity(cap),
                is_min: false,
                output_type: output_type.clone(),
            },
        }
    }

    fn group_capacity(&self) -> usize {
        match self {
            Self::Count { counts, .. }
            | Self::AvgI64 { counts, .. }
            | Self::AvgDecimal { counts, .. }
            | Self::AvgF64 { counts, .. } => counts.capacity(),
            Self::SumI64 { has_val, .. }
            | Self::SumU64 { has_val, .. }
            | Self::SumDecimal { has_val, .. }
            | Self::SumF64 { has_val, .. }
            | Self::ExtremumI64 { has_val, .. }
            | Self::ExtremumU64 { has_val, .. }
            | Self::ExtremumDecimal { has_val, .. }
            | Self::ExtremumF64 { has_val, .. } => has_val.capacity(),
        }
    }

    #[inline]
    pub fn resize_groups(&mut self, new_len: usize) {
        match self {
            Self::Count { counts, .. } => resize_column(counts, new_len, 0),
            Self::SumI64 { sums, has_val, .. } | Self::SumU64 { sums, has_val } => {
                resize_column(sums, new_len, Wide128::ZERO);
                resize_column(has_val, new_len, 0);
            }
            Self::SumDecimal { sums, has_val, .. } => {
                resize_column(sums, new_len, Wide192::ZERO);
                resize_column(has_val, new_len, 0);
            }
            Self::SumF64 { sums, has_val } => {
                resize_column(sums, new_len, 0.0);
                resize_column(has_val, new_len, 0);
            }
            Self::AvgI64 { sums, counts } => {
                resize_column(sums, new_len, Wide128::ZERO);
                resize_column(counts, new_len, 0);
            }
            Self::AvgDecimal { sums, counts, .. } => {
                resize_column(sums, new_len, Wide192::ZERO);
                resize_column(counts, new_len, 0);
            }
            Self::AvgF64 { sums, counts } => {
                resize_column(sums, new_len, 0.0);
                resize_column(counts, new_len, 0);
            }
            Self::ExtremumI64 { vals, has_val, .. } => {
                resize_column(vals, new_len, 0);
                resize_column(has_val, new_len, 0);
            }
            Self::ExtremumU64 { vals, has_val, .. } => {
                resize_column(vals, new_len, 0);
                resize_column(has_val, new_len, 0);
            }
            Self::ExtremumDecimal { vals, has_val, .. } => {
                resize_column(vals, new_len, Wide128::ZERO);
                resize_column(has_val, new_len, 0);
            }
            Self::ExtremumF64 { vals, has_val, .. } => {
                resize_column(vals, new_len, 0.0);
                resize_column(has_val, new_len, 0);
            }
        }
    }

    #[inline]
    pub fn approx_memory_bytes(&self) -> usize {
        match self {
            Self::Count { counts, .. } => counts.capacity() * size_of::<u64>(),
            Self::SumI64 { sums, has_val, .. } | Self::SumU64 { sums, has_val } => {
                sums.capacity() * size_of::<Wide128>() + has_val.capacity()
            }
            Self::SumDecimal { sums, has_val, .. } => {
                sums.capacity() * size_of::<Wide192>() + has_val.capacity()
            }
            Self::SumF64 { sums, has_val } => {
                sums.capacity() * size_of::<f64>() + has_val.capacity()
            }
            Self::AvgI64 { sums, counts } => {
                sums.capacity() * size_of::<Wide128>() + counts.capacity() * size_of::<u64>()
            }
            Self::AvgDecimal { sums, counts, .. } => {
                sums.capacity() * size_of::<Wide192>() + counts.capacity() * size_of::<u64>()
            }
            Self::AvgF64 { sums, counts } => {
                sums.capacity() * size_of::<f64>() + counts.capacity() * size_of::<u64>()
            }
            Self::ExtremumI64 { vals, has_val, .. } => {
                vals.capacity() * size_of::<i64>() + has_val.capacity()
            }
            Self::ExtremumU64 { vals, has_val, .. } => {
                vals.capacity() * size_of::<u64>() + has_val.capacity()
            }
            Self::ExtremumDecimal { vals, has_val, .. } => {
                vals.capacity() * size_of::<Wide128>() + has_val.capacity()
            }
            Self::ExtremumF64 { vals, has_val, .. } => {
                vals.capacity() * size_of::<f64>() + has_val.capacity()
            }
        }
    }

    /// Merges group `src_gid` from `other` into group `dst_gid` of `self`.
    #[inline]
    pub fn merge_group(&mut self, dst_gid: usize, other: &Self, src_gid: usize) {
        match (self, other) {
            (Self::Count { counts: d, .. }, Self::Count { counts: s, .. }) => {
                d[dst_gid] += s[src_gid];
            }
            (
                Self::SumI64 {
                    sums: ds,
                    has_val: dh,
                    ..
                },
                Self::SumI64 {
                    sums: ss,
                    has_val: sh,
                    ..
                },
            )
            | (
                Self::SumU64 {
                    sums: ds,
                    has_val: dh,
                },
                Self::SumU64 {
                    sums: ss,
                    has_val: sh,
                },
            ) => {
                if sh[src_gid] != 0 {
                    ds[dst_gid] = ds[dst_gid].wrapping_add(ss[src_gid]);
                    dh[dst_gid] = 1;
                }
            }
            (
                Self::SumDecimal {
                    sums: ds,
                    has_val: dh,
                    ..
                },
                Self::SumDecimal {
                    sums: ss,
                    has_val: sh,
                    ..
                },
            ) => {
                if sh[src_gid] != 0 {
                    ds[dst_gid].merge(ss[src_gid]);
                    dh[dst_gid] = 1;
                }
            }
            (
                Self::SumF64 {
                    sums: ds,
                    has_val: dh,
                },
                Self::SumF64 {
                    sums: ss,
                    has_val: sh,
                },
            ) => {
                if sh[src_gid] != 0 {
                    ds[dst_gid] += ss[src_gid];
                    dh[dst_gid] = 1;
                }
            }
            (
                Self::AvgI64 {
                    sums: ds,
                    counts: dc,
                },
                Self::AvgI64 {
                    sums: ss,
                    counts: sc,
                },
            ) => {
                ds[dst_gid] = ds[dst_gid].wrapping_add(ss[src_gid]);
                dc[dst_gid] += sc[src_gid];
            }
            (
                Self::AvgDecimal {
                    sums: ds,
                    counts: dc,
                    ..
                },
                Self::AvgDecimal {
                    sums: ss,
                    counts: sc,
                    ..
                },
            ) => {
                ds[dst_gid].merge(ss[src_gid]);
                dc[dst_gid] += sc[src_gid];
            }
            (
                Self::AvgF64 {
                    sums: ds,
                    counts: dc,
                },
                Self::AvgF64 {
                    sums: ss,
                    counts: sc,
                },
            ) => {
                ds[dst_gid] += ss[src_gid];
                dc[dst_gid] += sc[src_gid];
            }
            (
                Self::ExtremumI64 {
                    vals: dv,
                    has_val: dh,
                    is_min,
                    ..
                },
                Self::ExtremumI64 {
                    vals: sv,
                    has_val: sh,
                    ..
                },
            ) => {
                if sh[src_gid] != 0 {
                    let v = sv[src_gid];
                    if dh[dst_gid] == 0
                        || if *is_min {
                            v < dv[dst_gid]
                        } else {
                            v > dv[dst_gid]
                        }
                    {
                        dv[dst_gid] = v;
                        dh[dst_gid] = 1;
                    }
                }
            }
            (
                Self::ExtremumU64 {
                    vals: dv,
                    has_val: dh,
                    is_min,
                    ..
                },
                Self::ExtremumU64 {
                    vals: sv,
                    has_val: sh,
                    ..
                },
            ) => {
                if sh[src_gid] != 0 {
                    let v = sv[src_gid];
                    if dh[dst_gid] == 0
                        || if *is_min {
                            v < dv[dst_gid]
                        } else {
                            v > dv[dst_gid]
                        }
                    {
                        dv[dst_gid] = v;
                        dh[dst_gid] = 1;
                    }
                }
            }
            (
                Self::ExtremumDecimal {
                    vals: dv,
                    has_val: dh,
                    is_min,
                    ..
                },
                Self::ExtremumDecimal {
                    vals: sv,
                    has_val: sh,
                    ..
                },
            ) => {
                if sh[src_gid] != 0 {
                    let v = sv[src_gid];
                    let better = if *is_min {
                        v.cmp_signed(dv[dst_gid]).is_lt()
                    } else {
                        v.cmp_signed(dv[dst_gid]).is_gt()
                    };
                    if dh[dst_gid] == 0 || better {
                        dv[dst_gid] = v;
                        dh[dst_gid] = 1;
                    }
                }
            }
            (
                Self::ExtremumF64 {
                    vals: dv,
                    has_val: dh,
                    is_min,
                    ..
                },
                Self::ExtremumF64 {
                    vals: sv,
                    has_val: sh,
                    ..
                },
            ) => {
                if sh[src_gid] != 0 {
                    let v = sv[src_gid];
                    let better = if *is_min {
                        sql_cmp_f64(v, dv[dst_gid]).is_lt()
                    } else {
                        sql_cmp_f64(v, dv[dst_gid]).is_gt()
                    };
                    if dh[dst_gid] == 0 || better {
                        dv[dst_gid] = v;
                        dh[dst_gid] = 1;
                    }
                }
            }
            _ => unreachable!("Mismatched PrimitiveAccCol variants during merge"),
        }
    }

    /// Emits final GooseDB `Vector` for groups `start..start+len` (for `HashAggMode::Single`).
    #[cfg(feature = "test-utils")]
    pub fn emit_final_slice(&self, start: usize, len: usize) -> exn::Result<Vector, ExecError> {
        let end = start + len;
        let flags_to_nulls = |flags: &[u8]| -> Option<Bitmap> {
            if flags.iter().all(|&h| h != 0) {
                return None;
            }
            let mut bm = MutableBitmap::with_capacity(flags.len());
            for &h in flags {
                bm.push(h != 0);
            }
            Some(bm.freeze())
        };
        match self {
            Self::Count { counts, .. } => {
                let mut buf = MutableBuffer::<i64>::with_capacity(len);
                for &c in &counts[start..end] {
                    buf.push(c as i64);
                }
                Ok(Vector::Flat(FlatVector::Int64 {
                    values: buf.freeze(),
                    nulls: None,
                }))
            }
            Self::SumI64 {
                sums,
                has_val,
                output_type,
            } => {
                let flags = &has_val[start..end];
                let sums = &sums[start..end];
                let nulls = flags_to_nulls(flags);
                let flat =
                    match output_type {
                        DataType::Int32 => {
                            let mut buf = MutableBuffer::<i32>::with_capacity(len);
                            for (&s, &f) in sums.iter().zip(flags) {
                                if f != 0 {
                                    buf.push(i32::try_from(s.to_i128()).map_err(|_| {
                                        ExecError::overflow("Integer SUM overflow")
                                    })?);
                                } else {
                                    buf.push(0);
                                }
                            }
                            FlatVector::Int32 {
                                values: buf.freeze(),
                                nulls,
                            }
                        }
                        _ => {
                            let mut buf = MutableBuffer::<i64>::with_capacity(len);
                            for (&s, &f) in sums.iter().zip(flags) {
                                if f != 0 {
                                    buf.push(i64::try_from(s.to_i128()).map_err(|_| {
                                        ExecError::overflow("Integer SUM overflow")
                                    })?);
                                } else {
                                    buf.push(0);
                                }
                            }
                            FlatVector::Int64 {
                                values: buf.freeze(),
                                nulls,
                            }
                        }
                    };
                Ok(Vector::Flat(flat))
            }
            _ => exn::bail!(ExecError::internal(
                "Use emit_slice with AggSpec for general aggregate emission"
            )),
        }
    }

    /// Emits final or partial GooseDB `Vector`(s) for groups `start..start+len`.
    pub fn emit_slice(
        &self,
        start: usize,
        len: usize,
        spec: &AggSpec,
        mode: HashAggMode,
    ) -> exn::Result<Vec<Vector>, ExecError> {
        let end = start + len;
        let flags_to_nulls = |flags: &[u8]| -> Option<Bitmap> {
            if flags.iter().all(|&h| h != 0) {
                return None;
            }
            let mut bm = MutableBitmap::with_capacity(flags.len());
            for &h in flags {
                bm.push(h != 0);
            }
            Some(bm.freeze())
        };

        match self {
            Self::Count { counts, .. } => {
                let mut buf = MutableBuffer::<i64>::with_capacity(len);
                for &c in &counts[start..end] {
                    buf.push(c as i64);
                }
                Ok(vec![Vector::Flat(FlatVector::Int64 {
                    values: buf.freeze(),
                    nulls: None,
                })])
            }
            Self::SumI64 {
                sums,
                has_val,
                output_type,
            } => {
                let flags = &has_val[start..end];
                let sums = &sums[start..end];
                let nulls = flags_to_nulls(flags);
                if mode == HashAggMode::Partial && spec.has_signed_sum_state() {
                    let mut lo_buf = MutableBuffer::<i64>::with_capacity(len);
                    let mut hi_buf = MutableBuffer::<i64>::with_capacity(len);
                    for &s in sums {
                        let v = s.to_i128();
                        lo_buf.push(v as i64);
                        hi_buf.push((v >> 64) as i64);
                    }
                    return Ok(vec![
                        Vector::Flat(FlatVector::Int64 {
                            values: lo_buf.freeze(),
                            nulls: nulls.clone(),
                        }),
                        Vector::Flat(FlatVector::Int64 {
                            values: hi_buf.freeze(),
                            nulls,
                        }),
                    ]);
                }
                let flat = match output_type {
                    DataType::Int32 => {
                        let mut buf = MutableBuffer::<i32>::with_capacity(len);
                        for (&s, &f) in sums.iter().zip(flags) {
                            if f != 0 {
                                let v = i32::try_from(s.to_i128())
                                    .map_err(|_| ExecError::overflow("Integer SUM overflow"))?;
                                buf.push(v);
                            } else {
                                buf.push(0);
                            }
                        }
                        FlatVector::Int32 {
                            values: buf.freeze(),
                            nulls,
                        }
                    }
                    _ => {
                        let mut buf = MutableBuffer::<i64>::with_capacity(len);
                        for (&s, &f) in sums.iter().zip(flags) {
                            if f != 0 {
                                let v = i64::try_from(s.to_i128())
                                    .map_err(|_| ExecError::overflow("Integer SUM overflow"))?;
                                buf.push(v);
                            } else {
                                buf.push(0);
                            }
                        }
                        FlatVector::Int64 {
                            values: buf.freeze(),
                            nulls,
                        }
                    }
                };
                Ok(vec![Vector::Flat(flat)])
            }
            Self::SumU64 { sums, has_val } => {
                let flags = &has_val[start..end];
                let sums = &sums[start..end];
                let nulls = flags_to_nulls(flags);
                let mut buf = MutableBuffer::<u64>::with_capacity(len);
                for (&s, &f) in sums.iter().zip(flags) {
                    if f != 0 {
                        let v = u64::try_from(s.to_i128())
                            .map_err(|_| ExecError::overflow("Unsigned SUM overflow"))?;
                        buf.push(v);
                    } else {
                        buf.push(0);
                    }
                }
                Ok(vec![Vector::Flat(FlatVector::UInt64 {
                    values: buf.freeze(),
                    nulls,
                })])
            }
            Self::SumDecimal {
                sums,
                has_val,
                scale,
                wide,
            } => {
                let flags = &has_val[start..end];
                let sums = &sums[start..end];
                let nulls = flags_to_nulls(flags);
                if mode == HashAggMode::Partial && *wide {
                    let mut lo_buf = MutableBuffer::<i128>::with_capacity(len);
                    let mut hi_buf = MutableBuffer::<i128>::with_capacity(len);
                    let mut cnt_buf = MutableBuffer::<i64>::with_capacity(len);
                    for (&s, &f) in sums.iter().zip(flags) {
                        if f != 0 {
                            let (lo, hi) = s.to_wide_decimal().parts();
                            lo_buf.push(lo);
                            hi_buf.push(hi);
                            cnt_buf.push(1);
                        } else {
                            lo_buf.push(0);
                            hi_buf.push(0);
                            cnt_buf.push(0);
                        }
                    }
                    return Ok(vec![
                        Vector::Flat(FlatVector::Int64 {
                            values: cnt_buf.freeze(),
                            nulls: None,
                        }),
                        Vector::Flat(FlatVector::Decimal128 {
                            values: lo_buf.freeze(),
                            precision: 38,
                            scale: *scale,
                            nulls: None,
                        }),
                        Vector::Flat(FlatVector::Decimal128 {
                            values: hi_buf.freeze(),
                            precision: 38,
                            scale: 0,
                            nulls: None,
                        }),
                    ]);
                }
                let mut buf = MutableBuffer::<i128>::with_capacity(len);
                let limit = 10u128.pow(38);
                for (&s, &f) in sums.iter().zip(flags) {
                    if f != 0 {
                        let v = s
                            .narrow_i128()
                            .filter(|v| v.unsigned_abs() < limit)
                            .ok_or_else(|| ExecError::overflow("Decimal SUM overflow"))?;
                        buf.push(v);
                    } else {
                        buf.push(0);
                    }
                }
                Ok(vec![Vector::Flat(FlatVector::Decimal128 {
                    values: buf.freeze(),
                    precision: 38,
                    scale: *scale,
                    nulls,
                })])
            }
            Self::SumF64 { sums, has_val } => Ok(vec![Vector::Flat(FlatVector::Float64 {
                values: AlignedBuffer::from_slice(&sums[start..end]),
                nulls: flags_to_nulls(&has_val[start..end]),
            })]),
            Self::AvgI64 { sums, counts } => {
                let sums = &sums[start..end];
                let counts = &counts[start..end];
                if mode == HashAggMode::Partial {
                    let mut lo_buf = MutableBuffer::<i64>::with_capacity(len);
                    let mut hi_buf = MutableBuffer::<i64>::with_capacity(len);
                    let mut cnt_buf = MutableBuffer::<i64>::with_capacity(len);
                    for (&s, &c) in sums.iter().zip(counts) {
                        let v = s.to_i128();
                        lo_buf.push(v as i64);
                        hi_buf.push((v >> 64) as i64);
                        cnt_buf.push(c as i64);
                    }
                    return Ok(vec![
                        Vector::Flat(FlatVector::Int64 {
                            values: lo_buf.freeze(),
                            nulls: None,
                        }),
                        Vector::Flat(FlatVector::Int64 {
                            values: hi_buf.freeze(),
                            nulls: None,
                        }),
                        Vector::Flat(FlatVector::Int64 {
                            values: cnt_buf.freeze(),
                            nulls: None,
                        }),
                    ]);
                }
                let mut buf = MutableBuffer::<f64>::with_capacity(len);
                let any_zero = counts.contains(&0);
                let mut bm = any_zero.then(|| MutableBitmap::with_capacity(len));
                for (&s, &c) in sums.iter().zip(counts) {
                    if c == 0 {
                        buf.push(0.0);
                        if let Some(b) = bm.as_mut() {
                            b.push(false);
                        }
                    } else {
                        buf.push(DecimalAverage::int_value(s.to_i128(), c));
                        if let Some(b) = bm.as_mut() {
                            b.push(true);
                        }
                    }
                }
                Ok(vec![Vector::Flat(FlatVector::Float64 {
                    values: buf.freeze(),
                    nulls: bm.map(MutableBitmap::freeze),
                })])
            }
            Self::AvgDecimal {
                sums,
                counts,
                scale,
            } => {
                let sums = &sums[start..end];
                let counts = &counts[start..end];
                if mode == HashAggMode::Partial {
                    let mut lo_buf = MutableBuffer::<i128>::with_capacity(len);
                    let mut hi_buf = MutableBuffer::<i128>::with_capacity(len);
                    let mut cnt_buf = MutableBuffer::<i64>::with_capacity(len);
                    for (&s, &c) in sums.iter().zip(counts) {
                        let (lo, hi) = s.to_wide_decimal().parts();
                        lo_buf.push(lo);
                        hi_buf.push(hi);
                        cnt_buf.push(c as i64);
                    }
                    return Ok(vec![
                        Vector::Flat(FlatVector::Decimal128 {
                            values: lo_buf.freeze(),
                            precision: 38,
                            scale: *scale,
                            nulls: None,
                        }),
                        Vector::Flat(FlatVector::Decimal128 {
                            values: hi_buf.freeze(),
                            precision: 38,
                            scale: 0,
                            nulls: None,
                        }),
                        Vector::Flat(FlatVector::Int64 {
                            values: cnt_buf.freeze(),
                            nulls: None,
                        }),
                    ]);
                }
                let mut buf = MutableBuffer::<f64>::with_capacity(len);
                let any_zero = counts.contains(&0);
                let mut bm = any_zero.then(|| MutableBitmap::with_capacity(len));
                for (&s, &c) in sums.iter().zip(counts) {
                    let val = DecimalAverage {
                        total: s.to_wide_decimal(),
                        count: c,
                        scale: *scale,
                    }
                    .value();
                    match val {
                        Some(v) => {
                            buf.push(v);
                            if let Some(b) = bm.as_mut() {
                                b.push(true);
                            }
                        }
                        None => {
                            buf.push(0.0);
                            if let Some(b) = bm.as_mut() {
                                b.push(false);
                            }
                        }
                    }
                }
                Ok(vec![Vector::Flat(FlatVector::Float64 {
                    values: buf.freeze(),
                    nulls: bm.map(MutableBitmap::freeze),
                })])
            }
            Self::AvgF64 { sums, counts } => {
                let sums = &sums[start..end];
                let counts = &counts[start..end];
                if mode == HashAggMode::Partial {
                    let mut cnt_buf = MutableBuffer::<i64>::with_capacity(len);
                    for &c in counts {
                        cnt_buf.push(c as i64);
                    }
                    return Ok(vec![
                        Vector::Flat(FlatVector::Float64 {
                            values: AlignedBuffer::from_slice(sums),
                            nulls: None,
                        }),
                        Vector::Flat(FlatVector::Int64 {
                            values: cnt_buf.freeze(),
                            nulls: None,
                        }),
                    ]);
                }
                let mut buf = MutableBuffer::<f64>::with_capacity(len);
                let any_zero = counts.contains(&0);
                let mut bm = any_zero.then(|| MutableBitmap::with_capacity(len));
                for (&s, &c) in sums.iter().zip(counts) {
                    if c == 0 {
                        buf.push(0.0);
                        if let Some(b) = bm.as_mut() {
                            b.push(false);
                        }
                    } else {
                        buf.push(s / (c as f64));
                        if let Some(b) = bm.as_mut() {
                            b.push(true);
                        }
                    }
                }
                Ok(vec![Vector::Flat(FlatVector::Float64 {
                    values: buf.freeze(),
                    nulls: bm.map(MutableBitmap::freeze),
                })])
            }
            Self::ExtremumI64 {
                vals,
                has_val,
                output_type,
                ..
            } => {
                let values = &vals[start..end];
                let nulls = flags_to_nulls(&has_val[start..end]);
                let flat = match output_type {
                    DataType::Int8 => {
                        let mut b = MutableBuffer::<i8>::with_capacity(len);
                        for &v in values {
                            b.push(v as i8);
                        }
                        FlatVector::Int8 {
                            values: b.freeze(),
                            nulls,
                        }
                    }
                    DataType::Int16 => {
                        let mut b = MutableBuffer::<i16>::with_capacity(len);
                        for &v in values {
                            b.push(v as i16);
                        }
                        FlatVector::Int16 {
                            values: b.freeze(),
                            nulls,
                        }
                    }
                    DataType::Int32 => {
                        let mut b = MutableBuffer::<i32>::with_capacity(len);
                        for &v in values {
                            b.push(v as i32);
                        }
                        FlatVector::Int32 {
                            values: b.freeze(),
                            nulls,
                        }
                    }
                    DataType::Date32 => {
                        let mut b = MutableBuffer::<i32>::with_capacity(len);
                        for &v in values {
                            b.push(v as i32);
                        }
                        FlatVector::Date32 {
                            values: b.freeze(),
                            nulls,
                        }
                    }
                    DataType::TimestampMicros => FlatVector::TimestampMicros {
                        values: AlignedBuffer::from_slice(values),
                        nulls,
                    },
                    _ => FlatVector::Int64 {
                        values: AlignedBuffer::from_slice(values),
                        nulls,
                    },
                };
                Ok(vec![Vector::Flat(flat)])
            }
            Self::ExtremumU64 {
                vals,
                has_val,
                output_type,
                ..
            } => {
                let values = &vals[start..end];
                let nulls = flags_to_nulls(&has_val[start..end]);
                let flat = match output_type {
                    DataType::UInt8 => {
                        let mut b = MutableBuffer::<u8>::with_capacity(len);
                        for &v in values {
                            b.push(v as u8);
                        }
                        FlatVector::UInt8 {
                            values: b.freeze(),
                            nulls,
                        }
                    }
                    DataType::UInt16 => {
                        let mut b = MutableBuffer::<u16>::with_capacity(len);
                        for &v in values {
                            b.push(v as u16);
                        }
                        FlatVector::UInt16 {
                            values: b.freeze(),
                            nulls,
                        }
                    }
                    DataType::UInt32 => {
                        let mut b = MutableBuffer::<u32>::with_capacity(len);
                        for &v in values {
                            b.push(v as u32);
                        }
                        FlatVector::UInt32 {
                            values: b.freeze(),
                            nulls,
                        }
                    }
                    _ => FlatVector::UInt64 {
                        values: AlignedBuffer::from_slice(values),
                        nulls,
                    },
                };
                Ok(vec![Vector::Flat(flat)])
            }
            Self::ExtremumDecimal {
                vals,
                has_val,
                precision,
                scale,
                ..
            } => {
                let values = &vals[start..end];
                let nulls = flags_to_nulls(&has_val[start..end]);
                let mut buf = MutableBuffer::<i128>::with_capacity(len);
                for &v in values {
                    buf.push(v.to_i128());
                }
                Ok(vec![Vector::Flat(FlatVector::Decimal128 {
                    values: buf.freeze(),
                    precision: *precision,
                    scale: *scale,
                    nulls,
                })])
            }
            Self::ExtremumF64 {
                vals,
                has_val,
                output_type,
                ..
            } => {
                let values = &vals[start..end];
                let nulls = flags_to_nulls(&has_val[start..end]);
                let flat = if *output_type == DataType::Float32 {
                    let mut b = MutableBuffer::<f32>::with_capacity(len);
                    for &v in values {
                        b.push(v as f32);
                    }
                    FlatVector::Float32 {
                        values: b.freeze(),
                        nulls,
                    }
                } else {
                    FlatVector::Float64 {
                        values: AlignedBuffer::from_slice(values),
                        nulls,
                    }
                };
                Ok(vec![Vector::Flat(flat)])
            }
        }
    }
}

/// Collection of SoA POD accumulator columns for all aggregates in one operator.
pub struct PrimitiveAccTable {
    pub cols: Vec<PrimitiveAccCol>,
    pub num_groups: usize,
}

impl PrimitiveAccTable {
    pub fn new(specs: &[PrimitiveAccSpec], initial_cap: usize) -> Self {
        let cols = specs
            .iter()
            .map(|s| PrimitiveAccCol::new(s, initial_cap))
            .collect();
        Self {
            cols,
            num_groups: 0,
        }
    }

    // GROUP BY without aggregates consumes no accumulator storage.
    #[inline]
    pub(super) fn group_capacity(&self) -> usize {
        self.cols
            .first()
            .map_or(usize::MAX, PrimitiveAccCol::group_capacity)
    }

    pub(super) fn capacity_after(&self, groups: usize) -> usize {
        group_capacity_after(self.group_capacity(), groups)
    }

    #[inline]
    pub fn resize_groups(&mut self, new_groups: usize) {
        if new_groups != self.num_groups {
            for col in &mut self.cols {
                col.resize_groups(new_groups);
            }
            self.num_groups = new_groups;
        }
    }

    #[inline]
    pub fn approx_memory_bytes(&self) -> usize {
        self.cols
            .iter()
            .map(PrimitiveAccCol::approx_memory_bytes)
            .sum()
    }

    #[inline]
    pub fn merge_group_from(&mut self, dst_gid: usize, other: &Self, src_gid: usize) {
        for (dst, src) in self.cols.iter_mut().zip(other.cols.iter()) {
            dst.merge_group(dst_gid, src, src_gid);
        }
    }
}

/// Ensures `LaneType` matches what `PrimitiveAccSpec` expects when lowering aggregate arguments.
pub fn required_arg_lane_type(spec: &PrimitiveAccSpec) -> Option<LaneType> {
    match spec {
        PrimitiveAccSpec::CountStar => None,
        PrimitiveAccSpec::CountCol => None, // any lane type allowed; validity bitmask is inspected
        PrimitiveAccSpec::SumI64 { .. }
        | PrimitiveAccSpec::AvgI64
        | PrimitiveAccSpec::MinI64 { .. }
        | PrimitiveAccSpec::MaxI64 { .. } => Some(LaneType::I64),
        PrimitiveAccSpec::SumU64
        | PrimitiveAccSpec::MinU64 { .. }
        | PrimitiveAccSpec::MaxU64 { .. } => Some(LaneType::U64),
        PrimitiveAccSpec::SumDecimal { .. }
        | PrimitiveAccSpec::AvgDecimal { .. }
        | PrimitiveAccSpec::MinDecimal { .. }
        | PrimitiveAccSpec::MaxDecimal { .. } => Some(LaneType::Wide128),
        PrimitiveAccSpec::SumF64
        | PrimitiveAccSpec::AvgF64
        | PrimitiveAccSpec::MinF64 { .. }
        | PrimitiveAccSpec::MaxF64 { .. } => Some(LaneType::F64),
    }
}
