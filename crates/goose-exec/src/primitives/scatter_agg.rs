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

//! Pure SoA fixed-width POD accumulators and side-effect-free relational reduction
//! primitives: [`global_reduce`], [`scatter_agg`], [`segmented_reduce_64`], and
//! [`eval_fused_filter_project_hash`].
//!
//! All inner reduction kernels operate strictly on pre-allocated bounded buffers with
//! zero `MemoryPool` calls and zero intermediate `Vector` materialization.

use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::ScalarValue;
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
use crate::primitives::compact::compact_tile_mask;
use crate::primitives::hash::DEFAULT_HASH_SEED;
use crate::primitives::hash::hash_mix64;
use crate::primitives::lane_ir::KernelErrorKind;
use crate::primitives::lane_ir::LaneProgram;
use crate::primitives::lane_ir::LaneType;
use crate::primitives::lane_ir::Reg;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::TileRegisterFile;
use crate::primitives::lane_ir::eval_tile;
use crate::primitives::open_addr::OpenAddrTable64;
use crate::primitives::open_addr::OpenAddrTable128;
use crate::primitives::span::ColumnSpan;
use crate::primitives::span::Wide128;
use crate::primitives::span::Wide192;

/// Number of small-group slots eligible for 4-lane privatized scatter accumulation.
const SMALL_GROUP_LIMIT: usize = 16;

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
        if spec.distinct
            || !spec.order_by.is_empty()
            || spec.filter_expr.is_some()
            || spec.extra_arg.is_some()
        {
            return None;
        }
        match spec.func {
            AggFunc::Count => {
                if spec.arg_expr.is_none() {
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

    #[inline]
    pub fn resize_groups(&mut self, new_len: usize) {
        match self {
            Self::Count { counts, .. } => counts.resize(new_len, 0),
            Self::SumI64 { sums, has_val, .. } | Self::SumU64 { sums, has_val } => {
                sums.resize(new_len, Wide128::ZERO);
                has_val.resize(new_len, 0);
            }
            Self::SumDecimal { sums, has_val, .. } => {
                sums.resize(new_len, Wide192::ZERO);
                has_val.resize(new_len, 0);
            }
            Self::SumF64 { sums, has_val } => {
                sums.resize(new_len, 0.0);
                has_val.resize(new_len, 0);
            }
            Self::AvgI64 { sums, counts } => {
                sums.resize(new_len, Wide128::ZERO);
                counts.resize(new_len, 0);
            }
            Self::AvgDecimal { sums, counts, .. } => {
                sums.resize(new_len, Wide192::ZERO);
                counts.resize(new_len, 0);
            }
            Self::AvgF64 { sums, counts } => {
                sums.resize(new_len, 0.0);
                counts.resize(new_len, 0);
            }
            Self::ExtremumI64 { vals, has_val, .. } => {
                vals.resize(new_len, 0);
                has_val.resize(new_len, 0);
            }
            Self::ExtremumU64 { vals, has_val, .. } => {
                vals.resize(new_len, 0);
                has_val.resize(new_len, 0);
            }
            Self::ExtremumDecimal { vals, has_val, .. } => {
                vals.resize(new_len, Wide128::ZERO);
                has_val.resize(new_len, 0);
            }
            Self::ExtremumF64 { vals, has_val, .. } => {
                vals.resize(new_len, 0.0);
                has_val.resize(new_len, 0);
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

    /// Emits a 1-row default aggregate result for an empty ungrouped query.
    pub fn emit_empty_global(spec: &PrimitiveAccSpec) -> Vector {
        match spec {
            PrimitiveAccSpec::CountStar | PrimitiveAccSpec::CountCol => {
                Vector::new_constant(ScalarValue::Int64(0), 1)
            }
            PrimitiveAccSpec::SumI64 { output_type }
            | PrimitiveAccSpec::MinI64 { output_type }
            | PrimitiveAccSpec::MaxI64 { output_type }
            | PrimitiveAccSpec::MinU64 { output_type }
            | PrimitiveAccSpec::MaxU64 { output_type }
            | PrimitiveAccSpec::MinF64 { output_type }
            | PrimitiveAccSpec::MaxF64 { output_type } => Vector::new_null(output_type.clone(), 1),
            PrimitiveAccSpec::SumU64 => Vector::new_null(DataType::UInt64, 1),
            PrimitiveAccSpec::SumDecimal { scale, .. } => {
                Vector::new_null(DataType::Decimal(38, *scale), 1)
            }
            PrimitiveAccSpec::SumF64
            | PrimitiveAccSpec::AvgI64
            | PrimitiveAccSpec::AvgDecimal { .. }
            | PrimitiveAccSpec::AvgF64 => Vector::new_null(DataType::Float64, 1),
            PrimitiveAccSpec::MinDecimal { precision, scale }
            | PrimitiveAccSpec::MaxDecimal { precision, scale } => {
                Vector::new_null(DataType::Decimal(*precision, *scale), 1)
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

    #[inline]
    pub fn resize_groups(&mut self, new_groups: usize) {
        if new_groups > self.num_groups {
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

/// Side-effect-free ungrouped global reduction of one 64-lane tile into `accs` group 0.
#[inline]
pub fn global_reduce(
    accs: &mut PrimitiveAccTable,
    arg_regs: &[Option<Reg>],
    regs: &TileRegisterFile,
    active_mask: u64,
    tile_len: usize,
) {
    if active_mask == 0 {
        return;
    }
    debug_assert!(accs.num_groups >= 1);
    let active_count = active_mask.count_ones() as u64;
    let dense_all = tile_len == TILE_LANES && active_mask == u64::MAX;

    for (col, arg) in accs.cols.iter_mut().zip(arg_regs.iter()) {
        match col {
            PrimitiveAccCol::Count { counts, star: true } => {
                counts[0] += active_count;
            }
            PrimitiveAccCol::Count {
                counts,
                star: false,
            } => {
                let r = arg.expect("COUNT(expr) requires argument register").0 as usize;
                let vmask = regs.valid[r] & active_mask;
                counts[0] += vmask.count_ones() as u64;
            }
            PrimitiveAccCol::SumI64 { sums, has_val, .. } => {
                let r = arg.expect("SUM requires arg").0 as usize;
                let vmask = regs.valid[r] & active_mask;
                if vmask == 0 {
                    continue;
                }
                let src = &regs.lo[r];
                let mut s0 = 0i128;
                let mut s1 = 0i128;
                let mut s2 = 0i128;
                let mut s3 = 0i128;
                if dense_all && vmask == u64::MAX {
                    for chunk in src.as_chunks::<4>().0 {
                        s0 = s0.wrapping_add(i128::from(chunk[0] as i64));
                        s1 = s1.wrapping_add(i128::from(chunk[1] as i64));
                        s2 = s2.wrapping_add(i128::from(chunk[2] as i64));
                        s3 = s3.wrapping_add(i128::from(chunk[3] as i64));
                    }
                } else {
                    let mut m = vmask;
                    while m != 0 {
                        let lane = m.trailing_zeros() as usize;
                        s0 = s0.wrapping_add(i128::from(src[lane] as i64));
                        m &= m - 1;
                    }
                }
                let total = s0.wrapping_add(s1).wrapping_add(s2).wrapping_add(s3);
                sums[0] = sums[0].wrapping_add(Wide128::from_i128(total));
                has_val[0] = 1;
            }
            PrimitiveAccCol::SumU64 { sums, has_val } => {
                let r = arg.expect("SUM requires arg").0 as usize;
                let vmask = regs.valid[r] & active_mask;
                if vmask == 0 {
                    continue;
                }
                let src = &regs.lo[r];
                let mut total = 0i128;
                if dense_all && vmask == u64::MAX {
                    for &v in src {
                        total = total.wrapping_add(i128::from(v));
                    }
                } else {
                    let mut m = vmask;
                    while m != 0 {
                        let lane = m.trailing_zeros() as usize;
                        total = total.wrapping_add(i128::from(src[lane]));
                        m &= m - 1;
                    }
                }
                sums[0] = sums[0].wrapping_add(Wide128::from_i128(total));
                has_val[0] = 1;
            }
            PrimitiveAccCol::SumDecimal { sums, has_val, .. } => {
                let r = arg.expect("SUM(DECIMAL) requires arg").0 as usize;
                let vmask = regs.valid[r] & active_mask;
                if vmask == 0 {
                    continue;
                }
                let lo = &regs.lo[r];
                let hi = &regs.hi[r];
                let mut acc = sums[0];
                if dense_all && vmask == u64::MAX {
                    let mut narrow_check = 0i64;
                    let mut mag_or = 0u64;
                    for i in 0..TILE_LANES {
                        narrow_check |= hi[i] ^ ((lo[i] as i64) >> 63);
                        mag_or |= (lo[i] as i64).unsigned_abs();
                    }
                    if narrow_check == 0 && mag_or < (1u64 << 55) {
                        let (mut s0, mut s1, mut s2, mut s3) = (0i64, 0i64, 0i64, 0i64);
                        for chunk in lo.as_chunks::<4>().0 {
                            s0 += chunk[0] as i64;
                            s1 += chunk[1] as i64;
                            s2 += chunk[2] as i64;
                            s3 += chunk[3] as i64;
                        }
                        acc.add_i64(s0 + s1 + s2 + s3);
                    } else {
                        for i in 0..TILE_LANES {
                            acc.add_wide128(Wide128 {
                                lo: lo[i],
                                hi: hi[i],
                            });
                        }
                    }
                } else {
                    let mut m = vmask;
                    while m != 0 {
                        let lane = m.trailing_zeros() as usize;
                        acc.add_wide128(Wide128 {
                            lo: lo[lane],
                            hi: hi[lane],
                        });
                        m &= m - 1;
                    }
                }
                sums[0] = acc;
                has_val[0] = 1;
            }
            PrimitiveAccCol::SumF64 { sums, has_val } => {
                let r = arg.expect("SUM(F64) requires arg").0 as usize;
                let vmask = regs.valid[r] & active_mask;
                if vmask == 0 {
                    continue;
                }
                let src = &regs.lo[r];
                let mut s = sums[0];
                if dense_all && vmask == u64::MAX {
                    for &bits in src {
                        s += f64::from_bits(bits);
                    }
                } else {
                    let mut m = vmask;
                    while m != 0 {
                        let lane = m.trailing_zeros() as usize;
                        s += f64::from_bits(src[lane]);
                        m &= m - 1;
                    }
                }
                sums[0] = s;
                has_val[0] = 1;
            }
            PrimitiveAccCol::AvgI64 { sums, counts } => {
                let r = arg.expect("AVG requires arg").0 as usize;
                let vmask = regs.valid[r] & active_mask;
                if vmask == 0 {
                    continue;
                }
                let src = &regs.lo[r];
                let mut total = 0i128;
                if dense_all && vmask == u64::MAX {
                    for &v in src {
                        total = total.wrapping_add(i128::from(v as i64));
                    }
                    counts[0] += TILE_LANES as u64;
                } else {
                    let mut m = vmask;
                    while m != 0 {
                        let lane = m.trailing_zeros() as usize;
                        total = total.wrapping_add(i128::from(src[lane] as i64));
                        m &= m - 1;
                    }
                    counts[0] += vmask.count_ones() as u64;
                }
                sums[0] = sums[0].wrapping_add(Wide128::from_i128(total));
            }
            PrimitiveAccCol::AvgDecimal { sums, counts, .. } => {
                let r = arg.expect("AVG(DECIMAL) requires arg").0 as usize;
                let vmask = regs.valid[r] & active_mask;
                if vmask == 0 {
                    continue;
                }
                let lo = &regs.lo[r];
                let hi = &regs.hi[r];
                let mut acc = sums[0];
                if dense_all && vmask == u64::MAX {
                    for i in 0..TILE_LANES {
                        acc.add_wide128(Wide128 {
                            lo: lo[i],
                            hi: hi[i],
                        });
                    }
                    counts[0] += TILE_LANES as u64;
                } else {
                    let mut m = vmask;
                    while m != 0 {
                        let lane = m.trailing_zeros() as usize;
                        acc.add_wide128(Wide128 {
                            lo: lo[lane],
                            hi: hi[lane],
                        });
                        m &= m - 1;
                    }
                    counts[0] += vmask.count_ones() as u64;
                }
                sums[0] = acc;
            }
            PrimitiveAccCol::AvgF64 { sums, counts } => {
                let r = arg.expect("AVG(F64) requires arg").0 as usize;
                let vmask = regs.valid[r] & active_mask;
                if vmask == 0 {
                    continue;
                }
                let src = &regs.lo[r];
                let mut s = sums[0];
                let mut m = vmask;
                while m != 0 {
                    let lane = m.trailing_zeros() as usize;
                    s += f64::from_bits(src[lane]);
                    m &= m - 1;
                }
                sums[0] = s;
                counts[0] += vmask.count_ones() as u64;
            }
            PrimitiveAccCol::ExtremumI64 {
                vals,
                has_val,
                is_min,
                ..
            } => {
                let r = arg.expect("MIN/MAX requires arg").0 as usize;
                let vmask = regs.valid[r] & active_mask;
                if vmask == 0 {
                    continue;
                }
                let src = &regs.lo[r];
                let mut m = vmask;
                let mut cur = vals[0];
                let mut has = has_val[0] != 0;
                while m != 0 {
                    let lane = m.trailing_zeros() as usize;
                    let v = src[lane] as i64;
                    if !has || if *is_min { v < cur } else { v > cur } {
                        cur = v;
                        has = true;
                    }
                    m &= m - 1;
                }
                vals[0] = cur;
                has_val[0] = u8::from(has);
            }
            PrimitiveAccCol::ExtremumU64 {
                vals,
                has_val,
                is_min,
                ..
            } => {
                let r = arg.expect("MIN/MAX requires arg").0 as usize;
                let vmask = regs.valid[r] & active_mask;
                if vmask == 0 {
                    continue;
                }
                let src = &regs.lo[r];
                let mut m = vmask;
                let mut cur = vals[0];
                let mut has = has_val[0] != 0;
                while m != 0 {
                    let lane = m.trailing_zeros() as usize;
                    let v = src[lane];
                    if !has || if *is_min { v < cur } else { v > cur } {
                        cur = v;
                        has = true;
                    }
                    m &= m - 1;
                }
                vals[0] = cur;
                has_val[0] = u8::from(has);
            }
            PrimitiveAccCol::ExtremumDecimal {
                vals,
                has_val,
                is_min,
                ..
            } => {
                let r = arg.expect("MIN/MAX(DECIMAL) requires arg").0 as usize;
                let vmask = regs.valid[r] & active_mask;
                if vmask == 0 {
                    continue;
                }
                let lo = &regs.lo[r];
                let hi = &regs.hi[r];
                let mut m = vmask;
                let mut cur = vals[0];
                let mut has = has_val[0] != 0;
                while m != 0 {
                    let lane = m.trailing_zeros() as usize;
                    let v = Wide128 {
                        lo: lo[lane],
                        hi: hi[lane],
                    };
                    let better = if *is_min {
                        v.cmp_signed(cur).is_lt()
                    } else {
                        v.cmp_signed(cur).is_gt()
                    };
                    if !has || better {
                        cur = v;
                        has = true;
                    }
                    m &= m - 1;
                }
                vals[0] = cur;
                has_val[0] = u8::from(has);
            }
            PrimitiveAccCol::ExtremumF64 {
                vals,
                has_val,
                is_min,
                ..
            } => {
                let r = arg.expect("MIN/MAX(F64) requires arg").0 as usize;
                let vmask = regs.valid[r] & active_mask;
                if vmask == 0 {
                    continue;
                }
                let src = &regs.lo[r];
                let mut m = vmask;
                let mut cur = vals[0];
                let mut has = has_val[0] != 0;
                while m != 0 {
                    let lane = m.trailing_zeros() as usize;
                    let v = f64::from_bits(src[lane]);
                    let better = if *is_min {
                        sql_cmp_f64(v, cur).is_lt()
                    } else {
                        sql_cmp_f64(v, cur).is_gt()
                    };
                    if !has || better {
                        cur = v;
                        has = true;
                    }
                    m &= m - 1;
                }
                vals[0] = cur;
                has_val[0] = u8::from(has);
            }
        }
    }
}

/// Side-effect-free grouped scatter reduction over `lanes[..count]` with matching
/// `gids[..count]` directly from a 64-lane [`TileRegisterFile`].
///
/// Uses 4-lane privatized small-group buffers when `accs.num_groups <= 16` (e.g. TPC-H Q01)
/// to avoid store-to-load forwarding stalls on repeated group IDs.
#[inline]
pub fn scatter_agg(
    accs: &mut PrimitiveAccTable,
    arg_regs: &[Option<Reg>],
    regs: &TileRegisterFile,
    lanes: &[u8],
    gids: &[u32],
) {
    let count = lanes.len();
    debug_assert_eq!(count, gids.len());
    if count == 0 {
        return;
    }
    let small_groups = accs.num_groups <= SMALL_GROUP_LIMIT;
    let lanes_mask = if count == TILE_LANES {
        u64::MAX
    } else {
        let mut m = 0u64;
        for &lane in lanes {
            m |= 1u64 << lane;
        }
        m
    };

    for (col, arg) in accs.cols.iter_mut().zip(arg_regs.iter()) {
        match col {
            PrimitiveAccCol::Count { counts, star: true } => {
                if small_groups {
                    const P_LANES: usize = 4;
                    let mut local = [0u64; SMALL_GROUP_LIMIT * P_LANES];
                    for (pos, &g) in gids.iter().enumerate() {
                        local[g as usize * P_LANES + (pos & 3)] += 1;
                    }
                    for (gi, cnt) in counts.iter_mut().enumerate() {
                        let base = gi * P_LANES;
                        *cnt += local[base] + local[base + 1] + local[base + 2] + local[base + 3];
                    }
                } else {
                    for &g in gids {
                        counts[g as usize] += 1;
                    }
                }
            }
            PrimitiveAccCol::Count {
                counts,
                star: false,
            } => {
                let r = arg.expect("COUNT(expr) requires arg").0 as usize;
                let vmask = regs.valid[r];
                for (&lane, &g) in lanes.iter().zip(gids) {
                    counts[g as usize] += (vmask >> lane) & 1;
                }
            }
            PrimitiveAccCol::SumI64 { sums, has_val, .. } => {
                let r = arg.expect("SUM requires arg").0 as usize;
                let vmask = regs.valid[r];
                let src = &regs.lo[r];
                if (vmask & lanes_mask) == lanes_mask {
                    for (&lane, &g) in lanes.iter().zip(gids) {
                        let gi = g as usize;
                        sums[gi] =
                            sums[gi].wrapping_add(Wide128::from_i64(src[lane as usize] as i64));
                        has_val[gi] = 1;
                    }
                } else {
                    for (&lane, &g) in lanes.iter().zip(gids) {
                        if ((vmask >> lane) & 1) != 0 {
                            let gi = g as usize;
                            sums[gi] =
                                sums[gi].wrapping_add(Wide128::from_i64(src[lane as usize] as i64));
                            has_val[gi] = 1;
                        }
                    }
                }
            }
            PrimitiveAccCol::SumU64 { sums, has_val } => {
                let r = arg.expect("SUM requires arg").0 as usize;
                let vmask = regs.valid[r];
                let src = &regs.lo[r];
                for (&lane, &g) in lanes.iter().zip(gids) {
                    if ((vmask >> lane) & 1) != 0 {
                        let gi = g as usize;
                        sums[gi] = sums[gi].wrapping_add(Wide128::from_u64(src[lane as usize]));
                        has_val[gi] = 1;
                    }
                }
            }
            PrimitiveAccCol::SumDecimal { sums, has_val, .. } => {
                let r = arg.expect("SUM(DECIMAL) requires arg").0 as usize;
                let vmask = regs.valid[r];
                let lo = &regs.lo[r];
                let hi = &regs.hi[r];
                if small_groups && (vmask & lanes_mask) == lanes_mask {
                    // Check if all active lanes fit in signed 55-bit magnitudes so 4-lane
                    // privatized i64 accumulation cannot overflow inside a
                    // single 64-lane tile.
                    let mut narrow_check = 0i64;
                    let mut mag_or = 0u64;
                    if count == TILE_LANES {
                        for i in 0..TILE_LANES {
                            narrow_check |= hi[i] ^ ((lo[i] as i64) >> 63);
                            mag_or |= (lo[i] as i64).unsigned_abs();
                        }
                    } else {
                        for &lane in lanes {
                            let l = lane as usize;
                            narrow_check |= hi[l] ^ ((lo[l] as i64) >> 63);
                            mag_or |= (lo[l] as i64).unsigned_abs();
                        }
                    }
                    if narrow_check == 0 && mag_or < (1u64 << 55) {
                        const P_LANES: usize = 4;
                        let mut local = [0i64; SMALL_GROUP_LIMIT * P_LANES];
                        let mut seen = [0u8; SMALL_GROUP_LIMIT];
                        if count == TILE_LANES {
                            for (pos, &g) in gids.iter().enumerate() {
                                let gi = g as usize;
                                local[gi * P_LANES + (pos & 3)] += lo[pos] as i64;
                                seen[gi] = 1;
                            }
                        } else {
                            for (pos, (&lane, &g)) in lanes.iter().zip(gids).enumerate() {
                                let gi = g as usize;
                                local[gi * P_LANES + (pos & 3)] += lo[lane as usize] as i64;
                                seen[gi] = 1;
                            }
                        }
                        for gi in 0..sums.len() {
                            if seen[gi] != 0 {
                                let base = gi * P_LANES;
                                let tile_sum = local[base]
                                    + local[base + 1]
                                    + local[base + 2]
                                    + local[base + 3];
                                sums[gi].add_i64(tile_sum);
                                has_val[gi] = 1;
                            }
                        }
                    } else {
                        let mut local = [Wide192::ZERO; SMALL_GROUP_LIMIT];
                        let mut seen = [0u8; SMALL_GROUP_LIMIT];
                        for (&lane, &g) in lanes.iter().zip(gids) {
                            let gi = g as usize;
                            let l = lane as usize;
                            local[gi].add_wide128(Wide128 {
                                lo: lo[l],
                                hi: hi[l],
                            });
                            seen[gi] = 1;
                        }
                        for gi in 0..sums.len() {
                            if seen[gi] != 0 {
                                sums[gi].merge(local[gi]);
                                has_val[gi] = 1;
                            }
                        }
                    }
                } else {
                    for (&lane, &g) in lanes.iter().zip(gids) {
                        if ((vmask >> lane) & 1) != 0 {
                            let gi = g as usize;
                            let l = lane as usize;
                            sums[gi].add_wide128(Wide128 {
                                lo: lo[l],
                                hi: hi[l],
                            });
                            has_val[gi] = 1;
                        }
                    }
                }
            }
            PrimitiveAccCol::SumF64 { sums, has_val } => {
                let r = arg.expect("SUM(F64) requires arg").0 as usize;
                let vmask = regs.valid[r];
                let src = &regs.lo[r];
                for (&lane, &g) in lanes.iter().zip(gids) {
                    if ((vmask >> lane) & 1) != 0 {
                        let gi = g as usize;
                        sums[gi] += f64::from_bits(src[lane as usize]);
                        has_val[gi] = 1;
                    }
                }
            }
            PrimitiveAccCol::AvgI64 { sums, counts } => {
                let r = arg.expect("AVG requires arg").0 as usize;
                let vmask = regs.valid[r];
                let src = &regs.lo[r];
                for (&lane, &g) in lanes.iter().zip(gids) {
                    if ((vmask >> lane) & 1) != 0 {
                        let gi = g as usize;
                        sums[gi] =
                            sums[gi].wrapping_add(Wide128::from_i64(src[lane as usize] as i64));
                        counts[gi] += 1;
                    }
                }
            }
            PrimitiveAccCol::AvgDecimal { sums, counts, .. } => {
                let r = arg.expect("AVG(DECIMAL) requires arg").0 as usize;
                let vmask = regs.valid[r];
                let lo = &regs.lo[r];
                let hi = &regs.hi[r];
                if small_groups && (vmask & lanes_mask) == lanes_mask {
                    let mut narrow_check = 0i64;
                    let mut mag_or = 0u64;
                    if count == TILE_LANES {
                        for i in 0..TILE_LANES {
                            narrow_check |= hi[i] ^ ((lo[i] as i64) >> 63);
                            mag_or |= (lo[i] as i64).unsigned_abs();
                        }
                    } else {
                        for &lane in lanes {
                            let l = lane as usize;
                            narrow_check |= hi[l] ^ ((lo[l] as i64) >> 63);
                            mag_or |= (lo[l] as i64).unsigned_abs();
                        }
                    }
                    if narrow_check == 0 && mag_or < (1u64 << 55) {
                        const P_LANES: usize = 4;
                        let mut local = [0i64; SMALL_GROUP_LIMIT * P_LANES];
                        let mut cnt = [0u64; SMALL_GROUP_LIMIT];
                        if count == TILE_LANES {
                            for (pos, &g) in gids.iter().enumerate() {
                                let gi = g as usize;
                                local[gi * P_LANES + (pos & 3)] += lo[pos] as i64;
                                cnt[gi] += 1;
                            }
                        } else {
                            for (pos, (&lane, &g)) in lanes.iter().zip(gids).enumerate() {
                                let gi = g as usize;
                                local[gi * P_LANES + (pos & 3)] += lo[lane as usize] as i64;
                                cnt[gi] += 1;
                            }
                        }
                        for gi in 0..sums.len() {
                            if cnt[gi] != 0 {
                                let base = gi * P_LANES;
                                let tile_sum = local[base]
                                    + local[base + 1]
                                    + local[base + 2]
                                    + local[base + 3];
                                sums[gi].add_i64(tile_sum);
                                counts[gi] += cnt[gi];
                            }
                        }
                    } else {
                        let mut local = [Wide192::ZERO; SMALL_GROUP_LIMIT];
                        let mut cnt = [0u64; SMALL_GROUP_LIMIT];
                        for (&lane, &g) in lanes.iter().zip(gids) {
                            let gi = g as usize;
                            let l = lane as usize;
                            local[gi].add_wide128(Wide128 {
                                lo: lo[l],
                                hi: hi[l],
                            });
                            cnt[gi] += 1;
                        }
                        for gi in 0..sums.len() {
                            if cnt[gi] != 0 {
                                sums[gi].merge(local[gi]);
                                counts[gi] += cnt[gi];
                            }
                        }
                    }
                } else {
                    for (&lane, &g) in lanes.iter().zip(gids) {
                        if ((vmask >> lane) & 1) != 0 {
                            let gi = g as usize;
                            let l = lane as usize;
                            sums[gi].add_wide128(Wide128 {
                                lo: lo[l],
                                hi: hi[l],
                            });
                            counts[gi] += 1;
                        }
                    }
                }
            }
            PrimitiveAccCol::AvgF64 { sums, counts } => {
                let r = arg.expect("AVG(F64) requires arg").0 as usize;
                let vmask = regs.valid[r];
                let src = &regs.lo[r];
                for (&lane, &g) in lanes.iter().zip(gids) {
                    if ((vmask >> lane) & 1) != 0 {
                        let gi = g as usize;
                        sums[gi] += f64::from_bits(src[lane as usize]);
                        counts[gi] += 1;
                    }
                }
            }
            PrimitiveAccCol::ExtremumI64 {
                vals,
                has_val,
                is_min,
                ..
            } => {
                let r = arg.expect("MIN/MAX requires arg").0 as usize;
                let vmask = regs.valid[r];
                let src = &regs.lo[r];
                for (&lane, &g) in lanes.iter().zip(gids) {
                    if ((vmask >> lane) & 1) != 0 {
                        let gi = g as usize;
                        let v = src[lane as usize] as i64;
                        if has_val[gi] == 0 || if *is_min { v < vals[gi] } else { v > vals[gi] } {
                            vals[gi] = v;
                            has_val[gi] = 1;
                        }
                    }
                }
            }
            PrimitiveAccCol::ExtremumU64 {
                vals,
                has_val,
                is_min,
                ..
            } => {
                let r = arg.expect("MIN/MAX requires arg").0 as usize;
                let vmask = regs.valid[r];
                let src = &regs.lo[r];
                for (&lane, &g) in lanes.iter().zip(gids) {
                    if ((vmask >> lane) & 1) != 0 {
                        let gi = g as usize;
                        let v = src[lane as usize];
                        if has_val[gi] == 0 || if *is_min { v < vals[gi] } else { v > vals[gi] } {
                            vals[gi] = v;
                            has_val[gi] = 1;
                        }
                    }
                }
            }
            PrimitiveAccCol::ExtremumDecimal {
                vals,
                has_val,
                is_min,
                ..
            } => {
                let r = arg.expect("MIN/MAX(DECIMAL) requires arg").0 as usize;
                let vmask = regs.valid[r];
                let lo = &regs.lo[r];
                let hi = &regs.hi[r];
                for (&lane, &g) in lanes.iter().zip(gids) {
                    if ((vmask >> lane) & 1) != 0 {
                        let gi = g as usize;
                        let l = lane as usize;
                        let v = Wide128 {
                            lo: lo[l],
                            hi: hi[l],
                        };
                        let better = if *is_min {
                            v.cmp_signed(vals[gi]).is_lt()
                        } else {
                            v.cmp_signed(vals[gi]).is_gt()
                        };
                        if has_val[gi] == 0 || better {
                            vals[gi] = v;
                            has_val[gi] = 1;
                        }
                    }
                }
            }
            PrimitiveAccCol::ExtremumF64 {
                vals,
                has_val,
                is_min,
                ..
            } => {
                let r = arg.expect("MIN/MAX(F64) requires arg").0 as usize;
                let vmask = regs.valid[r];
                let src = &regs.lo[r];
                for (&lane, &g) in lanes.iter().zip(gids) {
                    if ((vmask >> lane) & 1) != 0 {
                        let gi = g as usize;
                        let v = f64::from_bits(src[lane as usize]);
                        let better = if *is_min {
                            sql_cmp_f64(v, vals[gi]).is_lt()
                        } else {
                            sql_cmp_f64(v, vals[gi]).is_gt()
                        };
                        if has_val[gi] == 0 || better {
                            vals[gi] = v;
                            has_val[gi] = 1;
                        }
                    }
                }
            }
        }
    }
}

/// Output of [`segmented_reduce_64`] over one contiguous-key run segment.
#[derive(Clone, Copy, Debug, Default)]
pub struct SegmentedRun64 {
    pub key: u64,
    pub hash: u64,
    pub start: u8,
    pub end: u8,
    pub is_null: bool,
}

/// Side-effect-free segmented run detector for contiguous equal 64-bit keys within a
/// 64-lane tile (such as TPC-H Q18 `lineitem` clustered by `l_orderkey`).
///
/// Writes collapsed runs into pre-allocated `out_runs` and returns the number of runs.
#[inline]
pub fn segmented_reduce_64(
    keys: &[u64],
    hashes: &[u64],
    lanes: &[u8],
    key_valid_mask: Option<u64>,
    out_runs: &mut [SegmentedRun64; TILE_LANES],
) -> usize {
    let n = lanes.len();
    if n == 0 {
        return 0;
    }
    let is_null_lane =
        |lane: u8| -> bool { key_valid_mask.is_some_and(|vm| ((vm >> lane) & 1) == 0) };
    let mut num_runs = 0usize;
    let first_lane = lanes[0];
    let mut cur_null = is_null_lane(first_lane);
    let mut cur_key = keys[first_lane as usize];
    let mut cur_hash = hashes[first_lane as usize];
    let mut run_start = 0u8;

    for (pos, &lane) in lanes.iter().enumerate().take(n).skip(1) {
        let null = is_null_lane(lane);
        let k = keys[lane as usize];
        if null != cur_null || (!cur_null && k != cur_key) {
            out_runs[num_runs] = SegmentedRun64 {
                key: cur_key,
                hash: cur_hash,
                start: run_start,
                end: pos as u8,
                is_null: cur_null,
            };
            num_runs += 1;
            cur_null = null;
            cur_key = k;
            cur_hash = hashes[lane as usize];
            run_start = pos as u8;
        }
    }
    out_runs[num_runs] = SegmentedRun64 {
        key: cur_key,
        hash: cur_hash,
        start: run_start,
        end: n as u8,
        is_null: cur_null,
    };
    num_runs + 1
}

/// Applies pre-folded contiguous runs from [`segmented_reduce_64`] directly into `accs`
/// using one `group_id` per run (collapsing repeated hash probes and scatter updates).
#[inline]
pub fn scatter_segmented_runs(
    accs: &mut PrimitiveAccTable,
    arg_regs: &[Option<Reg>],
    regs: &TileRegisterFile,
    lanes: &[u8],
    runs: &[SegmentedRun64],
    run_gids: &[u32],
) {
    debug_assert_eq!(runs.len(), run_gids.len());
    for (col, arg) in accs.cols.iter_mut().zip(arg_regs.iter()) {
        match col {
            PrimitiveAccCol::Count { counts, star: true } => {
                for (run, &g) in runs.iter().zip(run_gids) {
                    counts[g as usize] += u64::from(run.end - run.start);
                }
            }
            PrimitiveAccCol::Count {
                counts,
                star: false,
            } => {
                let r = arg.expect("COUNT(expr) requires arg").0 as usize;
                let vmask = regs.valid[r];
                for (run, &g) in runs.iter().zip(run_gids) {
                    let mut c = 0u64;
                    for &lane in &lanes[run.start as usize..run.end as usize] {
                        c += (vmask >> lane) & 1;
                    }
                    counts[g as usize] += c;
                }
            }
            PrimitiveAccCol::SumI64 { sums, has_val, .. } => {
                let r = arg.expect("SUM requires arg").0 as usize;
                let vmask = regs.valid[r];
                let src = &regs.lo[r];
                for (run, &g) in runs.iter().zip(run_gids) {
                    let mut local = 0i128;
                    let mut any = false;
                    for &lane in &lanes[run.start as usize..run.end as usize] {
                        if ((vmask >> lane) & 1) != 0 {
                            local = local.wrapping_add(i128::from(src[lane as usize] as i64));
                            any = true;
                        }
                    }
                    if any {
                        let gi = g as usize;
                        sums[gi] = sums[gi].wrapping_add(Wide128::from_i128(local));
                        has_val[gi] = 1;
                    }
                }
            }
            PrimitiveAccCol::SumU64 { sums, has_val } => {
                let r = arg.expect("SUM requires arg").0 as usize;
                let vmask = regs.valid[r];
                let src = &regs.lo[r];
                for (run, &g) in runs.iter().zip(run_gids) {
                    let mut local = 0i128;
                    let mut any = false;
                    for &lane in &lanes[run.start as usize..run.end as usize] {
                        if ((vmask >> lane) & 1) != 0 {
                            local = local.wrapping_add(i128::from(src[lane as usize]));
                            any = true;
                        }
                    }
                    if any {
                        let gi = g as usize;
                        sums[gi] = sums[gi].wrapping_add(Wide128::from_i128(local));
                        has_val[gi] = 1;
                    }
                }
            }
            PrimitiveAccCol::SumDecimal { sums, has_val, .. } => {
                let r = arg.expect("SUM(DECIMAL) requires arg").0 as usize;
                let vmask = regs.valid[r];
                let lo = &regs.lo[r];
                let hi = &regs.hi[r];
                for (run, &g) in runs.iter().zip(run_gids) {
                    let mut local = Wide192::ZERO;
                    let mut any = false;
                    for &lane in &lanes[run.start as usize..run.end as usize] {
                        if ((vmask >> lane) & 1) != 0 {
                            let l = lane as usize;
                            local.add_wide128(Wide128 {
                                lo: lo[l],
                                hi: hi[l],
                            });
                            any = true;
                        }
                    }
                    if any {
                        let gi = g as usize;
                        sums[gi].merge(local);
                        has_val[gi] = 1;
                    }
                }
            }
            PrimitiveAccCol::ExtremumI64 {
                vals,
                has_val,
                is_min,
                ..
            } => {
                let r = arg.expect("MIN/MAX requires arg").0 as usize;
                let vmask = regs.valid[r];
                let src = &regs.lo[r];
                for (run, &g) in runs.iter().zip(run_gids) {
                    let gi = g as usize;
                    let mut cur = vals[gi];
                    let mut has = has_val[gi] != 0;
                    for &lane in &lanes[run.start as usize..run.end as usize] {
                        if ((vmask >> lane) & 1) != 0 {
                            let v = src[lane as usize] as i64;
                            if !has || if *is_min { v < cur } else { v > cur } {
                                cur = v;
                                has = true;
                            }
                        }
                    }
                    vals[gi] = cur;
                    has_val[gi] = u8::from(has);
                }
            }
            PrimitiveAccCol::ExtremumU64 {
                vals,
                has_val,
                is_min,
                ..
            } => {
                let r = arg.expect("MIN/MAX requires arg").0 as usize;
                let vmask = regs.valid[r];
                let src = &regs.lo[r];
                for (run, &g) in runs.iter().zip(run_gids) {
                    let gi = g as usize;
                    let mut cur = vals[gi];
                    let mut has = has_val[gi] != 0;
                    for &lane in &lanes[run.start as usize..run.end as usize] {
                        if ((vmask >> lane) & 1) != 0 {
                            let v = src[lane as usize];
                            if !has || if *is_min { v < cur } else { v > cur } {
                                cur = v;
                                has = true;
                            }
                        }
                    }
                    vals[gi] = cur;
                    has_val[gi] = u8::from(has);
                }
            }
            PrimitiveAccCol::ExtremumDecimal {
                vals,
                has_val,
                is_min,
                ..
            } => {
                let r = arg.expect("MIN/MAX(DECIMAL) requires arg").0 as usize;
                let vmask = regs.valid[r];
                let lo = &regs.lo[r];
                let hi = &regs.hi[r];
                for (run, &g) in runs.iter().zip(run_gids) {
                    let gi = g as usize;
                    let mut cur = vals[gi];
                    let mut has = has_val[gi] != 0;
                    for &lane in &lanes[run.start as usize..run.end as usize] {
                        if ((vmask >> lane) & 1) != 0 {
                            let l = lane as usize;
                            let v = Wide128 {
                                lo: lo[l],
                                hi: hi[l],
                            };
                            let better = if *is_min {
                                v.cmp_signed(cur).is_lt()
                            } else {
                                v.cmp_signed(cur).is_gt()
                            };
                            if !has || better {
                                cur = v;
                                has = true;
                            }
                        }
                    }
                    vals[gi] = cur;
                    has_val[gi] = u8::from(has);
                }
            }
            _ => unreachable!(
                "scatter_segmented_runs only called when all specs support segmented reduce"
            ),
        }
    }
}

/// Result of one single-pass [`eval_fused_filter_project_hash`] invocation.
#[derive(Clone, Copy, Debug)]
pub struct FusedBatchSummary {
    pub surviving_rows: usize,
    pub error_kind: KernelErrorKind,
}

/// Single-pass fused `Filter -> Project -> KeyPack -> Hash` primitive writing surviving
/// compacted row indices, packed keys (`u64`), and hashes into caller-owned pre-allocated
/// buffers (zero intermediate `Vector` materialization).
///
/// # Safety
/// All `ColumnSpan` pointers in `cols` must remain valid for `num_rows` (or `sel`).
#[expect(
    clippy::too_many_arguments,
    reason = "Single-pass fused filter/project/hash primitive takes pre-allocated output and error slices directly"
)]
pub unsafe fn eval_fused_filter_project_hash(
    program: &LaneProgram,
    cols: &[ColumnSpan],
    sel: Option<&[u32]>,
    num_rows: usize,
    key_reg: Option<Reg>,
    hash_reg: Option<Reg>,
    regs: &mut TileRegisterFile,
    out_indices: &mut [u32],
    out_keys: &mut [u64],
    out_hashes: &mut [u64],
    err_bits: &mut [u64],
) -> FusedBatchSummary {
    regs.ensure_regs(program.num_regs());
    let total = sel.map_or(num_rows, |s| s.len());
    let mut out_pos = 0usize;
    let mut first_err = KernelErrorKind::None;
    let mut base = 0usize;
    let mut word_idx = 0usize;
    let mut empty_outs: [crate::primitives::span::MutColumnSpan; 0] = [];

    while base < total {
        let tile_len = (total - base).min(TILE_LANES);
        // SAFETY: Caller guarantees `cols` covers `base..base+tile_len`.
        let outcome =
            unsafe { eval_tile(program, cols, &mut empty_outs, sel, base, tile_len, regs) };
        if outcome.error_mask != 0 {
            if word_idx < err_bits.len() {
                err_bits[word_idx] |= outcome.error_mask;
            }
            if first_err == KernelErrorKind::None {
                first_err = outcome.error_kind;
            }
            return FusedBatchSummary {
                surviving_rows: out_pos,
                error_kind: first_err,
            };
        }
        let active = outcome.active_mask;
        if active != 0 {
            let written = if let Some(indices) = sel {
                let mut m = active;
                let mut k = 0usize;
                while m != 0 {
                    let lane = m.trailing_zeros() as usize;
                    out_indices[out_pos + k] = indices[base + lane];
                    if let Some(kr) = key_reg {
                        out_keys[out_pos + k] = regs.lo[kr.0 as usize][lane];
                    }
                    if let Some(hr) = hash_reg {
                        out_hashes[out_pos + k] = regs.lo[hr.0 as usize][lane];
                    }
                    k += 1;
                    m &= m - 1;
                }
                k
            } else {
                let written =
                    compact_tile_mask(active, base as u32, tile_len, out_indices, out_pos);
                if let Some(kr) = key_reg {
                    let ksrc = &regs.lo[kr.0 as usize];
                    if active == u64::MAX && tile_len == TILE_LANES {
                        out_keys[out_pos..out_pos + TILE_LANES].copy_from_slice(ksrc);
                    } else {
                        let mut m = active;
                        let mut k = 0usize;
                        while m != 0 {
                            let lane = m.trailing_zeros() as usize;
                            out_keys[out_pos + k] = ksrc[lane];
                            k += 1;
                            m &= m - 1;
                        }
                    }
                }
                if let Some(hr) = hash_reg {
                    let hsrc = &regs.lo[hr.0 as usize];
                    if active == u64::MAX && tile_len == TILE_LANES {
                        out_hashes[out_pos..out_pos + TILE_LANES].copy_from_slice(hsrc);
                    } else {
                        let mut m = active;
                        let mut k = 0usize;
                        while m != 0 {
                            let lane = m.trailing_zeros() as usize;
                            out_hashes[out_pos + k] = hsrc[lane];
                            k += 1;
                            m &= m - 1;
                        }
                    }
                }
                written
            };
            out_pos += written;
        }
        base += tile_len;
        word_idx += 1;
    }

    FusedBatchSummary {
        surviving_rows: out_pos,
        error_kind: first_err,
    }
}

/// Fused single-pass grouped ingestion over one 64-lane tile for `OpenAddrTable64`,
/// supporting both segmented-run collapse (for clustered keys like TPC-H Q18) and
/// direct scatter accumulation (for small/scattered keys like TPC-H Q01).
///
/// Calls `ensure_grow` before growing `table` and `accs`, returning `Err(e)` if memory
/// admission denies growth (so the host driver can spill or fall back cleanly).
#[expect(
    clippy::too_many_arguments,
    reason = "Grouped 64-bit tile ingestion primitive passes table, accumulators, tile registers, and growth callback directly"
)]
#[inline]
pub fn ingest_tile_grouped_64<E>(
    table: &mut OpenAddrTable64,
    accs: &mut PrimitiveAccTable,
    arg_regs: &[Option<Reg>],
    regs: &TileRegisterFile,
    key_reg: Reg,
    hash_reg: Reg,
    active_mask: u64,
    tile_len: usize,
    nullable_direct_key: bool,
    allow_segmented: bool,
    mut ensure_grow: impl FnMut(&OpenAddrTable64, &PrimitiveAccTable) -> Result<(), E>,
) -> Result<(), E> {
    if active_mask == 0 {
        return Ok(());
    }
    let kr = key_reg.0 as usize;
    let hr = hash_reg.0 as usize;
    let key_valid = nullable_direct_key.then_some(regs.valid[kr]);

    let mut lanes = [0u8; TILE_LANES];
    let mut n = 0usize;
    if active_mask == u64::MAX && tile_len == TILE_LANES {
        for (i, slot) in lanes.iter_mut().enumerate() {
            *slot = i as u8;
        }
        n = TILE_LANES;
    } else {
        let mut m = active_mask;
        while m != 0 {
            lanes[n] = m.trailing_zeros() as u8;
            n += 1;
            m &= m - 1;
        }
    }

    // Check if the tile has clustered equal consecutive keys (fast 8-lane sample).
    let use_segmented = allow_segmented && n >= 8 && {
        let keys = &regs.lo[kr];
        let mut eq = 0usize;
        let sample = n.min(16);
        for p in 1..sample {
            if keys[lanes[p] as usize] == keys[lanes[p - 1] as usize] {
                eq += 1;
            }
        }
        eq * 2 >= sample - 1
    };

    if use_segmented {
        let mut runs = [SegmentedRun64::default(); TILE_LANES];
        let num_runs = segmented_reduce_64(
            &regs.lo[kr],
            &regs.lo[hr],
            &lanes[..n],
            key_valid,
            &mut runs,
        );
        let mut run_keys = [0u64; TILE_LANES];
        let mut run_hashes = [0u64; TILE_LANES];
        let mut run_valid_mask = 0u64;
        let mut any_null = false;
        for (i, run) in runs[..num_runs].iter().enumerate() {
            run_keys[i] = run.key;
            run_hashes[i] = if run.is_null {
                0
            } else if run.hash != 0 {
                run.hash
            } else {
                hash_mix64(run.key, DEFAULT_HASH_SEED)
            };
            if !run.is_null {
                run_valid_mask |= 1u64 << i;
            } else {
                any_null = true;
            }
        }
        while table.num_groups().saturating_add(num_runs) > table.max_groups as usize {
            ensure_grow(table, accs)?;
            table.grow();
        }
        let mut run_gids = [0u32; TILE_LANES];
        let vmask = any_null.then_some(run_valid_mask);
        let out = table.probe_bounded(
            &run_keys[..num_runs],
            &run_hashes[..num_runs],
            vmask,
            &mut run_gids[..num_runs],
        );
        debug_assert!(!out.needs_grow && out.processed == num_runs);
        accs.resize_groups(table.num_groups());
        scatter_segmented_runs(
            accs,
            arg_regs,
            regs,
            &lanes[..n],
            &runs[..num_runs],
            &run_gids[..num_runs],
        );
        return Ok(());
    }

    // Standard scatter path: probe flat open-addressing table and scatter-reduce.
    while table.num_groups().saturating_add(n) > table.max_groups as usize {
        ensure_grow(table, accs)?;
        table.grow();
    }
    let mut gids = [0u32; TILE_LANES];
    if n == TILE_LANES && active_mask == u64::MAX {
        let vmask = key_valid.and_then(|kv| (kv != u64::MAX).then_some(kv));
        let out = table.probe_bounded(&regs.lo[kr], &regs.lo[hr], vmask, &mut gids);
        debug_assert!(!out.needs_grow && out.processed == TILE_LANES);
    } else {
        let mut tile_keys = [0u64; TILE_LANES];
        let mut tile_hashes = [0u64; TILE_LANES];
        let mut tile_valid_mask = 0u64;
        let mut any_null = false;
        for i in 0..n {
            let lane = lanes[i] as usize;
            tile_keys[i] = regs.lo[kr][lane];
            tile_hashes[i] = regs.lo[hr][lane];
            if let Some(kv) = key_valid {
                if ((kv >> lane) & 1) != 0 {
                    tile_valid_mask |= 1u64 << i;
                } else {
                    any_null = true;
                }
            }
        }
        let vmask = any_null.then_some(tile_valid_mask);
        let out = table.probe_bounded(&tile_keys[..n], &tile_hashes[..n], vmask, &mut gids[..n]);
        debug_assert!(!out.needs_grow && out.processed == n);
    }
    accs.resize_groups(table.num_groups());
    scatter_agg(accs, arg_regs, regs, &lanes[..n], &gids[..n]);
    Ok(())
}

/// Fused single-pass grouped ingestion over one 64-lane tile for `OpenAddrTable128`.
#[expect(
    clippy::too_many_arguments,
    reason = "Grouped 128-bit tile ingestion primitive passes table, accumulators, tile registers, and growth callback directly"
)]
#[inline]
pub fn ingest_tile_grouped_128<E>(
    table: &mut OpenAddrTable128,
    accs: &mut PrimitiveAccTable,
    arg_regs: &[Option<Reg>],
    regs: &TileRegisterFile,
    key_reg: Reg,
    hash_reg: Reg,
    active_mask: u64,
    tile_len: usize,
    nullable_direct_key: bool,
    mut ensure_grow: impl FnMut(&OpenAddrTable128, &PrimitiveAccTable) -> Result<(), E>,
) -> Result<(), E> {
    if active_mask == 0 {
        return Ok(());
    }
    let kr = key_reg.0 as usize;
    let hr = hash_reg.0 as usize;
    let key_valid = nullable_direct_key.then_some(regs.valid[kr]);

    let mut lanes = [0u8; TILE_LANES];
    let mut n = 0usize;
    let mut tile_keys = [Wide128::ZERO; TILE_LANES];
    let mut tile_hashes = [0u64; TILE_LANES];
    let mut tile_valid_mask = 0u64;
    let mut any_null = false;

    if active_mask == u64::MAX && tile_len == TILE_LANES {
        for i in 0..TILE_LANES {
            lanes[i] = i as u8;
            tile_keys[i] = Wide128 {
                lo: regs.lo[kr][i],
                hi: regs.hi[kr][i],
            };
            tile_hashes[i] = regs.lo[hr][i];
        }
        n = TILE_LANES;
        if let Some(kv) = key_valid {
            tile_valid_mask = kv;
            any_null = kv != u64::MAX;
        }
    } else {
        let mut m = active_mask;
        while m != 0 {
            let lane = m.trailing_zeros() as usize;
            lanes[n] = lane as u8;
            tile_keys[n] = Wide128 {
                lo: regs.lo[kr][lane],
                hi: regs.hi[kr][lane],
            };
            tile_hashes[n] = regs.lo[hr][lane];
            if let Some(kv) = key_valid {
                if ((kv >> lane) & 1) != 0 {
                    tile_valid_mask |= 1u64 << n;
                } else {
                    any_null = true;
                }
            }
            n += 1;
            m &= m - 1;
        }
    }

    while table.num_groups().saturating_add(n) > table.max_groups as usize {
        ensure_grow(table, accs)?;
        table.grow();
    }
    let mut gids = [0u32; TILE_LANES];
    let vmask = any_null.then_some(tile_valid_mask);
    let out = table.probe_bounded(&tile_keys[..n], &tile_hashes[..n], vmask, &mut gids[..n]);
    debug_assert!(!out.needs_grow && out.processed == n);
    accs.resize_groups(table.num_groups());
    scatter_agg(accs, arg_regs, regs, &lanes[..n], &gids[..n]);
    Ok(())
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
