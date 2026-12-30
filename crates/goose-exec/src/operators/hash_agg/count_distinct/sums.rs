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

//! Typed SUM(DISTINCT) and AVG(DISTINCT) accumulator storage.

use crate::error::ExecError;
use crate::operators::hash_agg::AggFunc;
use crate::operators::hash_agg::DataType;
use crate::operators::hash_agg::FlatVector;
use crate::operators::hash_agg::MutableBuffer;
use crate::operators::hash_agg::ScalarValue;
use crate::operators::hash_agg::Vector;
use crate::operators::hash_agg::canonical_f32_bits;
use crate::operators::hash_agg::canonical_f64_bits;
use crate::operators::hash_agg::count_distinct::FlatSetU32;
use crate::operators::hash_agg::count_distinct::FlatSetU64;
use crate::operators::hash_agg::count_distinct::FlatSetU128;
use crate::operators::hash_agg::numeric::WideDecimal;
use crate::operators::hash_agg::slot::AggSpec;
use crate::operators::hash_agg::slot::finish_signed_sum;

pub enum DistinctSums {
    SignedI32 {
        sums: Vec<i128>,
        has_val: Vec<u8>,
        set: FlatSetU32,
    },
    SignedI64 {
        sums: Vec<i128>,
        has_val: Vec<u8>,
        set: FlatSetU64,
    },

    UnsignedU32 {
        sums: Vec<u128>,
        has_val: Vec<u8>,
        set: FlatSetU32,
    },
    UnsignedU64 {
        sums: Vec<u128>,
        has_val: Vec<u8>,
        set: FlatSetU64,
    },

    Float32 {
        sums: Vec<f64>,
        has_val: Vec<u8>,
        set: FlatSetU32,
    },
    Float64 {
        sums: Vec<f64>,
        has_val: Vec<u8>,
        set: FlatSetU64,
    },
    Decimal {
        sums: Vec<WideDecimal>,
        has_val: Vec<u8>,
        set: FlatSetU128,
    },
}

impl DistinctSums {
    pub fn try_new(spec: &AggSpec) -> Option<Self> {
        if !spec.distinct
            || spec.func != AggFunc::Sum
            || !spec.order_by.is_empty()
            || spec.extra_arg.is_some()
        {
            return None;
        }
        match (&spec.input_type, &spec.output_type) {
            (
                DataType::Int8 | DataType::Int16 | DataType::Int32,
                DataType::Int32 | DataType::Int64,
            ) => Some(Self::SignedI32 {
                sums: Vec::new(),
                has_val: Vec::new(),
                set: FlatSetU32::default(),
            }),
            (DataType::Int64, DataType::Int32 | DataType::Int64) => Some(Self::SignedI64 {
                sums: Vec::new(),
                has_val: Vec::new(),
                set: FlatSetU64::default(),
            }),
            (DataType::UInt8 | DataType::UInt16 | DataType::UInt32, DataType::UInt64) => {
                Some(Self::UnsignedU32 {
                    sums: Vec::new(),
                    has_val: Vec::new(),
                    set: FlatSetU32::default(),
                })
            }
            (DataType::UInt64, DataType::UInt64) => Some(Self::UnsignedU64 {
                sums: Vec::new(),
                has_val: Vec::new(),
                set: FlatSetU64::default(),
            }),
            (DataType::Float32, DataType::Float64) => Some(Self::Float32 {
                sums: Vec::new(),
                has_val: Vec::new(),
                set: FlatSetU32::default(),
            }),
            (DataType::Float64, DataType::Float64) => Some(Self::Float64 {
                sums: Vec::new(),
                has_val: Vec::new(),
                set: FlatSetU64::default(),
            }),
            (DataType::Decimal(..), DataType::Decimal(..)) => Some(Self::Decimal {
                sums: Vec::new(),
                has_val: Vec::new(),
                set: FlatSetU128::default(),
            }),
            _ => None,
        }
    }

    pub fn push(&mut self) {
        match self {
            Self::SignedI32 { sums, has_val, .. } | Self::SignedI64 { sums, has_val, .. } => {
                sums.push(0);
                has_val.push(0);
            }
            Self::UnsignedU32 { sums, has_val, .. } | Self::UnsignedU64 { sums, has_val, .. } => {
                sums.push(0);
                has_val.push(0);
            }
            Self::Float32 { sums, has_val, .. } | Self::Float64 { sums, has_val, .. } => {
                sums.push(0.0);
                has_val.push(0);
            }
            Self::Decimal { sums, has_val, .. } => {
                sums.push(WideDecimal::default());
                has_val.push(0);
            }
        }
    }

    pub(crate) fn reserve(&mut self, extra: usize) {
        match self {
            Self::SignedI32 { sums, has_val, .. } | Self::SignedI64 { sums, has_val, .. } => {
                sums.reserve(extra);
                has_val.reserve(extra);
            }
            Self::UnsignedU32 { sums, has_val, .. } | Self::UnsignedU64 { sums, has_val, .. } => {
                sums.reserve(extra);
                has_val.reserve(extra);
            }
            Self::Float32 { sums, has_val, .. } | Self::Float64 { sums, has_val, .. } => {
                sums.reserve(extra);
                has_val.reserve(extra);
            }
            Self::Decimal { sums, has_val, .. } => {
                sums.reserve(extra);
                has_val.reserve(extra);
            }
        }
    }

    pub fn merge(&mut self, dst: usize, other: &Self, src: usize) {
        let d = dst as u32;
        let s = src as u32;
        match (self, other) {
            (
                Self::SignedI32 { sums, has_val, set },
                Self::SignedI32 {
                    sums: osums,
                    set: os,
                    ..
                },
            ) => {
                os.visit_group(osums.len(), s, |k| {
                    if set.insert(d, k) {
                        sums[dst] = sums[dst].saturating_add(i128::from(k as i32));
                        has_val[dst] = 1;
                    }
                });
            }
            (
                Self::SignedI64 { sums, has_val, set },
                Self::SignedI64 {
                    sums: osums,
                    set: os,
                    ..
                },
            ) => {
                os.visit_group(osums.len(), s, |k| {
                    if set.insert(d, k) {
                        sums[dst] = sums[dst].saturating_add(i128::from(k as i64));
                        has_val[dst] = 1;
                    }
                });
            }
            (
                Self::UnsignedU32 { sums, has_val, set },
                Self::UnsignedU32 {
                    sums: osums,
                    set: os,
                    ..
                },
            ) => {
                os.visit_group(osums.len(), s, |k| {
                    if set.insert(d, k) {
                        sums[dst] = sums[dst].saturating_add(u128::from(k));
                        has_val[dst] = 1;
                    }
                });
            }
            (
                Self::UnsignedU64 { sums, has_val, set },
                Self::UnsignedU64 {
                    sums: osums,
                    set: os,
                    ..
                },
            ) => {
                os.visit_group(osums.len(), s, |k| {
                    if set.insert(d, k) {
                        sums[dst] = sums[dst].saturating_add(u128::from(k));
                        has_val[dst] = 1;
                    }
                });
            }
            (
                Self::Float32 { sums, has_val, set },
                Self::Float32 {
                    sums: osums,
                    set: os,
                    ..
                },
            ) => {
                os.visit_group(osums.len(), s, |k| {
                    if set.insert(d, k) {
                        sums[dst] += f64::from(f32::from_bits(k));
                        has_val[dst] = 1;
                    }
                });
            }
            (
                Self::Float64 { sums, has_val, set },
                Self::Float64 {
                    sums: osums,
                    set: os,
                    ..
                },
            ) => {
                os.visit_group(osums.len(), s, |k| {
                    if set.insert(d, k) {
                        sums[dst] += f64::from_bits(k);
                        has_val[dst] = 1;
                    }
                });
            }
            (
                Self::Decimal { sums, has_val, set },
                Self::Decimal {
                    sums: osums,
                    set: os,
                    ..
                },
            ) => {
                os.visit_group(osums.len(), s, |k| {
                    if set.insert(d, k) {
                        sums[dst].add(k);
                        has_val[dst] = 1;
                    }
                });
            }
            _ => unreachable!(),
        }
    }

    pub(crate) fn merge_bulk(&mut self, other: &Self, gid_map: &[u32]) {
        match (self, other) {
            (Self::SignedI32 { sums, has_val, set }, Self::SignedI32 { set: os, .. }) => {
                os.visit_all(|o_gid, k| {
                    let t_gid = gid_map[o_gid as usize];
                    if set.insert(t_gid, k) {
                        let g = t_gid as usize;
                        sums[g] = sums[g].saturating_add(i128::from(k as i32));
                        has_val[g] = 1;
                    }
                });
            }
            (Self::SignedI64 { sums, has_val, set }, Self::SignedI64 { set: os, .. }) => {
                os.visit_all(|o_gid, k| {
                    let t_gid = gid_map[o_gid as usize];
                    if set.insert(t_gid, k) {
                        let g = t_gid as usize;
                        sums[g] = sums[g].saturating_add(i128::from(k as i64));
                        has_val[g] = 1;
                    }
                });
            }
            (Self::UnsignedU32 { sums, has_val, set }, Self::UnsignedU32 { set: os, .. }) => {
                os.visit_all(|o_gid, k| {
                    let t_gid = gid_map[o_gid as usize];
                    if set.insert(t_gid, k) {
                        let g = t_gid as usize;
                        sums[g] = sums[g].saturating_add(u128::from(k));
                        has_val[g] = 1;
                    }
                });
            }
            (Self::UnsignedU64 { sums, has_val, set }, Self::UnsignedU64 { set: os, .. }) => {
                os.visit_all(|o_gid, k| {
                    let t_gid = gid_map[o_gid as usize];
                    if set.insert(t_gid, k) {
                        let g = t_gid as usize;
                        sums[g] = sums[g].saturating_add(u128::from(k));
                        has_val[g] = 1;
                    }
                });
            }
            (Self::Float32 { sums, has_val, set }, Self::Float32 { set: os, .. }) => {
                os.visit_all(|o_gid, k| {
                    let t_gid = gid_map[o_gid as usize];
                    if set.insert(t_gid, k) {
                        let g = t_gid as usize;
                        sums[g] += f64::from(f32::from_bits(k));
                        has_val[g] = 1;
                    }
                });
            }
            (Self::Float64 { sums, has_val, set }, Self::Float64 { set: os, .. }) => {
                os.visit_all(|o_gid, k| {
                    let t_gid = gid_map[o_gid as usize];
                    if set.insert(t_gid, k) {
                        let g = t_gid as usize;
                        sums[g] += f64::from_bits(k);
                        has_val[g] = 1;
                    }
                });
            }
            (Self::Decimal { sums, has_val, set }, Self::Decimal { set: os, .. }) => {
                os.visit_all(|o_gid, k| {
                    let t_gid = gid_map[o_gid as usize];
                    if set.insert(t_gid, k) {
                        let g = t_gid as usize;
                        sums[g].add(k);
                        has_val[g] = 1;
                    }
                });
            }
            _ => unreachable!(),
        }
    }

    pub(crate) fn split_bulk(&self, targets: &mut [&mut Self], part_map: &[(u32, u32)]) {
        match self {
            Self::SignedI32 { set, .. } => {
                set.visit_all(|o_gid, k| {
                    let (part, t_gid) = part_map[o_gid as usize];
                    let Self::SignedI32 {
                        sums,
                        has_val,
                        set: dst,
                    } = &mut *targets[part as usize]
                    else {
                        unreachable!()
                    };
                    if dst.insert(t_gid, k) {
                        let g = t_gid as usize;
                        sums[g] = sums[g].saturating_add(i128::from(k as i32));
                        has_val[g] = 1;
                    }
                });
            }
            Self::SignedI64 { set, .. } => {
                set.visit_all(|o_gid, k| {
                    let (part, t_gid) = part_map[o_gid as usize];
                    let Self::SignedI64 {
                        sums,
                        has_val,
                        set: dst,
                    } = &mut *targets[part as usize]
                    else {
                        unreachable!()
                    };
                    if dst.insert(t_gid, k) {
                        let g = t_gid as usize;
                        sums[g] = sums[g].saturating_add(i128::from(k as i64));
                        has_val[g] = 1;
                    }
                });
            }
            Self::UnsignedU32 { set, .. } => {
                set.visit_all(|o_gid, k| {
                    let (part, t_gid) = part_map[o_gid as usize];
                    let Self::UnsignedU32 {
                        sums,
                        has_val,
                        set: dst,
                    } = &mut *targets[part as usize]
                    else {
                        unreachable!()
                    };
                    if dst.insert(t_gid, k) {
                        let g = t_gid as usize;
                        sums[g] = sums[g].saturating_add(u128::from(k));
                        has_val[g] = 1;
                    }
                });
            }
            Self::UnsignedU64 { set, .. } => {
                set.visit_all(|o_gid, k| {
                    let (part, t_gid) = part_map[o_gid as usize];
                    let Self::UnsignedU64 {
                        sums,
                        has_val,
                        set: dst,
                    } = &mut *targets[part as usize]
                    else {
                        unreachable!()
                    };
                    if dst.insert(t_gid, k) {
                        let g = t_gid as usize;
                        sums[g] = sums[g].saturating_add(u128::from(k));
                        has_val[g] = 1;
                    }
                });
            }
            Self::Float32 { set, .. } => {
                set.visit_all(|o_gid, k| {
                    let (part, t_gid) = part_map[o_gid as usize];
                    let Self::Float32 {
                        sums,
                        has_val,
                        set: dst,
                    } = &mut *targets[part as usize]
                    else {
                        unreachable!()
                    };
                    if dst.insert(t_gid, k) {
                        let g = t_gid as usize;
                        sums[g] += f64::from(f32::from_bits(k));
                        has_val[g] = 1;
                    }
                });
            }
            Self::Float64 { set, .. } => {
                set.visit_all(|o_gid, k| {
                    let (part, t_gid) = part_map[o_gid as usize];
                    let Self::Float64 {
                        sums,
                        has_val,
                        set: dst,
                    } = &mut *targets[part as usize]
                    else {
                        unreachable!()
                    };
                    if dst.insert(t_gid, k) {
                        let g = t_gid as usize;
                        sums[g] += f64::from_bits(k);
                        has_val[g] = 1;
                    }
                });
            }
            Self::Decimal { set, .. } => {
                set.visit_all(|o_gid, k| {
                    let (part, t_gid) = part_map[o_gid as usize];
                    let Self::Decimal {
                        sums,
                        has_val,
                        set: dst,
                    } = &mut *targets[part as usize]
                    else {
                        unreachable!()
                    };
                    if dst.insert(t_gid, k) {
                        let g = t_gid as usize;
                        sums[g].add(k);
                        has_val[g] = 1;
                    }
                });
            }
        }
    }

    pub fn add(&mut self, g: usize, sv: &ScalarValue) {
        if sv.is_null() {
            return;
        }
        let gid = g as u32;
        match (self, sv) {
            (Self::SignedI32 { sums, has_val, set }, sv) => {
                let Some(v) = sv.as_integer().and_then(|n| i32::try_from(n).ok()) else {
                    return;
                };
                if set.insert(gid, v as u32) {
                    sums[g] = sums[g].saturating_add(i128::from(v));
                    has_val[g] = 1;
                }
            }
            (Self::SignedI64 { sums, has_val, set }, sv) => {
                let Some(v) = sv.as_integer().and_then(|n| i64::try_from(n).ok()) else {
                    return;
                };
                if set.insert(gid, v as u64) {
                    sums[g] = sums[g].saturating_add(i128::from(v));
                    has_val[g] = 1;
                }
            }
            (Self::UnsignedU32 { sums, has_val, set }, sv) => {
                let Some(v) = sv.as_integer().and_then(|n| u32::try_from(n).ok()) else {
                    return;
                };
                if set.insert(gid, v) {
                    sums[g] = sums[g].saturating_add(u128::from(v));
                    has_val[g] = 1;
                }
            }
            (Self::UnsignedU64 { sums, has_val, set }, sv) => {
                let Some(v) = sv.as_integer().and_then(|n| u64::try_from(n).ok()) else {
                    return;
                };
                if set.insert(gid, v) {
                    sums[g] = sums[g].saturating_add(u128::from(v));
                    has_val[g] = 1;
                }
            }
            (Self::Float32 { sums, has_val, set }, ScalarValue::Float32(v)) => {
                let bits = canonical_f32_bits(*v);
                if set.insert(gid, bits) {
                    sums[g] += f64::from(f32::from_bits(bits));
                    has_val[g] = 1;
                }
            }
            (Self::Float64 { sums, has_val, set }, ScalarValue::Float64(v)) => {
                let bits = canonical_f64_bits(*v);
                if set.insert(gid, bits) {
                    sums[g] += f64::from_bits(bits);
                    has_val[g] = 1;
                }
            }
            (Self::Decimal { sums, has_val, set }, ScalarValue::Decimal128(v, ..)) => {
                if set.insert(gid, *v) {
                    sums[g].add(*v);
                    has_val[g] = 1;
                }
            }
            _ => unreachable!(),
        }
    }

    pub fn update(&mut self, v: &FlatVector, rows: impl Iterator<Item = (usize, usize)>) {
        let valid = v.nulls();
        let rows = rows.filter(|(_, r)| valid.is_none_or(|b| b.is_set(*r)));
        match (self, v) {
            (Self::SignedI32 { sums, has_val, set }, v) => match v {
                FlatVector::Int32 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        let x = s[r];
                        if set.insert(g as u32, x as u32) {
                            sums[g] = sums[g].saturating_add(i128::from(x));
                            has_val[g] = 1;
                        }
                    }
                }
                FlatVector::Int16 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        let x = i32::from(s[r]);
                        if set.insert(g as u32, x as u32) {
                            sums[g] = sums[g].saturating_add(i128::from(x));
                            has_val[g] = 1;
                        }
                    }
                }
                FlatVector::Int8 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        let x = i32::from(s[r]);
                        if set.insert(g as u32, x as u32) {
                            sums[g] = sums[g].saturating_add(i128::from(x));
                            has_val[g] = 1;
                        }
                    }
                }
                _ => unreachable!(),
            },
            (Self::SignedI64 { sums, has_val, set }, FlatVector::Int64 { values, .. }) => {
                let s = values.as_slice();
                for (g, r) in rows {
                    let x = s[r];
                    if set.insert(g as u32, x as u64) {
                        sums[g] = sums[g].saturating_add(i128::from(x));
                        has_val[g] = 1;
                    }
                }
            }
            (Self::UnsignedU32 { sums, has_val, set }, v) => match v {
                FlatVector::UInt32 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        let x = s[r];
                        if set.insert(g as u32, x) {
                            sums[g] = sums[g].saturating_add(u128::from(x));
                            has_val[g] = 1;
                        }
                    }
                }
                FlatVector::UInt16 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        let x = u32::from(s[r]);
                        if set.insert(g as u32, x) {
                            sums[g] = sums[g].saturating_add(u128::from(x));
                            has_val[g] = 1;
                        }
                    }
                }
                FlatVector::UInt8 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        let x = u32::from(s[r]);
                        if set.insert(g as u32, x) {
                            sums[g] = sums[g].saturating_add(u128::from(x));
                            has_val[g] = 1;
                        }
                    }
                }
                _ => unreachable!(),
            },
            (Self::UnsignedU64 { sums, has_val, set }, FlatVector::UInt64 { values, .. }) => {
                let s = values.as_slice();
                for (g, r) in rows {
                    let x = s[r];
                    if set.insert(g as u32, x) {
                        sums[g] = sums[g].saturating_add(u128::from(x));
                        has_val[g] = 1;
                    }
                }
            }
            (Self::Float32 { sums, has_val, set }, FlatVector::Float32 { values, .. }) => {
                let s = values.as_slice();
                for (g, r) in rows {
                    let bits = canonical_f32_bits(s[r]);
                    if set.insert(g as u32, bits) {
                        sums[g] += f64::from(f32::from_bits(bits));
                        has_val[g] = 1;
                    }
                }
            }
            (Self::Float64 { sums, has_val, set }, FlatVector::Float64 { values, .. }) => {
                let s = values.as_slice();
                for (g, r) in rows {
                    let bits = canonical_f64_bits(s[r]);
                    if set.insert(g as u32, bits) {
                        sums[g] += f64::from_bits(bits);
                        has_val[g] = 1;
                    }
                }
            }
            (Self::Decimal { sums, has_val, set }, FlatVector::Decimal128 { values, .. }) => {
                let s = values.as_slice();
                for (g, r) in rows {
                    let x = s[r];
                    if set.insert(g as u32, x) {
                        sums[g].add(x);
                        has_val[g] = 1;
                    }
                }
            }
            _ => unreachable!(),
        }
    }

    pub fn emit(&self, start: usize, end: usize, spec: &AggSpec) -> exn::Result<Vector, ExecError> {
        let len = end - start;
        match self {
            Self::SignedI32 { sums, has_val, .. } | Self::SignedI64 { sums, has_val, .. } => {
                let sums = &sums[start..end];
                let flags = &has_val[start..end];
                let nulls = crate::operators::hash_agg::slot::build_validity_from_flags(flags);
                if spec.output_type == DataType::Int32 {
                    let mut values = MutableBuffer::<i32>::with_capacity(len);
                    for (&sum, &flag) in sums.iter().zip(flags) {
                        values.push(if flag != 0 {
                            i32::try_from(sum)
                                .map_err(|_| ExecError::overflow("Integer SUM overflow"))?
                        } else {
                            0
                        });
                    }
                    Ok(Vector::Flat(FlatVector::Int32 {
                        values: values.freeze(),
                        nulls,
                    }))
                } else {
                    let mut values = MutableBuffer::<i64>::with_capacity(len);
                    for (&sum, &flag) in sums.iter().zip(flags) {
                        values.push(if flag != 0 {
                            finish_signed_sum(sum)?
                        } else {
                            0
                        });
                    }
                    Ok(Vector::Flat(FlatVector::Int64 {
                        values: values.freeze(),
                        nulls,
                    }))
                }
            }
            Self::UnsignedU32 { sums, has_val, .. } | Self::UnsignedU64 { sums, has_val, .. } => {
                let sums = &sums[start..end];
                let flags = &has_val[start..end];
                let nulls = crate::operators::hash_agg::slot::build_validity_from_flags(flags);
                let mut values = MutableBuffer::<u64>::with_capacity(len);
                for (&sum, &flag) in sums.iter().zip(flags) {
                    values.push(if flag != 0 {
                        u64::try_from(sum)
                            .map_err(|_| ExecError::overflow("Unsigned SUM overflow"))?
                    } else {
                        0
                    });
                }
                Ok(Vector::Flat(FlatVector::UInt64 {
                    values: values.freeze(),
                    nulls,
                }))
            }
            Self::Float32 { sums, has_val, .. } | Self::Float64 { sums, has_val, .. } => {
                let nulls = crate::operators::hash_agg::slot::build_validity_from_flags(
                    &has_val[start..end],
                );
                Ok(Vector::Flat(FlatVector::Float64 {
                    values: goose_vector::AlignedBuffer::from_slice(&sums[start..end]),
                    nulls,
                }))
            }
            Self::Decimal { sums, has_val, .. } => {
                let DataType::Decimal(p, s) = spec.output_type else {
                    exn::bail!(ExecError::type_mismatch("Decimal SUM type mismatch"));
                };
                let sums = &sums[start..end];
                let flags = &has_val[start..end];
                let nulls = crate::operators::hash_agg::slot::build_validity_from_flags(flags);
                let mut values = MutableBuffer::<i128>::with_capacity(len);
                for (sum, &flag) in sums.iter().zip(flags) {
                    if flag != 0 {
                        let raw = sum.sum()?;
                        let checked = goose_ir::decimal::checked(raw, p, s)
                            .map_err(|e| exn::Exn::new(ExecError::from(e)))?;
                        let ScalarValue::Decimal128(v, ..) = checked else {
                            unreachable!()
                        };
                        values.push(v);
                    } else {
                        values.push(0);
                    }
                }
                Ok(Vector::Flat(FlatVector::Decimal128 {
                    values: values.freeze(),
                    precision: p,
                    scale: s,
                    nulls,
                }))
            }
        }
    }

    pub fn approx_memory_bytes(&self) -> usize {
        match self {
            Self::SignedI32 { sums, has_val, set } => sums
                .capacity()
                .saturating_mul(size_of::<i128>())
                .saturating_add(has_val.capacity())
                .saturating_add(set.bytes()),
            Self::SignedI64 { sums, has_val, set } => sums
                .capacity()
                .saturating_mul(size_of::<i128>())
                .saturating_add(has_val.capacity())
                .saturating_add(set.bytes()),
            Self::UnsignedU32 { sums, has_val, set } => sums
                .capacity()
                .saturating_mul(size_of::<u128>())
                .saturating_add(has_val.capacity())
                .saturating_add(set.bytes()),
            Self::UnsignedU64 { sums, has_val, set } => sums
                .capacity()
                .saturating_mul(size_of::<u128>())
                .saturating_add(has_val.capacity())
                .saturating_add(set.bytes()),
            Self::Float32 { sums, has_val, set } => sums
                .capacity()
                .saturating_mul(size_of::<f64>())
                .saturating_add(has_val.capacity())
                .saturating_add(set.bytes()),
            Self::Float64 { sums, has_val, set } => sums
                .capacity()
                .saturating_mul(size_of::<f64>())
                .saturating_add(has_val.capacity())
                .saturating_add(set.bytes()),
            Self::Decimal { sums, has_val, set } => sums
                .capacity()
                .saturating_mul(size_of::<WideDecimal>())
                .saturating_add(has_val.capacity())
                .saturating_add(set.bytes()),
        }
    }
}
