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

//! Emission of typed accumulator state as partial-state or final columns.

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
use crate::operators::hash_agg::slot::AggSlot;
use crate::operators::hash_agg::slot::AggSpec;
use crate::operators::hash_agg::slot::HashAggMode;
use crate::operators::hash_agg::slot::TypedAccCol;
use crate::operators::hash_agg::slot::build_validity_from_flags;
use crate::operators::hash_agg::slot::finish_signed_sum;

fn map_aligned_buffer<S: Copy, D: Copy + Default + Send + Sync + 'static>(
    src: &[S],
    f: impl Fn(S) -> D,
) -> AlignedBuffer<D> {
    let mut mb = MutableBuffer::<D>::with_capacity(src.len());
    for &v in src {
        mb.push(f(v));
    }
    mb.freeze()
}

pub(crate) fn emit_count_col(counts: &[u64], collapse_constant: bool) -> Vector {
    if collapse_constant
        && let Some(&first) = counts.first()
        && counts[1..].iter().all(|&c| c == first)
    {
        return Vector::new_constant(ScalarValue::Int64(first as i64), counts.len());
    }
    Vector::Flat(FlatVector::Int64 {
        values: map_aligned_buffer(counts, |c| c as i64),
        nulls: None,
    })
}

fn try_map_valid_buffer<S: Copy, D: Copy + Default + Send + Sync + 'static>(
    sums: &[S],
    flags: &[u8],
    convert: impl Fn(S) -> Result<D, ExecError>,
) -> exn::Result<AlignedBuffer<D>, ExecError> {
    let mut values = MutableBuffer::with_capacity(sums.len());
    for (&sum, &flag) in sums.iter().zip(flags) {
        values.push(if flag != 0 {
            convert(sum)?
        } else {
            D::default()
        });
    }
    Ok(values.freeze())
}

/// Signed SUM and integer AVG store the same pair of BIGINT limbs.
/// A constant high word is valid only when every row has a value.
fn integer_limbs<S: Copy>(
    sums: &[S],
    nulls: Option<Bitmap>,
    value: impl Fn(S) -> i128 + Copy,
) -> [Vector; 2] {
    let high = |s| (value(s) >> 64) as i64;
    let upper = if nulls.is_none()
        && let Some((&first, rest)) = sums.split_first()
        && rest.iter().all(|&s| high(s) == high(first))
    {
        Vector::new_constant(ScalarValue::Int64(high(first)), sums.len())
    } else {
        Vector::Flat(FlatVector::Int64 {
            values: map_aligned_buffer(sums, high),
            nulls: nulls.clone(),
        })
    };
    let lower = Vector::Flat(FlatVector::Int64 {
        values: map_aligned_buffer(sums, |s| value(s) as i64),
        nulls,
    });
    [lower, upper]
}

pub(crate) fn emit_int_avg_partial<S: Copy>(
    sums: &[S],
    counts: &[u64],
    value: impl Fn(S) -> i128 + Copy,
) -> Vec<Vector> {
    let [lo, hi] = integer_limbs(sums, None, value);
    vec![lo, hi, emit_count_col(counts, true)]
}

pub(crate) fn emit_integer_sum<S: Copy>(
    sums: &[S],
    flags: &[u8],
    output_type: &DataType,
    signed_partial: bool,
    value: impl Fn(S) -> i128 + Copy,
) -> exn::Result<Vec<Vector>, ExecError> {
    let nulls = build_validity_from_flags(flags);
    if signed_partial {
        return Ok(Vec::from(integer_limbs(sums, nulls, value)));
    }
    let flat = match output_type {
        DataType::UInt64 => {
            let mut values = MutableBuffer::with_capacity(sums.len());
            for &sum in sums {
                values.push(
                    u64::try_from(value(sum))
                        .map_err(|_| ExecError::overflow("Unsigned SUM overflow"))?,
                );
            }
            FlatVector::UInt64 {
                values: values.freeze(),
                nulls,
            }
        }
        DataType::Int32 => FlatVector::Int32 {
            values: try_map_valid_buffer(sums, flags, |sum| {
                i32::try_from(value(sum)).map_err(|_| ExecError::overflow("Integer SUM overflow"))
            })?,
            nulls,
        },
        _ => FlatVector::Int64 {
            values: try_map_valid_buffer(sums, flags, |sum| finish_signed_sum(value(sum)))?,
            nulls,
        },
    };
    Ok(vec![Vector::Flat(flat)])
}

impl TypedAccCol {
    pub fn emit_slice(
        &self,
        start: usize,
        len: usize,
        spec: &AggSpec,
        mode: HashAggMode,
    ) -> exn::Result<Vec<Vector>, ExecError> {
        let end = start + len;
        match self {
            Self::Count(counts) => Ok(vec![emit_count_col(
                &counts[start..end],
                mode == HashAggMode::Partial,
            )]),
            Self::SumI64 { sums, has_val } => emit_integer_sum(
                &sums[start..end],
                &has_val[start..end],
                &spec.output_type,
                mode == HashAggMode::Partial && spec.has_signed_sum_state(),
                |sum| sum,
            ),
            Self::SumF64 { sums, has_val } => Ok(vec![Vector::Flat(FlatVector::Float64 {
                values: AlignedBuffer::from_slice(&sums[start..end]),
                nulls: build_validity_from_flags(&has_val[start..end]),
            })]),
            Self::Avg { sums, counts } => {
                if mode == HashAggMode::Partial {
                    Ok(vec![
                        Vector::Flat(FlatVector::Float64 {
                            values: AlignedBuffer::from_slice(&sums[start..end]),
                            nulls: None,
                        }),
                        emit_count_col(&counts[start..end], true),
                    ])
                } else {
                    let mut mb = MutableBuffer::<f64>::with_capacity(len);
                    let any_zero = counts[start..end].contains(&0);
                    let nulls = if !any_zero {
                        for (&s, &c) in sums[start..end].iter().zip(&counts[start..end]) {
                            mb.push(s / (c as f64));
                        }
                        None
                    } else {
                        let mut bm = MutableBitmap::with_capacity(len);
                        for (&s, &c) in sums[start..end].iter().zip(&counts[start..end]) {
                            if c == 0 {
                                mb.push(0.0);
                                bm.push(false);
                            } else {
                                mb.push(s / (c as f64));
                                bm.push(true);
                            }
                        }
                        Some(bm.freeze())
                    };
                    Ok(vec![Vector::Flat(FlatVector::Float64 {
                        values: mb.freeze(),
                        nulls,
                    })])
                }
            }
            Self::ExtremumI64 { vals, has_val, .. } => {
                let nulls = build_validity_from_flags(&has_val[start..end]);
                let values = &vals[start..end];
                let vec = goose_vector::macroweave::splice!((Kind, T) in [(Int8, i8), (Int16, i16), (Int32, i32), (UInt8, u8), (UInt16, u16), (UInt32, u32), (Date32, i32)] {
                    match spec.output_type {
                        #(DataType::Kind => FlatVector::Kind { values: map_aligned_buffer(values, |v| v as T), nulls },)*
                        DataType::UInt64 => FlatVector::UInt64 { values: map_aligned_buffer(values, |v| (v ^ i64::MIN) as u64), nulls },
                        DataType::Int64 => FlatVector::Int64 {values: AlignedBuffer::from_slice(values), nulls },
                        DataType::TimestampMicros => FlatVector::TimestampMicros {values: AlignedBuffer::from_slice(values), nulls },
                        _ => unreachable!(),
                    }
                });
                Ok(vec![Vector::Flat(vec)])
            }
            Self::ExtremumF64 { vals, has_val, .. } => {
                let nulls = build_validity_from_flags(&has_val[start..end]);
                let vec = if spec.output_type == DataType::Float32 {
                    FlatVector::Float32 {
                        values: map_aligned_buffer(&vals[start..end], |v| v as f32),
                        nulls,
                    }
                } else {
                    FlatVector::Float64 {
                        values: AlignedBuffer::from_slice(&vals[start..end]),
                        nulls,
                    }
                };
                Ok(vec![Vector::Flat(vec)])
            }
            Self::ViewExtrema(col) => Ok(vec![
                Vector::from_scalars(&spec.output_type, &col.values[start..end])
                    .map_err(ExecError::from_vector)?,
            ]),
            Self::Distinct(col) => Ok(vec![col.emit(start, end)]),
            Self::DistinctSum(col) => Ok(vec![col.emit(start, end, spec)?]),
            Self::Numeric(col) => col.emit(start..end, spec, mode),
            // STDDEV_SAMP over a NULL-typed argument keeps row state, but its partial
            // layout is the same (count, mean, m2) triple as the numeric accumulator.
            Self::Fallback(slots)
                if spec.func == AggFunc::StddevSamp && mode == HashAggMode::Partial =>
            {
                let mut counts = MutableBuffer::with_capacity(len);
                let mut means = MutableBuffer::with_capacity(len);
                let mut m2s = MutableBuffer::with_capacity(len);
                for slot in &slots[start..end] {
                    let AggSlot::Stddev { n, mean, m2 } = slot else {
                        unreachable!("STDDEV_SAMP row state")
                    };
                    counts.push(*n as i64);
                    means.push(*mean);
                    m2s.push(*m2);
                }
                Ok(vec![
                    Vector::Flat(FlatVector::Int64 {
                        values: counts.freeze(),
                        nulls: None,
                    }),
                    Vector::Flat(FlatVector::Float64 {
                        values: means.freeze(),
                        nulls: None,
                    }),
                    Vector::Flat(FlatVector::Float64 {
                        values: m2s.freeze(),
                        nulls: None,
                    }),
                ])
            }
            Self::Fallback(slots) if spec.func.is_extended() && mode == HashAggMode::Partial => {
                let fields = spec.partial_fields(0);
                let mut values = vec![Vec::with_capacity(len); fields.len()];
                for slot in &slots[start..end] {
                    let AggSlot::Extended(state) = slot else {
                        unreachable!()
                    };
                    for (dst, value) in values.iter_mut().zip(state.partial(spec)?) {
                        dst.push(value);
                    }
                }
                fields
                    .iter()
                    .zip(values)
                    .map(|(field, values)| {
                        Vector::from_scalars(&field.data_type, &values)
                            .map_err(ExecError::from_vector)
                    })
                    .collect()
            }
            Self::Fallback(slots) => {
                let mut scalars = Vec::with_capacity(len);
                for slot in &slots[start..end] {
                    scalars.push(slot.finalize(&spec.output_type)?);
                }
                Ok(vec![
                    Vector::from_scalars(&spec.output_type, &scalars)
                        .map_err(ExecError::from_vector)?,
                ])
            }
        }
    }
}
