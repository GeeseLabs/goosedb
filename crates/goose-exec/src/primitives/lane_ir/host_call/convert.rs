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

//! Conversion helpers between 64-lane [`TileRegisterFile`] / [`TileVecFile`] registers and dense
//! `k`-row [`Vector`]s, plus standalone host kernel helpers (`ScalarFn`, `InList`,
//! `NullIfValidity`).

use std::hash::BuildHasher;

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::hash::TableHashState;
use goose_ir::hash::TableMap;
use goose_vector::AlignedBuffer;
use goose_vector::BinaryViewBuilder;
use goose_vector::Bitmap;
use goose_vector::DecodedRow;
use goose_vector::FlatVector;
use goose_vector::SelectivityVector;
use goose_vector::StringViewBuilder;
use goose_vector::VariantSlice;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::expr_compile::dag::Scalar;
use crate::primitives::lane_ir::LaneProgram;
use crate::primitives::lane_ir::LaneType;
use crate::primitives::lane_ir::Reg;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::TileRegisterFile;
use crate::primitives::lane_ir::eval::TileStepCtx;
use crate::primitives::lane_ir::host_call::HostArg;
use crate::primitives::lane_ir::host_call::TileVecFile;
use crate::primitives::lane_ir::host_call::TileVecValue;
use crate::primitives::lane_ir::tile_mask_for_len;
use crate::primitives::span::Wide128;

#[inline]
pub(crate) fn compute_vec_valid_mask(vec: &Vector, lanes: &[u8]) -> u64 {
    match vec {
        Vector::Constant(cv) => {
            if cv.value().is_null() {
                0
            } else {
                let mut m = 0u64;
                for &lane in lanes {
                    m |= 1u64 << lane;
                }
                m
            }
        }
        _ if !vec.may_have_nulls() => {
            let mut m = 0u64;
            for &lane in lanes {
                m |= 1u64 << lane;
            }
            m
        }
        _ => {
            let mut m = 0u64;
            for (i, &lane) in lanes.iter().enumerate() {
                if !vec.is_null(i) {
                    m |= 1u64 << lane;
                }
            }
            m
        }
    }
}

#[inline]
pub(crate) fn compute_dense_valid_mask(vec: &Vector, tile_len: usize, active_mask: u64) -> u64 {
    match vec {
        Vector::Constant(cv) => {
            if cv.value().is_null() {
                0
            } else {
                active_mask
            }
        }
        _ if !vec.may_have_nulls() => active_mask,
        _ => {
            let mut m = 0u64;
            let mut rem = active_mask & tile_mask_for_len(tile_len);
            while rem != 0 {
                let lane = rem.trailing_zeros() as usize;
                if !vec.is_null(lane) {
                    m |= 1u64 << lane;
                }
                rem &= rem - 1;
            }
            m
        }
    }
}

/// Appends one decoded UTF-8 value from `TileVecValue` into a `StringViewBuilder`.
pub(crate) fn append_vec_lane_utf8(
    builder: &mut StringViewBuilder,
    val: &TileVecValue,
    lane: usize,
) -> exn::Result<(), ExecError> {
    match val.decoded_at(lane) {
        Some(DecodedRow::Flat(FlatVector::Utf8 { views, buffers, .. }, r)) => {
            builder
                .try_append_str(views[r].as_str(buffers))
                .map_err(ExecError::from_vector)?;
        }
        Some(DecodedRow::Constant(ScalarValue::Utf8(s))) => {
            builder.try_append_str(s).map_err(ExecError::from_vector)?;
        }
        None => builder.append_null(),
        _ => exn::bail!(ExecError::type_mismatch(
            "Expected Utf8 value in vector lane register"
        )),
    }
    Ok(())
}

/// Appends one decoded Binary value from `TileVecValue` into a `BinaryViewBuilder`.
pub(crate) fn append_vec_lane_binary(
    builder: &mut BinaryViewBuilder,
    val: &TileVecValue,
    lane: usize,
) -> exn::Result<(), ExecError> {
    match val.decoded_at(lane) {
        Some(DecodedRow::Flat(FlatVector::Binary { views, buffers, .. }, r)) => {
            builder
                .try_append(views[r].0.as_bytes(buffers))
                .map_err(ExecError::from_vector)?;
        }
        Some(DecodedRow::Constant(ScalarValue::Binary(b))) => {
            builder.try_append(b).map_err(ExecError::from_vector)?;
        }
        None => builder.append_null(),
        _ => exn::bail!(ExecError::type_mismatch(
            "Expected Binary value in vector lane register"
        )),
    }
    Ok(())
}

/// Borrows the raw Variant payload bytes at `lane` in `val`, or `None` for NULL.
pub(crate) fn variant_lane_bytes(
    val: &TileVecValue,
    lane: usize,
) -> exn::Result<Option<&[u8]>, ExecError> {
    match val.decoded_at(lane) {
        Some(DecodedRow::Flat(FlatVector::Variant { slices, arena, .. }, r)) => {
            Ok(Some(slices[r].as_bytes(arena.as_slice())))
        }
        Some(DecodedRow::Constant(ScalarValue::Variant(v))) => Ok(Some(v.as_bytes())),
        None => Ok(None),
        _ => exn::bail!(ExecError::type_mismatch(
            "Expected Variant value in vector lane register"
        )),
    }
}

pub(crate) fn build_merged_vec<'a>(
    dt: &DataType,
    lanes: &[u8],
    pick: impl Fn(usize) -> Option<(&'a TileVecValue, usize)>,
) -> exn::Result<Vector, ExecError> {
    let k = lanes.len();
    match dt {
        DataType::Null => Ok(Vector::new_null(DataType::Null, k)),
        DataType::Utf8 => {
            let mut builder =
                StringViewBuilder::try_with_capacity(k).map_err(ExecError::from_vector)?;
            for i in 0..k {
                if let Some((src, l)) = pick(i) {
                    append_vec_lane_utf8(&mut builder, src, l)?;
                } else {
                    builder.append_null();
                }
            }
            Ok(Vector::Flat(builder.finish()))
        }
        DataType::Binary => {
            let mut builder =
                BinaryViewBuilder::try_with_capacity(k).map_err(ExecError::from_vector)?;
            for i in 0..k {
                if let Some((src, l)) = pick(i) {
                    append_vec_lane_binary(&mut builder, src, l)?;
                } else {
                    builder.append_null();
                }
            }
            Ok(Vector::Flat(builder.finish()))
        }
        DataType::Variant => {
            let mut builder =
                VariantVectorBuilder::try_with_capacity(k).map_err(ExecError::from_vector)?;
            let hasher = TableHashState::default();
            let mut dedup: TableMap<u64, VariantSlice> = TableMap::default();
            for i in 0..k {
                if let Some((src, l)) = pick(i) {
                    match variant_lane_bytes(src, l)? {
                        Some(bytes) => {
                            let hash = hasher.hash_one(bytes);
                            if let Some(&slice) = dedup.get(&hash)
                                && builder.slice_bytes(slice) == bytes
                            {
                                builder
                                    .try_append_slice(slice)
                                    .map_err(ExecError::from_vector)?;
                            } else {
                                let slice = builder
                                    .try_append_variant_bytes_slice(bytes)
                                    .map_err(ExecError::from_vector)?;
                                dedup.insert(hash, slice);
                            }
                        }
                        None => builder.append_null(),
                    }
                } else {
                    builder.append_null();
                }
            }
            Ok(Vector::Flat(
                builder.try_finish().map_err(ExecError::from_vector)?,
            ))
        }
        other => exn::bail!(ExecError::type_mismatch(format!(
            "Unsupported vector lane type {other}"
        ))),
    }
}

/// Materializes the `k = lanes.len()` active lanes of register `arg` into a dense `k`-row
/// [`Vector`] matching `arg.data_type`.
pub(crate) fn materialize_reg_lanes(
    program: &LaneProgram,
    regs: &TileRegisterFile,
    vecs: &TileVecFile,
    arg: &HostArg,
    active_mask: u64,
    lanes: &[u8],
    tile_len: usize,
) -> exn::Result<Vector, ExecError> {
    let k = lanes.len();
    let r = arg.reg.0 as usize;
    let reg_valid = regs.valid[r];
    let active_valid = reg_valid & active_mask;

    if arg.lane_ty == LaneType::Vector {
        if active_valid == 0 {
            return Ok(Vector::new_null(arg.data_type.clone(), k));
        }
        let slot = program.vec_slot(arg.reg);
        let val = &vecs.slots[slot];
        let all_valid = active_valid == active_mask;
        match val {
            TileVecValue::AllNull => return Ok(Vector::new_null(arg.data_type.clone(), k)),
            TileVecValue::Constant(sv) if all_valid => {
                return Ok(Vector::new_constant(sv.clone(), k));
            }
            TileVecValue::Dense {
                values,
                exact_nulls,
            } if *exact_nulls || all_valid => {
                if k == tile_len {
                    return Ok(values.clone());
                }
                let mut idx = [0u32; TILE_LANES];
                for (i, &lane) in lanes.iter().enumerate() {
                    idx[i] = u32::from(lane);
                }
                return Ok(values.take_shared(&idx[..k]));
            }
            TileVecValue::Sparse {
                lanes_mask,
                values,
                exact_nulls,
            } if (*exact_nulls || all_valid) && (active_mask & !*lanes_mask) == 0 => {
                if *lanes_mask == active_mask {
                    return Ok(values.clone());
                }
                let mut idx = [0u32; TILE_LANES];
                for (i, &lane) in lanes.iter().enumerate() {
                    idx[i] = (*lanes_mask & ((1u64 << lane) - 1)).count_ones();
                }
                return Ok(values.take_shared(&idx[..k]));
            }
            _ => {
                return build_merged_vec(&arg.data_type, lanes, |i| {
                    let lane = lanes[i] as usize;
                    ((active_valid >> lane) & 1 != 0).then_some((val, lane))
                });
            }
        }
    }

    if active_valid == 0 {
        return Ok(Vector::new_null(arg.data_type.clone(), k));
    }

    let mut packed_valid = 0u64;
    for (i, &lane) in lanes.iter().enumerate() {
        packed_valid |= ((reg_valid >> lane) & 1) << i;
    }
    let all_valid = packed_valid == tile_mask_for_len(k);
    let nulls =
        (!all_valid).then(|| Bitmap::from_raw_words(AlignedBuffer::from_slice(&[packed_valid]), k));

    let lo = &regs.lo[r];
    let flat = match arg.data_type {
        DataType::Boolean => {
            let bits = lo[0];
            let mut packed = 0u64;
            for (i, &lane) in lanes.iter().enumerate() {
                packed |= ((bits >> lane) & 1) << i;
            }
            FlatVector::Boolean {
                values: Bitmap::from_raw_words(AlignedBuffer::from_slice(&[packed]), k),
                nulls,
            }
        }
        DataType::Int8 => FlatVector::Int8 {
            values: AlignedBuffer::from_fn(k, |i| lo[lanes[i] as usize] as i8),
            nulls,
        },
        DataType::Int16 => FlatVector::Int16 {
            values: AlignedBuffer::from_fn(k, |i| lo[lanes[i] as usize] as i16),
            nulls,
        },
        DataType::Int32 => FlatVector::Int32 {
            values: AlignedBuffer::from_fn(k, |i| lo[lanes[i] as usize] as i32),
            nulls,
        },
        DataType::Int64 => FlatVector::Int64 {
            values: AlignedBuffer::from_fn(k, |i| lo[lanes[i] as usize] as i64),
            nulls,
        },
        DataType::UInt8 => FlatVector::UInt8 {
            values: AlignedBuffer::from_fn(k, |i| lo[lanes[i] as usize] as u8),
            nulls,
        },
        DataType::UInt16 => FlatVector::UInt16 {
            values: AlignedBuffer::from_fn(k, |i| lo[lanes[i] as usize] as u16),
            nulls,
        },
        DataType::UInt32 => FlatVector::UInt32 {
            values: AlignedBuffer::from_fn(k, |i| lo[lanes[i] as usize] as u32),
            nulls,
        },
        DataType::UInt64 => FlatVector::UInt64 {
            values: AlignedBuffer::from_fn(k, |i| lo[lanes[i] as usize]),
            nulls,
        },
        DataType::Float32 => FlatVector::Float32 {
            values: AlignedBuffer::from_fn(k, |i| f64::from_bits(lo[lanes[i] as usize]) as f32),
            nulls,
        },
        DataType::Float64 => FlatVector::Float64 {
            values: AlignedBuffer::from_fn(k, |i| f64::from_bits(lo[lanes[i] as usize])),
            nulls,
        },
        DataType::Date32 => FlatVector::Date32 {
            values: AlignedBuffer::from_fn(k, |i| lo[lanes[i] as usize] as i32),
            nulls,
        },
        DataType::TimestampMicros => FlatVector::TimestampMicros {
            values: AlignedBuffer::from_fn(k, |i| lo[lanes[i] as usize] as i64),
            nulls,
        },
        DataType::Decimal(precision, scale) => FlatVector::Decimal128 {
            values: AlignedBuffer::from_fn(k, |i| {
                let l = lanes[i] as usize;
                regs.wide_lane(r, l).to_i128()
            }),
            precision,
            scale,
            nulls,
        },
        _ => exn::bail!(ExecError::type_mismatch(format!(
            "Unexpected fixed register type {}",
            arg.data_type
        ))),
    };
    Ok(Vector::Flat(flat))
}

/// Scatters a `k`-row host vector result back into register `dst` at positions `lanes[0..k]`.
pub(crate) fn scatter_vec_to_reg(
    program: &LaneProgram,
    ctx: &mut TileStepCtx<'_>,
    vecs: &mut TileVecFile,
    (dst, dst_lane_ty): (Reg, LaneType),
    out_vec: Vector,
    active_mask: u64,
    lanes: &[u8],
) -> exn::Result<(), ExecError> {
    let regs = &mut *ctx.regs;
    let tile_len = ctx.tile_len;
    let d = dst.0 as usize;
    if dst_lane_ty == LaneType::Vector {
        let slot = program.vec_slot(dst);
        let valid = compute_vec_valid_mask(&out_vec, lanes);
        regs.valid[d] = valid;
        if valid == 0 {
            vecs.slots[slot] = TileVecValue::AllNull;
        } else if let Vector::Constant(cv) = out_vec {
            vecs.slots[slot] = TileVecValue::Constant(cv.value().clone());
        } else if lanes.len() == tile_len && active_mask == tile_mask_for_len(tile_len) {
            vecs.slots[slot] = TileVecValue::Dense {
                values: out_vec,
                exact_nulls: true,
            };
        } else {
            vecs.slots[slot] = TileVecValue::Sparse {
                lanes_mask: active_mask,
                values: out_vec,
                exact_nulls: true,
            };
        }
        return Ok(());
    }

    if let Vector::Constant(cv) = &out_vec {
        let sv = cv.value();
        if sv.is_null() {
            regs.valid[d] = 0;
            if dst_lane_ty == LaneType::Wide128 {
                regs.lo[d][..tile_len].fill(0);
                regs.dec64_bound[d] = 0;
            } else {
                regs.lo[d][0] = 0;
            }
            return Ok(());
        }
        regs.valid[d] = active_mask;
        match dst_lane_ty {
            LaneType::Bool => {
                let ScalarValue::Boolean(b) = sv else {
                    exn::bail!(ExecError::type_mismatch(format!(
                        "Expected Boolean output, got {}",
                        sv.data_type()
                    )));
                };
                regs.lo[d][0] = if *b { active_mask } else { 0 };
            }
            LaneType::I64 => {
                let bits = match sv {
                    ScalarValue::Int8(v) => (*v as i64) as u64,
                    ScalarValue::Int16(v) => (*v as i64) as u64,
                    ScalarValue::Int32(v) | ScalarValue::Date32(v) => (*v as i64) as u64,
                    ScalarValue::Int64(v) | ScalarValue::TimestampMicros(v) => *v as u64,
                    _ => exn::bail!(ExecError::type_mismatch(format!(
                        "Expected signed integer/temporal output, got {}",
                        sv.data_type()
                    ))),
                };
                for &lane in lanes {
                    regs.lo[d][lane as usize] = bits;
                }
            }
            LaneType::U64 => {
                let bits = match sv {
                    ScalarValue::UInt8(v) => u64::from(*v),
                    ScalarValue::UInt16(v) => u64::from(*v),
                    ScalarValue::UInt32(v) => u64::from(*v),
                    ScalarValue::UInt64(v) => *v,
                    _ => exn::bail!(ExecError::type_mismatch(format!(
                        "Expected unsigned integer output, got {}",
                        sv.data_type()
                    ))),
                };
                for &lane in lanes {
                    regs.lo[d][lane as usize] = bits;
                }
            }
            LaneType::F64 => {
                let bits = match sv {
                    ScalarValue::Float32(v) => (*v as f64).to_bits(),
                    ScalarValue::Float64(v) => v.to_bits(),
                    _ => exn::bail!(ExecError::type_mismatch(format!(
                        "Expected float output, got {}",
                        sv.data_type()
                    ))),
                };
                for &lane in lanes {
                    regs.lo[d][lane as usize] = bits;
                }
            }
            LaneType::Wide128 => {
                let w = match sv {
                    ScalarValue::Decimal128(v, ..) => Wide128::from_i128(*v),
                    ScalarValue::Int64(v) => Wide128::from_i64(*v),
                    _ => exn::bail!(ExecError::type_mismatch(format!(
                        "Expected decimal output, got {}",
                        sv.data_type()
                    ))),
                };
                for &lane in lanes {
                    let l = lane as usize;
                    regs.lo[d][l] = w.lo;
                    regs.hi[d][l] = w.hi;
                }
                regs.mark_wide(d);
            }
            LaneType::Vector => unreachable!("handled above"),
        }
        return Ok(());
    }

    let mut vmask = 0u64;
    match dst_lane_ty {
        LaneType::Bool => {
            let mut bmask = 0u64;
            for (i, &lane) in lanes.iter().enumerate() {
                if let Some(decoded) = out_vec.decoded_row(i) {
                    vmask |= 1u64 << lane;
                    let b = match decoded {
                        DecodedRow::Flat(FlatVector::Boolean { values, .. }, r) => values.is_set(r),
                        DecodedRow::Constant(ScalarValue::Boolean(b)) => *b,
                        _ => exn::bail!(ExecError::type_mismatch("Expected Boolean host output")),
                    };
                    if b {
                        bmask |= 1u64 << lane;
                    }
                }
            }
            regs.lo[d][0] = bmask;
        }
        LaneType::I64 => {
            for (i, &lane) in lanes.iter().enumerate() {
                if let Some(decoded) = out_vec.decoded_row(i) {
                    vmask |= 1u64 << lane;
                    let v: i64 = match decoded {
                        DecodedRow::Flat(FlatVector::Int8 { values, .. }, r) => {
                            i64::from(values[r])
                        }
                        DecodedRow::Flat(FlatVector::Int16 { values, .. }, r) => {
                            i64::from(values[r])
                        }
                        DecodedRow::Flat(
                            FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. },
                            r,
                        ) => i64::from(values[r]),
                        DecodedRow::Flat(
                            FlatVector::Int64 { values, .. }
                            | FlatVector::TimestampMicros { values, .. },
                            r,
                        ) => values[r],
                        _ => exn::bail!(ExecError::type_mismatch(
                            "Expected signed integer/temporal host output"
                        )),
                    };
                    regs.lo[d][lane as usize] = v as u64;
                }
            }
        }
        LaneType::U64 => {
            for (i, &lane) in lanes.iter().enumerate() {
                if let Some(decoded) = out_vec.decoded_row(i) {
                    vmask |= 1u64 << lane;
                    let v: u64 = match decoded {
                        DecodedRow::Flat(FlatVector::UInt8 { values, .. }, r) => {
                            u64::from(values[r])
                        }
                        DecodedRow::Flat(FlatVector::UInt16 { values, .. }, r) => {
                            u64::from(values[r])
                        }
                        DecodedRow::Flat(FlatVector::UInt32 { values, .. }, r) => {
                            u64::from(values[r])
                        }
                        DecodedRow::Flat(FlatVector::UInt64 { values, .. }, r) => values[r],
                        _ => exn::bail!(ExecError::type_mismatch(
                            "Expected unsigned integer host output"
                        )),
                    };
                    regs.lo[d][lane as usize] = v;
                }
            }
        }
        LaneType::F64 => {
            for (i, &lane) in lanes.iter().enumerate() {
                if let Some(decoded) = out_vec.decoded_row(i) {
                    vmask |= 1u64 << lane;
                    let bits: u64 = match decoded {
                        DecodedRow::Flat(FlatVector::Float32 { values, .. }, r) => {
                            (values[r] as f64).to_bits()
                        }
                        DecodedRow::Flat(FlatVector::Float64 { values, .. }, r) => {
                            values[r].to_bits()
                        }
                        _ => exn::bail!(ExecError::type_mismatch("Expected float host output")),
                    };
                    regs.lo[d][lane as usize] = bits;
                }
            }
        }
        LaneType::Wide128 => {
            for (i, &lane) in lanes.iter().enumerate() {
                if let Some(decoded) = out_vec.decoded_row(i) {
                    vmask |= 1u64 << lane;
                    let w = match decoded {
                        DecodedRow::Flat(FlatVector::Decimal128 { values, .. }, r) => {
                            Wide128::from_i128(values[r])
                        }
                        DecodedRow::Flat(FlatVector::Int64 { values, .. }, r) => {
                            Wide128::from_i64(values[r])
                        }
                        _ => exn::bail!(ExecError::type_mismatch("Expected decimal host output")),
                    };
                    let l = lane as usize;
                    regs.lo[d][l] = w.lo;
                    regs.hi[d][l] = w.hi;
                }
            }
            regs.mark_wide(d);
        }
        LaneType::Vector => unreachable!("handled above"),
    }
    regs.valid[d] = vmask;
    Ok(())
}

pub(crate) fn eval_scalar_host(
    entry: Scalar,
    args: &[Vector],
    ty: &DataType,
    n: usize,
) -> exn::Result<Vector, ExecError> {
    const INLINE_ARGS: usize = 8;
    let mut inline_refs: [&Vector; INLINE_ARGS];
    let heap_refs: Vec<&Vector>;
    let refs: &[&Vector] = if args.is_empty() {
        &[]
    } else if args.len() <= INLINE_ARGS {
        inline_refs = [&args[0]; INLINE_ARGS];
        for (dst, src) in inline_refs.iter_mut().zip(args.iter()) {
            *dst = src;
        }
        &inline_refs[..args.len()]
    } else {
        heap_refs = args.iter().collect();
        &heap_refs
    };
    if let [Vector::Dictionary(dict), rest @ ..] = refs
        && dict.values.len() < dict.indices.len()
        && let Some(out) = entry
            .eval_dictionary(dict, rest, None, ty)
            .map_err(ExecError::from_function)?
    {
        return Ok(out);
    }
    if entry.uses_host()
        && let Some(host) = crate::pool::try_active_driver_host()
    {
        entry
            .eval_for_host(&host, refs, None, ty, n)
            .map_err(ExecError::from_function)
    } else {
        (entry.eval)(refs, None, ty, n).map_err(ExecError::from_function)
    }
}

pub(crate) fn eval_dynamic_in(args: &[Vector], negated: bool, n: usize) -> Vector {
    if args.len() == 1 {
        return Vector::new_constant(ScalarValue::Boolean(negated), n);
    }
    crate::expr_compile::matchers::boolean(n, |r| {
        if args[0].is_null(r) {
            return None;
        }
        let value = args[0].get_scalar(r);
        let mut result = Some(negated);
        for arg in &args[1..] {
            let item = arg.get_scalar(r);
            if item.is_null() {
                result = None;
            } else if value.sql_partial_cmp(&item).is_some_and(|o| o.is_eq()) {
                return Some(!negated);
            }
        }
        result
    })
}

pub(crate) fn eval_nullif_validity(
    args: &[Vector],
    negated: bool,
    n: usize,
) -> exn::Result<Vector, ExecError> {
    if let (Vector::Constant(left), Vector::Constant(right)) = (&args[0], &args[1]) {
        let is_null = left.value().is_null()
            || left
                .value()
                .sql_partial_cmp(right.value())
                .is_some_and(|o| o.is_eq());
        return Ok(Vector::new_constant(
            ScalarValue::Boolean(is_null != negated),
            n,
        ));
    }
    let mut keep = goose_function::registry::nullif_keep(&args[0], &args[1], None)
        .map_err(ExecError::from_function)?;
    if let Some(valid) = args[0].null_bitmap() {
        keep = keep.intersect(&SelectivityVector::from_bitmap(valid));
    }
    let valid = keep.into_bitmap();
    Ok(Vector::Flat(FlatVector::Boolean {
        values: if negated { valid } else { valid.bitwise_not() },
        nulls: None,
    }))
}
