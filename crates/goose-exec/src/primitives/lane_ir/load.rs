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

use goose_vector::StringView;

use crate::primitives::key_pack::KeyPackLayout;
use crate::primitives::lane_ir::KernelErrorKind;
use crate::primitives::lane_ir::LaneType;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::TileRegisterFile;
use crate::primitives::lane_ir::TileSlice;
use crate::primitives::lane_ir::WIDE_DEC64_BOUND;
use crate::primitives::lane_ir::eval::TileErrors;
use crate::primitives::lane_ir::tile_mask_for_len;
use crate::primitives::span::ColumnKind;
use crate::primitives::span::ColumnSpan;
#[cfg(feature = "test-utils")]
use crate::primitives::span::MutColumnSpan;
use crate::primitives::span::Wide128;

#[inline]
pub(crate) unsafe fn load_col_tile(
    span: &ColumnSpan,
    ty: LaneType,
    slice: TileSlice<'_>,
    batch_dec64_bound: u64,
    regs: &mut TileRegisterFile,
    dst_reg: usize,
) {
    let dst_lo = &mut regs.lo[dst_reg];
    let dst_hi = &mut regs.hi[dst_reg];
    let dst_valid = &mut regs.valid[dst_reg];
    let dst_dec64_bound = &mut regs.dec64_bound[dst_reg];
    let known_dec64 = (batch_dec64_bound as i64) >= 0;
    let TileSlice {
        sel,
        base_idx,
        tile_len,
        active_mask,
    } = slice;
    let tile_mask = tile_mask_for_len(tile_len);
    let full_mask = tile_mask & active_mask;
    if span.is_all_null() {
        *dst_valid = 0;
        if ty == LaneType::Wide128 {
            dst_lo[..tile_len].fill(0);
            *dst_dec64_bound = 0;
        } else {
            dst_lo[0] = 0;
        }
        return;
    }
    let Some(kind) = span.kind_enum() else {
        *dst_valid = 0;
        if ty == LaneType::Wide128 {
            dst_lo[..tile_len].fill(0);
            *dst_dec64_bound = 0;
        }
        return;
    };

    if span.is_constant() {
        *dst_valid = full_mask;
        // SAFETY: Constant spans point to an initialized 16-byte `[u64; 2]` slot.
        let slot = unsafe { &*(span.data as *const [u64; 2]) };
        match ty {
            LaneType::Bool => {
                dst_lo[0] = if slot[0] != 0 { full_mask } else { 0 };
            }
            LaneType::Wide128 => {
                let (lo, hi) = if kind == ColumnKind::Decimal128 {
                    (slot[0], slot[1] as i64)
                } else {
                    let v = slot[0] as i64;
                    (v as u64, v >> 63)
                };
                let lo_i = lo as i64;
                dst_lo[..tile_len].fill(lo);
                if hi == (lo_i >> 63) && lo_i != i64::MIN {
                    *dst_dec64_bound = lo_i.unsigned_abs();
                } else {
                    dst_hi[..tile_len].fill(hi);
                    *dst_dec64_bound = WIDE_DEC64_BOUND;
                }
            }
            LaneType::F64 => {
                let bits = if kind == ColumnKind::Float32 {
                    (f32::from_bits(slot[0] as u32) as f64).to_bits()
                } else {
                    slot[0]
                };
                dst_lo[..tile_len].fill(bits);
            }
            LaneType::I64 | LaneType::U64 => {
                dst_lo[..tile_len].fill(slot[0]);
            }
            LaneType::Vector => {}
        }
        return;
    }

    // Load validity bitmap for this tile.
    let vmask = if span.valid_bits.is_null() {
        full_mask
    } else if let Some(indices) = sel {
        let mut m = 0u64;
        for i in 0..tile_len {
            let row = indices[base_idx + i] as usize;
            // SAFETY: `row < span.len` and `valid_bits` has `ceil(span.len / 64)` words.
            let w = unsafe { *span.valid_bits.add(row >> 6) };
            m |= ((w >> (row & 63)) & 1) << i;
        }
        m & full_mask
    } else {
        debug_assert!(base_idx.is_multiple_of(64));
        // SAFETY: `base_idx >> 6` is within the aligned bitmap word array.
        let w = unsafe { *span.valid_bits.add(base_idx >> 6) };
        w & full_mask
    };
    *dst_valid = vmask;

    if kind == ColumnKind::Bool {
        let words = span.data as *const u64;
        if let Some(indices) = sel {
            let mut bits = 0u64;
            for i in 0..tile_len {
                let row = indices[base_idx + i] as usize;
                // SAFETY: `row < span.len`.
                let w = unsafe { *words.add(row >> 6) };
                bits |= ((w >> (row & 63)) & 1) << i;
            }
            dst_lo[0] = bits & vmask;
        } else {
            // SAFETY: `base_idx >> 6` is in bounds for dense word-aligned tile loads.
            let w = unsafe { *words.add(base_idx >> 6) };
            dst_lo[0] = w & vmask;
        }
        return;
    }

    if span.is_dictionary() {
        let idx_ptr = span.data as *const u32;
        macro_rules! load_dict_typed {
            ($src_ty:ty, |$v:ident| $conv_lo:expr) => {{
                let val_ptr = span.aux as *const $src_ty;
                if let Some(indices) = sel {
                    for i in 0..tile_len {
                        let row = indices[base_idx + i] as usize;
                        // SAFETY: Caller guarantees `row < span.len` and `code < span.aux_len`.
                        let code = unsafe { *idx_ptr.add(row) } as usize;
                        let $v = unsafe { *val_ptr.add(code) };
                        dst_lo[i] = $conv_lo;
                    }
                } else {
                    // SAFETY: Caller guarantees `base_idx + tile_len <= span.len`.
                    let codes =
                        unsafe { std::slice::from_raw_parts(idx_ptr.add(base_idx), tile_len) };
                    for (i, &code) in codes.iter().enumerate() {
                        // SAFETY: `HostBatchView` verified `code < span.aux_len`.
                        let $v = unsafe { *val_ptr.add(code as usize) };
                        dst_lo[i] = $conv_lo;
                    }
                }
            }};
        }
        match (kind, ty) {
            (ColumnKind::Int8, LaneType::I64) => load_dict_typed!(i8, |v| (v as i64) as u64),
            (ColumnKind::Int16, LaneType::I64) => load_dict_typed!(i16, |v| (v as i64) as u64),
            (ColumnKind::Int32 | ColumnKind::Date32, LaneType::I64) => {
                load_dict_typed!(i32, |v| (v as i64) as u64)
            }
            (
                ColumnKind::Int64 | ColumnKind::TimestampMicros | ColumnKind::Decimal64,
                LaneType::I64,
            ) => load_dict_typed!(i64, |v| v as u64),
            (ColumnKind::UInt8, LaneType::U64) => load_dict_typed!(u8, |v| u64::from(v)),
            (ColumnKind::UInt16, LaneType::U64) => load_dict_typed!(u16, |v| u64::from(v)),
            (ColumnKind::UInt32, LaneType::U64) => load_dict_typed!(u32, |v| u64::from(v)),
            (ColumnKind::UInt64, LaneType::U64) => load_dict_typed!(u64, |v| v),
            (ColumnKind::Float32, LaneType::F64) => {
                load_dict_typed!(f32, |v| (v as f64).to_bits())
            }
            (ColumnKind::Float64, LaneType::F64) => load_dict_typed!(u64, |v| v),
            (ColumnKind::Decimal64 | ColumnKind::Int64, LaneType::Wide128) => {
                let val_ptr = span.aux as *const i64;
                let all_valid = vmask == tile_mask;
                if known_dec64 {
                    if let Some(indices) = sel {
                        for i in 0..tile_len {
                            dst_lo[i] = if all_valid || ((vmask >> i) & 1) != 0 {
                                let row = indices[base_idx + i] as usize;
                                // SAFETY: `row < span.len` and `code < span.aux_len`.
                                let code = unsafe { *idx_ptr.add(row) } as usize;
                                unsafe { *val_ptr.add(code) as u64 }
                            } else {
                                0
                            };
                        }
                    } else {
                        // SAFETY: `base_idx + tile_len <= span.len`.
                        let codes =
                            unsafe { std::slice::from_raw_parts(idx_ptr.add(base_idx), tile_len) };
                        if all_valid {
                            for (i, &code) in codes.iter().enumerate() {
                                // SAFETY: `HostBatchView` verified `code < span.aux_len`.
                                dst_lo[i] = unsafe { *val_ptr.add(code as usize) as u64 };
                            }
                        } else {
                            for (i, &code) in codes.iter().enumerate() {
                                dst_lo[i] = if ((vmask >> i) & 1) != 0 {
                                    // SAFETY: `HostBatchView` verified `code < span.aux_len`.
                                    unsafe { *val_ptr.add(code as usize) as u64 }
                                } else {
                                    0
                                };
                            }
                        }
                    }
                    *dst_dec64_bound = batch_dec64_bound;
                    return;
                }
                let mut mag_or = 0u64;
                if let Some(indices) = sel {
                    for i in 0..tile_len {
                        let v = if all_valid || ((vmask >> i) & 1) != 0 {
                            let row = indices[base_idx + i] as usize;
                            // SAFETY: `row < span.len` and `code < span.aux_len`.
                            let code = unsafe { *idx_ptr.add(row) } as usize;
                            unsafe { *val_ptr.add(code) }
                        } else {
                            0
                        };
                        dst_lo[i] = v as u64;
                        mag_or |= v.unsigned_abs();
                    }
                } else {
                    // SAFETY: `base_idx + tile_len <= span.len`.
                    let codes =
                        unsafe { std::slice::from_raw_parts(idx_ptr.add(base_idx), tile_len) };
                    if all_valid {
                        for (i, &code) in codes.iter().enumerate() {
                            // SAFETY: `HostBatchView` verified `code < span.aux_len`.
                            let v = unsafe { *val_ptr.add(code as usize) };
                            dst_lo[i] = v as u64;
                            mag_or |= v.unsigned_abs();
                        }
                    } else {
                        for (i, &code) in codes.iter().enumerate() {
                            let v = if ((vmask >> i) & 1) != 0 {
                                // SAFETY: `HostBatchView` verified `code < span.aux_len`.
                                unsafe { *val_ptr.add(code as usize) }
                            } else {
                                0
                            };
                            dst_lo[i] = v as u64;
                            mag_or |= v.unsigned_abs();
                        }
                    }
                }
                if (mag_or as i64) >= 0 {
                    *dst_dec64_bound = mag_or;
                } else {
                    for i in 0..tile_len {
                        dst_hi[i] = (dst_lo[i] as i64) >> 63;
                    }
                    *dst_dec64_bound = WIDE_DEC64_BOUND;
                }
            }
            (ColumnKind::Decimal128, LaneType::Wide128) => {
                let val_ptr = span.aux as *const i128;
                let all_valid = vmask == tile_mask;
                if known_dec64 {
                    if let Some(indices) = sel {
                        for i in 0..tile_len {
                            dst_lo[i] = if all_valid || ((vmask >> i) & 1) != 0 {
                                let row = indices[base_idx + i] as usize;
                                // SAFETY: `row < span.len` and `code < span.aux_len`.
                                let code = unsafe { *idx_ptr.add(row) } as usize;
                                unsafe { (*val_ptr.add(code) as i64) as u64 }
                            } else {
                                0
                            };
                        }
                    } else {
                        // SAFETY: `base_idx + tile_len <= span.len`.
                        let codes =
                            unsafe { std::slice::from_raw_parts(idx_ptr.add(base_idx), tile_len) };
                        if all_valid {
                            for (i, &code) in codes.iter().enumerate() {
                                // SAFETY: `HostBatchView` verified `code < span.aux_len`.
                                dst_lo[i] = unsafe { (*val_ptr.add(code as usize) as i64) as u64 };
                            }
                        } else {
                            for (i, &code) in codes.iter().enumerate() {
                                dst_lo[i] = if ((vmask >> i) & 1) != 0 {
                                    // SAFETY: `HostBatchView` verified `code < span.aux_len`.
                                    unsafe { (*val_ptr.add(code as usize) as i64) as u64 }
                                } else {
                                    0
                                };
                            }
                        }
                    }
                    *dst_dec64_bound = batch_dec64_bound;
                    return;
                }
                let mut wide_or = 0u64;
                let mut mag_or = 0u64;
                if let Some(indices) = sel {
                    for i in 0..tile_len {
                        let w = if all_valid || ((vmask >> i) & 1) != 0 {
                            let row = indices[base_idx + i] as usize;
                            // SAFETY: `row < span.len` and `code < span.aux_len`.
                            let code = unsafe { *idx_ptr.add(row) } as usize;
                            Wide128::from_i128(unsafe { *val_ptr.add(code) })
                        } else {
                            Wide128::ZERO
                        };
                        let lo_i = w.lo as i64;
                        dst_lo[i] = w.lo;
                        wide_or |= (w.hi ^ (lo_i >> 63)) as u64;
                        mag_or |= lo_i.unsigned_abs();
                    }
                    if wide_or == 0 && (mag_or as i64) >= 0 {
                        *dst_dec64_bound = mag_or;
                    } else {
                        for i in 0..tile_len {
                            dst_hi[i] = if all_valid || ((vmask >> i) & 1) != 0 {
                                let row = indices[base_idx + i] as usize;
                                // SAFETY: `row < span.len` and `code < span.aux_len`.
                                let code = unsafe { *idx_ptr.add(row) } as usize;
                                Wide128::from_i128(unsafe { *val_ptr.add(code) }).hi
                            } else {
                                0
                            };
                        }
                        *dst_dec64_bound = WIDE_DEC64_BOUND;
                    }
                } else {
                    // SAFETY: `base_idx + tile_len <= span.len`.
                    let codes =
                        unsafe { std::slice::from_raw_parts(idx_ptr.add(base_idx), tile_len) };
                    for (i, &code) in codes.iter().enumerate() {
                        let w = if all_valid || ((vmask >> i) & 1) != 0 {
                            // SAFETY: `HostBatchView` verified `code < span.aux_len`.
                            Wide128::from_i128(unsafe { *val_ptr.add(code as usize) })
                        } else {
                            Wide128::ZERO
                        };
                        let lo_i = w.lo as i64;
                        dst_lo[i] = w.lo;
                        wide_or |= (w.hi ^ (lo_i >> 63)) as u64;
                        mag_or |= lo_i.unsigned_abs();
                    }
                    if wide_or == 0 && (mag_or as i64) >= 0 {
                        *dst_dec64_bound = mag_or;
                    } else {
                        for (i, &code) in codes.iter().enumerate() {
                            dst_hi[i] = if all_valid || ((vmask >> i) & 1) != 0 {
                                // SAFETY: `HostBatchView` verified `code < span.aux_len`.
                                Wide128::from_i128(unsafe { *val_ptr.add(code as usize) }).hi
                            } else {
                                0
                            };
                        }
                        *dst_dec64_bound = WIDE_DEC64_BOUND;
                    }
                }
            }
            (ColumnKind::Decimal128, LaneType::I64) => {
                let val_ptr = span.aux as *const i128;
                if let Some(indices) = sel {
                    for i in 0..tile_len {
                        let row = indices[base_idx + i] as usize;
                        // SAFETY: `row < span.len` and `code < span.aux_len`.
                        let code = unsafe { *idx_ptr.add(row) } as usize;
                        dst_lo[i] = (unsafe { *val_ptr.add(code) } as i64) as u64;
                    }
                } else {
                    // SAFETY: `base_idx + tile_len <= span.len`.
                    let codes =
                        unsafe { std::slice::from_raw_parts(idx_ptr.add(base_idx), tile_len) };
                    for (i, &code) in codes.iter().enumerate() {
                        // SAFETY: `HostBatchView` verified `code < span.aux_len`.
                        dst_lo[i] = (unsafe { *val_ptr.add(code as usize) } as i64) as u64;
                    }
                }
            }
            _ => {}
        }
        return;
    }

    macro_rules! load_typed {
        ($src_ty:ty, |$v:ident| $conv_lo:expr) => {{
            let base_ptr = span.data as *const $src_ty;
            if let Some(indices) = sel {
                for i in 0..tile_len {
                    let row = indices[base_idx + i] as usize;
                    // SAFETY: Caller guarantees `row < span.len`.
                    let $v = unsafe { *base_ptr.add(row) };
                    dst_lo[i] = $conv_lo;
                }
            } else {
                // SAFETY: Caller guarantees `base_idx + tile_len <= span.len`.
                let slice = unsafe { std::slice::from_raw_parts(base_ptr.add(base_idx), tile_len) };
                for (i, &$v) in slice.iter().enumerate() {
                    dst_lo[i] = $conv_lo;
                }
            }
        }};
    }

    match (kind, ty) {
        (ColumnKind::Int8, LaneType::I64) => load_typed!(i8, |v| (v as i64) as u64),
        (ColumnKind::Int16, LaneType::I64) => load_typed!(i16, |v| (v as i64) as u64),
        (ColumnKind::Int32 | ColumnKind::Date32, LaneType::I64) => {
            load_typed!(i32, |v| (v as i64) as u64)
        }
        (
            ColumnKind::Int64 | ColumnKind::TimestampMicros | ColumnKind::Decimal64,
            LaneType::I64,
        )
        | (ColumnKind::UInt64, LaneType::U64)
        | (ColumnKind::Float64, LaneType::F64) => {
            let base_ptr = span.data as *const u64;
            if let Some(indices) = sel {
                for i in 0..tile_len {
                    let row = indices[base_idx + i] as usize;
                    // SAFETY: Caller guarantees `row < span.len`.
                    dst_lo[i] = unsafe { *base_ptr.add(row) };
                }
            } else if tile_len == TILE_LANES {
                // SAFETY: Caller guarantees `base_idx + TILE_LANES <= span.len`.
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        base_ptr.add(base_idx),
                        dst_lo.as_mut_ptr(),
                        TILE_LANES,
                    );
                }
            } else {
                // SAFETY: Caller guarantees `base_idx + tile_len <= span.len`.
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        base_ptr.add(base_idx),
                        dst_lo.as_mut_ptr(),
                        tile_len,
                    );
                }
            }
        }
        (ColumnKind::UInt8, LaneType::U64) => load_typed!(u8, |v| u64::from(v)),
        (ColumnKind::UInt16, LaneType::U64) => load_typed!(u16, |v| u64::from(v)),
        (ColumnKind::UInt32, LaneType::U64) => load_typed!(u32, |v| u64::from(v)),
        (ColumnKind::Float32, LaneType::F64) => load_typed!(f32, |v| (v as f64).to_bits()),
        (ColumnKind::Decimal64 | ColumnKind::Int64, LaneType::Wide128) => {
            let base_ptr = span.data as *const i64;
            let all_valid = vmask == tile_mask;
            if known_dec64 {
                if let Some(indices) = sel {
                    for i in 0..tile_len {
                        dst_lo[i] = if all_valid || ((vmask >> i) & 1) != 0 {
                            let row = indices[base_idx + i] as usize;
                            // SAFETY: Caller guarantees `row < span.len`.
                            unsafe { *base_ptr.add(row) as u64 }
                        } else {
                            0
                        };
                    }
                } else if all_valid {
                    // SAFETY: Caller guarantees `base_idx + tile_len <= span.len`.
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            base_ptr.add(base_idx) as *const u64,
                            dst_lo.as_mut_ptr(),
                            tile_len,
                        );
                    }
                } else {
                    // SAFETY: Caller guarantees `base_idx + tile_len <= span.len`.
                    let slice =
                        unsafe { std::slice::from_raw_parts(base_ptr.add(base_idx), tile_len) };
                    for i in 0..tile_len {
                        dst_lo[i] = if ((vmask >> i) & 1) != 0 {
                            slice[i] as u64
                        } else {
                            0
                        };
                    }
                }
                *dst_dec64_bound = batch_dec64_bound;
                return;
            }
            let mut mag_or = 0u64;
            if let Some(indices) = sel {
                for i in 0..tile_len {
                    let v = if all_valid || ((vmask >> i) & 1) != 0 {
                        let row = indices[base_idx + i] as usize;
                        // SAFETY: Caller guarantees `row < span.len`.
                        unsafe { *base_ptr.add(row) }
                    } else {
                        0
                    };
                    dst_lo[i] = v as u64;
                    mag_or |= v.unsigned_abs();
                }
            } else {
                // SAFETY: Caller guarantees `base_idx + tile_len <= span.len`.
                let slice = unsafe { std::slice::from_raw_parts(base_ptr.add(base_idx), tile_len) };
                if all_valid {
                    for i in 0..tile_len {
                        let v = slice[i];
                        dst_lo[i] = v as u64;
                        mag_or |= v.unsigned_abs();
                    }
                } else {
                    for i in 0..tile_len {
                        let v = if ((vmask >> i) & 1) != 0 { slice[i] } else { 0 };
                        dst_lo[i] = v as u64;
                        mag_or |= v.unsigned_abs();
                    }
                }
            }
            if (mag_or as i64) >= 0 {
                *dst_dec64_bound = mag_or;
            } else {
                for i in 0..tile_len {
                    dst_hi[i] = (dst_lo[i] as i64) >> 63;
                }
                *dst_dec64_bound = WIDE_DEC64_BOUND;
            }
        }
        (ColumnKind::Decimal128, LaneType::Wide128) => {
            let base_ptr = span.data as *const i128;
            let all_valid = vmask == tile_mask;
            if known_dec64 {
                if let Some(indices) = sel {
                    for i in 0..tile_len {
                        dst_lo[i] = if all_valid || ((vmask >> i) & 1) != 0 {
                            let row = indices[base_idx + i] as usize;
                            // SAFETY: Caller guarantees `row < span.len`.
                            unsafe { (*base_ptr.add(row) as i64) as u64 }
                        } else {
                            0
                        };
                    }
                } else {
                    // SAFETY: Caller guarantees `base_idx + tile_len <= span.len`.
                    let slice =
                        unsafe { std::slice::from_raw_parts(base_ptr.add(base_idx), tile_len) };
                    if all_valid {
                        for i in 0..tile_len {
                            dst_lo[i] = (slice[i] as i64) as u64;
                        }
                    } else {
                        for i in 0..tile_len {
                            dst_lo[i] = if ((vmask >> i) & 1) != 0 {
                                (slice[i] as i64) as u64
                            } else {
                                0
                            };
                        }
                    }
                }
                *dst_dec64_bound = batch_dec64_bound;
                return;
            }
            let mut wide_or = 0u64;
            let mut mag_or = 0u64;
            if let Some(indices) = sel {
                for i in 0..tile_len {
                    let w = if all_valid || ((vmask >> i) & 1) != 0 {
                        let row = indices[base_idx + i] as usize;
                        // SAFETY: Caller guarantees `row < span.len`.
                        Wide128::from_i128(unsafe { *base_ptr.add(row) })
                    } else {
                        Wide128::ZERO
                    };
                    let lo_i = w.lo as i64;
                    dst_lo[i] = w.lo;
                    wide_or |= (w.hi ^ (lo_i >> 63)) as u64;
                    mag_or |= lo_i.unsigned_abs();
                }
                if wide_or == 0 && (mag_or as i64) >= 0 {
                    *dst_dec64_bound = mag_or;
                } else {
                    for i in 0..tile_len {
                        dst_hi[i] = if all_valid || ((vmask >> i) & 1) != 0 {
                            let row = indices[base_idx + i] as usize;
                            // SAFETY: Caller guarantees `row < span.len`.
                            Wide128::from_i128(unsafe { *base_ptr.add(row) }).hi
                        } else {
                            0
                        };
                    }
                    *dst_dec64_bound = WIDE_DEC64_BOUND;
                }
            } else {
                // SAFETY: Caller guarantees `base_idx + tile_len <= span.len`.
                let slice = unsafe { std::slice::from_raw_parts(base_ptr.add(base_idx), tile_len) };
                if all_valid {
                    for i in 0..tile_len {
                        let w = Wide128::from_i128(slice[i]);
                        let lo_i = w.lo as i64;
                        dst_lo[i] = w.lo;
                        wide_or |= (w.hi ^ (lo_i >> 63)) as u64;
                        mag_or |= lo_i.unsigned_abs();
                    }
                } else {
                    for i in 0..tile_len {
                        let w = if ((vmask >> i) & 1) != 0 {
                            Wide128::from_i128(slice[i])
                        } else {
                            Wide128::ZERO
                        };
                        let lo_i = w.lo as i64;
                        dst_lo[i] = w.lo;
                        wide_or |= (w.hi ^ (lo_i >> 63)) as u64;
                        mag_or |= lo_i.unsigned_abs();
                    }
                }
                if wide_or == 0 && (mag_or as i64) >= 0 {
                    *dst_dec64_bound = mag_or;
                } else {
                    for i in 0..tile_len {
                        dst_hi[i] = if all_valid || ((vmask >> i) & 1) != 0 {
                            Wide128::from_i128(slice[i]).hi
                        } else {
                            0
                        };
                    }
                    *dst_dec64_bound = WIDE_DEC64_BOUND;
                }
            }
        }
        (ColumnKind::Decimal128, LaneType::I64) => {
            let base_ptr = span.data as *const i128;
            if let Some(indices) = sel {
                for i in 0..tile_len {
                    let row = indices[base_idx + i] as usize;
                    // SAFETY: Caller guarantees `row < span.len`.
                    dst_lo[i] = (unsafe { *base_ptr.add(row) } as i64) as u64;
                }
            } else {
                // SAFETY: Caller guarantees `base_idx + tile_len <= span.len`.
                let slice = unsafe { std::slice::from_raw_parts(base_ptr.add(base_idx), tile_len) };
                for (i, &v) in slice.iter().enumerate() {
                    dst_lo[i] = (v as i64) as u64;
                }
            }
        }
        _ => {}
    }
}

#[inline]
pub(super) unsafe fn load_str_pack64_tile(
    span: &ColumnSpan,
    max_bytes: u8,
    slice: TileSlice<'_>,
    dst_lo: &mut [u64; TILE_LANES],
    dst_valid: &mut u64,
    errors: &mut TileErrors,
) {
    let TileSlice {
        sel,
        base_idx,
        tile_len,
        active_mask,
    } = slice;
    assert!(
        max_bytes <= 12,
        "LoadStrPack64 max_bytes ({max_bytes}) exceeds StringView inline capacity (12)"
    );
    let full_mask = tile_mask_for_len(tile_len) & active_mask;
    if span.is_all_null() {
        *dst_valid = 0;
        dst_lo[..tile_len].fill(0);
        return;
    }
    let sv = span.as_string_view();
    let vmask = if span.is_constant() || span.valid_bits.is_null() {
        full_mask
    } else if let Some(indices) = sel {
        let mut m = 0u64;
        for i in 0..tile_len {
            let row = indices[base_idx + i] as usize;
            // SAFETY: `row < span.len`.
            let w = unsafe { *span.valid_bits.add(row >> 6) };
            m |= ((w >> (row & 63)) & 1) << i;
        }
        m & full_mask
    } else {
        // SAFETY: `base_idx >> 6` is in bounds for dense tile loads.
        let w = unsafe { *span.valid_bits.add(base_idx >> 6) };
        w & full_mask
    };
    *dst_valid = vmask;

    if span.is_constant() {
        if vmask == 0 {
            dst_lo[..tile_len].fill(0);
            return;
        }
        // SAFETY: Constant string spans point to a valid `StringView`.
        let view = unsafe { &*sv.views_ptr };
        let slen = view.len as usize;
        if slen > max_bytes as usize {
            errors.record_mask(vmask, KernelErrorKind::InlineStringTooLong, None);
            dst_lo[..tile_len].fill(0);
            return;
        }
        let p = (view as *const StringView as *const u8).wrapping_add(4);
        // SAFETY: `slen <= max_bytes <= 12 == StringView::INLINE_MAX`.
        let bytes = unsafe { std::slice::from_raw_parts(p, slen) };
        let packed = KeyPackLayout::encode_inline_str(bytes, max_bytes).unwrap_or(0);
        dst_lo[..tile_len].fill(packed);
        return;
    }

    let mut encode_view = |view: &StringView, lane: usize| -> u64 {
        if ((vmask >> lane) & 1) == 0 {
            return 0;
        }
        let slen = view.len as usize;
        if slen > max_bytes as usize {
            errors.record_mask(1_u64 << lane, KernelErrorKind::InlineStringTooLong, None);
            return 0;
        }
        // Inline bytes reside at bytes `[4..4+slen]` of `#[repr(C)] StringView`.
        let p = (view as *const StringView as *const u8).wrapping_add(4);
        // SAFETY: `slen <= max_bytes <= 7 <= StringView::INLINE_MAX`.
        let bytes = unsafe { std::slice::from_raw_parts(p, slen) };
        KeyPackLayout::encode_inline_str(bytes, max_bytes).unwrap_or(0)
    };

    if span.is_dictionary() {
        let idx_ptr = span.data as *const u32;
        let dict_views = span.aux as *const StringView;
        let dict_len = span.aux_len as usize;
        if dict_len <= 16 && vmask == full_mask {
            let mut packed_dict = [0u64; 16];
            let mut all_inline_ok = true;
            for (c, slot) in packed_dict.iter_mut().enumerate().take(dict_len) {
                // SAFETY: `c < dict_len == span.aux_len`.
                let view = unsafe { &*dict_views.add(c) };
                let slen = view.len as usize;
                if slen > max_bytes as usize {
                    all_inline_ok = false;
                    break;
                }
                let p = (view as *const StringView as *const u8).wrapping_add(4);
                // SAFETY: `slen <= max_bytes <= 7 <= StringView::INLINE_MAX`.
                let bytes = unsafe { std::slice::from_raw_parts(p, slen) };
                *slot = KeyPackLayout::encode_inline_str(bytes, max_bytes).unwrap_or(0);
            }
            if all_inline_ok {
                if let Some(indices) = sel {
                    for i in 0..tile_len {
                        let row = indices[base_idx + i] as usize;
                        // SAFETY: `row < span.len` and `code < span.aux_len`.
                        let code = unsafe { *idx_ptr.add(row) } as usize;
                        dst_lo[i] = packed_dict[code];
                    }
                } else {
                    // SAFETY: `base_idx + tile_len <= span.len`.
                    let codes =
                        unsafe { std::slice::from_raw_parts(idx_ptr.add(base_idx), tile_len) };
                    for (i, &code) in codes.iter().enumerate() {
                        dst_lo[i] = packed_dict[code as usize];
                    }
                }
                return;
            }
        }
        if let Some(indices) = sel {
            for i in 0..tile_len {
                let row = indices[base_idx + i] as usize;
                // SAFETY: `row < span.len` and `code < span.aux_len`.
                let code = unsafe { *idx_ptr.add(row) } as usize;
                let view = unsafe { &*dict_views.add(code) };
                dst_lo[i] = encode_view(view, i);
            }
        } else {
            // SAFETY: `base_idx + tile_len <= span.len`.
            let codes = unsafe { std::slice::from_raw_parts(idx_ptr.add(base_idx), tile_len) };
            for (i, &code) in codes.iter().enumerate() {
                // SAFETY: `HostBatchView` verified `code < span.aux_len`.
                let view = unsafe { &*dict_views.add(code as usize) };
                dst_lo[i] = encode_view(view, i);
            }
        }
        return;
    }

    if let Some(indices) = sel {
        for i in 0..tile_len {
            let row = indices[base_idx + i] as usize;
            // SAFETY: Caller guarantees `row < span.len`.
            let view = unsafe { &*sv.views_ptr.add(row) };
            dst_lo[i] = encode_view(view, i);
        }
    } else {
        // SAFETY: Caller guarantees `base_idx + tile_len <= span.len`.
        let views = unsafe { std::slice::from_raw_parts(sv.views_ptr.add(base_idx), tile_len) };
        for (i, view) in views.iter().enumerate() {
            dst_lo[i] = encode_view(view, i);
        }
    }
}

#[cfg(feature = "test-utils")]
#[inline]
pub(crate) unsafe fn store_col_tile(
    out: &mut MutColumnSpan,
    ty: LaneType,
    base_idx: usize,
    tile_len: usize,
    regs: &TileRegisterFile,
    src_reg: usize,
    valid_mask: u64,
) {
    let src_lo = &regs.lo[src_reg];
    let src_hi = &regs.hi[src_reg];
    let src_is_dec64 = regs.is_dec64(src_reg);
    if !out.valid_bits.is_null() {
        debug_assert!(base_idx.is_multiple_of(64));
        // SAFETY: Caller guarantees `valid_bits` has room for `base_idx >> 6`.
        unsafe {
            *out.valid_bits.add(base_idx >> 6) = valid_mask;
        }
    }
    if out.data.is_null() {
        return;
    }
    match ty {
        LaneType::Bool => {
            debug_assert!(base_idx.is_multiple_of(64));
            let words = out.data as *mut u64;
            // SAFETY: Caller guarantees `words` has room for `base_idx >> 6`.
            unsafe {
                *words.add(base_idx >> 6) = src_lo[0] & valid_mask;
            }
        }
        LaneType::I64 | LaneType::U64 | LaneType::F64 => {
            let ptr = (out.data as *mut u64).wrapping_add(base_idx);
            // SAFETY: Caller guarantees `base_idx + tile_len <= out.len`.
            unsafe {
                std::ptr::copy_nonoverlapping(src_lo.as_ptr(), ptr, tile_len);
            }
        }
        LaneType::Wide128 => {
            let ptr = (out.data as *mut Wide128).wrapping_add(base_idx);
            if src_is_dec64 {
                for (i, &lo) in src_lo.iter().enumerate().take(tile_len) {
                    // SAFETY: Caller guarantees `base_idx + tile_len <= out.len`.
                    unsafe {
                        *ptr.add(i) = Wide128::from_i64(lo as i64);
                    }
                }
            } else {
                for i in 0..tile_len {
                    // SAFETY: Caller guarantees `base_idx + tile_len <= out.len`.
                    unsafe {
                        *ptr.add(i) = Wide128 {
                            lo: src_lo[i],
                            hi: src_hi[i],
                        };
                    }
                }
            }
        }
        LaneType::Vector => {}
    }
}
