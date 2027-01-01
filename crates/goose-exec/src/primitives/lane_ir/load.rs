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
#[cfg(feature = "test-utils")]
use crate::primitives::span::Wide128;

/// Physical address modes are selected when a tile is bound. Dense and
/// indexed tiles execute the same logical LoadCol. A dictionary composes
/// either address with its validated code buffer, without decoding a vector.
#[derive(Clone, Copy)]
enum BatchLoad<'a> {
    LoadBatchSeq(usize),
    LoadBatchIndexed(&'a [u32]),
    GatherDict {
        codes: &'a [u32],
        rows: Option<&'a [u32]>,
    },
}

impl<'a> BatchLoad<'a> {
    #[inline]
    unsafe fn bind(span: &'a ColumnSpan, slice: TileSlice<'a>) -> Self {
        let range = slice.base_idx..slice.base_idx + slice.tile_len;
        let rows = slice.sel.map(|sel| &sel[range.clone()]);
        if span.is_dictionary() {
            // SAFETY: A dictionary span contains len codes. HostBatchView
            // checks even null lanes before exposing the raw code buffer.
            let codes =
                unsafe { std::slice::from_raw_parts(span.data.cast::<u32>(), span.len as usize) };
            Self::GatherDict {
                codes: if rows.is_some() { codes } else { &codes[range] },
                rows,
            }
        } else if let Some(rows) = rows {
            Self::LoadBatchIndexed(rows)
        } else {
            Self::LoadBatchSeq(slice.base_idx)
        }
    }

    /// Preserve a contiguous loop for dense reads. Gather only valid lanes
    /// after a filter, selection or dictionary indirection.
    #[inline]
    fn read(self, n: usize, mask: u64, mut load: impl FnMut(usize, usize)) {
        let mut indexed = |rows: &[u32], codes: Option<&[u32]>| {
            if mask == tile_mask_for_len(n) {
                for (lane, &row) in rows[..n].iter().enumerate() {
                    let row = row as usize;
                    load(lane, codes.map_or(row, |c| c[row] as usize));
                }
                return;
            }
            let mut active = mask;
            while active != 0 {
                let lane = active.trailing_zeros() as usize;
                let row = rows[lane] as usize;
                load(lane, codes.map_or(row, |c| c[row] as usize));
                active &= active - 1;
            }
        };
        match self {
            Self::LoadBatchSeq(base) => {
                for i in 0..n {
                    load(i, base + i);
                }
            }
            Self::LoadBatchIndexed(rows) => indexed(rows, None),
            Self::GatherDict { codes, rows: None } => indexed(codes, None),
            Self::GatherDict {
                codes,
                rows: Some(rows),
            } => indexed(rows, Some(codes)),
        }
    }
}

#[inline]
unsafe fn read_bitmap(bits: *const u64, slice: TileSlice<'_>, mask: u64) -> u64 {
    if let Some(indices) = slice.sel {
        let mut word = 0;
        let mut active = mask;
        while active != 0 {
            let lane = active.trailing_zeros() as usize;
            let row = indices[slice.base_idx + lane] as usize;
            // SAFETY: Each selected row is in the original bitmap domain.
            let w = unsafe { *bits.add(row >> 6) };
            word |= ((w >> (row & 63)) & 1) << lane;
            active &= active - 1;
        }
        word
    } else {
        debug_assert!(slice.base_idx.is_multiple_of(TILE_LANES));
        // SAFETY: Dense tiles start at aligned bitmap words.
        unsafe { *bits.add(slice.base_idx >> 6) & mask }
    }
}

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
    let dst_hi = &mut regs.hi;
    let dst_valid = &mut regs.valid[dst_reg];
    let dst_dec64_bound = &mut regs.dec64_bound[dst_reg];
    let known_dec64 = (batch_dec64_bound as i64) >= 0;
    let TileSlice {
        tile_len,
        active_mask,
        ..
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
                    dst_hi[dst_reg][..tile_len].fill(hi);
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

    let vmask = if span.valid_bits.is_null() {
        full_mask
    } else {
        // SAFETY: The span bitmap covers every source row.
        unsafe { read_bitmap(span.valid_bits, slice, full_mask) }
    };
    *dst_valid = vmask;

    if kind == ColumnKind::Bool {
        // SAFETY: Bool spans are flat bitmaps, including decoded dictionaries.
        dst_lo[0] = unsafe { read_bitmap(span.data.cast(), slice, vmask) };
        return;
    }

    // SAFETY: Caller guarantees that the tile belongs to this span.
    let op = unsafe { BatchLoad::bind(span, slice) };
    let data = if span.is_dictionary() {
        span.aux
    } else {
        span.data
    };
    macro_rules! load_typed {
        ($src_ty:ty, |$v:ident| $conv_lo:expr) => {{
            let src = data.cast::<$src_ty>();
            op.read(tile_len, vmask, |lane, row| {
                // SAFETY: BatchLoad resolves an in-bounds row of the checked
                // physical type. Flat null slots contain initialized values.
                let $v = unsafe { *src.add(row) };
                dst_lo[lane] = $conv_lo;
            });
        }};
    }
    match (kind, ty) {
        (ColumnKind::Int8, LaneType::I64) => load_typed!(i8, |v| v as u64),
        (ColumnKind::Int16, LaneType::I64) => load_typed!(i16, |v| v as u64),
        (ColumnKind::Int32 | ColumnKind::Date32, LaneType::I64) => load_typed!(i32, |v| v as u64),
        (
            ColumnKind::Int64 | ColumnKind::TimestampMicros | ColumnKind::Decimal64,
            LaneType::I64,
        )
        | (ColumnKind::UInt64, LaneType::U64)
        | (ColumnKind::Float64, LaneType::F64) => {
            if let BatchLoad::LoadBatchSeq(base) = op {
                let n = if tile_len == TILE_LANES {
                    TILE_LANES
                } else {
                    tile_len
                };
                // SAFETY: The source span covers the dense tile and cannot
                // alias the register file.
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        data.cast::<u64>().add(base),
                        dst_lo.as_mut_ptr(),
                        n,
                    );
                }
            } else {
                load_typed!(u64, |v| v);
            }
        }
        (ColumnKind::UInt8, LaneType::U64) => load_typed!(u8, |v| u64::from(v)),
        (ColumnKind::UInt16, LaneType::U64) => load_typed!(u16, |v| u64::from(v)),
        (ColumnKind::UInt32, LaneType::U64) => load_typed!(u32, |v| u64::from(v)),
        (ColumnKind::Float32, LaneType::F64) => load_typed!(f32, |v| (v as f64).to_bits()),
        (ColumnKind::Decimal128, LaneType::I64) => load_typed!(i128, |v| v as u64),
        // Binding already checked the column's maximum absolute value.
        // For a full tile only the low word needs to cross the source boundary.
        (ColumnKind::Decimal64 | ColumnKind::Int64 | ColumnKind::Decimal128, LaneType::Wide128)
            if known_dec64 && vmask == tile_mask =>
        {
            if kind == ColumnKind::Decimal128 {
                load_typed!(i128, |v| v as u64);
            } else {
                load_typed!(i64, |v| v as u64);
            }
            *dst_dec64_bound = batch_dec64_bound;
        }
        (ColumnKind::Decimal64 | ColumnKind::Int64 | ColumnKind::Decimal128, LaneType::Wide128) => {
            // Invalid lanes must not widen an otherwise narrow decimal tile.
            let all_valid = vmask == tile_mask;
            if !all_valid {
                dst_lo[..tile_len].fill(0);
            }
            let mut wide = 0;
            let mut mag = 0;
            let is_128 = kind == ColumnKind::Decimal128;
            op.read(tile_len, vmask, |i, row| {
                if !all_valid && (vmask >> i) & 1 == 0 {
                    return;
                }
                // SAFETY: The column kind determines the width. BatchLoad
                // resolves an in-bounds index into data or dictionary values.
                let value = unsafe {
                    if is_128 {
                        *data.cast::<i128>().add(row)
                    } else {
                        i128::from(*data.cast::<i64>().add(row))
                    }
                };
                let lo = value as i64;
                dst_lo[i] = lo as u64;
                if !known_dec64 {
                    if is_128 {
                        wide |= ((value >> 64) as i64 ^ (lo >> 63)) as u64;
                    }
                    mag |= lo.unsigned_abs();
                }
            });
            if known_dec64 {
                *dst_dec64_bound = batch_dec64_bound;
            } else if wide == 0 && (mag as i64) >= 0 {
                *dst_dec64_bound = mag;
            } else {
                let hi = &mut dst_hi[dst_reg][..tile_len];
                if !all_valid {
                    hi.fill(0);
                }
                op.read(tile_len, vmask, |i, row| {
                    if all_valid || (vmask >> i) & 1 != 0 {
                        hi[i] = if is_128 {
                            // SAFETY: Same address mode as the low half above.
                            (unsafe { *data.cast::<i128>().add(row) } >> 64) as i64
                        } else {
                            (dst_lo[i] as i64) >> 63
                        };
                    }
                });
                *dst_dec64_bound = WIDE_DEC64_BOUND;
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
