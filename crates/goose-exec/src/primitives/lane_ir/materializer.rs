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

//! Batch-level output materializers for 64-lane [`crate::primitives::lane_ir::LaneProgram`]
//! projection slots (both fixed-width and non-fixed `LaneType::Vector` columns).

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::AlignedBuffer;
use goose_vector::BinaryViewBuilder;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::StringViewBuilder;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;
use goose_vector::eval_memory::EvalScratchGuard;

use crate::error::ExecError;
use crate::primitives::lane_ir::LaneLowerer;
use crate::primitives::lane_ir::Reg;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::operators::TileRegView;
use crate::primitives::lane_ir::vec_materializer::VecMaterializer;
use crate::primitives::span::Wide128;

pub(crate) fn supports_lane_materialization(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Date32
            | DataType::TimestampMicros
            | DataType::Decimal(1..=38, _)
            | DataType::Utf8
            | DataType::Binary
            | DataType::Variant
            | DataType::Null
    )
}

#[derive(Clone, Debug)]
pub(crate) struct LaneOutSpec {
    pub(crate) reg: Reg,
    pub(crate) data_type: DataType,
}

#[inline]
pub(crate) fn lane_output_est_bytes(specs: &[LaneOutSpec], max_rows: usize) -> usize {
    let bitmap = FlatVector::values_buffer_bytes(&DataType::Boolean, max_rows);
    specs.iter().fold(0usize, |total, spec| {
        if LaneLowerer::lane_type_of(&spec.data_type).is_none() {
            // Non-fixed outputs (`VecMaterializer`) self-meter into `eval_memory`.
            return total;
        }
        total
            .saturating_add(FlatVector::values_buffer_bytes(&spec.data_type, max_rows))
            .saturating_add(bitmap)
    })
}

#[inline(always)]
fn write_lanes<T: Copy + Default + Send + Sync + 'static>(
    vals: &mut MutableBuffer<T>,
    lanes: &[u8],
    f: impl Fn(usize) -> T,
) {
    let cnt = lanes.len();
    vals.reserve(cnt);
    let old_len = vals.len();
    let spare = &mut vals.spare_capacity_mut()[..cnt];
    for (dst, &lane) in spare.iter_mut().zip(lanes.iter()) {
        debug_assert!(usize::from(lane) < TILE_LANES);
        dst.write(f(usize::from(lane) & (TILE_LANES - 1)));
    }
    // SAFETY: `cnt` elements starting at `old_len` were just initialized above.
    unsafe { vals.set_len(old_len + cnt) };
}

/// Sparse filters can leave a large backing allocation behind a tiny result.
/// Keep the admitted buffer if a tighter copy would exceed the memory limit.
fn freeze_output<T: Copy + Default + Send + Sync + 'static>(
    values: MutableBuffer<T>,
) -> exn::Result<AlignedBuffer<T>, ExecError> {
    if values.len().saturating_mul(4) >= values.capacity() {
        return Ok(values.freeze());
    }
    let bytes = MutableBuffer::<T>::allocation_bytes_for_capacity(values.len());
    if bytes == MutableBuffer::<T>::allocation_bytes_for_capacity(values.capacity()) {
        return Ok(values.freeze());
    }
    let mut copy = EvalScratchGuard::default();
    match copy
        .try_reserve_total(bytes)
        .map_err(ExecError::from_vector)
    {
        Ok(()) => {
            let packed = AlignedBuffer::from_slice(values.as_slice());
            drop(values);
            Ok(packed)
        }
        Err(err) if err.code == goose_ir::ErrorCode::MemoryLimitExceeded => Ok(values.freeze()),
        Err(err) => Err(err),
    }
}

fn grow_buf_exact<T: Copy + Default + Send + Sync + 'static>(
    buf: &mut MutableBuffer<T>,
    new_cap: usize,
) {
    let mut next = MutableBuffer::<T>::with_capacity(new_cap);
    next.extend_from_slice(buf.as_slice());
    *buf = next;
}

fn grow_words_exact(buf: &mut MutableBuffer<u64>, new_words: usize) {
    let mut next = MutableBuffer::<u64>::zeroed(new_words);
    let n = buf.len().min(new_words);
    next.as_mut_slice()[..n].copy_from_slice(&buf.as_slice()[..n]);
    *buf = next;
}

enum LaneOutBuf {
    Boolean(MutableBuffer<u64>),

    Int8(MutableBuffer<i8>),
    Int16(MutableBuffer<i16>),
    Int32(MutableBuffer<i32>),
    Int64(MutableBuffer<i64>),

    UInt8(MutableBuffer<u8>),
    UInt16(MutableBuffer<u16>),
    UInt32(MutableBuffer<u32>),
    UInt64(MutableBuffer<u64>),

    Float32(MutableBuffer<f32>),
    Float64(MutableBuffer<f64>),

    Date32(MutableBuffer<i32>),
    TimestampMicros(MutableBuffer<i64>),
    Decimal128 {
        values: MutableBuffer<i128>,
        precision: u8,
        scale: i8,
    },
    Vec(Box<VecMaterializer>),
}

/// Unified typed output buffer supporting dense full-batch projection, sparse scatter projection,
/// and compacted surviving-lane append for fused filtered projections.
pub(crate) struct LaneMaterializer {
    buf: LaneOutBuf,
    /// Lazily allocated only when at least one active lane produces NULL.
    valid: Option<MutableBuffer<u64>>,
    cap: usize,
    max_words: usize,
    reserved_bytes: usize,
}

impl LaneMaterializer {
    /// Pre-size fixed-width output buffers before sparse random-index writes.
    /// `VecMaterializer` appends strictly-ascending sparse indices on demand.
    pub(crate) fn pad_sparse_init(&mut self, rows: usize, has_gaps: bool) {
        if matches!(self.buf, LaneOutBuf::Vec(_)) {
            return;
        }
        if has_gaps && self.valid.is_none() {
            self.valid = Some(MutableBuffer::<u64>::zeroed(self.max_words));
        }
        self.pad_to(rows);
    }

    /// Initialize holes in an output that preserves the input row positions, marking the
    /// skipped range `out_pos..rows` as NULL in the validity bitmap.
    pub(crate) fn pad_to_masked(&mut self, out_pos: usize, rows: usize) {
        if !matches!(self.buf, LaneOutBuf::Vec(_)) && rows > out_pos && self.valid.is_none() {
            let mut buf = MutableBuffer::<u64>::zeroed(self.max_words);
            let slice = buf.as_mut_slice();
            let full_words = out_pos >> 6;
            let rem_bits = out_pos & 63;
            slice[..full_words].fill(u64::MAX);
            if rem_bits != 0 {
                slice[full_words] = (1u64 << rem_bits) - 1;
            }
            self.valid = Some(buf);
        }
        self.pad_to(rows);
    }

    /// Initialize holes in an output that preserves the input row positions.
    /// Dense and filtered projections append their results directly instead.
    pub(crate) fn pad_to(&mut self, rows: usize) {
        match &mut self.buf {
            LaneOutBuf::Boolean(_) => {} // Bitmap storage is initialized up front.
            LaneOutBuf::Int8(v) => v.resize(rows, 0),
            LaneOutBuf::Int16(v) => v.resize(rows, 0),
            LaneOutBuf::Int32(v) | LaneOutBuf::Date32(v) => v.resize(rows, 0),
            LaneOutBuf::Int64(v) | LaneOutBuf::TimestampMicros(v) => v.resize(rows, 0),
            LaneOutBuf::UInt8(v) => v.resize(rows, 0),
            LaneOutBuf::UInt16(v) => v.resize(rows, 0),
            LaneOutBuf::UInt32(v) => v.resize(rows, 0),
            LaneOutBuf::UInt64(v) => v.resize(rows, 0),
            LaneOutBuf::Float32(v) => v.resize(rows, 0.0),
            LaneOutBuf::Float64(v) => v.resize(rows, 0.0),
            LaneOutBuf::Decimal128 { values, .. } => values.resize(rows, 0),
            LaneOutBuf::Vec(v) => v.pad_to(rows),
        }
    }

    pub(crate) fn try_with_capacity(dt: &DataType, cap: usize) -> exn::Result<Self, ExecError> {
        let max_words = cap.div_ceil(TILE_LANES);
        let buf = match *dt {
            DataType::Boolean => LaneOutBuf::Boolean(MutableBuffer::<u64>::zeroed(max_words)),
            DataType::Int8 => LaneOutBuf::Int8(MutableBuffer::<i8>::with_capacity(cap)),
            DataType::Int16 => LaneOutBuf::Int16(MutableBuffer::<i16>::with_capacity(cap)),
            DataType::Int32 => LaneOutBuf::Int32(MutableBuffer::<i32>::with_capacity(cap)),
            DataType::Int64 => LaneOutBuf::Int64(MutableBuffer::<i64>::with_capacity(cap)),
            DataType::UInt8 => LaneOutBuf::UInt8(MutableBuffer::<u8>::with_capacity(cap)),
            DataType::UInt16 => LaneOutBuf::UInt16(MutableBuffer::<u16>::with_capacity(cap)),
            DataType::UInt32 => LaneOutBuf::UInt32(MutableBuffer::<u32>::with_capacity(cap)),
            DataType::UInt64 => LaneOutBuf::UInt64(MutableBuffer::<u64>::with_capacity(cap)),
            DataType::Float32 => LaneOutBuf::Float32(MutableBuffer::<f32>::with_capacity(cap)),
            DataType::Float64 => LaneOutBuf::Float64(MutableBuffer::<f64>::with_capacity(cap)),
            DataType::Date32 => LaneOutBuf::Date32(MutableBuffer::<i32>::with_capacity(cap)),
            DataType::TimestampMicros => {
                LaneOutBuf::TimestampMicros(MutableBuffer::<i64>::with_capacity(cap))
            }
            DataType::Decimal(precision, scale) => LaneOutBuf::Decimal128 {
                values: MutableBuffer::<i128>::with_capacity(cap),
                precision,
                scale,
            },
            DataType::Utf8 | DataType::Binary | DataType::Variant | DataType::Null => {
                LaneOutBuf::Vec(Box::new(VecMaterializer::try_with_capacity(dt, cap)?))
            }
            _ => unreachable!("checked by supports_lane_materialization"),
        };
        Ok(Self {
            buf,
            valid: None,
            cap,
            max_words,
            reserved_bytes: 0,
        })
    }

    #[inline]
    pub(crate) fn fixed_value_bytes(dt: &DataType, cap: usize) -> usize {
        if LaneLowerer::lane_type_of(dt).is_some() {
            FlatVector::values_buffer_bytes(dt, cap)
        } else {
            0
        }
    }

    #[inline]
    pub(crate) fn set_reserved_bytes(&mut self, bytes: usize) {
        self.reserved_bytes = bytes;
    }

    #[inline]
    pub(crate) fn is_all_null(&self, len: usize) -> bool {
        if matches!(self.buf, LaneOutBuf::Vec(_)) || len == 0 {
            return false;
        }
        let words = len.div_ceil(TILE_LANES);
        self.valid
            .as_ref()
            .is_some_and(|v| v.as_slice()[..words].iter().all(|&w| w == 0))
    }

    /// Actual retained backing allocation bytes for fixed-width buffers (`0` for `VecMaterializer`,
    /// which self-meters into `eval_memory`, and `0` when an all-NULL output collapses to a
    /// constant NULL vector).
    #[inline]
    pub(crate) fn fixed_retained_bytes(
        &self,
        dt: &DataType,
        len: usize,
        non_null_inactive: Option<bool>,
    ) -> usize {
        if matches!(self.buf, LaneOutBuf::Vec(_)) {
            return 0;
        }
        if non_null_inactive.is_some() {
            return Self::fixed_value_bytes(dt, len);
        }
        if self.is_all_null(len) {
            return 0;
        }
        let mut bytes = Self::fixed_value_bytes(dt, len);
        if self.valid.is_some() {
            bytes = bytes.saturating_add(MutableBuffer::<u64>::allocation_bytes_for_capacity(
                len.div_ceil(TILE_LANES),
            ));
        }
        bytes
    }

    fn grow_buf_to(&mut self, new_cap: usize) {
        let new_words = new_cap.div_ceil(TILE_LANES);
        match &mut self.buf {
            LaneOutBuf::Boolean(w) => grow_words_exact(w, new_words),
            LaneOutBuf::Int8(v) => grow_buf_exact(v, new_cap),
            LaneOutBuf::Int16(v) => grow_buf_exact(v, new_cap),
            LaneOutBuf::Int32(v) | LaneOutBuf::Date32(v) => grow_buf_exact(v, new_cap),
            LaneOutBuf::Int64(v) | LaneOutBuf::TimestampMicros(v) => grow_buf_exact(v, new_cap),
            LaneOutBuf::UInt8(v) => grow_buf_exact(v, new_cap),
            LaneOutBuf::UInt16(v) => grow_buf_exact(v, new_cap),
            LaneOutBuf::UInt32(v) => grow_buf_exact(v, new_cap),
            LaneOutBuf::UInt64(v) => grow_buf_exact(v, new_cap),
            LaneOutBuf::Float32(v) => grow_buf_exact(v, new_cap),
            LaneOutBuf::Float64(v) => grow_buf_exact(v, new_cap),
            LaneOutBuf::Decimal128 { values, .. } => grow_buf_exact(values, new_cap),
            LaneOutBuf::Vec(_) => {}
        }
        if let Some(valid) = &mut self.valid {
            grow_words_exact(valid, new_words);
        }
        self.cap = new_cap;
        self.max_words = new_words;
    }

    /// Incrementally admits and grows fixed-width storage and lazy validity bitmaps for
    /// compacted filtered projections without over-reserving for dead rows.
    #[inline]
    pub(crate) fn ensure_append_metered(
        &mut self,
        dt: &DataType,
        needed: usize,
        max_possible: usize,
        needs_valid: bool,
        scratch: &mut EvalScratchGuard,
    ) -> exn::Result<(), ExecError> {
        if matches!(self.buf, LaneOutBuf::Vec(_))
            || (needed <= self.cap && (self.valid.is_some() || !needs_valid))
        {
            return Ok(());
        }
        let will_have_valid = self.valid.is_some() || needs_valid;
        let bytes_for = |c: usize| {
            let valid_bytes = if will_have_valid {
                MutableBuffer::<u64>::allocation_bytes_for_capacity(c.div_ceil(TILE_LANES))
            } else {
                0
            };
            Self::fixed_value_bytes(dt, c).saturating_add(valid_bytes)
        };
        let mut target_cap = if needed > self.cap {
            self.cap.saturating_mul(2).max(needed).min(max_possible)
        } else {
            self.cap
        };
        let mut target_bytes = bytes_for(target_cap);
        let delta = target_bytes.saturating_sub(self.reserved_bytes);
        if let Err(err) = scratch
            .try_reserve_additional(delta)
            .map_err(ExecError::from_vector)
        {
            if err.code == goose_ir::ErrorCode::MemoryLimitExceeded && target_cap > needed {
                target_cap = needed;
                target_bytes = bytes_for(target_cap);
                let exact_delta = target_bytes.saturating_sub(self.reserved_bytes);
                scratch
                    .try_reserve_additional(exact_delta)
                    .map_err(ExecError::from_vector)?;
            } else {
                return Err(err);
            }
        }
        self.reserved_bytes = target_bytes;
        if target_cap > self.cap {
            self.grow_buf_to(target_cap);
        }
        Ok(())
    }

    /// Append the indicated lanes (all 64 for `None`). The mask controls validity.
    /// A standalone projection preserves inactive positions, a filtered one omits them.
    #[inline]
    pub(crate) fn append_tile(
        &mut self,
        out_pos: usize,
        mask: u64,
        lanes: Option<&[u8]>,
        tile: TileRegView<'_>,
        reg: Reg,
    ) -> exn::Result<(), ExecError> {
        if let LaneOutBuf::Vec(v) = &mut self.buf {
            return v.append_tile(out_pos, mask, lanes, tile, reg);
        }
        let reg = reg.0 as usize;
        let regs = tile.regs;
        let src_lo = &regs.lo[reg];
        let vmask = regs.valid[reg] & mask;
        let full_64 = lanes.is_none();
        let all_appended_valid =
            (vmask.count_ones() as usize) == lanes.map_or(TILE_LANES, <[u8]>::len);

        if self.valid.is_some() || !all_appended_valid {
            let valid = self.valid.get_or_insert_with(|| {
                let mut buf = MutableBuffer::<u64>::zeroed(self.max_words);
                let slice = buf.as_mut_slice();
                let full_words = out_pos >> 6;
                let rem_bits = out_pos & 63;
                slice[..full_words].fill(u64::MAX);
                if rem_bits != 0 {
                    slice[full_words] = (1u64 << rem_bits) - 1;
                }
                buf
            });
            let valid_slice = valid.as_mut_slice();
            if full_64 && (out_pos & 63) == 0 {
                valid_slice[out_pos >> 6] = vmask;
            } else if let Some(active_lanes) = lanes {
                for (dst_i, &lane) in (out_pos..).zip(active_lanes.iter()) {
                    if (vmask >> lane) & 1 != 0 {
                        valid_slice[dst_i >> 6] |= 1u64 << (dst_i & 63);
                    }
                }
            } else {
                for (dst_i, lane) in (out_pos..).zip(0..TILE_LANES) {
                    if (vmask >> lane) & 1 != 0 {
                        valid_slice[dst_i >> 6] |= 1u64 << (dst_i & 63);
                    }
                }
            }
        }

        match &mut self.buf {
            LaneOutBuf::Boolean(words) => {
                let bmask = src_lo[0] & vmask;
                let dst_words = words.as_mut_slice();
                if full_64 && (out_pos & 63) == 0 {
                    dst_words[out_pos >> 6] = bmask;
                } else if let Some(active_lanes) = lanes {
                    for (dst_i, &lane) in (out_pos..).zip(active_lanes.iter()) {
                        if (bmask >> lane) & 1 != 0 {
                            dst_words[dst_i >> 6] |= 1u64 << (dst_i & 63);
                        }
                    }
                } else {
                    for (dst_i, lane) in (out_pos..).zip(0..TILE_LANES) {
                        if (bmask >> lane) & 1 != 0 {
                            dst_words[dst_i >> 6] |= 1u64 << (dst_i & 63);
                        }
                    }
                }
            }
            LaneOutBuf::Int8(vals) => match lanes {
                None => vals.extend_exact(src_lo.iter().map(|&v| v as i8)),
                Some(ls) => write_lanes(vals, ls, |i| src_lo[i] as i8),
            },
            LaneOutBuf::Int16(vals) => match lanes {
                None => vals.extend_exact(src_lo.iter().map(|&v| v as i16)),
                Some(ls) => write_lanes(vals, ls, |i| src_lo[i] as i16),
            },
            LaneOutBuf::Int32(vals) | LaneOutBuf::Date32(vals) => match lanes {
                None => vals.extend_exact(src_lo.iter().map(|&v| v as i32)),
                Some(ls) => write_lanes(vals, ls, |i| src_lo[i] as i32),
            },
            LaneOutBuf::Int64(vals) | LaneOutBuf::TimestampMicros(vals) => match lanes {
                None => vals.extend_exact(src_lo.iter().map(|&v| v as i64)),
                Some(ls) => write_lanes(vals, ls, |i| src_lo[i] as i64),
            },
            LaneOutBuf::UInt8(vals) => match lanes {
                None => vals.extend_exact(src_lo.iter().map(|&v| v as u8)),
                Some(ls) => write_lanes(vals, ls, |i| src_lo[i] as u8),
            },
            LaneOutBuf::UInt16(vals) => match lanes {
                None => vals.extend_exact(src_lo.iter().map(|&v| v as u16)),
                Some(ls) => write_lanes(vals, ls, |i| src_lo[i] as u16),
            },
            LaneOutBuf::UInt32(vals) => match lanes {
                None => vals.extend_exact(src_lo.iter().map(|&v| v as u32)),
                Some(ls) => write_lanes(vals, ls, |i| src_lo[i] as u32),
            },
            LaneOutBuf::UInt64(vals) => match lanes {
                None => vals.extend_from_slice(src_lo),
                Some(ls) => write_lanes(vals, ls, |i| src_lo[i]),
            },
            LaneOutBuf::Float32(vals) => match lanes {
                None => vals.extend_exact(src_lo.iter().map(|&v| f64::from_bits(v) as f32)),
                Some(ls) => write_lanes(vals, ls, |i| f64::from_bits(src_lo[i]) as f32),
            },
            LaneOutBuf::Float64(vals) => match lanes {
                None => vals.extend_exact(src_lo.iter().map(|&v| f64::from_bits(v))),
                Some(ls) => write_lanes(vals, ls, |i| f64::from_bits(src_lo[i])),
            },
            LaneOutBuf::Decimal128 { values, .. } => {
                if regs.is_dec64(reg) {
                    match lanes {
                        None => values.extend_exact(src_lo.iter().map(|&lo| i128::from(lo as i64))),
                        Some(ls) => write_lanes(values, ls, |i| i128::from(src_lo[i] as i64)),
                    }
                } else {
                    match lanes {
                        None => values.extend_exact(
                            src_lo
                                .iter()
                                .zip(regs.hi[reg].iter())
                                .map(|(&lo, &hi)| Wide128 { lo, hi }.to_i128()),
                        ),
                        Some(ls) => write_lanes(values, ls, |i| {
                            Wide128 {
                                lo: src_lo[i],
                                hi: regs.hi[reg][i],
                            }
                            .to_i128()
                        }),
                    }
                }
            }
            LaneOutBuf::Vec(_) => unreachable!("handled above"),
        }
        Ok(())
    }

    #[inline]
    pub(crate) fn write_sparse_tile(
        &mut self,
        sel_indices: &[u32],
        base: usize,
        tile_len: usize,
        full_mask: u64,
        tile: TileRegView<'_>,
        reg: Reg,
    ) -> exn::Result<(), ExecError> {
        if let LaneOutBuf::Vec(v) = &mut self.buf {
            return v.write_sparse_tile(&sel_indices[base..base + tile_len], full_mask, tile, reg);
        }
        let reg = reg.0 as usize;
        let regs = tile.regs;
        let src_lo = &regs.lo[reg];
        let masked_valid = regs.valid[reg] & full_mask;
        if self.valid.is_some() || masked_valid != full_mask {
            let valid = self.valid.get_or_insert_with(|| {
                let mut buf = MutableBuffer::<u64>::zeroed(self.max_words);
                let s = buf.as_mut_slice();
                for &prev_row in &sel_indices[..base] {
                    let row = prev_row as usize;
                    s[row >> 6] |= 1u64 << (row & 63);
                }
                buf
            });
            let valid_slice = valid.as_mut_slice();
            let mut m = masked_valid;
            while m != 0 {
                let tz = m.trailing_zeros() as usize;
                let row = sel_indices[base + tz] as usize;
                valid_slice[row >> 6] |= 1u64 << (row & 63);
                m &= m - 1;
            }
        }
        match &mut self.buf {
            LaneOutBuf::Boolean(words) => {
                let mut m = src_lo[0] & masked_valid;
                let dst = words.as_mut_slice();
                while m != 0 {
                    let tz = m.trailing_zeros() as usize;
                    let row = sel_indices[base + tz] as usize;
                    dst[row >> 6] |= 1u64 << (row & 63);
                    m &= m - 1;
                }
            }
            LaneOutBuf::Int8(vals) => {
                let dst = vals.as_mut_slice();
                for i in 0..tile_len {
                    dst[sel_indices[base + i] as usize] = src_lo[i] as i8;
                }
            }
            LaneOutBuf::Int16(vals) => {
                let dst = vals.as_mut_slice();
                for i in 0..tile_len {
                    dst[sel_indices[base + i] as usize] = src_lo[i] as i16;
                }
            }
            LaneOutBuf::Int32(vals) | LaneOutBuf::Date32(vals) => {
                let dst = vals.as_mut_slice();
                for i in 0..tile_len {
                    dst[sel_indices[base + i] as usize] = src_lo[i] as i32;
                }
            }
            LaneOutBuf::Int64(vals) | LaneOutBuf::TimestampMicros(vals) => {
                let dst = vals.as_mut_slice();
                for i in 0..tile_len {
                    dst[sel_indices[base + i] as usize] = src_lo[i] as i64;
                }
            }
            LaneOutBuf::UInt8(vals) => {
                let dst = vals.as_mut_slice();
                for i in 0..tile_len {
                    dst[sel_indices[base + i] as usize] = src_lo[i] as u8;
                }
            }
            LaneOutBuf::UInt16(vals) => {
                let dst = vals.as_mut_slice();
                for i in 0..tile_len {
                    dst[sel_indices[base + i] as usize] = src_lo[i] as u16;
                }
            }
            LaneOutBuf::UInt32(vals) => {
                let dst = vals.as_mut_slice();
                for i in 0..tile_len {
                    dst[sel_indices[base + i] as usize] = src_lo[i] as u32;
                }
            }
            LaneOutBuf::UInt64(vals) => {
                let dst = vals.as_mut_slice();
                for i in 0..tile_len {
                    dst[sel_indices[base + i] as usize] = src_lo[i];
                }
            }
            LaneOutBuf::Float32(vals) => {
                let dst = vals.as_mut_slice();
                for i in 0..tile_len {
                    dst[sel_indices[base + i] as usize] = f64::from_bits(src_lo[i]) as f32;
                }
            }
            LaneOutBuf::Float64(vals) => {
                let dst = vals.as_mut_slice();
                for i in 0..tile_len {
                    dst[sel_indices[base + i] as usize] = f64::from_bits(src_lo[i]);
                }
            }
            LaneOutBuf::Decimal128 { values, .. } => {
                let dst = values.as_mut_slice();
                if regs.is_dec64(reg) {
                    for i in 0..tile_len {
                        dst[sel_indices[base + i] as usize] = i128::from(src_lo[i] as i64);
                    }
                } else {
                    for i in 0..tile_len {
                        dst[sel_indices[base + i] as usize] = Wide128 {
                            lo: src_lo[i],
                            hi: regs.hi[reg][i],
                        }
                        .to_i128();
                    }
                }
            }
            LaneOutBuf::Vec(_) => unreachable!("handled above"),
        }
        Ok(())
    }

    pub(crate) fn into_vector_with_inactive(
        self,
        len: usize,
        dt: &DataType,
        non_null_inactive: Option<bool>,
    ) -> exn::Result<Vector, ExecError> {
        if let Some(inactive_val) = non_null_inactive
            && let LaneOutBuf::Boolean(mut words) = self.buf
        {
            let words_needed = len.div_ceil(64);
            words.resize(words_needed, 0);
            if let Some(mut valid) = self.valid {
                valid.resize(words_needed, 0);
                let dst = words.as_mut_slice();
                let v = valid.as_slice();
                if inactive_val {
                    for (d, &vw) in dst.iter_mut().zip(v) {
                        *d |= !vw;
                    }
                    if !len.is_multiple_of(64)
                        && let Some(last) = dst.last_mut()
                    {
                        *last &= (1u64 << (len % 64)) - 1;
                    }
                } else {
                    for (d, &vw) in dst.iter_mut().zip(v) {
                        *d &= vw;
                    }
                }
            }
            return Ok(Vector::Flat(FlatVector::Boolean {
                values: Bitmap::from_raw_words(freeze_output(words)?, len),
                nulls: None,
            }));
        }
        if self.is_all_null(len) {
            return Ok(Vector::new_null(dt.clone(), len));
        }
        self.into_vector(len)
    }

    pub(crate) fn into_vector(self, len: usize) -> exn::Result<Vector, ExecError> {
        if let LaneOutBuf::Vec(v) = self.buf {
            return v.into_vector(len);
        }
        let words_needed = len.div_ceil(64);
        let nulls = if let Some(mut valid) = self.valid {
            valid.resize(words_needed, 0);
            Some(Bitmap::from_raw_words(freeze_output(valid)?, len))
        } else {
            None
        };
        let flat = match self.buf {
            LaneOutBuf::Boolean(mut words) => {
                words.resize(words_needed, 0);
                FlatVector::Boolean {
                    values: Bitmap::from_raw_words(freeze_output(words)?, len),
                    nulls,
                }
            }
            LaneOutBuf::Int8(values) => FlatVector::Int8 {
                values: freeze_output(values)?,
                nulls,
            },
            LaneOutBuf::Int16(values) => FlatVector::Int16 {
                values: freeze_output(values)?,
                nulls,
            },
            LaneOutBuf::Int32(values) => FlatVector::Int32 {
                values: freeze_output(values)?,
                nulls,
            },
            LaneOutBuf::Int64(values) => FlatVector::Int64 {
                values: freeze_output(values)?,
                nulls,
            },
            LaneOutBuf::UInt8(values) => FlatVector::UInt8 {
                values: freeze_output(values)?,
                nulls,
            },
            LaneOutBuf::UInt16(values) => FlatVector::UInt16 {
                values: freeze_output(values)?,
                nulls,
            },
            LaneOutBuf::UInt32(values) => FlatVector::UInt32 {
                values: freeze_output(values)?,
                nulls,
            },
            LaneOutBuf::UInt64(values) => FlatVector::UInt64 {
                values: freeze_output(values)?,
                nulls,
            },
            LaneOutBuf::Float32(values) => FlatVector::Float32 {
                values: freeze_output(values)?,
                nulls,
            },
            LaneOutBuf::Float64(values) => FlatVector::Float64 {
                values: freeze_output(values)?,
                nulls,
            },
            LaneOutBuf::Date32(values) => FlatVector::Date32 {
                values: freeze_output(values)?,
                nulls,
            },
            LaneOutBuf::TimestampMicros(values) => FlatVector::TimestampMicros {
                values: freeze_output(values)?,
                nulls,
            },
            LaneOutBuf::Decimal128 {
                values,
                precision,
                scale,
            } => FlatVector::Decimal128 {
                values: freeze_output(values)?,
                precision,
                scale,
                nulls,
            },
            LaneOutBuf::Vec(_) => unreachable!("handled above"),
        };
        Ok(Vector::Flat(flat))
    }
}

/// Widens a narrow `Int64`-backed decimal column into its logical `Decimal128` representation.
pub(crate) fn widen_column(input: &Vector, ty: &DataType) -> exn::Result<Vector, ExecError> {
    let mut output = EvalScratchGuard::default();
    let widened = project_column(
        input,
        ty,
        None,
        &mut EvalScratchGuard::default(),
        &mut output,
    )?;
    output.transfer_to_scope();
    Ok(widened)
}

/// A pass-through output can borrow the input, gather it, or widen narrow
/// coefficients. Both reservations stay reversible until all outputs succeed.
pub(crate) fn project_column(
    input: &Vector,
    ty: &DataType,
    selected: Option<&[u32]>,
    gathered: &mut EvalScratchGuard,
    widened: &mut EvalScratchGuard,
) -> exn::Result<Vector, ExecError> {
    let rows = selected.map_or(input.len(), <[u32]>::len);
    let gather_bytes = selected.map_or(0, |_| input.gather_buffer_bytes(rows));
    if let DataType::Decimal(precision, scale) = *ty {
        let row = |i: usize| selected.map_or(i, |indices| indices[i] as usize);
        let widened_bytes = |rows, validity: bool| {
            let mut bytes = MutableBuffer::<i128>::allocation_bytes_for_capacity(rows);
            if validity {
                bytes =
                    bytes.saturating_add(FlatVector::values_buffer_bytes(&DataType::Boolean, rows));
            }
            bytes
        };
        if let Vector::Flat(FlatVector::Int64 { values, nulls }) = input {
            // Gather directly into the final width, borrowing existing validity when dense.
            widened
                .try_reserve_additional(widened_bytes(rows, selected.is_some() && nulls.is_some()))
                .map_err(ExecError::from_vector)?;
            return Ok(Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_fn(rows, |i| i128::from(values[row(i)])),
                precision,
                scale,
                nulls: match selected {
                    Some(indices) => nulls.as_ref().map(|valid| valid.take(indices)),
                    None => nulls.clone(),
                },
            }));
        }
        if let Vector::Dictionary(d) = input
            && let FlatVector::Int64 { values, .. } = d.values.as_ref()
            // A dense dictionary can share validity. A gather needs fresh codes.
            && widened_bytes(rows, input.may_have_nulls())
                < widened_bytes(values.len(), false).saturating_add(gather_bytes)
        {
            let nullable = input.may_have_nulls();
            widened
                .try_reserve_additional(widened_bytes(rows, nullable))
                .map_err(ExecError::from_vector)?;
            let mut valid = nullable.then(|| MutableBitmap::new_all_set(rows));
            let values = AlignedBuffer::from_fn(rows, |i| {
                let src = row(i);
                // A NULL row can carry a sentinel code outside the dictionary.
                if let Some(mask) = &mut valid
                    && input.is_null(src)
                {
                    mask.unset(i);
                    return 0;
                }
                i128::from(values[d.indices[src] as usize])
            });
            return Ok(Vector::Flat(FlatVector::Decimal128 {
                values,
                precision,
                scale,
                nulls: valid.map(MutableBitmap::freeze),
            }));
        }
    }
    let column = if let Some(indices) = selected {
        gathered
            .try_reserve_additional(gather_bytes)
            .map_err(ExecError::from_vector)?;
        // Retaining consumers compact sparse payloads when they take ownership.
        input.take_shared(indices)
    } else {
        input.clone()
    };
    let DataType::Decimal(precision, scale) = *ty else {
        return Ok(column);
    };
    Ok(match &column {
        Vector::Constant(c) => match *c.value() {
            ScalarValue::Int64(v) => Vector::new_constant(
                ScalarValue::Decimal128(i128::from(v), precision, scale),
                c.len,
            ),
            ScalarValue::Null(DataType::Int64) => Vector::new_null(ty.clone(), c.len),
            _ => column,
        },
        Vector::Dictionary(d) if d.values.data_type() == DataType::Int64 => {
            let entries = project_column(&d.values.to_vector(), ty, None, gathered, widened)?;
            Vector::from_dictionary(d.indices.clone(), entries, d.nulls.clone())
                .map_err(ExecError::from_vector)?
        }
        _ => column,
    })
}

/// Scatters a guarded branch evaluated only on `rows` back into a `len`-row vector, optionally
/// filling `misses` with an `otherwise` scalar (used by `AggregateInputs` for `FILTER` /
/// conditional aggregates).
pub(crate) fn scatter_guarded_value(
    target: &DataType,
    len: usize,
    rows: Option<&[u32]>,
    otherwise: Option<(&ScalarValue, &[u32])>,
    eval: impl FnOnce() -> exn::Result<Vector, ExecError>,
) -> exn::Result<Vector, ExecError> {
    let cast_to_target = |v: Vector| -> exn::Result<Vector, ExecError> {
        if v.data_type() == *target {
            Ok(v)
        } else {
            goose_function::cast_vector(&v, target).map_err(ExecError::from_vector)
        }
    };
    let Some(rows) = rows else {
        return cast_to_target(eval()?);
    };
    let otherwise = otherwise
        .map(|(v, misses)| v.cast_to(target).map(|v| (v, misses)))
        .transpose()
        .map_err(ExecError::from)?;
    if rows.is_empty() {
        return Ok(match otherwise {
            Some((value, _)) => Vector::new_constant(value, len),
            None => Vector::new_null(target.clone(), len),
        });
    }
    let mark = goose_vector::eval_memory::held_bytes();
    let evaluated = cast_to_target(eval()?)?;
    let eval_bytes = goose_vector::eval_memory::held_bytes().saturating_sub(mark);

    if *target == DataType::Null {
        drop(evaluated);
        goose_vector::eval_memory::release_eval_bytes(eval_bytes);
        return Ok(Vector::new_null(DataType::Null, len));
    }

    let mut pos = vec![u32::MAX; len];
    for (src_idx, &dst_row) in rows.iter().enumerate() {
        pos[dst_row as usize] = src_idx as u32;
    }
    let miss_sentinel = u32::MAX - 1;
    let miss_val = if let Some((val, misses)) = otherwise {
        if !val.is_null() {
            for &dst_row in misses {
                pos[dst_row as usize] = miss_sentinel;
            }
            Some(val)
        } else {
            None
        }
    } else {
        None
    };

    let out = match target {
        DataType::Utf8 => {
            let mut b =
                StringViewBuilder::try_with_capacity(len).map_err(ExecError::from_vector)?;
            for &p in &pos {
                if p == u32::MAX {
                    b.append_null();
                } else if p == miss_sentinel {
                    match miss_val.as_ref() {
                        Some(ScalarValue::Utf8(s)) => {
                            b.try_append_str(s).map_err(ExecError::from_vector)?;
                        }
                        _ => b.append_null(),
                    }
                } else {
                    match evaluated.get_scalar(p as usize) {
                        ScalarValue::Utf8(s) => {
                            b.try_append_str(&s).map_err(ExecError::from_vector)?;
                        }
                        _ => b.append_null(),
                    }
                }
            }
            Vector::Flat(b.finish())
        }
        DataType::Binary => {
            let mut b =
                BinaryViewBuilder::try_with_capacity(len).map_err(ExecError::from_vector)?;
            for &p in &pos {
                if p == u32::MAX {
                    b.append_null();
                } else if p == miss_sentinel {
                    match miss_val.as_ref() {
                        Some(ScalarValue::Binary(bytes)) => {
                            b.try_append(bytes).map_err(ExecError::from_vector)?;
                        }
                        _ => b.append_null(),
                    }
                } else {
                    match evaluated.get_scalar(p as usize) {
                        ScalarValue::Binary(bytes) => {
                            b.try_append(&bytes).map_err(ExecError::from_vector)?;
                        }
                        _ => b.append_null(),
                    }
                }
            }
            Vector::Flat(b.finish())
        }
        DataType::Variant => {
            let mut b =
                VariantVectorBuilder::try_with_capacity(len).map_err(ExecError::from_vector)?;
            for &p in &pos {
                if p == u32::MAX {
                    b.append_null();
                } else if p == miss_sentinel {
                    match miss_val.as_ref() {
                        Some(ScalarValue::Variant(v)) => {
                            b.try_append_variant_bytes(v.as_bytes())
                                .map_err(ExecError::from_vector)?;
                        }
                        _ => b.append_null(),
                    }
                } else {
                    match evaluated.get_scalar(p as usize) {
                        ScalarValue::Variant(v) => {
                            b.try_append_variant_bytes(v.as_bytes())
                                .map_err(ExecError::from_vector)?;
                        }
                        _ => b.append_null(),
                    }
                }
            }
            Vector::Flat(b.try_finish().map_err(ExecError::from_vector)?)
        }
        _ => {
            let mut scratch = EvalScratchGuard::default();
            let bytes = FlatVector::values_buffer_bytes(target, len)
                .saturating_add(FlatVector::values_buffer_bytes(&DataType::Boolean, len));
            scratch
                .try_reserve_total(bytes)
                .map_err(ExecError::from_vector)?;
            let mut scalars = Vec::with_capacity(len);
            let null_sv = ScalarValue::Null(target.clone());
            for &p in &pos {
                if p == u32::MAX {
                    scalars.push(null_sv.clone());
                } else if p == miss_sentinel {
                    scalars.push(miss_val.clone().unwrap_or_else(|| null_sv.clone()));
                } else {
                    scalars.push(evaluated.get_scalar(p as usize));
                }
            }
            scratch.transfer_to_scope();
            Vector::from_scalars(target, &scalars).map_err(ExecError::from_vector)?
        }
    };
    drop(evaluated);
    goose_vector::eval_memory::release_eval_bytes(eval_bytes);
    Ok(out)
}
