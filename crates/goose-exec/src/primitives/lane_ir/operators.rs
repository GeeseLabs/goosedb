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

//! Standalone 64-lane `FilterOp` / `ProjectOp` evaluators and shared lane materialization
//! utilities reused by [`crate::primitives::fused_filter_project`].

use std::cell::RefCell;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::hash::TableMap;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use goose_vector::eval_memory::EvalScratchGuard;

use crate::error::ExecError;
use crate::expr_compile::CompiledProgram;
use crate::expr_compile::dag::DagBlock;
use crate::expr_compile::dag::Op;
use crate::expr_compile::filter::schedule;
use crate::expr_compile::widen_column;
use crate::primitives::lane_ir::LaneLowerer;
use crate::primitives::lane_ir::LaneProgram;
use crate::primitives::lane_ir::Reg;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::TileRegisterFile;
use crate::primitives::lane_ir::TileSlice;
use crate::primitives::lane_ir::eval_tile;
use crate::primitives::lane_ir::eval_tile_masked;
use crate::primitives::lane_ir::lower::LaneRegion;
use crate::primitives::lane_ir::tile_mask_for_len;
use crate::primitives::span::HostBatchView;
use crate::primitives::span::Wide128;

const MAX_REUSED_INDICES_CAP: usize = 65_536;

thread_local! {
    static LANE_REGS_SCRATCH: RefCell<TileRegisterFile> = const {
        RefCell::new(TileRegisterFile {
            lo: Vec::new(),
            hi: Vec::new(),
            valid: Vec::new(),
        })
    };
    static LANE_INDICES_SCRATCH: RefCell<Vec<u32>> = const { RefCell::new(Vec::new()) };
}

#[inline]
pub(crate) fn with_lane_regs<R>(num_regs: usize, f: impl FnOnce(&mut TileRegisterFile) -> R) -> R {
    let mut f = Some(f);
    let reused = LANE_REGS_SCRATCH.try_with(|cell| {
        cell.try_borrow_mut().ok().map(|mut regs| {
            regs.ensure_regs(num_regs);
            (f.take().unwrap())(&mut regs)
        })
    });
    if let Ok(Some(result)) = reused {
        return result;
    }
    let mut fallback = TileRegisterFile {
        lo: vec![[0u64; TILE_LANES]; num_regs.max(1)],
        hi: vec![[0i64; TILE_LANES]; num_regs.max(1)],
        valid: vec![0u64; num_regs.max(1)],
    };
    (f.take().unwrap())(&mut fallback)
}

#[inline]
fn with_filter_out_indices<R>(len: usize, f: impl FnOnce(&mut [u32]) -> R) -> R {
    if len <= MAX_REUSED_INDICES_CAP {
        let mut f = Some(f);
        let reused = LANE_INDICES_SCRATCH.try_with(|cell| {
            cell.try_borrow_mut().ok().map(|mut buf| {
                if buf.len() < len {
                    buf.resize(len, 0);
                }
                (f.take().unwrap())(&mut buf[..len])
            })
        });
        if let Ok(Some(result)) = reused {
            return result;
        }
        let mut fallback = vec![0u32; len];
        return (f.take().unwrap())(&mut fallback);
    }
    let mut fallback = vec![0u32; len];
    f(&mut fallback)
}

/// Panic-safe, re-entrancy-safe TLS scratch buffer for compacted row indices.
pub(crate) struct KeptIndicesBuf(pub(crate) Vec<u32>);

impl KeptIndicesBuf {
    #[inline]
    pub(crate) fn take_sized(min_len: usize) -> Self {
        let mut v = LANE_INDICES_SCRATCH
            .try_with(|cell| {
                cell.try_borrow_mut()
                    .map(|mut s| std::mem::take(&mut *s))
                    .unwrap_or_default()
            })
            .unwrap_or_default();
        if v.len() < min_len {
            v.resize(min_len, 0);
        }
        Self(v)
    }
}

impl Drop for KeptIndicesBuf {
    fn drop(&mut self) {
        if self.0.capacity() == 0 || self.0.capacity() > MAX_REUSED_INDICES_CAP {
            return;
        }
        let v = std::mem::take(&mut self.0);
        let _ = LANE_INDICES_SCRATCH.try_with(|cell| {
            if let Ok(mut s) = cell.try_borrow_mut()
                && s.capacity() < v.capacity()
            {
                *s = v;
            }
        });
    }
}

fn supports_lane_materialization(dt: &DataType) -> bool {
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
    )
}

#[derive(Clone, Debug)]
pub(crate) struct LaneOutSpec {
    pub(crate) reg: Reg,
    pub(crate) data_type: DataType,
}

#[inline]
pub(crate) fn lane_output_est_bytes(specs: &[LaneOutSpec], max_rows: usize) -> usize {
    let max_words = max_rows.div_ceil(64);
    let mut est = 0usize;
    for spec in specs {
        let val_bytes = match spec.data_type {
            DataType::Boolean => max_words.saturating_mul(size_of::<u64>()),
            DataType::Int8 | DataType::UInt8 => max_rows,
            DataType::Int16 | DataType::UInt16 => max_rows.saturating_mul(2),
            DataType::Int32 | DataType::UInt32 | DataType::Float32 | DataType::Date32 => {
                max_rows.saturating_mul(4)
            }
            DataType::Int64 | DataType::UInt64 | DataType::Float64 | DataType::TimestampMicros => {
                max_rows.saturating_mul(8)
            }
            DataType::Decimal(..) => max_rows.saturating_mul(16),
            _ => 0,
        };
        est = est
            .saturating_add(val_bytes)
            .saturating_add(max_words.saturating_mul(size_of::<u64>()));
    }
    est
}

#[inline]
pub(crate) fn initial_lane_cap(first_tile_cnt: usize, max_kept: usize) -> usize {
    let target = if first_tile_cnt <= 8 {
        (max_kept / 8).max(64)
    } else if first_tile_cnt <= 16 {
        (max_kept / 4).max(64)
    } else {
        max_kept
    };
    target.max(first_tile_cnt).min(max_kept)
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
        dst.write(f(lane as usize));
    }
    // SAFETY: `cnt` elements starting at `old_len` were just initialized above.
    unsafe { vals.set_len(old_len + cnt) };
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
}

/// Unified typed output buffer supporting dense full-batch projection, sparse scatter projection,
/// and compacted surviving-lane append for fused `Filter+ -> Project`.
pub(crate) struct LaneMaterializer {
    buf: LaneOutBuf,
    /// Lazily allocated only when at least one active lane produces NULL.
    valid: Option<MutableBuffer<u64>>,
    max_words: usize,
}

impl LaneMaterializer {
    pub(crate) fn new_dense(dt: &DataType, num_rows: usize) -> Self {
        let max_words = num_rows.div_ceil(64);
        let buf = match *dt {
            DataType::Boolean => LaneOutBuf::Boolean(MutableBuffer::<u64>::zeroed(max_words)),
            DataType::Int8 => LaneOutBuf::Int8(MutableBuffer::<i8>::zeroed(num_rows)),
            DataType::Int16 => LaneOutBuf::Int16(MutableBuffer::<i16>::zeroed(num_rows)),
            DataType::Int32 => LaneOutBuf::Int32(MutableBuffer::<i32>::zeroed(num_rows)),
            DataType::Int64 => LaneOutBuf::Int64(MutableBuffer::<i64>::zeroed(num_rows)),
            DataType::UInt8 => LaneOutBuf::UInt8(MutableBuffer::<u8>::zeroed(num_rows)),
            DataType::UInt16 => LaneOutBuf::UInt16(MutableBuffer::<u16>::zeroed(num_rows)),
            DataType::UInt32 => LaneOutBuf::UInt32(MutableBuffer::<u32>::zeroed(num_rows)),
            DataType::UInt64 => LaneOutBuf::UInt64(MutableBuffer::<u64>::zeroed(num_rows)),
            DataType::Float32 => LaneOutBuf::Float32(MutableBuffer::<f32>::zeroed(num_rows)),
            DataType::Float64 => LaneOutBuf::Float64(MutableBuffer::<f64>::zeroed(num_rows)),
            DataType::Date32 => LaneOutBuf::Date32(MutableBuffer::<i32>::zeroed(num_rows)),
            DataType::TimestampMicros => {
                LaneOutBuf::TimestampMicros(MutableBuffer::<i64>::zeroed(num_rows))
            }
            DataType::Decimal(precision, scale) => LaneOutBuf::Decimal128 {
                values: MutableBuffer::<i128>::zeroed(num_rows),
                precision,
                scale,
            },
            _ => unreachable!("checked by supports_lane_materialization"),
        };
        Self {
            buf,
            valid: None,
            max_words,
        }
    }

    pub(crate) fn with_compact_capacity(dt: &DataType, cap: usize, max_words: usize) -> Self {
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
            _ => unreachable!("checked by supports_lane_materialization"),
        };
        Self {
            buf,
            valid: None,
            max_words,
        }
    }

    /// Appends only the lanes marked in `mask` (non-zero) densely starting at `out_pos`.
    /// When `lanes` is `None`, all 64 lanes are active (`full_64`).
    #[inline]
    pub(crate) fn append_compact_tile(
        &mut self,
        out_pos: usize,
        mask: u64,
        lanes: Option<&[u8]>,
        regs: &TileRegisterFile,
        reg: usize,
    ) {
        let src_lo = &regs.lo[reg];
        let src_hi = &regs.hi[reg];
        let vmask = regs.valid[reg] & mask;
        let full_64 = lanes.is_none();

        if self.valid.is_some() || vmask != mask {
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
            LaneOutBuf::Decimal128 { values, .. } => match lanes {
                None => values.extend_exact(
                    src_lo
                        .iter()
                        .zip(src_hi.iter())
                        .map(|(&lo, &hi)| Wide128 { lo, hi }.to_i128()),
                ),
                Some(ls) => write_lanes(values, ls, |i| {
                    Wide128 {
                        lo: src_lo[i],
                        hi: src_hi[i],
                    }
                    .to_i128()
                }),
            },
        }
    }

    #[inline]
    fn write_dense_tile(
        &mut self,
        base: usize,
        word_idx: usize,
        tile_len: usize,
        active_mask: u64,
        regs: &TileRegisterFile,
        reg: usize,
    ) {
        let src_lo = &regs.lo[reg];
        let src_hi = &regs.hi[reg];
        let masked_valid = regs.valid[reg] & active_mask;
        if let Some(valid) = &mut self.valid {
            valid[word_idx] = masked_valid;
        } else if masked_valid != active_mask {
            let mut valid = MutableBuffer::<u64>::zeroed(self.max_words);
            valid.as_mut_slice()[..word_idx].fill(u64::MAX);
            valid[word_idx] = masked_valid;
            self.valid = Some(valid);
        }
        match &mut self.buf {
            LaneOutBuf::Boolean(words) => {
                words[word_idx] = src_lo[0] & masked_valid;
            }
            LaneOutBuf::Int8(vals) => {
                let dst = &mut vals.as_mut_slice()[base..base + tile_len];
                for i in 0..tile_len {
                    dst[i] = src_lo[i] as i8;
                }
            }
            LaneOutBuf::Int16(vals) => {
                let dst = &mut vals.as_mut_slice()[base..base + tile_len];
                for i in 0..tile_len {
                    dst[i] = src_lo[i] as i16;
                }
            }
            LaneOutBuf::Int32(vals) | LaneOutBuf::Date32(vals) => {
                let dst = &mut vals.as_mut_slice()[base..base + tile_len];
                for i in 0..tile_len {
                    dst[i] = src_lo[i] as i32;
                }
            }
            LaneOutBuf::Int64(vals) | LaneOutBuf::TimestampMicros(vals) => {
                let dst = &mut vals.as_mut_slice()[base..base + tile_len];
                // SAFETY: `u64` and `i64` have identical size and alignment; `dst` has `tile_len`.
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        src_lo.as_ptr() as *const i64,
                        dst.as_mut_ptr(),
                        tile_len,
                    );
                }
            }
            LaneOutBuf::UInt8(vals) => {
                let dst = &mut vals.as_mut_slice()[base..base + tile_len];
                for i in 0..tile_len {
                    dst[i] = src_lo[i] as u8;
                }
            }
            LaneOutBuf::UInt16(vals) => {
                let dst = &mut vals.as_mut_slice()[base..base + tile_len];
                for i in 0..tile_len {
                    dst[i] = src_lo[i] as u16;
                }
            }
            LaneOutBuf::UInt32(vals) => {
                let dst = &mut vals.as_mut_slice()[base..base + tile_len];
                for i in 0..tile_len {
                    dst[i] = src_lo[i] as u32;
                }
            }
            LaneOutBuf::UInt64(vals) => {
                vals.as_mut_slice()[base..base + tile_len].copy_from_slice(&src_lo[..tile_len]);
            }
            LaneOutBuf::Float32(vals) => {
                let dst = &mut vals.as_mut_slice()[base..base + tile_len];
                for i in 0..tile_len {
                    dst[i] = f64::from_bits(src_lo[i]) as f32;
                }
            }
            LaneOutBuf::Float64(vals) => {
                let dst = &mut vals.as_mut_slice()[base..base + tile_len];
                // SAFETY: `u64` and `f64` have identical size and alignment; `dst` has `tile_len`.
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        src_lo.as_ptr() as *const f64,
                        dst.as_mut_ptr(),
                        tile_len,
                    );
                }
            }
            LaneOutBuf::Decimal128 { values, .. } => {
                let dst = &mut values.as_mut_slice()[base..base + tile_len];
                for i in 0..tile_len {
                    dst[i] = Wide128 {
                        lo: src_lo[i],
                        hi: src_hi[i],
                    }
                    .to_i128();
                }
            }
        }
    }

    #[inline]
    fn write_sparse_tile(
        &mut self,
        sel_indices: &[u32],
        base: usize,
        tile_len: usize,
        full_mask: u64,
        regs: &TileRegisterFile,
        reg: usize,
    ) {
        let src_lo = &regs.lo[reg];
        let src_hi = &regs.hi[reg];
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
                for i in 0..tile_len {
                    dst[sel_indices[base + i] as usize] = Wide128 {
                        lo: src_lo[i],
                        hi: src_hi[i],
                    }
                    .to_i128();
                }
            }
        }
    }

    pub(crate) fn into_vector(self, len: usize) -> Vector {
        let words_needed = len.div_ceil(64);
        let nulls = self.valid.map(|mut v| {
            v.resize(words_needed, 0);
            Bitmap::from_raw_words(v.freeze(), len)
        });
        match self.buf {
            LaneOutBuf::Boolean(mut words) => {
                words.resize(words_needed, 0);
                Vector::Flat(FlatVector::Boolean {
                    values: Bitmap::from_raw_words(words.freeze(), len),
                    nulls,
                })
            }
            LaneOutBuf::Int8(values) => Vector::Flat(FlatVector::Int8 {
                values: values.freeze(),
                nulls,
            }),
            LaneOutBuf::Int16(values) => Vector::Flat(FlatVector::Int16 {
                values: values.freeze(),
                nulls,
            }),
            LaneOutBuf::Int32(values) => Vector::Flat(FlatVector::Int32 {
                values: values.freeze(),
                nulls,
            }),
            LaneOutBuf::Int64(values) => Vector::Flat(FlatVector::Int64 {
                values: values.freeze(),
                nulls,
            }),
            LaneOutBuf::UInt8(values) => Vector::Flat(FlatVector::UInt8 {
                values: values.freeze(),
                nulls,
            }),
            LaneOutBuf::UInt16(values) => Vector::Flat(FlatVector::UInt16 {
                values: values.freeze(),
                nulls,
            }),
            LaneOutBuf::UInt32(values) => Vector::Flat(FlatVector::UInt32 {
                values: values.freeze(),
                nulls,
            }),
            LaneOutBuf::UInt64(values) => Vector::Flat(FlatVector::UInt64 {
                values: values.freeze(),
                nulls,
            }),
            LaneOutBuf::Float32(values) => Vector::Flat(FlatVector::Float32 {
                values: values.freeze(),
                nulls,
            }),
            LaneOutBuf::Float64(values) => Vector::Flat(FlatVector::Float64 {
                values: values.freeze(),
                nulls,
            }),
            LaneOutBuf::Date32(values) => Vector::Flat(FlatVector::Date32 {
                values: values.freeze(),
                nulls,
            }),
            LaneOutBuf::TimestampMicros(values) => Vector::Flat(FlatVector::TimestampMicros {
                values: values.freeze(),
                nulls,
            }),
            LaneOutBuf::Decimal128 {
                values,
                precision,
                scale,
            } => Vector::Flat(FlatVector::Decimal128 {
                values: values.freeze(),
                precision,
                scale,
                nulls,
            }),
        }
    }
}

/// Compiled 64-lane register-tile evaluator for standalone [`crate::operators::filter::FilterOp`].
#[derive(Clone, Debug)]
pub(crate) struct LaneFilterEval {
    program: LaneProgram,
    /// Single-column simple comparisons keep `CompiledFilter`'s `O(dict_size)` fast path when
    /// the column is dictionary-encoded.
    simple_single_col: Option<usize>,
}

impl LaneFilterEval {
    pub(crate) fn try_compile(
        predicate: &CompiledProgram,
        input_schema: Arc<Schema>,
    ) -> Option<Self> {
        let mut lowerer = LaneLowerer::from_schema(Arc::clone(&input_schema));
        lowerer.lower_bound_filter(predicate, &input_schema)?;
        let simple_single_col = lowerer.simple_filter_column();
        let program = lowerer.finish();
        Some(Self {
            program,
            simple_single_col,
        })
    }

    pub(crate) fn try_eval(
        &self,
        bound: &CompiledProgram,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
    ) -> Option<exn::Result<SelectivityVector, ExecError>> {
        if !crate::primitives::pipeline::primitives_enabled_for_host(
            &crate::pool::active_driver_host(),
        ) {
            return None;
        }
        if !bound.matches_input_schema(&batch.schema) || !self.program.matches_columns(batch) {
            return None;
        }
        if self
            .simple_single_col
            .is_some_and(|c| matches!(batch.columns[c], Vector::Dictionary(_)))
        {
            return None;
        }
        if active.is_some_and(SelectivityVector::is_empty_selection) {
            return Some(Ok(SelectivityVector::empty(batch.num_rows)));
        }

        let n = batch.num_rows;
        let num_regs = self.program.num_regs();
        let dense_active_bm = active.and_then(|sel| {
            if sel.active_count().saturating_mul(4) >= n {
                sel.bitmap()
            } else {
                None
            }
        });
        let view = HostBatchView::with_selection(
            batch,
            Some(&self.program.used_cols),
            active.filter(|_| dense_active_bm.is_none()),
        )?;

        if let Some(sel_indices) = view.sel_slice() {
            let active_n = sel_indices.len();
            let mut scratch = EvalScratchGuard::default();
            if let Err(err) = scratch.try_reserve_total(active_n.saturating_mul(size_of::<u32>())) {
                return Some(Err(ExecError::from_vector(err)));
            }
            with_filter_out_indices(active_n, |out_indices| {
                let mut out_pos = 0usize;
                let had_error = with_lane_regs(num_regs, |regs| {
                    let mut base = 0usize;
                    while base < active_n {
                        let tile_len = (active_n - base).min(TILE_LANES);
                        // SAFETY: `view` borrows live column and selection slices for
                        // `0..active_n`.
                        let out = unsafe {
                            eval_tile(
                                &self.program,
                                view.cols_slice(),
                                &mut [],
                                Some(sel_indices),
                                base,
                                tile_len,
                                regs,
                            )
                        };
                        if out.error_mask != 0 {
                            return true;
                        }
                        let mask = out.active_mask;
                        if mask == u64::MAX && tile_len == TILE_LANES {
                            out_indices[out_pos..out_pos + TILE_LANES]
                                .copy_from_slice(&sel_indices[base..base + TILE_LANES]);
                            out_pos += TILE_LANES;
                        } else if mask != 0 {
                            let mut m = mask;
                            while m != 0 {
                                let tz = m.trailing_zeros() as usize;
                                out_indices[out_pos] = sel_indices[base + tz];
                                out_pos += 1;
                                m &= m - 1;
                            }
                        }
                        base += tile_len;
                    }
                    false
                });
                if had_error {
                    return None;
                }
                Some(Ok(SelectivityVector::from_sorted_u32_indices(
                    n,
                    &out_indices[..out_pos],
                )))
            })
        } else {
            let num_words = n.div_ceil(64);
            let mut scratch = EvalScratchGuard::default();
            if let Err(err) = scratch.try_reserve_total(num_words.saturating_mul(size_of::<u64>()))
            {
                return Some(Err(ExecError::from_vector(err)));
            }
            let mut words = MutableBuffer::<u64>::zeroed(num_words);
            let had_error = with_lane_regs(num_regs, |regs| {
                let mut base = 0usize;
                let mut word_idx = 0usize;
                while base < n {
                    let tile_len = (n - base).min(TILE_LANES);
                    let init_mask = match dense_active_bm {
                        Some(bm) => bm.get_word(word_idx) & tile_mask_for_len(tile_len),
                        None => tile_mask_for_len(tile_len),
                    };
                    if init_mask != 0 {
                        // SAFETY: `view` borrows live dense column slices for `0..n`.
                        let out = unsafe {
                            eval_tile_masked(
                                &self.program,
                                view.cols_slice(),
                                &mut [],
                                TileSlice {
                                    sel: None,
                                    base_idx: base,
                                    tile_len,
                                    active_mask: init_mask,
                                },
                                regs,
                            )
                        };
                        if out.error_mask != 0 {
                            return true;
                        }
                        words[word_idx] = out.active_mask;
                    }
                    base += tile_len;
                    word_idx += 1;
                }
                false
            });
            if had_error {
                return None;
            }
            let bm = Bitmap::from_raw_words(words.freeze(), n);
            Some(Ok(SelectivityVector::from_bitmap(bm)))
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum ProjectSource {
    Column(usize),
    Register(Reg),
}

#[derive(Clone, Debug)]
enum ProjectSlot {
    PassThrough(usize),
    Constant(ScalarValue),
    LaneOut,
    Reuse(usize),
    Fallback,
}

/// Output bindings for a projection with optional leading filters. The caller materializes
/// these slots at the original row positions or packs the surviving rows into a dense batch.
#[derive(Clone, Debug)]
pub(in crate::primitives) struct LaneProjection {
    dictionary_inputs: Option<Vec<usize>>,
    pub(in crate::primitives) program: LaneProgram,
    pub(in crate::primitives) lane_outputs: Vec<LaneOutSpec>,
    slots: Vec<ProjectSlot>,
    pub(in crate::primitives) fallback_program: Option<Arc<DagBlock>>,
}

impl LaneProjection {
    pub(in crate::primitives) fn try_compile(
        bound: &CompiledProgram,
        input_schema: Arc<Schema>,
        output_schema: &Schema,
        filters: Option<LaneLowerer>,
    ) -> Option<Self> {
        let block = bound.block_for_schema(&input_schema)?;
        if block.outputs.len() != output_schema.len() {
            return None;
        }
        let has_filters = filters.is_some();
        let mut lowerer = filters.unwrap_or_else(|| LaneLowerer::from_schema(input_schema));
        let mut region = LaneRegion::new(block);
        let mut slots = Vec::with_capacity(block.outputs.len());
        let mut lane_outputs = Vec::new();
        let mut materialized = TableMap::default();
        let mut fallback = Vec::new();

        for (i, &id) in block.outputs.iter().enumerate() {
            let out_dt = &output_schema.field(i).data_type;
            let node = &block.nodes[id];
            if let Op::Literal(sv) = node.op.as_ref() {
                if sv.is_null() {
                    slots.push(ProjectSlot::Constant(ScalarValue::Null(out_dt.clone())));
                    continue;
                }
                if sv.data_type() == *out_dt {
                    slots.push(ProjectSlot::Constant(sv.clone()));
                    continue;
                }
            }
            let source = if let Op::Column(idx) = node.op.as_ref()
                && node.output_type == *out_dt
            {
                ProjectSource::Column(*idx)
            } else if supports_lane_materialization(out_dt)
                && let Some(reg) = lowerer.try_lower_output(&mut region, id, out_dt)
            {
                ProjectSource::Register(reg)
            } else {
                fallback.push(id);
                slots.push(ProjectSlot::Fallback);
                continue;
            };
            // A widening cast can reuse a register with a different logical type.
            if block.outputs.len() > 1 {
                let first = *materialized.entry((source, out_dt)).or_insert(i);
                if first != i {
                    slots.push(ProjectSlot::Reuse(first));
                    continue;
                }
            }
            match source {
                ProjectSource::Column(idx) => slots.push(ProjectSlot::PassThrough(idx)),
                ProjectSource::Register(reg) => {
                    lane_outputs.push(LaneOutSpec {
                        reg,
                        data_type: out_dt.clone(),
                    });
                    slots.push(ProjectSlot::LaneOut);
                }
            }
        }
        // Filters still produce a selection when no projected value needs a register.
        if !has_filters && lane_outputs.is_empty() {
            return None;
        }
        let program = lowerer.finish_with_inputs(&block.used_slots);
        // Retain the bound kernels and nested guards of unsupported outputs.
        let fallback_program = (!fallback.is_empty()).then(|| schedule(block, &fallback));
        // Only register inputs count for the dictionary shortcut.
        let dictionary_inputs = (lane_outputs.len() == 1 && program.insts.len() <= 5).then(|| {
            program
                .used_cols
                .iter()
                .enumerate()
                .filter_map(|(idx, &used)| used.then_some(idx))
                .collect()
        });
        Some(Self {
            dictionary_inputs,
            program,
            lane_outputs,
            slots,
            fallback_program,
        })
    }

    pub(in crate::primitives) fn needs_kept_indices(&self) -> bool {
        self.lane_outputs.is_empty()
            || self.fallback_program.is_some()
            || self
                .slots
                .iter()
                .any(|s| matches!(s, ProjectSlot::PassThrough(_)))
    }

    /// Consume materialized vectors in projection order. Repeated outputs share
    /// the completed column and its validity bitmap with the first use.
    pub(in crate::primitives) fn assemble(
        &self,
        rows: usize,
        mut passthrough: impl FnMut(usize) -> Vector,
        lanes: Vec<LaneMaterializer>,
        fallback: Vec<Vector>,
    ) -> exn::Result<Vec<Vector>, ExecError> {
        let mut lanes = lanes.into_iter();
        let mut fallback = fallback.into_iter();
        let mut cols: Vec<Vector> = Vec::with_capacity(self.slots.len());
        for slot in &self.slots {
            let col = match slot {
                ProjectSlot::PassThrough(idx) => {
                    let col = passthrough(*idx);
                    let dt = &self.program.input_schema.field(*idx).data_type;
                    if dt.is_narrow_decimal() {
                        widen_column(&col, dt)?
                    } else {
                        col
                    }
                }
                ProjectSlot::Constant(sv) => Vector::new_constant(sv.clone(), rows),
                ProjectSlot::LaneOut => lanes.next().expect("lane output").into_vector(rows),
                ProjectSlot::Reuse(first) => cols[*first].clone(),
                ProjectSlot::Fallback => fallback.next().expect("fallback output"),
            };
            cols.push(col);
        }
        debug_assert_eq!(lanes.len(), 0);
        debug_assert_eq!(fallback.len(), 0);
        Ok(cols)
    }

    #[inline]
    pub(in crate::primitives) fn prefers_dictionary(&self, batch: &RowVector) -> bool {
        self.dictionary_inputs.as_ref().is_some_and(|cols| {
            cols.iter()
                .any(|&c| matches!(batch.columns[c], Vector::Dictionary(_)))
        })
    }
}

/// Standalone [`crate::operators::project::ProjectOp`] evaluator preserving the input selection.
#[derive(Clone, Debug)]
pub(crate) struct LaneProjectEval(LaneProjection);

impl LaneProjectEval {
    pub(crate) fn try_compile(
        bound: &CompiledProgram,
        input_schema: Arc<Schema>,
        output_schema: &Schema,
    ) -> Option<Self> {
        LaneProjection::try_compile(bound, input_schema, output_schema, None).map(Self)
    }

    pub(crate) fn try_eval(
        &self,
        bound: &CompiledProgram,
        batch: &RowVector,
    ) -> Option<exn::Result<Vec<Vector>, ExecError>> {
        if !crate::primitives::pipeline::primitives_enabled_for_host(
            &crate::pool::active_driver_host(),
        ) {
            return None;
        }
        if !bound.matches_input_schema(&batch.schema)
            || !self.0.program.matches_columns(batch)
            || self.0.prefers_dictionary(batch)
        {
            return None;
        }

        let LaneProjection {
            program,
            lane_outputs,
            fallback_program,
            ..
        } = &self.0;
        let num_rows = batch.num_rows;
        let num_regs = program.num_regs();
        let dense_sel_bm = batch.selection.as_ref().and_then(|sel| {
            if sel.active_count().saturating_mul(4) >= num_rows {
                sel.bitmap()
            } else {
                None
            }
        });
        let view = HostBatchView::with_selection(
            batch,
            Some(&program.used_cols),
            batch.selection.as_ref().filter(|_| dense_sel_bm.is_none()),
        )?;

        let est_bytes = lane_output_est_bytes(lane_outputs, num_rows);
        let mut scratch = EvalScratchGuard::default();
        if let Err(err) = scratch.try_reserve_total(est_bytes) {
            return Some(Err(ExecError::from_vector(err)));
        }

        let mut mats: Vec<LaneMaterializer> = lane_outputs
            .iter()
            .map(|spec| LaneMaterializer::new_dense(&spec.data_type, num_rows))
            .collect();

        let had_error = with_lane_regs(num_regs, |regs| {
            if let Some(sel_indices) = view.sel_slice() {
                let active_n = sel_indices.len();
                let mut base = 0usize;
                while base < active_n {
                    let tile_len = (active_n - base).min(TILE_LANES);
                    let full_mask = tile_mask_for_len(tile_len);
                    // SAFETY: `view` borrows live column and selection slices for `0..active_n`.
                    let out = unsafe {
                        eval_tile(
                            program,
                            view.cols_slice(),
                            &mut [],
                            Some(sel_indices),
                            base,
                            tile_len,
                            regs,
                        )
                    };
                    if out.error_mask != 0 {
                        return true;
                    }
                    for (spec, mat) in lane_outputs.iter().zip(mats.iter_mut()) {
                        mat.write_sparse_tile(
                            sel_indices,
                            base,
                            tile_len,
                            full_mask,
                            regs,
                            spec.reg.0 as usize,
                        );
                    }
                    base += tile_len;
                }
            } else {
                let mut base = 0usize;
                let mut word_idx = 0usize;
                while base < num_rows {
                    let tile_len = (num_rows - base).min(TILE_LANES);
                    let full_mask = tile_mask_for_len(tile_len);
                    let init_mask = match dense_sel_bm {
                        Some(bm) => bm.get_word(word_idx) & full_mask,
                        None => full_mask,
                    };
                    if init_mask != 0 {
                        // SAFETY: `view` borrows live dense column slices for `0..num_rows`.
                        let out = unsafe {
                            eval_tile_masked(
                                program,
                                view.cols_slice(),
                                &mut [],
                                TileSlice {
                                    sel: None,
                                    base_idx: base,
                                    tile_len,
                                    active_mask: init_mask,
                                },
                                regs,
                            )
                        };
                        if out.error_mask != 0 {
                            return true;
                        }
                        for (spec, mat) in lane_outputs.iter().zip(mats.iter_mut()) {
                            mat.write_dense_tile(
                                base,
                                word_idx,
                                tile_len,
                                init_mask,
                                regs,
                                spec.reg.0 as usize,
                            );
                        }
                    }
                    base += tile_len;
                    word_idx += 1;
                }
            }
            false
        });
        if had_error {
            return None;
        }

        let fb_cols = if let Some(fb) = fallback_program {
            match fb.eval(batch, batch.selection.as_ref(), false) {
                Ok(cols) => cols,
                Err(err)
                    if batch.selection.is_some()
                        && !matches!(
                            err.code,
                            goose_ir::ErrorCode::Cancelled
                                | goose_ir::ErrorCode::MemoryLimitExceeded
                        ) =>
                {
                    return None;
                }
                Err(err) => return Some(Err(err)),
            }
        } else {
            Vec::new()
        };

        Some(
            self.0
                .assemble(num_rows, |idx| batch.columns[idx].clone(), mats, fb_cols),
        )
    }
}
