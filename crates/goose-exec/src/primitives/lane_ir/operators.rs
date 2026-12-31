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

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::hash::TableMap;
use goose_vector::AlignedBuffer;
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
use crate::expr_compile::eval::project_column;
use crate::expr_compile::filter::schedule;
use crate::primitives::lane_ir::LaneLowerer;
use crate::primitives::lane_ir::LaneProgram;
use crate::primitives::lane_ir::Reg;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::TileHostEnv;
use crate::primitives::lane_ir::TileRegisterFile;
use crate::primitives::lane_ir::TileSlice;
use crate::primitives::lane_ir::TileVecFile;
use crate::primitives::lane_ir::eval_tile_masked_with_host;
use crate::primitives::lane_ir::lower::LaneRegion;
use crate::primitives::lane_ir::tile_mask_for_len;
use crate::primitives::lane_ir::vec_materializer::VecMaterializer;
use crate::primitives::span::HostBatchView;
use crate::primitives::span::Wide128;

/// Read-only view of the evaluated tile register files for materialization.
#[derive(Clone, Copy)]
pub(crate) struct TileRegView<'a> {
    pub(crate) program: &'a LaneProgram,
    pub(crate) regs: &'a TileRegisterFile,
    pub(crate) vecs: Option<&'a TileVecFile>,
}

/// Releases transient `eval_memory` bytes allocated by host vector callouts during one 64-lane
/// tile after outputs have been appended into batch materializers.
pub(crate) struct TileEvalRelease(pub(crate) usize);

impl Drop for TileEvalRelease {
    fn drop(&mut self) {
        if self.0 != 0 {
            goose_vector::eval_memory::release_eval_bytes(self.0);
        }
    }
}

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
        dst.write(f(lane as usize));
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
    Vec(VecMaterializer),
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
    /// Pre-size fixed-width output buffers before sparse random-index writes.
    /// `VecMaterializer` appends strictly-ascending sparse indices on demand.
    fn pad_sparse_init(&mut self, rows: usize) {
        if matches!(self.buf, LaneOutBuf::Vec(_)) {
            return;
        }
        self.pad_to(rows);
    }

    /// Initialize holes in an output that preserves the input row positions.
    /// Dense and filtered projections append their results directly instead.
    fn pad_to(&mut self, rows: usize) {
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

    fn try_with_capacity(dt: &DataType, cap: usize) -> exn::Result<Self, ExecError> {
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
                LaneOutBuf::Vec(VecMaterializer::try_with_capacity(dt, cap)?)
            }
            _ => unreachable!("checked by supports_lane_materialization"),
        };
        Ok(Self {
            buf,
            valid: None,
            max_words,
        })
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
            LaneOutBuf::Vec(_) => unreachable!("handled above"),
        }
        Ok(())
    }

    #[inline]
    fn write_sparse_tile(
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
            LaneOutBuf::Vec(_) => unreachable!("handled above"),
        }
        Ok(())
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn try_with_capacity_for_test(
        dt: &DataType,
        cap: usize,
    ) -> exn::Result<Self, ExecError> {
        Self::try_with_capacity(dt, cap)
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn pad_sparse_init_for_test(&mut self, rows: usize) {
        self.pad_sparse_init(rows);
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn write_sparse_tile_for_test(
        &mut self,
        sel_indices: &[u32],
        base: usize,
        tile_len: usize,
        full_mask: u64,
        tile: TileRegView<'_>,
        reg: Reg,
    ) -> exn::Result<(), ExecError> {
        self.write_sparse_tile(sel_indices, base, tile_len, full_mask, tile, reg)
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn into_vector_for_test(self, len: usize) -> exn::Result<Vector, ExecError> {
        self.into_vector(len)
    }

    fn into_vector(self, len: usize) -> exn::Result<Vector, ExecError> {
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
        let mut lowerer = LaneLowerer::from_schema(Arc::clone(&input_schema)).with_host_calls();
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
        batch: &RowVector,
        active: Option<&SelectivityVector>,
    ) -> Option<exn::Result<SelectivityVector, ExecError>> {
        if !crate::primitives::pipeline::primitives_enabled_for_host(
            &crate::pool::active_driver_host(),
        ) {
            return None;
        }
        if !self.program.matches_input(batch) {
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

        let has_host = self.program.has_host_ops();
        let mut vecs = has_host.then(|| TileVecFile::for_program(&self.program));

        if let Some(sel_indices) = view.sel_slice() {
            let active_n = sel_indices.len();
            let mut scratch = EvalScratchGuard::default();
            if let Err(err) = scratch.try_reserve_total(active_n.saturating_mul(size_of::<u32>())) {
                return Some(Err(ExecError::from_vector(err)));
            }
            with_filter_out_indices(active_n, |out_indices| {
                let mut out_pos = 0usize;
                let result = with_lane_regs(num_regs, |regs| {
                    let mut base = 0usize;
                    while base < active_n {
                        let tile_len = (active_n - base).min(TILE_LANES);
                        let tile_mark = if has_host {
                            goose_vector::eval_memory::held_bytes()
                        } else {
                            0
                        };
                        let mut host_env = vecs.as_mut().map(|v| TileHostEnv { batch, vecs: v });
                        // SAFETY: `view` borrows live column and selection slices for
                        // `0..active_n`.
                        let out = unsafe {
                            eval_tile_masked_with_host(
                                &self.program,
                                view.cols_slice(),
                                &mut [],
                                TileSlice {
                                    sel: Some(sel_indices),
                                    base_idx: base,
                                    tile_len,
                                    active_mask: tile_mask_for_len(tile_len),
                                },
                                regs,
                                host_env.as_mut(),
                            )
                        };
                        let _tile_release = TileEvalRelease(if has_host {
                            goose_vector::eval_memory::held_bytes().saturating_sub(tile_mark)
                        } else {
                            0
                        });
                        if out.error_mask != 0 {
                            let err = out.sql_error_with_host(&self.program, regs, vecs.as_mut());
                            if let Some(v) = vecs.as_mut() {
                                v.clear_tile();
                            }
                            return Err(err);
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
                        if let Some(v) = vecs.as_mut() {
                            v.clear_tile();
                        }
                        base += tile_len;
                    }
                    Ok(())
                });
                if let Err(error) = result {
                    return error.map(Err);
                }
                Some(
                    SelectivityVector::try_from_sorted_u32_indices(
                        n,
                        &out_indices[..out_pos],
                        |bytes| scratch.try_reserve_additional(bytes),
                    )
                    .map_err(ExecError::from_vector),
                )
            })
        } else {
            let num_words = n.div_ceil(64);
            let mut scratch = EvalScratchGuard::default();
            if let Err(err) = scratch.try_reserve_total(
                MutableBuffer::<u64>::allocation_bytes_for_capacity(num_words),
            ) {
                return Some(Err(ExecError::from_vector(err)));
            }
            let mut words = MutableBuffer::<u64>::zeroed(num_words);
            let result = with_lane_regs(num_regs, |regs| {
                let mut base = 0usize;
                let mut word_idx = 0usize;
                while base < n {
                    let tile_len = (n - base).min(TILE_LANES);
                    let init_mask = match dense_active_bm {
                        Some(bm) => bm.get_word(word_idx) & tile_mask_for_len(tile_len),
                        None => tile_mask_for_len(tile_len),
                    };
                    if init_mask != 0 {
                        let tile_mark = if has_host {
                            goose_vector::eval_memory::held_bytes()
                        } else {
                            0
                        };
                        let mut host_env = vecs.as_mut().map(|v| TileHostEnv { batch, vecs: v });
                        // SAFETY: `view` borrows live dense column slices for `0..n`.
                        let out = unsafe {
                            eval_tile_masked_with_host(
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
                                host_env.as_mut(),
                            )
                        };
                        let _tile_release = TileEvalRelease(if has_host {
                            goose_vector::eval_memory::held_bytes().saturating_sub(tile_mark)
                        } else {
                            0
                        });
                        if out.error_mask != 0 {
                            let err = out.sql_error_with_host(&self.program, regs, vecs.as_mut());
                            if let Some(v) = vecs.as_mut() {
                                v.clear_tile();
                            }
                            return Err(err);
                        }
                        words[word_idx] = out.active_mask;
                        if let Some(v) = vecs.as_mut() {
                            v.clear_tile();
                        }
                    }
                    base += tile_len;
                    word_idx += 1;
                }
                Ok(())
            });
            if let Err(error) = result {
                return error.map(Err);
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

/// Keep reused arithmetic temporaries in registers. Published values already
/// need a buffer, even when another expression reads them.
fn unshared_integer_arithmetic(block: &DagBlock, slots: &[ProjectSlot]) -> bool {
    let mut shared = 0;
    for node in &block.nodes {
        if node.output_type != DataType::Int64 {
            return false;
        }
        match node.op.as_ref() {
            Op::Column(_) | Op::Literal(_) => {}
            Op::Binary(b) if matches!(b.op, BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul) => {
                shared += usize::from(node.uses > 1);
            }
            _ => return false,
        }
    }
    if shared == 0 {
        return true;
    }
    // DAG uses include every output alias. Only the first occurrence gets
    // a LaneOut slot, so each exported definition counts once.
    let exported = slots
        .iter()
        .zip(&block.outputs)
        .filter(|&(slot, &id)| matches!(slot, ProjectSlot::LaneOut) && block.nodes[id].uses > 1)
        .count();
    shared == exported
}

/// A standalone comparison of direct BIGINT inputs can write its result
/// bitmap in one pass. Computed operands can still benefit from register fusion.
fn direct_integer_comparison(block: &DagBlock) -> bool {
    let [id] = block.outputs[..] else {
        return false;
    };
    let result = &block.nodes[id];
    matches!(result.op.as_ref(), Op::Binary(b) if b.op.is_comparison())
        && !block.used_slots.is_empty()
        && result.inputs.iter().all(|&id| {
            let input = &block.nodes[id];
            input.output_type == DataType::Int64
                && matches!(
                    input.op.as_ref(),
                    Op::Column(_) | Op::Literal(ScalarValue::Int64(_))
                )
        })
}

/// Output bindings for a projection with optional leading filters. The caller materializes
/// these slots at the original row positions or packs the surviving rows into a dense batch.
#[derive(Clone, Debug)]
pub(in crate::primitives) struct LaneProjection {
    dictionary_inputs: Option<Vec<usize>>,
    prefer_dense_columns: bool,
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
        let has_filters = filters.is_some();
        let mut lowerer = filters.unwrap_or_else(|| {
            LaneLowerer::from_schema(Arc::clone(&input_schema)).with_host_calls()
        });
        let block = lowerer.bound_block(bound, &input_schema)?;
        if block.outputs.len() != output_schema.len() {
            return None;
        }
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
                if !node.infallible {
                    lowerer.defer_output();
                }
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
        let dictionary_inputs = (lane_outputs.len() == 1 && program.insts.len() <= 5)
            .then(|| program.all_loaded_cols());
        Some(Self {
            dictionary_inputs,
            prefer_dense_columns: !has_filters
                && fallback_program.is_none()
                && !program.has_host_ops()
                && (direct_integer_comparison(block)
                    || (output_schema
                        .fields
                        .iter()
                        .all(|f| f.data_type == DataType::Int64)
                        && unshared_integer_arithmetic(block, &slots))),
            program,
            lane_outputs,
            slots,
            fallback_program,
        })
    }

    pub(in crate::primitives) fn try_materializers(
        &self,
        capacity: usize,
    ) -> exn::Result<Vec<LaneMaterializer>, ExecError> {
        self.lane_outputs
            .iter()
            .map(|spec| LaneMaterializer::try_with_capacity(&spec.data_type, capacity))
            .collect()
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
        batch: &RowVector,
        selected: Option<&[u32]>,
        lanes: Vec<LaneMaterializer>,
        fallback: Vec<Vector>,
    ) -> exn::Result<Vec<Vector>, ExecError> {
        // Computed-only projections can omit row indices even when filtered.
        debug_assert!(selected.is_none_or(|indices| indices.len() == rows));
        let mut gathered = EvalScratchGuard::default();
        let mut widened = EvalScratchGuard::default();
        let mut lanes = lanes.into_iter();
        let mut fallback = fallback.into_iter();
        let mut cols: Vec<Vector> = Vec::with_capacity(self.slots.len());
        for slot in &self.slots {
            let col = match slot {
                ProjectSlot::PassThrough(idx) => project_column(
                    batch.column(*idx),
                    &self.program.input_schema.field(*idx).data_type,
                    selected,
                    &mut gathered,
                    &mut widened,
                )?,
                ProjectSlot::Constant(sv) => Vector::new_constant(sv.clone(), rows),
                ProjectSlot::LaneOut => lanes.next().expect("lane output").into_vector(rows)?,
                ProjectSlot::Reuse(first) => cols[*first].clone(),
                ProjectSlot::Fallback => fallback.next().expect("fallback output"),
            };
            cols.push(col);
        }
        debug_assert_eq!(lanes.len(), 0);
        debug_assert_eq!(fallback.len(), 0);
        widened.transfer_to_scope();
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

    pub(crate) fn prefers_whole_columns(&self, batch: &RowVector) -> bool {
        // Small batches amortize the column kernel setup poorly. Compare
        // lane_ir/{materialize,whole_batch}/AllOutputs in the operator benchmarks.
        const MIN_ROWS: usize = 4096;
        self.0.prefer_dense_columns
            && batch.num_rows >= MIN_ROWS
            && batch.selection.is_none()
            && self
                .0
                .program
                .checked_slots
                .iter()
                .all(|&slot| matches!(batch.columns.get(slot), Some(Vector::Flat(_))))
    }

    pub(crate) fn try_eval(
        &self,
        batch: &RowVector,
    ) -> Option<exn::Result<Vec<Vector>, ExecError>> {
        if !crate::primitives::pipeline::primitives_enabled_for_host(
            &crate::pool::active_driver_host(),
        ) {
            return None;
        }
        if !self.0.program.matches_input(batch) || self.0.prefers_dictionary(batch) {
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

        let mut mats = match self.0.try_materializers(num_rows) {
            Ok(m) => m,
            Err(err) => return Some(Err(err)),
        };
        if view.sel_slice().is_some() {
            for mat in &mut mats {
                mat.pad_sparse_init(num_rows);
            }
        }

        let has_host = program.has_host_ops();
        let mut vecs = has_host.then(|| TileVecFile::for_program(program));

        let result = with_lane_regs(num_regs, |regs| {
            if let Some(sel_indices) = view.sel_slice() {
                let active_n = sel_indices.len();
                let mut base = 0usize;
                while base < active_n {
                    let tile_len = (active_n - base).min(TILE_LANES);
                    let full_mask = tile_mask_for_len(tile_len);
                    let tile_mark = if has_host {
                        goose_vector::eval_memory::held_bytes()
                    } else {
                        0
                    };
                    let mut host_env = vecs.as_mut().map(|v| TileHostEnv { batch, vecs: v });
                    // SAFETY: `view` borrows live column and selection slices for `0..active_n`.
                    let out = unsafe {
                        eval_tile_masked_with_host(
                            program,
                            view.cols_slice(),
                            &mut [],
                            TileSlice {
                                sel: Some(sel_indices),
                                base_idx: base,
                                tile_len,
                                active_mask: full_mask,
                            },
                            regs,
                            host_env.as_mut(),
                        )
                    };
                    let _tile_release = TileEvalRelease(if has_host {
                        goose_vector::eval_memory::held_bytes().saturating_sub(tile_mark)
                    } else {
                        0
                    });
                    if out.error_mask != 0 {
                        let err = out.sql_error_with_host(&self.0.program, regs, vecs.as_mut());
                        if let Some(v) = vecs.as_mut() {
                            v.clear_tile();
                        }
                        return Err(err);
                    }
                    let tile_view = TileRegView {
                        program,
                        regs,
                        vecs: vecs.as_ref(),
                    };
                    for (spec, mat) in lane_outputs.iter().zip(mats.iter_mut()) {
                        if let Err(err) = mat.write_sparse_tile(
                            sel_indices,
                            base,
                            tile_len,
                            full_mask,
                            tile_view,
                            spec.reg,
                        ) {
                            if let Some(v) = vecs.as_mut() {
                                v.clear_tile();
                            }
                            return Err(Some(err));
                        }
                    }
                    if let Some(v) = vecs.as_mut() {
                        v.clear_tile();
                    }
                    base += tile_len;
                }
            } else {
                let mut base = 0usize;
                let offsets = std::array::from_fn::<_, TILE_LANES, _>(|i| i as u8);
                let mut word_idx = 0usize;
                while base < num_rows {
                    let tile_len = (num_rows - base).min(TILE_LANES);
                    let full_mask = tile_mask_for_len(tile_len);
                    let init_mask = match dense_sel_bm {
                        Some(bm) => bm.get_word(word_idx) & full_mask,
                        None => full_mask,
                    };
                    if init_mask != 0 {
                        let tile_mark = if has_host {
                            goose_vector::eval_memory::held_bytes()
                        } else {
                            0
                        };
                        let mut host_env = vecs.as_mut().map(|v| TileHostEnv { batch, vecs: v });
                        // SAFETY: `view` borrows live dense column slices for `0..num_rows`.
                        let out = unsafe {
                            eval_tile_masked_with_host(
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
                                host_env.as_mut(),
                            )
                        };
                        let _tile_release = TileEvalRelease(if has_host {
                            goose_vector::eval_memory::held_bytes().saturating_sub(tile_mark)
                        } else {
                            0
                        });
                        if out.error_mask != 0 {
                            let err = out.sql_error_with_host(&self.0.program, regs, vecs.as_mut());
                            if let Some(v) = vecs.as_mut() {
                                v.clear_tile();
                            }
                            return Err(err);
                        }
                        let lanes = (tile_len < TILE_LANES).then_some(&offsets[..tile_len]);
                        let tile_view = TileRegView {
                            program,
                            regs,
                            vecs: vecs.as_ref(),
                        };
                        for (spec, mat) in lane_outputs.iter().zip(mats.iter_mut()) {
                            if let Err(err) =
                                mat.append_tile(base, init_mask, lanes, tile_view, spec.reg)
                            {
                                if let Some(v) = vecs.as_mut() {
                                    v.clear_tile();
                                }
                                return Err(Some(err));
                            }
                        }
                        if let Some(v) = vecs.as_mut() {
                            v.clear_tile();
                        }
                    } else {
                        for mat in &mut mats {
                            mat.pad_to(base + tile_len);
                        }
                    }
                    base += tile_len;
                    word_idx += 1;
                }
            }
            Ok(())
        });
        if let Err(error) = result {
            return error.map(Err);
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

        Some(self.0.assemble(num_rows, batch, None, mats, fb_cols))
    }
}
