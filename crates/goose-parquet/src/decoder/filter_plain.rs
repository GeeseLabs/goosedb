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

//! Fixed-width PLAIN and lazy-dictionary compiled predicate filtering kernels.

use goose_vector::IoError;

use crate::decoder::PageSlice;
use crate::decoder::RleStream;
use crate::decoder::compiled_pred::CompiledI32;
use crate::decoder::compiled_pred::CompiledI64;
use crate::decoder::compiled_pred::CompiledPreds;
use crate::decoder::compiled_pred::dispatch_float_compiled;
use crate::decoder::compiled_pred::dispatch_int_compiled;
use crate::decoder::compiled_pred::rf_bitset_i32;
use crate::decoder::compiled_pred::rf_bitset_i64;
use crate::decoder::rle_bitpack::decode_dict_ids;
use crate::decoder::rle_bitpack::visit_rle_sparse;
use crate::decoder::sink::BufferedSink;
use crate::decoder::sink::FixedLe;
use crate::decoder::sink::TypedSink;

macro_rules! dispatch_compiled_preds {
    ($compiled:expr, $sink:expr, $on_false:expr, $run:ident) => {
        match ($compiled, $sink) {
            (CompiledPreds::I32(c), TypedSink::I32(s)) => {
                macro_rules! call {
                    ($pred:expr) => {
                        $run!(s, $pred)
                    };
                }
                dispatch_int_compiled!(c, $on_false, call)
            }
            (CompiledPreds::I64(c), TypedSink::I64(s)) => {
                macro_rules! call {
                    ($pred:expr) => {
                        $run!(s, $pred)
                    };
                }
                dispatch_int_compiled!(c, $on_false, call)
            }
            (CompiledPreds::F32(c), TypedSink::F32(s)) => {
                macro_rules! call {
                    ($pred:expr) => {
                        $run!(s, $pred)
                    };
                }
                dispatch_float_compiled!(c, goose_vector::OrderedF32, $on_false, call)
            }
            (CompiledPreds::F64(c), TypedSink::F64(s)) => {
                macro_rules! call {
                    ($pred:expr) => {
                        $run!(s, $pred)
                    };
                }
                dispatch_float_compiled!(c, goose_vector::OrderedF64, $on_false, call)
            }
            _ => unreachable!(),
        }
    };
}

/// Gather sparse hits after probing a block of independent keys. A bitmap lookup
/// can miss cache, so do not serialize the next probe on the previous output index.
/// Return the number of consumed rows; the existing loop handles tails and dense pages.
fn probe_plain_blocks<T: FixedLe>(
    bytes: &[u8],
    base: u32,
    rows: &mut Vec<u32>,
    sink: &mut BufferedSink<T>,
    pred: impl Fn(T) -> bool,
) -> usize {
    const LANES: usize = 16;
    let initial = rows.len();
    let mut consumed = 0;
    for block in bytes.chunks_exact(LANES * T::SIZE) {
        let mut hits = 0u16;
        for lane in 0..LANES {
            let value = T::read_at(block, lane);
            hits |= u16::from(pred(value)) << lane;
        }
        while hits != 0 {
            let lane = hits.trailing_zeros();
            hits &= hits - 1;
            rows.push(base + consumed as u32 + lane);
            if !sink.discard {
                sink.push(T::read_at(block, lane as usize));
            }
        }
        consumed += LANES;
        // When many keys match, the branchless write loop is cheaper.
        if consumed == 256 && rows.len() - initial > consumed / 8 {
            break;
        }
    }
    consumed
}

/// Filters a non-null fixed-width PLAIN page directly from `values_buf` into `(out_active, sink)`.
pub fn filter_plain_page_in_place(
    compiled: &CompiledPreds<'_>,
    values_buf: &[u8],
    mut slice: PageSlice<'_>,
    out_active: &mut Vec<u32>,
    sink: &mut TypedSink,
) {
    #[inline]
    fn run_plain_impl<T: FixedLe, const DISCARD: bool>(
        values_buf: &[u8],
        slice: PageSlice<'_>,
        out_active: &mut Vec<u32>,
        sink: &mut BufferedSink<T>,
        mut pred: impl FnMut(T) -> bool,
    ) {
        let sz = T::SIZE;
        let mut m_buf = [0u32; 64];
        let mut v_buf = [T::default(); 64];
        let mut n = 0usize;
        if let Some(act) = slice.active {
            for &m_row in act {
                let off = slice.physical_row(m_row) * sz;
                let v = T::from_le_slice(&values_buf[off..off + sz]);
                let hit = usize::from(pred(v));
                m_buf[n] = m_row;
                if !DISCARD {
                    v_buf[n] = v;
                }
                n += hit;
                if n == 64 {
                    out_active.extend_from_slice(&m_buf);
                    if !DISCARD {
                        sink.extend_slice(&v_buf);
                    }
                    n = 0;
                }
            }
        } else {
            let base_m = slice.base_morsel_row();
            let raw = &values_buf[slice.local_start * sz..slice.local_end * sz];
            for (rel, chunk) in raw.chunks_exact(sz).enumerate() {
                let v = T::from_le_slice(chunk);
                let hit = usize::from(pred(v));
                m_buf[n] = base_m + rel as u32;
                if !DISCARD {
                    v_buf[n] = v;
                }
                n += hit;
                if n == 64 {
                    out_active.extend_from_slice(&m_buf);
                    if !DISCARD {
                        sink.extend_slice(&v_buf);
                    }
                    n = 0;
                }
            }
        }
        if n > 0 {
            out_active.extend_from_slice(&m_buf[..n]);
            if !DISCARD {
                sink.extend_slice(&v_buf[..n]);
            }
        }
    }

    #[inline]
    fn run_plain<T: FixedLe>(
        values_buf: &[u8],
        slice: PageSlice<'_>,
        out_active: &mut Vec<u32>,
        sink: &mut BufferedSink<T>,
        pred: impl FnMut(T) -> bool,
    ) {
        if sink.discard {
            run_plain_impl::<T, true>(values_buf, slice, out_active, sink, pred);
        } else {
            run_plain_impl::<T, false>(values_buf, slice, out_active, sink, pred);
        }
    }

    let consumed = if slice.active.is_none() && slice.local_end - slice.local_start >= 256 {
        let base = slice.base_morsel_row();
        match (compiled, &mut *sink) {
            (
                CompiledPreds::I32(CompiledI32::SingleRfBitset { min, span, bitset }),
                TypedSink::I32(s),
            ) => probe_plain_blocks(
                &values_buf[slice.local_start * 4..slice.local_end * 4],
                base,
                out_active,
                s,
                |v| rf_bitset_i32(v, *min, *span, bitset),
            ),
            (
                CompiledPreds::I64(CompiledI64::SingleRfBitset { min, span, bitset }),
                TypedSink::I64(s),
            ) => probe_plain_blocks(
                &values_buf[slice.local_start * 8..slice.local_end * 8],
                base,
                out_active,
                s,
                |v| rf_bitset_i64(v, *min, *span, bitset),
            ),
            _ => 0,
        }
    } else {
        0
    };
    slice.local_start += consumed;
    slice.ov_start += consumed;
    if slice.local_start == slice.local_end {
        return;
    }

    macro_rules! call_plain {
        ($s:expr, $pred:expr) => {
            run_plain(values_buf, slice, out_active, $s, $pred)
        };
    }

    dispatch_compiled_preds!(compiled, sink, {}, call_plain);
}

/// Evaluates `compiled` directly against `raw_dict_buf` for ONLY the active rows in a non-null
/// RLE_DICTIONARY page (skipping full-dictionary decode AND full-dictionary predicate evaluation!).
/// Uses `O(|act_slice|)` sparse bit-packed random access when `act_slice.len() * 4 < page_rows`.
pub(crate) fn filter_rle_raw_dict_lazy_active(
    compiled: &CompiledPreds<'_>,
    raw_dict_buf: &[u8],
    stream: RleStream<'_>,
    slice: PageSlice<'_>,
    rle_buf: &mut Vec<u32>,
    out_active: &mut Vec<u32>,
    sink: &mut TypedSink,
) -> exn::Result<(), IoError> {
    fn run_lazy<T: FixedLe>(
        raw_dict_buf: &[u8],
        stream: RleStream<'_>,
        slice: PageSlice<'_>,
        rle_buf: &mut Vec<u32>,
        out_active: &mut Vec<u32>,
        sink: &mut BufferedSink<T>,
        mut pred: impl FnMut(T) -> bool,
    ) -> exn::Result<(), IoError> {
        let Some(act_slice) = slice.active else {
            return Ok(());
        };
        let stream = RleStream {
            dict_len: raw_dict_buf.len() / T::SIZE,
            ..stream
        };
        let mut m_buf = [0u32; 64];
        let mut v_buf = [T::default(); 64];
        let mut n = 0usize;

        if act_slice.len().saturating_mul(4) < stream.non_null_count {
            visit_rle_sparse(
                stream,
                slice.morsel_start,
                slice.page_row_base,
                act_slice,
                |m_row, dict_id| {
                    let v = T::read_at(raw_dict_buf, dict_id as usize);
                    let hit = usize::from(pred(v));
                    m_buf[n] = m_row;
                    v_buf[n] = v;
                    n += hit;
                    if n == 64 {
                        out_active.extend_from_slice(&m_buf);
                        sink.extend_slice(&v_buf);
                        n = 0;
                    }
                },
            )?;
        } else {
            decode_dict_ids(
                stream.data,
                stream.bit_width,
                stream.non_null_count,
                stream.dict_len,
                rle_buf,
            )?;
            for &m_row in act_slice {
                let dict_id = rle_buf[slice.physical_row(m_row)];
                let v = T::read_at(raw_dict_buf, dict_id as usize);
                let hit = usize::from(pred(v));
                m_buf[n] = m_row;
                v_buf[n] = v;
                n += hit;
                if n == 64 {
                    out_active.extend_from_slice(&m_buf);
                    sink.extend_slice(&v_buf);
                    n = 0;
                }
            }
        }
        if n > 0 {
            out_active.extend_from_slice(&m_buf[..n]);
            sink.extend_slice(&v_buf[..n]);
        }
        Ok(())
    }

    macro_rules! call_lazy {
        ($s:expr, $pred:expr) => {
            run_lazy(raw_dict_buf, stream, slice, rle_buf, out_active, $s, $pred)
        };
    }

    dispatch_compiled_preds!(compiled, sink, Ok(()), call_lazy)
}
