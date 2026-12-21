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

use super::*;

trait DictIdSink {
    fn stage(&mut self, slot: usize, id: u32);
    fn flush_batch(&mut self, n: usize);
    fn push_repeated(&mut self, id: u32, len: usize);
}

struct DiscardIds;
impl DictIdSink for DiscardIds {
    #[inline(always)]
    fn stage(&mut self, _slot: usize, _id: u32) {}
    #[inline(always)]
    fn flush_batch(&mut self, _n: usize) {}
    #[inline(always)]
    fn push_repeated(&mut self, _id: u32, _len: usize) {}
}

struct CollectIds<'a>(&'a mut Vec<u32>, [u32; 64]);
impl DictIdSink for CollectIds<'_> {
    #[inline(always)]
    fn stage(&mut self, slot: usize, id: u32) {
        self.1[slot] = id;
    }
    #[inline(always)]
    fn flush_batch(&mut self, n: usize) {
        self.0.extend_from_slice(&self.1[..n]);
    }
    #[inline(always)]
    fn push_repeated(&mut self, id: u32, len: usize) {
        self.0.resize(self.0.len() + len, id);
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "The decoder passes parallel predicate and selection buffers to its hot path"
)]
fn filter_rle_dict_dense_with(
    data: &[u8],
    bit_width: u8,
    total_rows: usize,
    local_start: usize,
    local_end: usize,
    base_m: u32,
    dict_pass_words: &[u64],
    dict_len: usize,
    out_active: &mut Vec<u32>,
    mut id_sink: impl DictIdSink,
) -> exn::Result<(), IoError> {
    let mut tmp_m = [0u32; 64];
    let mut n = 0usize;
    let mut m_cur = base_m;
    visit_dict_range(
        data,
        bit_width,
        total_rows,
        local_start,
        local_end,
        dict_len,
        |block| match block {
            IdBlock::Repeated(id, len) => {
                if n > 0 {
                    out_active.extend_from_slice(&tmp_m[..n]);
                    id_sink.flush_batch(n);
                    n = 0;
                }
                if dict_word_is_set_checked(dict_pass_words, id) {
                    out_active.reserve(len);
                    for k in 0..len {
                        out_active.push(m_cur + k as u32);
                    }
                    id_sink.push_repeated(id, len);
                }
                m_cur += len as u32;
            }
            IdBlock::Values(ids) => {
                if n + ids.len() > tmp_m.len() {
                    out_active.extend_from_slice(&tmp_m[..n]);
                    id_sink.flush_batch(n);
                    n = 0;
                }
                for (k, &id) in ids.iter().enumerate() {
                    let hit = usize::from(dict_word_is_set_checked(dict_pass_words, id));
                    tmp_m[n] = m_cur + k as u32;
                    id_sink.stage(n, id);
                    n += hit;
                }
                m_cur += ids.len() as u32;
            }
        },
    )?;
    if n > 0 {
        out_active.extend_from_slice(&tmp_m[..n]);
        id_sink.flush_batch(n);
    }
    Ok(())
}

/// Fused dense RLE/Bit-Packing unpack + branchless dictionary pass-bitmap filter
/// (`valid_bm.is_none()`, `active_in.is_none()`), avoiding materializing a 524 KB `rle_buf`
/// and eliminating branch mispredictions on medium-selectivity predicates.
#[expect(
    clippy::too_many_arguments,
    reason = "The decoder passes parallel predicate and selection buffers to its hot path"
)]
pub fn filter_rle_dict_dense(
    data: &[u8],
    bit_width: u8,
    total_rows: usize,
    local_start: usize,
    local_end: usize,
    base_m: u32,
    dict_pass_words: &[u64],
    dict_len: usize,
    out_active: &mut Vec<u32>,
    kept_dict_ids: Option<&mut Vec<u32>>,
) -> exn::Result<(), IoError> {
    if let Some(ids) = kept_dict_ids {
        filter_rle_dict_dense_with(
            data,
            bit_width,
            total_rows,
            local_start,
            local_end,
            base_m,
            dict_pass_words,
            dict_len,
            out_active,
            CollectIds(ids, [0u32; 64]),
        )
    } else {
        filter_rle_dict_dense_with(
            data,
            bit_width,
            total_rows,
            local_start,
            local_end,
            base_m,
            dict_pass_words,
            dict_len,
            out_active,
            DiscardIds,
        )
    }
}

macro_rules! dispatch_int_compiled {
    ($c:expr, $s:expr, $rf_bitset:ident, $hash_expr:expr, $on_false:expr, $run:ident) => {
        match $c {
            compiled_pred::CompiledInt::AlwaysFalse => $on_false,
            compiled_pred::CompiledInt::AlwaysTrue => $run!($s, |_| true),
            compiled_pred::CompiledInt::SingleRfBitset { min, span, bitset } => {
                let (min, span, bitset) = (*min, *span, *bitset);
                $run!($s, move |v| $rf_bitset(v, min, span, bitset))
            }
            compiled_pred::CompiledInt::SingleRfBloom { min, max, bloom } => {
                let (min, max, bloom) = (*min, *max, *bloom);
                let blocks = bloom.blocks_slice();
                if let Some(rb) = bloom.range_block() {
                    $run!($s, move |v| {
                        if v < min || v > max {
                            return false;
                        }
                        let v64 = $hash_expr(v) as i64;
                        rb.block_index(v64).is_some_and(|idx| {
                            let m = goose_vector::runtime_filter::probe_mask_for_hash(hash_u64(
                                v64 as u64,
                            ));
                            (blocks[idx] & m) == m
                        })
                    })
                } else {
                    let mask = blocks.len() - 1;
                    $run!($s, move |v| {
                        if v < min || v > max {
                            return false;
                        }
                        let h = hash_u64($hash_expr(v));
                        let m = goose_vector::runtime_filter::probe_mask_for_hash(h);
                        (blocks[(h as usize) & mask] & m) == m
                    })
                }
            }
            compiled_pred::CompiledInt::SingleBetween { lo, hi } => {
                let (lo, hi) = (*lo, *hi);
                $run!($s, move |v| v >= lo && v <= hi)
            }
            compiled_pred::CompiledInt::SingleCmp { op, lit } => {
                let (op, lit) = (*op, *lit);
                $run!($s, move |v| cmp_ord(v, op, lit))
            }
            compiled_pred::CompiledInt::Multi(atoms) => {
                $run!($s, |v| atoms.iter().all(|a| a.matches(v)))
            }
        }
    };
}

macro_rules! dispatch_float_compiled {
    ($c:expr, $s:expr, $key:path, $on_false:expr, $run:ident) => {
        match $c {
            CompiledFloat::AlwaysFalse => $on_false,
            CompiledFloat::AlwaysTrue => $run!($s, |_| true),
            CompiledFloat::SingleBetween { lo, hi } => {
                let (lo, hi) = (*lo, *hi);
                $run!($s, move |v| (lo..=hi).contains(&$key(v)))
            }
            CompiledFloat::SingleCmp { op, lit } => {
                let (op, lit) = (*op, *lit);
                $run!($s, move |v| cmp_ord($key(v), op, lit))
            }
            CompiledFloat::Multi(atoms) => $run!($s, |v| atoms.iter().all(|a| a.matches($key(v)))),
        }
    };
}

macro_rules! dispatch_compiled_preds {
    ($compiled:expr, $sink:expr, $on_false:expr, $run:ident) => {
        match ($compiled, $sink) {
            (CompiledPreds::I32(c), TypedSink::I32(s)) => dispatch_int_compiled!(
                c,
                s,
                rf_bitset_i32,
                |v: i32| v as i64 as u64,
                $on_false,
                $run
            ),
            (CompiledPreds::I64(c), TypedSink::I64(s)) => {
                dispatch_int_compiled!(c, s, rf_bitset_i64, |v: i64| v as u64, $on_false, $run)
            }
            (CompiledPreds::F32(c), TypedSink::F32(s)) => {
                dispatch_float_compiled!(c, s, goose_vector::OrderedF32, $on_false, $run)
            }
            (CompiledPreds::F64(c), TypedSink::F64(s)) => {
                dispatch_float_compiled!(c, s, goose_vector::OrderedF64, $on_false, $run)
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
#[expect(
    clippy::too_many_arguments,
    reason = "The decoder passes parallel predicate and selection buffers to its hot path"
)]
pub fn filter_plain_page_in_place(
    compiled: &CompiledPreds<'_>,
    values_buf: &[u8],
    morsel_start: usize,
    page_row_base: usize,
    local_start: usize,
    local_end: usize,
    ov_start: usize,
    act_slice: Option<&[u32]>,
    out_active: &mut Vec<u32>,
    sink: &mut TypedSink,
) {
    #[expect(
        clippy::too_many_arguments,
        reason = "Monomorphized PLAIN loop splits discard vs collect at compile time"
    )]
    #[inline]
    fn run_plain_impl<T: FixedLe, const DISCARD: bool>(
        values_buf: &[u8],
        morsel_start: usize,
        page_row_base: usize,
        local_start: usize,
        local_end: usize,
        ov_start: usize,
        act_slice: Option<&[u32]>,
        out_active: &mut Vec<u32>,
        sink: &mut BufferedSink<T>,
        mut pred: impl FnMut(T) -> bool,
    ) {
        let sz = T::SIZE;
        let mut m_buf = [0u32; 64];
        let mut v_buf = [T::default(); 64];
        let mut n = 0usize;
        if let Some(act) = act_slice {
            for &m_row in act {
                let p_row = (morsel_start + m_row as usize) - page_row_base;
                let off = p_row * sz;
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
            let base_m = (ov_start - morsel_start) as u32;
            let slice = &values_buf[local_start * sz..local_end * sz];
            for (rel, chunk) in slice.chunks_exact(sz).enumerate() {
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
        morsel_start: usize,
        page_row_base: usize,
        local_start: usize,
        local_end: usize,
        ov_start: usize,
        act_slice: Option<&[u32]>,
        out_active: &mut Vec<u32>,
        sink: &mut BufferedSink<T>,
        pred: impl FnMut(T) -> bool,
    ) {
        if sink.discard {
            run_plain_impl::<T, true>(
                values_buf,
                morsel_start,
                page_row_base,
                local_start,
                local_end,
                ov_start,
                act_slice,
                out_active,
                sink,
                pred,
            );
        } else {
            run_plain_impl::<T, false>(
                values_buf,
                morsel_start,
                page_row_base,
                local_start,
                local_end,
                ov_start,
                act_slice,
                out_active,
                sink,
                pred,
            );
        }
    }

    let consumed = if act_slice.is_none() && local_end - local_start >= 256 {
        let base = (ov_start - morsel_start) as u32;
        match (compiled, &mut *sink) {
            (
                CompiledPreds::I32(CompiledI32::SingleRfBitset { min, span, bitset }),
                TypedSink::I32(s),
            ) => probe_plain_blocks(
                &values_buf[local_start * 4..local_end * 4],
                base,
                out_active,
                s,
                |v| rf_bitset_i32(v, *min, *span, bitset),
            ),
            (
                CompiledPreds::I64(CompiledI64::SingleRfBitset { min, span, bitset }),
                TypedSink::I64(s),
            ) => probe_plain_blocks(
                &values_buf[local_start * 8..local_end * 8],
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
    let local_start = local_start + consumed;
    let ov_start = ov_start + consumed;
    if local_start == local_end {
        return;
    }

    macro_rules! call_plain {
        ($s:expr, $pred:expr) => {
            run_plain(
                values_buf,
                morsel_start,
                page_row_base,
                local_start,
                local_end,
                ov_start,
                act_slice,
                out_active,
                $s,
                $pred,
            )
        };
    }

    dispatch_compiled_preds!(compiled, sink, {}, call_plain);
}

/// Evaluates `compiled` directly against `raw_dict_buf` for ONLY the active rows in a non-null
/// RLE_DICTIONARY page (skipping full-dictionary decode AND full-dictionary predicate evaluation!).
/// Uses `O(|act_slice|)` sparse bit-packed random access when `act_slice.len() * 4 < page_rows`.
#[expect(
    clippy::too_many_arguments,
    reason = "The decoder passes parallel predicate and selection buffers to its hot path"
)]
fn filter_rle_raw_dict_lazy_active(
    compiled: &CompiledPreds<'_>,
    raw_dict_buf: &[u8],
    rle_data: &[u8],
    bit_width: u8,
    non_null_count: usize,
    morsel_start: usize,
    page_row_base: usize,
    act_slice: &[u32],
    rle_buf: &mut Vec<u32>,
    out_active: &mut Vec<u32>,
    sink: &mut TypedSink,
) -> exn::Result<(), IoError> {
    #[expect(
        clippy::too_many_arguments,
        reason = "The decoder passes parallel predicate and selection buffers to its hot path"
    )]
    fn run_lazy<T: FixedLe>(
        raw_dict_buf: &[u8],
        rle_data: &[u8],
        bit_width: u8,
        non_null_count: usize,
        morsel_start: usize,
        page_row_base: usize,
        act_slice: &[u32],
        rle_buf: &mut Vec<u32>,
        out_active: &mut Vec<u32>,
        sink: &mut BufferedSink<T>,
        mut pred: impl FnMut(T) -> bool,
    ) -> exn::Result<(), IoError> {
        let mut m_buf = [0u32; 64];
        let mut v_buf = [T::default(); 64];
        let mut n = 0usize;

        if act_slice.len().saturating_mul(4) < non_null_count {
            visit_rle_sparse(
                rle_data,
                bit_width,
                non_null_count,
                morsel_start,
                page_row_base,
                act_slice,
                raw_dict_buf.len() / T::SIZE,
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
                rle_data,
                bit_width,
                non_null_count,
                raw_dict_buf.len() / T::SIZE,
                rle_buf,
            )?;
            for &m_row in act_slice {
                let p_row = (morsel_start + m_row as usize) - page_row_base;
                let dict_id = rle_buf[p_row];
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
            run_lazy(
                raw_dict_buf,
                rle_data,
                bit_width,
                non_null_count,
                morsel_start,
                page_row_base,
                act_slice,
                rle_buf,
                out_active,
                $s,
                $pred,
            )
        };
    }

    dispatch_compiled_preds!(compiled, sink, Ok(()), call_lazy)
}

#[expect(
    clippy::too_many_arguments,
    reason = "Shared sparse/dense RLE active-row dictionary filter loop"
)]
fn filter_rle_active_sink(
    rle_data: &[u8],
    bit_width: u8,
    non_null_count: usize,
    morsel_start: usize,
    page_row_base: usize,
    act_slice: &[u32],
    dict_len: usize,
    rle_buf: &mut Vec<u32>,
    out_active: &mut Vec<u32>,
    mut id_sink: impl DictIdSink,
    mut pass: impl FnMut(u32) -> bool,
) -> exn::Result<(), IoError> {
    let mut rows = [0u32; 64];
    let mut used = 0usize;
    let mut emit = |m_row, id| {
        rows[used] = m_row;
        id_sink.stage(used, id);
        used += usize::from(pass(id));
        if used == rows.len() {
            out_active.extend_from_slice(&rows);
            id_sink.flush_batch(used);
            used = 0;
        }
    };
    if act_slice.len().saturating_mul(4) < non_null_count {
        visit_rle_sparse(
            rle_data,
            bit_width,
            non_null_count,
            morsel_start,
            page_row_base,
            act_slice,
            dict_len,
            emit,
        )?;
    } else {
        decode_dict_ids(rle_data, bit_width, non_null_count, dict_len, rle_buf)?;
        for &m_row in act_slice {
            let p_row = (morsel_start + m_row as usize) - page_row_base;
            emit(m_row, rle_buf[p_row]);
        }
    }
    if used > 0 {
        out_active.extend_from_slice(&rows[..used]);
        id_sink.flush_batch(used);
    }
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "Shared sparse/dense RLE active-row dictionary filter loop"
)]
pub fn filter_rle_active_with(
    rle_data: &[u8],
    bit_width: u8,
    non_null_count: usize,
    morsel_start: usize,
    page_row_base: usize,
    act_slice: &[u32],
    dict_len: usize,
    rle_buf: &mut Vec<u32>,
    out_active: &mut Vec<u32>,
    kept_dict_ids: Option<&mut Vec<u32>>,
    pass: impl FnMut(u32) -> bool,
) -> exn::Result<(), IoError> {
    if let Some(ids) = kept_dict_ids {
        filter_rle_active_sink(
            rle_data,
            bit_width,
            non_null_count,
            morsel_start,
            page_row_base,
            act_slice,
            dict_len,
            rle_buf,
            out_active,
            CollectIds(ids, [0u32; 64]),
            pass,
        )
    } else {
        filter_rle_active_sink(
            rle_data,
            bit_width,
            non_null_count,
            morsel_start,
            page_row_base,
            act_slice,
            dict_len,
            rle_buf,
            out_active,
            DiscardIds,
            pass,
        )
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Shared nullable RLE dictionary active/dense filter loop"
)]
fn filter_rle_nullable_sink(
    bm: &Bitmap,
    rle_data: &[u8],
    bit_width: u8,
    non_null_count: usize,
    dict_len: usize,
    local_start: usize,
    local_end: usize,
    ov_start: usize,
    morsel_start: usize,
    page_active: Option<&[u32]>,
    rle_buf: &mut Vec<u32>,
    out_active: &mut Vec<u32>,
    mut id_sink: impl DictIdSink,
    mut pass: impl FnMut(u32) -> bool,
) -> exn::Result<(), IoError> {
    if local_start >= local_end || page_active.is_some_and(<[u32]>::is_empty) {
        return Ok(());
    }
    decode_dict_ids(rle_data, bit_width, non_null_count, dict_len, rle_buf)?;
    let mut val_cursor = if local_start > 0 {
        bm.slice(0, local_start).count_ones()
    } else {
        0
    };
    let valid = bm.slice(local_start, local_end - local_start);
    let base = (ov_start - morsel_start) as u32;
    let mut rows_buf = [0u32; 64];
    if let Some(rows) = page_active {
        debug_assert!(rows.windows(2).all(|w| w[0] < w[1]));
        let mut cur_word = 0usize;
        let mut cur_bits = valid.get_word(0);
        let mut word_val_base = val_cursor;
        let mut used = 0usize;
        for &row in rows {
            let rel = (row - base) as usize;
            let target_word = rel >> 6;
            while cur_word < target_word {
                word_val_base += cur_bits.count_ones() as usize;
                cur_word += 1;
                cur_bits = valid.get_word(cur_word);
            }
            let mask = 1u64 << (rel & 63);
            if cur_bits & mask != 0 {
                let prefix_ones = (cur_bits & (mask - 1)).count_ones() as usize;
                let id = rle_buf[word_val_base + prefix_ones];
                rows_buf[used] = row;
                id_sink.stage(used, id);
                used += usize::from(pass(id));
                if used == rows_buf.len() {
                    out_active.extend_from_slice(&rows_buf);
                    id_sink.flush_batch(used);
                    used = 0;
                }
            }
        }
        if used > 0 {
            out_active.extend_from_slice(&rows_buf[..used]);
            id_sink.flush_batch(used);
        }
    } else {
        for w in 0..valid.num_words() {
            let mut bits = valid.get_word(w);
            if bits == 0 {
                continue;
            }
            let word_base = base + (w * 64) as u32;
            let mut used = 0usize;
            if bits == u64::MAX {
                for (i, &id) in rle_buf[val_cursor..val_cursor + 64].iter().enumerate() {
                    rows_buf[used] = word_base + i as u32;
                    id_sink.stage(used, id);
                    used += usize::from(pass(id));
                }
                val_cursor += 64;
            } else {
                while bits != 0 {
                    let tz = bits.trailing_zeros();
                    bits &= bits - 1;
                    let id = rle_buf[val_cursor];
                    val_cursor += 1;
                    rows_buf[used] = word_base + tz;
                    id_sink.stage(used, id);
                    used += usize::from(pass(id));
                }
            }
            if used > 0 {
                out_active.extend_from_slice(&rows_buf[..used]);
                id_sink.flush_batch(used);
            }
        }
    }
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "Shared nullable RLE dictionary active/dense filter loop"
)]
pub fn filter_rle_nullable_with(
    bm: &Bitmap,
    rle_data: &[u8],
    bit_width: u8,
    non_null_count: usize,
    dict_len: usize,
    local_start: usize,
    local_end: usize,
    ov_start: usize,
    morsel_start: usize,
    page_active: Option<&[u32]>,
    rle_buf: &mut Vec<u32>,
    out_active: &mut Vec<u32>,
    kept_dict_ids: Option<&mut Vec<u32>>,
    pass: impl FnMut(u32) -> bool,
) -> exn::Result<(), IoError> {
    if let Some(ids) = kept_dict_ids {
        filter_rle_nullable_sink(
            bm,
            rle_data,
            bit_width,
            non_null_count,
            dict_len,
            local_start,
            local_end,
            ov_start,
            morsel_start,
            page_active,
            rle_buf,
            out_active,
            CollectIds(ids, [0u32; 64]),
            pass,
        )
    } else {
        filter_rle_nullable_sink(
            bm,
            rle_data,
            bit_width,
            non_null_count,
            dict_len,
            local_start,
            local_end,
            ov_start,
            morsel_start,
            page_active,
            rle_buf,
            out_active,
            DiscardIds,
            pass,
        )
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Fast path when every dictionary entry satisfies the predicate"
)]
pub fn filter_rle_all_pass(
    valid_bm: Option<&Bitmap>,
    rle_data: &[u8],
    bit_width: u8,
    non_null_count: usize,
    dict_len: usize,
    local_start: usize,
    local_end: usize,
    ov_start: usize,
    ov_end: usize,
    morsel_start: usize,
    page_row_base: usize,
    page_active: Option<&[u32]>,
    rle_buf: &mut Vec<u32>,
    out_active: &mut Vec<u32>,
    kept_dict_ids: Option<&mut Vec<u32>>,
) -> exn::Result<(), IoError> {
    let lo = (ov_start - morsel_start) as u32;
    let hi = (ov_end - morsel_start) as u32;
    match (valid_bm, page_active, kept_dict_ids) {
        (None, Some(rows), None) => {
            out_active.extend_from_slice(rows);
        }
        (None, None, None) => {
            out_active.extend(lo..hi);
        }
        (Some(bm), Some(rows), None) => {
            let mut buf = [0u32; 64];
            let mut used = 0usize;
            for &row in rows {
                buf[used] = row;
                used += usize::from(bm.is_set(morsel_start + row as usize - page_row_base));
                if used == buf.len() {
                    out_active.extend_from_slice(&buf);
                    used = 0;
                }
            }
            if used > 0 {
                out_active.extend_from_slice(&buf[..used]);
            }
        }
        (Some(bm), None, None) => {
            let valid = bm.slice(local_start, local_end - local_start);
            let mut buf = [0u32; 64];
            for w in 0..valid.num_words() {
                let mut bits = valid.get_word(w);
                if bits == 0 {
                    continue;
                }
                let word_base = lo + (w * 64) as u32;
                if bits == u64::MAX {
                    out_active.extend(word_base..word_base + 64);
                    continue;
                }
                let mut used = 0usize;
                while bits != 0 {
                    buf[used] = word_base + bits.trailing_zeros();
                    used += 1;
                    bits &= bits - 1;
                }
                out_active.extend_from_slice(&buf[..used]);
            }
        }
        (None, None, Some(ids)) => {
            out_active.extend(lo..hi);
            visit_dict_range(
                rle_data,
                bit_width,
                non_null_count,
                local_start,
                local_end,
                dict_len,
                |block| match block {
                    IdBlock::Repeated(id, len) => ids.resize(ids.len() + len, id),
                    IdBlock::Values(vals) => ids.extend_from_slice(vals),
                },
            )?;
        }
        (None, Some(rows), Some(ids)) => {
            filter_rle_active_with(
                rle_data,
                bit_width,
                non_null_count,
                morsel_start,
                page_row_base,
                rows,
                dict_len,
                rle_buf,
                out_active,
                Some(ids),
                |_| true,
            )?;
        }
        (Some(bm), None, Some(ids)) => {
            decode_dict_ids(rle_data, bit_width, non_null_count, dict_len, rle_buf)?;
            let mut val_cursor = if local_start > 0 {
                bm.slice(0, local_start).count_ones()
            } else {
                0
            };
            let valid = bm.slice(local_start, local_end - local_start);
            let mut buf = [0u32; 64];
            for w in 0..valid.num_words() {
                let mut bits = valid.get_word(w);
                if bits == 0 {
                    continue;
                }
                let word_base = lo + (w * 64) as u32;
                if bits == u64::MAX {
                    out_active.extend(word_base..word_base + 64);
                    ids.extend_from_slice(&rle_buf[val_cursor..val_cursor + 64]);
                    val_cursor += 64;
                    continue;
                }
                let cnt = bits.count_ones() as usize;
                ids.extend_from_slice(&rle_buf[val_cursor..val_cursor + cnt]);
                val_cursor += cnt;
                let mut used = 0usize;
                while bits != 0 {
                    buf[used] = word_base + bits.trailing_zeros();
                    used += 1;
                    bits &= bits - 1;
                }
                out_active.extend_from_slice(&buf[..used]);
            }
        }
        (Some(bm), Some(rows), Some(ids)) => {
            filter_rle_nullable_with(
                bm,
                rle_data,
                bit_width,
                non_null_count,
                dict_len,
                local_start,
                local_end,
                ov_start,
                morsel_start,
                Some(rows),
                rle_buf,
                out_active,
                Some(ids),
                |_| true,
            )?;
        }
    }
    Ok(())
}

/// Evaluates all predicates of one filter stage natively on a single column chunk over morsel
/// window `[morsel_start .. morsel_start + morsel_rows)`.
/// Returns:
/// - `Ok(None)` if this column chunk uses an unsupported encoding (caller falls back to
///   `ColumnReader`),
/// - `Ok(Some((surviving_morsel_rows, cached_column_opt)))` otherwise.
#[expect(
    clippy::too_many_arguments,
    reason = "The decoder passes parallel predicate and selection buffers to its hot path"
)]
pub fn filter_column_morsel(
    pread: &impl ChunkRangeReader,
    rg_meta: &RowGroupMetaData,
    col_idx: usize,
    dt: &DataType,
    morsel_start: usize,
    morsel_rows: usize,
    active_in: Option<&[u32]>,
    preds: &[EarlyPredicate],
    keep_values: bool,
) -> exn::Result<FilteredColumn, IoError> {
    filter_column_morsel_with_loader(
        rg_meta,
        col_idx,
        dt,
        morsel_start,
        morsel_rows,
        active_in,
        preds,
        keep_values,
        |start, len| pread.read_column_chunk(start, len),
    )
}

/// Evaluates all predicates of one filter stage natively on a single column chunk provided by
/// `load_chunk`.
#[expect(
    clippy::too_many_arguments,
    reason = "The decoder passes parallel predicate and selection buffers to its hot path"
)]
pub fn filter_column_morsel_with_loader<F>(
    rg_meta: &RowGroupMetaData,
    col_idx: usize,
    dt: &DataType,
    morsel_start: usize,
    morsel_rows: usize,
    active_in: Option<&[u32]>,
    preds: &[EarlyPredicate],
    keep_values: bool,
    load_chunk: F,
) -> exn::Result<FilteredColumn, IoError>
where
    F: FnOnce(u64, usize) -> exn::Result<ColumnChunkSlice, IoError>,
{
    if morsel_rows == 0 {
        return Ok(Some((Vec::new(), None)));
    }
    let morsel_end = morsel_start
        .checked_add(morsel_rows)
        .ok_or_else(|| IoError::data_corruption("Parquet morsel row range overflow"))?;
    let col_meta = rg_meta.column(col_idx);
    if !supports_native_col(rg_meta, col_idx, dt) {
        return Ok(None);
    }
    let max_def = col_meta.column_descr().max_def_level();

    let compiled = crate::schema::is_direct_fixed_storage(col_meta.column_descr(), dt)
        .then(|| CompiledPreds::compile(dt, preds))
        .flatten();
    if compiled
        .as_ref()
        .is_some_and(CompiledPreds::is_always_false)
    {
        return Ok(Some((Vec::new(), None)));
    }
    if let Some(act) = active_in
        && act.is_empty()
    {
        return Ok(Some((Vec::new(), None)));
    }

    let chunk_slice = load_column_chunk_slice(col_meta, load_chunk)?;
    filter_column_morsel_from_chunk(
        chunk_slice,
        rg_meta,
        col_meta,
        max_def,
        dt,
        morsel_start,
        morsel_rows,
        morsel_end,
        active_in,
        compiled,
        preds,
        keep_values,
    )
}

pub fn dictionary_may_match(
    col_meta: &ColumnChunkMetaData,
    dt: &DataType,
    preds: &[EarlyPredicate],
    bytes: &[u8],
) -> exn::Result<bool, IoError> {
    // Dictionary-only probing cannot answer IS NULL on nullable columns.
    if !is_all_dictionary_encoded(col_meta)
        || preds.iter().any(|p| matches!(p, EarlyPredicate::IsNull))
    {
        return Ok(true);
    }
    let mut scanner = FastPageScanner::new(bytes);
    let raw = match scanner.next_page() {
        Ok(Some(raw)) => raw,
        _ => return Ok(true),
    };
    let RawPageKind::Dictionary { num_values } = raw.kind else {
        return Ok(true);
    };
    let mut guard = ScratchGuard::acquire();
    if !matches!(
        col_meta.compression(),
        Compression::UNCOMPRESSED
            | Compression::SNAPPY
            | Compression::LZ4_RAW
            | Compression::ZSTD(_)
    ) {
        return Ok(true);
    }
    let data = decompress_raw_page(
        col_meta.compression(),
        raw.compressed,
        raw.uncompressed_size,
        true,
        0,
        &mut guard.0.dict_buf,
    )?;
    if col_meta.column_type() == PhysicalType::BYTE_ARRAY
        && let Some(pass) =
            super::dictionary_bytes::eval_plain_bytes(dt, preds, data, num_values, None)?
    {
        return Ok(pass.active_count() != 0);
    }
    let vec = decode_plain_values(data, num_values, dt, col_meta)?;
    Ok(eval_early_predicates(preds, &vec, None)?.active_count() != 0)
}

fn unsigned_equality_storage(
    dt: &DataType,
    predicates: &[EarlyPredicate],
) -> Option<(DataType, Vec<EarlyPredicate>)> {
    let storage = match dt {
        DataType::UInt32 => DataType::Int32,
        DataType::UInt64 => DataType::Int64,
        _ => return None,
    };
    let bits = |literal: &ScalarValue| match (literal, dt) {
        (ScalarValue::UInt32(value), DataType::UInt32) => Some(ScalarValue::Int32(*value as i32)),
        (ScalarValue::UInt64(value), DataType::UInt64) => Some(ScalarValue::Int64(*value as i64)),
        _ => None,
    };
    // Bit casts preserve equality, but signed order is different above the sign bit.
    // Narrower physical declarations still require their full width validation.
    let physical = predicates
        .iter()
        .map(|predicate| {
            Some(match predicate {
                EarlyPredicate::Cmp {
                    op: op @ (BinaryOp::Eq | BinaryOp::NotEq),
                    lit,
                } => EarlyPredicate::Cmp {
                    op: *op,
                    lit: bits(lit)?,
                },
                EarlyPredicate::InSet(values) => {
                    EarlyPredicate::InSet(values.iter().map(bits).collect::<Option<Vec<_>>>()?)
                }
                EarlyPredicate::IsNull | EarlyPredicate::IsNotNull => predicate.clone(),
                _ => return None,
            })
        })
        .collect::<Option<Vec<_>>>()?;
    Some((storage, physical))
}

fn non_fixed_dictionary<'a>(
    col_meta: &ColumnChunkMetaData,
    dt: &DataType,
    preds: &[EarlyPredicate],
    compressed: &'a [u8],
    raw: &[u8],
    values: usize,
    keep_values: bool,
) -> exn::Result<(DictionaryValues<'a>, SelectivityVector), IoError> {
    if col_meta.column_type() == PhysicalType::BYTE_ARRAY {
        let mut offsets = Vec::new();
        if let Some(pass) = super::dictionary_bytes::eval_plain_bytes(
            dt,
            preds,
            raw,
            values,
            keep_values.then_some(&mut offsets),
        )? {
            let values = if keep_values {
                let buf = if col_meta.compression() == Compression::UNCOMPRESSED {
                    DictBytes::Chunk(compressed)
                } else {
                    DictBytes::Scratch(raw.len())
                };
                DictionaryValues::Bytes { buf, offsets }
            } else {
                DictionaryValues::Omitted
            };
            return Ok((values, pass));
        }
    }
    let vector = decode_plain_values(raw, values, dt, col_meta)?;
    let pass = eval_early_predicates(preds, &vector, None)?;
    let values = if keep_values {
        DictionaryValues::Vector(vector)
    } else {
        DictionaryValues::Omitted
    };
    Ok((values, pass))
}

/// Translate sorted hits from the packed non-null values back to morsel rows.
/// Skip whole validity words until a match needs a position inside one.
pub fn restore_packed_positions(rows: &mut [u32], valid: &Bitmap, base: u32) {
    let mut next = 0;
    let mut rank = base;
    for w in 0..valid.num_words() {
        if next == rows.len() {
            break;
        }
        let mut bits = valid.get_word(w);
        let end = rank + bits.count_ones();
        let start = base + (w * 64) as u32;
        while next < rows.len() && rows[next] < end {
            let hit = rows[next];
            if bits == u64::MAX {
                rows[next] = start + (hit - rank);
            } else {
                while rank < hit {
                    bits &= bits - 1;
                    rank += 1;
                }
                rows[next] = start + bits.trailing_zeros();
            }
            next += 1;
        }
        rank = end;
    }
    debug_assert_eq!(next, rows.len());
}

struct RleDictPage<'a> {
    valid_bm: Option<&'a Bitmap>,
    rle_data: &'a [u8],
    bit_width: u8,
    non_null_count: usize,
    dict_len: usize,
    pass_count: usize,
    local_start: usize,
    local_end: usize,
    ov_start: usize,
    ov_end: usize,
    morsel_start: usize,
    page_row_base: usize,
    page_active: Option<&'a [u32]>,
    init_cap: usize,
    keep_values: bool,
}

fn filter_rle_dict_page(
    p: RleDictPage<'_>,
    pass_words: Option<&[u64]>,
    rle_buf: &mut Vec<u32>,
    out_active: &mut Vec<u32>,
    kept_dict_ids: &mut Vec<u32>,
    selected: impl Fn(u32) -> bool,
) -> exn::Result<(), IoError> {
    if p.pass_count == 0 {
        return Ok(());
    }
    if p.keep_values && kept_dict_ids.capacity() == 0 {
        kept_dict_ids.reserve(p.init_cap);
    }
    let kept = p.keep_values.then_some(kept_dict_ids);
    if p.pass_count == p.dict_len {
        return filter_rle_all_pass(
            p.valid_bm,
            p.rle_data,
            p.bit_width,
            p.non_null_count,
            p.dict_len,
            p.local_start,
            p.local_end,
            p.ov_start,
            p.ov_end,
            p.morsel_start,
            p.page_row_base,
            p.page_active,
            rle_buf,
            out_active,
            kept,
        );
    }
    match p.valid_bm {
        None => {
            if let Some(act_slice) = p.page_active {
                filter_rle_active_with(
                    p.rle_data,
                    p.bit_width,
                    p.non_null_count,
                    p.morsel_start,
                    p.page_row_base,
                    act_slice,
                    p.dict_len,
                    rle_buf,
                    out_active,
                    kept,
                    selected,
                )
            } else {
                let base_m = (p.ov_start - p.morsel_start) as u32;
                if let Some(words) = pass_words {
                    filter_rle_dict_dense(
                        p.rle_data,
                        p.bit_width,
                        p.non_null_count,
                        p.local_start,
                        p.local_end,
                        base_m,
                        words,
                        p.dict_len,
                        out_active,
                        kept,
                    )
                } else {
                    decode_dict_ids(
                        p.rle_data,
                        p.bit_width,
                        p.non_null_count,
                        p.dict_len,
                        rle_buf,
                    )?;
                    let mut kept = kept;
                    for (rel, &dict_id) in rle_buf[p.local_start..p.local_end].iter().enumerate() {
                        if selected(dict_id) {
                            out_active.push(base_m + rel as u32);
                            if let Some(ids) = kept.as_deref_mut() {
                                ids.push(dict_id);
                            }
                        }
                    }
                    Ok(())
                }
            }
        }
        Some(bm) => {
            if let Some(words) = pass_words
                && p.page_active.is_none()
                && p.local_start == 0
                && p.local_end == bm.len()
                && p.pass_count <= p.dict_len / 8
            {
                // For a sparse dictionary, unpack and filter in blocks. Process the entire
                // ID stream so validation still sees every code; only hits need physical rows.
                let before = out_active.len();
                let base = (p.ov_start - p.morsel_start) as u32;
                filter_rle_dict_dense(
                    p.rle_data,
                    p.bit_width,
                    p.non_null_count,
                    0,
                    p.non_null_count,
                    base,
                    words,
                    p.dict_len,
                    out_active,
                    kept,
                )?;
                restore_packed_positions(&mut out_active[before..], bm, base);
                Ok(())
            } else {
                filter_rle_nullable_with(
                    bm,
                    p.rle_data,
                    p.bit_width,
                    p.non_null_count,
                    p.dict_len,
                    p.local_start,
                    p.local_end,
                    p.ov_start,
                    p.morsel_start,
                    p.page_active,
                    rle_buf,
                    out_active,
                    kept,
                    selected,
                )
            }
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "The decoder passes parallel predicate and selection buffers to its hot path"
)]
fn filter_column_morsel_from_chunk(
    chunk_slice: ColumnChunkSlice,
    rg_meta: &RowGroupMetaData,
    col_meta: &ColumnChunkMetaData,
    max_def: i16,
    dt: &DataType,
    morsel_start: usize,
    morsel_rows: usize,
    morsel_end: usize,
    active_in: Option<&[u32]>,
    compiled: Option<CompiledPreds>,
    preds: &[EarlyPredicate],
    keep_values: bool,
) -> exn::Result<FilteredColumn, IoError> {
    let nulls = preds.iter().any(|p| matches!(p, EarlyPredicate::IsNull));
    let non_nulls = preds.iter().any(|p| matches!(p, EarlyPredicate::IsNotNull));
    if nulls && !preds.iter().all(|p| matches!(p, EarlyPredicate::IsNull)) {
        return Ok(Some((vec![], None)));
    }
    let validity_only =
        nulls || non_nulls && preds.iter().all(|p| matches!(p, EarlyPredicate::IsNotNull));
    if non_nulls && !validity_only {
        // All remaining comparison and membership predicates reject NULL.
        let rest = preds
            .iter()
            .filter(|p| !matches!(p, EarlyPredicate::IsNotNull))
            .cloned()
            .collect::<Vec<_>>();
        return filter_column_morsel_from_chunk(
            chunk_slice,
            rg_meta,
            col_meta,
            max_def,
            dt,
            morsel_start,
            morsel_rows,
            morsel_end,
            active_in,
            crate::schema::is_direct_fixed_storage(col_meta.column_descr(), dt)
                .then(|| CompiledPreds::compile(dt, &rest))
                .flatten(),
            &rest,
            keep_values,
        );
    }
    if let DataType::Decimal(p, s) = dt
        && let Some(storage) = decimal::storage(col_meta)
        && let Some(physical) = decimal::predicates(preds, dt, &storage)
    {
        let compiled = CompiledPreds::compile(&storage, &physical);
        let Some((rows, cache)) = filter_column_morsel_from_chunk(
            chunk_slice,
            rg_meta,
            col_meta,
            max_def,
            &storage,
            morsel_start,
            morsel_rows,
            morsel_end,
            active_in,
            compiled,
            &physical,
            keep_values,
        )?
        else {
            return Ok(None);
        };
        let cache = cache
            .map(|c| decimal::widen_cached(c, &rows, &storage, *p, *s))
            .transpose()?;
        return Ok(Some((rows, cache)));
    }
    if let Some((storage, physical)) = unsigned_equality_storage(dt, preds) {
        let Some((rows, cache)) = filter_column_morsel_from_chunk(
            chunk_slice,
            rg_meta,
            col_meta,
            max_def,
            &storage,
            morsel_start,
            morsel_rows,
            morsel_end,
            active_in,
            CompiledPreds::compile(&storage, &physical),
            &physical,
            keep_values,
        )?
        else {
            return Ok(None);
        };
        let cache = cache
            .map(|cached| {
                let vector = cached.narrow_to(&rows, &storage)?;
                Ok::<_, exn::Exn<IoError>>(CachedFilterCol::Values {
                    active_rows: rows.clone(),
                    vec: decode_parquet_integer(vector, dt)?,
                })
            })
            .transpose()?;
        return Ok(Some((rows, cache)));
    }
    let all_dict_only = is_all_dictionary_encoded(col_meta);
    let dict_mode = if validity_only {
        DictMode::Skip
    } else if active_in.is_none() && all_dict_only {
        DictMode::Eager
    } else {
        DictMode::Defer
    };
    let Some(mut cursor) = ChunkPageCursor::new(
        &chunk_slice,
        rg_meta,
        col_meta,
        morsel_start,
        morsel_start..morsel_end,
        active_in,
        dict_mode,
    )?
    else {
        return Ok(None);
    };
    let compression = cursor.compression();
    let mut scratch_guard = ScratchGuard::acquire();
    let scratch = &mut scratch_guard.0;

    let mut dict_state = FilterDictState::None;
    let init_cap = match active_in {
        Some(a) => a.len(),
        None => {
            let est_sel = preds
                .iter()
                .filter_map(|p| match p {
                    EarlyPredicate::Runtime(rf) => Some(rf.estimated_selectivity),
                    _ => None,
                })
                .fold(1.0f64, f64::min);
            if est_sel < 0.99 {
                let est = ((morsel_rows as f64) * est_sel * 1.15).round() as usize;
                est.clamp(morsel_rows.min(4096), morsel_rows)
            } else {
                morsel_rows.min(131_072)
            }
        }
    };
    let mut out_active = Vec::with_capacity(init_cap);
    let mut kept_dict_ids: Vec<u32> = Vec::new();
    let mut typed_sink: Option<TypedSink> = None;
    let mut plain_pieces: Vec<Vector> = Vec::new();

    struct FilterDictCfg<'c> {
        compression: Compression,
        col_meta: &'c ColumnChunkMetaData,
        dt: &'c DataType,
        compiled: Option<&'c CompiledPreds<'c>>,
        preds: &'c [EarlyPredicate],
        keep_values: bool,
    }
    fn materialize_dict<'a>(
        pd: PendingDict<'a>,
        cfg: &FilterDictCfg<'_>,
        scratch: &mut DecoderScratch,
        lazy_active: Option<&[u32]>,
        short_circuit_empty: bool,
    ) -> exn::Result<Option<FilterDictState<'a>>, IoError> {
        let dict_slice = decompress_raw_page(
            cfg.compression,
            pd.compressed,
            pd.uncompressed_size,
            true,
            0,
            &mut scratch.dict_buf,
        )?;
        let nv = pd.num_values;
        if let Some(comp) = cfg.compiled {
            let buf =
                validate_raw_fixed_dict(pd.compressed, dict_slice, nv, cfg.compression, cfg.dt)?;
            let lazy = lazy_active.is_some_and(|act| act.len().saturating_mul(2) < nv);
            let pass_count = if lazy {
                None
            } else {
                let pass_cnt =
                    eval_compiled_on_raw_dict(comp, dict_slice, nv, &mut scratch.dict_pass_words);
                if pass_cnt == 0 && short_circuit_empty {
                    return Ok(None);
                }
                Some(pass_cnt)
            };
            Ok(Some(FilterDictState::RawFixed {
                buf,
                num_values: nv,
                pass_count,
            }))
        } else {
            let (values, d_sel) = non_fixed_dictionary(
                cfg.col_meta,
                cfg.dt,
                cfg.preds,
                pd.compressed,
                dict_slice,
                nv,
                cfg.keep_values,
            )?;
            if d_sel.active_count() == 0 && short_circuit_empty {
                return Ok(None);
            }
            Ok(Some(FilterDictState::Decoded {
                values,
                pass: d_sel,
            }))
        }
    }
    let dict_cfg = FilterDictCfg {
        compression,
        col_meta,
        dt,
        compiled: compiled.as_ref(),
        preds,
        keep_values,
    };
    let ensure_pass_count = |pass_count: &mut Option<usize>,
                             comp: &CompiledPreds,
                             raw_buf: &[u8],
                             dict_nv: usize,
                             dict_pass_words: &mut Vec<u64>|
     -> usize {
        *pass_count.get_or_insert_with(|| {
            eval_compiled_on_raw_dict(comp, raw_buf, dict_nv, dict_pass_words)
        })
    };
    let flush_kept_dict = |kept_dict_ids: &mut Vec<u32>,
                           dict_state: &FilterDictState<'_>,
                           dict_buf: &[u8],
                           plain_pieces: &mut Vec<Vector>|
     -> exn::Result<(), IoError> {
        if kept_dict_ids.is_empty() {
            return Ok(());
        }
        match dict_state {
            FilterDictState::Decoded { values, .. } => {
                plain_pieces.push(values.take(kept_dict_ids, dt, dict_buf)?);
            }
            FilterDictState::RawFixed { buf, .. } => {
                let mut sink = TypedSink::with_capacity(dt, kept_dict_ids.len()).unwrap();
                sink.push_raw_dict_ids(buf.as_slice(dict_buf), kept_dict_ids);
                plain_pieces.push(sink.finish(None, dt));
            }
            FilterDictState::None => {}
        }
        kept_dict_ids.clear();
        Ok(())
    };

    loop {
        let page = match cursor.next_step()? {
            PageStep::Done => break,
            PageStep::Fallback => return Ok(None),
            PageStep::EagerDict(pd) => {
                let Some(state) = materialize_dict(pd, &dict_cfg, scratch, None, true)? else {
                    return Ok(Some((Vec::new(), None)));
                };
                dict_state = state;
                continue;
            }
            PageStep::Data(page) => page,
        };
        let page_row_base = page.page_row_base;
        let ov_start = page.ov_start;
        let ov_end = page.ov_end;
        let local_start = page.local_start;
        let local_end = page.local_end;
        let page_active = page.non_dense_active(morsel_start);

        if matches!(
            page.page_enc,
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
        ) && let Some(pd) = cursor.take_pending_dict()
        {
            let Some(state) = materialize_dict(pd, &dict_cfg, scratch, active_in, all_dict_only)?
            else {
                return Ok(Some((Vec::new(), None)));
            };
            dict_state = state;
        }

        let page_bytes = decompress_raw_page(
            compression,
            page.raw.compressed,
            page.raw.uncompressed_size,
            page.is_comp,
            page.v2_prefix,
            &mut scratch.page_buf,
        )?;
        let Some(parsed) = page.parse(page_bytes, max_def, &mut scratch.def_scratch)? else {
            return Ok(None);
        };

        if validity_only {
            let lo = (ov_start - morsel_start) as u32;
            let hi = (ov_end - morsel_start) as u32;
            let valid = |row: u32| {
                parsed
                    .valid_bm
                    .as_ref()
                    .is_none_or(|bm| bm.is_set(morsel_start + row as usize - page_row_base))
            };
            if let Some(rows) = page_active {
                out_active.extend(rows.iter().copied().filter(|&r| valid(r) != nulls));
            } else if let Some(bm) = &parsed.valid_bm {
                let slice = bm.slice(local_start, local_end - local_start);
                for word in 0..slice.num_words() {
                    let mut bits = slice.get_word(word);
                    if nulls {
                        bits = !bits;
                    }
                    let remaining = (slice.len() - word * 64).min(64);
                    bits &= u64::MAX >> (64 - remaining);
                    while bits != 0 {
                        out_active.push(lo + (word * 64 + bits.trailing_zeros() as usize) as u32);
                        bits &= bits - 1;
                    }
                }
            } else if !nulls {
                out_active.extend(lo..hi);
            }
            continue;
        }
        let parsed = super::packed::unpack(parsed, col_meta, &mut scratch.plain_buf)?;
        match parsed.encoding {
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY => {
                if parsed.non_null_count == 0 {
                    continue;
                }
                if parsed.values_buf.is_empty() {
                    return Err(exn::Exn::new(IoError::data_corruption(
                        "Empty RLE_DICTIONARY data page",
                    )));
                }
                let bit_width = parsed.values_buf[0];
                let rle_data = &parsed.values_buf[1..];

                match &mut dict_state {
                    FilterDictState::None => {
                        return Err(exn::Exn::new(IoError::data_corruption(
                            "Dictionary-encoded Parquet data page missing dictionary page",
                        )));
                    }
                    FilterDictState::RawFixed {
                        buf: raw_buf_ref,
                        num_values: dict_nv,
                        pass_count,
                    } => {
                        let raw_buf = raw_buf_ref.as_slice(&scratch.dict_buf);
                        let comp = compiled.as_ref().unwrap();
                        let dict_len = *dict_nv;
                        if parsed.valid_bm.is_none()
                            && let Some(act_slice) = page_active
                            && pass_count.is_none()
                            && plain_pieces.is_empty()
                        {
                            // Lazy sparse path: evaluate predicate ONLY on active rows,
                            // writing surviving values directly into `typed_sink` (or discarding).
                            if typed_sink.is_none() {
                                typed_sink =
                                    TypedSink::with_capacity_or_discard(dt, init_cap, keep_values);
                            }
                            filter_rle_raw_dict_lazy_active(
                                comp,
                                raw_buf,
                                rle_data,
                                bit_width,
                                parsed.non_null_count,
                                morsel_start,
                                page_row_base,
                                act_slice,
                                &mut scratch.rle_buf,
                                &mut out_active,
                                typed_sink.as_mut().unwrap(),
                            )?;
                        } else {
                            let pc = ensure_pass_count(
                                pass_count,
                                comp,
                                raw_buf,
                                dict_len,
                                &mut scratch.dict_pass_words,
                            );
                            let words = &scratch.dict_pass_words;
                            filter_rle_dict_page(
                                RleDictPage {
                                    valid_bm: parsed.valid_bm.as_ref(),
                                    rle_data,
                                    bit_width,
                                    non_null_count: parsed.non_null_count,
                                    dict_len,
                                    pass_count: pc,
                                    local_start,
                                    local_end,
                                    ov_start,
                                    ov_end,
                                    morsel_start,
                                    page_row_base,
                                    page_active,
                                    init_cap,
                                    keep_values,
                                },
                                Some(words),
                                &mut scratch.rle_buf,
                                &mut out_active,
                                &mut kept_dict_ids,
                                |dict_id| dict_word_is_set(words, dict_len, dict_id),
                            )?;
                        }
                    }
                    FilterDictState::Decoded { pass: d_sel, .. } => {
                        let count = d_sel.active_count();
                        let dict_len = d_sel.len();
                        let single = (count == 1)
                            .then(|| d_sel.as_bitmap().and_then(|b| b.iter_set_bits().next()))
                            .flatten();
                        let selected = |id: u32| {
                            single.map_or_else(
                                || d_sel.is_selected(id as usize),
                                |value| value == id as usize,
                            )
                        };
                        let has_dense_words = count > 0
                            && count < dict_len
                            && page_active.is_none()
                            && d_sel.as_bitmap().is_some();
                        if has_dense_words && let Some(bm) = d_sel.as_bitmap() {
                            let nw = bm.num_words();
                            scratch.dict_pass_words.clear();
                            scratch.dict_pass_words.reserve(nw);
                            for w in 0..nw {
                                scratch.dict_pass_words.push(bm.get_word(w));
                            }
                        }
                        filter_rle_dict_page(
                            RleDictPage {
                                valid_bm: parsed.valid_bm.as_ref(),
                                rle_data,
                                bit_width,
                                non_null_count: parsed.non_null_count,
                                dict_len,
                                pass_count: count,
                                local_start,
                                local_end,
                                ov_start,
                                ov_end,
                                morsel_start,
                                page_row_base,
                                page_active,
                                init_cap,
                                keep_values,
                            },
                            has_dense_words.then_some(scratch.dict_pass_words.as_slice()),
                            &mut scratch.rle_buf,
                            &mut out_active,
                            &mut kept_dict_ids,
                            selected,
                        )?;
                    }
                }
                if !kept_dict_ids.is_empty() {
                    if let (Some(sink), FilterDictState::RawFixed { buf, .. }) =
                        (&mut typed_sink, &dict_state)
                    {
                        sink.push_raw_dict_ids(buf.as_slice(&scratch.dict_buf), &kept_dict_ids);
                        kept_dict_ids.clear();
                    } else if !plain_pieces.is_empty() {
                        flush_kept_dict(
                            &mut kept_dict_ids,
                            &dict_state,
                            &scratch.dict_buf,
                            &mut plain_pieces,
                        )?;
                    }
                }
            }
            Encoding::PLAIN | Encoding::RLE
                if parsed.encoding == Encoding::PLAIN || *dt == DataType::Boolean =>
            {
                // Only BYTE_ARRAY pages carry length-prefixed values. Fixed-width UUID and
                // binary pages hold bare values and decode through `decode_plain_values`.
                if parsed.encoding == Encoding::PLAIN
                    && !keep_values
                    && page_active.is_none()
                    && parsed.valid_bm.is_none()
                    && col_meta.column_type() == PhysicalType::BYTE_ARRAY
                    && let Some(pass) = super::dictionary_bytes::eval_plain_bytes(
                        dt,
                        preds,
                        parsed.values_buf,
                        parsed.page_rows,
                        None,
                    )?
                {
                    out_active.extend(
                        pass.iter_selected()
                            .skip_while(|&i| i < local_start)
                            .take_while(|&i| i < local_end)
                            .map(|i| (page_row_base + i - morsel_start) as u32),
                    );
                    continue;
                }
                if parsed.encoding == Encoding::PLAIN
                    && plain_pieces.is_empty()
                    && compiled.as_ref().is_some_and(|pred| {
                        parsed.valid_bm.is_none()
                            || (page_active.is_none()
                                && matches!(
                                    pred,
                                    CompiledPreds::I32(CompiledI32::SingleRfBitset { .. })
                                        | CompiledPreds::I64(CompiledI64::SingleRfBitset { .. })
                                ))
                    })
                {
                    let predicate = compiled.as_ref().unwrap();
                    check_plain_fixed_len(parsed.values_buf, parsed.non_null_count, dt)?;

                    if keep_values && !kept_dict_ids.is_empty() {
                        if typed_sink.is_none() {
                            typed_sink =
                                TypedSink::with_capacity(dt, kept_dict_ids.len().max(init_cap));
                        }
                        if let FilterDictState::RawFixed { buf, .. } = &dict_state {
                            typed_sink
                                .as_mut()
                                .unwrap()
                                .push_raw_dict_ids(buf.as_slice(&scratch.dict_buf), &kept_dict_ids);
                        }
                        kept_dict_ids.clear();
                    }

                    if typed_sink.is_none() {
                        typed_sink = TypedSink::with_capacity_or_discard(dt, init_cap, keep_values);
                    }
                    // PLAIN omits NULLs. Exact membership rejects them, so the
                    // dense loop can process the packed range without expanding it.
                    let before = out_active.len();
                    let valid = parsed
                        .valid_bm
                        .as_ref()
                        .map(|bm| bm.slice(local_start, local_end - local_start));
                    let (start, end) = if let (Some(bm), Some(slice)) = (&parsed.valid_bm, &valid) {
                        let start = bm.slice(0, local_start).count_ones();
                        (start, start + slice.count_ones())
                    } else {
                        (local_start, local_end)
                    };
                    filter_plain_page_in_place(
                        predicate,
                        parsed.values_buf,
                        morsel_start,
                        page_row_base,
                        start,
                        end,
                        ov_start,
                        page_active,
                        &mut out_active,
                        typed_sink.as_mut().unwrap(),
                    );
                    if let Some(valid) = valid {
                        restore_packed_positions(
                            &mut out_active[before..],
                            &valid,
                            (ov_start - morsel_start) as u32,
                        );
                    }
                } else {
                    if keep_values {
                        flush_typed_sink(&mut typed_sink, &mut plain_pieces, dt);
                        flush_kept_dict(
                            &mut kept_dict_ids,
                            &dict_state,
                            &scratch.dict_buf,
                            &mut plain_pieces,
                        )?;
                    }

                    let full_page_vec =
                        decode_plain_or_rle_page(&parsed, dt, col_meta, &mut scratch.rle_buf)?;
                    let slice_len = local_end - local_start;
                    let ov_vec = full_page_vec.slice(local_start, slice_len);

                    let init_sel = page_active.map(|rows| {
                        let lo_m = (ov_start - morsel_start) as u32;
                        let mut mb = MutableBitmap::new_all_unset(slice_len);
                        for &m_row in rows {
                            mb.set((m_row - lo_m) as usize);
                        }
                        SelectivityVector::from_bitmap(mb.freeze())
                    });

                    let passed_sel = eval_early_predicates(preds, &ov_vec, init_sel.as_ref())?;
                    if passed_sel.active_count() > 0 {
                        let local_indices = passed_sel.to_indices();
                        let base_m = (ov_start - morsel_start) as u32;
                        for &li in &local_indices {
                            out_active.push(base_m + li);
                        }
                        if keep_values {
                            plain_pieces.push(ov_vec.take(&local_indices));
                        }
                    }
                }
            }
            _ => return Ok(None),
        }
    }

    let expected_end = if cursor.has_indexed_rows() {
        active_in
            .and_then(|rows| rows.last())
            .map_or(morsel_end, |&row| morsel_start + row as usize + 1)
    } else {
        morsel_end
    };
    if cursor.page_row_base() < expected_end {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Parquet column ended before the requested morsel",
        )));
    }
    if !keep_values || out_active.is_empty() {
        return Ok(Some((out_active, None)));
    }

    if validity_only {
        let cache = nulls.then(|| CachedFilterCol::Values {
            active_rows: out_active.clone(),
            vec: Vector::new_null(dt.clone(), out_active.len()),
        });
        return Ok(Some((out_active, cache)));
    }
    let cached = if let Some(sink) = typed_sink {
        Some(CachedFilterCol::Values {
            active_rows: out_active.clone(),
            vec: sink.finish(None, dt),
        })
    } else if plain_pieces.is_empty() {
        match dict_state {
            FilterDictState::RawFixed { buf, .. } => {
                let raw_slice = buf.as_slice(&scratch.dict_buf);
                let elem_sz = fixed_elem_size(dt);
                // If dictionary is compact, copy small dict bytes and defer materialization;
                // if dictionary is large (> surviving payload), materialize only surviving
                // values directly so we never clone a 1 MiB dictionary.
                if raw_slice.len() <= kept_dict_ids.len().saturating_mul(elem_sz) {
                    Some(CachedFilterCol::RawFixedDict {
                        active_rows: out_active.clone(),
                        raw_buf: Bytes::copy_from_slice(raw_slice),
                        dict_ids: kept_dict_ids,
                    })
                } else {
                    let mut sink = TypedSink::with_capacity(dt, kept_dict_ids.len()).unwrap();
                    sink.push_raw_dict_ids(raw_slice, &kept_dict_ids);
                    Some(CachedFilterCol::Values {
                        active_rows: out_active.clone(),
                        vec: sink.finish(None, dt),
                    })
                }
            }
            FilterDictState::Decoded {
                values: DictionaryValues::Vector(dict_vec),
                ..
            } => Some(CachedFilterCol::Dict {
                active_rows: out_active.clone(),
                dict_vec,
                dict_ids: kept_dict_ids,
            }),
            FilterDictState::Decoded { values, .. } => Some(CachedFilterCol::Values {
                active_rows: out_active.clone(),
                vec: values.take(&kept_dict_ids, dt, &scratch.dict_buf)?,
            }),
            FilterDictState::None => None,
        }
    } else {
        Some(CachedFilterCol::Values {
            active_rows: out_active.clone(),
            vec: concat_pieces(plain_pieces, dt)?,
        })
    };

    Ok(Some((out_active, cached)))
}
