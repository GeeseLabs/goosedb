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

//! RLE/dictionary-encoded page filtering kernels.

use goose_vector::Bitmap;
use goose_vector::IoError;

use crate::decoder::PageSlice;
use crate::decoder::RleStream;
use crate::decoder::compiled_pred::dict_word_is_set_checked;
use crate::decoder::rle_bitpack::IdBlock;
use crate::decoder::rle_bitpack::decode_dict_ids;
use crate::decoder::rle_bitpack::visit_dict_range;
use crate::decoder::rle_bitpack::visit_rle_sparse;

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

fn filter_rle_dict_dense_with(
    stream: RleStream<'_>,
    slice: PageSlice<'_>,
    dict_pass_words: &[u64],
    out_active: &mut Vec<u32>,
    mut id_sink: impl DictIdSink,
) -> exn::Result<(), IoError> {
    let mut tmp_m = [0u32; 64];
    let mut n = 0usize;
    let mut m_cur = slice.base_morsel_row();
    visit_dict_range(
        stream.data,
        stream.bit_width,
        stream.non_null_count,
        slice.local_start,
        slice.local_end,
        stream.dict_len,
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
pub fn filter_rle_dict_dense(
    stream: RleStream<'_>,
    slice: PageSlice<'_>,
    dict_pass_words: &[u64],
    out_active: &mut Vec<u32>,
    kept_dict_ids: Option<&mut Vec<u32>>,
) -> exn::Result<(), IoError> {
    if let Some(ids) = kept_dict_ids {
        filter_rle_dict_dense_with(
            stream,
            slice,
            dict_pass_words,
            out_active,
            CollectIds(ids, [0u32; 64]),
        )
    } else {
        filter_rle_dict_dense_with(stream, slice, dict_pass_words, out_active, DiscardIds)
    }
}

fn filter_rle_active_sink(
    stream: RleStream<'_>,
    slice: PageSlice<'_>,
    act_slice: &[u32],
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
    if act_slice.len().saturating_mul(4) < stream.non_null_count {
        visit_rle_sparse(
            stream,
            slice.morsel_start,
            slice.page_row_base,
            act_slice,
            emit,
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
            emit(m_row, rle_buf[slice.physical_row(m_row)]);
        }
    }
    if used > 0 {
        out_active.extend_from_slice(&rows[..used]);
        id_sink.flush_batch(used);
    }
    Ok(())
}

pub fn filter_rle_active_with(
    stream: RleStream<'_>,
    slice: PageSlice<'_>,
    act_slice: &[u32],
    rle_buf: &mut Vec<u32>,
    out_active: &mut Vec<u32>,
    kept_dict_ids: Option<&mut Vec<u32>>,
    pass: impl FnMut(u32) -> bool,
) -> exn::Result<(), IoError> {
    if let Some(ids) = kept_dict_ids {
        filter_rle_active_sink(
            stream,
            slice,
            act_slice,
            rle_buf,
            out_active,
            CollectIds(ids, [0u32; 64]),
            pass,
        )
    } else {
        filter_rle_active_sink(
            stream, slice, act_slice, rle_buf, out_active, DiscardIds, pass,
        )
    }
}

fn filter_rle_nullable_sink(
    bm: &Bitmap,
    stream: RleStream<'_>,
    slice: PageSlice<'_>,
    rle_buf: &mut Vec<u32>,
    out_active: &mut Vec<u32>,
    mut id_sink: impl DictIdSink,
    mut pass: impl FnMut(u32) -> bool,
) -> exn::Result<(), IoError> {
    if slice.local_start >= slice.local_end || slice.active.is_some_and(<[u32]>::is_empty) {
        return Ok(());
    }
    decode_dict_ids(
        stream.data,
        stream.bit_width,
        stream.non_null_count,
        stream.dict_len,
        rle_buf,
    )?;
    let mut val_cursor = if slice.local_start > 0 {
        bm.slice(0, slice.local_start).count_ones()
    } else {
        0
    };
    let valid = bm.slice(slice.local_start, slice.local_end - slice.local_start);
    let base = slice.base_morsel_row();
    let mut rows_buf = [0u32; 64];
    if let Some(rows) = slice.active {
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

pub fn filter_rle_nullable_with(
    bm: &Bitmap,
    stream: RleStream<'_>,
    slice: PageSlice<'_>,
    rle_buf: &mut Vec<u32>,
    out_active: &mut Vec<u32>,
    kept_dict_ids: Option<&mut Vec<u32>>,
    pass: impl FnMut(u32) -> bool,
) -> exn::Result<(), IoError> {
    if let Some(ids) = kept_dict_ids {
        filter_rle_nullable_sink(
            bm,
            stream,
            slice,
            rle_buf,
            out_active,
            CollectIds(ids, [0u32; 64]),
            pass,
        )
    } else {
        filter_rle_nullable_sink(bm, stream, slice, rle_buf, out_active, DiscardIds, pass)
    }
}

pub fn filter_rle_all_pass(
    valid_bm: Option<&Bitmap>,
    stream: RleStream<'_>,
    slice: PageSlice<'_>,
    rle_buf: &mut Vec<u32>,
    out_active: &mut Vec<u32>,
    kept_dict_ids: Option<&mut Vec<u32>>,
) -> exn::Result<(), IoError> {
    let lo = slice.base_morsel_row();
    let hi = slice.end_morsel_row();
    match (valid_bm, slice.active, kept_dict_ids) {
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
                used += usize::from(bm.is_set(slice.physical_row(row)));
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
            let valid = bm.slice(slice.local_start, slice.local_end - slice.local_start);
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
                stream.data,
                stream.bit_width,
                stream.non_null_count,
                slice.local_start,
                slice.local_end,
                stream.dict_len,
                |block| match block {
                    IdBlock::Repeated(id, len) => ids.resize(ids.len() + len, id),
                    IdBlock::Values(vals) => ids.extend_from_slice(vals),
                },
            )?;
        }
        (None, Some(rows), Some(ids)) => {
            filter_rle_active_with(stream, slice, rows, rle_buf, out_active, Some(ids), |_| {
                true
            })?;
        }
        (Some(bm), None, Some(ids)) => {
            decode_dict_ids(
                stream.data,
                stream.bit_width,
                stream.non_null_count,
                stream.dict_len,
                rle_buf,
            )?;
            let mut val_cursor = if slice.local_start > 0 {
                bm.slice(0, slice.local_start).count_ones()
            } else {
                0
            };
            let valid = bm.slice(slice.local_start, slice.local_end - slice.local_start);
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
                stream,
                PageSlice {
                    active: Some(rows),
                    ..slice
                },
                rle_buf,
                out_active,
                Some(ids),
                |_| true,
            )?;
        }
    }
    Ok(())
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

pub(crate) struct RleDictPage<'a> {
    pub valid_bm: Option<&'a Bitmap>,
    pub stream: RleStream<'a>,
    pub slice: PageSlice<'a>,
    pub pass_count: usize,
    pub init_cap: usize,
    pub keep_values: bool,
}

pub(crate) fn filter_rle_dict_page(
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
    if p.pass_count == p.stream.dict_len {
        return filter_rle_all_pass(p.valid_bm, p.stream, p.slice, rle_buf, out_active, kept);
    }
    match p.valid_bm {
        None => {
            if let Some(act_slice) = p.slice.active {
                filter_rle_active_with(
                    p.stream, p.slice, act_slice, rle_buf, out_active, kept, selected,
                )
            } else if let Some(words) = pass_words {
                filter_rle_dict_dense(p.stream, p.slice, words, out_active, kept)
            } else {
                decode_dict_ids(
                    p.stream.data,
                    p.stream.bit_width,
                    p.stream.non_null_count,
                    p.stream.dict_len,
                    rle_buf,
                )?;
                let base_m = p.slice.base_morsel_row();
                let mut kept = kept;
                for (rel, &dict_id) in rle_buf[p.slice.local_start..p.slice.local_end]
                    .iter()
                    .enumerate()
                {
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
        Some(bm) => {
            if let Some(words) = pass_words
                && p.slice.active.is_none()
                && p.slice.local_start == 0
                && p.slice.local_end == bm.len()
                && p.pass_count <= p.stream.dict_len / 8
            {
                // For a sparse dictionary, unpack and filter in blocks. Process the entire
                // ID stream so validation still sees every code; only hits need physical rows.
                let before = out_active.len();
                let base = p.slice.base_morsel_row();
                filter_rle_dict_dense(
                    p.stream,
                    PageSlice {
                        local_start: 0,
                        local_end: p.stream.non_null_count,
                        ..p.slice
                    },
                    words,
                    out_active,
                    kept,
                )?;
                restore_packed_positions(&mut out_active[before..], bm, base);
                Ok(())
            } else {
                filter_rle_nullable_with(bm, p.stream, p.slice, rle_buf, out_active, kept, selected)
            }
        }
    }
}
