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

//! Pure-Rust symbol-table string compression (255 symbols of 1..=8 bytes, escape byte `0xFF`)
//! supporting random per-row decode, encoded-domain equality pushdown, and prefix-only LIKE
//! evaluation without decompressing non-matching suffixes.

use std::sync::Arc;

use exn::Result;
use goose_function::string::LiteralLikeMatcher;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::SelectivityVector;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::Vector;

use super::paged::bit_width_u64;
use super::paged::pack_u64_lanes;
use super::paged::unpack_u64_lanes;
use crate::IoError;

const ESCAPE_CODE: u8 = 255;
const MAX_SYMS: usize = 255;
const HASH_BITS: usize = 10;
const HASH_SIZE: usize = 1 << HASH_BITS;
const HASH_MASK: usize = HASH_SIZE - 1;
const EMPTY_HASH_SLOT: u16 = u16::MAX;
const NO_SYM: u8 = ESCAPE_CODE;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FsstSym {
    bytes: [u8; 8],
    len: u8,
}

impl FsstSym {
    #[inline]
    fn from_byte(b: u8) -> Self {
        let mut bytes = [0u8; 8];
        bytes[0] = b;
        Self { bytes, len: 1 }
    }

    #[inline]
    fn concat(a: Self, b: Self) -> Option<Self> {
        let total = usize::from(a.len) + usize::from(b.len);
        if total > 8 {
            return None;
        }
        let mut bytes = a.bytes;
        let al = usize::from(a.len);
        let bl = usize::from(b.len);
        bytes[al..al + bl].copy_from_slice(&b.bytes[..bl]);
        Some(Self {
            bytes,
            len: total as u8,
        })
    }

    #[inline]
    fn as_slice(&self) -> &[u8] {
        &self.bytes[..usize::from(self.len)]
    }
}

#[inline]
fn hash_bytes_3(b0: u8, b1: u8, b2: u8) -> usize {
    let k = u32::from(b0) | (u32::from(b1) << 8) | (u32::from(b2) << 16);
    ((k.wrapping_mul(0x9E37_79B1)) >> (32 - HASH_BITS)) as usize & HASH_MASK
}

#[derive(Clone, Debug)]
struct FsstEncoderTables {
    short_1: [u8; 256],
    short_2: Vec<u8>,
    long_hash: [u16; HASH_SIZE],
    long_next: [u16; MAX_SYMS],
}

#[derive(Clone, Debug)]
pub struct FsstTable {
    syms: [FsstSym; MAX_SYMS],
    sym_u64: [u64; MAX_SYMS],
    nsyms: usize,
    /// Encoder lookup tables are only constructed on write/train; read-only deserialization
    /// leaves this `None` to avoid 64 KiB heap allocation + hash table builds per stripe.
    encoder: Option<Box<FsstEncoderTables>>,
}

impl FsstTable {
    fn from_symbols(mut sorted: Vec<FsstSym>) -> Self {
        let mut syms = [FsstSym {
            bytes: [0u8; 8],
            len: 0,
        }; MAX_SYMS];
        let mut sym_u64 = [0u64; MAX_SYMS];
        sorted.truncate(MAX_SYMS);
        sorted.sort_by(|a, b| {
            b.len
                .cmp(&a.len)
                .then_with(|| a.as_slice().cmp(b.as_slice()))
        });
        sorted.dedup();
        let nsyms = sorted.len();
        syms[..nsyms].copy_from_slice(&sorted);
        for (dst, s) in sym_u64.iter_mut().zip(syms.iter()).take(nsyms) {
            *dst = u64::from_le_bytes(s.bytes);
        }

        let mut short_1 = [NO_SYM; 256];
        let mut short_2 = vec![NO_SYM; 65536];
        let mut long_hash = [EMPTY_HASH_SLOT; HASH_SIZE];
        let mut long_next = [EMPTY_HASH_SLOT; MAX_SYMS];

        for code in (0..nsyms).rev() {
            let s = &syms[code];
            match s.len {
                1 => short_1[usize::from(s.bytes[0])] = code as u8,
                2 => {
                    let idx = (usize::from(s.bytes[0]) << 8) | usize::from(s.bytes[1]);
                    short_2[idx] = code as u8;
                }
                3..=8 => {
                    let h = hash_bytes_3(s.bytes[0], s.bytes[1], s.bytes[2]);
                    long_next[code] = long_hash[h];
                    long_hash[h] = code as u16;
                }
                _ => {}
            }
        }

        Self {
            syms,
            sym_u64,
            nsyms,
            encoder: Some(Box::new(FsstEncoderTables {
                short_1,
                short_2,
                long_hash,
                long_next,
            })),
        }
    }

    pub fn serialize(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(1 + self.nsyms * 5);
        out.push(self.nsyms as u8);
        for s in self.syms.iter().take(self.nsyms) {
            out.push(s.len);
            out.extend_from_slice(s.as_slice());
        }
        out
    }

    pub fn deserialize(bytes: &[u8]) -> Result<Self, IoError> {
        if bytes.is_empty() {
            exn::bail!(IoError::data_corruption("Empty FSST symbol table"));
        }
        let nsyms = usize::from(bytes[0]);
        if nsyms > MAX_SYMS {
            exn::bail!(IoError::data_corruption(
                "Invalid FSST symbol count in table"
            ));
        }
        let mut syms = [FsstSym {
            bytes: [0u8; 8],
            len: 0,
        }; MAX_SYMS];
        let mut sym_u64 = [0u64; MAX_SYMS];
        let mut pos = 1usize;
        for idx in 0..nsyms {
            if pos >= bytes.len() {
                exn::bail!(IoError::data_corruption(
                    "Truncated FSST symbol table header"
                ));
            }
            let len = usize::from(bytes[pos]);
            pos += 1;
            if len == 0 || len > 8 || pos + len > bytes.len() {
                exn::bail!(IoError::data_corruption(
                    "Invalid FSST symbol length in table"
                ));
            }
            let mut arr = [0u8; 8];
            arr[..len].copy_from_slice(&bytes[pos..pos + len]);
            pos += len;
            syms[idx] = FsstSym {
                bytes: arr,
                len: len as u8,
            };
            sym_u64[idx] = u64::from_le_bytes(arr);
        }
        if pos != bytes.len() {
            exn::bail!(IoError::data_corruption(
                "Trailing bytes in FSST symbol table"
            ));
        }
        Ok(Self {
            syms,
            sym_u64,
            nsyms,
            encoder: None,
        })
    }

    #[inline]
    pub fn encode_one(&self, input: &[u8], out: &mut Vec<u8>) {
        let Some(enc) = self.encoder.as_deref() else {
            // Read-side equality pushdown encodes a single literal target without building the
            // 64 KiB encoder hash table; scan symbols in serialized (longest-first) order.
            let n = input.len();
            let mut i = 0usize;
            while i < n {
                let mut best_code = NO_SYM;
                let mut best_len = 0usize;
                for (code, s) in self.syms.iter().enumerate().take(self.nsyms) {
                    let slen = usize::from(s.len);
                    if slen > best_len && i + slen <= n && &input[i..i + slen] == s.as_slice() {
                        best_code = code as u8;
                        best_len = slen;
                        if slen == 8 {
                            break;
                        }
                    }
                }
                if best_code != NO_SYM {
                    out.push(best_code);
                    i += best_len;
                } else {
                    out.push(ESCAPE_CODE);
                    out.push(input[i]);
                    i += 1;
                }
            }
            return;
        };
        let n = input.len();
        let mut i = 0usize;
        while i < n {
            if i + 3 <= n {
                let h = hash_bytes_3(input[i], input[i + 1], input[i + 2]);
                let mut cur = enc.long_hash[h];
                let mut matched = false;
                while cur != EMPTY_HASH_SLOT {
                    let s = &self.syms[usize::from(cur)];
                    let slen = usize::from(s.len);
                    if i + slen <= n && &input[i..i + slen] == s.as_slice() {
                        out.push(cur as u8);
                        i += slen;
                        matched = true;
                        break;
                    }
                    cur = enc.long_next[usize::from(cur)];
                }
                if matched {
                    continue;
                }
            }
            if i + 2 <= n {
                let idx = (usize::from(input[i]) << 8) | usize::from(input[i + 1]);
                let c2 = enc.short_2[idx];
                if c2 != NO_SYM {
                    out.push(c2);
                    i += 2;
                    continue;
                }
            }
            let c1 = enc.short_1[usize::from(input[i])];
            if c1 != NO_SYM {
                out.push(c1);
            } else {
                out.push(ESCAPE_CODE);
                out.push(input[i]);
            }
            i += 1;
        }
    }

    /// Decodes one FSST-encoded slice into `buf` starting at `out_pos`, using fixed 8-byte
    /// stores into pre-padded capacity. Returns `(new_out_pos, non_ascii_or_mask)`.
    #[inline]
    pub(crate) fn decode_into_padded(
        &self,
        encoded: &[u8],
        buf: &mut Vec<u8>,
        mut out_pos: usize,
    ) -> Result<(usize, u64), IoError> {
        let needed = out_pos
            .checked_add(encoded.len().saturating_mul(8))
            .and_then(|v| v.checked_add(8))
            .ok_or_else(|| IoError::overflow("FSST decoded buffer overflow"))?;
        if needed > buf.len() {
            let new_len = needed.max(buf.len().saturating_mul(2)).max(256);
            buf.resize(new_len, 0);
        }
        let dst = buf.as_mut_slice();
        let mut i = 0usize;
        let n = encoded.len();
        let nsyms = self.nsyms;
        let syms = &self.syms;
        let sym_u64 = &self.sym_u64;
        let mut non_ascii = 0u64;
        while i < n {
            let code = usize::from(encoded[i]);
            i += 1;
            if code == usize::from(ESCAPE_CODE) {
                if i >= n {
                    exn::bail!(IoError::data_corruption("Truncated FSST escape sequence"));
                }
                let b = encoded[i];
                i += 1;
                non_ascii |= u64::from(b);
                dst[out_pos] = b;
                out_pos += 1;
            } else {
                if code >= nsyms {
                    exn::bail!(IoError::data_corruption("FSST symbol code out of bounds"));
                }
                let sym = &syms[code];
                non_ascii |= sym_u64[code];
                dst[out_pos..out_pos + 8].copy_from_slice(&sym.bytes);
                out_pos += usize::from(sym.len);
            }
        }
        Ok((out_pos, non_ascii))
    }

    #[inline]
    pub fn decoded_starts_with(&self, encoded: &[u8], prefix: &[u8]) -> Result<bool, IoError> {
        let plen = prefix.len();
        if plen == 0 {
            return Ok(true);
        }
        let mut matched = 0usize;
        let mut i = 0usize;
        let n = encoded.len();
        while i < n && matched < plen {
            let code = encoded[i];
            i += 1;
            if code == ESCAPE_CODE {
                if i >= n {
                    exn::bail!(IoError::data_corruption("Truncated FSST escape sequence"));
                }
                if encoded[i] != prefix[matched] {
                    return Ok(false);
                }
                i += 1;
                matched += 1;
            } else {
                let idx = usize::from(code);
                if idx >= self.nsyms {
                    exn::bail!(IoError::data_corruption("FSST symbol code out of bounds"));
                }
                let s = self.syms[idx].as_slice();
                let take = s.len().min(plen - matched);
                if s[..take] != prefix[matched..matched + take] {
                    return Ok(false);
                }
                matched += take;
            }
        }
        Ok(matched == plen)
    }

    pub fn train(samples: &[&[u8]]) -> Option<Self> {
        let mut byte_freq = [0u32; 256];
        let mut total_bytes = 0usize;
        for s in samples {
            total_bytes += s.len();
            for &b in *s {
                byte_freq[usize::from(b)] = byte_freq[usize::from(b)].saturating_add(1);
            }
        }
        if total_bytes < 512 {
            return None;
        }
        let mut active: Vec<FsstSym> = (0u8..=255)
            .filter(|&b| byte_freq[usize::from(b)] > 0)
            .map(FsstSym::from_byte)
            .collect();
        if active.len() > MAX_SYMS {
            active.sort_by(|a, b| {
                byte_freq[usize::from(b.bytes[0])].cmp(&byte_freq[usize::from(a.bytes[0])])
            });
            active.truncate(MAX_SYMS);
        }
        let mut table = Self::from_symbols(active);

        let mut single_cnt = vec![0u32; MAX_SYMS + 256];
        let mut pair_cnt: std::collections::HashMap<(u16, u16), u32> =
            std::collections::HashMap::with_capacity(4096);
        let mut enc_buf: Vec<u8> = Vec::with_capacity(256);

        for round in 0..5usize {
            single_cnt.fill(0);
            pair_cnt.clear();
            let stride = match round {
                0 => 4,
                1 => 3,
                2 => 2,
                _ => 1,
            };
            for (si, &sample) in samples.iter().enumerate() {
                if stride > 1 && !si.is_multiple_of(stride) {
                    continue;
                }
                enc_buf.clear();
                table.encode_one(sample, &mut enc_buf);
                let mut prev: Option<u16> = None;
                let mut i = 0usize;
                let n = enc_buf.len();
                while i < n {
                    let c = enc_buf[i];
                    i += 1;
                    let tok: u16 = if c == ESCAPE_CODE {
                        if i >= n {
                            break;
                        }
                        let lit = enc_buf[i];
                        i += 1;
                        (MAX_SYMS as u16) + u16::from(lit)
                    } else {
                        u16::from(c)
                    };
                    single_cnt[usize::from(tok)] = single_cnt[usize::from(tok)].saturating_add(1);
                    if let Some(p) = prev {
                        *pair_cnt.entry((p, tok)).or_insert(0) += 1;
                    }
                    prev = Some(tok);
                }
            }

            let tok_to_sym = |t: u16| -> FsstSym {
                if usize::from(t) < table.nsyms {
                    table.syms[usize::from(t)]
                } else {
                    FsstSym::from_byte((usize::from(t) - MAX_SYMS) as u8)
                }
            };

            let mut candidates: Vec<(u64, FsstSym)> = Vec::with_capacity(MAX_SYMS + pair_cnt.len());
            for (tok, &cnt) in single_cnt.iter().enumerate() {
                if cnt == 0 {
                    continue;
                }
                let sym = tok_to_sym(tok as u16);
                let gain = u64::from(cnt) * u64::from(sym.len);
                if gain > 0 {
                    candidates.push((gain, sym));
                }
            }
            for (&(a, b), &cnt) in &pair_cnt {
                if cnt < 2 {
                    continue;
                }
                let sa = tok_to_sym(a);
                let sb = tok_to_sym(b);
                if let Some(merged) = FsstSym::concat(sa, sb) {
                    let gain = u64::from(cnt) * u64::from(merged.len);
                    candidates.push((gain, merged));
                }
            }
            candidates.sort_by(|a, b| {
                b.0.cmp(&a.0)
                    .then_with(|| b.1.len.cmp(&a.1.len))
                    .then_with(|| a.1.as_slice().cmp(b.1.as_slice()))
            });

            let mut next_syms: Vec<FsstSym> = Vec::with_capacity(MAX_SYMS);
            let mut seen: std::collections::HashSet<([u8; 8], u8)> =
                std::collections::HashSet::with_capacity(MAX_SYMS * 2);
            for (_, sym) in candidates {
                if seen.insert((sym.bytes, sym.len)) {
                    next_syms.push(sym);
                    if next_syms.len() == MAX_SYMS {
                        break;
                    }
                }
            }
            table = Self::from_symbols(next_syms);
        }
        Some(table)
    }
}

/// Encodes a slice of string payloads (empty slice for nulls) into an FSST page body.
pub fn encode_utf8_fsst_rows<'a>(
    num_rows: usize,
    get_row: impl Fn(usize) -> Option<&'a [u8]>,
    fsst: &FsstTable,
    out: &mut Vec<u8>,
) {
    if num_rows == 0 {
        out.extend_from_slice(&0u32.to_le_bytes());
        out.push(0);
        return;
    }
    let mut comp_data = Vec::with_capacity(num_rows * 12);
    let mut comp_lens = Vec::with_capacity(num_rows);
    let mut min_l = u32::MAX;
    let mut max_l = 0u32;
    for i in 0..num_rows {
        let before = comp_data.len();
        if let Some(s) = get_row(i) {
            fsst.encode_one(s, &mut comp_data);
        }
        let comp_len = (comp_data.len() - before) as u32;
        min_l = min_l.min(comp_len);
        max_l = max_l.max(comp_len);
        comp_lens.push(comp_len);
    }
    let bw = bit_width_u64(u64::from(max_l - min_l));
    out.extend_from_slice(&min_l.to_le_bytes());
    out.push(bw);
    if bw > 0 {
        let deltas: Vec<u64> = comp_lens.iter().map(|&l| u64::from(l - min_l)).collect();
        pack_u64_lanes(&deltas, bw, out);
    }
    out.extend_from_slice(&comp_data);
}

type FsstPageHeader<'a> = (usize, u8, &'a [u8], &'a [u8]);

#[inline]
fn parse_fsst_page_header(body: &[u8], num_rows: usize) -> Result<FsstPageHeader<'_>, IoError> {
    if body.len() < 5 {
        exn::bail!(IoError::data_corruption("Truncated FSST page header"));
    }
    let min_l = u32::from_le_bytes(body[0..4].try_into().unwrap()) as usize;
    let bw = body[4];
    if bw > 64 {
        exn::bail!(IoError::data_corruption("Invalid FSST length bit-width"));
    }
    let packed_bytes = if bw == 0 {
        0
    } else {
        num_rows
            .checked_mul(usize::from(bw))
            .ok_or_else(|| IoError::data_corruption("FSST packed-length bit count overflow"))?
            .div_ceil(8)
    };
    let data_start = 5usize
        .checked_add(packed_bytes)
        .ok_or_else(|| IoError::data_corruption("FSST data offset overflow"))?;
    if data_start > body.len() {
        exn::bail!(IoError::data_corruption(
            "Truncated FSST packed length section"
        ));
    }
    Ok((min_l, bw, &body[5..data_start], &body[data_start..]))
}

/// Decodes an FSST page directly into a single contiguous slab + `FlatVector::Utf8`
/// without per-row scratch buffers or double copies.
#[inline(never)]
pub fn decode_utf8_fsst_to_vector(
    body: &[u8],
    num_rows: usize,
    nulls: Option<Bitmap>,
    fsst: &FsstTable,
    tmp_u64: &mut Vec<u64>,
) -> Result<Vector, IoError> {
    let (min_l, bw, packed_lens, comp_data) = parse_fsst_page_header(body, num_rows)?;
    let mut views = MutableBuffer::<StringView>::with_capacity(num_rows);
    let init_cap = comp_data.len().saturating_mul(2).saturating_add(64);
    let mut slab = vec![0u8; init_cap];
    let mut out_pos = 0usize;
    let mut pos = 0usize;

    macro_rules! decode_row {
        ($i:expr, $comp_len:expr) => {{
            let end = pos
                .checked_add($comp_len)
                .ok_or_else(|| IoError::data_corruption("FSST row offset overflow"))?;
            if end > comp_data.len() {
                exn::bail!(IoError::data_corruption("Truncated FSST row payload"));
            }
            if nulls.as_ref().is_some_and(|n| !n.is_set($i)) {
                views.push(StringView::default());
            } else {
                let row_start = out_pos;
                let (row_end, non_ascii) =
                    fsst.decode_into_padded(&comp_data[pos..end], &mut slab, row_start)?;
                if (non_ascii & 0x8080_8080_8080_8080) != 0
                    && std::str::from_utf8(&slab[row_start..row_end]).is_err()
                {
                    exn::bail!(IoError::data_corruption(
                        "Decoded FSST string is not valid UTF-8"
                    ));
                }
                let row_len = row_end - row_start;
                if row_len <= StringView::INLINE_MAX {
                    views.push(StringView::new_inline(&slab[row_start..row_end]));
                    out_pos = row_start;
                } else {
                    let offset = u32::try_from(row_start)
                        .map_err(|_| IoError::overflow("FSST string buffer offset exceeds u32"))?;
                    let sv = StringView::try_new_out_of_line(&slab[row_start..row_end], 0, offset)
                        .map_err(IoError::from_vector)?;
                    views.push(sv);
                    out_pos = row_end;
                }
            }
            pos = end;
        }};
    }

    if bw == 0 {
        for i in 0..num_rows {
            decode_row!(i, min_l);
        }
    } else {
        unpack_u64_lanes(packed_lens, num_rows, bw, tmp_u64);
        for (i, &d) in tmp_u64.iter().enumerate() {
            let comp_len = usize::try_from(d)
                .ok()
                .and_then(|v| v.checked_add(min_l))
                .ok_or_else(|| IoError::data_corruption("FSST row length overflow"))?;
            decode_row!(i, comp_len);
        }
    }
    slab.truncate(out_pos);
    let buffers = if out_pos > 0 {
        Arc::new(vec![StringBuffer::Owned(Arc::new(slab))])
    } else {
        Arc::new(Vec::new())
    };
    Ok(Vector::Flat(FlatVector::Utf8 {
        views: views.freeze(),
        buffers,
        nulls,
    }))
}

/// Decodes ONLY the rows named in sorted `active_rows` from an FSST page directly into a
/// dense `active_rows.len()`-row `FlatVector::Utf8`.
#[inline(never)]
pub fn decode_utf8_fsst_selected_to_vector(
    body: &[u8],
    num_rows: usize,
    selected_nulls: Option<Bitmap>,
    active_rows: &[u32],
    fsst: &FsstTable,
    tmp_u64: &mut Vec<u64>,
) -> Result<Vector, IoError> {
    let (min_l, bw, packed_lens, comp_data) = parse_fsst_page_header(body, num_rows)?;
    let out_rows = active_rows.len();
    let mut views = MutableBuffer::<StringView>::with_capacity(out_rows);
    let mut slab = vec![0u8; out_rows.saturating_mul(32).saturating_add(64)];
    let mut out_pos = 0usize;

    if bw == 0 {
        let total = num_rows
            .checked_mul(min_l)
            .ok_or_else(|| IoError::data_corruption("FSST row offset overflow"))?;
        if total > comp_data.len() {
            exn::bail!(IoError::data_corruption("Truncated FSST row payload"));
        }
        for (slot, &r) in active_rows.iter().enumerate() {
            let idx = r as usize;
            let pos = idx * min_l;
            let end = pos + min_l;
            if selected_nulls.as_ref().is_some_and(|n| !n.is_set(slot)) {
                views.push(StringView::default());
                continue;
            }
            let row_start = out_pos;
            let (row_end, non_ascii) =
                fsst.decode_into_padded(&comp_data[pos..end], &mut slab, row_start)?;
            if (non_ascii & 0x8080_8080_8080_8080) != 0
                && std::str::from_utf8(&slab[row_start..row_end]).is_err()
            {
                exn::bail!(IoError::data_corruption(
                    "Decoded FSST string is not valid UTF-8"
                ));
            }
            let row_len = row_end - row_start;
            if row_len <= StringView::INLINE_MAX {
                views.push(StringView::new_inline(&slab[row_start..row_end]));
                out_pos = row_start;
            } else {
                let offset = u32::try_from(row_start)
                    .map_err(|_| IoError::overflow("FSST string buffer offset exceeds u32"))?;
                let sv = StringView::try_new_out_of_line(&slab[row_start..row_end], 0, offset)
                    .map_err(IoError::from_vector)?;
                views.push(sv);
                out_pos = row_end;
            }
        }
    } else {
        unpack_u64_lanes(packed_lens, num_rows, bw, tmp_u64);
        let mut pos = 0usize;
        let mut next_slot = 0usize;
        for (idx, &d) in tmp_u64.iter().enumerate() {
            if next_slot >= out_rows {
                break;
            }
            let comp_len = usize::try_from(d)
                .ok()
                .and_then(|v| v.checked_add(min_l))
                .ok_or_else(|| IoError::data_corruption("FSST row length overflow"))?;
            let end = pos
                .checked_add(comp_len)
                .ok_or_else(|| IoError::data_corruption("FSST row offset overflow"))?;
            if end > comp_data.len() {
                exn::bail!(IoError::data_corruption("Truncated FSST row payload"));
            }
            if active_rows[next_slot] as usize == idx {
                let slot = next_slot;
                next_slot += 1;
                if selected_nulls.as_ref().is_some_and(|n| !n.is_set(slot)) {
                    views.push(StringView::default());
                    pos = end;
                    continue;
                }
                let row_start = out_pos;
                let (row_end, non_ascii) =
                    fsst.decode_into_padded(&comp_data[pos..end], &mut slab, row_start)?;
                if (non_ascii & 0x8080_8080_8080_8080) != 0
                    && std::str::from_utf8(&slab[row_start..row_end]).is_err()
                {
                    exn::bail!(IoError::data_corruption(
                        "Decoded FSST string is not valid UTF-8"
                    ));
                }
                let row_len = row_end - row_start;
                if row_len <= StringView::INLINE_MAX {
                    views.push(StringView::new_inline(&slab[row_start..row_end]));
                    out_pos = row_start;
                } else {
                    let offset = u32::try_from(row_start)
                        .map_err(|_| IoError::overflow("FSST string buffer offset exceeds u32"))?;
                    let sv = StringView::try_new_out_of_line(&slab[row_start..row_end], 0, offset)
                        .map_err(IoError::from_vector)?;
                    views.push(sv);
                    out_pos = row_end;
                }
            }
            pos = end;
        }
    }

    slab.truncate(out_pos);
    let buffers = if out_pos > 0 {
        Arc::new(vec![StringBuffer::Owned(Arc::new(slab))])
    } else {
        Arc::new(Vec::new())
    };
    Ok(Vector::Flat(FlatVector::Utf8 {
        views: views.freeze(),
        buffers,
        nulls: selected_nulls,
    }))
}

/// Evaluates `col LIKE pat` or `col NOT LIKE pat` directly on an FSST page by decoding active
/// rows into a reusable contiguous slab and running `LiteralLikeMatcher::slab_matcher` (SIMD
/// substring pre-filter across the whole page slab) without constructing any `StringView` vector.
#[inline(never)]
#[expect(
    clippy::too_many_arguments,
    reason = "Direct FSST LIKE evaluator receives explicit page metadata and reusable scratch buffers"
)]
pub fn eval_fsst_like_page(
    body: &[u8],
    num_rows: usize,
    nulls: Option<&Bitmap>,
    initial_active: Option<&SelectivityVector>,
    fsst: &FsstTable,
    pattern: &str,
    negated: bool,
    tmp_u64: &mut Vec<u64>,
    slab: &mut Vec<u8>,
    spans: &mut Vec<(usize, usize, usize)>,
) -> Result<SelectivityVector, IoError> {
    let (min_l, bw, packed_lens, comp_data) = parse_fsst_page_header(body, num_rows)?;
    let init_cap = comp_data.len().saturating_mul(3).saturating_add(64);
    if slab.len() < init_cap {
        slab.resize(init_cap, 0);
    }
    spans.clear();
    let mut out_pos = 0usize;
    let mut pos = 0usize;

    macro_rules! decode_active {
        ($i:expr, $comp_len:expr) => {{
            let end = pos
                .checked_add($comp_len)
                .ok_or_else(|| IoError::data_corruption("FSST row offset overflow"))?;
            if end > comp_data.len() {
                exn::bail!(IoError::data_corruption("Truncated FSST row payload"));
            }
            if initial_active.is_none_or(|s| s.is_selected($i))
                && nulls.is_none_or(|n| n.is_set($i))
            {
                let row_start = out_pos;
                let (row_end, non_ascii) =
                    fsst.decode_into_padded(&comp_data[pos..end], slab, row_start)?;
                if (non_ascii & 0x8080_8080_8080_8080) != 0
                    && std::str::from_utf8(&slab[row_start..row_end]).is_err()
                {
                    exn::bail!(IoError::data_corruption(
                        "Decoded FSST string is not valid UTF-8"
                    ));
                }
                spans.push(($i, row_start, row_end));
                out_pos = row_end;
            }
            pos = end;
        }};
    }

    if bw == 0 {
        for i in 0..num_rows {
            decode_active!(i, min_l);
        }
    } else {
        unpack_u64_lanes(packed_lens, num_rows, bw, tmp_u64);
        for (i, &d) in tmp_u64.iter().enumerate() {
            let comp_len = usize::try_from(d)
                .ok()
                .and_then(|v| v.checked_add(min_l))
                .ok_or_else(|| IoError::data_corruption("FSST row length overflow"))?;
            decode_active!(i, comp_len);
        }
    }

    let mut bits = MutableBitmap::new_all_unset(num_rows);
    let mut matcher = LiteralLikeMatcher::new(pattern, spans.len());
    let slab_str = std::str::from_utf8(&slab[..out_pos])
        .map_err(|_| IoError::data_corruption("Decoded FSST string is not valid UTF-8"))?;
    let mut slab_match = matcher.slab_matcher(slab_str.as_bytes());
    for &(row_idx, start, end) in spans.iter() {
        let text = &slab_str[start..end];
        let matched = slab_match(start, text)
            .map_err(|e| IoError::internal(format!("FSST LIKE evaluation failed: {e}")))?;
        if matched != negated {
            bits.set(row_idx);
        }
    }
    Ok(SelectivityVector::from_bitmap(bits.freeze()))
}

/// Evaluates `col = target` directly in the FSST-encoded domain without decoding any string.
#[inline(never)]
pub fn eval_fsst_eq_page(
    body: &[u8],
    num_rows: usize,
    nulls: Option<&Bitmap>,
    initial_active: Option<&SelectivityVector>,
    fsst: &FsstTable,
    target: &[u8],
    tmp_u64: &mut Vec<u64>,
) -> Result<SelectivityVector, IoError> {
    let (min_l, bw, packed_lens, comp) = parse_fsst_page_header(body, num_rows)?;
    let mut encoded_target = Vec::with_capacity(target.len());
    fsst.encode_one(target, &mut encoded_target);
    let tlen = encoded_target.len();
    let mut bits = MutableBitmap::new_all_unset(num_rows);
    let mut pos = 0usize;
    if bw == 0 {
        if min_l != tlen {
            let needed = num_rows
                .checked_mul(min_l)
                .ok_or_else(|| IoError::data_corruption("FSST fixed-length overflow"))?;
            if needed > comp.len() {
                exn::bail!(IoError::data_corruption("Truncated FSST row payload"));
            }
            return Ok(SelectivityVector::empty(num_rows));
        }
        for i in 0..num_rows {
            let end = pos
                .checked_add(min_l)
                .ok_or_else(|| IoError::data_corruption("FSST row offset overflow"))?;
            if end > comp.len() {
                exn::bail!(IoError::data_corruption("Truncated FSST row payload"));
            }
            if initial_active.is_none_or(|s| s.is_selected(i))
                && nulls.is_none_or(|n| n.is_set(i))
                && &comp[pos..end] == encoded_target.as_slice()
            {
                bits.set(i);
            }
            pos = end;
        }
    } else {
        unpack_u64_lanes(packed_lens, num_rows, bw, tmp_u64);
        for (i, &d) in tmp_u64.iter().enumerate() {
            let comp_len = usize::try_from(d)
                .ok()
                .and_then(|v| v.checked_add(min_l))
                .ok_or_else(|| IoError::data_corruption("FSST row length overflow"))?;
            let end = pos
                .checked_add(comp_len)
                .ok_or_else(|| IoError::data_corruption("FSST row offset overflow"))?;
            if end > comp.len() {
                exn::bail!(IoError::data_corruption("Truncated FSST row payload"));
            }
            if comp_len == tlen
                && initial_active.is_none_or(|s| s.is_selected(i))
                && nulls.is_none_or(|n| n.is_set(i))
                && &comp[pos..end] == encoded_target.as_slice()
            {
                bits.set(i);
            }
            pos = end;
        }
    }
    Ok(SelectivityVector::from_bitmap(bits.freeze()))
}

/// Evaluates `col LIKE 'prefix%'` (literal prefix with no inner wildcards) directly on FSST
/// streams, stopping as soon as `prefix.len()` bytes have been verified or on the first mismatch.
#[inline(never)]
pub fn eval_fsst_prefix_page(
    body: &[u8],
    num_rows: usize,
    nulls: Option<&Bitmap>,
    initial_active: Option<&SelectivityVector>,
    fsst: &FsstTable,
    prefix: &[u8],
    tmp_u64: &mut Vec<u64>,
) -> Result<SelectivityVector, IoError> {
    let (min_l, bw, packed_lens, comp) = parse_fsst_page_header(body, num_rows)?;
    let mut bits = MutableBitmap::new_all_unset(num_rows);
    let mut pos = 0usize;
    if bw == 0 {
        for i in 0..num_rows {
            let end = pos
                .checked_add(min_l)
                .ok_or_else(|| IoError::data_corruption("FSST row offset overflow"))?;
            if end > comp.len() {
                exn::bail!(IoError::data_corruption("Truncated FSST row payload"));
            }
            if initial_active.is_none_or(|s| s.is_selected(i))
                && nulls.is_none_or(|n| n.is_set(i))
                && fsst.decoded_starts_with(&comp[pos..end], prefix)?
            {
                bits.set(i);
            }
            pos = end;
        }
    } else {
        unpack_u64_lanes(packed_lens, num_rows, bw, tmp_u64);
        for (i, &d) in tmp_u64.iter().enumerate() {
            let comp_len = usize::try_from(d)
                .ok()
                .and_then(|v| v.checked_add(min_l))
                .ok_or_else(|| IoError::data_corruption("FSST row length overflow"))?;
            let end = pos
                .checked_add(comp_len)
                .ok_or_else(|| IoError::data_corruption("FSST row offset overflow"))?;
            if end > comp.len() {
                exn::bail!(IoError::data_corruption("Truncated FSST row payload"));
            }
            if initial_active.is_none_or(|s| s.is_selected(i))
                && nulls.is_none_or(|n| n.is_set(i))
                && fsst.decoded_starts_with(&comp[pos..end], prefix)?
            {
                bits.set(i);
            }
            pos = end;
        }
    }
    Ok(SelectivityVector::from_bitmap(bits.freeze()))
}

/// Extracts a literal prefix from a SQL LIKE pattern if and only if the pattern is of the form
/// `<literal>%` with no `%`, `_`, or `\` inside `<literal>`.
pub fn literal_like_prefix(pattern: &str) -> Option<&[u8]> {
    let prefix = pattern.strip_suffix('%')?;
    if prefix.contains('%') || prefix.contains('_') || prefix.contains('\\') {
        return None;
    }
    Some(prefix.as_bytes())
}
