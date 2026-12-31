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

//! Pure byte-slice dictionary and plain string/binary page encoders for `.goose` files.

use std::collections::HashSet;

use exn::Result;

use crate::FormatError;
use crate::paged::DICT_ENTRIES_ZSTD;
use crate::paged::MAX_ZSTD_DICT_ENTRY_BYTES;
use crate::paged::PageCodec;
use crate::paged::bitpack::bit_width_u64;
use crate::paged::bitpack::compress_page;
use crate::paged::bitpack::pack_u64_lanes;

pub fn encode_dict_codes_body(codes: &[u32], out: &mut Vec<u8>) {
    let max_c = codes.iter().copied().max().unwrap_or(0);
    let bw = bit_width_u64(u64::from(max_c));
    out.push(bw);
    if bw > 0 {
        let u64s: Vec<u64> = codes.iter().map(|&c| u64::from(c)).collect();
        pack_u64_lanes(&u64s, bw, out);
    }
}

pub fn encode_utf8_plain_body<'a>(
    num_rows: usize,
    get_row: impl Fn(usize) -> Option<&'a [u8]>,
    out: &mut Vec<u8>,
) {
    if num_rows == 0 {
        out.extend_from_slice(&0u32.to_le_bytes());
        out.push(0);
        return;
    }
    let mut lens = Vec::with_capacity(num_rows);
    let mut total = 0usize;
    let mut min_l = u32::MAX;
    let mut max_l = 0u32;
    for i in 0..num_rows {
        let l = get_row(i).map_or(0, <[u8]>::len) as u32;
        min_l = min_l.min(l);
        max_l = max_l.max(l);
        total += l as usize;
        lens.push(l);
    }
    let bw = bit_width_u64(u64::from(max_l - min_l));
    out.extend_from_slice(&min_l.to_le_bytes());
    out.push(bw);
    if bw > 0 {
        let deltas: Vec<u64> = lens.iter().map(|&l| u64::from(l - min_l)).collect();
        pack_u64_lanes(&deltas, bw, out);
    }
    out.reserve(total);
    for i in 0..num_rows {
        if let Some(s) = get_row(i) {
            out.extend_from_slice(s);
        }
    }
}

/// Dictionaries up to this many entries are accepted on cardinality alone; larger ones must also
/// shrink the payload (see `dict_pays_off`).
const SMALL_DICT_CARD: usize = 4_096;
/// Fewest repeated values in 4,096 rows for which a stripe dictionary stays worth building. In
/// rows drawn at random from `k` values, about `4,096^2 / (2k)` rows repeat an earlier value, which
/// is 128 even at `k = MAX_DICT_CARD`, so fewer repeats indicate a column far above the dictionary
/// limit.
const MIN_DICT_PREFIX_REPEATS: usize = 32;
/// Rows sampled across a stripe of at least `SPREAD_SAMPLE_MIN_ROWS` rows before a dictionary is
/// abandoned for a unique 4,096-row prefix.
const SPREAD_SAMPLE_ROWS: usize = 4_096;
/// Fewest stripe rows for which a unique prefix is confirmed on rows spread across the stripe. A
/// value may first appear in the prefix and repeat only later, as in sequential or clustered
/// keys; smaller stripes have too few rows after the prefix to repay the dictionary.
pub const SPREAD_SAMPLE_MIN_ROWS: usize = 32_768;
/// Fewest raw entry bytes for which a dictionary sidecar is compressed.
const MIN_ZSTD_DICT_ENTRY_BYTES: usize = 4 << 10;

/// True when the first `valid_seen` non-null rows of an automatically encoded column already hold
/// too many distinct values (`distinct`) for a dictionary to pay off. Checked once at 512 rows,
/// which catches near-unique values in small stripes, and once at 4,096 rows. In stripes of at
/// least `SPREAD_SAMPLE_MIN_ROWS` rows the 4,096-row result is only a candidate, confirmed by
/// `spread_sample_too_distinct`.
pub fn dict_prefix_too_distinct(valid_seen: usize, distinct: usize, num_rows: usize) -> bool {
    match valid_seen {
        512 => distinct > 480 && num_rows < 16_384,
        4_096 => {
            (distinct * 4 > valid_seen * 3 && num_rows < SPREAD_SAMPLE_MIN_ROWS)
                || distinct + MIN_DICT_PREFIX_REPEATS > valid_seen
        }
        _ => false,
    }
}

/// True when the non-null rows among `SPREAD_SAMPLE_ROWS` rows spaced evenly across the stripe
/// repeat fewer than `MIN_DICT_PREFIX_REPEATS` values, so values repeating only after a unique
/// prefix still get a dictionary while unique columns are abandoned after reading the sample.
pub fn spread_sample_too_distinct<'a>(
    num_rows: usize,
    get_row: &impl Fn(usize) -> &'a [u8],
    is_valid: impl Fn(usize) -> bool,
) -> bool {
    let mut seen: HashSet<&[u8]> = HashSet::with_capacity(SPREAD_SAMPLE_ROWS);
    let mut sampled = 0usize;
    for row in (0..SPREAD_SAMPLE_ROWS).map(|k| k * num_rows / SPREAD_SAMPLE_ROWS) {
        if is_valid(row) {
            sampled += 1;
            seen.insert(get_row(row));
        }
    }
    seen.len() + MIN_DICT_PREFIX_REPEATS > sampled
}

/// True when an automatic dictionary of `entries` values over `valid_rows` non-null rows (of
/// `num_rows` rows whose values total `payload_bytes`) is worth writing: it holds at most one
/// entry per two valid rows, and, beyond `SMALL_DICT_CARD` entries, its `sidecar_bytes` sidecar
/// plus bit-packed codes take at most three quarters of the plain payload.
pub fn dict_pays_off(
    entries: usize,
    sidecar_bytes: usize,
    valid_rows: usize,
    num_rows: usize,
    payload_bytes: usize,
) -> bool {
    if entries * 2 > valid_rows.max(1) {
        return false;
    }
    if entries <= SMALL_DICT_CARD {
        return true;
    }
    let code_bits = usize::from(bit_width_u64(entries as u64 - 1));
    let code_bytes = (num_rows * code_bits).div_ceil(8);
    (sidecar_bytes + code_bytes) * 4 <= payload_bytes * 3
}

/// Serializes a byte-string dictionary sidecar: `[count: u32]`, then `[len: u32][bytes]` per
/// entry. With a `zstd_level`, entries of `MIN_ZSTD_DICT_ENTRY_BYTES` to
/// `MAX_ZSTD_DICT_ENTRY_BYTES` are stored as `[raw_len: u32][Zstd frame]` after the count, which
/// is flagged with `DICT_ENTRIES_ZSTD`, when that saves at least 15%.
pub fn encode_dict_sidecar(
    entries: &[&[u8]],
    zstd_level: Option<i32>,
) -> Result<Vec<u8>, FormatError> {
    let count = u32::try_from(entries.len())
        .map_err(|_| FormatError::overflow("Goose dictionary exceeds u32 entries"))?;
    let raw_len = entries.iter().map(|s| 4 + s.len()).sum::<usize>();
    let mut raw = Vec::with_capacity(4 + raw_len);
    raw.extend_from_slice(&count.to_le_bytes());
    for s in entries {
        let len = u32::try_from(s.len())
            .map_err(|_| FormatError::overflow("Goose dictionary entry exceeds 4 GiB"))?;
        raw.extend_from_slice(&len.to_le_bytes());
        raw.extend_from_slice(s);
    }
    let Some(level) = zstd_level
        .filter(|_| (MIN_ZSTD_DICT_ENTRY_BYTES..=MAX_ZSTD_DICT_ENTRY_BYTES).contains(&raw_len))
    else {
        return Ok(raw);
    };
    let frame = compress_page(&raw[4..], PageCodec::Zstd, level, None)?;
    if frame.len() * 100 > raw_len * 85 {
        return Ok(raw);
    }
    let mut packed = Vec::with_capacity(8 + frame.len());
    packed.extend_from_slice(&(count | DICT_ENTRIES_ZSTD).to_le_bytes());
    packed.extend_from_slice(&(raw_len as u32).to_le_bytes());
    packed.extend_from_slice(&frame);
    Ok(packed)
}
