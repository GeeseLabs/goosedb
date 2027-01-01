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

//! Pure byte-slice dictionary, plain, FSST, ZstdDict, and GOF1 `VarlenOffsets` column encoders.

use std::collections::HashMap;
use std::collections::HashSet;
use std::io::Seek;
use std::io::Write;

use exn::Result;
use hashcrew::xxhash::xxh3_64;

use crate::EncoderProfile;
use crate::FormatError;
use crate::encoding::CodecChoice;
use crate::encoding::DEFAULT_ZSTD_LEVEL;
use crate::encoding::EncodingChoice;
use crate::fsst::FsstTable;
use crate::fsst::encode_utf8_fsst_rows;
use crate::io_error;
use crate::length_stats::LengthRange;
use crate::length_stats::utf8_continuation_bytes;
use crate::paged::DICT_ENTRIES_FSST;
use crate::paged::DICT_ENTRIES_ZSTD;
use crate::paged::MAX_DICT_CARD;
use crate::paged::MAX_MINMAX_BYTES;
use crate::paged::MAX_PAGE_SUB_BLOCK_BYTES;
use crate::paged::MAX_ZSTD_DICT_ENTRY_BYTES;
use crate::paged::MINMAX_BYTES_TRUNC_HI;
use crate::paged::MINMAX_BYTES_TRUNC_LO;
use crate::paged::PageCodec;
use crate::paged::PageEncoding;
use crate::paged::PagedColumnMeta;
use crate::paged::bitpack::bit_width_u64;
use crate::paged::bitpack::compress_page;
use crate::paged::bitpack::encode_null_header_with;
use crate::paged::bitpack::pack_u64_lanes;
use crate::paged::column_input::BitSlice;
use crate::paged::dict_rle::try_encode_dict_rle_body;
use crate::paged::encode::PageCompressionPolicy;
use crate::paged::encode::PagePayload;
use crate::paged::encode::PageSink;
use crate::paged::encode::PagedColumnWriteResult;
use crate::paged::encode::WriteColOpts;
use crate::paged::encode::codec_choice_to_page_codec;
use crate::paged::encode::sample_page_ranges;
use crate::paged::encode::write_block_span;
use crate::paged::encode::zstd_level;
use crate::paged::index::PageEntry;
use crate::paged::index::PageLayout;
use crate::paged::index::PageMinMax;
use crate::paged::index::SubBlockEntry;
use crate::paged::offsets::OffsetsBlockBuilder;
use crate::paged::zstd_dict::ZstdDictBudget;
use crate::paged::zstd_dict::ZstdDictPageCompressor;
use crate::paged::zstd_dict::train_zstd_dict;
use crate::schema::FormatScalar;
use crate::schema::PhysicalType;
use crate::schema::TableHll;
use crate::skip_index::build_page_dict_masks_with;
use crate::skip_index::build_stripe_bloom;
use crate::stripe::DistinctCount;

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
/// Fewest repeated values in 4,096 rows for which a stripe dictionary stays worth building.
const MIN_DICT_PREFIX_REPEATS: usize = 32;
/// Rows sampled across a stripe of at least `SPREAD_SAMPLE_MIN_ROWS` rows before a dictionary is
/// abandoned for a unique 4,096-row prefix.
const SPREAD_SAMPLE_ROWS: usize = 4_096;
/// Fewest stripe rows for which a unique prefix is confirmed on rows spread across the stripe.
pub const SPREAD_SAMPLE_MIN_ROWS: usize = 32_768;
/// Fewest raw entry bytes for which a dictionary sidecar is compressed.
const MIN_ZSTD_DICT_ENTRY_BYTES: usize = 4 << 10;

/// Fewest rows for which FSST is trained (or four pages, when pages are smaller).
const FSST_MIN_ROWS: usize = 1_024;
/// Fewest sampled plain page bytes for which FSST is trained.
const FSST_MIN_SAMPLE_BYTES: usize = 2 << 10;
/// Sampled row bytes an FSST symbol table is trained from.
const FSST_TRAINING_BYTES: usize = 24 << 10;
/// Sampled pages at least this large on average give per-page Zstd enough history on their own.
const ZSTD_DICT_MAX_AVG_PAGE_BYTES: usize = 512 << 10;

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

/// Encodes a byte/UTF-8 stripe dictionary sidecar using `DICT_ENTRIES_FSST` (`1 << 30`):
/// `[header: u32 (count | DICT_ENTRIES_FSST)][offsets: u32 × (count + 1)][fsst_encoded_bytes]`.
pub fn encode_dict_sidecar_fsst(
    entries: &[&[u8]],
    fsst: &FsstTable,
) -> Result<Vec<u8>, FormatError> {
    let count = u32::try_from(entries.len())
        .map_err(|_| FormatError::overflow("Goose dictionary exceeds u32 entries"))?;
    if entries.len() > MAX_DICT_CARD {
        exn::bail!(FormatError::overflow(
            "Goose dictionary exceeds max cardinality"
        ));
    }
    let mut offsets: Vec<u32> = Vec::with_capacity(entries.len() + 1);
    let mut encoded: Vec<u8> = Vec::new();
    offsets.push(0);
    for s in entries {
        fsst.encode_one(s, &mut encoded);
        let end = u32::try_from(encoded.len())
            .map_err(|_| FormatError::overflow("Goose FSST dictionary exceeds 4 GiB"))?;
        offsets.push(end);
    }
    let mut out = Vec::with_capacity(4 + offsets.len() * 4 + encoded.len());
    out.extend_from_slice(&(count | DICT_ENTRIES_FSST).to_le_bytes());
    for off in offsets {
        out.extend_from_slice(&off.to_le_bytes());
    }
    out.extend_from_slice(&encoded);
    Ok(out)
}

struct StringCodecChoice {
    encoding: PageEncoding,
    codec: PageCodec,
    fsst: Option<FsstTable>,
    zstd_dict: Option<Vec<u8>>,
}

impl StringCodecChoice {
    fn plain(codec: PageCodec) -> Self {
        Self {
            encoding: PageEncoding::Plain,
            codec,
            fsst: None,
            zstd_dict: None,
        }
    }
}

#[inline]
fn encode_nulls(
    num_rows: usize,
    nulls: Option<BitSlice<'_>>,
    start: usize,
    out: &mut Vec<u8>,
) -> u32 {
    encode_null_header_with(
        num_rows,
        nulls.is_some(),
        |i| nulls.is_none_or(|bm| bm.is_set(start + i)),
        out,
    )
}

#[cfg(feature = "test-utils")]
pub fn encode_plain_page<'a>(
    start: usize,
    len: usize,
    nulls: Option<BitSlice<'_>>,
    row: &impl Fn(usize) -> Option<&'a [u8]>,
    buf: &mut Vec<u8>,
) {
    buf.clear();
    encode_nulls(len, nulls, start, buf);
    encode_utf8_plain_body(len, |i| row(start + i), buf);
}

fn encode_plain_payload_only<'a>(
    start: usize,
    len: usize,
    row: &impl Fn(usize) -> Option<&'a [u8]>,
    buf: &mut Vec<u8>,
) {
    buf.clear();
    for i in 0..len {
        if let Some(s) = row(start + i) {
            buf.extend_from_slice(s);
        }
    }
}

fn choose_string_codec<'a>(
    num_rows: usize,
    get_row: &impl Fn(usize) -> &'a [u8],
    is_utf8: bool,
    nulls: Option<BitSlice<'_>>,
    page_rows: usize,
    sample_ranges: &[(usize, usize)],
    explicit_codec: Option<PageCodec>,
) -> Result<StringCodecChoice, FormatError> {
    if let Some(codec) = explicit_codec {
        return Ok(StringCodecChoice::plain(codec));
    }
    let row = |i: usize| nulls.is_none_or(|b| b.is_set(i)).then(|| get_row(i));
    let mut plain_total = 0usize;
    let mut zstd_total = 0usize;
    let mut buf = Vec::with_capacity(32 * 1024);
    for &(st, ln) in sample_ranges {
        encode_plain_payload_only(st, ln, &row, &mut buf);
        plain_total += buf.len();
        if !buf.is_empty() {
            zstd_total += compress_page(&buf, PageCodec::Zstd, DEFAULT_ZSTD_LEVEL, None)?.len();
        }
    }
    let plain_codec = if plain_total > 0 && zstd_total * 100 <= plain_total * 85 {
        PageCodec::Zstd
    } else {
        PageCodec::None
    };

    if is_utf8
        && num_rows >= FSST_MIN_ROWS.min(4 * page_rows)
        && plain_total >= FSST_MIN_SAMPLE_BYTES
    {
        let mut samples: Vec<&[u8]> = Vec::new();
        let mut sample_bytes = 0usize;
        for s in sample_ranges
            .iter()
            .flat_map(|&(st, ln)| (st..st + ln).filter_map(row))
            .filter(|s| !s.is_empty())
        {
            samples.push(s);
            sample_bytes += s.len();
            if sample_bytes >= FSST_TRAINING_BYTES {
                break;
            }
        }
        if let Some(tbl) = FsstTable::train(&samples) {
            let mut fsst_total = 0usize;
            let mut fsst_lz4_total = 0usize;
            for &(st, ln) in sample_ranges {
                buf.clear();
                encode_utf8_fsst_rows(ln, |i| row(st + i), &tbl, &mut buf);
                fsst_total += buf.len();
                let lz4 = compress_page(&buf, PageCodec::Lz4, DEFAULT_ZSTD_LEVEL, None)?;
                fsst_lz4_total += lz4.len().min(buf.len());
            }
            let sampled_rows: usize = sample_ranges.iter().map(|&(_, ln)| ln).sum();
            let table_share = (tbl.serialize().len() * sampled_rows).div_ceil(num_rows.max(1));
            fsst_total += table_share;
            fsst_lz4_total += table_share;
            let codec =
                if fsst_total * 100 <= plain_total * 82 && fsst_total * 100 <= zstd_total * 130 {
                    Some(PageCodec::None)
                } else if fsst_lz4_total * 100 <= zstd_total * 112
                    && fsst_lz4_total * 100 <= plain_total * 75
                {
                    Some(PageCodec::Lz4)
                } else {
                    None
                };
            if let Some(codec) = codec {
                return Ok(StringCodecChoice {
                    encoding: PageEncoding::Fsst,
                    codec,
                    fsst: Some(tbl),
                    zstd_dict: None,
                });
            }
        }
    }

    if plain_codec == PageCodec::Zstd
        && num_rows >= 2 * page_rows
        && plain_total < ZSTD_DICT_MAX_AVG_PAGE_BYTES * sample_ranges.len()
    {
        let budget = ZstdDictBudget::for_page_bytes(plain_total / sample_ranges.len());
        let share = budget.training_bytes / sample_ranges.len();
        let training = sample_ranges.iter().flat_map(|&(st, ln)| {
            let mut taken = 0usize;
            (st..st + ln).filter_map(row).take_while(move |s| {
                taken += s.len();
                taken <= share
            })
        });
        if let Some(dict) = train_zstd_dict(training, budget) {
            let num_pages = num_rows.div_ceil(page_rows);
            let sampled: Vec<usize> = sample_ranges
                .iter()
                .map(|&(st, _)| st / page_rows)
                .collect();
            let mut held_out: Vec<usize> = sampled
                .iter()
                .map(|&p| if p + 1 < num_pages { p + 1 } else { p - 1 })
                .filter(|p| !sampled.contains(p))
                .collect();
            held_out.sort_unstable();
            held_out.dedup();
            let mut compressor = ZstdDictPageCompressor::new(DEFAULT_ZSTD_LEVEL, &dict)?;
            let (mut zstd_held_out, mut dict_held_out, mut held_out_rows) = (0usize, 0usize, 0);
            for page in held_out {
                let st = page * page_rows;
                let ln = (num_rows - st).min(page_rows);
                encode_plain_payload_only(st, ln, &row, &mut buf);
                if buf.is_empty() {
                    continue;
                }
                let zstd = compress_page(&buf, PageCodec::Zstd, DEFAULT_ZSTD_LEVEL, None)?;
                zstd_held_out += zstd.len().min(buf.len());
                dict_held_out += compressor.compress(&buf)?.len().min(buf.len());
                held_out_rows += ln;
            }
            let dict_share = (dict.len() * held_out_rows).div_ceil(num_rows);
            if held_out_rows > 0 && (dict_held_out + dict_share) * 100 < zstd_held_out * 92 {
                return Ok(StringCodecChoice {
                    encoding: PageEncoding::Plain,
                    codec: PageCodec::ZstdDict,
                    fsst: None,
                    zstd_dict: Some(dict),
                });
            }
        }
    }
    Ok(StringCodecChoice::plain(plain_codec))
}

pub fn write_bytes_column<'a>(
    out: &mut (impl Seek + Write),
    num_rows: usize,
    get_row: impl Fn(usize) -> &'a [u8],
    is_utf8: bool,
    nulls: Option<BitSlice<'_>>,
    opts: WriteColOpts,
) -> Result<PagedColumnWriteResult, FormatError> {
    let WriteColOpts {
        logical_bytes,
        encoding_choice,
        codec_choice,
        profile,
        page_rows,
    } = opts;
    let avg_row_bytes = logical_bytes / num_rows.max(1) as u64;
    let large_values = avg_row_bytes > 65_536;
    let sample_ranges = sample_page_ranges(num_rows, page_rows);
    let explicit_codec = match codec_choice {
        CodecChoice::Explicit(_) => Some(codec_choice_to_page_codec(codec_choice, PageCodec::None)),
        CodecChoice::Auto => None,
    };

    let mut dict_entries: Option<Vec<&'a [u8]>> = None;
    let mut dict_codes: Option<Vec<u32>> = None;
    let mut dict_sidecar: Option<Vec<u8>> = None;
    let mut fsst_table: Option<FsstTable> = None;
    let dict_zstd_level =
        (explicit_codec != Some(PageCodec::None)).then(|| zstd_level(codec_choice));
    let try_dict = matches!(
        encoding_choice,
        EncodingChoice::Auto | EncodingChoice::Dictionary
    ) && num_rows >= 16
        && (!large_values || encoding_choice == EncodingChoice::Dictionary);
    if try_dict {
        let auto = encoding_choice == EncodingChoice::Auto;
        let valid_rows = nulls.map_or(num_rows, |bm| bm.count_ones());
        let mut map: HashMap<&'a [u8], u32> = HashMap::with_capacity(256);
        let mut dv: Vec<&'a [u8]> = Vec::with_capacity(256);
        let mut codes = Vec::with_capacity(num_rows);
        let mut fits = true;
        let mut valid_seen = 0usize;
        let mut payload_bytes = 0usize;
        for i in 0..num_rows {
            if nulls.is_none_or(|b| b.is_set(i)) {
                valid_seen += 1;
                let s = get_row(i);
                payload_bytes += s.len();
                let c = if let Some(&id) = map.get(s) {
                    id
                } else {
                    if dv.len() >= MAX_DICT_CARD || (auto && (dv.len() + 1) * 2 > valid_rows) {
                        fits = false;
                        break;
                    }
                    let id = dv.len() as u32;
                    dv.push(s);
                    map.insert(s, id);
                    id
                };
                codes.push(c);
                if auto
                    && dict_prefix_too_distinct(valid_seen, dv.len(), num_rows)
                    && (num_rows < SPREAD_SAMPLE_MIN_ROWS
                        || spread_sample_too_distinct(num_rows, &get_row, |r| {
                            nulls.is_none_or(|b| b.is_set(r))
                        }))
                {
                    fits = false;
                    break;
                }
            } else {
                codes.push(0);
            }
        }
        if fits && !dv.is_empty() {
            let raw_dict_len = 4 + dv.iter().map(|s| 4 + s.len()).sum::<usize>();
            let prefer_random_access_dict =
                explicit_codec.is_none() && profile != EncoderProfile::CompactArchive;
            let mut sidecar: Option<Vec<u8>> = None;
            let mut dict_fsst: Option<FsstTable> = None;
            let mut fsst_tbl_len = 0usize;
            if dict_zstd_level.is_some()
                && dv.len() >= 16
                && raw_dict_len >= MIN_ZSTD_DICT_ENTRY_BYTES
                && let Some(tbl) = FsstTable::train(&dv)
            {
                let tbl_bytes_len = tbl.serialize().len();
                let fsst_sidecar = encode_dict_sidecar_fsst(&dv, &tbl)?;
                let fsst_total = fsst_sidecar.len().saturating_add(tbl_bytes_len);
                if prefer_random_access_dict {
                    if fsst_total * 100 <= raw_dict_len * 85 {
                        sidecar = Some(fsst_sidecar);
                        dict_fsst = Some(tbl);
                        fsst_tbl_len = tbl_bytes_len;
                    }
                } else {
                    let zstd_sidecar = encode_dict_sidecar(&dv, dict_zstd_level)?;
                    if fsst_total < zstd_sidecar.len() {
                        sidecar = Some(fsst_sidecar);
                        dict_fsst = Some(tbl);
                        fsst_tbl_len = tbl_bytes_len;
                    } else {
                        sidecar = Some(zstd_sidecar);
                    }
                }
            }
            let sidecar = match sidecar {
                Some(s) => s,
                None => encode_dict_sidecar(&dv, dict_zstd_level)?,
            };
            if !auto
                || dict_pays_off(
                    dv.len(),
                    sidecar.len() + fsst_tbl_len,
                    valid_seen,
                    num_rows,
                    payload_bytes,
                )
            {
                dict_entries = Some(dv);
                dict_codes = Some(codes);
                dict_sidecar = Some(sidecar);
                if let Some(tbl) = dict_fsst {
                    fsst_table = Some(tbl);
                }
            }
        }
    }

    let mut zstd_dict: Option<Vec<u8>> = None;
    let (chosen_enc, chosen_codec) = if encoding_choice == EncodingChoice::Plain {
        (
            PageEncoding::Plain,
            explicit_codec.unwrap_or(PageCodec::None),
        )
    } else if dict_codes.is_some() {
        (
            PageEncoding::DictBitPack,
            explicit_codec.unwrap_or(PageCodec::None),
        )
    } else if large_values {
        (
            PageEncoding::Plain,
            explicit_codec.unwrap_or(PageCodec::Lz4),
        )
    } else {
        let choice = choose_string_codec(
            num_rows,
            &get_row,
            is_utf8,
            nulls,
            page_rows,
            &sample_ranges,
            explicit_codec,
        )?;
        fsst_table = choice.fsst;
        zstd_dict = choice.zstd_dict;
        (choice.encoding, choice.codec)
    };

    if chosen_enc != PageEncoding::DictBitPack {
        dict_entries = None;
        dict_codes = None;
        dict_sidecar = None;
    }

    let use_split_offsets = chosen_enc != PageEncoding::DictBitPack
        && (0..num_rows).step_by(page_rows).any(|page_start| {
            let len = (num_rows - page_start).min(page_rows);
            let mut first: Option<&[u8]> = None;
            for i in 0..len {
                if nulls.is_none_or(|b| b.is_set(page_start + i)) {
                    let s = get_row(page_start + i);
                    match first {
                        None => first = Some(s),
                        Some(prev) if prev != s => return true,
                        Some(_) => {}
                    }
                }
            }
            false
        });

    let compression_policy = PageCompressionPolicy::from_options(codec_choice, opts.profile);
    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?
        .with_compression_policy(compression_policy);
    sink.split_offsets = use_split_offsets;
    let offsets_codec = explicit_codec.unwrap_or(PageCodec::Zstd);
    let mut offsets_builder = use_split_offsets.then(|| {
        OffsetsBlockBuilder::new(
            is_utf8,
            num_rows.div_ceil(page_rows),
            offsets_codec,
            sink.zstd_level,
        )
        .with_compression_policy(compression_policy)
    });
    let mut zstd_dict_pages = zstd_dict
        .as_deref()
        .map(|d| ZstdDictPageCompressor::new(sink.zstd_level, d))
        .transpose()?;
    let mut stripe_min: Option<&'a [u8]> = None;
    let mut stripe_max: Option<&'a [u8]> = None;
    let mut stripe_length_range = LengthRange::all_null(is_utf8);
    let dict_lens: Option<Vec<(u32, u32, bool)>> = dict_entries
        .as_deref()
        .map(|dv| {
            dv.iter()
                .map(|s| {
                    let b = u32::try_from(s.len())
                        .map_err(|_| FormatError::overflow("Goose string length exceeds u32"))?;
                    let ascii = is_utf8 && s.is_ascii();
                    let c = if is_utf8 && !ascii {
                        b.saturating_sub(utf8_continuation_bytes(s))
                    } else {
                        b
                    };
                    Ok((b, c, ascii))
                })
                .collect::<Result<Vec<_>, FormatError>>()
        })
        .transpose()?;
    let compute_page_length_range =
        |page_start: usize, len: usize| -> Result<LengthRange, FormatError> {
            let mut min_b = u32::MAX;
            let mut max_b = 0u32;
            let mut min_c = u32::MAX;
            let mut max_c = 0u32;
            let mut any = false;
            let mut all_ascii = is_utf8;
            for i in 0..len {
                if nulls.is_none_or(|b| b.is_set(page_start + i)) {
                    let s = get_row(page_start + i);
                    let b = u32::try_from(s.len())
                        .map_err(|_| FormatError::overflow("Goose string length exceeds u32"))?;
                    let ascii = is_utf8 && s.is_ascii();
                    let c = if is_utf8 && !ascii {
                        b.saturating_sub(utf8_continuation_bytes(s))
                    } else {
                        b
                    };
                    any = true;
                    all_ascii &= ascii;
                    min_b = min_b.min(b);
                    max_b = max_b.max(b);
                    min_c = min_c.min(c);
                    max_c = max_c.max(c);
                }
            }
            if !any {
                Ok(LengthRange::all_null(is_utf8))
            } else {
                Ok(LengthRange::from_bounds(
                    min_b, max_b, min_c, max_c, all_ascii,
                ))
            }
        };
    let mut raw = Vec::with_capacity(64 * 1024);

    for page_start in (0..num_rows).step_by(page_rows) {
        let len = (num_rows - page_start).min(page_rows);
        let mut pmin: Option<&'a [u8]> = None;
        let mut pmax: Option<&'a [u8]> = None;
        let mut page_payload_bytes = 0usize;
        for i in 0..len {
            if nulls.is_none_or(|b| b.is_set(page_start + i)) {
                let s = get_row(page_start + i);
                page_payload_bytes = page_payload_bytes.saturating_add(s.len());
                if pmin.is_none_or(|m| s < m) {
                    pmin = Some(s);
                }
                if pmax.is_none_or(|m| s > m) {
                    pmax = Some(s);
                }
            }
        }
        let min_max = match (pmin, pmax) {
            (Some(lo), Some(hi)) => {
                if stripe_min.is_none_or(|m| lo < m) {
                    stripe_min = Some(lo);
                }
                if stripe_max.is_none_or(|m| hi > m) {
                    stripe_max = Some(hi);
                }
                let mut truncated_flags = 0u8;
                let lo_b = if lo.len() <= MAX_MINMAX_BYTES {
                    lo.to_vec()
                } else {
                    truncated_flags |= MINMAX_BYTES_TRUNC_LO;
                    lo[..MAX_MINMAX_BYTES].to_vec()
                };
                let hi_b = if hi.len() <= MAX_MINMAX_BYTES {
                    hi.to_vec()
                } else {
                    truncated_flags |= MINMAX_BYTES_TRUNC_HI;
                    hi[..MAX_MINMAX_BYTES].to_vec()
                };
                PageMinMax::Bytes {
                    lo: lo_b,
                    hi: hi_b,
                    truncated_flags,
                }
            }
            _ => PageMinMax::None,
        };
        let pnulls = nulls.map_or(0u32, |bm| {
            (0..len).filter(|&i| !bm.is_set(page_start + i)).count() as u32
        });
        let is_const_or_all_null = (pnulls as usize == len) || (pmin.is_some() && pmin == pmax);
        let use_sub_blocks = !is_const_or_all_null
            && chosen_enc != PageEncoding::DictBitPack
            && len > 1
            && page_payload_bytes > MAX_PAGE_SUB_BLOCK_BYTES;

        if use_sub_blocks {
            let page_length_range = if let Some(ob) = offsets_builder.as_mut() {
                ob.push_variable(
                    len,
                    nulls.is_some(),
                    |i| nulls.is_none_or(|b| b.is_set(page_start + i)),
                    |i| get_row(page_start + i),
                )?
            } else {
                compute_page_length_range(page_start, len)?
            };
            stripe_length_range = stripe_length_range.merge(page_length_range);
            let mut sub_blocks = Vec::new();
            let mut sub_rel = 0u32;
            let mut page_ulen = 0u64;
            let mut page_hasher = crc32fast::Hasher::new();
            let mut pos_in_page = 0usize;
            while pos_in_page < len {
                let mut sub_len = 0usize;
                let mut sub_bytes = 0usize;
                while pos_in_page + sub_len < len {
                    let row_idx = page_start + pos_in_page + sub_len;
                    let rlen = if nulls.is_none_or(|b| b.is_set(row_idx)) {
                        if use_split_offsets {
                            get_row(row_idx).len()
                        } else {
                            get_row(row_idx).len().saturating_add(4)
                        }
                    } else if use_split_offsets {
                        0
                    } else {
                        4
                    };
                    if use_split_offsets {
                        if sub_bytes > 0
                            && rlen > 0
                            && sub_bytes.saturating_add(rlen) > MAX_PAGE_SUB_BLOCK_BYTES
                        {
                            break;
                        }
                    } else if sub_len > 0
                        && sub_bytes.saturating_add(rlen) > MAX_PAGE_SUB_BLOCK_BYTES
                    {
                        break;
                    }
                    sub_bytes = sub_bytes.saturating_add(rlen);
                    sub_len += 1;
                }
                raw.clear();
                if use_split_offsets {
                    for i in 0..sub_len {
                        let row_idx = page_start + pos_in_page + i;
                        if nulls.is_none_or(|b| b.is_set(row_idx)) {
                            raw.extend_from_slice(get_row(row_idx));
                        }
                    }
                } else {
                    let _ = encode_nulls(sub_len, nulls, page_start + pos_in_page, &mut raw);
                    encode_utf8_plain_body(
                        sub_len,
                        |i| {
                            nulls
                                .is_none_or(|b| b.is_set(page_start + pos_in_page + i))
                                .then(|| get_row(page_start + pos_in_page + i))
                        },
                        &mut raw,
                    );
                }
                let sub_codec =
                    if chosen_enc == PageEncoding::Fsst && chosen_codec == PageCodec::None {
                        PageCodec::Zstd
                    } else {
                        chosen_codec
                    };
                let compressed =
                    compress_page(&raw, sub_codec, sink.zstd_level, zstd_dict.as_deref())?;
                let (final_bytes, final_codec) = if sub_codec != PageCodec::None
                    && sink.accept_compressed(raw.len(), compressed.len(), PageEncoding::SubBlocks)
                {
                    (compressed.as_slice(), sub_codec)
                } else {
                    (raw.as_slice(), PageCodec::None)
                };
                let sb_crc = crc32fast::hash(final_bytes);
                page_hasher.update(final_bytes);
                out.write_all(final_bytes).map_err(io_error)?;
                let sb_comp = u32::try_from(final_bytes.len())
                    .map_err(|_| FormatError::overflow("Goose sub-block exceeds 4 GiB"))?;
                let sb_uncomp = u32::try_from(raw.len())
                    .map_err(|_| FormatError::overflow("Goose sub-block exceeds 4 GiB"))?;
                sub_blocks.push(SubBlockEntry {
                    rel_offset: sub_rel,
                    compressed_len: sb_comp,
                    uncompressed_len: sb_uncomp,
                    crc32: sb_crc,
                    num_rows: sub_len as u32,
                    codec: final_codec,
                });
                sub_rel = sub_rel
                    .checked_add(sb_comp)
                    .ok_or_else(|| FormatError::overflow("Goose sub-block page exceeds 4 GiB"))?;
                page_ulen = page_ulen.saturating_add(u64::from(sb_uncomp));
                pos_in_page += sub_len;
            }
            sink.record(PageEntry {
                rel_offset: sink.rel_offset,
                compressed_len: sub_rel,
                uncompressed_len: u32::try_from(page_ulen).unwrap_or(u32::MAX),
                crc32: page_hasher.finalize(),
                num_rows: len as u32,
                null_count: pnulls,
                layout: PageLayout::SubBlocks(sub_blocks.into_boxed_slice()),
                min_max,
                length_range: Some(page_length_range),
            })?;
            continue;
        }

        raw.clear();
        let (page_enc, page_codec, page_length_range) = if pnulls as usize == len {
            let lr = if let Some(ob) = offsets_builder.as_mut() {
                ob.push_all_null()?
            } else {
                LengthRange::all_null(is_utf8)
            };
            let _ = encode_nulls(len, nulls, page_start, &mut raw);
            (PageEncoding::Constant, PageCodec::None, lr)
        } else if pmin.is_some() && pmin == pmax {
            let s = pmin.unwrap();
            let lr = if let Some(ob) = offsets_builder.as_mut() {
                ob.push_constant(
                    len,
                    nulls.is_some(),
                    |i| nulls.is_none_or(|b| b.is_set(page_start + i)),
                    s,
                )?
            } else {
                LengthRange::from_single_value(s, is_utf8)?
            };
            let _ = encode_nulls(len, nulls, page_start, &mut raw);
            raw.extend_from_slice(&(s.len() as u32).to_le_bytes());
            raw.extend_from_slice(s);
            (PageEncoding::Constant, PageCodec::None, lr)
        } else if use_split_offsets {
            let lr = offsets_builder
                .as_mut()
                .expect("split offsets builder")
                .push_variable(
                    len,
                    nulls.is_some(),
                    |i| nulls.is_none_or(|b| b.is_set(page_start + i)),
                    |i| get_row(page_start + i),
                )?;
            match chosen_enc {
                PageEncoding::Fsst => encode_utf8_fsst_rows(
                    len,
                    |i| {
                        nulls
                            .is_none_or(|b| b.is_set(page_start + i))
                            .then(|| get_row(page_start + i))
                    },
                    fsst_table.as_ref().unwrap(),
                    &mut raw,
                ),
                _ => {
                    for i in 0..len {
                        if nulls.is_none_or(|b| b.is_set(page_start + i)) {
                            raw.extend_from_slice(get_row(page_start + i));
                        }
                    }
                }
            }
            (chosen_enc, chosen_codec, lr)
        } else {
            let _ = encode_nulls(len, nulls, page_start, &mut raw);
            let mut page_enc_out = chosen_enc;
            let lr = match chosen_enc {
                PageEncoding::DictBitPack => {
                    let page_codes = &dict_codes.as_ref().unwrap()[page_start..page_start + len];
                    let max_code = page_codes.iter().copied().max().unwrap_or(0);
                    let bw = bit_width_u64(u64::from(max_code));
                    let bp_bytes = 1 + (len * usize::from(bw)).div_ceil(8);
                    if try_encode_dict_rle_body(
                        page_codes,
                        nulls.is_some(),
                        |i| nulls.is_none_or(|b| b.is_set(page_start + i)),
                        bp_bytes,
                        &mut raw,
                    ) {
                        page_enc_out = PageEncoding::DictRle;
                    } else {
                        encode_dict_codes_body(page_codes, &mut raw);
                    }
                    let dl = dict_lens.as_deref().expect("dict entry lengths");
                    let mut min_b = u32::MAX;
                    let mut max_b = 0u32;
                    let mut min_c = u32::MAX;
                    let mut max_c = 0u32;
                    let mut any = false;
                    let mut all_ascii = is_utf8;
                    for (i, &code) in page_codes.iter().enumerate() {
                        if nulls.is_none_or(|b| b.is_set(page_start + i)) {
                            let (b, c, ascii) = dl[code as usize];
                            any = true;
                            all_ascii &= ascii;
                            min_b = min_b.min(b);
                            max_b = max_b.max(b);
                            min_c = min_c.min(c);
                            max_c = max_c.max(c);
                        }
                    }
                    if any {
                        LengthRange::from_bounds(min_b, max_b, min_c, max_c, all_ascii)
                    } else {
                        LengthRange::all_null(is_utf8)
                    }
                }
                PageEncoding::Fsst => {
                    encode_utf8_fsst_rows(
                        len,
                        |i| {
                            nulls
                                .is_none_or(|b| b.is_set(page_start + i))
                                .then(|| get_row(page_start + i))
                        },
                        fsst_table.as_ref().unwrap(),
                        &mut raw,
                    );
                    compute_page_length_range(page_start, len)?
                }
                _ => {
                    encode_utf8_plain_body(
                        len,
                        |i| {
                            nulls
                                .is_none_or(|b| b.is_set(page_start + i))
                                .then(|| get_row(page_start + i))
                        },
                        &mut raw,
                    );
                    compute_page_length_range(page_start, len)?
                }
            };
            (page_enc_out, chosen_codec, lr)
        };
        stripe_length_range = stripe_length_range.merge(page_length_range);
        let payload = PagePayload {
            raw: &raw,
            encoding: page_enc,
            num_rows: len,
            null_count: pnulls,
            min_max,
            length_range: Some(page_length_range),
        };
        match zstd_dict_pages.as_mut() {
            Some(pages) if page_codec == PageCodec::ZstdDict => {
                pages.push_page(&mut sink, out, payload)?;
            }
            _ => sink.push(out, payload, page_codec)?,
        }
    }

    let non_null = num_rows as u64 - sink.total_nulls;
    let distinct_count = if let Some(dv) = dict_entries.as_ref() {
        Some(DistinctCount::Exact(dv.len() as u64))
    } else if non_null == 0 {
        Some(DistinctCount::Exact(0))
    } else if stripe_min.is_some() && stripe_min == stripe_max {
        Some(DistinctCount::Exact(1))
    } else {
        None
    };
    let hll = if non_null > 0 {
        let mut h = TableHll::new();
        if let Some(dv) = dict_entries.as_ref() {
            for s in dv {
                h.add_bytes(s);
            }
        } else if let Some(bm) = nulls {
            for i in 0..num_rows {
                if bm.is_set(i) {
                    h.add_bytes(get_row(i));
                }
            }
        } else {
            for i in 0..num_rows {
                h.add_bytes(get_row(i));
            }
        }
        Some(h)
    } else {
        None
    };
    let page_dict_masks = dict_entries
        .as_ref()
        .zip(dict_codes.as_ref())
        .and_then(|(dv, codes)| {
            build_page_dict_masks_with(
                codes,
                |row| nulls.is_none_or(|b| b.is_set(row)),
                page_rows,
                dv.len(),
            )
        });
    let bloom_filter = dict_entries
        .as_ref()
        .and_then(|values| build_stripe_bloom(non_null, values.iter().map(|v| xxh3_64(v))));
    let dict_span = dict_sidecar
        .map(|bytes| write_block_span(out, &bytes))
        .transpose()?;
    let fsst_span = if let Some(tbl) = &fsst_table {
        Some(write_block_span(out, &tbl.serialize())?)
    } else {
        None
    };
    let zstd_dict_span = zstd_dict
        .as_deref()
        .map(|d| write_block_span(out, d))
        .transpose()?;
    let offsets_span = offsets_builder
        .map(|b| b.finish().and_then(|bytes| write_block_span(out, &bytes)))
        .transpose()?;

    let summary = sink.finish()?;
    let to_scalar = |b: &[u8]| -> FormatScalar {
        if is_utf8 {
            FormatScalar::Utf8(String::from_utf8_lossy(b).into_owned())
        } else {
            FormatScalar::Binary(b.to_vec())
        }
    };

    Ok(PagedColumnWriteResult {
        meta: PagedColumnMeta {
            dict: dict_span,
            fsst: fsst_span,
            zstd_dict: zstd_dict_span,
            offsets: offsets_span,
            ..summary.meta(PhysicalType::Binary)
        },
        page_index_bytes: summary.page_index_bytes,
        uncompressed_len: summary.uncompressed_len,
        logical_bytes,
        null_count: summary.null_count,
        distinct_count,
        min: stripe_min.map(to_scalar),
        max: stripe_max.map(to_scalar),
        hll,
        page_dict_masks,
        bloom_filter,
        length_range: Some(stripe_length_range),
    })
}

#[cfg(feature = "test-utils")]
pub fn write_bytes_column_with_pgi<'a>(
    out: &mut (impl Seek + Write),
    num_rows: usize,
    get_row: impl Fn(usize) -> &'a [u8],
    is_utf8: bool,
    nulls: Option<BitSlice<'_>>,
    opts: WriteColOpts,
) -> Result<PagedColumnWriteResult, FormatError> {
    let mut res = write_bytes_column(out, num_rows, get_row, is_utf8, nulls, opts)?;
    res.meta.page_index = write_block_span(out, &res.page_index_bytes)?;
    Ok(res)
}
