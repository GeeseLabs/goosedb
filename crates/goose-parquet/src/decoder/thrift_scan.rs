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

use std::cell::RefCell;

use goose_vector::IoError;
use parquet::basic::Compression;
use parquet::basic::Encoding;

use crate::decoder::plain::ParsedDataPage;
use crate::decoder::rle_bitpack::decode_def_levels_1;

#[derive(Clone, Copy, Debug)]
pub enum RawPageKind {
    Dictionary {
        num_values: usize,
    },
    DataV1 {
        num_values: usize,
        encoding: Encoding,
        def_level_encoding: Encoding,
    },
    DataV2 {
        num_values: usize,
        num_nulls: usize,
        encoding: Encoding,
        def_levels_byte_len: usize,
        rep_levels_byte_len: usize,
        is_compressed: bool,
    },
    Index,
}

pub struct RawPage<'a> {
    pub kind: RawPageKind,
    pub uncompressed_size: usize,
    pub compressed: &'a [u8],
}

#[derive(Debug)]
pub enum FastPageError {
    Fallback,
    Invalid(String),
}

#[inline(always)]
pub(crate) fn read_thrift_varint_u64(data: &[u8], pos: &mut usize) -> Result<u64, FastPageError> {
    if *pos >= data.len() {
        return Err(FastPageError::Invalid(
            "Unexpected EOF reading Thrift Compact varint".into(),
        ));
    }
    let b0 = data[*pos];
    *pos += 1;
    if (b0 & 0x80) == 0 {
        return Ok(u64::from(b0));
    }
    let mut result = u64::from(b0 & 0x7F);
    let mut shift = 7u32;
    loop {
        if *pos >= data.len() {
            return Err(FastPageError::Invalid(
                "Unexpected EOF reading Thrift Compact varint".into(),
            ));
        }
        let b = data[*pos];
        *pos += 1;
        if shift >= 64 || (shift == 63 && b > 1) {
            return Err(FastPageError::Invalid(
                "Thrift Compact varint overflow".into(),
            ));
        }
        result |= u64::from(b & 0x7F) << shift;
        if (b & 0x80) == 0 {
            return Ok(result);
        }
        shift += 7;
    }
}

#[inline(always)]
pub fn read_thrift_i32(data: &[u8], pos: &mut usize) -> Result<i32, FastPageError> {
    let v = u32::try_from(read_thrift_varint_u64(data, pos)?)
        .map_err(|_| FastPageError::Invalid("Thrift Compact i32 overflow".into()))?;
    Ok(((v >> 1) as i32) ^ -((v & 1) as i32))
}

#[inline(always)]
pub fn read_thrift_field_header(
    data: &[u8],
    pos: &mut usize,
    last_field_id: i16,
) -> Result<(u8, i16), FastPageError> {
    if *pos >= data.len() {
        return Err(FastPageError::Invalid(
            "Unexpected EOF reading Thrift Compact field header".into(),
        ));
    }
    let b = data[*pos];
    *pos += 1;
    if b == 0 {
        return Ok((0, 0));
    }
    let ftype = b & 0x0F;
    if ftype == 0 {
        return Err(FastPageError::Invalid(
            "Invalid Thrift Compact STOP field".into(),
        ));
    }
    let delta = (b >> 4) as i16;
    let fid = if delta != 0 {
        last_field_id
            .checked_add(delta)
            .ok_or_else(|| FastPageError::Invalid("Thrift Compact field ID overflow".into()))?
    } else {
        let v = u16::try_from(read_thrift_varint_u64(data, pos)?)
            .map_err(|_| FastPageError::Invalid("Thrift Compact field ID overflow".into()))?;
        ((v >> 1) as i16) ^ -((v & 1) as i16)
    };
    Ok((ftype, fid))
}

pub fn skip_thrift_value(
    data: &[u8],
    pos: &mut usize,
    ftype: u8,
    depth: u8,
) -> Result<(), FastPageError> {
    if depth > 16 {
        return Err(FastPageError::Invalid(
            "Thrift Compact nesting exceeds the depth limit".into(),
        ));
    }
    match ftype {
        // Bool true / Bool false (inline in field header; inside containers it's 1 byte)
        1 | 2 => Ok(()),
        // Byte
        3 => {
            if *pos >= data.len() {
                return Err(FastPageError::Invalid(
                    "Unexpected EOF skipping Thrift byte".into(),
                ));
            }
            *pos += 1;
            Ok(())
        }
        // I16, I32, I64 (zigzag varints)
        4..=6 => {
            let _ = read_thrift_varint_u64(data, pos)?;
            Ok(())
        }
        // Double (8 bytes)
        7 => {
            if data.len() - *pos < 8 {
                return Err(FastPageError::Invalid(
                    "Unexpected EOF skipping Thrift double".into(),
                ));
            }
            *pos += 8;
            Ok(())
        }
        // Binary / String
        8 => {
            let len = usize::try_from(read_thrift_varint_u64(data, pos)?)
                .map_err(|_| FastPageError::Invalid("Thrift binary length overflow".into()))?;
            if len > data.len() - *pos {
                return Err(FastPageError::Invalid(
                    "Unexpected EOF skipping Thrift binary".into(),
                ));
            }
            *pos += len;
            Ok(())
        }
        // List / Set
        9 | 10 => {
            if *pos >= data.len() {
                return Err(FastPageError::Invalid(
                    "Unexpected EOF skipping Thrift list".into(),
                ));
            }
            let h = data[*pos];
            *pos += 1;
            let elem_type = h & 0x0F;
            let count = if (h >> 4) == 15 {
                usize::try_from(read_thrift_varint_u64(data, pos)?)
                    .map_err(|_| FastPageError::Invalid("Thrift list length overflow".into()))?
            } else {
                (h >> 4) as usize
            };
            if count > data.len() - *pos {
                return Err(FastPageError::Invalid(
                    "Truncated Thrift Compact list".into(),
                ));
            }
            for _ in 0..count {
                skip_thrift_collection_value(data, pos, elem_type, depth + 1)?;
            }
            Ok(())
        }
        // Map
        11 => {
            let count = usize::try_from(read_thrift_varint_u64(data, pos)?)
                .map_err(|_| FastPageError::Invalid("Thrift map length overflow".into()))?;
            if count == 0 {
                return Ok(());
            }
            if *pos >= data.len() {
                return Err(FastPageError::Invalid(
                    "Unexpected EOF skipping Thrift map".into(),
                ));
            }
            let kv = data[*pos];
            *pos += 1;
            let ktype = kv >> 4;
            let vtype = kv & 0x0F;
            if count > (data.len() - *pos) / 2 {
                return Err(FastPageError::Invalid(
                    "Truncated Thrift Compact map".into(),
                ));
            }
            for _ in 0..count {
                skip_thrift_collection_value(data, pos, ktype, depth + 1)?;
                skip_thrift_collection_value(data, pos, vtype, depth + 1)?;
            }
            Ok(())
        }
        // Struct
        12 => {
            let mut last_id = 0i16;
            loop {
                let (sub_type, sub_id) = read_thrift_field_header(data, pos, last_id)?;
                if sub_type == 0 {
                    break;
                }
                skip_thrift_value(data, pos, sub_type, depth + 1)?;
                last_id = sub_id;
            }
            Ok(())
        }
        _ => Err(FastPageError::Fallback),
    }
}

fn skip_thrift_collection_value(
    data: &[u8],
    pos: &mut usize,
    ftype: u8,
    depth: u8,
) -> Result<(), FastPageError> {
    if matches!(ftype, 1 | 2) {
        match data.get(*pos) {
            Some(1 | 2) => {
                *pos += 1;
                Ok(())
            }
            Some(_) => Err(FastPageError::Fallback),
            None => Err(FastPageError::Invalid(
                "Unexpected EOF skipping Thrift Compact boolean value".into(),
            )),
        }
    } else {
        skip_thrift_value(data, pos, ftype, depth)
    }
}

#[inline]
fn decode_parquet_encoding(code: i32) -> Result<Encoding, FastPageError> {
    match code {
        0 => Ok(Encoding::PLAIN),
        2 => Ok(Encoding::PLAIN_DICTIONARY),
        3 => Ok(Encoding::RLE),
        5 => Ok(Encoding::DELTA_BINARY_PACKED),
        6 => Ok(Encoding::DELTA_LENGTH_BYTE_ARRAY),
        7 => Ok(Encoding::DELTA_BYTE_ARRAY),
        8 => Ok(Encoding::RLE_DICTIONARY),
        9 => Ok(Encoding::BYTE_STREAM_SPLIT),
        _ => Err(FastPageError::Fallback),
    }
}

pub struct FastPageScanner<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> FastPageScanner<'a> {
    #[inline]
    pub fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    pub fn next_page(&mut self) -> Result<Option<RawPage<'a>>, FastPageError> {
        if self.pos >= self.data.len() {
            return Ok(None);
        }
        let mut page_type: Option<i32> = None;
        let mut uncompressed_size: Option<i32> = None;
        let mut compressed_size: Option<i32> = None;
        let mut crc: Option<i32> = None;
        let mut kind: Option<RawPageKind> = None;
        let mut last_id = 0i16;

        loop {
            let (ftype, fid) = read_thrift_field_header(self.data, &mut self.pos, last_id)?;
            if ftype == 0 {
                break;
            }
            if matches!((fid, ftype), (5..=8, 12)) && kind.is_some() {
                return Err(FastPageError::Invalid(
                    "Multiple headers in one Parquet page".into(),
                ));
            }
            match (fid, ftype) {
                (1, 5) => page_type = Some(read_thrift_i32(self.data, &mut self.pos)?),
                (2, 5) => uncompressed_size = Some(read_thrift_i32(self.data, &mut self.pos)?),
                (3, 5) => compressed_size = Some(read_thrift_i32(self.data, &mut self.pos)?),
                (4, 5) => crc = Some(read_thrift_i32(self.data, &mut self.pos)?),
                // DataPageHeader (field 5)
                (5, 12) => {
                    let mut num_values: Option<i32> = None;
                    let mut encoding: Option<Encoding> = None;
                    let mut def_enc: Option<Encoding> = None;
                    let mut rep_enc: Option<Encoding> = None;
                    let mut sub_last = 0i16;
                    loop {
                        let (st, sid) =
                            read_thrift_field_header(self.data, &mut self.pos, sub_last)?;
                        if st == 0 {
                            break;
                        }
                        match (sid, st) {
                            (1, 5) => num_values = Some(read_thrift_i32(self.data, &mut self.pos)?),
                            (2, 5) => {
                                encoding = Some(decode_parquet_encoding(read_thrift_i32(
                                    self.data,
                                    &mut self.pos,
                                )?)?)
                            }
                            (3, 5) => {
                                def_enc = Some(decode_parquet_encoding(read_thrift_i32(
                                    self.data,
                                    &mut self.pos,
                                )?)?)
                            }
                            (4, 5) => {
                                rep_enc = Some(decode_parquet_encoding(read_thrift_i32(
                                    self.data,
                                    &mut self.pos,
                                )?)?)
                            }
                            _ => skip_thrift_value(self.data, &mut self.pos, st, 1)?,
                        }
                        sub_last = sid;
                    }
                    let nv = usize::try_from(num_values.ok_or_else(|| {
                        FastPageError::Invalid("Missing DataPageHeader.num_values".into())
                    })?)
                    .map_err(|_| {
                        FastPageError::Invalid("Negative DataPageHeader.num_values".into())
                    })?;
                    if rep_enc.is_none() {
                        return Err(FastPageError::Invalid(
                            "Missing DataPageHeader.repetition_level_encoding".into(),
                        ));
                    }
                    kind = Some(RawPageKind::DataV1 {
                        num_values: nv,
                        encoding: encoding.ok_or_else(|| {
                            FastPageError::Invalid("Missing DataPageHeader.encoding".into())
                        })?,
                        def_level_encoding: def_enc.ok_or_else(|| {
                            FastPageError::Invalid(
                                "Missing DataPageHeader.definition_level_encoding".into(),
                            )
                        })?,
                    });
                }
                // IndexPageHeader (field 6)
                (6, 12) => {
                    skip_thrift_value(self.data, &mut self.pos, 12, 1)?;
                    kind = Some(RawPageKind::Index);
                }
                // DictionaryPageHeader (field 7)
                (7, 12) => {
                    let mut num_values: Option<i32> = None;
                    let mut encoding: Option<Encoding> = None;
                    let mut sub_last = 0i16;
                    loop {
                        let (st, sid) =
                            read_thrift_field_header(self.data, &mut self.pos, sub_last)?;
                        if st == 0 {
                            break;
                        }
                        match (sid, st) {
                            (1, 5) => num_values = Some(read_thrift_i32(self.data, &mut self.pos)?),
                            (2, 5) => {
                                encoding = Some(decode_parquet_encoding(read_thrift_i32(
                                    self.data,
                                    &mut self.pos,
                                )?)?)
                            }
                            _ => skip_thrift_value(self.data, &mut self.pos, st, 1)?,
                        }
                        sub_last = sid;
                    }
                    let nv = usize::try_from(num_values.ok_or_else(|| {
                        FastPageError::Invalid("Missing DictionaryPageHeader.num_values".into())
                    })?)
                    .map_err(|_| {
                        FastPageError::Invalid("Negative DictionaryPageHeader.num_values".into())
                    })?;
                    match encoding {
                        Some(Encoding::PLAIN | Encoding::PLAIN_DICTIONARY) => {}
                        Some(_) => return Err(FastPageError::Fallback),
                        None => {
                            return Err(FastPageError::Invalid(
                                "Missing DictionaryPageHeader.encoding".into(),
                            ));
                        }
                    }
                    kind = Some(RawPageKind::Dictionary { num_values: nv });
                }
                // DataPageHeaderV2 (field 8)
                (8, 12) => {
                    let mut num_values: Option<i32> = None;
                    let mut num_nulls: Option<i32> = None;
                    let mut num_rows: Option<i32> = None;
                    let mut encoding: Option<Encoding> = None;
                    let mut def_len: Option<i32> = None;
                    let mut rep_len: Option<i32> = None;
                    let mut is_compressed = true;
                    let mut sub_last = 0i16;
                    loop {
                        let (st, sid) =
                            read_thrift_field_header(self.data, &mut self.pos, sub_last)?;
                        if st == 0 {
                            break;
                        }
                        match (sid, st) {
                            (1, 5) => num_values = Some(read_thrift_i32(self.data, &mut self.pos)?),
                            (2, 5) => num_nulls = Some(read_thrift_i32(self.data, &mut self.pos)?),
                            (3, 5) => num_rows = Some(read_thrift_i32(self.data, &mut self.pos)?),
                            (4, 5) => {
                                encoding = Some(decode_parquet_encoding(read_thrift_i32(
                                    self.data,
                                    &mut self.pos,
                                )?)?)
                            }
                            (5, 5) => def_len = Some(read_thrift_i32(self.data, &mut self.pos)?),
                            (6, 5) => rep_len = Some(read_thrift_i32(self.data, &mut self.pos)?),
                            (7, 1) => is_compressed = true,
                            (7, 2) => is_compressed = false,
                            _ => skip_thrift_value(self.data, &mut self.pos, st, 1)?,
                        }
                        sub_last = sid;
                    }
                    let nv = usize::try_from(num_values.ok_or_else(|| {
                        FastPageError::Invalid("Missing DataPageHeaderV2.num_values".into())
                    })?)
                    .map_err(|_| {
                        FastPageError::Invalid("Negative DataPageHeaderV2.num_values".into())
                    })?;
                    let nn = usize::try_from(num_nulls.ok_or_else(|| {
                        FastPageError::Invalid("Missing DataPageHeaderV2.num_nulls".into())
                    })?)
                    .map_err(|_| {
                        FastPageError::Invalid("Negative DataPageHeaderV2.num_nulls".into())
                    })?;
                    let dl = usize::try_from(def_len.ok_or_else(|| {
                        FastPageError::Invalid(
                            "Missing DataPageHeaderV2.definition_levels_byte_length".into(),
                        )
                    })?)
                    .map_err(|_| {
                        FastPageError::Invalid("Negative def_levels_byte_length".into())
                    })?;
                    let rl = usize::try_from(rep_len.ok_or_else(|| {
                        FastPageError::Invalid(
                            "Missing DataPageHeaderV2.repetition_levels_byte_length".into(),
                        )
                    })?)
                    .map_err(|_| {
                        FastPageError::Invalid("Negative rep_levels_byte_length".into())
                    })?;
                    let rows = usize::try_from(num_rows.ok_or_else(|| {
                        FastPageError::Invalid("Missing DataPageHeaderV2.num_rows".into())
                    })?)
                    .map_err(|_| {
                        FastPageError::Invalid("Negative DataPageHeaderV2.num_rows".into())
                    })?;
                    if nn > nv || (rl == 0 && rows != nv) {
                        return Err(FastPageError::Invalid(
                            "Inconsistent DataPageV2 row or null count".into(),
                        ));
                    }
                    kind = Some(RawPageKind::DataV2 {
                        num_values: nv,
                        num_nulls: nn,
                        encoding: encoding.ok_or_else(|| {
                            FastPageError::Invalid("Missing DataPageHeaderV2.encoding".into())
                        })?,
                        def_levels_byte_len: dl,
                        rep_levels_byte_len: rl,
                        is_compressed,
                    });
                }
                _ => skip_thrift_value(self.data, &mut self.pos, ftype, 1)?,
            }
            last_id = fid;
        }

        let page_type =
            page_type.ok_or_else(|| FastPageError::Invalid("Missing PageHeader.type".into()))?;
        let kind = match (page_type, kind) {
            (0, Some(k @ RawPageKind::DataV1 { .. }))
            | (1, Some(k @ RawPageKind::Index))
            | (2, Some(k @ RawPageKind::Dictionary { .. }))
            | (3, Some(k @ RawPageKind::DataV2 { .. })) => k,
            (0..=3, _) => {
                return Err(FastPageError::Invalid(
                    "Page type disagrees with its header".into(),
                ));
            }
            _ => return Err(FastPageError::Fallback),
        };
        let uncomp = usize::try_from(uncompressed_size.ok_or_else(|| {
            FastPageError::Invalid("Missing PageHeader.uncompressed_page_size".into())
        })?)
        .map_err(|_| FastPageError::Invalid("Negative uncompressed_page_size".into()))?;
        let comp = usize::try_from(compressed_size.ok_or_else(|| {
            FastPageError::Invalid("Missing PageHeader.compressed_page_size".into())
        })?)
        .map_err(|_| FastPageError::Invalid("Negative compressed_page_size".into()))?;

        if comp > self.data.len() - self.pos {
            return Err(FastPageError::Invalid(
                "Truncated Parquet page payload".into(),
            ));
        }
        if let RawPageKind::DataV2 {
            def_levels_byte_len,
            rep_levels_byte_len,
            ..
        } = kind
        {
            let prefix = def_levels_byte_len
                .checked_add(rep_levels_byte_len)
                .ok_or_else(|| FastPageError::Invalid("Invalid DataPageV2 level lengths".into()))?;
            if prefix > comp || prefix > uncomp {
                return Err(FastPageError::Invalid(
                    "Invalid DataPageV2 level prefix length".into(),
                ));
            }
        }
        let end = self.pos + comp;
        let payload = &self.data[self.pos..end];
        if let Some(expected_crc) = crc {
            let actual_crc = crc32_ieee(payload);
            if actual_crc != expected_crc as u32 {
                return Err(FastPageError::Invalid(format!(
                    "Page CRC checksum mismatch: expected {:#010x}, got {:#010x}",
                    expected_crc as u32, actual_crc
                )));
            }
        }
        self.pos = end;
        Ok(Some(RawPage {
            kind,
            uncompressed_size: uncomp,
            compressed: payload,
        }))
    }
}

const CRC32_SLICE8_TABLES: [[u32; 256]; 8] = {
    let mut tables = [[0u32; 256]; 8];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 1 != 0 {
                (crc >> 1) ^ 0xEDB8_8320
            } else {
                crc >> 1
            };
            bit += 1;
        }
        tables[0][i] = crc;
        i += 1;
    }
    let mut t = 1;
    while t < 8 {
        let mut j = 0;
        while j < 256 {
            let prev = tables[t - 1][j];
            tables[t][j] = (prev >> 8) ^ tables[0][(prev & 0xFF) as usize];
            j += 1;
        }
        t += 1;
    }
    tables
};

#[inline]
pub fn crc32_ieee(bytes: &[u8]) -> u32 {
    let mut crc = !0u32;
    let (chunks, tail) = bytes.as_chunks::<8>();
    for chunk in chunks {
        let lo = u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]) ^ crc;
        let hi = u32::from_le_bytes([chunk[4], chunk[5], chunk[6], chunk[7]]);
        crc = CRC32_SLICE8_TABLES[7][(lo & 0xFF) as usize]
            ^ CRC32_SLICE8_TABLES[6][((lo >> 8) & 0xFF) as usize]
            ^ CRC32_SLICE8_TABLES[5][((lo >> 16) & 0xFF) as usize]
            ^ CRC32_SLICE8_TABLES[4][(lo >> 24) as usize]
            ^ CRC32_SLICE8_TABLES[3][(hi & 0xFF) as usize]
            ^ CRC32_SLICE8_TABLES[2][((hi >> 8) & 0xFF) as usize]
            ^ CRC32_SLICE8_TABLES[1][((hi >> 16) & 0xFF) as usize]
            ^ CRC32_SLICE8_TABLES[0][(hi >> 24) as usize];
    }
    for &b in tail {
        crc = (crc >> 8) ^ CRC32_SLICE8_TABLES[0][((crc as u8) ^ b) as usize];
    }
    !crc
}

pub fn read_snappy_len(src: &[u8]) -> exn::Result<(usize, usize), IoError> {
    let mut len = 0u32;
    for (i, &b) in src.iter().take(5).enumerate() {
        if i == 4 && b > 0x0F {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Snappy: length varint overflow",
            )));
        }
        len |= u32::from(b & 0x7F) << (i * 7);
        if b & 0x80 == 0 {
            return Ok((len as usize, i + 1));
        }
    }
    Err(exn::Exn::new(IoError::data_corruption(
        "Snappy: unexpected EOF in length varint",
    )))
}

pub fn snappy_decompress_into(
    src: &[u8],
    dst: &mut [u8],
    expected_len: usize,
) -> exn::Result<(), IoError> {
    let dst = dst
        .get_mut(..expected_len)
        .ok_or_else(|| IoError::data_corruption("Snappy output buffer too small"))?;
    let produced = snap::raw::Decoder::new()
        .decompress(src, dst)
        .map_err(|e| IoError::data_corruption(e.to_string()))?;
    if produced != expected_len {
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Snappy output length {produced} differs from expected {expected_len}"
        ))));
    }
    Ok(())
}

/// Decompresses a Parquet page payload into a reusable high-water-mark `dst_buf`, avoiding
/// per-page heap allocations and zero-fill for `UNCOMPRESSED`, `SNAPPY`, and `ZSTD` pages.
pub fn decompress_raw_page<'a>(
    compression: Compression,
    compressed: &'a [u8],
    uncompressed_size: usize,
    is_compressed: bool,
    v2_prefix: usize,
    dst_buf: &'a mut Vec<u8>,
) -> exn::Result<&'a [u8], IoError> {
    if uncompressed_size > crate::decoder::MAX_NATIVE_PAGE_BYTES {
        exn::bail!(IoError::data_corruption(
            "Parquet page exceeds the decoded size limit"
        ));
    }
    if v2_prefix > compressed.len() || v2_prefix > uncompressed_size {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Invalid DataPageV2 level prefix length",
        )));
    }
    // All native paths converge here after page pruning, including prefetch hits.
    goose_vector::ScanByteBudget::current().charge(uncompressed_size)?;
    if !is_compressed || compression == Compression::UNCOMPRESSED {
        if compressed.len() != uncompressed_size {
            return Err(exn::Exn::new(IoError::data_corruption(format!(
                "Uncompressed page size mismatch ({} != {uncompressed_size})",
                compressed.len()
            ))));
        }
        return Ok(compressed);
    }
    let body_uncomp = uncompressed_size - v2_prefix;
    if compression == Compression::LZ4_RAW {
        let body = &compressed[v2_prefix..];
        if body_uncomp == 0 && body.is_empty() {
            return Ok(compressed);
        }
        if dst_buf.len() < uncompressed_size {
            dst_buf.resize(uncompressed_size, 0);
        }
        dst_buf[..v2_prefix].copy_from_slice(&compressed[..v2_prefix]);
        let written =
            lz4_flex::block::decompress_into(body, &mut dst_buf[v2_prefix..uncompressed_size])
                .map_err(|e| {
                    IoError::data_corruption(format!("LZ4_RAW decompression failed: {e}"))
                })?;
        if written != body_uncomp {
            exn::bail!(IoError::data_corruption("LZ4_RAW output size mismatch"));
        }
        return Ok(&dst_buf[..uncompressed_size]);
    }
    if compression == Compression::SNAPPY {
        let body = &compressed[v2_prefix..];
        if body_uncomp == 0 && body.is_empty() {
            return Ok(compressed);
        }
        if dst_buf.len() < uncompressed_size {
            let (declared, header_bytes) = read_snappy_len(body)?;
            // A copy of up to 64 bytes consumes at least two input bytes.
            if declared != body_uncomp
                || body_uncomp > (body.len() - header_bytes).saturating_mul(32)
            {
                return Err(exn::Exn::new(IoError::data_corruption(
                    "Snappy: invalid declared output size",
                )));
            }
            dst_buf.resize(uncompressed_size, 0);
        }
        if v2_prefix > 0 {
            dst_buf[..v2_prefix].copy_from_slice(&compressed[..v2_prefix]);
        }
        snappy_decompress_into(
            body,
            &mut dst_buf[v2_prefix..uncompressed_size],
            body_uncomp,
        )?;
        return Ok(&dst_buf[..uncompressed_size]);
    }
    if matches!(compression, Compression::ZSTD(_)) {
        let body = &compressed[v2_prefix..];
        if body_uncomp == 0 && body.is_empty() {
            return Ok(compressed);
        }
        match zstd::zstd_safe::get_frame_content_size(body) {
            Ok(Some(frame_size)) => {
                if frame_size > crate::decoder::MAX_NATIVE_PAGE_BYTES as u64
                    || frame_size as usize != body_uncomp
                {
                    return Err(exn::Exn::new(IoError::data_corruption(format!(
                        "ZSTD frame content size mismatch ({frame_size} != {body_uncomp})"
                    ))));
                }
            }
            Err(_) => {
                return Err(exn::Exn::new(IoError::data_corruption(
                    "ZSTD: invalid frame header",
                )));
            }
            Ok(None) => {}
        }
        if dst_buf.len() < uncompressed_size {
            dst_buf
                .try_reserve(uncompressed_size - dst_buf.len())
                .map_err(|e| {
                    IoError::data_corruption(format!("ZSTD: failed to allocate page buffer: {e}"))
                })?;
            dst_buf.resize(uncompressed_size, 0);
        }
        if v2_prefix > 0 {
            dst_buf[..v2_prefix].copy_from_slice(&compressed[..v2_prefix]);
        }
        thread_local! {
            static ZSTD_DECOMPRESSOR: RefCell<zstd::bulk::Decompressor<'static>> =
                RefCell::new(zstd::bulk::Decompressor::new().expect("zstd decompressor init"));
        }
        let written = ZSTD_DECOMPRESSOR.with(|cell| {
            let mut dec = cell.borrow_mut();
            dec.decompress_to_buffer(body, &mut dst_buf[v2_prefix..uncompressed_size])
                .map_err(|e| IoError::data_corruption(format!("ZSTD decompression failed: {e}")))
        })?;
        if written != body_uncomp {
            return Err(exn::Exn::new(IoError::data_corruption(format!(
                "ZSTD decompressed page size mismatch ({written} != {body_uncomp})"
            ))));
        }
        return Ok(&dst_buf[..uncompressed_size]);
    }
    Err(exn::Exn::new(IoError::data_corruption(format!(
        "Unsupported fast-path compression {compression:?}"
    ))))
}

pub fn parse_raw_data_page<'a>(
    kind: &RawPageKind,
    buf: &'a [u8],
    max_def: i16,
) -> exn::Result<Option<ParsedDataPage<'a>>, IoError> {
    match kind {
        RawPageKind::DataV1 {
            num_values,
            encoding,
            def_level_encoding,
        } => {
            let page_rows = *num_values;
            let mut off = 0usize;
            let (non_null_count, valid_bm) = if max_def == 1 {
                if *def_level_encoding != Encoding::RLE {
                    return Ok(None);
                }
                if buf.len() < 4 {
                    return Err(exn::Exn::new(IoError::data_corruption(
                        "Truncated DataPage def level length",
                    )));
                }
                let def_len = u32::from_le_bytes(buf[0..4].try_into().unwrap()) as usize;
                off = 4;
                if def_len > buf.len() - off {
                    return Err(exn::Exn::new(IoError::data_corruption(
                        "Truncated DataPage def level bytes",
                    )));
                }
                let res = decode_def_levels_1(&buf[off..off + def_len], page_rows)?;
                off += def_len;
                res
            } else {
                (page_rows, None)
            };
            Ok(Some(ParsedDataPage {
                page_rows,
                non_null_count,
                valid_bm,
                encoding: *encoding,
                values_buf: &buf[off..],
            }))
        }
        RawPageKind::DataV2 {
            num_values,
            num_nulls,
            encoding,
            def_levels_byte_len,
            rep_levels_byte_len,
            ..
        } => {
            if *rep_levels_byte_len != 0 {
                return Ok(None);
            }
            let page_rows = *num_values;
            let def_len = *def_levels_byte_len;
            if def_len > buf.len() {
                return Err(exn::Exn::new(IoError::data_corruption(
                    "Truncated DataPageV2 def levels",
                )));
            }
            let (non_null_count, valid_bm) = if max_def == 1 {
                let (non_null, valid) = decode_def_levels_1(&buf[..def_len], page_rows)?;
                if page_rows - non_null != *num_nulls {
                    return Err(exn::Exn::new(IoError::data_corruption(
                        "DataPageV2 null count disagrees with definition levels",
                    )));
                }
                (non_null, valid)
            } else {
                if *num_nulls != 0 {
                    return Err(exn::Exn::new(IoError::data_corruption(
                        "Required DataPageV2 column declares nulls",
                    )));
                }
                (page_rows, None)
            };
            Ok(Some(ParsedDataPage {
                page_rows,
                non_null_count,
                valid_bm,
                encoding: *encoding,
                values_buf: &buf[def_len..],
            }))
        }
        RawPageKind::Dictionary { .. } | RawPageKind::Index => Ok(None),
    }
}

// ============================================================================
// Fixed-width little-endian element trait & batched sink (avoids cross-crate
// MutableBuffer::reserve calls per element)
// ============================================================================
