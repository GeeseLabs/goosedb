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

//! Decode only the non-null values of a selected page. Both filter and gather
//! then use their existing plain kernels with the original definition bitmap.

use std::ops::RangeInclusive;

use goose_vector::IoError;
use parquet::basic::Encoding;
use parquet::basic::Type as T;
use parquet::file::metadata::ColumnChunkMetaData;

use crate::decoder::MAX_NATIVE_PAGE_BYTES;
use crate::decoder::plain::ParsedDataPage;
use crate::decoder::thrift_scan::read_thrift_varint_u64;

pub(crate) fn supported(enc: Encoding, ty: T) -> bool {
    match enc {
        Encoding::PLAIN | Encoding::PLAIN_DICTIONARY | Encoding::RLE_DICTIONARY | Encoding::RLE => {
            true
        }
        Encoding::BYTE_STREAM_SPLIT => matches!(
            ty,
            T::INT32 | T::INT64 | T::FLOAT | T::DOUBLE | T::FIXED_LEN_BYTE_ARRAY
        ),
        Encoding::DELTA_BINARY_PACKED => matches!(ty, T::INT32 | T::INT64),
        Encoding::DELTA_LENGTH_BYTE_ARRAY => ty == T::BYTE_ARRAY,
        Encoding::DELTA_BYTE_ARRAY => matches!(ty, T::BYTE_ARRAY | T::FIXED_LEN_BYTE_ARRAY),
        _ => false,
    }
}

fn invalid() -> IoError {
    IoError::data_corruption("Invalid Parquet packed values or decoded size")
}

fn take<'a>(src: &mut &'a [u8], len: usize) -> exn::Result<&'a [u8], IoError> {
    let (bytes, rest) = src.split_at_checked(len).ok_or_else(invalid)?;
    *src = rest;
    Ok(bytes)
}

fn read_varint_u64(src: &[u8], pos: &mut usize) -> exn::Result<u64, IoError> {
    read_thrift_varint_u64(src, pos).map_err(|_| exn::Exn::new(invalid()))
}

fn signed(src: &[u8], pos: &mut usize) -> exn::Result<i64, IoError> {
    let n = read_varint_u64(src, pos)?;
    Ok((n >> 1) as i64 ^ -((n & 1) as i64))
}

// Lengths and prefixes are themselves delta streams. Consume the padding of
// the last used miniblock, but ignore width bytes for unused miniblocks.
pub(crate) fn deltas(
    src: &mut &[u8],
    counts: RangeInclusive<usize>,
    bits: usize,
    mut emit: impl FnMut(i64) -> exn::Result<(), IoError>,
) -> exn::Result<(), IoError> {
    let mut pos = 0;
    let block = read_varint_u64(src, &mut pos)? as usize;
    let minis = read_varint_u64(src, &mut pos)? as usize;
    let count = usize::try_from(read_varint_u64(src, &mut pos)?).map_err(|_| invalid())?;
    if !counts.contains(&count)
        || block == 0
        || block > i32::MAX as usize
        || !block.is_multiple_of(128)
        || minis == 0
        || !block.is_multiple_of(minis)
        || !(block / minis).is_multiple_of(32)
    {
        exn::bail!(invalid());
    }
    let per = block / minis;
    let mut value = signed(src, &mut pos)?;
    *src = &src[pos..];
    if count == 0 {
        return Ok(());
    }
    if bits == 32 && i32::try_from(value).is_err() {
        exn::bail!(invalid());
    }
    emit(value)?;
    let mut left = count - 1;
    while left != 0 {
        pos = 0;
        let min = signed(src, &mut pos)?;
        *src = &src[pos..];
        for &width in take(src, minis)? {
            if left == 0 {
                break;
            }
            let width = width as usize;
            if width > bits {
                exn::bail!(invalid());
            }
            let input = take(src, per / 8 * width)?;
            let used = left.min(per);
            let mut buf = 0u128;
            let mut filled = 0;
            let mut bytes = input.iter();
            let mask = (1u128 << width) - 1;
            for _ in 0..used {
                while filled < width {
                    buf |= u128::from(*bytes.next().expect("complete miniblock")) << filled;
                    filled += 8;
                }
                value = value.wrapping_add(min).wrapping_add((buf & mask) as i64);
                emit(value)?;
                buf >>= width;
                filled -= width;
            }
            left -= used;
        }
    }
    Ok(())
}

fn lengths(src: &mut &[u8], n: usize) -> exn::Result<Vec<u32>, IoError> {
    let mut result = Vec::new();
    deltas(src, n..=n, 32, |v| {
        result.push(u32::try_from(v as i32).map_err(|_| invalid())?);
        Ok(())
    })?;
    Ok(result)
}

fn strings(
    src: &mut &[u8],
    out: &mut Vec<u8>,
    n: usize,
    prefix: bool,
    fixed: Option<usize>,
) -> exn::Result<(), IoError> {
    let prefixes = prefix.then(|| lengths(src, n)).transpose()?;
    let suffixes = lengths(src, n)?;
    let mut prev = 0..0;
    for (i, suffix) in suffixes.into_iter().enumerate() {
        let shared = prefixes.as_ref().map_or(0, |p| p[i] as usize);
        let len = shared + suffix as usize;
        let header = if fixed.is_some() { 0 } else { 4 };
        if shared > prev.len()
            || fixed.is_some_and(|width| width != len)
            || out.len() + len + header > MAX_NATIVE_PAGE_BYTES
        {
            exn::bail!(invalid());
        }
        let tail = take(src, suffix as usize)?;
        if fixed.is_none() {
            out.extend_from_slice(&(len as u32).to_le_bytes());
        }
        let start = out.len();
        out.extend_from_within(prev.start..prev.start + shared);
        out.extend_from_slice(tail);
        prev = start..out.len();
    }
    Ok(())
}

pub(crate) fn unpack<'a>(
    mut page: ParsedDataPage<'a>,
    col: &ColumnChunkMetaData,
    out: &'a mut Vec<u8>,
) -> exn::Result<ParsedDataPage<'a>, IoError> {
    let enc = page.encoding;
    if matches!(
        enc,
        Encoding::PLAIN | Encoding::RLE | Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
    ) {
        return Ok(page);
    }
    let ty = col.column_type();
    let n = page.non_null_count;
    let width = match ty {
        T::INT64 | T::DOUBLE => 8,
        T::FIXED_LEN_BYTE_ARRAY => col.column_descr().type_length() as usize,
        _ => 4,
    };
    if !supported(enc, ty) || width == 0 || n > MAX_NATIVE_PAGE_BYTES / width.max(4) {
        exn::bail!(invalid());
    }
    let mut src = page.values_buf;
    out.clear();
    if n != 0 {
        match enc {
            Encoding::BYTE_STREAM_SPLIT => {
                if src.len() != n * width {
                    exn::bail!(invalid());
                }
                out.resize(src.len(), 0);
                for (j, lane) in src.chunks_exact(n).enumerate() {
                    for (row, byte) in out.chunks_exact_mut(width).zip(lane) {
                        row[j] = *byte;
                    }
                }
                src = &[];
            }
            Encoding::DELTA_BINARY_PACKED => {
                deltas(&mut src, n..=n, width * 8, |value| {
                    out.extend_from_slice(&value.to_le_bytes()[..width]);
                    Ok(())
                })?;
            }
            _ => strings(
                &mut src,
                out,
                n,
                enc == Encoding::DELTA_BYTE_ARRAY,
                (ty == T::FIXED_LEN_BYTE_ARRAY).then_some(width),
            )?,
        }
        if !src.is_empty() {
            exn::bail!(invalid());
        }
    }
    page.encoding = Encoding::PLAIN;
    page.values_buf = out;
    Ok(page)
}
