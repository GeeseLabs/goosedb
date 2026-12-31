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

//! Raw Snappy pages. The writer uses a single four-byte match per hash slot,
//! emitting 16-bit copy distances. Readers accept all three copy widths.
use exn::Result;

use crate::FormatError;
use crate::paged::bitpack::read_varint_u32;
use crate::paged::bitpack::write_varint_u32;

fn literals(bytes: &[u8], out: &mut Vec<u8>) {
    if bytes.is_empty() {
        return;
    }
    let n = (bytes.len() - 1) as u32;
    if n < 60 {
        out.push((n << 2) as u8);
    } else {
        let width = (32 - n.leading_zeros()).div_ceil(8);
        out.push(((59 + width) << 2) as u8);
        out.extend_from_slice(&n.to_le_bytes()[..width as usize]);
    }
    out.extend_from_slice(bytes);
}

pub(crate) fn compress(raw: &[u8]) -> Result<Vec<u8>, FormatError> {
    let len =
        u32::try_from(raw.len()).map_err(|_| FormatError::overflow("Snappy page exceeds 4 GiB"))?;
    let mut out = Vec::with_capacity(raw.len());
    write_varint_u32(len, &mut out);
    let mut slots = vec![u32::MAX; 4096];
    let mut pos = 0;
    let mut start = 0;
    while pos + 4 <= raw.len() {
        let key = u32::from_le_bytes(raw[pos..pos + 4].try_into().unwrap());
        let slot = (key.wrapping_mul(0x1e35a7bd) >> 20) as usize;
        let prev = std::mem::replace(&mut slots[slot], pos as u32) as usize;
        if prev >= pos || pos - prev > u16::MAX as usize || raw[prev..prev + 4] != raw[pos..pos + 4]
        {
            pos += 1;
            continue;
        }
        literals(&raw[start..pos], &mut out);
        let offset = (pos - prev) as u16;
        let mut n = 4;
        while pos + n < raw.len() && raw[pos + n] == raw[prev + n] {
            n += 1;
        }
        pos += n;
        start = pos;
        while n > 0 {
            let part = n.min(64);
            out.push((((part - 1) << 2) | 2) as u8);
            out.extend_from_slice(&offset.to_le_bytes());
            n -= part;
        }
    }
    literals(&raw[start..], &mut out);
    Ok(out)
}

pub(crate) fn decompress(src: &[u8], dst: &mut [u8]) -> Result<(), FormatError> {
    let invalid = || FormatError::data_corruption("Invalid Goose Snappy page");
    let mut pos = 0;
    if read_varint_u32(src, &mut pos)? as usize != dst.len() || (pos == 5 && src[4] > 15) {
        exn::bail!(invalid());
    }
    let mut input = &src[pos..];
    let mut written = 0;
    while let Some((&tag, rest)) = input.split_first() {
        input = rest;
        let mut read = |width: usize| -> Result<usize, FormatError> {
            let (bytes, rest) = input.split_at_checked(width).ok_or_else(invalid)?;
            input = rest;
            let mut buf = [0; 4];
            buf[..width].copy_from_slice(bytes);
            Ok(u32::from_le_bytes(buf) as usize)
        };
        let n = usize::from(tag >> 2);
        let (len, distance) = match tag & 3 {
            0 => {
                let len = if n < 60 {
                    n + 1
                } else {
                    read(n - 59)?.checked_add(1).ok_or_else(invalid)?
                };
                let (data, rest) = input.split_at_checked(len).ok_or_else(invalid)?;
                input = rest;
                dst[written..]
                    .get_mut(..len)
                    .ok_or_else(invalid)?
                    .copy_from_slice(data);
                written += len;
                continue;
            }
            1 => (4 + (n & 7), ((n >> 3) << 8) | read(1)?),
            2 => (1 + n, read(2)?),
            _ => (1 + n, read(4)?),
        };
        if distance == 0 || distance > written || len > dst.len() - written {
            exn::bail!(invalid());
        }
        for _ in 0..len {
            dst[written] = dst[written - distance];
            written += 1;
        }
    }
    if written != dst.len() {
        exn::bail!(invalid());
    }
    Ok(())
}
