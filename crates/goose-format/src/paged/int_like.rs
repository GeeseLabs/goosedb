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

//! Pure integer FOR, Delta, and RLE page body encoders for `.goose` files.

use crate::paged::bitpack::bit_width_u64;
use crate::paged::bitpack::pack_u64_lanes;
use crate::paged::bitpack::write_varint_u32;
use crate::paged::bitpack::zigzag_encode;

pub(crate) fn encode_u64_for_body(
    vals: &[u64],
    is_valid: impl Fn(usize) -> bool,
    out: &mut Vec<u8>,
) {
    if vals.is_empty() {
        out.extend_from_slice(&0u64.to_le_bytes());
        out.push(0);
        return;
    }
    let mut min_v = u64::MAX;
    let mut max_v = 0u64;
    let mut any = false;
    for (i, &v) in vals.iter().enumerate() {
        if is_valid(i) {
            min_v = min_v.min(v);
            max_v = max_v.max(v);
            any = true;
        }
    }
    if !any {
        min_v = 0;
        max_v = 0;
    }
    let bw = bit_width_u64(max_v - min_v);
    out.extend_from_slice(&min_v.to_le_bytes());
    out.push(bw);
    let deltas: Vec<u64> = vals
        .iter()
        .enumerate()
        .map(|(i, &v)| if is_valid(i) { v - min_v } else { 0 })
        .collect();
    pack_u64_lanes(&deltas, bw, out);
}

pub fn encode_i64_for_body(vals: &[i64], is_valid: impl Fn(usize) -> bool, out: &mut Vec<u8>) {
    if vals.is_empty() {
        out.extend_from_slice(&0i64.to_le_bytes());
        out.push(0);
        return;
    }
    let mut min_v = i64::MAX;
    let mut max_v = i64::MIN;
    let mut any = false;
    for (i, &v) in vals.iter().enumerate() {
        if is_valid(i) {
            min_v = min_v.min(v);
            max_v = max_v.max(v);
            any = true;
        }
    }
    if !any {
        min_v = 0;
        max_v = 0;
    }
    let range = (max_v as u64).wrapping_sub(min_v as u64);
    let bw = bit_width_u64(range);
    out.extend_from_slice(&min_v.to_le_bytes());
    out.push(bw);
    let deltas: Vec<u64> = vals
        .iter()
        .enumerate()
        .map(|(i, &v)| {
            if is_valid(i) {
                (v as u64).wrapping_sub(min_v as u64)
            } else {
                0
            }
        })
        .collect();
    pack_u64_lanes(&deltas, bw, out);
}

pub(crate) fn encode_i64_delta_body(
    vals: &[i64],
    is_valid: impl Fn(usize) -> bool,
    out: &mut Vec<u8>,
) {
    if vals.is_empty() {
        out.extend_from_slice(&0i64.to_le_bytes());
        out.push(0);
        return;
    }
    let first = vals
        .iter()
        .enumerate()
        .find(|&(i, _)| is_valid(i))
        .map_or(0, |(_, &v)| v);
    let mut zdeltas = Vec::with_capacity(vals.len().saturating_sub(1));
    let mut max_z = 0u64;
    let mut prev = first;
    for (i, &v) in vals.iter().enumerate().skip(1) {
        let cur = if is_valid(i) { v } else { prev };
        let z = zigzag_encode(cur.wrapping_sub(prev));
        max_z |= z;
        zdeltas.push(z);
        prev = cur;
    }
    let bw = bit_width_u64(max_z);
    out.extend_from_slice(&first.to_le_bytes());
    out.push(bw);
    pack_u64_lanes(&zdeltas, bw, out);
}

pub(crate) fn encode_i64_rle_body(
    vals: &[i64],
    is_valid: impl Fn(usize) -> bool,
    out: &mut Vec<u8>,
) {
    if vals.is_empty() {
        out.extend_from_slice(&0u32.to_le_bytes());
        return;
    }
    let first = vals
        .iter()
        .enumerate()
        .find(|&(i, _)| is_valid(i))
        .map_or(0, |(_, &v)| v);
    let mut run_vals: Vec<i64> = Vec::new();
    let mut run_lens: Vec<u32> = Vec::new();
    let mut prev = first;
    for (i, &v) in vals.iter().enumerate() {
        let cur = if is_valid(i) { v } else { prev };
        prev = cur;
        if let Some(&last_v) = run_vals.last()
            && last_v == cur
        {
            *run_lens.last_mut().unwrap() += 1;
            continue;
        }
        run_vals.push(cur);
        run_lens.push(1);
    }
    let mut val_buf = Vec::new();
    encode_i64_for_body(&run_vals, |_| true, &mut val_buf);
    out.extend_from_slice(&(run_vals.len() as u32).to_le_bytes());
    out.extend_from_slice(&(val_buf.len() as u32).to_le_bytes());
    out.extend_from_slice(&val_buf);
    for cnt in run_lens {
        write_varint_u32(cnt - 1, out);
    }
}
