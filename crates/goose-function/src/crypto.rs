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

//! Deterministic hashing (`XXHASH64`, `MD5`, `SHA256`), Base64 encoding/decoding,
//! and RFC 9562 UUID generation (`UUID`, `UUID_V7`).

use std::hash::Hash;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use goose_ir::DataType;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_ir::runtime::EntropyDomain;
use goose_ir::types::canonical_f32_bits;
use goose_ir::types::canonical_f64_bits;
use goose_vector::BinaryViewBuilder;
use goose_vector::Bitmap;
use goose_vector::ConcreteFlatVectorBuilder;
use goose_vector::FlatVector;
use goose_vector::InfallibleFlatVectorBuilder;
use goose_vector::Int64;
use goose_vector::Int64Type;
use goose_vector::SelectivityVector;
use goose_vector::StringViewBuilder;
use goose_vector::Utf8Type;
use goose_vector::Vector;
use goose_vector::concrete::BinaryType;
use goose_vector::eval_memory::EvalScratchGuard;
use hashcrew::xxhash::Xxh64;
use hashcrew::xxhash::xxh64;

use crate::error::FunctionError;
use crate::kernels::push_hex_bytes;

const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";
const NULL_XXH64_SEED: u64 = 0xd6e8_feb8_6659_fd93;
const BOOL_XXH64_SEED: u64 = 0x9e37_79b9_7f4a_7c15;
const COMBINE_XXH64_SEED: u64 = 0x94d0_49bb_1331_11eb;

fn format_hex_lower(bytes: &[u8], out: &mut String) {
    out.clear();
    out.reserve(bytes.len() * 2);
    push_hex_bytes(bytes, false, out);
}

fn format_uuid(bytes: &[u8; 16], out: &mut String) {
    out.clear();
    out.reserve(36);
    for (idx, &b) in bytes.iter().enumerate() {
        if matches!(idx, 4 | 6 | 8 | 10) {
            out.push('-');
        }
        out.push(char::from(HEX_LOWER[usize::from(b >> 4)]));
        out.push(char::from(HEX_LOWER[usize::from(b & 0x0f)]));
    }
}

/// SplitMix64 generator seeded from [`GlobalContext`] entropy so batch generation
/// avoids repeated context lookups while remaining simulation-deterministic.
pub(crate) struct BatchRng {
    state: u64,
}

impl BatchRng {
    pub(crate) fn for_host(host: &GlobalContext, domain: EntropyDomain) -> Self {
        Self {
            state: host.entropy_u64(domain),
        }
    }

    #[inline]
    pub(crate) fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

fn xxh64_scalar(value: &ScalarValue) -> u64 {
    match value {
        ScalarValue::Null(_) => xxh64(&[], NULL_XXH64_SEED),
        ScalarValue::Boolean(b) => xxh64(&[u8::from(*b)], BOOL_XXH64_SEED),
        ScalarValue::Int8(v) => xxh64(&i64::from(*v).to_le_bytes(), 0),
        ScalarValue::Int16(v) => xxh64(&i64::from(*v).to_le_bytes(), 0),
        ScalarValue::Int32(v) => xxh64(&i64::from(*v).to_le_bytes(), 0),
        ScalarValue::Int64(v) => xxh64(&v.to_le_bytes(), 0),
        ScalarValue::UInt8(v) => xxh64(&u64::from(*v).to_le_bytes(), 0),
        ScalarValue::UInt16(v) => xxh64(&u64::from(*v).to_le_bytes(), 0),
        ScalarValue::UInt32(v) => xxh64(&u64::from(*v).to_le_bytes(), 0),
        ScalarValue::UInt64(v) => xxh64(&v.to_le_bytes(), 0),
        ScalarValue::Float32(v) => xxh64(&canonical_f32_bits(*v).to_le_bytes(), 0),
        ScalarValue::Float64(v) => xxh64(&canonical_f64_bits(*v).to_le_bytes(), 0),
        ScalarValue::Decimal128(v, _, s) => {
            let (nv, ns) = goose_ir::decimal::normalize(*v, *s);
            let mut h = Xxh64::with_seed(0);
            h.update(&nv.to_le_bytes());
            h.update(&[ns as u8]);
            h.digest()
        }
        ScalarValue::Date32(v) => xxh64(&i64::from(*v).to_le_bytes(), 0),
        ScalarValue::TimestampMicros(v) => xxh64(&v.to_le_bytes(), 0),
        ScalarValue::Utf8(s) => xxh64(s.as_bytes(), 0),
        ScalarValue::Binary(b) => xxh64(b.as_slice(), 0),
        ScalarValue::Variant(v) => {
            let mut h = Xxh64::with_seed(0);
            v.hash(&mut h);
            h.digest()
        }
        _ => unreachable!("unsupported ScalarValue: {value:?}"),
    }
}

#[inline]
fn xxh64_flat_row(flat: &FlatVector, i: usize, null_hash: u64) -> u64 {
    if flat.is_null(i) {
        return null_hash;
    }
    match flat {
        FlatVector::Utf8 { views, buffers, .. } => xxh64(views[i].as_bytes(buffers), 0),
        FlatVector::Binary { views, buffers, .. } => xxh64(views[i].0.as_bytes(buffers), 0),
        FlatVector::Variant { slices, arena, .. } => {
            let mut h = Xxh64::with_seed(0);
            slices[i].as_variant(arena).hash(&mut h);
            h.digest()
        }
        other => xxh64_scalar(&other.get_scalar(i)),
    }
}

fn xxh64_cell(col: &Vector, row: usize) -> u64 {
    let null_hash = xxh64(&[], NULL_XXH64_SEED);
    match col.decoded_row(row) {
        None => null_hash,
        Some(goose_vector::DecodedRow::Constant(v)) => xxh64_scalar(v),
        Some(goose_vector::DecodedRow::Flat(flat, i)) => xxh64_flat_row(flat, i, null_hash),
    }
}

enum PreparedXxh64Arg<'a> {
    Const(u64),
    Dict {
        indices: &'a [u32],
        outer_nulls: Option<&'a Bitmap>,
        entry_hashes: Vec<u64>,
    },
    Dynamic(&'a Vector),
}

impl<'a> PreparedXxh64Arg<'a> {
    fn prepare(
        arg: &'a Vector,
        active_bm: Option<&Bitmap>,
        active_rows: usize,
        null_hash: u64,
        scratch: &mut EvalScratchGuard,
    ) -> Self {
        match arg {
            Vector::Constant(c) => Self::Const(xxh64_scalar(c.value())),
            Vector::Dictionary(d) => {
                let dict_len = d.values.len();
                if dict_len == 0 {
                    return Self::Const(null_hash);
                }
                let scratch_bytes = dict_len
                    .saturating_mul(size_of::<u64>())
                    .saturating_add(dict_len.div_ceil(64) * size_of::<u64>());
                if dict_len < active_rows && scratch.try_reserve_additional(scratch_bytes).is_ok() {
                    let (_, used) = d.active_codes(active_bm);
                    let mut entry_hashes = vec![null_hash; dict_len];
                    for code in used.iter_set_bits() {
                        entry_hashes[code] = xxh64_flat_row(d.values.as_ref(), code, null_hash);
                    }
                    Self::Dict {
                        indices: d.indices.as_slice(),
                        outer_nulls: d.nulls.as_ref(),
                        entry_hashes,
                    }
                } else {
                    Self::Dynamic(arg)
                }
            }
            Vector::Flat(_) => Self::Dynamic(arg),
        }
    }

    #[inline]
    fn hash_row(&self, row: usize, null_hash: u64) -> u64 {
        match self {
            Self::Const(h) => *h,
            Self::Dict {
                indices,
                outer_nulls,
                entry_hashes,
            } => {
                if outer_nulls.is_some_and(|n| !n.is_set(row)) {
                    null_hash
                } else {
                    entry_hashes[indices[row] as usize]
                }
            }
            Self::Dynamic(col) => xxh64_cell(col, row),
        }
    }
}

#[inline]
fn combine_xxh64(acc: u64, next: u64) -> u64 {
    let mut buf = [0u8; 16];
    buf[..8].copy_from_slice(&acc.to_le_bytes());
    buf[8..].copy_from_slice(&next.to_le_bytes());
    xxh64(&buf, COMBINE_XXH64_SEED)
}

pub(crate) fn eval_xxhash64(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    _out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if args.is_empty() {
        exn::bail!(FunctionError::invalid_sql(
            "XXHASH64 requires at least one argument"
        ));
    }
    if len == 0 || active.is_some_and(SelectivityVector::is_empty_selection) {
        return Ok(Vector::new_null(DataType::Int64, len));
    }
    if args.iter().all(|v| matches!(v, Vector::Constant(_))) {
        let mut acc = xxh64_cell(args[0], 0);
        for arg in &args[1..] {
            acc = combine_xxh64(acc, xxh64_cell(arg, 0));
        }
        return Vector::new_constant(ScalarValue::Int64(acc as i64), len)
            .with_active_rows(active.and_then(SelectivityVector::bitmap))
            .map_err(FunctionError::from_vector);
    }
    let null_hash = xxh64(&[], NULL_XXH64_SEED);
    let active_bm = active.and_then(SelectivityVector::bitmap);
    let active_rows = active.map_or(len, SelectivityVector::active_count);
    let mut scratch = EvalScratchGuard::default();
    let prepared: Vec<_> = args
        .iter()
        .map(|&arg| PreparedXxh64Arg::prepare(arg, active_bm, active_rows, null_hash, &mut scratch))
        .collect();
    let mut builder = <Int64Type as goose_vector::ConcreteType>::Builder::with_capacity(len);
    for row in 0..len {
        if active.is_some_and(|sel| !sel.is_selected(row)) {
            builder.append_null();
            continue;
        }
        let mut acc = prepared[0].hash_row(row, null_hash);
        for arg in &prepared[1..] {
            acc = combine_xxh64(acc, arg.hash_row(row, null_hash));
        }
        builder.append(Int64(acc as i64));
    }
    Ok(Vector::Flat(builder.finish()))
}

// ---------------------------------------------------------------------------
// RFC 1321 MD5
// ---------------------------------------------------------------------------

#[rustfmt::skip]
const MD5_K: [u32; 64] = [
    0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613, 0xfd469501,
    0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193, 0xa679438e, 0x49b40821,
    0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d, 0x02441453, 0xd8a1e681, 0xe7d3fbc8,
    0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed, 0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a,
    0xfffa3942, 0x8771f681, 0x6d9d6122, 0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70,
    0x289b7ec6, 0xeaa127fa, 0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665,
    0xf4292244, 0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
    0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb, 0xeb86d391,
];

#[rustfmt::skip]
const MD5_S: [u32; 64] = [
    7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22,
    5,  9, 14, 20, 5,  9, 14, 20, 5,  9, 14, 20, 5,  9, 14, 20,
    4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23,
    6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
];

fn md5_compress(state: &mut [u32; 4], block: &[u8; 64]) {
    let mut m = [0u32; 16];
    let (words, _) = block.as_chunks::<4>();
    for (word, chunk) in m.iter_mut().zip(words) {
        *word = u32::from_le_bytes(*chunk);
    }
    let [mut a, mut b, mut c, mut d] = *state;
    for i in 0..64 {
        let (f, g) = match i {
            0..=15 => ((b & c) | ((!b) & d), i),
            16..=31 => ((d & b) | ((!d) & c), (5 * i + 1) % 16),
            32..=47 => (b ^ c ^ d, (3 * i + 5) % 16),
            _ => (c ^ (b | (!d)), (7 * i) % 16),
        };
        let temp = d;
        d = c;
        c = b;
        b = b.wrapping_add(
            a.wrapping_add(f)
                .wrapping_add(MD5_K[i])
                .wrapping_add(m[g])
                .rotate_left(MD5_S[i]),
        );
        a = temp;
    }
    state[0] = state[0].wrapping_add(a);
    state[1] = state[1].wrapping_add(b);
    state[2] = state[2].wrapping_add(c);
    state[3] = state[3].wrapping_add(d);
}

fn md5_digest(input: &[u8]) -> [u8; 16] {
    let mut state = [0x6745_2301_u32, 0xefcd_ab89, 0x98ba_dcfe, 0x1032_5476];
    let (blocks, rem) = input.as_chunks::<64>();
    for block in blocks {
        md5_compress(&mut state, block);
    }
    let mut tail = [0u8; 64];
    tail[..rem.len()].copy_from_slice(rem);
    tail[rem.len()] = 0x80;
    if rem.len() >= 56 {
        md5_compress(&mut state, &tail);
        tail = [0u8; 64];
    }
    let bit_len = (input.len() as u64).wrapping_mul(8);
    tail[56..64].copy_from_slice(&bit_len.to_le_bytes());
    md5_compress(&mut state, &tail);

    let mut out = [0u8; 16];
    for (slot, word) in out.as_chunks_mut::<4>().0.iter_mut().zip(state) {
        *slot = word.to_le_bytes();
    }
    out
}

// ---------------------------------------------------------------------------
// FIPS 180-4 SHA-256
// ---------------------------------------------------------------------------

#[rustfmt::skip]
const SHA256_K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

fn sha256_compress(state: &mut [u32; 8], block: &[u8; 64]) {
    let mut w = [0u32; 64];
    let (words, _) = block.as_chunks::<4>();
    for (slot, chunk) in w[..16].iter_mut().zip(words) {
        *slot = u32::from_be_bytes(*chunk);
    }
    for i in 16..64 {
        let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
        let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
        w[i] = w[i - 16]
            .wrapping_add(s0)
            .wrapping_add(w[i - 7])
            .wrapping_add(s1);
    }
    let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = *state;
    for i in 0..64 {
        let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
        let ch = (e & f) ^ ((!e) & g);
        let temp1 = h
            .wrapping_add(s1)
            .wrapping_add(ch)
            .wrapping_add(SHA256_K[i])
            .wrapping_add(w[i]);
        let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
        let maj = (a & b) ^ (a & c) ^ (b & c);
        let temp2 = s0.wrapping_add(maj);

        h = g;
        g = f;
        f = e;
        e = d.wrapping_add(temp1);
        d = c;
        c = b;
        b = a;
        a = temp1.wrapping_add(temp2);
    }
    state[0] = state[0].wrapping_add(a);
    state[1] = state[1].wrapping_add(b);
    state[2] = state[2].wrapping_add(c);
    state[3] = state[3].wrapping_add(d);
    state[4] = state[4].wrapping_add(e);
    state[5] = state[5].wrapping_add(f);
    state[6] = state[6].wrapping_add(g);
    state[7] = state[7].wrapping_add(h);
}

fn sha256_digest(input: &[u8]) -> [u8; 32] {
    let mut state = [
        0x6a09_e667_u32,
        0xbb67_ae85,
        0x3c6e_f372,
        0xa54f_f53a,
        0x510e_527f,
        0x9b05_688c,
        0x1f83_d9ab,
        0x5be0_cd19,
    ];
    let (blocks, rem) = input.as_chunks::<64>();
    for block in blocks {
        sha256_compress(&mut state, block);
    }
    let mut tail = [0u8; 64];
    tail[..rem.len()].copy_from_slice(rem);
    tail[rem.len()] = 0x80;
    if rem.len() >= 56 {
        sha256_compress(&mut state, &tail);
        tail = [0u8; 64];
    }
    let bit_len = (input.len() as u64).wrapping_mul(8);
    tail[56..64].copy_from_slice(&bit_len.to_be_bytes());
    sha256_compress(&mut state, &tail);

    let mut out = [0u8; 32];
    for (slot, word) in out.as_chunks_mut::<4>().0.iter_mut().zip(state) {
        *slot = word.to_be_bytes();
    }
    out
}

fn eval_bytes_to_utf8(
    arg: &Vector,
    active: Option<&SelectivityVector>,
    len: usize,
    mut transform: impl FnMut(&[u8], &mut String) -> exn::Result<(), FunctionError>,
) -> exn::Result<Vector, FunctionError> {
    if len == 0
        || arg.data_type() == DataType::Null
        || active.is_some_and(SelectivityVector::is_empty_selection)
    {
        return Ok(Vector::new_null(DataType::Utf8, len));
    }
    let mut scratch = String::new();
    if let Vector::Constant(c) = arg {
        let bytes = match c.value() {
            ScalarValue::Null(_) => return Ok(Vector::new_null(DataType::Utf8, len)),
            ScalarValue::Utf8(s) => s.as_bytes(),
            ScalarValue::Binary(b) => b.as_slice(),
            other => exn::bail!(FunctionError::type_mismatch(format!(
                "Expected VARCHAR or BINARY, got {}",
                other.data_type()
            ))),
        };
        transform(bytes, &mut scratch)?;
        return Vector::new_constant(ScalarValue::Utf8(scratch), len)
            .with_active_rows(active.and_then(SelectivityVector::bitmap))
            .map_err(FunctionError::from_vector);
    }
    let mut out = StringViewBuilder::try_with_capacity(len).map_err(FunctionError::from_vector)?;
    match arg.data_type() {
        DataType::Utf8 => {
            let view = arg
                .view::<Utf8Type>()
                .ok_or_else(|| FunctionError::type_mismatch("Expected Utf8"))?;
            for row in 0..len {
                if active.is_none_or(|sel| sel.is_selected(row))
                    && let Some(s) = view.get(row)
                {
                    transform(s.as_bytes(), &mut scratch)?;
                    out.try_append_str(&scratch)
                        .map_err(FunctionError::from_vector)?;
                } else {
                    out.append_null();
                }
            }
        }
        DataType::Binary => {
            let view = arg
                .view::<BinaryType>()
                .ok_or_else(|| FunctionError::type_mismatch("Expected Binary"))?;
            for row in 0..len {
                if active.is_none_or(|sel| sel.is_selected(row))
                    && let Some(b) = view.get(row)
                {
                    transform(b, &mut scratch)?;
                    out.try_append_str(&scratch)
                        .map_err(FunctionError::from_vector)?;
                } else {
                    out.append_null();
                }
            }
        }
        dt => exn::bail!(FunctionError::type_mismatch(format!(
            "Expected VARCHAR or BINARY, got {dt}"
        ))),
    }
    Ok(Vector::Flat(out.finish()))
}

pub(crate) fn eval_md5(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    _out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    eval_bytes_to_utf8(args[0], active, len, |bytes, out| {
        let digest = md5_digest(bytes);
        format_hex_lower(&digest, out);
        Ok(())
    })
}

pub(crate) fn eval_sha256(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    _out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    eval_bytes_to_utf8(args[0], active, len, |bytes, out| {
        let digest = sha256_digest(bytes);
        format_hex_lower(&digest, out);
        Ok(())
    })
}

pub(crate) fn eval_base64_encode(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    _out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    eval_bytes_to_utf8(args[0], active, len, |bytes, out| {
        let encoded_len = base64::encoded_len(bytes.len(), true)
            .filter(|n| u32::try_from(*n).is_ok())
            .ok_or_else(|| FunctionError::overflow("BASE64_ENCODE result exceeds size limit"))?;
        out.clear();
        if out.capacity() < encoded_len {
            out.reserve(encoded_len - out.capacity());
        }
        BASE64_STANDARD.encode_string(bytes, out);
        Ok(())
    })
}

pub(crate) fn eval_base64_decode(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    len: usize,
    try_mode: bool,
) -> exn::Result<Vector, FunctionError> {
    let arg = args[0];
    if len == 0
        || arg.data_type() == DataType::Null
        || active.is_some_and(SelectivityVector::is_empty_selection)
    {
        return Ok(Vector::new_null(DataType::Binary, len));
    }
    let mut scratch = Vec::new();
    if let Vector::Constant(c) = arg {
        let text = match c.value() {
            ScalarValue::Null(_) => return Ok(Vector::new_null(DataType::Binary, len)),
            ScalarValue::Utf8(s) => s.as_str(),
            other => exn::bail!(FunctionError::type_mismatch(format!(
                "Expected VARCHAR, got {}",
                other.data_type()
            ))),
        };
        return match BASE64_STANDARD.decode_vec(text, &mut scratch) {
            Ok(()) => Vector::new_constant(ScalarValue::Binary(scratch), len)
                .with_active_rows(active.and_then(SelectivityVector::bitmap))
                .map_err(FunctionError::from_vector),
            Err(_) if try_mode => Ok(Vector::new_null(DataType::Binary, len)),
            Err(_) => exn::bail!(FunctionError::invalid_sql("Invalid base64 input")),
        };
    }
    let view = arg
        .view::<Utf8Type>()
        .ok_or_else(|| FunctionError::type_mismatch("Expected Utf8"))?;
    let mut out = BinaryViewBuilder::try_with_capacity(len).map_err(FunctionError::from_vector)?;
    for row in 0..len {
        if active.is_none_or(|sel| sel.is_selected(row))
            && let Some(text) = view.get(row)
        {
            scratch.clear();
            match BASE64_STANDARD.decode_vec(text, &mut scratch) {
                Ok(()) => out
                    .try_append(&scratch)
                    .map_err(FunctionError::from_vector)?,
                Err(_) if try_mode => out.append_null(),
                Err(_) => exn::bail!(FunctionError::invalid_sql("Invalid base64 input")),
            }
        } else {
            out.append_null();
        }
    }
    Ok(Vector::Flat(out.finish()))
}

pub(crate) fn eval_uuid(
    _args: &[&Vector],
    active: Option<&SelectivityVector>,
    _out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    let host = GlobalContext::builder_from_host().build();
    eval_uuid_for_host(&host, active, len)
}

pub(crate) fn eval_uuid_for_host(
    host: &GlobalContext,
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if len == 0 || active.is_some_and(SelectivityVector::is_empty_selection) {
        return Ok(Vector::new_null(DataType::Utf8, len));
    }
    let mut rng = BatchRng::for_host(host, EntropyDomain::Ids);
    let mut out = StringViewBuilder::try_with_capacity(len).map_err(FunctionError::from_vector)?;
    let mut buf = String::with_capacity(36);
    for row in 0..len {
        if active.is_some_and(|sel| !sel.is_selected(row)) {
            out.append_null();
            continue;
        }
        let mut bytes = [0u8; 16];
        bytes[..8].copy_from_slice(&rng.next_u64().to_be_bytes());
        bytes[8..].copy_from_slice(&rng.next_u64().to_be_bytes());
        bytes[6] = (bytes[6] & 0x0f) | 0x40;
        bytes[8] = (bytes[8] & 0x3f) | 0x80;
        format_uuid(&bytes, &mut buf);
        out.try_append_str(&buf)
            .map_err(FunctionError::from_vector)?;
    }
    Ok(Vector::Flat(out.finish()))
}

pub(crate) fn eval_uuid_v7(
    _args: &[&Vector],
    active: Option<&SelectivityVector>,
    _out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    let host = GlobalContext::builder_from_host().build();
    eval_uuid_v7_for_host(&host, active, len)
}

pub(crate) fn eval_uuid_v7_for_host(
    host: &GlobalContext,
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if len == 0 || active.is_some_and(SelectivityVector::is_empty_selection) {
        return Ok(Vector::new_null(DataType::Utf8, len));
    }
    let mut ms = host.now_unix_millis().max(0) as u64;
    let mut rng = BatchRng::for_host(host, EntropyDomain::Ids);
    // Start a 12-bit monotonic sequence in the lower half so rows within one batch
    // stay strictly time-ordered without overflowing into the next millisecond too early.
    let mut seq = (rng.next_u64() & 0x07ff) as u16;
    let mut out = StringViewBuilder::try_with_capacity(len).map_err(FunctionError::from_vector)?;
    let mut buf = String::with_capacity(36);
    for row in 0..len {
        if active.is_some_and(|sel| !sel.is_selected(row)) {
            out.append_null();
            continue;
        }
        let mut bytes = [0u8; 16];
        let ts = ms.to_be_bytes();
        bytes[0..6].copy_from_slice(&ts[2..8]);
        bytes[6] = 0x70 | ((seq >> 8) as u8 & 0x0f);
        bytes[7] = (seq & 0xff) as u8;
        let rand_b = rng.next_u64().to_be_bytes();
        bytes[8..16].copy_from_slice(&rand_b);
        bytes[8] = (bytes[8] & 0x3f) | 0x80;
        format_uuid(&bytes, &mut buf);
        out.try_append_str(&buf)
            .map_err(FunctionError::from_vector)?;
        seq += 1;
        if seq >= 4096 {
            seq = 0;
            ms = ms.saturating_add(1);
        }
    }
    Ok(Vector::Flat(out.finish()))
}
