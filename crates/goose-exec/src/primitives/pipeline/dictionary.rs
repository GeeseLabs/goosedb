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

//! Dictionary codes to packed group IDs for one input morsel.

use goose_ir::types::canonical_f32_bits;
use goose_ir::types::canonical_f64_bits;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::primitives::hash::DEFAULT_HASH_SEED;
use crate::primitives::hash::hash_mix64;
use crate::primitives::key_pack::KeyPackLayout;
use crate::primitives::key_pack::PackedKeyKind;
use crate::primitives::key_pack::PackedKeyWidth;
use crate::primitives::key_pack::layout::PackedKeyField;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::TileSlice;
use crate::primitives::lane_ir::tile_mask_for_len;
use crate::primitives::open_addr::EMPTY_SLOT;
use crate::primitives::open_addr::OpenAddrTable64;
use crate::primitives::open_addr::ProbeInput;

const SMALL_DICT_LUT_MAX: usize = 64;

/// Bare input column slots backing a 1- or 2-key 64-bit packed grouping.
#[derive(Clone, Copy)]
pub(in crate::primitives::pipeline) enum BareKeyCols {
    One(usize),
    Two(usize, usize),
}

enum DictIndices<'a> {
    One(&'a [u32]),
    Two(&'a [u32], &'a [u32], usize),
}

/// Lazily populated per-batch lookup table mapping small non-null dictionary group-key codes
/// directly to `OpenAddrTable64` group IDs without per-row string packing, key packing, or
/// hashing.
pub(in crate::primitives::pipeline) struct SmallDictKeyLut<'a> {
    indices: DictIndices<'a>,
    keys: [u64; SMALL_DICT_LUT_MAX],
    hashes: [u64; SMALL_DICT_LUT_MAX],
    gids_lut: [u32; SMALL_DICT_LUT_MAX],
}

fn encode_dict_field_entries(
    values: &FlatVector,
    kind: PackedKeyKind,
    field: &PackedKeyField,
    out: &mut [u64; SMALL_DICT_LUT_MAX],
) -> Option<usize> {
    let n = values.len();
    if n == 0 || n > SMALL_DICT_LUT_MAX || values.nulls().is_some() {
        return None;
    }
    if field.inline_str_max_bytes > 0 {
        let FlatVector::Utf8 { views, buffers, .. } = values else {
            return None;
        };
        let max_b = field.inline_str_max_bytes;
        let bits = field.bit_width;
        let mask = if bits >= 64 {
            u64::MAX
        } else {
            (1u64 << bits) - 1
        };
        for (dst, view) in out[..n].iter_mut().zip(views.as_slice()) {
            if view.len as usize > max_b as usize {
                return None;
            }
            let raw = KeyPackLayout::encode_inline_str(view.as_bytes(buffers), max_b)?;
            *dst = (raw & mask) << field.bit_offset;
        }
        return Some(n);
    }

    let is_direct = kind == PackedKeyKind::Direct64;
    let payload_bits = field.payload_bits();
    let mask = if payload_bits >= 64 {
        u64::MAX
    } else {
        (1u64 << payload_bits) - 1
    };
    let null_bit = if !is_direct && field.has_null_bit {
        1u64 << payload_bits
    } else {
        0
    };
    let pack = |raw: u64| -> u64 {
        if is_direct {
            raw
        } else {
            ((raw & mask) | null_bit) << field.bit_offset
        }
    };

    match values {
        FlatVector::Int8 { values, .. } => {
            for (dst, &v) in out[..n].iter_mut().zip(values.as_slice()) {
                *dst = pack((v as i64) as u64);
            }
        }
        FlatVector::Int16 { values, .. } => {
            for (dst, &v) in out[..n].iter_mut().zip(values.as_slice()) {
                *dst = pack((v as i64) as u64);
            }
        }
        FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. } => {
            for (dst, &v) in out[..n].iter_mut().zip(values.as_slice()) {
                *dst = pack((v as i64) as u64);
            }
        }
        FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. } => {
            for (dst, &v) in out[..n].iter_mut().zip(values.as_slice()) {
                *dst = pack(v as u64);
            }
        }
        FlatVector::UInt8 { values, .. } => {
            for (dst, &v) in out[..n].iter_mut().zip(values.as_slice()) {
                *dst = pack(u64::from(v));
            }
        }
        FlatVector::UInt16 { values, .. } => {
            for (dst, &v) in out[..n].iter_mut().zip(values.as_slice()) {
                *dst = pack(u64::from(v));
            }
        }
        FlatVector::UInt32 { values, .. } => {
            for (dst, &v) in out[..n].iter_mut().zip(values.as_slice()) {
                *dst = pack(u64::from(v));
            }
        }
        FlatVector::UInt64 { values, .. } => {
            for (dst, &v) in out[..n].iter_mut().zip(values.as_slice()) {
                *dst = pack(v);
            }
        }
        FlatVector::Boolean { values, .. } => {
            for (i, dst) in out[..n].iter_mut().enumerate() {
                *dst = pack(u64::from(values.is_set(i)));
            }
        }
        FlatVector::Float32 { values, .. } => {
            for (dst, &v) in out[..n].iter_mut().zip(values.as_slice()) {
                *dst = pack(u64::from(canonical_f32_bits(v)));
            }
        }
        FlatVector::Float64 { values, .. } => {
            for (dst, &v) in out[..n].iter_mut().zip(values.as_slice()) {
                *dst = pack(canonical_f64_bits(v));
            }
        }
        FlatVector::Decimal128 { values, .. } if field.data_type.is_narrow_decimal() => {
            for (dst, &v) in out[..n].iter_mut().zip(values.as_slice()) {
                let narrow = i64::try_from(v).ok()?;
                *dst = pack(narrow as u64);
            }
        }
        _ => return None,
    }
    Some(n)
}

impl<'a> SmallDictKeyLut<'a> {
    pub(in crate::primitives::pipeline) fn try_new(
        batch: &'a RowVector,
        layout: &KeyPackLayout,
        cols: BareKeyCols,
    ) -> Option<Self> {
        if layout.width() != PackedKeyWidth::U64 {
            return None;
        }
        let mut keys = [0u64; SMALL_DICT_LUT_MAX];
        let mut hashes = [0u64; SMALL_DICT_LUT_MAX];
        let indices = match cols {
            BareKeyCols::One(s0) => {
                if layout.fields.len() != 1 {
                    return None;
                }
                let Vector::Dictionary(d0) = batch.columns.get(s0)? else {
                    return None;
                };
                if d0.nulls.is_some() || d0.indices.len() != batch.num_rows {
                    return None;
                }
                let mut p0 = [0u64; SMALL_DICT_LUT_MAX];
                let n0 = encode_dict_field_entries(
                    d0.values.as_ref(),
                    layout.kind,
                    &layout.fields[0],
                    &mut p0,
                )?;
                let idx0 = d0.indices.as_slice();
                if !idx0.is_empty() && (idx0.iter().fold(0u32, |m, &c| m.max(c)) as usize) >= n0 {
                    return None;
                }
                for i in 0..n0 {
                    keys[i] = p0[i];
                    hashes[i] = hash_mix64(p0[i], DEFAULT_HASH_SEED);
                }
                DictIndices::One(idx0)
            }
            BareKeyCols::Two(s0, s1) => {
                if layout.fields.len() != 2 {
                    return None;
                }
                let (Vector::Dictionary(d0), Vector::Dictionary(d1)) =
                    (batch.columns.get(s0)?, batch.columns.get(s1)?)
                else {
                    return None;
                };
                if d0.nulls.is_some()
                    || d1.nulls.is_some()
                    || d0.indices.len() != batch.num_rows
                    || d1.indices.len() != batch.num_rows
                {
                    return None;
                }
                let n0 = d0.values.len();
                let n1 = d1.values.len();
                if n0 == 0 || n1 == 0 || n0.saturating_mul(n1) > SMALL_DICT_LUT_MAX {
                    return None;
                }
                let mut p0 = [0u64; SMALL_DICT_LUT_MAX];
                let mut p1 = [0u64; SMALL_DICT_LUT_MAX];
                encode_dict_field_entries(
                    d0.values.as_ref(),
                    layout.kind,
                    &layout.fields[0],
                    &mut p0,
                )?;
                encode_dict_field_entries(
                    d1.values.as_ref(),
                    layout.kind,
                    &layout.fields[1],
                    &mut p1,
                )?;
                let idx0 = d0.indices.as_slice();
                let idx1 = d1.indices.as_slice();
                if !idx0.is_empty()
                    && ((idx0.iter().fold(0u32, |m, &c| m.max(c)) as usize) >= n0
                        || (idx1.iter().fold(0u32, |m, &c| m.max(c)) as usize) >= n1)
                {
                    return None;
                }
                for (i, &k0) in p0[..n0].iter().enumerate() {
                    let row_off = i * n1;
                    for (j, &k1) in p1[..n1].iter().enumerate() {
                        let key = k0 | k1;
                        keys[row_off + j] = key;
                        hashes[row_off + j] = hash_mix64(key, DEFAULT_HASH_SEED);
                    }
                }
                DictIndices::Two(idx0, idx1, n1)
            }
        };
        Some(Self {
            indices,
            keys,
            hashes,
            gids_lut: [EMPTY_SLOT; SMALL_DICT_LUT_MAX],
        })
    }

    /// Invalidates cached group IDs after a mid-batch table truncation or eviction.
    #[inline]
    pub(in crate::primitives::pipeline) fn reset(&mut self) {
        self.gids_lut.fill(EMPTY_SLOT);
    }

    #[cold]
    #[inline(never)]
    fn resolve_misses<E>(
        &mut self,
        table: &mut OpenAddrTable64,
        mut miss_mask: u64,
        admit: impl FnMut(usize, usize) -> Result<(), E>,
    ) -> Result<(), E> {
        let mut idxs = [0u8; SMALL_DICT_LUT_MAX];
        let mut miss_keys = [0u64; SMALL_DICT_LUT_MAX];
        let mut miss_hashes = [0u64; SMALL_DICT_LUT_MAX];
        let mut k = 0usize;
        while miss_mask != 0 {
            let idx = miss_mask.trailing_zeros() as usize;
            idxs[k] = idx as u8;
            miss_keys[k] = self.keys[idx];
            miss_hashes[k] = self.hashes[idx];
            k += 1;
            miss_mask &= miss_mask - 1;
        }
        let mut miss_gids = [0u32; SMALL_DICT_LUT_MAX];
        table.probe_groups(
            ProbeInput {
                keys: &miss_keys[..k],
                hashes: &miss_hashes[..k],
                valid_mask: None,
            },
            &mut miss_gids[..k],
            admit,
        )?;
        for i in 0..k {
            self.gids_lut[idxs[i] as usize] = miss_gids[i];
        }
        Ok(())
    }

    /// Resolves group IDs for all active lanes of `slice` in one pass, probing `table`
    /// atomically only on first sight of each referenced dictionary combination.
    /// Returns `(count, ordered)`.
    #[inline]
    pub(in crate::primitives::pipeline) fn resolve_tile<E>(
        &mut self,
        table: &mut OpenAddrTable64,
        slice: TileSlice<'_>,
        active_mask: u64,
        out_lanes: &mut [u8; TILE_LANES],
        out_gids: &mut [u32; TILE_LANES],
        admit: impl FnMut(usize, usize) -> Result<(), E>,
    ) -> Result<(usize, bool), E> {
        let TileSlice {
            sel,
            base_idx,
            tile_len,
            ..
        } = slice;
        let full_mask = tile_mask_for_len(tile_len);
        let ordered = active_mask == full_mask;

        let n = if ordered {
            tile_len
        } else {
            let mut m = active_mask;
            let mut count = 0usize;
            while m != 0 {
                out_lanes[count] = m.trailing_zeros() as u8;
                count += 1;
                m &= m - 1;
            }
            count
        };

        let mut lut_idxs = [0u8; TILE_LANES];
        let mut miss_mask = 0u64;
        if ordered && sel.is_none() {
            match self.indices {
                DictIndices::One(idx0) => {
                    let s0 = &idx0[base_idx..base_idx + n];
                    for pos in 0..n {
                        let idx = s0[pos] as usize;
                        let gid = self.gids_lut[idx];
                        lut_idxs[pos] = idx as u8;
                        miss_mask |= u64::from(gid == EMPTY_SLOT) << idx;
                        out_gids[pos] = gid;
                    }
                }
                DictIndices::Two(idx0, idx1, n1) => {
                    let s0 = &idx0[base_idx..base_idx + n];
                    let s1 = &idx1[base_idx..base_idx + n];
                    for pos in 0..n {
                        let idx = s0[pos] as usize * n1 + s1[pos] as usize;
                        let gid = self.gids_lut[idx];
                        lut_idxs[pos] = idx as u8;
                        miss_mask |= u64::from(gid == EMPTY_SLOT) << idx;
                        out_gids[pos] = gid;
                    }
                }
            }
        } else {
            for pos in 0..n {
                let lane = if ordered {
                    pos
                } else {
                    out_lanes[pos] as usize
                };
                let row = match sel {
                    Some(indices) => indices[base_idx + lane] as usize,
                    None => base_idx + lane,
                };
                let idx = match self.indices {
                    DictIndices::One(idx0) => idx0[row] as usize,
                    DictIndices::Two(idx0, idx1, n1) => {
                        idx0[row] as usize * n1 + idx1[row] as usize
                    }
                };
                let gid = self.gids_lut[idx];
                lut_idxs[pos] = idx as u8;
                miss_mask |= u64::from(gid == EMPTY_SLOT) << idx;
                out_gids[pos] = gid;
            }
        }

        if miss_mask != 0 {
            self.resolve_misses(table, miss_mask, admit)?;
            for pos in 0..n {
                out_gids[pos] = self.gids_lut[lut_idxs[pos] as usize];
            }
        }
        Ok((n, ordered))
    }
}
