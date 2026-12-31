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

//! Hash-aggregation adapters over `primitives::key_pack` equality word layouts.
//! Both drivers and exchanged partitions retain ordinary columns for output and merge.

use crate::operators::hash_agg::Bitmap;
use crate::operators::hash_agg::DataType;
use crate::operators::hash_agg::FlatVector;
use crate::operators::hash_agg::GenericAggTable;
use crate::operators::hash_agg::ScalarValue;
use crate::operators::hash_agg::Vector;
use crate::operators::hash_agg::probe;
use crate::operators::hash_agg::table::KeyColReader;
use crate::operators::hash_agg::table::ResolvedKeyVec;
use crate::operators::hash_agg::table::StoredKeyCol;
pub use crate::primitives::key_pack::FieldBits;
use crate::primitives::key_pack::INLINE_STR3_BITS;
pub use crate::primitives::key_pack::IntEnc;
use crate::primitives::key_pack::KeyPacker;
use crate::primitives::key_pack::KeyScalar;
pub use crate::primitives::key_pack::Packed;
pub use crate::primitives::key_pack::PackedLayout as Layout;
pub use crate::primitives::key_pack::PackedWord as Word;
#[cfg(feature = "test-utils")]
pub use crate::primitives::key_pack::U192;
#[cfg(feature = "test-utils")]
pub use crate::primitives::key_pack::Words;
use crate::primitives::key_pack::field_width;
use crate::primitives::key_pack::fixed_bits;
use crate::primitives::key_pack::for_each_words;
use crate::primitives::key_pack::for_each_words_pair;
pub(crate) use crate::primitives::key_pack::hash_key_columns as hash_columns;
use crate::primitives::key_pack::i64_scalar_enc;
use crate::primitives::key_pack::i64_slice_enc;
use crate::primitives::key_pack::int_enc_from_bits;
use crate::primitives::key_pack::pack_inline_view3 as inline_word;
use crate::primitives::key_pack::scalar_key_word;
use crate::primitives::key_pack::slice_u32_enc;
use crate::primitives::key_pack::unpack_inline_view3;
use crate::primitives::key_pack::widen_enc;

impl Layout {
    pub fn hash_readers_row(&self, readers: &[KeyColReader<'_>], row: usize) -> u64 {
        self.hash_row(|i| readers[i].word(row))
    }

    pub fn hash_input_row(&self, columns: &[Vector], row: usize) -> u64 {
        self.hash_row(|i| {
            let (reader, pos) = KeyColReader::cell(&columns[i], row);
            reader.word(pos)
        })
    }

    pub fn new(
        types: &[DataType],
        readers: &[KeyColReader<'_>],
        tables: &[GenericAggTable],
        mut fields: Vec<FieldBits>,
    ) -> Option<Self> {
        if tables.iter().any(|t| !t.keys.row_store.is_empty()) {
            return None;
        }
        fields.clear();
        let mut packer = KeyPacker::new(if types.len() >= 3 { 192 } else { 128 });
        for (i, (ty, reader)) in types.iter().zip(readers).enumerate() {
            let enc = match ty {
                DataType::UInt32 | DataType::Int32 | DataType::Date32 => {
                    let mut enc = match reader {
                        KeyColReader::Integer(FlatVector::UInt32 { values, nulls }) => {
                            slice_u32_enc(values.as_slice(), nulls.as_ref(), |v| v)
                        }
                        KeyColReader::I32 { values, nulls } => {
                            slice_u32_enc(values, *nulls, |v| v as u32)
                        }
                        KeyColReader::Const(ScalarValue::UInt32(v)) => {
                            int_enc_from_bits(u64::from(*v), false)
                        }
                        KeyColReader::Const(ScalarValue::Int32(v) | ScalarValue::Date32(v)) => {
                            int_enc_from_bits(u64::from(*v as u32), false)
                        }
                        KeyColReader::Const(ScalarValue::Null(_)) => IntEnc::U8,
                        _ => IntEnc::Full,
                    };
                    for t in tables {
                        if let StoredKeyCol::Fixed { or_bits, .. } = &t.keys.key_cols[i] {
                            enc = widen_enc(enc, int_enc_from_bits(*or_bits, false));
                        }
                    }
                    enc
                }
                DataType::Int64 | DataType::TimestampMicros => {
                    let mut enc = match reader {
                        KeyColReader::I64 { values, nulls } => i64_slice_enc(values, *nulls),
                        KeyColReader::Const(
                            ScalarValue::Int64(v) | ScalarValue::TimestampMicros(v),
                        ) => i64_scalar_enc(*v),
                        KeyColReader::Const(ScalarValue::Null(_)) => IntEnc::U8,
                        _ => IntEnc::Full,
                    };
                    for t in tables {
                        if let StoredKeyCol::Fixed {
                            or_bits, i32_ok, ..
                        } = &t.keys.key_cols[i]
                        {
                            enc = widen_enc(enc, int_enc_from_bits(*or_bits, *i32_ok));
                        }
                    }
                    enc
                }
                DataType::Utf8 | DataType::Binary => {
                    let fits = match reader {
                        KeyColReader::Utf8 { views, .. } => views.iter().all(|v| v.len <= 3),
                        KeyColReader::Const(ScalarValue::Utf8(s)) => s.len() <= 3,
                        KeyColReader::Const(ScalarValue::Binary(s)) => s.len() <= 3,
                        KeyColReader::Const(ScalarValue::Null(_)) => true,
                        _ => false,
                    };
                    // An unpacked insertion may have introduced an arbitrary byte
                    // string. Keep the generic probe until all groups have a proof.
                    if !fits
                        || tables
                            .iter()
                            .any(|t| t.keys.packed.as_ref().map_or(0, Packed::len) != t.num_groups)
                    {
                        return None;
                    }
                    IntEnc::Full
                }
                _ => IntEnc::Full,
            };
            let width = match ty {
                DataType::Utf8 | DataType::Binary => INLINE_STR3_BITS,
                _ => enc.width(fixed_bits(ty)?),
            };
            let mut nullable = match reader {
                KeyColReader::Const(v) => v.is_null(),
                KeyColReader::Integer(flat) => flat.nulls().is_some_and(|b| !b.all_set()),
                KeyColReader::Boolean { nulls, .. }
                | KeyColReader::I32 { nulls, .. }
                | KeyColReader::I64 { nulls, .. }
                | KeyColReader::Decimal { nulls, .. }
                | KeyColReader::F32 { nulls, .. }
                | KeyColReader::F64 { nulls, .. } => nulls.is_some_and(|b| !b.all_set()),
                KeyColReader::Utf8 { nulls, .. } => nulls.is_some_and(|b| !b.all_set()),
                KeyColReader::Variant { .. } => return None,
            };
            nullable |= tables.iter().any(|t| match &t.keys.key_cols[i] {
                StoredKeyCol::Fixed { values, .. } => values.has_null(),
                StoredKeyCol::Bytes { has_null, .. } => *has_null,
            });
            let (offset, null_bit) = packer.push(width, nullable)?;
            fields.push(FieldBits {
                offset,
                null_bit,
                enc,
            });
        }
        let mut bits = packer.bits;
        Self::promote_narrow_to_u31(&mut fields, &mut bits)?;
        Some(Self { fields, bits })
    }
}

pub fn encode<T: Word>(out: &mut [T], field: FieldBits, reader: &KeyColReader<'_>) {
    #[inline]
    fn column<T: Word>(
        out: &mut [T],
        field: FieldBits,
        valid: Option<&Bitmap>,
        at: impl Fn(usize) -> u128,
    ) {
        if let (Some(bit), Some(valid)) = (field.null_bit, valid) {
            let null = T::shifted(1, bit);
            for (r, key) in out.iter_mut().enumerate() {
                *key |= if valid.is_set(r) {
                    T::shifted(at(r), field.offset)
                } else {
                    null
                };
            }
        } else {
            for (r, key) in out.iter_mut().enumerate() {
                *key |= T::shifted(at(r), field.offset);
            }
        }
    }
    match reader {
        KeyColReader::I32 { values, nulls } => {
            column(out, field, *nulls, |r| values[r].key_bits().into())
        }
        KeyColReader::I64 { values, nulls } => match field.enc {
            IntEnc::U8 | IntEnc::U16 | IntEnc::U31 | IntEnc::Full => {
                column(out, field, *nulls, |r| values[r].key_bits().into())
            }
            IntEnc::I32 => column(out, field, *nulls, |r| (values[r] as i32).key_bits().into()),
        },
        KeyColReader::Boolean { values, nulls } => {
            column(out, field, *nulls, |r| u128::from(values.is_set(r)))
        }
        KeyColReader::F32 { values, nulls } => {
            column(out, field, *nulls, |r| values[r].key_bits().into())
        }
        KeyColReader::F64 { values, nulls } => {
            column(out, field, *nulls, |r| values[r].key_bits().into())
        }
        KeyColReader::Decimal { values, nulls } => {
            column(out, field, *nulls, |r| values[r].key_bits())
        }
        KeyColReader::Integer(flat) => goose_vector::for_each_int_flat!(
            flat,
            |values, nulls| column(out, field, nulls.as_ref(), |r| values[r].key_bits().into()),
            unreachable!("expected integer grouping key"),
        ),
        KeyColReader::Utf8 { views, nulls, .. } => {
            column(out, field, *nulls, |r| u128::from(inline_word(views[r])))
        }
        KeyColReader::Const(v) => {
            let bits = match v {
                ScalarValue::Utf8(s) => Some(u128::from(inline_word(
                    goose_vector::StringView::new_inline(s.as_bytes()),
                ))),
                ScalarValue::Binary(b) => Some(u128::from(inline_word(
                    goose_vector::StringView::new_inline(b),
                ))),
                _ => scalar_key_word(v),
            };
            let lane = match bits {
                Some(bits) => T::shifted(field.payload(bits), field.offset),
                None => T::shifted(1, field.null_bit.expect("nullable constant")),
            };
            for key in out {
                *key |= lane;
            }
        }
        KeyColReader::Variant { .. } => unreachable!(),
    }
}

impl Packed {
    fn append(&mut self, n: usize, readers: &[KeyColReader<'_>]) {
        fn append<T: Word>(
            words: &mut Vec<T>,
            layout: &Layout,
            n: usize,
            readers: &[KeyColReader<'_>],
        ) {
            let start = words.len();
            words.resize(start + n, T::default());
            for (&field, reader) in layout.fields.iter().zip(readers) {
                encode(&mut words[start..], field, reader);
            }
        }
        for_each_words!(&mut self.words, |v| append(v, &self.layout, n, readers));
    }

    pub fn batch_static(
        layout: Layout,
        readers: &[KeyColReader<'_>],
        n: usize,
        scratch: Option<Self>,
    ) -> Self {
        let mut batch = Self::reuse_or_empty(layout, scratch.map(|s| s.words));
        batch.append(n, readers);
        batch
    }

    #[cfg(feature = "test-utils")]
    pub fn batch(
        tables: &[GenericAggTable],
        readers: &[KeyColReader<'_>],
        n: usize,
        scratch: Option<Self>,
    ) -> Option<Self> {
        let layout = Layout::static_fixed(&tables.first()?.keys.key_types);
        Self::prepare(tables, readers, n, scratch, layout, None)
    }

    /// Hash static words directly. Dynamic layouts can widen between batches,
    /// so they must use column hashes even when packing succeeds.
    /// A staged radix partition may already carry those hashes.
    pub(crate) fn prepare(
        tables: &[GenericAggTable],
        readers: &[KeyColReader<'_>],
        n: usize,
        scratch: Option<Self>,
        static_layout: Option<Layout>,
        hash_output: Option<(&[Vector], &mut Vec<u64>)>,
    ) -> Option<Self> {
        if let Some(layout) = static_layout {
            let batch = Self::batch_static(layout, readers, n, scratch);
            if let Some((_, hashes)) = hash_output {
                batch.fill_hashes(hashes);
            }
            return Some(batch);
        }
        if let Some((columns, hashes)) = hash_output {
            hashes.resize(n, 0);
            hash_columns(columns, hashes);
        }
        let types = &tables.first()?.keys.key_types;
        let (fields, words) = scratch
            .map(|s| (s.layout.fields, Some(s.words)))
            .unwrap_or_default();
        let layout = Layout::new(types, readers, tables, fields)?;
        let mut batch = Self::reuse_or_empty(layout, words);
        batch.append(n, readers);
        Some(batch)
    }
}

pub fn fill_static_hashes(types: &[DataType], key_vecs: &[Vector], hashes: &mut Vec<u64>) -> bool {
    let mut scratch = None;
    fill_static_hashes_with_scratch(types, key_vecs, hashes, &mut scratch)
}

pub(crate) fn fill_static_hashes_with_scratch(
    types: &[DataType],
    key_vecs: &[Vector],
    hashes: &mut Vec<u64>,
    scratch: &mut Option<Packed>,
) -> bool {
    let Some(layout) = Layout::static_fixed(types) else {
        return false;
    };
    let n = key_vecs.first().map_or(0, |v| v.len());
    let resolved: Vec<ResolvedKeyVec<'_>> =
        key_vecs.iter().map(ResolvedKeyVec::from_vector).collect();
    let readers: Vec<KeyColReader<'_>> = resolved.iter().map(ResolvedKeyVec::as_reader).collect();
    let batch = Packed::batch_static(layout, &readers, n, scratch.take());
    batch.fill_hashes(hashes);
    *scratch = Some(batch);
    true
}

impl GenericAggTable {
    pub fn probe_batch(
        &mut self,
        batch: Option<&Packed>,
        readers: &[KeyColReader<'_>],
        hashes: &[u64],
        rows: &[usize],
        gids: &mut Vec<u32>,
    ) {
        if !self.keys.row_store.is_empty() {
            probe::batch(self, readers, hashes, rows, gids);
            return;
        }
        let Some(batch) = batch else {
            probe::batch(self, readers, hashes, rows, gids);
            return;
        };
        let mut cache = self
            .keys
            .packed
            .take()
            .filter(|p| p.layout == batch.layout)
            .unwrap_or_else(|| {
                let mut packed = Packed::empty(batch.layout.clone());
                packed.reserve(self.hashes.capacity().max(self.num_groups));
                packed
            });
        // Re-encode existing keys directly when widening the layout. Inline words
        // need no backing slab even if the input batch also carried external views.
        fn refill<T: Word>(
            stored: &mut Vec<T>,
            groups: usize,
            cols: &[StoredKeyCol],
            layout: &Layout,
        ) {
            let start = stored.len();
            stored.resize(groups, T::default());
            for (col, field) in cols.iter().zip(&layout.fields) {
                for (row, key) in (start..groups).zip(&mut stored[start..]) {
                    let value = match col {
                        StoredKeyCol::Fixed { values, .. } => values.word(row),
                        StoredKeyCol::Bytes {
                            views,
                            has_null,
                            nulls,
                            ..
                        } => (!*has_null || nulls[row] == 0)
                            .then(|| u128::from(inline_word(views[row]))),
                    };
                    *key |= match value {
                        Some(bits) => T::shifted(field.payload(bits), field.offset),
                        None => T::shifted(1, field.null_bit.expect("nullable stored key")),
                    };
                }
            }
        }
        if cache.len() < self.num_groups {
            for_each_words!(&mut cache.words, |v| {
                refill(v, self.num_groups, &self.keys.key_cols, &cache.layout)
            });
        }
        for_each_words_pair!(&mut cache.words, &batch.words, |stored, keys| {
            self.probe_words(stored, keys, &batch.layout, hashes, rows, gids)
        });
        self.keys.packed = Some(cache);
    }

    fn probe_words<T: Word>(
        &mut self,
        stored: &mut Vec<T>,
        keys: &[T],
        layout: &Layout,
        hashes: &[u64],
        rows: &[usize],
        gids: &mut Vec<u32>,
    ) {
        let previous = stored.len();
        let mut probe = |r: usize| {
            let h = hashes[r];
            let key = keys[r];
            let gid = match self.probe_key(h, |gid| stored[gid] == key) {
                Ok(gid) => gid,
                Err(slot) => self.insert_missing(slot, h, |_| stored.push(key)),
            };
            gids.push(gid);
        };
        if rows.is_empty() {
            for r in 0..hashes.len() {
                probe(r);
            }
        } else {
            for &r in rows {
                probe(r);
            }
        }
        // Packed equality is complete, so all new groups can be materialized
        // one column at a time after probing without reading the source again.
        let new = &stored[previous..];
        if new.is_empty() {
            return;
        }
        for (i, (&field, column)) in layout
            .fields
            .iter()
            .zip(&mut self.keys.key_cols)
            .enumerate()
        {
            let width = field_width(&layout.fields, layout.bits, i);
            let words = new.iter().map(|&word| {
                if field.null_bit.is_some_and(|bit| word.bit_set(bit)) {
                    return None;
                }
                let mut key = word.extract(field.offset, width);
                if field.enc == IntEnc::I32 {
                    key = u128::from(key as i32 as i64 as u64);
                }
                Some(key)
            });
            match column {
                StoredKeyCol::Fixed {
                    values,
                    signed64,
                    or_bits,
                    i32_ok,
                    ..
                } => {
                    match field.enc {
                        IntEnc::U8 => *or_bits |= 0xFF,
                        IntEnc::U16 => *or_bits |= 0xFFFF,
                        IntEnc::U31 => *or_bits |= (1u64 << 31) - 1,
                        IntEnc::I32 => *or_bits |= 1u64 << 31,
                        IntEnc::Full => {
                            *or_bits = u64::MAX;
                            if *signed64 {
                                *i32_ok = false;
                            }
                        }
                    }
                    values.extend_words(words);
                }
                StoredKeyCol::Bytes {
                    views,
                    nulls,
                    has_null,
                    ..
                } => {
                    views.reserve(words.len());
                    for key in words {
                        crate::operators::hash_agg::table::push_null_flag(
                            nulls,
                            has_null,
                            views.len(),
                            key.is_none(),
                        );
                        views.push(unpack_inline_view3(key.unwrap_or_default() as u32));
                    }
                }
            }
        }
    }
}
