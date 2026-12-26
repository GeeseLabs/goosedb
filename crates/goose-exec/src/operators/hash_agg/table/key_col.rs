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

//! Columnar key readers and zero-copy stored key columns for multi-column hash aggregation.

// ============================================================================
// Multi-Column Zero-Copy Columnar Key Columns
// ============================================================================

pub enum ResolvedKeyVec<'a> {
    Borrowed(&'a FlatVector),
    Owned(FlatVector),
    Const(&'a ScalarValue),
}

impl<'a> ResolvedKeyVec<'a> {
    pub fn from_vector(v: &'a Vector) -> Self {
        match v {
            Vector::Flat(f) => Self::Borrowed(f),
            Vector::Dictionary(_) => Self::Owned(v.to_flat()),
            Vector::Constant(c) => Self::Const(c.value()),
        }
    }

    pub fn as_reader(&self) -> KeyColReader<'_> {
        match self {
            Self::Borrowed(f) => KeyColReader::from_flat(f),
            Self::Owned(f) => KeyColReader::from_flat(f),
            Self::Const(sv) => KeyColReader::Const(sv),
        }
    }
}

/// Dispatch once per column, keeping the key's physical width inside inner loops.
macro_rules! narrow_keys {
    ($flat:expr, |$bits:ident, $valid:ident| $work:expr) => {{
        macro_rules! typed {
            ($values:expr, $nulls:expr, $unsigned:ty) => {{
                let $valid = $nulls.as_ref();
                let $bits = |row: usize| $values[row] as $unsigned as u64;
                $work
            }};
        }
        match $flat {
            FlatVector::Int8 { values, nulls } => typed!(values, nulls, u8),
            FlatVector::UInt8 { values, nulls } => typed!(values, nulls, u8),
            FlatVector::Int16 { values, nulls } => typed!(values, nulls, u16),
            FlatVector::UInt16 { values, nulls } => typed!(values, nulls, u16),
            FlatVector::UInt32 { values, nulls } => typed!(values, nulls, u32),
            FlatVector::UInt64 { values, nulls } => typed!(values, nulls, u64),
            _ => unreachable!("expected narrow or unsigned grouping key"),
        }
    }};
}
pub(crate) use narrow_keys;

use crate::operators::hash_agg::Arc;
use crate::operators::hash_agg::Bitmap;
use crate::operators::hash_agg::ColumnarAccs;
use crate::operators::hash_agg::DataType;
use crate::operators::hash_agg::FlatVector;
use crate::operators::hash_agg::MutableBuffer;
use crate::operators::hash_agg::ScalarValue;
use crate::operators::hash_agg::Vector;
use crate::operators::hash_agg::canonical_f32_bits;
use crate::operators::hash_agg::canonical_f64_bits;
use crate::operators::hash_agg::probe;
use crate::operators::hash_agg::table::AggHashTable;
use crate::operators::hash_agg::table::AlignedBuffer;
use crate::operators::hash_agg::table::BinaryView;
use crate::operators::hash_agg::table::SharedSlabs;
use crate::operators::hash_agg::table::StringArena;
use crate::operators::hash_agg::table::StringBuffer;
use crate::operators::hash_agg::table::StringView;
use crate::operators::hash_agg::table::VariantRef;
use crate::operators::hash_agg::table::VariantSlice;
use crate::operators::hash_agg::table::VariantVectorBuilder;
use crate::operators::hash_agg::table::build_nulls_from_u8;
use crate::operators::hash_agg::table::push_null_flag;
use crate::operators::hash_agg::table::rebase;
use crate::operators::hash_agg::table::store_str_bytes;
use crate::operators::hash_agg::table::store_str_view_with_base;
use crate::operators::hash_agg::table::stored_variant;
use crate::operators::hash_agg::table::stored_view_bytes;

pub(in super::super) fn integer_bits(flat: &FlatVector, row: usize) -> u64 {
    narrow_keys!(flat, |bits, _valid| bits(row))
}

pub(in super::super) fn scalar_integer_bits(value: &ScalarValue) -> u64 {
    match value {
        ScalarValue::Int8(v) => *v as u8 as u64,
        ScalarValue::Int16(v) => *v as u16 as u64,
        ScalarValue::UInt8(v) => (*v).into(),
        ScalarValue::UInt16(v) => (*v).into(),
        ScalarValue::UInt32(v) => (*v).into(),
        ScalarValue::UInt64(v) => *v,
        _ => 0,
    }
}

pub enum KeyColReader<'a> {
    Integer(&'a FlatVector),
    Boolean {
        values: &'a Bitmap,
        nulls: Option<&'a Bitmap>,
    },
    I32 {
        values: &'a [i32],
        nulls: Option<&'a Bitmap>,
    },
    I64 {
        values: &'a [i64],
        nulls: Option<&'a Bitmap>,
    },
    F32 {
        values: &'a [f32],
        nulls: Option<&'a Bitmap>,
    },
    F64 {
        values: &'a [f64],
        nulls: Option<&'a Bitmap>,
    },
    Utf8 {
        views: &'a [StringView],
        buffers: &'a Arc<Vec<StringBuffer>>,
        nulls: Option<&'a Bitmap>,
    },
    Variant {
        slices: &'a [VariantSlice],
        arena: &'a [u8],
        nulls: Option<&'a Bitmap>,
    },
    Decimal {
        values: &'a [i128],
        nulls: Option<&'a Bitmap>,
    },
    Const(&'a ScalarValue),
}

impl<'a> KeyColReader<'a> {
    /// Return the borrowed cell's reader and physical index, including outer dictionary NULLs.
    pub(in super::super) fn cell(column: &'a Vector, row: usize) -> (Self, usize) {
        match column.decoded_row(row) {
            Some(goose_vector::DecodedRow::Flat(f, i)) => (Self::from_flat(f), i),
            Some(goose_vector::DecodedRow::Constant(v)) => (Self::Const(v), 0),
            None => (Self::Const(&ScalarValue::Null(DataType::Null)), 0),
        }
    }

    pub fn from_flat(flat: &'a FlatVector) -> Self {
        match flat {
            FlatVector::Int8 { .. }
            | FlatVector::Int16 { .. }
            | FlatVector::UInt8 { .. }
            | FlatVector::UInt16 { .. }
            | FlatVector::UInt32 { .. }
            | FlatVector::UInt64 { .. } => Self::Integer(flat),
            FlatVector::Decimal128 { values, nulls, .. } => Self::Decimal {
                values: values.as_slice(),
                nulls: nulls.as_ref(),
            },
            FlatVector::Boolean { values, nulls, .. } => Self::Boolean {
                values,
                nulls: nulls.as_ref(),
            },
            FlatVector::Int32 { values, nulls } | FlatVector::Date32 { values, nulls } => {
                Self::I32 {
                    values: values.as_slice(),
                    nulls: nulls.as_ref(),
                }
            }
            FlatVector::Int64 { values, nulls } | FlatVector::TimestampMicros { values, nulls } => {
                Self::I64 {
                    values: values.as_slice(),
                    nulls: nulls.as_ref(),
                }
            }
            FlatVector::Float32 { values, nulls } => Self::F32 {
                values: values.as_slice(),
                nulls: nulls.as_ref(),
            },
            FlatVector::Float64 { values, nulls } => Self::F64 {
                values: values.as_slice(),
                nulls: nulls.as_ref(),
            },
            FlatVector::Utf8 {
                views,
                buffers,
                nulls,
                ..
            } => Self::Utf8 {
                views: views.as_slice(),
                buffers,
                nulls: nulls.as_ref(),
            },
            FlatVector::Binary {
                views,
                buffers,
                nulls,
            } => Self::Utf8 {
                views: BinaryView::byte_views(views),
                buffers,
                nulls: nulls.as_ref(),
            },
            FlatVector::Variant {
                slices,
                arena,
                nulls,
            } => Self::Variant {
                slices: slices.as_slice(),
                arena: arena.as_slice(),
                nulls: nulls.as_ref(),
            },
        }
    }
}

pub enum StoredKeyCol {
    Fixed {
        values: goose_vector::FixedColumnBuilder,
        /// Bitwise OR of all non-null signed 64-bit keys seen so far; branchless
        /// proof of `U8` (`<= 0xFF`), `U16` (`<= 0xFFFF`), or `U31` (`< 2^31`).
        or_bits: u64,
        /// Whether all non-null signed 64-bit keys fit in signed `i32`.
        i32_ok: bool,
        signed64: bool,
        /// Hint set when keys live in `RowTupleStore` before columnar materialization.
        has_null_hint: bool,
    },
    Bytes {
        dt: DataType,
        views: Vec<StringView>,
        arena: StringArena,
        nulls: Vec<u8>,
        has_null: bool,
    },
}

fn scalar_key_word(value: &ScalarValue) -> Option<u128> {
    Some(match value {
        ScalarValue::Null(_) => return None,
        ScalarValue::Boolean(v) => u128::from(*v),
        ScalarValue::Int32(v) | ScalarValue::Date32(v) => u128::from(*v as u32),
        ScalarValue::Int64(v) | ScalarValue::TimestampMicros(v) => u128::from(*v as u64),
        ScalarValue::Float32(v) => u128::from(canonical_f32_bits(*v)),
        ScalarValue::Float64(v) => u128::from(canonical_f64_bits(*v)),
        ScalarValue::Decimal128(v, ..) => *v as u128,
        _ => u128::from(scalar_integer_bits(value)),
    })
}

impl KeyColReader<'_> {
    #[inline(always)]
    pub(in super::super) fn word(&self, row: usize) -> Option<u128> {
        macro_rules! valid {
            ($nulls:expr,$value:expr) => {
                $nulls.is_none_or(|b| b.is_set(row)).then(|| $value)
            };
        }
        match self {
            Self::Integer(flat) => valid!(flat.nulls(), u128::from(integer_bits(flat, row))),
            Self::Boolean { values, nulls } => valid!(nulls, u128::from(values.is_set(row))),
            Self::I32 { values, nulls } => valid!(nulls, u128::from(values[row] as u32)),
            Self::I64 { values, nulls } => valid!(nulls, u128::from(values[row] as u64)),
            Self::F32 { values, nulls } => {
                valid!(nulls, u128::from(canonical_f32_bits(values[row])))
            }
            Self::F64 { values, nulls } => {
                valid!(nulls, u128::from(canonical_f64_bits(values[row])))
            }
            Self::Decimal { values, nulls } => valid!(nulls, values[row] as u128),
            Self::Const(v) => scalar_key_word(v),
            _ => unreachable!("variable-width key has no fixed word"),
        }
    }
}

impl StoredKeyCol {
    pub fn new(dt: &DataType) -> Self {
        if let Some(values) = goose_vector::FixedColumnBuilder::with_capacity(dt, 0) {
            Self::Fixed {
                values,
                or_bits: 0,
                i32_ok: true,
                signed64: matches!(dt, DataType::Int64 | DataType::TimestampMicros),
                has_null_hint: false,
            }
        } else {
            Self::Bytes {
                dt: dt.clone(),
                views: Vec::new(),
                arena: StringArena::default(),
                nulls: Vec::new(),
                has_null: false,
            }
        }
    }

    #[inline]
    pub(super) fn mark_has_null(&mut self) {
        match self {
            Self::Fixed { has_null_hint, .. } => *has_null_hint = true,
            Self::Bytes { has_null, .. } => *has_null = true,
        }
    }

    pub(super) fn reserve(&mut self, extra: usize) {
        match self {
            Self::Fixed { values, .. } => values.reserve(extra),
            Self::Bytes {
                views,
                nulls,
                has_null,
                ..
            } => {
                views.reserve(extra);
                if *has_null {
                    nulls.reserve(extra);
                }
            }
        }
    }

    #[inline]
    pub(super) fn push_word(&mut self, value: Option<u128>) {
        let Self::Fixed {
            values,
            signed64,
            or_bits,
            i32_ok,
            ..
        } = self
        else {
            unreachable!()
        };
        if let Some(v) = value {
            let bits = v as u64;
            *or_bits |= bits;
            if *signed64 && bits >= 1 << 31 {
                let sv = bits as i64;
                *i32_ok &= sv == i64::from(sv as i32);
            }
        }
        values.push(value);
    }
    #[inline(always)]
    pub(in super::super) fn eq_reader(
        &self,
        gid: usize,
        reader: &KeyColReader<'_>,
        row: usize,
    ) -> bool {
        probe::matches(self, reader, gid, row)
    }
    pub(in super::super) fn eq_scalar(&self, gid: usize, sv: &ScalarValue) -> bool {
        match self {
            Self::Fixed { values, .. } => values.word(gid) == scalar_key_word(sv),
            Self::Bytes {
                views,
                arena,
                nulls,
                has_null,
                ..
            } => {
                if *has_null && nulls[gid] != 0 {
                    return sv.is_null();
                }
                match sv {
                    ScalarValue::Utf8(s) => stored_view_bytes(&views[gid], arena) == s.as_bytes(),
                    ScalarValue::Binary(b) => stored_view_bytes(&views[gid], arena) == b,
                    ScalarValue::Variant(v) => stored_variant(&views[gid], arena) == v.as_ref(),
                    _ => false,
                }
            }
        }
    }
    #[inline]
    pub(in super::super) fn push_from_reader(&mut self, reader: &KeyColReader<'_>, row: usize) {
        match self {
            Self::Fixed { .. } => self.push_word(reader.word(row)),
            Self::Bytes {
                views,
                arena,
                nulls,
                has_null,
                ..
            } => {
                let view = match reader {
                    KeyColReader::Utf8 {
                        views: src,
                        buffers,
                        nulls,
                    } => nulls
                        .is_none_or(|b| b.is_set(row))
                        .then(|| store_str_view_with_base(src[row], buffers, None, arena)),
                    KeyColReader::Variant {
                        slices,
                        arena: bytes,
                        nulls,
                    } => nulls
                        .is_none_or(|b| b.is_set(row))
                        .then(|| store_str_bytes(slices[row].as_bytes(bytes), arena)),
                    KeyColReader::Const(v) => match v {
                        ScalarValue::Utf8(s) => Some(store_str_bytes(s.as_bytes(), arena)),
                        ScalarValue::Binary(b) => Some(store_str_bytes(b, arena)),
                        ScalarValue::Variant(v) => Some(store_str_bytes(v.as_bytes(), arena)),
                        _ => None,
                    },
                    _ => unreachable!(),
                };
                push_null_flag(nulls, has_null, views.len(), view.is_none());
                views.push(view.unwrap_or_default());
            }
        }
    }
    #[inline]
    fn eq_with<'a>(
        &'a self,
        gid: usize,
        other: &'a Self,
        o_gid: usize,
        bytes_a: impl FnOnce(&'a StringView, &'a StringArena) -> &'a [u8],
        bytes_b: impl FnOnce(&'a StringView, &'a StringArena) -> &'a [u8],
    ) -> bool {
        match (self, other) {
            (Self::Fixed { values: a, .. }, Self::Fixed { values: b, .. }) => {
                a.word(gid) == b.word(o_gid)
            }
            (
                Self::Bytes {
                    dt,
                    views: va,
                    arena: aa,
                    nulls: na,
                    has_null: ha,
                },
                Self::Bytes {
                    views: vb,
                    arena: ab,
                    nulls: nb,
                    has_null: hb,
                    ..
                },
            ) => {
                let an = *ha && na[gid] != 0;
                let bn = *hb && nb[o_gid] != 0;
                if an || bn {
                    return an == bn;
                }
                if *dt == DataType::Variant {
                    return VariantRef::from_bytes(bytes_a(&va[gid], aa))
                        .expect("stored group key contains valid Variant bytes")
                        == VariantRef::from_bytes(bytes_b(&vb[o_gid], ab))
                            .expect("stored group key contains valid Variant bytes");
                }
                let sa = va[gid];
                let sb = vb[o_gid];
                if sa.len != sb.len || sa.prefix_bytes() != sb.prefix_bytes() {
                    return false;
                }
                if sa.is_inline() {
                    sa.eq_inline(&sb)
                } else {
                    let a = bytes_a(&va[gid], aa);
                    let b = bytes_b(&vb[o_gid], ab);
                    a.as_ptr() == b.as_ptr() || a == b
                }
            }
            _ => false,
        }
    }

    pub(in super::super) fn eq_stored(&self, gid: usize, other: &Self, o_gid: usize) -> bool {
        self.eq_with(gid, other, o_gid, stored_view_bytes, stored_view_bytes)
    }

    /// Compares two stored keys after `prepare_emit()` has moved each side's string arena slabs
    /// into its `StringBuffer` backing vector.
    #[inline]
    pub(in crate::operators) fn eq_emitted(
        &self,
        gid: usize,
        self_bufs: &[StringBuffer],
        other: &Self,
        o_gid: usize,
        other_bufs: &[StringBuffer],
    ) -> bool {
        self.eq_with(
            gid,
            other,
            o_gid,
            |v, _| v.as_bytes(self_bufs),
            |v, _| v.as_bytes(other_bufs),
        )
    }

    pub(super) fn push_from_stored(&mut self, other: &Self, o_gid: usize, base: u32) {
        match (self, other) {
            (dest @ Self::Fixed { .. }, Self::Fixed { values, .. }) => {
                dest.push_word(values.word(o_gid))
            }
            (
                Self::Bytes {
                    views: va,
                    nulls: na,
                    has_null: ha,
                    ..
                },
                Self::Bytes {
                    views: vb,
                    nulls: nb,
                    has_null: hb,
                    ..
                },
            ) => {
                push_null_flag(na, ha, va.len(), *hb && nb[o_gid] != 0);
                va.push(rebase(vb[o_gid], base));
            }
            _ => unreachable!(),
        }
    }

    pub(in crate::operators) fn has_nulls(&self) -> bool {
        match self {
            Self::Fixed {
                values,
                has_null_hint,
                ..
            } => values.has_null() || *has_null_hint,
            Self::Bytes { has_null, .. } => *has_null,
        }
    }

    #[inline]
    pub(in crate::operators) fn is_null(&self, gid: usize) -> bool {
        match self {
            Self::Fixed { values, .. } => {
                let (raw, valid) = values.view();
                matches!(raw, goose_vector::FixedColumnRef::Null)
                    || valid.is_some_and(|bm| !bm.is_set(gid))
            }
            Self::Bytes {
                nulls, has_null, ..
            } => *has_null && nulls[gid] != 0,
        }
    }

    pub fn emit_slice(
        &self,
        start: usize,
        len: usize,
        backing: &Arc<Vec<StringBuffer>>,
    ) -> exn::Result<Vector, crate::error::ExecError> {
        let end = start + len;
        let nulls_for = |n: &[u8], has_null| {
            if has_null {
                build_nulls_from_u8(&n[start..end], true)
            } else {
                None
            }
        };
        Ok(match self {
            Self::Fixed { values, .. } => values.slice(start, len),
            Self::Bytes {
                dt,
                views,
                arena,
                nulls,
                has_null,
                ..
            } => {
                debug_assert!(arena.tail.is_empty() && arena.buffers.is_empty());
                let nulls = nulls_for(nulls, *has_null);
                let buffers = Arc::clone(backing);
                let slice = &views[start..end];
                if *dt == DataType::Variant {
                    let mut builder = VariantVectorBuilder::with_capacity(len);
                    for (row, view) in slice.iter().enumerate() {
                        if nulls.as_ref().is_some_and(|b| !b.is_set(row)) {
                            builder.append_null();
                        } else {
                            builder
                                .try_append_variant_bytes(view.as_bytes(&buffers))
                                .map_err(crate::error::ExecError::from_vector)?;
                        }
                    }
                    Vector::Flat(
                        builder
                            .try_finish()
                            .map_err(crate::error::ExecError::from_vector)?,
                    )
                } else if *dt == DataType::Binary {
                    let mut views = MutableBuffer::with_capacity(len);
                    for &view in slice {
                        views.push(BinaryView(view));
                    }
                    Vector::Flat(FlatVector::Binary {
                        views: views.freeze(),
                        buffers,
                        nulls,
                    })
                } else {
                    Vector::Flat(FlatVector::Utf8 {
                        views: AlignedBuffer::from_slice(slice),
                        buffers,
                        nulls,
                        is_ascii: false,
                    })
                }
            }
        })
    }
}

// ============================================================================
// Monomorphized Generic AggHashTable<K: GroupKeyStore>
// ============================================================================

pub trait GroupKeyStore: Send + Sync + Sized {
    type Config: Clone + Send + Sync;
    type EmitBacking;
    type MergeCtx;

    // Variable-width and composite keys cache their full hash. Integral keys can
    // reconstruct it from the stored value when merging or resizing the table.
    const CACHE_HASH: bool = true;
    const TAG_SLOTS: bool = false;
    /// Derive the probe start and slot tag from `slot_hash`, so keys sharing
    /// exchange-bucket low bits or radix-partition high bits still spread out.
    const MIX_SLOTS: bool = true;
    /// Verify a hash match while counting new groups before a slot replacement.
    fn equals_input(&self, group: usize, columns: &[Vector], row: usize) -> bool;
    fn static_packed_layout(&self) -> Option<super::packed::Layout> {
        None
    }
    const SEPARATE_NULL: bool = false;
    fn hash_at(&self, hashes: &[u64], group: usize) -> u64 {
        hashes[group]
    }

    fn new_store(cfg: &Self::Config) -> Self;
    fn config(&self) -> Self::Config;
    fn reserve(&mut self, extra: usize);
    fn null_group(&self) -> Option<u32> {
        None
    }
    fn find_or_insert_null(
        &mut self,
        _num_groups: &mut usize,
        _hashes: &mut Vec<u64>,
        _accs: &mut ColumnarAccs,
    ) -> u32 {
        unreachable!("null_group not used for this GroupKeyStore")
    }
    fn prepare_merge(
        &mut self,
        other: &mut Self,
        self_groups: usize,
        other_groups: usize,
    ) -> Self::MergeCtx;
    fn prepare_split_targets(
        &mut self,
        targets: &mut [AggHashTable<Self>],
        self_groups: usize,
    ) -> Vec<Self::MergeCtx>;
    fn eq_stored(&self, gid: usize, other: &Self, o_gid: usize, ctx: &Self::MergeCtx) -> bool;
    fn push_from_stored(&mut self, other: &Self, o_gid: usize, ctx: &Self::MergeCtx);
    fn finish_merge(&mut self, before: usize, after: usize, other: &Self, ctx: Self::MergeCtx);
    fn prepare_emit(&mut self) -> Self::EmitBacking;
    fn emit_keys(
        &self,
        start: usize,
        len: usize,
        backing: &Self::EmitBacking,
    ) -> exn::Result<Vec<Vector>, crate::error::ExecError>;
    fn emit_slice_direct(&mut self, _total: usize) -> Option<Arc<Vec<StringBuffer>>> {
        None
    }
    fn emit_keys_direct(
        &self,
        _start: usize,
        _len: usize,
        _backing: &Arc<Vec<StringBuffer>>,
    ) -> exn::Result<Vec<Vector>, crate::error::ExecError> {
        unreachable!("emit_keys_direct only called when emit_slice_direct returns Some")
    }
    fn allocated_key_bytes(&self, slabs: &mut SharedSlabs) -> usize;
}
