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

pub mod flat;
pub mod string_view;

use std::sync::Arc;

pub use flat::FlatVector;
pub(crate) use flat::take_aligned;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::VariantBuilder;
use goose_ir::VariantRef;
use goose_ir::hash::TableMap;
pub use string_view::BinaryView;
pub use string_view::BinaryViewBuilder;
pub use string_view::StringBuffer;
pub use string_view::StringView;
pub use string_view::StringViewBuilder;
use string_view::checked_vector_u32;

use crate::VectorError;
use crate::bitmap::Bitmap;
use crate::bitmap::MutableBitmap;
use crate::bitmap::combine_nulls;
use crate::buffer::AlignedBuffer;
use crate::buffer::MutableBuffer;

/// 8-byte `(offset, len)` pointer into a flat `Variant` binary arena.
#[repr(C)]
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct VariantSlice {
    pub offset: u32,
    pub len: u32,
}

impl VariantSlice {
    #[inline]
    pub fn as_bytes<'a>(&self, arena: &'a [u8]) -> &'a [u8] {
        let start = self.offset as usize;
        let end = start + self.len as usize;
        &arena[start..end]
    }

    #[inline]
    pub fn as_variant<'a>(&self, arena: &'a [u8]) -> VariantRef<'a> {
        VariantRef::from_bytes(self.as_bytes(arena))
            .expect("VariantSlice bytes must be valid Variant binary")
    }
}

/// Columnar arena builder for `FlatVector::Variant`.
pub struct VariantVectorBuilder {
    slices: MutableBuffer<VariantSlice>,
    arena: Vec<u8>,
    scratch: Option<crate::eval_memory::EvalScratchGuard>,
    row: crate::eval_memory::EvalScratchGuard,
    null_error: Option<exn::Exn<VectorError>>,
    nulls: MutableBitmap,
    has_nulls: bool,
}

impl VariantVectorBuilder {
    pub fn allocated_bytes(&self) -> usize {
        self.slices.capacity() * std::mem::size_of::<VariantSlice>()
            + self.nulls.allocated_bytes()
            + self.arena.capacity()
    }

    pub fn with_capacity(num_items: usize) -> Self {
        Self::with_capacity_and_bytes(num_items, num_items.saturating_mul(16))
    }

    pub fn try_with_capacity(num_items: usize) -> exn::Result<Self, VectorError> {
        if !crate::eval_memory::is_active() {
            return Ok(Self::with_capacity(num_items));
        }
        crate::eval_memory::try_reserve_eval_bytes(
            num_items
                .saturating_mul(size_of::<VariantSlice>())
                .saturating_add(num_items.div_ceil(64) * 8),
        )?;
        let mut builder = Self::with_capacity_and_bytes(num_items, 0);
        builder.scratch = Some(Default::default());
        Ok(builder)
    }

    pub fn with_capacity_and_bytes(num_items: usize, arena_bytes: usize) -> Self {
        Self {
            slices: MutableBuffer::with_capacity(num_items),
            arena: Vec::with_capacity(arena_bytes),
            scratch: None,
            row: Default::default(),
            null_error: None,
            nulls: MutableBitmap::with_capacity(num_items),
            has_nulls: false,
        }
    }

    /// Admit reusable row workspace before populating a VariantBuilder. Allow
    /// for geometric payload growth, container entries and object sorting.
    pub fn try_reserve_row(
        &mut self,
        payload: usize,
        entries: usize,
    ) -> exn::Result<(), VectorError> {
        if self.scratch.is_some() {
            self.row
                .try_reserve_total(Self::row_workspace(payload, entries))?;
        }
        Ok(())
    }

    pub fn row_workspace(payload: usize, entries: usize) -> usize {
        payload
            .saturating_mul(4)
            .saturating_add(entries.saturating_mul(128))
            .saturating_add(256)
    }

    pub fn try_append_variant_bytes(&mut self, bytes: &[u8]) -> exn::Result<(), VectorError> {
        let offset = checked_vector_u32(self.arena.len(), "Variant arena")?;
        let len = checked_vector_u32(bytes.len(), "Variant payload")?;
        offset
            .checked_add(len)
            .ok_or_else(|| VectorError::overflow("Variant arena exceeds 32-bit size limit"))?;
        if let Some(guard) = &mut self.scratch {
            let needed = self.arena.len() + bytes.len();
            if needed > self.arena.capacity() {
                let target = needed.max(self.arena.capacity().saturating_mul(2));
                guard.try_reserve_total(target)?;
                self.arena
                    .try_reserve_exact(target - self.arena.len())
                    .map_err(|_| VectorError::overflow("Could not reserve Variant arena"))?;
            }
        } else {
            self.arena
                .try_reserve(bytes.len())
                .map_err(|_| VectorError::overflow("Could not reserve Variant arena"))?;
        }
        self.try_reserve_slot()?;
        self.arena.extend_from_slice(bytes);
        self.slices.push(VariantSlice { offset, len });
        self.nulls.push(true);
        Ok(())
    }

    pub fn try_append_variant(&mut self, value: VariantRef<'_>) -> exn::Result<(), VectorError> {
        self.try_reserve_row(value.encoded_size_upper_bound(), 1)?;
        let mut builder = VariantBuilder::new();
        builder.add_value(value).map_err(VectorError::from)?;
        self.try_append_builder(&mut builder)
    }

    pub fn try_append_value(
        &mut self,
        value: &goose_ir::VariantValue,
    ) -> exn::Result<(), VectorError> {
        self.try_append_variant_bytes(value.as_bytes())
    }

    /// Finalizes a reusable builder directly into the vector arena.
    pub fn try_append_builder(
        &mut self,
        builder: &mut VariantBuilder,
    ) -> exn::Result<(), VectorError> {
        let offset = checked_vector_u32(self.arena.len(), "Variant arena")?;
        if self.scratch.is_some() {
            // Admit a single finalized row before growing the shared arena.
            self.row.try_reserve_total(
                builder
                    .allocated_bytes()
                    .saturating_mul(2)
                    .saturating_add(8),
            )?;
            let bytes = builder.finish_into_vec().map_err(VectorError::from)?;
            return self.try_append_variant_bytes(&bytes);
        }
        let initial = self.arena.len();
        let result = builder
            .finish_append_to(&mut self.arena)
            .map_err(|error| exn::Exn::new(VectorError::from(error)))
            .and_then(|written| {
                let len = checked_vector_u32(written, "Variant payload")?;
                offset.checked_add(len).ok_or_else(|| {
                    VectorError::overflow("Variant arena exceeds 32-bit size limit")
                })?;
                Ok(len)
            });
        let len = match result {
            Ok(len) => len,
            Err(error) => {
                self.arena.truncate(initial);
                return Err(error);
            }
        };
        self.slices.push(VariantSlice { offset, len });
        self.nulls.push(true);
        Ok(())
    }

    fn try_reserve_slot(&self) -> exn::Result<(), VectorError> {
        if self.scratch.is_some() {
            crate::eval_memory::try_reserve_eval_bytes(
                self.slices
                    .push_growth_bytes()
                    .saturating_add(self.nulls.push_growth_bytes()),
            )?;
        }
        Ok(())
    }

    #[inline]
    pub fn append_null(&mut self) {
        // Preserve the infallible append API and surface failed admission at try_finish.
        if self.null_error.is_some() {
            return;
        }
        if let Err(err) = self.try_reserve_slot() {
            self.null_error = Some(err);
            return;
        }
        self.has_nulls = true;
        self.slices.push(VariantSlice::default());
        self.nulls.push(false);
    }

    pub fn truncate(&mut self, len: usize) {
        if len >= self.slices.len() {
            return;
        }
        // Empty slices represent SQL NULL and carry no arena offset.
        if let Some(first) = self.slices.as_slice()[len..].iter().find(|s| s.len != 0) {
            self.arena.truncate(first.offset as usize);
        }
        self.slices.resize(len, VariantSlice::default());
        self.nulls.truncate(len);
    }

    pub fn try_finish(self) -> exn::Result<FlatVector, VectorError> {
        if let Some(err) = self.null_error {
            return Err(err);
        }
        // The temporary Vec stays charged until its aligned copy is complete.
        crate::eval_memory::try_reserve_eval_bytes(self.arena.len())?;
        Ok(self.finish())
    }

    pub fn finish(self) -> FlatVector {
        assert!(self.null_error.is_none(), "Variant null allocation failed");
        let nulls = if self.has_nulls {
            Some(self.nulls.freeze())
        } else {
            None
        };
        FlatVector::Variant {
            slices: self.slices.freeze(),
            arena: AlignedBuffer::from_slice(&self.arena),
            nulls,
        }
    }
}

#[derive(Clone, Debug)]
enum ConstantValue {
    Inline(ScalarValue),
    Shared(Arc<ScalarValue>),
}

impl ConstantValue {
    #[inline]
    fn new(value: ScalarValue) -> Self {
        if value.data_type().is_variable_width() && !value.is_null() {
            Self::Shared(Arc::new(value))
        } else {
            Self::Inline(value)
        }
    }

    #[inline]
    fn as_scalar(&self) -> &ScalarValue {
        match self {
            Self::Inline(v) => v,
            Self::Shared(v) => v.as_ref(),
        }
    }

    #[inline]
    fn into_scalar(self) -> ScalarValue {
        match self {
            Self::Inline(v) => v,
            Self::Shared(v) => Arc::try_unwrap(v).unwrap_or_else(|a| (*a).clone()),
        }
    }

    #[inline]
    fn is_exclusively_owned(&self) -> bool {
        match self {
            Self::Inline(_) => true,
            Self::Shared(v) => Arc::strong_count(v) == 1,
        }
    }
}

#[derive(Clone, Debug)]
pub struct ConstantVector {
    storage: ConstantValue,
    pub len: usize,
}

impl ConstantVector {
    #[inline]
    pub fn new(value: ScalarValue, len: usize) -> Self {
        Self {
            storage: ConstantValue::new(value),
            len,
        }
    }

    #[inline]
    pub fn value(&self) -> &ScalarValue {
        self.storage.as_scalar()
    }

    #[inline]
    pub fn into_value(self) -> ScalarValue {
        self.storage.into_scalar()
    }

    /// Return a constant vector with the same value (O(1) zero-copy for variable-width payloads)
    /// and a new logical length.
    #[inline]
    pub fn with_len(&self, len: usize) -> Self {
        Self {
            storage: self.storage.clone(),
            len,
        }
    }

    /// Returns true when both variable-width constants share the same underlying `Arc`.
    #[inline]
    pub fn shares_storage(&self, other: &Self) -> bool {
        match (&self.storage, &other.storage) {
            (ConstantValue::Shared(a), ConstantValue::Shared(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }

    /// Returns true when both constants have the exact same logical type and bit-identical value
    /// (preserving `-0.0` vs `+0.0` and distinct `NaN` payloads on floating-point values).
    #[inline]
    pub fn same_value(&self, other: &Self) -> bool {
        match (self.value(), other.value()) {
            (ScalarValue::Float32(a), ScalarValue::Float32(b)) => a.to_bits() == b.to_bits(),
            (ScalarValue::Float64(a), ScalarValue::Float64(b)) => a.to_bits() == b.to_bits(),
            (ScalarValue::Decimal128(a, pa, sa), ScalarValue::Decimal128(b, pb, sb)) => {
                a == b && pa == pb && sa == sb
            }
            (ScalarValue::Variant(a), ScalarValue::Variant(b)) => a.as_bytes() == b.as_bytes(),
            (a, b) => a == b,
        }
    }
}

/// Single-layer dictionary encoding: `values` is statically guaranteed to be a `FlatVector`
/// (nested dictionaries and dictionary-over-constant are unrepresentable at compile time).
#[derive(Clone, Debug)]
pub struct DictionaryVector {
    pub indices: AlignedBuffer<u32>,
    pub values: Arc<FlatVector>,
    pub nulls: Option<Bitmap>,
}

/// A non-null row decoded past any single-layer dictionary encoding.
#[derive(Clone, Copy, Debug)]
pub enum DecodedRow<'a> {
    Flat(&'a FlatVector, usize),
    Constant(&'a ScalarValue),
}

impl DictionaryVector {
    /// Return the valid output lanes and the codes referenced by those lanes.
    pub fn active_codes(&self, active: Option<&Bitmap>) -> (Option<Bitmap>, Bitmap) {
        let valid = combine_nulls(self.nulls.as_ref(), active);
        let mut used = MutableBitmap::new_all_unset(self.values.len());
        for (row, &code) in self.indices.as_slice().iter().enumerate() {
            if valid.as_ref().is_none_or(|mask| mask.is_set(row)) {
                used.set(code as usize);
            }
        }
        (valid, used.freeze())
    }
}

#[cfg(debug_assertions)]
thread_local! {
    static DICTIONARY_FLATTENS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn dictionary_flatten_count() -> usize {
    DICTIONARY_FLATTENS.get()
}

#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn reset_dictionary_flatten_count() {
    DICTIONARY_FLATTENS.set(0);
}

/// Exact shallow-clone identity of a non-constant [`Vector`] slice.
///
/// Two vectors with the same `Some(VectorIdentity)` point to the same underlying column slice
/// and validity bitmap (even when stored inside a shared `GooseFrame` slab).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct VectorIdentity(u8, usize, usize, usize, usize, usize);

/// Column vector with flat, constant, or dictionary encoding.
#[derive(Clone, Debug)]
pub enum Vector {
    Flat(FlatVector),
    Constant(ConstantVector),
    Dictionary(DictionaryVector),
}

impl Vector {
    /// Return the broadcast scalar if this vector is a `Constant`.
    #[inline]
    pub fn broadcast_value(&self) -> Option<&ScalarValue> {
        match self {
            Self::Constant(c) => Some(c.value()),
            _ => None,
        }
    }

    /// Resolve single-layer dictionary index and validity without materializing the column.
    /// A non-null row points directly into a `FlatVector` or `ScalarValue` constant.
    #[inline]
    pub fn decoded_row(&self, row: usize) -> Option<DecodedRow<'_>> {
        match self {
            Vector::Flat(f) => (!f.is_null(row)).then_some(DecodedRow::Flat(f, row)),
            Vector::Constant(c) => {
                (!c.value().is_null()).then_some(DecodedRow::Constant(c.value()))
            }
            Vector::Dictionary(d) => {
                if d.nulls.as_ref().is_some_and(|n| !n.is_set(row)) {
                    return None;
                }
                let idx = d.indices[row] as usize;
                (!d.values.is_null(idx)).then_some(DecodedRow::Flat(&d.values, idx))
            }
        }
    }

    /// Borrows a Variant value, returning `None` for SQL NULL or a non-Variant vector.
    pub fn variant_at(&self, row: usize) -> Option<VariantRef<'_>> {
        match self.decoded_row(row)? {
            DecodedRow::Constant(ScalarValue::Variant(v)) => Some(v.as_ref()),
            DecodedRow::Flat(FlatVector::Variant { slices, arena, .. }, i) => {
                Some(slices[i].as_variant(arena.as_slice()))
            }
            _ => None,
        }
    }

    /// Wrap evaluated dictionary entry values back into a single-layer `Vector`.
    ///
    /// - `Vector::Flat(f)` becomes a single-layer `DictionaryVector` over `Arc::new(f)`.
    /// - `Vector::Constant(c)` collapses to a `Constant` (or 1-entry masked `DictionaryVector`).
    /// - `Vector::Dictionary(inner)` composes indices and nulls into a single-layer
    ///   `DictionaryVector` pointing directly at `inner.values`.
    pub fn from_dictionary(
        indices: AlignedBuffer<u32>,
        values: Vector,
        nulls: Option<Bitmap>,
    ) -> exn::Result<Self, VectorError> {
        let len = indices.len();
        if nulls.as_ref().is_some_and(|mask| mask.len() != len) {
            exn::bail!(VectorError::data_corruption(
                "Dictionary mask length mismatch"
            ));
        }
        if !matches!(values, Self::Dictionary(_)) {
            let domain = values.len();
            for (row, &index) in indices.iter().enumerate() {
                if index as usize >= domain && nulls.as_ref().is_none_or(|mask| mask.is_set(row)) {
                    exn::bail!(VectorError::data_corruption(
                        "Dictionary index exceeds value count"
                    ));
                }
            }
        }
        match values {
            Vector::Flat(flat) => Ok(Self::Dictionary(DictionaryVector {
                indices,
                values: Arc::new(flat),
                nulls,
            })),
            Vector::Constant(c) => {
                if c.value().is_null() {
                    return Ok(Self::new_null(c.value().data_type(), len));
                }
                let resized = Self::Constant(c.with_len(len));
                if let Some(mask) = nulls {
                    resized.with_active_rows(Some(&mask))
                } else {
                    Ok(resized)
                }
            }
            Vector::Dictionary(inner) => {
                let inner_len = inner.indices.len();
                let mut composed = MutableBuffer::<u32>::with_capacity(len);
                let mut out_nulls = (nulls.is_some() || inner.nulls.is_some())
                    .then(|| MutableBitmap::with_capacity(len));
                let mut has_null = false;
                for (row, &outer_idx) in indices.as_slice().iter().enumerate() {
                    let outer_valid = nulls.as_ref().is_none_or(|n| n.is_set(row));
                    if !outer_valid {
                        composed.push(0);
                        if let Some(bm) = &mut out_nulls {
                            bm.push(false);
                        }
                        has_null = true;
                        continue;
                    }
                    let i = outer_idx as usize;
                    if i >= inner_len {
                        exn::bail!(VectorError::data_corruption(
                            "Dictionary index out of bounds during composition"
                        ));
                    }
                    let inner_valid = inner.nulls.as_ref().is_none_or(|n| n.is_set(i));
                    if !inner_valid {
                        composed.push(0);
                        if let Some(bm) = &mut out_nulls {
                            bm.push(false);
                        }
                        has_null = true;
                    } else {
                        composed.push(inner.indices[i]);
                        if let Some(bm) = &mut out_nulls {
                            bm.push(true);
                        }
                    }
                }
                Ok(Self::Dictionary(DictionaryVector {
                    indices: composed.freeze(),
                    values: inner.values,
                    nulls: out_nulls.and_then(|bm| has_null.then(|| bm.freeze())),
                }))
            }
        }
    }

    /// Visits the backing allocations retained by this vector.
    pub fn visit_allocations(&self, visit: &mut impl FnMut(usize, usize)) {
        self.visit_backing::<false>(visit);
    }

    /// Visits the backing allocations retained by this vector, reporting whether each
    /// allocation is exclusively owned (`Arc::strong_count == 1` along its ownership chain).
    pub fn visit_allocations_classified(&self, visit: &mut impl FnMut(usize, usize, bool)) {
        self.visit_backing_classified(true, visit);
    }

    pub(crate) fn visit_backing_classified(
        &self,
        parent_exclusive: bool,
        visit: &mut impl FnMut(usize, usize, bool),
    ) {
        match self {
            Vector::Constant(c) => {
                let exclusive = parent_exclusive && c.storage.is_exclusively_owned();
                match c.value() {
                    ScalarValue::Utf8(s) => {
                        if s.capacity() > 0 {
                            visit(s.as_ptr() as usize, s.capacity(), exclusive);
                        }
                    }
                    ScalarValue::Binary(b) => {
                        if b.capacity() > 0 {
                            visit(b.as_ptr() as usize, b.capacity(), exclusive);
                        }
                    }
                    ScalarValue::Variant(v) => {
                        let b = v.as_bytes();
                        if !b.is_empty() {
                            visit(b.as_ptr() as usize, b.len(), false);
                        }
                    }
                    _ => {}
                }
            }
            Vector::Dictionary(d) => {
                d.indices.visit_backing_classified(parent_exclusive, visit);
                if let Some(n) = &d.nulls {
                    n.visit_backing_classified(parent_exclusive, visit);
                }
                let values_exclusive = parent_exclusive && Arc::strong_count(&d.values) == 1;
                d.values.visit_backing_classified(values_exclusive, visit);
            }
            Vector::Flat(f) => f.visit_backing_classified(parent_exclusive, visit),
        }
    }

    pub(crate) fn visit_backing<const EXCLUSIVE: bool>(
        &self,
        visit: &mut impl FnMut(usize, usize),
    ) {
        match self {
            Vector::Constant(c) => {
                if !EXCLUSIVE || c.storage.is_exclusively_owned() {
                    match c.value() {
                        ScalarValue::Utf8(s) => {
                            if s.capacity() > 0 {
                                visit(s.as_ptr() as usize, s.capacity());
                            }
                        }
                        ScalarValue::Binary(b) => {
                            if b.capacity() > 0 {
                                visit(b.as_ptr() as usize, b.capacity());
                            }
                        }
                        ScalarValue::Variant(v) if !EXCLUSIVE => {
                            let b = v.as_bytes();
                            if !b.is_empty() {
                                visit(b.as_ptr() as usize, b.len());
                            }
                        }
                        _ => {}
                    }
                }
            }
            Vector::Dictionary(d) => {
                d.indices.visit_backing::<EXCLUSIVE>(visit);
                if let Some(n) = &d.nulls {
                    n.visit_backing::<EXCLUSIVE>(visit);
                }
                if !EXCLUSIVE || Arc::strong_count(&d.values) == 1 {
                    d.values.visit_backing::<EXCLUSIVE>(visit);
                }
            }
            Vector::Flat(f) => f.visit_backing::<EXCLUSIVE>(visit),
        }
    }

    /// Size of all logical values after decoding, excluding unused backing storage.
    pub fn decoded_bytes(&self) -> usize {
        self.decoded_bytes_for(0..self.len(), None, self.len())
    }

    pub fn decoded_bytes_for(
        &self,
        range: std::ops::Range<usize>,
        selection: Option<&crate::bitmap::SelectivityVector>,
        rows: usize,
    ) -> usize {
        let validity = if self.may_have_nulls() {
            rows.div_ceil(8)
        } else {
            0
        };
        let dt = self.data_type();
        let data = match dt {
            goose_ir::DataType::Boolean => rows.div_ceil(8),
            goose_ir::DataType::Null => 0,
            goose_ir::DataType::Utf8 | goose_ir::DataType::Binary | goose_ir::DataType::Variant => {
                let descriptor = if dt != goose_ir::DataType::Variant {
                    16
                } else {
                    8
                };
                rows * descriptor + self.payload_bytes_for(range, selection, rows)
            }
            _ => rows * dt.nominal_byte_width(),
        };
        data + validity
    }

    // An out-of-line value must fit in a single payload buffer. Views, indices
    // and validity bitmaps do not contribute to the length of a value.
    fn may_have_payload_over(&self, limit: usize) -> bool {
        match self {
            Self::Flat(FlatVector::Utf8 { buffers, .. } | FlatVector::Binary { buffers, .. }) => {
                buffers.iter().any(|buf| buf.as_slice().len() > limit)
            }
            Self::Flat(FlatVector::Variant { arena, .. }) => arena.len() > limit,
            Self::Dictionary(d) => d.values.may_have_payload_over(limit),
            Self::Constant(_) => self.out_of_line_bytes(0) > limit,
            _ => false,
        }
    }

    pub(crate) fn payload_bytes_for(
        &self,
        range: std::ops::Range<usize>,
        selection: Option<&crate::SelectivityVector>,
        rows: usize,
    ) -> usize {
        if matches!(self, Self::Constant(_)) {
            return self.out_of_line_bytes(0).saturating_mul(rows);
        }
        if !self.may_have_payload_over(0) {
            return 0;
        }
        let eff_selection = selection.filter(|sel| !sel.is_all_selected());
        if eff_selection.is_none() {
            match self {
                Self::Flat(FlatVector::Utf8 {
                    views, nulls: None, ..
                }) => {
                    return views.as_slice()[range].iter().fold(0usize, |acc, v| {
                        let n = if v.is_inline() { 0 } else { v.len as usize };
                        acc.saturating_add(n)
                    });
                }
                Self::Flat(FlatVector::Utf8 {
                    views,
                    nulls: Some(bm),
                    ..
                }) => {
                    let slice = &views.as_slice()[range.clone()];
                    let valid = bm.slice(range.start, range.len());
                    let mut total = 0usize;
                    for w in 0..valid.num_words() {
                        let mut bits = valid.get_word(w);
                        if bits == 0 {
                            continue;
                        }
                        let base = w * 64;
                        if bits == u64::MAX {
                            for v in &slice[base..base + 64] {
                                let n = if v.is_inline() { 0 } else { v.len as usize };
                                total = total.saturating_add(n);
                            }
                        } else {
                            while bits != 0 {
                                let tz = bits.trailing_zeros() as usize;
                                bits &= bits - 1;
                                let v = &slice[base + tz];
                                let n = if v.is_inline() { 0 } else { v.len as usize };
                                total = total.saturating_add(n);
                            }
                        }
                    }
                    return total;
                }
                Self::Flat(FlatVector::Binary {
                    views, nulls: None, ..
                }) => {
                    return views.as_slice()[range].iter().fold(0usize, |acc, v| {
                        let n = if v.0.is_inline() { 0 } else { v.0.len as usize };
                        acc.saturating_add(n)
                    });
                }
                Self::Flat(FlatVector::Variant {
                    slices,
                    nulls: None,
                    ..
                }) => {
                    return slices.as_slice()[range]
                        .iter()
                        .fold(0usize, |acc, s| acc.saturating_add(s.len as usize));
                }
                Self::Dictionary(d) if d.nulls.is_none() => {
                    if let FlatVector::Utf8 {
                        views, nulls: None, ..
                    } = d.values.as_ref()
                    {
                        let vs = views.as_slice();
                        return d.indices.as_slice()[range]
                            .iter()
                            .fold(0usize, |acc, &idx| {
                                let v = &vs[idx as usize];
                                let n = if v.is_inline() { 0 } else { v.len as usize };
                                acc.saturating_add(n)
                            });
                    }
                }
                _ => {}
            }
        } else if let Some(sel) = eff_selection
            && range.len() == self.len()
        {
            match self {
                Self::Flat(FlatVector::Utf8 {
                    views, nulls: None, ..
                }) => {
                    let vs = views.as_slice();
                    let mut total = 0usize;
                    for row in sel.iter_selected() {
                        let v = &vs[row];
                        let n = if v.is_inline() { 0 } else { v.len as usize };
                        total = total.saturating_add(n);
                    }
                    return total;
                }
                Self::Dictionary(d) if d.nulls.is_none() => {
                    if let FlatVector::Utf8 {
                        views, nulls: None, ..
                    } = d.values.as_ref()
                    {
                        let vs = views.as_slice();
                        let idx_slice = d.indices.as_slice();
                        let mut total = 0usize;
                        for row in sel.iter_selected() {
                            let v = &vs[idx_slice[row] as usize];
                            let n = if v.is_inline() { 0 } else { v.len as usize };
                            total = total.saturating_add(n);
                        }
                        return total;
                    }
                }
                _ => {}
            }
        }
        let add = |bytes: usize, row| bytes.saturating_add(self.out_of_line_bytes(row));
        match eff_selection {
            Some(sel) if range.len() == self.len() => sel.iter_selected().fold(0, add),
            Some(sel) => sel
                .iter_selected()
                .filter(|i| range.contains(i))
                .fold(0, add),
            None => range.fold(0, add),
        }
    }

    /// Finds an active variable-width value that individually exceeds a byte limit.
    /// A view cannot span allocations, so a small backing store needs no row scan.
    pub fn oversized_payload(
        &self,
        limit: usize,
        active: Option<&crate::SelectivityVector>,
    ) -> exn::Result<Option<usize>, VectorError> {
        if active.is_some_and(|rows| rows.len() != self.len()) {
            exn::bail!(VectorError::internal("Selection and value lengths differ"));
        }
        if !self.may_have_payload_over(limit) {
            return Ok(None);
        }
        let all = crate::SelectivityVector::all(self.len());
        Ok(active
            .unwrap_or(&all)
            .iter_selected()
            .map(|r| self.out_of_line_bytes(r))
            .find(|&n| n > limit))
    }

    pub(crate) fn out_of_line_bytes(&self, i: usize) -> usize {
        if self.is_null(i) {
            return 0;
        }
        match self {
            Vector::Flat(FlatVector::Utf8 { views, .. }) => {
                let view = &views[i];
                if view.is_inline() {
                    0
                } else {
                    view.len as usize
                }
            }
            Vector::Flat(FlatVector::Binary { views, .. }) => {
                let view = &views[i].0;
                if view.is_inline() {
                    0
                } else {
                    view.len as usize
                }
            }
            Vector::Flat(FlatVector::Variant { slices, .. }) => slices[i].len as usize,
            Vector::Dictionary(d) => d.values.out_of_line_bytes(d.indices[i] as usize),
            Vector::Constant(c) => match c.value() {
                ScalarValue::Utf8(s) if s.len() > crate::vector::StringView::INLINE_MAX => s.len(),
                ScalarValue::Binary(b) if b.len() > crate::vector::StringView::INLINE_MAX => {
                    b.len()
                }
                ScalarValue::Variant(v) => v.as_bytes().len(),
                _ => 0,
            },
            _ => 0,
        }
    }

    pub fn len(&self) -> usize {
        match self {
            Vector::Flat(f) => f.len(),
            Vector::Constant(c) => c.len,
            Vector::Dictionary(d) => d.indices.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn data_type(&self) -> DataType {
        match self {
            Vector::Flat(f) => f.data_type(),
            Vector::Constant(c) => c.value().data_type(),
            Vector::Dictionary(d) => d.values.data_type(),
        }
    }

    #[inline]
    pub fn is_null(&self, row: usize) -> bool {
        match self {
            Vector::Flat(f) => f.is_null(row),
            Vector::Constant(c) => c.value().is_null(),
            Vector::Dictionary(d) => {
                if let Some(n) = &d.nulls
                    && !n.is_set(row)
                {
                    return true;
                }
                d.values.is_null(d.indices[row] as usize)
            }
        }
    }

    pub fn may_have_nulls(&self) -> bool {
        match self {
            Vector::Flat(f) => f.nulls().is_some(),
            Vector::Constant(c) => c.value().is_null(),
            Vector::Dictionary(d) => d.nulls.is_some() || d.values.may_have_nulls(),
        }
    }

    pub fn null_bitmap(&self) -> Option<Bitmap> {
        match self {
            Vector::Flat(f) => f.nulls().cloned(),
            Vector::Constant(c) => {
                if c.value().is_null() {
                    Some(Bitmap::new_all_unset(c.len))
                } else {
                    None
                }
            }
            Vector::Dictionary(d) => {
                let Some(valid) = d.values.nulls() else {
                    return d.nulls.clone();
                };
                if !valid.any_set() {
                    return Some(Bitmap::new_all_unset(d.indices.len()));
                }
                let mut mb = MutableBitmap::with_capacity(d.indices.len());
                let mut has_null = false;
                for (row, &code) in d.indices.as_slice().iter().enumerate() {
                    let set = d.nulls.as_ref().is_none_or(|n| n.is_set(row))
                        && valid.is_set(code as usize);
                    has_null |= !set;
                    mb.push(set);
                }
                has_null.then(|| mb.freeze())
            }
        }
    }

    pub fn get_scalar(&self, row: usize) -> ScalarValue {
        match self {
            Vector::Flat(f) => f.get_scalar(row),
            Vector::Constant(c) => c.value().clone(),
            Vector::Dictionary(d) => {
                if let Some(n) = &d.nulls
                    && !n.is_set(row)
                {
                    return ScalarValue::Null(self.data_type());
                }
                d.values.get_scalar(d.indices[row] as usize)
            }
        }
    }

    pub fn slice(&self, offset: usize, len: usize) -> Self {
        match self {
            Vector::Flat(f) => Vector::Flat(f.slice(offset, len)),
            Vector::Constant(c) => {
                assert!(offset.saturating_add(len) <= c.len);
                Vector::Constant(c.with_len(len))
            }
            Vector::Dictionary(d) => Vector::Dictionary(DictionaryVector {
                indices: d.indices.slice(offset, len),
                values: Arc::clone(&d.values),
                nulls: d.nulls.as_ref().map(|n| n.slice(offset, len)),
            }),
        }
    }

    pub fn take(&self, indices: &[u32]) -> Self {
        self.take_impl(indices, true)
    }

    /// Gather rows without repacking UTF-8 string slabs or Variant arenas (for streaming batches).
    pub fn take_shared(&self, indices: &[u32]) -> Self {
        self.take_impl(indices, false)
    }

    /// Gather expression inputs without copying the payload of a broadcast.
    pub fn gather_with_indices(
        &self,
        rows: &[u32],
        _zeros: &mut Option<AlignedBuffer<u32>>,
    ) -> exn::Result<Self, VectorError> {
        let n = rows.len();
        let width = match self {
            Self::Constant(c) => {
                if rows.iter().any(|&i| i as usize >= c.len) {
                    exn::bail!(VectorError::internal("Constant gather index out of bounds"));
                }
                return Ok(Self::Constant(c.with_len(n)));
            }
            Self::Dictionary(_) => size_of::<u32>(),
            Self::Flat(f) => f.data_type().nominal_byte_width(),
        };
        crate::eval_memory::try_reserve_eval_bytes(
            n.saturating_mul(width).saturating_add(n.div_ceil(8)),
        )?;
        Ok(self.take_shared(rows))
    }

    fn take_impl(&self, indices: &[u32], repack: bool) -> Self {
        match self {
            Vector::Flat(f) => Vector::Flat(f.take_impl(indices, repack)),
            Vector::Constant(c) => {
                assert!(
                    indices.iter().all(|&i| (i as usize) < c.len),
                    "Constant gather index out of bounds"
                );
                Vector::Constant(c.with_len(indices.len()))
            }
            Vector::Dictionary(d) => {
                // Preserve dictionary encoding by composing indices instead of eagerly flattening.
                let composed_indices = take_aligned(&d.indices, indices);
                let composed_nulls = d.nulls.as_ref().map(|n| n.take(indices));
                let out = Vector::Dictionary(DictionaryVector {
                    indices: composed_indices,
                    values: Arc::clone(&d.values),
                    nulls: composed_nulls,
                });
                if repack {
                    out.repack_sparse_slabs()
                } else {
                    out
                }
            }
        }
    }

    /// Repacks sparse variable-width slabs, oversized sliced buffers/bitmaps, and sparse
    /// dictionaries above 64 KiB, returning `None` when the vector is already compact.
    pub fn repack_sparse_slabs_opt(&self) -> Option<Self> {
        match self {
            Vector::Flat(f) => f.repack_sparse_slabs_opt().map(Vector::Flat),
            Vector::Dictionary(d) => {
                let mut dict_bytes = 0usize;
                d.values
                    .visit_allocations(&mut |_, size| dict_bytes = dict_bytes.saturating_add(size));
                if dict_bytes > flat::SPARSE_REPACK_MIN_BYTES
                    && d.indices.len().saturating_mul(4) < d.values.len()
                    && let Ok(flat) = self.try_to_flat()
                {
                    return Some(Vector::Flat(flat));
                }
                let idx = d.indices.shrink_if_sparse(flat::SPARSE_REPACK_MIN_BYTES);
                let vals = d.values.repack_sparse_slabs_opt().map(Arc::new);
                let nulls = d
                    .nulls
                    .as_ref()
                    .and_then(|n| n.shrink_if_sparse(flat::SPARSE_REPACK_MIN_BYTES))
                    .map(Some);
                (idx.is_some() || vals.is_some() || nulls.is_some()).then(|| {
                    Vector::Dictionary(DictionaryVector {
                        indices: idx.unwrap_or_else(|| d.indices.clone()),
                        values: vals.unwrap_or_else(|| Arc::clone(&d.values)),
                        nulls: nulls.unwrap_or_else(|| d.nulls.clone()),
                    })
                })
            }
            Vector::Constant(_) => None,
        }
    }

    /// Repacks sparse out-of-line UTF-8 slabs when present.
    pub fn repack_sparse_slabs(&self) -> Self {
        self.repack_sparse_slabs_opt()
            .unwrap_or_else(|| self.clone())
    }

    pub fn to_flat(&self) -> FlatVector {
        self.try_to_flat().expect("validated vector payload")
    }

    pub fn try_to_flat(&self) -> exn::Result<FlatVector, VectorError> {
        self.try_to_flat_impl(true)
    }

    /// Flattens the vector while sharing underlying variable-width string/variant buffers
    /// instead of repacking them (useful when the flattened vector is immediately serialized).
    pub fn try_to_flat_shared(&self) -> exn::Result<FlatVector, VectorError> {
        self.try_to_flat_impl(false)
    }

    /// Returns a collision-free identity for shallow-cloned non-constant column slices.
    pub fn storage_identity(&self) -> Option<VectorIdentity> {
        let nulls_parts = |n: Option<&Bitmap>| n.map_or((0, 0), Bitmap::storage_parts);
        match self {
            Self::Constant(_) => None,
            Self::Dictionary(d) => {
                let (np, no) = nulls_parts(d.nulls.as_ref());
                Some(VectorIdentity(
                    1,
                    Arc::as_ptr(&d.values) as usize,
                    d.indices.as_ptr() as usize,
                    d.indices.len(),
                    np,
                    no,
                ))
            }
            Self::Flat(f) => {
                let (np, no) = nulls_parts(f.nulls());
                let len = f.len();
                let (tag, ptr, aux): (u8, usize, usize) = match f {
                    FlatVector::Boolean { values, .. } => {
                        let (p, o) = values.storage_parts();
                        (2, p, o)
                    }
                    FlatVector::Int8 { values, .. } => (3, values.as_ptr() as usize, 0),
                    FlatVector::Int16 { values, .. } => (4, values.as_ptr() as usize, 0),
                    FlatVector::Int32 { values, .. } => (5, values.as_ptr() as usize, 0),
                    FlatVector::Int64 { values, .. } => (6, values.as_ptr() as usize, 0),
                    FlatVector::UInt8 { values, .. } => (7, values.as_ptr() as usize, 0),
                    FlatVector::UInt16 { values, .. } => (8, values.as_ptr() as usize, 0),
                    FlatVector::UInt32 { values, .. } => (9, values.as_ptr() as usize, 0),
                    FlatVector::UInt64 { values, .. } => (10, values.as_ptr() as usize, 0),
                    FlatVector::Float32 { values, .. } => (11, values.as_ptr() as usize, 0),
                    FlatVector::Float64 { values, .. } => (12, values.as_ptr() as usize, 0),
                    FlatVector::Date32 { values, .. } => (13, values.as_ptr() as usize, 0),
                    FlatVector::TimestampMicros { values, .. } => (14, values.as_ptr() as usize, 0),
                    FlatVector::Decimal128 {
                        values,
                        precision,
                        scale,
                        ..
                    } => (
                        15,
                        values.as_ptr() as usize,
                        ((usize::from(*precision)) << 8) | usize::from(*scale as u8),
                    ),
                    FlatVector::Utf8 { views, buffers, .. } => {
                        (16, views.as_ptr() as usize, Arc::as_ptr(buffers) as usize)
                    }
                    FlatVector::Binary { views, buffers, .. } => {
                        (17, views.as_ptr() as usize, Arc::as_ptr(buffers) as usize)
                    }
                    FlatVector::Variant { slices, arena, .. } => {
                        (18, slices.as_ptr() as usize, arena.as_ptr() as usize)
                    }
                };
                Some(VectorIdentity(tag, ptr, aux, len, np, no))
            }
        }
    }

    /// Returns true when `self` and `other` share backing payload storage without cloning.
    pub fn shares_storage(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Constant(a), Self::Constant(b)) => a.shares_storage(b),
            (Self::Dictionary(a), Self::Dictionary(b)) => Arc::ptr_eq(&a.values, &b.values),
            _ => {
                let mut ids = Vec::new();
                self.visit_allocations(&mut |id, _| ids.push(id));
                let mut shared = false;
                other.visit_allocations(&mut |id, _| {
                    if ids.contains(&id) {
                        shared = true;
                    }
                });
                shared
            }
        }
    }

    /// Row buffers for decoding a single-layer dictionary while sharing variable-width payloads.
    /// A NULL sentinel can require a sanitized copy of the codes.
    /// `bits` is the caller's byte budget per row bitmap, including its rounding.
    pub fn dictionary_decode_bytes(&self, bits: usize) -> usize {
        let Self::Dictionary(layer) = self else {
            return 0;
        };
        let len = layer.indices.len();
        let codes = len.saturating_mul(size_of::<u32>());
        let mut bytes = match layer.values.data_type() {
            DataType::Boolean => bits,
            DataType::Null | DataType::Utf8 | DataType::Binary => {
                len.saturating_mul(size_of::<StringView>())
            }
            DataType::Variant => len.saturating_mul(size_of::<VariantSlice>()),
            ty => len.saturating_mul(ty.nominal_byte_width()),
        };
        if self.may_have_nulls() {
            bytes = bytes.saturating_add(bits);
        }
        if layer.nulls.is_some()
            && layer
                .indices
                .iter()
                .any(|&code| code as usize >= layer.values.len())
        {
            bytes = bytes.saturating_add(codes);
        }
        bytes
    }

    /// CAST and TRY_CAST both visit only represented codes first. The former
    /// can retry in row order, in which case the kernel admits the difference.
    pub fn cast_workspace(&self, target: &DataType, masked: bool) -> usize {
        let len = self.len();
        let source = self.data_type();
        if len == 0 || *target == DataType::Null || source == DataType::Null {
            return 0;
        }
        let bits = len.div_ceil(64) * size_of::<u64>();
        let validity = match self {
            Self::Constant(c) => {
                return if !masked || c.value().is_null() {
                    0
                } else if *target == DataType::Boolean {
                    bits
                } else {
                    len.saturating_mul(size_of::<u32>())
                };
            }
            Self::Flat(f) => f.nulls().is_some(),
            Self::Dictionary(d) => d.nulls.is_some(),
        };
        let mask_bytes = if masked && validity { bits } else { 0 };
        if source == *target {
            return mask_bytes;
        }
        if let Self::Dictionary(d) = self
            && d.values.len() < len
        {
            let used = d.values.len().div_ceil(64) * size_of::<u64>();
            return mask_bytes
                .saturating_add(used)
                .saturating_add(d.values.to_vector().cast_workspace(target, true));
        }
        mask_bytes.saturating_add(self.dense_cast_workspace(target))
    }

    /// Workspace bytes required for a dense row-order cast into `target`.
    pub fn dense_cast_workspace(&self, target: &DataType) -> usize {
        let len = self.len();
        let bits = len.div_ceil(64) * size_of::<u64>();
        let output = match (self.data_type(), target) {
            // Reinterpretation moves the decoded buffers into the result.
            (DataType::TimestampMicros, DataType::Int64)
            | (DataType::Int64, DataType::TimestampMicros)
            | (DataType::Date32, DataType::Int32)
            | (DataType::Int32, DataType::Date32) => 0,
            // Variable-width builders admit their own storage.
            (_, ty) if ty.is_variable_width() => 0,
            (_, DataType::Boolean) => 2 * bits,
            (_, ty) => len
                .saturating_mul(ty.nominal_byte_width())
                .saturating_add(bits),
        };
        self.dictionary_decode_bytes(bits).saturating_add(output)
    }

    fn flatten_scalar(value: &ScalarValue, len: usize) -> exn::Result<FlatVector, VectorError> {
        fn constant_view(
            bytes: &[u8],
        ) -> exn::Result<(StringView, Vec<StringBuffer>), VectorError> {
            if bytes.len() <= StringView::INLINE_MAX {
                return Ok((StringView::new_inline(bytes), Vec::new()));
            }
            let view = StringView::try_new_out_of_line(bytes, 0, 0)?;
            Ok((view, vec![StringBuffer::from(bytes.to_vec())]))
        }

        match value {
            ScalarValue::Null(dt) => {
                let nulls = Some(Bitmap::new_all_unset(len));
                Ok(macroweave::splice!(
                    (Kind, Zero) in [
                        (Int32, 0i32),
                        (Int8, 0i8),
                        (Int16, 0i16),
                        (UInt8, 0u8),
                        (UInt16, 0u16),
                        (UInt32, 0u32),
                        (UInt64, 0u64),
                        (Int64, 0i64),
                        (Float32, 0.0f32),
                        (Float64, 0.0f64),
                        (Date32, 0i32),
                        (TimestampMicros, 0i64),
                    ] {
                        match dt {
                            DataType::Boolean => FlatVector::Boolean {
                                values: Bitmap::new_all_unset(len),
                                nulls,
                                len,
                            },
                            #(
                                DataType::Kind => FlatVector::Kind {
                                    values: AlignedBuffer::new_filled(Zero, len),
                                    nulls,
                                },
                            )*
                            DataType::Decimal(precision, scale) => FlatVector::Decimal128 {
                                values: AlignedBuffer::new_filled(0, len),
                                precision: *precision,
                                scale: *scale,
                                nulls,
                            },
                            DataType::Utf8 | DataType::Null => FlatVector::Utf8 {
                                views: AlignedBuffer::new_filled(StringView::default(), len),
                                buffers: Arc::new(Vec::new()),
                                nulls,
                            },
                            DataType::Binary => FlatVector::Binary {
                                views: AlignedBuffer::new_filled(BinaryView::default(), len),
                                buffers: Arc::new(Vec::new()),
                                nulls,
                            },
                            DataType::Variant => FlatVector::Variant {
                                slices: AlignedBuffer::new_filled(VariantSlice::default(), len),
                                arena: AlignedBuffer::empty(),
                                nulls,
                            },
                            _ => exn::bail!(VectorError::type_mismatch(format!(
                                "Unsupported DataType: {dt:?}"
                            ))),
                        }
                    }
                ))
            }
            _ => Ok(macroweave::splice!(
                Var in [Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64, Float32, Float64, Date32, TimestampMicros] {
                    match value {
                        ScalarValue::Boolean(v) => FlatVector::Boolean {
                            values: if *v {
                                Bitmap::new_all_set(len)
                            } else {
                                Bitmap::new_all_unset(len)
                            },
                            nulls: None,
                            len,
                        },
                        #(
                            ScalarValue::Var(v) => FlatVector::Var {
                                values: AlignedBuffer::new_filled(*v, len),
                                nulls: None,
                            },
                        )*
                        ScalarValue::Decimal128(v, p, s) => FlatVector::Decimal128 {
                            values: AlignedBuffer::new_filled(*v, len),
                            precision: *p,
                            scale: *s,
                            nulls: None,
                        },
                        ScalarValue::Utf8(s) => {
                            let (view, buffers) = constant_view(s.as_bytes())?;
                            FlatVector::Utf8 {
                                views: AlignedBuffer::new_filled(view, len),
                                buffers: Arc::new(buffers),
                                nulls: None,
                            }
                        }
                        ScalarValue::Binary(bytes) => {
                            let (view, buffers) = constant_view(bytes)?;
                            FlatVector::Binary {
                                views: AlignedBuffer::new_filled(BinaryView(view), len),
                                buffers: Arc::new(buffers),
                                nulls: None,
                            }
                        }
                        ScalarValue::Variant(v) => {
                            let bytes = v.as_bytes();
                            let slice = VariantSlice {
                                offset: 0,
                                len: checked_vector_u32(bytes.len(), "Variant payload")?,
                            };
                            FlatVector::Variant {
                                slices: AlignedBuffer::new_filled(slice, len),
                                arena: AlignedBuffer::from_slice(bytes),
                                nulls: None,
                            }
                        }
                        ScalarValue::Null(_) => unreachable!(),
                        _ => exn::bail!(VectorError::type_mismatch(format!(
                            "Unsupported ScalarValue: {value:?}"
                        ))),
                    }
                }
            )),
        }
    }

    fn flatten_single_owned(value: ScalarValue) -> exn::Result<FlatVector, VectorError> {
        match value {
            ScalarValue::Utf8(s) => {
                let bytes = s.into_bytes();
                let (view, buffers) = if bytes.len() <= StringView::INLINE_MAX {
                    (StringView::new_inline(&bytes), Vec::new())
                } else {
                    (
                        StringView::try_new_out_of_line(&bytes, 0, 0)?,
                        vec![StringBuffer::from(bytes)],
                    )
                };
                Ok(FlatVector::Utf8 {
                    views: AlignedBuffer::new_filled(view, 1),
                    buffers: Arc::new(buffers),
                    nulls: None,
                })
            }
            ScalarValue::Binary(bytes) => {
                let (view, buffers) = if bytes.len() <= StringView::INLINE_MAX {
                    (StringView::new_inline(&bytes), Vec::new())
                } else {
                    (
                        StringView::try_new_out_of_line(&bytes, 0, 0)?,
                        vec![StringBuffer::from(bytes)],
                    )
                };
                Ok(FlatVector::Binary {
                    views: AlignedBuffer::new_filled(BinaryView(view), 1),
                    buffers: Arc::new(buffers),
                    nulls: None,
                })
            }
            other => Self::flatten_scalar(&other, 1),
        }
    }

    fn try_to_flat_impl(&self, repack: bool) -> exn::Result<FlatVector, VectorError> {
        let flat = match self {
            Vector::Flat(f) => f.clone(),
            Vector::Constant(c) => Self::flatten_scalar(c.value(), c.len)?,
            Vector::Dictionary(d) => {
                #[cfg(debug_assertions)]
                DICTIONARY_FLATTENS.set(DICTIONARY_FLATTENS.get() + 1);
                let len = d.indices.len();
                if d.values.is_empty() {
                    if d.nulls.as_ref().map_or(len, Bitmap::count_ones) != 0 {
                        exn::bail!(VectorError::data_corruption(
                            "Dictionary has non-null rows with empty values"
                        ));
                    }
                    return Vector::new_null(d.values.data_type(), len).try_to_flat();
                }
                if let Some(dict_nulls) = &d.nulls {
                    let values_len = d.values.len();
                    let raw_indices = d.indices.as_slice();
                    let mut taken = if raw_indices.iter().all(|&idx| (idx as usize) < values_len) {
                        d.values.take_impl(raw_indices, repack)
                    } else {
                        let mut safe_indices = Vec::with_capacity(len);
                        for (i, &idx) in raw_indices.iter().enumerate() {
                            if dict_nulls.is_set(i) {
                                safe_indices.push(idx);
                            } else {
                                safe_indices.push(0);
                            }
                        }
                        d.values.take_impl(&safe_indices, repack)
                    };
                    let merged_nulls = Some(match taken.nulls() {
                        Some(inner_n) => inner_n.bitwise_and(dict_nulls),
                        None => dict_nulls.clone(),
                    });
                    taken = taken.with_validity(merged_nulls);
                    taken
                } else {
                    d.values.take_impl(d.indices.as_slice(), repack)
                }
            }
        };
        Ok(flat)
    }

    /// Returns a vector with the same physical row positions and logical type.
    /// A row is valid only when selected and already valid. Flat payloads and
    /// dictionary owners/codes are shared; masking a broadcast stores its value once.
    pub fn with_active_rows(self, active: Option<&Bitmap>) -> exn::Result<Self, VectorError> {
        let Some(mask) = active else { return Ok(self) };
        let len = self.len();
        if mask.len() != len {
            exn::bail!(VectorError::internal(format!(
                "Active mask has {} rows for a vector of length {len}",
                mask.len()
            )));
        }
        if mask.all_set() {
            return Ok(self);
        }
        if !mask.any_set() {
            return Ok(Self::new_null(self.data_type(), len));
        }
        Ok(match self {
            Self::Flat(flat) => {
                let valid = combine_nulls(flat.nulls(), Some(mask));
                Self::Flat(flat.with_validity(valid))
            }
            Self::Dictionary(mut dict) => {
                dict.nulls = combine_nulls(dict.nulls.as_ref(), Some(mask));
                Self::Dictionary(dict)
            }
            Self::Constant(c) if c.value().is_null() => Self::Constant(c),
            Self::Constant(c) if matches!(c.value(), ScalarValue::Boolean(_)) => {
                let ScalarValue::Boolean(value) = *c.value() else {
                    unreachable!()
                };
                Self::Flat(FlatVector::Boolean {
                    values: if value {
                        Bitmap::new_all_set(len)
                    } else {
                        Bitmap::new_all_unset(len)
                    },
                    nulls: Some(mask.clone()),
                    len,
                })
            }
            Self::Constant(c) => {
                let single = Self::flatten_single_owned(c.into_value())?;
                Self::Dictionary(DictionaryVector {
                    values: Arc::new(single),
                    indices: AlignedBuffer::new_filled(0, len),
                    nulls: Some(mask.clone()),
                })
            }
        })
    }

    pub fn new_constant(value: ScalarValue, len: usize) -> Self {
        Vector::Constant(ConstantVector::new(value, len))
    }

    pub fn new_null(data_type: DataType, len: usize) -> Self {
        Vector::Constant(ConstantVector::new(ScalarValue::Null(data_type), len))
    }

    pub fn from_scalars(
        data_type: &DataType,
        scalars: &[ScalarValue],
    ) -> exn::Result<Self, VectorError> {
        if crate::eval_memory::is_active() {
            match data_type {
                DataType::Utf8 => {
                    let mut builder = crate::StringViewBuilder::try_with_capacity(scalars.len())?;
                    for scalar in scalars {
                        match scalar {
                            ScalarValue::Null(_) => builder.append_null(),
                            ScalarValue::Utf8(s) => builder.try_append_str(s)?,
                            other => {
                                return Err(VectorError::type_mismatch(format!(
                                    "Expected Utf8 scalar, got {other:?}"
                                ))
                                .into());
                            }
                        }
                    }
                    return Ok(Vector::Flat(builder.finish()));
                }
                DataType::Binary => {
                    let mut builder = crate::BinaryViewBuilder::try_with_capacity(scalars.len())?;
                    for scalar in scalars {
                        match scalar {
                            ScalarValue::Null(_) => builder.append_null(),
                            ScalarValue::Binary(b) => builder.try_append(b)?,
                            other => {
                                return Err(VectorError::type_mismatch(format!(
                                    "Expected Binary scalar, got {other:?}"
                                ))
                                .into());
                            }
                        }
                    }
                    return Ok(Vector::Flat(builder.finish()));
                }
                DataType::Variant => {
                    let mut bytes = 0usize;
                    let mut has_nulls = false;
                    for scalar in scalars {
                        match scalar {
                            ScalarValue::Null(_) => has_nulls = true,
                            ScalarValue::Variant(v) => {
                                bytes = bytes.saturating_add(v.as_bytes().len())
                            }
                            _ => exn::bail!(VectorError::type_mismatch("Expected Variant scalar")),
                        }
                    }
                    checked_vector_u32(bytes, "Variant arena")?;
                    let n = scalars.len();
                    let null_bytes = if has_nulls { n.div_ceil(8) } else { 0 };
                    crate::eval_memory::try_reserve_eval_bytes(
                        n.saturating_mul(size_of::<VariantSlice>())
                            .saturating_add(bytes)
                            .saturating_add(null_bytes),
                    )?;
                    let mut arena = MutableBuffer::with_capacity(bytes);
                    let mut nulls = has_nulls.then(|| MutableBitmap::new_all_unset(n));
                    let slices = AlignedBuffer::from_fn(n, |i| {
                        let ScalarValue::Variant(value) = &scalars[i] else {
                            return VariantSlice::default();
                        };
                        if let Some(valid) = &mut nulls {
                            valid.set(i);
                        }
                        let slice = VariantSlice {
                            offset: arena.len() as u32,
                            len: value.as_bytes().len() as u32,
                        };
                        arena.extend_from_slice(value.as_bytes());
                        slice
                    });
                    return Ok(Vector::Flat(FlatVector::Variant {
                        slices,
                        arena: arena.freeze(),
                        nulls: nulls.map(MutableBitmap::freeze),
                    }));
                }
                _ => {
                    let n = scalars.len();
                    let values = match data_type {
                        DataType::Null => n.saturating_mul(size_of::<StringView>()),
                        DataType::Boolean => n.div_ceil(8),
                        _ => n.saturating_mul(data_type.nominal_byte_width()),
                    };
                    crate::eval_memory::try_reserve_eval_bytes(
                        values.saturating_add(n.div_ceil(8)),
                    )?;
                }
            }
        }
        // A materialized input already knows its payload length. Reserving these slabs
        // exactly avoids charging unused capacity to a subsequent bounded operator.
        let bytes = match data_type {
            DataType::Utf8 => scalars
                .iter()
                .filter_map(|s| match s {
                    ScalarValue::Utf8(s) if s.len() > StringView::INLINE_MAX => Some(s.len()),
                    _ => None,
                })
                .sum(),
            DataType::Binary => scalars
                .iter()
                .filter_map(|s| match s {
                    ScalarValue::Binary(s) if s.len() > StringView::INLINE_MAX => Some(s.len()),
                    _ => None,
                })
                .sum(),
            _ => 0,
        };
        let mut builder = crate::ColumnBuilder::with_byte_capacity(
            data_type,
            scalars.len(),
            bytes.min(1024 * 1024),
        );
        for scalar in scalars {
            builder.append_scalar(scalar)?;
        }
        Ok(builder.finish())
    }

    /// Concat multiple vectors of the same DataType, preserving an identical `Vector::Constant`
    /// or a shared `Vector::Dictionary` when every non-empty input qualifies.
    pub fn concat(data_type: &DataType, vectors: &[&Vector]) -> exn::Result<Vector, VectorError> {
        let total_len: usize = vectors.iter().map(|v| v.len()).sum();
        if total_len == 0 {
            return Ok(Vector::new_null(data_type.clone(), 0));
        }
        // Fast path: when all non-empty inputs are Constant vectors with the exact same
        // type and bit-identical scalar value, return a single Constant vector without allocating.
        let mut shared_const: Option<&ConstantVector> = None;
        let mut all_same_const = true;
        for v in vectors {
            if v.is_empty() {
                if v.data_type() != *data_type {
                    all_same_const = false;
                    break;
                }
                continue;
            }
            match *v {
                Vector::Constant(c) if v.data_type() == *data_type => match shared_const {
                    None => shared_const = Some(c),
                    Some(first) if first.same_value(c) => {}
                    Some(_) => {
                        all_same_const = false;
                        break;
                    }
                },
                _ => {
                    all_same_const = false;
                    break;
                }
            }
        }
        if all_same_const && let Some(first) = shared_const {
            return Ok(Vector::Constant(first.with_len(total_len)));
        }
        // Fast path: when all non-empty inputs are Dictionary vectors sharing the exact same
        // `Arc<FlatVector>` values allocation (and matching `data_type`), concatenate only indices
        // and outer nulls instead of flattening strings/values.
        let mut shared_dict_values: Option<&Arc<FlatVector>> = None;
        let mut all_shared_dict = true;
        for v in vectors {
            if v.is_empty() {
                if v.data_type() != *data_type {
                    all_shared_dict = false;
                    break;
                }
                continue;
            }
            match *v {
                Vector::Dictionary(d) if d.values.data_type() == *data_type => {
                    match shared_dict_values {
                        None => shared_dict_values = Some(&d.values),
                        Some(first) if Arc::ptr_eq(first, &d.values) => {}
                        Some(_) => {
                            all_shared_dict = false;
                            break;
                        }
                    }
                }
                _ => {
                    all_shared_dict = false;
                    break;
                }
            }
        }
        if all_shared_dict && let Some(shared_values) = shared_dict_values {
            let dict_len = shared_values.len();
            let mut out_indices = MutableBuffer::<u32>::with_capacity(total_len);
            let any_outer_null = vectors.iter().any(|v| {
                matches!(
                    v,
                    Vector::Dictionary(d) if !d.indices.is_empty() && d.nulls.is_some()
                )
            });
            let mut out_nulls = any_outer_null.then(|| MutableBitmap::with_capacity(total_len));
            for v in vectors {
                if v.is_empty() {
                    continue;
                }
                let Vector::Dictionary(d) = *v else {
                    unreachable!("checked shared dictionary fast path");
                };
                let indices = d.indices.as_slice();
                let outer_nulls = d.nulls.as_ref();
                for (row, &idx) in indices.iter().enumerate() {
                    if (idx as usize) >= dict_len && outer_nulls.is_none_or(|bm| bm.is_set(row)) {
                        exn::bail!(VectorError::data_corruption(
                            "Dictionary index out of bounds during concat"
                        ));
                    }
                }
                out_indices.extend_from_slice(indices);
                if let Some(nmb) = &mut out_nulls {
                    nmb.append_range(outer_nulls, indices.len());
                }
            }
            return Ok(Vector::Dictionary(DictionaryVector {
                indices: out_indices.freeze(),
                values: Arc::clone(shared_values),
                nulls: out_nulls.map(|b| b.freeze()),
            }));
        }
        let any_null = vectors.iter().any(|v| v.may_have_nulls());
        let mut nulls_mb = if any_null {
            Some(MutableBitmap::with_capacity(total_len))
        } else {
            None
        };

        macro_rules! concat_prim {
            ($variant:ident, $ty:ty $(, $field:ident=$extra:expr)*) => {{
                let mut out = MutableBuffer::<$ty>::with_capacity(total_len);
                for v in vectors {
                    let flat = v.to_flat();
                    if let FlatVector::$variant { values, nulls, .. } = flat {
                        if v.data_type() != *data_type {
                            exn::bail!(VectorError::type_mismatch("Type mismatch during concat"));
                        }
                        out.extend_from_slice(values.as_slice());
                        if let Some(nmb) = &mut nulls_mb {
                            nmb.append_range(nulls.as_ref(), values.len());
                        }
                    } else {
                        exn::bail!(VectorError::type_mismatch("Type mismatch during concat"));
                    }
                }
                FlatVector::$variant {
                    values: out.freeze(),
                    $($field:$extra,)*
                    nulls: nulls_mb.map(|b| b.freeze()),
                }
            }};
        }

        let flat = match data_type {
            DataType::Boolean => {
                let mut out = MutableBitmap::with_capacity(total_len);
                for v in vectors {
                    let flat = v.to_flat();
                    if let FlatVector::Boolean { values, nulls, len } = flat {
                        out.append_range(Some(&values), len);
                        if let Some(nmb) = &mut nulls_mb {
                            nmb.append_range(nulls.as_ref(), len);
                        }
                    } else {
                        exn::bail!(VectorError::type_mismatch("Type mismatch during concat"));
                    }
                }
                FlatVector::Boolean {
                    values: out.freeze(),
                    nulls: nulls_mb.map(|b| b.freeze()),
                    len: total_len,
                }
            }
            DataType::Int32 => concat_prim!(Int32, i32),
            DataType::Int8 => concat_prim!(Int8, i8),
            DataType::Int16 => concat_prim!(Int16, i16),
            DataType::UInt8 => concat_prim!(UInt8, u8),
            DataType::UInt16 => concat_prim!(UInt16, u16),
            DataType::UInt32 => concat_prim!(UInt32, u32),
            DataType::UInt64 => concat_prim!(UInt64, u64),
            DataType::Int64 => concat_prim!(Int64, i64),
            DataType::Float32 => concat_prim!(Float32, f32),
            DataType::Decimal(p, s) => concat_prim!(Decimal128, i128, precision = *p, scale = *s),
            DataType::Float64 => concat_prim!(Float64, f64),
            DataType::Date32 => concat_prim!(Date32, i32),
            DataType::TimestampMicros => concat_prim!(TimestampMicros, i64),
            DataType::Utf8 => {
                let mut out = MutableBuffer::with_capacity(total_len);
                let mut backing = Vec::new();
                let mut known = TableMap::default();
                let map_buffers = |buffers: &[StringBuffer],
                                   backing: &mut Vec<StringBuffer>,
                                   known: &mut TableMap<(usize, usize), u32>|
                 -> exn::Result<Vec<u32>, VectorError> {
                    let mut mapping = Vec::with_capacity(buffers.len());
                    for buf in buffers {
                        let id = match known.entry(buf.identity_key()) {
                            std::collections::hash_map::Entry::Occupied(e) => *e.get(),
                            std::collections::hash_map::Entry::Vacant(e) => {
                                let id = u32::try_from(backing.len()).map_err(|_| {
                                    VectorError::overflow("Too many UTF-8 backing buffers")
                                })?;
                                backing.push(buf.clone());
                                *e.insert(id)
                            }
                        };
                        mapping.push(id);
                    }
                    Ok(mapping)
                };
                for v in vectors {
                    if let Vector::Dictionary(d) = *v
                        && let FlatVector::Utf8 {
                            views: dict_views,
                            buffers,
                            nulls: val_nulls,
                        } = d.values.as_ref()
                    {
                        let mapping = map_buffers(buffers, &mut backing, &mut known)?;
                        let identity = mapping.iter().enumerate().all(|(i, &j)| i == j as usize);
                        let dict_slice = dict_views.as_slice();
                        let indices = d.indices.as_slice();
                        let outer_nulls = d.nulls.as_ref();
                        let inner_nulls = val_nulls.as_ref();
                        for (row, &idx) in indices.iter().enumerate() {
                            let outer_valid = outer_nulls.is_none_or(|bm| bm.is_set(row));
                            let i = idx as usize;
                            if !outer_valid {
                                if let Some(nmb) = &mut nulls_mb {
                                    nmb.push(false);
                                }
                                out.push(StringView::default());
                                continue;
                            }
                            if i >= dict_slice.len() {
                                exn::bail!(VectorError::data_corruption(
                                    "Dictionary index out of bounds during concat"
                                ));
                            }
                            let inner_valid = inner_nulls.is_none_or(|bm| bm.is_set(i));
                            if let Some(nmb) = &mut nulls_mb {
                                nmb.push(inner_valid);
                            }
                            if !inner_valid {
                                out.push(StringView::default());
                                continue;
                            }
                            let mut view = dict_slice[i];
                            if !identity && !view.is_inline() {
                                let (id, _) = view.out_of_line_loc();
                                view.set_buf_idx(mapping[id as usize]);
                            }
                            out.push(view);
                        }
                        continue;
                    }
                    let FlatVector::Utf8 {
                        views,
                        buffers,
                        nulls,
                    } = v.try_to_flat_shared()?
                    else {
                        exn::bail!(VectorError::type_mismatch("Type mismatch during concat"));
                    };
                    if let Some(nmb) = &mut nulls_mb {
                        nmb.append_range(nulls.as_ref(), views.len());
                    }
                    let mapping = map_buffers(&buffers, &mut backing, &mut known)?;
                    if mapping.iter().enumerate().all(|(i, &j)| i == j as usize) {
                        out.extend_from_slice(views.as_slice());
                    } else {
                        for mut view in views.as_slice().iter().copied() {
                            if !view.is_inline() {
                                let (id, _) = view.out_of_line_loc();
                                view.set_buf_idx(mapping[id as usize]);
                            }
                            out.push(view);
                        }
                    }
                }
                FlatVector::Utf8 {
                    views: out.freeze(),
                    buffers: Arc::new(backing),
                    nulls: nulls_mb.map(|b| b.freeze()),
                }
            }
            DataType::Binary => {
                let mut out = MutableBuffer::with_capacity(total_len);
                let mut backing = Vec::new();
                let mut known = TableMap::default();
                for v in vectors {
                    let FlatVector::Binary {
                        views,
                        buffers,
                        nulls,
                    } = v.try_to_flat_shared()?
                    else {
                        exn::bail!(VectorError::type_mismatch("Type mismatch during concat"));
                    };
                    if let Some(nmb) = &mut nulls_mb {
                        nmb.append_range(nulls.as_ref(), views.len());
                    }
                    let mut mapping = Vec::with_capacity(buffers.len());
                    for buf in buffers.iter() {
                        let id = match known.entry(buf.identity_key()) {
                            std::collections::hash_map::Entry::Occupied(e) => *e.get(),
                            std::collections::hash_map::Entry::Vacant(e) => {
                                let id = u32::try_from(backing.len()).map_err(|_| {
                                    VectorError::overflow("Too many Binary backing buffers")
                                })?;
                                backing.push(buf.clone());
                                *e.insert(id)
                            }
                        };
                        mapping.push(id);
                    }
                    if mapping.iter().enumerate().all(|(i, &j)| i == j as usize) {
                        out.extend_from_slice(views.as_slice());
                    } else {
                        for mut view in views.as_slice().iter().copied() {
                            if !view.0.is_inline() {
                                let (id, _) = view.0.out_of_line_loc();
                                view.0.set_buf_idx(mapping[id as usize]);
                            }
                            out.push(view);
                        }
                    }
                }
                FlatVector::Binary {
                    views: out.freeze(),
                    buffers: Arc::new(backing),
                    nulls: nulls_mb.map(|b| b.freeze()),
                }
            }
            DataType::Variant => {
                let mut builder = VariantVectorBuilder::with_capacity(total_len);
                for v in vectors {
                    let FlatVector::Variant {
                        slices,
                        arena,
                        nulls,
                    } = v.try_to_flat_shared()?
                    else {
                        exn::bail!(VectorError::type_mismatch("Type mismatch during concat"));
                    };
                    let arena_bytes = arena.as_slice();
                    for (i, slice) in slices.as_slice().iter().enumerate() {
                        if nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                            builder.append_null();
                        } else {
                            builder.try_append_variant_bytes(slice.as_bytes(arena_bytes))?;
                        }
                    }
                }
                builder.try_finish()?
            }
            DataType::Null => return Ok(Vector::new_null(DataType::Null, total_len)),
            _ => exn::bail!(VectorError::type_mismatch(format!(
                "Unsupported DataType during concat: {data_type:?}"
            ))),
        };
        Ok(Vector::Flat(flat))
    }
}

impl PartialEq for Vector {
    fn eq(&self, other: &Self) -> bool {
        if self.data_type() != other.data_type() || self.len() != other.len() {
            return false;
        }
        (0..self.len()).all(|i| self.get_scalar(i) == other.get_scalar(i))
    }
}

impl Eq for Vector {}

#[doc(hidden)]
#[cfg(feature = "test-utils")]
pub fn checked_arena_offset(value: usize) -> exn::Result<u32, VectorError> {
    checked_vector_u32(value, "arena")
}
