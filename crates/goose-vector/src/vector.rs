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

mod concat;
mod flat;
mod string_view;
mod variant;

use std::sync::Arc;

pub use flat::FlatVector;
pub(crate) use flat::take_aligned;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::VariantRef;
pub use string_view::BinaryView;
pub use string_view::BinaryViewBuilder;
pub use string_view::StringBuffer;
pub use string_view::StringView;
pub use string_view::StringViewBuilder;
use string_view::checked_vector_u32;
pub use variant::VariantSlice;
pub use variant::VariantVectorBuilder;

use crate::VectorError;
use crate::bitmap::Bitmap;
use crate::bitmap::MutableBitmap;
use crate::bitmap::combine_nulls;
use crate::buffer::AlignedBuffer;
use crate::buffer::MutableBuffer;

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
    pub(crate) fn into_value(self) -> ScalarValue {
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
        self.value().structural_eq(other.value())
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

/// Debug-build count of dictionary vectors materialized into flat buffers on the current thread.
#[cfg(debug_assertions)]
pub fn dictionary_flatten_count() -> usize {
    DICTIONARY_FLATTENS.get()
}

/// Resets the current thread's debug-build dictionary-materialization counter to zero.
#[cfg(debug_assertions)]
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
        self.visit_backing_classified(false, &mut |id, bytes, _| visit(id, bytes));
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

    /// New row buffers allocated by [`Self::take_shared`]. A dictionary reuses
    /// its values and a broadcast reuses its scalar.
    pub fn gather_buffer_bytes(&self, rows: usize) -> usize {
        let (data, nullable) = match self {
            Self::Constant(_) => return 0,
            Self::Dictionary(d) => (
                MutableBuffer::<u32>::allocation_bytes_for_capacity(rows),
                d.nulls.is_some(),
            ),
            Self::Flat(f) => (
                FlatVector::values_buffer_bytes(&f.data_type(), rows),
                f.nulls().is_some(),
            ),
        };
        if nullable {
            data.saturating_add(FlatVector::values_buffer_bytes(&DataType::Boolean, rows))
        } else {
            data
        }
    }

    /// Gather expression inputs without copying the payload of a broadcast.
    pub fn gather_with_indices(&self, rows: &[u32]) -> exn::Result<Self, VectorError> {
        if let Self::Constant(c) = self {
            if rows.iter().any(|&i| i as usize >= c.len) {
                exn::bail!(VectorError::internal("Constant gather index out of bounds"));
            }
            return Ok(Self::Constant(c.with_len(rows.len())));
        }
        crate::eval_memory::try_reserve_eval_bytes(self.gather_buffer_bytes(rows.len()))?;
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

    fn repack_slabs_mode_opt(&self, tight: bool) -> Option<Self> {
        match self {
            Vector::Flat(f) => if tight {
                f.detach_oversized_slabs_opt()
            } else {
                f.repack_sparse_slabs_opt()
            }
            .map(Vector::Flat),
            Vector::Dictionary(d) => {
                let mut dict_bytes = 0usize;
                d.values
                    .visit_allocations(&mut |_, size| dict_bytes = dict_bytes.saturating_add(size));
                if dict_bytes > flat::SPARSE_REPACK_MIN_BYTES
                    && d.indices.len().saturating_mul(4) < d.values.len()
                    && let Ok(flat) = self.try_to_flat()
                {
                    let flat = if tight {
                        flat.detach_oversized_slabs_opt().unwrap_or(flat)
                    } else {
                        flat
                    };
                    return Some(Vector::Flat(flat));
                }
                let idx = if tight {
                    d.indices.detach_if_oversized()
                } else {
                    d.indices.shrink_if_sparse(flat::SPARSE_REPACK_MIN_BYTES)
                };
                let vals = if tight {
                    d.values.detach_oversized_slabs_opt()
                } else {
                    d.values.repack_sparse_slabs_opt()
                }
                .map(Arc::new);
                let nulls = d
                    .nulls
                    .as_ref()
                    .and_then(|n| {
                        if tight {
                            n.detach_if_oversized()
                        } else {
                            n.shrink_if_sparse(flat::SPARSE_REPACK_MIN_BYTES)
                        }
                    })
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

    /// Repacks sparse variable-width slabs, oversized sliced buffers/bitmaps, and sparse
    /// dictionaries above 64 KiB, returning `None` when the vector is already compact.
    pub fn repack_sparse_slabs_opt(&self) -> Option<Self> {
        self.repack_slabs_mode_opt(false)
    }

    /// Detaches any oversized backing slabs/arenas (such as multi-column `GooseFrame` slabs) into
    /// buffers sized to this vector's live elements.
    pub fn detach_oversized_slabs_opt(&self) -> Option<Self> {
        self.repack_slabs_mode_opt(true)
    }

    /// Detaches any oversized backing slabs/arenas, returning `self` unchanged when already tight.
    pub fn into_detached_slabs(self) -> Self {
        self.detach_oversized_slabs_opt().unwrap_or(self)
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
            (Self::Dictionary(a), Self::Dictionary(b)) if Arc::ptr_eq(&a.values, &b.values) => true,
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
                                is_ascii: true,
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
                                is_ascii: s.is_ascii(),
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
                let is_ascii = s.is_ascii();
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
                    is_ascii,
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

    /// Returns an `Int64` coefficient vector in the `declared` narrow-decimal layout, or `None`
    /// when it needs no conversion.
    pub fn widen_narrow_decimal(&self, declared: &DataType) -> Option<Vector> {
        let (precision, scale) = declared
            .narrow_decimal_spec()
            .filter(|_| self.data_type() == DataType::Int64)?;
        let Ok(widened) = self.map_layout::<std::convert::Infallible>(
            |flat| {
                let FlatVector::Int64 { values, nulls } = flat else {
                    unreachable!("Int64 column has Int64 storage")
                };
                Ok(FlatVector::Decimal128 {
                    values: AlignedBuffer::from_fn(values.len(), |i| values[i].into()),
                    precision,
                    scale,
                    nulls: nulls.clone(),
                })
            },
            |value| {
                Ok(match value {
                    ScalarValue::Int64(v) => ScalarValue::Decimal128((*v).into(), precision, scale),
                    _ => ScalarValue::Null(declared.clone()),
                })
            },
        );
        Some(widened)
    }

    /// Narrows a `Decimal128` vector to `Int64` coefficients, failing on any other layout or on a
    /// valid value outside `i64`.
    pub fn try_narrow_decimal_to_i64(&self) -> exn::Result<Vector, VectorError> {
        let corrupt = || VectorError::data_corruption("Narrow decimal is not an Int64 coefficient");
        let narrow = |v: i128| i64::try_from(v).map_err(|_| corrupt());
        self.map_layout(
            |flat| {
                let FlatVector::Decimal128 { values, nulls, .. } = flat else {
                    exn::bail!(corrupt());
                };
                let mut out = MutableBuffer::<i64>::zeroed(values.len());
                for (row, (slot, &v)) in out.as_mut_slice().iter_mut().zip(&**values).enumerate() {
                    if nulls.as_ref().is_none_or(|bits| bits.is_set(row)) {
                        *slot = narrow(v)?;
                    }
                }
                Ok(FlatVector::Int64 {
                    values: out.freeze(),
                    nulls: nulls.clone(),
                })
            },
            |value| {
                Ok(match value {
                    ScalarValue::Decimal128(v, ..) => ScalarValue::Int64(narrow(*v)?),
                    ScalarValue::Null(_) => ScalarValue::Null(DataType::Int64),
                    _ => exn::bail!(corrupt()),
                })
            },
        )
    }

    /// Converts the stored values while keeping the layout. A dictionary shares its indices and
    /// converts only its values.
    fn map_layout<E>(
        &self,
        flat: impl FnOnce(&FlatVector) -> Result<FlatVector, E>,
        scalar: impl FnOnce(&ScalarValue) -> Result<ScalarValue, E>,
    ) -> Result<Vector, E> {
        Ok(match self {
            Self::Flat(values) => Self::Flat(flat(values)?),
            Self::Constant(c) => Self::new_constant(scalar(c.value())?, c.len),
            Self::Dictionary(d) => Self::Dictionary(DictionaryVector {
                indices: d.indices.clone(),
                values: Arc::new(flat(&d.values)?),
                nulls: d.nulls.clone(),
            }),
        })
    }

    pub fn new_constant(value: ScalarValue, len: usize) -> Self {
        Vector::Constant(ConstantVector::new(value, len))
    }

    pub fn new_null(data_type: DataType, len: usize) -> Self {
        Vector::Constant(ConstantVector::new(ScalarValue::Null(data_type), len))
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

/// Validates that an arena byte offset or length fits in `u32` (test-only).
#[cfg(feature = "test-utils")]
pub fn checked_arena_offset(value: usize) -> exn::Result<u32, VectorError> {
    checked_vector_u32(value, "arena")
}
