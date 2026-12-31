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

use goose_ir::VariantBuilder;
use goose_ir::VariantRef;

use crate::VectorError;
use crate::bitmap::MutableBitmap;
use crate::buffer::AlignedBuffer;
use crate::buffer::MutableBuffer;
use crate::vector::FlatVector;
use crate::vector::string_view::checked_vector_u32;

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
        self.try_append_variant_bytes_slice(bytes)?;
        Ok(())
    }

    pub fn try_append_variant_bytes_slice(
        &mut self,
        bytes: &[u8],
    ) -> exn::Result<VariantSlice, VectorError> {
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
        let slice = VariantSlice { offset, len };
        self.slices.push(slice);
        self.nulls.push(true);
        Ok(slice)
    }

    /// Reuses an existing `(offset, len)` span already stored in this builder's arena.
    pub fn try_append_slice(&mut self, slice: VariantSlice) -> exn::Result<(), VectorError> {
        let end = slice
            .offset
            .checked_add(slice.len)
            .ok_or_else(|| VectorError::overflow("Variant arena exceeds 32-bit size limit"))?;
        if end as usize > self.arena.len() {
            exn::bail!(VectorError::data_corruption(
                "VariantSlice out of bounds for builder arena"
            ));
        }
        self.try_reserve_slot()?;
        self.slices.push(slice);
        self.nulls.push(true);
        Ok(())
    }

    /// Returns the raw payload bytes previously stored at `slice` in this builder's arena.
    #[inline]
    pub fn slice_bytes(&self, slice: VariantSlice) -> &[u8] {
        slice.as_bytes(&self.arena)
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
        let retained = self.slices.as_slice()[..len]
            .iter()
            .map(|s| s.offset as usize + s.len as usize)
            .max()
            .unwrap_or(0);
        self.arena.truncate(retained);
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
