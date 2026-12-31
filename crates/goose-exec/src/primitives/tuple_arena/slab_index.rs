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

//! Deduplicating `StringBuffer` slab index and zero-copy input slab sharing shared by
//! hash aggregation (`StringArena`) and hash join (`TupleContainer`) tuple stores.

use goose_ir::hash::TableMap;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::primitives::tuple_arena::layout::RowColKind;

/// Sparse dictionary slabs above this size are repacked instead of retained whole.
pub(crate) const SPARSE_DICT_SLAB_LIMIT: usize = 64 * 1024;

/// Zero-copy `StringBuffer` remapping table for one `(batch, column)` variable-length input.
/// Out-of-line `StringView`s reuse pre-registered shared `StringBuffer`s by remapping
/// `buf_idx` without copying string bytes.
pub(crate) struct SharedVarMap {
    pub(crate) mapping: Vec<u32>,
    pub(crate) identity: bool,
}

impl SharedVarMap {
    #[inline(always)]
    pub(crate) fn remap_view(&self, mut view: StringView) -> StringView {
        if !self.identity && !view.is_inline() {
            let (id, _) = view.out_of_line_loc();
            view.set_buf_idx(self.mapping[id as usize]);
        }
        view
    }
}

/// Identity-keyed deduplicating index over a growing `Vec<StringBuffer>`.
///
/// Serves both lazy contiguous-slice lookup/rollback in `StringArena` and eager batch-wide
/// buffer deduplication in `register_shared_var_buffers`.
#[derive(Default)]
pub(crate) struct StringSlabIndex {
    map: TableMap<(usize, usize), u32>,
    indexed: usize,
}

impl StringSlabIndex {
    /// Approximate heap footprint of the index's hash-table buckets.
    pub(crate) fn map_allocated_bytes(&self) -> usize {
        if self.map.capacity() == 0 {
            0
        } else {
            self.map.capacity().next_power_of_two() * (size_of::<((usize, usize), u32)>() + 1) + 16
        }
    }

    /// Finds the starting buffer index where `needle` already appears contiguously inside
    /// `buffers` (by `StringBuffer::identity_key`), lazily populating the hash index once
    /// `buffers` has at least 16 entries.
    pub(crate) fn find_contiguous(
        &mut self,
        buffers: &[StringBuffer],
        needle: &[StringBuffer],
    ) -> Option<u32> {
        if needle.len() > buffers.len() {
            return None;
        }
        if buffers.len() >= 16 && !needle.is_empty() {
            for (idx, buffer) in buffers.iter().enumerate().skip(self.indexed) {
                self.map.entry(buffer.identity_key()).or_insert(idx as u32);
            }
            self.indexed = buffers.len();
            let first = *self.map.get(&needle[0].identity_key())?;
            if buffers[first as usize..]
                .iter()
                .take(needle.len())
                .map(StringBuffer::identity_key)
                .eq(needle.iter().map(StringBuffer::identity_key))
            {
                return Some(first);
            }
        }
        buffers
            .windows(needle.len())
            .position(|w| {
                w.iter()
                    .zip(needle)
                    .all(|(a, b)| a.identity_key() == b.identity_key())
            })
            .map(|pos| u32::try_from(pos).expect("too many string buffers"))
    }

    /// Drops any indexed entries at or beyond `len` after rolling back adopted buffers.
    pub(crate) fn truncate(&mut self, len: usize) {
        if self.indexed > len {
            self.map.retain(|_, index| (*index as usize) < len);
            self.indexed = len;
        }
    }

    pub(crate) fn clear(&mut self) {
        self.map.clear();
        self.indexed = 0;
    }

    pub(crate) fn reset(&mut self) {
        self.map = TableMap::default();
        self.indexed = 0;
    }

    /// Registers every `StringBuffer` in `buffers` into `backing` (deduplicating by
    /// `identity_key`), rejecting indices that overflow `u32` or collide with `forbidden_mask`.
    pub(crate) fn register_slice(
        &mut self,
        backing: &mut Vec<StringBuffer>,
        buffers: &[StringBuffer],
        forbidden_mask: u32,
    ) -> exn::Result<SharedVarMap, ExecError> {
        let mut mapping = Vec::with_capacity(buffers.len());
        let mut identity = true;
        for (i, buf) in buffers.iter().enumerate() {
            let id = match self.map.entry(buf.identity_key()) {
                std::collections::hash_map::Entry::Occupied(e) => *e.get(),
                std::collections::hash_map::Entry::Vacant(e) => {
                    let id = u32::try_from(backing.len()).map_err(|_| {
                        ExecError::overflow("Too many shared string buffers during tuple pack")
                    })?;
                    if (id & forbidden_mask) != 0 {
                        return Err(exn::Exn::new(ExecError::overflow(
                            "Too many shared string buffers during tuple pack",
                        )));
                    }
                    backing.push(buf.clone());
                    *e.insert(id)
                }
            };
            if id as usize != i {
                identity = false;
            }
            mapping.push(id);
        }
        self.indexed = backing.len();
        Ok(SharedVarMap { mapping, identity })
    }
}

/// Returns the backing `StringBuffer` slice when `col` is eligible for zero-copy slab sharing
/// rather than repacking (single source of truth for both estimation and buffer registration).
pub(crate) fn shareable_var_buffers(
    col: &Vector,
    active: usize,
    filtered_sparse: bool,
) -> Option<&[StringBuffer]> {
    match col {
        Vector::Flat(FlatVector::Utf8 { buffers, .. } | FlatVector::Binary { buffers, .. }) => {
            let slab_bytes: usize = buffers.iter().map(|b| b.len()).sum();
            (!(filtered_sparse && slab_bytes > SPARSE_DICT_SLAB_LIMIT))
                .then_some(buffers.as_slice())
        }
        Vector::Dictionary(dict) => match dict.values.as_ref() {
            FlatVector::Utf8 { views, buffers, .. } => {
                let slab_bytes: usize = buffers.iter().map(|b| b.len()).sum();
                (!(slab_bytes > SPARSE_DICT_SLAB_LIMIT && active < views.len()))
                    .then_some(buffers.as_slice())
            }
            FlatVector::Binary { views, buffers, .. } => {
                let slab_bytes: usize = buffers.iter().map(|b| b.len()).sum();
                (!(slab_bytes > SPARSE_DICT_SLAB_LIMIT && active < views.len()))
                    .then_some(buffers.as_slice())
            }
            _ => None,
        },
        Vector::Constant(_) | Vector::Flat(_) => None,
    }
}

pub(crate) type SharedVarRegistration = (Vec<StringBuffer>, Vec<Vec<Option<SharedVarMap>>>);

/// Pre-registers non-sparse `StringBuffer`s across `batches` for the selected `kept_orig`
/// columns so out-of-line `Utf8`/`Binary` views pack zero-copy without duplicating slabs.
pub(crate) fn register_shared_var_buffers(
    batches: &[RowVector],
    kept_orig: &[usize],
    kinds: &[RowColKind],
    has_string_cols: bool,
    forbidden_mask: u32,
) -> exn::Result<SharedVarRegistration, ExecError> {
    let num_batches = batches.len();
    let num_slots = kept_orig.len();
    if !has_string_cols || num_batches == 0 {
        return Ok((Vec::new(), Vec::new()));
    }
    let mut backing: Vec<StringBuffer> = Vec::new();
    let mut index = StringSlabIndex::default();
    let mut maps: Vec<Vec<Option<SharedVarMap>>> = Vec::with_capacity(num_batches);
    for batch in batches {
        let active = batch.active_rows();
        let filtered_sparse =
            batch.selection.is_some() && active.saturating_mul(4) < batch.num_rows;
        let mut row_maps = Vec::with_capacity(num_slots);
        for (slot, &orig) in kept_orig.iter().enumerate() {
            if !matches!(kinds[slot], RowColKind::Utf8 | RowColKind::Binary) {
                row_maps.push(None);
                continue;
            }
            let entry = shareable_var_buffers(&batch.columns[orig], active, filtered_sparse)
                .map(|buffers| index.register_slice(&mut backing, buffers, forbidden_mask))
                .transpose()?;
            row_maps.push(entry);
        }
        maps.push(row_maps);
    }
    Ok((backing, maps))
}
