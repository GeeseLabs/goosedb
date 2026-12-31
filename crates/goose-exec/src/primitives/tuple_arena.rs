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

//! Shared paged row-slot layout, paged row-block storage, append-only variable-length
//! byte arenas, deduplicating slab index, column-to-row page packing, and row-to-columnar
//! gather kernels for hash aggregation and hash join operators.
//!
//! The table reservation covers operator-owned arenas and row blocks, including
//! adopted slabs. Standalone arenas or row blocks can instead own their own
//! `MemoryReservation` charge and admit capacity atomically before growth.

pub(crate) mod arena;
pub(crate) mod blocks;
pub(crate) mod gather;
pub(crate) mod layout;
pub(crate) mod pack;
pub(crate) mod slab_index;

pub use crate::primitives::tuple_arena::arena::MAX_UTF8_PAGE_BYTES;
pub use crate::primitives::tuple_arena::arena::MIN_UTF8_PAGE_BYTES;
pub use crate::primitives::tuple_arena::arena::TupleArena;
pub(crate) use crate::primitives::tuple_arena::arena::buffer_bytes;
pub(crate) use crate::primitives::tuple_arena::arena::eq_arena_views;
pub(crate) use crate::primitives::tuple_arena::arena::eq_view_against_buffers;
pub(crate) use crate::primitives::tuple_arena::arena::paged_bytes_allocated;
pub(crate) use crate::primitives::tuple_arena::arena::rebase_string_view;
pub(crate) use crate::primitives::tuple_arena::arena::shared_arc_buffers_bytes;
pub(crate) use crate::primitives::tuple_arena::arena::string_buffers_total_bytes;
pub use crate::primitives::tuple_arena::blocks::PagedRowBlocks;
pub(crate) use crate::primitives::tuple_arena::gather::RowGatherSource;
pub(crate) use crate::primitives::tuple_arena::gather::VariantBacking;
pub(crate) use crate::primitives::tuple_arena::gather::gather_row_ids;
pub(crate) use crate::primitives::tuple_arena::gather::gather_row_range;
pub(crate) use crate::primitives::tuple_arena::layout::PagedRowGeometry;
pub(crate) use crate::primitives::tuple_arena::layout::RowColKind;
pub(crate) use crate::primitives::tuple_arena::layout::RowSlotLayout;
pub(crate) use crate::primitives::tuple_arena::layout::read_bit;
pub(crate) use crate::primitives::tuple_arena::layout::read_fixed_word;
pub(crate) use crate::primitives::tuple_arena::layout::read_string_view_at;
pub(crate) use crate::primitives::tuple_arena::layout::set_bit;
pub(crate) use crate::primitives::tuple_arena::layout::write_bit;
pub(crate) use crate::primitives::tuple_arena::layout::write_fixed_word;
pub(crate) use crate::primitives::tuple_arena::layout::write_string_view_at;
pub(crate) use crate::primitives::tuple_arena::pack::LOCAL_VAR_BUF_FLAG;
pub(crate) use crate::primitives::tuple_arena::pack::PackColSpec;
pub(crate) use crate::primitives::tuple_arena::pack::PagePackDest;
pub(crate) use crate::primitives::tuple_arena::pack::SrcRows;
pub(crate) use crate::primitives::tuple_arena::pack::pack_column_into_page;
pub(crate) use crate::primitives::tuple_arena::pack::rebase_local_page_heaps;
pub(crate) use crate::primitives::tuple_arena::pack::rebase_row_slot_views;
pub(crate) use crate::primitives::tuple_arena::slab_index::SharedVarMap;
pub(crate) use crate::primitives::tuple_arena::slab_index::StringSlabIndex;
pub(crate) use crate::primitives::tuple_arena::slab_index::register_shared_var_buffers;
pub(crate) use crate::primitives::tuple_arena::slab_index::shareable_var_buffers;
