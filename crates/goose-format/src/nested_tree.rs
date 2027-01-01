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

//! Pre-order physical column tree (`goose.nested_tree.v1`) and `GOF1` parent-to-child page span
//! directory (`OFFSETS_FLAG_CHILD_SPANS`) for nested `Struct`, `List`, and `Map` `.goose` files.

use std::ops::Range;

use exn::Result;

use crate::FormatError;
use crate::paged::OFFSETS_MAGIC;
use crate::paged::OFFSETS_VERSION;
use crate::schema::GooseLogicalType;
use crate::schema::GooseSchema;
use crate::schema::PhysicalType;

/// Footer extension key encoding the pre-order child-count tree for nested `.goose` schemas.
pub const NESTED_TREE_EXTENSION_KEY: &str = "goose.nested_tree.v1";
/// Wire format version for [`NESTED_TREE_EXTENSION_KEY`].
pub const NESTED_TREE_VERSION: u8 = 1;
/// `GOF1` header flag bit (`flags = 1 << 1`) identifying a `List`/`Map` cumulative child-row page
/// span directory (`(page_count + 1)` little-endian `u64` cumulative offsets).
pub const OFFSETS_FLAG_CHILD_SPANS: u8 = 1 << 1;

const GOF1_HEADER_BYTES: usize = 12;

/// Validated pre-order physical column tree over a [`GooseSchema`] containing `Struct`, `List`,
/// and/or `Map` nodes.
///
/// Each node index corresponds 1-to-1 with `schema.fields[idx]`:
/// - `Struct` (`PhysicalType::Boolean`): stores validity bits (zero data bytes when all non-null)
///   and owns `child_counts[idx]` direct child subtrees in pre-order.
/// - `List` (`PhysicalType::UInt64`): stores non-negative per-row element counts (0 for null
///   lists), owns exactly `1` child subtree, and persists a `GOF1` [`ChildPageSpans`] sidecar.
/// - `Map` (`PhysicalType::UInt64`): stores non-negative per-row entry counts (0 for null maps),
///   owns exactly `2` child subtrees (`key` non-nullable, `value`), and persists a `GOF1`
///   [`ChildPageSpans`] sidecar.
/// - Primitive leaves own `0` children.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NestedTree {
    child_counts: Vec<u32>,
    parents: Vec<Option<usize>>,
    subtree_ends: Vec<usize>,
    roots: Vec<usize>,
    varlen_descendant: Vec<bool>,
}

impl NestedTree {
    /// Builds and validates a [`NestedTree`] from pre-order `child_counts` against `schema`.
    pub fn from_child_counts(
        child_counts: Vec<u32>,
        schema: &GooseSchema,
    ) -> Result<Self, FormatError> {
        let n = schema.fields.len();
        if child_counts.len() != n {
            exn::bail!(FormatError::data_corruption(format!(
                "Goose nested tree node count {} does not match schema column count {n}",
                child_counts.len()
            )));
        }
        struct WalkState<'a> {
            schema: &'a GooseSchema,
            child_counts: &'a [u32],
            parents: Vec<Option<usize>>,
            subtree_ends: Vec<usize>,
            varlen_descendant: Vec<bool>,
        }

        fn walk(
            idx: usize,
            parent: Option<usize>,
            in_varlen: bool,
            st: &mut WalkState<'_>,
        ) -> Result<usize, FormatError> {
            let n = st.schema.fields.len();
            if idx >= n {
                exn::bail!(FormatError::data_corruption(
                    "Truncated Goose nested tree pre-order sequence"
                ));
            }
            let field = &st.schema.fields[idx];
            let cc = st.child_counts[idx] as usize;
            let introduces_varlen = match &field.logical_type {
                GooseLogicalType::Struct => {
                    if field.physical_type != PhysicalType::Boolean {
                        exn::bail!(FormatError::data_corruption(
                            "Goose Struct node requires Boolean physical storage"
                        ));
                    }
                    false
                }
                GooseLogicalType::List => {
                    if field.physical_type != PhysicalType::UInt64 || cc != 1 {
                        exn::bail!(FormatError::data_corruption(
                            "Goose List node requires UInt64 physical storage and exactly 1 child"
                        ));
                    }
                    true
                }
                GooseLogicalType::Map => {
                    if field.physical_type != PhysicalType::UInt64 || cc != 2 {
                        exn::bail!(FormatError::data_corruption(
                            "Goose Map node requires UInt64 physical storage and exactly 2 children"
                        ));
                    }
                    let key_idx = idx + 1;
                    if key_idx >= n {
                        exn::bail!(FormatError::data_corruption(
                            "Truncated Goose Map key child"
                        ));
                    }
                    if st.schema.fields[key_idx].nullable {
                        exn::bail!(FormatError::data_corruption(
                            "Goose Map key child must be non-nullable"
                        ));
                    }
                    true
                }
                _ => {
                    if cc != 0 {
                        exn::bail!(FormatError::data_corruption(format!(
                            "Primitive Goose column '{}' cannot have {cc} nested children",
                            field.name
                        )));
                    }
                    false
                }
            };

            st.parents[idx] = parent;
            st.varlen_descendant[idx] = in_varlen;
            let child_varlen = in_varlen || introduces_varlen;
            let mut cursor = idx + 1;
            for _ in 0..cc {
                cursor = walk(cursor, Some(idx), child_varlen, st)?;
            }
            st.subtree_ends[idx] = cursor;
            Ok(cursor)
        }

        let mut st = WalkState {
            schema,
            child_counts: &child_counts,
            parents: vec![None; n],
            subtree_ends: vec![0usize; n],
            varlen_descendant: vec![false; n],
        };
        let mut roots = Vec::new();
        let mut cursor = 0usize;
        while cursor < n {
            roots.push(cursor);
            cursor = walk(cursor, None, false, &mut st)?;
        }

        let WalkState {
            parents,
            subtree_ends,
            varlen_descendant,
            ..
        } = st;
        Ok(Self {
            child_counts,
            parents,
            subtree_ends,
            roots,
            varlen_descendant,
        })
    }

    /// Encodes the tree as `[version: u8 = 1][node_count: u32 LE][child_counts: u32 LE ...]`.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(5 + self.child_counts.len() * 4);
        out.push(NESTED_TREE_VERSION);
        out.extend_from_slice(&(self.child_counts.len() as u32).to_le_bytes());
        for &c in &self.child_counts {
            out.extend_from_slice(&c.to_le_bytes());
        }
        out
    }

    /// Decodes and validates a [`NESTED_TREE_EXTENSION_KEY`] payload against `schema`.
    pub fn decode(bytes: &[u8], schema: &GooseSchema) -> Result<Self, FormatError> {
        if bytes.len() < 5 {
            exn::bail!(FormatError::data_corruption(
                "Truncated Goose nested tree extension header"
            ));
        }
        let version = bytes[0];
        if version != NESTED_TREE_VERSION {
            exn::bail!(FormatError::data_corruption(format!(
                "Unsupported Goose nested tree version {version}"
            )));
        }
        let node_count = u32::from_le_bytes(bytes[1..5].try_into().unwrap()) as usize;
        let expected_len = 5usize
            .checked_add(node_count.checked_mul(4).ok_or_else(|| {
                FormatError::data_corruption("Goose nested tree byte length overflow")
            })?)
            .ok_or_else(|| {
                FormatError::data_corruption("Goose nested tree byte length overflow")
            })?;
        if bytes.len() != expected_len {
            exn::bail!(FormatError::data_corruption(
                "Invalid Goose nested tree extension length"
            ));
        }
        let mut child_counts = Vec::with_capacity(node_count);
        for chunk in bytes[5..].as_chunks::<4>().0 {
            child_counts.push(u32::from_le_bytes(*chunk));
        }
        Self::from_child_counts(child_counts, schema)
    }

    #[inline]
    pub fn child_counts(&self) -> &[u32] {
        &self.child_counts
    }

    #[inline]
    pub fn roots(&self) -> &[usize] {
        &self.roots
    }

    #[inline]
    pub fn parent(&self, idx: usize) -> Option<usize> {
        self.parents.get(idx).copied().flatten()
    }

    /// Half-open pre-order physical column index range owned by node `idx` (including `idx`).
    #[inline]
    pub fn subtree_range(&self, idx: usize) -> Range<usize> {
        idx..self.subtree_ends[idx]
    }

    /// Immediate child column indices of node `idx` in schema order.
    pub fn children(&self, idx: usize) -> Vec<usize> {
        let count = self.child_counts[idx] as usize;
        let mut out = Vec::with_capacity(count);
        let mut cur = idx + 1;
        for _ in 0..count {
            out.push(cur);
            cur = self.subtree_ends[cur];
        }
        out
    }

    /// Whether node `idx` has at least one `List` or `Map` ancestor, meaning its stripe row count
    /// is driven by its ancestor lengths rather than the stripe's root row count.
    #[inline]
    pub fn is_variable_length_descendant(&self, idx: usize) -> bool {
        self.varlen_descendant.get(idx).copied().unwrap_or(false)
    }
}

/// Decodes the optional `goose.nested_tree.v1` footer extension.
pub(crate) fn decode_nested_tree_extension(
    extensions: &[(String, Vec<u8>)],
    schema: &GooseSchema,
    has_incompat_flag: bool,
) -> Result<Option<NestedTree>, FormatError> {
    let mut found: Option<&[u8]> = None;
    for (k, v) in extensions {
        if k == NESTED_TREE_EXTENSION_KEY {
            if found.is_some() {
                exn::bail!(FormatError::data_corruption(
                    "Duplicate Goose nested tree extension record"
                ));
            }
            found = Some(v.as_slice());
        }
    }
    let has_nested = schema.has_nested_types();
    if has_nested && !has_incompat_flag {
        exn::bail!(FormatError::data_corruption(
            "Nested Goose schema requires FILE_INCOMPAT_NESTED_TYPES trailer flag"
        ));
    }
    match found {
        Some(payload) => {
            if !has_incompat_flag {
                exn::bail!(FormatError::data_corruption(
                    "Goose nested tree extension requires FILE_INCOMPAT_NESTED_TYPES trailer flag"
                ));
            }
            Ok(Some(NestedTree::decode(payload, schema)?))
        }
        None => {
            if has_nested || has_incompat_flag {
                exn::bail!(FormatError::data_corruption(
                    "Missing goose.nested_tree.v1 extension for nested Goose file"
                ));
            }
            Ok(None)
        }
    }
}

/// Cumulative 64-bit child-row page spans persisted inside a `List` or `Map` column chunk's
/// `GOF1` (`StreamKind::VarlenOffsets`, `flags = OFFSETS_FLAG_CHILD_SPANS`) sidecar.
///
/// For parent page `p` (`0..page_count`), the child rows belonging to parent rows on page `p`
/// occupy the half-open child row range `[offsets[p], offsets[p + 1])`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChildPageSpans {
    offsets: Vec<u64>,
}

impl ChildPageSpans {
    /// Builds a validated [`ChildPageSpans`] directory from `page_count + 1` cumulative child-row
    /// offsets starting at `0`.
    pub fn new(offsets: Vec<u64>) -> Result<Self, FormatError> {
        if offsets.is_empty() || offsets[0] != 0 {
            exn::bail!(FormatError::data_corruption(
                "Goose child page spans must start with offset 0"
            ));
        }
        if !offsets.windows(2).all(|w| w[0] <= w[1]) {
            exn::bail!(FormatError::data_corruption(
                "Goose child page spans must be monotonically non-decreasing"
            ));
        }
        Ok(Self { offsets })
    }

    /// Encodes this directory as a `GOF1` block with `flags = OFFSETS_FLAG_CHILD_SPANS`.
    pub fn encode(&self) -> Result<Vec<u8>, FormatError> {
        let page_count = u32::try_from(self.offsets.len().saturating_sub(1))
            .map_err(|_| FormatError::overflow("Goose child page span count exceeds u32"))?;
        let mut out = Vec::with_capacity(GOF1_HEADER_BYTES + self.offsets.len() * 8);
        out.extend_from_slice(OFFSETS_MAGIC);
        out.extend_from_slice(&OFFSETS_VERSION.to_le_bytes());
        out.push(OFFSETS_FLAG_CHILD_SPANS);
        out.push(0); // reserved
        out.extend_from_slice(&page_count.to_le_bytes());
        for &off in &self.offsets {
            out.extend_from_slice(&off.to_le_bytes());
        }
        Ok(out)
    }

    /// Decodes and validates a `GOF1` child-page-span block against `expected_page_count`.
    pub fn decode(bytes: &[u8], expected_page_count: u32) -> Result<Self, FormatError> {
        if bytes.len() < GOF1_HEADER_BYTES {
            exn::bail!(FormatError::data_corruption(
                "Truncated Goose GOF1 child page spans header"
            ));
        }
        if &bytes[0..4] != OFFSETS_MAGIC {
            exn::bail!(FormatError::data_corruption(
                "Invalid Goose GOF1 child page spans magic"
            ));
        }
        let version = u16::from_le_bytes(bytes[4..6].try_into().unwrap());
        if version != OFFSETS_VERSION {
            exn::bail!(FormatError::data_corruption(format!(
                "Unsupported Goose GOF1 version {version}"
            )));
        }
        let flags = bytes[6];
        let reserved = bytes[7];
        if flags != OFFSETS_FLAG_CHILD_SPANS || reserved != 0 {
            exn::bail!(FormatError::data_corruption(format!(
                "Invalid Goose GOF1 child page spans flags=0x{flags:02x} reserved=0x{reserved:02x}"
            )));
        }
        let page_count = u32::from_le_bytes(bytes[8..12].try_into().unwrap());
        if page_count != expected_page_count {
            exn::bail!(FormatError::data_corruption(
                "Goose GOF1 child page spans page count mismatch"
            ));
        }
        let entries = (page_count as usize)
            .checked_add(1)
            .ok_or_else(|| FormatError::data_corruption("Goose child page spans count overflow"))?;
        let expected_len = GOF1_HEADER_BYTES
            .checked_add(entries.checked_mul(8).ok_or_else(|| {
                FormatError::data_corruption("Goose child page spans byte length overflow")
            })?)
            .ok_or_else(|| {
                FormatError::data_corruption("Goose child page spans byte length overflow")
            })?;
        if bytes.len() != expected_len {
            exn::bail!(FormatError::data_corruption(
                "Invalid Goose GOF1 child page spans payload length"
            ));
        }
        let mut offsets = Vec::with_capacity(entries);
        for chunk in bytes[GOF1_HEADER_BYTES..].as_chunks::<8>().0 {
            offsets.push(u64::from_le_bytes(*chunk));
        }
        Self::new(offsets)
    }

    #[inline]
    pub fn offsets(&self) -> &[u64] {
        &self.offsets
    }

    #[inline]
    pub fn page_count(&self) -> usize {
        self.offsets.len().saturating_sub(1)
    }

    #[inline]
    pub fn total_child_rows(&self) -> u64 {
        self.offsets.last().copied().unwrap_or(0)
    }

    /// Half-open child-row range `[start, end)` owned by parent page `parent_page_idx`.
    #[inline]
    pub fn child_row_range(&self, parent_page_idx: usize) -> Option<(u64, u64)> {
        let start = *self.offsets.get(parent_page_idx)?;
        let end = *self.offsets.get(parent_page_idx + 1)?;
        Some((start, end))
    }

    /// Half-open child page index range `[first_page, end_page)` covering all child rows owned by
    /// parent page `parent_page_idx` when child pages hold `child_page_rows` rows each (default
    /// `4,096`: `[c_p >> 12 .. (c_{p+1} + 4095) >> 12)`).
    ///
    /// Returns `Some(0..0)` when the parent page has zero child rows.
    pub fn child_page_range(
        &self,
        parent_page_idx: usize,
        child_page_rows: usize,
    ) -> Option<Range<usize>> {
        if child_page_rows == 0 {
            return None;
        }
        let (c_start, c_end) = self.child_row_range(parent_page_idx)?;
        if c_start == c_end {
            return Some(0..0);
        }
        let step = child_page_rows as u64;
        let first = (c_start / step) as usize;
        let end = c_end.div_ceil(step) as usize;
        Some(first..end)
    }
}
