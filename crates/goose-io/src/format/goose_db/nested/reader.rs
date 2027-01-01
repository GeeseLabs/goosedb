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

//! Arrow `StructArray`/`ListArray`/`MapArray` reader with sub-field projection pruning and `GOF1`
//! `ChildPageSpans` cross-level parent-to-child page pruning.

use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_array::LargeListArray;
use arrow_array::ListArray;
use arrow_array::MapArray;
use arrow_array::RecordBatch;
use arrow_array::RecordBatchOptions;
use arrow_array::StructArray;
use arrow_array::new_empty_array;
use arrow_buffer::OffsetBuffer;
use arrow_buffer::ScalarBuffer;
use arrow_schema::DataType as ArrowDataType;
use arrow_schema::Field as ArrowField;
use arrow_schema::Schema as ArrowSchema;
use bytes::Bytes;
use exn::Result;
use goose_format::ChildPageSpans;
use goose_format::NestedTree;
use goose_format::file::GooseFileView;
use goose_format::fsst::FsstTable;
use goose_format::paged::OffsetsBlock;
use goose_format::paged::PageDecodeScratch;
use goose_format::paged::PageDecompressor;
use goose_format::paged::PageEncoding;
use goose_format::paged::PageIndex;
use goose_format::paged::StripeDecomp;
use goose_format::schema::GooseLogicalType;
use goose_format::schema::PhysicalType;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::Schema;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::IoError;
use crate::format::arrow_batch::to_record_batch;
use crate::goose_db::codec::decode::ColumnDecodeContext;
use crate::goose_db::codec::decode::SharedDict;
use crate::goose_db::codec::decode::decode_dict_vector_with_fsst;
use crate::goose_db::codec::decode::decode_page;
use crate::goose_db::codec::decode::decode_sub_blocks;
use crate::goose_db::codec::schema::FormatResultExt as _;
use crate::goose_db::nested::NestedProjection;
use crate::goose_db::nested::bitmap_to_arrow_nulls;
use crate::goose_db::nested::goose_leaf_to_ir_field;
use crate::goose_db::nested::goose_nested_to_arrow_schema;

/// Exact per-physical-column I/O accounting returned by [`NestedGooseReader::read_stripe`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NestedReadStats {
    pub pages_read_per_col: Vec<usize>,
    pub bytes_read_per_col: Vec<u64>,
}

#[derive(Clone, Copy)]
enum NodeSelection<'a> {
    All,
    Pages(&'a [usize]),
    RowRanges(&'a [(u64, u64)]),
}

/// In-memory / byte-slice reader for nested `.goose` files supporting sub-field projection pruning
/// and `GOF1` `ChildPageSpans` cross-level parent-to-child page pruning.
pub struct NestedGooseReader {
    bytes: Bytes,
    view: GooseFileView,
    tree: NestedTree,
}

impl NestedGooseReader {
    /// Opens and validates a `.goose` file image (both flat and nested schemas are accepted).
    pub fn open_bytes(bytes: impl Into<Bytes>) -> Result<Self, IoError> {
        let bytes = bytes.into();
        let view = GooseFileView::open_from_tail(bytes.len() as u64, &bytes, |offset, size| {
            let start = usize::try_from(offset).map_err(|_| {
                goose_format::FormatError::data_corruption("Goose footer offset overflow")
            })?;
            let end = start
                .checked_add(size)
                .filter(|&e| e <= bytes.len())
                .ok_or_else(|| {
                    goose_format::FormatError::data_corruption("Truncated Goose footer payload")
                })?;
            Ok(bytes.slice(start..end))
        })
        .into_io()?;
        view.validate_all_stripes().into_io()?;
        let tree = match view.nested_tree() {
            Some(t) => t.clone(),
            None => NestedTree::from_child_counts(vec![0; view.schema.fields.len()], &view.schema)
                .into_io()?,
        };
        Ok(Self { bytes, view, tree })
    }

    #[inline]
    pub fn view(&self) -> &GooseFileView {
        &self.view
    }

    #[inline]
    pub fn tree(&self) -> &NestedTree {
        &self.tree
    }

    /// Reads one stripe into an Arrow [`RecordBatch`] under optional sub-field `projection` and
    /// optional pruned `selected_root_pages`, returning the batch alongside exact per-column I/O
    /// stats.
    pub fn read_stripe(
        &self,
        stripe_idx: usize,
        projection: Option<&NestedProjection>,
        selected_root_pages: Option<&[usize]>,
    ) -> Result<(RecordBatch, NestedReadStats), IoError> {
        let proj = match projection {
            Some(p) => p.clone(),
            None => NestedProjection::all(&self.tree),
        };
        let arrow_schema = Arc::new(goose_nested_to_arrow_schema(
            &self.view.schema,
            &self.tree,
            Some(&proj),
        )?);
        let mut stats = NestedReadStats {
            pages_read_per_col: vec![0; self.view.schema.fields.len()],
            bytes_read_per_col: vec![0; self.view.schema.fields.len()],
        };
        let sel = match selected_root_pages {
            Some(pages) => NodeSelection::Pages(pages),
            None => NodeSelection::All,
        };
        let mut arrays = Vec::new();
        for (&root_col, af) in self
            .tree
            .roots()
            .iter()
            .filter(|&&c| proj.is_included(c))
            .zip(arrow_schema.fields())
        {
            arrays.push(self.read_node(stripe_idx, root_col, af, &proj, sel, &mut stats)?);
        }
        let row_count = if let Some(first) = arrays.first() {
            first.len()
        } else {
            let sv = self.view.stripe(stripe_idx).into_io()?;
            match selected_root_pages {
                None => sv.num_rows() as usize,
                Some(pages) => {
                    if let Some(&first_root) = self.tree.roots().first() {
                        let cv = sv.column(first_root).into_io()?;
                        let p = cv.paged_meta_allow_empty(false).into_io()?;
                        let pgi = self.decode_page_index(&p)?;
                        pages.iter().try_fold(0usize, |acc, &pi| {
                            let pe = pgi.pages.get(pi).ok_or_else(|| {
                                IoError::new(
                                    ErrorCode::InvalidRequest,
                                    "Selected root page out of bounds",
                                )
                            })?;
                            Ok::<_, exn::Exn<IoError>>(acc + pe.num_rows as usize)
                        })?
                    } else {
                        0
                    }
                }
            }
        };
        let batch = RecordBatch::try_new_with_options(
            arrow_schema,
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(row_count)),
        )
        .map_err(|e| IoError::internal(format!("Nested RecordBatch assembly failed: {e}")))?;
        Ok((batch, stats))
    }

    fn slice_span(&self, span: &goose_format::stripe::BlockSpan) -> Result<Bytes, IoError> {
        let start = usize::try_from(span.offset)
            .map_err(|_| IoError::data_corruption("Goose block span offset overflow"))?;
        let end = start
            .checked_add(span.compressed_len as usize)
            .filter(|&e| e <= self.bytes.len())
            .ok_or_else(|| IoError::data_corruption("Truncated Goose block span"))?;
        let slice = self.bytes.slice(start..end);
        span.verify(&slice).into_io()?;
        Ok(slice)
    }

    fn decode_page_index(
        &self,
        p: &goose_format::paged::PagedColumnMeta,
    ) -> Result<PageIndex, IoError> {
        let pgi_bytes = self.slice_span(&p.page_index)?;
        PageIndex::decode(&pgi_bytes, p.page_count, p.data_len).into_io()
    }

    fn read_column_vector(
        &self,
        stripe_idx: usize,
        col_idx: usize,
        ir_field: &Field,
        sel: NodeSelection<'_>,
        stats: &mut NestedReadStats,
    ) -> Result<(Vector, Option<ChildPageSpans>, PageIndex), IoError> {
        let sv = self.view.stripe(stripe_idx).into_io()?;
        let cv = sv.column(col_idx).into_io()?;
        let is_varlen = self.tree.is_variable_length_descendant(col_idx);
        let p = cv.paged_meta_allow_empty(is_varlen).into_io()?;
        let pgi = self.decode_page_index(&p)?;
        let gf = &self.view.schema.fields[col_idx];
        let is_list_or_map = matches!(
            gf.logical_type,
            GooseLogicalType::List | GooseLogicalType::Map
        );
        let child_spans = if is_list_or_map && p.page_count > 0 {
            let span = p.offsets.ok_or_else(|| {
                IoError::data_corruption("Missing GOF1 ChildPageSpans on List/Map column")
            })?;
            let raw = self.slice_span(&span)?;
            Some(ChildPageSpans::decode(&raw, p.page_count).into_io()?)
        } else {
            None
        };
        if p.page_count == 0 {
            return Ok((Vector::new_null(ir_field.data_type.clone(), 0), None, pgi));
        }

        let mut page_starts = Vec::with_capacity(pgi.pages.len() + 1);
        let mut acc = 0u64;
        page_starts.push(0);
        for pe in &pgi.pages {
            acc += u64::from(pe.num_rows);
            page_starts.push(acc);
        }

        let (pages_to_read, range_slices) = match sel {
            NodeSelection::All => ((0..pgi.pages.len()).collect(), None),
            NodeSelection::Pages(ps) => {
                for &pi in ps {
                    if pi >= pgi.pages.len() {
                        exn::bail!(IoError::new(
                            ErrorCode::InvalidRequest,
                            "Selected page index out of bounds"
                        ));
                    }
                }
                (ps.to_vec(), None)
            }
            NodeSelection::RowRanges(ranges) => {
                let mut pages = Vec::new();
                let mut slices = Vec::new();
                for &(rs, re) in ranges {
                    if rs >= re {
                        continue;
                    }
                    if re > acc {
                        exn::bail!(IoError::data_corruption(
                            "Nested child row range exceeds column chunk row count"
                        ));
                    }
                    let mut p_idx = page_starts.partition_point(|&s| s <= rs) - 1;
                    while p_idx < pgi.pages.len() && page_starts[p_idx] < re {
                        let ps = page_starts[p_idx];
                        let pe = page_starts[p_idx + 1];
                        let lo = (rs.max(ps) - ps) as usize;
                        let hi = (re.min(pe) - ps) as usize;
                        let slot = match pages.iter().position(|&x| x == p_idx) {
                            Some(pos) => pos,
                            None => {
                                pages.push(p_idx);
                                pages.len() - 1
                            }
                        };
                        slices.push((slot, lo, hi - lo));
                        p_idx += 1;
                    }
                }
                (pages, Some(slices))
            }
        };

        if pages_to_read.is_empty() {
            return Ok((
                Vector::new_null(ir_field.data_type.clone(), 0),
                child_spans,
                pgi,
            ));
        }

        let fsst = match p.fsst {
            Some(span) => {
                let b = self.slice_span(&span)?;
                Some(FsstTable::deserialize(&b).into_io()?)
            }
            None => None,
        };
        let dict = match p.dict {
            Some(span) => {
                let b = self.slice_span(&span)?;
                let narrow = matches!(ir_field.data_type, DataType::Decimal(..))
                    && p.physical_type == PhysicalType::Int64;
                let v =
                    decode_dict_vector_with_fsst(&b, &ir_field.data_type, narrow, fsst.as_ref())?;
                Some(SharedDict::from_vector(v))
            }
            None => None,
        };
        let zstd_dict = match p.zstd_dict {
            Some(span) => Some(self.slice_span(&span)?),
            None => None,
        };
        let offsets_block = if !is_list_or_map {
            match p.offsets {
                Some(span) => {
                    let b = self.slice_span(&span)?;
                    Some(
                        OffsetsBlock::decode(b, p.page_count, ir_field.data_type == DataType::Utf8)
                            .into_io()?,
                    )
                }
                None => None,
            }
        } else {
            None
        };

        let mut decomp = PageDecompressor::new(zstd_dict.as_deref()).into_io()?;
        let mut decomp_ctx = StripeDecomp::default();
        let mut offsets_decomp = StripeDecomp::default();
        let mut scratch = PageDecodeScratch::default();
        let mut decoded_pages = Vec::with_capacity(pages_to_read.len());

        for &p_idx in &pages_to_read {
            let entry = &pgi.pages[p_idx];
            let start = (p.data_offset + u64::from(entry.rel_offset)) as usize;
            let end = start + entry.compressed_len as usize;
            let page_bytes = self
                .bytes
                .get(start..end)
                .ok_or_else(|| IoError::data_corruption("Truncated Goose page payload"))?;
            if crc32fast::hash(page_bytes) != entry.crc32 {
                exn::bail!(IoError::data_corruption("Invalid Goose page checksum"));
            }
            stats.pages_read_per_col[col_idx] += 1;
            stats.bytes_read_per_col[col_idx] += u64::from(entry.compressed_len);

            let page_offsets = offsets_block
                .as_ref()
                .map(|ob| {
                    ob.decode_page(
                        p_idx,
                        entry.num_rows as usize,
                        entry.null_count,
                        &mut decomp,
                        &mut offsets_decomp,
                        &mut scratch.tmp_u64,
                    )
                })
                .transpose()
                .into_io()?;

            let vec = if entry.encoding() == PageEncoding::SubBlocks {
                decode_sub_blocks(
                    page_bytes,
                    entry,
                    ir_field,
                    page_offsets.as_ref(),
                    &mut decomp,
                    &mut decomp_ctx,
                    &mut scratch,
                )?
            } else {
                let raw = decomp
                    .decompress(
                        page_bytes,
                        entry.uncompressed_len as usize,
                        entry.codec(),
                        &mut decomp_ctx,
                    )
                    .into_io()?;
                let ctx = ColumnDecodeContext {
                    field: ir_field,
                    physical_type: p.physical_type,
                    emit_narrow_i64: false,
                    dict: dict.as_ref(),
                    fsst: fsst.as_ref(),
                    page_offsets: page_offsets.as_ref(),
                };
                decode_page(raw, entry, ctx, &mut scratch)?
            };
            decoded_pages.push(vec);
        }

        let out = match range_slices {
            None => {
                if decoded_pages.len() == 1 {
                    decoded_pages.pop().unwrap()
                } else {
                    let refs: Vec<&Vector> = decoded_pages.iter().collect();
                    Vector::concat(&ir_field.data_type, &refs).map_err(IoError::from_vector)?
                }
            }
            Some(slices) => {
                let parts: Vec<Vector> = slices
                    .into_iter()
                    .map(|(slot, off, len)| decoded_pages[slot].slice(off, len))
                    .collect();
                if parts.len() == 1 {
                    parts.into_iter().next().unwrap()
                } else {
                    let refs: Vec<&Vector> = parts.iter().collect();
                    Vector::concat(&ir_field.data_type, &refs).map_err(IoError::from_vector)?
                }
            }
        };
        Ok((out, child_spans, pgi))
    }

    fn compute_child_ranges(
        &self,
        stripe_idx: usize,
        col_idx: usize,
        sel: NodeSelection<'_>,
        spans: Option<&ChildPageSpans>,
        pgi: &PageIndex,
        stats: &mut NestedReadStats,
    ) -> Result<Option<Vec<(u64, u64)>>, IoError> {
        match sel {
            NodeSelection::All => Ok(None),
            NodeSelection::Pages(ps) => {
                let Some(spans) = spans else {
                    return Ok(Some(Vec::new()));
                };
                let mut ranges = Vec::new();
                for &p in ps {
                    let (s, e) = spans.child_row_range(p).ok_or_else(|| {
                        IoError::data_corruption("Parent page index missing from ChildPageSpans")
                    })?;
                    if s < e {
                        merge_row_range(&mut ranges, s, e);
                    }
                }
                Ok(Some(ranges))
            }
            NodeSelection::RowRanges(parent_ranges) => {
                let Some(spans) = spans else {
                    return Ok(Some(Vec::new()));
                };
                let mut page_starts = Vec::with_capacity(pgi.pages.len() + 1);
                let mut acc = 0u64;
                page_starts.push(0);
                for pe in &pgi.pages {
                    acc += u64::from(pe.num_rows);
                    page_starts.push(acc);
                }
                let u64_field = Field::new("len", DataType::UInt64, true);
                let mut ranges = Vec::new();
                for &(rs, re) in parent_ranges {
                    if rs >= re {
                        continue;
                    }
                    let mut p_idx = page_starts.partition_point(|&s| s <= rs) - 1;
                    while p_idx < pgi.pages.len() && page_starts[p_idx] < re {
                        let ps = page_starts[p_idx];
                        let pe = page_starts[p_idx + 1];
                        let (base_c, end_c) = spans.child_row_range(p_idx).ok_or_else(|| {
                            IoError::data_corruption("Parent page missing from ChildPageSpans")
                        })?;
                        if rs <= ps && re >= pe {
                            if base_c < end_c {
                                merge_row_range(&mut ranges, base_c, end_c);
                            }
                        } else {
                            let lo = (rs.max(ps) - ps) as usize;
                            let hi = (re.min(pe) - ps) as usize;
                            let (pv, _, _) = self.read_column_vector(
                                stripe_idx,
                                col_idx,
                                &u64_field,
                                NodeSelection::Pages(&[p_idx]),
                                stats,
                            )?;
                            let (lens, pnulls) = extract_u64_lengths(&pv)?;
                            let mut c_lo = base_c;
                            for (i, &l) in lens.iter().enumerate().take(lo) {
                                if pnulls.as_ref().is_none_or(|b| b.is_set(i)) {
                                    c_lo += l;
                                }
                            }
                            let mut c_hi = c_lo;
                            for (i, &l) in lens.iter().enumerate().take(hi).skip(lo) {
                                if pnulls.as_ref().is_none_or(|b| b.is_set(i)) {
                                    c_hi += l;
                                }
                            }
                            if c_lo < c_hi {
                                merge_row_range(&mut ranges, c_lo, c_hi);
                            }
                        }
                        p_idx += 1;
                    }
                }
                Ok(Some(ranges))
            }
        }
    }

    fn read_node(
        &self,
        stripe_idx: usize,
        col_idx: usize,
        af: &ArrowField,
        proj: &NestedProjection,
        sel: NodeSelection<'_>,
        stats: &mut NestedReadStats,
    ) -> Result<ArrayRef, IoError> {
        let gf = &self.view.schema.fields[col_idx];
        match &gf.logical_type {
            GooseLogicalType::Struct => {
                let bool_field = Field::new(&gf.name, DataType::Boolean, gf.nullable);
                let (valid_vec, _, _) =
                    self.read_column_vector(stripe_idx, col_idx, &bool_field, sel, stats)?;
                let len = valid_vec.len();
                let nulls = bitmap_to_arrow_nulls(valid_vec.to_flat().nulls());
                let ArrowDataType::Struct(arrow_children) = af.data_type() else {
                    exn::bail!(IoError::internal("Expected Arrow Struct field"));
                };
                let mut child_arrays = Vec::with_capacity(arrow_children.len());
                for (child_col, child_af) in self
                    .tree
                    .children(col_idx)
                    .into_iter()
                    .filter(|&c| proj.is_included(c))
                    .zip(arrow_children.iter())
                {
                    child_arrays
                        .push(self.read_node(stripe_idx, child_col, child_af, proj, sel, stats)?);
                }
                let sa = if arrow_children.is_empty() {
                    StructArray::new_empty_fields(len, nulls)
                } else {
                    StructArray::try_new(arrow_children.clone(), child_arrays, nulls).map_err(
                        |e| IoError::internal(format!("StructArray assembly failed: {e}")),
                    )?
                };
                Ok(Arc::new(sa))
            }
            GooseLogicalType::List => {
                let u64_field = Field::new(&gf.name, DataType::UInt64, gf.nullable);
                let (len_vec, spans, pgi) =
                    self.read_column_vector(stripe_idx, col_idx, &u64_field, sel, stats)?;
                let (lengths, nulls_bm) = extract_u64_lengths(&len_vec)?;
                let nulls = bitmap_to_arrow_nulls(nulls_bm.as_ref());
                let child_ranges = self.compute_child_ranges(
                    stripe_idx,
                    col_idx,
                    sel,
                    spans.as_ref(),
                    &pgi,
                    stats,
                )?;
                let child_col = self.tree.children(col_idx)[0];
                let (item_field, is_large) = match af.data_type() {
                    ArrowDataType::List(f) => (f, false),
                    ArrowDataType::LargeList(f) => (f, true),
                    _ => exn::bail!(IoError::internal("Expected Arrow List/LargeList field")),
                };
                let child_arr = match &child_ranges {
                    Some(rs) if rs.is_empty() => new_empty_array(item_field.data_type()),
                    Some(rs) => self.read_node(
                        stripe_idx,
                        child_col,
                        item_field,
                        proj,
                        NodeSelection::RowRanges(rs),
                        stats,
                    )?,
                    None => self.read_node(
                        stripe_idx,
                        child_col,
                        item_field,
                        proj,
                        NodeSelection::All,
                        stats,
                    )?,
                };
                if is_large {
                    let mut offsets = Vec::with_capacity(lengths.len() + 1);
                    let mut acc = 0i64;
                    offsets.push(0i64);
                    for (i, &l) in lengths.iter().enumerate() {
                        if nulls_bm.as_ref().is_none_or(|b| b.is_set(i)) {
                            acc = acc
                                .checked_add(i64::try_from(l).map_err(|_| {
                                    IoError::overflow("LargeList offset exceeds i64")
                                })?)
                                .ok_or_else(|| IoError::overflow("LargeList offset overflow"))?;
                        }
                        offsets.push(acc);
                    }
                    let la = LargeListArray::try_new(
                        Arc::clone(item_field),
                        OffsetBuffer::new(ScalarBuffer::from(offsets)),
                        child_arr,
                        nulls,
                    )
                    .map_err(|e| {
                        IoError::internal(format!("LargeListArray assembly failed: {e}"))
                    })?;
                    Ok(Arc::new(la))
                } else {
                    let mut offsets = Vec::with_capacity(lengths.len() + 1);
                    let mut acc = 0i32;
                    offsets.push(0i32);
                    for (i, &l) in lengths.iter().enumerate() {
                        if nulls_bm.as_ref().is_none_or(|b| b.is_set(i)) {
                            acc = acc
                                .checked_add(
                                    i32::try_from(l).map_err(|_| {
                                        IoError::overflow("List offset exceeds i32")
                                    })?,
                                )
                                .ok_or_else(|| IoError::overflow("List offset overflow"))?;
                        }
                        offsets.push(acc);
                    }
                    let la = ListArray::try_new(
                        Arc::clone(item_field),
                        OffsetBuffer::new(ScalarBuffer::from(offsets)),
                        child_arr,
                        nulls,
                    )
                    .map_err(|e| IoError::internal(format!("ListArray assembly failed: {e}")))?;
                    Ok(Arc::new(la))
                }
            }
            GooseLogicalType::Map => {
                let u64_field = Field::new(&gf.name, DataType::UInt64, gf.nullable);
                let (len_vec, spans, pgi) =
                    self.read_column_vector(stripe_idx, col_idx, &u64_field, sel, stats)?;
                let (lengths, nulls_bm) = extract_u64_lengths(&len_vec)?;
                let nulls = bitmap_to_arrow_nulls(nulls_bm.as_ref());
                let child_ranges = self.compute_child_ranges(
                    stripe_idx,
                    col_idx,
                    sel,
                    spans.as_ref(),
                    &pgi,
                    stats,
                )?;
                let ArrowDataType::Map(entries_field, sorted) = af.data_type() else {
                    exn::bail!(IoError::internal("Expected Arrow Map field"));
                };
                let ArrowDataType::Struct(kv_fields) = entries_field.data_type() else {
                    exn::bail!(IoError::internal("Expected Arrow Map entries Struct"));
                };
                let kids = self.tree.children(col_idx);
                let (key_arr, val_arr) = match &child_ranges {
                    Some(rs) if rs.is_empty() => (
                        new_empty_array(kv_fields[0].data_type()),
                        new_empty_array(kv_fields[1].data_type()),
                    ),
                    Some(rs) => (
                        self.read_node(
                            stripe_idx,
                            kids[0],
                            &kv_fields[0],
                            proj,
                            NodeSelection::RowRanges(rs),
                            stats,
                        )?,
                        self.read_node(
                            stripe_idx,
                            kids[1],
                            &kv_fields[1],
                            proj,
                            NodeSelection::RowRanges(rs),
                            stats,
                        )?,
                    ),
                    None => (
                        self.read_node(
                            stripe_idx,
                            kids[0],
                            &kv_fields[0],
                            proj,
                            NodeSelection::All,
                            stats,
                        )?,
                        self.read_node(
                            stripe_idx,
                            kids[1],
                            &kv_fields[1],
                            proj,
                            NodeSelection::All,
                            stats,
                        )?,
                    ),
                };
                let entries = StructArray::try_new(kv_fields.clone(), vec![key_arr, val_arr], None)
                    .map_err(|e| IoError::internal(format!("Map entries Struct failed: {e}")))?;
                let mut offsets = Vec::with_capacity(lengths.len() + 1);
                let mut acc = 0i32;
                offsets.push(0i32);
                for (i, &l) in lengths.iter().enumerate() {
                    if nulls_bm.as_ref().is_none_or(|b| b.is_set(i)) {
                        acc = acc
                            .checked_add(
                                i32::try_from(l)
                                    .map_err(|_| IoError::overflow("Map offset exceeds i32"))?,
                            )
                            .ok_or_else(|| IoError::overflow("Map offset overflow"))?;
                    }
                    offsets.push(acc);
                }
                let ma = MapArray::try_new(
                    Arc::clone(entries_field),
                    OffsetBuffer::new(ScalarBuffer::from(offsets)),
                    entries,
                    nulls,
                    *sorted,
                )
                .map_err(|e| IoError::internal(format!("MapArray assembly failed: {e}")))?;
                Ok(Arc::new(ma))
            }
            _ => {
                let ir_field = goose_leaf_to_ir_field(gf)?;
                let (vec, _, _) =
                    self.read_column_vector(stripe_idx, col_idx, &ir_field, sel, stats)?;
                if vec.is_empty() {
                    return Ok(new_empty_array(af.data_type()));
                }
                let single_schema = Arc::new(ArrowSchema::new(vec![Arc::new(af.clone())]));
                let ir_schema = Arc::new(Schema::new(vec![ir_field]));
                let rv = RowVector::new(ir_schema, vec![vec]).map_err(IoError::from_vector)?;
                let rb = to_record_batch(&single_schema, &rv)?;
                Ok(Arc::clone(rb.column(0)))
            }
        }
    }
}

fn merge_row_range(ranges: &mut Vec<(u64, u64)>, s: u64, e: u64) {
    if let Some(last) = ranges.last_mut()
        && s <= last.1
    {
        last.1 = last.1.max(e);
        return;
    }
    ranges.push((s, e));
}

fn extract_u64_lengths(vec: &Vector) -> Result<(Vec<u64>, Option<Bitmap>), IoError> {
    let flat = vec.to_flat();
    let FlatVector::UInt64 { values, nulls } = flat else {
        exn::bail!(IoError::data_corruption(
            "Expected UInt64 lengths vector for List/Map column"
        ));
    };
    Ok((values.as_slice().to_vec(), nulls))
}
