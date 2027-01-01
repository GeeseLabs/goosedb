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

//! Coalesced 4 KiB sub-page random row fetch (`fetch_rows`) for `.goose` files.
//!
//! Resolves ascending `row_ids` in O(log N_stripes) per stripe transition, loads required `PGI1`
//! and sidecar spans in one coalesced pass, plans minimal sub-page tile/row ranges via
//! [`goose_format::paged::plan_page_fetch`], executes 4 KiB-coalesced local or remote range
//! reads, and transparently falls back to full-page inflate whenever `PageCodec != None`.

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use exn::Result;
use goose_format::paged::FETCH_COALESCE_GAP_BYTES;
use goose_format::paged::PageDecompressor;
use goose_format::paged::PageEncoding;
use goose_format::paged::PageEntry;
use goose_format::paged::PageFetchPlan;
use goose_format::paged::PageFetchStrategy;
use goose_format::paged::PageRowSelection;
use goose_format::paged::StripeRowSelection;
use goose_format::paged::group_stripe_rows_by_page;
use goose_format::paged::low_bits_mask;
use goose_format::paged::plan_page_fetch;
use goose_format::paged::read_packed_bits;
use goose_format::paged::resolve_stripe_rows;
use goose_format::schema::PhysicalType;
use goose_format::stripe::BlockSpan;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_vector::AlignedBuffer;
use goose_vector::BinaryViewBuilder;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::StringViewBuilder;
use goose_vector::Vector;

use crate::IoError;
use crate::goose_db::GooseFileView;
use crate::goose_db::codec::schema::FormatResultExt as _;
use crate::goose_db::fsst::FsstTable;
use crate::goose_db::paged::ColumnDecodeContext;
use crate::goose_db::paged::OffsetsBlock;
use crate::goose_db::paged::PageDecodeScratch;
use crate::goose_db::paged::PageIndex;
use crate::goose_db::paged::SharedDict;
use crate::goose_db::paged::StripeDecomp;
use crate::goose_db::paged::decode_dict_vector_with_fsst;
use crate::goose_db::paged::decode_page_selected;
use crate::goose_db::paged::decode_sub_block_raw;
use crate::goose_db::root::LocationReader;

struct LoadedColSidecars {
    page_index: PageIndex,
    offsets: Option<OffsetsBlock>,
    dict: Option<SharedDict>,
    fsst: Option<FsstTable>,
    zstd_dict: Option<Bytes>,
}

struct PlannedPageRead {
    stripe_group_idx: usize,
    out_col_idx: usize,
    selection: PageRowSelection,
    plan: PageFetchPlan,
    /// First range index in the flat data-read request vector.
    range_start: usize,
}

fn check_span_crc(bytes: &[u8], span: &BlockSpan, label: &str) -> Result<(), IoError> {
    if crc32fast::hash(bytes) != span.crc32 {
        exn::bail!(IoError::data_corruption(format!(
            "Goose {label} checksum mismatch"
        )));
    }
    Ok(())
}

/// Fetches ascending `row_ids` for projected column indices `cols` from a single `.goose` file,
/// returning `(batch, physical_bytes_read)`.
pub(crate) fn fetch_rows_with_stats(
    reader: &LocationReader,
    key: &str,
    file: &GooseFileView,
    row_ids: &[u64],
    cols: &[usize],
) -> Result<(RowVector, u64), IoError> {
    let out_schema = Arc::new(file.ir_schema.project(cols).map_err(IoError::from)?);
    if row_ids.is_empty() {
        let empty_cols = out_schema
            .fields
            .iter()
            .map(|f| Vector::new_null(f.data_type.clone(), 0))
            .collect();
        let batch =
            RowVector::new_with_rows(out_schema, empty_cols, 0).map_err(IoError::from_vector)?;
        return Ok((batch, 0));
    }

    let num_stripes = file.num_stripes();
    let mut stripe_rows = Vec::with_capacity(num_stripes);
    for s_idx in 0..num_stripes {
        stripe_rows.push(file.stripe(s_idx)?.num_rows());
    }
    let stripe_groups: Vec<StripeRowSelection> =
        resolve_stripe_rows(row_ids, &stripe_rows).into_io()?;

    if cols.is_empty() {
        let batch = RowVector::new_with_rows(out_schema, Vec::new(), row_ids.len())
            .map_err(IoError::from_vector)?;
        return Ok((batch, 0));
    }

    // Pass 1: Coalesced load of required PGI1 / GOF1 / Dictionary / FSST / ZstdDict sidecars.
    let mut meta_ranges: Vec<(u64, usize)> = Vec::new();
    struct MetaSlot {
        pgi_idx: usize,
        pgi_span: BlockSpan,
        offsets_idx: Option<(usize, BlockSpan)>,
        dict_idx: Option<(usize, BlockSpan)>,
        fsst_idx: Option<(usize, BlockSpan)>,
        zstd_idx: Option<(usize, BlockSpan)>,
        physical_type: PhysicalType,
        page_count: u32,
        data_offset: u64,
        data_len: u64,
    }
    let mut meta_slots: Vec<Vec<MetaSlot>> = Vec::with_capacity(stripe_groups.len());
    for group in &stripe_groups {
        let sv = file.stripe(group.stripe_idx)?;
        let mut col_slots = Vec::with_capacity(cols.len());
        for &col_idx in cols {
            let cv = sv.column(col_idx).into_io()?;
            let pm = cv.paged_meta().into_io()?;
            let pgi_idx = meta_ranges.len();
            meta_ranges.push((pm.page_index.offset, pm.page_index.compressed_len as usize));
            let offsets_idx = pm.offsets.map(|span| {
                let i = meta_ranges.len();
                meta_ranges.push((span.offset, span.compressed_len as usize));
                (i, span)
            });
            let dict_idx = pm.dict.map(|span| {
                let i = meta_ranges.len();
                meta_ranges.push((span.offset, span.compressed_len as usize));
                (i, span)
            });
            let fsst_idx = pm.fsst.map(|span| {
                let i = meta_ranges.len();
                meta_ranges.push((span.offset, span.compressed_len as usize));
                (i, span)
            });
            let zstd_idx = pm.zstd_dict.map(|span| {
                let i = meta_ranges.len();
                meta_ranges.push((span.offset, span.compressed_len as usize));
                (i, span)
            });
            col_slots.push(MetaSlot {
                pgi_idx,
                pgi_span: pm.page_index,
                offsets_idx,
                dict_idx,
                fsst_idx,
                zstd_idx,
                physical_type: pm.physical_type,
                page_count: pm.page_count,
                data_offset: pm.data_offset,
                data_len: pm.data_len,
            });
        }
        meta_slots.push(col_slots);
    }

    let (meta_bufs, meta_bytes) =
        reader.read_ranges_coalesced_with_gap(key, &meta_ranges, FETCH_COALESCE_GAP_BYTES)?;
    let mut total_bytes = meta_bytes;

    let mut sidecars: Vec<Vec<LoadedColSidecars>> = Vec::with_capacity(stripe_groups.len());
    for (g_idx, col_slots) in meta_slots.iter().enumerate() {
        let mut loaded_cols = Vec::with_capacity(cols.len());
        for (out_c, slot) in col_slots.iter().enumerate() {
            let field = &file.ir_schema.fields[cols[out_c]];
            let pgi_bytes = &meta_bufs[slot.pgi_idx];
            check_span_crc(pgi_bytes, &slot.pgi_span, "page index")?;
            let page_index =
                PageIndex::decode(pgi_bytes, slot.page_count, slot.data_len).into_io()?;
            if page_index.pages.len() != slot.page_count as usize {
                exn::bail!(IoError::data_corruption("Goose page index count mismatch"));
            }
            let offsets = match slot.offsets_idx {
                Some((idx, span)) => {
                    let b = meta_bufs[idx].clone();
                    check_span_crc(&b, &span, "offsets")?;
                    Some(
                        OffsetsBlock::decode(
                            b,
                            slot.page_count,
                            matches!(field.data_type, DataType::Utf8),
                        )
                        .into_io()?,
                    )
                }
                None => None,
            };
            let fsst = match slot.fsst_idx {
                Some((idx, span)) => {
                    let b = &meta_bufs[idx];
                    check_span_crc(b, &span, "fsst table")?;
                    Some(FsstTable::deserialize(b).into_io()?)
                }
                None => None,
            };
            let dict = match slot.dict_idx {
                Some((idx, span)) => {
                    let b = &meta_bufs[idx];
                    check_span_crc(b, &span, "dictionary")?;
                    let narrow_dec = matches!(field.data_type, DataType::Decimal(..))
                        && slot.physical_type == PhysicalType::Int64;
                    let vec = decode_dict_vector_with_fsst(
                        b,
                        &field.data_type,
                        narrow_dec,
                        fsst.as_ref(),
                    )?;
                    Some(SharedDict::from_vector(vec))
                }
                None => None,
            };
            let zstd_dict = match slot.zstd_idx {
                Some((idx, span)) => {
                    let b = meta_bufs[idx].clone();
                    check_span_crc(&b, &span, "zstd dict")?;
                    Some(b)
                }
                None => None,
            };
            let _ = g_idx;
            loaded_cols.push(LoadedColSidecars {
                page_index,
                offsets,
                dict,
                fsst,
                zstd_dict,
            });
        }
        sidecars.push(loaded_cols);
    }

    // Pass 2: Plan minimal sub-page ranges across every touched (stripe, col, page).
    let mut decomp_ctx = StripeDecomp::new();
    let mut plain_decomp = PageDecompressor::new(None).into_io()?;
    let mut data_ranges: Vec<(u64, usize)> = Vec::new();
    let mut planned_reads: Vec<PlannedPageRead> = Vec::new();
    let mut tmp_plan_ranges = Vec::new();

    for (g_idx, group) in stripe_groups.iter().enumerate() {
        for (out_c, slot) in meta_slots[g_idx].iter().enumerate() {
            let sc = &sidecars[g_idx][out_c];
            let page_sels = group_stripe_rows_by_page(&group.items, &sc.page_index).into_io()?;
            for sel in page_sels {
                let entry = &sc.page_index.pages[sel.page_idx];
                let offsets_view = match &sc.offsets {
                    Some(ob) => Some(
                        ob.view_page(
                            sel.page_idx,
                            entry.num_rows as usize,
                            &mut plain_decomp,
                            &mut decomp_ctx,
                        )
                        .into_io()?,
                    ),
                    None => None,
                };
                let plan = plan_page_fetch(
                    slot.data_offset,
                    sel.page_idx,
                    entry,
                    slot.physical_type,
                    &sel.rows,
                    sel.tile_mask,
                    offsets_view.as_ref(),
                )
                .into_io()?;
                let range_start = data_ranges.len();
                tmp_plan_ranges.clear();
                plan.push_ranges(&mut tmp_plan_ranges);
                for r in &tmp_plan_ranges {
                    data_ranges.push((r.offset, r.len));
                }
                planned_reads.push(PlannedPageRead {
                    stripe_group_idx: g_idx,
                    out_col_idx: out_c,
                    selection: sel,
                    plan,
                    range_start,
                });
            }
        }
    }

    // Pass 3: Single 4 KiB-coalesced read of all planned sub-page / page ranges.
    let (data_bufs, data_bytes) =
        reader.read_ranges_coalesced_with_gap(key, &data_ranges, FETCH_COALESCE_GAP_BYTES)?;
    total_bytes = total_bytes.saturating_add(data_bytes);

    // Pass 4: Decode only the requested rows per (stripe, col, page) in ascending output order.
    let mut col_parts: Vec<Vec<Vector>> = (0..cols.len()).map(|_| Vec::new()).collect();
    let mut scratch = PageDecodeScratch::new();
    let mut active_rows_buf: Vec<u32> = Vec::new();

    for read in planned_reads {
        let g_idx = read.stripe_group_idx;
        let out_c = read.out_col_idx;
        let field = &file.ir_schema.fields[cols[out_c]];
        let slot = &meta_slots[g_idx][out_c];
        let sc = &sidecars[g_idx][out_c];
        let entry = &sc.page_index.pages[read.selection.page_idx];
        let mut page_decomp = PageDecompressor::new(sc.zstd_dict.as_deref()).into_io()?;
        let mut offsets_decomp_ctx = StripeDecomp::new();

        let vec = decode_planned_page_rows(
            &read,
            &data_bufs,
            entry,
            field,
            slot.physical_type,
            sc,
            &mut FetchDecodeState {
                decomp: &mut page_decomp,
                decomp_ctx: &mut decomp_ctx,
                offsets_decomp: &mut plain_decomp,
                offsets_decomp_ctx: &mut offsets_decomp_ctx,
                scratch: &mut scratch,
                active_rows: &mut active_rows_buf,
            },
        )?;
        col_parts[out_c].push(vec);
    }

    let mut out_cols = Vec::with_capacity(cols.len());
    for (out_c, mut parts) in col_parts.into_iter().enumerate() {
        let dt = &out_schema.fields[out_c].data_type;
        let vec = if parts.len() == 1 {
            parts.pop().unwrap()
        } else {
            let refs: Vec<&Vector> = parts.iter().collect();
            Vector::concat(dt, &refs).map_err(IoError::from_vector)?
        };
        out_cols.push(vec);
    }

    let batch = RowVector::new_with_rows(out_schema, out_cols, row_ids.len())
        .map_err(IoError::from_vector)?;
    Ok((batch, total_bytes))
}

struct FetchDecodeState<'a> {
    decomp: &'a mut PageDecompressor,
    decomp_ctx: &'a mut StripeDecomp,
    offsets_decomp: &'a mut PageDecompressor,
    offsets_decomp_ctx: &'a mut StripeDecomp,
    scratch: &'a mut PageDecodeScratch,
    active_rows: &'a mut Vec<u32>,
}

fn decode_planned_page_rows(
    read: &PlannedPageRead,
    data_bufs: &[Bytes],
    entry: &PageEntry,
    field: &Field,
    physical_type: PhysicalType,
    sc: &LoadedColSidecars,
    state: &mut FetchDecodeState<'_>,
) -> Result<Vector, IoError> {
    let rows = &read.selection.rows;
    let out_len = rows.len();
    let dt = &field.data_type;

    match &read.plan.strategy {
        PageFetchStrategy::AllNull => Ok(Vector::new_null(dt.clone(), out_len)),
        PageFetchStrategy::FullPage { .. } => {
            let buf = &data_bufs[read.range_start];
            if crc32fast::hash(buf) != entry.crc32 {
                exn::bail!(IoError::data_corruption("Goose page checksum mismatch"));
            }
            let raw = state
                .decomp
                .decompress(
                    buf,
                    entry.uncompressed_len as usize,
                    entry.codec(),
                    state.decomp_ctx,
                )
                .into_io()?;
            let decoded_offsets = match &sc.offsets {
                Some(ob) => Some(
                    ob.decode_page(
                        read.selection.page_idx,
                        entry.num_rows as usize,
                        entry.null_count,
                        state.offsets_decomp,
                        state.offsets_decomp_ctx,
                        &mut state.scratch.tmp_u64,
                    )
                    .into_io()?,
                ),
                None => None,
            };
            state.active_rows.clear();
            state
                .active_rows
                .extend(rows.iter().map(|&(_, r)| u32::from(r)));
            decode_page_selected(
                raw,
                entry,
                ColumnDecodeContext {
                    field,
                    physical_type,
                    emit_narrow_i64: false,
                    dict: sc.dict.as_ref(),
                    fsst: sc.fsst.as_ref(),
                    page_offsets: decoded_offsets.as_ref(),
                },
                state.active_rows,
                state.scratch,
            )
        }
        PageFetchStrategy::SubBlocks { blocks } => {
            let decoded_offsets = match &sc.offsets {
                Some(ob) => Some(
                    ob.decode_page(
                        read.selection.page_idx,
                        entry.num_rows as usize,
                        entry.null_count,
                        state.offsets_decomp,
                        state.offsets_decomp_ctx,
                        &mut state.scratch.tmp_u64,
                    )
                    .into_io()?,
                ),
                None => None,
            };
            let sub_blocks = entry.sub_blocks();
            let mut parts = Vec::with_capacity(blocks.len());
            let mut cursor = 0usize;
            for (idx, &(sb_idx, sb_start, _)) in blocks.iter().enumerate() {
                let sb = &sub_blocks[sb_idx];
                let sb_end = sb_start.saturating_add(sb.num_rows);
                state.active_rows.clear();
                while cursor < rows.len() && u32::from(rows[cursor].1) < sb_end {
                    let r = u32::from(rows[cursor].1);
                    if r >= sb_start {
                        state.active_rows.push(r - sb_start);
                    }
                    cursor += 1;
                }
                if state.active_rows.is_empty() {
                    continue;
                }
                let raw_sb = &data_bufs[read.range_start + idx];
                let vec = decode_sub_block_raw(
                    raw_sb,
                    sb,
                    field,
                    decoded_offsets.as_ref().map(|po| (po, sb_start as usize)),
                    state.decomp,
                    state.decomp_ctx,
                    state.scratch,
                )?;
                parts.push(vec.take(state.active_rows));
            }
            if parts.len() == 1 {
                Ok(parts.pop().unwrap())
            } else {
                let refs: Vec<&Vector> = parts.iter().collect();
                Vector::concat(dt, &refs).map_err(IoError::from_vector)
            }
        }
        PageFetchStrategy::ForBitPackSubPage {
            bit_width,
            null_word_ranges,
            tile_ranges,
            ..
        } => {
            let hdr = &data_bufs[read.range_start];
            if hdr.len() < 9 || hdr[8] != *bit_width {
                exn::bail!(IoError::data_corruption(
                    "ForBitPack sub-page header mismatch"
                ));
            }
            let base = i64::from_le_bytes(hdr[0..8].try_into().unwrap()) as u64;
            let null_words = build_tile_buf_map(
                null_word_ranges,
                &data_bufs[read.range_start + 1..read.range_start + 1 + null_word_ranges.len()],
            );
            let tile_base = read.range_start + 1 + null_word_ranges.len();
            let tile_bufs = build_tile_buf_map(
                tile_ranges,
                &data_bufs[tile_base..tile_base + tile_ranges.len()],
            );
            let mask = low_bits_mask(*bit_width);
            let bw_usize = usize::from(*bit_width);
            let (nulls, mut raw_u64) = (
                collect_subpage_nulls(rows, &null_words),
                Vec::with_capacity(out_len),
            );
            for &(_, r) in rows {
                let tile_idx = (r >> 6) as u8;
                let lane = usize::from(r & 63);
                let delta = if *bit_width == 0 {
                    0
                } else {
                    let slice = tile_bufs.get(&tile_idx).ok_or_else(|| {
                        IoError::internal("Missing planned ForBitPack tile slice")
                    })?;
                    read_packed_bits(slice, lane * bw_usize, mask)
                };
                raw_u64.push(base.wrapping_add(delta));
            }
            build_int_like_vector(dt, physical_type, &mut raw_u64, nulls)
        }
        PageFetchStrategy::DictBitPackSubPage {
            bit_width,
            null_word_ranges,
            tile_ranges,
            ..
        } => {
            let hdr = &data_bufs[read.range_start];
            if hdr.is_empty() || hdr[0] != *bit_width {
                exn::bail!(IoError::data_corruption(
                    "DictBitPack sub-page header mismatch"
                ));
            }
            let dict = sc.dict.as_ref().ok_or_else(|| {
                IoError::data_corruption("DictBitPack sub-page missing dictionary sidecar")
            })?;
            let dict_vec = dict.vector();
            let dict_len = dict_vec.len();
            let null_words = build_tile_buf_map(
                null_word_ranges,
                &data_bufs[read.range_start + 1..read.range_start + 1 + null_word_ranges.len()],
            );
            let tile_base = read.range_start + 1 + null_word_ranges.len();
            let tile_bufs = build_tile_buf_map(
                tile_ranges,
                &data_bufs[tile_base..tile_base + tile_ranges.len()],
            );
            let mask = low_bits_mask(*bit_width);
            let bw_usize = usize::from(*bit_width);
            let nulls = collect_subpage_nulls(rows, &null_words);
            let mut codes = MutableBuffer::<u32>::with_capacity(out_len);
            for (slot, &(_, r)) in rows.iter().enumerate() {
                if nulls.as_ref().is_some_and(|bm| !bm.is_set(slot)) {
                    codes.push(0u32);
                    continue;
                }
                let tile_idx = (r >> 6) as u8;
                let lane = usize::from(r & 63);
                let code = if *bit_width == 0 {
                    0u32
                } else {
                    let slice = tile_bufs.get(&tile_idx).ok_or_else(|| {
                        IoError::internal("Missing planned DictBitPack tile slice")
                    })?;
                    read_packed_bits(slice, lane * bw_usize, mask) as u32
                };
                if code as usize >= dict_len {
                    exn::bail!(IoError::data_corruption("DictBitPack code out of bounds"));
                }
                codes.push(code);
            }
            Ok(crate::goose_db::codec::decode::materialize_dict_vector(
                dict,
                codes.freeze(),
                nulls,
                false,
            ))
        }
        PageFetchStrategy::PlainFixedSubPage {
            elem_bytes,
            null_word_ranges,
            tile_ranges,
        } => {
            let null_words = build_tile_buf_map(
                null_word_ranges,
                &data_bufs[read.range_start..read.range_start + null_word_ranges.len()],
            );
            let tile_base = read.range_start + null_word_ranges.len();
            let tile_bufs = build_tile_buf_map(
                tile_ranges,
                &data_bufs[tile_base..tile_base + tile_ranges.len()],
            );
            let nulls = collect_subpage_nulls(rows, &null_words);
            decode_plain_fixed_subpage(dt, physical_type, *elem_bytes, rows, &tile_bufs, nulls)
        }
        PageFetchStrategy::VarlenSplitSubPage { row_ranges } => {
            let mut buf_cursor = read.range_start;
            let is_fsst = entry.encoding() == PageEncoding::Fsst;
            let fsst = if is_fsst {
                Some(sc.fsst.as_ref().ok_or_else(|| {
                    IoError::data_corruption("FSST sub-page missing FSST table sidecar")
                })?)
            } else {
                None
            };
            let mut fsst_tmp = Vec::new();
            match dt {
                DataType::Utf8 => {
                    let mut builder = StringViewBuilder::with_capacity(out_len);
                    for opt_range in row_ranges {
                        let Some(range) = opt_range else {
                            builder.append_null();
                            continue;
                        };
                        let raw_bytes: &[u8] = if range.len == 0 {
                            &[]
                        } else {
                            let b = &data_bufs[buf_cursor];
                            buf_cursor += 1;
                            if let Some(tbl) = fsst {
                                let (end, _) =
                                    tbl.decode_into_padded(b, &mut fsst_tmp, 0).into_io()?;
                                &fsst_tmp[..end]
                            } else {
                                b.as_ref()
                            }
                        };
                        let s = std::str::from_utf8(raw_bytes).map_err(|_| {
                            IoError::data_corruption("Invalid UTF-8 in Goose sub-page fetch")
                        })?;
                        builder
                            .try_append_str(s)
                            .map_err(|e| IoError::internal(e.to_string()))?;
                    }
                    Ok(Vector::Flat(builder.finish()))
                }
                DataType::Binary => {
                    let mut builder = BinaryViewBuilder::with_capacity(out_len);
                    for opt_range in row_ranges {
                        let Some(range) = opt_range else {
                            builder.append_null();
                            continue;
                        };
                        let raw_bytes: &[u8] = if range.len == 0 {
                            &[]
                        } else {
                            let b = &data_bufs[buf_cursor];
                            buf_cursor += 1;
                            if let Some(tbl) = fsst {
                                let (end, _) =
                                    tbl.decode_into_padded(b, &mut fsst_tmp, 0).into_io()?;
                                &fsst_tmp[..end]
                            } else {
                                b.as_ref()
                            }
                        };
                        builder
                            .try_append(raw_bytes)
                            .map_err(|e| IoError::internal(e.to_string()))?;
                    }
                    Ok(Vector::Flat(builder.finish()))
                }
                _ => exn::bail!(IoError::data_corruption(
                    "Varlen split sub-page on non-bytes column"
                )),
            }
        }
    }
}

fn build_tile_buf_map<'a>(
    planned: &[(u8, goose_format::paged::ByteFetchRange)],
    bufs: &'a [Bytes],
) -> HashMap<u8, &'a [u8]> {
    let mut map = HashMap::with_capacity(planned.len());
    for (&(tile_idx, _), buf) in planned.iter().zip(bufs) {
        map.insert(tile_idx, buf.as_ref());
    }
    map
}

fn collect_subpage_nulls(rows: &[(usize, u16)], null_words: &HashMap<u8, &[u8]>) -> Option<Bitmap> {
    if null_words.is_empty() {
        return None;
    }
    let mut buf = MutableBuffer::<u64>::zeroed(rows.len().div_ceil(64));
    let dst = buf.as_mut_slice();
    let mut any_null = false;
    for (slot, &(_, r)) in rows.iter().enumerate() {
        let tile_idx = (r >> 6) as u8;
        let lane = usize::from(r & 63);
        let valid = null_words.get(&tile_idx).is_some_and(|word_bytes| {
            word_bytes
                .get(lane >> 3)
                .is_some_and(|&b| (b & (1u8 << (lane & 7))) != 0)
        });
        if valid {
            dst[slot >> 6] |= 1u64 << (slot & 63);
        } else {
            any_null = true;
        }
    }
    any_null.then(|| Bitmap::from_raw_words(buf.freeze(), rows.len()))
}

fn build_int_like_vector(
    dt: &DataType,
    physical_type: PhysicalType,
    vals: &mut [u64],
    nulls: Option<Bitmap>,
) -> Result<Vector, IoError> {
    let len = vals.len();
    let flat = match dt {
        DataType::Int8 => FlatVector::Int8 {
            values: AlignedBuffer::from_fn(len, |i| vals[i] as i8),
            nulls,
        },
        DataType::Int16 => FlatVector::Int16 {
            values: AlignedBuffer::from_fn(len, |i| vals[i] as i16),
            nulls,
        },
        DataType::Int32 => FlatVector::Int32 {
            values: AlignedBuffer::from_fn(len, |i| vals[i] as i32),
            nulls,
        },
        DataType::Int64 => FlatVector::Int64 {
            values: AlignedBuffer::from_fn(len, |i| vals[i] as i64),
            nulls,
        },
        DataType::UInt8 => FlatVector::UInt8 {
            values: AlignedBuffer::from_fn(len, |i| vals[i] as u8),
            nulls,
        },
        DataType::UInt16 => FlatVector::UInt16 {
            values: AlignedBuffer::from_fn(len, |i| vals[i] as u16),
            nulls,
        },
        DataType::UInt32 => FlatVector::UInt32 {
            values: AlignedBuffer::from_fn(len, |i| vals[i] as u32),
            nulls,
        },
        DataType::UInt64 => FlatVector::UInt64 {
            values: AlignedBuffer::from_slice(vals),
            nulls,
        },
        DataType::Date32 => FlatVector::Date32 {
            values: AlignedBuffer::from_fn(len, |i| vals[i] as i32),
            nulls,
        },
        DataType::TimestampMicros => {
            let mut out = Vec::with_capacity(len);
            for (i, &v) in vals.iter().enumerate() {
                if nulls.as_ref().is_some_and(|bm| !bm.is_set(i)) {
                    out.push(0i64);
                } else {
                    out.push(goose_format::schema::nanos_to_micros(v as i64));
                }
            }
            FlatVector::TimestampMicros {
                values: AlignedBuffer::from_slice(&out),
                nulls,
            }
        }
        DataType::Decimal(p, s) if physical_type == PhysicalType::Int64 => FlatVector::Decimal128 {
            precision: *p,
            scale: *s,
            values: AlignedBuffer::from_fn(len, |i| i128::from(vals[i] as i64)),
            nulls,
        },
        _ => {
            let scalars: Vec<ScalarValue> = vals
                .iter()
                .enumerate()
                .map(|(i, &v)| {
                    if nulls.as_ref().is_some_and(|bm| !bm.is_set(i)) {
                        ScalarValue::Null(dt.clone())
                    } else {
                        ScalarValue::Int64(v as i64)
                    }
                })
                .collect();
            return Vector::from_scalars(dt, &scalars).map_err(IoError::from_vector);
        }
    };
    Ok(Vector::Flat(flat))
}

fn decode_plain_fixed_subpage(
    dt: &DataType,
    physical_type: PhysicalType,
    elem_bytes: usize,
    rows: &[(usize, u16)],
    tile_bufs: &HashMap<u8, &[u8]>,
    nulls: Option<Bitmap>,
) -> Result<Vector, IoError> {
    let read_slice = |r: u16| -> Result<&[u8], IoError> {
        let tile_idx = (r >> 6) as u8;
        let lane = usize::from(r & 63);
        let tile = tile_bufs
            .get(&tile_idx)
            .ok_or_else(|| IoError::internal("Missing planned Plain fixed tile slice"))?;
        let off = lane * elem_bytes;
        tile.get(off..off + elem_bytes)
            .ok_or_else(|| IoError::data_corruption("Truncated Plain fixed tile slice").into())
    };

    match dt {
        DataType::Float32 if elem_bytes == 4 => {
            let mut vals = Vec::with_capacity(rows.len());
            for &(_, r) in rows {
                let s = read_slice(r)?;
                vals.push(f32::from_le_bytes(s.try_into().unwrap()));
            }
            Ok(Vector::Flat(FlatVector::Float32 {
                values: AlignedBuffer::from_slice(&vals),
                nulls,
            }))
        }
        DataType::Float64 if elem_bytes == 8 => {
            let mut vals = Vec::with_capacity(rows.len());
            for &(_, r) in rows {
                let s = read_slice(r)?;
                vals.push(f64::from_le_bytes(s.try_into().unwrap()));
            }
            Ok(Vector::Flat(FlatVector::Float64 {
                values: AlignedBuffer::from_slice(&vals),
                nulls,
            }))
        }
        DataType::Decimal(p, s) if elem_bytes == 16 => {
            let mut vals = Vec::with_capacity(rows.len());
            for &(_, r) in rows {
                let b = read_slice(r)?;
                vals.push(i128::from_le_bytes(b.try_into().unwrap()));
            }
            Ok(Vector::Flat(FlatVector::Decimal128 {
                precision: *p,
                scale: *s,
                values: AlignedBuffer::from_slice(&vals),
                nulls,
            }))
        }
        DataType::TimestampMicros if elem_bytes == 16 => {
            let mut vals = Vec::with_capacity(rows.len());
            for (i, &(_, r)) in rows.iter().enumerate() {
                if nulls.as_ref().is_some_and(|bm| !bm.is_set(i)) {
                    vals.push(0i64);
                } else {
                    let b = read_slice(r)?;
                    let ns = i128::from_le_bytes(b.try_into().unwrap());
                    vals.push(goose_format::schema::nanos_i128_to_micros(ns).into_io()?);
                }
            }
            Ok(Vector::Flat(FlatVector::TimestampMicros {
                values: AlignedBuffer::from_slice(&vals),
                nulls,
            }))
        }
        _ => {
            let mut raw = Vec::with_capacity(rows.len());
            for &(_, r) in rows {
                let b = read_slice(r)?;
                let v = match elem_bytes {
                    1 => u64::from(b[0]),
                    2 => u64::from(u16::from_le_bytes(b.try_into().unwrap())),
                    4 => u64::from(u32::from_le_bytes(b.try_into().unwrap())),
                    8 => u64::from_le_bytes(b.try_into().unwrap()),
                    _ => exn::bail!(IoError::data_corruption("Unsupported Plain fixed width")),
                };
                raw.push(v);
            }
            build_int_like_vector(dt, physical_type, &mut raw, nulls)
        }
    }
}
