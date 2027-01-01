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

//! Pure sub-page random row-fetch planning (`RowFetchPlan`) and 4 KiB alignment-window range
//! coalescing for `.goose` files.

use exn::Result;

use crate::FormatError;
use crate::paged::OffsetsPageView;
use crate::paged::PAGE_ROWS;
use crate::paged::PageCodec;
use crate::paged::PageEncoding;
use crate::paged::PageEntry;
use crate::paged::PageIndex;
use crate::paged::PageLayout;
use crate::schema::PhysicalType;

/// Default gap/alignment window (4 KiB) for coalescing adjacent sub-page byte fetches across both
/// local batched `pread`/`io_uring` and remote `ObjectStore` Range reads.
pub const FETCH_COALESCE_GAP_BYTES: u64 = 4_096;

/// Maximum merged physical span for a single coalesced fetch window (16 MiB).
pub const FETCH_MAX_COALESCED_SPAN_BYTES: u64 = 16 << 20;

/// Single file-absolute byte range `[offset, offset + len)` requested by a sub-page fetch plan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ByteFetchRange {
    pub offset: u64,
    pub len: usize,
}

/// One resolved row lookup mapped into its stripe.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RowLookupItem {
    /// Position of this row in the caller's `row_ids` slice.
    pub output_idx: usize,
    /// Zero-based row index inside its stripe.
    pub local_row: u32,
}

/// Ascending subset of caller `row_ids` that fall inside a single stripe.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StripeRowSelection {
    pub stripe_idx: usize,
    pub stripe_first_row: u64,
    pub items: Vec<RowLookupItem>,
}

/// Ascending subset of stripe rows that fall inside a single page of a column.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PageRowSelection {
    pub page_idx: usize,
    /// Bit `t` (`0..64`) is set iff at least one requested row falls in 64-lane tile `t`.
    pub tile_mask: u64,
    /// Pairs `(output_idx, in_page_row)`.
    pub rows: Vec<(usize, u16)>,
}

/// Resolves monotonically non-decreasing `row_ids` across `stripe_rows` in O(log N_stripes) per
/// stripe transition.
pub fn resolve_stripe_rows(
    row_ids: &[u64],
    stripe_rows: &[u64],
) -> Result<Vec<StripeRowSelection>, FormatError> {
    if row_ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut stripe_ends = Vec::with_capacity(stripe_rows.len());
    let mut total = 0u64;
    for &n in stripe_rows {
        total = total
            .checked_add(n)
            .ok_or_else(|| FormatError::overflow("Goose file row count exceeds u64"))?;
        stripe_ends.push(total);
    }

    let mut groups: Vec<StripeRowSelection> = Vec::new();
    let mut prev_id = 0u64;
    let mut cur_stripe = usize::MAX;
    let mut cur_start = 0u64;
    let mut cur_end = 0u64;

    for (output_idx, &row_id) in row_ids.iter().enumerate() {
        if output_idx > 0 && row_id < prev_id {
            exn::bail!(FormatError::invalid_input(
                "fetch_rows requires ascending row_ids"
            ));
        }
        if row_id >= total {
            exn::bail!(FormatError::invalid_input(format!(
                "Row id {row_id} out of bounds for table with {total} rows"
            )));
        }
        prev_id = row_id;

        if cur_stripe == usize::MAX || row_id >= cur_end {
            // Find the first stripe whose exclusive end exceeds `row_id`.
            let s_idx = stripe_ends.partition_point(|&end| end <= row_id);
            cur_stripe = s_idx;
            cur_end = stripe_ends[s_idx];
            cur_start = if s_idx == 0 {
                0
            } else {
                stripe_ends[s_idx - 1]
            };
            groups.push(StripeRowSelection {
                stripe_idx: s_idx,
                stripe_first_row: cur_start,
                items: Vec::new(),
            });
        }
        let local_row = u32::try_from(row_id - cur_start)
            .map_err(|_| FormatError::overflow("Stripe local row exceeds u32"))?;
        groups.last_mut().unwrap().items.push(RowLookupItem {
            output_idx,
            local_row,
        });
    }
    Ok(groups)
}

/// Groups stripe-local ascending row lookups into page-level selections using the fast
/// `(local_row >> 12, local_row & 4095)` mapping when the page index uses standard 4,096-row
/// pages, or exact prefix sums otherwise.
pub fn group_stripe_rows_by_page(
    items: &[RowLookupItem],
    page_index: &PageIndex,
) -> Result<Vec<PageRowSelection>, FormatError> {
    if items.is_empty() {
        return Ok(Vec::new());
    }
    let pages = &page_index.pages;
    if pages.is_empty() {
        exn::bail!(FormatError::data_corruption(
            "Empty Goose page index for non-empty row fetch"
        ));
    }
    let uniform_4096 = pages.len() == 1
        || pages[..pages.len() - 1]
            .iter()
            .all(|p| p.num_rows as usize == PAGE_ROWS);

    let mut out: Vec<PageRowSelection> = Vec::new();
    if uniform_4096 {
        for &item in items {
            let page_idx = (item.local_row >> 12) as usize;
            let in_page = (item.local_row & 4095) as u16;
            let Some(page) = pages.get(page_idx) else {
                exn::bail!(FormatError::data_corruption(
                    "Row lookup page index out of bounds"
                ));
            };
            if u32::from(in_page) >= page.num_rows {
                exn::bail!(FormatError::data_corruption(
                    "Row lookup in-page offset out of bounds"
                ));
            }
            let tile_bit = 1u64 << (in_page >> 6);
            if out.last().is_some_and(|g| g.page_idx == page_idx) {
                let g = out.last_mut().unwrap();
                g.tile_mask |= tile_bit;
                g.rows.push((item.output_idx, in_page));
            } else {
                out.push(PageRowSelection {
                    page_idx,
                    tile_mask: tile_bit,
                    rows: vec![(item.output_idx, in_page)],
                });
            }
        }
        return Ok(out);
    }

    let mut page_ends = Vec::with_capacity(pages.len());
    let mut acc = 0u32;
    for p in pages {
        acc = acc
            .checked_add(p.num_rows)
            .ok_or_else(|| FormatError::data_corruption("Goose page row count overflow"))?;
        page_ends.push(acc);
    }
    for &item in items {
        let page_idx = page_ends.partition_point(|&end| end <= item.local_row);
        if page_idx >= pages.len() {
            exn::bail!(FormatError::data_corruption(
                "Row lookup exceeds page index row count"
            ));
        }
        let page_start = if page_idx == 0 {
            0
        } else {
            page_ends[page_idx - 1]
        };
        let in_page = u16::try_from(item.local_row - page_start)
            .map_err(|_| FormatError::overflow("In-page row index exceeds u16"))?;
        let tile_bit = if (in_page >> 6) < 64 {
            1u64 << (in_page >> 6)
        } else {
            0
        };
        if out.last().is_some_and(|g| g.page_idx == page_idx) {
            let g = out.last_mut().unwrap();
            g.tile_mask |= tile_bit;
            g.rows.push((item.output_idx, in_page));
        } else {
            out.push(PageRowSelection {
                page_idx,
                tile_mask: tile_bit,
                rows: vec![(item.output_idx, in_page)],
            });
        }
    }
    Ok(out)
}

/// Strategy chosen by [`plan_page_fetch`] for reading a subset of rows from one page.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PageFetchStrategy {
    /// Every row in this page is NULL; requires zero data I/O.
    AllNull,
    /// Read the full physical page (used for `PageCodec != None`, small `<= 4 KiB` pages, or
    /// streaming encodings without direct sub-page byte addressing).
    FullPage { range: ByteFetchRange },
    /// Read only the touched physical sub-blocks of a `PageEncoding::SubBlocks` page.
    /// Each entry is `(sub_block_idx, sub_block_start_row, range)`.
    SubBlocks {
        blocks: Vec<(usize, u32, ByteFetchRange)>,
    },
    /// Sub-page random read of an uncompressed `ForBitPack` page: reads the 9-byte FOR header,
    /// optional 8-byte `NullHeader` words for touched tiles, and exact `8 * bw`-byte tile slices.
    ForBitPackSubPage {
        bit_width: u8,
        header_range: ByteFetchRange,
        null_word_ranges: Vec<(u8, ByteFetchRange)>,
        tile_ranges: Vec<(u8, ByteFetchRange)>,
    },
    /// Sub-page random read of an uncompressed `DictBitPack` page: reads the 1-byte width header,
    /// optional 8-byte `NullHeader` words for touched tiles, and exact `8 * bw`-byte tile slices.
    DictBitPackSubPage {
        bit_width: u8,
        header_range: ByteFetchRange,
        null_word_ranges: Vec<(u8, ByteFetchRange)>,
        tile_ranges: Vec<(u8, ByteFetchRange)>,
    },
    /// Sub-page random read of an uncompressed fixed-width `Plain` page: reads optional 8-byte
    /// `NullHeader` words and exact `tile_rows * elem_bytes` slices for touched tiles.
    PlainFixedSubPage {
        elem_bytes: usize,
        null_word_ranges: Vec<(u8, ByteFetchRange)>,
        tile_ranges: Vec<(u8, ByteFetchRange)>,
    },
    /// Sub-page random read of an uncompressed `GOF1`-addressed variable-width (`Plain` / `Fsst`)
    /// page: reads only the exact `[start, end)` byte range of each requested non-null row.
    VarlenSplitSubPage {
        /// Parallel to `rows`: `None` for NULL rows, `Some(range)` for non-null rows.
        row_ranges: Vec<Option<ByteFetchRange>>,
    },
}

/// Complete sub-page byte-fetch plan for one page of one column.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PageFetchPlan {
    pub page_idx: usize,
    pub strategy: PageFetchStrategy,
}

impl PageFetchPlan {
    /// Appends every physical byte range required by this page plan into `out`.
    pub fn push_ranges(&self, out: &mut Vec<ByteFetchRange>) {
        match &self.strategy {
            PageFetchStrategy::AllNull => {}
            PageFetchStrategy::FullPage { range } => out.push(*range),
            PageFetchStrategy::SubBlocks { blocks } => {
                for &(_, _, range) in blocks {
                    out.push(range);
                }
            }
            PageFetchStrategy::ForBitPackSubPage {
                header_range,
                null_word_ranges,
                tile_ranges,
                ..
            }
            | PageFetchStrategy::DictBitPackSubPage {
                header_range,
                null_word_ranges,
                tile_ranges,
                ..
            } => {
                out.push(*header_range);
                for &(_, range) in null_word_ranges {
                    out.push(range);
                }
                for &(_, range) in tile_ranges {
                    out.push(range);
                }
            }
            PageFetchStrategy::PlainFixedSubPage {
                null_word_ranges,
                tile_ranges,
                ..
            } => {
                for &(_, range) in null_word_ranges {
                    out.push(range);
                }
                for &(_, range) in tile_ranges {
                    out.push(range);
                }
            }
            PageFetchStrategy::VarlenSplitSubPage { row_ranges } => {
                for range in row_ranges.iter().flatten() {
                    if range.len > 0 {
                        out.push(*range);
                    }
                }
            }
        }
    }
}

fn null_header_len(num_rows: usize, null_count: u32) -> (usize, bool) {
    if null_count == 0 || null_count as usize >= num_rows {
        (1, false)
    } else {
        (1 + num_rows.div_ceil(8), true)
    }
}

fn touched_tiles(tile_mask: u64) -> impl Iterator<Item = u8> {
    (0u8..64).filter(move |&t| (tile_mask & (1u64 << t)) != 0)
}

fn build_null_word_ranges(
    page_offset: u64,
    num_rows: usize,
    has_null_bitmap: bool,
    tile_mask: u64,
) -> Vec<(u8, ByteFetchRange)> {
    if !has_null_bitmap {
        return Vec::new();
    }
    let total_bitmap_bytes = num_rows.div_ceil(8);
    touched_tiles(tile_mask)
        .filter_map(|t| {
            let off = usize::from(t) * 8;
            if off >= total_bitmap_bytes {
                return None;
            }
            let len = (total_bitmap_bytes - off).min(8);
            Some((
                t,
                ByteFetchRange {
                    offset: page_offset + 1 + off as u64,
                    len,
                },
            ))
        })
        .collect()
}

/// Plans minimal byte ranges for fetching `rows` from a single `.goose` page.
///
/// - `PageCodec != None`: transparently falls back to [`PageFetchStrategy::FullPage`].
/// - `PageEncoding::SubBlocks`: selects only the touched physical sub-blocks.
/// - `PageCodec::None` on `ForBitPack`, `DictBitPack`, fixed-width `Plain`, and `GOF1`-addressed
///   variable-width pages: plans exact tile/row byte slices when strictly smaller than reading the
///   whole page (pages `<= 4 KiB` stay as a single `FullPage` read).
pub fn plan_page_fetch(
    data_offset: u64,
    page_idx: usize,
    entry: &PageEntry,
    physical_type: PhysicalType,
    rows: &[(usize, u16)],
    tile_mask: u64,
    offsets_page: Option<&OffsetsPageView<'_>>,
) -> Result<PageFetchPlan, FormatError> {
    let num_rows = entry.num_rows as usize;
    if entry.null_count as usize == num_rows {
        return Ok(PageFetchPlan {
            page_idx,
            strategy: PageFetchStrategy::AllNull,
        });
    }
    let page_offset = data_offset
        .checked_add(u64::from(entry.rel_offset))
        .ok_or_else(|| FormatError::data_corruption("Goose page byte offset overflow"))?;
    let full_page = PageFetchPlan {
        page_idx,
        strategy: PageFetchStrategy::FullPage {
            range: ByteFetchRange {
                offset: page_offset,
                len: entry.compressed_len as usize,
            },
        },
    };

    if let PageLayout::SubBlocks(sub_blocks) = &entry.layout {
        let mut blocks = Vec::new();
        let mut sb_start = 0u32;
        let mut row_cursor = 0usize;
        for (sb_idx, sb) in sub_blocks.iter().enumerate() {
            let sb_end = sb_start.saturating_add(sb.num_rows);
            let mut touched = false;
            while row_cursor < rows.len() && u32::from(rows[row_cursor].1) < sb_end {
                if u32::from(rows[row_cursor].1) >= sb_start {
                    touched = true;
                }
                row_cursor += 1;
            }
            if touched {
                let offset = page_offset
                    .checked_add(u64::from(sb.rel_offset))
                    .ok_or_else(|| {
                        FormatError::data_corruption("Goose sub-block byte offset overflow")
                    })?;
                blocks.push((
                    sb_idx,
                    sb_start,
                    ByteFetchRange {
                        offset,
                        len: sb.compressed_len as usize,
                    },
                ));
            }
            sb_start = sb_end;
        }
        return Ok(PageFetchPlan {
            page_idx,
            strategy: PageFetchStrategy::SubBlocks { blocks },
        });
    }

    if entry.codec() != PageCodec::None {
        return Ok(full_page);
    }

    // Variable-width split-stream pages with GOF1: locate exact per-row slices regardless of
    // page size when the page exceeds a single 4 KiB fetch window.
    if let Some(offsets) = offsets_page
        && matches!(entry.encoding(), PageEncoding::Plain | PageEncoding::Fsst)
        && entry.compressed_len as u64 > FETCH_COALESCE_GAP_BYTES
    {
        let mut row_ranges = Vec::with_capacity(rows.len());
        let mut total_bytes = 0usize;
        for &(_, in_page_row) in rows {
            match offsets.row_byte_span(usize::from(in_page_row))? {
                None => row_ranges.push(None),
                Some((start, end)) => {
                    let len = (end - start) as usize;
                    if u64::from(end) > u64::from(entry.uncompressed_len) {
                        exn::bail!(FormatError::data_corruption(
                            "GOF1 row span exceeds uncompressed page length"
                        ));
                    }
                    total_bytes = total_bytes.saturating_add(len);
                    row_ranges.push(Some(ByteFetchRange {
                        offset: page_offset + u64::from(start),
                        len,
                    }));
                }
            }
        }
        if total_bytes * 4 < (entry.compressed_len as usize) * 3 {
            return Ok(PageFetchPlan {
                page_idx,
                strategy: PageFetchStrategy::VarlenSplitSubPage { row_ranges },
            });
        }
        return Ok(full_page);
    }

    // Pages <= 4 KiB already fit inside a single coalesced 4 KiB read.
    if entry.compressed_len as u64 <= FETCH_COALESCE_GAP_BYTES || num_rows < 8 {
        return Ok(full_page);
    }

    let (null_hdr_len, has_null_bitmap) = null_header_len(num_rows, entry.null_count);
    let page_len = entry.uncompressed_len as usize;

    match entry.encoding() {
        PageEncoding::ForBitPack => {
            // Uncompressed layout: [NullHeader][base: 8][bw: 1][packed_deltas].
            let body_header = 9usize;
            let payload_base = null_hdr_len + body_header;
            if page_len < payload_base {
                return Ok(full_page);
            }
            let packed_bytes = page_len - payload_base;
            let bw = (packed_bytes.saturating_mul(8)) / num_rows;
            if bw > 64 || (num_rows * bw).div_ceil(8) != packed_bytes {
                return Ok(full_page);
            }
            let null_word_ranges =
                build_null_word_ranges(page_offset, num_rows, has_null_bitmap, tile_mask);
            let mut tile_ranges = Vec::new();
            let mut total_sub_bytes =
                body_header + null_word_ranges.iter().map(|r| r.1.len).sum::<usize>();
            if bw > 0 {
                for t in touched_tiles(tile_mask) {
                    let start_row = usize::from(t) * 64;
                    if start_row >= num_rows {
                        continue;
                    }
                    let count = (num_rows - start_row).min(64);
                    let byte_off = payload_base + usize::from(t) * 8 * bw;
                    let byte_len = (count * bw).div_ceil(8);
                    total_sub_bytes += byte_len;
                    tile_ranges.push((
                        t,
                        ByteFetchRange {
                            offset: page_offset + byte_off as u64,
                            len: byte_len,
                        },
                    ));
                }
            }
            if total_sub_bytes * 4 >= page_len * 3 {
                return Ok(full_page);
            }
            Ok(PageFetchPlan {
                page_idx,
                strategy: PageFetchStrategy::ForBitPackSubPage {
                    bit_width: bw as u8,
                    header_range: ByteFetchRange {
                        offset: page_offset + null_hdr_len as u64,
                        len: body_header,
                    },
                    null_word_ranges,
                    tile_ranges,
                },
            })
        }
        PageEncoding::DictBitPack => {
            // Uncompressed layout: [NullHeader][bw: 1][packed_codes].
            let body_header = 1usize;
            let payload_base = null_hdr_len + body_header;
            if page_len < payload_base {
                return Ok(full_page);
            }
            let packed_bytes = page_len - payload_base;
            let bw = (packed_bytes.saturating_mul(8)) / num_rows;
            if bw > 32 || (num_rows * bw).div_ceil(8) != packed_bytes {
                return Ok(full_page);
            }
            let null_word_ranges =
                build_null_word_ranges(page_offset, num_rows, has_null_bitmap, tile_mask);
            let mut tile_ranges = Vec::new();
            let mut total_sub_bytes =
                body_header + null_word_ranges.iter().map(|r| r.1.len).sum::<usize>();
            if bw > 0 {
                for t in touched_tiles(tile_mask) {
                    let start_row = usize::from(t) * 64;
                    if start_row >= num_rows {
                        continue;
                    }
                    let count = (num_rows - start_row).min(64);
                    let byte_off = payload_base + usize::from(t) * 8 * bw;
                    let byte_len = (count * bw).div_ceil(8);
                    total_sub_bytes += byte_len;
                    tile_ranges.push((
                        t,
                        ByteFetchRange {
                            offset: page_offset + byte_off as u64,
                            len: byte_len,
                        },
                    ));
                }
            }
            if total_sub_bytes * 4 >= page_len * 3 {
                return Ok(full_page);
            }
            Ok(PageFetchPlan {
                page_idx,
                strategy: PageFetchStrategy::DictBitPackSubPage {
                    bit_width: bw as u8,
                    header_range: ByteFetchRange {
                        offset: page_offset + null_hdr_len as u64,
                        len: body_header,
                    },
                    null_word_ranges,
                    tile_ranges,
                },
            })
        }
        PageEncoding::Plain => {
            let elem_bytes = match physical_type {
                PhysicalType::Int64 | PhysicalType::UInt64 | PhysicalType::Float64 => {
                    // Float32 and narrow ints store their exact logical width in Plain pages;
                    // derive element width directly from `(page_len - null_hdr_len) / num_rows`.
                    let payload = page_len.saturating_sub(null_hdr_len);
                    if payload % num_rows != 0 {
                        return Ok(full_page);
                    }
                    let w = payload / num_rows;
                    if !matches!(w, 1 | 2 | 4 | 8) {
                        return Ok(full_page);
                    }
                    w
                }
                PhysicalType::Int128 => {
                    let payload = page_len.saturating_sub(null_hdr_len);
                    if payload != num_rows * 16 {
                        return Ok(full_page);
                    }
                    16
                }
                _ => return Ok(full_page),
            };
            let null_word_ranges =
                build_null_word_ranges(page_offset, num_rows, has_null_bitmap, tile_mask);
            let mut tile_ranges = Vec::new();
            let mut total_sub_bytes: usize = null_word_ranges.iter().map(|r| r.1.len).sum();
            for t in touched_tiles(tile_mask) {
                let start_row = usize::from(t) * 64;
                if start_row >= num_rows {
                    continue;
                }
                let count = (num_rows - start_row).min(64);
                let byte_off = null_hdr_len + start_row * elem_bytes;
                let byte_len = count * elem_bytes;
                total_sub_bytes += byte_len;
                tile_ranges.push((
                    t,
                    ByteFetchRange {
                        offset: page_offset + byte_off as u64,
                        len: byte_len,
                    },
                ));
            }
            if total_sub_bytes * 4 >= page_len * 3 {
                return Ok(full_page);
            }
            Ok(PageFetchPlan {
                page_idx,
                strategy: PageFetchStrategy::PlainFixedSubPage {
                    elem_bytes,
                    null_word_ranges,
                    tile_ranges,
                },
            })
        }
        _ => Ok(full_page),
    }
}

/// One coalesced physical read window produced by [`coalesce_fetch_ranges`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoalescedFetchWindow {
    pub offset: u64,
    pub len: usize,
    /// Each member is `(original_range_index, offset_within_window, len)`.
    pub members: Vec<(usize, usize, usize)>,
}

/// Sorts and merges adjacent byte fetch ranges separated by at most `max_gap_bytes` (default 4 KiB)
/// and bounded by `max_span_bytes`.
pub fn coalesce_fetch_ranges(
    ranges: &[ByteFetchRange],
    max_gap_bytes: u64,
    max_span_bytes: u64,
) -> Result<Vec<CoalescedFetchWindow>, FormatError> {
    if ranges.is_empty() {
        return Ok(Vec::new());
    }
    let mut indexed: Vec<(usize, u64, u64)> = ranges
        .iter()
        .enumerate()
        .map(|(i, r)| {
            let end = r
                .offset
                .checked_add(r.len as u64)
                .ok_or_else(|| FormatError::overflow("Fetch byte range overflow"))?;
            Ok((i, r.offset, end))
        })
        .collect::<Result<_, FormatError>>()?;
    indexed.sort_unstable_by_key(|&(_, start, end)| (start, end));

    let mut windows: Vec<CoalescedFetchWindow> = Vec::new();
    let mut win_start = indexed[0].1;
    let mut win_end = indexed[0].2;
    let mut members = vec![(indexed[0].0, 0usize, (indexed[0].2 - indexed[0].1) as usize)];

    for &(idx, start, end) in &indexed[1..] {
        let new_end = win_end.max(end);
        let gap = start.saturating_sub(win_end);
        let span = new_end - win_start;
        if gap <= max_gap_bytes && span <= max_span_bytes {
            let rel = (start - win_start) as usize;
            members.push((idx, rel, (end - start) as usize));
            win_end = new_end;
        } else {
            let len = usize::try_from(win_end - win_start)
                .map_err(|_| FormatError::overflow("Coalesced fetch window exceeds usize"))?;
            windows.push(CoalescedFetchWindow {
                offset: win_start,
                len,
                members,
            });
            win_start = start;
            win_end = end;
            members = vec![(idx, 0usize, (end - start) as usize)];
        }
    }
    let len = usize::try_from(win_end - win_start)
        .map_err(|_| FormatError::overflow("Coalesced fetch window exceeds usize"))?;
    windows.push(CoalescedFetchWindow {
        offset: win_start,
        len,
        members,
    });
    Ok(windows)
}
