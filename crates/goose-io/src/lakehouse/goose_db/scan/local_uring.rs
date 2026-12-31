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

//! Driver-local `io_uring + O_DIRECT` scan prefetcher for local `.goose` files.

use std::any::Any;

use exn::Result;
use goose_vector::IoMorsel;
use goose_vector::LocalScanPrefetcher;
use goose_vector::MorselBatchCursor;
use goose_vector::RowVector;
use goose_vector::TableSource;

use crate::IoError;
use crate::goose_db::paged::predicates_supported_by_offsets;
use crate::goose_db::scan::GooseMorsel;
use crate::goose_db::scan::GooseTableSource;
use crate::goose_db::scan::cursor::open_goose_morsel_cursor;
use crate::goose_db::scan::prefetch::check_coalesce_whole_col;
use crate::local_scan::LocalUringDriver;
use crate::pread::PreadFile;
use crate::uring::ColumnRangeReq;

/// A scan driver's `io_uring` reads of a local `.goose` file.
pub(crate) struct GooseLocalPrefetcher {
    driver: LocalUringDriver,
}

pub(crate) fn create_goose_local_prefetchers(
    files: &[crate::goose_db::scan::GooseOpenedFile],
    num_drivers: usize,
) -> Vec<Box<dyn LocalScanPrefetcher>> {
    LocalUringDriver::acquire_for_files(
        files
            .iter()
            .filter_map(|f| f.reader.as_local().map(|p| p.as_ref())),
        num_drivers,
    )
    .into_iter()
    .map(|driver| Box::new(GooseLocalPrefetcher { driver }) as Box<dyn LocalScanPrefetcher>)
    .collect()
}

impl GooseTableSource {
    /// The local file this source reads when single-file, or `None` for object storage /
    /// multi-file.
    pub(crate) fn local_file(&self) -> Option<&PreadFile> {
        (self.files.len() == 1)
            .then(|| self.files[0].reader.as_local().map(|file| file.as_ref()))
            .flatten()
    }
}

/// Submits a speculative `io_uring` read of the columns a local `.goose` split needs first.
/// Returns `None` for any other split, or when the split reads on demand.
pub(crate) fn prefetch_goose_morsel(
    driver: &LocalUringDriver,
    morsel: &IoMorsel,
    budget_bytes: usize,
) -> Option<Box<dyn Any + Send>> {
    let gm = morsel.downcast_custom::<GooseMorsel>()?;
    let (pread, reqs) = plan_local_morsel_prefetch(gm)?;
    driver.prefetch_ranges(pread, reqs, budget_bytes)
}

/// Opens a cursor over a `.goose` split that starts from the columns `handle` prefetched and
/// reads the rest through the driver's ring. Takes `handle` in every case.
pub(crate) fn open_goose_morsel_cursor_with_driver(
    driver: &LocalUringDriver,
    morsel: &IoMorsel,
    handle: &mut Option<Box<dyn Any + Send>>,
    batch_size: usize,
    max_window_bytes: usize,
) -> Result<Option<Box<dyn MorselBatchCursor>>, IoError> {
    let prefetched = driver.reap_handle(handle.take())?;
    open_goose_morsel_cursor(
        morsel,
        prefetched,
        Some(driver.ring_arc()),
        batch_size,
        max_window_bytes,
    )
}

/// Streams a `.goose` split through [`open_goose_morsel_cursor_with_driver`], or through
/// `source` when the split is not a `.goose` split.
pub(crate) fn read_goose_morsel_streaming_with_driver(
    driver: &LocalUringDriver,
    source: &dyn TableSource,
    morsel: &IoMorsel,
    handle: Option<Box<dyn Any + Send>>,
    batch_size: usize,
    max_window_bytes: usize,
    on_batch: &mut dyn FnMut(RowVector) -> Result<bool, IoError>,
) -> Result<(), IoError> {
    let mut handle = handle;
    let Some(cursor) = open_goose_morsel_cursor_with_driver(
        driver,
        morsel,
        &mut handle,
        batch_size,
        max_window_bytes,
    )?
    else {
        return source.read_morsel_streaming(morsel, batch_size, max_window_bytes, on_batch);
    };
    crate::table_source::drive_cursor_blocking(cursor, on_batch)
}

fn plan_local_morsel_prefetch(gm: &GooseMorsel) -> Option<(&PreadFile, Vec<ColumnRangeReq>)> {
    if gm.is_instant_count_star() || gm.page_range.is_some() {
        return None;
    }
    let pread = gm.source_ctx.reader.as_local()?;
    let sv = gm.file.stripe(gm.stripe_idx).ok()?;
    let active_local = gm.active_output_local_cols();
    if active_local.is_empty() && gm.stages.is_empty() {
        return None;
    }

    let fb = gm.filter_feedback.as_deref();
    let stage_sel = |s: &crate::goose_db::scan::GooseFilterStage| {
        fb.and_then(|f| f.observed_pass_rate(s.orig_col))
            .unwrap_or(s.est_selectivity)
    };
    let expected_surviving = if gm.stages.is_empty() {
        gm.num_rows as f64
    } else {
        let prod: f64 = gm.stages.iter().map(stage_sel).product();
        prod * (gm.num_rows as f64)
    };

    let mut target_local_cols: Vec<usize> = Vec::new();
    let mut push_unique = |lc: usize| {
        if !target_local_cols.contains(&lc) {
            target_local_cols.push(lc);
        }
    };
    if gm.stages.is_empty() || expected_surviving >= 1.0 {
        for stage in &gm.stages {
            push_unique(stage.local_col);
        }
        for &lc in &active_local {
            push_unique(lc);
        }
    } else {
        let mut running = gm.num_rows as f64;
        for stage in &gm.stages {
            push_unique(stage.local_col);
            running *= stage_sel(stage);
            if running < 1.0 {
                break;
            }
        }
    }

    let mut reqs = Vec::with_capacity(target_local_cols.len());
    for lc in target_local_cols {
        let orig_col = *gm.needed_cols.get(lc)?;
        let p = sv.column(orig_col).and_then(|c| c.paged_meta()).ok()?;
        let offsets_only = !active_local.contains(&lc)
            && p.offsets.is_some()
            && gm.stages.iter().any(|st| st.local_col == lc)
            && gm.stages.iter().filter(|st| st.local_col == lc).all(|st| {
                predicates_supported_by_offsets(&st.preds, &gm.schema.field(lc).data_type)
            });
        if offsets_only {
            continue;
        }
        if let Some(contiguous_len) = check_coalesce_whole_col(&p) {
            reqs.push(ColumnRangeReq {
                col_idx: orig_col,
                start: p.data_offset,
                len: contiguous_len,
            });
        }
    }
    (!reqs.is_empty()).then_some((pread.as_ref(), reqs))
}

impl LocalScanPrefetcher for GooseLocalPrefetcher {
    fn prefetch(&mut self, morsel: &IoMorsel, budget_bytes: usize) -> Option<Box<dyn Any + Send>> {
        prefetch_goose_morsel(&self.driver, morsel, budget_bytes)
    }

    fn open_morsel_cursor(
        &mut self,
        _source: &dyn TableSource,
        morsel: &IoMorsel,
        handle: &mut Option<Box<dyn Any + Send>>,
        batch_size: usize,
        max_window_bytes: usize,
    ) -> Result<Option<Box<dyn MorselBatchCursor>>, IoError> {
        open_goose_morsel_cursor_with_driver(
            &self.driver,
            morsel,
            handle,
            batch_size,
            max_window_bytes,
        )
    }

    fn read_morsel_streaming(
        &mut self,
        source: &dyn TableSource,
        morsel: &IoMorsel,
        handle: Option<Box<dyn Any + Send>>,
        batch_size: usize,
        max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> Result<bool, IoError>,
    ) -> Result<(), IoError> {
        read_goose_morsel_streaming_with_driver(
            &self.driver,
            source,
            morsel,
            handle,
            batch_size,
            max_window_bytes,
            on_batch,
        )
    }

    fn discard(&mut self, handle: Box<dyn Any + Send>) {
        self.driver.discard_handle(handle);
    }
}
