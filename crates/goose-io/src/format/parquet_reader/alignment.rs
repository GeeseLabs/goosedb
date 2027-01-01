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

//! Multi-file schema unification, Hive/promotion batch alignment, batch post-filters,
//! local `io_uring` prefetchers, and scan cursor wiring for Parquet tables.

use std::any::Any;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_parquet::filter;
use goose_vector::ConstantVector;
use goose_vector::LocalScanPrefetcher;
use goose_vector::MorselBatchCursor;
use goose_vector::RowVector;
use goose_vector::Vector;
use goose_vector::runtime_filter::RuntimeFilter;

use crate::IoError;
use crate::local_scan::LocalUringDriver;
use crate::parquet_reader::CachedParquetFile;
use crate::parquet_reader::cursor;
use crate::parquet_reader::metadata::align_file_schema;
use crate::parquet_reader::morsel;
use crate::parquet_reader::page_index::PageScanPlan;
use crate::parquet_reader::prefetch::PrefetchMorselTicket;
use crate::pread::ColumnChunkSlice;
use crate::table_source::IoMorsel;
use crate::table_source::ParquetMorsel;
use crate::table_source::TableSource;

/// The common physical representation must preserve every value of each source type.
pub(crate) fn merged_type(left: &DataType, right: &DataType) -> Option<DataType> {
    if left == right || *right == DataType::Null {
        return Some(left.clone());
    }
    if *left == DataType::Null {
        return Some(right.clone());
    }
    if (left.is_signed_integer() && right.is_signed_integer())
        || (left.is_unsigned_integer() && right.is_unsigned_integer())
    {
        return Some(
            if left.integer_bits() > right.integer_bits() {
                left
            } else {
                right
            }
            .clone(),
        );
    }
    match (left, right) {
        (DataType::Float32, DataType::Float64) | (DataType::Float64, DataType::Float32) => {
            Some(DataType::Float64)
        }
        (DataType::Decimal(p, s), DataType::Decimal(q, t)) => {
            let scale = *s.max(t);
            let digits = (i16::from(*p) - i16::from(*s)).max(i16::from(*q) - i16::from(*t))
                + i16::from(scale);
            (digits <= 38).then_some(DataType::Decimal(digits as u8, scale))
        }
        _ => None,
    }
}

pub(crate) fn unify_file_schemas(files: &mut [CachedParquetFile]) -> exn::Result<Schema, IoError> {
    let mut fields: Vec<goose_ir::Field> = Vec::new();
    let mut indices = HashMap::<String, usize>::new();
    for (file_idx, file) in files.iter().enumerate() {
        let mut names = HashSet::new();
        for field in &file.file_schema.fields {
            if !names.insert(field.name.as_str()) {
                exn::bail!(IoError::data_corruption(format!(
                    "Duplicate Parquet root column '{}'",
                    field.name
                )));
            }
            if let Some(&index) = indices.get(&field.name) {
                let known = &mut fields[index];
                known.data_type =
                    merged_type(&known.data_type, &field.data_type).ok_or_else(|| {
                        IoError::data_corruption(format!(
                            "Parquet column '{}' has incompatible types {:?} and {:?}",
                            field.name, known.data_type, field.data_type
                        ))
                    })?;
                known.nullable |= field.nullable || field.data_type == DataType::Null;
            } else {
                let mut field = field.clone();
                field.nullable |= file_idx > 0 || field.data_type == DataType::Null;
                indices.insert(field.name.clone(), fields.len());
                fields.push(field);
            }
        }
        for field in &mut fields {
            field.nullable |= !names.contains(field.name.as_str());
        }
    }
    let schema = Schema::new(fields);
    for file in files {
        if !file.is_identity(&schema) {
            align_file_schema(file, Some(&schema));
        }
    }
    Ok(schema)
}

#[derive(Clone, Debug, Default)]
pub struct ParquetMorselPlan {
    pub alignment: Option<Arc<ParquetAlignment>>,
    pub pages: Option<Arc<PageScanPlan>>,
    pub arrow_cache: Option<Arc<crate::parquet_variant::ArrowScanCache>>,
    pub filters: Option<Arc<BatchFilters>>,
}

impl ParquetMorselPlan {
    pub fn into_opt(self) -> Option<Box<Self>> {
        if self.alignment.is_none()
            && self.pages.is_none()
            && self.arrow_cache.is_none()
            && self.filters.is_none()
        {
            None
        } else {
            Some(Box::new(self))
        }
    }
}

#[derive(Debug)]
pub struct ParquetAlignment {
    pub(crate) full_schema: Schema,
    /// Full output projection indices into `full_schema` (`None` = all columns).
    pub(crate) full_projection: Vec<usize>,
    /// Map from physical column index in `physical_schema` to position in `inner`'s output batch.
    pub(crate) phys_col_to_inner_pos: HashMap<usize, usize>,
    pub(crate) physical_col_count: usize,
    pub(crate) hive_values: Vec<ScalarValue>,
    pub(crate) missing_physical_values: HashMap<usize, ScalarValue>,
    pub(crate) promoted_filters: Vec<(usize, Vec<crate::parquet_decoder::EarlyPredicate>)>,
}

pub fn indexed_morsel(mut inner: ParquetMorsel, pages: Option<Arc<PageScanPlan>>) -> IoMorsel {
    if let Some(pages) = pages {
        inner
            .plan
            .get_or_insert_with(|| Box::new(ParquetMorselPlan::default()))
            .pages = Some(pages);
    }
    IoMorsel::custom(inner)
}

pub fn indexed_morsel_parts(
    split: &IoMorsel,
) -> Option<(&ParquetMorsel, Option<&Arc<PageScanPlan>>)> {
    let m = split.downcast_custom::<ParquetMorsel>()?;
    if let Some(plan) = m.plan.as_deref() {
        if plan.alignment.is_some() || plan.arrow_cache.is_some() || plan.filters.is_some() {
            return None;
        }
        return Some((m, plan.pages.as_ref()));
    }
    Some((m, None))
}

pub(crate) fn tail_morsel(split: &IoMorsel) -> Option<&ParquetMorsel> {
    let m = split.downcast_custom::<ParquetMorsel>()?;
    let plan = m.plan.as_deref();
    if plan.is_some_and(|p| p.alignment.is_some() || p.arrow_cache.is_some() || p.filters.is_some())
    {
        return None;
    }
    if m.projection
        .as_deref()
        .map_or_else(|| m.full_schema.is_empty(), <[usize]>::is_empty)
        || m.object_store.is_some()
        || m.pread_file.is_none()
        || m.struct_leaf_paths.is_some()
        || !m.scan_filters.is_empty()
        || !m.runtime_filters.is_empty()
    {
        return None;
    }
    if plan.and_then(|p| p.pages.as_ref()).is_none() {
        let meta = m.local_metadata()?;
        let group = meta.row_groups().get(m.row_group_idx)?;
        let supported = |col| {
            group.column(col).offset_index_range().is_some()
                && group.column(col).dictionary_page_offset().is_none()
                && !m.full_schema.field(col).data_type.is_variable_width()
                && crate::parquet_decoder::supports_native_col(
                    group,
                    col,
                    &m.full_schema.field(col).data_type,
                )
        };
        let eligible = m.projection.as_ref().map_or_else(
            || (0..m.full_schema.len()).all(supported),
            |cols| !cols.is_empty() && cols.iter().copied().all(supported),
        );
        if !eligible {
            return None;
        }
    }
    Some(m)
}

/// Leave two schedulable row groups per driver so one slow group can be stolen.
pub fn parallel_row_group_threshold(drivers: usize) -> usize {
    drivers.max(1).saturating_mul(2)
}

/// A whole group avoids starting a second decoder on the same column chunks.
/// Limit it to two ordinary tasks to bound work between scheduling points.
pub fn row_group_stride(rows: usize, task_rows: usize, enough_groups: bool) -> usize {
    if enough_groups && rows <= task_rows.saturating_mul(2) {
        rows.max(1)
    } else {
        task_rows
    }
}

/// A decoder predicate can run before materialization. Other exact predicates
/// need an aligned vector (including synthesized NULLs for missing columns).
#[derive(Debug)]
pub struct BatchFilters {
    pub(crate) output: Arc<Schema>,
    pub(crate) tests: Vec<(usize, filter::ColumnPredicate)>,
}

impl BatchFilters {
    pub(crate) fn apply(&self, mut batch: RowVector) -> exn::Result<Option<RowVector>, IoError> {
        for (pos, test) in &self.tests {
            let keep = test.select(&batch.columns[*pos], batch.selection.as_ref())?;
            if keep.is_empty_selection() {
                return Ok(None);
            }
            batch = batch.with_selection(keep);
        }
        batch.columns.truncate(self.output.len());
        batch.schema = self.output.clone();
        Ok(Some(batch.compact()))
    }
}

#[cfg(feature = "test-utils")]
pub(crate) fn open_scan_cursor(
    morsel: &IoMorsel,
    prefetched: Option<HashMap<usize, ColumnChunkSlice>>,
    ring: Option<Arc<parking_lot::Mutex<crate::uring::PooledUring>>>,
    batch_size: usize,
    max_window_bytes: usize,
) -> exn::Result<Option<Box<dyn MorselBatchCursor>>, IoError> {
    open_scan_cursor_in(None, morsel, prefetched, ring, batch_size, max_window_bytes)
}

pub(crate) fn open_scan_cursor_in(
    io: Option<Arc<crate::IoGlobalContext>>,
    morsel: &IoMorsel,
    prefetched: Option<HashMap<usize, ColumnChunkSlice>>,
    ring: Option<Arc<parking_lot::Mutex<crate::uring::PooledUring>>>,
    batch_size: usize,
    max_window_bytes: usize,
) -> exn::Result<Option<Box<dyn MorselBatchCursor>>, IoError> {
    let cursor = cursor::open_parquet_or_hive_cursor_in(
        io,
        morsel,
        prefetched,
        ring,
        batch_size,
        max_window_bytes,
    )?;
    let filters = morsel
        .downcast_custom::<ParquetMorsel>()
        .and_then(|pm| pm.plan.as_deref())
        .and_then(|plan| plan.filters.as_ref());
    Ok(match filters {
        None => cursor,
        Some(filters) => cursor.map(|inner| {
            let filters = Arc::clone(filters);
            Box::new(crate::scan_cursor::MappingCursor::new(
                inner,
                move |batch| filters.apply(batch),
            )) as Box<dyn MorselBatchCursor>
        }),
    })
}

/// Submits a speculative `io_uring` read of the column chunks a local Parquet split needs.
/// Returns `None` for any other split, or when the split reads on demand.
pub fn prefetch_parquet_morsel(
    driver: &LocalUringDriver,
    morsel: &IoMorsel,
    budget_bytes: usize,
) -> Option<Box<dyn Any + Send>> {
    let inner = morsel.downcast_custom::<ParquetMorsel>()?;
    let pages = inner.plan.as_deref().and_then(|p| p.pages.as_deref());
    let (pread, reqs) = morsel::plan_local_morsel_prefetch(inner, pages)?;
    driver.prefetch_ranges(pread, reqs, budget_bytes)
}

/// Opens a cursor over a Parquet split that starts from the chunks `handle` prefetched and
/// reads the rest through the driver's ring. Takes `handle` in every case.
pub fn open_parquet_morsel_cursor(
    driver: &LocalUringDriver,
    morsel: &IoMorsel,
    handle: &mut Option<Box<dyn Any + Send>>,
    batch_size: usize,
    max_window_bytes: usize,
) -> exn::Result<Option<Box<dyn MorselBatchCursor>>, IoError> {
    open_parquet_morsel_cursor_in(None, driver, morsel, handle, batch_size, max_window_bytes)
}

fn open_parquet_morsel_cursor_in(
    io: Option<Arc<crate::IoGlobalContext>>,
    driver: &LocalUringDriver,
    morsel: &IoMorsel,
    handle: &mut Option<Box<dyn Any + Send>>,
    batch_size: usize,
    max_window_bytes: usize,
) -> exn::Result<Option<Box<dyn MorselBatchCursor>>, IoError> {
    let prefetched = driver.reap_handle(handle.take())?;
    open_scan_cursor_in(
        io,
        morsel,
        prefetched,
        Some(driver.ring_arc()),
        batch_size,
        max_window_bytes,
    )
}

/// Streams a Parquet split from the chunks `handle` prefetched, reading the rest through the
/// driver's ring.
pub fn read_parquet_morsel_streaming(
    driver: &LocalUringDriver,
    morsel: &IoMorsel,
    handle: Option<Box<dyn Any + Send>>,
    batch_size: usize,
    max_window_bytes: usize,
    on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
) -> exn::Result<(), IoError> {
    read_parquet_morsel_streaming_in(
        None,
        driver,
        morsel,
        handle,
        batch_size,
        max_window_bytes,
        on_batch,
    )
}

fn read_parquet_morsel_streaming_in(
    io: Option<Arc<crate::IoGlobalContext>>,
    driver: &LocalUringDriver,
    morsel: &IoMorsel,
    mut handle: Option<Box<dyn Any + Send>>,
    batch_size: usize,
    max_window_bytes: usize,
    on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
) -> exn::Result<(), IoError> {
    if let Some(cursor) = open_parquet_morsel_cursor_in(
        io,
        driver,
        morsel,
        &mut handle,
        batch_size,
        max_window_bytes,
    )? {
        crate::table_source::drive_cursor_blocking(cursor, on_batch)?;
    }
    Ok(())
}

/// A scan driver's `io_uring` reads of local Parquet files.
pub(crate) struct ParquetLocalPrefetcher {
    pub(crate) driver: LocalUringDriver,
    pub(crate) io: Arc<crate::IoGlobalContext>,
}

impl LocalScanPrefetcher for ParquetLocalPrefetcher {
    fn prefetch(&mut self, morsel: &IoMorsel, budget_bytes: usize) -> Option<Box<dyn Any + Send>> {
        prefetch_parquet_morsel(&self.driver, morsel, budget_bytes)
    }

    fn open_morsel_cursor(
        &mut self,
        _source: &dyn TableSource,
        morsel: &IoMorsel,
        handle: &mut Option<Box<dyn Any + Send>>,
        batch_size: usize,
        max_window_bytes: usize,
    ) -> exn::Result<Option<Box<dyn MorselBatchCursor>>, IoError> {
        open_parquet_morsel_cursor_in(
            Some(Arc::clone(&self.io)),
            &self.driver,
            morsel,
            handle,
            batch_size,
            max_window_bytes,
        )
    }

    fn read_morsel_streaming(
        &mut self,
        _source: &dyn TableSource,
        morsel: &IoMorsel,
        handle: Option<Box<dyn Any + Send>>,
        batch_size: usize,
        max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
    ) -> exn::Result<(), IoError> {
        read_parquet_morsel_streaming_in(
            Some(Arc::clone(&self.io)),
            &self.driver,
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

/// A planned scan shares one prefetch hub across its row-group tickets.
pub fn parquet_prefetch_ticket(morsel: &IoMorsel) -> Option<&Arc<PrefetchMorselTicket>> {
    let parquet = morsel.downcast_custom::<ParquetMorsel>()?;
    parquet.object_store.as_ref()?.prefetch_ticket.as_ref()
}

pub fn arm_prefetch_tickets<'a>(
    morsels: &'a [IoMorsel],
    ticket_of: impl Fn(&'a IoMorsel) -> Option<&'a Arc<PrefetchMorselTicket>>,
) {
    let mut armed = HashSet::new();
    for morsel in morsels {
        if let Some(ticket) = ticket_of(morsel)
            && armed.insert(ticket.hub_id())
        {
            ticket.arm();
        }
    }
}

pub fn arm_parquet_prefetch(morsels: &[IoMorsel]) {
    arm_prefetch_tickets(morsels, parquet_prefetch_ticket);
}

/// Orders each prefetch hub's read-ahead by the first appearance of its slots in `morsels`, and
/// lets it pass over a slot while the check of its first split holds. Splits of one row group or
/// stripe share its statistics, so one check covers them all. Returns false, with no further hub
/// planned, once `cancelled` holds; it is polled every 256 morsels and hubs.
pub fn plan_prefetch_tickets<'a>(
    morsels: &'a [IoMorsel],
    skip: &[Option<goose_vector::SplitSkipCheck>],
    cancelled: &dyn Fn() -> bool,
    ticket_of: impl Fn(&'a IoMorsel) -> Option<&'a Arc<PrefetchMorselTicket>>,
) -> bool {
    struct HubPlan<'a> {
        ticket: &'a PrefetchMorselTicket,
        order: Vec<usize>,
        checks: HashMap<usize, goose_vector::SplitSkipCheck>,
        seen: HashSet<usize>,
    }
    // Sized by the morsels given, never by a hub's full slot count.
    let mut hubs: HashMap<usize, HubPlan<'_>> = HashMap::new();
    for (index, morsel) in morsels.iter().enumerate() {
        if index % 256 == 255 && cancelled() {
            return false;
        }
        let Some(ticket) = ticket_of(morsel) else {
            continue;
        };
        let hub = hubs.entry(ticket.hub_id()).or_insert_with(|| HubPlan {
            ticket,
            order: Vec::new(),
            checks: HashMap::new(),
            seen: HashSet::new(),
        });
        let slot = ticket.slot_id();
        if hub.seen.insert(slot) {
            hub.order.push(slot);
            if let Some(check) = skip.get(index).cloned().flatten() {
                hub.checks.insert(slot, check);
            }
        }
    }
    for (step, hub) in hubs.into_values().enumerate() {
        if step % 256 == 255 && cancelled() {
            return false;
        }
        hub.ticket.plan_speculation(hub.order, hub.checks);
    }
    true
}

pub(crate) fn plan_parquet_prefetch(
    morsels: &[IoMorsel],
    skip: &[Option<goose_vector::SplitSkipCheck>],
    cancelled: &dyn Fn() -> bool,
) -> bool {
    plan_prefetch_tickets(morsels, skip, cancelled, parquet_prefetch_ticket)
}

pub fn stream_parquet_or_hive(
    morsel: &IoMorsel,
    batch_size: usize,
    max_window_bytes: usize,
    on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
) -> exn::Result<(), IoError> {
    stream_parquet_or_hive_in(None, morsel, batch_size, max_window_bytes, on_batch)
}

pub(crate) fn stream_parquet_or_hive_in(
    io: Option<Arc<crate::IoGlobalContext>>,
    morsel: &IoMorsel,
    batch_size: usize,
    max_window_bytes: usize,
    on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
) -> exn::Result<(), IoError> {
    if let Some(cursor) = open_scan_cursor_in(io, morsel, None, None, batch_size, max_window_bytes)?
    {
        crate::table_source::drive_cursor_blocking(cursor, on_batch)?;
    }
    Ok(())
}

pub(crate) fn align_parquet_batch(
    batch: RowVector,
    hm: &ParquetAlignment,
    out_schema: &Arc<Schema>,
) -> exn::Result<Option<RowVector>, IoError> {
    let mut compact = batch.compact();
    for (&physical, &pos) in &hm.phys_col_to_inner_pos {
        let target = &hm.full_schema.field(physical).data_type;
        if compact.schema.field(pos).data_type != *target {
            compact.columns[pos] = goose_function::cast_vector(&compact.columns[pos], target)
                .map_err(IoError::from_vector)?;
        }
    }
    let mut selected = None;
    for (physical, predicates) in &hm.promoted_filters {
        let pos = hm.phys_col_to_inner_pos[physical];
        let sel = crate::parquet_decoder::eval_early_predicates(
            predicates,
            &compact.columns[pos],
            selected.as_ref(),
        )?;
        if sel.active_count() == 0 {
            return Ok(None);
        }
        selected = Some(sel);
    }
    if let Some(sel) = selected {
        compact = compact.with_selection(sel).compact();
    }

    let n = compact.num_rows;
    let mut cols: Vec<Vector> = Vec::with_capacity(hm.full_projection.len());
    for (out_idx, &col_idx) in hm.full_projection.iter().enumerate() {
        if col_idx < hm.physical_col_count {
            let vector = match hm.phys_col_to_inner_pos.get(&col_idx) {
                Some(&pos) => compact.columns[pos].clone(),
                None => match hm.missing_physical_values.get(&col_idx) {
                    Some(sv) => Vector::Constant(ConstantVector::new(sv.clone(), n)),
                    None => Vector::new_null(out_schema.field(out_idx).data_type.clone(), n),
                },
            };
            cols.push(vector);
        } else {
            let h_idx = col_idx - hm.physical_col_count;
            let dt = &out_schema.fields[out_idx].data_type;
            let sv = hm
                .hive_values
                .get(h_idx)
                .cloned()
                .unwrap_or_else(|| ScalarValue::Null(dt.clone()));
            cols.push(Vector::Constant(ConstantVector::new(sv, n)));
        }
    }
    Ok(Some(
        RowVector::new_with_rows(Arc::clone(out_schema), cols, n).map_err(IoError::from_vector)?,
    ))
}

pub(crate) fn requested_columns(
    schema: &Schema,
    projection: &[usize],
    filters: &[Expr],
    runtime_filters: &[RuntimeFilter],
) -> Vec<usize> {
    let schema_has_ids = schema
        .fields
        .iter()
        .any(|f| f.column_id() != goose_ir::ColumnId::UNBOUND);
    let mut indices = projection.to_vec();
    for expr in filters {
        let _ = expr.any_expr(&mut |node| {
            if let Expr::Column { id, name, .. } = node {
                let idx = if *id != goose_ir::ColumnId::UNBOUND && schema_has_ids {
                    schema.index_of_id(*id)
                } else {
                    schema.index_of(name)
                };
                if let Some(idx) = idx {
                    indices.push(idx);
                }
            }
            false
        });
    }
    indices.extend(
        runtime_filters
            .iter()
            .filter_map(|rf| rf.resolve_index(schema)),
    );
    indices.sort_unstable();
    indices.dedup();
    indices
}
