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

//! Default base-column fallback evaluation and [`TableSource`] wrapper for closed
//! [`ColumnProjection`] sub-column scans (`Full`, `ByteLen`, `CharLen`, `IsValid`).

use std::any::Any;
use std::sync::Arc;

use goose_ir::ColumnProjection;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::ScanField;
use goose_ir::Schema;

use crate::batch::RowVector;
use crate::bitmap::MutableBitmap;
use crate::buffer::MutableBuffer;
use crate::runtime_filter::RuntimeFilter;
use crate::source::FileOwners;
use crate::source::IoError;
use crate::source::IoMorsel;
use crate::source::LocalScanPrefetcher;
use crate::source::MorselBatchCursor;
use crate::source::MorselCursor;
use crate::source::MorselPoll;
use crate::source::PlannedFilePruning;
use crate::source::ScanMorsels;
use crate::source::ScanPlanRequest;
use crate::source::ScanPlanStats;
use crate::source::SplitSkipCheck;
use crate::source::SplitSortBounds;
use crate::source::TableSource;
use crate::source::TableStorage;
use crate::source::WireGrantEntry;
use crate::vector::ConstantVector;
use crate::vector::DictionaryVector;
use crate::vector::FlatVector;
use crate::vector::Vector;

#[inline]
fn length_to_i32(len: usize) -> exn::Result<i32, IoError> {
    i32::try_from(len).map_err(|_| exn::Exn::new(IoError::overflow("String length exceeds INT")))
}

fn eval_flat_length(flat: &FlatVector, char_len: bool) -> exn::Result<FlatVector, IoError> {
    match flat {
        FlatVector::Utf8 {
            views,
            buffers,
            nulls,
            is_ascii,
        } => {
            let mut values = MutableBuffer::<i32>::with_capacity(views.len());
            if !char_len || *is_ascii {
                for v in views.as_slice() {
                    values.push(length_to_i32(v.len as usize)?);
                }
            } else {
                for (i, v) in views.as_slice().iter().enumerate() {
                    if nulls.as_ref().is_some_and(|bm| !bm.is_set(i)) {
                        values.push(0);
                    } else {
                        let s = v.as_str(buffers);
                        let n = if s.is_ascii() {
                            s.len()
                        } else {
                            s.chars().count()
                        };
                        values.push(length_to_i32(n)?);
                    }
                }
            }
            Ok(FlatVector::Int32 {
                values: values.freeze(),
                nulls: nulls.clone(),
            })
        }
        FlatVector::Binary { views, nulls, .. } => {
            let mut values = MutableBuffer::<i32>::with_capacity(views.len());
            for v in views.as_slice() {
                values.push(length_to_i32(v.0.len as usize)?);
            }
            Ok(FlatVector::Int32 {
                values: values.freeze(),
                nulls: nulls.clone(),
            })
        }
        other => exn::bail!(IoError::type_mismatch(format!(
            "Sub-column length projection requires Utf8 or Binary, got {}",
            other.data_type()
        ))),
    }
}

/// Evaluates a single [`ColumnProjection`] from a decoded base column [`Vector`].
///
/// Used as the default storage-independent fallback for sources that do not implement native
/// physical sub-stream readers (e.g., legacy unsplit files, CSV, Parquet, and in-memory tables).
pub fn eval_sub_column(
    base: &Vector,
    projection: ColumnProjection,
) -> exn::Result<Vector, IoError> {
    match projection {
        ColumnProjection::Full => Ok(base.clone()),
        ColumnProjection::IsValid => {
            let len = base.len();
            if !base.may_have_nulls() {
                return Ok(Vector::Constant(ConstantVector::new(
                    ScalarValue::Boolean(true),
                    len,
                )));
            }
            match base {
                Vector::Constant(c) => Ok(Vector::Constant(ConstantVector::new(
                    ScalarValue::Boolean(!c.value().is_null()),
                    len,
                ))),
                Vector::Flat(f) => match f.nulls() {
                    None => Ok(Vector::Constant(ConstantVector::new(
                        ScalarValue::Boolean(true),
                        len,
                    ))),
                    Some(bm) => Ok(Vector::Flat(FlatVector::Boolean {
                        values: bm.clone(),
                        nulls: None,
                    })),
                },
                Vector::Dictionary(d) if !d.values.may_have_nulls() => match &d.nulls {
                    None => Ok(Vector::Constant(ConstantVector::new(
                        ScalarValue::Boolean(true),
                        len,
                    ))),
                    Some(bm) => Ok(Vector::Flat(FlatVector::Boolean {
                        values: bm.clone(),
                        nulls: None,
                    })),
                },
                _ => {
                    let mut bits = MutableBitmap::with_capacity(len);
                    for i in 0..len {
                        bits.push(!base.is_null(i));
                    }
                    Ok(Vector::Flat(FlatVector::Boolean {
                        values: bits.freeze(),
                        nulls: None,
                    }))
                }
            }
        }
        ColumnProjection::ByteLen | ColumnProjection::CharLen => {
            let char_len = projection == ColumnProjection::CharLen;
            match base {
                Vector::Constant(c) => match c.value() {
                    ScalarValue::Null(DataType::Utf8 | DataType::Binary) => {
                        Ok(Vector::new_null(DataType::Int32, c.len))
                    }
                    ScalarValue::Utf8(s) => {
                        let n = if char_len && !s.is_ascii() {
                            s.chars().count()
                        } else {
                            s.len()
                        };
                        Ok(Vector::Constant(ConstantVector::new(
                            ScalarValue::Int32(length_to_i32(n)?),
                            c.len,
                        )))
                    }
                    ScalarValue::Binary(b) => Ok(Vector::Constant(ConstantVector::new(
                        ScalarValue::Int32(length_to_i32(b.len())?),
                        c.len,
                    ))),
                    other => exn::bail!(IoError::type_mismatch(format!(
                        "Sub-column length projection requires Utf8 or Binary, got {}",
                        other.data_type()
                    ))),
                },
                Vector::Flat(f) => Ok(Vector::Flat(eval_flat_length(f, char_len)?)),
                Vector::Dictionary(d) => {
                    let len_dict = eval_flat_length(d.values.as_ref(), char_len)?;
                    Ok(Vector::Dictionary(DictionaryVector {
                        indices: d.indices.clone(),
                        values: Arc::new(len_dict),
                        nulls: d.nulls.clone(),
                    }))
                }
            }
        }
    }
}

fn project_sub_column_batch(
    batch: RowVector,
    field_plan: &[(usize, ColumnProjection)],
    output_schema: &Arc<Schema>,
) -> exn::Result<RowVector, IoError> {
    let mut cols = Vec::with_capacity(field_plan.len());
    for &(base_slot, proj) in field_plan {
        let base_col = batch.columns.get(base_slot).ok_or_else(|| {
            IoError::internal(format!(
                "Sub-column fallback slot {base_slot} out of bounds for {} columns",
                batch.columns.len()
            ))
        })?;
        cols.push(eval_sub_column(base_col, proj)?);
    }
    let mut out = RowVector::new_with_rows(Arc::clone(output_schema), cols, batch.num_rows)
        .map_err(IoError::from_vector)?;
    if let Some(sel) = batch.selection {
        out = out.with_selection(sel);
    }
    Ok(out)
}

fn filter_base_expressions(filters: &[Expr], base_schema: &Schema) -> Vec<Expr> {
    filters
        .iter()
        .filter(|expr| {
            !expr.any_expr(&mut |node| match node {
                Expr::Column {
                    id,
                    qualifier,
                    name,
                    ..
                } => base_schema
                    .resolve_column(*id, qualifier.as_deref(), name)
                    .is_none(),
                _ => false,
            })
        })
        .cloned()
        .collect()
}

/// Lightweight [`TableSource`] wrapper that fulfills closed [`ScanField`] sub-column projections
/// on top of any base [`TableSource`] by reading only deduplicated base columns and deriving
/// `ByteLen`, `CharLen`, or `IsValid` batches in-memory.
pub struct SubColumnFallbackTableSource {
    inner: Arc<dyn TableSource>,
    base_projection: Vec<usize>,
    field_plan: Arc<[(usize, ColumnProjection)]>,
    output_schema: Arc<Schema>,
}

impl SubColumnFallbackTableSource {
    pub fn new(
        inner: Arc<dyn TableSource>,
        scan_fields: &[ScanField],
        output_schema: Arc<Schema>,
    ) -> exn::Result<Self, IoError> {
        let base_schema = inner.scan_schema();
        let mut base_projection = Vec::with_capacity(scan_fields.len());
        for sf in scan_fields {
            if sf.col >= base_schema.len() {
                exn::bail!(IoError::invalid_sql(format!(
                    "Sub-column ScanField col {} out of bounds for schema of len {}",
                    sf.col,
                    base_schema.len()
                )));
            }
            base_projection.push(sf.col);
        }
        base_projection.sort_unstable();
        base_projection.dedup();
        let field_plan: Vec<(usize, ColumnProjection)> = scan_fields
            .iter()
            .map(|sf| {
                let slot = base_projection
                    .binary_search(&sf.col)
                    .expect("collected base column");
                (slot, sf.projection)
            })
            .collect();
        Ok(Self {
            inner,
            base_projection,
            field_plan: field_plan.into(),
            output_schema,
        })
    }

    fn rewrite_request<'a>(
        &'a self,
        req: ScanPlanRequest<'a>,
        filtered_exprs: &'a [Expr],
    ) -> ScanPlanRequest<'a> {
        ScanPlanRequest {
            projection: Some(&self.base_projection),
            scan_fields: None,
            filter_scan_fields: None,
            filters: filtered_exprs,
            runtime_filters: req.runtime_filters,
            morsel_size: req.morsel_size,
            drivers: req.drivers,
            prefetch_limit: req.prefetch_limit,
        }
    }
}

struct SubColumnFallbackMorselCursor {
    inner: Box<dyn MorselBatchCursor>,
    field_plan: Arc<[(usize, ColumnProjection)]>,
    output_schema: Arc<Schema>,
}

impl MorselBatchCursor for SubColumnFallbackMorselCursor {
    fn poll_next_batch(&mut self) -> exn::Result<MorselPoll, IoError> {
        match self.inner.poll_next_batch()? {
            MorselPoll::Batch(batch) => Ok(MorselPoll::Batch(project_sub_column_batch(
                batch,
                &self.field_plan,
                &self.output_schema,
            )?)),
            other => Ok(other),
        }
    }
}

struct SubColumnFallbackLocalPrefetcher {
    inner: Box<dyn LocalScanPrefetcher>,
    source: Arc<dyn TableSource>,
    field_plan: Arc<[(usize, ColumnProjection)]>,
    output_schema: Arc<Schema>,
}

impl LocalScanPrefetcher for SubColumnFallbackLocalPrefetcher {
    fn prefetch(&mut self, morsel: &IoMorsel, budget_bytes: usize) -> Option<Box<dyn Any + Send>> {
        self.inner.prefetch(morsel, budget_bytes)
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
        let field_plan = &self.field_plan;
        let output_schema = &self.output_schema;
        self.inner.read_morsel_streaming(
            self.source.as_ref(),
            morsel,
            handle,
            batch_size,
            max_window_bytes,
            &mut |batch| on_batch(project_sub_column_batch(batch, field_plan, output_schema)?),
        )
    }

    fn open_morsel_cursor(
        &mut self,
        _source: &dyn TableSource,
        morsel: &IoMorsel,
        handle: &mut Option<Box<dyn Any + Send>>,
        batch_size: usize,
        max_window_bytes: usize,
    ) -> exn::Result<Option<Box<dyn MorselBatchCursor>>, IoError> {
        let Some(cursor) = self.inner.open_morsel_cursor(
            self.source.as_ref(),
            morsel,
            handle,
            batch_size,
            max_window_bytes,
        )?
        else {
            return Ok(None);
        };
        Ok(Some(Box::new(SubColumnFallbackMorselCursor {
            inner: cursor,
            field_plan: Arc::clone(&self.field_plan),
            output_schema: Arc::clone(&self.output_schema),
        })))
    }

    fn discard(&mut self, handle: Box<dyn Any + Send>) {
        self.inner.discard(handle);
    }
}

struct SubColumnFallbackDeferredCursor {
    inner: Box<dyn MorselCursor>,
}

impl MorselCursor for SubColumnFallbackDeferredCursor {
    fn estimated_splits(&self) -> usize {
        self.inner.estimated_splits()
    }

    fn next(
        &self,
        driver: usize,
        max_window_bytes: usize,
        cancelled: &dyn Fn() -> bool,
    ) -> exn::Result<Option<(IoMorsel, usize)>, IoError> {
        self.inner.next(driver, max_window_bytes, cancelled)
    }
}

impl TableSource for SubColumnFallbackTableSource {
    fn supports_stable_rescan(&self) -> bool {
        self.inner.supports_stable_rescan()
    }

    fn prefers_cache_affinity(&self) -> bool {
        self.inner.prefers_cache_affinity()
    }

    fn host_page_cache(&self) -> bool {
        self.inner.host_page_cache()
    }

    fn scan_tail_rows(&self, split: &IoMorsel) -> usize {
        self.inner.scan_tail_rows(split)
    }

    fn split_scan_tail(
        &self,
        split: &IoMorsel,
        grain: usize,
    ) -> exn::Result<Option<(IoMorsel, IoMorsel)>, IoError> {
        self.inner.split_scan_tail(split, grain)
    }

    fn storage(&self) -> TableStorage<'_> {
        self.inner.storage()
    }

    fn partition_columns(&self) -> Vec<String> {
        self.inner.partition_columns()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn storage_credentials_wire(&self) -> Vec<WireGrantEntry> {
        self.inner.storage_credentials_wire()
    }

    fn name(&self) -> &str {
        self.inner.name()
    }

    fn schema(&self) -> &Schema {
        &self.output_schema
    }

    fn scan_schema(&self) -> &Schema {
        &self.output_schema
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        self.inner.estimated_size_bytes()
    }

    fn planned_file_pruning(
        &self,
        filters: &[Expr],
    ) -> exn::Result<Option<PlannedFilePruning>, IoError> {
        let base_filters = filter_base_expressions(filters, self.inner.scan_schema());
        self.inner.planned_file_pruning(&base_filters)
    }

    fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
        self.inner.estimated_row_count()
    }

    fn split_sort_bounds(
        &self,
        split: &IoMorsel,
        output: usize,
        reserve: &mut dyn FnMut(usize) -> bool,
    ) -> Option<SplitSortBounds> {
        let &(base_slot, proj) = self.field_plan.get(output)?;
        if proj != ColumnProjection::Full {
            return None;
        }
        self.inner.split_sort_bounds(split, base_slot, reserve)
    }

    fn replayable_integer_bounds(&self, morsel: &IoMorsel, output: usize) -> Option<(i64, i64)> {
        let &(base_slot, proj) = self.field_plan.get(output)?;
        if proj != ColumnProjection::Full {
            return None;
        }
        self.inner.replayable_integer_bounds(morsel, base_slot)
    }

    fn supports_exact_filter(&self, expr: &Expr) -> bool {
        let base_filters =
            filter_base_expressions(std::slice::from_ref(expr), self.inner.scan_schema());
        !base_filters.is_empty() && self.inner.supports_exact_filter(expr)
    }

    fn supports_exact_runtime_filter(&self, rf: &RuntimeFilter) -> bool {
        self.inner.supports_exact_runtime_filter(rf)
    }

    fn supports_unprojected_filters(&self) -> bool {
        self.inner.supports_unprojected_filters()
    }

    fn split_scan_bytes_from_ranges(&self) -> bool {
        self.inner.split_scan_bytes_from_ranges()
    }

    fn plan_morsels(
        &self,
        req: ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let base_filters = filter_base_expressions(req.filters, self.inner.scan_schema());
        self.inner
            .plan_morsels(self.rewrite_request(req, &base_filters))
    }

    fn plan_local_morsels(
        &self,
        req: ScanPlanRequest<'_>,
    ) -> exn::Result<(ScanMorsels, ScanPlanStats), IoError> {
        let base_filters = filter_base_expressions(req.filters, self.inner.scan_schema());
        let (morsels, stats) = self
            .inner
            .plan_local_morsels(self.rewrite_request(req, &base_filters))?;
        let wrapped = match morsels {
            ScanMorsels::Fixed(v) => ScanMorsels::Fixed(v),
            ScanMorsels::Deferred(cursor) => {
                ScanMorsels::Deferred(Box::new(SubColumnFallbackDeferredCursor { inner: cursor }))
            }
        };
        Ok((wrapped, stats))
    }

    fn plan_worker_files(
        &self,
        req: ScanPlanRequest<'_>,
        shared_filters: usize,
        assign: &mut FileOwners<'_>,
    ) -> exn::Result<Option<(Vec<IoMorsel>, ScanPlanStats)>, IoError> {
        let base_filters = filter_base_expressions(req.filters, self.inner.scan_schema());
        self.inner.plan_worker_files(
            self.rewrite_request(req, &base_filters),
            shared_filters,
            assign,
        )
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        let batches = self.inner.read_morsel(morsel, batch_size)?;
        batches
            .into_iter()
            .map(|b| project_sub_column_batch(b, &self.field_plan, &self.output_schema))
            .collect()
    }

    fn read_morsel_streaming(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
    ) -> exn::Result<(), IoError> {
        let field_plan = &self.field_plan;
        let output_schema = &self.output_schema;
        self.inner
            .read_morsel_streaming(morsel, batch_size, max_window_bytes, &mut |batch| {
                on_batch(project_sub_column_batch(batch, field_plan, output_schema)?)
            })
    }

    fn open_morsel_cursor(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        max_window_bytes: usize,
    ) -> exn::Result<Option<Box<dyn MorselBatchCursor>>, IoError> {
        let Some(cursor) = self
            .inner
            .open_morsel_cursor(morsel, batch_size, max_window_bytes)?
        else {
            return Ok(None);
        };
        Ok(Some(Box::new(SubColumnFallbackMorselCursor {
            inner: cursor,
            field_plan: Arc::clone(&self.field_plan),
            output_schema: Arc::clone(&self.output_schema),
        })))
    }

    fn arm_morsels(&self, morsels: &[IoMorsel]) {
        self.inner.arm_morsels(morsels);
    }

    fn arm_morsels_ranked(
        &self,
        morsels: &[IoMorsel],
        skip: &[Option<SplitSkipCheck>],
        cancelled: &dyn Fn() -> bool,
    ) {
        self.inner.arm_morsels_ranked(morsels, skip, cancelled);
    }

    fn release_morsel(&self, morsel: &IoMorsel) {
        self.inner.release_morsel(morsel);
    }

    fn create_local_prefetchers(&self, num_drivers: usize) -> Vec<Box<dyn LocalScanPrefetcher>> {
        self.inner
            .create_local_prefetchers(num_drivers)
            .into_iter()
            .map(|inner| {
                Box::new(SubColumnFallbackLocalPrefetcher {
                    inner,
                    source: Arc::clone(&self.inner),
                    field_plan: Arc::clone(&self.field_plan),
                    output_schema: Arc::clone(&self.output_schema),
                }) as Box<dyn LocalScanPrefetcher>
            })
            .collect()
    }
}
