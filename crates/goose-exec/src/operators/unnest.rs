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

use std::ops::ControlFlow;
use std::sync::Arc;
use std::sync::OnceLock;

use fastant::Instant;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::UnnestMode;
use goose_ir::VariantBuilder;
use goose_ir::hash::TableMap;
use goose_ir::hash::TableSet;
use goose_ir::variant::VariantRef;
use goose_vector::AlignedBuffer;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::StringViewBuilder;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::expr_compile::CompiledProgram;
use crate::expr_compile::ExprCompiler;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;

// One flush can end an array, dictionary, or FLATTEN loop, including a
// flush forced by memory pressure. Propagate that decision before another
// reservation or outer-row fallback. Only the operator boundary consumes it.
enum Stop {
    Satisfied,
    Failed(exn::Exn<ExecError>),
}

impl From<exn::Exn<ExecError>> for Stop {
    fn from(error: exn::Exn<ExecError>) -> Self {
        Self::Failed(error)
    }
}

impl From<ExecError> for Stop {
    fn from(error: ExecError) -> Self {
        Self::Failed(error.into())
    }
}

pub struct UnnestOp {
    mode: UnnestMode,
    outer_on: Option<Expr>,
    exprs: Vec<Expr>,
    fields: Vec<Field>,
    batch_size: usize,
    pool: Option<Arc<MemoryPool>>,
    cached_output_schema: OnceLock<(Arc<Schema>, Arc<Schema>)>,
    compiled_exprs: OnceLock<Option<CompiledProgram>>,
    compiled_outer_on: OnceLock<Option<CompiledProgram>>,
    pub metrics: Arc<OperatorMetrics>,
}

impl UnnestOp {
    #[cfg(feature = "test-utils")]
    pub fn new(
        outer_on: Option<Expr>,
        exprs: Vec<Expr>,
        fields: Vec<Field>,
        batch_size: usize,
        pool: Option<Arc<MemoryPool>>,
    ) -> Self {
        Self {
            mode: UnnestMode::Unnest,
            outer_on,
            exprs,
            fields,
            batch_size: batch_size.max(1),
            pool,
            cached_output_schema: OnceLock::new(),
            compiled_exprs: OnceLock::new(),
            compiled_outer_on: OnceLock::new(),
            metrics: OperatorMetrics::new_arc(),
        }
    }

    pub fn new_compiled(
        mode: UnnestMode,
        outer_on: Option<Expr>,
        exprs: Vec<Expr>,
        fields: Vec<Field>,
        input_schema: &Schema,
        batch_size: usize,
        pool: Option<Arc<MemoryPool>>,
    ) -> Self {
        let input_arc = Arc::new(input_schema.clone());
        let mut out_schema = input_schema.clone();
        out_schema.fields.extend(fields.iter().cloned());
        let out_arc = Arc::new(out_schema);
        let compiled_exprs = ExprCompiler::compile_arc(&exprs, Arc::clone(&input_arc)).ok();
        let compiled_outer_on = outer_on
            .as_ref()
            .filter(|on| !matches!(on, Expr::Literal(ScalarValue::Boolean(true))))
            .and_then(|on| ExprCompiler::compile_filter_arc(on, Arc::clone(&out_arc)).ok());
        Self {
            mode,
            outer_on,
            exprs,
            fields,
            batch_size: batch_size.max(1),
            pool,
            cached_output_schema: OnceLock::from((input_arc, out_arc)),
            compiled_exprs: OnceLock::from(compiled_exprs),
            compiled_outer_on: OnceLock::from(compiled_outer_on),
            metrics: OperatorMetrics::new_arc(),
        }
    }

    pub(crate) fn output_schema_for(&self, input_schema: &Arc<Schema>) -> Arc<Schema> {
        let (cached_in, cached_out) = self.cached_output_schema.get_or_init(|| {
            let mut schema = input_schema.as_ref().clone();
            schema.fields.extend(self.fields.iter().cloned());
            (Arc::clone(input_schema), Arc::new(schema))
        });
        if Arc::ptr_eq(cached_in, input_schema) || cached_in.as_ref() == input_schema.as_ref() {
            Arc::clone(cached_out)
        } else {
            let mut schema = input_schema.as_ref().clone();
            schema.fields.extend(self.fields.iter().cloned());
            Arc::new(schema)
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn process(
        &self,
        batch: RowVector,
        mut emit: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        self.process_until(batch, |out| emit(out).map(ControlFlow::Continue))
    }

    pub(crate) fn process_until(
        &self,
        batch: RowVector,
        mut emit: impl FnMut(RowVector) -> exn::Result<ControlFlow<()>, ExecError>,
    ) -> exn::Result<(), ExecError> {
        let started = Instant::now();
        let result = self.produce(batch, |out| match emit(out)? {
            ControlFlow::Continue(()) => Ok(()),
            ControlFlow::Break(()) => Err(Stop::Satisfied),
        });
        self.metrics
            .add_wall_ns(started.elapsed().as_nanos() as u64);
        match result {
            Ok(()) | Err(Stop::Satisfied) => Ok(()),
            Err(Stop::Failed(error)) => Err(error),
        }
    }

    fn produce(
        &self,
        batch: RowVector,
        mut emit: impl FnMut(RowVector) -> Result<(), Stop>,
    ) -> Result<(), Stop> {
        let active = batch.active_rows();
        self.metrics.add_rows_in(active as u64);
        self.metrics.add_batches_in(1);
        if active == 0 {
            return Ok(());
        }
        let mut inputs = MemoryReservation::new(self.pool.clone(), "UnnestExec inputs");
        let mut retained = TableSet::default();
        if self.pool.is_some() {
            batch.visit_allocations(|id, _| {
                retained.insert(id);
            });
        }
        let compiled_exprs = self
            .compiled_exprs
            .get_or_init(|| ExprCompiler::compile_arc(&self.exprs, Arc::clone(&batch.schema)).ok());
        let raw_vectors = match compiled_exprs
            .as_ref()
            .and_then(|p| p.try_eval_trusted_with_active(&batch, batch.selection.as_ref()))
        {
            Some(result) => result?,
            None => self
                .exprs
                .iter()
                .map(|expr| {
                    ExprCompiler::eval_expr_with_active(expr, &batch, batch.selection.as_ref())
                })
                .collect::<exn::Result<Vec<_>, ExecError>>()?,
        };
        let vectors = raw_vectors
            .into_iter()
            .map(|values| {
                if !matches!(values.data_type(), DataType::Variant | DataType::Null) {
                    exn::bail!(ExecError::type_mismatch("UNNEST expects a VARIANT array"));
                }
                if self.pool.is_some() {
                    let mut bytes = 0usize;
                    values.visit_allocations(&mut |id, size| {
                        if retained.insert(id) {
                            bytes = bytes.saturating_add(size);
                        }
                    });
                    inputs.try_grow(bytes)?;
                }
                Ok(values)
            })
            .collect::<exn::Result<Vec<_>, ExecError>>()?;
        let schema = self.output_schema_for(&batch.schema);
        let mut charge = MemoryReservation::new(self.pool.clone(), "UnnestExec");
        if self.mode == UnnestMode::Flatten {
            self.process_flatten(&batch, &vectors[0], &schema, &mut charge, &mut emit)?;
            return Ok(());
        }
        let mut chunk = Chunk::new(vectors.len(), self.fields.len() > vectors.len());
        let mut arrays = Vec::with_capacity(vectors.len());
        let mut elements = Vec::with_capacity(vectors.len());
        let fixed = std::mem::size_of::<u32>().saturating_add(schema.len().saturating_mul(48));
        let condition = self
            .outer_on
            .as_ref()
            .filter(|on| !matches!(on, Expr::Literal(ScalarValue::Boolean(true))));
        if vectors.len() == 1
            && condition.is_none()
            && let Vector::Dictionary(dict) = &vectors[0]
            && self.try_process_dictionary(
                (&batch, active, dict),
                (&schema, fixed),
                &mut charge,
                &mut emit,
            )?
        {
            return Ok(());
        }
        let mut variant_builder = VariantBuilder::new();
        let mut flush =
            |chunk: &mut Chunk, charge: &mut MemoryReservation, fallback: Option<usize>| {
                let out =
                    if let Some(row) = fallback {
                        charge.try_grow(fixed)?;
                        let mut columns = batch.take(&[row as u32]).columns;
                        columns.extend(self.fields.iter().map(|f| {
                            Vector::new_constant(ScalarValue::Null(f.data_type.clone()), 1)
                        }));
                        RowVector::new(schema.clone(), columns).map_err(ExecError::from_vector)?
                    } else {
                        let out = chunk.take(&batch, &schema)?;
                        if let Some(on) = condition {
                            let compiled_on = self.compiled_outer_on.get_or_init(|| {
                                ExprCompiler::compile_filter_arc(on, Arc::clone(&out.schema)).ok()
                            });
                            let selected = match compiled_on
                                .as_ref()
                                .and_then(|p| p.try_eval_filter_trusted(&out, None))
                            {
                                Some(result) => result?,
                                None => ExprCompiler::eval_filter(on, &out)?,
                            };
                            if selected.active_count() == out.num_rows {
                                out
                            } else {
                                out.take(&selected.to_indices())
                            }
                        } else {
                            out
                        }
                    };
                let n = out.num_rows;
                if n > 0 {
                    self.metrics.add_rows_out(n as u64);
                    self.metrics.add_batches_out(1);
                    emit(out)?;
                }
                charge.clear();
                Ok::<_, Stop>(n)
            };
        let mut reserved = 0usize;
        let bulk_grow = fixed.saturating_mul(self.batch_size.min(256));
        for row in 0..batch.num_rows {
            if batch
                .selection
                .as_ref()
                .is_some_and(|s| !s.is_selected(row))
            {
                continue;
            }
            arrays.clear();
            for vector in &vectors {
                arrays.push(match vector.variant_at(row) {
                    None | Some(VariantRef::JsonNull) => None,
                    Some(VariantRef::Array(array)) => Some(array),
                    Some(_) => {
                        return Err(ExecError::type_mismatch(
                            "UNNEST encountered a non-array VARIANT",
                        )
                        .into());
                    }
                });
            }
            let count = arrays.iter().flatten().map(|a| a.len()).max().unwrap_or(0);
            let mut matched = 0;
            for index in 0..count {
                elements.clear();
                elements.extend(arrays.iter().map(|a| a.as_ref().and_then(|a| a.get(index))));
                let encoded_bytes = elements.iter().flatten().fold(0usize, |n, value| {
                    n.saturating_add(value.encoded_size_upper_bound())
                });
                let arena_limit = u32::MAX as usize;
                if encoded_bytes > arena_limit {
                    return Err(
                        ExecError::overflow("UNNEST row exceeds the Variant arena limit").into(),
                    );
                }
                if chunk.encoded_bytes.saturating_add(encoded_bytes) > arena_limit {
                    matched += flush(&mut chunk, &mut charge, None)?;
                    reserved = 0;
                }
                // Allow for growing builder capacities, temporary encodings, and the final arena.
                let bytes = fixed.saturating_add(encoded_bytes.saturating_mul(4));
                if reserved < bytes {
                    let deficit = bytes - reserved;
                    let chunk_grow = deficit.max(bulk_grow);
                    match charge.try_grow(chunk_grow) {
                        Ok(()) => reserved += chunk_grow,
                        Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {
                            if let Err(exact_err) = charge.try_grow(deficit) {
                                if exact_err.code != ErrorCode::MemoryLimitExceeded
                                    || chunk.rows.is_empty()
                                {
                                    return Err(exact_err.into());
                                }
                                matched += flush(&mut chunk, &mut charge, None)?;
                                charge.try_grow(bytes)?;
                                reserved = bytes;
                            } else {
                                reserved += deficit;
                            }
                        }
                        Err(err) => return Err(err.into()),
                    }
                }
                reserved -= bytes;
                chunk.rows.push(
                    u32::try_from(row)
                        .map_err(|_| ExecError::overflow("UNNEST row index overflow"))?,
                );
                chunk.encoded_bytes += encoded_bytes;
                if let Some(ordinals) = &mut chunk.ordinals {
                    ordinals.push((index + 1) as i64);
                }
                for (out, element) in chunk.columns.iter_mut().zip(&elements) {
                    match element {
                        Some(value) => {
                            variant_builder.clear();
                            variant_builder.add_value(*value).map_err(ExecError::from)?;
                            out.try_append_builder(&mut variant_builder)
                                .map_err(ExecError::from_vector)?;
                        }
                        None => out.append_null(),
                    }
                }
                if chunk.rows.len() == self.batch_size {
                    matched += flush(&mut chunk, &mut charge, None)?;
                    reserved = 0;
                }
            }
            if condition.is_some() {
                if !chunk.rows.is_empty() {
                    matched += flush(&mut chunk, &mut charge, None)?;
                    reserved = 0;
                }
                if matched == 0 {
                    flush(&mut chunk, &mut charge, Some(row))?;
                    reserved = 0;
                }
            } else if self.outer_on.is_some() && count == 0 {
                if !chunk.rows.is_empty() {
                    flush(&mut chunk, &mut charge, None)?;
                }
                flush(&mut chunk, &mut charge, Some(row))?;
                reserved = 0;
            }
        }
        if !chunk.rows.is_empty() {
            flush(&mut chunk, &mut charge, None)?;
        }
        Ok(())
    }

    /// Preserves dictionary encoding for single-column `UNNEST` over a `Dictionary` array vector:
    /// each referenced dictionary array is expanded once into a deduplicated element dictionary,
    /// avoiding per-row Variant re-encoding and letting downstream operators (e.g. `CAST`,
    /// `HashAgg`) keep operating on compact dictionary codes.
    fn try_process_dictionary(
        &self,
        (batch, active, dict): (&RowVector, usize, &DictionaryVector),
        (schema, fixed): (&Arc<Schema>, usize),
        charge: &mut MemoryReservation,
        emit: &mut impl FnMut(RowVector) -> Result<(), Stop>,
    ) -> Result<bool, Stop> {
        let dict_len = dict.values.len();
        if dict_len == 0 || dict_len > active / 2 {
            return Ok(false);
        }
        let (valid_rows, used_codes) = dict.active_codes(
            batch
                .selection
                .as_ref()
                .and_then(goose_vector::SelectivityVector::bitmap),
        );
        let mut dict_charge = MemoryReservation::new(self.pool.clone(), "UnnestExec dict");
        let mut elem_builder = VariantVectorBuilder::with_capacity(dict_len);
        let mut variant_builder = VariantBuilder::new();
        let mut scratch = Vec::new();
        let mut seen: TableMap<Vec<u8>, u32> = TableMap::default();
        let mut flat_elem_ids: Vec<u32> = Vec::new();
        let mut code_spans: Vec<(u32, u32)> = vec![(0, 0); dict_len];
        let mut next_elem_id = 0u32;
        let mut elem_arena_bytes = 0usize;

        for (code, span) in code_spans.iter_mut().enumerate() {
            if !used_codes.is_set(code) {
                continue;
            }
            let array = match dict.values.variant_at(code) {
                None | Some(VariantRef::JsonNull) => continue,
                Some(VariantRef::Array(array)) => array,
                Some(_) => {
                    return Err(
                        ExecError::type_mismatch("UNNEST encountered a non-array VARIANT").into(),
                    );
                }
            };
            let span_start = match u32::try_from(flat_elem_ids.len()) {
                Ok(v) => v,
                Err(_) => return Ok(false),
            };
            let mut span_len = 0u32;
            for idx in 0..array.len() {
                let Some(val) = array.get(idx) else {
                    break;
                };
                variant_builder.clear();
                variant_builder.add_value(val).map_err(ExecError::from)?;
                scratch.clear();
                variant_builder
                    .finish_append_to(&mut scratch)
                    .map_err(ExecError::from)?;
                let elem_id = if let Some(&existing) = seen.get(scratch.as_slice()) {
                    existing
                } else {
                    if elem_arena_bytes.saturating_add(scratch.len()) > u32::MAX as usize {
                        return Ok(false);
                    }
                    let grow = scratch.len().saturating_mul(3).saturating_add(64);
                    if let Err(err) = dict_charge.try_grow(grow) {
                        if err.code == ErrorCode::MemoryLimitExceeded {
                            return Ok(false);
                        }
                        return Err(err.into());
                    }
                    let id = next_elem_id;
                    next_elem_id = match next_elem_id.checked_add(1) {
                        Some(v) => v,
                        None => return Ok(false),
                    };
                    elem_builder
                        .try_append_variant_bytes(&scratch)
                        .map_err(ExecError::from_vector)?;
                    elem_arena_bytes += scratch.len();
                    seen.insert(scratch.clone(), id);
                    id
                };
                flat_elem_ids.push(elem_id);
                span_len += 1;
            }
            *span = (span_start, span_len);
        }
        drop(seen);
        drop(scratch);

        let elem_values = Arc::new(elem_builder.finish());
        let with_ordinality = self.fields.len() > 1;
        let cap = self.batch_size.min(4096);
        let mut row_indices = Vec::with_capacity(cap);
        let mut elem_indices = Vec::with_capacity(cap);
        let mut ordinals = with_ordinality.then(|| MutableBuffer::with_capacity(cap));
        let dict_indices = dict.indices.as_slice();

        let mut flush_chunk = |row_indices: &mut Vec<u32>,
                               elem_indices: &mut Vec<u32>,
                               ordinals: &mut Option<MutableBuffer<i64>>,
                               charge: &mut MemoryReservation,
                               fallback: Option<usize>|
         -> Result<(), Stop> {
            let out = if let Some(row) = fallback {
                charge.try_grow(fixed)?;
                let mut columns = batch.take(&[row as u32]).columns;
                columns.extend(
                    self.fields
                        .iter()
                        .map(|f| Vector::new_constant(ScalarValue::Null(f.data_type.clone()), 1)),
                );
                RowVector::new(schema.clone(), columns).map_err(ExecError::from_vector)?
            } else {
                let count = row_indices.len();
                if count == 0 {
                    return Ok(());
                }
                let mut columns = take_input_columns(batch, schema.len(), row_indices);
                let out_indices = AlignedBuffer::from_slice(elem_indices);
                columns.push(Vector::Dictionary(DictionaryVector {
                    indices: out_indices,
                    values: elem_values.clone(),
                    nulls: None,
                }));
                if let Some(ords) = ordinals {
                    let frozen =
                        std::mem::replace(ords, MutableBuffer::with_capacity(cap)).freeze();
                    columns.push(Vector::Flat(FlatVector::Int64 {
                        values: frozen,
                        nulls: None,
                    }));
                }
                row_indices.clear();
                elem_indices.clear();
                RowVector::new_with_rows(schema.clone(), columns, count)
                    .map_err(ExecError::from_vector)?
            };
            self.metrics.add_rows_out(out.num_rows as u64);
            self.metrics.add_batches_out(1);
            emit(out)?;
            charge.clear();
            Ok(())
        };

        let mut reserved = 0usize;
        let bulk_grow = fixed.saturating_mul(self.batch_size.min(4096));
        for row in 0..batch.num_rows {
            if batch
                .selection
                .as_ref()
                .is_some_and(|s| !s.is_selected(row))
            {
                continue;
            }
            let is_valid = valid_rows.as_ref().is_none_or(|b| b.is_set(row));
            let (span_start, span_len) = if is_valid {
                code_spans[dict_indices[row] as usize]
            } else {
                (0, 0)
            };
            if span_len == 0 {
                if self.outer_on.is_some() {
                    if !row_indices.is_empty() {
                        flush_chunk(
                            &mut row_indices,
                            &mut elem_indices,
                            &mut ordinals,
                            charge,
                            None,
                        )?;
                    }
                    flush_chunk(
                        &mut row_indices,
                        &mut elem_indices,
                        &mut ordinals,
                        charge,
                        Some(row),
                    )?;
                    reserved = 0;
                }
                continue;
            }
            let row_u32 =
                u32::try_from(row).map_err(|_| ExecError::overflow("UNNEST row index overflow"))?;
            let slice = &flat_elem_ids[span_start as usize..(span_start + span_len) as usize];
            for (k, &elem_id) in slice.iter().enumerate() {
                if reserved < fixed {
                    let deficit = fixed - reserved;
                    let chunk_grow = deficit.max(bulk_grow);
                    match charge.try_grow(chunk_grow) {
                        Ok(()) => reserved += chunk_grow,
                        Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {
                            if let Err(exact_err) = charge.try_grow(deficit) {
                                if exact_err.code != ErrorCode::MemoryLimitExceeded
                                    || row_indices.is_empty()
                                {
                                    return Err(exact_err.into());
                                }
                                flush_chunk(
                                    &mut row_indices,
                                    &mut elem_indices,
                                    &mut ordinals,
                                    charge,
                                    None,
                                )?;
                                charge.try_grow(fixed)?;
                                reserved = fixed;
                            } else {
                                reserved += deficit;
                            }
                        }
                        Err(err) => return Err(err.into()),
                    }
                }
                reserved -= fixed;
                row_indices.push(row_u32);
                elem_indices.push(elem_id);
                if let Some(ords) = &mut ordinals {
                    ords.push((k + 1) as i64);
                }
                if row_indices.len() == self.batch_size {
                    flush_chunk(
                        &mut row_indices,
                        &mut elem_indices,
                        &mut ordinals,
                        charge,
                        None,
                    )?;
                    reserved = 0;
                }
            }
        }
        if !row_indices.is_empty() {
            flush_chunk(
                &mut row_indices,
                &mut elem_indices,
                &mut ordinals,
                charge,
                None,
            )?;
        }
        Ok(true)
    }

    fn process_flatten(
        &self,
        batch: &RowVector,
        vector: &Vector,
        schema: &Arc<Schema>,
        charge: &mut MemoryReservation,
        emit: &mut impl FnMut(RowVector) -> Result<(), Stop>,
    ) -> Result<(), Stop> {
        let fixed = std::mem::size_of::<u32>().saturating_add(schema.len().saturating_mul(48));
        let condition = self
            .outer_on
            .as_ref()
            .filter(|on| !matches!(on, Expr::Literal(ScalarValue::Boolean(true))));
        let mut chunk = FlattenChunk::new();
        let mut variant_builder = VariantBuilder::new();
        let mut flush =
            |chunk: &mut FlattenChunk, charge: &mut MemoryReservation, fallback: Option<usize>| {
                let out =
                    if let Some(row) = fallback {
                        charge.try_grow(fixed)?;
                        let mut columns = batch.take(&[row as u32]).columns;
                        columns.extend(self.fields.iter().map(|f| {
                            Vector::new_constant(ScalarValue::Null(f.data_type.clone()), 1)
                        }));
                        RowVector::new(schema.clone(), columns).map_err(ExecError::from_vector)?
                    } else {
                        let out = chunk.take(batch, schema)?;
                        if let Some(on) = condition {
                            let compiled_on = self.compiled_outer_on.get_or_init(|| {
                                ExprCompiler::compile_filter_arc(on, Arc::clone(&out.schema)).ok()
                            });
                            let selected = match compiled_on
                                .as_ref()
                                .and_then(|p| p.try_eval_filter_trusted(&out, None))
                            {
                                Some(result) => result?,
                                None => ExprCompiler::eval_filter(on, &out)?,
                            };
                            if selected.active_count() == out.num_rows {
                                out
                            } else {
                                out.take(&selected.to_indices())
                            }
                        } else {
                            out
                        }
                    };
                let n = out.num_rows;
                if n > 0 {
                    self.metrics.add_rows_out(n as u64);
                    self.metrics.add_batches_out(1);
                    emit(out)?;
                }
                charge.clear();
                Ok::<_, Stop>(n)
            };

        let mut reserved = 0usize;
        let bulk_grow = fixed.saturating_mul(self.batch_size.min(256));
        let arena_limit = u32::MAX as usize;

        for row in 0..batch.num_rows {
            if batch
                .selection
                .as_ref()
                .is_some_and(|s| !s.is_selected(row))
            {
                continue;
            }
            let row_u32 = u32::try_from(row)
                .map_err(|_| ExecError::overflow("FLATTEN row index overflow"))?;
            let mut matched = 0usize;
            let mut count = 0usize;

            let mut push_entry = |key: Option<&str>,
                                  index: Option<i64>,
                                  value: VariantRef<'_>|
             -> Result<(), Stop> {
                count += 1;
                let encoded_bytes = value
                    .encoded_size_upper_bound()
                    .saturating_add(key.map_or(0, str::len));
                if encoded_bytes > arena_limit {
                    return Err(
                        ExecError::overflow("FLATTEN row exceeds the Variant arena limit").into(),
                    );
                }
                if chunk.encoded_bytes.saturating_add(encoded_bytes) > arena_limit {
                    matched += flush(&mut chunk, charge, None)?;
                    reserved = 0;
                }
                let bytes = fixed.saturating_add(encoded_bytes.saturating_mul(4));
                if reserved < bytes {
                    let deficit = bytes - reserved;
                    let chunk_grow = deficit.max(bulk_grow);
                    match charge.try_grow(chunk_grow) {
                        Ok(()) => reserved += chunk_grow,
                        Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {
                            if let Err(exact_err) = charge.try_grow(deficit) {
                                if exact_err.code != ErrorCode::MemoryLimitExceeded
                                    || chunk.rows.is_empty()
                                {
                                    return Err(exact_err.into());
                                }
                                matched += flush(&mut chunk, charge, None)?;
                                charge.try_grow(bytes)?;
                                reserved = bytes;
                            } else {
                                reserved += deficit;
                            }
                        }
                        Err(err) => return Err(err.into()),
                    }
                }
                reserved -= bytes;
                chunk.rows.push(row_u32);
                chunk.encoded_bytes += encoded_bytes;
                match key {
                    Some(k) => chunk
                        .keys
                        .try_append_str(k)
                        .map_err(ExecError::from_vector)?,
                    None => chunk.keys.append_null(),
                }
                match index {
                    Some(idx) => {
                        chunk.indices.push(idx);
                        chunk.index_nulls.push(true);
                    }
                    None => {
                        chunk.indices.push(0);
                        chunk.index_nulls.push(false);
                        chunk.has_null_index = true;
                    }
                }
                variant_builder.clear();
                variant_builder.add_value(value).map_err(ExecError::from)?;
                chunk
                    .values
                    .try_append_builder(&mut variant_builder)
                    .map_err(ExecError::from_vector)?;
                if chunk.rows.len() == self.batch_size {
                    matched += flush(&mut chunk, charge, None)?;
                    reserved = 0;
                }
                Ok(())
            };

            match vector.variant_at(row) {
                Some(VariantRef::Array(arr)) => {
                    for (idx, elem) in arr.iter().enumerate() {
                        push_entry(None, Some(idx as i64), elem)?;
                    }
                }
                Some(VariantRef::Object(obj)) => {
                    for (k, val) in obj.iter() {
                        push_entry(Some(k), None, val)?;
                    }
                }
                _ => {}
            }

            if condition.is_some() {
                if !chunk.rows.is_empty() {
                    matched += flush(&mut chunk, charge, None)?;
                    reserved = 0;
                }
                if matched == 0 {
                    flush(&mut chunk, charge, Some(row))?;
                    reserved = 0;
                }
            } else if self.outer_on.is_some() && count == 0 {
                if !chunk.rows.is_empty() {
                    flush(&mut chunk, charge, None)?;
                }
                flush(&mut chunk, charge, Some(row))?;
                reserved = 0;
            }
        }
        if !chunk.rows.is_empty() {
            flush(&mut chunk, charge, None)?;
        }
        Ok(())
    }
}

fn take_input_columns(input: &RowVector, out_cols: usize, rows: &[u32]) -> Vec<Vector> {
    // Share input payloads across each repeat of a row, including variable-length constants.
    let mut columns = Vec::with_capacity(out_cols);
    for values in &input.columns {
        columns.push(values.take_shared(rows));
    }
    columns
}

struct Chunk {
    ordinals: Option<goose_vector::MutableBuffer<i64>>,
    rows: Vec<u32>,
    columns: Vec<VariantVectorBuilder>,
    encoded_bytes: usize,
}

impl Chunk {
    pub fn new(cols: usize, ordinality: bool) -> Self {
        Self {
            ordinals: ordinality.then(goose_vector::MutableBuffer::new),
            rows: Vec::new(),
            columns: (0..cols)
                .map(|_| VariantVectorBuilder::with_capacity(0))
                .collect(),
            encoded_bytes: 0,
        }
    }

    fn take(
        &mut self,
        input: &RowVector,
        schema: &Arc<Schema>,
    ) -> exn::Result<RowVector, ExecError> {
        let mut columns = take_input_columns(input, schema.len(), &self.rows);
        for builder in &mut self.columns {
            let finished =
                std::mem::replace(builder, VariantVectorBuilder::with_capacity(0)).finish();
            columns.push(Vector::Flat(finished));
        }
        if let Some(ordinals) = &mut self.ordinals {
            columns.push(Vector::Flat(goose_vector::FlatVector::Int64 {
                values: std::mem::take(ordinals).freeze(),
                nulls: None,
            }));
        }
        let count = self.rows.len();
        self.rows = Vec::new();
        self.encoded_bytes = 0;
        RowVector::new_with_rows(schema.clone(), columns, count).map_err(ExecError::from_vector)
    }
}

struct FlattenChunk {
    rows: Vec<u32>,
    keys: StringViewBuilder,
    indices: MutableBuffer<i64>,
    index_nulls: MutableBitmap,
    has_null_index: bool,
    values: VariantVectorBuilder,
    encoded_bytes: usize,
}

impl FlattenChunk {
    fn new() -> Self {
        Self {
            rows: Vec::new(),
            keys: StringViewBuilder::with_capacity(0),
            indices: MutableBuffer::new(),
            index_nulls: MutableBitmap::with_capacity(0),
            has_null_index: false,
            values: VariantVectorBuilder::with_capacity(0),
            encoded_bytes: 0,
        }
    }

    fn take(
        &mut self,
        input: &RowVector,
        schema: &Arc<Schema>,
    ) -> exn::Result<RowVector, ExecError> {
        let mut columns = take_input_columns(input, schema.len(), &self.rows);
        let keys = std::mem::replace(&mut self.keys, StringViewBuilder::with_capacity(0)).finish();
        let indices = std::mem::take(&mut self.indices).freeze();
        let index_nulls = std::mem::replace(&mut self.index_nulls, MutableBitmap::with_capacity(0));
        let nulls = self.has_null_index.then(|| index_nulls.freeze());
        self.has_null_index = false;
        let values =
            std::mem::replace(&mut self.values, VariantVectorBuilder::with_capacity(0)).finish();
        columns.push(Vector::Flat(keys));
        columns.push(Vector::Flat(FlatVector::Int64 {
            values: indices,
            nulls,
        }));
        columns.push(Vector::Flat(values));
        let count = self.rows.len();
        self.rows = Vec::new();
        self.encoded_bytes = 0;
        RowVector::new_with_rows(schema.clone(), columns, count).map_err(ExecError::from_vector)
    }
}
