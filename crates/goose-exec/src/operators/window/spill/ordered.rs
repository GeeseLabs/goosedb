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

//! Ordered partition spill cursors and streaming window row emission.

use crate::ExecError;
use crate::MemoryPool;
use crate::MemoryReservation;
use crate::operators::ordering::compare_vector_row_to_scalar;
use crate::operators::sort;
use crate::operators::window::CompiledKeys;
use crate::operators::window::Expr;
use crate::operators::window::FlatVector;
use crate::operators::window::PreparedFilter;
use crate::operators::window::PreparedValue;
use crate::operators::window::RowVector;
use crate::operators::window::ScalarValue;
use crate::operators::window::SelectivityVector;
use crate::operators::window::Vector;
use crate::operators::window::WindowExpr;
use crate::operators::window::WindowFunc;
use crate::operators::window::WindowStage;
use crate::operators::window::concat_workspace_bytes;
use crate::operators::window::slice_selectivity;
use crate::operators::window::spill::DataType;
use crate::operators::window::spill::ErrorCode;
use crate::operators::window::spill::FrameState;
use crate::operators::window::spill::MutableBuffer;
use crate::operators::window::spill::SortExpr;
use crate::operators::window::spill::TableSet;
use crate::operators::window::spill::runs::IndexedRun;
use crate::spill_buffer::SpillableBatchBuffer;
pub(crate) struct SpillCursor<'a> {
    run: &'a IndexedRun,
    stage: &'a WindowStage<'a>,
    span: std::ops::Range<usize>,
    batch: Option<RowVector>,
    memory: MemoryReservation,
}

impl<'a> SpillCursor<'a> {
    pub fn new(stage: &'a WindowStage<'a>, run: &'a IndexedRun) -> Self {
        Self {
            run,
            stage,
            span: 0..0,
            batch: None,
            memory: stage.charge(),
        }
    }

    pub(crate) fn load(&mut self, position: usize) -> exn::Result<(usize, bool), ExecError> {
        if self.span.contains(&position) {
            return Ok((position - self.span.start, false));
        }
        let index = self.run.ends.partition_point(|&end| end <= position);
        if index == self.run.ends.len() {
            exn::bail!(ExecError::internal(
                "Window spill cursor exceeds its row count"
            ));
        }
        self.stage.check()?;
        self.batch = None;
        self.memory.clear();
        let batch = self
            .run
            .run
            .reader
            .read_batch(index)
            .map_err(ExecError::from_io)?;
        self.memory.try_grow(batch.approx_memory_bytes())?;
        self.batch = Some(batch);
        let start = index.checked_sub(1).map_or(0, |prev| self.run.ends[prev]);
        self.span = start..self.run.ends[index];
        Ok((position - start, true))
    }

    pub fn batch(&self) -> &RowVector {
        self.batch.as_ref().expect("cursor positioned")
    }
}

impl WindowStage<'_> {
    // Retry only row-ordered expressions. A compound expression must see the
    // whole block so that a later operation cannot report an error first.
    pub(crate) fn eval_slices(
        &self,
        batch: &RowVector,
        expr: &Expr,
        active: Option<&SelectivityVector>,
        memory: &mut MemoryReservation,
        mut visit: impl FnMut(
            &RowVector,
            Option<&SelectivityVector>,
            &mut MemoryReservation,
            usize,
        ) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        if batch.num_rows == 0 || !self.pool.as_ref().is_some_and(|pool| pool.is_bounded()) {
            self.check()?;
            let base = memory.bytes();
            return visit(batch, active, memory, base);
        }
        let referenced = sort::exprs_referenced_columns(std::iter::once(expr), &self.input_schema);
        let can_slice = sort::count_fallible_ops(expr, &self.input_schema) <= 1;
        let mut start = 0;
        let mut step = batch.num_rows;
        while start < batch.num_rows {
            self.check()?;
            let len = step.min(batch.num_rows - start);
            let base = memory.bytes();
            let mut attempt = |memory: &mut MemoryReservation| {
                let slice;
                let selection;
                let (input, mask) = if len == batch.num_rows {
                    (batch, active)
                } else {
                    slice = crate::operators::window::slice_referenced_columns(
                        batch,
                        start,
                        len,
                        &referenced,
                        memory,
                    )?;
                    selection = active.map(|m| slice_selectivity(m, start, len));
                    (&slice, selection.as_ref())
                };
                let compacted = sort::compact_dictionary_columns(
                    input,
                    mask,
                    &referenced,
                    memory,
                    &mut input_allocations(input),
                    None,
                )?;
                visit(&compacted, mask, memory, base)
            };
            match attempt(memory) {
                Ok(()) => start += len,
                Err(err) => {
                    memory.shrink(memory.bytes().saturating_sub(base));
                    if !can_slice || len <= 1 || err.code != ErrorCode::MemoryLimitExceeded {
                        return Err(err);
                    }
                    step = len / 2;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn eval_filter(
        &self,
        batch: &RowVector,
        pred: &Expr,
        program: &PreparedFilter,
        memory: &mut MemoryReservation,
    ) -> exn::Result<SelectivityVector, ExecError> {
        memory.try_grow(batch.num_rows.div_ceil(8))?;
        let mut bits = goose_vector::MutableBitmap::with_capacity(batch.num_rows);
        self.eval_slices(batch, pred, None, memory, |slice, _, memory, base| {
            let _scope = memory.pool().and_then(MemoryPool::enter_eval_memory_scope);
            let selected = program.eval(pred, slice)?;
            for row in 0..slice.num_rows {
                bits.push(selected.is_selected(row));
            }
            memory.try_resize(base)
        })?;
        Ok(SelectivityVector::from_bitmap(bits.freeze()))
    }

    pub fn eval_value(
        &self,
        batch: &RowVector,
        expr: &Expr,
        active: Option<&SelectivityVector>,
        memory: &mut MemoryReservation,
        seen: &mut TableSet<usize>,
        eval: impl Fn(&RowVector, Option<&SelectivityVector>) -> exn::Result<Vector, ExecError>,
    ) -> exn::Result<Vector, ExecError> {
        let initial = memory.bytes();
        let mut parts = Vec::new();
        let mut retained = seen.clone();
        self.eval_slices(batch, expr, active, memory, |slice, mask, memory, base| {
            let scope = memory.pool().and_then(MemoryPool::enter_eval_memory_scope);
            let value = eval(slice, mask)?;
            let mut added = TableSet::default();
            let mut bytes = 0usize;
            value.visit_allocations(&mut |id, size| {
                if !retained.contains(&id) && added.insert(id) {
                    bytes = bytes.saturating_add(size);
                }
            });
            memory.absorb_eval_scope_resize(scope, base.saturating_add(bytes))?;
            retained.extend(added);
            parts.push(value);
            Ok(())
        })?;
        if parts.len() == 1 {
            *seen = retained;
            return Ok(parts.pop().unwrap());
        }
        memory.try_grow(concat_workspace_bytes(&parts))?;
        let refs = parts.iter().collect::<Vec<_>>();
        let joined =
            Vector::concat(&parts[0].data_type(), &refs).map_err(ExecError::from_vector)?;
        drop(parts);
        memory.try_resize(initial.saturating_add(vector_bytes(&joined, seen)))?;
        Ok(joined)
    }
}

pub(crate) struct KeyCursor<'a> {
    compiled: CompiledKeys,
    keys: &'a [SortExpr],
    input: SpillCursor<'a>,
    values: Vec<Vector>,
    memory: MemoryReservation,
}

impl<'a> KeyCursor<'a> {
    pub fn new(stage: &'a WindowStage<'a>, run: &'a IndexedRun, keys: &'a [SortExpr]) -> Self {
        Self {
            compiled: CompiledKeys::sort(keys, &stage.input_schema),
            keys,
            input: SpillCursor::new(stage, run),
            values: Vec::new(),
            memory: stage.charge(),
        }
    }

    pub fn position(&mut self, row: usize) -> exn::Result<usize, ExecError> {
        if !self.input.span.contains(&row) {
            self.values.clear();
            self.memory.clear();
        }
        let (local, changed) = self.input.load(row)?;
        if changed {
            let mut allocations = input_allocations(self.input.batch());
            for (index, key) in self.keys.iter().enumerate() {
                let value = self.input.stage.eval_value(
                    self.input.batch(),
                    &key.expr,
                    None,
                    &mut self.memory,
                    &mut allocations,
                    |slice, _| self.compiled.eval_one(index, slice),
                )?;
                self.values.push(value);
            }
        }
        Ok(local)
    }

    fn end_of_span(&mut self, start: usize, end: usize) -> exn::Result<usize, ExecError> {
        if self.keys.is_empty() || end - start <= 1 {
            return Ok(end);
        }
        let local = self.position(start)?;
        let keys: Vec<_> = self
            .values
            .iter()
            .map(|key| key.get_scalar(local))
            .collect();
        let mut keys_memory = self.input.stage.charge();
        keys_memory.try_grow(keys.iter().map(scalar_bytes).sum())?;
        let mut row = start + 1;
        while row < end {
            let local = self.position(row)?;
            let stop = self.input.span.end.min(end);
            let equal = |i| {
                self.values
                    .iter()
                    .zip(self.keys)
                    .zip(&keys)
                    .all(|((value, spec), key)| {
                        compare_vector_row_to_scalar(value, i, key, spec).is_eq()
                    })
            };
            if !equal(local) {
                return Ok(row);
            }
            // Partitions and peer runs are contiguous in the external sort order.
            let last = local + (stop - row) - 1;
            if !equal(last) {
                let (mut lo, mut hi) = (local + 1, last);
                while lo < hi {
                    let mid = lo + (hi - lo) / 2;
                    if equal(mid) {
                        lo = mid + 1;
                    } else {
                        hi = mid;
                    }
                }
                return Ok(row + lo - local);
            }
            row = stop;
        }
        Ok(end)
    }
}

pub(crate) fn scalar_bytes(value: &ScalarValue) -> usize {
    size_of::<ScalarValue>().saturating_add(match value {
        ScalarValue::Utf8(value) => value.capacity(),
        ScalarValue::Binary(value) => value.capacity(),
        ScalarValue::Variant(value) => value.as_bytes().len(),
        _ => 0,
    })
}

pub fn input_allocations(batch: &RowVector) -> goose_ir::hash::TableSet<usize> {
    let mut seen = goose_ir::hash::TableSet::default();
    batch.visit_allocations(|id, _| {
        seen.insert(id);
    });
    seen
}

pub(crate) fn vector_bytes(value: &Vector, seen: &mut goose_ir::hash::TableSet<usize>) -> usize {
    let mut bytes = 0usize;
    value.visit_allocations(&mut |id, size| {
        if seen.insert(id) {
            bytes = bytes.saturating_add(size);
        }
    });
    bytes
}

pub struct ValueCursor<'a> {
    input: SpillCursor<'a>,
    expr: Option<(&'a Expr, &'a PreparedValue)>,
    filter: Option<(&'a Expr, &'a PreparedFilter)>,
    values: Option<Vector>,
    selected: Option<SelectivityVector>,
    memory: MemoryReservation,
}

impl<'a> ValueCursor<'a> {
    pub fn new(
        stage: &'a WindowStage<'a>,
        run: &'a IndexedRun,
        expr: Option<(&'a Expr, &'a PreparedValue)>,
        filter: Option<(&'a Expr, &'a PreparedFilter)>,
    ) -> Self {
        Self {
            input: SpillCursor::new(stage, run),
            expr,
            filter,
            values: None,
            selected: None,
            memory: stage.charge(),
        }
    }

    pub fn get(&mut self, row: usize) -> exn::Result<ScalarValue, ExecError> {
        if !self.input.span.contains(&row) {
            self.values = None;
            self.selected = None;
            self.memory.clear();
        }
        let (local, changed) = self.input.load(row)?;
        if changed {
            let batch = self.input.batch();
            let stage = self.input.stage;
            self.selected = self
                .filter
                .map(|(filter, program)| {
                    stage.eval_filter(batch, filter, program, &mut self.memory)
                })
                .transpose()?;
            if let Some((expr, program)) = self.expr {
                self.values = Some(stage.eval_value(
                    batch,
                    expr,
                    self.selected.as_ref(),
                    &mut self.memory,
                    &mut input_allocations(batch),
                    |slice, active| program.eval_preserving_dictionaries(expr, slice, active),
                )?);
            }
        }
        Ok(
            if self
                .selected
                .as_ref()
                .is_some_and(|mask| !mask.is_selected(local))
            {
                ScalarValue::Null(DataType::Null)
            } else {
                self.values
                    .as_ref()
                    .map_or(ScalarValue::Boolean(true), |values| {
                        values.get_scalar(local)
                    })
            },
        )
    }
}

pub(crate) struct OrderedWindow<'a, 'out> {
    stage: &'a WindowStage<'a>,
    run: &'a IndexedRun,
    partition: KeyCursor<'a>,
    peers: KeyCursor<'a>,
    payload: SpillCursor<'a>,
    output: &'out mut SpillableBatchBuffer,
    chunk_rows: usize,
}

impl<'a, 'out> OrderedWindow<'a, 'out> {
    pub fn new(
        stage: &'a WindowStage<'a>,
        run: &'a IndexedRun,
        partition_by: &'a [SortExpr],
        order_by: &'a [SortExpr],
        output: &'out mut SpillableBatchBuffer,
        chunk_rows: usize,
    ) -> Self {
        Self {
            stage,
            run,
            partition: KeyCursor::new(stage, run, partition_by),
            peers: KeyCursor::new(stage, run, order_by),
            payload: SpillCursor::new(stage, run),
            output,
            chunk_rows,
        }
    }

    pub(crate) fn emit_all(&mut self) -> exn::Result<(), ExecError> {
        let mut start = 0;
        while start < self.run.run.rows {
            let end = self.partition.end_of_span(start, self.run.run.rows)?;
            self.emit_partition(start..end)?;
            start = end;
        }
        Ok(())
    }

    /// Ranking needs only the current partition and peer boundaries. Emit typed
    /// columns directly and share the input payload with the spill cursor.
    fn emit_ranks(&mut self, partition: std::ops::Range<usize>) -> exn::Result<(), ExecError> {
        let stage = self.stage;
        let bound = WindowExpr::prefix_function(stage.exprs).zip(stage.limit);
        let mut end = partition.end;
        if let Some((WindowFunc::RowNumber, k)) = bound {
            end = end.min(partition.start.saturating_add(k));
        }
        let needs_peers = stage.exprs.iter().any(|w| w.func != WindowFunc::RowNumber);
        let mut current = partition.start;
        let mut peer = current..current;
        let mut dense_rank = 0usize;
        while current < end {
            stage.check()?;
            let (local, _) = self.payload.load(current)?;
            let payload = self.payload.batch();
            let width = stage.exprs.len().saturating_mul(size_of::<i64>());
            let rows = (end - current)
                .min(payload.num_rows - local)
                .min(self.chunk_rows)
                .min((stage.available() / width / 2).max(1));
            let mut charge = stage.charge();
            charge.try_grow(
                rows.saturating_mul(width)
                    .saturating_add(stage.exprs.len() * 64),
            )?;
            let mut results: Vec<MutableBuffer<i64>> = stage
                .exprs
                .iter()
                .map(|_| MutableBuffer::with_capacity(rows))
                .collect();
            let start = current;
            while current < start + rows {
                if current == peer.end {
                    peer = current..if needs_peers {
                        self.peers.end_of_span(current, end)?
                    } else {
                        end
                    };
                    dense_rank += 1;
                }
                let rank = peer.start - partition.start + 1;
                if matches!(bound, Some((WindowFunc::Rank, k)) if rank > k)
                    || matches!(bound, Some((WindowFunc::DenseRank, k)) if dense_rank > k)
                {
                    end = current;
                    break;
                }
                let stop = peer.end.min(start + rows);
                for (expr, values) in stage.exprs.iter().zip(&mut results) {
                    match expr.func {
                        WindowFunc::RowNumber => {
                            for i in current..stop {
                                values.push((i - partition.start + 1) as i64);
                            }
                        }
                        WindowFunc::Rank | WindowFunc::DenseRank => {
                            let value = if expr.func == WindowFunc::Rank {
                                rank
                            } else {
                                dense_rank
                            } as i64;
                            for _ in current..stop {
                                values.push(value);
                            }
                        }
                        _ => unreachable!("ranking-only window"),
                    }
                }
                current = stop;
            }
            if start < current {
                let mut batch = payload.slice(local, current - start);
                batch.columns.extend(results.into_iter().map(|values| {
                    Vector::Flat(FlatVector::Int64 {
                        values: values.freeze(),
                        nulls: None,
                    })
                }));
                batch.schema = stage.schema.clone();
                stage.metrics.add_rows_out(batch.num_rows as u64);
                stage.metrics.add_batches_out(1);
                if let Some(filter) = stage.post_filter {
                    if let Some(filtered) = filter.process(batch)? {
                        self.output.push_with_charge(filtered, Some(&mut charge))?;
                    }
                } else {
                    self.output.push_with_charge(batch, Some(&mut charge))?;
                }
            }
        }
        Ok(())
    }

    fn emit_partition(&mut self, partition: std::ops::Range<usize>) -> exn::Result<(), ExecError> {
        let stage = self.stage;
        if stage.exprs.iter().all(|expr| expr.func.is_rank()) {
            return self.emit_ranks(partition);
        }
        let bound = WindowExpr::prefix_function(stage.exprs).zip(stage.limit);
        let mut states = stage
            .exprs
            .iter()
            .zip(&self.run.programs)
            .map(|(expr, programs)| {
                FrameState::new(stage, self.run, expr, programs, self.chunk_rows)
            })
            .collect::<exn::Result<Vec<_>, ExecError>>()?;
        let mut current = partition.start;
        let mut peer = current..current;
        let mut dense_rank = 0usize;
        let mut finished = false;
        while current < partition.end && !finished {
            stage.check()?;
            let (local, _) = self.payload.load(current)?;
            let payload = self.payload.batch();
            let chunk = self
                .chunk_rows
                .min(payload.num_rows - local)
                .min(partition.end - current);
            let mut charge = stage.charge();
            let mut results: Vec<Vec<ScalarValue>> = states.iter().map(|_| Vec::new()).collect();
            let mut emitted = 0;
            let mut pending = 0;
            let mut flush = |emitted: usize,
                             pending: &mut usize,
                             results: &mut [Vec<ScalarValue>],
                             charge: &mut MemoryReservation,
                             force: bool|
             -> exn::Result<(), ExecError> {
                if emitted > *pending && (force || charge.bytes() >= stage.available() / 3) {
                    emit_window_rows(
                        stage,
                        self.output,
                        payload.slice(local + *pending, emitted - *pending),
                        results,
                        charge,
                    )?;
                    charge.clear();
                    *pending = emitted;
                }
                Ok(())
            };
            for position in current..current + chunk {
                // Preserve room for peer lookup and frame cursors before
                // evaluating the next row, even if the output itself fits.
                flush(emitted, &mut pending, &mut results, &mut charge, false)?;
                if position == peer.end {
                    peer = position..self.peers.end_of_span(position, partition.end)?;
                    dense_rank += 1;
                }
                let row_number = position - partition.start + 1;
                let rank = peer.start - partition.start + 1;
                if let Some((func, k)) = bound {
                    let value = match func {
                        WindowFunc::Rank => rank,
                        WindowFunc::DenseRank => dense_rank,
                        _ => row_number,
                    };
                    if value > k {
                        finished = true;
                        break;
                    }
                }
                let mut row = Vec::with_capacity(states.len());
                let mut row_charge = stage.charge();
                for state in &mut states {
                    flush(emitted, &mut pending, &mut results, &mut charge, false)?;
                    let value = state.compute(
                        payload,
                        local + emitted,
                        position,
                        &peer,
                        &partition,
                        dense_rank,
                    )?;
                    let bytes = scalar_bytes(&value).saturating_mul(3);
                    match row_charge.try_grow(bytes) {
                        Ok(()) => {}
                        Err(error)
                            if error.code == ErrorCode::MemoryLimitExceeded
                                && emitted > pending =>
                        {
                            // Retain this value while freeing finished rows.
                            // The frame cursor has already advanced.
                            flush(emitted, &mut pending, &mut results, &mut charge, true)?;
                            row_charge.try_grow(bytes)?;
                        }
                        Err(error) => return Err(error),
                    }
                    row.push(value);
                }
                let bytes = row_charge.bytes();
                charge.take_charge(&mut row_charge, bytes)?;
                for (value, values) in row.into_iter().zip(&mut results) {
                    values.push(value);
                }
                emitted += 1;
            }
            if emitted == 0 {
                break;
            }
            flush(emitted, &mut pending, &mut results, &mut charge, true)?;
            current += emitted;
        }
        Ok(())
    }
}

pub(crate) fn emit_window_rows(
    stage: &WindowStage<'_>,
    out: &mut SpillableBatchBuffer,
    mut batch: RowVector,
    results: &mut [Vec<ScalarValue>],
    charge: &mut MemoryReservation,
) -> exn::Result<(), ExecError> {
    for (values, field) in results
        .iter_mut()
        .zip(&stage.schema.fields[stage.input_schema.len()..])
    {
        let vector = Vector::from_scalars(&field.data_type, &std::mem::take(values))
            .map_err(ExecError::from_vector)?;
        batch.columns.push(vector);
    }
    batch.schema = stage.schema.clone();
    stage.metrics.add_rows_out(batch.num_rows as u64);
    stage.metrics.add_batches_out(1);
    if let Some(filter) = stage.post_filter {
        if let Some(filtered) = filter.process(batch)? {
            return out.push_with_charge(filtered, Some(charge));
        }
        return Ok(());
    }
    out.push_with_charge(batch, Some(charge))
}
