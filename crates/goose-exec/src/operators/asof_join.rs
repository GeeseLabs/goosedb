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

use std::cmp::Ordering;
use std::mem::size_of;
use std::sync::Arc;

use goose_ir::AsofJoinType;
use goose_ir::AsofMatchOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::types::cmp_i64_f64;
use goose_vector::ColumnBuilder;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::StringView;
use goose_vector::VariantSlice;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::operators::exchange::CompiledKeys;
use crate::operators::sort::scalar_slice_bytes;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::CheckCancelled;
use crate::spill_buffer::charge_batch;

const MERGE_LABEL: &str = "AsofJoinMerge";

pub(crate) struct AsofMergeSpec {
    pub(crate) sorted_left: BatchStream,
    pub(crate) sorted_right: BatchStream,
    pub(crate) left_keys: Vec<Expr>,
    pub(crate) right_keys: Vec<Expr>,
    pub(crate) left_time: Expr,
    pub(crate) right_time: Expr,
    pub(crate) left_schema: Schema,
    pub(crate) right_schema: Schema,
    pub(crate) output_schema: Arc<Schema>,
    pub(crate) output_projection: Option<(Vec<usize>, Vec<usize>)>,
    pub(crate) join_type: AsofJoinType,
    pub(crate) match_op: AsofMatchOp,
    pub(crate) pool: Option<Arc<MemoryPool>>,
    pub(crate) batch_size: usize,
}

pub(crate) fn merge_stream(spec: AsofMergeSpec) -> BatchStream {
    let (left_columns, right_columns) = spec.output_projection.unwrap_or_else(|| {
        (
            (0..spec.left_schema.len()).collect(),
            (0..spec.right_schema.len()).collect(),
        )
    });
    let right_types = right_columns
        .iter()
        .map(|&i| spec.right_schema.field(i).data_type.clone())
        .collect();
    let mut merge = AsofMerge {
        left: Cursor::new(
            spec.sorted_left,
            spec.left_keys,
            spec.left_time,
            spec.left_schema,
        ),
        right: Cursor::new(
            spec.sorted_right,
            spec.right_keys,
            spec.right_time,
            spec.right_schema,
        ),
        best: None,
        pool: spec.pool,
        batch_size: spec.batch_size.max(1),
        output_schema: spec.output_schema,
        left_columns,
        right_columns,
        right_types,
        join_type: spec.join_type,
        match_op: spec.match_op,
    };
    BatchStream::from_pull(Box::new(move |check| merge.next(check)))
}

pub(crate) fn sort_order(keys: &[Expr], time: &Expr, op: AsofMatchOp) -> Vec<SortExpr> {
    keys.iter()
        .cloned()
        .map(|expr| SortExpr {
            expr,
            asc: true,
            nulls_first: false,
        })
        .chain(std::iter::once(SortExpr {
            expr: time.clone(),
            asc: op.is_backward(),
            nulls_first: false,
        }))
        .collect()
}

pub struct Key {
    group: Vec<ScalarValue>,
    time: ScalarValue,
}

impl Key {
    pub fn bytes(&self) -> usize {
        scalar_slice_bytes(&self.group)
            .saturating_add(scalar_slice_bytes(std::slice::from_ref(&self.time)))
    }
}

pub fn cmp_value(l: &ScalarValue, r: &ScalarValue) -> Option<Ordering> {
    match (l, r) {
        (ScalarValue::Int64(i), ScalarValue::Float64(f)) => cmp_i64_f64(*i, *f),
        (ScalarValue::Float64(f), ScalarValue::Int64(i)) => {
            cmp_i64_f64(*i, *f).map(Ordering::reverse)
        }
        _ => l.sql_partial_cmp(r),
    }
}

/// Zero-allocation cell comparison across two vectors matching [`cmp_value`] semantics.
/// Assumes callers have already verified both cells are non-null.
#[inline]
fn cmp_vector_cell(a: &Vector, ra: usize, b: &Vector, rb: usize) -> Option<Ordering> {
    if let (Vector::Flat(fa), Vector::Flat(fb)) = (a, b) {
        match (fa, fb) {
            (FlatVector::Boolean { values: va, .. }, FlatVector::Boolean { values: vb, .. }) => {
                return Some(va.is_set(ra).cmp(&vb.is_set(rb)));
            }
            (FlatVector::Int8 { values: va, .. }, FlatVector::Int8 { values: vb, .. }) => {
                return Some(va.as_slice()[ra].cmp(&vb.as_slice()[rb]));
            }
            (FlatVector::Int16 { values: va, .. }, FlatVector::Int16 { values: vb, .. }) => {
                return Some(va.as_slice()[ra].cmp(&vb.as_slice()[rb]));
            }
            (FlatVector::Int32 { values: va, .. }, FlatVector::Int32 { values: vb, .. })
            | (FlatVector::Date32 { values: va, .. }, FlatVector::Date32 { values: vb, .. }) => {
                return Some(va.as_slice()[ra].cmp(&vb.as_slice()[rb]));
            }
            (FlatVector::Int64 { values: va, .. }, FlatVector::Int64 { values: vb, .. })
            | (
                FlatVector::TimestampMicros { values: va, .. },
                FlatVector::TimestampMicros { values: vb, .. },
            ) => {
                return Some(va.as_slice()[ra].cmp(&vb.as_slice()[rb]));
            }
            (FlatVector::UInt8 { values: va, .. }, FlatVector::UInt8 { values: vb, .. }) => {
                return Some(va.as_slice()[ra].cmp(&vb.as_slice()[rb]));
            }
            (FlatVector::UInt16 { values: va, .. }, FlatVector::UInt16 { values: vb, .. }) => {
                return Some(va.as_slice()[ra].cmp(&vb.as_slice()[rb]));
            }
            (FlatVector::UInt32 { values: va, .. }, FlatVector::UInt32 { values: vb, .. }) => {
                return Some(va.as_slice()[ra].cmp(&vb.as_slice()[rb]));
            }
            (FlatVector::UInt64 { values: va, .. }, FlatVector::UInt64 { values: vb, .. }) => {
                return Some(va.as_slice()[ra].cmp(&vb.as_slice()[rb]));
            }
            (FlatVector::Float32 { values: va, .. }, FlatVector::Float32 { values: vb, .. }) => {
                return ScalarValue::Float32(va.as_slice()[ra])
                    .sql_partial_cmp(&ScalarValue::Float32(vb.as_slice()[rb]));
            }
            (FlatVector::Float64 { values: va, .. }, FlatVector::Float64 { values: vb, .. }) => {
                return ScalarValue::Float64(va.as_slice()[ra])
                    .sql_partial_cmp(&ScalarValue::Float64(vb.as_slice()[rb]));
            }
            (
                FlatVector::Decimal128 {
                    values: va,
                    scale: sa,
                    ..
                },
                FlatVector::Decimal128 {
                    values: vb,
                    scale: sb,
                    ..
                },
            ) if sa == sb => {
                return Some(va.as_slice()[ra].cmp(&vb.as_slice()[rb]));
            }
            (
                FlatVector::Utf8 {
                    views: va,
                    buffers: bufs_a,
                    ..
                },
                FlatVector::Utf8 {
                    views: vb,
                    buffers: bufs_b,
                    ..
                },
            ) => {
                return Some(
                    va.as_slice()[ra]
                        .as_str(bufs_a)
                        .cmp(vb.as_slice()[rb].as_str(bufs_b)),
                );
            }
            (
                FlatVector::Binary {
                    views: va,
                    buffers: bufs_a,
                    ..
                },
                FlatVector::Binary {
                    views: vb,
                    buffers: bufs_b,
                    ..
                },
            ) => {
                return Some(
                    va.as_slice()[ra]
                        .0
                        .as_bytes(bufs_a)
                        .cmp(vb.as_slice()[rb].0.as_bytes(bufs_b)),
                );
            }
            _ => {}
        }
    }
    cmp_value(&a.get_scalar(ra), &b.get_scalar(rb))
}

#[inline]
fn cmp_vector_to_scalar(vec: &Vector, row: usize, scalar: &ScalarValue) -> Option<Ordering> {
    if let Vector::Flat(flat) = vec {
        match (flat, scalar) {
            (FlatVector::Int32 { values, .. }, ScalarValue::Int32(s))
            | (FlatVector::Date32 { values, .. }, ScalarValue::Date32(s)) => {
                return Some(values.as_slice()[row].cmp(s));
            }
            (FlatVector::Int64 { values, .. }, ScalarValue::Int64(s))
            | (FlatVector::TimestampMicros { values, .. }, ScalarValue::TimestampMicros(s)) => {
                return Some(values.as_slice()[row].cmp(s));
            }
            (FlatVector::UInt32 { values, .. }, ScalarValue::UInt32(s)) => {
                return Some(values.as_slice()[row].cmp(s));
            }
            (FlatVector::UInt64 { values, .. }, ScalarValue::UInt64(s)) => {
                return Some(values.as_slice()[row].cmp(s));
            }
            (FlatVector::Float64 { values, .. }, ScalarValue::Float64(s)) => {
                return ScalarValue::Float64(values.as_slice()[row])
                    .sql_partial_cmp(&ScalarValue::Float64(*s));
            }
            (FlatVector::Utf8 { views, buffers, .. }, ScalarValue::Utf8(s)) => {
                return Some(views.as_slice()[row].as_str(buffers).cmp(s.as_str()));
            }
            _ => {}
        }
    }
    cmp_value(&vec.get_scalar(row), scalar)
}

#[inline]
fn is_row_valid(group: &[Vector], time: &Vector, row: usize) -> bool {
    !time.is_null(row) && group.iter().all(|v| !v.is_null(row))
}

#[inline]
fn cmp_group_vectors(
    a_group: &[Vector],
    ra: usize,
    b_group: &[Vector],
    rb: usize,
) -> exn::Result<Ordering, ExecError> {
    for (a, b) in a_group.iter().zip(b_group) {
        let order = cmp_vector_cell(a, ra, b, rb)
            .ok_or_else(|| ExecError::internal("Incomparable ASOF keys"))?;
        if !order.is_eq() {
            return Ok(order);
        }
    }
    Ok(Ordering::Equal)
}

#[inline]
fn cmp_group_to_scalars(
    group: &[Vector],
    row: usize,
    scalars: &[ScalarValue],
) -> exn::Result<Ordering, ExecError> {
    for (v, s) in group.iter().zip(scalars) {
        let order = cmp_vector_to_scalar(v, row, s)
            .ok_or_else(|| ExecError::internal("Incomparable ASOF keys"))?;
        if !order.is_eq() {
            return Ok(order);
        }
    }
    Ok(Ordering::Equal)
}

struct SortBatch {
    data: RowVector,
    group: Vec<Vector>,
    time: Vector,
    _charge: MemoryReservation,
}

pub struct Cursor {
    input: BatchStream,
    pub keys: CompiledKeys,
    current: Option<SortBatch>,
    row: usize,
}

impl Cursor {
    pub fn new(
        input: BatchStream,
        mut group_exprs: Vec<Expr>,
        time_expr: Expr,
        schema: Schema,
    ) -> Self {
        group_exprs.push(time_expr);
        Self {
            input,
            keys: CompiledKeys::new(group_exprs, &Arc::new(schema)),
            current: None,
            row: 0,
        }
    }

    pub fn ensure_batch(
        &mut self,
        pool: Option<Arc<MemoryPool>>,
        check: CheckCancelled<'_>,
    ) -> exn::Result<bool, ExecError> {
        if self
            .current
            .as_ref()
            .is_some_and(|batch| self.row < batch.data.num_rows)
        {
            return Ok(true);
        }
        self.current = None;
        self.row = 0;
        while let Some((batch, mut charge)) =
            self.input.next_charged_batch(pool.clone(), MERGE_LABEL)?
        {
            check()?;
            if batch.num_rows == 0 {
                continue;
            }
            let scope = pool.as_ref().and_then(MemoryPool::enter_eval_memory_scope);
            let mut group = self.keys.eval(&batch)?;
            let time = group.pop().expect("time follows group keys");
            let mut seen = goose_ir::hash::TableSet::default();
            batch.visit_allocations(|id, _| {
                seen.insert(id);
            });
            let mut bytes = group.capacity().saturating_mul(size_of::<Vector>());
            for vec in group.iter().chain(std::iter::once(&time)) {
                vec.visit_allocations(&mut |id, len| {
                    if seen.insert(id) {
                        bytes = bytes.saturating_add(len);
                    }
                });
            }
            charge.absorb_eval_scope(scope, bytes)?;
            self.current = Some(SortBatch {
                data: batch,
                group,
                time,
                _charge: charge,
            });
            return Ok(true);
        }
        Ok(false)
    }

    fn key_at(&self, row: usize) -> Key {
        let current = self
            .current
            .as_ref()
            .expect("ASOF cursor has a current batch");
        Key {
            group: current.group.iter().map(|v| v.get_scalar(row)).collect(),
            time: current.time.get_scalar(row),
        }
    }
}

enum BestSource {
    /// Winning row still lives inside `AsofMerge::right.current` at `row` (zero-copy).
    Current(usize),
    /// Winning row came from a previous right batch that has since been replaced.
    Saved {
        key: Key,
        payload: Vec<ScalarValue>,
        _charge: MemoryReservation,
    },
}

pub struct Best(BestSource);

pub struct AsofMerge {
    pub left: Cursor,
    pub right: Cursor,
    pub best: Option<Best>,
    pub pool: Option<Arc<MemoryPool>>,
    pub batch_size: usize,
    pub output_schema: Arc<Schema>,
    pub left_columns: Vec<usize>,
    pub right_columns: Vec<usize>,
    pub right_types: Vec<DataType>,
    pub join_type: AsofJoinType,
    pub match_op: AsofMatchOp,
}

fn estimate_builder_init_bytes(dt: &DataType, cap: usize) -> usize {
    let bitmap = cap.div_ceil(64).saturating_mul(8);
    match dt {
        DataType::Null => 0,
        DataType::Boolean => bitmap,
        DataType::Int8 | DataType::UInt8 => cap,
        DataType::Int16 | DataType::UInt16 => cap.saturating_mul(2),
        DataType::Int32 | DataType::UInt32 | DataType::Float32 | DataType::Date32 => {
            cap.saturating_mul(4)
        }
        DataType::Int64 | DataType::UInt64 | DataType::Float64 | DataType::TimestampMicros => {
            cap.saturating_mul(8)
        }
        DataType::Decimal(_, _) => cap.saturating_mul(16),
        DataType::Utf8 | DataType::Binary => cap
            .saturating_mul(size_of::<StringView>().saturating_add(16))
            .saturating_add(bitmap),
        DataType::Variant => cap
            .saturating_mul(size_of::<VariantSlice>().saturating_add(16))
            .saturating_add(bitmap),
        _ => cap.saturating_mul(dt.nominal_byte_width()),
    }
}

fn scalar_variable_bytes(value: &ScalarValue) -> usize {
    match value {
        ScalarValue::Utf8(s) if s.len() > StringView::INLINE_MAX => s.len(),
        ScalarValue::Binary(b) if b.len() > StringView::INLINE_MAX => b.len(),
        ScalarValue::Variant(v) => v.as_bytes().len(),
        _ => 0,
    }
}

fn flat_row_variable_bytes(flat: &FlatVector, row: usize) -> usize {
    match flat {
        FlatVector::Utf8 { views, nulls, .. } => {
            if nulls.as_ref().is_some_and(|m| !m.is_set(row)) {
                return 0;
            }
            let len = views[row].len as usize;
            if len > StringView::INLINE_MAX { len } else { 0 }
        }
        FlatVector::Binary { views, nulls, .. } => {
            if nulls.as_ref().is_some_and(|m| !m.is_set(row)) {
                return 0;
            }
            let len = views[row].0.len as usize;
            if len > StringView::INLINE_MAX { len } else { 0 }
        }
        FlatVector::Variant { slices, nulls, .. } => {
            if nulls.as_ref().is_some_and(|m| !m.is_set(row)) {
                return 0;
            }
            slices[row].len as usize
        }
        _ => 0,
    }
}

fn pending_variable_bytes(batch: &RowVector, right_columns: &[usize], pending: &[usize]) -> usize {
    let mut total = 0usize;
    for &col_idx in right_columns {
        let col_bytes = match &batch.columns[col_idx] {
            Vector::Flat(flat) => match flat {
                FlatVector::Utf8 { .. }
                | FlatVector::Binary { .. }
                | FlatVector::Variant { .. } => pending.iter().fold(0usize, |acc, &r| {
                    acc.saturating_add(flat_row_variable_bytes(flat, r))
                }),
                _ => 0,
            },
            Vector::Constant(c) => scalar_variable_bytes(c.value()).saturating_mul(pending.len()),
            Vector::Dictionary(dict) => match dict.values.as_ref() {
                FlatVector::Utf8 { .. }
                | FlatVector::Binary { .. }
                | FlatVector::Variant { .. } => {
                    let indices = dict.indices.as_slice();
                    pending.iter().fold(0usize, |acc, &r| {
                        if dict.nulls.as_ref().is_some_and(|m| !m.is_set(r)) {
                            acc
                        } else {
                            acc.saturating_add(flat_row_variable_bytes(
                                dict.values.as_ref(),
                                indices[r] as usize,
                            ))
                        }
                    })
                }
                _ => 0,
            },
        };
        total = total.saturating_add(col_bytes);
    }
    total
}

fn flush_pending_right(
    right: &Cursor,
    right_columns: &[usize],
    builders: &mut [ColumnBuilder],
    pending: &mut Vec<usize>,
    charge: &mut MemoryReservation,
    has_pool: bool,
) -> exn::Result<(), ExecError> {
    if pending.is_empty() {
        return Ok(());
    }
    let batch = &right
        .current
        .as_ref()
        .expect("pending ASOF right rows require active right batch")
        .data;
    if has_pool {
        let extra = pending_variable_bytes(batch, right_columns, pending);
        if extra > 0 {
            charge.try_grow(extra)?;
        }
    }
    for (&col_idx, builder) in right_columns.iter().zip(builders.iter_mut()) {
        match &batch.columns[col_idx] {
            Vector::Flat(flat) => {
                builder
                    .append_rows(flat, pending.iter().copied())
                    .map_err(ExecError::from_vector)?;
            }
            Vector::Constant(c) => {
                let value = c.value();
                for _ in 0..pending.len() {
                    builder
                        .append_scalar(value)
                        .map_err(ExecError::from_vector)?;
                }
            }
            vec @ Vector::Dictionary(_) => {
                for &r in pending.iter() {
                    builder
                        .append_scalar(&vec.get_scalar(r))
                        .map_err(ExecError::from_vector)?;
                }
            }
        }
    }
    pending.clear();
    Ok(())
}

impl AsofMerge {
    fn snapshot_current_best(&mut self) -> exn::Result<(), ExecError> {
        let Some(Best(BestSource::Current(best_row))) = self.best else {
            return Ok(());
        };
        let key = self.right.key_at(best_row);
        let current = self.right.current.as_ref().expect("ASOF right batch");
        let payload = self
            .right_columns
            .iter()
            .map(|&i| current.data.columns[i].get_scalar(best_row))
            .collect::<Vec<_>>();
        let mut charge = MemoryReservation::new(self.pool.clone(), MERGE_LABEL);
        charge.try_grow(key.bytes().saturating_add(scalar_slice_bytes(&payload)))?;
        self.best = Some(Best(BestSource::Saved {
            key,
            payload,
            _charge: charge,
        }));
        Ok(())
    }

    fn update_charge(
        &self,
        charge: &mut MemoryReservation,
        selected_cap: usize,
        pending_cap: usize,
        builders: &[ColumnBuilder],
    ) -> exn::Result<(), ExecError> {
        if self.pool.is_none() {
            return Ok(());
        }
        let builders_bytes: usize = builders.iter().map(ColumnBuilder::allocated_bytes).sum();
        let bytes = selected_cap
            .saturating_mul(size_of::<u32>())
            .saturating_add(pending_cap.saturating_mul(size_of::<usize>()))
            .saturating_add(builders_bytes);
        charge.try_resize(bytes)
    }

    fn match_left(
        &mut self,
        left_row: usize,
        builders: &mut [ColumnBuilder],
        pending: &mut Vec<usize>,
        charge: &mut MemoryReservation,
        selected_cap: usize,
        check: CheckCancelled<'_>,
    ) -> exn::Result<bool, ExecError> {
        let left_batch = self.left.current.as_ref().expect("ASOF left batch");
        if !is_row_valid(&left_batch.group, &left_batch.time, left_row) {
            return Ok(false);
        }
        if let Some(best) = &self.best {
            let same_group = match &best.0 {
                BestSource::Current(best_row) => {
                    let right_batch = self.right.current.as_ref().expect("ASOF right batch");
                    cmp_group_vectors(&left_batch.group, left_row, &right_batch.group, *best_row)?
                        .is_eq()
                }
                BestSource::Saved { key, .. } => {
                    cmp_group_to_scalars(&left_batch.group, left_row, &key.group)?.is_eq()
                }
            };
            if !same_group {
                self.best = None;
            }
        }
        loop {
            let need_next_right = self
                .right
                .current
                .as_ref()
                .is_none_or(|b| self.right.row >= b.data.num_rows);
            if need_next_right {
                if !pending.is_empty() {
                    flush_pending_right(
                        &self.right,
                        &self.right_columns,
                        builders,
                        pending,
                        charge,
                        self.pool.is_some(),
                    )?;
                    self.update_charge(charge, selected_cap, pending.capacity(), builders)?;
                }
                self.snapshot_current_best()?;
                if !self.right.ensure_batch(self.pool.clone(), check)? {
                    break;
                }
            }
            check()?;
            let left_batch = self.left.current.as_ref().expect("ASOF left batch");
            let right_batch = self.right.current.as_ref().expect("ASOF right batch");
            let r_row = self.right.row;
            if !is_row_valid(&right_batch.group, &right_batch.time, r_row) {
                self.right.row += 1;
                continue;
            }
            match cmp_group_vectors(&right_batch.group, r_row, &left_batch.group, left_row)? {
                Ordering::Less => {
                    self.right.row += 1;
                    continue;
                }
                Ordering::Greater => break,
                Ordering::Equal => {}
            }
            let Some(order) = cmp_vector_cell(&left_batch.time, left_row, &right_batch.time, r_row)
            else {
                exn::bail!(ExecError::internal("Incomparable ASOF times"));
            };
            if !self.match_op.matches(order) {
                break;
            }
            // Repeated right times still yield one match per left row. Keep the first
            // candidate among equal times in the sorted input.
            let same_time_as_best = match self.best.as_ref().map(|b| &b.0) {
                None => false,
                Some(BestSource::Current(best_row)) => {
                    cmp_vector_cell(&right_batch.time, *best_row, &right_batch.time, r_row)
                        == Some(Ordering::Equal)
                }
                Some(BestSource::Saved { key, .. }) => {
                    cmp_vector_to_scalar(&right_batch.time, r_row, &key.time)
                        == Some(Ordering::Equal)
                }
            };
            if !same_time_as_best {
                self.best = Some(Best(BestSource::Current(r_row)));
            }
            self.right.row += 1;
        }
        Ok(self.best.is_some())
    }

    pub fn next(&mut self, check: CheckCancelled<'_>) -> exn::Result<Option<RowVector>, ExecError> {
        while self.left.ensure_batch(self.pool.clone(), check)? {
            let left_num_rows = self
                .left
                .current
                .as_ref()
                .expect("ASOF left batch")
                .data
                .num_rows;
            let start = self.left.row;
            let remaining = (left_num_rows - start).min(self.batch_size);
            let init_builders_bytes: usize = self
                .right_types
                .iter()
                .map(|ty| estimate_builder_init_bytes(ty, remaining))
                .sum();
            let mut charge = MemoryReservation::new(self.pool.clone(), MERGE_LABEL);
            charge.try_grow(
                remaining
                    .saturating_mul(size_of::<u32>())
                    .saturating_add(init_builders_bytes),
            )?;
            let mut selected = Vec::with_capacity(remaining);
            let mut pending = Vec::new();
            let mut right_builders: Vec<ColumnBuilder> = self
                .right_types
                .iter()
                .map(|ty| ColumnBuilder::with_capacity(ty, remaining))
                .collect();
            self.update_charge(
                &mut charge,
                selected.capacity(),
                pending.capacity(),
                &right_builders,
            )?;
            let end = start + remaining;
            while self.left.row < end {
                check()?;
                let left_row = self.left.row;
                let matched = self.match_left(
                    left_row,
                    &mut right_builders,
                    &mut pending,
                    &mut charge,
                    selected.capacity(),
                    check,
                )?;
                if matched {
                    match &self.best.as_ref().expect("ASOF matched payload").0 {
                        BestSource::Current(best_row) => {
                            pending.push(*best_row);
                        }
                        BestSource::Saved { payload, .. } => {
                            if !pending.is_empty() {
                                flush_pending_right(
                                    &self.right,
                                    &self.right_columns,
                                    &mut right_builders,
                                    &mut pending,
                                    &mut charge,
                                    self.pool.is_some(),
                                )?;
                            }
                            if self.pool.is_some() {
                                let extra: usize = payload.iter().map(scalar_variable_bytes).sum();
                                if extra > 0 {
                                    charge.try_grow(extra)?;
                                }
                            }
                            for (builder, value) in right_builders.iter_mut().zip(payload) {
                                builder
                                    .append_scalar(value)
                                    .map_err(ExecError::from_vector)?;
                            }
                            self.update_charge(
                                &mut charge,
                                selected.capacity(),
                                pending.capacity(),
                                &right_builders,
                            )?;
                        }
                    }
                    selected.push(left_row as u32);
                } else if self.join_type == AsofJoinType::Left {
                    if !pending.is_empty() {
                        flush_pending_right(
                            &self.right,
                            &self.right_columns,
                            &mut right_builders,
                            &mut pending,
                            &mut charge,
                            self.pool.is_some(),
                        )?;
                        self.update_charge(
                            &mut charge,
                            selected.capacity(),
                            pending.capacity(),
                            &right_builders,
                        )?;
                    }
                    for builder in right_builders.iter_mut() {
                        builder.append_null();
                    }
                    selected.push(left_row as u32);
                }
                self.left.row += 1;
            }
            if !pending.is_empty() {
                flush_pending_right(
                    &self.right,
                    &self.right_columns,
                    &mut right_builders,
                    &mut pending,
                    &mut charge,
                    self.pool.is_some(),
                )?;
                self.update_charge(
                    &mut charge,
                    selected.capacity(),
                    pending.capacity(),
                    &right_builders,
                )?;
            }
            if selected.is_empty() {
                continue;
            }
            let left = &self.left.current.as_ref().expect("ASOF left batch").data;
            let mut columns = self
                .left_columns
                .iter()
                .map(|&i| {
                    let column = &left.columns[i];
                    if selected.len() == remaining {
                        column.slice(start, remaining)
                    } else {
                        column.take(&selected)
                    }
                })
                .collect::<Vec<_>>();
            for builder in right_builders {
                columns.push(builder.finish());
            }
            let batch =
                RowVector::new_with_rows(self.output_schema.clone(), columns, selected.len())
                    .map_err(ExecError::from_vector)?;
            let _output = charge_batch(&batch, self.pool.clone(), MERGE_LABEL, Some(&mut charge))?;
            return Ok(Some(batch));
        }
        Ok(None)
    }
}
