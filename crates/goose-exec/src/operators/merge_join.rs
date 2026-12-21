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

//! Streaming two-cursor sort-merge join (`SortMergeJoin`).
//!
//! Activates when both join inputs already satisfy a compatible physical ordering on the
//! equi-join keys (matching `(asc, nulls_first)` direction per key column in the same key
//! permutation), eliminating hash-table construction and memory overhead.
//!
//! Handles `Inner`, `Left`, `Right`, `Full`, `LeftSemi`, and `LeftAnti` joins, optional residual
//! filters, `IS NOT DISTINCT FROM` (`null_equals_null`), and spill-protected buffering of
//! many-to-many equal-key groups via `SpillableBatchBuffer` + `ReplayableBatches`.

use std::cmp::Ordering;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::expr_eval::eval_expr;
use crate::memory_pool::MemoryPool;
use crate::metrics::OperatorMetrics;
use crate::operators::ie_join::cmp_flat_nonnull;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;

/// Direction and null-ordering contract of one equi-join key position in the compatible ordering.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MergeKeyOrder {
    pub asc: bool,
    pub nulls_first: bool,
    pub null_equals_null: bool,
}

/// Specification for executing a streaming `SortMergeJoin` over two pre-ordered inputs.
pub(crate) struct MergeJoinSpec {
    pub(crate) left: BatchStream,
    pub(crate) right: BatchStream,
    pub(crate) left_keys: Vec<Expr>,
    pub(crate) right_keys: Vec<Expr>,
    pub(crate) key_orders: Vec<MergeKeyOrder>,
    pub(crate) residual: Option<Expr>,
    pub(crate) left_schema: Arc<Schema>,
    pub(crate) right_schema: Arc<Schema>,
    pub(crate) output_schema: Arc<Schema>,
    pub(crate) output_projection: Option<(Vec<usize>, Vec<usize>)>,
    pub(crate) join_type: JoinType,
    pub(crate) batch_size: usize,
    pub(crate) pool: Option<Arc<MemoryPool>>,
    pub(crate) spill: Option<Arc<dyn goose_vector::SpillRuntime>>,
    pub(crate) metrics: Arc<OperatorMetrics>,
}

#[inline]
fn is_null(v: &FlatVector, r: usize) -> bool {
    v.nulls().is_some_and(|bm| !bm.is_set(r))
}

#[inline]
fn cmp_cell_ordered(
    a: &FlatVector,
    ra: usize,
    b: &FlatVector,
    rb: usize,
    order: MergeKeyOrder,
) -> Ordering {
    match (is_null(a, ra), is_null(b, rb)) {
        (true, true) => Ordering::Equal,
        (true, false) => {
            if order.nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (false, true) => {
            if order.nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (false, false) => {
            let ord = cmp_flat_nonnull(a, ra, b, rb);
            if order.asc { ord } else { ord.reverse() }
        }
    }
}

/// Compares two key tuples according to their physical sort order `(asc, nulls_first)`.
#[inline]
fn cmp_tuple_ordered(
    a: &[FlatVector],
    ra: usize,
    b: &[FlatVector],
    rb: usize,
    orders: &[MergeKeyOrder],
) -> Ordering {
    for (i, &ord_spec) in orders.iter().enumerate() {
        let ord = cmp_cell_ordered(&a[i], ra, &b[i], rb, ord_spec);
        if !ord.is_eq() {
            return ord;
        }
    }
    Ordering::Equal
}

/// Checks whether two sort-order-equal key tuples satisfy SQL join equality (rejecting NULLs
/// unless `null_equals_null` is enabled for that key column).
#[inline]
fn tuple_matches_sql(a: &[FlatVector], ra: usize, orders: &[MergeKeyOrder]) -> bool {
    for (i, &ord_spec) in orders.iter().enumerate() {
        if !ord_spec.null_equals_null && is_null(&a[i], ra) {
            return false;
        }
    }
    true
}

struct BatchWithKeys {
    batch: RowVector,
    keys: Vec<FlatVector>,
}

impl BatchWithKeys {
    fn from_batch(batch: RowVector, key_exprs: &[Expr]) -> exn::Result<Self, ExecError> {
        let dense = if batch.selection.is_some() {
            batch.compact()
        } else {
            batch
        };
        let mut keys = Vec::with_capacity(key_exprs.len());
        for e in key_exprs {
            keys.push(eval_expr(e, &dense)?.to_flat());
        }
        Ok(Self { batch: dense, keys })
    }
}

/// Streaming cursor over one pre-ordered side of a `SortMergeJoin`.
struct MergeCursor {
    stream: BatchStream,
    key_exprs: Vec<Expr>,
    current: Option<BatchWithKeys>,
    pos: usize,
    exhausted: bool,
}

impl MergeCursor {
    fn new(stream: BatchStream, key_exprs: Vec<Expr>) -> Self {
        Self {
            stream,
            key_exprs,
            current: None,
            pos: 0,
            exhausted: false,
        }
    }

    fn ensure(
        &mut self,
        check: &dyn Fn() -> exn::Result<(), ExecError>,
    ) -> exn::Result<bool, ExecError> {
        loop {
            if let Some(cur) = &self.current
                && self.pos < cur.batch.num_rows
            {
                return Ok(true);
            }
            if self.exhausted {
                self.current = None;
                return Ok(false);
            }
            check()?;
            match self.stream.next_batch()? {
                Some(b) if b.active_rows() > 0 => {
                    let bwk = BatchWithKeys::from_batch(b, &self.key_exprs)?;
                    if bwk.batch.num_rows > 0 {
                        self.current = Some(bwk);
                        self.pos = 0;
                        return Ok(true);
                    }
                }
                Some(_) => continue,
                None => {
                    self.exhausted = true;
                    self.current = None;
                    return Ok(false);
                }
            }
        }
    }

    fn peek(&self) -> (&BatchWithKeys, usize) {
        (self.current.as_ref().expect("cursor positioned"), self.pos)
    }

    /// Reads the next contiguous slice of rows sharing the current key (up to the end of the
    /// current batch), advancing `self.pos`. Returns `None` once the current key group ends.
    fn next_equal_run_slice(
        &mut self,
        anchor_keys: &[FlatVector],
        anchor_row: usize,
        orders: &[MergeKeyOrder],
        check: &dyn Fn() -> exn::Result<(), ExecError>,
    ) -> exn::Result<Option<RowVector>, ExecError> {
        if !self.ensure(check)? {
            return Ok(None);
        }
        let cur = self.current.as_ref().unwrap();
        let start = self.pos;
        let n = cur.batch.num_rows;
        let mut end = start;
        while end < n && cmp_tuple_ordered(anchor_keys, anchor_row, &cur.keys, end, orders).is_eq()
        {
            end += 1;
        }
        if end == start {
            return Ok(None);
        }
        self.pos = end;
        let slice = if start == 0 && end == n {
            cur.batch.clone()
        } else {
            cur.batch.slice(start, end - start)
        };
        Ok(Some(slice))
    }

    /// Advances past the current contiguous equal-key run, invoking `on_slice` for each batch
    /// slice in that run.
    fn drain_current_key_group(
        &mut self,
        orders: &[MergeKeyOrder],
        check: &dyn Fn() -> exn::Result<(), ExecError>,
        mut on_slice: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        if !self.ensure(check)? {
            return Ok(());
        }
        // Snapshot the single anchor row's key vectors so they survive batch transitions.
        let anchor_keys: Vec<FlatVector> = {
            let cur = self.current.as_ref().unwrap();
            let row = self.pos as u32;
            cur.keys.iter().map(|k| k.take(&[row])).collect()
        };
        while let Some(slice) = self.next_equal_run_slice(&anchor_keys, 0, orders, check)? {
            on_slice(slice)?;
        }
        Ok(())
    }
}

struct MergeEmitter<'a> {
    join_type: JoinType,
    left_cols: Vec<usize>,
    right_cols: Vec<usize>,
    left_null_types: Vec<DataType>,
    right_null_types: Vec<DataType>,
    joined_schema: Arc<Schema>,
    output_schema: Arc<Schema>,
    residual: Option<&'a Expr>,
    batch_size: usize,
    out: &'a mut SpillableBatchBuffer,
}

impl<'a> MergeEmitter<'a> {
    #[expect(
        clippy::too_many_arguments,
        reason = "Merge emitter threads join type, schemas, projection, residual predicate, and output buffer"
    )]
    fn new(
        join_type: JoinType,
        left_schema: &Arc<Schema>,
        right_schema: &Arc<Schema>,
        output_schema: &Arc<Schema>,
        output_projection: Option<&(Vec<usize>, Vec<usize>)>,
        residual: Option<&'a Expr>,
        batch_size: usize,
        out: &'a mut SpillableBatchBuffer,
    ) -> Self {
        let (left_cols, right_cols) = match join_type {
            JoinType::LeftSemi | JoinType::LeftAnti => {
                let l = output_projection
                    .map_or_else(|| (0..left_schema.len()).collect(), |(l, _)| l.clone());
                (l, Vec::new())
            }
            _ => output_projection.cloned().unwrap_or_else(|| {
                (
                    (0..left_schema.len()).collect(),
                    (0..right_schema.len()).collect(),
                )
            }),
        };
        let left_null_types = left_cols
            .iter()
            .map(|&i| left_schema.field(i).data_type.clone())
            .collect();
        let right_null_types = right_cols
            .iter()
            .map(|&i| right_schema.field(i).data_type.clone())
            .collect();
        let mut joined_fields = left_schema.fields.clone();
        joined_fields.extend(right_schema.fields.iter().cloned());
        let joined_schema = Arc::new(Schema::new(joined_fields));
        Self {
            join_type,
            left_cols,
            right_cols,
            left_null_types,
            right_null_types,
            joined_schema,
            output_schema: Arc::clone(output_schema),
            residual,
            batch_size: batch_size.max(1),
            out,
        }
    }

    fn emit_left_only_slice(&mut self, left: &RowVector) -> exn::Result<(), ExecError> {
        let n = left.num_rows;
        if n == 0 {
            return Ok(());
        }
        let mut off = 0;
        while off < n {
            let len = (n - off).min(self.batch_size);
            let sub = if off == 0 && len == n {
                left.clone()
            } else {
                left.slice(off, len)
            };
            let mut cols = Vec::with_capacity(self.left_cols.len() + self.right_cols.len());
            for &ci in &self.left_cols {
                cols.push(sub.column(ci).clone());
            }
            for dt in &self.right_null_types {
                cols.push(Vector::new_constant(ScalarValue::Null(dt.clone()), len));
            }
            let batch = RowVector::new_with_rows(Arc::clone(&self.output_schema), cols, len)
                .map_err(ExecError::from_vector)?;
            self.out.push(batch)?;
            off += len;
        }
        Ok(())
    }

    fn emit_left_only_indices(
        &mut self,
        left: &RowVector,
        indices: &[u32],
    ) -> exn::Result<(), ExecError> {
        if indices.is_empty() {
            return Ok(());
        }
        for chunk in indices.chunks(self.batch_size) {
            let n = chunk.len();
            let mut cols = Vec::with_capacity(self.left_cols.len() + self.right_cols.len());
            for &ci in &self.left_cols {
                cols.push(left.column(ci).take(chunk));
            }
            for dt in &self.right_null_types {
                cols.push(Vector::new_constant(ScalarValue::Null(dt.clone()), n));
            }
            let batch = RowVector::new_with_rows(Arc::clone(&self.output_schema), cols, n)
                .map_err(ExecError::from_vector)?;
            self.out.push(batch)?;
        }
        Ok(())
    }

    fn emit_right_only_slice(&mut self, right: &RowVector) -> exn::Result<(), ExecError> {
        let n = right.num_rows;
        if n == 0 {
            return Ok(());
        }
        let mut off = 0;
        while off < n {
            let len = (n - off).min(self.batch_size);
            let sub = if off == 0 && len == n {
                right.clone()
            } else {
                right.slice(off, len)
            };
            let mut cols = Vec::with_capacity(self.left_cols.len() + self.right_cols.len());
            for dt in &self.left_null_types {
                cols.push(Vector::new_constant(ScalarValue::Null(dt.clone()), len));
            }
            for &ci in &self.right_cols {
                cols.push(sub.column(ci).clone());
            }
            let batch = RowVector::new_with_rows(Arc::clone(&self.output_schema), cols, len)
                .map_err(ExecError::from_vector)?;
            self.out.push(batch)?;
            off += len;
        }
        Ok(())
    }

    fn emit_right_only_indices(
        &mut self,
        right: &RowVector,
        indices: &[u32],
    ) -> exn::Result<(), ExecError> {
        if indices.is_empty() {
            return Ok(());
        }
        for chunk in indices.chunks(self.batch_size) {
            let n = chunk.len();
            let mut cols = Vec::with_capacity(self.left_cols.len() + self.right_cols.len());
            for dt in &self.left_null_types {
                cols.push(Vector::new_constant(ScalarValue::Null(dt.clone()), n));
            }
            for &ci in &self.right_cols {
                cols.push(right.column(ci).take(chunk));
            }
            let batch = RowVector::new_with_rows(Arc::clone(&self.output_schema), cols, n)
                .map_err(ExecError::from_vector)?;
            self.out.push(batch)?;
        }
        Ok(())
    }

    /// Evaluates optional residual filter on `(left[l_indices], right[r_indices])`, updates match
    /// bitmaps, and emits matched output rows for `Inner`/`Left`/`Right`/`Full`.
    fn flush_pairs(
        &mut self,
        left: &RowVector,
        right: &RowVector,
        l_indices: &mut Vec<u32>,
        r_indices: &mut Vec<u32>,
        mut left_matched: Option<&mut MutableBitmap>,
        mut right_matched: Option<&mut MutableBitmap>,
    ) -> exn::Result<(), ExecError> {
        if l_indices.is_empty() {
            return Ok(());
        }
        let surviving: Option<Vec<u32>> = if let Some(res_expr) = self.residual {
            let n = l_indices.len();
            let mut jcols = Vec::with_capacity(self.joined_schema.len());
            for ci in 0..left.columns.len() {
                jcols.push(left.column(ci).take_shared(l_indices));
            }
            for ci in 0..right.columns.len() {
                jcols.push(right.column(ci).take_shared(r_indices));
            }
            let joined = RowVector::new_with_rows(Arc::clone(&self.joined_schema), jcols, n)
                .map_err(ExecError::from_vector)?;
            let pred = eval_expr(res_expr, &joined)?.to_flat();
            let FlatVector::Boolean { values, nulls, .. } = pred else {
                exn::bail!(ExecError::type_mismatch(
                    "SortMergeJoin residual predicate must evaluate to Boolean"
                ));
            };
            let mut keep = Vec::new();
            for i in 0..n {
                if nulls.as_ref().is_none_or(|bm| bm.is_set(i)) && values.is_set(i) {
                    keep.push(i as u32);
                }
            }
            Some(keep)
        } else {
            None
        };

        let (fl, fr) = match surviving {
            None => (std::mem::take(l_indices), std::mem::take(r_indices)),
            Some(keep) => {
                let mut fl = Vec::with_capacity(keep.len());
                let mut fr = Vec::with_capacity(keep.len());
                for &k in &keep {
                    fl.push(l_indices[k as usize]);
                    fr.push(r_indices[k as usize]);
                }
                l_indices.clear();
                r_indices.clear();
                (fl, fr)
            }
        };

        if let Some(bm) = left_matched.as_mut() {
            for &lr in &fl {
                bm.set(lr as usize);
            }
        }
        if let Some(bm) = right_matched.as_mut() {
            for &rr in &fr {
                bm.set(rr as usize);
            }
        }
        if matches!(
            self.join_type,
            JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full
        ) && !fl.is_empty()
        {
            for (lc, rc) in fl.chunks(self.batch_size).zip(fr.chunks(self.batch_size)) {
                let n = lc.len();
                let mut cols = Vec::with_capacity(self.left_cols.len() + self.right_cols.len());
                for &ci in &self.left_cols {
                    cols.push(left.column(ci).take(lc));
                }
                for &ci in &self.right_cols {
                    cols.push(right.column(ci).take(rc));
                }
                let batch = RowVector::new_with_rows(Arc::clone(&self.output_schema), cols, n)
                    .map_err(ExecError::from_vector)?;
                self.out.push(batch)?;
            }
        }
        Ok(())
    }
}

/// Executes a streaming `SortMergeJoin` over two compatibly ordered `BatchStream` inputs.
pub(crate) fn execute_merge_join(
    spec: MergeJoinSpec,
    check: &dyn Fn() -> exn::Result<(), ExecError>,
) -> exn::Result<BatchStream, ExecError> {
    let mut out = SpillableBatchBuffer::new(
        spec.pool.clone(),
        spec.spill.clone(),
        Arc::clone(&spec.metrics),
        "SortMergeJoinOutput",
    );
    let orders = spec.key_orders.clone();
    let join_type = spec.join_type;
    let has_residual = spec.residual.is_some();
    let emit_unmatched_left = matches!(
        join_type,
        JoinType::Left | JoinType::Full | JoinType::LeftAnti
    );
    let emit_unmatched_right = matches!(join_type, JoinType::Right | JoinType::Full);
    let need_left_bitmap = matches!(
        join_type,
        JoinType::Left | JoinType::Full | JoinType::LeftSemi | JoinType::LeftAnti
    ) && has_residual;
    let need_right_bitmap = emit_unmatched_right && has_residual;

    let mut l_cur = MergeCursor::new(spec.left, spec.left_keys);
    let mut r_cur = MergeCursor::new(spec.right, spec.right_keys);
    let mut emitter = MergeEmitter::new(
        spec.join_type,
        &spec.left_schema,
        &spec.right_schema,
        &spec.output_schema,
        spec.output_projection.as_ref(),
        spec.residual.as_ref(),
        spec.batch_size,
        &mut out,
    );

    // Reusable pair and unmatched buffers for vectorized within-batch merging.
    let mut l_pairs: Vec<u32> = Vec::with_capacity(spec.batch_size.max(1));
    let mut r_pairs: Vec<u32> = Vec::with_capacity(spec.batch_size.max(1));
    let mut l_only: Vec<u32> = Vec::with_capacity(spec.batch_size.max(1));
    let mut r_only: Vec<u32> = Vec::with_capacity(spec.batch_size.max(1));

    while l_cur.ensure(check)? && r_cur.ensure(check)? {
        check()?;
        // Fast vectorized within-batch loop: stays on the current `(lb, rb)` batch pair and
        // emits full `batch_size` output chunks with zero per-key buffer allocation. Exits as
        // soon as either batch ends or a cross-batch / residual equal-key group is encountered.
        let mut need_outer_group = false;
        {
            let lb = l_cur.current.as_ref().unwrap();
            let rb = r_cur.current.as_ref().unwrap();
            let ln = lb.batch.num_rows;
            let rn = rb.batch.num_rows;
            while l_cur.pos < ln && r_cur.pos < rn {
                let ord = cmp_tuple_ordered(&lb.keys, l_cur.pos, &rb.keys, r_cur.pos, &orders);
                match ord {
                    Ordering::Less => {
                        let start = l_cur.pos;
                        let mut end = start + 1;
                        while end < ln
                            && cmp_tuple_ordered(&lb.keys, end, &rb.keys, r_cur.pos, &orders)
                                .is_lt()
                        {
                            end += 1;
                        }
                        if emit_unmatched_left {
                            if !l_pairs.is_empty() {
                                emitter.flush_pairs(
                                    &lb.batch,
                                    &rb.batch,
                                    &mut l_pairs,
                                    &mut r_pairs,
                                    None,
                                    None,
                                )?;
                            }
                            l_only.extend(start as u32..end as u32);
                            if l_only.len() >= emitter.batch_size {
                                emitter.emit_left_only_indices(&lb.batch, &l_only)?;
                                l_only.clear();
                            }
                        }
                        l_cur.pos = end;
                    }
                    Ordering::Greater => {
                        let start = r_cur.pos;
                        let mut end = start + 1;
                        while end < rn
                            && cmp_tuple_ordered(&lb.keys, l_cur.pos, &rb.keys, end, &orders)
                                .is_gt()
                        {
                            end += 1;
                        }
                        if emit_unmatched_right {
                            r_only.extend(start as u32..end as u32);
                            if r_only.len() >= emitter.batch_size {
                                emitter.emit_right_only_indices(&rb.batch, &r_only)?;
                                r_only.clear();
                            }
                        }
                        r_cur.pos = end;
                    }
                    Ordering::Equal => {
                        let l_start = l_cur.pos;
                        let mut l_end = l_start + 1;
                        while l_end < ln
                            && cmp_tuple_ordered(&lb.keys, l_start, &lb.keys, l_end, &orders)
                                .is_eq()
                        {
                            l_end += 1;
                        }
                        let r_start = r_cur.pos;
                        let mut r_end = r_start + 1;
                        while r_end < rn
                            && cmp_tuple_ordered(&rb.keys, r_start, &rb.keys, r_end, &orders)
                                .is_eq()
                        {
                            r_end += 1;
                        }
                        if has_residual
                            || (l_end == ln && !l_cur.exhausted)
                            || (r_end == rn && !r_cur.exhausted)
                        {
                            need_outer_group = true;
                            break;
                        }
                        if !tuple_matches_sql(&lb.keys, l_start, &orders) {
                            if emit_unmatched_left {
                                if !l_pairs.is_empty() {
                                    emitter.flush_pairs(
                                        &lb.batch,
                                        &rb.batch,
                                        &mut l_pairs,
                                        &mut r_pairs,
                                        None,
                                        None,
                                    )?;
                                }
                                l_only.extend(l_start as u32..l_end as u32);
                            }
                            if emit_unmatched_right {
                                r_only.extend(r_start as u32..r_end as u32);
                            }
                        } else if matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti) {
                            if join_type == JoinType::LeftSemi {
                                l_only.extend(l_start as u32..l_end as u32);
                            }
                        } else {
                            if emit_unmatched_left && !l_only.is_empty() {
                                emitter.emit_left_only_indices(&lb.batch, &l_only)?;
                                l_only.clear();
                            }
                            for li in l_start..l_end {
                                for ri in r_start..r_end {
                                    l_pairs.push(li as u32);
                                    r_pairs.push(ri as u32);
                                    if l_pairs.len() >= emitter.batch_size {
                                        emitter.flush_pairs(
                                            &lb.batch,
                                            &rb.batch,
                                            &mut l_pairs,
                                            &mut r_pairs,
                                            None,
                                            None,
                                        )?;
                                    }
                                }
                            }
                        }
                        if l_only.len() >= emitter.batch_size {
                            emitter.emit_left_only_indices(&lb.batch, &l_only)?;
                            l_only.clear();
                        }
                        if r_only.len() >= emitter.batch_size {
                            emitter.emit_right_only_indices(&rb.batch, &r_only)?;
                            r_only.clear();
                        }
                        l_cur.pos = l_end;
                        r_cur.pos = r_end;
                    }
                }
            }
            if !l_pairs.is_empty() {
                emitter.flush_pairs(
                    &lb.batch,
                    &rb.batch,
                    &mut l_pairs,
                    &mut r_pairs,
                    None,
                    None,
                )?;
            }
            if !l_only.is_empty() {
                emitter.emit_left_only_indices(&lb.batch, &l_only)?;
                l_only.clear();
            }
            if !r_only.is_empty() {
                emitter.emit_right_only_indices(&rb.batch, &r_only)?;
                r_only.clear();
            }
        }
        if !need_outer_group {
            continue;
        }

        // Cross-batch or residual equal-key group handled with spill-protected right buffering.
        let sql_match = {
            let (lb, lp) = l_cur.peek();
            tuple_matches_sql(&lb.keys, lp, &orders)
        };
        if !sql_match {
            l_cur.drain_current_key_group(&orders, check, |slice| {
                if emit_unmatched_left {
                    emitter.emit_left_only_slice(&slice)?;
                }
                Ok(())
            })?;
            r_cur.drain_current_key_group(&orders, check, |slice| {
                if emit_unmatched_right {
                    emitter.emit_right_only_slice(&slice)?;
                }
                Ok(())
            })?;
            continue;
        }

        // Fast path for LeftSemi / LeftAnti with no residual predicate: zero buffering!
        if !has_residual && matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti) {
            r_cur.drain_current_key_group(&orders, check, |_| Ok(()))?;
            l_cur.drain_current_key_group(&orders, check, |slice| {
                if join_type == JoinType::LeftSemi {
                    emitter.emit_left_only_slice(&slice)?;
                }
                Ok(())
            })?;
            continue;
        }

        // Buffer the matching right equal-key group in a spill-protected buffer so skewed
        // many-to-many groups never OOM while common groups stay in RAM.
        let mut r_group_buf = SpillableBatchBuffer::new(
            spec.pool.clone(),
            spec.spill.clone(),
            Arc::clone(&spec.metrics),
            "SortMergeJoinRightGroup",
        );
        let mut r_slice_lens: Vec<usize> = Vec::new();
        r_cur.drain_current_key_group(&orders, check, |slice| {
            r_slice_lens.push(slice.num_rows);
            r_group_buf.push(slice)
        })?;
        let r_replay = r_group_buf.finish()?.into_replayable(
            SpillableBatchBuffer::new(
                spec.pool.clone(),
                spec.spill.clone(),
                Arc::clone(&spec.metrics),
                "SortMergeJoinRightReplay",
            ),
            check,
        )?;
        let mut r_matched: Vec<Option<MutableBitmap>> = r_slice_lens
            .iter()
            .map(|&len| need_right_bitmap.then(|| MutableBitmap::new_all_unset(len)))
            .collect();

        // Stream the left equal-key group slice by slice against the buffered right group.
        l_cur.drain_current_key_group(&orders, check, |l_slice| {
            let ln = l_slice.num_rows;
            let mut l_matched = need_left_bitmap.then(|| MutableBitmap::new_all_unset(ln));
            let reader = r_replay.reader(Arc::clone(&spec.right_schema));
            let mut r_bi = 0usize;
            while let Some(r_slice) = reader.next_batch()? {
                let rn = r_slice.num_rows;
                for li in 0..ln {
                    if (li & 255) == 0 {
                        check()?;
                    }
                    if join_type == JoinType::LeftSemi
                        && let Some(bm) = &l_matched
                        && bm.is_set(li)
                    {
                        continue;
                    }
                    for ri in 0..rn {
                        l_pairs.push(li as u32);
                        r_pairs.push(ri as u32);
                        if l_pairs.len() >= emitter.batch_size {
                            emitter.flush_pairs(
                                &l_slice,
                                &r_slice,
                                &mut l_pairs,
                                &mut r_pairs,
                                l_matched.as_mut(),
                                r_matched[r_bi].as_mut(),
                            )?;
                        }
                    }
                }
                emitter.flush_pairs(
                    &l_slice,
                    &r_slice,
                    &mut l_pairs,
                    &mut r_pairs,
                    l_matched.as_mut(),
                    r_matched[r_bi].as_mut(),
                )?;
                r_bi += 1;
            }
            if let Some(mb) = l_matched {
                let bm: Bitmap = mb.freeze();
                match join_type {
                    JoinType::Left | JoinType::Full | JoinType::LeftAnti => {
                        let unmatched: Vec<u32> = (0..ln)
                            .filter(|&r| !bm.is_set(r))
                            .map(|r| r as u32)
                            .collect();
                        emitter.emit_left_only_indices(&l_slice, &unmatched)?;
                    }
                    JoinType::LeftSemi => {
                        let matched_rows: Vec<u32> = (0..ln)
                            .filter(|&r| bm.is_set(r))
                            .map(|r| r as u32)
                            .collect();
                        emitter.emit_left_only_indices(&l_slice, &matched_rows)?;
                    }
                    _ => {}
                }
            }
            Ok(())
        })?;

        if need_right_bitmap {
            let reader = r_replay.reader(Arc::clone(&spec.right_schema));
            let mut r_bi = 0usize;
            while let Some(r_slice) = reader.next_batch()? {
                if let Some(mb) = r_matched[r_bi].take() {
                    let bm: Bitmap = mb.freeze();
                    let unmatched: Vec<u32> = (0..r_slice.num_rows)
                        .filter(|&r| !bm.is_set(r))
                        .map(|r| r as u32)
                        .collect();
                    emitter.emit_right_only_indices(&r_slice, &unmatched)?;
                }
                r_bi += 1;
            }
        }
    }

    // Drain any remaining unmatched tail on either side.
    if emit_unmatched_left {
        while l_cur.ensure(check)? {
            l_cur.drain_current_key_group(&orders, check, |slice| {
                emitter.emit_left_only_slice(&slice)
            })?;
        }
    }
    if emit_unmatched_right {
        while r_cur.ensure(check)? {
            r_cur.drain_current_key_group(&orders, check, |slice| {
                emitter.emit_right_only_slice(&slice)
            })?;
        }
    }

    drop(emitter);
    out.finish()
}
