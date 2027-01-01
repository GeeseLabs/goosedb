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

use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;

use crate::error::ExecError;
use crate::expr_compile::KeyPrograms;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::operators::join_emit::JoinEmitSpec;
use crate::operators::join_emit::JoinPairEmitter;
use crate::operators::ordering::cmp_flat_nonnull;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::CheckCancelled;
use crate::spill_buffer::ReplayableBatches;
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
fn cmp_cell_ordered(
    a: &FlatVector,
    ra: usize,
    b: &FlatVector,
    rb: usize,
    order: MergeKeyOrder,
) -> Ordering {
    match (a.is_null(ra), b.is_null(rb)) {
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
        if !ord_spec.null_equals_null && a[i].is_null(ra) {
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
    fn from_batch(
        batch: RowVector,
        key_exprs: &[Expr],
        key_programs: &mut Option<KeyPrograms>,
        pool: Option<&Arc<MemoryPool>>,
    ) -> exn::Result<Self, ExecError> {
        let dense = if batch.selection.is_some() {
            batch.compact()
        } else {
            batch
        };
        let programs = key_programs
            .get_or_insert_with(|| KeyPrograms::new(key_exprs, &dense.schema).with_pool(pool));
        let keys = programs
            .eval(key_exprs, &dense)?
            .into_iter()
            .map(|v| v.to_flat())
            .collect();
        Ok(Self { batch: dense, keys })
    }
}

/// Streaming cursor over one pre-ordered side of a `SortMergeJoin`.
struct MergeCursor {
    stream: BatchStream,
    key_exprs: Vec<Expr>,
    key_programs: Option<KeyPrograms>,
    current: Option<BatchWithKeys>,
    pos: usize,
    exhausted: bool,
    metrics: Arc<OperatorMetrics>,
    pool: Option<Arc<MemoryPool>>,
    charge: Option<MemoryReservation>,
}

impl MergeCursor {
    fn new(
        stream: BatchStream,
        key_exprs: Vec<Expr>,
        metrics: Arc<OperatorMetrics>,
        pool: Option<Arc<MemoryPool>>,
    ) -> Self {
        Self {
            stream,
            key_exprs,
            key_programs: None,
            current: None,
            pos: 0,
            exhausted: false,
            metrics,
            pool,
            charge: None,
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
            self.current = None;
            self.charge = None;
            match self.stream.next_charged_batch_checking(
                self.pool.clone(),
                "SortMergeJoinInput",
                check,
            )? {
                Some((b, charge)) if b.active_rows() > 0 => {
                    self.metrics.add_batches_in(1);
                    self.metrics.add_rows_in(b.active_rows() as u64);
                    self.charge = Some(charge);
                    let bwk = BatchWithKeys::from_batch(
                        b,
                        &self.key_exprs,
                        &mut self.key_programs,
                        self.pool.as_ref(),
                    )?;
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
}

// The first left slice consumes the right run incrementally. Later slices replay
// it, and a final pass emits unmatched right rows for residual outer joins.
struct EqualGroup {
    key: Vec<FlatVector>,
    left: Option<RowVector>,
    left_matched: Option<MutableBitmap>,
    right: Option<RowVector>,
    right_matched: Vec<MutableBitmap>,
    right_index: usize,
    pair: usize,
    buffer: Option<SpillableBatchBuffer>,
    replay: Option<ReplayableBatches>,
    reader: BatchStream,
}

impl MergeJoinSpec {
    fn buffer(&self, label: &'static str) -> SpillableBatchBuffer {
        SpillableBatchBuffer::new(
            self.pool.clone(),
            self.spill.clone(),
            Arc::clone(&self.metrics),
            label,
        )
    }

    fn emit_left(&self) -> bool {
        matches!(
            self.join_type,
            JoinType::Left | JoinType::Full | JoinType::LeftAnti
        )
    }

    fn emit_right(&self) -> bool {
        matches!(self.join_type, JoinType::Right | JoinType::Full)
    }
}

impl EqualGroup {
    fn new(left: &MergeCursor, spec: &MergeJoinSpec) -> Self {
        let (batch, row) = left.peek();
        Self {
            key: batch.keys.iter().map(|k| k.take(&[row as u32])).collect(),
            left: None,
            left_matched: None,
            right: None,
            right_matched: Vec::new(),
            right_index: 0,
            pair: 0,
            buffer: Some(spec.buffer("SortMergeJoinRightGroup")),
            replay: None,
            reader: BatchStream::default(),
        }
    }

    /// Advance at most one candidate batch. Returns false at the end of the run.
    fn step(
        &mut self,
        spec: &MergeJoinSpec,
        left: &mut MergeCursor,
        right: &mut MergeCursor,
        emitter: &mut JoinPairEmitter<'_>,
        check: CheckCancelled<'_>,
    ) -> exn::Result<bool, ExecError> {
        let track_right = spec.emit_right() && emitter.has_residual();
        if self.left.is_none() {
            self.left = left.next_equal_run_slice(&self.key, 0, &spec.key_orders, check)?;
            let Some(batch) = &self.left else {
                if track_right && let Some(batch) = self.reader.next_batch()? {
                    let matched = &self.right_matched[self.right_index];
                    let indices = (0..batch.num_rows as u32)
                        .filter(|&i| !matched.is_set(i as usize))
                        .collect::<Vec<_>>();
                    emitter.emit_right_only_indices(&batch, &indices)?;
                    self.right_index += 1;
                    return Ok(true);
                }
                return Ok(false);
            };
            if emitter.has_residual() && (spec.emit_left() || spec.join_type == JoinType::LeftSemi)
            {
                self.left_matched = Some(MutableBitmap::new_all_unset(batch.num_rows));
            }
        }
        if self.right.is_none() {
            self.right = if let Some(buffer) = &mut self.buffer {
                let next = right.next_equal_run_slice(&self.key, 0, &spec.key_orders, check)?;
                if let Some(batch) = &next {
                    if track_right {
                        self.right_matched
                            .push(MutableBitmap::new_all_unset(batch.num_rows));
                    }
                    buffer.push(batch.clone())?;
                }
                next
            } else {
                self.reader.next_batch()?
            };
        }
        let lb = self.left.as_ref().unwrap();
        let Some(rb) = &self.right else {
            if let Some(buffer) = self.buffer.take() {
                self.replay = Some(
                    buffer
                        .finish()?
                        .into_replayable(spec.buffer("SortMergeJoinRightReplay"), check)?,
                );
            }
            self.reader = self
                .replay
                .as_ref()
                .unwrap()
                .reader(Arc::clone(&spec.right_schema));
            self.right_index = 0;
            if let Some(matched) = self.left_matched.take() {
                let semi = spec.join_type == JoinType::LeftSemi;
                let indices = (0..lb.num_rows as u32)
                    .filter(|&i| matched.is_set(i as usize) == semi)
                    .collect::<Vec<_>>();
                emitter.emit_left_only_indices(lb, &indices)?;
            }
            self.left = None;
            return Ok(true);
        };
        let mut ls = Vec::new();
        let mut rs = Vec::new();
        while self.pair / rb.num_rows < lb.num_rows && ls.len() < emitter.batch_size {
            let li = self.pair / rb.num_rows;
            let ri = self.pair % rb.num_rows;
            if spec.join_type == JoinType::LeftSemi
                && self.left_matched.as_ref().is_some_and(|m| m.is_set(li))
            {
                self.pair += rb.num_rows - ri;
                continue;
            }
            ls.push(li as u32);
            rs.push(ri as u32);
            self.pair += 1;
        }
        emitter.flush_pairs(
            lb,
            rb,
            &mut ls,
            &mut rs,
            self.left_matched.as_mut(),
            self.right_matched.get_mut(self.right_index),
        )?;
        if self.pair / rb.num_rows == lb.num_rows {
            self.pair = 0;
            self.right = None;
            self.right_index += 1;
        }
        Ok(true)
    }
}

pub(crate) fn execute_merge_join(mut spec: MergeJoinSpec) -> BatchStream {
    let cursor =
        |stream, keys| MergeCursor::new(stream, keys, Arc::clone(&spec.metrics), spec.pool.clone());
    let mut left = cursor(
        std::mem::take(&mut spec.left),
        std::mem::take(&mut spec.left_keys),
    );
    let mut right = cursor(
        std::mem::take(&mut spec.right),
        std::mem::take(&mut spec.right_keys),
    );
    let mut group: Option<EqualGroup> = None;
    let mut pending = BatchStream::default();
    BatchStream::from_pull(Box::new(move |check| {
        loop {
            if let Some(batch) = pending.next_batch()? {
                return Ok(Some(batch));
            }
            check()?;
            let mut out = spec.buffer("SortMergeJoinBatch");
            let mut emitter = JoinPairEmitter::new(
                JoinEmitSpec {
                    join_type: spec.join_type,
                    left_schema: &spec.left_schema,
                    right_schema: &spec.right_schema,
                    output_schema: &spec.output_schema,
                    output_projection: spec.output_projection.as_ref(),
                    residual: spec.residual.as_ref(),
                    batch_size: spec.batch_size,
                },
                &mut out,
            )?;
            if let Some(active) = &mut group {
                if !active.step(&spec, &mut left, &mut right, &mut emitter, check)? {
                    group = None;
                }
            } else if !left.ensure(check)? {
                if !spec.emit_right() || !right.ensure(check)? {
                    return Ok(None);
                }
                let (batch, start) = right.peek();
                let len = emitter.batch_size.min(batch.batch.num_rows - start);
                emitter.emit_right_only_slice(&batch.batch.slice(start, len))?;
                right.pos += len;
            } else if !right.ensure(check)? {
                if !spec.emit_left() {
                    return Ok(None);
                }
                let (batch, start) = left.peek();
                let len = emitter.batch_size.min(batch.batch.num_rows - start);
                emitter.emit_left_only_slice(&batch.batch.slice(start, len))?;
                left.pos += len;
            } else if merge_batch(&spec, &mut left, &mut right, &mut emitter)? {
                group = Some(EqualGroup::new(&left, &spec));
            }
            drop(emitter);
            pending = out.finish()?;
        }
    }))
}

/// Keep small, self-contained runs vectorized. Stop before crossing a batch
/// boundary or expanding a Cartesian product beyond one output window.
fn merge_batch(
    spec: &MergeJoinSpec,
    l_cur: &mut MergeCursor,
    r_cur: &mut MergeCursor,
    emitter: &mut JoinPairEmitter<'_>,
) -> exn::Result<bool, ExecError> {
    let orders = &spec.key_orders;
    let join_type = spec.join_type;
    let emit_unmatched_left = spec.emit_left();
    let emit_unmatched_right = spec.emit_right();
    let mut l_pairs = Vec::new();
    let mut r_pairs = Vec::new();
    let mut l_only = Vec::new();
    let mut r_only = Vec::new();
    let lb = l_cur.current.as_ref().unwrap();
    let rb = r_cur.current.as_ref().unwrap();
    let ln = lb.batch.num_rows;
    let rn = rb.batch.num_rows;
    let mut group = false;
    let mut remaining = emitter.batch_size;
    while l_cur.pos < ln && r_cur.pos < rn && remaining > 0 {
        let mut ord = cmp_tuple_ordered(&lb.keys, l_cur.pos, &rb.keys, r_cur.pos, orders);
        if ord.is_eq() && !tuple_matches_sql(&lb.keys, l_cur.pos, orders) {
            ord = Ordering::Less;
        }
        match ord {
            Ordering::Less => {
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
                    l_only.push(l_cur.pos as u32);
                    remaining -= 1;
                }
                l_cur.pos += 1;
            }
            Ordering::Greater => {
                if emit_unmatched_right {
                    r_only.push(r_cur.pos as u32);
                    remaining -= 1;
                }
                r_cur.pos += 1;
            }
            Ordering::Equal
                if !emitter.has_residual()
                    && matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti) =>
            {
                if join_type == JoinType::LeftSemi {
                    l_only.push(l_cur.pos as u32);
                    remaining -= 1;
                }
                l_cur.pos += 1;
            }
            Ordering::Equal => {
                let l_start = l_cur.pos;
                let r_start = r_cur.pos;
                let mut l_end = l_start + 1;
                while l_end < ln
                    && cmp_tuple_ordered(&lb.keys, l_start, &lb.keys, l_end, orders).is_eq()
                {
                    l_end += 1;
                }
                let mut r_end = r_start + 1;
                while r_end < rn
                    && cmp_tuple_ordered(&rb.keys, r_start, &rb.keys, r_end, orders).is_eq()
                {
                    r_end += 1;
                }
                let pairs = (l_end - l_start).saturating_mul(r_end - r_start);
                if emitter.has_residual()
                    || l_end == ln
                    || r_end == rn
                    || pairs > emitter.batch_size
                {
                    group = true;
                    break;
                }
                if pairs > remaining {
                    break;
                }
                if !l_only.is_empty() {
                    emitter.emit_left_only_indices(&lb.batch, &l_only)?;
                    l_only.clear();
                }
                for li in l_start..l_end {
                    for ri in r_start..r_end {
                        l_pairs.push(li as u32);
                        r_pairs.push(ri as u32);
                    }
                }
                remaining -= pairs;
                l_cur.pos = l_end;
                r_cur.pos = r_end;
            }
        }
    }
    emitter.flush_pairs(&lb.batch, &rb.batch, &mut l_pairs, &mut r_pairs, None, None)?;
    emitter.emit_left_only_indices(&lb.batch, &l_only)?;
    emitter.emit_right_only_indices(&rb.batch, &r_only)?;
    Ok(group)
}
