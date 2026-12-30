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

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::properties::column_slot;
use goose_vector::DecodedRow::Constant;
use goose_vector::DecodedRow::Flat;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::operators::hash_join::HashJoinTable;
use crate::operators::hash_join::probe::MatchRows;
use crate::operators::ie_join::IeJoinPlan;
use crate::operators::ie_join::InequalityOp;
use crate::operators::ordering::cmp_flat_nonnull;
use crate::planner::BuildSide;
use crate::planner::PhysicalPlan;
use crate::spill_buffer::CheckCancelled;
use crate::spill_buffer::charge_batch;

/// Normalize each comparison to probe OP build, even after a planner swap.
#[derive(Clone, Copy)]
struct Bound {
    probe: usize,
    build: usize,
    op: InequalityOp,
}

pub(crate) struct RangeSpec {
    first: Bound,
    upper: Option<Bound>,
    residual: bool,
}

impl PhysicalPlan {
    pub(crate) fn range_spec(&self) -> Option<RangeSpec> {
        let Self::HashJoin {
            left,
            right,
            on,
            filter: Some(filter),
            join_type,
            build_side: BuildSide::Right,
            ..
        } = self
        else {
            return None;
        };
        if !on.is_empty() || join_type.appends_subquery_value() {
            return None;
        }
        let left = left.schema_ref();
        let right = right.schema_ref();
        // Skipping evaluations must preserve errors and volatile calls.
        if !filter.is_deterministic_scalar()
            || !goose_function::expr_is_infallible(filter, Some(&left.merge(&right)))
        {
            return None;
        }
        let (bounds, extra) = IeJoinPlan::predicates(&left, &right, filter);
        let mut lower = None;
        let mut upper = None;
        let mut residual = !extra.is_empty();
        for term in bounds {
            let (Some(probe), Some(build)) = (
                column_slot(&term.left_expr, &left),
                column_slot(&term.right_expr, &right),
            ) else {
                residual = true;
                continue;
            };
            let ty = &left.field(probe).data_type;
            if ty != &right.field(build).data_type || matches!(ty, DataType::Binary) {
                residual = true;
                continue;
            }
            let op = term.op;
            let slot = if op.primary_sort_asc() {
                &mut lower
            } else {
                &mut upper
            };
            residual |= slot.replace(Bound { probe, build, op }).is_some();
        }
        Some(RangeSpec {
            first: lower.or(upper)?,
            upper: lower.and(upper),
            residual,
        })
    }
}

// Compare borrowed cells, including dictionary indices and constant string payloads.
fn compare(a: &Vector, i: usize, b: &Vector, j: u32) -> Ordering {
    let j = j as usize;
    if let (Vector::Flat(a), Vector::Flat(b)) = (a, b) {
        return cmp_flat_nonnull(a, i, b, j);
    }
    match (a.decoded_row(i).unwrap(), b.decoded_row(j).unwrap()) {
        (Flat(a, i), Flat(b, j)) => cmp_flat_nonnull(a, i, b, j),
        (Constant(a), Constant(b)) => a.sql_partial_cmp(b).unwrap(),
        (Constant(ScalarValue::Utf8(a)), Flat(FlatVector::Utf8 { views, buffers, .. }, j)) => {
            a.as_str().cmp(views[j].as_str(buffers))
        }
        (Flat(FlatVector::Utf8 { views, buffers, .. }, i), Constant(ScalarValue::Utf8(b))) => {
            views[i].as_str(buffers).cmp(b.as_str())
        }
        _ => a
            .get_scalar(i)
            .sql_partial_cmp(&b.get_scalar(j))
            .expect("non-null aligned range keys"),
    }
}

struct Node {
    row: u32,
    split: u32,
}

pub(crate) struct RangeIndex {
    nodes: Vec<Node>,
    spec: RangeSpec,
}

impl HashJoinTable {
    pub(crate) fn charge_range_batch(
        &self,
        batch: &RowVector,
    ) -> exn::Result<Option<MemoryReservation>, ExecError> {
        self.range
            .as_ref()
            .map(|_| charge_batch(batch, self.probe_pool.clone(), "RangeJoin batch", None))
            .transpose()
    }

    pub(crate) fn build_range(
        &mut self,
        spec: RangeSpec,
        check: CheckCancelled<'_>,
    ) -> exn::Result<(), ExecError> {
        let batch = &self.build_batch;
        self._reservation
            .try_grow(batch.num_rows.saturating_mul(size_of::<Node>()))?;
        let mut nodes = Vec::with_capacity(batch.num_rows);
        let first = batch.column(spec.first.build);
        let high = spec.upper.map(|b| batch.column(b.build));
        for i in 0..batch.num_rows {
            if i % 4096 == 0 {
                check()?;
            }
            if !first.is_null(i) && high.is_none_or(|v| !v.is_null(i)) {
                nodes.push(Node {
                    row: i as u32,
                    split: 0,
                });
            }
        }
        nodes.sort_unstable_by(|a, b| compare(first, a.row as usize, first, b.row));
        check()?;
        if let Some(high) = high {
            prioritize(&mut nodes, high, check)?;
        }
        self.range = Some(RangeIndex { nodes, spec });
        Ok(())
    }
}

/// Build a balanced priority search tree in place. Promote the maximum end
/// of each subtree, preserving start order among the remaining rows. The split
/// is the minimum start in the right child before its own promotion.
fn prioritize(
    nodes: &mut [Node],
    high: &Vector,
    check: CheckCancelled<'_>,
) -> exn::Result<(), ExecError> {
    if nodes.len() < 2 {
        return Ok(());
    }
    if nodes.len() >= 1024 {
        check()?;
    }
    let mut best = 0;
    for i in 1..nodes.len() {
        if compare(high, nodes[i].row as usize, high, nodes[best].row).is_gt() {
            best = i;
        }
    }
    nodes[..=best].rotate_right(1);
    let (root, children) = nodes.split_first_mut().unwrap();
    let (left, right) = children.split_at_mut(children.len() / 2);
    root.split = right[0].row;
    prioritize(left, high, check)?;
    prioritize(right, high, check)
}

impl RangeIndex {
    pub(crate) fn has_residual(&self) -> bool {
        self.spec.residual
    }

    pub(crate) fn matches<'a>(
        &'a self,
        probe: &'a RowVector,
        build: &'a RowVector,
        stop: impl Fn() -> bool + 'a,
    ) -> impl MatchRows + 'a {
        RangeRows {
            index: self,
            probe,
            build,
            stop,
        }
    }
}

struct RangeRows<'a, F> {
    index: &'a RangeIndex,
    probe: &'a RowVector,
    build: &'a RowVector,
    stop: F,
}

impl<F: Fn() -> bool> MatchRows for RangeRows<'_, F> {
    fn visit(&self, row: usize, mut next: impl FnMut(u32) -> bool) {
        let RangeSpec { first, upper, .. } = self.index.spec;
        if self.probe.column(first.probe).is_null(row)
            || upper.is_some_and(|b| self.probe.column(b.probe).is_null(row))
            || (self.stop)()
        {
            return;
        }
        let test = |b: Bound, id| {
            b.op.matches(compare(
                self.probe.column(b.probe),
                row,
                self.build.column(b.build),
                id,
            ))
        };
        let nodes = &self.index.nodes;
        let mut count = 0usize;
        let mut emit = |id| {
            count += 1;
            next(id) && (!count.is_multiple_of(1024) || !(self.stop)())
        };
        if let Some(high) = upper {
            search(
                nodes,
                &|id| test(first, id),
                &|id| test(high, id),
                &mut emit,
            );
        } else {
            let lower = first.op.primary_sort_asc();
            let cut = nodes.partition_point(|n| test(first, n.row) == lower);
            let hits = if lower { &nodes[..cut] } else { &nodes[cut..] };
            hits.iter().all(|n| emit(n.row));
        }
    }
}

/// Only one path straddles the start cutoff. In fully covered subtrees
/// each visited maximum either emits a match or prunes the entire subtree.
fn search(
    nodes: &[Node],
    start: &impl Fn(u32) -> bool,
    end: &impl Fn(u32) -> bool,
    emit: &mut impl FnMut(u32) -> bool,
) -> bool {
    let Some((root, children)) = nodes.split_first() else {
        return true;
    };
    if !end(root.row) {
        return true;
    }
    if start(root.row) && !emit(root.row) {
        return false;
    }
    let (left, right) = children.split_at(children.len() / 2);
    search(left, start, end, emit)
        && (right.is_empty() || !start(root.split) || search(right, start, end, emit))
}
