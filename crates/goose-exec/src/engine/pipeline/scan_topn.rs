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

//! Scan-side TopN split pruning and ordering decisions.

use std::sync::Arc;

use goose_ir::Expr;
use goose_ir::Schema;
use goose_vector::IoMorsel;
use goose_vector::TableSource;

use crate::engine::steps::StreamStep;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::operators::sort::SplitRank;
use crate::operators::sort::TopNCutoff;
use crate::planner::filter_lineage::column_index;

pub struct ScanTopN {
    output: usize,
    cutoff: Arc<TopNCutoff>,
}

impl ScanTopN {
    /// Follows the primary key from the TopN input back through filters and plain column
    /// projections to a scan output column. Any other step may change or add rows.
    ///
    /// A skipped split also skips every error its rows would raise, so the scan filters,
    /// every step expression and every ordering key must be infallible over their inputs.
    pub(super) fn new(
        cutoff: &Arc<TopNCutoff>,
        steps: &[StreamStep],
        scan: &Schema,
        infallible_filters: bool,
    ) -> Option<Self> {
        if !infallible_filters {
            return None;
        }
        let infallible =
            |expr: &Expr, schema: &Schema| goose_function::expr_is_infallible(expr, Some(schema));
        let mut schema = scan;
        for step in steps {
            match step {
                StreamStep::RuntimeFilter { .. } => {}
                StreamStep::Filter { op, .. } if infallible(&op.predicate, schema) => {}
                StreamStep::Project { op, .. }
                    if op.exprs.iter().all(|expr| infallible(expr, schema)) =>
                {
                    schema = op.output_schema.as_ref();
                }
                _ => return None,
            }
        }
        if !cutoff
            .order()
            .iter()
            .all(|key| infallible(&key.expr, schema))
        {
            return None;
        }
        let primary = cutoff.primary();
        let mut expr = &primary.expr;
        for step in steps.iter().rev() {
            if let StreamStep::Project { op, .. } = step {
                let index = column_index(expr, &op.output_schema)?;
                expr = op.exprs.get(index)?;
            }
        }
        let output = column_index(expr, scan)?;
        (scan.field(output).data_type == primary.expr.get_type()).then(|| Self {
            output,
            cutoff: Arc::clone(cutoff),
        })
    }

    /// Orders splits by the best primary key their statistics allow, so the first splits
    /// read tighten the cutoff that lets later ones be skipped. The order is stable. Splits
    /// keep their planned order when none has bounds or the ranking cannot be charged.
    /// Cancellation is checked at least every 256 splits ranked, compared, merged, wrapped
    /// in a check or moved; a cancelled schedule leaves every split in `splits`.
    ///
    /// Returns, per reordered split, a check that holds once the cutoff dominates it, so
    /// read-ahead can pass over it; empty when the splits keep their planned order. The
    /// workspace stays charged for the ranks, the checks and the read-ahead plan the
    /// source builds from them, all sized by the retained splits.
    pub fn schedule(
        &self,
        source: &dyn TableSource,
        splits: &mut [IoMorsel],
        pool: Option<Arc<MemoryPool>>,
        check_cancelled: &dyn Fn() -> exn::Result<(), ExecError>,
    ) -> exn::Result<Vec<Option<goose_vector::SplitSkipCheck>>, ExecError> {
        /// Units of work between cancellation checks.
        const CHECK_EVERY: usize = 256;
        let len = splits.len();
        let mut steps = 0usize;
        let mut tick = || {
            steps += 1;
            if steps.is_multiple_of(CHECK_EVERY) {
                check_cancelled()
            } else {
                Ok(())
            }
        };
        let rank = std::mem::size_of::<SplitRank>();
        let index = std::mem::size_of::<usize>();
        let check = std::mem::size_of::<Option<goose_vector::SplitSkipCheck>>()
            // The check's shared allocation: two counts, three captured handles and the
            // split's index.
            .saturating_add(2 * index + 3 * index + index);
        // A source's read-ahead plan per split: an entry in the order, in the set of planned
        // slots and with its check, both while the plan is built and as it is kept.
        let plan = index
            .saturating_mul(3)
            .saturating_add(std::mem::size_of::<goose_vector::SplitSkipCheck>())
            .saturating_mul(2);
        let retained_per_split = rank.saturating_add(check).saturating_add(plan);
        let mut workspace = MemoryReservation::new(pool, "TopNScanSchedule");
        // The ranks, the order and its merge buffer, the checks and the read-ahead plan.
        let fixed = len.saturating_mul(index.saturating_mul(2).saturating_add(retained_per_split));
        if workspace.try_grow(fixed).is_err() {
            return Ok(Vec::new());
        }
        check_cancelled()?;
        let mut ranks = Vec::with_capacity(len);
        let mut known = false;
        let mut value_bytes = 0usize;
        for split in splits.iter() {
            tick()?;
            // Bound bytes are charged before they are copied and stay charged with the rank.
            let mut refused = false;
            let bounds = source.split_sort_bounds(split, self.output, &mut |bytes| {
                refused = workspace.try_grow(bytes).is_err();
                value_bytes = value_bytes.saturating_add(bytes);
                !refused
            });
            if refused {
                return Ok(Vec::new());
            }
            let rank = self.cutoff.split_order(bounds);
            known |= !matches!(rank, SplitRank::Unknown);
            ranks.push(rank);
        }
        if !known {
            return Ok(Vec::new());
        }

        // A bottom-up stable merge sort of split indices: short runs, then merge passes
        // that check for cancellation as they place each index.
        let before = |a: usize, b: usize| self.cutoff.rank_cmp(&ranks[a], &ranks[b]).is_lt();
        let mut order: Vec<usize> = Vec::with_capacity(len);
        for split in 0..len {
            tick()?;
            order.push(split);
        }
        for run in order.chunks_mut(CHECK_EVERY) {
            check_cancelled()?;
            run.sort_by(|&a, &b| self.cutoff.rank_cmp(&ranks[a], &ranks[b]));
        }
        let mut merged = vec![0usize; len];
        let mut width = CHECK_EVERY;
        while width < len {
            for start in (0..len).step_by(width.saturating_mul(2)) {
                let middle = start.saturating_add(width).min(len);
                let end = middle.saturating_add(width).min(len);
                let (mut left, mut right) = (start, middle);
                for slot in &mut merged[start..end] {
                    tick()?;
                    let take_right =
                        right < end && (left == middle || before(order[right], order[left]));
                    let from = if take_right { &mut right } else { &mut left };
                    *slot = order[*from];
                    *from += 1;
                }
            }
            std::mem::swap(&mut order, &mut merged);
            width = width.saturating_mul(2);
        }
        drop(merged);

        // Every split keeps its rank behind one shared allocation, and the workspace stays
        // charged while any check can still run.
        let mut checks = Vec::with_capacity(len);
        let ranks = Arc::new(ranks);
        let retained = len
            .saturating_mul(retained_per_split)
            .saturating_add(value_bytes);
        if retained < workspace.bytes() {
            workspace.shrink(workspace.bytes() - retained);
        }
        let charge = Arc::new(workspace);
        for &split in &order {
            tick()?;
            if matches!(ranks[split], SplitRank::Unknown) {
                checks.push(None);
                continue;
            }
            let cutoff = Arc::clone(&self.cutoff);
            let ranks = Arc::clone(&ranks);
            let charge = Arc::clone(&charge);
            let check: goose_vector::SplitSkipCheck = Arc::new(move || {
                let _charge = &charge;
                cutoff.dominates_rank(&ranks[split])
            });
            checks.push(Some(check));
        }

        // Move each split to its place by following the permutation's cycles. A cancelled
        // move leaves every split in `splits`, in some order.
        const PLACED: usize = usize::MAX;
        for start in 0..len {
            let mut at = start;
            loop {
                let from = std::mem::replace(&mut order[at], PLACED);
                if from == PLACED || from == start {
                    break;
                }
                tick()?;
                splits.swap(at, from);
                at = from;
            }
        }
        Ok(checks)
    }

    /// Reads `split`'s bounds with their bytes charged, and decides on them. Bounds whose
    /// charge is refused are unknown, so the split is kept.
    fn decide(
        &self,
        source: &dyn TableSource,
        split: &IoMorsel,
        decide: impl FnOnce(&TopNCutoff, Option<&goose_vector::SplitSortBounds>) -> bool,
    ) -> bool {
        if self.cutoff.version() == 0 {
            return false;
        }
        let mut charge =
            MemoryReservation::new(self.cutoff.memory_pool().cloned(), "TopNScanProbe");
        let bounds = source.split_sort_bounds(split, self.output, &mut |bytes| {
            charge.try_grow(bytes).is_ok()
        });
        decide(&self.cutoff, bounds.as_ref())
    }

    /// Whether no row of `split` can reach the TopN result, checked before it is read.
    /// Counts the split as pruned; the caller must then skip it.
    pub(in crate::engine) fn excludes(&self, source: &dyn TableSource, split: &IoMorsel) -> bool {
        self.decide(source, split, TopNCutoff::excludes_split)
    }

    /// [`Self::excludes`] without counting, for readiness probes and lookahead that must
    /// neither wait on nor start reads of a split that will be skipped.
    pub(in crate::engine) fn would_exclude(
        &self,
        source: &dyn TableSource,
        split: &IoMorsel,
    ) -> bool {
        self.decide(source, split, TopNCutoff::dominates)
    }
}
