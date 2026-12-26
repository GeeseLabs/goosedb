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

//! Unbounded ranking over a spill partition uses one permutation and keeps the
//! payload in its original batches. Window stages promise no output ordering.

use crate::ExecError;
use crate::MemoryPool;
use crate::MemoryReservation;
use crate::operators::ordering::comparator;
use crate::operators::window::Expr;
use crate::operators::window::FlatVector;
use crate::operators::window::PreparedValue;
use crate::operators::window::RowVector;
use crate::operators::window::Vector;
use crate::operators::window::WindowFunc;
use crate::operators::window::WindowStage;
use crate::operators::window::spill::DataType;
use crate::operators::window::spill::MutableBuffer;
use crate::operators::window::spill::SortExpr;
impl WindowStage<'_> {
    pub fn compact_ranking(&self) -> bool {
        self.limit.is_none()
            && self.exprs.first().is_some_and(|first| {
                self.exprs
                    .iter()
                    .all(|w| w.func.is_rank() && w.args.is_empty() && w.filter.is_none())
                    && first
                        .partition_by
                        .iter()
                        .chain(first.order_by.iter().map(|k| &k.expr))
                        .all(|key| matches!(key, Expr::Column { .. }))
            })
    }

    pub fn rank_in_place(
        &self,
        batches: &[RowVector],
        charge: &mut MemoryReservation,
        drivers: usize,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        let first = &self.exprs[0];
        let partitions = first
            .partition_by
            .iter()
            .map(|e| SortExpr::new(e.clone(), true, true))
            .collect::<Vec<_>>();
        let n: usize = batches.iter().map(|b| b.num_rows).sum();
        if n == 0 {
            return Ok(Vec::new());
        }
        let mut scratch = self.charge();
        // The index merge can hold two permutations. Keys can be decoded from
        // dictionaries and concatenated, while the original payload stays live.
        scratch.try_grow(n.saturating_mul(2 * size_of::<u32>()))?;
        let mut flatten = |specs: &[SortExpr]| -> exn::Result<Vec<FlatVector>, ExecError> {
            specs
                .iter()
                .map(|key| {
                    let program = PreparedValue::default();
                    let eval_scope = scratch.pool().and_then(MemoryPool::enter_eval_memory_scope);
                    let columns = batches
                        .iter()
                        .map(|batch| program.eval(&key.expr, batch, batch.selection.as_ref()))
                        .collect::<exn::Result<Vec<_>, _>>()?;
                    let (decoded, largest) =
                        columns
                            .iter()
                            .fold((0usize, 0usize), |(sum, largest), col| {
                                let bytes = col.decoded_bytes();
                                (sum.saturating_add(bytes), largest.max(bytes))
                            });
                    // Concatenation decodes at most one input batch at a time.
                    // Variable-width descriptors and backing maps can coexist with the result.
                    let transient = if matches!(
                        columns[0].data_type(),
                        DataType::Utf8 | DataType::Binary | DataType::Variant
                    ) {
                        decoded.saturating_mul(2)
                    } else {
                        largest.saturating_mul(3)
                    };
                    let target = scratch
                        .bytes()
                        .saturating_add(decoded)
                        .saturating_add(transient);
                    scratch.absorb_eval_scope_resize(eval_scope, target)?;
                    let refs = columns.iter().collect::<Vec<_>>();
                    let vector = Vector::concat(&columns[0].data_type(), &refs)
                        .and_then(|v| v.try_to_flat())
                        .map_err(ExecError::from_vector)?;
                    scratch.shrink(transient);
                    Ok(vector)
                })
                .collect()
        };
        let groups = flatten(&partitions)?;
        let keys = flatten(&first.order_by)?;
        let group = comparator(&groups, &partitions);
        let order = comparator(&keys, &first.order_by);
        let mut rows: Vec<u32> = (0..n as u32).collect();
        crate::operators::ordering::sort_row_indices(&mut rows, drivers, |&a, &b| {
            group(a as usize, b as usize)
                .then_with(|| order(a as usize, b as usize))
                .then_with(|| a.cmp(&b))
        });
        // The parallel merge workspace is gone. Only the permutation survives.
        scratch.shrink(n * size_of::<u32>());
        let output_bytes = n
            .saturating_mul(self.exprs.len())
            .saturating_mul(size_of::<i64>());
        let batch_headers = batches
            .len()
            .saturating_mul(size_of::<RowVector>() + self.schema.len() * 2 * size_of::<Vector>());
        charge.try_grow(output_bytes.saturating_add(batch_headers))?;
        let mut results: Vec<_> = self
            .exprs
            .iter()
            .map(|_| MutableBuffer::<i64>::zeroed(n))
            .collect();
        let mut group_start = 0;
        let mut peer_start = 0;
        let mut dense_rank = 1;
        let needs_peers = self.exprs.iter().any(|w| w.func != WindowFunc::RowNumber);
        for (position, &row) in rows.iter().enumerate() {
            if position % 4096 == 0 {
                self.check()?;
            }
            let row = row as usize;
            if position > 0 {
                let previous = rows[position - 1] as usize;
                if !group(previous, row).is_eq() {
                    group_start = position;
                    peer_start = position;
                    dense_rank = 1;
                } else if needs_peers && !order(previous, row).is_eq() {
                    peer_start = position;
                    dense_rank += 1;
                }
            }
            for (expr, result) in self.exprs.iter().zip(&mut results) {
                result[row] = match expr.func {
                    WindowFunc::RowNumber => (position - group_start + 1) as i64,
                    WindowFunc::Rank => (peer_start - group_start + 1) as i64,
                    WindowFunc::DenseRank => dense_rank,
                    _ => unreachable!("ranking-only window"),
                };
            }
        }
        let results = results.into_iter().map(|b| b.freeze()).collect::<Vec<_>>();
        let mut offset = 0;
        let mut output = Vec::with_capacity(batches.len());
        for source in batches {
            let mut batch = source.clone();
            batch.columns.extend(results.iter().map(|b| {
                Vector::Flat(FlatVector::Int64 {
                    values: b.slice(offset, batch.num_rows),
                    nulls: None,
                })
            }));
            offset += batch.num_rows;
            batch.schema = self.schema.clone();
            output.push(batch);
        }
        Ok(output)
    }
}
