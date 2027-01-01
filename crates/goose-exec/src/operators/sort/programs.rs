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

//! Shared per-sort key expression program cache.

use std::sync::Arc;

use goose_ir::SortExpr;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::operators::exchange::PreparedValue;
use crate::operators::sort::compact_dictionary_columns;
use crate::operators::sort::exprs_referenced_columns;
use crate::pool::MorselThreadPool;
use crate::primitives::workspace::flatten_workspace_bytes;

/// Mutable accounting state carried across one or more [`SortPrograms::flat_tracking_in`] calls.
pub(crate) struct FlatKeyEvalState<'a> {
    pub(crate) live: &'a mut usize,
    pub(crate) seen: &'a mut goose_ir::hash::TableSet<usize>,
    pub(crate) evaluated_keys: &'a mut usize,
    pub(crate) preserve_dictionaries: bool,
    pub(crate) referenced: Option<&'a [bool]>,
}

/// A single cache for the sort, shared across drivers, spills and replay.
/// Separate programs release each key's intermediates before admitting the next.
pub struct SortPrograms {
    pub(crate) exprs: Arc<Vec<SortExpr>>,
    pub values: Vec<PreparedValue>,
}

impl SortPrograms {
    pub fn new(exprs: Arc<Vec<SortExpr>>) -> Arc<Self> {
        let values = exprs.iter().map(|_| PreparedValue::default()).collect();
        Arc::new(Self { exprs, values })
    }

    pub fn eval_one(
        &self,
        index: usize,
        batch: &RowVector,
        preserve_dictionaries: bool,
    ) -> exn::Result<Vector, ExecError> {
        if preserve_dictionaries {
            self.values[index].eval_preserving_dictionaries(
                &self.exprs[index].expr,
                batch,
                batch.selection.as_ref(),
            )
        } else {
            self.values[index].eval(&self.exprs[index].expr, batch, batch.selection.as_ref())
        }
    }

    pub fn flat(
        &self,
        batch: &RowVector,
        drivers: usize,
        reservation: &mut MemoryReservation,
        live: usize,
        seen: goose_ir::hash::TableSet<usize>,
    ) -> exn::Result<Vec<FlatVector>, ExecError> {
        let mut evaluated_keys = 0;
        self.flat_tracking(batch, drivers, reservation, live, seen, &mut evaluated_keys)
    }

    pub fn flat_tracking(
        &self,
        batch: &RowVector,
        drivers: usize,
        reservation: &mut MemoryReservation,
        mut live: usize,
        mut seen: goose_ir::hash::TableSet<usize>,
        evaluated_keys: &mut usize,
    ) -> exn::Result<Vec<FlatVector>, ExecError> {
        let bounded = reservation.pool().is_some_and(|pool| pool.is_bounded());
        self.flat_tracking_in(
            batch,
            drivers,
            reservation,
            FlatKeyEvalState {
                live: &mut live,
                seen: &mut seen,
                evaluated_keys,
                preserve_dictionaries: bounded,
                referenced: None,
            },
        )
    }

    pub(crate) fn flat_tracking_in(
        &self,
        batch: &RowVector,
        drivers: usize,
        reservation: &mut MemoryReservation,
        state: FlatKeyEvalState<'_>,
    ) -> exn::Result<Vec<FlatVector>, ExecError> {
        let FlatKeyEvalState {
            live,
            seen,
            evaluated_keys,
            preserve_dictionaries,
            referenced,
        } = state;
        let bounded = reservation.pool().is_some_and(|pool| pool.is_bounded());
        let compact_dicts = bounded || preserve_dictionaries;
        let compacted;
        let eval_batch = if compact_dicts && !self.exprs.is_empty() {
            let owned_ref;
            let referenced = match referenced {
                Some(r) => r,
                None => {
                    owned_ref =
                        exprs_referenced_columns(self.exprs.iter().map(|s| &s.expr), &batch.schema);
                    &owned_ref
                }
            };
            let before = reservation.bytes();
            compacted = compact_dictionary_columns(
                batch,
                batch.selection.as_ref(),
                referenced,
                reservation,
                seen,
                None,
            )?;
            *live = live.saturating_add(reservation.bytes().saturating_sub(before));
            &compacted
        } else {
            batch
        };
        if bounded {
            let mut out = Vec::with_capacity(self.exprs.len());
            for i in 0..self.exprs.len() {
                reservation.try_resize(*live)?;
                let eval_scope = reservation
                    .pool()
                    .and_then(MemoryPool::enter_eval_memory_scope);
                let val = self.eval_one(i, eval_batch, compact_dicts)?;
                *evaluated_keys += 1;
                let mut temporary = goose_ir::hash::TableSet::default();
                let mut peak = *live;
                val.visit_allocations(&mut |id, bytes| {
                    if !seen.contains(&id) && temporary.insert(id) {
                        peak = peak.saturating_add(bytes);
                    }
                });
                reservation.absorb_eval_scope_resize(eval_scope, peak)?;
                let flatten_target = peak.saturating_add(flatten_workspace_bytes(&val));
                reservation.try_grow(flatten_target.saturating_sub(reservation.bytes()))?;
                let key = val.try_to_flat_shared().map_err(ExecError::from_vector)?;
                drop(val);
                let mut flat_extra = 0usize;
                key.visit_allocations(&mut |id, bytes| {
                    if seen.insert(id) {
                        flat_extra = flat_extra.saturating_add(bytes);
                    }
                });
                *live = live.saturating_add(flat_extra);
                reservation.try_resize(*live)?;
                out.push(key);
            }
            return Ok(out);
        }
        let evaluate = |i| {
            self.eval_one(i, eval_batch, compact_dicts)
                .map(|v| v.to_flat())
        };
        let parallel = drivers > 1 && self.exprs.len() > 1;
        let admit = |result: exn::Result<FlatVector, ExecError>| {
            let key = result?;
            *evaluated_keys += 1;
            key.visit_allocations(&mut |id, bytes| {
                if seen.insert(id) {
                    *live = live.saturating_add(bytes);
                }
            });
            // The initial workspace estimate may already cover these outputs.
            reservation.try_grow(live.saturating_sub(reservation.bytes()))?;
            Ok(key)
        };
        if parallel {
            MorselThreadPool::current()
                .map(self.exprs.len(), drivers, evaluate)
                .into_iter()
                .map(admit)
                .collect()
        } else {
            (0..self.exprs.len()).map(evaluate).map(admit).collect()
        }
    }
}
