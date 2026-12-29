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

//! Fused uncorrelated NOT IN membership filter operator.

use std::sync::Arc;

use fastant::Instant;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use crate::ProfileOperatorKind as Kind;
use crate::ProfileRuntimeFilterMeta as RfMeta;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_join::lookup::KeyScratch;
use crate::operators::hash_join::lookup::Lookup;
use crate::operators::subquery_join;

enum State {
    Empty,
    ContainsNull,

    /// Globally non-empty build with no NULL keys, while this worker's local partition is empty.
    NonEmptyNoKeys,
    Keys(Box<(Lookup, MemoryReservation)>),
}

pub struct Membership {
    state: State,
    probe: usize,
    schema: Arc<Schema>,
    pub(crate) metrics: Arc<OperatorMetrics>,
    right_profile: ExecutionProfileNode,
}

pub(crate) struct NotInBuildSpec<'a> {
    pub(crate) batch: &'a RowVector,
    pub(crate) member_slot: usize,
    pub(crate) probe: usize,
    pub(crate) schema: Arc<Schema>,
    pub(crate) num_drivers: usize,
    pub(crate) memory_pool: Option<Arc<MemoryPool>>,
    pub(crate) metrics: Arc<OperatorMetrics>,
    pub(crate) fast_paths: &'a crate::FastPathSwitches,
    pub(crate) right_profile: ExecutionProfileNode,
    pub(crate) global_facts: Option<subquery_join::BuildDomainFacts>,
}

impl Membership {
    pub(crate) fn build_from_batch(spec: NotInBuildSpec<'_>) -> exn::Result<Self, ExecError> {
        let NotInBuildSpec {
            batch,
            member_slot,
            probe,
            schema,
            num_drivers,
            memory_pool,
            metrics,
            fast_paths,
            right_profile,
            global_facts,
        } = spec;
        let state = match global_facts {
            Some(subquery_join::BuildDomainFacts::Empty) => State::Empty,
            Some(subquery_join::BuildDomainFacts::NonEmptyWithNull) => State::ContainsNull,
            Some(subquery_join::BuildDomainFacts::NonEmptyNoNull) if batch.num_rows == 0 => {
                State::NonEmptyNoKeys
            }
            None if batch.num_rows == 0 => State::Empty,
            _ => {
                let column = batch.column(member_slot);
                let mut decode = MemoryReservation::new(memory_pool.clone(), "NOT IN build keys");
                if !matches!(column, Vector::Flat(_)) {
                    decode.try_grow(column.decoded_bytes())?;
                }
                let key = column.to_flat();
                if key.nulls().is_some_and(|valid| !valid.all_set())
                    || key.data_type() == DataType::Null
                {
                    State::ContainsNull
                } else {
                    let (index, charge) = subquery_join::reserved_lookup(
                        vec![key],
                        batch.num_rows,
                        num_drivers,
                        memory_pool,
                        Some(&mut decode),
                        fast_paths,
                    )?;
                    State::Keys(Box::new((index, charge)))
                }
            }
        };
        Ok(Self {
            state,
            probe,
            schema,
            metrics,
            right_profile,
        })
    }

    /// Input slot whose value is tested for membership.
    pub(crate) fn probe_slot(&self) -> usize {
        self.probe
    }

    /// The input columns followed by the appended, always-false mark.
    pub(crate) fn output_schema(&self) -> &Schema {
        &self.schema
    }

    pub(crate) fn output_schema_mut(&mut self) -> &mut Arc<Schema> {
        &mut self.schema
    }

    pub(crate) fn filter(
        &self,
        mut batch: RowVector,
        scratch: &mut MemoryReservation,
    ) -> exn::Result<Option<RowVector>, ExecError> {
        let start = Instant::now();
        self.metrics.add_batches_in(1);
        self.metrics.add_rows_in(batch.active_rows() as u64);
        let keep = match &self.state {
            State::Empty => true, // Even a NULL needle is absent from the empty set.
            State::ContainsNull => false, // A match is FALSE and every other answer UNKNOWN.
            State::NonEmptyNoKeys => {
                // Another partition holds non-NULL keys: NULL probes are UNKNOWN, non-NULL probes
                // survive.
                let n = batch.num_rows;
                let column = batch.column(self.probe);
                let mut mask = MutableBitmap::with_capacity(n);
                for row in 0..n {
                    mask.push(
                        batch.selection.as_ref().is_none_or(|s| s.is_selected(row))
                            && !column.is_null(row),
                    );
                }
                let sel = SelectivityVector::from_bitmap(mask.freeze());
                let keep = !sel.is_empty_selection();
                batch = batch.with_selection(sel);
                keep
            }
            State::Keys(lookup) => {
                let (index, _charge) = lookup.as_ref();
                let n = batch.num_rows;
                let column = batch.column(self.probe);
                let decode = if matches!(column, Vector::Flat(_)) {
                    0
                } else {
                    column.decoded_bytes()
                };
                // Lookup may pack one key into u64/u128 and construct a validity mask;
                // reserve both masks and the widest supported scratch before allocation.
                scratch.try_grow(
                    decode
                        .saturating_add(n.saturating_mul(size_of::<u128>()))
                        .saturating_add(n.div_ceil(64) * 16),
                )?;
                let keys = [column.to_flat()];
                let mut buffers = KeyScratch::default();
                let probe = index.probe(&keys, n, buffers.buffers());
                let mut mask = MutableBitmap::with_capacity(n);
                for row in 0..n {
                    mask.push(
                        batch.selection.as_ref().is_none_or(|s| s.is_selected(row))
                            && !keys[0].is_null(row)
                            && !probe.contains(row),
                    );
                }
                let sel = SelectivityVector::from_bitmap(mask.freeze());
                let keep = !sel.is_empty_selection();
                batch = batch.with_selection(sel);
                keep
            }
        };
        // Only the output mask can survive this call. Source and lookup
        // reservations retain their own backing buffers.
        if matches!(self.state, State::Keys(_)) {
            scratch.try_resize(
                batch
                    .selection
                    .as_ref()
                    .and_then(SelectivityVector::bitmap)
                    .map_or(0, |_| batch.num_rows.div_ceil(64) * size_of::<u64>()),
            )?;
        }
        self.metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
        if !keep {
            return Ok(None);
        }
        self.metrics.add_batches_out(1);
        self.metrics.add_rows_out(batch.active_rows() as u64);
        batch.columns.push(Vector::new_constant(
            ScalarValue::Boolean(false),
            batch.num_rows,
        ));
        batch.schema = Arc::clone(&self.schema);
        Ok(Some(batch))
    }

    pub(crate) fn profile(&self, child: ExecutionProfileNode) -> ExecutionProfileNode {
        ExecutionProfileNode {
            kind: Kind::HashJoin,
            operator: "HashJoinExec (NULL-aware anti membership)".into(),
            rf_meta: RfMeta {
                join_id: self.metrics.join_id,
                ..Default::default()
            },
            metrics: self.metrics.snapshot(),
            children: vec![child, self.right_profile.clone()],
        }
    }
}
