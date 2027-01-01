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

use goose_ir::DataType;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::ProfileOperatorKind as Kind;
use crate::ProfileRuntimeFilterMeta as RfMeta;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_join::lookup::Lookup;
use crate::operators::subquery_join;

#[derive(Clone)]
pub(crate) enum State {
    Empty,
    ContainsNull,

    /// Globally non-empty build with no NULL keys, while this worker's local partition is empty.
    NonEmptyNoKeys,
    Keys(Arc<(Lookup, MemoryReservation)>),
}

#[derive(Clone)]
pub struct Membership {
    pub(crate) state: State,
    probe: usize,
    schema: Arc<Schema>,
    pub(crate) metrics: Arc<OperatorMetrics>,
    pub(crate) filter_metrics: Arc<OperatorMetrics>,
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
    pub(crate) filter_metrics: Arc<OperatorMetrics>,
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
            filter_metrics,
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
                    State::Keys(Arc::new((index, charge)))
                }
            }
        };
        Ok(Self {
            state,
            probe,
            schema,
            metrics,
            filter_metrics,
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

    pub(crate) fn profile(&self, child: ExecutionProfileNode) -> ExecutionProfileNode {
        let mark = ExecutionProfileNode {
            kind: Kind::HashJoin,
            operator: "HashJoinExec (NULL-aware anti membership)".into(),
            rf_meta: RfMeta {
                join_id: self.metrics.join_id,
                ..Default::default()
            },
            metrics: self.metrics.snapshot(),
            children: vec![child, self.right_profile.clone()],
        };
        ExecutionProfileNode {
            kind: Kind::Filter,
            operator: "FilterExec (NOT IN)".into(),
            rf_meta: Default::default(),
            metrics: self.filter_metrics.snapshot(),
            children: vec![mark],
        }
    }
}
