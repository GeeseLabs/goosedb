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

//! Narrow entry points for replaying prepared batches in the operator benchmarks.

use std::sync::Arc;

use goose_ir::Expr;
use goose_ir::Schema;
use goose_vector::RowVector;

use super::DriverAggState;
use super::HashAggExec;
use super::HashAggMode;
pub use super::exec::Aggregation;
use crate::MemoryPool;
use crate::MemoryReservation;
use crate::OperatorMetrics;

pub struct Driver {
    state: DriverAggState,
    budget: Option<MemoryReservation>,
}

impl Aggregation {
    pub fn new(
        keys: Vec<Expr>,
        aggregates: &[Expr],
        input: &Schema,
        output: Arc<Schema>,
        drivers: usize,
        pool: Option<Arc<MemoryPool>>,
    ) -> Self {
        let (mode, partitions) = if drivers == 1 {
            (HashAggMode::Single, 1)
        } else {
            (HashAggMode::Partial, 64)
        };
        let mut exec = HashAggExec::new(
            keys,
            aggregates,
            input,
            mode,
            output,
            partitions,
            OperatorMetrics::new_arc(),
        )
        .unwrap()
        .with_memory_pool(pool.as_ref());
        if drivers > 1 {
            exec.enable_shared_partitions(input, drivers, None, false);
        }
        Self { exec, pool }
    }

    pub fn driver(&self) -> Driver {
        Driver {
            state: self.exec.new_driver_state(),
            budget: self
                .pool
                .as_ref()
                .map(|pool| MemoryReservation::new(Some(pool.clone()), "benchmark")),
        }
    }

    pub fn ingest(&self, driver: &mut Driver, batch: &RowVector) {
        self.exec
            .ingest_driver_batch(&mut driver.state, batch, driver.budget.as_mut())
            .unwrap();
        if let Some(budget) = &mut driver.budget {
            driver.state.charge_to(budget).unwrap();
        }
    }

    pub fn finalize(&self, drivers: Vec<Driver>, batch_size: usize) -> Vec<RowVector> {
        let count = drivers.len();
        // Hold each reservation until the corresponding state has been merged.
        let (states, budgets): (Vec<_>, Vec<_>) =
            drivers.into_iter().map(|d| (d.state, d.budget)).unzip();
        let rows = self
            .exec
            .finalize_parallel(states, count, batch_size)
            .unwrap();
        drop(budgets);
        rows
    }

    pub fn note(&self) -> Option<String> {
        self.exec.radix_finalize_note()
    }
}

impl Driver {
    pub fn finish_ingest(&mut self) {
        if let Some(budget) = &mut self.budget {
            self.state.finish_ingest(budget).unwrap();
        }
    }
}
