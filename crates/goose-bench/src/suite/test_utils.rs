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

use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_test_utils::comparison::Comparison;
use goose_vector::RowVector;

use crate::BenchError;
use crate::suite::FloatTolerance;
use crate::suite::WorkloadDef;
pub use crate::suite::blindspot::blindspot_workloads;
use crate::suite::signature::ResultSignature;
use crate::suite::signature::compute_result_signature;

pub fn validate_tolerances(
    workloads: &[WorkloadDef<'_>],
    tolerances: &[FloatTolerance<'_>],
) -> exn::Result<(), BenchError> {
    crate::suite::workloads::validate_tolerances(workloads, tolerances)
}

pub fn bounded_columns(
    workload: &str,
    schema: &Schema,
    tolerance: Option<&FloatTolerance<'_>>,
) -> exn::Result<Vec<bool>, BenchError> {
    crate::suite::workloads::bounded_columns(workload, schema, tolerance)
}

pub struct Signature(ResultSignature);

impl Signature {
    pub fn new(plan: &LogicalPlan, batch: &RowVector, bounded: &[bool]) -> Self {
        Self(compute_result_signature(
            plan,
            &batch.schema,
            std::slice::from_ref(batch),
            bounded,
        ))
    }

    pub fn checksum(&self) -> u64 {
        self.0.checksum
    }

    pub fn exact_checksum(&self) -> u64 {
        self.0.exact_checksum
    }

    pub fn has_no_float_cells(&self) -> bool {
        self.0.float_cells.is_none()
    }

    pub fn agrees(&self, other: &Self, comparison: Option<Comparison>) -> bool {
        self.0.agrees(&other.0, comparison)
    }
}
