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

//! Differential row-by-row reference oracle, `.slt` SQL logic test runner, deterministic
//! TPC-H dataset fixtures for verifying SQL and execution parity, and single-seed
//! deterministic simulation scenarios (`goose-dst`).

pub mod data_gen;
pub mod dst;
pub mod error;
pub mod fault;
pub mod fixtures;
pub mod fuzz;
pub mod meta_fuzz;
pub mod oracle;
pub mod slt;

pub use comparison::Comparison;
pub use comparison::QueryOutcome;
pub use comparison::REFINEMENT_ERROR_QUERIES;
pub use comparison::ResultPolicy;
pub use comparison::check_refines;
pub use data_gen::TpchPaths;
pub use data_gen::lineitem_schema;
pub use data_gen::register_tpch_memory;
pub use data_gen::write_tpch_parquet_and_iceberg;
pub use error::TestUtilError;
#[cfg(feature = "test-utils")]
pub use fault::FailAfterNBytes;
pub use fault::TruncatingReader;
#[cfg(feature = "test-utils")]
pub use fault::tight_memory_pool;
pub use fixtures::TestDir;
pub use fixtures::compute_result_checksum;
pub use fixtures::new_test_session;
#[cfg(feature = "test-utils")]
pub use goose_dataframe::sql_fixture;
pub use goose_test_kit::comparison;
pub use meta_fuzz::FuzzFailure;
pub use meta_fuzz::MetaFuzzHarness;
pub use meta_fuzz::SlopeStats;
pub use oracle::eval_oracle;
pub use oracle::eval_oracle_expr;
pub use slt::run_slt_str;

/// Internal oracle, SLT, and fuzz helpers exposed for unit tests.
#[cfg(feature = "test-utils")]
pub mod test_utils;

#[cfg(feature = "test-utils")]
pub trait FixtureOutcomeExt {
    fn execute_outcome(&self) -> QueryOutcome;
}

#[cfg(feature = "test-utils")]
impl FixtureOutcomeExt for sql_fixture::FixtureQuery<'_> {
    fn execute_outcome(&self) -> QueryOutcome {
        let batches = self.collect().map_err(|e| (e.code, format!("{e:?}")))?;
        Ok(
            fixtures::concat_batches_to_rows(std::sync::Arc::new(self.schema()), &batches)
                .expect("batches match fixture query schema"),
        )
    }
}
