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

pub mod comparison;
pub mod data_gen;
pub mod dst;
pub mod error;
pub mod fault;
pub mod fixtures;
pub mod fuzz;
pub mod oracle;
pub mod slt;
pub mod sql_fixture;
mod test_dir;

pub use comparison::Comparison;
pub use comparison::ResultPolicy;
pub use data_gen::TpchPaths;
pub use data_gen::customer_schema;
pub use data_gen::generate_customer_batches;
pub use data_gen::generate_lineitem_batches;
pub use data_gen::generate_orders_batches;
pub use data_gen::lineitem_schema;
pub use data_gen::orders_schema;
pub use data_gen::register_tpch_memory;
pub use data_gen::write_tpch_parquet_and_iceberg;
pub use error::TestUtilError;
pub use fault::FailAfterNBytes;
pub use fault::ReadFault;
pub use fault::TruncatingReader;
pub use fault::tight_memory_pool;
pub use oracle::eval_oracle;
pub use oracle::eval_oracle_expr;
pub use slt::run_slt_file;
pub use slt::run_slt_str;

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod test_utils;
