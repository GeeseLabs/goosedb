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

#[cfg(all(
    target_os = "linux",
    target_env = "gnu",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod allocator;
mod approx_quantile;
mod arithmetic_equijoin;
mod arrow_c_ffi;
mod binder_and_typed_params;
mod cas_catalog_governance;
mod context;
mod cooperative_scan;
mod cross_join_fanout;
mod database;
mod dataframe_exec_regressions;
mod dataframe_io_regressions;
mod ddl;
mod distributed_exchange;
mod external_dataset_interop;
mod external_spill;
mod ffi;
mod format_spi;
mod generate_series_sum;
mod iceberg_cas_sql;
mod iceberg_diff_sql;
mod iceberg_evolution_clone_expiry;
mod iceberg_lineage_fastpath;
mod iceberg_metadata_tables;
mod iceberg_sql_occ;
mod iceberg_time_travel;
mod iceberg_v3_lifecycle_oracle;
mod internals;
mod layer7_regressions;
pub(crate) mod prelude {
    pub use goose_dataframe::internal::*;
    pub use goose_dataframe::*;
    pub use goose_exec::ExecutionConfig;
    pub use goose_io::credentials::StorageCredentials;
    pub use goose_session::*;
}
pub use goose_dataframe::sql_fixture;
pub use goose_test_kit::fixtures as test_dir;

mod optimizer_exec_regressions;
mod parquet_extrema;
mod parquet_fixture;
mod product_api_contracts;
mod runtime;
mod sample_load;
mod session_hardening;
mod session_metadata;
mod single_scan_window;
mod storage_pruning_dv_differential;
mod subquery_spill_and_rf;
mod tight_memory_fast_paths;
mod ungrouped_count_distinct;
mod wide_schema_and_optimizer_cliffs;
mod window_prefix_scan;

pub(crate) trait WorkspaceTestExt {
    fn edit_workspace(&mut self, text: &str) -> exn::Result<(), goose_dataframe::DataFrameError>;
    fn edit_restricted_workspace(
        &mut self,
        text: &str,
    ) -> exn::Result<(), goose_dataframe::DataFrameError>;
}

impl WorkspaceTestExt for goose_session::SessionContext {
    fn edit_workspace(&mut self, text: &str) -> exn::Result<(), goose_dataframe::DataFrameError> {
        self.apply_workspace_text(text, goose_lakehouse::workspace::TrustPosture::TrustedHost)
    }

    fn edit_restricted_workspace(
        &mut self,
        text: &str,
    ) -> exn::Result<(), goose_dataframe::DataFrameError> {
        self.apply_workspace_text(
            text,
            goose_lakehouse::workspace::TrustPosture::RemoteUntrusted,
        )
    }
}

fn fixture_output(
    ctx: &goose_session::SessionContext,
    sql: &str,
) -> exn::Result<goose_session::SqlOutput, goose_dataframe::DataFrameError> {
    sql_fixture::SqlFixture::fixture_output(ctx, sql)
}

fn query_rows(ctx: &goose_session::SessionContext, sql: &str) -> Vec<Vec<goose_ir::ScalarValue>> {
    let (batches, _) = parquet_fixture::run_sql_with_profile(ctx, sql)
        .unwrap_or_else(|err| panic!("{sql}: {err}"));
    parquet_fixture::collect_rows(&batches)
}

mod worker_fixture;
mod workspace;
mod zero_io_planning;
