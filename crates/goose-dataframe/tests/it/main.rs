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
mod arrow_c_ffi;
mod context;
mod cooperative_scan;
mod database;
mod ddl;
mod distributed_exchange;
mod external_spill;
mod ffi;
mod format_spi;
mod iceberg_cas_sql;
mod iceberg_diff_sql;
mod iceberg_metadata_tables;
mod iceberg_time_travel;
mod internals;
pub(crate) mod prelude {
    pub use goose_dataframe::internal::*;
    pub use goose_dataframe::*;
    pub use goose_exec::ExecutionConfig;
    pub use goose_io::ArrowArray;
    pub use goose_io::ArrowArrayStream;
    pub use goose_io::ArrowSchema;
    pub use goose_io::credentials::StorageCredentials;
    pub use goose_ir::Schema;
    pub use goose_ir::SinkFormat;
    pub use goose_vector::RowVector;
}
#[path = "../../../goose-test-utils/src/sql_fixture.rs"]
pub mod sql_fixture;
#[path = "../../../goose-test-utils/src/test_dir.rs"]
mod test_dir;

mod parquet_extrema;
mod parquet_fixture;
mod runtime;
mod sample_load;
mod session_metadata;

pub(crate) trait WorkspaceTestExt {
    fn edit_workspace(&mut self, text: &str) -> exn::Result<(), goose_dataframe::DataFrameError>;
    fn edit_restricted_workspace(
        &mut self,
        text: &str,
    ) -> exn::Result<(), goose_dataframe::DataFrameError>;
}

impl WorkspaceTestExt for goose_dataframe::SessionContext {
    fn edit_workspace(&mut self, text: &str) -> exn::Result<(), goose_dataframe::DataFrameError> {
        self.apply_workspace_text(text, goose_io::workspace::TrustPosture::TrustedHost)
    }

    fn edit_restricted_workspace(
        &mut self,
        text: &str,
    ) -> exn::Result<(), goose_dataframe::DataFrameError> {
        self.apply_workspace_text(text, goose_io::workspace::TrustPosture::RemoteUntrusted)
    }
}

fn fixture_output(
    ctx: &goose_dataframe::SessionContext,
    sql: &str,
) -> exn::Result<goose_dataframe::internal::SqlOutput, goose_dataframe::DataFrameError> {
    sql_fixture::SqlFixture::fixture_output(ctx, sql)
}

mod worker_fixture;
mod workspace;
mod zero_io_planning;
