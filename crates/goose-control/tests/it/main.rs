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

mod aqe_e2e;
mod aqe_study;
mod authn_authz_e2e;
mod catalog_free_workers_e2e;
mod catalog_lifecycle;
mod catalog_refresh;
mod common;
mod console_e2e;
mod control_plane_e2e;
mod control_plane_regressions;
mod distributed_faults;
mod external_spill_e2e;
mod format_spi_e2e;
mod gateway_drain_and_s2z_e2e;
mod http_authz_matrix_e2e;
mod http_control_plane_contract;
mod iceberg_compaction_e2e;
mod iceberg_ddl_e2e;
mod iceberg_rest_writes_e2e;
mod iceberg_s3_e2e;
mod jobs_cache_hardening;
mod jobs_http;
mod open_data_lakehouse_e2e;
mod pgwire_e2e;
mod pool_routing_e2e;
mod profile_v1;
mod protocol_contracts_e2e;
mod rc1_security_hardening;
mod remote_s3_iceberg_e2e;
mod result_cache_e2e;
mod sample_e2e;
mod small_join_routing_e2e;
mod source_refresh_e2e;
mod stability_and_observability;
mod variant_control_e2e;
mod worker_and_provisioners_e2e;
mod zero_catalog_e2e;

#[path = "../../../goose-dataframe/tests/it/parquet_fixture.rs"]
mod parquet_fixture;

fn fixture_output(
    ctx: &goose_dataframe::SessionContext,
    sql: &str,
) -> exn::Result<goose_dataframe::internal::SqlOutput, goose_dataframe::DataFrameError> {
    ctx.fork().execute_etl_sql(sql)
}

#[path = "../../../goose-dataframe/tests/it/worker_fixture.rs"]
mod worker_fixture;
