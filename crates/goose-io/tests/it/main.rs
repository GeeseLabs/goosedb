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

mod arrow_ffi_io;
mod checked_table_io;
mod common;
mod dataset_layout_io;
mod disk_spill;
mod dst_iceberg;
mod etl_hardening;
mod format_edge_cases;
mod format_spi;
mod generic_cas_sink;
mod goose_format_edge_cases;
mod grant_policy;
mod iceberg_alter;
mod iceberg_cas_summary;
mod iceberg_clone_and_refs;
mod iceberg_compaction;
mod iceberg_diff;
mod iceberg_dml;
mod iceberg_dml_staging;
mod iceberg_interop;
mod iceberg_occ_rebase;
mod iceberg_ownership;
mod iceberg_rest;
mod iceberg_s3_cas;
mod iceberg_storage_regressions;
mod io_memory_regressions;
mod maintain_guard;
// This suite drives the simulated object store, which only `test-utils` builds export.
#[cfg(feature = "test-utils")]
mod object_store_io;
mod object_tiered_spill;
mod parquet_and_encoder_scan;
mod parquet_delete_range_skip;
mod parquet_hardening;
mod remote_storage;
mod scale_components;
mod storage_audit_regressions;
mod storage_fastpath;
mod storage_lifecycle_hardening;
mod storage_matrix_hardening;
mod unversioned_http_cache;
