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

mod catalog;
pub mod clone;
pub mod compact;
pub mod deletion_vector;
pub(crate) mod dml;
pub(crate) mod health;
pub mod manifest;
pub mod metadata;
pub(crate) mod metadata_tables;
pub(crate) mod nested_parquet;
pub mod ownership;
pub(crate) mod partition;
pub(crate) mod reader;
pub mod rest_client;
pub mod rest_table;
pub mod s3_cas_catalog;
pub(crate) mod stored_type;
pub mod writer;

pub use catalog::CatalogTableTarget;
pub use clone::IcebergCloneReport;
pub use clone::IcebergCloneRequest;
pub use clone::clone_iceberg_table;
pub use compact::CompactionGroupOutcome;
pub use compact::CompactionGroupPlan;
pub use compact::CompactionGroupTask;
pub use compact::CompactionStagedOutput;
pub use compact::DEFAULT_COMPACT_MANIFEST_BYTES;
pub use compact::DEFAULT_COMPACT_TARGET_FILE_BYTES;
pub use compact::DataCompactionConfig;
pub use compact::DataCompactionPlan;
pub use compact::DataCompactionReport;
pub use compact::ExpireSnapshotsReport;
pub use compact::OrphanFilesReport;
pub use compact::RewriteManifestsReport;
pub use compact::cleanup_aborted_remote_compaction;
pub use compact::commit_data_compaction;
pub use compact::commit_data_compaction_catalog;
pub use compact::commit_data_compaction_location;
pub use compact::decode_compaction_outcome_json;
pub use compact::decode_compaction_task_json;
pub use compact::encode_compaction_outcome_json;
pub use compact::encode_compaction_task_json;
pub use compact::execute_compaction_group;
pub use compact::execute_compaction_group_location;
pub use compact::expire_snapshots;
pub use compact::expire_snapshots_catalog;
pub use compact::expire_snapshots_location;
pub use compact::orphan_cutoff_ms;
pub use compact::plan_data_compaction;
pub use compact::plan_data_compaction_catalog;
pub use compact::plan_data_compaction_location;
pub use compact::remote_compaction_staging_dir;
pub use compact::remove_orphan_files;
pub use compact::remove_orphan_files_catalog;
pub use compact::remove_orphan_files_location;
pub use compact::rewrite_manifests;
pub use compact::rewrite_manifests_catalog;
pub use compact::rewrite_manifests_location;
pub use deletion_vector::WrittenDeletionVector;
pub use deletion_vector::decode_deletion_vector_v1;
pub use deletion_vector::decode_deletion_vector_v1_for_host;
pub use deletion_vector::encode_deletion_vector_v1;
pub use deletion_vector::encode_puffin_deletion_vectors_to_bytes;
pub use deletion_vector::read_puffin_deletion_vector;
pub use deletion_vector::write_puffin_deletion_vectors;
pub use dml::DmlConflictPolicy;
pub use dml::DmlStagingMetadata;
pub use dml::IcebergDmlPolicy;
pub use dml::IcebergDmlReport;
pub use dml::IcebergDmlRequest;
pub use dml::StagedDmlFiles;
pub use dml::StagedDmlGuard;
pub use dml::commit_iceberg_dml_catalog;
pub use dml::commit_iceberg_dml_location;
pub use dml::is_retryable_physical_replace_conflict;
pub use dml::stage_dml_batches_to_parquet;
pub use dml::stage_dml_batches_with_row_ids;
// Share the catalog's view request and metadata types with SQL execution.
pub use goose_iceberg_catalog::CreateViewRequest;
pub use goose_iceberg_catalog::ReplaceViewRequest;
pub use goose_iceberg_spec::ViewMetadata;
pub use goose_iceberg_spec::ViewRepresentation;
pub use metadata::IcebergRefKind;
pub use metadata::IcebergSnapshot;
pub use metadata::IcebergSnapshotSelector;
pub use metadata::IcebergTableMetadata;
pub use metadata_tables::IcebergMetadataTable;
pub use nested_parquet::ParquetWriterIcebergExt;
pub use reader::IcebergTableSource;
pub use reader::diff::DIFF_COL_FILE;
pub use reader::diff::DIFF_COL_POS;
pub use reader::diff::DIFF_COL_WEIGHT;
pub use reader::diff::IcebergDiffTableSource;
pub use writer::BatchTableWriteOptions;
pub use writer::DEFAULT_ICEBERG_FORMAT_VERSION;
pub use writer::IcebergCommitMode;
pub use writer::IcebergCommitResult;
pub use writer::IcebergStagedFile;
pub use writer::IcebergTableWriter;
pub use writer::PartitionConfig;
pub use writer::PartitionTransform;
