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

//! Control-plane configuration, explain/execution response DTOs, and reload summaries.

use std::path::PathBuf;

use goose_io::ParquetEncodeReport;
use goose_ir::Schema;
use goose_lakehouse::SinkCommitSummary;
use goose_vector::RowVector;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

use crate::ControlError;
use crate::FieldDto;
use crate::ProfileNodeDto;
use crate::RboTraceDto;
use crate::ResultCacheConfig;
use crate::RoutingMode;
use crate::cluster::DEFAULT_SCALE_OUT_THRESHOLD_BYTES;

/// Optional initial focus target advertised by `goose ui [PATH]` so the embedded Web Console
/// opens directly on the target file, directory, or catalog.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UiFocusTarget {
    /// Short display label (for example `sales.parquet` or `data_dir`).
    pub label: String,
    /// Optional catalog name whose tables should be focused (for example `local` or `main`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catalog: Option<String>,
    /// Optional table or view name to highlight in the catalog sidebar.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
    /// Optional SQL query to prefill in SQL Studio (for example `SELECT * FROM ... LIMIT 100;`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sql: Option<String>,
}

#[derive(Clone)]
pub struct ControlPlaneConfig {
    pub allow_local_paths: bool,
    pub allowed_local_roots: Vec<PathBuf>,
    pub location_grants: Vec<goose_io::policy::LocationGrant>,
    pub cors_allow_origins: Vec<String>,
    pub mode: String,
    /// Host explicitly advertised to direct workers for shared query scan budgets.
    pub coordinator_advertise_host: Option<String>,
    pub scale_out_threshold_bytes: u64,
    pub num_threads: usize,
    pub max_history: usize,
    pub warehouse_dir: Option<PathBuf>,
    /// Optional unified warehouse location URI (`./lake`, `file:///...`, `s3://bucket/lake`,
    /// `gs://...`, `az://...`) used for unqualified `CREATE TABLE` / `CTAS` targets.
    pub warehouse_location: Option<String>,
    /// Default scoped storage credentials used for remote object-storage sinks, discovery, and
    /// compaction when a table does not carry its own vended grants.
    pub default_storage_credentials: goose_io::credentials::StorageCredentials,
    /// Local coordinator memory ceiling. Each remote worker has an independent budget.
    pub memory_limit_bytes: Option<usize>,
    /// Distributed shuffle transfer strategy (`Auto` / `DirectTcp` / `ObjectStore`).
    pub shuffle_mode: goose_exec::ShuffleMode,
    /// Inter-worker TCP shuffle wire compression policy (`Auto` / `Always` / `Never`).
    pub shuffle_wire_compression: goose_exec::ShuffleWireCompression,
    /// Optional explicit remote object-store shuffle root URI (e.g. `s3://bucket/shuffle`).
    /// Required when object-store shuffle is used; never implicitly derived from
    /// `warehouse_location`.
    pub shuffle_uri: Option<String>,
    /// Optional operator-only storage credentials used exclusively for distributed object-store
    /// shuffle. Never exposed to user SQL sessions or catalog mounts.
    pub shuffle_credentials: Option<goose_io::credentials::StorageCredentials>,
    pub state_credentials: Option<goose_io::credentials::StorageCredentials>,
    /// Optional explicit local spill directory (`<scratch_dir>/spill`) enabling external operator
    /// spill (`Sort`, `HashAgg`, `HashJoin`). `None` by default (100% zero-disk).
    pub spill_dir: Option<PathBuf>,
    /// Optional remote object-store spill root URI (e.g. `s3://bucket/_goose_spill`) enabling
    /// tiered or diskless remote operator spill.
    pub remote_spill_uri: Option<String>,
    /// Optional slow-query logging threshold in milliseconds. Completed queries whose wall time
    /// meets or exceeds this threshold emit a structured warning and increment
    /// `goose_slow_queries_total`.
    pub slow_query_threshold_ms: Option<u64>,
    /// Bounded memory result cache for deterministic read-only queries.
    pub result_cache: ResultCacheConfig,
    /// Port of the PostgreSQL protocol listener, which binds the HTTP listener's address.
    /// Port 0 selects a free port and `None` disables the listener.
    pub pg_port: Option<u16>,
    /// Optional initial focus target advertised to the embedded Web Console (`goose ui [PATH]`).
    pub ui_focus: Option<UiFocusTarget>,
}

impl std::fmt::Debug for ControlPlaneConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ControlPlaneConfig")
            .field("mode", &self.mode)
            .field("allow_local_paths", &self.allow_local_paths)
            .field(
                "warehouse_location",
                &self.warehouse_location.as_deref().map(goose_io::redact_uri),
            )
            .field("num_threads", &self.num_threads)
            .field("memory_limit_bytes", &self.memory_limit_bytes)
            .field("shuffle_mode", &self.shuffle_mode)
            .field("shuffle_wire_compression", &self.shuffle_wire_compression)
            .field(
                "shuffle_uri",
                &self.shuffle_uri.as_deref().map(goose_io::redact_uri),
            )
            .field(
                "remote_spill_uri",
                &self.remote_spill_uri.as_deref().map(goose_io::redact_uri),
            )
            .field("slow_query_threshold_ms", &self.slow_query_threshold_ms)
            .finish_non_exhaustive()
    }
}

impl ControlPlaneConfig {
    /// Builds default configuration sized against an explicit [`goose_ir::GlobalContext`].
    pub fn for_host(host: &goose_ir::GlobalContext) -> Self {
        Self {
            num_threads: host.available_parallelism(),
            ..Self::default()
        }
    }

    /// Returns the local and remote spill targets configured on this control plane.
    pub fn spill_targets(&self) -> goose_ir::SpillTargets {
        goose_ir::SpillTargets::new(self.spill_dir.clone(), self.remote_spill_uri.clone())
    }
}

impl Default for ControlPlaneConfig {
    fn default() -> Self {
        Self {
            allow_local_paths: false,
            allowed_local_roots: Vec::new(),
            location_grants: Vec::new(),
            cors_allow_origins: Vec::new(),
            mode: "serve".into(),
            coordinator_advertise_host: None,
            scale_out_threshold_bytes: DEFAULT_SCALE_OUT_THRESHOLD_BYTES,
            num_threads: 0,
            max_history: 200,
            warehouse_dir: None,
            warehouse_location: None,
            default_storage_credentials: Default::default(),
            memory_limit_bytes: None,
            shuffle_mode: goose_exec::ShuffleMode::Auto,
            shuffle_wire_compression: goose_exec::ShuffleWireCompression::Auto,
            shuffle_uri: None,
            shuffle_credentials: None,
            state_credentials: None,
            spill_dir: None,
            remote_spill_uri: None,
            slow_query_threshold_ms: None,
            result_cache: ResultCacheConfig::default(),
            pg_port: None,
            ui_focus: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExplainResponse {
    pub logical_plan: String,
    pub optimized_plan: String,
    pub physical_plan: String,
    pub rbo_trace: Vec<RboTraceDto>,
    pub estimated_scan_bytes: u64,
    pub recommended_routing: RoutingMode,
}

#[derive(Debug, Clone)]
pub struct QueryExecutionResponse {
    // Executed statements supply bound inputs, including an empty list for constants
    // and catalog listings. Responses reconstructed from job history may omit them.
    pub(crate) referenced_tables: Option<Vec<String>>,
    pub(crate) committed: bool,
    pub query_id: String,
    pub routing_mode: RoutingMode,
    pub wall_ms: f64,
    pub schema: Schema,
    pub batches: Vec<RowVector>,
    pub columns: Vec<FieldDto>,
    pub rows: Vec<Vec<Value>>,
    pub total_rows: usize,
    pub truncated: bool,
    pub bytes_scanned: u64,
    pub spilled_bytes: u64,
    pub pruned_row_groups: u64,
    pub pruned_files: u64,
    pub file_counts_incomplete: bool,
    /// Whether the rows came from the coordinator result cache without a scan.
    pub result_cache_hit: bool,
    pub logical_plan: String,
    pub optimized_plan: String,
    pub physical_plan: String,
    pub rbo_trace: Vec<RboTraceDto>,
    pub profile: Option<ProfileNodeDto>,
    pub sink_summary: Option<SinkCommitSummary>,
    pub explain_text: Option<String>,
}

impl QueryExecutionResponse {
    pub(crate) fn empty(query_id: &str, routing_mode: RoutingMode, wall_ms: f64) -> Self {
        Self {
            referenced_tables: None,
            committed: false,
            query_id: query_id.into(),
            routing_mode,
            wall_ms,
            schema: Schema::empty(),
            batches: vec![],
            columns: vec![],
            rows: vec![],
            total_rows: 0,
            truncated: false,
            bytes_scanned: 0,
            spilled_bytes: 0,
            pruned_row_groups: 0,
            pruned_files: 0,
            file_counts_incomplete: false,
            result_cache_hit: false,
            logical_plan: String::new(),
            optimized_plan: String::new(),
            physical_plan: String::new(),
            rbo_trace: vec![],
            profile: None,
            sink_summary: None,
            explain_text: None,
        }
    }

    /// Returns a consolidated white-box `ParquetEncodeReport` across all written sink shards.
    pub fn aggregated_encode_report(&self) -> Option<ParquetEncodeReport> {
        self.sink_summary
            .as_ref()?
            .aggregated_encode_report(self.wall_ms)
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ReloadSummary {
    pub reloaded: bool,
    pub mounts: usize,
    pub static_tokens: usize,
    pub cluster_tokens: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub restart_required_fields: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

/// Receives the exact remote snapshot under the reload lock. Local loaders resolve their own paths.
pub type WorkspaceReloader =
    dyn Fn(Option<&str>) -> exn::Result<ReloadSummary, ControlError> + Send + Sync;
pub type Reloader = dyn Fn() -> exn::Result<ReloadSummary, ControlError> + Send + Sync;

/// A configuration reload resolves a new source. Polls and edits supply the
/// exact snapshot of the current source, even after a rejected config change.
pub type ServerReloader = dyn Fn(
        Option<(&std::sync::Arc<dyn crate::WorkspaceSource>, &str)>,
    ) -> exn::Result<(ReloadSummary, Option<crate::WorkspaceSourceDocument>), ControlError>
    + Send
    + Sync;

#[cfg(feature = "test-utils")]
impl QueryExecutionResponse {
    /// Returns whether the executed statement committed a durable storage or catalog mutation.
    pub fn committed_for_test(&self) -> bool {
        self.committed
    }
}
