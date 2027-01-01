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

//! Job request envelopes, result modes, job records, progress DTOs, and store/runtime options.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

use crate::ControlError;
use crate::FieldDto;
use crate::ProfileNodeDto;
use crate::QueryExecutionResponse;
use crate::RboTraceDto;
use crate::RoutingMode;
use crate::history::now_epoch_ms_for_host;
use crate::jobs::auth::AuthState;
use crate::jobs::auth::Authenticator;
use crate::jobs::auth::BearerToken;
use crate::jobs::auth::ClusterTokens;
use crate::jobs::params::deserialize_params;

pub const CHUNK_ROWS: usize = 65_536;
pub const DEFAULT_MAX_INPUT_ROWS: usize = 1_000_000;
pub const DEFAULT_MAX_INPUT_BYTES: usize = 128 * 1024 * 1024;
const DEFAULT_MEMORY_PER_CONCURRENT_JOB_BYTES: usize = 512 << 20;

/// Default inline input limit for `host`, capped at one eighth of memory with a 16 MiB floor.
pub fn default_max_input_bytes_for_host(host: &goose_ir::GlobalContext) -> usize {
    host.memory_capacity_bytes()
        .map(|bytes| (bytes / 8).clamp(16 << 20, DEFAULT_MAX_INPUT_BYTES))
        .unwrap_or(DEFAULT_MAX_INPUT_BYTES)
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum JobState {
    Queued,
    Running,
    Succeeded,
    Failed,
    Cancelled,
}

impl JobState {
    pub fn terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Cancelled)
    }
}

/// Validated `result_mode` parsed once from `JobRequest::result_mode`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ResultMode {
    Auto,
    SpillParquet,
    Stream,
    StreamArrow,
}

impl ResultMode {
    pub(crate) fn parse(raw: Option<&str>) -> exn::Result<Self, ControlError> {
        match raw {
            None | Some("auto") => Ok(Self::Auto),
            Some("spill_parquet") => Ok(Self::SpillParquet),
            Some("stream") => Ok(Self::Stream),
            Some("stream_arrow") => Ok(Self::StreamArrow),
            Some(_) => Err(exn::Exn::new(ControlError::invalid_request(
                "Invalid result_mode",
            ))),
        }
    }

    pub(crate) fn is_stream(self) -> bool {
        matches!(self, Self::Stream | Self::StreamArrow)
    }

    pub(crate) fn is_spill_parquet(self) -> bool {
        self == Self::SpillParquet
    }

    pub(crate) fn stream_single_statement_error(self) -> &'static str {
        match self {
            Self::StreamArrow => "stream_arrow requires a single read-only statement",
            _ => "stream result_mode requires a single read-only statement",
        }
    }
}

pub(crate) fn is_stream_result_mode(mode: Option<&str>) -> bool {
    ResultMode::parse(mode).is_ok_and(ResultMode::is_stream)
}

pub(crate) fn normalize_result_mode(mode: Option<&str>) -> Option<&str> {
    match mode {
        Some("stream_arrow") => Some("stream"),
        other => other,
    }
}

/// Stateful `(catalog, schema)` selection propagated across requests on a stateful session.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct SessionNamespace {
    pub(crate) catalog: Option<String>,
    pub(crate) schema: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(try_from = "JobEnvelope")]
pub struct JobRequest {
    pub write_origin: goose_ir::WriteOriginWire,
    pub tenant: goose_ir::TenantTag,
    pub sql: String,
    pub params: BTreeMap<String, Value>,
    pub idempotency_key: Option<String>,
    pub workspace: Option<goose_lakehouse::workspace::WorkspaceSpec>,
    pub wait_ms: Option<u64>,
    pub limits: JobLimits,
    pub result_mode: Option<String>,
    pub stage_execution_mode: Option<goose_ir::StageExecutionMode>,
    /// Optional upstream materialized job results bound as read-only input tables (`alias ->
    /// job_id`).
    pub inputs: BTreeMap<String, String>,
    pub read_only: bool,
    /// Ephemeral UI/internal read-only helper job: hidden from default `GET /api/v1/jobs`
    /// listings and stored in an isolated result cache partition so it never evicts parent user
    /// jobs or results.
    pub ephemeral: bool,
    /// Monotonic session sandbox inherited from stateful transports (e.g. PGWire).
    #[serde(skip)]
    pub(crate) sandbox: goose_session::context::SessionSandbox,
    /// Optional out-slot receiving the overlay session's monotonic sandbox after execution.
    #[serde(skip)]
    pub(crate) sandbox_out: Option<Arc<parking_lot::Mutex<goose_session::context::SessionSandbox>>>,
    /// Stateful session `(catalog, schema)` inherited from PGWire (`USE` / `SET search_path`).
    #[serde(skip)]
    pub(crate) session_namespace: Option<SessionNamespace>,
    /// Optional out-slot receiving the overlay session's `(catalog, schema)` after execution.
    #[serde(skip)]
    pub(crate) session_namespace_out: Option<Arc<parking_lot::Mutex<SessionNamespace>>>,
    /// Stateful session user inherited from stateful transports (e.g. PGWire startup `user`).
    #[serde(skip)]
    pub(crate) session_user: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum QueryInclude {
    Plan,
    Profile,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct SubmissionOptions {
    pub dry_run: bool,
    pub max_rows: Option<usize>,
    pub include: Vec<QueryInclude>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct JobEnvelope {
    #[serde(default, with = "goose_lakehouse::governance::WriteOriginDef")]
    write_origin: goose_ir::WriteOriginWire,
    sql: String,
    #[serde(default)]
    dry_run: bool,
    #[serde(default, deserialize_with = "deserialize_params")]
    params: BTreeMap<String, Value>,
    idempotency_key: Option<String>,
    workspace: Option<Box<serde_json::value::RawValue>>,
    wait_ms: Option<u64>,
    max_rows: Option<usize>,
    #[serde(default)]
    include: Vec<QueryInclude>,
    #[serde(default)]
    limits: JobLimits,
    result_mode: Option<String>,
    #[serde(default, deserialize_with = "stage_execution_mode")]
    stage_execution_mode: Option<goose_ir::StageExecutionMode>,
    /// Optional upstream materialized job results bound as read-only input tables (`alias ->
    /// job_id`).
    #[serde(default)]
    inputs: BTreeMap<String, String>,
    #[serde(default)]
    read_only: bool,
    #[serde(default)]
    ephemeral: bool,
}

impl JobEnvelope {
    pub(crate) fn into_request(self) -> exn::Result<(JobRequest, SubmissionOptions), ControlError> {
        let options = SubmissionOptions {
            dry_run: self.dry_run,
            max_rows: self.max_rows,
            include: self.include,
        };
        let req = JobRequest {
            sql: self.sql,
            write_origin: self.write_origin,
            params: self.params,
            idempotency_key: self.idempotency_key,
            wait_ms: self.wait_ms,
            limits: self.limits,
            result_mode: self.result_mode,
            stage_execution_mode: self.stage_execution_mode,
            inputs: self.inputs,
            read_only: self.read_only,
            ephemeral: self.ephemeral,
            ..Default::default()
        }
        .with_remote_workspace(self.workspace)?;
        Ok((req, options))
    }
}

impl TryFrom<JobEnvelope> for JobRequest {
    type Error = exn::Exn<ControlError>;
    fn try_from(wire: JobEnvelope) -> Result<Self, Self::Error> {
        wire.into_request().map(|(req, _)| req)
    }
}

pub(crate) fn parse_remote_workspace(
    raw: &serde_json::value::RawValue,
) -> exn::Result<goose_lakehouse::workspace::WorkspaceSpec, ControlError> {
    use goose_lakehouse::workspace::TrustPosture;
    use goose_lakehouse::workspace::WorkspaceFormat;
    use goose_lakehouse::workspace::parse_str;
    // Decode the original JSON so repeated keys are not silently overwritten.
    let spec = if let Ok(text) = serde_json::from_str::<String>(raw.get()) {
        parse_str(&text, WorkspaceFormat::sniff(&text))
    } else {
        parse_str(raw.get(), WorkspaceFormat::Json)
    }
    .map_err(ControlError::from_io)?;
    if !spec.include.is_empty() || !spec.profiles.is_empty() {
        exn::bail!(ControlError::access_denied(
            "Remote workspaces require resolved includes and profiles"
        ));
    }
    spec.validate_resources(TrustPosture::RemoteUntrusted)
        .map_err(ControlError::from_io)?;
    Ok(spec)
}

fn stage_execution_mode<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<goose_ir::StageExecutionMode>, D::Error> {
    Option::<String>::deserialize(deserializer)?
        .map(|s| s.parse().map_err(serde::de::Error::custom))
        .transpose()
}

impl JobRequest {
    pub(crate) fn storage_key(&self, subject: &str, ordinal: usize) -> Option<String> {
        let key = self.idempotency_key.as_deref().filter(|k| !k.is_empty())?;
        let mut hash = blake3::Hasher::new_derive_key("goose.job.statement.v1");
        for part in [self.tenant.id(), subject, key] {
            hash.update(&(part.len() as u64).to_le_bytes());
            hash.update(part.as_bytes());
        }
        hash.update(&(ordinal as u64).to_le_bytes());
        Some(hash.finalize().to_hex().to_string())
    }

    pub(crate) fn with_remote_workspace(
        mut self,
        value: Option<Box<serde_json::value::RawValue>>,
    ) -> exn::Result<Self, ControlError> {
        if let Some(value) = value {
            self.workspace = Some(parse_remote_workspace(&value)?);
        }
        Ok(self)
    }

    pub fn sql(sql: impl Into<String>) -> Self {
        Self {
            sql: sql.into(),
            ..Default::default()
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobLimits {
    pub max_recursion_depth: Option<u64>,
    pub memory_limit: Option<u64>,
    pub timeout_ms: Option<u64>,
    pub max_scan_bytes: Option<u64>,
    pub max_inflight_reads: Option<std::num::NonZeroU32>,
}

impl JobLimits {
    /// Returns the shared numeric execution limits carried by this job request.
    pub const fn execution_limits(&self) -> goose_ir::ExecutionLimits {
        goose_ir::ExecutionLimits {
            max_scan_bytes: self.max_scan_bytes,
            max_memory_bytes: self.memory_limit,
            timeout_ms: self.timeout_ms,
            max_recursion_depth: self.max_recursion_depth,
        }
    }

    /// Writes the shared numeric execution limits back onto this job request.
    pub fn set_execution_limits(&mut self, limits: goose_ir::ExecutionLimits) {
        self.max_scan_bytes = limits.max_scan_bytes;
        self.memory_limit = limits.max_memory_bytes;
        self.timeout_ms = limits.timeout_ms;
        self.max_recursion_depth = limits.max_recursion_depth;
    }

    /// Tightens all four numeric ceilings on this job request against `ceiling`.
    pub fn clamp_execution_limits(&mut self, ceiling: goose_ir::ExecutionLimits) {
        self.set_execution_limits(self.execution_limits().clamp(ceiling));
    }

    /// Tightens `max_scan_bytes`, `memory_limit`, and `timeout_ms` against `ceiling` without
    /// altering `max_recursion_depth`.
    pub fn clamp_resource_budgets(&mut self, ceiling: goose_ir::ExecutionLimits) {
        self.set_execution_limits(self.execution_limits().clamp_resource_budgets(ceiling));
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FragmentAttemptDto {
    pub stage: u64,
    pub shard: usize,
    pub width: usize,
    #[serde(with = "crate::cluster::id_json")]
    pub attempt: u64,
    pub worker: String,
    pub replay: bool,
    pub committed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failed_at_ms: Option<u64>,
    pub scanned_splits: u64,
    pub output_chunks: u64,
}

impl From<goose_vector::FragmentAttempt> for FragmentAttemptDto {
    fn from(v: goose_vector::FragmentAttempt) -> Self {
        Self {
            stage: v.stage,
            shard: v.shard,
            width: v.width,
            attempt: v.attempt,
            worker: v.worker,
            replay: v.replay,
            committed: v.committed,
            error: v
                .error
                .as_deref()
                .map(goose_io::opendal_store::redact_storage_error),
            failed_at_ms: v.failed_at_ms,
            scanned_splits: v.scanned_splits,
            output_chunks: v.output_chunks,
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct JobProgressDto {
    /// Time spent waiting for a worker lease.
    #[serde(default)]
    pub pool_wait_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub routing_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fragment_attempts: Vec<FragmentAttemptDto>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "crate::cluster::id_json::serialize_optional",
        deserialize_with = "crate::cluster::id_json::optional"
    )]
    pub distributed_execution_id: Option<u64>,
    pub phase: String,
    pub current_stage: u64,
    pub total_stages: u64,
    pub splits_done: u64,
    pub splits_total: u64,
    pub rows_scanned: u64,
    /// Cumulative logical scan output observed across statements.
    pub bytes_scanned: u64,
    /// Bytes accepted by the source reader under this job's scan limit, across all statements.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub charged_scan_bytes: Option<u64>,
    #[serde(default)]
    pub completed_scan_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub planned_scan_bytes: Option<u64>,
    pub estimated_scan_bytes: Option<u64>,
    pub spilled_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_ns: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_capacity: Option<u64>,
    pub active_workers: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JobResultManifestDto {
    pub total_rows: Option<usize>,
    pub total_bytes: Option<usize>,
    pub chunk_count: usize,
    pub preferred_chunk_rows: usize,
    pub binary_encoding: String,
    pub expires_at_ms: Option<u64>,
}

impl Default for JobResultManifestDto {
    fn default() -> Self {
        Self {
            total_rows: None,
            total_bytes: None,
            chunk_count: 0,
            preferred_chunk_rows: CHUNK_ROWS,
            binary_encoding: "hex".into(),
            expires_at_ms: None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JobRecord {
    #[serde(default = "default_owner")]
    pub owner_subject: String,
    #[serde(default = "crate::history::default_tenant_id")]
    pub tenant_id: String,
    #[serde(default = "crate::history::default_tenant_weight", skip_serializing)]
    pub tenant_weight: u32,
    pub job_id: String,
    #[serde(default, with = "goose_lakehouse::governance::WriteOriginDef")]
    pub write_origin: goose_ir::WriteOriginWire,
    pub sql: String,
    pub params: BTreeMap<String, Value>,
    pub idempotency_key: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub ephemeral: bool,
    pub state: JobState,
    /// A previous coordinator stopped before it could record the execution outcome.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub recovered_interrupted: bool,
    /// A local failure whose terminal write could not be verified.
    #[serde(skip)]
    pub(crate) publication_uncertain: bool,
    pub routing_mode: Option<RoutingMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage_execution_mode: Option<String>,
    pub needed_workers: usize,
    pub submitted_at_ms: u64,
    pub started_at_ms: Option<u64>,
    pub finished_at_ms: Option<u64>,
    pub wall_ms: f64,
    pub total_rows: usize,
    pub bytes_scanned: u64,
    pub pruned_row_groups: u64,
    pub pruned_files: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub file_counts_incomplete: bool,
    /// A statement committed, even if a later statement or result publication failed.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub committed: bool,
    /// Whether the final statement was answered from the coordinator result cache.
    #[serde(default)]
    pub result_cache_hit: bool,
    #[serde(rename = "schema")]
    pub columns: Vec<FieldDto>,
    #[serde(default)]
    pub coordinator_id: String,
    /// Durable state root that owns the job; references stay valid across
    /// coordinator restarts that share it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_id: Option<String>,
    #[serde(default)]
    pub result: JobResultManifestDto,
    #[serde(default)]
    pub progress: JobProgressDto,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) payload_hash: Option<String>,
    pub logical_plan: Option<String>,
    pub optimized_plan: Option<String>,
    pub physical_plan: Option<String>,
    pub rbo_trace: Vec<RboTraceDto>,
    pub profile: Option<ProfileNodeDto>,
    pub sink_summary: Option<goose_lakehouse::SinkCommitSummary>,
    #[serde(default)]
    pub encode_report: Option<goose_io::ParquetEncodeReport>,
    pub result_uri: Option<String>,
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_detail: Option<Box<crate::error::ErrorDetailDto>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_envelope: Option<Box<crate::error::ErrorEnvelope>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sql_location: Option<Box<crate::error::SqlLocation>>,
    pub explain_text: Option<String>,
}

fn default_owner() -> String {
    "operator".into()
}

impl JobRecord {
    pub(crate) fn same_result(&self, other: &Self) -> bool {
        self.state == JobState::Succeeded
            && other.state == JobState::Succeeded
            && self.job_id == other.job_id
            && self.result_uri == other.result_uri
    }

    pub(crate) fn can_rebind(&self) -> bool {
        !self.committed
            && self.sink_summary.is_none()
            && !self.recovered_interrupted
            && !self.publication_uncertain
            && matches!(self.state, JobState::Failed | JobState::Cancelled)
    }

    pub(crate) fn observe_scan(&mut self, budget: &goose_vector::ScanByteBudget) {
        if let Some((total, done, rows, bytes)) = budget.progress() {
            let (stage, stages, spilled) = budget.stage_progress();
            self.progress.distributed_execution_id = budget.distributed_execution_id();
            self.progress.fragment_attempts = budget
                .fragment_attempts()
                .into_iter()
                .map(Into::into)
                .collect();
            self.progress.current_stage = stage;
            self.progress.total_stages = stages;
            self.progress.spilled_bytes = spilled;
            self.progress.splits_total = total.max(done);
            self.progress.splits_done = done;
            self.progress.rows_scanned = rows;
            self.progress.bytes_scanned = bytes;
            (
                self.progress.completed_scan_bytes,
                self.progress.planned_scan_bytes,
            ) = budget.scan_bytes();
            (self.progress.cpu_ns, self.progress.cpu_capacity) = budget.query_cpu().unzip();
            self.progress.charged_scan_bytes = budget.charged_bytes();
        }
    }

    pub(crate) fn public(mut self) -> Self {
        self.payload_hash = None;
        self
    }

    pub fn into_query_response(
        self,
        schema: goose_ir::Schema,
        batches: Vec<goose_vector::RowVector>,
    ) -> QueryExecutionResponse {
        QueryExecutionResponse {
            referenced_tables: None,
            committed: self.committed || self.sink_summary.is_some(),
            query_id: self.job_id,
            routing_mode: self.routing_mode.unwrap_or(RoutingMode::LocalScaleUp),
            wall_ms: self.wall_ms,
            schema,
            batches,
            columns: self.columns,
            rows: vec![],
            total_rows: self.total_rows,
            truncated: false,
            bytes_scanned: self.bytes_scanned,
            spilled_bytes: self.progress.spilled_bytes,
            pruned_row_groups: self.pruned_row_groups,
            pruned_files: self.pruned_files,
            file_counts_incomplete: self.file_counts_incomplete,
            result_cache_hit: self.result_cache_hit,
            logical_plan: self.logical_plan.unwrap_or_default(),
            optimized_plan: self.optimized_plan.unwrap_or_default(),
            physical_plan: self.physical_plan.unwrap_or_default(),
            rbo_trace: self.rbo_trace,
            profile: self.profile,
            sink_summary: self.sink_summary,
            explain_text: self.explain_text,
        }
    }

    pub(crate) fn new(id: String, q: &JobRequest, host: &goose_ir::GlobalContext) -> Self {
        Self {
            job_id: id,
            write_origin: q.write_origin.clone(),
            stage_execution_mode: None,
            coordinator_id: Default::default(),
            state_id: None,
            result: Default::default(),
            progress: JobProgressDto {
                phase: "queued".into(),
                ..Default::default()
            },
            payload_hash: None,
            owner_subject: default_owner(),
            tenant_id: q.tenant.id().into(),
            tenant_weight: q.tenant.weight(),
            sql: goose_io::redact_uri_in_text(&q.sql),
            params: q.params.clone(),
            idempotency_key: q.idempotency_key.clone(),
            ephemeral: q.ephemeral,
            state: JobState::Queued,
            recovered_interrupted: false,
            publication_uncertain: false,
            routing_mode: None,
            needed_workers: 0,
            submitted_at_ms: now_epoch_ms_for_host(host),
            started_at_ms: None,
            finished_at_ms: None,
            wall_ms: 0.,
            total_rows: 0,
            bytes_scanned: 0,
            pruned_row_groups: 0,
            pruned_files: 0,
            file_counts_incomplete: false,
            result_cache_hit: false,
            columns: Vec::new(),
            logical_plan: None,
            optimized_plan: None,
            physical_plan: None,
            rbo_trace: Vec::new(),
            profile: None,
            committed: false,
            sink_summary: None,
            encode_report: None,
            result_uri: None,
            error: None,
            error_code: None,
            error_detail: None,
            error_envelope: None,
            sql_location: None,
            explain_text: None,
        }
    }

    pub(crate) fn finish_succeeded(&mut self, host: &goose_ir::GlobalContext) {
        self.finalize_record(host, JobState::Succeeded, None);
    }

    pub(crate) fn finish_with_error(
        &mut self,
        host: &goose_ir::GlobalContext,
        error: &ControlError,
        report_override: Option<goose_ir::ErrorReport>,
    ) {
        let state = if error.code == goose_ir::ErrorCode::Cancelled {
            JobState::Cancelled
        } else {
            JobState::Failed
        };
        if self.sql_location.is_none() {
            self.sql_location = error.sql_location.clone();
        }
        let report = report_override
            .unwrap_or_else(|| goose_ir::ErrorReport::new(error.code, error.message.clone()));
        let detail = crate::http_protocol::sanitize_http_error_detail(
            crate::error::ErrorDetailDto::from_report(&report),
        );
        let mut envelope =
            crate::error::ErrorEnvelope::from_control_error(error.code.http_status(), error);
        envelope.detail = Some(detail.clone());
        self.error_detail = Some(Box::new(detail));
        self.error_envelope = Some(Box::new(envelope));
        self.finalize_record(host, state, Some((error.code, error.message.clone())));
    }

    fn finalize_record(
        &mut self,
        host: &goose_ir::GlobalContext,
        state: JobState,
        error: Option<(goose_ir::ErrorCode, String)>,
    ) {
        self.state = state;
        self.progress.phase = format!("{state:?}").to_ascii_lowercase();
        self.progress.active_workers = 0;
        self.error_code = error.as_ref().map(|(code, _)| code.as_str().to_owned());
        let error_variant = error.as_ref().map(|(code, _)| *code);
        self.error = error.map(|(code, message)| {
            goose_io::opendal_store::redact_storage_error(
                &crate::http_protocol::sanitize_http_error_message(code, &message),
            )
        });
        let now = now_epoch_ms_for_host(host);
        self.finished_at_ms = Some(now);
        if state != JobState::Succeeded {
            self.wall_ms =
                now.saturating_sub(self.started_at_ms.unwrap_or(self.submitted_at_ms)) as f64;
        }
        let bytes_scanned = self.bytes_scanned.max(self.progress.bytes_scanned);
        let spilled_bytes = self.progress.spilled_bytes;
        let err_code = self.error_code.as_deref();
        let (event_name, is_warn) = match (state, error_variant) {
            (JobState::Succeeded, _) => ("job_finished", false),
            (JobState::Cancelled, _) => ("job_cancelled", false),
            (JobState::Failed, Some(goose_ir::ErrorCode::Timeout)) => ("job_timeout", true),
            (JobState::Failed, _) => ("job_failed", true),
            _ => ("job_finished", false),
        };
        let state_str = format!("{state:?}").to_ascii_lowercase();
        let fields = || {
            serde_json::json!({
                "job_id": self.job_id,
                "tenant": self.tenant_id,
                "state": state_str,
                "wall_ms": self.wall_ms,
                "bytes_scanned": bytes_scanned,
                "spilled_bytes": spilled_bytes,
                "error_code": err_code,
            })
        };
        if is_warn {
            goose_io::execution_log::warning(event_name, fields);
            log::warn!(
                "{event_name} job_id={} tenant={} state={} wall_ms={:.1} bytes_scanned={} spilled_bytes={} error_code={}",
                self.job_id,
                self.tenant_id,
                state_str,
                self.wall_ms,
                bytes_scanned,
                spilled_bytes,
                err_code.unwrap_or("NONE"),
            );
        } else {
            goose_io::execution_log::event(event_name, fields);
            log::info!(
                "{event_name} job_id={} tenant={} state={} wall_ms={:.1} bytes_scanned={} spilled_bytes={}",
                self.job_id,
                self.tenant_id,
                state_str,
                self.wall_ms,
                bytes_scanned,
                spilled_bytes,
            );
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobStoreTier {
    Memory,
    Scratch,
    ObjectStore,
}

impl JobStoreTier {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Memory => "memory",
            Self::Scratch => "scratch",
            Self::ObjectStore => "object_store",
        }
    }

    pub fn resolve(
        tier: &str,
        scratch: Option<&std::path::Path>,
        state: Option<&str>,
    ) -> Result<Self, &'static str> {
        if state.is_some_and(|uri| {
            !goose_io::is_remote_uri(uri.trim_end_matches('/'))
                || goose_io::canonicalize_remote_uri(uri).is_err()
                || goose_io::redact_uri(uri) != uri
        }) {
            return Err("--state-uri must be a remote object-store URI");
        }
        match tier {
            "auto" if state.is_some() => Ok(Self::ObjectStore),
            "auto" if scratch.is_some() => Ok(Self::Scratch),
            "auto" | "memory" => Ok(Self::Memory),
            "scratch" if scratch.is_some() => Ok(Self::Scratch),
            "scratch" => Err("--job-store-tier scratch requires --scratch-dir"),
            "object-store" | "object_store" if state.is_some() => Ok(Self::ObjectStore),
            "object-store" | "object_store" => {
                Err("--job-store-tier object-store requires --state-uri")
            }
            _ => Err("Expected job store tier auto, memory, scratch or object-store"),
        }
    }
}

pub struct JobOptions {
    pub job_store_tier: JobStoreTier,
    pub state_uri: Option<String>,
    pub state_credentials: Option<goose_io::credentials::StorageCredentials>,
    pub stream_attach_timeout: Duration,
    pub authenticator: Option<Authenticator>,
    pub insecure_no_auth: bool,
    pub read_only: bool,
    pub scratch_dir: Option<PathBuf>,
    /// Private local query log directory. Defaults to history/ under scratch when configured.
    pub history_dir: Option<PathBuf>,
    pub default_timeout_ms: Option<u64>,
    pub default_max_scan_bytes: Option<u64>,
    pub default_max_recursion_depth: Option<u64>,
    pub max_inline_result_bytes: usize,
    pub max_upload_bytes: Option<u64>,
    pub max_cached_result_bytes: usize,
    pub max_input_rows: usize,
    pub max_input_bytes: usize,
    pub auth: Option<BearerToken>,
    pub cluster_auth: ClusterTokens,
    /// How often an idle object-store coordinator checks that it still holds
    /// the state-root lease.
    pub lease_check_interval: Duration,
    /// Maximum number of queries executing concurrently on this coordinator.
    /// `None` auto-scales bidirectionally from detected CPU parallelism and cgroup/host memory
    /// capacity (`min(cpus * 2, mem_bytes / 512 MiB).max(1)` with no artificial upper cap).
    pub max_concurrent_jobs: Option<usize>,
    /// Maximum number of admitted jobs waiting for an execution slot before new
    /// submissions are rejected with HTTP 429 (`QuotaExceeded`).
    /// `None` auto-scales proportionally from `max_concurrent_jobs` (`(max_concurrent *
    /// 4).max(4)`).
    pub max_queued_jobs: Option<usize>,
}

/// Computes the hardware-adaptive default concurrent job limit from detected CPU parallelism and
/// cgroup/host memory capacity, scaling down to `1` on small containers and linearly upward on
/// large hosts with no artificial upper ceiling.
pub fn default_max_concurrent_jobs(cpus: usize, memory_capacity_bytes: Option<usize>) -> usize {
    let cpu_cap = cpus.max(1).saturating_mul(2);
    match memory_capacity_bytes.filter(|&bytes| bytes > 0) {
        Some(bytes) => {
            let mem_cap = (bytes / DEFAULT_MEMORY_PER_CONCURRENT_JOB_BYTES).max(1);
            cpu_cap.min(mem_cap).max(1)
        }
        None => cpu_cap.max(1),
    }
}

/// Computes the default queue depth proportionally from `max_concurrent_jobs` with no artificial
/// upper ceiling.
pub fn default_max_queued_jobs(max_concurrent_jobs: usize) -> usize {
    max_concurrent_jobs.max(1).saturating_mul(4).max(4)
}

impl JobOptions {
    /// Builds default job options sized against an explicit [`goose_ir::GlobalContext`].
    pub fn for_host(host: &goose_ir::GlobalContext) -> Self {
        Self {
            max_input_bytes: default_max_input_bytes_for_host(host),
            ..Self::default()
        }
    }

    pub fn effective_max_concurrent_jobs_for_host(&self, host: &goose_ir::GlobalContext) -> usize {
        self.max_concurrent_jobs.map_or_else(
            || {
                default_max_concurrent_jobs(
                    host.available_parallelism(),
                    host.memory_capacity_bytes(),
                )
            },
            |n| n.max(1),
        )
    }

    pub fn effective_max_queued_jobs_for_host(&self, host: &goose_ir::GlobalContext) -> usize {
        self.max_queued_jobs.unwrap_or_else(|| {
            default_max_queued_jobs(self.effective_max_concurrent_jobs_for_host(host))
        })
    }

    pub(crate) fn memory_job_store_capacity(&self, host: &goose_ir::GlobalContext) -> usize {
        let active = self
            .effective_max_concurrent_jobs_for_host(host)
            .saturating_add(self.effective_max_queued_jobs_for_host(host));
        active.saturating_mul(2).max(200)
    }

    /// Keep two full waves of admitted jobs, with the previous history size as a floor.
    pub fn memory_job_store_for_host(
        &self,
        host: &goose_ir::GlobalContext,
    ) -> crate::jobs::MemoryJobStore {
        crate::jobs::MemoryJobStore::new(self.memory_job_store_capacity(host))
    }

    /// Keep two full waves of admitted jobs, with the previous history size as a floor.
    /// When `max_concurrent_jobs` is unset, `JobManager` scales the store to the bound host
    /// capacity on attachment.
    pub fn memory_job_store(&self) -> crate::jobs::MemoryJobStore {
        match self.max_concurrent_jobs {
            Some(n) => {
                let conc = n.max(1);
                let queued = self
                    .max_queued_jobs
                    .unwrap_or_else(|| default_max_queued_jobs(conc));
                let cap = conc.saturating_add(queued).saturating_mul(2).max(200);
                crate::jobs::MemoryJobStore::new(cap)
            }
            None => {
                let initial = self
                    .max_queued_jobs
                    .map_or(200, |q| q.saturating_add(1).saturating_mul(2).max(200));
                crate::jobs::MemoryJobStore::auto_scaled(initial)
            }
        }
    }

    pub(crate) fn take_auth(&mut self) -> AuthState {
        AuthState {
            auth: self.auth.take(),
            authenticator: self.authenticator.take(),
            cluster_auth: std::mem::take(&mut self.cluster_auth),
        }
    }
}

impl Default for JobOptions {
    fn default() -> Self {
        Self {
            job_store_tier: JobStoreTier::Memory,
            state_uri: None,
            state_credentials: None,
            stream_attach_timeout: Duration::from_secs(30),
            scratch_dir: None,
            history_dir: None,
            default_timeout_ms: None,
            default_max_scan_bytes: None,
            default_max_recursion_depth: None,
            max_inline_result_bytes: 16 << 20,
            max_upload_bytes: None,
            max_cached_result_bytes: 64 << 20,
            max_input_rows: DEFAULT_MAX_INPUT_ROWS,
            max_input_bytes: DEFAULT_MAX_INPUT_BYTES,
            auth: None,
            cluster_auth: ClusterTokens::default(),
            authenticator: None,
            insecure_no_auth: false,
            read_only: false,
            lease_check_interval: Duration::from_secs(5),
            max_concurrent_jobs: None,
            max_queued_jobs: None,
        }
    }
}

#[cfg(feature = "test-utils")]
impl JobRecord {
    /// Creates an initial queued [`JobRecord`] using a fresh host context for unit tests.
    pub fn new_for_test(id: String, q: &JobRequest) -> Self {
        let host = goose_ir::GlobalContext::builder_from_host().build();
        Self::new(id, q, &host)
    }
}
