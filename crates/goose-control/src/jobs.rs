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

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod format;
#[cfg(not(feature = "test-utils"))]
pub(crate) mod format;
mod lease;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod live;
#[cfg(not(feature = "test-utils"))]
pub(crate) mod live;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod results;
#[cfg(not(feature = "test-utils"))]
mod results;
mod store;
pub(crate) mod uploads;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod view;
#[cfg(not(feature = "test-utils"))]
pub(crate) mod view;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use fastant::Instant;
use goose_sql::SchemaProvider;
use parking_lot::Mutex;
pub use results::PageError;
pub(crate) use results::ResultData;
use results::Results;
pub(crate) use results::logical_schema;
pub(crate) use results::lossless_value;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
pub use store::JobStore;
pub use store::MemoryJobStore;

use crate::ControlError;
use crate::ControlPlane;
use crate::FieldDto;
use crate::ProfileNodeDto;
use crate::QueryExecutionResponse;
use crate::RboTraceDto;
use crate::RoutingMode;
use crate::now_epoch_ms;
use crate::planning::QueryPreview;

pub(crate) const IDEMPOTENCY_MISMATCH: &str = "Idempotency key already binds a different request";
const CROCKFORD: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";

/// Share one monotonic sequence across all coordinators in this process.
static LAST_ID: Mutex<(u64, u16, u64)> = Mutex::new((0, 0, 0));

/// A restart can occur in the same millisecond or after a clock rollback.
/// Object-store jobs keep their independent lease epoch and sequence.
pub(crate) fn resume_after(id: &str) {
    if let Some(bits) = decode_job_id(id) {
        let mut last = LAST_ID.lock();
        *last = (*last).max(((bits >> 80) as u64, (bits >> 64) as u16, bits as u64));
    }
}

pub fn new_job_id() -> String {
    static SEQUENCE: AtomicU64 = AtomicU64::new(0);

    let context = goose_ir::GlobalContext::current();
    if let Some(runtime) = context.simulation() {
        // Virtual time, a per-run tag, and the run's own sequence: replayable for a
        // seed and ordered by creation, independent of other runs in the process.
        let tag = goose_ir::runtime::EntropyDomain::Ids.derive_seed(runtime.seed()) as u16;
        let ms = u64::try_from(context.now_unix_millis()).unwrap_or(0);
        return encode_job_id(
            (u128::from(ms) << 80)
                | (u128::from(tag) << 64)
                | u128::from(runtime.next_sequence(goose_ir::runtime::EntropyDomain::Ids)),
        );
    }
    let now = now_epoch_ms();
    let mut state = LAST_ID.lock();
    let (last_ms, hi, lo) = &mut *state;
    if now > *last_ms || (*last_ms, *hi, *lo) == (0, 0, 0) {
        let mut hash = blake3::Hasher::new();
        // Include a random seed even if two hosts report identical clocks and process IDs.
        hash.update(
            &context
                .entropy_u64(goose_ir::runtime::EntropyDomain::Ids)
                .to_le_bytes(),
        );
        hash.update(&context.now_unix_nanos().to_le_bytes());
        hash.update(&std::process::id().to_le_bytes());
        hash.update(&SEQUENCE.fetch_add(1, Ordering::Relaxed).to_le_bytes());
        hash.update(goose_io::new_run_id().as_bytes());
        let digest = hash.finalize();
        *last_ms = now;
        *hi = u16::from_be_bytes(digest.as_bytes()[..2].try_into().unwrap());
        *lo = u64::from_be_bytes(digest.as_bytes()[2..10].try_into().unwrap());
    } else {
        *lo = lo.wrapping_add(1);
        if *lo == 0 {
            *hi = hi.wrapping_add(1);
            if *hi == 0 {
                *last_ms += 1;
            }
        }
    }
    let bits = (u128::from(*last_ms) << 80) | (u128::from(*hi) << 64) | u128::from(*lo);
    drop(state);
    encode_job_id(bits)
}

fn encode_job_id(bits: u128) -> String {
    let mut id = String::with_capacity(30);
    id.push_str("job_");
    for shift in (0..26).rev() {
        id.push(CROCKFORD[((bits >> (shift * 5)) & 31) as usize] as char);
    }
    id
}

fn decode_job_id(id: &str) -> Option<u128> {
    let digits = id.strip_prefix("job_").filter(|d| d.len() == 26)?;
    digits.bytes().try_fold(0u128, |bits, b| {
        let digit = CROCKFORD.iter().position(|&c| c == b)?;
        // 26 digits carry 130 bits; a value that does not fit 128 is not an ID.
        (bits >> 123 == 0).then_some((bits << 5) | digit as u128)
    })
}

/// Returns the lease epoch that issued `id`, or `None` for time-based IDs.
pub(crate) fn job_epoch(id: &str) -> Option<u64> {
    lease::epoch_of(decode_job_id(id)?)
}

pub fn is_valid_job_id(raw: &str) -> bool {
    !raw.is_empty()
        && raw.len() <= 64
        && raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

#[derive(Clone)]
pub struct BearerToken {
    secret: String,
    digest: [u8; 32],
}

impl BearerToken {
    pub fn new(token: String) -> exn::Result<Self, ControlError> {
        if !goose_io::auth::valid_bearer(&token) {
            return Err(ControlError::auth_required("Invalid bearer credential").into());
        }
        let digest = goose_io::auth::token_digest(&token);
        Ok(Self {
            secret: token,
            digest,
        })
    }

    pub fn verify_secret(&self, value: &str) -> bool {
        goose_io::auth::matches_digest(&self.digest, value)
    }

    pub fn authenticate(&self, header: Option<&str>) -> bool {
        let Some((scheme, value)) = header.and_then(|h| h.split_once(' ')) else {
            return false;
        };
        scheme.eq_ignore_ascii_case("Bearer") && self.verify_secret(value)
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.secret
    }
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

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(try_from = "JobEnvelope")]
pub struct JobRequest {
    pub write_origin: goose_ir::WriteOriginWire,
    pub tenant: goose_ir::TenantTag,
    pub sql: String,
    pub params: BTreeMap<String, Value>,
    pub idempotency_key: Option<String>,
    pub workspace: Option<goose_io::workspace::WorkspaceSpec>,
    pub wait_ms: Option<u64>,
    pub limits: JobLimits,
    pub result_mode: Option<String>,
    pub stage_execution_mode: Option<goose_ir::StageExecutionMode>,
    /// Optional upstream materialized job results bound as read-only cell tables (`alias ->
    /// job_id`).
    pub inputs: BTreeMap<String, String>,
    pub read_only: bool,
    /// Monotonic session sandbox inherited from stateful transports (e.g. PGWire).
    #[doc(hidden)]
    #[serde(skip)]
    pub sandbox: goose_dataframe::context::SessionSandbox,
    /// Optional out-slot receiving the overlay session's monotonic sandbox after execution.
    #[doc(hidden)]
    #[serde(skip)]
    pub sandbox_out: Option<Arc<parking_lot::Mutex<goose_dataframe::context::SessionSandbox>>>,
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
    #[serde(default, with = "goose_io::iceberg::ownership::WriteOriginDef")]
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
    /// Optional upstream materialized job results bound as read-only cell tables (`alias ->
    /// job_id`).
    #[serde(default)]
    inputs: BTreeMap<String, String>,
    #[serde(default)]
    read_only: bool,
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

pub(super) fn parse_remote_workspace(
    raw: &serde_json::value::RawValue,
) -> exn::Result<goose_io::workspace::WorkspaceSpec, ControlError> {
    use goose_io::workspace::TrustPosture;
    use goose_io::workspace::WorkspaceFormat;
    use goose_io::workspace::parse_str;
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

fn deserialize_params<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<BTreeMap<String, Value>, D::Error> {
    let raw_map = BTreeMap::<String, Box<serde_json::value::RawValue>>::deserialize(deserializer)?;
    let mut out = BTreeMap::new();
    for (key, raw) in raw_map {
        out.insert(
            key,
            decode_raw_param(raw.get()).map_err(serde::de::Error::custom)?,
        );
    }
    Ok(out)
}

fn is_raw_json_number(text: &str) -> bool {
    text.as_bytes()
        .first()
        .is_some_and(|b| *b == b'-' || b.is_ascii_digit())
}

fn decode_raw_param(raw: &str) -> Result<Value, serde_json::Error> {
    let text = raw.trim();
    if is_raw_json_number(text) {
        if text.contains(['e', 'E']) {
            if text.parse::<f64>().is_ok_and(f64::is_finite) {
                return Ok(serde_json::json!({ "type": "DOUBLE", "value": text }));
            }
            return serde_json::from_str(text);
        }
        if !text.contains('.')
            && text != "-0"
            && (text.parse::<i64>().is_ok() || text.parse::<u64>().is_ok())
        {
            return serde_json::from_str(text);
        }
        if serde_json::from_str::<Value>(text)
            .and_then(|parsed| serde_json::to_string(&parsed))
            .ok()
            .as_deref()
            != Some(text)
            && validate_decimal_literal("", text, DecimalSpec::Auto).is_ok()
        {
            return Ok(serde_json::json!({ "type": "DECIMAL", "value": text }));
        }
        return serde_json::from_str(text);
    }
    if text.starts_with('{')
        && let Ok(fields) =
            serde_json::from_str::<BTreeMap<String, Box<serde_json::value::RawValue>>>(text)
        && fields.len() == 2
        && let Some(raw_ty) = fields.get("type")
        && let Ok(ty_str) = serde_json::from_str::<String>(raw_ty.get())
        && let Some(raw_val) = fields.get("value")
    {
        let val_text = raw_val.get().trim();
        let ty_upper = ty_str.trim().to_ascii_uppercase();
        let is_numeric_type = ty_upper.starts_with("DECIMAL")
            || ty_upper.starts_with("NUMERIC")
            || matches!(
                ty_upper.as_str(),
                "INT8"
                    | "TINYINT"
                    | "INT16"
                    | "SMALLINT"
                    | "INT32"
                    | "INT"
                    | "INTEGER"
                    | "INT64"
                    | "BIGINT"
                    | "UINT8"
                    | "UINT16"
                    | "UINT32"
                    | "UINT64"
                    | "FLOAT"
                    | "FLOAT4"
                    | "FLOAT32"
                    | "REAL"
                    | "DOUBLE"
                    | "FLOAT8"
                    | "FLOAT64"
            );
        if is_numeric_type && is_raw_json_number(val_text) {
            return Ok(serde_json::json!({ "type": ty_str, "value": val_text }));
        }
        if matches!(ty_upper.as_str(), "JSON" | "JSONB")
            && !val_text.starts_with('"')
            && val_text != "null"
        {
            return Ok(serde_json::json!({ "type": ty_str, "value": val_text }));
        }
    }
    serde_json::from_str(text)
}

impl JobRequest {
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

pub(crate) fn is_stream_result_mode(mode: Option<&str>) -> bool {
    matches!(mode, Some("stream" | "stream_arrow"))
}

pub(crate) fn normalize_result_mode(mode: Option<&str>) -> Option<&str> {
    match mode {
        Some("stream_arrow") => Some("stream"),
        other => other,
    }
}

fn invalid_job_syntax(
    statement: &str,
    original: &str,
    primary: Option<goose_ir::SourceSpan>,
) -> ControlError {
    let category = if statement
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .find(|s| !s.is_empty())
        .is_some_and(|s| s.eq_ignore_ascii_case("CALL"))
    {
        "CALL"
    } else {
        "SQL"
    };
    match primary.and_then(|s| Some((s, s.line_column(original)?))) {
        Some((span, (line, column))) => {
            let mut error = ControlError::invalid_sql(format!(
                "Invalid {category} statement at Line: {line}, Column: {column}"
            ));
            error.sql_location = Some(Box::new(crate::error::SqlLocation {
                primary: span.start..span.end,
                related: None,
                types: None,
            }));
            error
        }
        None => ControlError::invalid_sql(format!("Invalid {category} statement")),
    }
}

pub const CHUNK_ROWS: usize = 65_536;
pub const DEFAULT_MAX_INPUT_ROWS: usize = 1_000_000;
pub const DEFAULT_MAX_INPUT_BYTES: usize = 128 * 1024 * 1024;
const MAX_INPUTS_PER_JOB: usize = 32;

/// Default inline input limit, capped at one eighth of memory with a 16 MiB floor.
pub fn default_max_input_bytes() -> usize {
    goose_ir::GlobalContext::current()
        .memory_capacity_bytes()
        .map(|bytes| (bytes / 8).clamp(16 << 20, DEFAULT_MAX_INPUT_BYTES))
        .unwrap_or(DEFAULT_MAX_INPUT_BYTES)
}

fn is_valid_cell_alias(alias: &str) -> bool {
    let mut bytes = alias.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    alias.len() <= 64
        && (first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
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
    pub sql: String,
    pub params: BTreeMap<String, Value>,
    pub idempotency_key: Option<String>,
    pub state: JobState,
    /// A previous coordinator stopped before it could record the execution outcome.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub recovered_interrupted: bool,
    /// A local failure whose terminal write could not be verified.
    #[serde(skip)]
    publication_uncertain: bool,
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
    payload_hash: Option<String>,
    pub logical_plan: Option<String>,
    pub optimized_plan: Option<String>,
    pub physical_plan: Option<String>,
    pub rbo_trace: Vec<RboTraceDto>,
    pub profile: Option<ProfileNodeDto>,
    pub sink_summary: Option<goose_io::SinkCommitSummary>,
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
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub source_versions: Vec<crate::notebooks::SourceVersionDto>,
}
fn default_owner() -> String {
    "operator".into()
}

impl JobRecord {
    fn same_result(&self, other: &Self) -> bool {
        self.state == JobState::Succeeded
            && other.state == JobState::Succeeded
            && self.job_id == other.job_id
            && self.result_uri == other.result_uri
    }

    fn can_rebind(&self) -> bool {
        !self.recovered_interrupted && matches!(self.state, JobState::Failed | JobState::Cancelled)
    }

    fn observe_scan(&mut self, budget: &goose_vector::ScanByteBudget) {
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
            committed: self.sink_summary.is_some(),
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
}

impl JobRecord {
    fn new(id: String, q: &JobRequest) -> Self {
        Self {
            job_id: id,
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
            state: JobState::Queued,
            recovered_interrupted: false,
            publication_uncertain: false,
            routing_mode: None,
            needed_workers: 0,
            submitted_at_ms: now_epoch_ms(),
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
            sink_summary: None,
            encode_report: None,
            result_uri: None,
            error: None,
            error_code: None,
            error_detail: None,
            error_envelope: None,
            sql_location: None,
            explain_text: None,
            source_versions: Vec::new(),
        }
    }
    fn finish_error(&mut self, error: &ControlError) {
        let state = if error.code == goose_ir::ErrorCode::Cancelled {
            JobState::Cancelled
        } else {
            JobState::Failed
        };
        if self.sql_location.is_none() {
            self.sql_location = error.sql_location.clone();
        }
        let mut envelope =
            crate::error::ErrorEnvelope::from_control_error(error.code.http_status(), error);
        if let Some(detail) = &self.error_detail {
            envelope.detail = Some((**detail).clone());
        }
        self.error_envelope = Some(Box::new(envelope));
        self.finish(state, Some((error.code, error.message.clone())));
    }

    fn finish(&mut self, state: JobState, error: Option<(goose_ir::ErrorCode, String)>) {
        self.state = state;
        self.progress.phase = format!("{state:?}").to_ascii_lowercase();
        self.progress.active_workers = 0;
        self.error_code = error.as_ref().map(|(code, _)| code.as_str().to_owned());
        if self.error_detail.is_none()
            && let Some((code, message)) = &error
        {
            let report = goose_ir::ErrorReport::new(*code, message.clone());
            self.error_detail = Some(Box::new(crate::http_protocol::sanitize_http_error_detail(
                crate::error::ErrorDetailDto::from_report(&report),
            )));
        }
        if self.error_envelope.is_none()
            && let Some((code, message)) = &error
        {
            let mut err = ControlError::new(*code, message.clone());
            err.sql_location = self.sql_location.clone();
            let mut envelope =
                crate::error::ErrorEnvelope::from_control_error(code.http_status(), &err);
            if let Some(detail) = &self.error_detail {
                envelope.detail = Some((**detail).clone());
            }
            self.error_envelope = Some(Box::new(envelope));
        }
        let error_variant = error.as_ref().map(|(code, _)| *code);
        self.error = error.map(|(code, message)| {
            goose_io::opendal_store::redact_storage_error(
                &crate::http_protocol::sanitize_http_error_message(code, &message),
            )
        });
        let now = now_epoch_ms();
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

/// Ordered cluster credentials. The first key authenticates outbound connections.
#[derive(Default)]
pub struct ClusterTokens(Vec<BearerToken>);

impl From<BearerToken> for ClusterTokens {
    fn from(token: BearerToken) -> Self {
        Self(vec![token])
    }
}

impl ClusterTokens {
    pub fn new(tokens: Vec<BearerToken>) -> Self {
        Self(tokens)
    }

    pub fn count(&self) -> usize {
        self.0.len()
    }

    pub fn authenticate(&self, header: Option<&str>) -> bool {
        let Some((scheme, value)) = header.and_then(|h| h.split_once(' ')) else {
            return false;
        };
        scheme.eq_ignore_ascii_case("Bearer")
            && goose_io::auth::matches_any_digest(self.0.iter().map(|token| &token.digest), value)
    }

    pub(crate) fn rpc_auth(&self) -> Option<goose_exec::distributed::transport::RpcAuthToken> {
        let (primary, additional) = self.0.split_first()?;
        Some(
            goose_exec::distributed::transport::RpcAuthToken::new(primary.as_str())
                .with_additional(additional.iter().map(BearerToken::as_str)),
        )
    }
}

pub enum Authenticator {
    Static(goose_io::auth::StaticTokens),
    Jwt(goose_io::auth::JwtVerifier),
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
    pub notebooks_dir: Option<PathBuf>,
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

const DEFAULT_MEMORY_PER_CONCURRENT_JOB_BYTES: usize = 512 << 20;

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
    pub fn effective_max_concurrent_jobs(&self) -> usize {
        self.max_concurrent_jobs.map_or_else(
            || {
                let ctx = goose_ir::GlobalContext::current();
                default_max_concurrent_jobs(
                    ctx.available_parallelism(),
                    ctx.memory_capacity_bytes(),
                )
            },
            |n| n.max(1),
        )
    }

    pub fn effective_max_queued_jobs(&self) -> usize {
        self.max_queued_jobs
            .unwrap_or_else(|| default_max_queued_jobs(self.effective_max_concurrent_jobs()))
    }

    pub(super) fn take_auth(&mut self) -> AuthState {
        AuthState {
            auth: self.auth.take(),
            authenticator: self.authenticator.take(),
            cluster_auth: std::mem::take(&mut self.cluster_auth),
        }
    }
}

#[derive(Default)]
pub struct AuthState {
    pub auth: Option<BearerToken>,
    pub authenticator: Option<Authenticator>,
    pub cluster_auth: ClusterTokens,
}

impl AuthState {
    pub(super) fn static_count(&self) -> usize {
        match &self.authenticator {
            Some(Authenticator::Static(table)) => table.count(),
            Some(Authenticator::Jwt(_)) => 0,
            None => usize::from(self.auth.is_some()),
        }
    }

    pub(super) fn requires_cluster_auth(&self) -> bool {
        self.cluster_auth.count() > 0 || self.requires_auth()
    }

    pub fn requires_auth(&self) -> bool {
        self.auth.is_some() || self.authenticator.is_some()
    }

    // A worker key stays internal even if also configured as a client credential.
    fn worker_credential(&self, header: Option<&str>) -> bool {
        self.cluster_auth.count() != 0 && self.cluster_auth.authenticate(header)
    }

    /// Checks a bearer credential without I/O before a large request body is read. It mirrors
    /// the route authorization: internal worker routes accept only the cluster token, and other
    /// routes accept only client credentials. A signed token is verified once the body has
    /// arrived. The final client check happens in `caller`.
    pub(crate) fn may_authenticate(&self, internal: bool, header: Option<&str>) -> bool {
        if internal {
            return !self.requires_cluster_auth() || self.cluster_auth.authenticate(header);
        }
        if self.worker_credential(header) {
            return false;
        }
        if !self.requires_auth() {
            return true;
        }
        let Some((scheme, value)) = header.and_then(|header| header.split_once(' ')) else {
            return false;
        };
        if !scheme.eq_ignore_ascii_case("Bearer") || value.is_empty() {
            return false;
        }
        match &self.authenticator {
            Some(Authenticator::Static(table)) => table.verify(value).is_some(),
            Some(Authenticator::Jwt(_)) => true,
            None => self
                .auth
                .as_ref()
                .is_some_and(|token| token.verify_secret(value)),
        }
    }

    pub(crate) async fn caller(
        &self,
        header: Option<&str>,
    ) -> Option<(
        goose_io::auth::Principal,
        Option<goose_io::auth::CallerIdentity>,
    )> {
        use goose_io::auth::Principal;
        if self.worker_credential(header) {
            return None;
        }
        if !self.requires_auth() {
            return Some((Principal::operator(), None));
        }
        let (scheme, value) = header?.split_once(' ')?;
        if !scheme.eq_ignore_ascii_case("Bearer") || value.is_empty() {
            return None;
        }
        match &self.authenticator {
            Some(Authenticator::Static(table)) => table.verify(value).map(|p| (p, None)),
            Some(Authenticator::Jwt(jwt)) => {
                jwt.verify_caller(value).await.map(|(p, c)| (p, Some(c)))
            }
            None => self
                .auth
                .as_ref()?
                .verify_secret(value)
                .then(|| (Principal::operator(), None)),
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
            max_input_bytes: default_max_input_bytes(),
            notebooks_dir: None,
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

struct QueuedPoolTask {
    seq: u64,
    job_id: Option<String>,
    run: Box<dyn FnOnce() + Send + 'static>,
}

struct QueryPoolQueue {
    next_seq: u64,
    tasks: std::collections::VecDeque<QueuedPoolTask>,
    live_workers: usize,
    running_jobs: usize,
    sync_waiters: usize,
    closed: bool,
}

struct QueryPoolState {
    thread_name: &'static str,
    max_workers: usize,
    queue: Mutex<QueryPoolQueue>,
    wake: parking_lot::Condvar,
}

struct QueryExecutionPool {
    state: Arc<QueryPoolState>,
}

struct SyncExecSlotGuard {
    state: Arc<QueryPoolState>,
}

impl Drop for SyncExecSlotGuard {
    fn drop(&mut self) {
        let mut q = self.state.queue.lock();
        q.running_jobs = q.running_jobs.saturating_sub(1);
        self.state.wake.notify_all();
    }
}

impl QueryExecutionPool {
    fn new(max_workers: usize) -> Self {
        Self::named(max_workers, "goose-query-exec")
    }

    fn named(max_workers: usize, thread_name: &'static str) -> Self {
        Self {
            state: Arc::new(QueryPoolState {
                thread_name,
                max_workers: max_workers.max(1),
                queue: Mutex::new(QueryPoolQueue {
                    next_seq: 0,
                    tasks: std::collections::VecDeque::new(),
                    live_workers: 0,
                    running_jobs: 0,
                    sync_waiters: 0,
                    closed: false,
                }),
                wake: parking_lot::Condvar::new(),
            }),
        }
    }

    fn submit(
        &self,
        job_id: Option<String>,
        task: impl FnOnce() + Send + 'static,
    ) -> Result<(), std::io::Error> {
        let mut q = self.state.queue.lock();
        q.next_seq = q.next_seq.wrapping_add(1);
        let seq = q.next_seq;
        q.tasks.push_back(QueuedPoolTask {
            seq,
            job_id,
            run: Box::new(task),
        });
        let demand = q.tasks.len().saturating_add(q.running_jobs);
        let should_spawn = q.live_workers < self.state.max_workers && demand > q.live_workers;
        if should_spawn {
            q.live_workers += 1;
            let state = Arc::clone(&self.state);
            let name = state.thread_name;
            drop(q);
            if let Err(err) = std::thread::Builder::new()
                .name(name.into())
                .spawn(move || Self::worker_loop(state))
            {
                let rolled_back = {
                    let mut q = self.state.queue.lock();
                    q.live_workers = q.live_workers.saturating_sub(1);
                    if q.live_workers == 0 {
                        let removed = q
                            .tasks
                            .iter()
                            .rposition(|entry| entry.seq == seq)
                            .and_then(|pos| q.tasks.remove(pos));
                        self.state.wake.notify_all();
                        Some(removed)
                    } else {
                        self.state.wake.notify_all();
                        None
                    }
                };
                if let Some(removed) = rolled_back {
                    // Drop the task (and any JobReservation it owns) outside the pool lock.
                    drop(removed);
                    return Err(err);
                }
            }
        } else {
            self.state.wake.notify_one();
        }
        Ok(())
    }

    /// Removes a queued (not yet started) job task so cancellation releases its admission slot
    /// and pinned resources immediately while running slots are occupied.
    fn cancel_queued(&self, job_id: &str) -> Option<Box<dyn FnOnce() + Send + 'static>> {
        let mut q = self.state.queue.lock();
        let pos = q
            .tasks
            .iter()
            .position(|entry| entry.job_id.as_deref() == Some(job_id))?;
        let removed = q.tasks.remove(pos)?;
        self.state.wake.notify_all();
        Some(removed.run)
    }

    fn wake_all(&self) {
        self.state.wake.notify_all();
    }

    fn acquire_sync_slot(
        &self,
        flag: Option<&AtomicBool>,
        deadline: goose_vector::QueryDeadline,
    ) -> exn::Result<SyncExecSlotGuard, ControlError> {
        let mut q = self.state.queue.lock();
        q.sync_waiters = q.sync_waiters.saturating_add(1);
        let result = loop {
            if flag.is_some_and(|f| f.load(Ordering::Acquire)) {
                break Err(ControlError::cancelled(CANCELLED).into());
            }
            if deadline.remaining_ms() == Some(0) {
                break Err(StopReason::Timeout.error().into());
            }
            if q.running_jobs < self.state.max_workers {
                q.running_jobs += 1;
                break Ok(SyncExecSlotGuard {
                    state: Arc::clone(&self.state),
                });
            }
            let wait = deadline
                .remaining_ms()
                .map_or(Duration::from_millis(25), |ms| {
                    Duration::from_millis(ms.min(25))
                });
            self.state.wake.wait_for(&mut q, wait);
        };
        q.sync_waiters = q.sync_waiters.saturating_sub(1);
        result
    }

    fn worker_loop(state: Arc<QueryPoolState>) {
        loop {
            let task = {
                let mut q = state.queue.lock();
                loop {
                    if q.running_jobs < state.max_workers
                        && let Some(task) = q.tasks.pop_front()
                    {
                        q.running_jobs += 1;
                        break Some(task.run);
                    }
                    if q.closed && q.tasks.is_empty() {
                        q.live_workers = q.live_workers.saturating_sub(1);
                        break None;
                    }
                    let waited = state.wake.wait_for(&mut q, Duration::from_secs(30));
                    if waited.timed_out() && q.tasks.is_empty() {
                        q.live_workers = q.live_workers.saturating_sub(1);
                        break None;
                    }
                }
            };
            let Some(task) = task else {
                return;
            };
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(task));
            let mut q = state.queue.lock();
            q.running_jobs = q.running_jobs.saturating_sub(1);
            state.wake.notify_all();
        }
    }

    fn running_jobs(&self) -> usize {
        self.state.queue.lock().running_jobs
    }

    fn queued_jobs(&self) -> usize {
        let q = self.state.queue.lock();
        q.tasks.len().saturating_add(q.sync_waiters)
    }
}

impl Drop for QueryExecutionPool {
    fn drop(&mut self) {
        let mut q = self.state.queue.lock();
        q.closed = true;
        self.state.wake.notify_all();
    }
}

fn control_cancel_pool() -> &'static QueryExecutionPool {
    static POOL: std::sync::OnceLock<QueryExecutionPool> = std::sync::OnceLock::new();
    POOL.get_or_init(|| QueryExecutionPool::named(4, "goose-control-cancel"))
}

fn control_io_pool() -> &'static QueryExecutionPool {
    static POOL: std::sync::OnceLock<QueryExecutionPool> = std::sync::OnceLock::new();
    POOL.get_or_init(|| QueryExecutionPool::named(8, "goose-control-io"))
}

async fn run_on_pool<F, T>(pool: &'static QueryExecutionPool, run: F) -> Result<T, &'static str>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    let global = goose_ir::GlobalContext::current();
    let tenant = goose_ir::TenantTag::current();
    let (tx, mut rx) = asyncband::mpsc::bounded::<Result<T, &'static str>>(1);
    if pool
        .submit(None, move || {
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _tenant = tenant.enter();
                let _context = global.enter();
                run()
            }))
            .map_err(|_| "control task panicked");
            let _ = tx.try_send(outcome);
        })
        .is_err()
    {
        return Err("control worker spawn failed");
    }
    rx.recv()
        .await
        .map_err(|_| "control task cancelled")
        .and_then(|res| res)
}

pub(crate) async fn spawn_control_cancel<F, T>(run: F) -> Result<T, &'static str>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    run_on_pool(control_cancel_pool(), run).await
}

pub(crate) async fn spawn_control_io_blocking<F, T>(run: F) -> Result<T, &'static str>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    run_on_pool(control_io_pool(), run).await
}

pub(crate) fn submit_control_cancel(run: impl FnOnce() + Send + 'static) {
    let global = goose_ir::GlobalContext::current();
    let tenant = goose_ir::TenantTag::current();
    if let Err(err) = control_cancel_pool().submit(None, move || {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _tenant = tenant.enter();
            let _context = global.enter();
            run();
        }));
    }) {
        log::warn!("Failed to schedule background control cancellation: {err}");
    }
}

pub struct JobManager {
    pub(crate) submitted_jobs: AtomicU64,
    pub(crate) rejected_jobs: AtomicU64,
    max_concurrent_jobs: usize,
    max_queued_jobs: usize,
    exec_pool: QueryExecutionPool,
    pub(crate) coordinator_id: String,
    pub store: Arc<dyn JobStore>,
    pub options: JobOptions,
    pub(crate) uploads: uploads::Uploads,
    results: Results,
    lease: Option<Arc<lease::StateLease>>,
    // Only the local store may be accessed under active.
    hot: Arc<dyn JobStore>,
    active: Mutex<HashMap<String, Active>>,
    preflight_finished: parking_lot::Condvar,
    prune_in_flight: AtomicBool,
    last_prune_ms: AtomicU64,
}
struct DurableAttempt {
    writer: results::ResultWriter,
    logical_bytes: usize,
}

struct Active {
    pool_wait: Option<Instant>,
    pending_key: Option<String>,
    admitted: bool,
    // Serialize terminal writes with cancellation and reservation cleanup.
    // Never wait for this lock while holding active.
    publication: Arc<Mutex<()>>,
    tenant: String,
    subject: String,
    cluster: std::sync::Weak<crate::ClusterState>,
    flag: Arc<AtomicBool>,
    live: Option<Arc<live::LiveArrow>>,
    durable_mode: Option<bool>,
    attempt: Option<Arc<Mutex<DurableAttempt>>>,
    budget: goose_vector::ScanByteBudget,
    deadline: goose_vector::QueryDeadline,
    reason: Option<StopReason>,
    done: Arc<asyncband::event::ManualResetEvent>,
    timer: Option<tokio::task::AbortHandle>,
    attach_timer: Option<tokio::task::AbortHandle>,
}
impl Active {
    // Polling observes the current interval on a copy. Only transitions charge
    // the stored record, including cancellation and failures before dispatch.
    fn observe_pool_wait(&self, progress: &mut JobProgressDto) {
        if let Some(start) = self.pool_wait {
            let elapsed = start.elapsed().as_millis() as u64;
            progress.pool_wait_ms += elapsed;
        }
    }
    fn stop_timers(&mut self) {
        if let Some(timer) = self.timer.take() {
            timer.abort();
        }
        if let Some(timer) = self.attach_timer.take() {
            timer.abort();
        }
    }
}
impl Drop for Active {
    fn drop(&mut self) {
        self.stop_timers();
        if let Some(live) = self.live.take() {
            live.publish(false);
        }
        self.done.set();
    }
}
struct JobReservation {
    manager: Arc<JobManager>,
    id: String,
    published: bool,
}

impl Drop for JobReservation {
    fn drop(&mut self) {
        let Some(publication) = self.manager.publication(&self.id) else {
            return;
        };
        let _publishing = publication.lock();
        if self.published {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                if let Some(mut record) = self.manager.hot.get(&self.id)
                    && !record.state.terminal()
                {
                    record.finish(
                        JobState::Failed,
                        Some((
                            goose_ir::ErrorCode::Internal,
                            "Job execution interrupted".into(),
                        )),
                    );
                    let _ = self.manager.store.update(&record);
                }
            }));
        }
        self.manager.release(&self.id, false);
    }
}

fn runtime() -> tokio::runtime::Handle {
    tokio::runtime::Handle::try_current()
        .unwrap_or_else(|_| goose_io::io_runtime().handle().clone())
}
const UNATTACHED: &str = "Result stream was not attached in time";
const CANCELLED: &str = "Job cancelled";

#[derive(Clone, Copy, PartialEq, Eq)]
enum StopReason {
    Timeout,
    Unattached,
    Cancelled,
}

impl StopReason {
    fn error(self) -> ControlError {
        match self {
            Self::Timeout => ControlError::timeout("Job timed out"),
            Self::Unattached => ControlError::cancelled(UNATTACHED),
            Self::Cancelled => ControlError::cancelled(CANCELLED),
        }
    }
}

impl JobManager {
    pub fn in_memory(store: Arc<dyn JobStore>) -> Self {
        let options = JobOptions::default();
        let results = Results::memory(
            options.max_inline_result_bytes,
            options.max_cached_result_bytes,
        );
        Self::with_results(
            store,
            options,
            results,
            uploads::Uploads::default(),
            goose_io::new_run_id(),
            None,
        )
    }

    pub fn new(store: Arc<dyn JobStore>, options: JobOptions) -> exn::Result<Self, ControlError> {
        let tier = options.job_store_tier;
        JobStoreTier::resolve(
            tier.as_str(),
            options.scratch_dir.as_deref(),
            options.state_uri.as_deref(),
        )
        .map_err(ControlError::invalid_sql)?;
        let mut results = Results::new(
            options
                .scratch_dir
                .as_deref()
                .filter(|_| tier == JobStoreTier::Scratch),
            options.max_inline_result_bytes,
            options.max_cached_result_bytes,
        )?;
        let uploads = uploads::Uploads::new(
            options
                .scratch_dir
                .as_deref()
                .filter(|_| tier != JobStoreTier::ObjectStore),
        )?;
        let coordinator_id = goose_io::new_run_id();
        let mut lease = None;
        if tier == JobStoreTier::ObjectStore {
            let root = options
                .state_uri
                .as_deref()
                .expect("validated state URI")
                .trim_end_matches('/');
            let remote = Arc::new(
                goose_io::OpenDalObjectStore::from_uri(
                    root,
                    options.state_credentials.clone().unwrap_or_default(),
                )
                .map_err(ControlError::from_io)?,
            );
            let held = lease::StateLease::acquire(remote.clone(), root, coordinator_id.clone())?;
            held.watch(options.lease_check_interval);
            lease = Some(held);
            results.remote = Some(remote);
            results.lease = lease.clone();
        }
        Ok(Self::with_results(
            store,
            options,
            results,
            uploads,
            coordinator_id,
            lease,
        ))
    }

    fn with_results(
        hot: Arc<dyn JobStore>,
        options: JobOptions,
        results: Results,
        uploads: uploads::Uploads,
        coordinator_id: String,
        lease: Option<Arc<lease::StateLease>>,
    ) -> Self {
        let store: Arc<dyn JobStore> = match (&results.remote, &lease) {
            (Some(remote), Some(lease)) => Arc::new(store::ObjectStoreJobStore {
                hot: hot.clone(),
                remote: remote.clone(),
                coordinator_id: coordinator_id.clone(),
                lease: lease.clone(),
            }),
            _ => hot.clone(),
        };
        let max_concurrent_jobs = options.effective_max_concurrent_jobs();
        let max_queued_jobs = options.effective_max_queued_jobs();
        Self {
            store,
            hot,
            options,
            results,
            lease,
            uploads,
            submitted_jobs: AtomicU64::new(0),
            rejected_jobs: AtomicU64::new(0),
            max_concurrent_jobs,
            max_queued_jobs,
            exec_pool: QueryExecutionPool::new(max_concurrent_jobs),
            coordinator_id,
            active: Mutex::default(),
            preflight_finished: parking_lot::Condvar::new(),
            prune_in_flight: AtomicBool::new(false),
            last_prune_ms: AtomicU64::new(0),
        }
    }

    pub(crate) fn prune_expired_results(&self) {
        self.results.prune_expired_files(&*self.store);
    }

    fn maybe_run_throttled_prune(&self, control: &ControlPlane) {
        const PRUNE_INTERVAL_MS: u64 = 5_000;
        let _context = control.global.enter();
        let now_ms = control.global.monotonic_ns() / 1_000_000;
        let prev = self.last_prune_ms.load(Ordering::Relaxed);
        if prev != 0 && now_ms.saturating_sub(prev) < PRUNE_INTERVAL_MS {
            return;
        }
        if self
            .prune_in_flight
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
            .is_err()
        {
            return;
        }
        let _reset = PruneReset(&self.prune_in_flight);
        self.last_prune_ms.store(now_ms.max(1), Ordering::Relaxed);
        self.results.prune_expired_files(&*self.store);
        self.uploads.prune();
    }

    pub fn max_concurrent_jobs(&self) -> usize {
        self.max_concurrent_jobs
    }

    pub fn max_queued_jobs(&self) -> usize {
        self.max_queued_jobs
    }

    pub fn running_job_count(&self) -> usize {
        self.exec_pool.running_jobs()
    }

    pub fn queued_job_count(&self) -> usize {
        self.exec_pool.queued_jobs()
    }

    pub fn rejected_job_count(&self) -> u64 {
        self.rejected_jobs.load(Ordering::Relaxed)
    }
    fn publication(&self, id: &str) -> Option<Arc<Mutex<()>>> {
        self.active.lock().get(id).map(|a| a.publication.clone())
    }

    fn release(&self, id: &str, succeeded: bool) {
        // Keep the event reachable by wait() until the terminal write has finished.
        // Drop the entry outside the lock since it can abort a multipart upload.
        let Some(mut entry) = self.active.lock().remove(id) else {
            return;
        };
        if entry.pending_key.is_some() {
            self.preflight_finished.notify_all();
        }
        if let Some(stream) = entry.live.take() {
            stream.publish(succeeded);
        }
    }

    fn reserve<T>(
        self: &Arc<Self>,
        control: &ControlPlane,
        req: &JobRequest,
        prepare: impl FnOnce(&mut JobRecord) -> exn::Result<T, ControlError>,
    ) -> exn::Result<(JobRecord, Option<(JobReservation, T)>), ControlError> {
        let _context = control.global.enter();
        for statement in goose_sql::split_sql_statements(&req.sql) {
            goose_sql::parse_context_sql(&statement).map_err(ControlError::from_sql)?;
        }
        let mut hash = None;
        if req.idempotency_key.is_some() {
            let mut h = blake3::Hasher::new();
            let fingerprint = req
                .workspace
                .as_ref()
                .cloned()
                .unwrap_or_default()
                .canonical_digest();
            serde_json::to_writer(
                &mut h,
                &(
                    &req.sql,
                    &req.params,
                    fingerprint,
                    req.limits.timeout_ms,
                    req.limits.memory_limit,
                    req.limits.max_scan_bytes,
                    normalize_result_mode(req.result_mode.as_deref()),
                    &req.inputs,
                ),
            )
            .map_err(|e| ControlError::internal(e.to_string()))?;
            if req.read_only {
                h.update(b"read_only:1");
            }
            // The label alone cannot distinguish a managed owner named "adhoc".
            let kind = match &req.write_origin {
                goose_ir::WriteOriginWire::Adhoc => 0,
                goose_ir::WriteOriginWire::Managed(_) => 1,
                goose_ir::WriteOriginWire::Override => 2,
            };
            let label = req.write_origin.label();
            h.update(&[kind]);
            h.update(&(label.len() as u64).to_le_bytes());
            h.update(label.as_bytes());
            if let Some(mode) = req.stage_execution_mode {
                h.update(mode.as_str().as_bytes());
            }
            if let Some(limit) = req.limits.max_recursion_depth {
                h.update(b"max_recursion_depth");
                h.update(&limit.to_le_bytes());
            }
            if let Some(limit) = req.limits.max_inflight_reads {
                h.update(b"max_inflight_reads");
                h.update(&limit.get().to_le_bytes());
            }
            hash = Some(h.finalize().to_hex().to_string());
        }
        let read_limits =
            control.query_read_limits(req.workspace.as_ref(), req.limits.max_inflight_reads)?;
        let replay = |existing: JobRecord| {
            if existing.payload_hash != hash {
                exn::bail!(ControlError::conflict(IDEMPOTENCY_MISMATCH));
            }
            Ok((existing, None))
        };
        // Exhausting an epoch's sequence writes the lease, so issue the ID before
        // taking the active lock.
        let id = match &self.lease {
            Some(lease) => encode_job_id(u128::from(lease.next_id()?)),
            None => control.history.next_id(),
        };
        let mut active = self.active.lock();
        if let Some(key) = &req.idempotency_key {
            // Concurrent retries share the first submission even when it occupies the last slot.
            while active.values().any(|entry| {
                entry.tenant == req.tenant.id()
                    && entry.subject == control.principal.subject
                    && entry.pending_key.as_ref() == Some(key)
            }) {
                self.preflight_finished.wait(&mut active);
            }
            if let Some(existing) =
                self.hot
                    .find_for_owner(req.tenant.id(), &control.principal.subject, key)
                && (!existing.can_rebind() || existing.payload_hash != hash)
            {
                return replay(existing);
            }
        }
        if !matches!(
            req.result_mode.as_deref(),
            None | Some("auto" | "spill_parquet" | "stream" | "stream_arrow")
        ) {
            return Err(exn::Exn::new(ControlError::invalid_request(
                "Invalid result_mode",
            )));
        }
        if req.result_mode.as_deref() == Some("spill_parquet")
            && self.options.job_store_tier == JobStoreTier::Memory
        {
            exn::bail!(ControlError::invalid_request(
                "spill_parquet requires a scratch or object-store job store"
            ));
        }
        // Pair admission under the active lock with the drain's final cancellation sweep.
        if control.is_draining() {
            exn::bail!(ControlError::transport("Coordinator is draining"));
        }
        let mut job = JobRecord::new(id, req);
        job.state_id = self.state_id().map(str::to_owned);
        job.owner_subject = control.principal.subject.clone();
        let streaming = is_stream_result_mode(req.result_mode.as_deref());
        if streaming {
            job.result_uri = Some("stream://pending".into());
        }
        job.coordinator_id = self.coordinator_id.clone();
        let timeout = ceiling(req.limits.timeout_ms, self.options.default_timeout_ms);
        let deadline = goose_vector::QueryDeadline::after_ms(ceiling(
            timeout,
            control.principal.quota.max_timeout_ms,
        ));
        let flag = Arc::<AtomicBool>::default();
        let budget = goose_vector::ScanByteBudget::tracked_with_cancellation(
            ceiling(
                req.limits.max_scan_bytes,
                self.options.default_max_scan_bytes,
            ),
            Some(flag.clone()),
        );
        budget
            .set_read_limits(read_limits)
            .map_err(ControlError::from_io)?;
        // Preflight shares cancellation and read admission. Its byte ceiling is independent of
        // execution.
        let preflight = budget.with_stage_limit(ceiling(
            req.limits.max_scan_bytes,
            self.options.default_max_scan_bytes,
        ));
        let publication = Arc::new(Mutex::new(()));
        active.insert(
            job.job_id.clone(),
            Active {
                pool_wait: None,
                admitted: false,
                publication: publication.clone(),
                tenant: req.tenant.id().into(),
                subject: control.principal.subject.clone(),
                cluster: Arc::downgrade(&control.cluster),
                durable_mode: None,
                attempt: None,
                live: streaming.then(|| Arc::new(live::LiveArrow::new(flag.clone()))),
                budget,
                flag,
                deadline,
                reason: None,
                done: Arc::default(),
                timer: None,
                attach_timer: None,
                pending_key: req.idempotency_key.clone(),
            },
        );
        drop(active);
        let mut reservation = JobReservation {
            manager: self.clone(),
            id: job.job_id.clone(),
            published: false,
        };
        // The reservation owns the pending key even on a remote hit or a
        // payload conflict. Its Drop wakes retries on every early return.
        if self.results.remote.is_some()
            && let Some(key) = &req.idempotency_key
            && let Some(existing) =
                self.store
                    .find_for_owner(req.tenant.id(), &job.owner_subject, key)
            && (!existing.can_rebind() || existing.payload_hash != hash)
        {
            return replay(existing);
        }
        job.payload_hash = hash;
        let deadline_scope = deadline.enter();
        let deadline = goose_vector::QueryDeadline::current();
        let mut active = self.active.lock();
        let max_total = self
            .max_concurrent_jobs
            .saturating_add(self.max_queued_jobs);
        let global_admitted = active.values().filter(|entry| entry.admitted).count();
        if global_admitted >= max_total {
            self.rejected_jobs.fetch_add(1, Ordering::Relaxed);
            return Err(ControlError::new(
                goose_ir::ErrorCode::QuotaExceeded,
                format!(
                    "Server concurrency limit reached ({global_admitted}/{max_total} active and queued jobs); retry later"
                ),
            )
            .into());
        }
        if control.principal.quota.max_concurrency.is_some_and(|max| {
            active
                .values()
                .filter(|entry| {
                    entry.admitted
                        && entry.tenant == req.tenant.id()
                        && entry.subject == control.principal.subject
                })
                .count()
                >= max as usize
        }) {
            return Err(ControlError::new(
                goose_ir::ErrorCode::QuotaExceeded,
                "Principal concurrent job quota reached",
            )
            .into());
        }
        let entry = active.get_mut(&job.job_id).expect("pending reservation");
        entry.admitted = true;
        entry.deadline = deadline;
        drop(active);
        // Preflight and execution consume the same deadline. A deadline failure must
        // publish a terminal job even if a lower layer reports cancellation first.
        let prepared = if deadline.remaining_ms() == Some(0) {
            None
        } else {
            let _scope = preflight.enter();
            match prepare(&mut job) {
                Ok(value) => Some(value),
                Err(e)
                    if e.code == goose_ir::ErrorCode::Timeout
                        || deadline.remaining_ms() == Some(0) =>
                {
                    None
                }
                Err(e) => return Err(e),
            }
        };
        drop(deadline_scope);
        // The pending key still serializes retries while the remote claim is in flight.
        let _publishing = publication.lock();
        self.store.create(&job)?;
        self.submitted_jobs.fetch_add(1, Ordering::Relaxed);
        goose_io::execution_log::event("job_submitted", || {
            serde_json::json!({
                "job_id": job.job_id,
                "tenant": job.tenant_id,
                "state": "queued",
            })
        });
        log::info!(
            "job_submitted job_id={} tenant={} state=queued",
            job.job_id,
            job.tenant_id,
        );
        reservation.published = true;
        let timeout = deadline.remaining_ms();
        let Some(prepared) = prepared.filter(|_| timeout != Some(0)) else {
            job.finish_error(&StopReason::Timeout.error());
            self.store.update(&job)?;
            return Ok((job, None));
        };
        let timer = |delay: Duration, reason: StopReason, stream: Option<Arc<live::LiveArrow>>| {
            let manager = Arc::downgrade(self);
            let id = job.job_id.clone();
            runtime()
                .spawn(control.global.scope(async move {
                    if let Some(stream) = stream {
                        stream.wait_ready().await;
                    }
                    tokio::time::sleep(delay).await;
                    if let Some(manager) = manager.upgrade() {
                        let timed_out = id.clone();
                        match crate::spawn_control_cancel(move || manager.stop(&timed_out, reason))
                            .await
                        {
                            Ok(Ok(_)) => {}
                            Ok(Err(err)) => {
                                log::warn!("Failed to stop timed-out job {id}: {err}");
                            }
                            Err(err) => {
                                log::warn!("Timeout stop task failed for job {id}: {err}");
                            }
                        }
                    }
                }))
                .abort_handle()
        };
        let mut active = self.active.lock();
        let entry = active
            .get_mut(&job.job_id)
            .expect("reserved job remains active until publication");
        entry.timer = timeout.map(|ms| timer(Duration::from_millis(ms), StopReason::Timeout, None));
        entry.attach_timer = entry.live.clone().map(|stream| {
            timer(
                self.options.stream_attach_timeout,
                StopReason::Unattached,
                Some(stream),
            )
        });
        if entry.pending_key.take().is_some() {
            self.preflight_finished.notify_all();
        }
        Ok((job, Some((reservation, prepared))))
    }
    fn stop(&self, id: &str, reason: StopReason) -> exn::Result<JobRecord, ControlError> {
        let publication = self.publication(id);
        let _publishing = publication.as_ref().map(|lock| lock.lock());
        let mut active = self.active.lock();
        let Some(a) = active.get_mut(id) else {
            drop(active);
            return self
                .store
                .get(id)
                .ok_or_else(|| ControlError::table_not_found("Unknown job").into());
        };
        let mut job = self
            .hot
            .get(id)
            .ok_or_else(|| ControlError::table_not_found("Unknown job"))?;
        if job.state.terminal()
            || (reason == StopReason::Unattached
                && !a.live.as_ref().is_some_and(|live| live.cancel_unattached()))
        {
            return Ok(job);
        }
        let cluster = a.cluster.upgrade();
        let reason = *a.reason.get_or_insert(reason);
        a.flag.store(true, Ordering::Release);
        let queued = matches!(job.state, JobState::Queued);
        if queued {
            a.stop_timers();
            a.observe_pool_wait(&mut job.progress);
            a.pool_wait = None;
            job.finish_error(&reason.error());
        }
        drop(active);
        self.exec_pool.wake_all();
        if let Some(c) = cluster {
            c.wake_pool();
        }
        if queued {
            self.store.update(&job)?;
            // Release `_publishing` before dropping a removed queued task so its `JobReservation`
            // drop can acquire `publication` and immediately free the admission slot without
            // waiting for occupied execution threads.
            drop(_publishing);
            if let Some(task) = self.exec_pool.cancel_queued(id) {
                drop(task);
            }
        }
        Ok(job)
    }
    pub(crate) fn hot_record(&self, id: &str) -> Option<JobRecord> {
        self.hot.get(id)
    }
    pub(crate) fn live_record(&self, mut job: JobRecord) -> JobRecord {
        if !job.state.terminal() {
            if let Some(active) = self.active.lock().get(&job.job_id) {
                active.observe_pool_wait(&mut job.progress);
                job.observe_scan(&active.budget);
            } else if let Some(finished) = self.hot.get(&job.job_id) {
                // Publication can complete after the caller reads the running record.
                // The terminal record already contains the final observation.
                job = finished;
            }
        }
        job.bytes_scanned = job.bytes_scanned.max(job.progress.bytes_scanned);
        job.public()
    }
    pub async fn wait(&self, id: &str, timeout: Duration) -> Option<JobRecord> {
        let done = self.active.lock().get(id).map(|a| a.done.clone());
        if let Some(done) = done {
            let _ = tokio::time::timeout(timeout, done.wait()).await;
        }
        self.store.get(id).map(|job| self.live_record(job))
    }

    fn take_attempt(&self, id: &str) -> Option<Arc<Mutex<DurableAttempt>>> {
        self.active.lock().get_mut(id)?.attempt.take()
    }

    pub(crate) fn discard_attempt(&self, id: &str) {
        // Remote writer cleanup may block on storage. Release the active lock first.
        drop(self.take_attempt(id));
    }

    /// Each physical attempt starts with an empty unpublished writer. Dropping an
    /// earlier failed attempt releases both inline batches and scratch files.
    pub(crate) fn root_output(
        &self,
        id: &str,
        schema: &goose_ir::Schema,
    ) -> Option<goose_exec::engine::RootOutput> {
        let mut active = self.active.lock();
        let job = active.get_mut(id)?;
        let schema = Arc::new(schema.clone());
        if let Some(stream) = job.live.clone() {
            return Some(Arc::new(move |mut batch| {
                batch.schema = schema.clone();
                stream.push(&batch).map_err(|e| {
                    let error = goose_exec::ExecError::new(e.code, e.message.clone());
                    e.raise(error)
                })
            }));
        }
        let force = job.durable_mode?;
        let attempt = Arc::new(Mutex::new(DurableAttempt {
            writer: self.results.writer(id, &schema, force),
            logical_bytes: 0,
        }));
        let previous = job.attempt.replace(attempt.clone());
        let flag = job.flag.clone();
        drop(active);
        // Aborting a previous remote writer may block on storage.
        drop(previous);
        Some(Arc::new(move |mut batch| {
            if flag.load(Ordering::Acquire) {
                return Err(goose_exec::ExecError::cancelled(CANCELLED).into());
            }
            batch.schema = schema.clone();
            if batch.selection.is_some() {
                batch = batch.compact();
            }
            let mut output = attempt.lock();
            output.logical_bytes = output
                .logical_bytes
                .saturating_add(batch.logical_byte_size());
            output.writer.push(batch).map_err(|e| {
                let error = goose_exec::ExecError::new(e.code, e.message.clone());
                e.raise(error)
            })
        }))
    }

    pub(crate) fn emitted_rows(&self, id: &str) -> Option<usize> {
        let active = self.active.lock();
        let job = active.get(id)?;
        if let Some(live) = &job.live {
            return Some(live.rows.load(Ordering::Acquire));
        }
        let attempt = job.attempt.clone()?;
        drop(active);
        Some(attempt.lock().writer.rows())
    }

    pub(crate) fn live_output(&self, id: &str) -> Option<Arc<live::LiveArrow>> {
        self.active.lock().get(id)?.live.clone()
    }
    pub fn cancel_job(&self, id: &str) -> exn::Result<JobRecord, ControlError> {
        self.stop(id, StopReason::Cancelled)
    }

    /// Counts in-flight submissions, including requests binding before job publication.
    pub fn coordinator_id(&self) -> &str {
        &self.coordinator_id
    }

    /// Identifies the durable state root in object-store mode. It survives
    /// coordinator restarts, unlike the coordinator ID.
    pub fn state_id(&self) -> Option<&str> {
        self.lease.as_deref().map(lease::StateLease::state_id)
    }

    /// Whether a client-supplied coordinator scope names this coordinator or
    /// the state root it holds.
    pub(crate) fn in_scope(&self, scope: &str) -> bool {
        scope == self.coordinator_id || self.state_id() == Some(scope)
    }

    /// Resolves once a newer coordinator has taken the state root. The holder
    /// must then exit without draining, since every further state write fails.
    pub async fn lease_lost(&self) {
        match &self.lease {
            Some(lease) => lease.wait_lost().await,
            None => std::future::pending().await,
        }
    }

    /// Signal every reservation synchronously, including preflight and unattached streams.
    pub fn cancel_all(&self) {
        let mut active = self.active.lock();
        let cluster = active.values().find_map(|job| job.cluster.upgrade());
        for job in active.values_mut() {
            job.reason.get_or_insert(StopReason::Cancelled);
            job.flag.store(true, Ordering::Release);
            if let Some(stream) = &job.live {
                stream.cancel_unattached();
            }
        }
        drop(active);
        if let Some(cluster) = cluster {
            cluster.wake_pool();
        }
    }

    pub fn active_job_count(&self) -> usize {
        self.active.lock().len()
    }

    pub(crate) fn data(&self, r: &JobRecord) -> Result<ResultData, PageError> {
        self.results.open(r)
    }
    pub fn page(
        &self,
        r: &JobRecord,
        cursor: usize,
        limit: usize,
    ) -> Result<Vec<Vec<Value>>, results::PageError> {
        self.results.page(r, cursor, limit)
    }

    pub(crate) fn query_view(
        &self,
        r: &JobRecord,
        filters: &[view::ResultFilterSpec],
        sort: Option<&view::ResultSortSpec>,
    ) -> exn::Result<(ResultData, usize), ControlError> {
        self.results.query_view(
            r,
            filters,
            sort,
            self.options.max_input_rows,
            self.options.max_input_bytes,
        )
    }

    pub(crate) fn column_stats_filtered(
        &self,
        r: &JobRecord,
        filters: &[view::ResultFilterSpec],
    ) -> exn::Result<results::JobColumnStats, ControlError> {
        self.results.column_stats_filtered(
            r,
            filters,
            self.options.max_input_rows,
            self.options.max_input_bytes,
        )
    }

    fn bind_job_inputs(
        &self,
        control: &ControlPlane,
        req: &JobRequest,
    ) -> exn::Result<Vec<Arc<uploads::Upload>>, ControlError> {
        let mut pins = Vec::new();
        if req.inputs.is_empty() {
            return Ok(pins);
        }
        if req.inputs.len() > MAX_INPUTS_PER_JOB {
            exn::bail!(ControlError::invalid_sql(format!(
                "Too many cell inputs ({}); maximum is {MAX_INPUTS_PER_JOB}",
                req.inputs.len()
            )));
        }
        // Per-request workspace settings are untrusted: they may only tighten below the server cap.
        let max_rows = req
            .workspace
            .as_ref()
            .and_then(|w| w.limits.max_cell_input_rows)
            .map_or(self.options.max_input_rows, |req_cap| {
                req_cap.min(self.options.max_input_rows)
            });
        let max_bytes = req
            .workspace
            .as_ref()
            .and_then(|w| w.limits.max_cell_input_bytes)
            .map_or(self.options.max_input_bytes, |req_cap| {
                req_cap.min(self.options.max_input_bytes)
            });

        let mut seen_lower = std::collections::HashSet::with_capacity(req.inputs.len());
        let catalog_view = control.catalog_view();
        let active_db = req
            .workspace
            .as_ref()
            .and_then(|w| w.defaults.catalog.as_deref())
            .map(str::to_ascii_lowercase);

        {
            let state = control.catalog.read_state();
            let effective = state.session.effective_catalog();
            let is_sample_qualified = |full: &str, ns: Option<&str>| -> bool {
                let lower = full.to_ascii_lowercase();
                let ns_lower = ns.map(str::to_ascii_lowercase);
                lower.starts_with("sample.")
                    || ns_lower
                        .as_deref()
                        .is_some_and(|n| n == "sample" || n.starts_with("sample."))
            };
            let matches_name = |full: &str, ns: Option<&str>, alias: &str| -> bool {
                if full.eq_ignore_ascii_case(alias) {
                    return true;
                }
                let sample = is_sample_qualified(full, ns);
                if sample {
                    let active_matches = active_db.as_deref().is_some_and(|db| {
                        full.to_ascii_lowercase().starts_with(&format!("{db}."))
                            || ns.is_some_and(|n| n.eq_ignore_ascii_case(db))
                    });
                    if !active_matches {
                        return false;
                    }
                }
                full.rsplit('.')
                    .next()
                    .is_some_and(|leaf| leaf.eq_ignore_ascii_case(alias))
            };

            for alias in req.inputs.keys() {
                if !is_valid_cell_alias(alias) {
                    exn::bail!(ControlError::invalid_sql(format!(
                        "Invalid cell input alias '{alias}': expected SQL identifier [A-Za-z_][A-Za-z0-9_]*"
                    )));
                }
                let lower = alias.to_ascii_lowercase();
                if !seen_lower.insert(lower) {
                    exn::bail!(ControlError::invalid_sql(format!(
                        "Duplicate cell input alias '{alias}' (case-insensitive)"
                    )));
                }
                let conflicts_catalog_view = catalog_view
                    .tables
                    .iter()
                    .any(|t| matches_name(&t.name, t.namespace.as_deref(), alias))
                    || catalog_view.catalogs.iter().any(|(cat, members)| {
                        let cat_sample = cat.eq_ignore_ascii_case("sample")
                            || cat.to_ascii_lowercase().starts_with("sample.");
                        members.iter().any(|m| {
                            let fq = if m.contains('.') {
                                m.clone()
                            } else {
                                format!("{cat}.{m}")
                            };
                            if cat_sample {
                                matches_name(&fq, Some(cat.as_str()), alias)
                            } else {
                                fq.eq_ignore_ascii_case(alias)
                                    || m.rsplit('.')
                                        .next()
                                        .is_some_and(|leaf| leaf.eq_ignore_ascii_case(alias))
                            }
                        })
                    });
                let conflicts = conflicts_catalog_view
                    || state.session.catalog_table_exists(alias).unwrap_or(false)
                    || state.session.table_schema(alias).is_some()
                    || state
                        .registrations
                        .keys()
                        .any(|k| matches_name(k, None, alias))
                    || effective.keys().any(|k| matches_name(k, None, alias));
                if conflicts {
                    exn::bail!(ControlError::invalid_sql(format!(
                        "Cell input alias '{alias}' conflicts with an existing table or view in the workspace/catalog; rename the cell to avoid ambiguity"
                    )));
                }
            }
        }

        let mut total_rows: usize = 0;
        let mut total_bytes: usize = 0;
        // Stage descriptors are replicated to each worker. Charge each alias,
        // even when several aliases refer to the same retained result. Leave
        // space for encoding and decoding under the tighter execution limit.
        let width = control.cluster.healthy_workers().len();
        let mut stage_budget = {
            let session = control.catalog.read_session();
            let config = session.config();
            let broadcast = usize::try_from(config.broadcast_threshold_bytes).unwrap_or(usize::MAX);
            let memory = config.memory_limit_bytes.unwrap_or(usize::MAX);
            self.options
                .max_inline_result_bytes
                .min(broadcast / width.max(1))
                .min(memory / 5)
        };
        // Deduplicate cumulative row/byte accounting when multiple aliases (e.g. `cell_1` and
        // `orders_by_day`) reference the same upstream job_id.
        let mut counted_jobs: std::collections::HashSet<&str> =
            std::collections::HashSet::with_capacity(req.inputs.len());
        let mut bound_sources: Vec<(String, Arc<dyn goose_io::TableSource>)> =
            Vec::with_capacity(req.inputs.len());

        for (alias, upstream_id) in &req.inputs {
            if let Some(id) = upstream_id.strip_prefix("upload:") {
                let upload = self.uploads.lookup(control, id)?;
                bound_sources.push((alias.clone(), upload.open(alias, &self.options)?));
                pins.push(upload);
                continue;
            }
            if !is_valid_job_id(upstream_id) {
                exn::bail!(ControlError::invalid_sql("Invalid upstream job ID"));
            }
            let Some(upstream) = self.store.get(upstream_id) else {
                exn::bail!(ControlError::new(
                    goose_ir::ErrorCode::Expired,
                    format!(
                        "Materialized result for cell '{alias}' (job {upstream_id}) has expired or is no longer retained; re-run the upstream cell"
                    ),
                ));
            };
            if upstream.tenant_id != req.tenant.id()
                || upstream.owner_subject != control.principal.subject
            {
                exn::bail!(ControlError::access_denied(format!(
                    "Upstream job {upstream_id} for cell '{alias}' is not accessible to this caller"
                )));
            }
            if upstream.state != JobState::Succeeded {
                exn::bail!(ControlError::invalid_sql(format!(
                    "Upstream cell '{alias}' (job {upstream_id}) is in state {:?}, expected SUCCEEDED",
                    upstream.state
                )));
            }
            let rows = upstream.total_rows;
            let first_seen = counted_jobs.insert(upstream_id);
            if first_seen {
                total_rows = total_rows.saturating_add(rows);
            }
            if rows > max_rows || total_rows > max_rows {
                exn::bail!(ControlError::invalid_sql(format!(
                    "Upstream cell '{alias}' (job {upstream_id}: {rows} rows, cumulative {total_rows} rows) exceeds cell input row limit ({max_rows} rows). Add a LIMIT, aggregate earlier, or raise the server limit via server Goosefile (`set max_cell_input_rows = ...`) or `goose serve --max-cell-input-rows`."
                )));
            }
            let data = self.results.open(&upstream).map_err(|err| match err {
                PageError::Expired => ControlError::new(
                    goose_ir::ErrorCode::Expired,
                    format!(
                        "Materialized result for cell '{alias}' (job {upstream_id}) has expired; re-run the upstream cell"
                    ),
                ),
                PageError::Io(msg) => ControlError::internal(format!(
                    "Cannot open materialized result for cell '{alias}' (job {upstream_id}): {msg}"
                )),
            })?;
            let bytes = match upstream.result.total_bytes {
                Some(b) => b,
                None if rows == 0 => 0,
                None => data.actual_bytes().ok_or_else(|| {
                    ControlError::invalid_sql(format!(
                        "Cannot determine materialized byte size for upstream cell '{alias}' (job {upstream_id}); refusing to bypass byte limit ({max_bytes} bytes)"
                    ))
                })?,
            };
            if first_seen {
                total_bytes = total_bytes.saturating_add(bytes);
            }
            if bytes > max_bytes || total_bytes > max_bytes {
                exn::bail!(ControlError::invalid_sql(format!(
                    "Upstream cell '{alias}' (job {upstream_id}: {bytes} bytes, cumulative {total_bytes} bytes) exceeds cell input byte limit ({max_bytes} bytes). Add a LIMIT, aggregate earlier, or raise the server limit via server Goosefile (`set max_cell_input_bytes = ...`) or `goose serve --max-cell-input-bytes`."
                )));
            }
            bound_sources.push((
                alias.clone(),
                data.into_table_source(alias.clone(), &mut stage_budget),
            ));
        }

        let mut state = control.catalog.write_state();
        for (alias, source) in bound_sources {
            state.registrations.remove(&alias);
            state.session.register_table(alias, source);
        }
        state.memory_epoch = state.memory_epoch.wrapping_add(1);
        Ok(pins)
    }
    fn check_request<'a>(
        &self,
        control: &ControlPlane,
        req: &'a JobRequest,
    ) -> exn::Result<(goose_sql::BoundSql<'a>, Vec<bool>), ControlError> {
        control.authorize_write_origin(&req.write_origin)?;
        let bound = bind_params_mapped(&req.sql, &req.params)?;
        let statements = bound.statements();
        if statements.is_empty() {
            exn::bail!(ControlError::invalid_sql("SQL is empty"));
        }
        let stream = is_stream_result_mode(req.result_mode.as_deref());
        let stream_err_msg = if req.result_mode.as_deref() == Some("stream_arrow") {
            "stream_arrow requires a single read-only statement"
        } else {
            "stream result_mode requires a single read-only statement"
        };
        if stream && statements.len() != 1 {
            exn::bail!(ControlError::invalid_sql(stream_err_msg));
        }
        let scopes = &control.principal.scopes;

        let mut checks = Vec::with_capacity(statements.len());
        for &(offset, statement) in &statements {
            if let Err(error) = goose_sql::validate_sql_syntax(statement)
                && !goose_sql::mutates_temp_tables(statement)
            {
                let primary = error.span.map(|s| bound.original_span(s.offset(offset)));
                return Err(invalid_job_syntax(statement, &req.sql, primary).into());
            }
            let read_only = goose_sql::validate_read_only_sql(statement).is_ok();
            let is_maintain = !read_only
                && matches!(
                    goose_sql::parse_context_sql(statement),
                    Ok(Some(goose_sql::ContextStatement::Optimize { .. }))
                );
            if req.read_only && !read_only {
                return Err(ControlError::access_denied(
                    "Session is read-only; only read-only queries are allowed",
                )
                .into());
            }
            if stream && !read_only {
                return Err(ControlError::invalid_sql(stream_err_msg).into());
            }
            if self.options.read_only && !read_only {
                return Err(ControlError::access_denied(
                    "Server is running in read-only mode; only read-only queries are allowed",
                )
                .into());
            }
            if read_only {
                if !scopes.contains("query:read") {
                    return Err(ControlError::access_denied("Requires query:read").into());
                }
            } else if is_maintain {
                if !scopes.contains("query:maintain") && !scopes.contains("query:write") {
                    return Err(ControlError::access_denied(
                        "Requires query:maintain or query:write",
                    )
                    .into());
                }
            } else if !scopes.contains("query:write") {
                return Err(ControlError::access_denied("Requires query:write").into());
            }
            checks.push(read_only);
        }
        if control.catalog.read_session().is_read_only() && checks.contains(&false) {
            exn::bail!(ControlError::access_denied("Workspace is read-only"));
        }
        if let Some(spec) = &req.workspace {
            control.authorize_workspace(spec)?;
            if spec.defaults.read_only == Some(true) && checks.contains(&false) {
                exn::bail!(ControlError::access_denied("Workspace is read-only"));
            }
        }
        Ok((bound, checks))
    }

    fn session_for_request(control: &ControlPlane, req: &mut JobRequest) -> ControlPlane {
        if control.tenant.is_some() || req.tenant.is_default() {
            req.tenant = control.tenant();
        }
        let mut workspace_recursion_ceiling = control
            .catalog
            .read_session()
            .runtime_context()
            .workspace_limits()
            .max_recursion_depth
            .filter(|&v| v > 0);
        if let Some(spec) = &req.workspace {
            let limits = goose_dataframe::context::workspace_limits(spec);
            req.limits.timeout_ms = ceiling(req.limits.timeout_ms, limits.timeout_ms);
            req.limits.max_scan_bytes = ceiling(req.limits.max_scan_bytes, limits.max_scan_bytes);
            req.limits.max_inflight_reads = req
                .limits
                .max_inflight_reads
                .into_iter()
                .chain(
                    limits
                        .max_inflight_reads
                        .and_then(std::num::NonZeroU32::new),
                )
                .min();
            workspace_recursion_ceiling = workspace_recursion_ceiling
                .into_iter()
                .chain(limits.max_recursion_depth.filter(|&v| v > 0))
                .min();
        }
        let quota = &control.principal.quota;
        req.read_only |= req.sandbox.read_only;
        req.limits.timeout_ms = ceiling(
            ceiling(req.limits.timeout_ms, quota.max_timeout_ms),
            req.sandbox.timeout_ms,
        );
        req.limits.max_scan_bytes = ceiling(
            ceiling(req.limits.max_scan_bytes, quota.max_scan_bytes),
            req.sandbox.max_scan_bytes,
        );
        req.limits.memory_limit = ceiling(
            ceiling(req.limits.memory_limit, quota.max_memory_bytes),
            req.sandbox.max_memory_bytes,
        );
        let recursion_ceiling = quota
            .max_recursion_depth
            .filter(|&v| v > 0)
            .into_iter()
            .chain(
                control
                    .jobs
                    .options
                    .default_max_recursion_depth
                    .filter(|&v| v > 0),
            )
            .chain(workspace_recursion_ceiling)
            .chain(req.sandbox.max_recursion_depth.filter(|&v| v > 0))
            .min();
        let restricted = req.read_only
            || control.jobs.options.read_only
            || control.auth_state().requires_auth()
            || !control.principal.scopes.contains("query:write");
        req.limits.max_recursion_depth = clamp_recursion_depth(
            req.limits.max_recursion_depth,
            recursion_ceiling,
            restricted,
        );
        let overlay = control.session_overlay_with_tenant(req.tenant.clone());
        let effective_ceiling = recursion_ceiling
            .or_else(|| restricted.then_some(DEFAULT_RESTRICTED_MAX_RECURSION_DEPTH));
        if let Some(cap) = effective_ceiling {
            overlay
                .catalog
                .write_state()
                .session
                .clamp_max_recursion_depth(cap);
        }
        overlay
    }

    fn configure_session(
        &self,
        control: &ControlPlane,
        req: &JobRequest,
    ) -> exn::Result<Vec<Arc<uploads::Upload>>, ControlError> {
        if let Some(spec) = &req.workspace {
            control.apply_remote_workspace(spec)?;
        }
        {
            let session = &mut control.catalog.write_state().session;
            session.set_write_origin(req.write_origin.clone());
            if let Some(mode) = req.stage_execution_mode {
                session.set_stage_execution_mode(mode);
            }
            if let Some(limit) = req.limits.max_recursion_depth {
                session.set_max_recursion_depth(limit);
            }
            if let Some(memory) = req.limits.memory_limit {
                session.clamp_memory_limit(usize::try_from(memory).unwrap_or(usize::MAX));
            }
            if req.sandbox != goose_dataframe::context::SessionSandbox::default() {
                session.merge_sandbox(req.sandbox);
            }
        }
        self.bind_job_inputs(control, req)
    }

    pub(crate) fn dry_run(
        &self,
        control: &ControlPlane,
        mut req: JobRequest,
    ) -> exn::Result<QueryPreview, ControlError> {
        let _context = control.global.enter();
        let control = Self::session_for_request(control, &mut req);
        let _tenant = control.enter_tenant();
        let _limits = control.enter_inspection_limits(req.limits.timeout_ms);
        let deadline = goose_vector::QueryDeadline::current();
        if deadline.remaining_ms() == Some(0) {
            exn::bail!(StopReason::Timeout.error());
        }
        let (bound, checks) = self.check_request(&control, &req)?;
        let budget = goose_vector::ScanByteBudget::tracked(ceiling(
            req.limits.max_scan_bytes,
            self.options.default_max_scan_bytes,
        ));
        budget
            .set_read_limits(
                control.query_read_limits(req.workspace.as_ref(), req.limits.max_inflight_reads)?,
            )
            .map_err(ControlError::from_io)?;
        let _scan = budget.enter();
        let _pins = self.configure_session(&control, &req)?;
        let mut preview = QueryPreview {
            read_only: !checks.contains(&false),
            bytes: Some(0),
            ..Default::default()
        };
        control.check_job_script(&bound, Some(&mut preview))?;
        if deadline.remaining_ms() == Some(0) {
            exn::bail!(StopReason::Timeout.error());
        }
        Ok(preview)
    }

    pub fn submit(
        self: &Arc<Self>,
        control: ControlPlane,
        mut req: JobRequest,
    ) -> exn::Result<JobRecord, ControlError> {
        let _context = control.global.enter();
        let control = Self::session_for_request(&control, &mut req);
        let _tenant = control.enter_tenant();
        let (bound, checks) = self.check_request(&control, &req)?;
        let capture_final_read =
            !is_stream_result_mode(req.result_mode.as_deref()) && checks.last() == Some(&true);
        let (r, reservation) = self.reserve(&control, &req, |job| {
            let control = control.clone();
            let pins = self.configure_session(&control, &req)?;
            if checks.len() > 1 && checks.contains(&false) {
                control.check_job_script(&bound, None)?;
            } else {
                for ((_, statement), read_only) in bound.statements().into_iter().zip(checks) {
                    control.check_job_statement(statement, read_only)?;
                }
            }
            job.stage_execution_mode = Some(
                control
                    .catalog
                    .read_session()
                    .config()
                    .stage_execution_mode
                    .as_str()
                    .into(),
            );
            Ok((control, pins))
        })?;
        if let Some((guard, (control, pins))) = reservation {
            let id = r.job_id.clone();
            let m = self.clone();
            if let Err(err) = self.exec_pool.submit(Some(id.clone()), move || {
                let _reservation = (guard, pins);
                if let Err(e) = m.run(&control, &id, req, None, capture_final_read) {
                    log::debug!("Job {id}: {e}");
                }
                drop(_reservation);
                m.maybe_run_throttled_prune(&control);
            }) {
                return Err(ControlError::transport(format!(
                    "Failed to spawn query execution worker: {err}"
                ))
                .into());
            }
        }
        Ok(r)
    }
    pub fn execute(
        self: &Arc<Self>,
        control: &ControlPlane,
        sql: &str,
        max_rows: Option<usize>,
    ) -> exn::Result<QueryExecutionResponse, ControlError> {
        let mut req = JobRequest::sql(sql);
        req.tenant = control.tenant();
        let _tenant = req.tenant.enter();
        let (record, _reservation) = self.reserve(control, &req, |job| {
            job.stage_execution_mode = Some(
                control
                    .catalog
                    .read_session()
                    .config()
                    .stage_execution_mode
                    .as_str()
                    .into(),
            );
            Ok(())
        })?;
        let (flag, deadline) = self
            .active
            .lock()
            .get(&record.job_id)
            .map(|a| (Some(a.flag.clone()), a.deadline))
            .unwrap_or((None, goose_vector::QueryDeadline::current()));
        let _slot = self
            .exec_pool
            .acquire_sync_slot(flag.as_deref(), deadline)?;
        let res = self.run(control, &record.job_id, req, max_rows, false);
        drop(_slot);
        drop(_reservation);
        self.results.prune_expired_files(&*self.store);
        res
    }
    fn update_active(
        &self,
        id: &str,
        mutate: impl FnOnce(&mut Active, &mut JobRecord),
    ) -> exn::Result<(), ControlError> {
        let mut active = self.active.lock();
        let a = active
            .get_mut(id)
            .ok_or_else(|| ControlError::cancelled(CANCELLED))?;
        if let Some(reason) = a.reason {
            exn::bail!(reason.error());
        }
        let mut j = self
            .hot
            .get(id)
            .ok_or_else(|| ControlError::table_not_found("Unknown job"))?;
        a.observe_pool_wait(&mut j.progress);
        mutate(a, &mut j);
        self.hot.update(&j)
    }
    pub(crate) fn waiting(
        &self,
        id: &str,
        need: usize,
        state: JobState,
    ) -> exn::Result<(), ControlError> {
        self.update_active(id, |a, j| {
            a.pool_wait = Some(Instant::now());
            j.state = state;
            j.progress.routing_reason = None;
            j.progress.active_workers = 0;
            j.progress.phase = format!("{state:?}").to_ascii_lowercase();
            j.needed_workers = need;
            j.routing_mode = Some(RoutingMode::DistributedCluster);
        })
    }
    pub(crate) fn routed(
        &self,
        id: &str,
        mode: RoutingMode,
        workers: usize,
        estimated_bytes: Option<u64>,
        reason: &'static str,
    ) -> exn::Result<(), ControlError> {
        self.update_active(id, |a, j| {
            a.pool_wait = None;
            j.progress.routing_reason = Some(reason.into());
            j.state = JobState::Running;
            j.progress.phase = "running".into();
            j.progress.active_workers = workers;
            if estimated_bytes.is_some() {
                j.progress.estimated_scan_bytes = estimated_bytes;
            }
            j.routing_mode = Some(mode);
            j.needed_workers = workers;
        })
    }
    fn run(
        &self,
        control: &ControlPlane,
        id: &str,
        req: JobRequest,
        max_rows: Option<usize>,
        capture_final_read: bool,
    ) -> exn::Result<QueryExecutionResponse, ControlError> {
        let _context = control.global.enter();
        let _tenant = req.tenant.enter();
        let (flag, deadline, budget, publish_lock) = {
            let active = self.active.lock();
            let mut r = self
                .hot
                .get(id)
                .ok_or_else(|| ControlError::table_not_found("Unknown job"))?;
            let Some(a) = active.get(id) else {
                let code = r
                    .error_code
                    .as_deref()
                    .and_then(goose_ir::ErrorCode::from_str_name)
                    .unwrap_or(goose_ir::ErrorCode::Cancelled);
                exn::bail!(ControlError::new(
                    code,
                    r.error.unwrap_or_else(|| CANCELLED.into())
                ));
            };
            if let Some(reason) = a.reason {
                exn::bail!(reason.error());
            }
            r.started_at_ms = Some(now_epoch_ms());
            if control.cluster.pool.get().is_none() {
                r.state = JobState::Running;
                r.progress.phase = "running".into();
            }
            self.hot.update(&r)?;
            (
                a.flag.clone(),
                a.deadline,
                a.budget.clone(),
                a.publication.clone(),
            )
        };
        let live = self.live_output(id);
        let deadline_scope = deadline.enter();
        let deadline = goose_vector::QueryDeadline::current();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            if deadline.remaining_ms() == Some(0) {
                exn::bail!(StopReason::Timeout.error());
            }
            let bound = bind_params_mapped(&req.sql, &req.params)?;
            let statements = bound.statements();
            let (last, prelude) = statements
                .split_last()
                .ok_or_else(|| ControlError::invalid_sql("SQL is empty"))?;
            let limit = ceiling(
                req.limits.max_scan_bytes,
                self.options.default_max_scan_bytes,
            );
            if !prelude.is_empty() {
                budget.register_scan_plan(|| None);
            }
            let _scan = budget.enter();
            let execute = |&(offset, statement): &(usize, &str), rows, query_id: &str| {
                control
                    .execute_sql_with_job(
                        query_id,
                        statement,
                        rows,
                        Some(flag.clone()),
                        limit,
                        Some(id),
                    )
                    .map_err(|e| ControlError::in_script(e, &bound, offset))
            };
            // Give each history entry its own cursor. The final query shares the job ID.
            let mut sources = Vec::new();
            for statement in prelude {
                let response = execute(statement, Some(0), &control.history.next_id())?;
                sources.extend(response.referenced_tables.unwrap_or_default());
            }
            if capture_final_read && let Some(active) = self.active.lock().get_mut(id) {
                active.durable_mode = Some(req.result_mode.as_deref() == Some("spill_parquet"));
            }
            let result = execute(last, max_rows, id);
            // Drop an unpublished writer before waiters observe cancellation or failure.
            let attempt = self.take_attempt(id);
            let mut q = result?;
            q.referenced_tables.get_or_insert_default().extend(sources);
            let mut bytes = q.batches.iter().map(|b| b.logical_byte_size()).sum();
            let uri = if let Some(stream) = &live {
                for batch in &q.batches {
                    stream.push(batch)?;
                }
                stream.start_empty(&q.schema)?;
                stream.finish_encoder()?;
                q.total_rows = stream.rows.load(Ordering::Relaxed);
                bytes = stream.bytes.load(Ordering::Relaxed);
                Some("stream://consumed".into())
            } else if let Some(attempt) = attempt {
                let attempt = Arc::try_unwrap(attempt)
                    .map_err(|_| ControlError::internal("Unfinished root output producer"))?
                    .into_inner();
                q.total_rows = attempt.writer.rows();
                bytes = attempt.logical_bytes;
                attempt.writer.finish(&self.results)?
            } else {
                self.results.save(
                    id,
                    &q,
                    req.result_mode.as_deref() == Some("spill_parquet"),
                    &flag,
                )?
            };
            Ok::<_, exn::Exn<ControlError>>((q, uri, bytes))
        }))
        .unwrap_or_else(|_| Err(exn::Exn::new(ControlError::internal("Job worker panicked"))));
        if let Some(out) = &req.sandbox_out {
            let final_sandbox = control.catalog.read_session().sandbox();
            out.lock().merge(final_sandbox);
        }
        // Roll back saved batches only while they are known to be unpublished.
        struct Publication<'a> {
            results: &'a Results,
            id: &'a str,
            keep: bool,
        }
        impl Drop for Publication<'_> {
            fn drop(&mut self) {
                if !self.keep {
                    self.results.discard(self.id);
                }
            }
        }
        let mut publication = Publication {
            results: &self.results,
            id,
            keep: false,
        };
        // Source versions may stat remote objects and hash local files. Resolve them before
        // taking the state lock shared by every tenant's submit, cancel, wait and status call.
        let source_versions = match &result {
            Ok((q, _, _)) if q.committed || !flag.load(Ordering::Acquire) => {
                let input_aliases: std::collections::BTreeSet<String> =
                    req.inputs.keys().cloned().collect();
                crate::notebooks::collect_source_versions(
                    control,
                    q.referenced_tables.as_deref().unwrap_or_default(),
                    &input_aliases,
                )
            }
            _ => Vec::new(),
        };
        // Cleanup and failure publication must outlive the query deadline.
        drop(deadline_scope);
        let _publishing = publish_lock.lock();
        let mut active = self.active.lock();
        let a = active
            .get_mut(id)
            .ok_or_else(|| ControlError::cancelled(CANCELLED))?;
        let mut r = self
            .hot
            .get(id)
            .ok_or_else(|| ControlError::table_not_found("Unknown job"))?;
        if deadline.remaining_ms() == Some(0) {
            a.reason.get_or_insert(StopReason::Timeout);
        }
        if flag.load(Ordering::Acquire)
            && live
                .as_ref()
                .is_some_and(|s| s.disconnected.load(Ordering::Acquire))
        {
            a.reason.get_or_insert(StopReason::Cancelled);
        }
        a.observe_pool_wait(&mut r.progress);
        r.observe_scan(&budget);
        let reason = a.reason;
        drop(active);
        // A queued cancellation already published the terminal record.
        let cancelled_while_queued = r.state.terminal();
        let answer = match result {
            _ if cancelled_while_queued => Err(exn::Exn::new(
                reason.unwrap_or(StopReason::Cancelled).error(),
            )),
            Ok((q, uri, bytes)) if reason.is_none() || q.committed => {
                r.routing_mode = Some(q.routing_mode);
                r.total_rows = q.total_rows;
                r.result.total_rows = Some(q.total_rows);
                r.result.total_bytes = Some(bytes);
                r.result.chunk_count = q.total_rows.div_ceil(CHUNK_ROWS);
                if let Some(profile) = &q.profile {
                    fn count_leaves(node: &ProfileNodeDto) -> (u64, u64) {
                        if node.children.is_empty() {
                            return (node.metrics.rows_out, node.metrics.morsels_processed);
                        }
                        node.children
                            .iter()
                            .map(count_leaves)
                            .fold((0, 0), |(a, b), (c, d)| (a + c, b + d))
                    }
                    let (rows, splits) = count_leaves(profile);
                    r.progress.rows_scanned = r.progress.rows_scanned.max(rows);
                    r.progress.splits_done = r.progress.splits_done.max(splits);
                    r.progress.splits_total = r.progress.splits_total.max(r.progress.splits_done);
                }
                r.progress.total_stages =
                    r.progress.total_stages.max(u64::from(q.profile.is_some()));
                r.progress.current_stage = r.progress.total_stages;
                r.progress.spilled_bytes = r.progress.spilled_bytes.max(q.spilled_bytes);
                r.wall_ms = q.wall_ms;
                r.bytes_scanned = q.bytes_scanned;
                r.pruned_files = q.pruned_files;
                r.file_counts_incomplete = q.file_counts_incomplete;
                r.result_cache_hit = q.result_cache_hit;
                r.pruned_row_groups = q.pruned_row_groups;
                r.columns = q.columns.clone();
                r.logical_plan = Some(q.logical_plan.clone());
                r.optimized_plan = Some(q.optimized_plan.clone());
                r.physical_plan = Some(q.physical_plan.clone());
                r.rbo_trace = q.rbo_trace.clone();
                r.encode_report = q.aggregated_encode_report();
                r.sink_summary = q.sink_summary.clone();
                r.profile = q.profile.clone();
                r.explain_text = q.explain_text.clone();
                r.result_uri = uri;
                r.source_versions = source_versions;
                r.finish(JobState::Succeeded, None);
                Ok(q)
            }
            other => {
                let err = if let Some(reason) = reason {
                    exn::Exn::new(reason.error())
                } else if let Err(e) = other {
                    e
                } else {
                    exn::Exn::new(ControlError::cancelled(CANCELLED))
                };
                r.sql_location = err.sql_location.clone();
                let mut report = err.error_report();
                report.context.merge_missing(&goose_ir::ErrorContext {
                    query_id: Some(id.to_string()),
                    ..Default::default()
                });
                r.error_detail = Some(Box::new(crate::http_protocol::sanitize_http_error_detail(
                    crate::error::ErrorDetailDto::from_report(&report),
                )));
                r.finish_error(&err);
                Err(err)
            }
        };
        publication.keep = true;
        let mut update = if cancelled_while_queued {
            Ok(())
        } else {
            // A committed mutation cannot be rolled back on a publication timeout.
            let _deadline = answer
                .as_ref()
                .is_ok_and(|q| !q.committed)
                .then(|| deadline.enter());
            self.store.update(&r)
        };
        // The object store caches the CAS winner or marks an uncertain failure.
        // For single-tier stores the hot record is the authoritative readback.
        if update.is_ok() {
            publication.keep = answer.is_ok();
        } else if let Some(saved) = self.hot.get(id)
            && saved.job_id == id
            && !saved.publication_uncertain
            && (saved.state.terminal() || self.lease.is_none())
        {
            publication.keep = saved.state == JobState::Succeeded;
            if saved.same_result(&r) {
                update = Ok(());
            }
        }
        drop(publication);
        self.release(id, update.is_ok() && answer.is_ok());
        update?;
        answer
    }
}

fn ceiling(request: Option<u64>, configured: Option<u64>) -> Option<u64> {
    match (request, configured) {
        (Some(a), Some(b)) => Some(a.min(b)),
        _ => request.or(configured),
    }
}

const DEFAULT_RESTRICTED_MAX_RECURSION_DEPTH: u64 = 10_000;

/// Monotonically clamps a requested `max_recursion_depth` against server/principal ceilings.
/// `0` (unlimited) is never permitted when a positive ceiling exists or in restricted sessions.
fn clamp_recursion_depth(
    requested: Option<u64>,
    ceiling: Option<u64>,
    restricted: bool,
) -> Option<u64> {
    let cap = ceiling
        .filter(|&v| v > 0)
        .or_else(|| restricted.then_some(DEFAULT_RESTRICTED_MAX_RECURSION_DEPTH));
    match (requested, cap) {
        (Some(0), Some(cap)) => Some(cap),
        (Some(0), None) => Some(0),
        (Some(req), Some(cap)) => Some(req.min(cap)),
        (Some(req), None) => Some(req),
        (None, Some(cap)) => Some(cap),
        (None, None) => None,
    }
}

struct PruneReset<'a>(&'a AtomicBool);

impl Drop for PruneReset<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}
pub fn bind_params(
    sql: &str,
    params: &BTreeMap<String, Value>,
) -> exn::Result<String, ControlError> {
    Ok(bind_params_mapped(sql, params)?.sql.into_owned())
}

fn bind_params_mapped<'a>(
    sql: &'a str,
    params: &BTreeMap<String, Value>,
) -> exn::Result<goose_sql::BoundSql<'a>, ControlError> {
    for (name, value) in params {
        if let Value::Object(map) = value {
            let _ = bind_typed_param(name, map)?;
        }
    }
    goose_sql::bind_named_literals_mapped(sql, |name| {
        let v = params.get(name).ok_or_else(|| {
            goose_sql::SqlError::invalid_sql(format!("Missing parameter '{name}'"))
        })?;
        match v {
            Value::String(s) => Ok(format!("'{}'", s.replace('\'', "''"))),
            Value::Number(n) if n.as_u64().is_some_and(|i| i > i64::MAX as u64) => {
                Ok(format!("CAST('{n}' AS UINT64)"))
            }
            Value::Number(n) => Ok(n.to_string()),
            Value::Bool(b) => Ok(if *b { "TRUE" } else { "FALSE" }.into()),
            Value::Null => Ok("NULL".into()),
            Value::Object(map) => bind_typed_param(name, map)
                .map_err(|e| exn::Exn::new(goose_sql::SqlError::new(e.code, e.message.clone()))),
            _ => exn::bail!(goose_sql::SqlError::type_mismatch(format!(
                "Parameter '{name}' must be scalar or a typed parameter object"
            ))),
        }
    })
    .map_err(ControlError::from_sql)
}

fn bind_typed_param(
    name: &str,
    map: &serde_json::Map<String, Value>,
) -> exn::Result<String, ControlError> {
    if map.len() != 2 || !map.contains_key("type") || !map.contains_key("value") {
        exn::bail!(ControlError::invalid_request(format!(
            "Parameter '{name}' typed object must contain only 'type' and 'value' fields"
        )));
    }
    let Some(raw_type) = map.get("type").and_then(Value::as_str) else {
        exn::bail!(ControlError::invalid_request(format!(
            "Parameter '{name}' typed object 'type' must be a string"
        )));
    };
    let value = map.get("value").expect("checked contains_key");
    let ty = raw_type.trim().to_ascii_uppercase();
    if ty.is_empty() {
        exn::bail!(ControlError::invalid_request(format!(
            "Parameter '{name}' typed object 'type' must not be empty"
        )));
    }

    if let Some(spec) = parse_decimal_type(&ty, name)? {
        if value.is_null() {
            let (p, s) = match spec {
                DecimalSpec::Auto => (38, 0),
                DecimalSpec::Fixed(p, s) => (p, s),
            };
            return Ok(format!("CAST(NULL AS DECIMAL({p}, {s}))"));
        }
        let raw = value_as_numeric_text(name, value, &ty)?;
        let (p, s) = validate_decimal_literal(name, &raw, spec)?;
        return Ok(format!("CAST('{raw}' AS DECIMAL({p}, {s}))"));
    }

    let canonical_sql_type = match ty.as_str() {
        "BOOL" | "BOOLEAN" => "BOOLEAN",
        "INT8" | "TINYINT" => "TINYINT",
        "INT16" | "SMALLINT" => "SMALLINT",
        "INT32" | "INT" | "INTEGER" => "INTEGER",
        "INT64" | "BIGINT" => "BIGINT",
        "UINT8" => "UINT8",
        "UINT16" => "UINT16",
        "UINT32" => "UINT32",
        "UINT64" => "UINT64",
        "FLOAT" | "FLOAT4" | "FLOAT32" | "REAL" => "REAL",
        "DOUBLE" | "FLOAT8" | "FLOAT64" => "DOUBLE",
        "STRING" | "VARCHAR" | "TEXT" => "VARCHAR",
        "DATE" => "DATE",
        "TIMESTAMP" => "TIMESTAMP",
        "TIMESTAMPTZ" | "TIMESTAMP WITH TIME ZONE" => "TIMESTAMPTZ",
        "BINARY" | "VARBINARY" | "BLOB" | "BYTEA" => "VARBINARY",
        "VARIANT" | "JSON" | "JSONB" => "VARIANT",
        _ => {
            exn::bail!(ControlError::invalid_request(format!(
                "Unsupported parameter type '{raw_type}' for parameter '{name}'"
            )));
        }
    };

    if value.is_null() {
        return Ok(format!("CAST(NULL AS {canonical_sql_type})"));
    }

    match canonical_sql_type {
        "BOOLEAN" => {
            let b = match value {
                Value::Bool(b) => *b,
                Value::String(s) if s.eq_ignore_ascii_case("true") => true,
                Value::String(s) if s.eq_ignore_ascii_case("false") => false,
                _ => exn::bail!(ControlError::invalid_request(format!(
                    "Invalid BOOLEAN value for parameter '{name}'"
                ))),
            };
            Ok(if b { "TRUE" } else { "FALSE" }.to_owned())
        }
        "TINYINT" => parse_int_param::<i8>(name, value, "TINYINT"),
        "SMALLINT" => parse_int_param::<i16>(name, value, "SMALLINT"),
        "INTEGER" => parse_int_param::<i32>(name, value, "INTEGER"),
        "BIGINT" => parse_int_param::<i64>(name, value, "BIGINT"),
        "UINT8" => parse_uint_param::<u8>(name, value, "UINT8"),
        "UINT16" => parse_uint_param::<u16>(name, value, "UINT16"),
        "UINT32" => parse_uint_param::<u32>(name, value, "UINT32"),
        "UINT64" => parse_uint_param::<u64>(name, value, "UINT64"),
        "REAL" => parse_float_param::<f32>(name, value, "REAL"),
        "DOUBLE" => parse_float_param::<f64>(name, value, "DOUBLE"),
        "VARCHAR" => {
            let Some(s) = value.as_str() else {
                exn::bail!(ControlError::invalid_request(format!(
                    "Invalid STRING value for parameter '{name}': expected string"
                )));
            };
            Ok(format!("'{}'", s.replace('\'', "''")))
        }
        "DATE" => {
            let s = expect_param_str(name, value, "DATE")?;
            validate_iso_date(s).ok_or_else(|| {
                ControlError::invalid_request(format!(
                    "Invalid DATE value '{s}' for parameter '{name}' (expected YYYY-MM-DD)"
                ))
            })?;
            Ok(format!("DATE '{s}'"))
        }
        "TIMESTAMP" => {
            let s = expect_param_str(name, value, "TIMESTAMP")?;
            let normalized = normalize_iso_timestamp(s, false).ok_or_else(|| {
                ControlError::invalid_request(format!(
                    "Invalid TIMESTAMP value '{s}' for parameter '{name}'"
                ))
            })?;
            Ok(format!("TIMESTAMP '{normalized}'"))
        }
        "TIMESTAMPTZ" => {
            let s = expect_param_str(name, value, "TIMESTAMPTZ")?;
            let normalized = normalize_iso_timestamp(s, true).ok_or_else(|| {
                ControlError::invalid_request(format!(
                    "Invalid TIMESTAMPTZ value '{s}' for parameter '{name}'"
                ))
            })?;
            Ok(format!("TIMESTAMPTZ '{normalized}'"))
        }
        "VARBINARY" => {
            let s = expect_param_str(name, value, "BINARY")?;
            let hex = s
                .strip_prefix("0x")
                .or_else(|| s.strip_prefix("0X"))
                .unwrap_or(s);
            if !hex.len().is_multiple_of(2) || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                exn::bail!(ControlError::invalid_request(format!(
                    "Invalid BINARY value for parameter '{name}': expected even-length hex string"
                )));
            }
            Ok(format!("X'{hex}'"))
        }
        "VARIANT" => {
            let json_text = match (ty.as_str(), value) {
                ("JSON" | "JSONB", Value::String(raw)) => {
                    serde_json::from_str::<Value>(raw).map_err(|e| {
                        ControlError::invalid_request(format!(
                            "Invalid {ty} value for parameter '{name}': {e}"
                        ))
                    })?;
                    raw.clone()
                }
                _ => value.to_string(),
            };
            goose_ir::variant::parse_json(&json_text).map_err(|e| {
                ControlError::invalid_request(format!(
                    "Invalid VARIANT value for parameter '{name}': {e}"
                ))
            })?;
            Ok(format!("PARSE_JSON('{}')", json_text.replace('\'', "''")))
        }
        _ => unreachable!(),
    }
}

fn expect_param_str<'a>(
    name: &str,
    value: &'a Value,
    ty: &str,
) -> exn::Result<&'a str, ControlError> {
    value.as_str().map(str::trim).ok_or_else(|| {
        exn::Exn::new(ControlError::invalid_request(format!(
            "Invalid {ty} value for parameter '{name}': expected string"
        )))
    })
}

fn value_as_numeric_text(name: &str, value: &Value, ty: &str) -> exn::Result<String, ControlError> {
    match value {
        Value::String(s) => Ok(s.trim().to_owned()),
        Value::Number(n) => Ok(n.to_string()),
        _ => exn::bail!(ControlError::invalid_request(format!(
            "Invalid {ty} value for parameter '{name}': expected string or number"
        ))),
    }
}

fn parse_int_param<T>(
    name: &str,
    value: &Value,
    sql_type: &str,
) -> exn::Result<String, ControlError>
where
    T: std::str::FromStr + std::fmt::Display,
{
    let text = value_as_numeric_text(name, value, sql_type)?;
    let parsed = text.parse::<T>().map_err(|_| {
        ControlError::invalid_request(format!(
            "Invalid {sql_type} value '{text}' for parameter '{name}'"
        ))
    })?;
    Ok(format!("CAST('{parsed}' AS {sql_type})"))
}

fn parse_uint_param<T>(
    name: &str,
    value: &Value,
    sql_type: &str,
) -> exn::Result<String, ControlError>
where
    T: std::str::FromStr + std::fmt::Display,
{
    let text = value_as_numeric_text(name, value, sql_type)?;
    let parsed = text.parse::<T>().map_err(|_| {
        ControlError::invalid_request(format!(
            "Invalid {sql_type} value '{text}' for parameter '{name}'"
        ))
    })?;
    Ok(format!("CAST('{parsed}' AS {sql_type})"))
}

trait FloatParam: std::str::FromStr + Copy {
    fn is_finite_value(self) -> bool;
}

impl FloatParam for f32 {
    fn is_finite_value(self) -> bool {
        self.is_finite()
    }
}

impl FloatParam for f64 {
    fn is_finite_value(self) -> bool {
        self.is_finite()
    }
}

fn parse_float_param<T>(
    name: &str,
    value: &Value,
    sql_type: &str,
) -> exn::Result<String, ControlError>
where
    T: FloatParam,
{
    let text = value_as_numeric_text(name, value, sql_type)?;
    let normalized = match text.to_ascii_lowercase().as_str() {
        "nan" | "+nan" | "-nan" => "NaN".to_owned(),
        "inf" | "+inf" | "infinity" | "+infinity" => "Infinity".to_owned(),
        "-inf" | "-infinity" => "-Infinity".to_owned(),
        _ => {
            if !text
                .bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'+' | b'-' | b'.' | b'e' | b'E'))
            {
                exn::bail!(ControlError::invalid_request(format!(
                    "Invalid {sql_type} value '{text}' for parameter '{name}'"
                )));
            }
            let parsed = text.parse::<T>().map_err(|_| {
                ControlError::invalid_request(format!(
                    "Invalid {sql_type} value '{text}' for parameter '{name}'"
                ))
            })?;
            if !parsed.is_finite_value() {
                exn::bail!(ControlError::invalid_request(format!(
                    "{sql_type} value '{text}' overflows finite range for parameter '{name}' (use 'Infinity' or '-Infinity' explicitly)"
                )));
            }
            text
        }
    };
    Ok(format!("CAST('{normalized}' AS {sql_type})"))
}

#[derive(Clone, Copy)]
enum DecimalSpec {
    Auto,
    Fixed(u8, u8),
}

fn parse_decimal_type(ty: &str, name: &str) -> exn::Result<Option<DecimalSpec>, ControlError> {
    if ty == "DECIMAL" || ty == "NUMERIC" {
        return Ok(Some(DecimalSpec::Auto));
    }
    let rest = ty
        .strip_prefix("DECIMAL")
        .or_else(|| ty.strip_prefix("NUMERIC"));
    let Some(rest) = rest else {
        return Ok(None);
    };
    let rest = rest.trim();
    let Some(inner) = rest.strip_prefix('(').and_then(|s| s.strip_suffix(')')) else {
        return Ok(None);
    };
    let parts: Vec<&str> = inner.split(',').map(str::trim).collect();
    if parts.is_empty() || parts.len() > 2 {
        exn::bail!(ControlError::invalid_request(format!(
            "Invalid DECIMAL type '{ty}' for parameter '{name}'"
        )));
    }
    if !parts[0].bytes().all(|b| b.is_ascii_digit())
        || (parts.len() == 2 && !parts[1].bytes().all(|b| b.is_ascii_digit()))
    {
        exn::bail!(ControlError::invalid_request(format!(
            "Invalid DECIMAL type '{ty}' for parameter '{name}'"
        )));
    }
    let p: u8 = parts[0].parse().map_err(|_| {
        ControlError::invalid_request(format!(
            "Invalid DECIMAL precision in '{ty}' for parameter '{name}'"
        ))
    })?;
    let s: u8 = if parts.len() == 2 {
        parts[1].parse().map_err(|_| {
            ControlError::invalid_request(format!(
                "Invalid DECIMAL scale in '{ty}' for parameter '{name}'"
            ))
        })?
    } else {
        0
    };
    if p == 0 || p > 38 || s > p {
        exn::bail!(ControlError::invalid_request(format!(
            "Invalid DECIMAL({p}, {s}) for parameter '{name}' (precision must be 1..=38 and scale <= precision)"
        )));
    }
    Ok(Some(DecimalSpec::Fixed(p, s)))
}

fn validate_decimal_literal(
    name: &str,
    raw: &str,
    spec: DecimalSpec,
) -> exn::Result<(u8, u8), ControlError> {
    let body = raw
        .strip_prefix('+')
        .or_else(|| raw.strip_prefix('-'))
        .unwrap_or(raw);
    if body.is_empty() {
        exn::bail!(ControlError::invalid_request(format!(
            "Invalid DECIMAL value '{raw}' for parameter '{name}'"
        )));
    }
    let (int_part, frac_part) = match body.split_once('.') {
        Some((i, f)) => (i, f),
        None => (body, ""),
    };
    if (int_part.is_empty() && frac_part.is_empty())
        || !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        exn::bail!(ControlError::invalid_request(format!(
            "Invalid DECIMAL value '{raw}' for parameter '{name}'"
        )));
    }
    let sig_int = int_part.trim_start_matches('0').len();
    let frac_len = frac_part.len();
    match spec {
        DecimalSpec::Fixed(p, s) => {
            if frac_len > usize::from(s) || sig_int > usize::from(p - s) {
                exn::bail!(ControlError::invalid_request(format!(
                    "DECIMAL value '{raw}' exceeds DECIMAL({p}, {s}) for parameter '{name}'"
                )));
            }
            Ok((p, s))
        }
        DecimalSpec::Auto => {
            let total = sig_int.saturating_add(frac_len).max(1);
            if total > 38 || frac_len > 38 {
                exn::bail!(ControlError::invalid_request(format!(
                    "DECIMAL value '{raw}' exceeds maximum precision 38 for parameter '{name}'"
                )));
            }
            Ok((total as u8, frac_len as u8))
        }
    }
}

fn validate_iso_date(s: &str) -> Option<()> {
    let body = s.strip_prefix('-').unwrap_or(s);
    let mut parts = body.split('-');
    let year = parts.next()?;
    let month = parts.next()?;
    let day = parts.next()?;
    if parts.next().is_some()
        || year.len() < 4
        || month.len() != 2
        || day.len() != 2
        || !year.bytes().all(|b| b.is_ascii_digit())
        || !month.bytes().all(|b| b.is_ascii_digit())
        || !day.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    goose_ir::types::parse_date32(s).ok().map(|_| ())
}

fn validate_iso_time(s: &str) -> Option<()> {
    let (hms, frac) = match s.split_once('.') {
        Some((h, f)) => (h, Some(f)),
        None => (s, None),
    };
    let bytes = hms.as_bytes();
    if bytes.len() != 8
        || bytes[2] != b':'
        || bytes[5] != b':'
        || !bytes[0..2].iter().all(u8::is_ascii_digit)
        || !bytes[3..5].iter().all(u8::is_ascii_digit)
        || !bytes[6..8].iter().all(u8::is_ascii_digit)
    {
        return None;
    }
    let hour: u32 = hms[0..2].parse().ok()?;
    let minute: u32 = hms[3..5].parse().ok()?;
    let second: u32 = hms[6..8].parse().ok()?;
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    if let Some(f) = frac
        && (f.is_empty() || f.len() > 9 || !f.bytes().all(|b| b.is_ascii_digit()))
    {
        return None;
    }
    Some(())
}

fn normalize_iso_timestamp(s: &str, require_tz: bool) -> Option<String> {
    if s.len() < 19 || !s.is_char_boundary(10) || !s.is_char_boundary(11) {
        return None;
    }
    let sep = s.as_bytes()[10];
    if sep != b'T' && sep != b't' && sep != b' ' {
        return None;
    }
    let date_part = &s[0..10];
    validate_iso_date(date_part)?;
    let time_and_tz = &s[11..];
    let normalized = if !require_tz {
        validate_iso_time(time_and_tz)?;
        format!("{date_part}T{time_and_tz}")
    } else if let Some(time_part) = time_and_tz
        .strip_suffix('Z')
        .or_else(|| time_and_tz.strip_suffix('z'))
    {
        validate_iso_time(time_part)?;
        format!("{date_part}T{time_part}Z")
    } else {
        let tz_pos = time_and_tz.rfind(['+', '-'])?;
        let (time_part, tz_part) = time_and_tz.split_at(tz_pos);
        validate_iso_time(time_part)?;
        let sign = &tz_part[0..1];
        let offset = &tz_part[1..];
        let (hh_s, mm_s) = match offset.len() {
            2 if offset.bytes().all(|b| b.is_ascii_digit()) => (offset, "00"),
            4 if offset.bytes().all(|b| b.is_ascii_digit()) => (&offset[0..2], &offset[2..4]),
            5 if offset.as_bytes()[2] == b':'
                && offset[0..2].bytes().all(|b| b.is_ascii_digit())
                && offset[3..5].bytes().all(|b| b.is_ascii_digit()) =>
            {
                (&offset[0..2], &offset[3..5])
            }
            _ => return None,
        };
        let hh: u32 = hh_s.parse().ok()?;
        let mm: u32 = mm_s.parse().ok()?;
        if hh > 23 || mm > 59 {
            return None;
        }
        format!("{date_part}T{time_part}{sign}{hh_s}:{mm_s}")
    };
    // Verify against the exact engine timestamp parser used at SQL bind time.
    goose_ir::types::parse_iso_timestamp_micros(&normalized).ok()?;
    Some(normalized)
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub const CROCKFORD_FOR_TEST: &[u8; 32] = CROCKFORD;

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub const UNATTACHED_FOR_TEST: &str = UNATTACHED;

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub const CANCELLED_FOR_TEST: &str = CANCELLED;

#[cfg(feature = "test-utils")]
#[doc(hidden)]
impl AuthState {
    pub fn may_authenticate_for_test(&self, internal: bool, header: Option<&str>) -> bool {
        self.may_authenticate(internal, header)
    }
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
impl JobRecord {
    pub fn new_for_test(id: String, q: &JobRequest) -> Self {
        Self::new(id, q)
    }
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
impl JobManager {
    pub fn results_for_test(&self) -> &results::Results {
        &self.results
    }

    pub fn live_output_for_test(&self, id: &str) -> Option<Arc<live::LiveArrow>> {
        self.live_output(id)
    }

    pub fn waiting_for_test(
        &self,
        id: &str,
        need: usize,
        state: JobState,
    ) -> exn::Result<(), ControlError> {
        self.waiting(id, need, state)
    }

    pub fn stop_timeout_for_test(&self, id: &str) -> exn::Result<JobRecord, ControlError> {
        self.stop(id, StopReason::Timeout)
    }

    pub fn session_for_request_for_test(
        control: &ControlPlane,
        req: &mut JobRequest,
    ) -> ControlPlane {
        Self::session_for_request(control, req)
    }

    pub fn reserve_for_test<T, F>(
        self: &Arc<Self>,
        control: &ControlPlane,
        req: &JobRequest,
        prepare: F,
    ) -> exn::Result<(JobRecord, Option<(impl Drop + use<T, F>, T)>), ControlError>
    where
        F: FnOnce(&mut JobRecord) -> exn::Result<T, ControlError>,
    {
        self.reserve(control, req, prepare)
    }

    pub fn run_for_test(
        &self,
        control: &ControlPlane,
        id: &str,
        req: JobRequest,
        max_rows: Option<usize>,
        capture_final_read: bool,
    ) -> exn::Result<crate::QueryExecutionResponse, ControlError> {
        self.run(control, id, req, max_rows, capture_final_read)
    }
}
