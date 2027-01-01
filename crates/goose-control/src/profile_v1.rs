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

//! Canonical `goose-profile-v1` NDJSON profile format.
//!
//! Each `.gprof.jsonl` document is a newline-delimited stream of typed JSON records (`"t"`):
//! 1. `header` (required first line): format identifier (`"goose-profile-v1"`), `schema_version`
//!    (`1`), capability flags, query metadata, optional plans, and a canonical operator DAG
//!    (`nodes`) with stable IDs (`"op_0"`, `"op_1"`, ...).
//! 2. `tick` (0..N, optional): periodic per-worker dataflow and resource telemetry referencing the
//!    same canonical `node_id`s.
//! 3. `mem` (0..N, optional): periodic process RSS / allocator telemetry.
//! 4. `lanes` (0..N, optional): thread / driver / stack flamechart lane datasets.
//! 5. `summary` (optional terminal line): final status, query timing breakdown, per-operator
//!    metrics keyed by `node_id`, distributed shuffle/critical-path metrics, and memory peaks.
//!
//! Forward-compatibility contract: readers ignore unknown `"t"` record types and unknown fields.

use std::collections::BTreeMap;
use std::fmt;

use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

use crate::JobRecord;
use crate::JobState;
use crate::history::MetricsDto;
use crate::history::PipelineDto;
use crate::history::ProfileNodeDto;
use crate::history::QueryTimingDto;
use crate::history::RboTraceDto;
use crate::history::RoutingMode;
use crate::history::ShuffleProfileDto;
use crate::history::StageMemoryDto;

/// Stable format identifier written in every `header` record.
pub const FORMAT: &str = "goose-profile-v1";
/// Stable major schema version for `goose-profile-v1`.
pub const SCHEMA_VERSION: u32 = 1;
/// Default byte budget for a serialized `goose-profile-v1` NDJSON document (16 MiB).
pub const DEFAULT_MAX_BYTES: usize = 16 * 1024 * 1024;
/// Minimum configurable byte budget (16 KiB) so header and summary remain representable.
pub const MIN_MAX_BYTES: usize = 16 * 1024;
/// Hard server ceiling for `?max_bytes=` on HTTP profile downloads (64 MiB).
pub const HARD_MAX_BYTES: usize = 64 * 1024 * 1024;

/// Capability flags advertised in `header.capabilities`.
pub mod capability {
    pub const DAG: &str = "dag";
    pub const FLOW: &str = "flow";
    pub const TIMELINE: &str = "timeline";
    pub const MEMORY: &str = "memory";
    pub const SHUFFLE: &str = "shuffle";
    pub const CRITICAL_PATH: &str = "critical_path";
    pub const PLANS: &str = "plans";
}

/// Errors produced when parsing a `goose-profile-v1` NDJSON stream.
#[derive(Debug)]
pub enum ProfileV1Error {
    EmptyInput,
    InvalidJson {
        line: usize,
        source: serde_json::Error,
    },
    MissingHeader,
    UnsupportedFormat(String),
    UnsupportedSchemaVersion(u32),
    Serialize(serde_json::Error),
}

impl fmt::Display for ProfileV1Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "empty goose-profile-v1 input"),
            Self::InvalidJson { line, source } => {
                write!(f, "invalid JSON on line {line}: {source}")
            }
            Self::MissingHeader => write!(f, "first non-empty line must be a 'header' record"),
            Self::UnsupportedFormat(fmt_name) => {
                write!(
                    f,
                    "unsupported profile format {fmt_name:?} (expected {FORMAT:?})"
                )
            }
            Self::UnsupportedSchemaVersion(ver) => {
                write!(
                    f,
                    "unsupported profile schema_version {ver} (expected {SCHEMA_VERSION})"
                )
            }
            Self::Serialize(err) => write!(f, "failed to serialize goose-profile-v1: {err}"),
        }
    }
}

impl std::error::Error for ProfileV1Error {}

/// Deterministic 64-bit FNV-1a hex digest for `query.hash`.
pub fn hash_query_text(text: &str) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in text.as_bytes() {
        hash ^= *byte as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}

/// Strip SQL arguments from an operator display string, leaving only the leading operator kind.
pub fn operator_kind(operator: &str) -> String {
    let trimmed = operator.trim();
    let end = trimmed
        .find(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .unwrap_or(trimmed.len());
    let kind = &trimmed[..end];
    if kind.is_empty() {
        "Operator".to_owned()
    } else {
        kind.to_owned()
    }
}

/// Query metadata stored in the `header` record.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ProfileQueryMeta {
    pub id: String,
    pub hash: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sql: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub routing_mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build_commit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sample_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workers: Vec<String>,
}

/// Optional query plans attached to the `header` record (omitted when `redacted = true`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ProfilePlans {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub logical: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub optimized: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub physical: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rbo_trace: Vec<RboTraceDto>,
}

impl ProfilePlans {
    pub fn is_empty(&self) -> bool {
        self.logical.is_none()
            && self.optimized.is_none()
            && self.physical.is_none()
            && self.rbo_trace.is_empty()
    }
}

/// Canonical physical plan DAG node shared by summaries, ticks, lanes, and memory peaks.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProfilePlanNode {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_id: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub children: Vec<String>,
    pub kind: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pipeline: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub local_operator_ids: Vec<String>,
}

/// First line of every `goose-profile-v1` document.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProfileHeader {
    pub format: String,
    pub schema_version: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub capabilities: Vec<String>,
    #[serde(default)]
    pub redacted: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub synthetic: bool,
    pub query: ProfileQueryMeta,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub nodes: Vec<ProfilePlanNode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plans: Option<ProfilePlans>,
}

/// Per-thread CPU activity sample embedded in a `tick` record.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProfileThreadSample {
    pub id: String,
    pub cpu_busy: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub op: Option<String>,
}

/// Compact per-operator cumulative counters tuple: `[node_id, rows_in, rows_out, bytes_in,
/// bytes_out]`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProfileTickOp(pub String, pub u64, pub u64, pub u64, pub u64);

/// Periodic worker dataflow + resource telemetry record (`"t": "tick"`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProfileTick {
    pub t_ms: f64,
    pub worker: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ops: Vec<ProfileTickOp>,
    #[serde(default)]
    pub mem_bytes: u64,
    #[serde(default)]
    pub disk_bytes: u64,
    #[serde(default)]
    pub s3_bytes_read: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefetch_bytes: Option<u64>,
    #[serde(default)]
    pub cpu_busy: f64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub threads: Vec<ProfileThreadSample>,
}

/// Periodic OS RSS / jemalloc memory sample (`"t": "mem"`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProfileMemSample {
    pub t_ms: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rss_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allocated_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resident_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retained_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mapped_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub top_ops: Vec<String>,
}

/// Swimlane chart dataset (`"t": "lanes"`), matching Console's timeline/flamechart format.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProfileLanes {
    pub title: String,
    pub unit: String,
    pub extent: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_us: Option<f64>,
    #[serde(default)]
    pub lanes: Vec<Value>,
}

/// Terminal per-operator metrics keyed by `node_id`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ProfileOperatorMetrics {
    #[serde(flatten)]
    pub metrics: MetricsDto,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exclusive_cpu_ns: Option<u64>,
}

/// Metadata describing deterministic compaction applied to fit within a byte budget.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ProfileCompaction {
    pub budget_bytes: usize,
    pub original_bytes: usize,
    pub final_bytes: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub dropped_ticks: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub dropped_mem_samples: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub dropped_lane_bars: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub trimmed_sections: Vec<String>,
}

/// Terminal query summary record (`"t": "summary"`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ProfileSummary {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pipelines: Vec<PipelineDto>,
    pub status: String,
    pub wall_ms: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query_timing_ns: Option<QueryTimingDto>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub operators: BTreeMap<String, ProfileOperatorMetrics>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shuffle: Option<ShuffleProfileDto>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stage_memory: Vec<StageMemoryDto>,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub omitted_stage_memory_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_summary: Option<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub groups: Vec<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub driver_intervals: Vec<Value>,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub dropped_intervals: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_us: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction: Option<ProfileCompaction>,
}

fn is_zero_usize(v: &usize) -> bool {
    *v == 0
}

fn is_zero_u64(v: &u64) -> bool {
    *v == 0
}

/// Tagged record envelope for NDJSON serialization.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "t", rename_all = "snake_case")]
enum RecordRef<'a> {
    Header(&'a ProfileHeader),
    Tick(&'a ProfileTick),
    Mem(&'a ProfileMemSample),
    Lanes(&'a ProfileLanes),
    Summary(&'a ProfileSummary),
}

/// In-memory representation of a complete or partial `goose-profile-v1` NDJSON document.
#[derive(Debug, Clone)]
pub struct ProfileDocument {
    pub header: ProfileHeader,
    pub ticks: Vec<ProfileTick>,
    pub mem_samples: Vec<ProfileMemSample>,
    pub lanes: Vec<ProfileLanes>,
    pub summary: Option<ProfileSummary>,
}

impl ProfileDocument {
    /// Recomputes `header.capabilities` accurately from the document's populated sections.
    pub fn refresh_capabilities(&mut self) {
        let mut caps = Vec::new();
        if !self.header.nodes.is_empty() {
            caps.push(capability::DAG.to_owned());
        }
        if !self.ticks.is_empty() {
            caps.push(capability::FLOW.to_owned());
        }
        if !self.lanes.is_empty() {
            caps.push(capability::TIMELINE.to_owned());
        }
        if !self.mem_samples.is_empty()
            || self
                .summary
                .as_ref()
                .is_some_and(|s| s.memory_summary.is_some())
        {
            caps.push(capability::MEMORY.to_owned());
        }
        if let Some(shuffle) = self.summary.as_ref().and_then(|s| s.shuffle.as_ref()) {
            caps.push(capability::SHUFFLE.to_owned());
            if shuffle.critical_path.is_some() {
                caps.push(capability::CRITICAL_PATH.to_owned());
            }
        }
        if self.header.plans.as_ref().is_some_and(|p| !p.is_empty()) {
            caps.push(capability::PLANS.to_owned());
        }
        self.header.capabilities = caps;
    }

    /// Serializes the document to `goose-profile-v1` NDJSON (each line terminated by `\n`).
    pub fn to_ndjson(&self) -> Result<String, ProfileV1Error> {
        let mut out = String::new();
        push_line(&mut out, &RecordRef::Header(&self.header))?;
        for tick in &self.ticks {
            push_line(&mut out, &RecordRef::Tick(tick))?;
        }
        for mem in &self.mem_samples {
            push_line(&mut out, &RecordRef::Mem(mem))?;
        }
        for chart in &self.lanes {
            push_line(&mut out, &RecordRef::Lanes(chart))?;
        }
        if let Some(summary) = &self.summary {
            push_line(&mut out, &RecordRef::Summary(summary))?;
        }
        Ok(out)
    }

    /// Serializes the document to `goose-profile-v1` NDJSON, deterministically compacting if the
    /// serialized output exceeds `max_bytes`.
    pub fn to_ndjson_bounded(&self, max_bytes: usize) -> Result<String, ProfileV1Error> {
        let budget = max_bytes.max(MIN_MAX_BYTES);
        let initial = self.to_ndjson()?;
        if initial.len() <= budget {
            return Ok(initial);
        }
        let mut compacted = self.clone();
        compacted.compact_to_budget(budget)?;
        compacted.to_ndjson()
    }

    /// Deterministically compacts optional time-series and verbose sections so the serialized
    /// NDJSON fits within `max_bytes` while always preserving the canonical DAG and summary totals.
    pub fn compact_to_budget(
        &mut self,
        max_bytes: usize,
    ) -> Result<Option<ProfileCompaction>, ProfileV1Error> {
        let budget = max_bytes.max(MIN_MAX_BYTES);
        let original_bytes = self.to_ndjson()?.len();
        if original_bytes <= budget {
            return Ok(None);
        }

        let mut report = ProfileCompaction {
            budget_bytes: budget,
            original_bytes,
            final_bytes: original_bytes,
            dropped_ticks: 0,
            dropped_mem_samples: 0,
            dropped_lane_bars: 0,
            trimmed_sections: Vec::new(),
        };

        // Stage 1: Halve swimlane bar density progressively, then drop lanes if still over budget.
        while self.to_ndjson()?.len() > budget && !self.lanes.is_empty() {
            let mut merged_any = false;
            for chart in &mut self.lanes {
                for lane in &mut chart.lanes {
                    if let Some(bars) = lane.get_mut("bars").and_then(Value::as_array_mut)
                        && bars.len() > 2
                    {
                        let before = bars.len();
                        let mut next = Vec::with_capacity(before.div_ceil(2));
                        let mut i = 0;
                        while i < before {
                            if i + 1 < before {
                                let mut a = bars[i].clone();
                                let b = &bars[i + 1];
                                if let (Some(a_start), Some(b_start), Some(b_width)) = (
                                    a.get("start").and_then(Value::as_f64),
                                    b.get("start").and_then(Value::as_f64),
                                    b.get("width").and_then(Value::as_f64),
                                ) {
                                    let merged_w = ((b_start + b_width) - a_start).max(0.0);
                                    if let Some(obj) = a.as_object_mut() {
                                        obj.insert("width".to_owned(), Value::from(merged_w));
                                    }
                                }
                                next.push(a);
                                i += 2;
                            } else {
                                next.push(bars[i].clone());
                                i += 1;
                            }
                        }
                        report.dropped_lane_bars += before.saturating_sub(next.len());
                        *bars = next;
                        merged_any = true;
                    }
                }
            }
            if !merged_any {
                for chart in &self.lanes {
                    for lane in &chart.lanes {
                        if let Some(bars) = lane.get("bars").and_then(Value::as_array) {
                            report.dropped_lane_bars += bars.len();
                        }
                    }
                }
                self.lanes.clear();
                report.trimmed_sections.push("lanes".to_owned());
                break;
            }
        }

        // Stage 2: Uniformly decimate flow ticks (preserving first & last per worker) and mem
        // samples.
        while self.to_ndjson()?.len() > budget && self.ticks.len() > 2 {
            let before = self.ticks.len();
            self.ticks = decimate_ticks(&self.ticks);
            let dropped = before.saturating_sub(self.ticks.len());
            if dropped == 0 {
                report.dropped_ticks += self.ticks.len();
                self.ticks.clear();
                report.trimmed_sections.push("ticks".to_owned());
                break;
            }
            report.dropped_ticks += dropped;
        }
        if self.to_ndjson()?.len() > budget && !self.ticks.is_empty() {
            report.dropped_ticks += self.ticks.len();
            self.ticks.clear();
            report.trimmed_sections.push("ticks".to_owned());
        }

        while self.to_ndjson()?.len() > budget && self.mem_samples.len() > 2 {
            let before = self.mem_samples.len();
            self.mem_samples = decimate_mem_samples(&self.mem_samples);
            let dropped = before.saturating_sub(self.mem_samples.len());
            if dropped == 0 {
                report.dropped_mem_samples += self.mem_samples.len();
                self.mem_samples.clear();
                report.trimmed_sections.push("mem_samples".to_owned());
                break;
            }
            report.dropped_mem_samples += dropped;
        }
        if self.to_ndjson()?.len() > budget && !self.mem_samples.is_empty() {
            report.dropped_mem_samples += self.mem_samples.len();
            self.mem_samples.clear();
            report.trimmed_sections.push("mem_samples".to_owned());
        }

        // Stage 3: Trim verbose optional sections while keeping canonical DAG & summary metrics.
        if self.to_ndjson()?.len() > budget
            && let Some(summary) = &mut self.summary
            && !summary.groups.is_empty()
        {
            summary.groups.clear();
            report.trimmed_sections.push("groups".to_owned());
        }
        if self.to_ndjson()?.len() > budget
            && let Some(summary) = &mut self.summary
            && !summary.driver_intervals.is_empty()
        {
            summary.driver_intervals.clear();
            report.trimmed_sections.push("driver_intervals".to_owned());
        }
        if self.to_ndjson()?.len() > budget
            && let Some(plans) = &mut self.header.plans
            && !plans.rbo_trace.is_empty()
        {
            plans.rbo_trace.clear();
            report.trimmed_sections.push("rbo_trace".to_owned());
        }
        if self.to_ndjson()?.len() > budget && self.header.plans.is_some() {
            self.header.plans = None;
            report.trimmed_sections.push("plans".to_owned());
        }
        if self.to_ndjson()?.len() > budget
            && let Some(summary) = &mut self.summary
            && let Some(shuffle) = &mut summary.shuffle
            && !shuffle.edges.is_empty()
        {
            shuffle.truncated = true;
            shuffle.omitted_edge_count = shuffle
                .omitted_edge_count
                .saturating_add(shuffle.edges.len() as u64);
            shuffle.edges.clear();
            report.trimmed_sections.push("shuffle_edges".to_owned());
        }

        self.refresh_capabilities();
        let summary = self.summary.get_or_insert_with(|| ProfileSummary {
            status: "succeeded".to_owned(),
            wall_ms: 0.0,
            ..Default::default()
        });
        summary.compaction = Some(report.clone());
        let final_bytes = self.to_ndjson()?.len();
        report.final_bytes = final_bytes;
        if let Some(summary) = &mut self.summary {
            summary.compaction = Some(report.clone());
        }
        Ok(Some(report))
    }

    /// Parses a `goose-profile-v1` NDJSON document, ignoring unknown record types and fields.
    pub fn from_ndjson(input: &str) -> Result<Self, ProfileV1Error> {
        let mut header: Option<ProfileHeader> = None;
        let mut ticks = Vec::new();
        let mut mem_samples = Vec::new();
        let mut lanes = Vec::new();
        let mut summary: Option<ProfileSummary> = None;
        let mut saw_any = false;

        for (idx, raw_line) in input.lines().enumerate() {
            let line_no = idx + 1;
            let trimmed = raw_line.trim();
            if trimmed.is_empty() {
                continue;
            }
            saw_any = true;
            let value: Value =
                serde_json::from_str(trimmed).map_err(|source| ProfileV1Error::InvalidJson {
                    line: line_no,
                    source,
                })?;
            let kind = value.get("t").and_then(Value::as_str);

            if header.is_none() {
                if kind != Some("header") {
                    return Err(ProfileV1Error::MissingHeader);
                }
                let parsed: ProfileHeader = serde_json::from_value(value).map_err(|source| {
                    ProfileV1Error::InvalidJson {
                        line: line_no,
                        source,
                    }
                })?;
                if parsed.format != FORMAT {
                    return Err(ProfileV1Error::UnsupportedFormat(parsed.format));
                }
                if parsed.schema_version != SCHEMA_VERSION {
                    return Err(ProfileV1Error::UnsupportedSchemaVersion(
                        parsed.schema_version,
                    ));
                }
                header = Some(parsed);
                continue;
            }

            match kind {
                Some("tick") => {
                    let parsed: ProfileTick = serde_json::from_value(value).map_err(|source| {
                        ProfileV1Error::InvalidJson {
                            line: line_no,
                            source,
                        }
                    })?;
                    ticks.push(parsed);
                }
                Some("mem") => {
                    let parsed: ProfileMemSample =
                        serde_json::from_value(value).map_err(|source| {
                            ProfileV1Error::InvalidJson {
                                line: line_no,
                                source,
                            }
                        })?;
                    mem_samples.push(parsed);
                }
                Some("lanes") => {
                    let parsed: ProfileLanes = serde_json::from_value(value).map_err(|source| {
                        ProfileV1Error::InvalidJson {
                            line: line_no,
                            source,
                        }
                    })?;
                    lanes.push(parsed);
                }
                Some("summary") => {
                    let parsed: ProfileSummary =
                        serde_json::from_value(value).map_err(|source| {
                            ProfileV1Error::InvalidJson {
                                line: line_no,
                                source,
                            }
                        })?;
                    summary = Some(parsed);
                }
                // Forward-compatibility: ignore unknown record kinds (or duplicate headers).
                _ => {}
            }
        }

        if !saw_any {
            return Err(ProfileV1Error::EmptyInput);
        }
        let header = header.ok_or(ProfileV1Error::MissingHeader)?;
        Ok(Self {
            header,
            ticks,
            mem_samples,
            lanes,
            summary,
        })
    }

    /// Reconstructs the nested [`ProfileNodeDto`] tree for legacy consumers and HTML export.
    pub fn to_profile_node_dto(&self) -> Option<ProfileNodeDto> {
        let summary = self.summary.as_ref()?;
        reconstruct_profile_tree(&self.header.nodes, summary)
    }
}

fn decimate_ticks(ticks: &[ProfileTick]) -> Vec<ProfileTick> {
    let mut by_worker: BTreeMap<&str, Vec<&ProfileTick>> = BTreeMap::new();
    for tick in ticks {
        by_worker
            .entry(tick.worker.as_str())
            .or_default()
            .push(tick);
    }
    let mut kept = Vec::with_capacity(ticks.len().div_ceil(2));
    for list in by_worker.values() {
        let n = list.len();
        for (i, tick) in list.iter().enumerate() {
            if i == 0 || i + 1 == n || i % 2 == 0 {
                kept.push((*tick).clone());
            }
        }
    }
    kept.sort_by(|a, b| {
        a.t_ms
            .total_cmp(&b.t_ms)
            .then_with(|| a.worker.cmp(&b.worker))
    });
    kept
}

fn decimate_mem_samples(samples: &[ProfileMemSample]) -> Vec<ProfileMemSample> {
    let n = samples.len();
    if n <= 2 {
        return samples.to_vec();
    }
    let peak_idx = samples
        .iter()
        .enumerate()
        .max_by_key(|(_, s)| s.rss_bytes.unwrap_or(0))
        .map(|(i, _)| i)
        .unwrap_or(0);
    let mut kept = Vec::with_capacity(n.div_ceil(2) + 1);
    for (i, sample) in samples.iter().enumerate() {
        if i == 0 || i + 1 == n || i == peak_idx || i % 2 == 0 {
            kept.push(sample.clone());
        }
    }
    kept
}

fn push_line<T: Serialize>(out: &mut String, record: &T) -> Result<(), ProfileV1Error> {
    let line = serde_json::to_string(record).map_err(ProfileV1Error::Serialize)?;
    out.push_str(&line);
    out.push('\n');
    Ok(())
}

/// Flattens a nested [`ProfileNodeDto`] tree into canonical `"op_0"`, `"op_1"`, ... plan nodes
/// and a `node_id -> ProfileOperatorMetrics` map.
pub fn flatten_profile_tree(
    root: &ProfileNodeDto,
    redacted: bool,
) -> (
    Vec<ProfilePlanNode>,
    BTreeMap<String, ProfileOperatorMetrics>,
) {
    let mut nodes = Vec::new();
    let mut operators = BTreeMap::new();
    let mut next_id = 0usize;

    fn visit(
        node: &ProfileNodeDto,
        parent_id: Option<String>,
        redacted: bool,
        next_id: &mut usize,
        nodes: &mut Vec<ProfilePlanNode>,
        operators: &mut BTreeMap<String, ProfileOperatorMetrics>,
    ) -> String {
        let id = format!("op_{}", *next_id);
        *next_id += 1;
        let kind = operator_kind(&node.operator);
        let label = if redacted {
            kind.clone()
        } else {
            node.operator.clone()
        };
        let slot = nodes.len();
        nodes.push(ProfilePlanNode {
            id: id.clone(),
            plan_id: node.metrics.plan_id,
            parent_id,
            children: Vec::with_capacity(node.children.len()),
            kind,
            label,
            table: None,
            pipeline: node.metrics.pipeline_id.map(usize::from),
            stage_id: None,
            local_operator_ids: node.local_operator_ids.clone(),
        });
        operators.insert(
            id.clone(),
            ProfileOperatorMetrics {
                metrics: node.metrics.clone(),
                exclusive_cpu_ns: None,
            },
        );
        let mut child_ids = Vec::with_capacity(node.children.len());
        for child in &node.children {
            child_ids.push(visit(
                child,
                Some(id.clone()),
                redacted,
                next_id,
                nodes,
                operators,
            ));
        }
        nodes[slot].children = child_ids;
        id
    }

    visit(
        root,
        None,
        redacted,
        &mut next_id,
        &mut nodes,
        &mut operators,
    );
    (nodes, operators)
}

/// Reconstructs a nested [`ProfileNodeDto`] from canonical `nodes` and `summary`.
pub fn reconstruct_profile_tree(
    nodes: &[ProfilePlanNode],
    summary: &ProfileSummary,
) -> Option<ProfileNodeDto> {
    if nodes.is_empty() {
        return None;
    }
    let by_id: BTreeMap<&str, &ProfilePlanNode> =
        nodes.iter().map(|n| (n.id.as_str(), n)).collect();
    let root = nodes
        .iter()
        .find(|n| n.parent_id.is_none())
        .unwrap_or(&nodes[0]);

    fn build(
        node: &ProfilePlanNode,
        is_root: bool,
        by_id: &BTreeMap<&str, &ProfilePlanNode>,
        summary: &ProfileSummary,
        depth: usize,
    ) -> ProfileNodeDto {
        let children = if depth < 256 {
            node.children
                .iter()
                .filter_map(|cid| by_id.get(cid.as_str()).copied())
                .map(|child| build(child, false, by_id, summary, depth + 1))
                .collect()
        } else {
            Vec::new()
        };
        let metrics = summary
            .operators
            .get(&node.id)
            .map(|m| m.metrics.clone())
            .unwrap_or_default();
        ProfileNodeDto {
            pipelines: if is_root {
                summary.pipelines.clone()
            } else {
                Vec::new()
            },
            query_timing_ns: if is_root {
                summary.query_timing_ns
            } else {
                None
            },
            stage_memory: if is_root {
                summary.stage_memory.clone()
            } else {
                Vec::new()
            },
            omitted_stage_memory_count: if is_root {
                summary.omitted_stage_memory_count
            } else {
                0
            },
            shuffle: if is_root {
                summary.shuffle.clone()
            } else {
                None
            },
            local_operator_ids: node.local_operator_ids.clone(),
            operator: node.label.clone(),
            metrics,
            children,
        }
    }

    Some(build(root, true, &by_id, summary, 0))
}

/// Converts a control-plane [`JobRecord`] into a `goose-profile-v1` document.
pub fn from_job_record(job: &JobRecord, redacted: bool) -> ProfileDocument {
    let (nodes, operators, query_timing_ns, stage_memory, omitted_stage_memory_count, shuffle) =
        if let Some(root) = &job.profile {
            let (nodes, operators) = flatten_profile_tree(root, redacted);
            (
                nodes,
                operators,
                root.query_timing_ns,
                root.stage_memory.clone(),
                root.omitted_stage_memory_count,
                root.shuffle.clone(),
            )
        } else {
            (Vec::new(), BTreeMap::new(), None, Vec::new(), 0, None)
        };

    let plans = if redacted {
        None
    } else {
        let p = ProfilePlans {
            logical: job.logical_plan.clone(),
            optimized: job.optimized_plan.clone(),
            physical: job.physical_plan.clone(),
            rbo_trace: job.rbo_trace.clone(),
        };
        (!p.is_empty()).then_some(p)
    };

    let routing_mode = job.routing_mode.map(|mode| match mode {
        RoutingMode::LocalScaleUp => "local".to_owned(),
        RoutingMode::DistributedCluster => "distributed".to_owned(),
    });
    let status = match job.state {
        JobState::Queued => "queued",
        JobState::Running => "running",
        JobState::Succeeded => "succeeded",
        JobState::Failed => "failed",
        JobState::Cancelled => "cancelled",
    }
    .to_owned();

    let mut doc = ProfileDocument {
        header: ProfileHeader {
            format: FORMAT.to_owned(),
            schema_version: SCHEMA_VERSION,
            capabilities: Vec::new(),
            redacted,
            synthetic: false,
            query: ProfileQueryMeta {
                id: job.job_id.clone(),
                hash: hash_query_text(&job.sql),
                sql: (!redacted).then(|| job.sql.clone()),
                routing_mode,
                started_at_ms: job.started_at_ms.or(Some(job.submitted_at_ms)),
                engine_version: Some(env!("CARGO_PKG_VERSION").to_owned()),
                build_commit: option_env!("GOOSE_BUILD_COMMIT").map(ToOwned::to_owned),
                sample_ms: None,
                workers: Vec::new(),
            },
            nodes,
            plans,
        },
        ticks: Vec::new(),
        mem_samples: Vec::new(),
        lanes: Vec::new(),
        summary: Some(ProfileSummary {
            pipelines: job
                .profile
                .as_ref()
                .map(|root| root.pipelines.clone())
                .unwrap_or_default(),
            status,
            wall_ms: job.wall_ms,
            error: if redacted {
                job.error_code.clone()
            } else {
                job.error.clone()
            },
            query_timing_ns,
            operators,
            shuffle,
            stage_memory,
            omitted_stage_memory_count,
            memory_summary: None,
            groups: Vec::new(),
            driver_intervals: Vec::new(),
            dropped_intervals: 0,
            window_us: None,
            compaction: None,
        }),
    };
    doc.refresh_capabilities();
    doc
}
