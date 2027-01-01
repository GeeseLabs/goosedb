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

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use goose_exec::ExecutionProfile;
use goose_exec::ExecutionProfileNode;
use goose_exec::MetricsSnapshot;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::format_date32;
use goose_optimizer::RuleTraceEntry;
use goose_vector::RowVector;
use parking_lot::Mutex;
use parking_lot::RwLock;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Number;
use serde_json::Value;

use crate::catalog::FieldDto;
use crate::catalog::schema_to_field_dtos;

mod journal;
pub(crate) mod redaction;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RoutingMode {
    LocalScaleUp,
    DistributedCluster,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum QueryStatus {
    Succeeded,
    Failed,
    Cancelled,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RboTraceDto {
    pub iteration: usize,
    pub rule_name: String,
    pub changed: bool,
    pub plan_tree: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct OutputScheduleDto {
    pub runs: u64,
    pub finish_only_runs: u64,
    pub ordered_runs: u64,
    pub exchange_limited_runs: u64,
    pub memory_limited_runs: u64,
    pub requested: u64,
    pub admitted: u64,
    pub active: u64,
    pub batches: u64,
    pub finishes: u64,
    pub wall_ns: u64,
    pub finish_wall_ns: u64,
    pub cpu_samples: u64,
    pub cpu_ns: u64,
    pub finish_cpu_ns: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MetricsDto {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_id: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pipeline_id: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sampled_fused_cpu_ns: Option<u64>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub phases: std::collections::BTreeMap<String, u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schedule: Option<Box<OutputScheduleDto>>,
    #[serde(default, skip_serializing_if = "unmeasured_wall")]
    pub wall_time_ms: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scan_timing: Option<ScanTimingDto>,
    #[serde(default)]
    pub active_reserved_bytes: u64,
    #[serde(default)]
    pub peak_reserved_bytes: u64,
    #[serde(default)]
    pub spilled_bytes: u64,
    #[serde(default)]
    pub spill_files: u64,
    pub rows_in: u64,
    pub rows_out: u64,
    pub batches_in: u64,
    pub batches_out: u64,
    pub morsels_processed: u64,
    pub bytes_scanned: u64,
    pub pruned_row_groups: u64,
    pub pruned_files: u64,
    /// When true, `pruned_files` is a lower bound.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub file_counts_incomplete: bool,
    /// Work counters of a global TopN; absent for other operators and in older profiles.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub topn: Option<TopNDto>,
}

/// A global TopN's work: time spent ingesting and merging candidates, sort-key
/// comparisons, candidates replaced, rows copied into candidate sets, and scan splits
/// skipped. Every field defaults to zero when missing.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct TopNDto {
    pub ingest_ns: u64,
    pub merge_ns: u64,
    pub comparisons: u64,
    pub replacements: u64,
    pub payload_copies: u64,
    pub pruned_splits: u64,
}

/// Sample totals cover only source intervals with a working thread CPU clock.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScanTimingDto {
    pub read_intervals: u64,
    pub cpu_samples: u64,
    pub unavailable_samples: u64,
    pub sampled_source_cpu_ms: Option<f64>,
    pub sampled_source_wall_ms: f64,
    pub claim_calls: u64,
    pub claim_ms: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShuffleEdgeDto {
    pub exchange: String,
    pub sender: Option<u32>,
    pub receiver: Option<u32>,
    pub counters: std::collections::BTreeMap<String, u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShuffleProfileDto {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub critical_path: Option<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stages: Vec<Value>,
    #[serde(default)]
    pub truncated: bool,
    pub edges: Vec<ShuffleEdgeDto>,
    #[serde(default)]
    pub omitted_edge_count: u64,
    #[serde(default)]
    pub omitted_edge_count_estimated: bool,
    #[serde(default)]
    pub omitted_counters: std::collections::BTreeMap<String, u64>,
    #[serde(default)]
    pub prior_attempt_missing: bool,
    pub missing_workers: Vec<String>,
}

fn is_zero(count: &usize) -> bool {
    *count == 0
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StageMemoryDto {
    pub stage_id: u64,
    pub dispatched_bytes: Option<u64>,
    /// Distinct pool limits reported by participating workers, including unbounded (null).
    pub effective_bytes: std::collections::BTreeSet<Option<u64>>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct QueryTimingDto {
    pub planning_ns: u64,
    pub open_job_ns: u64,
    pub final_stage_ns: u64,
    pub result_collect_ns: u64,
    pub clear_job_ns: u64,
    pub post_exec_ns: u64,
}

fn unmeasured_wall(wall: &f64) -> bool {
    *wall == 0.0
}

/// One fused stage. A missing CPU clock is distinct from an observed zero.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct PipelineDto {
    pub id: u16,
    pub operator_ids: Vec<u32>,
    pub num_blocks: u8,
    pub num_phys_regs: u8,
    pub driver_scratch_bytes: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compute_cpu_ns: Option<u64>,
    pub compute_wall_ns: u64,
    pub input_rows: u64,
    pub compress_bypass_tiles: u64,
    pub compress_packed_tiles: u64,
    pub tiles: u64,
    pub sampled_tiles: u64,
}

impl From<&goose_exec::PipelineProfile> for PipelineDto {
    fn from(p: &goose_exec::PipelineProfile) -> Self {
        Self {
            id: p.id.0,
            operator_ids: p.operator_ids.iter().map(|id| id.as_u32()).collect(),
            num_blocks: p.num_blocks,
            num_phys_regs: p.num_phys_regs,
            driver_scratch_bytes: p.driver_scratch_bytes,
            compute_cpu_ns: p.cpu_observed.then_some(p.compute_cpu_ns),
            compute_wall_ns: p.compute_wall_ns,
            input_rows: p.input_rows,
            compress_bypass_tiles: p.compress_bypass_tiles,
            compress_packed_tiles: p.compress_packed_tiles,
            tiles: p.tiles,
            sampled_tiles: p.sampled_tiles,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProfileNodeDto {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pipelines: Vec<PipelineDto>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query_timing_ns: Option<QueryTimingDto>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stage_memory: Vec<StageMemoryDto>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub omitted_stage_memory_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shuffle: Option<ShuffleProfileDto>,
    /// Process-local recorder identities. Strings preserve all 64 bits in JSON viewers.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub local_operator_ids: Vec<String>,
    pub operator: String,
    pub metrics: MetricsDto,
    pub children: Vec<ProfileNodeDto>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryRecord {
    #[serde(default = "default_tenant_id")]
    pub tenant_id: String,
    #[serde(default = "default_tenant_weight", skip_serializing)]
    pub tenant_weight: u32,
    pub query_id: String,
    pub sql: String,
    pub status: QueryStatus,
    pub routing_mode: RoutingMode,
    pub started_at_ms: u64,
    pub wall_ms: f64,
    pub rows_out: u64,
    pub bytes_scanned: u64,
    pub pruned_row_groups: u64,
    pub pruned_files: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub file_counts_incomplete: bool,
    pub logical_plan: Option<String>,
    pub optimized_plan: Option<String>,
    pub rbo_trace: Vec<RboTraceDto>,
    pub physical_plan: Option<String>,
    pub profile: Option<ProfileNodeDto>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sink_summary: Option<goose_lakehouse::SinkCommitSummary>,
    pub error: Option<String>,
}

pub(crate) fn default_tenant_id() -> String {
    goose_ir::tenant::DEFAULT_TENANT_ID.into()
}
pub(crate) fn default_tenant_weight() -> u32 {
    goose_ir::tenant::DEFAULT_TENANT_WEIGHT
}

pub(crate) struct Entry {
    record: Arc<QueryRecord>,
    pending: bool,
}

pub(crate) type Entries = Arc<Mutex<VecDeque<Entry>>>;

pub struct QueryHistory {
    pub(crate) max_entries: usize,
    pub(crate) global: RwLock<Arc<goose_ir::GlobalContext>>,
    pub(crate) ids: Arc<crate::jobs::JobIdGenerator>,
    entries: Entries,
    writer: Option<Arc<journal::Writer>>,
}

impl QueryHistory {
    pub fn with_global_context(max_entries: usize, global: Arc<goose_ir::GlobalContext>) -> Self {
        Self::with_global_and_ids(max_entries, global, Arc::default())
    }

    pub(crate) fn with_global_and_ids(
        max_entries: usize,
        global: Arc<goose_ir::GlobalContext>,
        ids: Arc<crate::jobs::JobIdGenerator>,
    ) -> Self {
        Self {
            max_entries: max_entries.max(1),
            global: RwLock::new(global),
            ids,
            entries: Arc::new(Mutex::new(VecDeque::with_capacity(max_entries.min(512)))),
            writer: None,
        }
    }

    pub(crate) fn set_global_context(&self, global: Arc<goose_ir::GlobalContext>) {
        *self.global.write() = Arc::clone(&global);
        if let Some(writer) = &self.writer {
            writer.set_global_context(global);
        }
    }

    pub fn next_id(&self) -> String {
        self.ids.next(&self.global.read())
    }

    pub fn record(&self, rec: QueryRecord) {
        let entry = Entry {
            record: Arc::new(rec),
            pending: self.writer.is_some(),
        };
        let mut guard = self.entries.lock();
        // Completion can race submission. Replay and updates share the same cursor order.
        match guard.binary_search_by(|e| e.record.query_id.cmp(&entry.record.query_id)) {
            Ok(pos) => guard[pos] = entry,
            Err(pos) => {
                guard.insert(pos, entry);
                if guard.len() > self.max_entries {
                    guard.pop_front();
                }
            }
        }
        drop(guard);
        if let Some(writer) = &self.writer {
            writer.schedule(&self.entries);
        }
    }

    /// Returns records newest-first, up to `limit` entries.
    pub fn list(&self, limit: usize) -> Vec<QueryRecord> {
        self.list_for_tenant(limit, None)
    }
    pub(crate) fn list_for_tenant(&self, limit: usize, tenant: Option<&str>) -> Vec<QueryRecord> {
        self.page(limit, tenant, None)
    }

    pub(crate) fn page(
        &self,
        limit: usize,
        tenant: Option<&str>,
        cursor: Option<&str>,
    ) -> Vec<QueryRecord> {
        self.entries
            .lock()
            .iter()
            .rev()
            .map(|e| e.record.as_ref())
            .filter(|r| cursor.is_none_or(|id| r.query_id.as_str() < id))
            .filter(|r| tenant.is_none_or(|id| id == r.tenant_id))
            .take(limit)
            .cloned()
            .collect()
    }

    pub fn get(&self, query_id: &str) -> Option<QueryRecord> {
        let guard = self.entries.lock();
        guard
            .iter()
            .rev()
            .find(|e| e.record.query_id == query_id)
            .map(|e| (*e.record).clone())
    }
}

pub fn now_epoch_ms_for_host(host: &goose_ir::GlobalContext) -> u64 {
    host.now_system_time()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

pub fn now_epoch_ms() -> u64 {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    now_epoch_ms_for_host(&host)
}

pub fn metrics_to_dto(m: &MetricsSnapshot) -> MetricsDto {
    MetricsDto {
        plan_id: m.plan_id.map(|id| id.as_u32()),
        pipeline_id: m.pipeline_id.map(|id| id.0),
        sampled_fused_cpu_ns: m.sampled_fused_cpu_ns,
        phases: m
            .phases
            .iter()
            .flat_map(|p| p.fields())
            .map(|(name, ns)| (name.to_owned(), ns))
            .collect(),
        wall_time_ms: m.phases.as_ref().map_or(m.wall_time_ns, |p| p.wall_time_ns) as f64
            / 1_000_000.0,
        output_schedule: m.output_schedule.as_ref().map(|t| {
            Box::new(OutputScheduleDto {
                runs: t.runs,
                finish_only_runs: t.finish_only_runs,
                ordered_runs: t.ordered_runs,
                exchange_limited_runs: t.exchange_limited_runs,
                memory_limited_runs: t.memory_limited_runs,
                requested: t.requested,
                admitted: t.admitted,
                active: t.active,
                batches: t.batches,
                finishes: t.finishes,
                wall_ns: t.wall_ns,
                finish_wall_ns: t.finish_wall_ns,
                cpu_samples: t.cpu_samples,
                cpu_ns: t.cpu_ns,
                finish_cpu_ns: t.finish_cpu_ns,
            })
        }),
        scan_timing: m.scan_timing.recorded().then(|| {
            let t = &m.scan_timing;
            ScanTimingDto {
                read_intervals: t.read_intervals,
                cpu_samples: t.cpu_samples,
                unavailable_samples: t.unavailable_samples,
                sampled_source_cpu_ms: (t.cpu_samples != 0)
                    .then_some(t.sampled_cpu_ns as f64 / 1e6),
                sampled_source_wall_ms: t.sampled_wall_ns as f64 / 1e6,
                claim_calls: t.claim_calls,
                claim_ms: t.claim_ns as f64 / 1e6,
            }
        }),
        active_reserved_bytes: m.active_reserved_bytes,
        peak_reserved_bytes: m.peak_reserved_bytes,
        spilled_bytes: m.spilled_bytes,
        spill_files: m.spill_files,
        rows_in: m.rows_in,
        rows_out: m.rows_out,
        batches_in: m.batches_in,
        batches_out: m.batches_out,
        morsels_processed: m.morsels_processed,
        bytes_scanned: m.bytes_scanned,
        pruned_row_groups: m.pruned_row_groups,
        pruned_files: m.pruned_files,
        file_counts_incomplete: m.file_counts_incomplete,
        topn: (m.topn != goose_exec::TopNCounters::default()).then_some(TopNDto {
            ingest_ns: m.topn.ingest_ns,
            merge_ns: m.topn.merge_ns,
            comparisons: m.topn.comparisons,
            replacements: m.topn.replacements,
            payload_copies: m.topn.payload_copies,
            pruned_splits: m.topn.pruned_splits,
        }),
    }
}

pub fn execution_profile_to_dto(profile: &ExecutionProfile) -> Option<ProfileNodeDto> {
    let mut stages: std::collections::HashMap<_, _> = profile.exchange_profiles.iter().collect();
    let mut root = build_profile_tree(profile.root.as_ref()?, &mut stages);
    root.pipelines = profile.pipelines.iter().map(PipelineDto::from).collect();
    root.query_timing_ns = profile.query_timing.map(|t| QueryTimingDto {
        planning_ns: t.planning_ns,
        open_job_ns: t.open_job_ns,
        final_stage_ns: t.final_stage_ns,
        result_collect_ns: t.result_collect_ns,
        clear_job_ns: t.clear_job_ns,
        post_exec_ns: t.post_exec_ns,
    });
    for stage in &profile.stage_telemetry {
        let mut reports = stage
            .worker_samples
            .iter()
            .filter_map(|sample| sample.remote_memory);
        if let Some(first) = reports.next() {
            root.stage_memory.push(StageMemoryDto {
                stage_id: stage.stage_id,
                dispatched_bytes: first.dispatched_bytes,
                effective_bytes: std::iter::once(first)
                    .chain(reports)
                    .map(|m| m.effective_bytes)
                    .collect(),
            });
        }
    }
    root.stage_memory
        .sort_unstable_by_key(|entry| entry.stage_id);
    root.shuffle = profile.shuffle.as_ref().map(|edges| ShuffleProfileDto {
        critical_path: None,
        stages: Vec::new(),
        truncated: false,
        prior_attempt_missing: edges.prior_attempt_missing,
        omitted_edge_count: edges.omitted_edges.count(),
        omitted_edge_count_estimated: edges.omitted_edges.is_estimate(),
        omitted_counters: edges
            .omitted
            .iter()
            .map(|(m, n)| (m.label().to_owned(), *n))
            .collect(),
        edges: edges
            .edges
            .iter()
            .map(|(edge, counters)| ShuffleEdgeDto {
                exchange: edge.exchange.to_string(),
                sender: edge.sender,
                receiver: edge.receiver,
                counters: counters
                    .iter()
                    .map(|(metric, n)| (metric.label().to_owned(), *n))
                    .collect(),
            })
            .collect(),
        missing_workers: profile.missing_shuffle_workers.clone(),
    });
    if let Some(shuffle) = &mut root.shuffle {
        if let Some(tails) = &profile.task_tails {
            task_tails::collect(shuffle, tails, profile);
        }
        task_tails::limit_tree(&mut root);
    }
    Some(root)
}

pub fn profile_node_to_dto(node: &ExecutionProfileNode) -> ProfileNodeDto {
    build_profile_tree(node, &mut Default::default())
}

fn build_profile_tree(
    node: &ExecutionProfileNode,
    stages: &mut std::collections::HashMap<&u64, &ExecutionProfileNode>,
) -> ProfileNodeDto {
    let mut children: Vec<_> = node
        .children
        .iter()
        .map(|child| build_profile_tree(child, stages))
        .collect();
    if let goose_exec::ProfileOperatorKind::ExchangeSource { exchange_id } = node.kind
        && let Some(stage) = stages.remove(&exchange_id)
    {
        children.push(build_profile_tree(stage, stages));
    }
    ProfileNodeDto {
        pipelines: Vec::new(),
        query_timing_ns: None,
        stage_memory: Vec::new(),
        omitted_stage_memory_count: 0,
        shuffle: None,
        local_operator_ids: if node.metrics.incomplete_local_cost {
            Vec::new()
        } else {
            node.metrics
                .local_operator_ids
                .iter()
                .map(u64::to_string)
                .collect()
        },
        operator: goose_io::redact_uri_in_text(&node.operator),
        metrics: metrics_to_dto(&node.metrics),
        children,
    }
}

pub fn aggregate_bytes_scanned(profile: &ExecutionProfile) -> u64 {
    profile.aggregate_bytes_scanned()
}

pub fn rbo_trace_to_dtos(trace: &[RuleTraceEntry]) -> Vec<RboTraceDto> {
    trace
        .iter()
        .map(|e| RboTraceDto {
            iteration: e.iteration,
            rule_name: e.rule_name.to_string(),
            changed: e.changed,
            plan_tree: goose_io::redact_uri_in_text(&e.plan_tree),
        })
        .collect()
}

// JSON numbers cannot represent IEEE non-finite values. Preserve them distinctly from SQL NULL.
fn float_to_json(value: f64) -> Value {
    Number::from_f64(value)
        .map(Value::Number)
        .unwrap_or_else(|| {
            let text = if value.is_nan() {
                "NaN"
            } else if value.is_sign_negative() {
                "-Infinity"
            } else {
                "Infinity"
            };
            Value::String(text.to_string())
        })
}

pub fn scalar_to_json(val: &ScalarValue) -> Value {
    match val {
        ScalarValue::Null(_) => Value::Null,
        ScalarValue::Boolean(b) => Value::Bool(*b),
        ScalarValue::Int32(v) => Value::Number(Number::from(*v)),
        ScalarValue::Int8(v) => Value::Number(Number::from(*v)),
        ScalarValue::Int16(v) => Value::Number(Number::from(*v)),
        ScalarValue::UInt8(v) => Value::Number(Number::from(*v)),
        ScalarValue::UInt16(v) => Value::Number(Number::from(*v)),
        ScalarValue::UInt32(v) => Value::Number(Number::from(*v)),
        ScalarValue::UInt64(v) => Value::Number(Number::from(*v)),
        ScalarValue::Binary(_) => Value::String(val.to_string()),
        ScalarValue::Int64(v) => Value::Number(Number::from(*v)),
        ScalarValue::Float32(v) => float_to_json(f64::from(*v)),
        ScalarValue::Float64(v) => float_to_json(*v),
        ScalarValue::Decimal128(..) => Value::String(val.to_string()),
        ScalarValue::Utf8(s) => Value::String(s.clone()),
        ScalarValue::Variant(v) => {
            let json = v.to_json_string();
            serde_json::from_str(&json).unwrap_or(Value::String(json))
        }
        ScalarValue::Date32(days) => Value::String(format_date32(*days)),
        ScalarValue::TimestampMicros(us) => Value::String(goose_ir::format_timestamp_micros(*us)),
        _ => Value::String(val.to_string()),
    }
}

/// Encodes a scalar for HTTP JSON and console responses: stringifies integers beyond
/// JavaScript `Number.MAX_SAFE_INTEGER` and keeps JSON `null`/string `Variant` payloads
/// distinct from SQL `NULL`.
pub fn scalar_to_wire_json(val: &ScalarValue) -> Value {
    const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;
    match val {
        ScalarValue::Int64(v) if v.unsigned_abs() > MAX_SAFE_INTEGER => {
            Value::String(v.to_string())
        }
        ScalarValue::UInt64(v) if *v > MAX_SAFE_INTEGER => Value::String(v.to_string()),
        ScalarValue::Variant(v) => {
            let json = v.to_json_string();
            // Reserve wire null for SQL NULL. Keep JSON string quotes so the
            // string "null" remains distinct from the JSON null literal.
            if json == "null" || json.starts_with('"') {
                Value::String(json)
            } else {
                serde_json::from_str(&json).unwrap_or(Value::String(json))
            }
        }
        other => scalar_to_json(other),
    }
}

pub fn batches_to_json_rows(
    schema: &Schema,
    batches: &[RowVector],
    max_rows: usize,
) -> (Vec<FieldDto>, Vec<Vec<Value>>, usize, bool) {
    let columns = schema_to_field_dtos(schema);
    let mut rows = Vec::new();
    let mut total_rows = 0usize;
    let mut truncated = false;

    for batch in batches {
        let compacted = batch.compact();
        total_rows += compacted.num_rows;
        for r in 0..compacted.num_rows {
            if rows.len() < max_rows {
                let row_vals = compacted
                    .get_row(r)
                    .iter()
                    .map(scalar_to_wire_json)
                    .collect::<Vec<_>>();
                rows.push(row_vals);
            } else {
                truncated = true;
            }
        }
    }

    (columns, rows, total_rows, truncated)
}

/// Byte budgets apply before the coordinator returns a profile to any client.
mod task_tails {
    use std::collections::HashMap;
    use std::io::Write;
    use std::io::{self};

    use goose_exec::ExecutionProfile;
    use goose_exec::ExecutionProfileNode;
    use goose_exec::ProfileOperatorKind as Kind;
    use goose_exec::metrics::tails::Attempt;
    use goose_exec::metrics::tails::Distribution;
    use goose_exec::metrics::tails::TaskStage;
    use goose_exec::metrics::tails::TaskTails;
    use serde::Serialize;
    use serde_json::Value;
    use serde_json::json;

    use crate::history::ProfileNodeDto;
    use crate::history::ShuffleProfileDto;

    const STAGE_BYTES: usize = 16 * 1024;
    // Reserve space for the remote capture envelope and its query identifier.
    const QUERY_BYTES: usize = 1024 * 1024 - 512;

    struct ByteCount(usize);
    impl Write for ByteCount {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0 += buf.len();
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn size(value: &impl Serialize) -> usize {
        let mut count = ByteCount(0);
        serde_json::to_writer(&mut count, value).expect("profile fields serialize to JSON");
        count.0
    }

    fn distribution(d: &Distribution) -> Value {
        json!({"n":d.n,"p50":d.quantile(50),"p90":d.quantile(90),"max":d.max,"mean":d.mean(),
               "approximate":d.approximate()})
    }

    fn rest_breakdown(b: goose_ir::task_path::RestBreakdown) -> Value {
        json!({
            "rpc_overhead_ns": b.rpc_overhead_ns,
            "stage_setup_ns": b.stage_setup_ns,
            "scan_io_ns": b.scan_io_ns,
            "pool_queue_wait_ns": b.pool_queue_wait_ns,
            "os_off_cpu_ns": b.os_off_cpu_ns,
            "exchange_finish_ns": b.exchange_finish_ns,
            "residual_ns": b.residual_ns,
        })
    }

    fn attempt(a: &Attempt) -> Value {
        let mut obj = json!({"attempt":a.id.map(|id|id.to_string()),"shard":a.shard,"worker":a.worker,"replay":a.replay,
            "start_ns":a.start_ns,"end_ns":a.end_ns,"wall_ns":a.wall(),"input_rows":a.input_rows,"success":a.success,"phase_ns":a.parts,
            "rest_breakdown":rest_breakdown(a.rest_breakdown),
            "driver_skew_ns":a.skew.map(|s|s.span_ns), "slowest_driver":a.skew.map(|s|s.last_driver)});
        if let Some(ttff) = a.first_frame_ns {
            obj["first_frame_ns"] = ttff.into();
        }
        obj
    }

    fn stage_row(id: u64, stage: &TaskStage, tails: &TaskTails) -> Value {
        let buckets = stage
            .exchange
            .and_then(|id| tails.buckets.get(&id))
            .map(|b| {
                json!({"rows":distribution(&b.rows),"bytes":distribution(&b.bytes),
                   "row_max_mean":b.rows.max_mean(),"byte_max_mean":b.bytes.max_mean(),
                   "largest_by_bytes":b.largest_bytes})
            });
        let mut row = json!({"stage":id.to_string(),"exchange":stage.exchange.map(|e|e.to_string()),"is_root":stage.is_root,"wall_ns":distribution(&stage.elapsed),
               "max_p50":stage.max_p50(),"long_tail":stage.long_tail(),"evidence":stage.evidence(),
               "input_rows":distribution(&stage.inputs),"failures":stage.failures,"replays":stage.replays,
               "phase_ns":stage.parts.each_ref().map(distribution),
               "rest_breakdown":{
                   "rpc_overhead_ns":distribution(&stage.rest_breakdown[0]),
                   "stage_setup_ns":distribution(&stage.rest_breakdown[1]),
                   "scan_io_ns":distribution(&stage.rest_breakdown[2]),
                   "pool_queue_wait_ns":distribution(&stage.rest_breakdown[3]),
                   "os_off_cpu_ns":distribution(&stage.rest_breakdown[4]),
                   "exchange_finish_ns":distribution(&stage.rest_breakdown[5]),
                   "residual_ns":distribution(&stage.rest_breakdown[6]),
               },
               "unobserved_fraction":stage.unobserved_fraction(),
               "slowest":stage.slowest.iter().map(attempt).collect::<Vec<_>>(),"buckets":buckets,"truncated":stage.detail_limited});
        if stage.first_frame.n > 0 {
            row["first_frame_ns"] = distribution(&stage.first_frame);
        }
        row
    }

    /// Keep labels bounded by the set of physical operators. The display text
    /// may contain SQL arguments, paths or table names even in a shared capture.
    fn operators(node: &ExecutionProfileNode, labels: &mut Vec<&'static str>) {
        for child in &node.children {
            operators(child, labels);
        }
        let label = match node.kind {
            Kind::Scan { .. } => "Scan",
            Kind::HashJoin => "Hash join",
            Kind::SortMergeJoin => "Sort merge join",
            Kind::AsofJoin => "ASOF join",
            Kind::HashAgg(_) => "Hash aggregate",
            Kind::Distinct { .. } => "Distinct",
            Kind::Sort => "Sort",
            Kind::TopN => "Top N",
            Kind::Limit => "Limit",
            Kind::Window => "Window",
            Kind::Expand => "Expand",
            Kind::Unnest => "Unnest",
            Kind::Union => "Union",
            Kind::Intersect => "Intersect",
            Kind::Except => "Except",
            Kind::RuntimeFilter => "Runtime filter",
            Kind::MaterializeCte { .. } => "Materialize CTE",
            Kind::CteScan { .. } => "CTE scan",
            Kind::Sink => "Sink",
            Kind::Values => "Values",
            Kind::Filter => "Filter",
            Kind::Project => "Project",
            Kind::EmptyRelation => "Empty",
            Kind::ExchangeSource { .. } | Kind::ShuffleExchange | Kind::Other => return,
        };
        if !labels.contains(&label) {
            labels.push(label);
        }
    }

    fn critical_path(
        profile: &ShuffleProfileDto,
        tails: &TaskTails,
        execution: &ExecutionProfile,
    ) -> Value {
        if profile.prior_attempt_missing || !profile.missing_workers.is_empty() {
            return json!({"unavailable": "Missing worker or earlier query attempt"});
        }
        let path = match tails.critical_path() {
            Ok(path) => path,
            Err(reason) => return json!({"unavailable": reason}),
        };
        let ids = |values: &[u64]| values.iter().map(u64::to_string).collect::<Vec<_>>();
        let groups: Vec<_> = path
            .groups
            .iter()
            .map(|(id, group)| {
                let mut labels = Vec::new();
                for stage in &group.stages {
                    let node = match tails.stages[stage].exchange {
                        Some(exchange) => execution.exchange_profiles.get(&exchange),
                        None => execution.root.as_ref(),
                    };
                    if let Some(node) = node {
                        operators(node, &mut labels);
                    }
                }
                json!({
                    "id": id.to_string(),
                    "stages": ids(&group.stages),
                    "operators": labels,
                    "predecessors": ids(&group.predecessors),
                    "start_ns": group.start_ns,
                    "end_ns": group.end_ns,
                    "gap_ns": group.gap_ns,
                    "half_span_savings_ns": group.half_span_savings_ns,
                })
            })
            .collect();
        json!({
            "span_ns": path.span_ns,
            "path": ids(&path.path),
            "groups": groups,
            "savings_ns": path.savings_ns,
        })
    }

    pub(crate) fn collect(
        profile: &mut ShuffleProfileDto,
        tails: &TaskTails,
        execution: &ExecutionProfile,
    ) {
        profile.critical_path = Some(critical_path(profile, tails, execution));
        profile.truncated |= tails.truncated;
        let mut edge_bytes = HashMap::<&str, usize>::new();
        for edge in &profile.edges {
            *edge_bytes.entry(&edge.exchange).or_default() += size(edge) + 1;
        }
        for (&id, stage) in &tails.stages {
            let mut row = stage_row(id, stage, tails);
            let exchange = stage.exchange.map(|e| e.to_string());
            let peers = exchange
                .as_deref()
                .and_then(|e| edge_bytes.get(e))
                .copied()
                .unwrap_or(0);
            let budget = STAGE_BYTES.saturating_sub(peers + 4);
            if !stage.detail.is_empty() {
                row["details"] = Value::Array(stage.detail.iter().map(attempt).collect());
            }
            if size(&row) > budget {
                row["truncated"] = true.into();
                row.as_object_mut().unwrap().remove("details");
                if size(&row) > budget {
                    row.as_object_mut().unwrap().remove("slowest");
                    if size(&row) > budget {
                        row = json!({"stage":id.to_string(),"truncated":true});
                    }
                }
            }
            profile.truncated |= row["truncated"] == true;
            profile.stages.push(row);
        }
    }

    /// Operator text can contain large literals. Bound the returned tree as well as
    /// the exchange section, and keep the root so older readers can still open it.
    pub(crate) fn limit_tree(root: &mut ProfileNodeDto) {
        if size(root) <= QUERY_BYTES {
            return;
        }
        let Some(shuffle) = root.shuffle.as_mut() else {
            return;
        };
        shuffle.truncated = true;
        for stage in &mut shuffle.stages {
            if stage
                .as_object_mut()
                .is_some_and(|s| s.remove("details").is_some())
            {
                stage["truncated"] = true.into();
            }
        }
        if size(root) <= QUERY_BYTES {
            return;
        }
        root.children.clear();
        root.operator
            .truncate(root.operator.floor_char_boundary(256));
        root.local_operator_ids.clear();
        let shuffle = root.shuffle.as_mut().unwrap();
        // A failed-worker list is diagnostic. Preserve the fact that collection
        // was incomplete even if an unusually large roster cannot be named.
        if size(&shuffle.missing_workers) > STAGE_BYTES {
            shuffle.missing_workers = vec![format!(
                "{} workers (names omitted)",
                shuffle.missing_workers.len()
            )];
        }
        // Leave space for the independent stage-budget summary alongside the shuffle section.
        if size(&root.stage_memory) > STAGE_BYTES {
            root.omitted_stage_memory_count = root.stage_memory.len();
            root.stage_memory.clear();
        }
        let mut used = size(shuffle) + size(&root.stage_memory);
        while used > QUERY_BYTES - 4096 {
            let Some(last) = shuffle.stages.pop() else {
                break;
            };
            used = used.saturating_sub(size(&last));
        }
    }
}

#[cfg(feature = "test-utils")]
impl QueryHistory {
    /// Returns a cursor-paginated slice of recorded queries filtered by optional tenant.
    pub fn page_for_test(
        &self,
        limit: usize,
        tenant: Option<&str>,
        cursor: Option<&str>,
    ) -> Vec<QueryRecord> {
        self.page(limit, tenant, cursor)
    }
}
