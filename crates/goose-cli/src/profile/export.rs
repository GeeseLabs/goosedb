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

pub(crate) mod charts;
pub(crate) mod heap;
pub(crate) mod memory;
pub(crate) mod timeline;

use std::fs::File;
use std::io::BufReader;
use std::io::Read;
use std::io::Write;
use std::io::{self};
use std::path::Path;

use charts::Chart;
use goose_control::ProfileNodeDto;
use goose_control::profile_v1;
use serde::Deserialize;
use serde::Serialize;

use crate::output::QueryOutput;

pub const LIMIT: usize = 16 * 1024 * 1024;

#[derive(Deserialize, Serialize)]
struct Group {
    tid: u64,
    operator: String,
    #[serde(default, deserialize_with = "timeline::instance")]
    operator_id: Option<String>,
    pipeline: Option<u64>,
    driver: Option<u64>,
    phase: Option<String>,
    state: String,
    wall_ns: u64,
    thread_cpu_ns: Option<u64>,
    input_rows: Option<u64>,
    output_rows: Option<u64>,
    output_bytes: Option<u64>,
    cpu_ns_per_row: Option<f64>,
}

#[derive(Deserialize, Serialize)]
struct Driver {
    pipeline: u64,
    driver: u64,
    state: String,
    wall_ns: u64,
}

#[derive(Deserialize)]
struct Summary {
    pid: u64,
    query_id: String,
    query_wall_ns: u64,
    dropped_intervals: Option<u64>,
    groups: Vec<Group>,
    #[serde(default)]
    driver_intervals: Vec<Driver>,
}

#[derive(Deserialize)]
struct ResultProfile {
    capture_id: Option<String>,
    profile: Option<ProfileNodeDto>,
}

#[derive(Default, Serialize)]
pub struct Report {
    query_id: String,
    pub sql: Option<String>,
    wall_ms: f64,
    profile: Option<ProfileNodeDto>,
    pub charts: Vec<Chart>,
    #[serde(skip_serializing_if = "Option::is_none")]
    memory: Option<memory::MemoryReport>,
    groups: Vec<Group>,
    driver_intervals: Vec<Driver>,
    dropped_intervals: u64,
    window_us: f64,
    #[serde(skip)]
    routing_mode: Option<String>,
    #[serde(skip)]
    total_rows: Option<usize>,
    #[serde(skip)]
    bytes_scanned: Option<u64>,
}

// Strip plan arguments as well as the statement when sharing a report without SQL.
fn prepare_tree(node: &mut ProfileNodeDto, no_sql: bool, local_ids: bool) {
    if no_sql {
        let end = node
            .operator
            .find(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .unwrap_or(node.operator.len());
        node.operator.truncate(end);
        if node.operator.is_empty() {
            node.operator.push_str("Operator");
        }
    }
    if !local_ids {
        node.local_operator_ids.clear();
    }
    for child in &mut node.children {
        prepare_tree(child, no_sql, local_ids);
    }
}

pub(crate) fn is_ndjson_path(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("jsonl"))
}

pub(crate) fn is_json_path(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("json"))
}

pub(crate) fn is_svg_path(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("svg"))
}

pub(crate) fn validate_profile_export_path(path: &Path) -> Result<(), &'static str> {
    if path
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("html"))
        || is_json_path(path)
        || is_ndjson_path(path)
        || is_svg_path(path)
    {
        Ok(())
    } else {
        Err("profile export requires a .json, .gprof.jsonl, .html, or .svg destination")
    }
}

fn write_json_report(path: &Path, report: &Report) -> io::Result<()> {
    let mut file = File::create(path)?;
    serde_json::to_writer_pretty(&mut file, report).map_err(io::Error::other)?;
    writeln!(file)
}

pub fn operator_report(
    path: &Path,
    result: &QueryOutput,
    sql: &str,
    no_sql: bool,
) -> io::Result<()> {
    let mut profile = result.profile.clone();
    if let Some(root) = &mut profile {
        prepare_tree(root, no_sql, false);
    }
    let routing_mode = match result.routing_mode {
        goose_control::RoutingMode::LocalScaleUp => "local",
        goose_control::RoutingMode::DistributedCluster => "distributed",
    };
    let report = Report {
        query_id: result.query_id.clone(),
        wall_ms: result.wall_ms,
        profile,
        sql: (!no_sql).then(|| sql.to_owned()),
        routing_mode: Some(routing_mode.to_owned()),
        total_rows: Some(result.total_rows),
        bytes_scanned: Some(result.bytes_scanned),
        ..Report::default()
    };
    if is_json_path(path) {
        return write_json_report(path, &report);
    }
    if is_ndjson_path(path) {
        let doc = report_to_profile_v1(&report, no_sql, Some(routing_mode), Some(sql))?;
        return write_ndjson(path, &doc, profile_v1::DEFAULT_MAX_BYTES);
    }
    write_report(path, report, is_svg_path(path))
}

pub fn from_capture(dir: &Path, path: &Path, no_sql: bool) -> io::Result<()> {
    from_capture_with_budget(dir, path, no_sql, profile_v1::DEFAULT_MAX_BYTES)
}

pub(crate) fn from_capture_with_budget(
    dir: &Path,
    path: &Path,
    no_sql: bool,
    max_bytes: usize,
) -> io::Result<()> {
    let want_ndjson = is_ndjson_path(path);
    let want_json = is_json_path(path);
    let svg = match path
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("html" | "jsonl" | "json") => false,
        Some("svg") => true,
        _ => {
            return Err(io::Error::other(
                "choose a .json, .gprof.jsonl, .html, or .svg destination",
            ));
        }
    };
    if dir.is_file() {
        return from_ndjson_file(dir, path, no_sql, want_ndjson, svg, max_bytes);
    }
    if dir.join("cpu.json").is_file()
        && !dir.join("sample-window.json").is_file()
        && dir.join("profile.json").is_file()
    {
        let _ = crate::profile::samples::clip(dir);
    }
    // Local captures can predate the kind field. Keep their validation path intact.
    if !dir.join("trace.json").exists() {
        #[derive(Deserialize)]
        struct Distributed {
            kind: String,
            query_id: String,
            wall_ms: f64,
            operators: Option<ProfileNodeDto>,
            shuffle: Option<goose_control::ShuffleProfileDto>,
        }
        if let Ok(mut remote) = read::<Distributed>(&dir.join("profile.json"))
            && remote.kind == "distributed"
        {
            if svg {
                return Err(io::Error::other(
                    "distributed captures support .json, .html, and .gprof.jsonl export",
                ));
            }
            if let Some(root) = &mut remote.operators {
                root.shuffle = remote.shuffle;
                prepare_tree(root, no_sql, false);
            }
            let report = Report {
                query_id: remote.query_id,
                wall_ms: remote.wall_ms,
                sql: capture_sql(dir, no_sql)?,
                profile: remote.operators,
                ..Default::default()
            };
            if want_json {
                return write_json_report(path, &report);
            }
            if want_ndjson {
                let raw_sql = capture_sql(dir, false)?;
                let doc =
                    report_to_profile_v1(&report, no_sql, Some("distributed"), raw_sql.as_deref())?;
                return write_ndjson(path, &doc, max_bytes);
            }
            return write_report(path, report, false);
        }
    }
    let summary: Summary = read(&dir.join("profile.json"))?;
    let trace: timeline::Trace = read(&dir.join("trace.json"))?;
    let dropped_intervals = trace.dropped;
    if summary
        .dropped_intervals
        .is_some_and(|n| n != dropped_intervals)
    {
        return Err(io::Error::other(
            "trace.json and profile.json disagree on dropped intervals",
        ));
    }
    let (timeline, window_us) = trace.chart(
        summary.pid,
        &summary.query_id,
        summary.query_wall_ns as f64 / 1000.0,
    )?;
    let timeline_extent_us = timeline.extent;
    let mut charts = vec![timeline];
    if let Some(cpu) = optional(read(&dir.join("cpu.json")))? {
        charts.push(charts::flame(cpu, summary.pid)?);
    }
    let heap_path = dir.join(crate::profile::memory::HEAP_PEAK_FILENAME);
    if heap_path.is_file() {
        charts.push(heap::flame_from_file(&heap_path)?);
    }
    let memory = if let Some(mem_cap) = optional(read::<crate::profile::memory::MemoryCapture>(
        &dir.join("memory.json"),
    ))? {
        Some(memory::build_report(
            mem_cap,
            summary.pid,
            timeline_extent_us,
            &dir.join("trace.json"),
        )?)
    } else {
        None
    };
    let result: Option<ResultProfile> = optional(read(&dir.join("result.json")))?;
    let mut profile = None;
    if let Some(result) = result {
        if result
            .capture_id
            .as_ref()
            .is_some_and(|id| *id != summary.query_id)
        {
            return Err(io::Error::other(
                "result.json belongs to a different capture",
            ));
        }
        profile = result.profile;
        if let Some(root) = &mut profile {
            prepare_tree(root, no_sql, result.capture_id.is_some());
        }
    }
    let sql = capture_sql(dir, no_sql)?;
    let report = Report {
        query_id: summary.query_id,
        sql,
        wall_ms: summary.query_wall_ns as f64 / 1e6,
        profile,
        charts,
        memory,
        groups: summary.groups,
        driver_intervals: summary.driver_intervals,
        dropped_intervals,
        window_us,
        routing_mode: Some("local".to_owned()),
        total_rows: None,
        bytes_scanned: None,
    };
    if want_json {
        return write_json_report(path, &report);
    }
    if want_ndjson {
        let raw_sql = capture_sql(dir, false)?;
        let doc = report_to_profile_v1(&report, no_sql, Some("local"), raw_sql.as_deref())?;
        return write_ndjson(path, &doc, max_bytes);
    }
    write_report(path, report, svg)
}

fn from_ndjson_file(
    source: &Path,
    dest: &Path,
    no_sql: bool,
    want_ndjson: bool,
    svg: bool,
    max_bytes: usize,
) -> io::Result<()> {
    if svg {
        return Err(io::Error::other(
            "goose-profile-v1 files support .html and .gprof.jsonl export",
        ));
    }
    let raw = std::fs::read_to_string(source)
        .map_err(|e| io::Error::new(e.kind(), format!("{}: {e}", source.display())))?;
    let mut doc = profile_v1::ProfileDocument::from_ndjson(&raw).map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{}: {e}", source.display()),
        )
    })?;
    if no_sql && !doc.header.redacted {
        doc.header.redacted = true;
        doc.header.query.sql = None;
        doc.header.plans = None;
        for node in &mut doc.header.nodes {
            node.label = node.kind.clone();
        }
        doc.refresh_capabilities();
    }
    if want_ndjson {
        return write_ndjson(dest, &doc, max_bytes);
    }
    write_html_from_profile_v1(dest, &doc)
}

fn report_to_profile_v1(
    report: &Report,
    redacted: bool,
    routing_mode: Option<&str>,
    hash_source_sql: Option<&str>,
) -> io::Result<profile_v1::ProfileDocument> {
    let (nodes, operators, query_timing_ns, stage_memory, omitted_stage_memory_count, shuffle) =
        if let Some(root) = &report.profile {
            let (nodes, operators) = profile_v1::flatten_profile_tree(root, redacted);
            (
                nodes,
                operators,
                root.query_timing_ns,
                root.stage_memory.clone(),
                root.omitted_stage_memory_count,
                root.shuffle.clone(),
            )
        } else {
            (
                Vec::new(),
                std::collections::BTreeMap::new(),
                None,
                Vec::new(),
                0,
                None,
            )
        };

    let mut mem_samples = Vec::new();
    let mut memory_summary = None;
    if let Some(mem) = &report.memory {
        for sample in &mem.samples {
            mem_samples.push(profile_v1::ProfileMemSample {
                t_ms: sample.t_us / 1000.0,
                worker: Some("local".to_owned()),
                rss_bytes: sample.rss_bytes,
                allocated_bytes: sample.allocated_bytes,
                active_bytes: sample.active_bytes,
                resident_bytes: sample.resident_bytes,
                retained_bytes: sample.retained_bytes,
                mapped_bytes: sample.mapped_bytes,
                top_ops: sample.top_ops.clone(),
            });
        }
        let mut summary_val =
            serde_json::to_value(mem).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        if let Some(obj) = summary_val.as_object_mut() {
            obj.remove("samples");
        }
        memory_summary = Some(summary_val);
    }

    let mut lanes = Vec::with_capacity(report.charts.len());
    for chart in &report.charts {
        let chart_lanes = serde_json::to_value(&chart.lanes)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let lane_vec = chart_lanes.as_array().cloned().unwrap_or_default();
        lanes.push(profile_v1::ProfileLanes {
            title: chart.title.to_owned(),
            unit: chart.unit.to_owned(),
            extent: chart.extent,
            window_us: (chart.unit == "us" && report.window_us > 0.0).then_some(report.window_us),
            lanes: lane_vec,
        });
    }

    let groups = serde_json::to_value(&report.groups)
        .ok()
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let driver_intervals = serde_json::to_value(&report.driver_intervals)
        .ok()
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();

    let hash_input = hash_source_sql
        .or(report.sql.as_deref())
        .unwrap_or(&report.query_id);

    let mut doc = profile_v1::ProfileDocument {
        header: profile_v1::ProfileHeader {
            format: profile_v1::FORMAT.to_owned(),
            schema_version: profile_v1::SCHEMA_VERSION,
            capabilities: Vec::new(),
            redacted,
            synthetic: false,
            query: profile_v1::ProfileQueryMeta {
                id: report.query_id.clone(),
                hash: profile_v1::hash_query_text(hash_input),
                sql: (!redacted).then(|| report.sql.clone()).flatten(),
                routing_mode: routing_mode.map(ToOwned::to_owned),
                started_at_ms: None,
                engine_version: Some(env!("CARGO_PKG_VERSION").to_owned()),
                build_commit: option_env!("GOOSE_BUILD_COMMIT").map(ToOwned::to_owned),
                sample_ms: None,
                workers: if routing_mode == Some("local") {
                    vec!["local".to_owned()]
                } else {
                    Vec::new()
                },
            },
            nodes,
            plans: None,
        },
        ticks: Vec::new(),
        mem_samples,
        lanes,
        summary: Some(profile_v1::ProfileSummary {
            pipelines: report
                .profile
                .as_ref()
                .map(|root| root.pipelines.clone())
                .unwrap_or_default(),
            status: "succeeded".to_owned(),
            wall_ms: report.wall_ms,
            error: None,
            query_timing_ns,
            operators,
            shuffle,
            stage_memory,
            omitted_stage_memory_count,
            memory_summary,
            groups,
            driver_intervals,
            dropped_intervals: report.dropped_intervals,
            window_us: (report.window_us > 0.0).then_some(report.window_us),
            compaction: None,
        }),
    };
    doc.refresh_capabilities();
    Ok(doc)
}

fn write_ndjson(
    path: &Path,
    doc: &profile_v1::ProfileDocument,
    max_bytes: usize,
) -> io::Result<()> {
    let ndjson = doc
        .to_ndjson_bounded(max_bytes)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
    tmp.write_all(ndjson.as_bytes())?;
    if let Some(existing) = optional(std::fs::metadata(path))? {
        tmp.as_file().set_permissions(existing.permissions())?;
    }
    tmp.as_file().sync_all()?;
    tmp.persist(path)?;
    Ok(())
}

fn write_html_from_profile_v1(path: &Path, doc: &profile_v1::ProfileDocument) -> io::Result<()> {
    let profile = doc.to_profile_node_dto();
    let summary = doc.summary.as_ref();
    let memory = summary.and_then(|s| s.memory_summary.clone()).map(|mut v| {
        if let Some(obj) = v.as_object_mut() {
            let samples: Vec<serde_json::Value> = doc
                .mem_samples
                .iter()
                .map(|m| {
                    serde_json::json!({
                        "t_us": m.t_ms * 1000.0,
                        "rss_bytes": m.rss_bytes,
                        "allocated_bytes": m.allocated_bytes,
                        "active_bytes": m.active_bytes,
                        "resident_bytes": m.resident_bytes,
                        "retained_bytes": m.retained_bytes,
                        "mapped_bytes": m.mapped_bytes,
                        "top_ops": m.top_ops,
                    })
                })
                .collect();
            obj.insert("samples".to_owned(), serde_json::Value::Array(samples));
        }
        v
    });
    let charts: Vec<serde_json::Value> = doc
        .lanes
        .iter()
        .map(|l| {
            serde_json::json!({
                "title": l.title,
                "unit": l.unit,
                "extent": l.extent,
                "lanes": l.lanes,
            })
        })
        .collect();
    let payload = serde_json::json!({
        "query_id": doc.header.query.id,
        "sql": doc.header.query.sql,
        "wall_ms": summary.map_or(0.0, |s| s.wall_ms),
        "profile": profile,
        "charts": charts,
        "memory": memory,
        "groups": summary.map(|s| s.groups.clone()).unwrap_or_default(),
        "driver_intervals": summary.map(|s| s.driver_intervals.clone()).unwrap_or_default(),
        "dropped_intervals": summary.map_or(0, |s| s.dropped_intervals),
        "window_us": summary.and_then(|s| s.window_us).unwrap_or(0.0),
    });

    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
    let (head, body) = goose_control::http_server::CONSOLE_HTML
        .rsplit_once("</head>")
        .ok_or_else(|| io::Error::other("missing Console HTML head"))?;
    let mut bytes = Limited { data: Vec::new() };
    write!(
        bytes,
        "{head}<script id=\"goose-profile\" type=\"application/json\">"
    )?;
    payload.serialize(&mut serde_json::Serializer::with_formatter(
        &mut bytes, ScriptJson,
    ))?;
    write!(bytes, "</script></head>{body}")?;
    tmp.write_all(&bytes.data)?;
    if let Some(existing) = optional(std::fs::metadata(path))? {
        tmp.as_file().set_permissions(existing.permissions())?;
    }
    tmp.as_file().sync_all()?;
    tmp.persist(path)?;
    Ok(())
}

fn capture_sql(dir: &Path, omit: bool) -> io::Result<Option<String>> {
    Ok(if omit {
        None
    } else if let Some(file) = optional(File::open(dir.join("query.sql")))? {
        let mut sql = Vec::new();
        file.take(LIMIT as u64 + 1).read_to_end(&mut sql)?;
        if sql.len() > LIMIT {
            return Err(io::Error::other(
                "SQL alone exceeds 16 MiB; export with --no-sql",
            ));
        }
        Some(String::from_utf8(sql).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?)
    } else {
        None
    })
}

fn optional<T>(result: io::Result<T>) -> io::Result<Option<T>> {
    match result {
        Ok(v) => Ok(Some(v)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

fn read<T: serde::de::DeserializeOwned>(path: &Path) -> io::Result<T> {
    let file = File::open(path)
        .map_err(|e| io::Error::new(e.kind(), format!("{}: {e}", path.display())))?;
    serde_json::from_reader(BufReader::new(file)).map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{}: {e}", path.display()),
        )
    })
}

pub fn write_report(path: &Path, mut report: Report, svg: bool) -> io::Result<()> {
    if svg
        && report.charts.iter().all(|chart| chart.lanes.is_empty())
        && let Some(root) = &report.profile
    {
        report.charts = charts::from_operator_profile(root, report.wall_ms);
    }
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
    loop {
        let mut bytes = Limited { data: Vec::new() };
        let result = if svg {
            let summary = charts::SvgSummary {
                query_id: &report.query_id,
                wall_ms: report.wall_ms,
                routing_mode: report.routing_mode.as_deref(),
                total_rows: report.total_rows,
                bytes_scanned: report.bytes_scanned,
                sql: report.sql.as_deref(),
                operator_count: report
                    .profile
                    .as_ref()
                    .map_or(0, charts::count_profile_nodes),
            };
            charts::write_svg(&mut bytes, summary, &report.charts, report.memory.as_ref())
        } else {
            write_html(&mut bytes, &report)
        };
        match result {
            Ok(()) => {
                tmp.write_all(&bytes.data)?;
                if let Some(existing) = optional(std::fs::metadata(path))? {
                    tmp.as_file().set_permissions(existing.permissions())?;
                }
                tmp.as_file().sync_all()?;
                tmp.persist(path)?;
                return Ok(());
            }
            Err(e) if e.kind() == io::ErrorKind::FileTooLarge => {
                if report
                    .charts
                    .first_mut()
                    .is_some_and(|chart| timeline::coarsen(chart, &mut report.window_us))
                {
                    continue;
                }
                return Err(io::Error::other(oversize_message(&report, svg)?));
            }
            Err(e) => return Err(e),
        }
    }
}

// Measure the escaped sections only on the failure path. Counting writes avoids
// allocating another copy of a report that already exceeds the limit.
#[derive(Default)]
struct ByteCount(usize);

impl Write for ByteCount {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 += bytes.len();
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn json_size(value: &impl Serialize) -> io::Result<usize> {
    let mut count = ByteCount::default();
    value.serialize(&mut serde_json::Serializer::with_formatter(
        &mut count, ScriptJson,
    ))?;
    Ok(count.0)
}

pub fn oversize_message(report: &Report, svg: bool) -> io::Result<String> {
    let mut sections = Vec::new();
    if !svg {
        sections.extend([
            ("SQL", json_size(&report.sql)?, "retry with --no-sql"),
            (
                "operator tree",
                json_size(&report.profile)?,
                "export a static .svg preview",
            ),
            (
                "operator groups",
                json_size(&report.groups)?,
                "export a static .svg preview",
            ),
            (
                "driver summaries",
                json_size(&report.driver_intervals)?,
                "export a static .svg preview",
            ),
            (
                "HTML viewer",
                goose_control::http_server::CONSOLE_HTML.len(),
                "export a static .svg preview",
            ),
        ]);
    }
    for chart in &report.charts {
        let size = if svg {
            let mut count = ByteCount::default();
            charts::write_svg(
                &mut count,
                charts::SvgSummary::default(),
                std::slice::from_ref(chart),
                None,
            )?;
            count.0
        } else {
            json_size(chart)?
        };
        let advice = if chart.unit == "samples" {
            "inspect cpu.json with samply load, or export from a capture copy without cpu.json"
        } else if chart.unit == "bytes" {
            "inspect heap-peak.prof with jeprof, or export from a capture copy without heap-peak.prof"
        } else {
            "open trace.json in Perfetto to inspect the timeline"
        };
        sections.push((chart.title, size, advice));
    }
    let (name, bytes, advice) = sections.into_iter().max_by_key(|part| part.1).unwrap_or((
        "SVG viewer",
        0,
        "open trace.json in Perfetto",
    ));
    Ok(format!(
        "report exceeds 16 MiB after timeline compaction. Largest section: {name} ({bytes} bytes). {advice}"
    ))
}

pub struct Limited {
    pub data: Vec<u8>,
}
impl Write for Limited {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > LIMIT - self.data.len() {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        self.data.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn write_html(out: &mut impl Write, report: &Report) -> io::Result<()> {
    let (head, body) = goose_control::http_server::CONSOLE_HTML
        .rsplit_once("</head>")
        .ok_or_else(|| io::Error::other("missing Console HTML head"))?;
    write!(
        out,
        "{head}<script id=\"goose-profile\" type=\"application/json\">"
    )?;
    report.serialize(&mut serde_json::Serializer::with_formatter(
        &mut *out, ScriptJson,
    ))?;
    write!(out, "</script></head>{body}")
}

// HTML ends a script element even inside quoted JSON. Escape '<' as part of serialization
// so that the output budget also bounds the encoded payload while it is being written.
struct ScriptJson;
impl serde_json::ser::Formatter for ScriptJson {
    fn write_string_fragment<W: ?Sized + Write>(
        &mut self,
        writer: &mut W,
        fragment: &str,
    ) -> io::Result<()> {
        for part in fragment.split_inclusive('<') {
            if let Some(text) = part.strip_suffix('<') {
                writer.write_all(text.as_bytes())?;
                writer.write_all(br"\u003c")?;
            } else {
                writer.write_all(part.as_bytes())?;
            }
        }
        Ok(())
    }
}
