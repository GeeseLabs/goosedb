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

use std::collections::BTreeMap;
use std::io::Write;
use std::io::{self};

use serde::Deserialize;
use serde::Serialize;

#[derive(Serialize)]
pub struct Chart {
    pub title: &'static str,
    pub unit: &'static str,
    pub extent: f64,
    pub lanes: Vec<Lane>,
}

#[derive(Default, Serialize)]
pub struct Lane {
    pub name: String,
    pub bars: Vec<Bar>,
}

#[derive(Default, Serialize)]
pub struct Bar {
    pub start: f64,
    pub width: f64,
    pub label: String,
    pub category: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<crate::profile::export::timeline::Details>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bucket: Option<crate::profile::export::timeline::Bucket>,
}

#[derive(Deserialize)]
pub struct CpuProfile {
    #[serde(default)]
    libs: Vec<Library>,
    threads: Vec<Thread>,
}

#[derive(Deserialize)]
struct Library {
    name: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Thread {
    pid: Option<serde_json::Value>,
    samples: Samples,
    stack_table: Stacks,
    frame_table: Frames,
    func_table: Functions,
    #[serde(default)]
    resource_table: Resources,
    string_array: Vec<String>,
}

#[derive(Deserialize)]
struct Samples {
    stack: Vec<Option<usize>>,
    weight: Option<Vec<usize>>,
}
#[derive(Deserialize)]
struct Stacks {
    prefix: Vec<Option<usize>>,
    frame: Vec<usize>,
}
#[derive(Deserialize)]
struct Frames {
    func: Vec<usize>,
}
#[derive(Deserialize)]
struct Functions {
    name: Vec<usize>,
    #[serde(default)]
    resource: Vec<i64>,
}

#[derive(Default, Deserialize)]
struct Resources {
    #[serde(default)]
    lib: Vec<Option<i64>>,
}

#[derive(Default)]
struct Node {
    count: usize,
    children: BTreeMap<String, Node>,
}

pub fn flame(cpu: CpuProfile, pid: u64) -> io::Result<Chart> {
    let invalid = || io::Error::new(io::ErrorKind::InvalidData, "invalid CPU sample stack");
    let mut root = Node::default();
    for thread in cpu.threads {
        if thread
            .pid
            .as_ref()
            .is_some_and(|value| crate::profile::samples::parse_samply_id(value) != Some(pid))
        {
            return Err(io::Error::other("cpu.json belongs to a different process"));
        }
        let function_names = thread
            .func_table
            .name
            .iter()
            .enumerate()
            .map(|(i, name)| {
                let name = thread.string_array.get(*name).ok_or_else(invalid)?;
                let library = thread
                    .func_table
                    .resource
                    .get(i)
                    .and_then(|r| usize::try_from(*r).ok())
                    .and_then(|r| thread.resource_table.lib.get(r).copied().flatten())
                    .and_then(|lib| usize::try_from(lib).ok())
                    .and_then(|lib| cpu.libs.get(lib));
                Ok::<_, io::Error>(match library {
                    Some(lib) => format!("{} · {name}", lib.name),
                    None => name.clone(),
                })
            })
            .collect::<io::Result<Vec<_>>>()?;
        if thread
            .samples
            .weight
            .as_ref()
            .is_some_and(|w| w.len() != thread.samples.stack.len())
        {
            return Err(invalid());
        }
        let mut counts = BTreeMap::new();
        for (i, sample) in thread.samples.stack.into_iter().enumerate() {
            if let Some(index) = sample {
                let weight = thread.samples.weight.as_ref().map_or(1, |w| w[i]);
                if weight > 0 {
                    *counts.entry(index).or_insert(0usize) += weight;
                }
            }
        }
        for (leaf, count) in counts {
            let mut names = Vec::new();
            let mut index = leaf;
            loop {
                let frame = *thread.stack_table.frame.get(index).ok_or_else(invalid)?;
                let func = *thread.frame_table.func.get(frame).ok_or_else(invalid)?;
                names.push(function_names.get(func).ok_or_else(invalid)?);
                match *thread.stack_table.prefix.get(index).ok_or_else(invalid)? {
                    None => break,
                    Some(parent) if parent < index => index = parent,
                    _ => return Err(invalid()),
                }
            }
            let mut node = &mut root;
            node.count += count;
            for name in names.into_iter().rev() {
                node = node.children.entry(name.clone()).or_default();
                node.count += count;
            }
        }
    }
    let extent = root.count as f64;
    let mut lanes = Vec::<Lane>::new();
    let mut stack = vec![(&root, 0usize, 0usize)];
    while let Some((parent, depth, mut start)) = stack.pop() {
        if parent.children.is_empty() {
            continue;
        }
        if lanes.len() <= depth {
            lanes.push(Lane {
                name: format!("Frame {}", depth + 1),
                bars: Vec::new(),
            });
        }
        for (name, node) in &parent.children {
            lanes[depth].bars.push(Bar {
                start: start as f64,
                width: node.count as f64,
                label: name.clone(),
                category: "cpu".into(),
                ..Bar::default()
            });
            stack.push((node, depth + 1, start));
            start += node.count;
        }
    }
    for lane in &mut lanes {
        lane.bars.sort_by(|a, b| a.start.total_cmp(&b.start));
    }
    Ok(Chart {
        title: "Sampled CPU stacks",
        unit: "samples",
        extent,
        lanes,
    })
}

pub fn count_profile_nodes(node: &goose_control::ProfileNodeDto) -> usize {
    1 + node.children.iter().map(count_profile_nodes).sum::<usize>()
}

fn single_line(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn clip_chars(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_owned();
    }
    let mut out: String = text.chars().take(max_chars.saturating_sub(1)).collect();
    out.push('…');
    out
}

/// Builds deterministic operator-level duration and row-throughput charts from an execution
/// `ProfileNodeDto` tree so static `.svg` exports render visual breakdowns even without thread
/// timeline trace files (`--connect`, `.perf export`, and multi-statement `--perf-out`).
pub fn from_operator_profile(
    root: &goose_control::ProfileNodeDto,
    query_wall_ms: f64,
) -> Vec<Chart> {
    const MAX_SVG_OPERATORS: usize = 48;

    struct FlatOp {
        index: usize,
        lane_name: String,
        raw_operator: String,
        wall_ms: f64,
        rows_in: u64,
        rows_out: u64,
        bytes_scanned: u64,
        spilled_bytes: u64,
    }

    fn walk(
        node: &goose_control::ProfileNodeDto,
        pad: goose_ir::display::TreePrefix,
        out: &mut Vec<FlatOp>,
    ) {
        let index = out.len() + 1;
        let op_clean = single_line(&node.operator);
        let op_clean = if op_clean.is_empty() {
            "Operator".to_owned()
        } else {
            op_clean
        };
        let prefixed = format!("{pad}[{index}] {op_clean}");
        let m = &node.metrics;
        let wall_ms = if m.wall_time_ms.is_finite() && m.wall_time_ms > 0.0 {
            m.wall_time_ms
        } else {
            0.0
        };
        out.push(FlatOp {
            index,
            lane_name: clip_chars(&prefixed, 28),
            raw_operator: op_clean,
            wall_ms,
            rows_in: m.rows_in,
            rows_out: m.rows_out,
            bytes_scanned: m.bytes_scanned,
            spilled_bytes: m.spilled_bytes,
        });
        for (i, child) in node.children.iter().enumerate() {
            walk(child, pad.child(i + 1 == node.children.len()), out);
        }
    }

    let mut ops = Vec::new();
    walk(root, goose_ir::display::TreePrefix::default(), &mut ops);
    if ops.len() > MAX_SVG_OPERATORS {
        let mut ranked: Vec<usize> = (0..ops.len()).collect();
        ranked.sort_by(|&a, &b| {
            ops[b]
                .wall_ms
                .total_cmp(&ops[a].wall_ms)
                .then_with(|| ops[a].index.cmp(&ops[b].index))
        });
        ranked.truncate(MAX_SVG_OPERATORS);
        ranked.sort_unstable();
        ops = ranked
            .into_iter()
            .map(|idx| {
                std::mem::replace(
                    &mut ops[idx],
                    FlatOp {
                        index: 0,
                        lane_name: String::new(),
                        raw_operator: String::new(),
                        wall_ms: 0.0,
                        rows_in: 0,
                        rows_out: 0,
                        bytes_scanned: 0,
                        spilled_bytes: 0,
                    },
                )
            })
            .collect();
    }

    let safe_query_ms = if query_wall_ms.is_finite() && query_wall_ms > 0.0 {
        query_wall_ms
    } else {
        0.0
    };
    let max_op_ms = ops.iter().map(|op| op.wall_ms).fold(0.0_f64, f64::max);
    let wall_extent = max_op_ms.max(safe_query_ms).max(0.001);

    let wall_lanes: Vec<Lane> = ops
        .iter()
        .map(|op| {
            let category = if op.spilled_bytes > 0 {
                "spill"
            } else if op.bytes_scanned > 0 {
                "scan"
            } else {
                "compute"
            };
            let mut detail = format!(
                "{} · {} → {} rows",
                op.raw_operator, op.rows_in, op.rows_out
            );
            if op.bytes_scanned > 0 {
                detail.push_str(&format!(
                    ", scanned {}",
                    crate::output::bytes(op.bytes_scanned)
                ));
            }
            if op.spilled_bytes > 0 {
                detail.push_str(&format!(
                    ", spilled {}",
                    crate::output::bytes(op.spilled_bytes)
                ));
            }
            Lane {
                name: op.lane_name.clone(),
                bars: vec![Bar {
                    start: 0.0,
                    width: op.wall_ms,
                    label: detail,
                    category: category.to_owned(),
                    ..Bar::default()
                }],
            }
        })
        .collect();

    let mut result = vec![Chart {
        title: "Operator wall time",
        unit: "ms",
        extent: wall_extent,
        lanes: wall_lanes,
    }];

    let max_rows = ops
        .iter()
        .map(|op| op.rows_out.max(op.rows_in))
        .max()
        .unwrap_or(0);
    if max_rows > 0 {
        let row_extent = ops
            .iter()
            .map(|op| op.rows_out)
            .max()
            .unwrap_or(0)
            .max(max_rows)
            .max(1) as f64;
        let row_lanes: Vec<Lane> = ops
            .iter()
            .map(|op| Lane {
                name: op.lane_name.clone(),
                bars: vec![Bar {
                    start: 0.0,
                    width: op.rows_out as f64,
                    label: format!(
                        "{} · in={} out={} ({:.2} ms)",
                        op.raw_operator, op.rows_in, op.rows_out, op.wall_ms
                    ),
                    category: "rows".to_owned(),
                    ..Bar::default()
                }],
            })
            .collect();
        result.push(Chart {
            title: "Operator output rows",
            unit: "rows",
            extent: row_extent,
            lanes: row_lanes,
        });
    }

    result
}

#[derive(Clone, Copy, Default)]
pub struct SvgSummary<'a> {
    pub query_id: &'a str,
    pub wall_ms: f64,
    pub routing_mode: Option<&'a str>,
    pub total_rows: Option<usize>,
    pub bytes_scanned: Option<u64>,
    pub sql: Option<&'a str>,
    pub operator_count: usize,
}

fn xml(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        if !matches!(
            ch,
            '\t' | '\n' | '\r' | '\u{20}'..='\u{d7ff}' | '\u{e000}'..='\u{fffd}' | '\u{10000}'..='\u{10ffff}'
        ) {
            continue;
        }
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            _ => out.push(ch),
        }
    }
    out
}

fn fmt_mib(bytes: u64) -> String {
    format!("{:.1} MiB", bytes as f64 / (1024.0 * 1024.0))
}

pub(crate) fn write_svg(
    mut out: impl Write,
    summary: SvgSummary<'_>,
    charts: &[Chart],
    memory: Option<&crate::profile::export::memory::MemoryReport>,
) -> io::Result<()> {
    let active_charts: Vec<&Chart> = charts.iter().filter(|c| !c.lanes.is_empty()).collect();
    let has_mem = memory.is_some_and(|m| !m.samples.is_empty());
    let has_body = has_mem || !active_charts.is_empty();
    let sql_preview = summary
        .sql
        .map(single_line)
        .filter(|s| !s.is_empty())
        .map(|s| clip_chars(&s, 130));

    let card_inner_h: usize =
        54 + if sql_preview.is_some() { 20 } else { 0 } + if !has_body { 22 } else { 0 };
    let header_height = card_inner_h + 22;

    let mem_height = memory.map_or(0, |m| {
        if m.samples.is_empty() {
            0
        } else if m.between_samples_warning {
            260
        } else {
            240
        }
    });
    let height: usize = header_height
        + active_charts
            .iter()
            .map(|chart| 60 + chart.lanes.len() * 22)
            .sum::<usize>()
        + mem_height;

    writeln!(
        out,
        r##"<svg xmlns="http://www.w3.org/2000/svg" role="img" width="1200" height="{height}" viewBox="0 0 1200 {height}"><title>GooseDB query profile</title><rect width="100%" height="100%" fill="white"/><g font-family="sans-serif" fill="#18181b">"##
    )?;
    writeln!(
        out,
        r##"<rect x="10" y="10" width="1180" height="{card_inner_h}" rx="6" fill="#fafafa" stroke="#e4e4e7"/>"##
    )?;
    let wall_ms = if summary.wall_ms.is_finite() && summary.wall_ms >= 0.0 {
        summary.wall_ms
    } else {
        0.0
    };
    let mut meta_parts = vec![format!("wall {wall_ms:.2} ms")];
    if !summary.query_id.is_empty() {
        meta_parts.insert(0, format!("query {}", summary.query_id));
    }
    if let Some(mode) = summary.routing_mode.filter(|m| !m.is_empty()) {
        meta_parts.push(format!("mode {mode}"));
    }
    if summary.operator_count > 0 {
        meta_parts.push(format!(
            "{} {}",
            summary.operator_count,
            if summary.operator_count == 1 {
                "operator"
            } else {
                "operators"
            }
        ));
    }
    if let Some(rows) = summary.total_rows {
        meta_parts.push(format!("{rows} rows"));
    }
    if let Some(bytes) = summary.bytes_scanned.filter(|&b| b > 0) {
        meta_parts.push(format!("scanned {}", crate::output::bytes(bytes)));
    }
    writeln!(
        out,
        r##"<text x="24" y="34" font-size="16" font-weight="bold">GooseDB Query Profile</text><text x="24" y="53" font-size="12" fill="#52525b">{}</text>"##,
        xml(&meta_parts.join(" · "))
    )?;
    let mut card_y = 53usize;
    if let Some(sql_line) = &sql_preview {
        card_y += 20;
        writeln!(
            out,
            r##"<text x="24" y="{card_y}" font-family="monospace" font-size="11" fill="#3f3f46">{}</text>"##,
            xml(sql_line)
        )?;
    }
    if !has_body {
        card_y += 22;
        writeln!(
            out,
            r##"<text x="24" y="{card_y}" font-size="12" fill="#71717a">No operator breakdown recorded for this statement.</text>"##
        )?;
    }
    let mut y = header_height;
    if let Some(mem) = memory.filter(|m| !m.samples.is_empty()) {
        y += 30;
        let peak_label = match (mem.sampled_peak_rss_bytes, mem.vm_hwm_bytes) {
            (Some(s), Some(h)) => format!(
                "Memory timeline · sampled peak RSS {} · VmHWM {} ({} ms interval)",
                fmt_mib(s),
                fmt_mib(h),
                mem.interval_ms
            ),
            (Some(s), None) => format!(
                "Memory timeline · sampled peak RSS {} ({} ms interval)",
                fmt_mib(s),
                mem.interval_ms
            ),
            _ => format!("Memory timeline ({} ms interval)", mem.interval_ms),
        };
        writeln!(
            out,
            r#"<text x="10" y="{y}" font-size="19">{}</text>"#,
            xml(&peak_label)
        )?;
        y += 18;
        if mem.between_samples_warning {
            let warn = format!(
                "Warning: Peak may have occurred between samples (VmHWM {} vs sampled peak RSS {}, +{:.1}%)",
                fmt_mib(mem.vm_hwm_bytes.unwrap_or(0)),
                fmt_mib(mem.sampled_peak_rss_bytes.unwrap_or(0)),
                mem.vm_hwm_gap_pct.unwrap_or(0.0)
            );
            writeln!(
                out,
                r##"<text x="10" y="{y}" font-size="12" fill="#b45309">{}</text>"##,
                xml(&warn)
            )?;
            y += 18;
        }
        let plot_x = 220.0;
        let plot_w = 970.0;
        let plot_y = y as f64;
        let plot_h = 130.0;
        let max_bytes = mem
            .samples
            .iter()
            .flat_map(|s| {
                [
                    s.rss_bytes,
                    s.allocated_bytes,
                    s.active_bytes,
                    s.resident_bytes,
                    s.retained_bytes,
                ]
            })
            .flatten()
            .chain(mem.vm_hwm_bytes)
            .max()
            .unwrap_or(1)
            .max(1) as f64;
        let extent = mem.extent_us.max(1.0);
        writeln!(
            out,
            r##"<rect x="{plot_x:.1}" y="{plot_y:.1}" width="{plot_w:.1}" height="{plot_h:.1}" fill="#fafafa" stroke="#d4d4d8"/>"##
        )?;
        writeln!(
            out,
            r##"<text x="212" y="{:.1}" font-size="11" text-anchor="end" fill="#52525b">{}</text>"##,
            plot_y + 12.0,
            xml(&fmt_mib(max_bytes as u64))
        )?;
        writeln!(
            out,
            r##"<text x="212" y="{:.1}" font-size="11" text-anchor="end" fill="#52525b">0 MiB</text>"##,
            plot_y + plot_h
        )?;
        if let Some(hwm) = mem.vm_hwm_bytes {
            let hy = plot_y + plot_h - (hwm as f64 / max_bytes) * plot_h;
            writeln!(
                out,
                r##"<line x1="{plot_x:.1}" y1="{hy:.2}" x2="{:.1}" y2="{hy:.2}" stroke="#dc2626" stroke-dasharray="4 3" stroke-width="1"/>"##,
                plot_x + plot_w
            )?;
        }
        type MemorySeries = (
            &'static str,
            &'static str,
            fn(&crate::profile::export::memory::MemoryPoint) -> Option<u64>,
        );
        let series: [MemorySeries; 5] = [
            ("OS RSS", "#18181b", |s| s.rss_bytes),
            ("jemalloc resident", "#2563eb", |s| s.resident_bytes),
            ("jemalloc active", "#0d9488", |s| s.active_bytes),
            ("jemalloc allocated", "#16a34a", |s| s.allocated_bytes),
            ("jemalloc retained", "#9333ea", |s| s.retained_bytes),
        ];
        for (idx, (label, color, extract)) in series.iter().enumerate() {
            let mut pts = String::new();
            for s in &mem.samples {
                if let Some(v) = extract(s) {
                    let sx = plot_x + (s.t_us / extent).clamp(0.0, 1.0) * plot_w;
                    let sy = plot_y + plot_h - (v as f64 / max_bytes) * plot_h;
                    if !pts.is_empty() {
                        pts.push(' ');
                    }
                    pts.push_str(&format!("{sx:.1},{sy:.1}"));
                }
            }
            if !pts.is_empty() {
                writeln!(
                    out,
                    r#"<polyline fill="none" stroke="{color}" stroke-width="1.6" points="{pts}"><title>{}</title></polyline>"#,
                    xml(label)
                )?;
                let ly = plot_y + 16.0 + idx as f64 * 16.0;
                writeln!(
                    out,
                    r#"<line x1="12" y1="{:.1}" x2="28" y2="{:.1}" stroke="{color}" stroke-width="2"/><text x="34" y="{:.1}" font-size="11">{}</text>"#,
                    ly - 4.0,
                    ly - 4.0,
                    ly,
                    xml(label)
                )?;
            }
        }
        if let Some(peak) = &mem.peak_rss {
            let px = plot_x + (peak.t_us / extent).clamp(0.0, 1.0) * plot_w;
            writeln!(
                out,
                r##"<line x1="{px:.1}" y1="{plot_y:.1}" x2="{px:.1}" y2="{:.1}" stroke="#dc2626" stroke-dasharray="3 3" stroke-width="1.2"/>"##,
                plot_y + plot_h
            )?;
            let mut summary = format!("Peak RSS at {:.1} ms", peak.t_us / 1000.0);
            if let Some(bd) = &peak.breakdown {
                summary.push_str(&format!(
                    ": allocated {}, slab {}, dirty {}, non-jemalloc RSS {}",
                    fmt_mib(bd.allocated_bytes),
                    fmt_mib(bd.slab_overhead_bytes),
                    fmt_mib(bd.dirty_pages_bytes),
                    fmt_mib(bd.non_jemalloc_rss_bytes),
                ));
            }
            if !peak.active_operators.is_empty() {
                let ops: Vec<String> = peak
                    .active_operators
                    .iter()
                    .take(3)
                    .map(|op| match &op.phase {
                        Some(p) => format!("{} / {} ({}t)", op.operator, p, op.threads),
                        None => format!("{} ({}t)", op.operator, op.threads),
                    })
                    .collect();
                summary.push_str(" · active: ");
                summary.push_str(&ops.join(", "));
            }
            writeln!(
                out,
                r##"<text x="{plot_x:.1}" y="{:.1}" font-size="11" fill="#3f3f46">{}</text>"##,
                plot_y + plot_h + 18.0,
                xml(&summary)
            )?;
        }
        y = (plot_y + plot_h + 36.0) as usize;
    }
    for chart in active_charts {
        y += 34;
        let safe_extent = if chart.extent.is_finite() && chart.extent >= 0.0 {
            chart.extent
        } else {
            0.0
        };
        let extent_label = if chart.unit == "ms" {
            format!("{safe_extent:.2}")
        } else {
            format!("{safe_extent:.0}")
        };
        writeln!(
            out,
            r#"<text x="10" y="{y}" font-size="19">{} · {} {}</text>"#,
            xml(chart.title),
            xml(&extent_label),
            xml(chart.unit)
        )?;
        y += 10;
        let scale = if safe_extent > 0.0 {
            970.0 / safe_extent
        } else {
            0.0
        };
        for lane in &chart.lanes {
            writeln!(
                out,
                r#"<text x="10" y="{}" font-size="12">{}</text>"#,
                y + 15,
                xml(&lane.name)
            )?;
            for bar in &lane.bars {
                let raw_start = if bar.start.is_finite() && bar.start > 0.0 {
                    bar.start
                } else {
                    0.0
                };
                let raw_width = if bar.width.is_finite() && bar.width > 0.0 {
                    bar.width
                } else {
                    0.0
                };
                let x_off = (raw_start * scale).clamp(0.0, 970.0);
                let max_bar_w = (970.0 - x_off).max(0.0);
                let width = if raw_width > 0.0 {
                    (raw_width * scale).clamp(2.0_f64.min(max_bar_w), max_bar_w)
                } else {
                    0.0
                };
                let color = match bar.category.as_str() {
                    "compute" => "#247865",
                    "scan" => "#2563eb",
                    "rows" => "#0d9488",
                    "spill" => "#a45220",
                    "cpu" => "#b04d29",
                    "heap" => "#7c3aed",
                    "driver" => "#6656a3",
                    _ => "#4788a4",
                };
                writeln!(
                    out,
                    r#"<rect x="{:.3}" y="{y}" width="{:.3}" height="18" fill="{color}"><title>{} · {:.2} {}</title></rect>"#,
                    220.0 + x_off,
                    width,
                    xml(&bar.label),
                    raw_width,
                    xml(chart.unit)
                )?;
                if width >= 65.0 {
                    let label: String = bar
                        .label
                        .chars()
                        .take(((width - 8.0) / 7.0) as usize)
                        .collect();
                    writeln!(
                        out,
                        r##"<text x="{:.3}" y="{}" font-family="monospace" font-size="10" fill="white" pointer-events="none">{}</text>"##,
                        224.0 + x_off,
                        y + 13,
                        xml(&label)
                    )?;
                }
            }
            y += 22;
        }
        y += 16;
    }
    writeln!(out, "</g></svg>")?;
    out.flush()
}
