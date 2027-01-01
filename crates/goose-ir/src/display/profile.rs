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

//! Multi-line TEXT layout for the execution profile.

use std::fmt::Write;

use crate::display::ExplainFormat;
use crate::display::ExplainNode;
use crate::display::TreePrefix;

fn count(digits: &str) -> String {
    let mut result = String::with_capacity(digits.len() + digits.len() / 3);
    for (i, c) in digits.char_indices() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            result.push(',');
        }
        result.push(c);
    }
    result
}

fn short(n: f64) -> String {
    for (unit, suffix) in [(1e12, "T"), (1e9, "B"), (1e6, "M"), (1e3, "K")] {
        if n >= unit {
            return format!("{:.2}{suffix}", n / unit);
        }
    }
    format!("{n:.2}")
        .trim_end_matches('0')
        .trim_end_matches('.')
        .to_owned()
}

fn bytes(n: u64) -> String {
    if n < 1024 {
        format!("{n} B")
    } else if n < 1024 * 1024 {
        format!("{:.1} KiB", n as f64 / 1024.)
    } else {
        format!("{:.1} MiB", n as f64 / (1024. * 1024.))
    }
}

pub(crate) fn render(root: &ExplainNode) -> String {
    let mut out = String::new();
    let mut children = root.children.as_slice();
    if let [plan, rest @ ..] = children
        && plan.operator == "Physical Plan"
    {
        writeln!(
            out,
            "== Physical Plan ==\n{}",
            plan.children[0].render(ExplainFormat::Text)
        )
        .unwrap();
        children = rest;
    }
    writeln!(
        out,
        "Execution Profile   elapsed {} ms   peak reserved {}   spilled {}",
        metric(root, "elapsed_ms"),
        bytes(metric(root, "peak_reserved_bytes").parse().unwrap()),
        bytes(metric(root, "spilled_bytes").parse().unwrap())
    )
    .unwrap();
    out.push_str(
        "Timing is summed per operator across threads. A dash marks an unmeasured field.\n",
    );
    out.push_str(root.get_attr("shuffle_warnings").unwrap_or_default());
    for child in children {
        child.write_tree(&mut out, &render_operator);
    }
    for key in ["pipelines", "task_tails", "sink_summary"] {
        out.push_str(root.get_attr(key).unwrap_or_default());
    }
    if let Some(violations) = root.get_metric("bound_violations") {
        writeln!(out, "bound_violations={violations}").unwrap();
        writeln!(
            out,
            "max_q_error={} matched={} operators={} zero_actual={}",
            metric(root, "max_q_error"),
            metric(root, "matched"),
            metric(root, "operators"),
            metric(root, "zero_actual")
        )
        .unwrap();
    }
    out.push_str(root.get_attr("join_search").unwrap_or_default());
    if let Some(rows) = root.get_metric("output_rows") {
        writeln!(out, "Output rows: {rows}").unwrap();
    }
    out
}

fn metric<'a>(node: &'a ExplainNode, key: &str) -> &'a str {
    node.get_metric(key).expect("required profile metric")
}

fn render_operator(node: &ExplainNode, pad: &TreePrefix, out: &mut String) {
    let prefix = format!("{}    ", pad.continuation());
    let metrics = node.metrics.as_deref().unwrap_or_default();
    if let Some(exchange) = node.get_attr("exchange") {
        writeln!(out, "{pad}ShuffleExchange (exchange {exchange})").unwrap();
    } else {
        let id = node.get_attr("id").unwrap();
        let mut heading = format!("{pad}[{id}] {}", node.operator);
        if let Some(cte) = node.get_attr("cte") {
            write!(heading, " {cte}").unwrap();
        }
        match node.get_attr("detail") {
            Some(pred) if heading.chars().count() + pred.chars().count() + 3 <= 120 => {
                writeln!(out, "{heading} · {pred}").unwrap()
            }
            Some(pred) => writeln!(out, "{heading}\n{prefix}{pred}").unwrap(),
            None => writeln!(out, "{heading}").unwrap(),
        }
        let get = |key| metric(node, key);
        let unit = |key, unit| {
            node.get_metric(key)
                .map_or_else(|| "—".into(), |v| format!("{v} {unit}"))
        };
        writeln!(
            out,
            "{prefix}rows in {}   out {}   operator wall {}",
            count(get("rows_in")),
            count(get("rows_out")),
            unit("wall_ms", "ms")
        )
        .unwrap();
        if let Some(id) = node.get_attr("pipeline_id") {
            write!(
                out,
                "{prefix}Pipeline {id}   sampled fused CPU {}",
                unit("sampled_fused_cpu_ms", "ms")
            )
            .unwrap();
            if let Some(pct) = node.get_metric("sampled_fused_cpu_pct") {
                write!(out, " ({pct}%)").unwrap();
            }
            out.push('\n');
        }
        write!(
            out,
            "{prefix}self CPU {}   CPU/row {}",
            unit("self_cpu_ms", "ms"),
            unit("cpu_per_row_ns", "ns")
        )
        .unwrap();
        for (key, label) in [
            ("source_cpu_ms", "Source"),
            ("build_cpu_ms", "Build"),
            ("probe_cpu_ms", "Probe"),
            ("ingest_cpu_ms", "Ingest"),
            ("finalize_cpu_ms", "Finalize"),
            ("merge_cpu_ms", "Merge"),
            ("exchange_cpu_ms", "Exchange"),
        ] {
            if let Some(value) = node.get_metric(key) {
                write!(out, "   {label} CPU {value} ms").unwrap();
            }
        }
        let mut waiting = false;
        for (key, value) in metrics {
            if let Some(reason) = key
                .strip_prefix("wait_")
                .and_then(|s| s.strip_suffix("_ms"))
            {
                write!(out, "\n{prefix}wait {reason} {value} ms").unwrap();
                waiting = true;
            }
        }
        if !waiting {
            write!(out, "   wait {}", unit("wait_ms", "ms")).unwrap();
        }
        out.push('\n');
        if let Some(t) = node.get_metric("output_schedule") {
            writeln!(out, "{prefix}{t}").unwrap();
        }
        if let Some(peak) = node.get_metric("peak_reserved_bytes")
            && (peak != "0" || get("spilled_bytes") != "0" || get("spill_files") != "0")
        {
            write!(
                out,
                "{prefix}peak reserved {}",
                bytes(peak.parse().unwrap())
            )
            .unwrap();
            if node.get_metric("planned_bytes").is_none() {
                write!(
                    out,
                    "   spilled={} files={}",
                    bytes(get("spilled_bytes").parse().unwrap()),
                    count(get("spill_files"))
                )
                .unwrap();
            }
            out.push('\n');
        }
        if let Some(planned) = node.get_metric("planned_bytes") {
            writeln!(
                out,
                "{prefix}planned_bytes {}   morsels {}   spilled={} files={}",
                bytes(planned.parse().unwrap()),
                count(get("morsels")),
                bytes(get("spilled_bytes").parse().unwrap()),
                count(get("spill_files"))
            )
            .unwrap();
        }
        if let Some(files) = node.get_metric("executed_pruned_files") {
            out.push_str(&prefix);
            if let Some(planned) = node.get_metric("planned_pruned_files") {
                write!(out, "planned_pruned_files={planned}   ").unwrap();
            }
            writeln!(
                out,
                "executed_pruned_files={files}   executed_pruned_row_groups={}",
                get("executed_pruned_row_groups")
            )
            .unwrap();
        }
        if let Some(batches) = node.get_metric("batches_in") {
            writeln!(
                out,
                "{prefix}batches in {}   out {}",
                count(batches),
                count(get("batches_out"))
            )
            .unwrap();
        }
        if node.get_metric("sampled_source_cpu_ms").is_some() {
            for (a, b) in [
                ("sampled_source_cpu_ms", "sampled_source_wall_ms"),
                ("cpu_samples", "unavailable_samples"),
                ("claim_ms", "claims"),
            ] {
                writeln!(out, "{prefix}{a}={}   {b}={}", get(a), get(b)).unwrap();
            }
        }
        match (node.get_metric("estimated"), node.get_metric("actual")) {
            (Some(point), Some(actual)) => {
                let error = get("q_error");
                if let Some(source) = node.get_metric("source") {
                    writeln!(out, "{prefix}estimated={point} actual={actual} q_error={error}\n{prefix}source={source}").unwrap();
                } else {
                    writeln!(
                        out,
                        "{prefix}estimated={} actual={} q_error={} ({})",
                        short(point.parse().unwrap()),
                        count(actual),
                        short(error.parse().unwrap()),
                        get("basis")
                    )
                    .unwrap();
                }
            }
            (_, Some(actual)) => writeln!(out, "{prefix}actual={actual}").unwrap(),
            _ => writeln!(out, "{prefix}estimate unavailable").unwrap(),
        }
        if let Some(limit) = node.get_metric("bound") {
            let within = get("within_bound");
            if let Some(source) = node.get_metric("bound_source") {
                writeln!(
                    out,
                    "{prefix}bound={limit} within_bound={within} bound_source={source}"
                )
                .unwrap();
            } else {
                writeln!(
                    out,
                    "{prefix}upper bound {} ({})",
                    short(limit.parse().unwrap()),
                    if within == "true" {
                        "satisfied"
                    } else {
                        "violated"
                    }
                )
                .unwrap();
            }
        }
    }
    let mut previous = None;
    for (key, value) in metrics {
        if key.starts_with("exchange ")
            && let Some((edge, name)) = key.rsplit_once(' ')
        {
            if previous != Some(edge) {
                if previous.is_some() {
                    out.push('\n');
                }
                write!(out, "{prefix}{edge}").unwrap();
                previous = Some(edge);
            }
            write!(out, " {name}={value}").unwrap();
        }
    }
    if previous.is_some() {
        out.push('\n');
    }
}
