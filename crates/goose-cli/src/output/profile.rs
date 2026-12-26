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

//! White-box operator profile and adaptive Parquet encoder report renderers.

use std::io;
use std::io::Write;

use goose_control::ProfileNodeDto;
use goose_ir::display::TreePrefix;

pub(super) fn print_adaptive_encode_report(
    rep: &goose_io::ParquetEncodeReport,
    out: &mut dyn Write,
) -> io::Result<()> {
    writeln!(
        out,
        "\nParquet Encoder Report [profile={}, row_group_rows={}, compression_ratio={:.2}x, throughput={:.1} MB/s]:",
        rep.profile.as_str(),
        rep.chosen_row_group_rows,
        rep.compression_ratio,
        rep.throughput_mb_s
    )?;
    writeln!(
        out,
        "  {:<22} {:<10} {:<18} {:<18} {:<12} {:<10} reason",
        "column", "type", "encoding", "fallback", "compression", "page_sz"
    )?;
    for col in &rep.columns {
        writeln!(
            out,
            "  {:<22} {:<10} {:<18} {:<18} {:<12} {:<10} {}",
            col.column,
            col.data_type,
            col.encoding,
            col.fallback_encoding,
            col.compression,
            format!("{}K", col.data_page_size_limit / 1024),
            col.reason
        )?;
    }
    Ok(())
}

pub(super) fn print_profile_node(
    node: &ProfileNodeDto,
    pad: TreePrefix,
    out: &mut dyn Write,
) -> io::Result<()> {
    let m = &node.metrics;
    let mut extras = Vec::new();
    if let Some(timing) = &m.scan_timing {
        let cpu = timing
            .sampled_source_cpu_ms
            .map_or_else(|| "unavailable".into(), |n| format!("{n:.3}"));
        extras.push(format!(
            "sampled_source_cpu_ms={cpu}, sampled_source_wall_ms={:.3}, cpu_samples={}/{}, unavailable_samples={}, claim_ms={:.3}, claims={}",
            timing.sampled_source_wall_ms,
            timing.cpu_samples,
            timing.read_intervals,
            timing.unavailable_samples,
            timing.claim_ms,
            timing.claim_calls
        ));
    }
    if let Some(t) = &m.output_schedule {
        let cpu = |ns: u64| {
            if t.cpu_samples == t.admitted && t.cpu_samples > 0 {
                format!("{:.3}", ns as f64 / 1e6)
            } else {
                "unavailable".to_owned()
            }
        };
        extras.push(format!(
            "output drivers(active/admitted/requested)={}/{}/{} batches={} finishes={} worker_ms={:.3} finish_driver_ms={:.3} cpu_samples={} cpu_ms={} finish_cpu_ms={} limited(order/exchange/memory)={}/{}/{} finish_only={}/{}",
            t.active,
            t.admitted,
            t.requested,
            t.batches,
            t.finishes,
            t.wall_ns as f64 / 1e6,
            t.finish_wall_ns as f64 / 1e6,
            t.cpu_samples,
            cpu(t.cpu_ns),
            cpu(t.finish_cpu_ns),
            t.ordered_runs,
            t.exchange_limited_runs,
            t.memory_limited_runs,
            t.finish_only_runs,
            t.runs
        ));
    }
    if m.morsels_processed > 0 {
        extras.push(format!("morsels={}", m.morsels_processed));
    }
    if m.bytes_scanned > 0 {
        extras.push(format!("bytes={}", m.bytes_scanned));
    }
    if m.pruned_row_groups > 0 {
        extras.push(format!("pruned_rgs={}", m.pruned_row_groups));
    }
    if m.file_counts_incomplete {
        extras.push("pruned_files=unknown".into());
    } else if m.pruned_files > 0 {
        extras.push(format!("pruned_files={}", m.pruned_files));
    }
    let extra_str = if extras.is_empty() {
        String::new()
    } else {
        format!(", {}", extras.join(", "))
    };
    writeln!(
        out,
        "{pad}{} [rows_in={}, rows_out={}, wall_ms={:.3}{extra_str}]",
        node.operator, m.rows_in, m.rows_out, m.wall_time_ms
    )?;
    for (i, child) in node.children.iter().enumerate() {
        print_profile_node(child, pad.child(i + 1 == node.children.len()), out)?;
    }
    Ok(())
}
