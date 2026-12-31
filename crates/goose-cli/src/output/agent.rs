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

//! Agent-mode bounded Markdown and JSON row truncation plus execution cost summaries.

use std::borrow::Cow;
use std::io;
use std::io::Write;

use goose_control::ProfileNodeDto;
use goose_ir::Schema;
use goose_vector::RowVector;

use crate::output::QueryOutput;
use crate::output::RenderOptions;
use crate::output::bytes;
use crate::output::cell::cell;
use crate::output::cell::cell_text;
use crate::output::cell::display_text;
use crate::output::cell::rows;

pub(crate) const DEFAULT_AGENT_MAX_ROWS: usize = 50;
pub(crate) const AGENT_MAX_VALUE_CHARS: usize = 512;
pub(crate) const AGENT_MAX_PAYLOAD_BYTES: usize = 256 * 1024;

fn agent_type_label(data_type: &str) -> &str {
    match data_type {
        "UTF8" => "VARCHAR",
        other => other,
    }
}

/// Truncates a string to at most `AGENT_MAX_VALUE_CHARS` scalar values with a uniform marker.
pub(crate) fn truncate_agent_str(text: &str) -> (Cow<'_, str>, bool) {
    let total = text.chars().count();
    if total > AGENT_MAX_VALUE_CHARS {
        let prefix: String = text.chars().take(AGENT_MAX_VALUE_CHARS).collect();
        (
            Cow::Owned(format!("{prefix}...[truncated, {total} chars]")),
            true,
        )
    } else {
        (Cow::Borrowed(text), false)
    }
}

/// Renders compact typed-header Markdown tables without Unicode borders or padding, plus an
/// explicit machine-readable truncation footer when rows or cells are truncated.
pub(crate) fn render_agent_markdown(
    out: &mut dyn Write,
    schema: &Schema,
    batches: &[RowVector],
    options: &RenderOptions,
) -> io::Result<(usize, usize)> {
    let total: usize = batches.iter().map(RowVector::active_rows).sum();
    if schema.fields.is_empty() {
        return Ok((0, total));
    }
    let limit = if options.max_rows == 0 {
        usize::MAX
    } else {
        options.max_rows
    };
    if options.headers {
        for field in &schema.fields {
            let data_type = goose_control::catalog::format_data_type(&field.data_type);
            let label = format!("{}:{}", field.name, agent_type_label(&data_type));
            write!(out, "| {} ", display_text(&label, true))?;
        }
        out.write_all(b"|\n")?;
        for _ in &schema.fields {
            out.write_all(b"| --- ")?;
        }
        out.write_all(b"|\n")?;
    }
    let null = options.human_null();
    let mut scratch = String::new();
    let mut shown = 0usize;
    let mut any_cell_clipped = false;
    'batches: for batch in batches {
        for row in rows(batch) {
            if shown >= limit {
                break 'batches;
            }
            for col in &batch.columns {
                let raw = cell_text(cell(col, row), &mut scratch, null);
                let (bounded, clipped_cell) = truncate_agent_str(raw);
                any_cell_clipped |= clipped_cell;
                write!(out, "| {} ", display_text(&bounded, true))?;
            }
            out.write_all(b"|\n")?;
            shown += 1;
        }
    }
    if shown < total {
        let more_rows = total - shown;
        let cell_note = if any_cell_clipped {
            " cells_clipped=true"
        } else {
            ""
        };
        writeln!(
            out,
            "[truncated: shown={shown} total={total} more_rows={more_rows}{cell_note}; pass --max-rows 0 or add LIMIT/OFFSET to inspect more]"
        )?;
    } else if any_cell_clipped {
        writeln!(
            out,
            "[truncated: cell values clipped at {AGENT_MAX_VALUE_CHARS} chars; use --format jsonl for full values]"
        )?;
    }
    Ok((shown, total))
}

fn sum_profile_scanned_rows(node: &ProfileNodeDto) -> u64 {
    if node.children.is_empty() {
        node.metrics.rows_out
    } else {
        node.children.iter().map(sum_profile_scanned_rows).sum()
    }
}

fn sum_profile_spilled_bytes(node: &ProfileNodeDto) -> u64 {
    node.metrics.spilled_bytes
        + node
            .children
            .iter()
            .map(sum_profile_spilled_bytes)
            .sum::<u64>()
}

pub(crate) fn write_agent_cost_summary(
    res: &QueryOutput,
    shown_rows: usize,
    total_rows: usize,
    err: &mut dyn Write,
) -> io::Result<()> {
    let scanned_rows = res
        .profile
        .as_ref()
        .map_or(total_rows as u64, sum_profile_scanned_rows);
    let spilled_bytes = res.profile.as_ref().map_or(0, sum_profile_spilled_bytes);
    write!(err, "[goose] elapsed={:.1}ms ", res.wall_ms)?;
    if shown_rows < total_rows {
        write!(err, "rows={shown_rows}/{total_rows}")?;
    } else {
        write!(err, "rows={total_rows}")?;
    }
    write!(
        err,
        " scanned_rows={scanned_rows} scanned_bytes={}",
        bytes(res.bytes_scanned)
    )?;
    // `scanned_bytes` counts decoded in-memory bytes; `io_bytes` counts the compressed file or
    // object bytes actually read from storage.
    if let Some(io_bytes) = res.io_bytes.filter(|&n| n > 0) {
        write!(err, " io_bytes={}", bytes(io_bytes))?;
    }
    if spilled_bytes > 0 {
        write!(err, " spilled_bytes={}", bytes(spilled_bytes))?;
    }
    writeln!(err, " placement={}", res.placement)
}

pub(crate) fn truncate_agent_value(value: serde_json::Value) -> (serde_json::Value, bool) {
    match value {
        serde_json::Value::String(s) => match truncate_agent_str(&s) {
            (Cow::Owned(truncated), true) => (serde_json::Value::String(truncated), true),
            _ => (serde_json::Value::String(s), false),
        },
        serde_json::Value::Array(_) | serde_json::Value::Object(_) => {
            let serialized = serde_json::to_string(&value).unwrap_or_default();
            match truncate_agent_str(&serialized) {
                (Cow::Owned(truncated), true) => (serde_json::Value::String(truncated), true),
                _ => (value, false),
            }
        }
        other => (other, false),
    }
}

pub(crate) fn bound_agent_rows(
    rows: impl IntoIterator<Item = Vec<serde_json::Value>>,
    max_bytes: usize,
) -> (Vec<Vec<serde_json::Value>>, bool) {
    let rows = rows.into_iter();
    let mut bounded = Vec::with_capacity(rows.size_hint().0);
    let mut truncated = false;
    let mut used_bytes = 0usize;
    for row in rows {
        let mut clipped_row = Vec::with_capacity(row.len());
        let mut row_clipped = false;
        for cell in row {
            let (cell, did_clip) = truncate_agent_value(cell);
            row_clipped |= did_clip;
            clipped_row.push(cell);
        }
        let row_bytes = serde_json::to_string(&clipped_row).map_or(0, |s| s.len());
        if !bounded.is_empty() && used_bytes.saturating_add(row_bytes) > max_bytes {
            truncated = true;
            break;
        }
        used_bytes = used_bytes.saturating_add(row_bytes);
        truncated |= row_clipped;
        bounded.push(clipped_row);
    }
    (bounded, truncated)
}
