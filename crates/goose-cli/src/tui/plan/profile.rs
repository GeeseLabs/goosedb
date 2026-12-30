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

//! Formatting and metric styling for `EXPLAIN ANALYZE` execution profile blocks.

use ratatui::style::Modifier;
use ratatui::text::Line;
use ratatui::text::Span;

use crate::tui::plan::bottom_border_line;
use crate::tui::plan::compute_rule_width;
use crate::tui::plan::continuation_prefix;
use crate::tui::plan::push_railed_wrapped;
use crate::tui::plan::section_border_line;
use crate::tui::plan::split_tree_prefix;
use crate::tui::plan::style::operator_color;
use crate::tui::plan::style::parse_operator_line;
use crate::tui::plan::style::push_detail_tokens;
use crate::tui::theme::Theme;

pub(crate) fn render_profile_plan_block(
    text: &str,
    indent: &str,
    max_rule_w: usize,
    content_w: usize,
    theme: Theme,
    out: &mut Vec<Line<'static>>,
) {
    let raw_lines: Vec<&str> = text.lines().collect();
    let rule_w = compute_rule_width(&raw_lines, 36, max_rule_w);

    let first = raw_lines.first().copied().unwrap_or("Execution Profile");
    let header_rest = first
        .trim_start()
        .strip_prefix("Execution Profile")
        .map(str::trim)
        .filter(|s| !s.is_empty());

    out.push(section_border_line(
        indent,
        '╭',
        "Execution Profile",
        None,
        theme.brand_orange,
        rule_w,
        theme,
    ));

    if let Some(summary) = header_rest {
        let mut summary_spans = Vec::new();
        for (i, chunk) in summary.split("   ").filter(|s| !s.is_empty()).enumerate() {
            if i > 0 {
                summary_spans.push(Span::styled("  ·  ", theme.muted_style()));
            }
            push_profile_metric_chunk(chunk.trim(), theme, &mut summary_spans);
        }
        push_railed_wrapped(indent, &summary_spans, "  ", content_w, theme, out);
        out.push(Line::from(Span::styled(
            format!("{indent}├{}", "─".repeat(rule_w.saturating_sub(1))),
            theme.rule_style(None),
        )));
    }

    let mut summary_divider_emitted = false;
    for raw in raw_lines.iter().skip(1) {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        if !summary_divider_emitted && is_profile_summary_line(trimmed) {
            summary_divider_emitted = true;
            out.push(bottom_border_line(indent, rule_w, theme));
            out.push(Line::raw(""));
            out.push(section_border_line(
                indent,
                '╭',
                "Summary",
                None,
                theme.purple,
                rule_w,
                theme,
            ));
        }
        let spans = style_profile_plan_line(raw, theme);
        let cont = continuation_prefix(raw, content_w);
        push_railed_wrapped(indent, &spans, &cont, content_w, theme, out);
    }

    out.push(bottom_border_line(indent, rule_w, theme));
}

fn is_profile_summary_line(trimmed: &str) -> bool {
    trimmed.starts_with("bound_violations=")
        || trimmed.starts_with("max_q_error=")
        || trimmed.starts_with("Output rows:")
}

pub(crate) fn style_profile_plan_line(raw: &str, theme: Theme) -> Vec<Span<'static>> {
    let (prefix, rest) = split_tree_prefix(raw);
    let mut spans = Vec::new();
    if !prefix.is_empty() {
        spans.push(Span::styled(prefix.to_owned(), theme.muted_style()));
    }
    if rest.is_empty() {
        return spans;
    }

    // Explanatory note line.
    if rest.starts_with("Timing is summed") {
        spans.push(Span::styled(
            rest.to_owned(),
            theme.muted_style().add_modifier(Modifier::ITALIC),
        ));
        return spans;
    }

    // Profile operator header: `[1] TopNExec (fetch=10) · order by cnt DESC NULLS LAST`
    if rest.starts_with('[')
        && let Some(close) = rest.find(']')
        && rest[1..close].chars().all(|c| c.is_ascii_digit())
    {
        let badge = &rest[..=close];
        let after = rest[close + 1..].trim_start();
        spans.push(Span::styled(badge.to_owned(), theme.muted_style()));
        spans.push(Span::raw(" "));
        let (head, clause) = match after.split_once(" · ") {
            Some((h, c)) => (h, Some(c)),
            None => (after, None),
        };
        if let Some((op_name, modifier, detail)) = parse_operator_line(head) {
            let color = operator_color(op_name, theme);
            spans.push(Span::styled(op_name.to_owned(), theme.fg_bold(color)));
            if let Some(mod_str) = modifier {
                spans.push(Span::raw(" "));
                spans.push(Span::styled(mod_str.to_owned(), theme.fg(theme.purple)));
            }
            if let Some(d) = detail {
                spans.push(Span::styled(": ", theme.muted_style()));
                push_detail_tokens(d, theme, &mut spans);
            }
        } else {
            spans.push(Span::styled(head.to_owned(), theme.fg_bold(theme.ink)));
        }
        if let Some(c) = clause {
            spans.push(Span::styled(" · ", theme.muted_style()));
            push_detail_tokens(c, theme, &mut spans);
        }
        return spans;
    }

    // Output rows summary line.
    if let Some(val) = rest.strip_prefix("Output rows:") {
        spans.push(Span::styled("Output rows: ", theme.muted_style()));
        spans.push(Span::styled(
            val.trim().to_owned(),
            theme.fg_bold(theme.ink),
        ));
        return spans;
    }

    // Metric line split by multi-space columns (`rows in 2   out 2   operator wall 0.033 ms`).
    if rest.contains("   ") {
        for (i, chunk) in rest.split("   ").filter(|s| !s.is_empty()).enumerate() {
            if i > 0 {
                spans.push(Span::styled("   ", theme.muted_style()));
            }
            push_profile_metric_chunk(chunk.trim(), theme, &mut spans);
        }
        return spans;
    }

    push_profile_metric_chunk(rest, theme, &mut spans);
    spans
}

fn push_profile_metric_chunk(chunk: &str, theme: Theme, out: &mut Vec<Span<'static>>) {
    const PREFIX_LABELS: &[&str] = &[
        "operator wall ",
        "peak reserved ",
        "planned_bytes ",
        "upper bound ",
        "self CPU ",
        "CPU/row ",
        "rows in ",
        "elapsed ",
        "spilled ",
        "morsels ",
        "wait ",
        "out ",
    ];

    for label in PREFIX_LABELS {
        if let Some(val) = chunk.strip_prefix(label) {
            out.push(Span::styled((*label).to_owned(), theme.muted_style()));
            push_profile_value(label.trim(), val, theme, out);
            return;
        }
    }

    // Key=value lists like `estimated=1 actual=2 q_error=2 (model with defaults)`
    // or `bound_violations=0` or `spilled=0 B files=0`.
    push_detail_tokens(chunk, theme, out);
}

fn push_profile_value(label: &str, val: &str, theme: Theme, out: &mut Vec<Span<'static>>) {
    let trimmed = val.trim();
    if trimmed == "—" || trimmed == "-" {
        out.push(Span::styled(trimmed.to_owned(), theme.muted_style()));
        return;
    }
    if let Some((num_part, paren_note)) = trimmed.split_once(" (") {
        out.push(Span::styled(num_part.to_owned(), theme.fg(theme.syn_num)));
        let note = format!(" ({paren_note}");
        let note_style = if note.contains("satisfied") || note.contains("exact") {
            theme.fg(theme.ok)
        } else if note.contains("violated") || note.contains("exceeded") {
            theme.fg_bold(theme.err)
        } else {
            theme.muted_style()
        };
        out.push(Span::styled(note, note_style));
        return;
    }
    let style = match label {
        "spilled" if !trimmed.starts_with("0 ") && trimmed != "0" => theme.fg_bold(theme.warn),
        "spilled" => theme.fg(theme.ok),
        "peak reserved" => theme.fg(theme.info),
        _ => theme.fg(theme.syn_num),
    };
    out.push(Span::styled(trimmed.to_owned(), style));
}
