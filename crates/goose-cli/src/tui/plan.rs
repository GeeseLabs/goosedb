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

//! Formatted rendering for `EXPLAIN`, `EXPLAIN VERBOSE`, `EXPLAIN ANALYZE`, and `EXPLAIN FORMAT
//! JSON`.

use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::style::Color;
use ratatui::style::Modifier;
use ratatui::style::Style;
use ratatui::text::Line;
use ratatui::text::Span;
use ratatui::widgets::Paragraph;
use unicode_width::UnicodeWidthChar as _;
use unicode_width::UnicodeWidthStr as _;

use crate::tui::theme::Theme;

/// High-level kind of `EXPLAIN` output used to choose framing and footer labels.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PlanKind {
    Standard,
    ExecutionProfile,
    Json,
}

impl PlanKind {
    pub(crate) fn detect(text: &str) -> Self {
        let trimmed = text.trim();
        if trimmed.starts_with('{')
            && trimmed.ends_with('}')
            && serde_json::from_str::<serde_json::Value>(trimmed).is_ok()
        {
            return Self::Json;
        }
        if trimmed.starts_with("Execution Profile") {
            return Self::ExecutionProfile;
        }
        Self::Standard
    }

    pub(crate) fn footer_label(self) -> &'static str {
        match self {
            Self::Standard => "Plan",
            Self::ExecutionProfile => "Execution Profile",
            Self::Json => "Plan (JSON)",
        }
    }
}

/// Renders an entire `EXPLAIN` output as a rounded, left-railed card into `out`.
///
/// The card uses an open right edge so drag-selecting and copying plans from terminal
/// scrollback never captures trailing padding or right-border glyphs, while wrapping long
/// operator predicates cleanly under the active tree guide.
pub(crate) fn render_plan_block(
    text: &str,
    width: usize,
    indent: &str,
    theme: Theme,
    out: &mut Vec<Line<'static>>,
) -> PlanKind {
    let kind = PlanKind::detect(text);
    let max_rule_w = width.saturating_sub(indent.len()).max(20);
    let content_w = max_rule_w.saturating_sub(2).max(16);

    match kind {
        PlanKind::Json => render_json_plan_block(text, indent, max_rule_w, content_w, theme, out),
        PlanKind::ExecutionProfile => {
            render_profile_plan_block(text, indent, max_rule_w, content_w, theme, out);
        }
        PlanKind::Standard => {
            render_standard_plan_block(text, indent, max_rule_w, content_w, theme, out);
        }
    }
    kind
}

/// Interactive scrollable Plan tab rendered inside the `Ctrl+O` Result Inspector.
#[derive(Default)]
pub struct PlanView {
    lines: Vec<String>,
    kind: Option<PlanKind>,
    pub scroll_y: usize,
    pub scroll_x: usize,
}

impl PlanView {
    pub fn set_text(&mut self, text: &str) {
        let kind = PlanKind::detect(text);
        self.kind = Some(kind);
        self.lines = match kind {
            PlanKind::Json => match serde_json::from_str::<serde_json::Value>(text.trim()) {
                Ok(val) => serde_json::to_string_pretty(&val)
                    .unwrap_or_else(|_| text.to_owned())
                    .lines()
                    .map(str::to_owned)
                    .collect(),
                Err(_) => text.lines().map(str::to_owned).collect(),
            },
            PlanKind::Standard | PlanKind::ExecutionProfile => {
                text.lines().map(str::to_owned).collect()
            }
        };
        self.scroll_y = 0;
        self.scroll_x = 0;
    }

    pub fn scroll_up(&mut self, n: usize) {
        self.scroll_y = self.scroll_y.saturating_sub(n);
    }

    pub fn scroll_down(&mut self, n: usize) {
        let max = self.lines.len().saturating_sub(1);
        self.scroll_y = (self.scroll_y + n).min(max);
    }

    pub fn scroll_left(&mut self, n: usize) {
        self.scroll_x = self.scroll_x.saturating_sub(n);
    }

    pub fn scroll_right(&mut self, n: usize) {
        self.scroll_x = self.scroll_x.saturating_add(n);
    }

    pub fn render(&self, frame: &mut Frame<'_>, area: Rect, theme: Theme) {
        if area.width == 0 || area.height == 0 {
            return;
        }
        if self.lines.is_empty() {
            frame.render_widget(
                Paragraph::new(Line::from(Span::styled(
                    "  No query plan captured yet. Press F6 to run EXPLAIN VERBOSE, or toggle `.explain on`.",
                    theme.muted_style(),
                )))
                .style(Style::default().bg(theme.bg)),
                area,
            );
            return;
        }
        let kind = self.kind.unwrap_or(PlanKind::Standard);
        let view_w = usize::from(area.width).saturating_sub(2);
        let rendered: Vec<Line<'static>> = self
            .lines
            .iter()
            .skip(self.scroll_y)
            .take(usize::from(area.height))
            .map(|raw| {
                let spans = match kind {
                    PlanKind::Json => style_json_line(raw, theme),
                    PlanKind::ExecutionProfile => style_profile_plan_line(raw, theme),
                    PlanKind::Standard => {
                        if let Some((title, suffix)) = parse_section_header(raw) {
                            build_inline_section_spans(title, suffix, view_w, theme)
                        } else {
                            style_standard_plan_line(raw, theme)
                        }
                    }
                };
                let mut row = vec![Span::raw(" ")];
                row.extend(slice_spans_horizontally(&spans, self.scroll_x, view_w));
                Line::from(row)
            })
            .collect();
        frame.render_widget(
            Paragraph::new(rendered).style(Style::default().bg(theme.bg)),
            area,
        );
    }
}

fn render_json_plan_block(
    text: &str,
    indent: &str,
    max_rule_w: usize,
    content_w: usize,
    theme: Theme,
    out: &mut Vec<Line<'static>>,
) {
    let pretty = serde_json::from_str::<serde_json::Value>(text.trim())
        .and_then(|val| serde_json::to_string_pretty(&val))
        .unwrap_or_else(|_| text.to_owned());
    let lines: Vec<&str> = pretty.lines().collect();
    let rule_w = compute_rule_width(&lines, 20, max_rule_w);
    out.push(section_border_line(
        indent,
        '╭',
        "Explain · JSON",
        None,
        theme.accent,
        rule_w,
        theme,
    ));
    for raw in lines {
        let spans = style_json_line(raw, theme);
        let leading_spaces = raw.chars().take_while(|c| *c == ' ').count();
        let cont = " ".repeat((leading_spaces + 2).min(content_w / 3));
        push_railed_wrapped(indent, &spans, &cont, content_w, theme, out);
    }
    out.push(bottom_border_line(indent, rule_w, theme));
}

fn render_standard_plan_block(
    text: &str,
    indent: &str,
    max_rule_w: usize,
    content_w: usize,
    theme: Theme,
    out: &mut Vec<Line<'static>>,
) {
    let raw_lines: Vec<&str> = text.lines().collect();
    let rule_w = compute_rule_width(&raw_lines, 24, max_rule_w);
    let has_section = raw_lines
        .iter()
        .any(|line| parse_section_header(line).is_some());

    let mut opened = false;
    if !has_section {
        out.push(section_border_line(
            indent,
            '╭',
            "Query Plan",
            None,
            theme.accent,
            rule_w,
            theme,
        ));
        opened = true;
    }

    let mut idx = 0usize;
    while idx < raw_lines.len() {
        let raw = raw_lines[idx];
        if let Some((title, suffix)) = parse_section_header(raw) {
            if opened {
                out.push(bottom_border_line(indent, rule_w, theme));
                out.push(Line::raw(""));
            }
            out.push(section_border_line(
                indent,
                '╭',
                title,
                suffix,
                section_title_color(title, theme),
                rule_w,
                theme,
            ));
            opened = true;
            idx += 1;
            continue;
        }

        if raw.trim().is_empty() {
            // Skip blank spacer lines right before a new section divider or at start/end.
            let next_is_section_or_end = raw_lines[idx + 1..]
                .iter()
                .find(|l| !l.trim().is_empty())
                .is_none_or(|l| parse_section_header(l).is_some());
            if opened && !next_is_section_or_end {
                out.push(Line::from(Span::styled(
                    format!("{indent}│"),
                    theme.rule_style(None),
                )));
            }
            idx += 1;
            continue;
        }

        let spans = style_standard_plan_line(raw, theme);
        let cont = continuation_prefix(raw, content_w);
        push_railed_wrapped(indent, &spans, &cont, content_w, theme, out);
        idx += 1;
    }

    if opened {
        out.push(bottom_border_line(indent, rule_w, theme));
    }
}

fn render_profile_plan_block(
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

fn compute_rule_width(lines: &[&str], min_w: usize, max_w: usize) -> usize {
    let longest = lines.iter().map(|l| l.width()).max().unwrap_or(0);
    // Add 4 for `│ ` plus a little breathing room on the right.
    longest.saturating_add(4).clamp(min_w.min(max_w), max_w)
}

fn parse_section_header(raw: &str) -> Option<(&str, Option<&str>)> {
    let trimmed = raw.trim();
    let rest = trimmed.strip_prefix("== ")?;
    let end = rest.find(" ==")?;
    let title = rest[..end].trim();
    if title.is_empty() {
        return None;
    }
    let after = rest[end + 3..].trim();
    let suffix = (!after.is_empty()).then_some(after);
    Some((title, suffix))
}

fn section_title_color(title: &str, theme: Theme) -> Color {
    if title.starts_with("Physical Plan") {
        theme.brand_orange
    } else if title.contains("Logical Plan") {
        theme.accent
    } else if title.contains("Execution Profile") {
        theme.brand_orange
    } else {
        theme.purple
    }
}

fn section_border_line(
    indent: &str,
    corner: char,
    title: &str,
    suffix: Option<&str>,
    title_color: Color,
    rule_w: usize,
    theme: Theme,
) -> Line<'static> {
    Line::from(section_rule_spans(
        &format!("{indent}{corner}─ "),
        title,
        suffix,
        title_color,
        rule_w,
        theme,
    ))
}

fn build_inline_section_spans(
    title: &str,
    suffix: Option<&str>,
    width: usize,
    theme: Theme,
) -> Vec<Span<'static>> {
    section_rule_spans(
        "── ",
        title,
        suffix,
        section_title_color(title, theme),
        width,
        theme,
    )
}

fn section_rule_spans(
    prefix: &str,
    title: &str,
    suffix: Option<&str>,
    title_color: Color,
    rule_w: usize,
    theme: Theme,
) -> Vec<Span<'static>> {
    let rule_style = theme.rule_style(None);
    let mut spans = vec![
        Span::styled(prefix.to_owned(), rule_style),
        Span::styled(title.to_owned(), theme.fg_bold(title_color)),
    ];
    let mut used = 3 + title.width();
    if let Some(tag) = suffix {
        spans.push(Span::raw(" "));
        let tag_style = if tag.contains("ok") {
            theme.fg(theme.ok)
        } else {
            theme.muted_style()
        };
        spans.push(Span::styled(tag.to_owned(), tag_style));
        used += 1 + tag.width();
    }
    if rule_w > used + 1 {
        spans.push(Span::styled(
            format!(" {}", "─".repeat(rule_w.saturating_sub(used + 1))),
            rule_style,
        ));
    }
    spans
}

fn bottom_border_line(indent: &str, rule_w: usize, theme: Theme) -> Line<'static> {
    Line::from(Span::styled(
        format!("{indent}╰{}", "─".repeat(rule_w.saturating_sub(1))),
        theme.rule_style(None),
    ))
}

fn split_tree_prefix(raw: &str) -> (&str, &str) {
    let mut byte_idx = 0usize;
    for (idx, ch) in raw.char_indices() {
        if matches!(ch, ' ' | '│' | '├' | '└' | '─') {
            byte_idx = idx + ch.len_utf8();
        } else {
            break;
        }
    }
    (&raw[..byte_idx], &raw[byte_idx..])
}

fn continuation_prefix(raw: &str, content_w: usize) -> String {
    let (tree_prefix, _) = split_tree_prefix(raw);
    let mut cont = String::with_capacity(tree_prefix.len() + 2);
    for ch in tree_prefix.chars() {
        match ch {
            '│' | '├' => cont.push('│'),
            '└' | '─' | ' ' => cont.push(' '),
            _ => cont.push(' '),
        }
    }
    cont.push_str("  ");
    let max_cont = content_w / 3;
    if cont.width() > max_cont {
        "  ".to_owned()
    } else {
        cont
    }
}

fn style_standard_plan_line(raw: &str, theme: Theme) -> Vec<Span<'static>> {
    // RBO trace header: `[iter 0] Rule PredicatePushdown APPLIED:`
    if let Some(spans) = try_style_rbo_trace_line(raw, theme) {
        return spans;
    }

    let (prefix, rest) = split_tree_prefix(raw);
    let mut spans = Vec::new();
    if !prefix.is_empty() {
        spans.push(Span::styled(prefix.to_owned(), theme.muted_style()));
    }
    if rest.is_empty() {
        return spans;
    }

    // Physical alternatives line: `ordered LIMIT (retained bytes): ... -> BoundedHeap`
    if rest.contains(" -> ") && rest.contains('=') {
        push_alternatives_line(rest, theme, &mut spans);
        return spans;
    }

    // Parse operator token at the start of `rest` (e.g. `HashAggExec (Single): keys=[a]`).
    if let Some((op_name, modifier, after_colon)) = parse_operator_line(rest) {
        let op_color = operator_color(op_name, theme);
        spans.push(Span::styled(op_name.to_owned(), theme.fg_bold(op_color)));
        if let Some(mod_str) = modifier {
            spans.push(Span::raw(" "));
            spans.push(Span::styled(mod_str.to_owned(), theme.fg(theme.purple)));
        }
        if let Some(detail) = after_colon {
            spans.push(Span::styled(": ", theme.muted_style()));
            push_detail_tokens(detail, theme, &mut spans);
        }
        return spans;
    }

    // Fallback: style key=value / expressions cleanly.
    push_detail_tokens(rest, theme, &mut spans);
    spans
}

fn try_style_rbo_trace_line(raw: &str, theme: Theme) -> Option<Vec<Span<'static>>> {
    let trimmed = raw.trim_start();
    if !trimmed.starts_with("[iter ") {
        return None;
    }
    let close = trimmed.find(']')?;
    let iter_tag = &trimmed[..=close];
    let after = trimmed[close + 1..].trim();
    let mut spans = vec![Span::styled(iter_tag.to_owned(), theme.muted_style())];
    if let Some(rest) = after.strip_prefix("Rule ") {
        spans.push(Span::styled(" Rule ", theme.muted_style()));
        let mut parts = rest.split_whitespace();
        if let Some(rule_name) = parts.next() {
            spans.push(Span::styled(
                rule_name.to_owned(),
                theme.fg_bold(theme.info),
            ));
        }
        for word in parts {
            spans.push(Span::raw(" "));
            let style = if word.starts_with("APPLIED") {
                theme.fg_bold(theme.ok)
            } else {
                theme.secondary_style()
            };
            spans.push(Span::styled(word.to_owned(), style));
        }
    } else if !after.is_empty() {
        spans.push(Span::raw(" "));
        spans.push(Span::styled(after.to_owned(), theme.secondary_style()));
    }
    Some(spans)
}

fn push_alternatives_line(rest: &str, theme: Theme, out: &mut Vec<Span<'static>>) {
    let (head, body) = match rest.split_once(": ") {
        Some((h, b)) => (Some(h), b),
        None => (None, rest),
    };
    if let Some(label) = head {
        out.push(Span::styled(label.to_owned(), theme.fg_bold(theme.ink)));
        out.push(Span::styled(": ", theme.muted_style()));
    }
    if let Some((candidates, chosen)) = body.rsplit_once(" -> ") {
        push_detail_tokens(candidates, theme, out);
        out.push(Span::styled(" → ", theme.fg_bold(theme.accent)));
        out.push(Span::styled(
            chosen.trim().to_owned(),
            theme.fg_bold(theme.ok),
        ));
    } else {
        push_detail_tokens(body, theme, out);
    }
}

fn strip_colon_detail(s: &str) -> Option<&str> {
    s.strip_prefix(": ")
        .or_else(|| s.strip_prefix(':').map(str::trim_start))
}

/// Parses `<OpName>[ (<modifier>)][: <details>]` when `<OpName>` looks like a plan operator
/// (starts with an ASCII uppercase letter and contains only alphanumeric / `_` chars).
fn parse_operator_line(rest: &str) -> Option<(&str, Option<&str>, Option<&str>)> {
    if !rest.chars().next()?.is_ascii_uppercase() {
        return None;
    }
    let op_end = rest
        .find(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .unwrap_or(rest.len());
    let op_name = &rest[..op_end];
    let tail = &rest[op_end..];
    if tail.is_empty() {
        return Some((op_name, None, None));
    }
    if let Some(detail) = strip_colon_detail(tail) {
        return Some((op_name, None, Some(detail)));
    }
    if let Some(after_sp) = tail.strip_prefix(" (")
        && let Some(close) = after_sp.find(')')
    {
        let modifier = &tail[1..=close + 2];
        let rem = &after_sp[close + 1..];
        if rem.is_empty() {
            return Some((op_name, Some(modifier), None));
        }
        if let Some(detail) = strip_colon_detail(rem).or_else(|| rem.strip_prefix(" · ")) {
            return Some((op_name, Some(modifier), Some(detail)));
        }
    }
    if let Some(after_sp) = tail.strip_prefix(' ')
        && let Some((id_tok, detail)) = after_sp.split_once(": ")
        && id_tok
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return Some((op_name, Some(id_tok), Some(detail)));
    }
    None
}

fn operator_color(op: &str, theme: Theme) -> Color {
    const SCAN: &[&str] = &[
        "scan",
        "values",
        "emptyrelation",
        "memory",
        "catalog",
        "read",
        "series",
    ];
    const EXCHANGE: &[&str] = &[
        "join",
        "exchange",
        "repartition",
        "broadcast",
        "shuffle",
        "coalesce",
    ];
    const COMPUTE: &[&str] = &[
        "agg",
        "sort",
        "topn",
        "window",
        "limit",
        "distinct",
        "union",
        "intersect",
        "except",
    ];
    const TRANSFORM: &[&str] = &[
        "filter", "project", "cte", "subquery", "sink", "insert", "copy", "create", "delete",
        "update",
    ];
    let lower = op.to_ascii_lowercase();
    let has = |words: &[&str]| words.iter().any(|w| lower.contains(w));
    if has(SCAN) {
        theme.ok
    } else if has(EXCHANGE) {
        theme.brand_orange
    } else if has(COMPUTE) {
        theme.warn
    } else if has(TRANSFORM) {
        theme.info
    } else {
        theme.ink
    }
}

fn style_profile_plan_line(raw: &str, theme: Theme) -> Vec<Span<'static>> {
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

/// Tokenizes plan attribute payloads (`keys=[a], aggs=[COUNT(*), SUM(b)]`, `fetch=10`, etc.)
/// into muted keys/punctuation, highlighted numbers/strings/keywords, and crisp identifiers.
fn push_detail_tokens(text: &str, theme: Theme, out: &mut Vec<Span<'static>>) {
    let bytes = text.as_bytes();
    let mut i = 0usize;
    let mut plain_start = 0usize;

    let flush_plain = |start: usize, end: usize, out: &mut Vec<Span<'static>>| {
        if start < end {
            out.push(Span::styled(
                text[start..end].to_owned(),
                theme.secondary_style(),
            ));
        }
    };

    while i < bytes.len() {
        let b = bytes[i];

        // Parenthesized status tags like `(satisfied)`, `(exact)`, `(violated)`
        if b == b'('
            && let Some(rel_end) = text[i..].find(')')
            && let Some(style) = match &text[i..=i + rel_end] {
                "(satisfied)" | "(exact)" => Some(theme.fg(theme.ok)),
                "(violated)" | "(exceeded)" => Some(theme.fg_bold(theme.err)),
                "(model with defaults)" => Some(theme.muted_style()),
                _ => None,
            }
        {
            flush_plain(plain_start, i, out);
            out.push(Span::styled(text[i..=i + rel_end].to_owned(), style));
            i += rel_end + 1;
            plain_start = i;
            continue;
        }

        // Quoted string literal
        if b == b'\'' || b == b'"' {
            flush_plain(plain_start, i, out);
            let end = scan_quoted(bytes, i);
            out.push(Span::styled(
                text[i..end].to_owned(),
                theme.fg(theme.syn_str),
            ));
            i = end;
            plain_start = i;
            continue;
        }

        // Structural brackets / punctuation
        if matches!(b, b'[' | b']' | b'(' | b')' | b',') {
            flush_plain(plain_start, i, out);
            out.push(Span::styled(text[i..i + 1].to_owned(), theme.muted_style()));
            i += 1;
            plain_start = i;
            continue;
        }

        // Numeric literal (optionally with unit suffix like `3840B`, `0.517`, `10%`)
        if b.is_ascii_digit()
            && (i == 0 || !bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_')
        {
            flush_plain(plain_start, i, out);
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_digit() || bytes[i] == b'.') {
                i += 1;
            }
            // Attach compact unit suffix immediately following the number (`B`, `KB`, `KiB`, `ms`,
            // `%`).
            let unit_start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphabetic() || bytes[i] == b'%') {
                i += 1;
            }
            let unit = &text[unit_start..i];
            if !matches!(
                unit,
                "" | "B"
                    | "KB"
                    | "MB"
                    | "GB"
                    | "KiB"
                    | "MiB"
                    | "GiB"
                    | "ms"
                    | "us"
                    | "ns"
                    | "s"
                    | "%"
            ) {
                i = unit_start;
            }
            out.push(Span::styled(
                text[start..i].to_owned(),
                theme.fg(theme.syn_num),
            ));
            plain_start = i;
            continue;
        }

        // Identifier / key= / keyword
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let word = &text[start..i];

            // `key=` attribute label
            if i < bytes.len() && bytes[i] == b'=' && bytes.get(i + 1) != Some(&b'=') {
                flush_plain(plain_start, start, out);
                out.push(Span::styled(format!("{word}="), theme.muted_style()));
                i += 1;
                plain_start = i;
                // Highlight `bound_violations=0` specially
                if word == "bound_violations" && bytes.get(i).is_some_and(u8::is_ascii_digit) {
                    let val_start = i;
                    while i < bytes.len() && bytes[i].is_ascii_digit() {
                        i += 1;
                    }
                    let val = &text[val_start..i];
                    let style = if val == "0" {
                        theme.fg(theme.ok)
                    } else {
                        theme.fg_bold(theme.err)
                    };
                    out.push(Span::styled(val.to_owned(), style));
                    plain_start = i;
                }
                continue;
            }

            let styled = if word == "ineligible" {
                Some(theme.muted_style())
            } else if matches!(word, "NULL" | "TRUE" | "FALSE" | "true" | "false" | "None") {
                Some(theme.fg(theme.purple))
            } else if matches!(
                word,
                "AS" | "AND"
                    | "OR"
                    | "IN"
                    | "NOT"
                    | "IS"
                    | "DESC"
                    | "ASC"
                    | "NULLS"
                    | "LAST"
                    | "FIRST"
            ) {
                Some(theme.fg(theme.syn_kw))
            } else if i < bytes.len()
                && bytes[i] == b'('
                && word.chars().all(|c| c.is_ascii_uppercase() || c == '_')
            {
                // Aggregate / SQL function call like `COUNT(*)`, `SUM(b)`
                Some(theme.fg(theme.syn_fn))
            } else {
                None
            };

            if let Some(style) = styled {
                flush_plain(plain_start, start, out);
                out.push(Span::styled(word.to_owned(), style));
                plain_start = i;
            }
            continue;
        }

        // Advance one UTF-8 char
        let ch_len = text[i..].chars().next().map_or(1, char::len_utf8);
        i += ch_len;
    }

    flush_plain(plain_start, bytes.len(), out);
}

fn scan_quoted(bytes: &[u8], start: usize) -> usize {
    let quote = bytes[start];
    let mut i = start + 1;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 1 < bytes.len() {
            i += 2;
        } else if bytes[i] == quote {
            return i + 1;
        } else {
            i += 1;
        }
    }
    i
}

fn style_json_line(raw: &str, theme: Theme) -> Vec<Span<'static>> {
    let bytes = raw.as_bytes();
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'"' {
            let end = scan_quoted(bytes, i);
            let style = if raw[end..].trim_start().starts_with(':') {
                theme.fg(theme.info)
            } else {
                theme.fg(theme.syn_str)
            };
            out.push(Span::styled(raw[i..end].to_owned(), style));
            i = end;
            continue;
        }
        if b.is_ascii_digit() || (b == b'-' && bytes.get(i + 1).is_some_and(u8::is_ascii_digit)) {
            let start = i;
            i += 1;
            while i < bytes.len()
                && (bytes[i].is_ascii_digit()
                    || matches!(bytes[i], b'.' | b'e' | b'E' | b'+' | b'-'))
            {
                i += 1;
            }
            out.push(Span::styled(
                raw[start..i].to_owned(),
                theme.fg(theme.syn_num),
            ));
            continue;
        }
        if let Some(kw) = ["true", "false", "null"]
            .into_iter()
            .find(|kw| raw[i..].starts_with(kw))
        {
            out.push(Span::styled(kw, theme.fg(theme.purple)));
            i += kw.len();
            continue;
        }
        if matches!(b, b'{' | b'}' | b'[' | b']' | b':' | b',') {
            out.push(Span::styled(raw[i..i + 1].to_owned(), theme.muted_style()));
            i += 1;
            continue;
        }
        let start = i;
        while i < bytes.len() && bytes[i] == b' ' {
            i += 1;
        }
        if i == start {
            i += raw[i..].chars().next().map_or(1, char::len_utf8);
        }
        out.push(Span::raw(raw[start..i].to_owned()));
    }
    out
}

/// Wraps a sequence of styled spans into one or more left-railed lines (`  │ ...`) that fit
/// within `content_w` display columns without truncating expressions.
fn push_railed_wrapped(
    indent: &str,
    spans: &[Span<'static>],
    cont_prefix: &str,
    content_w: usize,
    theme: Theme,
    out: &mut Vec<Line<'static>>,
) {
    let rail = Span::styled(format!("{indent}│ "), theme.rule_style(None));
    let total_w: usize = spans.iter().map(|s| s.content.width()).sum();
    if total_w <= content_w || content_w < 12 {
        let mut row = Vec::with_capacity(spans.len() + 1);
        row.push(rail);
        row.extend(spans.iter().cloned());
        out.push(Line::from(row));
        return;
    }

    // Flatten into styled characters for clean break-point wrapping.
    let mut cells: Vec<(char, Style)> = Vec::with_capacity(total_w);
    for span in spans {
        for ch in span.content.chars() {
            cells.push((ch, span.style));
        }
    }

    let mut pos = 0usize;
    let mut first_row = true;
    while pos < cells.len() {
        let avail = if first_row {
            content_w
        } else {
            content_w.saturating_sub(cont_prefix.width()).max(8)
        };

        let mut end = pos;
        let mut w = 0usize;
        let mut last_break = None;
        while end < cells.len() {
            let cw = cells[end].0.width().unwrap_or(0);
            if w + cw > avail && end > pos {
                break;
            }
            w += cw;
            let ch = cells[end].0;
            if matches!(ch, ' ' | ',' | ';') {
                last_break = Some(end + 1);
            }
            end += 1;
        }

        let slice_end = if end < cells.len() {
            last_break.filter(|&b| b > pos + 4).unwrap_or(end)
        } else {
            end
        };

        let mut row: Vec<Span<'static>> = vec![rail.clone()];
        if !first_row && !cont_prefix.is_empty() {
            row.push(Span::styled(cont_prefix.to_owned(), theme.muted_style()));
        }
        append_coalesced_cells(&cells[pos..slice_end], &mut row);
        out.push(Line::from(row));

        pos = slice_end;
        // Trim leading spaces on wrapped continuation rows.
        while pos < cells.len() && cells[pos].0 == ' ' {
            pos += 1;
        }
        first_row = false;
    }
}

fn append_coalesced_cells(cells: &[(char, Style)], out: &mut Vec<Span<'static>>) {
    let mut idx = 0usize;
    while idx < cells.len() {
        let style = cells[idx].1;
        let mut buf = String::new();
        while idx < cells.len() && cells[idx].1 == style {
            buf.push(cells[idx].0);
            idx += 1;
        }
        out.push(Span::styled(buf, style));
    }
}

/// Slices a styled line horizontally by character offset `skip_cols` and maximum display width
/// `max_w`.
fn slice_spans_horizontally(
    spans: &[Span<'static>],
    skip_cols: usize,
    max_w: usize,
) -> Vec<Span<'static>> {
    let mut col = 0usize;
    let mut taken = 0usize;
    let mut out = Vec::new();
    for span in spans {
        let mut buf = String::new();
        for ch in span.content.chars() {
            let cw = ch.width().unwrap_or(0);
            if col + cw <= skip_cols {
                col += cw;
                continue;
            }
            if taken + cw > max_w {
                if !buf.is_empty() {
                    out.push(Span::styled(buf, span.style));
                }
                return out;
            }
            col += cw;
            taken += cw;
            buf.push(ch);
        }
        if !buf.is_empty() {
            out.push(Span::styled(buf, span.style));
        }
    }
    out
}
