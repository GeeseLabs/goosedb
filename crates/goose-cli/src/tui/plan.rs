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

pub(crate) mod profile;
pub(crate) mod style;

use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::style::Color;
use ratatui::style::Style;
use ratatui::text::Line;
use ratatui::text::Span;
use ratatui::widgets::Paragraph;
use unicode_width::UnicodeWidthChar as _;
use unicode_width::UnicodeWidthStr as _;

use self::profile::render_profile_plan_block;
use self::profile::style_profile_plan_line;
use self::style::parse_section_header;
use self::style::section_title_color;
use self::style::style_json_line;
use self::style::style_standard_plan_line;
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
    pub(crate) scroll_y: usize,
    scroll_x: usize,
}

impl PlanView {
    pub(crate) fn set_text(&mut self, text: &str) {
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

    pub(crate) fn scroll_up(&mut self, n: usize) {
        self.scroll_y = self.scroll_y.saturating_sub(n);
    }

    pub(crate) fn scroll_down(&mut self, n: usize) {
        let max = self.lines.len().saturating_sub(1);
        self.scroll_y = (self.scroll_y + n).min(max);
    }

    pub(crate) fn scroll_left(&mut self, n: usize) {
        self.scroll_x = self.scroll_x.saturating_sub(n);
    }

    pub(crate) fn scroll_right(&mut self, n: usize) {
        self.scroll_x = self.scroll_x.saturating_add(n);
    }

    pub(crate) fn render(&self, frame: &mut Frame<'_>, area: Rect, theme: Theme) {
        if area.width == 0 || area.height == 0 {
            return;
        }
        if self.lines.is_empty() {
            frame.render_widget(
                Paragraph::new(Line::from(Span::styled(
                    "  No query plan captured yet. Press F6 to run EXPLAIN VERBOSE, or run `EXPLAIN <query>;`.",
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

pub(crate) fn compute_rule_width(lines: &[&str], min_w: usize, max_w: usize) -> usize {
    let longest = lines.iter().map(|l| l.width()).max().unwrap_or(0);
    // Add 4 for `│ ` plus a little breathing room on the right.
    longest.saturating_add(4).clamp(min_w.min(max_w), max_w)
}

pub(crate) fn section_border_line(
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

pub(crate) fn bottom_border_line(indent: &str, rule_w: usize, theme: Theme) -> Line<'static> {
    Line::from(Span::styled(
        format!("{indent}╰{}", "─".repeat(rule_w.saturating_sub(1))),
        theme.rule_style(None),
    ))
}

pub(crate) fn split_tree_prefix(raw: &str) -> (&str, &str) {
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

pub(crate) fn continuation_prefix(raw: &str, content_w: usize) -> String {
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

/// Wraps a sequence of styled spans into one or more left-railed lines (`  │ ...`) that fit
/// within `content_w` display columns without truncating expressions.
pub(crate) fn push_railed_wrapped(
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
