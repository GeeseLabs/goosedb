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

//! Human-readable table, box, markdown, line, and expanded result renderers.

use std::borrow::Cow;
use std::collections::VecDeque;
use std::io;
use std::io::Write;

use goose_ir::ScalarValue;
use goose_vector::RowVector;
use unicode_width::UnicodeWidthChar as _;
use unicode_width::UnicodeWidthStr as _;

use super::RenderOptions;
use super::cell::Cell;
use super::cell::OutputColumn;
use super::cell::cell;
use super::cell::cell_text_human;
use super::cell::clipped;
use super::cell::display_text;
use super::cell::rows;
use super::tty_columns;
use crate::cli::OutputFormat;

pub struct HumanRows<'a> {
    batches: &'a [RowVector],
    limit: usize,
    head: Vec<Vec<Option<String>>>,
    tail: VecDeque<Vec<Option<String>>>,
    pub(super) total: usize,
}

impl<'a> HumanRows<'a> {
    pub fn new(limit: usize) -> Self {
        Self {
            batches: &[],
            limit,
            head: Vec::new(),
            tail: VecDeque::new(),
            total: 0,
        }
    }

    #[doc(hidden)]
    #[cfg(feature = "test-utils")]
    pub fn push(&mut self, row: impl FnOnce() -> Vec<Option<String>>) {
        self.total += 1;
        if self.limit == 0 || self.head.len() < self.limit.div_ceil(2) {
            self.head.push(row());
        } else {
            let tail_limit = self.limit / 2;
            if tail_limit == 0 {
                return;
            }
            if self.tail.len() == tail_limit {
                self.tail.pop_front();
            }
            self.tail.push_back(row());
        }
    }

    pub(super) fn from_batches(batches: &'a [RowVector], limit: usize) -> Self {
        let total = batches.iter().map(RowVector::active_rows).sum();
        Self {
            batches,
            total,
            ..Self::new(limit)
        }
    }

    pub(super) fn shown(&self) -> usize {
        if self.limit == 0 {
            self.total
        } else {
            self.total.min(self.limit)
        }
    }

    fn display(&self) -> impl Iterator<Item = Option<HumanRow<'_>>> {
        let shown = self.shown();
        let elided = shown < self.total;
        let (local_head, local_tail) = if self.batches.is_empty() {
            (0, 0)
        } else if elided {
            (shown.div_ceil(2), shown / 2)
        } else {
            (shown, 0)
        };
        let local = || {
            self.batches
                .iter()
                .flat_map(|batch| rows(batch).map(move |row| Some(HumanRow::Local(batch, row))))
        };
        self.head
            .iter()
            .map(|row| Some(HumanRow::Remote(row)))
            .chain(local().take(local_head))
            .chain(elided.then_some(None))
            .chain(self.tail.iter().map(|row| Some(HumanRow::Remote(row))))
            .chain(local().skip(self.total - local_tail).take(local_tail))
    }
}

enum HumanRow<'a> {
    Local(&'a RowVector, usize),
    Remote(&'a [Option<String>]),
}

impl HumanRow<'_> {
    fn cell(&self, index: usize) -> Cell<'_> {
        match self {
            Self::Local(batch, row) => cell(&batch.columns[index], *row),
            Self::Remote(row) => row
                .get(index)
                .and_then(Option::as_deref)
                .map_or(Cell::Null, Cell::Text),
        }
    }
}

#[derive(Clone, Copy)]
struct LayoutColumn {
    source: Option<usize>,
    width: usize,
}

/// Water-filling column width allocation that protects short columns and headers
/// from being crushed by a single wide outlier column, and elides middle columns
/// cleanly once the terminal cannot fit readable columns.
fn layout(
    widths: &[usize],
    headers: &[usize],
    limit: usize,
    minimum: usize,
    max_col_width: Option<usize>,
) -> Vec<LayoutColumn> {
    if widths.is_empty() {
        return Vec::new();
    }
    let slot_floor = if limit >= 40 && widths.len() > 1 {
        let target = (limit / 14).clamp(6, 10);
        let mut needs: Vec<usize> = widths
            .iter()
            .zip(headers.iter())
            .map(|(w, h)| (*w).max(*h).min(target))
            .collect();
        needs.sort_unstable();
        let median_need = needs[needs.len() / 2];
        median_need.max(minimum).min(target)
    } else {
        minimum
    };
    let count = widths
        .len()
        .min((limit.saturating_sub(1) / (slot_floor + 3)).max(1));
    let cap = max_col_width.filter(|&c| c > 0);
    let mut columns: Vec<_> = (0..count)
        .map(|index| {
            let source = if count == widths.len() || index < count / 2 {
                Some(index)
            } else if index == count / 2 {
                None
            } else {
                Some(widths.len() - (count - index))
            };
            let width = source.map_or(minimum, |idx| {
                let raw = widths[idx].max(minimum);
                cap.map_or(raw, |c| raw.min(c.max(minimum)))
            });
            LayoutColumn { source, width }
        })
        .collect();
    if count == 1 && columns[0].source.is_none() {
        let raw = widths[0].max(minimum);
        columns[0] = LayoutColumn {
            source: Some(0),
            width: cap.map_or(raw, |c| raw.min(c.max(minimum))),
        };
    }
    let budget = limit.saturating_sub(count * 3 + 1);
    let total: usize = columns.iter().map(|column| column.width).sum();
    if total <= budget {
        return columns;
    }

    let floor = minimum.min(budget / count).max(1);
    let mut locked = vec![false; count];
    let mut remaining_budget = budget;
    let mut remaining_count = count;
    for (i, col) in columns.iter_mut().enumerate() {
        if col.source.is_none() {
            let w = minimum.min(remaining_budget);
            col.width = w;
            locked[i] = true;
            remaining_budget = remaining_budget.saturating_sub(w);
            remaining_count -= 1;
        }
    }
    loop {
        if remaining_count == 0 {
            break;
        }
        let share = remaining_budget / remaining_count;
        let mut progress = false;
        for (i, col) in columns.iter().enumerate() {
            if !locked[i] && col.width <= share {
                locked[i] = true;
                remaining_budget = remaining_budget.saturating_sub(col.width);
                remaining_count -= 1;
                progress = true;
            }
        }
        if !progress {
            break;
        }
    }
    if let Some(raw_share) = remaining_budget.checked_div(remaining_count) {
        let share = raw_share.max(floor);
        let mut extra = remaining_budget.saturating_sub(share * remaining_count);
        for (i, col) in columns.iter_mut().enumerate() {
            if !locked[i] {
                let bonus = usize::from(extra > 0);
                extra = extra.saturating_sub(bonus);
                col.width = (share + bonus).min(col.width).max(floor);
            }
        }
    }
    columns
}

fn terminal_width(options: &RenderOptions) -> usize {
    if options.max_width != 0 {
        return options.max_width;
    }
    if !options.terminal && options.format == OutputFormat::Table {
        // Preserve complete values in the default format for scripts and redirected output.
        return usize::MAX;
    }
    tty_columns(options.terminal, false, 120)
}

fn write_grid_row<'a>(
    out: &mut dyn Write,
    layout: &[LayoutColumn],
    format: OutputFormat,
    border_style: &str,
    float_digits: Option<usize>,
    scratch: &mut String,
    mut value: impl FnMut(Option<usize>) -> (Cell<'a>, bool, &'static str),
) -> io::Result<()> {
    let border = if format == OutputFormat::Box {
        "│"
    } else {
        "|"
    };
    let border_reset = if border_style.is_empty() {
        ""
    } else {
        "\x1b[0m"
    };
    for column in layout {
        let (text, right, style) = value(column.source);
        let markdown = format == OutputFormat::Markdown;
        let escaped = display_text(cell_text_human(text, scratch, "", float_digits), markdown);
        let (shown, ellipsis, pad) = clipped(&escaped, column.width, markdown);
        write!(out, "{border_style}{border}{border_reset} ")?;
        if right {
            write!(out, "{:pad$}", "")?;
        }
        let reset = if style.is_empty() { "" } else { "\x1b[0m" };
        write!(out, "{style}{shown}{ellipsis}{reset}")?;
        if !right {
            write!(out, "{:pad$}", "")?;
        }
        out.write_all(b" ")?;
    }
    writeln!(out, "{border_style}{border}{border_reset}")
}

fn grid_rule(
    out: &mut dyn Write,
    columns: &[LayoutColumn],
    (left, joint, right, rule): (&str, &str, &str, &str),
    style: &str,
) -> io::Result<()> {
    let reset = if style.is_empty() { "" } else { "\x1b[0m" };
    write!(out, "{style}{left}")?;
    for (i, column) in columns.iter().enumerate() {
        if i != 0 {
            write!(out, "{joint}")?;
        }
        for _ in 0..column.width + 2 {
            write!(out, "{rule}")?;
        }
    }
    writeln!(out, "{right}{reset}")
}

fn sanitize_multiline_line(line: &str) -> Cow<'_, str> {
    if !line.chars().any(|ch| ch == '\t' || ch.is_control()) {
        return Cow::Borrowed(line);
    }
    let mut out = String::with_capacity(line.len());
    for ch in line.chars() {
        match ch {
            '\t' => out.push_str("    "),
            '\r' => {}
            ch if ch.is_control() => out.extend(ch.escape_default()),
            ch => out.push(ch),
        }
    }
    Cow::Owned(out)
}

fn wrap_display_line(line: &str, max_width: usize) -> Vec<String> {
    if max_width == 0 || line.width() <= max_width {
        return vec![line.to_owned()];
    }
    let mut chunks = Vec::new();
    let mut current = String::new();
    let mut cur_w = 0usize;
    for ch in line.chars() {
        let cw = ch.width().unwrap_or(0);
        if cur_w > 0 && cur_w + cw > max_width {
            chunks.push(std::mem::take(&mut current));
            cur_w = 0;
        }
        current.push(ch);
        cur_w += cw;
    }
    if !current.is_empty() || chunks.is_empty() {
        chunks.push(current);
    }
    chunks
}

fn format_expanded_value<'a>(
    value: Cell<'a>,
    null: &'a str,
    float_digits: Option<usize>,
    scratch: &'a mut String,
) -> (String, bool, bool) {
    match value {
        Cell::Null => (null.to_owned(), true, false),
        Cell::Variant(v) => {
            scratch.clear();
            v.write_json(scratch);
            let pretty = serde_json::from_str::<serde_json::Value>(scratch)
                .and_then(|val| serde_json::to_string_pretty(&val))
                .unwrap_or_else(|_| scratch.clone());
            (pretty, false, true)
        }
        Cell::Text(text) => {
            let trimmed = text.trim();
            if ((trimmed.starts_with('{') && trimmed.ends_with('}'))
                || (trimmed.starts_with('[') && trimmed.ends_with(']')))
                && let Ok(val) = serde_json::from_str::<serde_json::Value>(trimmed)
                && let Ok(pretty) = serde_json::to_string_pretty(&val)
            {
                return (pretty, false, true);
            }
            (text.to_owned(), false, false)
        }
        other => (
            cell_text_human(other, scratch, null, float_digits).to_owned(),
            false,
            false,
        ),
    }
}

fn render_expanded(
    out: &mut dyn Write,
    columns: &[OutputColumn],
    result: &HumanRows<'_>,
    options: &RenderOptions,
    wall_ms: Option<f64>,
    auto_triggered: bool,
) -> io::Result<()> {
    let limit = terminal_width(options).min(if options.max_width == 0 && !options.terminal {
        120
    } else {
        usize::MAX
    });
    let color = options.terminal && options.color && crate::repl::color_enabled();
    let bold = if color { "\x1b[1m" } else { "" };
    let dim = if color { "\x1b[2m" } else { "" };
    let cyan = if color { "\x1b[36m" } else { "" };
    let reset = if color { "\x1b[0m" } else { "" };
    let null = options.human_null();
    let mut scratch = String::new();

    let name_widths: Vec<usize> = columns
        .iter()
        .map(|c| display_text(&c.name, false).width())
        .collect();
    let max_name = name_widths.iter().copied().max().unwrap_or(1);
    let label_cap = (limit / 3).clamp(8, 36);
    let key_width = max_name.min(label_cap).max(1);
    let show_types = options.show_types && limit >= key_width + 32;
    let type_width = if show_types {
        columns
            .iter()
            .map(|c| c.label.width())
            .max()
            .unwrap_or(0)
            .min(16)
    } else {
        0
    };
    let gutter_width = if options.headers {
        key_width + if show_types { type_width + 3 } else { 0 } + 3
    } else {
        0
    };
    let mut value_budget = limit.saturating_sub(gutter_width).max(16);
    if let Some(cap) = options.max_col_width.filter(|&c| c > 0) {
        value_budget = value_budget.min(cap.max(8));
    }

    let head_count = if result.limit == 0 {
        result.total
    } else {
        result.limit.div_ceil(2).min(result.total)
    };
    let elided_rows = result.total.saturating_sub(result.shown());

    for (display_idx, row) in result.display().enumerate() {
        let Some(row) = row else {
            if display_idx != 0 {
                writeln!(out)?;
            }
            writeln!(
                out,
                "{dim}· ({elided_rows} row{} elided){reset}",
                if elided_rows == 1 { "" } else { "s" }
            )?;
            continue;
        };
        let row_num = if display_idx < head_count {
            display_idx + 1
        } else {
            result.total - (result.shown() - display_idx) + 1
        };
        let header_label = format!("──[ Row {row_num} ]");
        let fill = limit.min(80).saturating_sub(header_label.width()).max(2);
        writeln!(out, "{dim}{header_label}{}{reset}", "─".repeat(fill))?;
        for (i, column) in columns.iter().enumerate() {
            let raw_cell = row.cell(i);
            let is_bool = matches!(raw_cell, Cell::Value(ScalarValue::Boolean(_)));
            let (formatted, is_null, _is_json) =
                format_expanded_value(raw_cell, null, options.float_digits, &mut scratch);
            let value_style = if is_null {
                dim
            } else if is_bool {
                cyan
            } else {
                ""
            };
            let value_reset = if value_style.is_empty() { "" } else { reset };
            let mut wrapped_lines = Vec::new();
            for line in formatted.split('\n') {
                let clean = sanitize_multiline_line(line);
                wrapped_lines.extend(wrap_display_line(&clean, value_budget));
            }
            if wrapped_lines.is_empty() {
                wrapped_lines.push(String::new());
            }
            for (line_idx, text_line) in wrapped_lines.iter().enumerate() {
                if options.headers {
                    if line_idx == 0 {
                        let escaped_name = display_text(&column.name, false);
                        let (shown_name, ellipsis, pad) = clipped(&escaped_name, key_width, false);
                        write!(out, "{:pad$}{bold}{shown_name}{ellipsis}{reset}", "")?;
                        if show_types {
                            let (shown_ty, ty_el, ty_pad) =
                                clipped(&column.label, type_width, false);
                            write!(out, " {dim}({shown_ty}{ty_el}){:ty_pad$}{reset}", "")?;
                        }
                        writeln!(out, " {dim}│{reset} {value_style}{text_line}{value_reset}")?;
                    } else {
                        let blank_w = gutter_width.saturating_sub(3);
                        writeln!(
                            out,
                            "{:blank_w$} {dim}│{reset} {value_style}{text_line}{value_reset}",
                            ""
                        )?;
                    }
                } else {
                    writeln!(out, "{value_style}{text_line}{value_reset}")?;
                }
            }
        }
    }
    let total = result.total;
    let shown = result.shown();
    let count = columns.len();
    let plural = |n| if n == 1 { "" } else { "s" };
    write!(out, "{dim}{total} row{}", plural(total))?;
    if shown < total {
        write!(out, " ({shown} shown)")?;
    }
    write!(out, " · {count} column{}", plural(count))?;
    if auto_triggered {
        write!(out, " · expanded (auto)")?;
    }
    if let Some(ms) = wall_ms {
        write!(out, " · {ms:.2} ms")?;
    }
    writeln!(out, "{reset}")
}

pub fn render_human(
    out: &mut dyn Write,
    columns: &[OutputColumn],
    result: &HumanRows<'_>,
    options: &RenderOptions,
    wall_ms: Option<f64>,
) -> io::Result<()> {
    let format = options.format;
    let is_box = format == OutputFormat::Box;
    let markdown = format == OutputFormat::Markdown;
    let limit = terminal_width(options);
    let color = options.terminal && options.color && !markdown && crate::repl::color_enabled();
    let bold = if color { "\x1b[1m" } else { "" };
    let dim = if color { "\x1b[2m" } else { "" };
    let cyan = if color { "\x1b[36m" } else { "" };
    let reset = if color { "\x1b[0m" } else { "" };
    let border_style = if is_box && color { dim } else { "" };
    let null = options.human_null();
    let mut scratch = String::new();
    if format == OutputFormat::Expanded
        || (matches!(format, OutputFormat::Box | OutputFormat::Table)
            && options.expanded == crate::config::ExpandedMode::On)
    {
        return render_expanded(out, columns, result, options, wall_ms, false);
    }
    if format == OutputFormat::Line {
        for (index, row) in result.display().enumerate() {
            if index != 0 {
                writeln!(out)?;
            }
            let Some(row) = row else {
                writeln!(out, "·")?;
                continue;
            };
            for (i, column) in columns.iter().enumerate() {
                let label = display_text(&column.name, false);
                let value = display_text(
                    cell_text_human(row.cell(i), &mut scratch, null, options.float_digits),
                    false,
                );
                if options.headers {
                    writeln!(out, "{label} = {value}")?;
                } else {
                    writeln!(out, "{value}")?;
                }
            }
        }
        return Ok(());
    }

    let minimum = if markdown && options.headers { 4 } else { 1 };
    if limit < minimum + 4 {
        return writeln!(out, "…");
    }
    let header_widths: Vec<_> = columns
        .iter()
        .map(|column| {
            if options.headers {
                let name = display_text(&column.name, markdown).width();
                if is_box && options.show_types {
                    name.max(column.label.width())
                } else {
                    name
                }
            } else {
                minimum
            }
        })
        .collect();
    let mut widths = header_widths.clone();
    for row in result.display().flatten() {
        for (index, width) in widths.iter_mut().enumerate() {
            let value = cell_text_human(row.cell(index), &mut scratch, null, options.float_digits);
            *width = (*width).max(display_text(value, markdown).width());
        }
    }
    let layout = layout(
        &widths,
        &header_widths,
        limit,
        minimum,
        options.max_col_width,
    );
    let shown_columns = layout
        .iter()
        .filter(|column| column.source.is_some())
        .count();
    if matches!(format, OutputFormat::Box | OutputFormat::Table)
        && options.expanded == crate::config::ExpandedMode::Auto
    {
        let headers_clipped = options.headers
            && layout.iter().any(|c| {
                c.source
                    .is_some_and(|idx| c.width < display_text(&columns[idx].name, false).width())
            });
        let total_desired: usize = widths.iter().sum::<usize>() + widths.len() * 3 + 1;
        if shown_columns < columns.len()
            || headers_clipped
            || (result.shown() > 0 && result.shown() <= 3 && total_desired > limit)
        {
            return render_expanded(out, columns, result, options, wall_ms, true);
        }
    }
    let ascii = ("+", "+", "+", "-");
    if is_box {
        grid_rule(out, &layout, ("┌", "┬", "┐", "─"), border_style)?;
    } else if !markdown {
        grid_rule(out, &layout, ascii, "")?;
    }
    if options.headers {
        write_grid_row(
            out,
            &layout,
            format,
            border_style,
            options.float_digits,
            &mut scratch,
            |source| {
                (
                    Cell::Text(source.map_or("…", |index| &columns[index].name)),
                    false,
                    if is_box { bold } else { "" },
                )
            },
        )?;
        if is_box {
            if options.show_types {
                write_grid_row(
                    out,
                    &layout,
                    format,
                    border_style,
                    options.float_digits,
                    &mut scratch,
                    |source| {
                        (
                            Cell::Text(source.map_or("", |index| &columns[index].label)),
                            false,
                            dim,
                        )
                    },
                )?;
            }
            grid_rule(out, &layout, ("├", "┼", "┤", "─"), border_style)?;
        } else if markdown {
            for column in &layout {
                out.write_all(b"| ")?;
                let right = column.source.is_some_and(|index| columns[index].numeric);
                for _ in 0..column.width - usize::from(right) {
                    out.write_all(b"-")?;
                }
                if right {
                    out.write_all(b":")?;
                }
                out.write_all(b" ")?;
            }
            out.write_all(b"|\n")?;
        } else {
            grid_rule(out, &layout, ascii, "")?;
        }
    }
    for row in result.display() {
        write_grid_row(
            out,
            &layout,
            format,
            border_style,
            options.float_digits,
            &mut scratch,
            |source| {
                let Some(row) = &row else {
                    return (Cell::Text("·"), false, dim);
                };
                let Some(index) = source else {
                    return (Cell::Text("…"), false, dim);
                };
                let right = columns[index].numeric;
                match row.cell(index) {
                    Cell::Null => (Cell::Text(null), right, dim),
                    value @ Cell::Value(ScalarValue::Boolean(_)) => (value, right, cyan),
                    value => (value, right, ""),
                }
            },
        )?;
    }
    let total = result.total;
    let shown = result.shown();
    let plural = |count| if count == 1 { "" } else { "s" };
    if is_box {
        grid_rule(out, &layout, ("└", "┴", "┘", "─"), border_style)?;
        write!(out, "{dim}{total} row{}", plural(total))?;
        if shown < total {
            write!(out, " ({shown} shown)")?;
        }
        let count = columns.len();
        write!(out, " · {count} column{}", plural(count))?;
        if shown_columns < count {
            write!(out, " ({shown_columns} shown)")?;
        }
        if let Some(ms) = wall_ms {
            write!(out, " · {ms:.2} ms")?;
        }
        writeln!(out, "{reset}")
    } else if markdown {
        Ok(())
    } else {
        grid_rule(out, &layout, ascii, "")?;
        if shown < total {
            writeln!(out, "({total} rows, {shown} shown)")
        } else {
            writeln!(out, "({total} row{})", plural(total))
        }
    }
}
