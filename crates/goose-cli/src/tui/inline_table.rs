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

//! Inline rounded-box and expanded-card result table rendering for the REPL transcript.

use std::sync::Arc;

use goose_control::ProfileNodeDto;
use ratatui::style::Style;
use ratatui::text::Line;
use ratatui::text::Span;
use unicode_width::UnicodeWidthStr as _;

use crate::output::GridCell;
use crate::output::GridColumn;
use crate::output::QueryOutput;
use crate::output::RenderOptions;
use crate::tui::grid::cell_style;
use crate::tui::grid::pad_cell;
use crate::tui::grid::sanitize_single_line;
use crate::tui::plan::render_plan_block;
use crate::tui::telemetry::render_profile_tree;
use crate::tui::telemetry::total_operator_ms;
use crate::tui::theme::Theme;

const DEFAULT_INLINE_ROWS: usize = 20;
const MIN_WATERFILL_COL_W: usize = 4;

#[derive(Clone)]
pub(crate) struct InlineTable {
    pub(crate) columns: Vec<GridColumn>,
    pub(crate) rows: Vec<Vec<GridCell>>,
    pub(crate) tail_rows: Vec<Vec<GridCell>>,
    pub(crate) total_rows: usize,
    pub(crate) wall_ms: f64,
    pub(crate) bytes_scanned: u64,
    pub(crate) pruned_row_groups: u64,
    pub(crate) headers: bool,
    pub(crate) expanded: crate::config::ExpandedMode,
    pub(crate) show_timing: bool,
    pub(crate) formatted_text: Option<String>,
    pub(crate) plan_text: Option<String>,
    pub(crate) profile: Option<ProfileNodeDto>,
    pub(crate) sink_summary: Option<String>,
}

impl InlineTable {
    pub(crate) fn from_output(
        output: &Arc<QueryOutput>,
        options: &RenderOptions,
        include_plan: bool,
        include_profile: bool,
        show_timing: bool,
    ) -> Self {
        let cap = if options.max_rows == 0 {
            0
        } else if options.max_rows_explicit {
            options.max_rows
        } else {
            options.max_rows.min(DEFAULT_INLINE_ROWS)
        };
        let use_formatted = options.format != crate::cli::OutputFormat::Table
            || options.ascii
            || options.expanded == crate::config::ExpandedMode::On;
        let formatted_text = if use_formatted {
            let mut fmt_opts = options.clone();
            fmt_opts.terminal = false;
            fmt_opts.color = false;
            fmt_opts.agent_table = false;
            fmt_opts.max_rows = cap;
            let mut buf = Vec::new();
            let mut sink = std::io::sink();
            crate::output::render_sql_output(output, &fmt_opts, false, false, &mut buf, &mut sink)
                .ok()
                .map(|()| String::from_utf8_lossy(&buf).into_owned())
        } else {
            None
        };
        let preview = output.extract_preview_grid(options, cap);
        let columns = preview.columns;
        let rows = preview.head_rows;
        let tail_rows = preview.tail_rows;
        let total_rows = preview.total_rows;
        let plan_text = if include_plan && !output.plans.is_empty() {
            Some(output.plans.clone())
        } else {
            None
        };
        let profile = if include_profile {
            output.profile.clone()
        } else {
            None
        };
        let sink_summary = output.sink_summary.as_ref().map(|sink| {
            format!(
                "Committed {} rows ({} files, {})",
                sink.rows_written,
                sink.files_written,
                crate::output::bytes(sink.bytes_written)
            )
        });
        Self {
            columns,
            rows,
            tail_rows,
            total_rows,
            wall_ms: output.wall_ms,
            bytes_scanned: output.bytes_scanned,
            pruned_row_groups: output.pruned_row_groups,
            headers: options.headers,
            expanded: options.expanded,
            show_timing,
            formatted_text,
            plan_text,
            profile,
            sink_summary,
        }
    }
}

pub(crate) fn render_inline_table(
    table: &InlineTable,
    width: usize,
    show_types: bool,
    is_latest: bool,
    theme: Theme,
    out: &mut Vec<Line<'static>>,
) {
    let indent = "  ";
    if let Some(formatted) = &table.formatted_text {
        let trimmed = formatted.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            out.push(Line::from(Span::styled(
                format!("{indent}(0 rows)"),
                theme.muted_style(),
            )));
        } else {
            for line in trimmed.lines() {
                out.push(Line::from(Span::styled(
                    format!("{indent}{line}"),
                    Style::default().fg(theme.ink),
                )));
            }
        }
        if table.show_timing {
            out.push(Line::from(vec![
                Span::styled(format!("{indent}✓ "), theme.fg(theme.ok)),
                Span::styled(
                    format!("Time: {:.3} ms", table.wall_ms),
                    theme.secondary_style(),
                ),
            ]));
        }
        append_table_extras(table, width, indent, theme, out);
        return;
    }

    let border_style = theme.rule_style(None);
    let shown_rows = table.rows.len() + table.tail_rows.len();

    if !table.columns.is_empty() {
        let avail_w = width.saturating_sub(indent.len() + 1);
        let (vis_cols, hidden_cols) = allocate_inline_columns(
            &table.columns,
            &table.rows,
            &table.tail_rows,
            show_types && table.headers,
            avail_w,
        );
        if table.expanded == crate::config::ExpandedMode::Auto && hidden_cols > 0 {
            render_inline_expanded(table, indent, is_latest, theme, out);
            append_table_extras(table, width, indent, theme, out);
            return;
        }
        let more_label = if hidden_cols > 0 {
            Some(format!("+{hidden_cols}"))
        } else {
            None
        };
        let more_w = more_label.as_ref().map_or(0, |s| s.width().max(3));

        // Top rounded border: ╭───┬───╮
        out.push(Line::from(Span::styled(
            box_border(indent, &vis_cols, more_w, ('╭', '┬', '╮')),
            border_style,
        )));

        if table.headers {
            // Column headers.
            let mut h_spans = vec![Span::raw(indent), Span::styled("│", border_style)];
            for (i, &(col_idx, col_w)) in vis_cols.iter().enumerate() {
                if i > 0 {
                    h_spans.push(Span::styled("│", border_style));
                }
                let col = &table.columns[col_idx];
                h_spans.push(Span::styled(
                    format!(" {} ", pad_cell(&col.name, col_w, col.numeric)),
                    theme.fg_bold(theme.ink),
                ));
            }
            if let Some(ref more) = more_label {
                h_spans.push(Span::styled("│", border_style));
                h_spans.push(Span::styled(
                    format!(" {} ", pad_cell(more, more_w, true)),
                    theme.muted_style(),
                ));
            }
            h_spans.push(Span::styled("│", border_style));
            out.push(Line::from(h_spans));

            // Subtle muted column type subtitles.
            if show_types {
                let mut t_spans = vec![Span::raw(indent), Span::styled("│", border_style)];
                for (i, &(col_idx, col_w)) in vis_cols.iter().enumerate() {
                    if i > 0 {
                        t_spans.push(Span::styled("│", border_style));
                    }
                    let col = &table.columns[col_idx];
                    t_spans.push(Span::styled(
                        format!(" {} ", pad_cell(&col.type_label, col_w, col.numeric)),
                        theme.muted_style(),
                    ));
                }
                if more_w > 0 {
                    t_spans.push(Span::styled("│", border_style));
                    t_spans.push(Span::styled(
                        format!(" {} ", pad_cell("cols", more_w, true)),
                        theme.muted_style(),
                    ));
                }
                t_spans.push(Span::styled("│", border_style));
                out.push(Line::from(t_spans));
            }
        }

        if table.total_rows == 0 {
            let inner_span: usize = vis_cols.iter().map(|&(_, w)| w + 3).sum::<usize>()
                + if more_w > 0 { more_w + 3 } else { 0 }
                - 1;
            if table.headers {
                out.push(Line::from(Span::styled(
                    box_border(indent, &vis_cols, more_w, ('├', '┴', '┤')),
                    border_style,
                )));
            }
            let empty_msg = "(0 rows)";
            let left_pad = inner_span.saturating_sub(empty_msg.len()) / 2;
            let right_pad = inner_span.saturating_sub(left_pad + empty_msg.len());
            out.push(Line::from(vec![
                Span::raw(indent),
                Span::styled("│", border_style),
                Span::styled(
                    format!(
                        "{}{empty_msg}{}",
                        " ".repeat(left_pad),
                        " ".repeat(right_pad)
                    ),
                    theme.muted_style(),
                ),
                Span::styled("│", border_style),
            ]));
            out.push(Line::from(Span::styled(
                format!("{indent}╰{}╯", "─".repeat(inner_span)),
                border_style,
            )));
        } else {
            if table.headers {
                // Header/body separator: ├───┼───┤
                out.push(Line::from(Span::styled(
                    box_border(indent, &vis_cols, more_w, ('├', '┼', '┤')),
                    border_style,
                )));
            }

            let push_data_rows = |rows: &[Vec<GridCell>], out: &mut Vec<Line<'static>>| {
                for row in rows {
                    let mut r_spans = vec![Span::raw(indent), Span::styled("│", border_style)];
                    for (i, &(col_idx, col_w)) in vis_cols.iter().enumerate() {
                        if i > 0 {
                            r_spans.push(Span::styled("│", border_style));
                        }
                        let col = &table.columns[col_idx];
                        let cell = &row[col_idx];
                        let clean = sanitize_single_line(&cell.text);
                        let text = pad_cell(&clean, col_w, col.numeric);
                        r_spans.push(Span::styled(
                            format!(" {text} "),
                            cell_style(cell.kind, theme),
                        ));
                    }
                    if more_w > 0 {
                        r_spans.push(Span::styled("│", border_style));
                        r_spans.push(Span::styled(
                            format!(" {} ", pad_cell("…", more_w, true)),
                            theme.muted_style(),
                        ));
                    }
                    r_spans.push(Span::styled("│", border_style));
                    out.push(Line::from(r_spans));
                }
            };

            push_data_rows(&table.rows, out);

            // Middle elision row when head + tail preview is active.
            if !table.tail_rows.is_empty() {
                let mut e_spans = vec![Span::raw(indent), Span::styled("│", border_style)];
                for (i, &(col_idx, col_w)) in vis_cols.iter().enumerate() {
                    if i > 0 {
                        e_spans.push(Span::styled("│", border_style));
                    }
                    let numeric = table.columns[col_idx].numeric;
                    e_spans.push(Span::styled(
                        format!(" {} ", pad_cell("·", col_w, numeric)),
                        theme.muted_style(),
                    ));
                }
                if more_w > 0 {
                    e_spans.push(Span::styled("│", border_style));
                    e_spans.push(Span::styled(
                        format!(" {} ", pad_cell("·", more_w, true)),
                        theme.muted_style(),
                    ));
                }
                e_spans.push(Span::styled("│", border_style));
                out.push(Line::from(e_spans));
                push_data_rows(&table.tail_rows, out);
            }

            // Bottom rounded border: ╰───┴───╯
            out.push(Line::from(Span::styled(
                box_border(indent, &vis_cols, more_w, ('╰', '┴', '╯')),
                border_style,
            )));
        }

        // Compact footer anchored directly beneath the table.
        let mut meta = if shown_rows < table.total_rows {
            format!("{} rows (showing {shown_rows})", table.total_rows)
        } else {
            format!(
                "{} {}",
                table.total_rows,
                if table.total_rows == 1 { "row" } else { "rows" },
            )
        };
        if table.show_timing {
            meta.push_str(&format!(" · {:.2} ms", table.wall_ms));
        }
        if hidden_cols > 0 {
            meta.push_str(&format!(" · +{hidden_cols} cols"));
        }
        if table.bytes_scanned > 0 {
            meta.push_str(&format!(
                " · {} scanned",
                crate::output::bytes(table.bytes_scanned)
            ));
        }
        if table.pruned_row_groups > 0 {
            meta.push_str(&format!(" · {} pruned RGs", table.pruned_row_groups));
        }
        let mut footer = vec![
            Span::styled(format!("{indent}✓ "), theme.fg(theme.ok)),
            Span::styled(meta, theme.secondary_style()),
        ];
        if is_latest {
            footer.push(Span::styled(
                "   ^O inspect · ^S export",
                theme.muted_style(),
            ));
        }
        out.push(Line::from(footer));
    } else {
        let mut meta = format!(
            "{} {}",
            table.total_rows,
            if table.total_rows == 1 { "row" } else { "rows" },
        );
        if table.show_timing {
            meta.push_str(&format!(" · {:.2} ms", table.wall_ms));
        }
        out.push(Line::from(vec![
            Span::styled(format!("{indent}✓ "), theme.fg(theme.ok)),
            Span::styled(meta, theme.secondary_style()),
        ]));
    }

    append_table_extras(table, width, indent, theme, out);
}

fn append_table_extras(
    table: &InlineTable,
    width: usize,
    indent: &str,
    theme: Theme,
    out: &mut Vec<Line<'static>>,
) {
    if let Some(sink) = &table.sink_summary {
        out.push(Line::from(Span::styled(
            format!("{indent}  {sink}"),
            theme.fg(theme.ok),
        )));
    }
    if let Some(plan) = &table.plan_text {
        out.push(Line::raw(""));
        render_plan_block(plan, width, indent, theme, out);
    }
    if let Some(root) = &table.profile {
        out.push(Line::raw(""));
        let total_ms = total_operator_ms(root).max(table.wall_ms).max(0.001);
        render_profile_tree(root, total_ms, "  ", width, theme, out);
    }
}

fn render_inline_expanded(
    table: &InlineTable,
    indent: &str,
    is_latest: bool,
    theme: Theme,
    out: &mut Vec<Line<'static>>,
) {
    let label_w = table
        .columns
        .iter()
        .map(|c| c.name.width())
        .max()
        .unwrap_or(1);
    let shown_rows = table.rows.len() + table.tail_rows.len();
    let emit_row = |rec_num: usize, row: &[GridCell], out: &mut Vec<Line<'static>>| {
        out.push(Line::from(Span::styled(
            format!("{indent}─[ RECORD {rec_num} ]─"),
            theme.rule_style(None),
        )));
        for (col, cell) in table.columns.iter().zip(row.iter()) {
            let mut spans = vec![Span::raw(indent.to_owned())];
            if table.headers {
                spans.push(Span::styled(
                    format!("{} │ ", pad_cell(&col.name, label_w, false)),
                    theme.fg_bold(theme.ink),
                ));
            }
            spans.push(Span::styled(
                sanitize_single_line(&cell.text),
                cell_style(cell.kind, theme),
            ));
            out.push(Line::from(spans));
        }
    };
    if table.total_rows == 0 {
        out.push(Line::from(Span::styled(
            format!("{indent}(0 rows)"),
            theme.muted_style(),
        )));
    } else {
        for (idx, row) in table.rows.iter().enumerate() {
            emit_row(idx + 1, row, out);
        }
        if !table.tail_rows.is_empty() {
            out.push(Line::from(Span::styled(
                format!("{indent}·"),
                theme.muted_style(),
            )));
            let tail_start = table.total_rows.saturating_sub(table.tail_rows.len());
            for (idx, row) in table.tail_rows.iter().enumerate() {
                emit_row(tail_start + idx + 1, row, out);
            }
        }
    }
    let mut meta = if shown_rows < table.total_rows {
        format!("{} rows (showing {shown_rows})", table.total_rows)
    } else {
        format!(
            "{} {}",
            table.total_rows,
            if table.total_rows == 1 { "row" } else { "rows" },
        )
    };
    if table.show_timing {
        meta.push_str(&format!(" · {:.2} ms", table.wall_ms));
    }
    let mut footer = vec![
        Span::styled(format!("{indent}✓ "), theme.fg(theme.ok)),
        Span::styled(meta, theme.secondary_style()),
    ];
    if is_latest {
        footer.push(Span::styled(
            "   ^O inspect · ^S export",
            theme.muted_style(),
        ));
    }
    out.push(Line::from(footer));
}

fn box_border(
    indent: &str,
    vis_cols: &[(usize, usize)],
    more_w: usize,
    (left, mid, right): (char, char, char),
) -> String {
    let mut s = String::from(indent);
    s.push(left);
    for (i, &(_, col_w)) in vis_cols.iter().enumerate() {
        if i > 0 {
            s.push(mid);
        }
        for _ in 0..(col_w + 2) {
            s.push('─');
        }
    }
    if more_w > 0 {
        s.push(mid);
        for _ in 0..(more_w + 2) {
            s.push('─');
        }
    }
    s.push(right);
    s
}

/// Allocates inline column widths via water-filling so short columns keep their natural width
/// while wide outlier columns share remaining space fairly before hiding any trailing columns.
fn allocate_inline_columns(
    columns: &[GridColumn],
    head_rows: &[Vec<GridCell>],
    tail_rows: &[Vec<GridCell>],
    show_types: bool,
    avail_w: usize,
) -> (Vec<(usize, usize)>, usize) {
    let mut natural: Vec<usize> = columns
        .iter()
        .map(|c| {
            let base = if show_types {
                c.name.width().max(c.type_label.width())
            } else {
                c.name.width()
            };
            base.max(1)
        })
        .collect();
    for row in head_rows.iter().chain(tail_rows.iter()) {
        for (i, cell) in row.iter().enumerate() {
            if let Some(w) = natural.get_mut(i) {
                let sample = sanitize_single_line(&cell.text);
                *w = (*w).max(sample.width());
            }
        }
    }

    let n = columns.len();
    // Each column takes `col_w + 2` (padding) + 1 border char; outer right border adds 1.
    let natural_total: usize = natural.iter().map(|&w| w + 3).sum::<usize>() + 1;
    if natural_total <= avail_w {
        return (natural.into_iter().enumerate().collect(), 0);
    }

    // Determine how many columns can fit at minimum width `MIN_WATERFILL_COL_W`.
    let mut vis_count = 0usize;
    for k in (1..=n).rev() {
        let hidden = n - k;
        let more_extra = if hidden > 0 {
            format!("+{hidden}").width().max(3) + 3
        } else {
            0
        };
        let min_needed = k * (MIN_WATERFILL_COL_W + 3) + 1 + more_extra;
        if min_needed <= avail_w || k == 1 {
            vis_count = k;
            break;
        }
    }

    let hidden = n - vis_count;
    let more_extra = if hidden > 0 {
        format!("+{hidden}").width().max(3) + 3
    } else {
        0
    };
    let content_budget = avail_w
        .saturating_sub(vis_count * 3 + 1 + more_extra)
        .max(vis_count);

    // Water-filling: settle shortest columns first at their natural width, then split the rest.
    let mut widths = vec![0usize; vis_count];
    let mut order: Vec<usize> = (0..vis_count).collect();
    order.sort_by_key(|&i| natural[i]);
    let mut remaining_budget = content_budget;
    for (pos, &col_idx) in order.iter().enumerate() {
        let remaining_cols = vis_count - pos;
        let fair = (remaining_budget / remaining_cols).max(1);
        let w = natural[col_idx].min(fair);
        widths[col_idx] = w;
        remaining_budget = remaining_budget.saturating_sub(w);
    }
    // Distribute any leftover remainder (due to integer division) to still-clipped columns.
    for &col_idx in &order {
        if remaining_budget == 0 {
            break;
        }
        let gap = natural[col_idx].saturating_sub(widths[col_idx]);
        if gap > 0 {
            let add = gap.min(remaining_budget);
            widths[col_idx] += add;
            remaining_budget -= add;
        }
    }

    (widths.into_iter().enumerate().collect(), hidden)
}
