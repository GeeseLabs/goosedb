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

//! Scrollable REPL transcript rendering submitted SQL, live progress, tables, plans, and errors.

use ratatui::Frame;
use ratatui::buffer::CellWidth as _;
use ratatui::layout::Rect;
use ratatui::style::Modifier;
use ratatui::style::Style;
use ratatui::text::Line;
use ratatui::text::Span;
use ratatui::widgets::Paragraph;
use unicode_width::UnicodeWidthStr as _;

use crate::tui::editor::highlight_sql_line;
pub(crate) use crate::tui::inline_table::InlineTable;
use crate::tui::inline_table::render_inline_table;
use crate::tui::plan::render_plan_block;
use crate::tui::telemetry::LiveTelemetry;
use crate::tui::theme::Theme;
use crate::tui::theme::truncate_ellipsis;

const MAX_TURNS: usize = 80;

#[derive(Clone)]
pub(crate) enum TurnBody {
    Running,
    Table(Box<InlineTable>),
    Plan { wall_ms: f64, text: String },
    Message(String),
    Error(String),
    Cancelled,
}

#[derive(Clone)]
struct TranscriptTurn {
    input: String,
    body: TurnBody,
}

pub struct Transcript {
    banner_connection: String,
    banner_origin: String,
    banner_catalogs: Vec<String>,
    turns: Vec<TranscriptTurn>,
    scroll_y: usize,
    follow_bottom: bool,
    last_total_lines: usize,
    last_viewport_h: usize,
    flushed_banner: bool,
    flushed_turns: usize,
    flushed_running_prompt: bool,
    pub(crate) screen_clear_requested: bool,
}

impl Transcript {
    pub(crate) fn new(connection: String, origin: String, catalogs: Vec<String>) -> Self {
        Self {
            banner_connection: connection,
            banner_origin: origin,
            banner_catalogs: catalogs,
            turns: Vec::new(),
            scroll_y: 0,
            follow_bottom: true,
            last_total_lines: 0,
            last_viewport_h: 1,
            flushed_banner: false,
            flushed_turns: 0,
            flushed_running_prompt: false,
            screen_clear_requested: false,
        }
    }

    pub(crate) fn update_banner(&mut self, connection: String, catalogs: Vec<String>) {
        self.banner_connection = connection;
        self.banner_catalogs = catalogs;
    }

    pub(crate) fn clear(&mut self) {
        self.turns.clear();
        self.scroll_y = 0;
        self.follow_bottom = true;
        self.flushed_turns = 0;
        self.flushed_running_prompt = false;
        self.flushed_banner = true;
        self.screen_clear_requested = true;
    }

    pub(crate) fn push_running(&mut self, input: String) {
        self.turns.push(TranscriptTurn {
            input,
            body: TurnBody::Running,
        });
        self.trim();
        self.follow_bottom = true;
    }

    pub(crate) fn push_completed(&mut self, input: String, body: TurnBody) {
        self.turns.push(TranscriptTurn { input, body });
        self.trim();
        self.follow_bottom = true;
    }

    pub(crate) fn push_notice(&mut self, text: impl Into<String>) {
        self.turns.push(TranscriptTurn {
            input: String::new(),
            body: TurnBody::Message(text.into()),
        });
        self.trim();
        self.follow_bottom = true;
    }

    pub(crate) fn push_intermediate(&mut self, body: TurnBody) {
        if let Some(idx) = self
            .turns
            .iter()
            .position(|turn| matches!(turn.body, TurnBody::Running))
        {
            self.turns[idx].body = body;
            self.turns.insert(
                idx + 1,
                TranscriptTurn {
                    input: String::new(),
                    body: TurnBody::Running,
                },
            );
            self.trim();
            self.follow_bottom = true;
            return;
        }
        self.turns.push(TranscriptTurn {
            input: String::new(),
            body,
        });
        self.trim();
        self.follow_bottom = true;
    }

    pub(crate) fn finish_running(&mut self, body: TurnBody) {
        if let Some(running) = self
            .turns
            .iter_mut()
            .find(|turn| matches!(turn.body, TurnBody::Running))
        {
            running.body = body;
            self.follow_bottom = true;
            return;
        }
        self.turns.push(TranscriptTurn {
            input: String::new(),
            body,
        });
        self.trim();
        self.follow_bottom = true;
    }

    fn trim(&mut self) {
        if self.turns.len() > MAX_TURNS {
            let extra = self.turns.len() - MAX_TURNS;
            self.turns.drain(..extra);
            self.flushed_turns = self.flushed_turns.saturating_sub(extra);
        }
    }

    /// Drains newly committed banner/prompt/result lines that have not yet been written to
    /// the terminal's native scrollback (for inline viewport mode via `Terminal::insert_before`).
    pub(crate) fn take_pending_scrollback_lines(
        &mut self,
        width: usize,
        show_types: bool,
        theme: Theme,
    ) -> Vec<Line<'static>> {
        let mut lines: Vec<Line<'static>> = Vec::new();
        if !self.flushed_banner {
            self.flushed_banner = true;
            self.push_banner_lines(theme, &mut lines);
        }
        while self.flushed_turns < self.turns.len() {
            let turn = &self.turns[self.flushed_turns];
            if matches!(turn.body, TurnBody::Running) {
                if !self.flushed_running_prompt {
                    if !turn.input.is_empty() {
                        render_prompt_echo(&turn.input, width, theme, &mut lines);
                    }
                    self.flushed_running_prompt = true;
                }
                break;
            }
            if !self.flushed_running_prompt && !turn.input.is_empty() {
                render_prompt_echo(&turn.input, width, theme, &mut lines);
            }
            let is_latest = self.flushed_turns + 1 == self.turns.len();
            render_turn_body(&turn.body, width, show_types, is_latest, theme, &mut lines);
            lines.push(Line::raw(""));
            self.flushed_running_prompt = false;
            self.flushed_turns += 1;
        }
        lines
    }

    /// Builds the single self-erasing in-flight progress line shown inside the inline viewport
    /// while a query runs.
    pub(crate) fn running_progress_line(
        &self,
        live: &LiveTelemetry,
        width: usize,
        theme: Theme,
    ) -> Line<'static> {
        live.render_inline_line(width, theme)
    }

    fn push_banner_lines(&self, theme: Theme, lines: &mut Vec<Line<'static>>) {
        lines.push(Line::raw(""));
        let brand_style = if theme.is_mono() {
            Style::default().add_modifier(Modifier::BOLD)
        } else {
            Style::default()
                .fg(theme.brand_orange)
                .add_modifier(Modifier::BOLD)
        };
        lines.push(Line::from(vec![
            Span::styled("  ◆ ", brand_style),
            Span::styled(
                format!("GooseDB {}", env!("CARGO_PKG_VERSION")),
                Style::default().fg(theme.ink).add_modifier(Modifier::BOLD),
            ),
            Span::styled("   ", theme.muted_style()),
            Span::styled(
                self.banner_connection.clone(),
                Style::default().fg(theme.info),
            ),
            Span::styled(format!(" [{}]", self.banner_origin), theme.muted_style()),
            if self.banner_catalogs.is_empty() {
                Span::raw("")
            } else {
                Span::styled(
                    format!("  ·  catalogs: {}", self.banner_catalogs.join(", ")),
                    theme.secondary_style(),
                )
            },
        ]));
        lines.push(Line::from(Span::styled(
            "    SQL ends with `;` (single-line SHOW/DESCRIBE/SUMMARIZE/USE/SET run on Enter) · .help · Tab complete · ^X^E editor · ^O inspect.",
            theme.muted_style(),
        )));
        lines.push(Line::raw(""));
    }

    pub(crate) fn scroll_up(&mut self, lines: usize) {
        self.follow_bottom = false;
        self.scroll_y = self.scroll_y.saturating_sub(lines);
    }

    pub(crate) fn scroll_down(&mut self, lines: usize) {
        let max_scroll = self.last_total_lines.saturating_sub(self.last_viewport_h);
        self.scroll_y = (self.scroll_y + lines).min(max_scroll);
        if self.scroll_y >= max_scroll {
            self.follow_bottom = true;
        }
    }

    pub(crate) fn jump_bottom(&mut self) {
        self.follow_bottom = true;
        self.scroll_y = self.last_total_lines.saturating_sub(self.last_viewport_h);
    }

    pub(crate) fn render(
        &mut self,
        frame: &mut Frame<'_>,
        area: Rect,
        live: &LiveTelemetry,
        show_types: bool,
        theme: Theme,
    ) {
        if area.width == 0 || area.height == 0 {
            return;
        }
        let width = usize::from(area.width);
        let height = usize::from(area.height);
        let mut lines: Vec<Line<'static>> = Vec::new();

        // Compact, airy Studio header banner at the top of the transcript.
        self.push_banner_lines(theme, &mut lines);

        let last_idx = self.turns.len().saturating_sub(1);
        for (idx, turn) in self.turns.iter().enumerate() {
            let is_latest = idx == last_idx;
            if !turn.input.is_empty() {
                render_prompt_echo(&turn.input, width, theme, &mut lines);
            }
            match &turn.body {
                TurnBody::Running => lines.extend(live.render_inline_lines(width, theme)),
                body => render_turn_body(body, width, show_types, is_latest, theme, &mut lines),
            }
            lines.push(Line::raw(""));
        }

        self.last_total_lines = lines.len();
        self.last_viewport_h = height;
        let max_scroll = lines.len().saturating_sub(height);
        if self.follow_bottom {
            self.scroll_y = max_scroll;
        } else {
            self.scroll_y = self.scroll_y.min(max_scroll);
        }

        let visible: Vec<Line<'static>> =
            lines.into_iter().skip(self.scroll_y).take(height).collect();
        frame.render_widget(
            Paragraph::new(visible).style(Style::default().bg(theme.bg)),
            area,
        );

        // Subtle "scrolled up" indicator at bottom-right of transcript.
        if !self.follow_bottom && self.scroll_y < max_scroll && area.width >= 26 {
            let badge = " ↓ scrolled · PgDn/End ";
            let bw = badge.width() as u16;
            let pill = Rect::new(
                area.x + area.width.saturating_sub(bw + 1),
                area.y + area.height.saturating_sub(1),
                bw,
                1,
            );
            frame.render_widget(
                Paragraph::new(Span::styled(
                    badge,
                    Style::default()
                        .fg(theme.accent)
                        .bg(theme.surface)
                        .add_modifier(Modifier::BOLD),
                )),
                pill,
            );
        }
    }
}

fn render_turn_body(
    body: &TurnBody,
    width: usize,
    show_types: bool,
    is_latest: bool,
    theme: Theme,
    lines: &mut Vec<Line<'static>>,
) {
    match body {
        TurnBody::Running => {}
        TurnBody::Table(table) => {
            render_inline_table(table, width, show_types, is_latest, theme, lines);
        }
        TurnBody::Plan { wall_ms, text } => {
            let kind = render_plan_block(text, width, "  ", theme, lines);
            let mut footer = vec![
                Span::styled("  ✓ ", theme.fg(theme.ok)),
                Span::styled(
                    format!("{} · {wall_ms:.2} ms", kind.footer_label()),
                    theme.secondary_style(),
                ),
            ];
            if is_latest {
                footer.push(Span::styled("   ^O inspect", theme.muted_style()));
            }
            lines.push(Line::from(footer));
        }
        TurnBody::Message(msg) => {
            for raw in msg.lines() {
                lines.push(Line::from(Span::styled(
                    format!("    {}", truncate_ellipsis(raw, width.saturating_sub(5))),
                    Style::default().fg(theme.ink),
                )));
            }
        }
        TurnBody::Error(err) => {
            let style = theme.fg(theme.err);
            // Drop the gutter if it would leave less than one wide glyph.
            let (mut prefix, indent) = if width >= 8 {
                ("    ✕ ", "      ")
            } else {
                ("", "")
            };
            let available = width.saturating_sub(indent.len());
            for raw in err.lines() {
                let mut line = prefix.to_owned();
                prefix = indent;
                let mut used = 0;
                for glyph in Span::raw(raw).styled_graphemes(style) {
                    let w = usize::from(glyph.symbol.cell_width());
                    if used > 0 && used + w > available {
                        lines.push(Line::styled(line, style));
                        line = indent.to_owned();
                        used = 0;
                    }
                    line.push_str(glyph.symbol);
                    used += w;
                }
                lines.push(Line::styled(line, style));
            }
        }
        TurnBody::Cancelled => {
            lines.push(Line::from(Span::styled(
                "    ⊘ Query cancelled.",
                Style::default().fg(theme.warn),
            )));
        }
    }
}

fn render_prompt_echo(input: &str, width: usize, theme: Theme, out: &mut Vec<Line<'static>>) {
    let text_w = width.saturating_sub(5);
    let mut offset = 0usize;
    for (idx, raw_line) in input.lines().enumerate() {
        let prefix = if idx == 0 {
            Span::styled(
                "  ❯ ",
                Style::default()
                    .fg(theme.accent)
                    .add_modifier(Modifier::BOLD),
            )
        } else {
            Span::styled("  · ", theme.muted_style())
        };
        let mut spans = vec![prefix];
        spans.extend(highlight_sql_line(raw_line, offset, None, 0, text_w, theme));
        out.push(Line::from(spans));
        offset += raw_line.len() + 1;
    }
}
