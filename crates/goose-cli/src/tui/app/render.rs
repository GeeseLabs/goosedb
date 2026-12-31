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

//! Inline viewport, fullscreen fallback, composer prompt, and minimal status hint rendering.

use ratatui::Frame;
use ratatui::layout::Constraint;
use ratatui::layout::Direction;
use ratatui::layout::Layout;
use ratatui::layout::Rect;
use ratatui::style::Style;
use ratatui::text::Line;
use ratatui::text::Span;
use ratatui::widgets::Block;
use ratatui::widgets::Paragraph;
use unicode_width::UnicodeWidthStr as _;

use crate::tui::app::Modal;
use crate::tui::app::StatusKind;
use crate::tui::app::WorkbenchApp;
use crate::tui::editor::ComposerRenderCtx;
use crate::tui::editor::format_prompt;
use crate::tui::modals;
use crate::tui::theme::Theme;
use crate::tui::theme::truncate_ellipsis;

impl WorkbenchApp {
    /// Computes the exact number of rows needed for the bottom inline viewport (active overlay,
    /// optional single-line live progress, optional completion drawer, composer, and status hint).
    pub fn inline_viewport_height(&self, max_height: u16) -> u16 {
        if let Some(modal) = &self.modal {
            let h = match modal {
                Modal::Inspector { .. } | Modal::CellInspector { .. } => {
                    ((max_height * 3) / 5).clamp(12, 22)
                }
                Modal::Help => 20,
                Modal::HistorySearch { .. } => 14,
            };
            return h.min(max_height).max(4);
        }
        let running_h: u16 = u16::from(self.is_running());
        let popup_h: u16 = self
            .editor
            .completion
            .as_ref()
            .filter(|p| !p.items.is_empty())
            .map_or(0, |p| (p.items.len().min(8) + 2) as u16);
        let composer_h = self.editor.desired_height();
        let total = running_h
            .saturating_add(popup_h)
            .saturating_add(composer_h)
            .saturating_add(1);
        total.clamp(2, max_height.max(2))
    }

    /// Drains newly committed banner/prompt/result lines for `Terminal::insert_before`.
    pub fn take_pending_scrollback(&mut self, width: u16) -> Vec<Line<'static>> {
        let theme = self.inline_theme();
        self.transcript.take_pending_scrollback_lines(
            usize::from(width),
            self.session.settings.render.show_types,
            theme,
        )
    }

    /// Renders the bottom inline viewport (active overlay, or optional single-line live progress +
    /// completion menu + borderless composer + single-line minimal status hint) while keeping
    /// native terminal scrollback intact.
    pub fn render_inline(&mut self, frame: &mut Frame<'_>) {
        let area = frame.area();
        if area.width == 0 || area.height == 0 {
            return;
        }
        if let Some(modal) = self.modal.clone() {
            let theme = self.theme();
            modals::render_modal_in(self, frame, area, &modal, theme);
            return;
        }
        let theme = self.inline_theme();
        frame.render_widget(Block::default().style(theme.base()), area);

        let running_h: u16 = u16::from(self.is_running());
        let popup_h: u16 = self
            .editor
            .completion
            .as_ref()
            .filter(|p| !p.items.is_empty())
            .map_or(0, |p| (p.items.len().min(8) + 2) as u16);
        let fixed_chrome = running_h.saturating_add(1);
        let avail_for_popup_and_composer = area.height.saturating_sub(fixed_chrome);
        let composer_h = self
            .editor
            .desired_height()
            .min(avail_for_popup_and_composer.max(1));
        let eff_popup_h = popup_h.min(avail_for_popup_and_composer.saturating_sub(composer_h));

        let rows = Layout::default()
            .direction(Direction::Vertical)
            .constraints([
                Constraint::Length(running_h),
                Constraint::Length(eff_popup_h),
                Constraint::Length(composer_h),
                Constraint::Length(1),
            ])
            .split(area);

        if running_h > 0 && rows[0].height > 0 {
            let line = self.transcript.running_progress_line(
                &self.live,
                usize::from(rows[0].width),
                theme,
            );
            frame.render_widget(
                Paragraph::new(line).style(Style::default().bg(theme.bg)),
                rows[0],
            );
        }

        if let Some((cx, cy)) =
            self.render_composer_and_status(frame, rows[2], rows[3], true, theme)
        {
            frame.set_cursor_position((cx, cy));
        }
    }

    fn render_composer_and_status(
        &mut self,
        frame: &mut Frame<'_>,
        composer_area: Rect,
        status_area: Rect,
        focused: bool,
        theme: Theme,
    ) -> Option<(u16, u16)> {
        let ghost = self
            .editor
            .ghost_hint(&self.history, self.session.settings.editor.hints);
        let prompt = format_prompt(&self.connection_label);
        let cursor = self.editor.render_composer(
            frame,
            composer_area,
            theme,
            ComposerRenderCtx {
                prompt: &prompt,
                focused,
                running: self.is_running(),
                ghost_hint: ghost.as_deref(),
            },
        );
        self.render_status_bar(frame, status_area, theme);
        cursor
    }

    pub fn render(&mut self, frame: &mut Frame<'_>) {
        let theme = self.theme();
        let area = frame.area();
        frame.render_widget(Block::default().style(theme.base()), area);

        let composer_h = self
            .editor
            .desired_height()
            .min(area.height.saturating_sub(3).max(1));
        let rows = Layout::default()
            .direction(Direction::Vertical)
            .constraints([
                Constraint::Min(2),
                Constraint::Length(composer_h),
                Constraint::Length(1),
            ])
            .split(area);

        self.transcript.render(
            frame,
            rows[0],
            &self.live,
            self.session.settings.render.show_types,
            theme,
        );

        let cursor =
            self.render_composer_and_status(frame, rows[1], rows[2], self.modal.is_none(), theme);

        if let Some(modal) = self.modal.clone() {
            modals::render_modal(self, frame, &modal, theme);
        } else if let Some((cx, cy)) = cursor {
            frame.set_cursor_position((cx, cy));
        }
    }

    fn render_status_bar(&self, frame: &mut Frame<'_>, area: Rect, theme: Theme) {
        let (dot, badge_text, badge_color) = match self.status {
            StatusKind::Ready => ("●", self.status_detail.clone(), theme.ok),
            StatusKind::Running => (
                "◉",
                format!("Running {}", self.live.elapsed_clock()),
                theme.brand_orange,
            ),
            StatusKind::Error => ("✕", "Error".to_owned(), theme.err),
            StatusKind::Cancelled => ("⊘", "Cancelled".to_owned(), theme.warn),
        };

        let left_conn = format!(" {} ", self.connection_label);
        let status_part = format!("{dot} {badge_text} ");
        let right_hints = if self.is_running() {
            " ^C Cancel · ^O Profile · ^Q Quit "
        } else {
            " Tab Complete · ^O Inspect · ^R History · ^X^E Editor · F1 Help "
        };

        let left_fixed = left_conn.width();
        let avail_status = usize::from(area.width)
            .saturating_sub(left_fixed)
            .saturating_sub(right_hints.width());
        let clipped_status = truncate_ellipsis(&status_part, avail_status);
        let pad = usize::from(area.width)
            .saturating_sub(left_fixed)
            .saturating_sub(clipped_status.width())
            .saturating_sub(right_hints.width());

        let line = Line::from(vec![
            Span::styled(left_conn, theme.muted_style()),
            Span::styled(clipped_status, theme.fg(badge_color)),
            Span::raw(" ".repeat(pad)),
            Span::styled(right_hints, theme.muted_style()),
        ]);
        frame.render_widget(
            Paragraph::new(line).style(Style::default().bg(theme.bg)),
            area,
        );
    }
}
