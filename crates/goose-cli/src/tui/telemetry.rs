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

//! Real-time execution progress, resource utilization telemetry, plan viewer, and operator profile.

use std::collections::VecDeque;
use std::time::Duration;

use goose_control::ProfileNodeDto;
use goose_dataframe::ExecutionProgressSnapshot;
use goose_ir::display::TreePrefix;
use ratatui::Frame;
use ratatui::layout::Constraint;
use ratatui::layout::Direction;
use ratatui::layout::Layout;
use ratatui::layout::Rect;
use ratatui::style::Style;
use ratatui::text::Line;
use ratatui::text::Span;
use ratatui::widgets::Paragraph;
use ratatui::widgets::Sparkline;
use unicode_width::UnicodeWidthStr as _;

use crate::output::QueryOutput;
use crate::repl::progress::CpuWindow;
use crate::repl::progress::compact_rate;
use crate::repl::progress::format_elapsed_clock;
use crate::tui::theme::Theme;
use crate::tui::theme::truncate_ellipsis;

const SPARKLINE_SAMPLES: usize = 60;
const SPINNER: [&str; 10] = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];

#[derive(Clone, Copy, Default)]
struct ThroughputSample {
    elapsed: Duration,
    rows: u64,
    bytes: u64,
}

#[derive(Default)]
pub struct LiveTelemetry {
    pub(crate) active: bool,
    pub(crate) elapsed: Duration,
    snapshot: Option<ExecutionProgressSnapshot>,
    requested_workers: u64,
    cpu_window: CpuWindow,
    samples: VecDeque<ThroughputSample>,
    mb_s_history: VecDeque<u64>,
    last_mb_s: f64,
    last_rows_s: f64,
}

impl LiveTelemetry {
    pub(crate) fn start(&mut self) {
        *self = Self {
            active: true,
            ..Self::default()
        };
    }

    pub(crate) fn observe(
        &mut self,
        elapsed: Duration,
        snap: ExecutionProgressSnapshot,
        requested_workers: u64,
    ) {
        self.elapsed = elapsed;
        self.requested_workers = requested_workers;
        self.cpu_window.observe(elapsed, snap.cpu);
        let now = ThroughputSample {
            elapsed,
            rows: snap.rows_scanned,
            bytes: snap.bytes_scanned,
        };
        if self.samples.is_empty() {
            self.samples.push_back(ThroughputSample::default());
        }
        let cutoff = elapsed.saturating_sub(Duration::from_secs(1));
        while self.samples.get(1).is_some_and(|s| s.elapsed <= cutoff) {
            self.samples.pop_front();
        }
        self.samples.push_back(now);
        let first = self.samples[0];
        let dt = elapsed
            .saturating_sub(first.elapsed)
            .as_secs_f64()
            .max(0.05);
        self.last_mb_s = (now.bytes.saturating_sub(first.bytes) as f64) / (dt * 1e6);
        self.last_rows_s = (now.rows.saturating_sub(first.rows) as f64) / dt;
        if self.mb_s_history.len() == SPARKLINE_SAMPLES {
            self.mb_s_history.pop_front();
        }
        self.mb_s_history
            .push_back((self.last_mb_s * 10.0).round().max(0.0) as u64);
        self.snapshot = Some(snap);
    }

    pub(crate) fn stop(&mut self) {
        self.active = false;
    }

    pub(crate) fn elapsed_clock(&self) -> String {
        format_elapsed_clock(self.elapsed, true)
    }

    fn spinner(&self) -> &'static str {
        let tick = (self.elapsed.as_millis() / 100) as usize;
        SPINNER[tick % SPINNER.len()]
    }

    fn eta_label(&self, ratio: f64) -> Option<String> {
        let secs = self.elapsed.as_secs_f64();
        if secs < 1.5 || !(0.02..0.995).contains(&ratio) {
            return None;
        }
        let rem = (secs * (1.0 - ratio) / ratio).round() as u64;
        if rem == 0 {
            return None;
        }
        Some(if rem >= 60 {
            format!("eta {}m{:02}s", rem / 60, rem % 60)
        } else {
            format!("eta {rem}s")
        })
    }

    /// Renders a single self-erasing inline progress line shown above the prompt while running:
    /// spinner, elapsed time, compact bar, scan % / stage, live throughput / spill, and cancel
    /// hint.
    pub(crate) fn render_inline_line(&self, width: usize, theme: Theme) -> Line<'static> {
        let clock = self.elapsed_clock();
        let tick = (self.elapsed.as_millis() / 100) as usize;
        let bar_w = if width >= 100 {
            16
        } else if width >= 72 {
            12
        } else {
            8
        };

        let mut spans = vec![
            Span::styled(
                format!(" {} ", self.spinner()),
                theme.fg_bold(theme.brand_orange),
            ),
            Span::styled(format!("{clock} "), theme.fg_bold(theme.ink)),
        ];
        let mut used_w = 3 + clock.len() + 1 + bar_w;
        let cancel_hint = " · Ctrl+C to cancel";
        let budget = width.saturating_sub(cancel_hint.width());

        if let Some(p) = &self.snapshot {
            if p.phase == "queued" {
                spans.extend(pulsing_bar(bar_w, tick, theme));
                let phase = if self.requested_workers == 0 {
                    " queued…"
                } else {
                    " waiting for workers…"
                };
                let avail = budget.saturating_sub(used_w);
                if avail > 0 {
                    let text = truncate_ellipsis(phase, avail);
                    used_w += text.width();
                    spans.push(Span::styled(text, theme.fg(theme.warn)));
                }
            } else if let Some(total) = p.planned_scan_bytes.filter(|&n| n > 0)
                && p.completed_scan_bytes < total
            {
                let ratio = (p.completed_scan_bytes as f64 / total as f64).clamp(0.0, 0.99);
                let pct =
                    ((u128::from(p.completed_scan_bytes) * 100 / u128::from(total)).min(99)) as u32;
                spans.extend(determinate_bar(bar_w, ratio, theme));
                let pct_str = format!(" scan {pct:>2}%");
                used_w += pct_str.len();
                spans.push(Span::styled(pct_str, theme.fg_bold(theme.ink)));
                if let Some(eta) = self.eta_label(ratio)
                    && used_w + eta.len() < budget
                {
                    used_w += eta.len() + 1;
                    spans.push(Span::styled(format!(" {eta}"), theme.muted_style()));
                }
                let stage = format!(" · {}", format_stage_splits(p));
                if used_w + stage.width() <= budget {
                    used_w += stage.width();
                    spans.push(Span::styled(stage, theme.secondary_style()));
                }
            } else {
                spans.extend(pulsing_bar(bar_w, tick, theme));
                let stage = format!(" {}", format_stage_splits(p));
                let avail = budget.saturating_sub(used_w);
                if avail > 0 {
                    let text = truncate_ellipsis(&stage, avail);
                    used_w += text.width();
                    spans.push(Span::styled(text, theme.secondary_style()));
                }
            }

            if self.last_mb_s > 0.01 {
                let seg = format!(" · {:.1} MB/s", self.last_mb_s);
                if used_w + seg.width() <= budget {
                    used_w += seg.width();
                    spans.push(Span::styled(seg, theme.fg(theme.ok)));
                }
            }
            if p.spilled_bytes > 0 {
                let seg = format!(" · spill {}", crate::output::bytes(p.spilled_bytes));
                if used_w + seg.width() <= budget {
                    used_w += seg.width();
                    spans.push(Span::styled(seg, theme.fg_bold(theme.warn)));
                }
            }
        } else {
            spans.extend(pulsing_bar(bar_w, tick, theme));
            let text = " starting…";
            if used_w + text.len() <= budget {
                used_w += text.len();
                spans.push(Span::styled(text, theme.muted_style()));
            }
        }

        if used_w + cancel_hint.width() <= width {
            spans.push(Span::styled(cancel_hint, theme.muted_style()));
        }
        Line::from(spans)
    }

    /// Renders a compact 2-line instrument strip:
    /// - Line 1: spinner, elapsed time, determinate or pulsing progress bar, percentage/ETA,
    ///   stage/splits
    /// - Line 2: CPU Braille waveform + core load %, MB/s, rows/s, spill warning, cancel hint
    pub(crate) fn render_inline_lines(&self, width: usize, theme: Theme) -> Vec<Line<'static>> {
        let clock = self.elapsed_clock();
        let tick = (self.elapsed.as_millis() / 100) as usize;
        let bar_w = if width >= 96 {
            28
        } else if width >= 72 {
            20
        } else {
            12
        };

        let mut line1 = vec![
            Span::styled(
                format!("  {} ", self.spinner()),
                theme.fg_bold(theme.brand_orange),
            ),
            Span::styled(format!("{clock}  "), theme.fg_bold(theme.ink)),
        ];

        let mut used_w = 4 + clock.len() + 2 + bar_w + 2;
        if let Some(p) = &self.snapshot {
            if p.phase == "queued" {
                line1.extend(pulsing_bar(bar_w, tick, theme));
                let phase = if self.requested_workers == 0 {
                    "  queued…"
                } else {
                    "  waiting for worker slots…"
                };
                line1.push(Span::styled(
                    truncate_ellipsis(phase, width.saturating_sub(used_w)),
                    theme.fg(theme.warn),
                ));
            } else if let Some(total) = p.planned_scan_bytes.filter(|&n| n > 0)
                && p.completed_scan_bytes < total
            {
                let ratio = (p.completed_scan_bytes as f64 / total as f64).clamp(0.0, 0.99);
                let pct =
                    ((u128::from(p.completed_scan_bytes) * 100 / u128::from(total)).min(99)) as u32;
                line1.extend(determinate_bar(bar_w, ratio, theme));
                let pct_str = format!("  scan {pct:>2}%");
                used_w += pct_str.len();
                line1.push(Span::styled(pct_str, theme.fg_bold(theme.ink)));
                if let Some(eta) = self.eta_label(ratio)
                    && used_w + eta.len() + 2 <= width
                {
                    used_w += eta.len() + 2;
                    line1.push(Span::styled(format!("  {eta}"), theme.muted_style()));
                }
                let stage_info = format_stage_splits(p);
                if used_w + stage_info.width() + 4 <= width {
                    line1.push(Span::styled("  │  ", theme.rule_style(None)));
                    line1.push(Span::styled(stage_info, theme.secondary_style()));
                }
            } else {
                line1.extend(pulsing_bar(bar_w, tick, theme));
                let finishing = p
                    .planned_scan_bytes
                    .is_some_and(|n| n > 0 && p.completed_scan_bytes >= n);
                let mut status = if finishing {
                    format!("  finishing · {}", format_stage_splits(p))
                } else {
                    format!("  {}", format_stage_splits(p))
                };
                if p.bytes_scanned > 0 {
                    status.push_str(&format!(
                        " · read {}",
                        crate::output::bytes(p.bytes_scanned)
                    ));
                }
                line1.push(Span::styled(
                    truncate_ellipsis(&status, width.saturating_sub(used_w)),
                    theme.secondary_style(),
                ));
            }
        } else {
            line1.extend(pulsing_bar(bar_w, tick, theme));
            line1.push(Span::styled("  starting…", theme.muted_style()));
        }

        // Line 2: real-time resource utilization (CPU waveform + load %, MB/s, rows/s, spill).
        let indent = "           ";
        let mut line2 = vec![Span::raw(indent)];
        let mut w2 = indent.len();
        let mut has_metric = false;

        if let Some(p) = &self.snapshot {
            if let Some((used_cores, total_cores)) = self.cpu_window.latest_utilization() {
                let util_pct = ((used_cores / total_cores.max(1) as f64) * 100.0)
                    .round()
                    .clamp(0.0, 999.0) as u32;
                let cpu_color = if util_pct >= 85 {
                    theme.brand_orange
                } else if util_pct >= 50 {
                    theme.warn
                } else {
                    theme.ok
                };
                let dots = self.cpu_window.dots();
                let seg = if dots.trim().is_empty() {
                    format!("cpu {used_cores:.1}/{total_cores}c ({util_pct}%)")
                } else {
                    format!("cpu {dots} {used_cores:.1}/{total_cores}c ({util_pct}%)")
                };
                w2 += seg.width();
                line2.push(Span::styled(seg, theme.fg(cpu_color)));
                has_metric = true;
            } else if let Some(reading) = self.cpu_window.reading() {
                let seg = format!("cpu {reading}");
                w2 += seg.width();
                line2.push(Span::styled(seg, theme.fg(theme.accent)));
                has_metric = true;
            }

            if self.last_mb_s > 0.01 {
                let seg = format!("{:.1} MB/s", self.last_mb_s);
                push_metric(
                    &mut line2,
                    &mut w2,
                    &mut has_metric,
                    width,
                    &seg,
                    theme.fg(theme.ok),
                    theme,
                );
            }
            if self.last_rows_s >= 1.0 {
                let seg = format!("{} rows/s", compact_rate(self.last_rows_s));
                push_metric(
                    &mut line2,
                    &mut w2,
                    &mut has_metric,
                    width,
                    &seg,
                    theme.fg(theme.info),
                    theme,
                );
            }
            if p.spilled_bytes > 0 {
                let seg = format!("spill {}", crate::output::bytes(p.spilled_bytes));
                push_metric(
                    &mut line2,
                    &mut w2,
                    &mut has_metric,
                    width,
                    &seg,
                    theme.fg_bold(theme.warn),
                    theme,
                );
            } else if !has_metric && p.rows_scanned > 0 {
                let seg = format!("{} rows", compact_count(p.rows_scanned));
                push_metric(
                    &mut line2,
                    &mut w2,
                    &mut has_metric,
                    width,
                    &seg,
                    theme.secondary_style(),
                    theme,
                );
            }
        }

        let cancel_hint = if has_metric {
            "  ·  Ctrl+C to cancel"
        } else {
            "Ctrl+C to cancel"
        };
        if w2 + cancel_hint.width() <= width {
            line2.push(Span::styled(cancel_hint, theme.muted_style()));
        }

        vec![Line::from(line1), Line::from(line2)]
    }
}

fn push_metric(
    spans: &mut Vec<Span<'static>>,
    used_w: &mut usize,
    has_metric: &mut bool,
    max_w: usize,
    text: &str,
    style: Style,
    theme: Theme,
) {
    let sep = if *has_metric { "  ·  " } else { "" };
    if *used_w + sep.len() + text.width() > max_w {
        return;
    }
    if !sep.is_empty() {
        spans.push(Span::styled(sep, theme.muted_style()));
        *used_w += sep.len();
    }
    spans.push(Span::styled(text.to_owned(), style));
    *used_w += text.width();
    *has_metric = true;
}

fn determinate_bar(width: usize, ratio: f64, theme: Theme) -> Vec<Span<'static>> {
    let exact = ratio.clamp(0.0, 1.0) * width as f64;
    let full = (exact.floor() as usize).min(width);
    let has_half = full < width && (exact - full as f64) >= 0.5;
    let empty = width.saturating_sub(full + usize::from(has_half));
    let mut spans = Vec::with_capacity(3);
    if full > 0 {
        spans.push(Span::styled("━".repeat(full), theme.fg(theme.brand_orange)));
    }
    if has_half {
        spans.push(Span::styled("╸", theme.fg(theme.brand_orange)));
    }
    if empty > 0 {
        spans.push(Span::styled("─".repeat(empty), theme.rule_style(None)));
    }
    spans
}

fn pulsing_bar(width: usize, tick: usize, theme: Theme) -> Vec<Span<'static>> {
    let pulse_w = (width / 4).clamp(3, 6).min(width);
    let travel = width.saturating_sub(pulse_w);
    let pos = if travel == 0 {
        0
    } else {
        let cycle = travel * 2;
        let phase = tick % cycle;
        if phase <= travel {
            phase
        } else {
            cycle - phase
        }
    };
    let right = width.saturating_sub(pos + pulse_w);
    vec![
        Span::styled("─".repeat(pos), theme.rule_style(None)),
        Span::styled("━".repeat(pulse_w), theme.fg(theme.brand_orange)),
        Span::styled("─".repeat(right), theme.rule_style(None)),
    ]
}

fn format_stage_splits(p: &ExecutionProgressSnapshot) -> String {
    if p.splits_total > 0 {
        format!(
            "stage {} · {}/{} splits",
            p.current_stage, p.splits_done, p.splits_total
        )
    } else {
        format!("stage {}", p.current_stage)
    }
}

#[derive(Default)]
pub struct ProfileView {
    summary: String,
    sink_summary: Option<String>,
    root: Option<ProfileNodeDto>,
    total_ms: f64,
    pub(crate) scroll: usize,
    last_row_count: usize,
}

impl ProfileView {
    fn clear(&mut self) {
        self.summary.clear();
        self.sink_summary = None;
        self.root = None;
        self.total_ms = 0.0;
        self.scroll = 0;
        self.last_row_count = 0;
    }

    pub(crate) fn load(&mut self, output: &QueryOutput) {
        self.clear();
        let pruned_files = if output.file_counts_incomplete {
            "unknown".to_owned()
        } else {
            output.pruned_files.to_string()
        };
        let io_part = output
            .io_bytes
            .filter(|&n| n > 0)
            .map(|n| format!("  io={}", crate::output::bytes(n)))
            .unwrap_or_default();
        self.summary = format!(
            "routing={:?}  wall={:.2} ms  rows={}  decoded={}{io_part}  pruned_rgs={}  pruned_files={pruned_files}",
            output.routing_mode,
            output.wall_ms,
            output.total_rows,
            crate::output::bytes(output.bytes_scanned),
            output.pruned_row_groups
        );
        self.sink_summary = output.sink_summary.as_ref().map(|sink| {
            format!(
                "ETL Sink: format={:?}  mode={:?}  rows={}  files={}  bytes={}",
                sink.format,
                sink.write_mode,
                sink.rows_written,
                sink.files_written,
                crate::output::bytes(sink.bytes_written)
            )
        });
        if let Some(root) = &output.profile {
            self.total_ms = total_operator_ms(root).max(output.wall_ms).max(0.001);
            self.last_row_count = count_nodes(root);
            self.root = Some(root.clone());
        }
    }

    pub(crate) fn scroll_up(&mut self, n: usize) {
        self.scroll = self.scroll.saturating_sub(n);
    }

    pub(crate) fn scroll_down(&mut self, n: usize) {
        let max = self.last_row_count.saturating_sub(1);
        self.scroll = (self.scroll + n).min(max);
    }

    pub(crate) fn render(
        &self,
        frame: &mut Frame<'_>,
        area: Rect,
        live: &LiveTelemetry,
        theme: Theme,
    ) {
        if area.width == 0 || area.height == 0 {
            return;
        }
        if live.active {
            let chunks = Layout::default()
                .direction(Direction::Vertical)
                .constraints([
                    Constraint::Length(3),
                    Constraint::Length(1),
                    Constraint::Min(1),
                ])
                .split(area);
            let mut strip = vec![Line::raw("")];
            strip.extend(live.render_inline_lines(usize::from(chunks[0].width), theme));
            frame.render_widget(
                Paragraph::new(strip).style(Style::default().bg(theme.bg)),
                chunks[0],
            );
            if !live.mb_s_history.is_empty() && chunks[2].height >= 2 {
                frame.render_widget(
                    Paragraph::new(Line::from(Span::styled(
                        "  Scan Throughput Waveform (MB/s)",
                        theme.muted_style(),
                    )))
                    .style(Style::default().bg(theme.bg)),
                    chunks[1],
                );
                let data: Vec<u64> = live.mb_s_history.iter().copied().collect();
                let spark = Sparkline::default()
                    .data(&data)
                    .style(theme.fg(theme.ok).bg(theme.bg));
                frame.render_widget(spark, chunks[2]);
            }
            return;
        }
        if self.summary.is_empty() && self.root.is_none() {
            frame.render_widget(
                Paragraph::new(Line::from(Span::styled(
                    "  No execution profile yet. Run a query to inspect operator timings and I/O.",
                    theme.muted_style(),
                )))
                .style(Style::default().bg(theme.bg)),
                area,
            );
            return;
        }

        let mut lines = vec![Line::from(vec![
            Span::styled(" SUMMARY  ", theme.fg_bold(theme.accent)),
            Span::styled(self.summary.clone(), theme.fg(theme.ink)),
        ])];
        if let Some(sink) = &self.sink_summary {
            lines.push(Line::from(vec![
                Span::styled(" COMMIT   ", theme.fg_bold(theme.ok)),
                Span::styled(sink.clone(), theme.secondary_style()),
            ]));
        }
        lines.push(Line::from(Span::styled(
            "─".repeat(usize::from(area.width)),
            theme.rule_style(None),
        )));

        if let Some(root) = &self.root {
            let mut tree = Vec::new();
            render_profile_tree(
                root,
                self.total_ms,
                " ",
                usize::from(area.width),
                theme,
                &mut tree,
            );
            lines.extend(tree.into_iter().skip(self.scroll));
        } else {
            lines.push(Line::from(Span::styled(
                "  (No operator breakdown recorded for this statement)",
                theme.muted_style(),
            )));
        }
        frame.render_widget(
            Paragraph::new(lines).style(Style::default().bg(theme.bg)),
            area,
        );
    }
}

/// Shared white-box operator profile tree renderer used by both inline turns and the Profile tab.
pub(crate) fn render_profile_tree(
    root: &ProfileNodeDto,
    total_ms: f64,
    indent: &str,
    width: usize,
    theme: Theme,
    out: &mut Vec<Line<'static>>,
) {
    render_profile_node(
        root,
        TreePrefix::default(),
        total_ms,
        indent,
        width,
        theme,
        out,
    );
}

pub(crate) fn total_operator_ms(node: &ProfileNodeDto) -> f64 {
    node.metrics.wall_time_ms + node.children.iter().map(total_operator_ms).sum::<f64>()
}

fn count_nodes(node: &ProfileNodeDto) -> usize {
    1 + node.children.iter().map(count_nodes).sum::<usize>()
}

fn render_profile_node(
    node: &ProfileNodeDto,
    pad: TreePrefix,
    total_ms: f64,
    indent: &str,
    width: usize,
    theme: Theme,
    out: &mut Vec<Line<'static>>,
) {
    let m = &node.metrics;
    let pct = (m.wall_time_ms / total_ms * 100.0).clamp(0.0, 100.0);
    let bar_w = if width >= 100 { 12 } else { 8 };
    let filled = ((pct / 100.0) * bar_w as f64).round() as usize;
    let filled = filled.min(bar_w);
    let op_w = width
        .saturating_sub(indent.len() + bar_w + 42)
        .clamp(16, 40);
    let label = truncate_ellipsis(&format!("{pad}{}", node.operator), op_w);
    let label_pad = " ".repeat(op_w.saturating_sub(label.width()));
    let bar_color = if pct >= 45.0 {
        theme.brand_orange
    } else if pct >= 20.0 {
        theme.warn
    } else {
        theme.ok
    };
    let mut extras = format!(
        " {:>7.2}ms  {}→{}",
        m.wall_time_ms,
        compact_count(m.rows_in),
        compact_count(m.rows_out)
    );
    if m.bytes_scanned > 0 {
        extras.push_str(&format!("  {}", crate::output::bytes(m.bytes_scanned)));
    }
    if m.pruned_row_groups > 0 {
        extras.push_str(&format!("  pruned:{}", m.pruned_row_groups));
    }
    out.push(Line::from(vec![
        Span::styled(format!("{indent}{label}{label_pad} "), theme.fg(theme.ink)),
        Span::styled("█".repeat(filled), theme.fg(bar_color)),
        Span::styled("░".repeat(bar_w - filled), theme.muted_style()),
        Span::styled(format!(" {:>5.1}%", pct), theme.fg_bold(bar_color)),
        Span::styled(extras, theme.secondary_style()),
    ]));
    for (i, child) in node.children.iter().enumerate() {
        render_profile_node(
            child,
            pad.child(i + 1 == node.children.len()),
            total_ms,
            indent,
            width,
            theme,
            out,
        );
    }
}

fn compact_count(n: u64) -> String {
    if n >= 1_000_000_000 {
        format!("{:.1}B", n as f64 / 1e9)
    } else if n >= 1_000_000 {
        format!("{:.1}M", n as f64 / 1e6)
    } else if n >= 1_000 {
        format!("{:.1}k", n as f64 / 1e3)
    } else {
        n.to_string()
    }
}
