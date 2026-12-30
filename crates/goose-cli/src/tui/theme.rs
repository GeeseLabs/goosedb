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

//! Visual theme tokens for the terminal workbench.

use ratatui::style::Color;
use ratatui::style::Modifier;
use ratatui::style::Style;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum ThemeKind {
    #[default]
    StudioDark,
    PaperLight,
    Mono,
}

impl ThemeKind {
    pub(crate) fn next(self, color_enabled: bool) -> Self {
        if !color_enabled {
            return Self::Mono;
        }
        match self {
            Self::StudioDark => Self::PaperLight,
            Self::PaperLight => Self::StudioDark,
            Self::Mono => Self::StudioDark,
        }
    }

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::StudioDark => "studio-dark",
            Self::PaperLight => "paper-light",
            Self::Mono => "mono",
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Theme {
    pub kind: ThemeKind,
    pub bg: Color,
    pub rail_bg: Color,
    pub surface: Color,
    pub recess: Color,
    pub selection_bg: Color,
    pub row_alt_bg: Color,
    pub ink: Color,
    pub ink_secondary: Color,
    pub ink_muted: Color,
    pub border: Color,
    pub border_focus: Color,
    pub brand_orange: Color,
    pub accent: Color,
    pub ok: Color,
    pub warn: Color,
    pub err: Color,
    pub info: Color,
    pub purple: Color,
    pub syn_kw: Color,
    pub syn_fn: Color,
    pub syn_str: Color,
    pub syn_num: Color,
    pub syn_op: Color,
    pub syn_com: Color,
}

impl Theme {
    pub(crate) fn from_kind(kind: ThemeKind) -> Self {
        match kind {
            ThemeKind::StudioDark => Self::studio_dark(),
            ThemeKind::PaperLight => Self::paper_light(),
            ThemeKind::Mono => Self::mono(),
        }
    }

    /// Keeps foreground and highlight tokens while letting the terminal's native background
    /// show through for inline scrollback rendering.
    pub(crate) fn with_transparent_bg(mut self) -> Self {
        if !self.is_mono() {
            self.bg = Color::Reset;
            self.recess = Color::Reset;
            self.row_alt_bg = Color::Reset;
        }
        self
    }

    pub fn studio_dark() -> Self {
        Self {
            kind: ThemeKind::StudioDark,
            bg: Color::Rgb(14, 15, 18),
            rail_bg: Color::Rgb(17, 19, 23),
            surface: Color::Rgb(26, 29, 35),
            recess: Color::Rgb(9, 10, 12),
            selection_bg: Color::Rgb(36, 42, 54),
            row_alt_bg: Color::Rgb(18, 20, 25),
            ink: Color::Rgb(240, 239, 234),
            ink_secondary: Color::Rgb(162, 166, 176),
            ink_muted: Color::Rgb(115, 120, 133),
            border: Color::Rgb(35, 39, 48),
            border_focus: Color::Rgb(226, 98, 52),
            brand_orange: Color::Rgb(255, 92, 0),
            accent: Color::Rgb(226, 98, 52),
            ok: Color::Rgb(73, 168, 156),
            warn: Color::Rgb(217, 155, 56),
            err: Color::Rgb(232, 100, 117),
            info: Color::Rgb(110, 149, 199),
            purple: Color::Rgb(171, 134, 188),
            syn_kw: Color::Rgb(236, 123, 82),
            syn_fn: Color::Rgb(217, 155, 56),
            syn_str: Color::Rgb(73, 168, 156),
            syn_num: Color::Rgb(233, 185, 99),
            syn_op: Color::Rgb(171, 134, 188),
            syn_com: Color::Rgb(104, 109, 120),
        }
    }

    pub(crate) fn paper_light() -> Self {
        Self {
            kind: ThemeKind::PaperLight,
            bg: Color::Rgb(250, 249, 246),
            rail_bg: Color::Rgb(243, 241, 235),
            surface: Color::Rgb(255, 255, 255),
            recess: Color::Rgb(255, 255, 255),
            selection_bg: Color::Rgb(234, 231, 223),
            row_alt_bg: Color::Rgb(246, 244, 239),
            ink: Color::Rgb(20, 20, 19),
            ink_secondary: Color::Rgb(80, 77, 71),
            ink_muted: Color::Rgb(122, 117, 109),
            border: Color::Rgb(216, 211, 200),
            border_focus: Color::Rgb(217, 83, 38),
            brand_orange: Color::Rgb(255, 92, 0),
            accent: Color::Rgb(217, 83, 38),
            ok: Color::Rgb(46, 125, 119),
            warn: Color::Rgb(185, 126, 31),
            err: Color::Rgb(184, 41, 61),
            info: Color::Rgb(42, 110, 148),
            purple: Color::Rgb(127, 92, 142),
            syn_kw: Color::Rgb(190, 66, 25),
            syn_fn: Color::Rgb(154, 102, 20),
            syn_str: Color::Rgb(46, 125, 119),
            syn_num: Color::Rgb(185, 126, 31),
            syn_op: Color::Rgb(127, 92, 142),
            syn_com: Color::Rgb(142, 137, 127),
        }
    }

    pub fn mono() -> Self {
        Self {
            kind: ThemeKind::Mono,
            bg: Color::Reset,
            rail_bg: Color::Reset,
            surface: Color::Reset,
            recess: Color::Reset,
            selection_bg: Color::Reset,
            row_alt_bg: Color::Reset,
            ink: Color::Reset,
            ink_secondary: Color::Reset,
            ink_muted: Color::Reset,
            border: Color::Reset,
            border_focus: Color::Reset,
            brand_orange: Color::Reset,
            accent: Color::Reset,
            ok: Color::Reset,
            warn: Color::Reset,
            err: Color::Reset,
            info: Color::Reset,
            purple: Color::Reset,
            syn_kw: Color::Reset,
            syn_fn: Color::Reset,
            syn_str: Color::Reset,
            syn_num: Color::Reset,
            syn_op: Color::Reset,
            syn_com: Color::Reset,
        }
    }

    pub(crate) fn is_mono(self) -> bool {
        self.kind == ThemeKind::Mono
    }

    pub(crate) fn base(self) -> Style {
        Style::default().fg(self.ink).bg(self.bg)
    }

    pub(crate) fn border_style(self, focused: bool) -> Style {
        if self.is_mono() {
            if focused {
                Style::default().add_modifier(Modifier::BOLD)
            } else {
                Style::default().add_modifier(Modifier::DIM)
            }
        } else if focused {
            Style::default().fg(self.border_focus)
        } else {
            Style::default().fg(self.border)
        }
    }

    pub(crate) fn title_style(self, focused: bool) -> Style {
        if self.is_mono() {
            if focused {
                Style::default().add_modifier(Modifier::BOLD | Modifier::REVERSED)
            } else {
                Style::default()
            }
        } else if focused {
            Style::default().fg(self.ink).add_modifier(Modifier::BOLD)
        } else {
            Style::default().fg(self.ink_secondary)
        }
    }

    pub(crate) fn selected_style(self) -> Style {
        if self.is_mono() {
            Style::default().add_modifier(Modifier::REVERSED)
        } else {
            Style::default().fg(self.ink).bg(self.selection_bg)
        }
    }

    pub(crate) fn active_cell_style(self) -> Style {
        if self.is_mono() {
            Style::default().add_modifier(Modifier::REVERSED | Modifier::BOLD)
        } else {
            Style::default()
                .fg(Color::Rgb(255, 255, 255))
                .bg(self.accent)
                .add_modifier(Modifier::BOLD)
        }
    }

    pub(crate) fn muted_style(self) -> Style {
        if self.is_mono() {
            Style::default().add_modifier(Modifier::DIM)
        } else {
            Style::default().fg(self.ink_muted)
        }
    }

    pub(crate) fn secondary_style(self) -> Style {
        if self.is_mono() {
            Style::default()
        } else {
            Style::default().fg(self.ink_secondary)
        }
    }

    pub(crate) fn footer_key_style(self) -> Style {
        self.fg_bold(self.accent)
    }

    pub(crate) fn fg(self, color: Color) -> Style {
        if self.is_mono() {
            Style::default()
        } else {
            Style::default().fg(color)
        }
    }

    pub(crate) fn fg_bold(self, color: Color) -> Style {
        if self.is_mono() {
            Style::default().add_modifier(Modifier::BOLD)
        } else {
            Style::default().fg(color).add_modifier(Modifier::BOLD)
        }
    }

    pub(crate) fn rule_style(self, highlight: Option<Color>) -> Style {
        if self.is_mono() {
            Style::default().add_modifier(Modifier::DIM)
        } else {
            Style::default().fg(highlight.unwrap_or(self.border))
        }
    }
}

/// Clips `text` to at most `max_width` display columns, appending `…` when truncated.
pub(crate) fn truncate_ellipsis(text: &str, max_width: usize) -> String {
    use unicode_width::UnicodeWidthChar as _;
    use unicode_width::UnicodeWidthStr as _;

    if max_width == 0 {
        return String::new();
    }
    if text.width() <= max_width {
        return text.to_owned();
    }
    if max_width == 1 {
        return "…".to_owned();
    }
    let mut out = String::new();
    let mut width = 0usize;
    let target = max_width - 1;
    for ch in text.chars() {
        let w = ch.width().unwrap_or(0);
        if width + w > target {
            break;
        }
        out.push(ch);
        width += w;
    }
    out.push('…');
    out
}

/// Results from a single bounded startup probe of the connected terminal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TerminalProbe {
    pub theme: ThemeKind,
    pub supports_cursor_position: bool,
    pub cursor_position: Option<(u16, u16)>,
}

/// Probes the connected terminal (in raw mode) for both its background luminance (OSC 11,
/// with `COLORFGBG` fallback) and DSR cursor-position reporting (`\x1b[6n`) in one round-trip.
pub(crate) fn probe_terminal(ctx: &goose_ir::GlobalContext, color_enabled: bool) -> TerminalProbe {
    let (osc_theme, supports_cursor_position, cursor_position) =
        query_terminal_capabilities(ctx, color_enabled);
    let theme = if !color_enabled {
        ThemeKind::Mono
    } else if let Some(kind) = osc_theme {
        kind
    } else if let Some(raw) = ctx.env_var("COLORFGBG")
        && let Some(kind) = parse_colorfgbg(&raw)
    {
        kind
    } else {
        ThemeKind::StudioDark
    };
    TerminalProbe {
        theme,
        supports_cursor_position,
        cursor_position,
    }
}

/// Parses the first CSI DSR cursor-position reply (`\x1b[<row>;<col>R`) into 0-based `(col, row)`.
#[cfg(any(unix, feature = "test-utils"))]
pub(crate) fn parse_dsr_cursor_reply(raw: &[u8]) -> Option<(u16, u16)> {
    let mut i = 0;
    while i + 4 < raw.len() {
        if raw[i] == 0x1b && raw[i + 1] == b'[' {
            let mut j = i + 2;
            let row_start = j;
            while j < raw.len() && raw[j].is_ascii_digit() {
                j += 1;
            }
            if j > row_start && j < raw.len() && raw[j] == b';' {
                let row_slice = &raw[row_start..j];
                j += 1;
                let col_start = j;
                while j < raw.len() && raw[j].is_ascii_digit() {
                    j += 1;
                }
                if j > col_start && j < raw.len() && raw[j] == b'R' {
                    let col_slice = &raw[col_start..j];
                    let row = std::str::from_utf8(row_slice).ok()?.parse::<u16>().ok()?;
                    let col = std::str::from_utf8(col_slice).ok()?.parse::<u16>().ok()?;
                    return Some((col.saturating_sub(1), row.saturating_sub(1)));
                }
            }
        }
        i += 1;
    }
    None
}

/// Returns true when `raw` contains a valid CSI DSR cursor-position reply (`\x1b[<row>;<col>R`).
#[cfg(feature = "test-utils")]
pub fn has_dsr_cursor_reply(raw: &[u8]) -> bool {
    parse_dsr_cursor_reply(raw).is_some()
}

/// Parses an OSC 11 background color reply (`\x1b]11;rgb:RRRR/GGGG/BBBB(\x07|\x1b\\)`).
#[cfg(any(unix, feature = "test-utils"))]
pub fn parse_osc11_response(raw: &[u8]) -> Option<ThemeKind> {
    let text = std::str::from_utf8(raw).ok()?;
    let lower = text.to_ascii_lowercase();
    let idx = lower.find("]11;rgb:")?;
    let rest = &lower[idx + "]11;rgb:".len()..];
    let body = rest.split(['\x07', '\x1b']).next().unwrap_or(rest).trim();
    let mut parts = body.split('/');
    let r = parse_hex_channel(parts.next()?)?;
    let g = parse_hex_channel(parts.next()?)?;
    let b = parse_hex_channel(parts.next()?)?;
    if parts.next().is_some() {
        return None;
    }
    let luma = 0.2126 * r + 0.7152 * g + 0.0722 * b;
    Some(if luma >= 0.5 {
        ThemeKind::PaperLight
    } else {
        ThemeKind::StudioDark
    })
}

#[cfg(any(unix, feature = "test-utils"))]
fn parse_hex_channel(hex: &str) -> Option<f64> {
    if hex.is_empty() || hex.len() > 4 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let val = u32::from_str_radix(hex, 16).ok()?;
    let max = (1u32 << (hex.len() * 4)) - 1;
    Some(f64::from(val) / f64::from(max))
}

/// Parses a `COLORFGBG` environment variable (e.g. `0;15` or `15;default;0`) into a theme.
pub fn parse_colorfgbg(value: &str) -> Option<ThemeKind> {
    let bg = value.rsplit(';').next()?.trim().parse::<u16>().ok()?;
    match bg {
        7 | 15 => Some(ThemeKind::PaperLight),
        0..=6 | 8..=14 => Some(ThemeKind::StudioDark),
        _ => None,
    }
}

#[cfg(unix)]
fn query_terminal_capabilities(
    ctx: &goose_ir::GlobalContext,
    color_enabled: bool,
) -> (Option<ThemeKind>, bool, Option<(u16, u16)>) {
    use std::io::IsTerminal;
    use std::io::Write;

    if !std::io::stdin().is_terminal() || !std::io::stdout().is_terminal() {
        return (None, false, None);
    }

    // Never swallow already-queued user input (e.g. type-ahead or scripted PTY input).
    let mut initial = libc::pollfd {
        fd: libc::STDIN_FILENO,
        events: libc::POLLIN,
        revents: 0,
    };
    // SAFETY: `initial` is a valid stack-allocated `pollfd` for one descriptor.
    let pending = unsafe { libc::poll(&mut initial, 1, 0) };
    if pending != 0 {
        return (None, false, None);
    }

    let mut stdout = std::io::stdout();
    let probe: &[u8] = if color_enabled {
        b"\x1b]11;?\x07\x1b[6n"
    } else {
        b"\x1b[6n"
    };
    if stdout.write_all(probe).is_err() || stdout.flush().is_err() {
        return (None, false, None);
    }

    const TIMEOUT_NS: u64 = 60_000_000;
    let deadline = ctx.monotonic_ns().saturating_add(TIMEOUT_NS);
    let mut buf = Vec::with_capacity(64);
    let mut chunk = [0u8; 64];

    while buf.len() < 160 {
        let now = ctx.monotonic_ns();
        if now >= deadline {
            break;
        }
        let rem_ms = ((deadline - now) / 1_000_000).clamp(1, 60) as libc::c_int;
        let mut pfd = libc::pollfd {
            fd: libc::STDIN_FILENO,
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: `pfd` points to a single initialized `pollfd`.
        let ready = unsafe { libc::poll(&mut pfd, 1, rem_ms) };
        if ready <= 0 || (pfd.revents & libc::POLLIN) == 0 {
            break;
        }
        let space = (160 - buf.len()).min(chunk.len());
        // SAFETY: `chunk` is a valid writable buffer of at least `space` bytes.
        let n = unsafe { libc::read(libc::STDIN_FILENO, chunk.as_mut_ptr().cast(), space) };
        if n <= 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n as usize]);
        if buf[0] != 0x1b {
            break;
        }
        // DSR was sent after OSC 11, so receiving the DSR cursor reply means any OSC 11
        // response has already arrived too.
        if parse_dsr_cursor_reply(&buf).is_some() {
            break;
        }
    }

    let osc_theme = if color_enabled {
        parse_osc11_response(&buf)
    } else {
        None
    };
    let cursor = parse_dsr_cursor_reply(&buf);
    (osc_theme, cursor.is_some(), cursor)
}

#[cfg(not(unix))]
fn query_terminal_capabilities(
    _ctx: &goose_ir::GlobalContext,
    _color_enabled: bool,
) -> (Option<ThemeKind>, bool, Option<(u16, u16)>) {
    (None, true, None)
}
