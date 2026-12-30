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

//! REPL setting formatting, typed mutations, and `.config` export dispatch.

use std::fmt::Write as _;
use std::path::PathBuf;

use crate::cli::OutputFormat;
use crate::config::CompletionStyle;
use crate::config::EditMode;
use crate::config::ExpandedMode;
use crate::config::ServerConfigFile;
use crate::config::export::ConfigExportFormat;
use crate::config::export::render_redacted_config;
use crate::config::export::write_exported_file;
use crate::error::CliError;
use crate::repl::ReplSettings;
use crate::repl::ident::expand_path;
use crate::repl::ident::unquote;
use crate::repl::registry::SETTINGS;

/// Formats one REPL setting value from [`ReplSettings`].
pub(crate) fn format_setting(settings: &ReplSettings, key: &str) -> Option<String> {
    let r = &settings.render;
    let e = &settings.editor;
    let on_off = |b: bool| if b { "on" } else { "off" }.to_owned();
    let val = match key.to_ascii_lowercase().as_str() {
        "format" => {
            if r.agent_table {
                "agent-markdown".to_owned()
            } else {
                r.format.name().to_owned()
            }
        }
        "ascii" => on_off(r.ascii),
        "expanded" => r.expanded.name().to_owned(),
        "max_rows" => {
            if r.max_rows == 0 {
                "unlimited".to_owned()
            } else {
                r.max_rows.to_string()
            }
        }
        "max_width" => {
            if r.max_width == 0 {
                "auto".to_owned()
            } else {
                r.max_width.to_string()
            }
        }
        "max_col_width" => r
            .max_col_width
            .map_or_else(|| "auto".to_owned(), |n| n.to_string()),
        "null_value" => r.human_null().to_owned(),
        "headers" => on_off(r.headers),
        "show_types" => on_off(r.show_types),
        "float_digits" => r
            .float_digits
            .map_or_else(|| "auto".to_owned(), |n| n.to_string()),
        "timing" => on_off(settings.timer),
        "echo" => on_off(settings.echo),
        "color" => on_off(e.color),
        "edit_mode" => e.edit_mode.name().to_owned(),
        "completion" => e.completion.name().to_owned(),
        "history_hints" => on_off(e.hints),
        "history_size" => e.history_size.to_string(),
        "history_file" => e
            .history_file
            .as_ref()
            .map_or_else(|| "(none)".to_owned(), |p| p.display().to_string()),
        _ => return None,
    };
    Some(val)
}

/// Formats all unified REPL settings in registry order.
pub(crate) fn format_all_settings(settings: &ReplSettings) -> String {
    let mut out = String::new();
    for spec in SETTINGS {
        if let Some(val) = format_setting(settings, spec.key) {
            writeln!(out, "{} = {val}", spec.key).expect("write to String");
        }
    }
    out
}

/// Outcome of mutating one setting via `.set <key> <value>`.
pub(crate) enum SettingMutation {
    Applied,
    HistorySize(usize),
    HistoryFile(PathBuf),
}

/// Applies a single typed setting mutation directly to `settings`.
pub(crate) fn apply_setting(
    settings: &mut ReplSettings,
    key: &str,
    raw_value: &str,
    color_supported: bool,
) -> exn::Result<SettingMutation, CliError> {
    let value = unquote(raw_value.trim());
    match key.trim().to_ascii_lowercase().as_str() {
        "format" => {
            settings.render.format = OutputFormat::parse(value)?;
            settings.render.agent_table = false;
        }
        "ascii" => {
            settings.render.ascii = parse_bool(value)?;
        }
        "expanded" => {
            settings.render.expanded = ExpandedMode::parse(value)?;
        }
        "max_rows" => {
            settings.render.max_rows = parse_limit(value, &["off", "unlimited"])?;
        }
        "max_width" => {
            settings.render.max_width = parse_limit(value, &["auto"])?;
        }
        "max_col_width" => {
            let cap = parse_limit(value, &["auto", "off", "unlimited"])?;
            settings.render.max_col_width = (cap > 0).then_some(cap);
        }
        "null_value" => {
            settings.render.null_value = if value.eq_ignore_ascii_case("default") {
                None
            } else {
                Some(value.to_owned())
            };
        }
        "headers" => {
            settings.render.headers = parse_bool(value)?;
        }
        "show_types" => {
            settings.render.show_types = parse_bool(value)?;
        }
        "float_digits" => {
            if value.eq_ignore_ascii_case("auto") || value.eq_ignore_ascii_case("off") {
                settings.render.float_digits = None;
            } else {
                let d: usize = value.parse().map_err(|_| {
                    CliError::invalid_arg("float_digits expects auto or an integer 0..=15")
                })?;
                if d > 15 {
                    exn::bail!(CliError::invalid_arg(
                        "float_digits must be between 0 and 15"
                    ));
                }
                settings.render.float_digits = Some(d);
            }
        }
        "timing" => {
            settings.timer = parse_bool(value)?;
        }
        "echo" => {
            settings.echo = parse_bool(value)?;
        }
        "color" => {
            let enabled = parse_bool(value)? && color_supported;
            settings.editor.color = enabled;
            settings.render.color = enabled;
        }
        "edit_mode" => {
            settings.editor.edit_mode = EditMode::parse(value)?;
        }
        "completion" => {
            settings.editor.completion = CompletionStyle::parse(value)?;
        }
        "history_hints" => {
            settings.editor.hints = parse_bool(value)?;
        }
        "history_size" => {
            let size = parse_limit(value, &[])?;
            settings.editor.history_size = size;
            return Ok(SettingMutation::HistorySize(size));
        }
        "history_file" => {
            if !settings.render.terminal || value.is_empty() {
                exn::bail!(CliError::invalid_arg(
                    "history_file requires an interactive terminal and a path"
                ));
            }
            let path = std::path::absolute(expand_path(settings.ctx(), value))
                .map_err(|err| CliError::invalid_arg(format!("Invalid history path: {err}")))?;
            return Ok(SettingMutation::HistoryFile(path));
        }
        other => {
            exn::bail!(CliError::invalid_arg(format!(
                "Unknown REPL setting '{other}'. Run `.set` to list available settings."
            )));
        }
    }
    Ok(SettingMutation::Applied)
}

pub(crate) fn parse_bool(value: &str) -> exn::Result<bool, CliError> {
    if ["on", "true", "1"]
        .iter()
        .any(|v| value.eq_ignore_ascii_case(v))
    {
        Ok(true)
    } else if ["off", "false", "0"]
        .iter()
        .any(|v| value.eq_ignore_ascii_case(v))
    {
        Ok(false)
    } else {
        Err(CliError::invalid_arg(format!("Expected on or off, found '{value}'")).into())
    }
}

pub(crate) fn parse_limit(value: &str, zero_words: &[&str]) -> exn::Result<usize, CliError> {
    if zero_words
        .iter()
        .any(|word| value.eq_ignore_ascii_case(word))
    {
        return Ok(0);
    }
    value.parse().map_err(|_| {
        CliError::invalid_arg(format!("Expected a non-negative integer, found '{value}'")).into()
    })
}

/// Renders the live interactive REPL settings into a redacted [`ServerConfigFile`] document.
fn render_repl_config(
    settings: &ReplSettings,
    format: ConfigExportFormat,
) -> exn::Result<String, CliError> {
    let mut cfg = ServerConfigFile::default();
    cfg.client.format = Some(settings.render.format);
    if settings.render.ascii {
        cfg.client.ascii = Some(true);
    }
    cfg.client.history_hints = Some(settings.editor.hints);
    cfg.client.edit_mode = Some(settings.editor.edit_mode);
    cfg.client.completion = Some(settings.editor.completion);
    cfg.client.history_size = Some(settings.editor.history_size);
    cfg.client.color = Some(settings.editor.color);
    cfg.client.expanded = Some(settings.render.expanded);
    cfg.client.show_types = Some(settings.render.show_types);
    cfg.client.max_col_width = settings.render.max_col_width;
    cfg.client.float_digits = settings.render.float_digits;
    cfg.client.null_value = settings.render.null_value.clone();
    cfg.client.timing = Some(settings.timer);
    render_redacted_config(&cfg, format)
}

/// Dispatches REPL `.config [show|export [--format toml|json] [path]]`.
pub fn dispatch_repl_config(
    settings: &ReplSettings,
    raw_args: &str,
) -> exn::Result<String, CliError> {
    let trimmed = raw_args.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("show") {
        return render_repl_config(settings, ConfigExportFormat::Toml);
    }
    let (subcmd, rest) = split_next_token(trimmed);
    if !subcmd.eq_ignore_ascii_case("export") {
        exn::bail!(CliError::invalid_arg(
            "Usage: .config [show|export [--format toml|json] [path]]"
        ));
    }
    let mut format = ConfigExportFormat::Toml;
    let mut path_arg: Option<String> = None;
    let mut cursor = rest.trim();
    while !cursor.is_empty() {
        if let Some(after) = cursor.strip_prefix("--format=") {
            let (val, tail) = split_next_token(after);
            format = parse_export_format(val)?;
            cursor = tail;
        } else if let Some(after) = cursor
            .strip_prefix("--format")
            .filter(|tail| tail.is_empty() || tail.starts_with(char::is_whitespace))
        {
            let (val, tail) = split_next_token(after.trim_start());
            if val.is_empty() {
                exn::bail!(CliError::invalid_arg(
                    ".config export --format expects toml or json"
                ));
            }
            format = parse_export_format(val)?;
            cursor = tail;
        } else if cursor.starts_with("--") {
            let (flag, _) = split_next_token(cursor);
            exn::bail!(CliError::invalid_arg(format!(
                "Unknown .config export option '{flag}' (expected --format toml|json)"
            )));
        } else if path_arg.is_none() {
            let (token, tail) = split_next_token(cursor);
            let inner = unquote(token);
            if !inner.is_empty() {
                path_arg = Some(inner.to_owned());
            }
            cursor = tail;
        } else {
            exn::bail!(CliError::invalid_arg(
                "Usage: .config [show|export [--format toml|json] [path]]"
            ));
        }
    }
    let rendered = render_repl_config(settings, format)?;
    if let Some(raw_path) = path_arg {
        let dest = expand_path(settings.ctx(), &raw_path);
        write_exported_file(&dest, &rendered)?;
        Ok(format!("Exported configuration to {}\n", dest.display()))
    } else {
        Ok(rendered)
    }
}

fn parse_export_format(raw: &str) -> exn::Result<ConfigExportFormat, CliError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "toml" => Ok(ConfigExportFormat::Toml),
        "json" => Ok(ConfigExportFormat::Json),
        other => exn::bail!(CliError::invalid_arg(format!(
            "Invalid export format '{other}' (expected toml or json)"
        ))),
    }
}

fn split_next_token(input: &str) -> (&str, &str) {
    let trimmed = input.trim_start();
    let Some(first) = trimmed.chars().next() else {
        return ("", "");
    };
    if first == '"' || first == '\'' {
        if let Some(end) = trimmed[1..].find(first) {
            let split = end + 2;
            return (&trimmed[..split], trimmed[split..].trim_start());
        }
        return (trimmed, "");
    }
    match trimmed.find(char::is_whitespace) {
        Some(idx) => (&trimmed[..idx], trimmed[idx..].trim_start()),
        None => (trimmed, ""),
    }
}
