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

//! The authoritative registry of SQL session settings.
//!
//! `SET`, `RESET`, `SHOW SETTINGS` and `system.settings` all read this one table. The binder
//! validates a `SET <name> = <value>` against the descriptor and lowers it to a typed
//! [`ContextStatement`]; the session supplies each setting's current and default values.

use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::Schema;

use crate::SqlError;
use crate::binder::catalog::ContextStatement;
use crate::binder::catalog::SandboxSetting;
use crate::binder::catalog::SandboxUpdate;

/// The engine behavior that a session setting controls.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionSetting {
    /// Iteration cap of recursive CTEs (`0` disables the cap).
    MaxRecursionDepth,
    /// A monotonic sandbox restriction.
    Sandbox(SandboxSetting),
}

/// Static description of one session setting.
#[derive(Clone, Copy, Debug)]
pub struct SettingDescriptor {
    pub name: &'static str,
    pub setting: SessionSetting,
    pub description: &'static str,
}

/// Every session setting accepted by `SET` and listed in `system.settings`, in display order.
pub const SESSION_SETTINGS: &[SettingDescriptor] = &[
    SettingDescriptor {
        name: "max_recursion_depth",
        setting: SessionSetting::MaxRecursionDepth,
        description: "Maximum iterations of a recursive CTE; 0 disables the cap",
    },
    SettingDescriptor {
        name: "sandbox_read_only",
        setting: SessionSetting::Sandbox(SandboxSetting::ReadOnly),
        description: "Reject statements that write tables, views or catalogs (cannot be relaxed)",
    },
    SettingDescriptor {
        name: "sandbox_deny_local",
        setting: SessionSetting::Sandbox(SandboxSetting::DenyLocal),
        description: "Deny access to local files (cannot be relaxed)",
    },
    SettingDescriptor {
        name: "sandbox_max_scan_bytes",
        setting: SessionSetting::Sandbox(SandboxSetting::MaxScanBytes),
        description: "Maximum bytes a query may scan (can only be lowered)",
    },
    SettingDescriptor {
        name: "sandbox_max_memory",
        setting: SessionSetting::Sandbox(SandboxSetting::MaxMemory),
        description: "Maximum query memory in bytes (can only be lowered)",
    },
    SettingDescriptor {
        name: "sandbox_timeout_ms",
        setting: SessionSetting::Sandbox(SandboxSetting::TimeoutMs),
        description: "Maximum query duration in milliseconds (can only be lowered)",
    },
    SettingDescriptor {
        name: "sandbox_max_recursion_depth",
        setting: SessionSetting::Sandbox(SandboxSetting::MaxRecursionDepth),
        description: "Ceiling for max_recursion_depth (can only be lowered)",
    },
    SettingDescriptor {
        name: "sandbox_lock",
        setting: SessionSetting::Sandbox(SandboxSetting::Lock),
        description: "Seal every sandbox setting for the rest of the session",
    },
];

/// Returns the descriptor of a setting by case-insensitive name.
fn lookup_setting(name: &str) -> Option<&'static SettingDescriptor> {
    SESSION_SETTINGS
        .iter()
        .find(|setting| setting.name.eq_ignore_ascii_case(name))
}

/// Columns of `system.settings`, also returned by `SET` and `RESET`.
pub(crate) fn settings_schema() -> Schema {
    let text = |name| Field::new(name, DataType::Utf8, false);
    Schema::new(vec![
        text("name"),
        text("value"),
        text("default_value"),
        Field::new("locked", DataType::Boolean, false),
        text("description"),
    ])
}

/// Returns the registry descriptor of a sandbox setting.
pub fn sandbox_descriptor(setting: SandboxSetting) -> &'static SettingDescriptor {
    SESSION_SETTINGS
        .iter()
        .find(|d| d.setting == SessionSetting::Sandbox(setting))
        .expect("every sandbox setting is registered")
}

fn unknown_setting(name: &str) -> SqlError {
    let mut message = format!("Unknown setting '{name}'");
    if let Some(candidate) =
        goose_parser::suggest_similar(name, SESSION_SETTINGS.iter().map(|d| d.name))
    {
        message.push_str(&format!(". Did you mean '{candidate}'?"));
    }
    message.push_str(
        ". List settings with SHOW SETTINGS; Configure mounts, settings and defaults in a workspace",
    );
    SqlError::invalid_sql(message)
}

fn invalid(name: &str, expected: &str) -> SqlError {
    SqlError::new(
        ErrorCode::InvalidRequest,
        format!("Invalid {name}: expected {expected}"),
    )
}

fn parse_bool(name: &str, raw: &str) -> exn::Result<bool, SqlError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "on" | "1" => Ok(true),
        "false" | "off" | "0" => Ok(false),
        _ => exn::bail!(invalid(name, "true or false")),
    }
}

/// Splits `<digits><unit>` and scales by the unit's multiplier. Zero is rejected.
fn parse_scaled(
    name: &str,
    raw: &str,
    units: &[(&[&str], u64)],
    expected: &str,
) -> exn::Result<u64, SqlError> {
    let trimmed = raw.trim();
    let digit_end = trimmed
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(trimmed.len());
    let unit = trimmed[digit_end..].trim().to_ascii_lowercase();
    let mult = units
        .iter()
        .find(|(names, _)| names.contains(&unit.as_str()))
        .map(|&(_, mult)| mult)
        .ok_or_else(|| invalid(name, expected))?;
    trimmed[..digit_end]
        .parse::<u64>()
        .ok()
        .and_then(|v| v.checked_mul(mult))
        .filter(|&v| v > 0)
        .ok_or_else(|| invalid(name, expected).into())
}

const BYTE_UNITS: &[(&[&str], u64)] = &[
    (&["", "b"], 1),
    (&["k", "kb"], 1_000),
    (&["kib"], 1 << 10),
    (&["m", "mb"], 1_000_000),
    (&["mib"], 1 << 20),
    (&["g", "gb"], 1_000_000_000),
    (&["gib"], 1 << 30),
    (&["t", "tb"], 1_000_000_000_000),
    (&["tib"], 1 << 40),
];

const DURATION_UNITS: &[(&[&str], u64)] = &[
    (&["", "ms"], 1),
    (&["s"], 1_000),
    (&["m", "min"], 60_000),
    (&["h"], 3_600_000),
];

fn bind_sandbox_update(setting: SandboxSetting, raw: &str) -> exn::Result<SandboxUpdate, SqlError> {
    let name = setting.as_str();
    const BYTES: &str = "a positive byte size (e.g. 1048576 or '100MiB')";
    Ok(match setting {
        SandboxSetting::ReadOnly => SandboxUpdate::ReadOnly(parse_bool(name, raw)?),
        SandboxSetting::DenyLocal => SandboxUpdate::DenyLocal(parse_bool(name, raw)?),
        SandboxSetting::MaxScanBytes => {
            SandboxUpdate::MaxScanBytes(parse_scaled(name, raw, BYTE_UNITS, BYTES)?)
        }
        SandboxSetting::MaxMemory => {
            SandboxUpdate::MaxMemory(parse_scaled(name, raw, BYTE_UNITS, BYTES)?)
        }
        SandboxSetting::TimeoutMs => SandboxUpdate::TimeoutMs(parse_scaled(
            name,
            raw,
            DURATION_UNITS,
            "a positive duration (e.g. 5000 or '5s')",
        )?),
        SandboxSetting::MaxRecursionDepth => SandboxUpdate::MaxRecursionDepth(
            raw.trim()
                .parse::<u64>()
                .ok()
                .filter(|&v| v > 0)
                .ok_or_else(|| invalid(name, "a positive integer"))?,
        ),
        SandboxSetting::Lock => SandboxUpdate::Lock(parse_bool(name, raw)?),
    })
}

/// Lowers `SET <name> = <value>` (`Some`) or `SET <name> = DEFAULT` / `RESET <name>` (`None`)
/// through the registry into a typed session statement.
pub(crate) fn bind_setting(
    name: &str,
    value: Option<&str>,
) -> exn::Result<ContextStatement, SqlError> {
    let descriptor = lookup_setting(name).ok_or_else(|| unknown_setting(name))?;
    Ok(match descriptor.setting {
        SessionSetting::MaxRecursionDepth => ContextStatement::SetRecursionDepth(
            value
                .map(|raw| {
                    raw.trim()
                        .parse()
                        .map_err(|_| invalid(descriptor.name, "a nonnegative 64-bit integer"))
                })
                .transpose()?,
        ),
        SessionSetting::Sandbox(setting) => ContextStatement::SetSandbox(match value {
            Some(raw) => bind_sandbox_update(setting, raw)?,
            None => SandboxUpdate::Reset(setting),
        }),
    })
}
