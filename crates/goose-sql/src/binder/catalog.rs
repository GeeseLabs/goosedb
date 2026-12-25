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

use std::collections::BTreeMap;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;

use crate::SqlError;
use crate::syntax::ast::CatalogCommand;
use crate::syntax::ast::CatalogStatement;
pub use crate::syntax::ast::ContextTarget;
pub use crate::syntax::ast::OptimizeKind;
use crate::syntax::ast::OptionValue;
pub use crate::syntax::ast::SandboxSetting;
pub use crate::syntax::ast::SandboxUpdate;

pub type ContextOptions = BTreeMap<String, String>;

pub type ContextStatement = CatalogStatement<ContextOptions, String, u64, SandboxUpdate>;

pub fn context_statement_result_schema(statement: &ContextStatement) -> Schema {
    let text = |name| Field::new(name, DataType::Utf8, false);
    let flag = |name| Field::new(name, DataType::Boolean, false);
    let size = |name| Field::new(name, DataType::Int64, false);
    Schema::new(match statement {
        ContextStatement::Use { .. } => vec![text("catalog"), text("schema")],
        ContextStatement::SetRecursionDepth(_) | ContextStatement::ShowRecursionDepth => {
            vec![Field::new("max_recursion_depth", DataType::UInt64, false)]
        }
        ContextStatement::SetSandbox(_) | ContextStatement::ShowSandbox => {
            vec![text("setting"), text("value"), flag("locked")]
        }
        ContextStatement::ShowDatabases => vec![
            text("name"),
            text("kind"),
            text("source"),
            flag("read_only"),
            flag("is_default"),
        ],
        ContextStatement::ShowSchemas { .. } => vec![text("catalog_name"), text("schema_name")],
        ContextStatement::ShowViewsFrom { .. } => vec![text("view_name"), text("schema_name")],
        ContextStatement::ShowTablesFrom { .. } => vec![text("table_name"), text("schema_name")],
        ContextStatement::RegisterTable { .. } => vec![text("table_name"), text("table_uuid")],
        ContextStatement::Optimize { .. } => vec![
            text("target"),
            text("kind"),
            size("files_before"),
            size("files_after"),
            size("bytes_before"),
            size("bytes_after"),
            flag("dry_run"),
        ],
    })
}

fn parse_sandbox_bool(setting: SandboxSetting, raw: &str) -> exn::Result<bool, SqlError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "on" | "1" => Ok(true),
        "false" | "off" | "0" => Ok(false),
        _ => exn::bail!(SqlError::new(
            goose_ir::ErrorCode::InvalidRequest,
            format!("Invalid {}: expected true or false", setting.as_str()),
        )),
    }
}

fn parse_sandbox_bytes(setting: SandboxSetting, raw: &str) -> exn::Result<u64, SqlError> {
    let trimmed = raw.trim();
    let digit_end = trimmed
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(trimmed.len());
    let num_str = &trimmed[..digit_end];
    let unit = trimmed[digit_end..].trim().to_ascii_lowercase();
    let mult: u64 = match unit.as_str() {
        "" | "b" => 1,
        "k" | "kb" => 1_000,
        "kib" => 1_024,
        "m" | "mb" => 1_000_000,
        "mib" => 1_024 * 1_024,
        "g" | "gb" => 1_000_000_000,
        "gib" => 1_024 * 1_024 * 1_024,
        "t" | "tb" => 1_000_000_000_000,
        "tib" => 1_024 * 1_024 * 1_024 * 1_024,
        _ => {
            exn::bail!(SqlError::new(
                goose_ir::ErrorCode::InvalidRequest,
                format!(
                    "Invalid {}: expected a positive byte size (e.g. 1048576 or '100MiB')",
                    setting.as_str()
                ),
            ));
        }
    };
    let value = num_str
        .parse::<u64>()
        .ok()
        .and_then(|v| v.checked_mul(mult))
        .filter(|&v| v > 0)
        .ok_or_else(|| {
            SqlError::new(
                goose_ir::ErrorCode::InvalidRequest,
                format!(
                    "Invalid {}: expected a positive byte size (e.g. 1048576 or '100MiB')",
                    setting.as_str()
                ),
            )
        })?;
    Ok(value)
}

fn parse_sandbox_timeout_ms(raw: &str) -> exn::Result<u64, SqlError> {
    let trimmed = raw.trim();
    let digit_end = trimmed
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(trimmed.len());
    let num_str = &trimmed[..digit_end];
    let unit = trimmed[digit_end..].trim().to_ascii_lowercase();
    let mult: u64 = match unit.as_str() {
        "" | "ms" => 1,
        "s" => 1_000,
        "m" | "min" => 60_000,
        "h" => 3_600_000,
        _ => {
            exn::bail!(SqlError::new(
                goose_ir::ErrorCode::InvalidRequest,
                "Invalid sandbox_timeout_ms: expected a positive duration (e.g. 5000 or '5s')",
            ));
        }
    };
    num_str
        .parse::<u64>()
        .ok()
        .and_then(|v| v.checked_mul(mult))
        .filter(|&v| v > 0)
        .ok_or_else(|| {
            SqlError::new(
                goose_ir::ErrorCode::InvalidRequest,
                "Invalid sandbox_timeout_ms: expected a positive duration (e.g. 5000 or '5s')",
            )
            .into()
        })
}

fn bind_sandbox_update(
    setting: SandboxSetting,
    raw: Option<String>,
) -> exn::Result<SandboxUpdate, SqlError> {
    let Some(raw) = raw else {
        return Ok(SandboxUpdate::Reset(setting));
    };
    Ok(match setting {
        SandboxSetting::ReadOnly => SandboxUpdate::ReadOnly(parse_sandbox_bool(setting, &raw)?),
        SandboxSetting::DenyLocal => SandboxUpdate::DenyLocal(parse_sandbox_bool(setting, &raw)?),
        SandboxSetting::MaxScanBytes => {
            SandboxUpdate::MaxScanBytes(parse_sandbox_bytes(setting, &raw)?)
        }
        SandboxSetting::MaxMemory => SandboxUpdate::MaxMemory(parse_sandbox_bytes(setting, &raw)?),
        SandboxSetting::TimeoutMs => SandboxUpdate::TimeoutMs(parse_sandbox_timeout_ms(&raw)?),
        SandboxSetting::MaxRecursionDepth => {
            let depth = raw
                .trim()
                .parse::<u64>()
                .ok()
                .filter(|&v| v > 0)
                .ok_or_else(|| {
                    SqlError::new(
                        goose_ir::ErrorCode::InvalidRequest,
                        "Invalid sandbox_max_recursion_depth: expected a positive integer",
                    )
                })?;
            SandboxUpdate::MaxRecursionDepth(depth)
        }
        SandboxSetting::Lock => SandboxUpdate::Lock(parse_sandbox_bool(setting, &raw)?),
    })
}

fn catalog_name(id: crate::syntax::ast::Ident) -> exn::Result<String, SqlError> {
    if id.value.is_empty() {
        exn::bail!(SqlError::invalid_sql("Session identifiers cannot be empty").with_span(id.span));
    }
    Ok(super::declared_name(&id))
}

pub(crate) fn bind_catalog_command(
    command: CatalogCommand,
) -> exn::Result<ContextStatement, SqlError> {
    Ok(match command {
        CatalogCommand::Use {
            database,
            namespace,
        } => ContextStatement::Use {
            database: catalog_name(database)?,
            namespace: namespace.map(catalog_name).transpose()?,
        },
        CatalogCommand::SetRecursionDepth(value) => ContextStatement::SetRecursionDepth(
            value
                .map(|s| {
                    s.parse().map_err(|_| {
                        SqlError::new(
                            goose_ir::ErrorCode::InvalidRequest,
                            "Invalid max_recursion_depth: expected a nonnegative 64-bit integer",
                        )
                    })
                })
                .transpose()?,
        ),
        CatalogCommand::ShowRecursionDepth => ContextStatement::ShowRecursionDepth,
        CatalogCommand::SetSandbox((setting, value)) => {
            ContextStatement::SetSandbox(bind_sandbox_update(setting, value)?)
        }
        CatalogCommand::ShowSandbox => ContextStatement::ShowSandbox,
        CatalogCommand::ShowDatabases => ContextStatement::ShowDatabases,
        CatalogCommand::ShowSchemas { database } => ContextStatement::ShowSchemas {
            database: database.map(catalog_name).transpose()?,
        },
        CatalogCommand::ShowViewsFrom {
            database,
            namespace,
        } => ContextStatement::ShowViewsFrom {
            database: catalog_name(database)?,
            namespace: namespace.map(catalog_name).transpose()?,
        },
        CatalogCommand::ShowTablesFrom {
            database,
            namespace,
        } => ContextStatement::ShowTablesFrom {
            database: catalog_name(database)?,
            namespace: namespace.map(catalog_name).transpose()?,
        },
        CatalogCommand::RegisterTable { name, location } => ContextStatement::RegisterTable {
            name: name
                .into_iter()
                .map(catalog_name)
                .collect::<exn::Result<_, _>>()?,
            location,
        },
        CatalogCommand::Optimize {
            kind,
            target,
            options,
        } => {
            let mut map = ContextOptions::new();
            for option in options {
                let key = option.key_text().to_ascii_lowercase();
                let value = match option.value {
                    OptionValue::Flag => "true".to_owned(),
                    OptionValue::Scalar(value) => value.into_text(),
                    OptionValue::List(values) => values
                        .into_iter()
                        .map(|v| v.into_text())
                        .collect::<Vec<_>>()
                        .join(","),
                };
                if map.insert(key, value).is_some() {
                    exn::bail!(
                        SqlError::invalid_sql("Duplicate session option").with_span(option.span)
                    );
                }
            }
            ContextStatement::Optimize {
                kind,
                target: match target {
                    Some(ContextTarget::Location(s)) => Some(ContextTarget::Location(s)),
                    Some(ContextTarget::Name(names)) => Some(ContextTarget::Name(
                        names
                            .into_iter()
                            .map(catalog_name)
                            .collect::<exn::Result<_, _>>()?,
                    )),
                    None => None,
                },
                options: map,
            }
        }
    })
}

/// Compatibility API for callers that only inspect catalog statements.
pub fn parse_context_sql(sql: &str) -> exn::Result<Option<ContextStatement>, SqlError> {
    crate::syntax::catalog_command(sql)?
        .map(bind_catalog_command)
        .transpose()
        .map_err(|e| super::locate_error(sql, e))
}
