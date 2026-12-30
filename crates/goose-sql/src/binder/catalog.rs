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
use std::fmt;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;

use crate::SqlError;
use crate::syntax::ast::CatalogCommand;
pub use crate::syntax::ast::ContextTarget;
pub use crate::syntax::ast::OptimizeKind;
use crate::syntax::ast::OptionValue;

pub type ContextOptions = BTreeMap<String, String>;

/// A monotonic sandbox restriction named by a `sandbox_*` session setting.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SandboxSetting {
    ReadOnly,
    DenyLocal,
    MaxScanBytes,
    MaxMemory,
    TimeoutMs,
    MaxRecursionDepth,
    Lock,
}

impl SandboxSetting {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ReadOnly => "sandbox_read_only",
            Self::DenyLocal => "sandbox_deny_local",
            Self::MaxScanBytes => "sandbox_max_scan_bytes",
            Self::MaxMemory => "sandbox_max_memory",
            Self::TimeoutMs => "sandbox_timeout_ms",
            Self::MaxRecursionDepth => "sandbox_max_recursion_depth",
            Self::Lock => "sandbox_lock",
        }
    }
}

/// A validated `SET sandbox_* = <value>` or `RESET sandbox_*`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SandboxUpdate {
    ReadOnly(bool),
    DenyLocal(bool),
    MaxScanBytes(u64),
    MaxMemory(u64),
    TimeoutMs(u64),
    MaxRecursionDepth(u64),
    Lock(bool),
    Reset(SandboxSetting),
}

impl SandboxUpdate {
    /// Returns the setting that this update changes.
    pub const fn setting(self) -> SandboxSetting {
        match self {
            Self::ReadOnly(_) => SandboxSetting::ReadOnly,
            Self::DenyLocal(_) => SandboxSetting::DenyLocal,
            Self::MaxScanBytes(_) => SandboxSetting::MaxScanBytes,
            Self::MaxMemory(_) => SandboxSetting::MaxMemory,
            Self::TimeoutMs(_) => SandboxSetting::TimeoutMs,
            Self::MaxRecursionDepth(_) => SandboxSetting::MaxRecursionDepth,
            Self::Lock(_) => SandboxSetting::Lock,
            Self::Reset(setting) => setting,
        }
    }
}

/// A bound session or catalog statement that does not produce a query plan.
#[derive(Clone)]
pub enum ContextStatement {
    Use {
        database: String,
        namespace: Option<String>,
    },
    /// `SET max_recursion_depth = n`; `None` restores the default.
    SetRecursionDepth(Option<u64>),
    SetSandbox(SandboxUpdate),
    RegisterTable {
        name: Vec<String>,
        format: Option<String>,
        location: String,
    },
    Optimize {
        kind: OptimizeKind,
        target: Option<ContextTarget<String>>,
        options: ContextOptions,
    },
}

impl ContextStatement {
    pub fn allowed_read_only(&self) -> bool {
        matches!(
            self,
            Self::Use { .. } | Self::SetRecursionDepth(_) | Self::SetSandbox(_)
        )
    }
}

impl fmt::Debug for ContextStatement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ContextStatement([redacted])")
    }
}

pub fn context_statement_result_schema(statement: &ContextStatement) -> Schema {
    let text = |name| Field::new(name, DataType::Utf8, false);
    let flag = |name| Field::new(name, DataType::Boolean, false);
    let size = |name| Field::new(name, DataType::Int64, false);
    Schema::new(match statement {
        ContextStatement::Use { .. } => vec![text("catalog"), text("schema")],
        ContextStatement::SetRecursionDepth(_) | ContextStatement::SetSandbox(_) => {
            return crate::binder::settings::settings_schema();
        }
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

fn catalog_name(id: crate::syntax::ast::Ident) -> exn::Result<String, SqlError> {
    if id.value.is_empty() {
        exn::bail!(SqlError::invalid_sql("Session identifiers cannot be empty").with_span(id.span));
    }
    Ok(crate::binder::declared_name(&id))
}

/// Table formats that `REGISTER TABLE` can adopt into a writable CAS catalog.
const REGISTERABLE_FORMATS: &[&str] = &["iceberg", "parquet", "goose", "csv", "jsonl"];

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
        CatalogCommand::Set { name, value } => {
            crate::binder::settings::bind_setting(&name.value, value.as_deref())
                .map_err(|e| SqlError::at_span(e, name.span))?
        }
        CatalogCommand::RegisterTable {
            name,
            format,
            location,
        } => {
            let resolved_format = match format {
                Some(format) => {
                    let requested = format.value.to_ascii_lowercase();
                    let normalized = match requested.as_str() {
                        "ndjson" => "jsonl",
                        other => other,
                    };
                    if !REGISTERABLE_FORMATS.contains(&normalized) {
                        exn::bail!(
                            SqlError::invalid_sql(format!(
                                "REGISTER TABLE does not support format '{requested}'; supported formats: {}",
                                REGISTERABLE_FORMATS.join(", ")
                            ))
                            .with_span(format.span)
                        );
                    }
                    Some(normalized.to_owned())
                }
                None => None,
            };
            ContextStatement::RegisterTable {
                name: name
                    .into_iter()
                    .map(catalog_name)
                    .collect::<exn::Result<_, _>>()?,
                format: resolved_format,
                location,
            }
        }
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
        .map_err(|e| crate::binder::locate_error(sql, e))
}
