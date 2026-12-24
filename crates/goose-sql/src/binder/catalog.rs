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
use crate::syntax::catalog::CatalogCommand;
pub use crate::syntax::catalog::ContextTarget;
pub use crate::syntax::catalog::OptimizeKind;
use crate::syntax::ddl::OptionValue;

pub type ContextOptions = BTreeMap<String, String>;

#[derive(Clone)]
pub enum ContextStatement {
    Use {
        database: String,
        namespace: Option<String>,
    },
    SetRecursionDepth(Option<u64>),
    ShowRecursionDepth,
    ShowDatabases,
    ShowSchemas {
        database: Option<String>,
    },
    ShowTablesFrom {
        database: String,
        namespace: Option<String>,
    },
    ShowViewsFrom {
        database: String,
        namespace: Option<String>,
    },
    RegisterTable {
        name: Vec<String>,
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
            Self::Use { .. }
                | Self::SetRecursionDepth(_)
                | Self::ShowRecursionDepth
                | Self::ShowDatabases
                | Self::ShowSchemas { .. }
                | Self::ShowTablesFrom { .. }
                | Self::ShowViewsFrom { .. }
        )
    }

    pub fn result_schema(&self) -> Schema {
        let text = |name| Field::new(name, DataType::Utf8, false);
        let flag = |name| Field::new(name, DataType::Boolean, false);
        let size = |name| Field::new(name, DataType::Int64, false);
        Schema::new(match self {
            Self::Use { .. } => vec![text("catalog"), text("schema")],
            Self::SetRecursionDepth(_) | Self::ShowRecursionDepth => {
                vec![Field::new("max_recursion_depth", DataType::UInt64, false)]
            }
            Self::ShowDatabases => vec![
                text("name"),
                text("kind"),
                text("source"),
                flag("read_only"),
                flag("is_default"),
            ],
            Self::ShowSchemas { .. } => vec![text("catalog_name"), text("schema_name")],
            Self::ShowViewsFrom { .. } => vec![text("view_name"), text("schema_name")],
            Self::ShowTablesFrom { .. } => vec![text("table_name"), text("schema_name")],
            Self::RegisterTable { .. } => vec![text("table_name"), text("table_uuid")],
            Self::Optimize { .. } => vec![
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
}

impl fmt::Debug for ContextStatement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ContextStatement([redacted])")
    }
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
        CatalogCommand::SetRecursionDepth(value) => {
            ContextStatement::SetRecursionDepth(
                value
                    .map(|s| {
                        s.parse().map_err(|_| SqlError::new(
                goose_ir::ErrorCode::InvalidRequest,
                "Invalid max_recursion_depth: expected a nonnegative 64-bit integer",
            ))
                    })
                    .transpose()?,
            )
        }
        CatalogCommand::ShowRecursionDepth => ContextStatement::ShowRecursionDepth,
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
    crate::syntax::parser::catalog_command(sql)?
        .map(bind_catalog_command)
        .transpose()
        .map_err(|e| super::locate_error(sql, e))
}
