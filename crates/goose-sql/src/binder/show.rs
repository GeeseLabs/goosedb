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

//! `SHOW` sugar. Every form lowers to an ordinary query over the read-only `system` schema,
//! so listings share one implementation, one authorization path and one result format with
//! `SELECT ... FROM system.*`.

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;

use super::SqlBinder;
use super::SqlStatement;
use super::declared_name;
use crate::SqlError;
use crate::syntax::ast::Ident;
use crate::syntax::ast::ShowStatement;
use crate::syntax::ast::Statement;

/// Catalog listed by an unqualified `SHOW TABLES` when no mount is selected.
pub(crate) const MEMORY_CATALOG: &str = "memory";

/// Authoritative column definitions of the read-only `system.*` views, shared between the SQL
/// binder (`SHOW` lowering and mock `SchemaProvider`s) and the session metadata provider.
pub fn system_table_schema(name: &str) -> Option<Schema> {
    let view = name.strip_prefix("system.")?;
    if view == "settings" {
        return Some(super::settings::settings_schema());
    }
    let cols: &[(&str, DataType)] = match view {
        "catalogs" => &[
            ("catalog_name", DataType::Utf8),
            ("catalog_type", DataType::Utf8),
            ("read_only", DataType::Boolean),
        ],
        "schemas" => &[
            ("catalog_name", DataType::Utf8),
            ("schema_name", DataType::Utf8),
        ],
        "tables" => &[
            ("catalog_name", DataType::Utf8),
            ("schema_name", DataType::Utf8),
            ("table_name", DataType::Utf8),
            ("table_type", DataType::Utf8),
            ("format", DataType::Utf8),
            ("read_only", DataType::Boolean),
        ],
        "views" => &[
            ("catalog_name", DataType::Utf8),
            ("schema_name", DataType::Utf8),
            ("view_name", DataType::Utf8),
        ],
        "columns" => &[
            ("catalog_name", DataType::Utf8),
            ("schema_name", DataType::Utf8),
            ("table_name", DataType::Utf8),
            ("column_name", DataType::Utf8),
            ("ordinal_position", DataType::Int64),
            ("data_type", DataType::Utf8),
            ("is_nullable", DataType::Utf8),
        ],
        "table_properties" => &[
            ("catalog_name", DataType::Utf8),
            ("schema_name", DataType::Utf8),
            ("table_name", DataType::Utf8),
            ("key", DataType::Utf8),
            ("value", DataType::Utf8),
        ],
        "functions" => &[
            ("function_name", DataType::Utf8),
            ("function_kind", DataType::Utf8),
            ("signatures", DataType::Utf8),
        ],
        _ => return None,
    };
    Some(Schema::new(
        cols.iter()
            .map(|(col, dt)| Field::new(*col, dt.clone(), false))
            .collect(),
    ))
}

fn non_empty_ident(id: &Ident) -> exn::Result<String, SqlError> {
    if id.value.is_empty() {
        exn::bail!(SqlError::invalid_sql("Session identifiers cannot be empty").with_span(id.span));
    }
    Ok(declared_name(id))
}

fn literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

fn filters(columns: &[(&str, Option<String>)]) -> String {
    let predicates: Vec<String> = columns
        .iter()
        .filter_map(|(column, value)| Some(format!("{column} = {}", literal(value.as_ref()?))))
        .collect();
    if predicates.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", predicates.join(" AND "))
    }
}

impl SqlBinder<'_> {
    fn show_sql(&self, show: ShowStatement) -> exn::Result<String, SqlError> {
        Ok(match show {
            ShowStatement::Catalogs => {
                "SELECT catalog_name, catalog_type, read_only FROM system.catalogs \
                 ORDER BY catalog_name"
                    .to_owned()
            }
            ShowStatement::Schemas { catalog } => {
                let requested = catalog.as_ref().map(non_empty_ident).transpose()?;
                let (catalog, _) =
                    self.provider
                        .resolve_show_scope(requested.as_deref(), None, false)?;
                format!(
                    "SELECT catalog_name, schema_name FROM system.schemas{} \
                     ORDER BY catalog_name, schema_name",
                    filters(&[("catalog_name", catalog)])
                )
            }
            ShowStatement::Tables { catalog, schema } => {
                let req_cat = catalog.as_ref().map(non_empty_ident).transpose()?;
                let req_ns = schema.as_ref().map(non_empty_ident).transpose()?;
                let (catalog, schema) = self.provider.resolve_show_scope(
                    req_cat.as_deref(),
                    req_ns.as_deref(),
                    true,
                )?;
                format!(
                    "SELECT table_name, schema_name FROM system.tables{} \
                     ORDER BY table_name, schema_name",
                    filters(&[("catalog_name", catalog), ("schema_name", schema)])
                )
            }
            ShowStatement::Views { catalog, schema } => {
                let req_cat = catalog.as_ref().map(non_empty_ident).transpose()?;
                let req_ns = schema.as_ref().map(non_empty_ident).transpose()?;
                let (catalog, schema) = self.provider.resolve_show_scope(
                    req_cat.as_deref(),
                    req_ns.as_deref(),
                    true,
                )?;
                format!(
                    "SELECT view_name, schema_name FROM system.views{} \
                     ORDER BY view_name, schema_name",
                    filters(&[("catalog_name", catalog), ("schema_name", schema)])
                )
            }
            ShowStatement::Properties(relation) => {
                for part in &relation.0 {
                    non_empty_ident(part)?;
                }
                let span = relation.0.first().and_then(|id| id.span);
                let name = self.resolve_table_reference(&relation)?;
                let Some([catalog, schema, table]) = self.provider.relation_identity(&name)? else {
                    exn::bail!(
                        SqlError::table_not_found(self.provider.missing_table_message(&name))
                            .with_span(span)
                    );
                };
                format!(
                    "SELECT key, value FROM system.table_properties{} ORDER BY key",
                    filters(&[
                        ("catalog_name", Some(catalog)),
                        ("schema_name", Some(schema)),
                        ("table_name", Some(table)),
                    ])
                )
            }
            ShowStatement::Settings => {
                "SELECT name, value, default_value, locked, description FROM system.settings \
                 ORDER BY name"
                    .to_owned()
            }
        })
    }

    pub(super) fn bind_show(&mut self, show: ShowStatement) -> exn::Result<SqlStatement, SqlError> {
        let sql = self.show_sql(show)?;
        let Statement::Query(query) = crate::syntax::parse(&sql)? else {
            unreachable!("SHOW lowers to a query");
        };
        // Spans inside `query` point into the generated `SELECT ... FROM system.*` text,
        // not the caller's `SHOW` statement.
        let plan = self.bind_query(&query).map_err(|err| {
            let mut stripped = (*err).clone();
            stripped.span = None;
            stripped.related_span = None;
            err.raise(stripped)
        })?;
        Ok(SqlStatement::Query(plan))
    }
}
