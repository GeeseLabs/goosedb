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

use crate::SqlError;
use crate::binder::SqlBinder;
use crate::binder::SqlStatement;
use crate::binder::declared_name;
use crate::syntax::ast::Ident;
use crate::syntax::ast::ShowStatement;
use crate::syntax::ast::Statement;

/// Catalog listed by an unqualified `SHOW TABLES` when no mount is selected.
pub(crate) const MEMORY_CATALOG: &str = "memory";

/// Authoritative column definitions of the read-only `system.*` and `pg_catalog.*` views, shared
/// between the SQL binder (`SHOW` lowering and mock `SchemaProvider`s) and the session metadata
/// provider.
pub fn system_table_schema(name: &str) -> Option<Schema> {
    if let Some(pg_view) = name.strip_prefix("pg_catalog.") {
        return pg_catalog_table_schema(pg_view);
    }
    let view = name.strip_prefix("system.")?;
    if view == "settings" {
        return Some(crate::binder::settings::settings_schema());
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

fn pg_catalog_table_schema(view: &str) -> Option<Schema> {
    let cols: &[(&str, DataType, bool)] = match view {
        "pg_namespace" => &[
            ("oid", DataType::Int32, false),
            ("nspname", DataType::Utf8, false),
            ("nspowner", DataType::Int32, false),
            ("nspacl", DataType::Utf8, true),
        ],
        "pg_type" => &[
            ("oid", DataType::Int32, false),
            ("typname", DataType::Utf8, false),
            ("typnamespace", DataType::Int32, false),
            ("typowner", DataType::Int32, false),
            ("typlen", DataType::Int16, false),
            ("typbyval", DataType::Boolean, false),
            ("typtype", DataType::Utf8, false),
            ("typcategory", DataType::Utf8, false),
            ("typisdefined", DataType::Boolean, false),
            ("typdelim", DataType::Utf8, false),
            ("typrelid", DataType::Int32, false),
            ("typelem", DataType::Int32, false),
            ("typarray", DataType::Int32, false),
            ("typbasetype", DataType::Int32, false),
            ("typtypmod", DataType::Int32, false),
            ("typnotnull", DataType::Boolean, false),
        ],
        "pg_class" => &[
            ("oid", DataType::Int32, false),
            ("relname", DataType::Utf8, false),
            ("relnamespace", DataType::Int32, false),
            ("reltype", DataType::Int32, false),
            ("relowner", DataType::Int32, false),
            ("relam", DataType::Int32, false),
            ("relfilenode", DataType::Int32, false),
            ("reltablespace", DataType::Int32, false),
            ("relpages", DataType::Int32, false),
            ("reltuples", DataType::Float32, false),
            ("relhasindex", DataType::Boolean, false),
            ("relisshared", DataType::Boolean, false),
            ("relpersistence", DataType::Utf8, false),
            ("relkind", DataType::Utf8, false),
            ("relnatts", DataType::Int16, false),
            ("relchecks", DataType::Int16, false),
            ("relhasrules", DataType::Boolean, false),
            ("relhastriggers", DataType::Boolean, false),
            ("relrowsecurity", DataType::Boolean, false),
            ("relispartition", DataType::Boolean, false),
        ],
        "pg_attribute" => &[
            ("attrelid", DataType::Int32, false),
            ("attname", DataType::Utf8, false),
            ("atttypid", DataType::Int32, false),
            ("attstattarget", DataType::Int32, false),
            ("attlen", DataType::Int16, false),
            ("attnum", DataType::Int16, false),
            ("attndims", DataType::Int32, false),
            ("attcacheoff", DataType::Int32, false),
            ("atttypmod", DataType::Int32, false),
            ("attbyval", DataType::Boolean, false),
            ("attalign", DataType::Utf8, false),
            ("attstorage", DataType::Utf8, false),
            ("attnotnull", DataType::Boolean, false),
            ("atthasdef", DataType::Boolean, false),
            ("atthasmissing", DataType::Boolean, false),
            ("attidentity", DataType::Utf8, false),
            ("attgenerated", DataType::Utf8, false),
            ("attisdropped", DataType::Boolean, false),
            ("attislocal", DataType::Boolean, false),
            ("attinhcount", DataType::Int32, false),
        ],
        "pg_tables" => &[
            ("schemaname", DataType::Utf8, false),
            ("tablename", DataType::Utf8, false),
            ("tableowner", DataType::Utf8, false),
            ("tablespace", DataType::Utf8, true),
            ("hasindexes", DataType::Boolean, false),
            ("hasrules", DataType::Boolean, false),
            ("hastriggers", DataType::Boolean, false),
            ("rowsecurity", DataType::Boolean, false),
        ],
        "pg_views" => &[
            ("schemaname", DataType::Utf8, false),
            ("viewname", DataType::Utf8, false),
            ("viewowner", DataType::Utf8, false),
            ("definition", DataType::Utf8, true),
        ],
        "pg_am" => &[
            ("oid", DataType::Int32, false),
            ("amname", DataType::Utf8, false),
            ("amtype", DataType::Utf8, false),
        ],
        "pg_index" => &[
            ("indexrelid", DataType::Int32, false),
            ("indrelid", DataType::Int32, false),
            ("indnatts", DataType::Int16, false),
            ("indnkeyatts", DataType::Int16, false),
            ("indisunique", DataType::Boolean, false),
            ("indisprimary", DataType::Boolean, false),
            ("indisexclusion", DataType::Boolean, false),
            ("indimmediate", DataType::Boolean, false),
            ("indisclustered", DataType::Boolean, false),
            ("indisvalid", DataType::Boolean, false),
            ("indkey", DataType::Utf8, false),
        ],
        "pg_description" => &[
            ("objoid", DataType::Int32, false),
            ("classoid", DataType::Int32, false),
            ("objsubid", DataType::Int32, false),
            ("description", DataType::Utf8, true),
        ],
        "pg_attrdef" => &[
            ("oid", DataType::Int32, false),
            ("adrelid", DataType::Int32, false),
            ("adnum", DataType::Int16, false),
            ("adbin", DataType::Utf8, true),
        ],
        "pg_constraint" => &[
            ("oid", DataType::Int32, false),
            ("conname", DataType::Utf8, false),
            ("connamespace", DataType::Int32, false),
            ("contype", DataType::Utf8, false),
            ("conrelid", DataType::Int32, false),
            ("confrelid", DataType::Int32, false),
            ("conkey", DataType::Variant, true),
            ("confkey", DataType::Variant, true),
        ],
        _ => return None,
    };
    Some(Schema::new(
        cols.iter()
            .map(|(col, dt, nullable)| Field::new(*col, dt.clone(), *nullable))
            .collect(),
    ))
}

fn non_empty_ident(id: &Ident) -> exn::Result<String, SqlError> {
    if id.value.is_empty() {
        exn::bail!(SqlError::invalid_sql("Session identifiers cannot be empty").with_span(id.span));
    }
    Ok(declared_name(id))
}

fn show_schema(parts: &[Ident]) -> exn::Result<Option<String>, SqlError> {
    if parts.is_empty() {
        return Ok(None);
    }
    let names = parts
        .iter()
        .map(non_empty_ident)
        .collect::<exn::Result<Vec<_>, _>>()?;
    Ok(Some(names.join(".")))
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
                let req_ns = show_schema(&schema)?;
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
                let req_ns = show_schema(&schema)?;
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

    pub(crate) fn bind_show(&mut self, show: ShowStatement) -> exn::Result<SqlStatement, SqlError> {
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
