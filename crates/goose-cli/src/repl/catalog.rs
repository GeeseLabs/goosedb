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

//! Cached local and remote catalog metadata snapshots used by REPL completion and TUI explorer.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use serde_json::Value;

use crate::repl::complete::Completion;
use crate::repl::complete::CompletionKind;
use crate::repl::complete::completion_with_detail;
use crate::repl::complete::plural;
use crate::repl::complete::starts;
use crate::repl::ident::split_dotted_first;

pub const REMOTE_DISCOVERY_SQL: &str = "\
SELECT 'catalog' AS kind, catalog_name, '' AS schema_name, '' AS table_name, '' AS column_name, catalog_type AS detail, CAST(0 AS BIGINT) AS ord FROM system.catalogs \
UNION ALL \
SELECT 'schema' AS kind, catalog_name, schema_name, '' AS table_name, '' AS column_name, '' AS detail, CAST(0 AS BIGINT) AS ord FROM system.schemas \
UNION ALL \
SELECT 'table' AS kind, catalog_name, schema_name, table_name, '' AS column_name, format AS detail, CAST(0 AS BIGINT) AS ord FROM system.tables \
UNION ALL \
SELECT 'column' AS kind, catalog_name, schema_name, table_name, column_name, data_type AS detail, ordinal_position AS ord FROM system.columns \
ORDER BY 1, 2, 3, 4, 7";

fn ident(part: &str) -> String {
    if part.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
        && part.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        part.to_owned()
    } else {
        format!("\"{}\"", part.replace('"', "\"\""))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RemoteCatalogKind {
    Memory,
    IcebergLike,
    Other,
}

impl RemoteCatalogKind {
    fn from_detail(detail: &str) -> Self {
        if detail.eq_ignore_ascii_case("memory") {
            Self::Memory
        } else if matches!(detail, "cas" | "iceberg" | "iceberg_rest") {
            Self::IcebergLike
        } else {
            Self::Other
        }
    }
}

fn format_remote_table_name(
    catalog_name: &str,
    catalog_kind: Option<RemoteCatalogKind>,
    schema_name: &str,
    table_name: &str,
) -> (String, usize) {
    let leaf = ident(table_name);
    if catalog_name.eq_ignore_ascii_case("memory")
        && (schema_name.is_empty() || schema_name.eq_ignore_ascii_case("default"))
    {
        return (leaf, 0);
    }
    if (schema_name.is_empty() || schema_name.eq_ignore_ascii_case("default"))
        && catalog_kind != Some(RemoteCatalogKind::IcebergLike)
    {
        let fq = format!("{}.{leaf}", ident(catalog_name));
        let offset = fq.len() - leaf.len();
        return (fq, offset);
    }
    if catalog_kind == Some(RemoteCatalogKind::IcebergLike) {
        let raw_ns = if schema_name.is_empty() {
            "default".to_owned()
        } else {
            schema_name.replace('.', "\x1f")
        };
        let fq = format!("{}.{}.{leaf}", ident(catalog_name), ident(&raw_ns));
        let offset = fq.len() - leaf.len();
        return (fq, offset);
    }
    let ns = schema_name
        .split('.')
        .map(ident)
        .collect::<Vec<_>>()
        .join(".");
    let fq = format!("{}.{ns}.{leaf}", ident(catalog_name));
    let offset = fq.len() - leaf.len();
    (fq, offset)
}

#[derive(Clone, Default, Debug)]
pub struct CatalogSnapshot {
    pub(crate) databases: Vec<String>,
    pub tables: Vec<String>,
    pub columns_by_table: BTreeMap<String, Vec<String>>,
    pub(crate) column_types_by_table: BTreeMap<String, Vec<(String, String)>>,
    pub(crate) all_columns: Vec<String>,
    short_name_offsets: BTreeMap<String, usize>,
}

impl CatalogSnapshot {
    pub fn local(session: &goose_dataframe::Session) -> Self {
        let metadata = session.catalog_metadata();
        let mut short_name_offsets = BTreeMap::new();
        let mut entries = Vec::with_capacity(metadata.tables.len());
        let mut typed = BTreeMap::new();
        for (parts, schema) in metadata.tables {
            let Some(leaf) = parts.last() else { continue };
            let leaf_ident = ident(leaf);
            let name = parts
                .iter()
                .map(|part| ident(part))
                .collect::<Vec<_>>()
                .join(".");
            short_name_offsets.insert(name.clone(), name.len() - leaf_ident.len());
            let col_types: Vec<(String, String)> = schema
                .fields
                .iter()
                .map(|f| {
                    (
                        f.name.clone(),
                        goose_control::catalog::format_data_type(&f.data_type).to_ascii_lowercase(),
                    )
                })
                .collect();
            let col_names = schema.fields.into_iter().map(|f| f.name).collect();
            typed.insert(name.clone(), col_types);
            entries.push((name, col_names));
        }
        let mut snapshot = Self::new(metadata.databases, entries);
        snapshot.column_types_by_table = typed;
        snapshot.short_name_offsets = short_name_offsets;
        snapshot
    }

    pub fn remote(response: &Value) -> Self {
        let rows = response["rows"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let mut catalog_types: BTreeMap<&str, RemoteCatalogKind> = BTreeMap::new();
        let mut databases_set: BTreeSet<String> = BTreeSet::new();
        for row in rows {
            let Some(kind) = row.get(0).and_then(Value::as_str) else {
                continue;
            };
            let Some(catalog) = row.get(1).and_then(Value::as_str).filter(|s| !s.is_empty()) else {
                continue;
            };
            let detail = row.get(5).and_then(Value::as_str).unwrap_or("");
            match kind {
                "catalog" => {
                    let catalog_kind = RemoteCatalogKind::from_detail(detail);
                    catalog_types.insert(catalog, catalog_kind);
                    if !catalog.eq_ignore_ascii_case("memory")
                        && catalog_kind != RemoteCatalogKind::Memory
                    {
                        databases_set.insert(catalog.to_owned());
                    }
                }
                "schema" if !catalog.eq_ignore_ascii_case("memory") => {
                    databases_set.insert(catalog.to_owned());
                }
                _ => {}
            }
        }

        let mut tables: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let mut typed: BTreeMap<String, Vec<(String, String)>> = BTreeMap::new();
        let mut short_name_offsets: BTreeMap<String, usize> = BTreeMap::new();
        for row in rows {
            let Some(kind) = row.get(0).and_then(Value::as_str) else {
                continue;
            };
            if !matches!(kind, "table" | "column") {
                continue;
            }
            let Some(catalog) = row.get(1).and_then(Value::as_str).filter(|s| !s.is_empty()) else {
                continue;
            };
            let schema = row.get(2).and_then(Value::as_str).unwrap_or("");
            let Some(table) = row.get(3).and_then(Value::as_str).filter(|s| !s.is_empty()) else {
                continue;
            };
            if !catalog.eq_ignore_ascii_case("memory") {
                databases_set.insert(catalog.to_owned());
            }
            let cat_kind = catalog_types.get(catalog).copied();
            let (fq, leaf_offset) = format_remote_table_name(catalog, cat_kind, schema, table);
            if kind == "table" {
                tables.entry(fq.clone()).or_default();
                typed.entry(fq.clone()).or_default();
                short_name_offsets.insert(fq, leaf_offset);
            } else if let Some(col) = row.get(4).and_then(Value::as_str).filter(|s| !s.is_empty()) {
                let dtype = row
                    .get(5)
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_ascii_lowercase();
                short_name_offsets.entry(fq.clone()).or_insert(leaf_offset);
                tables.entry(fq.clone()).or_default().push(col.to_owned());
                typed.entry(fq).or_default().push((col.to_owned(), dtype));
            }
        }
        let mut snapshot = Self::new(databases_set.into_iter().collect(), tables);
        snapshot.column_types_by_table = typed;
        snapshot.short_name_offsets = short_name_offsets;
        snapshot
    }

    pub(crate) fn table_completions(&self, prefix: &str) -> Vec<Completion> {
        let mut namespaces: BTreeMap<String, (BTreeSet<String>, usize)> = BTreeMap::new();
        let mut direct_tables: Vec<Completion> = Vec::new();

        for name in &self.tables {
            let (head, rest) = split_dotted_first(name);
            if let Some(tail) = rest {
                let entry = namespaces.entry(head.to_owned()).or_default();
                entry.1 += 1;
                let (child, deeper) = split_dotted_first(tail);
                if deeper.is_some() {
                    entry.0.insert(child.to_owned());
                }
            } else if starts(name, prefix) {
                direct_tables.push(completion_with_detail(
                    name.clone(),
                    CompletionKind::Table,
                    self.table_col_detail(name),
                ));
            }
        }

        let mut result: Vec<Completion> = Vec::new();
        for (ns, (schemas, table_count)) in namespaces {
            if starts(&ns, prefix) {
                let detail = if !schemas.is_empty() {
                    format!(
                        "{} {}, {} {}",
                        schemas.len(),
                        plural(schemas.len(), "schema", "schemas"),
                        table_count,
                        plural(table_count, "table", "tables")
                    )
                } else {
                    format!("{table_count} {}", plural(table_count, "table", "tables"))
                };
                result.push(Completion {
                    display: format!("{ns}."),
                    replacement: format!("{ns}."),
                    kind: CompletionKind::Namespace,
                    detail,
                    expandable: true,
                });
            }
        }
        result.extend(direct_tables);

        // When the user types a non-empty leaf prefix (e.g. `nat` -> `sample.tpch.nation`),
        // keep direct leaf shortcuts accessible alongside top-level namespaces.
        if !prefix.is_empty() {
            for name in &self.tables {
                if split_dotted_first(name).1.is_none() {
                    continue;
                }
                let leaf = self.short_name(name);
                if !starts(leaf, prefix) {
                    continue;
                }
                // Local names retain their catalog and namespace even when the user
                // searches by leaf. The suggested SQL must work in the active workspace.
                let replacement = if self.short_name_offsets.contains_key(name) {
                    name
                } else {
                    leaf
                };
                let col_detail = self.table_col_detail(name);
                result.push(completion_with_detail(
                    replacement.to_owned(),
                    CompletionKind::Table,
                    col_detail,
                ));
            }
        }

        result
    }

    pub(crate) fn table_col_detail(&self, name: &str) -> String {
        self.column_types_by_table
            .get(name)
            .filter(|cols| !cols.is_empty())
            .map(|cols| format!("{} cols", cols.len()))
            .unwrap_or_default()
    }

    pub(crate) fn column_type(&self, table: Option<&str>, col: &str) -> String {
        if let Some(tbl) = table
            && let Some(cols) = self.column_types_by_table.get(tbl)
            && let Some((_, dtype)) = cols.iter().find(|(name, _)| name.eq_ignore_ascii_case(col))
        {
            return dtype.clone();
        }
        for cols in self.column_types_by_table.values() {
            if let Some((_, dtype)) = cols.iter().find(|(name, _)| name.eq_ignore_ascii_case(col))
                && !dtype.is_empty()
            {
                return dtype.clone();
            }
        }
        String::new()
    }

    pub(crate) fn short_name<'a>(&'a self, name: &'a str) -> &'a str {
        self.short_name_offsets
            .get(name)
            .and_then(|&offset| name.get(offset..))
            .unwrap_or_else(|| name.rsplit_once('.').map_or(name, |(_, short)| short))
    }

    pub fn new(
        databases: Vec<String>,
        entries: impl IntoIterator<Item = (String, Vec<String>)>,
    ) -> Self {
        let columns_by_table: BTreeMap<_, _> = entries.into_iter().collect();
        let tables: Vec<String> = columns_by_table.keys().cloned().collect();
        let column_types_by_table: BTreeMap<String, Vec<(String, String)>> = columns_by_table
            .iter()
            .map(|(table, cols)| {
                (
                    table.clone(),
                    cols.iter().map(|c| (c.clone(), String::new())).collect(),
                )
            })
            .collect();
        let all_columns: BTreeSet<_> = columns_by_table.values().flatten().cloned().collect();
        Self {
            databases,
            tables,
            columns_by_table,
            column_types_by_table,
            all_columns: all_columns.into_iter().collect(),
            short_name_offsets: BTreeMap::new(),
        }
    }
}
