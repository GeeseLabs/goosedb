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

use super::complete::Completion;
use super::complete::CompletionKind;
use super::complete::completion_with_detail;
use super::complete::plural;
use super::complete::starts;
use super::ident::split_dotted_first;

#[derive(Clone, Default, Debug)]
pub struct CatalogSnapshot {
    pub(crate) databases: Vec<String>,
    pub tables: Vec<String>,
    pub columns_by_table: BTreeMap<String, Vec<String>>,
    pub(crate) column_types_by_table: BTreeMap<String, Vec<(String, String)>>,
    pub(crate) all_columns: Vec<String>,
    short_names: BTreeMap<String, String>,
}

impl CatalogSnapshot {
    pub(crate) fn catalogs(&self) -> &[String] {
        &self.databases
    }

    pub fn local(session: &goose_dataframe::Session) -> Self {
        fn ident(part: &str) -> String {
            if part.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
                && part.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
            {
                part.to_owned()
            } else {
                format!("\"{}\"", part.replace('"', "\"\""))
            }
        }
        let metadata = session.catalog_metadata();
        let mut short_names = BTreeMap::new();
        let mut entries = Vec::with_capacity(metadata.tables.len());
        let mut typed = BTreeMap::new();
        for (parts, schema) in metadata.tables {
            let Some(leaf) = parts.last() else { continue };
            let name = parts
                .iter()
                .map(|part| ident(part))
                .collect::<Vec<_>>()
                .join(".");
            short_names.insert(name.clone(), ident(leaf));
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
        snapshot.short_names = short_names;
        snapshot
    }

    pub fn remote(view: &Value) -> Self {
        let databases = view["catalogs"]
            .as_object()
            .into_iter()
            .flatten()
            .map(|(key, _)| key.clone())
            .collect();
        let mut tables: BTreeMap<_, _> = BTreeMap::new();
        let mut typed: BTreeMap<String, Vec<(String, String)>> = BTreeMap::new();
        for entry in view["tables"].as_array().into_iter().flatten() {
            let Some(name) = entry["name"].as_str().map(str::to_owned) else {
                continue;
            };
            let mut cols = Vec::new();
            let mut col_types = Vec::new();
            for field in entry["schema_fields"].as_array().into_iter().flatten() {
                if let Some(fname) = field["name"].as_str() {
                    cols.push(fname.to_owned());
                    let dtype = field["data_type"]
                        .as_str()
                        .unwrap_or("")
                        .to_ascii_lowercase();
                    col_types.push((fname.to_owned(), dtype));
                }
            }
            typed.insert(name.clone(), col_types);
            tables.insert(name, cols);
        }
        let mut short_names = BTreeMap::new();
        for name in view["catalogs"]
            .as_object()
            .into_iter()
            .flatten()
            .filter_map(|(_, members)| members.as_array())
            .flatten()
            .filter_map(Value::as_str)
        {
            if let std::collections::btree_map::Entry::Vacant(entry) = tables.entry(name.to_owned())
            {
                entry.insert(Vec::new());
                short_names.insert(
                    name.to_owned(),
                    name.rsplit('.').next().unwrap_or(name).to_owned(),
                );
            }
        }
        let mut snapshot = Self::new(databases, tables);
        snapshot.column_types_by_table = typed;
        snapshot.short_names = short_names;
        snapshot
    }

    pub(super) fn table_completions(&self, prefix: &str) -> Vec<Completion> {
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
                let replacement = if self.short_names.contains_key(name) {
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

    pub(super) fn table_col_detail(&self, name: &str) -> String {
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
        self.short_names
            .get(name)
            .map(String::as_str)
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
            short_names: BTreeMap::new(),
        }
    }
}
