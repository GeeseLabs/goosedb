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

//! Multiline validation, context-aware completion, catalog snapshots, and SQL tokenization.

#[cfg(feature = "test-utils")]
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::collections::BTreeSet;

pub use lexer::declaration_prefix;
pub use lexer::ends_with_expanded_terminator;
pub use lexer::is_complete;
use serde_json::Value;

use super::lexer;
use super::registry;
use super::registry::ArgCompleter;
use crate::cli::OutputFormat;

const KEYWORDS: &[&str] = &[
    "ALTER",
    "ANALYZE",
    "AND",
    "AS",
    "ASC",
    "MOUNT",
    "BETWEEN",
    "BY",
    "CALL",
    "CASE",
    "CAST",
    "COPY",
    "CREATE",
    "CROSS",
    "DELETE",
    "DESC",
    "DESCRIBE",
    "UNMOUNT",
    "DISTINCT",
    "DROP",
    "ELSE",
    "END",
    "EXCEPT",
    "EXISTS",
    "EXPLAIN",
    "FALSE",
    "FETCH",
    "FILTER",
    "FIRST",
    "FROM",
    "FULL",
    "GROUP",
    "HAVING",
    "ILIKE",
    "IN",
    "INNER",
    "INSERT",
    "INTERSECT",
    "INTO",
    "IS",
    "JOIN",
    "LAST",
    "LEFT",
    "LIKE",
    "LIMIT",
    "NOT",
    "NULL",
    "NULLS",
    "OFFSET",
    "ON",
    "OPTIMIZE",
    "OR",
    "ORDER",
    "OUTER",
    "OVER",
    "PARTITION",
    "QUALIFY",
    "REPLACE",
    "RIGHT",
    "ROWS",
    "SELECT",
    "SET",
    "SHOW",
    "SUMMARIZE",
    "TABLE",
    "TABLES",
    "THEN",
    "TRUE",
    "TRY_CAST",
    "UNION",
    "UNNEST",
    "UPDATE",
    "USE",
    "USING",
    "VALUES",
    "WHEN",
    "WHERE",
    "WINDOW",
    "WITH",
];

const FUNCTIONS: &[&str] = &[
    "ABS",
    "ANY_VALUE",
    "APPROX_COUNT_DISTINCT",
    "ARG_MAX",
    "ARG_MIN",
    "ARRAY_AGG",
    "ARRAY_LENGTH",
    "AVG",
    "BOOL_AND",
    "BOOL_OR",
    "CEIL",
    "CEILING",
    "COALESCE",
    "CONCAT",
    "CONCAT_WS",
    "CONTAINS",
    "COUNT",
    "CURRENT_DATE",
    "CURRENT_TIMESTAMP",
    "DATEADD",
    "DATE_DIFF",
    "DATE_PART",
    "DATE_TRUNC",
    "DENSE_RANK",
    "ENDS_WITH",
    "EXTRACT",
    "FIRST_VALUE",
    "FLOOR",
    "GENERATE_SERIES",
    "GREATEST",
    "HEX",
    "LAG",
    "LAST_VALUE",
    "LEAD",
    "LEAST",
    "LENGTH",
    "LOAD_SAMPLE",
    "LOWER",
    "LPAD",
    "LTRIM",
    "MAX",
    "MEDIAN",
    "MIN",
    "NOW",
    "NULLIF",
    "OCTET_LENGTH",
    "PARSE_JSON",
    "PERCENTILE_CONT",
    "POWER",
    "RANGE",
    "RANK",
    "READ_GOOSE",
    "READ_CSV",
    "READ_ICEBERG",
    "READ_JSONL",
    "READ_PARQUET",
    "READ_TSV",
    "REGEXP_EXTRACT",
    "REGEXP_LIKE",
    "REGEXP_REPLACE",
    "REPEAT",
    "REPLACE",
    "REVERSE",
    "ROUND",
    "ROW_NUMBER",
    "RPAD",
    "RTRIM",
    "SAMPLE",
    "SAMPLE_DATASETS",
    "SAMPLE_QUERIES",
    "SAMPLE_QUERY",
    "SPLIT_PART",
    "SQRT",
    "STARTS_WITH",
    "STDDEV_SAMP",
    "STRFTIME",
    "STRPOS",
    "STRPTIME",
    "STRING_AGG",
    "SUBSTRING",
    "SUM",
    "TRIM",
    "TRY_STRPTIME",
    "UNHEX",
    "UPPER",
];

const TABLE_FUNCTIONS: &[&str] = &[
    "READ_PARQUET",
    "READ_CSV",
    "READ_JSON",
    "READ_AVRO",
    "READ_GOOSE",
    "READ_ICEBERG",
    "GENERATE_SERIES",
    "RANGE",
    "SAMPLE",
    "SAMPLE_QUERIES",
    "SAMPLE_DATASETS",
];

pub(crate) fn is_keyword(word: &str) -> bool {
    KEYWORDS.iter().any(|kw| word.eq_ignore_ascii_case(kw))
}

pub(crate) fn is_function(word: &str) -> bool {
    FUNCTIONS.iter().any(|f| word.eq_ignore_ascii_case(f))
        || TABLE_FUNCTIONS.iter().any(|f| word.eq_ignore_ascii_case(f))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompletionKind {
    Namespace,
    Keyword,
    Function,
    Table,
    Column,
    Command,
    Path,
    Value,
}

impl CompletionKind {
    pub(crate) fn badge(self) -> &'static str {
        match self {
            Self::Namespace => "NS ",
            Self::Keyword => "KW ",
            Self::Function => "FN ",
            Self::Table => "TBL",
            Self::Column => "COL",
            Self::Command => "CMD",
            Self::Path => "DIR",
            Self::Value => "VAL",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Completion {
    pub display: String,
    pub replacement: String,
    pub kind: CompletionKind,
    pub detail: String,
    /// True when this candidate opens a deeper completion level (namespace, directory,
    /// argument-taking command, or `.set` key).
    pub expandable: bool,
}

#[derive(Clone, Default, Debug)]
pub struct CatalogSnapshot {
    pub databases: Vec<String>,
    pub tables: Vec<String>,
    pub columns_by_table: BTreeMap<String, Vec<String>>,
    pub column_types_by_table: BTreeMap<String, Vec<(String, String)>>,
    pub all_columns: Vec<String>,
    short_names: BTreeMap<String, String>,
}

impl CatalogSnapshot {
    pub fn catalogs(&self) -> &[String] {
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

    fn table_completions(&self, prefix: &str) -> Vec<Completion> {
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

    fn table_col_detail(&self, name: &str) -> String {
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

#[cfg(feature = "test-utils")]
pub struct GooseReplHelper<'a> {
    pub(super) pending: std::rc::Rc<std::cell::RefCell<String>>,
    catalog: Box<dyn Fn() -> CatalogSnapshot + 'a>,
    pub(super) color: bool,
}

#[cfg(feature = "test-utils")]
impl<'a> GooseReplHelper<'a> {
    pub fn new(catalog: impl Fn() -> CatalogSnapshot + 'a, color: bool) -> Self {
        Self::with_pending(
            catalog,
            color,
            std::rc::Rc::new(std::cell::RefCell::new(String::new())),
        )
    }

    pub fn with_pending(
        catalog: impl Fn() -> CatalogSnapshot + 'a,
        color: bool,
        pending: std::rc::Rc<std::cell::RefCell<String>>,
    ) -> Self {
        Self {
            catalog: Box::new(catalog),
            pending,
            color,
        }
    }
}

/// Extract `(referenced_tables, alias_or_table_lowercase -> canonical_table_name)` from
/// `FROM`/`JOIN` clauses.
fn extract_query_tables(
    sql: &str,
    catalog: &CatalogSnapshot,
) -> (Vec<String>, BTreeMap<String, String>) {
    let mut words: Vec<String> = Vec::new();
    let mut cur = String::new();
    for (start, end, token) in tokens(sql) {
        let text = &sql[start..end];
        match token {
            Token::Word => cur.push_str(text),
            Token::Other if text == "." && !cur.is_empty() => cur.push('.'),
            _ => {
                if !cur.is_empty() {
                    words.push(std::mem::take(&mut cur));
                }
                if token == Token::Other && matches!(text, "," | "(" | ")" | ";") {
                    words.push(text.to_owned());
                }
            }
        }
    }
    if !cur.is_empty() {
        words.push(cur);
    }

    let resolve_table = |raw: &str| -> Option<String> {
        catalog
            .tables
            .iter()
            .find(|t| {
                t.eq_ignore_ascii_case(raw) || catalog.short_name(t).eq_ignore_ascii_case(raw)
            })
            .cloned()
    };

    let mut referenced = Vec::new();
    let mut aliases = BTreeMap::new();
    let mut i = 0;
    while i < words.len() {
        if (words[i].eq_ignore_ascii_case("FROM") || words[i].eq_ignore_ascii_case("JOIN"))
            && let Some(table_tok) = words.get(i + 1)
            && let Some(resolved) = resolve_table(table_tok)
        {
            if !referenced.contains(&resolved) {
                referenced.push(resolved.clone());
            }
            let mut alias_idx = i + 2;
            if words
                .get(alias_idx)
                .is_some_and(|w| w.eq_ignore_ascii_case("AS"))
            {
                alias_idx += 1;
            }
            if let Some(cand) = words.get(alias_idx)
                && !cand.contains('.')
                && !matches!(cand.as_str(), "," | "(" | ")" | ";")
                && !KEYWORDS.iter().any(|kw| cand.eq_ignore_ascii_case(kw))
            {
                aliases.insert(cand.to_ascii_lowercase(), resolved);
            }
        }
        i += 1;
    }
    (referenced, aliases)
}

fn contains_ci(candidate: &str, needle: &str) -> bool {
    !needle.is_empty()
        && candidate
            .to_ascii_lowercase()
            .contains(&needle.to_ascii_lowercase())
}

pub(crate) fn complete_sql(before: &str, catalog: &CatalogSnapshot) -> (usize, Vec<Completion>) {
    let trimmed = before.trim_start();
    let leading = before.len() - trimmed.len();
    if !trimmed.contains('\n') && trimmed.starts_with(['.', '\\']) {
        if let Some((command, rest)) = trimmed.split_once(char::is_whitespace) {
            let value = rest.trim_start();
            let offset = before.len() - value.len();
            let Some(spec) = registry::lookup_command(command) else {
                return (offset, Vec::new());
            };
            match spec.completer {
                ArgCompleter::None => return (offset, Vec::new()),
                ArgCompleter::Path { allow_stdout } => {
                    let quote = value.chars().next().filter(|ch| matches!(ch, '\'' | '"'));
                    let prefix = quote.map_or(value, |ch| &value[ch.len_utf8()..]);
                    let mut choices = paths(prefix, quote);
                    if allow_stdout && quote.is_none() && starts("stdout", value) {
                        choices.insert(0, completion("stdout".into(), CompletionKind::Value));
                    }
                    return (offset + quote.map_or(0, char::len_utf8), choices);
                }
                ArgCompleter::Format => {
                    return (
                        offset,
                        matches(
                            OutputFormat::names().iter().copied(),
                            value,
                            false,
                            CompletionKind::Value,
                        ),
                    );
                }
                ArgCompleter::Values(options) => {
                    return (
                        offset,
                        matches(options.iter().copied(), value, false, CompletionKind::Value),
                    );
                }
                ArgCompleter::Setting => {
                    if spec.id == registry::CommandId::Set
                        && let Some((key, rest)) = value.split_once(char::is_whitespace)
                    {
                        let val_prefix = rest.trim_start();
                        let val_offset = before.len() - val_prefix.len();
                        let options = registry::setting_value_choices(key.trim());
                        return (
                            val_offset,
                            matches(
                                options.iter().copied(),
                                val_prefix,
                                false,
                                CompletionKind::Value,
                            ),
                        );
                    }
                    let mut items = matches(
                        registry::SETTINGS.iter().map(|s| s.key),
                        value,
                        false,
                        CompletionKind::Value,
                    );
                    for item in &mut items {
                        item.expandable = spec.id == registry::CommandId::Set
                            && registry::setting_has_choices(&item.replacement);
                        if let Some(setting) = registry::lookup_setting(&item.replacement) {
                            item.detail = setting.summary.to_owned();
                        }
                    }
                    return (offset, items);
                }
                ArgCompleter::Command => {
                    return (
                        offset,
                        matches(
                            registry::command_tokens(),
                            value,
                            false,
                            CompletionKind::Command,
                        ),
                    );
                }
                ArgCompleter::Catalog => {
                    return (offset, complete_catalog_target(value, catalog));
                }
                ArgCompleter::Table => {
                    let mut choices = if spec.id == registry::CommandId::Tables {
                        matches(
                            catalog.tables.iter().map(|table| catalog.short_name(table)),
                            value,
                            false,
                            CompletionKind::Table,
                        )
                    } else if let Some((qualifier, tail)) = value.rsplit_once('.') {
                        complete_qualified(qualifier, tail, catalog, &BTreeMap::new(), false)
                    } else {
                        catalog.table_completions(value)
                    };
                    let mut seen = BTreeSet::new();
                    choices.retain(|choice| seen.insert(choice.replacement.clone()));
                    return (offset, choices);
                }
            }
        }
        let mut cmds = matches(
            registry::command_tokens(),
            trimmed,
            false,
            CompletionKind::Command,
        );
        for cmd in &mut cmds {
            cmd.expandable = command_accepts_args(&cmd.replacement);
        }
        return (leading, cmds);
    }

    if let Some(start) = open_string(before) {
        return (start, paths(&before[start..], Some('\'')));
    }
    let start = before
        .char_indices()
        .rev()
        .find(|(_, ch)| !ch.is_alphanumeric() && !matches!(ch, '_' | '.' | '$'))
        .map_or(0, |(i, c)| i + c.len_utf8());
    let prefix = &before[start..];
    let previous = before[..start].split_whitespace().last().unwrap_or("");
    if previous.eq_ignore_ascii_case("USE") {
        return (start, complete_catalog_target(prefix, catalog));
    }
    let expect_table = [
        "FROM",
        "JOIN",
        "INTO",
        "TABLE",
        "DESCRIBE",
        "DESC",
        "SUMMARIZE",
        "OPTIMIZE",
        "UNMOUNT",
    ]
    .iter()
    .any(|word| previous.eq_ignore_ascii_case(word));
    let (referenced_tables, aliases) = extract_query_tables(before, catalog);
    if let Some((qualifier, tail)) = prefix.rsplit_once('.') {
        return (
            start,
            complete_qualified(qualifier, tail, catalog, &aliases, true),
        );
    }
    if previous.eq_ignore_ascii_case("USE") || previous.eq_ignore_ascii_case("UNMOUNT") {
        return (
            start,
            matches(
                catalog.databases.iter().map(String::as_str),
                prefix,
                false,
                CompletionKind::Namespace,
            ),
        );
    }
    if expect_table {
        let mut result = catalog.table_completions(prefix);
        result.extend(matches(
            TABLE_FUNCTIONS.iter().copied(),
            prefix,
            true,
            CompletionKind::Function,
        ));
        if result.is_empty() && prefix.len() >= 2 {
            for name in &catalog.tables {
                if contains_ci(name, prefix) {
                    result.push(completion_with_detail(
                        name.clone(),
                        CompletionKind::Table,
                        catalog.table_col_detail(name),
                    ));
                }
            }
        }
        let mut seen = BTreeSet::new();
        result.retain(|item| seen.insert(item.replacement.clone()));
        return (start, result);
    }
    let mut result = Vec::new();
    // Prioritize columns from tables referenced in FROM/JOIN clauses.
    for table in &referenced_tables {
        if let Some(cols) = catalog.columns_by_table.get(table) {
            result.extend(matches(
                cols.iter().map(String::as_str),
                prefix,
                false,
                CompletionKind::Column,
            ));
        }
    }
    if !prefix.is_empty() {
        result.extend(matches(
            catalog.all_columns.iter().map(String::as_str),
            prefix,
            false,
            CompletionKind::Column,
        ));
    }
    result.extend(catalog.table_completions(prefix));
    result.extend(matches(
        KEYWORDS.iter().copied(),
        prefix,
        true,
        CompletionKind::Keyword,
    ));
    result.extend(matches(
        FUNCTIONS.iter().copied(),
        prefix,
        true,
        CompletionKind::Function,
    ));
    // Substring fallback when no prefix matched (e.g. `price` -> `l_extendedprice`).
    if result.is_empty() && prefix.len() >= 2 {
        for table in &referenced_tables {
            if let Some(cols) = catalog.columns_by_table.get(table) {
                for col in cols {
                    if contains_ci(col, prefix) {
                        result.push(completion(col.clone(), CompletionKind::Column));
                    }
                }
            }
        }
        for col in &catalog.all_columns {
            if contains_ci(col, prefix) {
                result.push(completion(col.clone(), CompletionKind::Column));
            }
        }
    }
    let mut seen = BTreeSet::new();
    result.retain(|item| seen.insert(item.replacement.clone()));
    let primary_table = referenced_tables.first().map(String::as_str);
    for item in &mut result {
        if item.kind == CompletionKind::Column && item.detail.is_empty() {
            item.detail = catalog.column_type(primary_table, &item.replacement);
        }
    }
    (start, result)
}

#[cfg(feature = "test-utils")]
impl GooseReplHelper<'_> {
    pub fn complete_line(&self, current: &str) -> (usize, Vec<Completion>) {
        let pending = self.pending.borrow();
        if pending.is_empty() {
            self.candidates(current)
        } else {
            let mut full = String::with_capacity(pending.len() + current.len());
            full.push_str(&pending);
            full.push_str(current);
            let (start, items) = self.candidates(&full);
            let rel = start.saturating_sub(pending.len()).min(current.len());
            (rel, items)
        }
    }

    pub fn candidates(&self, before: &str) -> (usize, Vec<Completion>) {
        let catalog = (self.catalog)();
        complete_sql(before, &catalog)
    }

    pub fn highlight<'l>(&self, line: &'l str, pos: usize) -> Cow<'l, str> {
        if !self.color || line.is_empty() {
            return Cow::Borrowed(line);
        }
        if line.trim_start().starts_with(['.', '\\']) {
            let start = line.len() - line.trim_start().len();
            let end = line[start..]
                .find(char::is_whitespace)
                .map_or(line.len(), |n| start + n);
            return Cow::Owned(format!(
                "{}\x1b[36m{}\x1b[0m{}",
                &line[..start],
                &line[start..end],
                &line[end..]
            ));
        }
        let brackets = bracket_pair(line, pos);
        let mut out = String::with_capacity(line.len());
        for (start, end, token) in tokens(line) {
            let text = &line[start..end];
            let style = match token {
                Token::Word
                    if KEYWORDS
                        .iter()
                        .chain(FUNCTIONS)
                        .any(|word| text.eq_ignore_ascii_case(word)) =>
                {
                    "\x1b[36m"
                }
                Token::Number => "\x1b[33m",
                Token::String | Token::OpenString => "\x1b[32m",
                Token::Comment => "\x1b[2m",
                Token::Other if brackets.is_some_and(|(a, b)| start == a || start == b) => {
                    "\x1b[1;34m"
                }
                _ => "",
            };
            out.push_str(style);
            out.push_str(text);
            if !style.is_empty() {
                out.push_str("\x1b[0m");
            }
        }
        Cow::Owned(out)
    }
}

fn completion(replacement: String, kind: CompletionKind) -> Completion {
    let detail = match kind {
        CompletionKind::Command => registry::description(&replacement)
            .unwrap_or_default()
            .to_owned(),
        CompletionKind::Function => "function".to_owned(),
        CompletionKind::Keyword => "keyword".to_owned(),
        _ => String::new(),
    };
    completion_with_detail(replacement, kind, detail)
}

fn complete_catalog_target(prefix: &str, catalog: &CatalogSnapshot) -> Vec<Completion> {
    if let Some((cat, ns_prefix)) = prefix.rsplit_once('.') {
        let mut seen = BTreeSet::new();
        let mut items = Vec::new();
        for table in &catalog.tables {
            let (first, rest) = split_dotted_first(table);
            if !first.eq_ignore_ascii_case(cat) {
                continue;
            }
            if let Some(after_cat) = rest
                && let (ns, Some(_)) = split_dotted_first(after_cat)
                && starts(ns, ns_prefix)
                && seen.insert(ns.to_ascii_lowercase())
            {
                items.push(Completion {
                    display: ns.to_owned(),
                    replacement: format!("{cat}.{ns}"),
                    kind: CompletionKind::Namespace,
                    detail: "namespace".to_owned(),
                    expandable: false,
                });
            }
        }
        return items;
    }
    let mut items = Vec::new();
    let mut seen = BTreeSet::new();
    for name in std::iter::once("memory").chain(catalog.databases.iter().map(String::as_str)) {
        if starts(name, prefix) && seen.insert(name.to_ascii_lowercase()) {
            items.push(Completion {
                display: name.to_owned(),
                replacement: name.to_owned(),
                kind: CompletionKind::Namespace,
                detail: "catalog".to_owned(),
                expandable: false,
            });
        }
    }
    items
}

fn completion_with_detail(replacement: String, kind: CompletionKind, detail: String) -> Completion {
    Completion {
        display: replacement.clone(),
        replacement,
        kind,
        detail,
        expandable: false,
    }
}

/// Completes one hierarchical level below `qualifier.` — direct child namespaces (`NS`),
/// direct child tables (`TBL`), and (when `include_columns` is true) columns of a matching
/// table or alias (`COL`).
fn complete_qualified(
    qualifier: &str,
    tail: &str,
    catalog: &CatalogSnapshot,
    aliases: &BTreeMap<String, String>,
    include_columns: bool,
) -> Vec<Completion> {
    let mut child_namespaces: BTreeMap<String, (String, usize)> = BTreeMap::new();
    let mut direct_tables: BTreeMap<String, Completion> = BTreeMap::new();
    let mut columns: BTreeMap<String, Completion> = BTreeMap::new();
    let alias_target = aliases.get(&qualifier.to_ascii_lowercase());

    for (table, cols) in &catalog.columns_by_table {
        if include_columns
            && (alias_target.is_some_and(|target| target == table)
                || table.eq_ignore_ascii_case(qualifier)
                || catalog.short_name(table).eq_ignore_ascii_case(qualifier))
        {
            let mut hits: Vec<&String> = cols.iter().filter(|c| starts(c, tail)).collect();
            if hits.is_empty() && tail.len() >= 2 {
                hits = cols.iter().filter(|c| contains_ci(c, tail)).collect();
            }
            for col in hits {
                let replacement = format!("{qualifier}.{col}");
                columns.entry(replacement.clone()).or_insert_with(|| {
                    let detail = catalog.column_type(Some(table), col);
                    Completion {
                        display: col.clone(),
                        replacement,
                        kind: CompletionKind::Column,
                        detail,
                        expandable: false,
                    }
                });
            }
        }

        if table
            .get(..qualifier.len())
            .is_some_and(|head| head.eq_ignore_ascii_case(qualifier))
            && table
                .get(qualifier.len()..)
                .is_some_and(|rest| rest.starts_with('.'))
        {
            let canonical_qual = &table[..qualifier.len()];
            let after_dot = &table[qualifier.len() + 1..];
            let (child_seg, deeper) = split_dotted_first(after_dot);
            let seg_matches =
                starts(child_seg, tail) || (tail.len() >= 2 && contains_ci(child_seg, tail));
            if !seg_matches {
                continue;
            }
            if deeper.is_some() {
                let replacement = format!("{canonical_qual}.{child_seg}.");
                let entry = child_namespaces
                    .entry(replacement)
                    .or_insert_with(|| (child_seg.to_owned(), 0));
                entry.1 += 1;
            } else {
                direct_tables
                    .entry(table.clone())
                    .or_insert_with(|| Completion {
                        display: child_seg.to_owned(),
                        replacement: table.clone(),
                        kind: CompletionKind::Table,
                        detail: catalog.table_col_detail(table),
                        expandable: false,
                    });
            }
        }
    }

    let mut items =
        Vec::with_capacity(child_namespaces.len() + direct_tables.len() + columns.len());
    for (replacement, (seg, count)) in child_namespaces {
        items.push(Completion {
            display: format!("{seg}."),
            replacement,
            kind: CompletionKind::Namespace,
            detail: format!("{count} {}", plural(count, "table", "tables")),
            expandable: true,
        });
    }
    items.extend(direct_tables.into_values());
    items.extend(columns.into_values());
    items
}

fn split_dotted_first(name: &str) -> (&str, Option<&str>) {
    let mut in_quotes = false;
    let bytes = name.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'"' => in_quotes = !in_quotes,
            b'.' if !in_quotes => return (&name[..i], Some(&name[i + 1..])),
            _ => {}
        }
        i += 1;
    }
    (name, None)
}

fn plural<'a>(count: usize, singular: &'a str, plural: &'a str) -> &'a str {
    if count == 1 { singular } else { plural }
}

pub(crate) fn command_accepts_args(name: &str) -> bool {
    registry::lookup_command(name).is_some_and(|spec| spec.accepts_args)
}

pub(crate) fn command_requires_arg(name: &str) -> bool {
    registry::lookup_command(name).is_some_and(|spec| spec.requires_arg)
}

pub(crate) fn command_completes_path(name: &str) -> bool {
    registry::lookup_command(name)
        .is_some_and(|spec| matches!(spec.completer, ArgCompleter::Path { .. }))
}

/// Returns true when completing at the end of `before` would scan the host filesystem.
pub(crate) fn is_path_completion_context(before: &str) -> bool {
    let trimmed = before.trim_start();
    if !trimmed.contains('\n') && trimmed.starts_with(['.', '\\']) {
        if let Some((command, _)) = trimmed.split_once(char::is_whitespace) {
            return command_completes_path(command);
        }
        return false;
    }
    open_string(before).is_some()
}

/// Returns a short breadcrumb describing the active hierarchical completion level
/// (e.g. `sample.tpch.`, `.set format`, `data/sub/`), or an empty string at top level.
pub(crate) fn completion_scope(before: &str) -> String {
    let trimmed = before.trim_start();
    if !trimmed.contains('\n') && trimmed.starts_with(['.', '\\']) {
        if let Some((cmd, rest)) = trimmed.split_once(char::is_whitespace) {
            let value = rest.trim_start();
            if let Some(spec) = registry::lookup_command(cmd) {
                match spec.completer {
                    ArgCompleter::Setting => {
                        if spec.id == registry::CommandId::Set
                            && let Some((key, _)) = value.split_once(char::is_whitespace)
                        {
                            return format!(".set {}", key.trim());
                        }
                    }
                    ArgCompleter::Path { .. } => {
                        let quote = value.chars().next().filter(|ch| matches!(ch, '\'' | '"'));
                        let prefix = quote.map_or(value, |ch| &value[ch.len_utf8()..]);
                        if let Some((dir, _)) = prefix.rsplit_once('/') {
                            return format!("{dir}/");
                        }
                    }
                    ArgCompleter::Table | ArgCompleter::Catalog => {
                        if let Some((qual, _)) = value.rsplit_once('.') {
                            return format!("{qual}.");
                        }
                    }
                    _ => {}
                }
            }
            return cmd.to_owned();
        }
        return String::new();
    }
    if let Some(start) = open_string(before) {
        let prefix = &before[start..];
        if let Some((dir, _)) = prefix.rsplit_once('/') {
            return format!("{dir}/");
        }
        return String::new();
    }
    let start = before
        .char_indices()
        .rev()
        .find(|(_, ch)| !ch.is_alphanumeric() && !matches!(ch, '_' | '.' | '$'))
        .map_or(0, |(i, c)| i + c.len_utf8());
    let prefix = &before[start..];
    if let Some((qualifier, _)) = prefix.rsplit_once('.') {
        return format!("{qualifier}.");
    }
    String::new()
}

fn starts(value: &str, prefix: &str) -> bool {
    value
        .get(..prefix.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
        || (!prefix.is_ascii() && value.to_lowercase().starts_with(&prefix.to_lowercase()))
}

fn matches<'a>(
    values: impl IntoIterator<Item = &'a str>,
    prefix: &str,
    match_case: bool,
    kind: CompletionKind,
) -> Vec<Completion> {
    let lowercase = match_case
        && prefix
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_lowercase);
    let mut items: Vec<Completion> = values
        .into_iter()
        .filter(|value| starts(value, prefix))
        .map(|value| {
            completion(
                if lowercase {
                    value.to_ascii_lowercase()
                } else {
                    value.to_owned()
                },
                kind,
            )
        })
        .collect();
    if !prefix.is_empty() {
        items.sort_by_key(|item| usize::from(!item.replacement.eq_ignore_ascii_case(prefix)));
    }
    items
}

const MAX_PATH_COMPLETIONS: usize = 256;

fn paths(prefix: &str, quote: Option<char>) -> Vec<Completion> {
    let (directory, name) = prefix
        .rsplit_once('/')
        .map_or(("", prefix), |(dir, name)| (&prefix[..dir.len() + 1], name));
    let folder = if directory.is_empty() {
        std::path::PathBuf::from(".")
    } else {
        registry::resolve_path(&registry::unescape_path(directory, quote))
    };
    let Ok(entries) = std::fs::read_dir(folder) else {
        return Vec::new();
    };
    let name = registry::unescape_path(name, quote);
    let mut result = Vec::new();
    for entry in entries.flatten() {
        let Ok(filename) = entry.file_name().into_string() else {
            continue;
        };
        if !filename.starts_with(name.as_ref()) || (name.is_empty() && filename.starts_with('.')) {
            continue;
        }
        let is_dir = match entry.file_type() {
            Ok(ft) if ft.is_symlink() => entry.path().is_dir(),
            Ok(ft) => ft.is_dir(),
            Err(_) => entry.path().is_dir(),
        };
        let display = if is_dir {
            format!("{filename}/")
        } else {
            filename.clone()
        };
        let detail = if is_dir {
            "dir".to_owned()
        } else {
            std::path::Path::new(&filename)
                .extension()
                .and_then(|ext| ext.to_str())
                .map(str::to_ascii_lowercase)
                .unwrap_or_else(|| "file".to_owned())
        };
        let candidate = if let Some(quote) = quote {
            filename.replace(quote, &format!("{quote}{quote}"))
        } else {
            filename
        };
        let suffix = if is_dir { "/" } else { "" };
        result.push(Completion {
            display,
            replacement: format!("{directory}{candidate}{suffix}"),
            kind: CompletionKind::Path,
            detail,
            expandable: is_dir,
        });
        if result.len() >= MAX_PATH_COMPLETIONS {
            break;
        }
    }
    result.sort_unstable_by(|a, b| {
        b.expandable
            .cmp(&a.expandable)
            .then_with(|| a.display.cmp(&b.display))
    });
    result
}

fn open_string(input: &str) -> Option<usize> {
    tokens(input).last().and_then(|(start, end, token)| {
        (end == input.len() && token == Token::OpenString && input[start..].starts_with('\''))
            .then_some(start + 1)
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Token {
    Word,
    Number,
    String,
    OpenString,
    Comment,
    Other,
}

pub(crate) fn tokens(input: &str) -> impl Iterator<Item = (usize, usize, Token)> + '_ {
    let mut pos = 0;
    std::iter::from_fn(move || {
        let start = pos;
        let rest = input.get(pos..)?.as_bytes();
        let first = *rest.first()?;
        let (len, token) = if rest.starts_with(b"--") {
            (
                rest.iter()
                    .position(|&b| matches!(b, b'\n' | b'\r'))
                    .unwrap_or(rest.len()),
                Token::Comment,
            )
        } else if rest.starts_with(b"/*") {
            let mut depth = 1;
            let mut i = 2;
            while i + 1 < rest.len() && depth > 0 {
                match &rest[i..i + 2] {
                    b"/*" => {
                        depth += 1;
                        i += 2;
                    }
                    b"*/" => {
                        depth -= 1;
                        i += 2;
                    }
                    _ => i += 1,
                }
            }
            (if depth == 0 { i } else { rest.len() }, Token::Comment)
        } else if matches!(first, b'\'' | b'"' | b'`') {
            let mut i = 1;
            let mut token = Token::OpenString;
            while i < rest.len() {
                if rest[i] == first {
                    if rest.get(i + 1) == Some(&first) {
                        i += 2;
                        continue;
                    }
                    token = Token::String;
                    i += 1;
                    break;
                }
                i += 1;
            }
            (i, token)
        } else if first.is_ascii_digit() {
            (
                rest.iter()
                    .take_while(|b| b.is_ascii_digit() || **b == b'.')
                    .count(),
                Token::Number,
            )
        } else if input[pos..].starts_with(|ch: char| ch.is_alphanumeric() || ch == '_') {
            let end = input[pos..].find(|ch: char| !ch.is_alphanumeric() && ch != '_');
            (end.unwrap_or(rest.len()), Token::Word)
        } else {
            (input[pos..].chars().next()?.len_utf8(), Token::Other)
        };
        pos += len;
        Some((start, pos, token))
    })
}

pub fn first_sql_word(input: &str) -> Option<&str> {
    let (start, end, token) = tokens(input).find(|&(start, end, token)| {
        token != Token::Comment && !input[start..end].trim().is_empty()
    })?;
    (token == Token::Word).then(|| &input[start..end])
}

pub(crate) fn bracket_pair(line: &str, cursor: usize) -> Option<(usize, usize)> {
    let brackets = b"()[]{}";
    let focus = [Some(cursor), cursor.checked_sub(1)]
        .into_iter()
        .flatten()
        .find(|&pos| {
            line.as_bytes()
                .get(pos)
                .is_some_and(|b| brackets.contains(b))
        })?;
    let mut stack = Vec::new();
    for (start, end, token) in tokens(line) {
        if token != Token::Other || end != start + 1 {
            continue;
        }
        let byte = line.as_bytes()[start];
        if let Some(kind) = brackets.iter().position(|b| *b == byte) {
            if kind % 2 == 0 {
                stack.push((kind, start));
            } else if let Some((open, at)) = stack.pop()
                && kind == open + 1
                && (at == focus || start == focus)
            {
                return Some((at, start));
            }
        }
    }
    None
}
