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

//! Multiline validation, completion, history hints and terminal highlighting.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::collections::BTreeSet;

use rustyline::Context;
use rustyline::Helper;
use rustyline::completion::Completer;
use rustyline::completion::Pair;
use rustyline::highlight::CmdKind;
use rustyline::highlight::Highlighter;
use rustyline::hint::Hinter;
use rustyline::hint::HistoryHinter;
use rustyline::validate::Validator;
use serde_json::Value;

use super::commands;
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
    "DBGEN",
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
    "TPCH",
    "TPCH_QUERIES",
    "TRIM",
    "TRY_STRPTIME",
    "UNHEX",
    "UPPER",
];

#[derive(Clone, Default)]
pub struct CatalogSnapshot {
    pub databases: Vec<String>,
    pub tables: Vec<String>,
    pub columns_by_table: BTreeMap<String, Vec<String>>,
    pub all_columns: Vec<String>,
    short_names: BTreeMap<String, String>,
}

impl CatalogSnapshot {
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
        for (parts, schema) in metadata.tables {
            let Some(leaf) = parts.last() else { continue };
            let name = parts
                .iter()
                .map(|part| ident(part))
                .collect::<Vec<_>>()
                .join(".");
            short_names.insert(name.clone(), ident(leaf));
            entries.push((name, schema.fields.into_iter().map(|f| f.name).collect()));
        }
        let mut snapshot = Self::new(metadata.databases, entries);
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
        let mut tables: BTreeMap<_, _> = view["tables"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|entry| {
                let name = entry["name"].as_str()?.to_owned();
                let columns = entry["schema_fields"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|field| field["name"].as_str().map(str::to_owned))
                    .collect();
                Some((name, columns))
            })
            .collect();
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
        snapshot.short_names = short_names;
        snapshot
    }

    fn table_completions(&self, prefix: &str) -> Vec<Pair> {
        self.tables
            .iter()
            .filter_map(|name| {
                if starts(name, prefix) {
                    return Some(pair(name.clone()));
                }
                let leaf = self.short_name(name);
                if !starts(leaf, prefix) {
                    return None;
                }
                // Local names retain their catalog and namespace even when the user
                // searches by leaf. The suggested SQL must work in the active workspace.
                let replacement = if self.short_names.contains_key(name) {
                    name
                } else {
                    leaf
                };
                Some(pair(replacement.to_owned()))
            })
            .collect()
    }

    fn short_name<'a>(&'a self, name: &'a str) -> &'a str {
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
        let tables = columns_by_table.keys().cloned().collect();
        let all_columns: BTreeSet<_> = columns_by_table.values().flatten().cloned().collect();
        Self {
            databases,
            tables,
            columns_by_table,
            all_columns: all_columns.into_iter().collect(),
            short_names: BTreeMap::new(),
        }
    }
}

pub struct GooseReplHelper<'a> {
    pub(super) editing: std::cell::Cell<bool>,
    pub(super) pending: std::rc::Rc<std::cell::RefCell<String>>,
    catalog: Box<dyn Fn() -> CatalogSnapshot + 'a>,
    hints: HistoryHinter,
    pub(super) hints_enabled: bool,
    pub(super) color: bool,
}

impl<'a> GooseReplHelper<'a> {
    #[cfg(feature = "test-utils")]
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
            editing: Default::default(),
            pending,
            hints: HistoryHinter::new(),
            hints_enabled: true,
            color,
        }
    }
}

impl Helper for GooseReplHelper<'_> {}

impl Hinter for GooseReplHelper<'_> {
    type Hint = String;

    fn hint(&self, line: &str, pos: usize, context: &Context<'_>) -> Option<Self::Hint> {
        self.editing.set(!line.is_empty());
        if self.hints_enabled {
            self.hints.hint(line, pos, context)
        } else {
            None
        }
    }
}

impl Validator for GooseReplHelper<'_> {}

pub fn is_complete(mut input: &str) -> bool {
    while crate::workspace::is_declaration(input) {
        let Some(end) = declaration_end(input) else {
            return false;
        };
        input = &input[end..];
    }
    if input.trim().is_empty() || commands::is_meta(input) {
        return true;
    }
    if ends_with_expanded_terminator(input) {
        return true;
    }
    if !tokens(input).any(|(start, end, token)| token == Token::Other && &input[start..end] == ";")
    {
        return false;
    }
    // Readline omits the Enter keystroke that terminates a trailing line comment.
    let entered = format!("{input}\n");
    let (_, offset) = goose_control::split_sql_prefix(&entered, false);
    offset == entered.len()
}

/// Returns true when the SQL ends with an unquoted `\G` expanded-display terminator.
pub fn ends_with_expanded_terminator(input: &str) -> bool {
    let trimmed = input.trim_end();
    if !trimmed.ends_with("\\G") {
        return false;
    }
    let body = &trimmed[..trimmed.len() - 2];
    if body.trim().is_empty() {
        return false;
    }
    !tokens(body).any(|(_, _, token)| token == Token::OpenString)
}

/// Keep each session command distinct when several share a line with SQL.
pub fn declaration_prefix(input: &str, eof: bool) -> usize {
    declaration_end(input).unwrap_or(if eof { input.len() } else { 0 })
}

/// Scans one workspace declaration. Returns the offset just past its top-level `;`, the end of
/// the input when every quote and bracket is closed, or `None` while the declaration continues.
fn declaration_end(input: &str) -> Option<usize> {
    let mut chars = input.char_indices().peekable();
    let mut quote = None;
    let mut nesting = 0i32;
    while let Some((at, ch)) = chars.next() {
        match ch {
            '\\' if quote.is_some() => {
                chars.next();
            }
            '"' | '\'' if quote == Some(ch) => quote = None,
            '"' | '\'' if quote.is_none() => quote = Some(ch),
            '#' if quote.is_none() => {
                chars.by_ref().find(|(_, c)| *c == '\n');
            }
            '/' if quote.is_none() && chars.next_if(|(_, c)| *c == '/').is_some() => {
                chars.by_ref().find(|(_, c)| *c == '\n');
            }
            '{' | '[' | '(' if quote.is_none() => nesting += 1,
            '}' | ']' | ')' if quote.is_none() => nesting -= 1,
            ';' if quote.is_none() && nesting <= 0 => return Some(at + 1),
            _ => {}
        }
    }
    (quote.is_none() && nesting <= 0).then_some(input.len())
}

impl GooseReplHelper<'_> {
    pub fn complete_line(&self, current: &str) -> (usize, Vec<Pair>) {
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
}

impl Completer for GooseReplHelper<'_> {
    type Candidate = Pair;

    fn complete(
        &self,
        line: &str,
        pos: usize,
        _: &Context<'_>,
    ) -> rustyline::Result<(usize, Vec<Pair>)> {
        let current = line.get(..pos).unwrap_or(line);
        Ok(self.complete_line(current))
    }
}

const TABLE_FUNCTIONS: &[&str] = &[
    "READ_PARQUET",
    "READ_CSV",
    "READ_JSON",
    "READ_GOOSE",
    "READ_ICEBERG",
    "GENERATE_SERIES",
    "RANGE",
    "TPCH_QUERIES",
    "SAMPLE_DATASETS",
];

const SET_KEYS: &[&str] = &[
    "format",
    "expanded",
    "max_rows",
    "max_width",
    "max_col_width",
    "null_value",
    "headers",
    "show_types",
    "float_digits",
    "pager",
    "timing",
    "color",
    "completion",
    "history_hints",
    "edit_mode",
    "history_size",
    "history_file",
];

/// Extract `(alias_or_table_lowercase -> canonical_table_name)` from `FROM`/`JOIN` clauses.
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

impl GooseReplHelper<'_> {
    pub fn candidates(&self, before: &str) -> (usize, Vec<Pair>) {
        let trimmed = before.trim_start();
        let leading = before.len() - trimmed.len();
        if !trimmed.contains('\n') && trimmed.starts_with(['.', '\\']) {
            if let Some((command, rest)) = trimmed.split_once(char::is_whitespace) {
                let value = rest.trim_start();
                let offset = before.len() - value.len();
                let command = command.to_ascii_lowercase();
                let command = commands::canonical(&command);
                match command {
                    ".read" | ".once" | ".output" | ".cd" => {
                        let quote = value.chars().next().filter(|ch| matches!(ch, '\'' | '"'));
                        let prefix = quote.map_or(value, |ch| &value[ch.len_utf8()..]);
                        let mut choices = paths(prefix, quote);
                        if command == ".output" && quote.is_none() && starts("stdout", value) {
                            choices.insert(0, pair("stdout".into()));
                        }
                        return (offset + quote.map_or(0, char::len_utf8), choices);
                    }
                    ".mode" => {
                        return (
                            offset,
                            matches(OutputFormat::names().iter().copied(), value, false),
                        );
                    }
                    ".timer" | ".perf" | ".profile" | ".explain" | ".headers" | ".echo"
                    | ".types" => {
                        return (offset, matches(["on", "off"], value, false));
                    }
                    ".expanded" => {
                        return (offset, matches(["off", "on", "auto"], value, false));
                    }
                    ".pager" => {
                        return (offset, matches(["off", "auto", "on"], value, false));
                    }
                    ".maxrows" => return (offset, matches(["off", "unlimited"], value, false)),
                    ".width" | ".maxcolwidth" => {
                        return (offset, matches(["auto"], value, false));
                    }
                    ".nullvalue" => return (offset, matches(["default"], value, false)),
                    ".history" => return (offset, matches(["clear"], value, false)),
                    ".workspace" => {
                        return (
                            offset,
                            matches(["show", "init", "load", "save", "reset"], value, false),
                        );
                    }
                    ".set" => {
                        if let Some((key, rest)) = value.split_once(char::is_whitespace) {
                            let val_prefix = rest.trim_start();
                            let val_offset = before.len() - val_prefix.len();
                            let options: &[&str] = match key.trim() {
                                "format" => OutputFormat::names(),
                                "expanded" => &["off", "on", "auto"],
                                "pager" => &["off", "auto", "on"],
                                "completion" => &["list", "circular"],
                                "edit_mode" => &["emacs", "vi"],
                                "timing" | "color" | "history_hints" | "headers" | "show_types" => {
                                    &["on", "off"]
                                }
                                "max_rows" => &["off", "unlimited", "40"],
                                "max_width" | "max_col_width" | "float_digits" => &["auto"],
                                "null_value" => &["default"],
                                _ => &[],
                            };
                            return (
                                val_offset,
                                matches(options.iter().copied(), val_prefix, false),
                            );
                        }
                        return (offset, matches(SET_KEYS.iter().copied(), value, false));
                    }
                    ".help" => {
                        let names = commands::names();
                        return (offset, matches(names, value, false));
                    }
                    ".schema" | ".describe" | ".summarize" | ".tables" => {
                        let catalog = (self.catalog)();
                        let mut choices = if command == ".tables" {
                            matches(
                                catalog.tables.iter().map(|table| catalog.short_name(table)),
                                value,
                                false,
                            )
                        } else {
                            catalog.table_completions(value)
                        };
                        let mut seen = BTreeSet::new();
                        choices.retain(|choice| seen.insert(choice.replacement.clone()));
                        return (offset, choices);
                    }
                    _ => return (offset, Vec::new()),
                }
            }
            return (leading, matches(commands::names(), trimmed, false));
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
        let catalog = (self.catalog)();
        let (referenced_tables, aliases) = extract_query_tables(before, &catalog);
        if let Some((qualifier, tail)) = prefix.rsplit_once('.') {
            let mut values = BTreeSet::new();
            let alias_target = aliases.get(&qualifier.to_ascii_lowercase());
            for (table, columns) in &catalog.columns_by_table {
                if alias_target.is_some_and(|target| target == table)
                    || table.eq_ignore_ascii_case(qualifier)
                    || catalog.short_name(table).eq_ignore_ascii_case(qualifier)
                {
                    let mut prefix_hits: Vec<_> = columns
                        .iter()
                        .filter(|column| starts(column, tail))
                        .map(|column| format!("{qualifier}.{column}"))
                        .collect();
                    if prefix_hits.is_empty() && tail.len() >= 2 {
                        prefix_hits.extend(
                            columns
                                .iter()
                                .filter(|column| contains_ci(column, tail))
                                .map(|column| format!("{qualifier}.{column}")),
                        );
                    }
                    values.extend(prefix_hits);
                } else if table
                    .get(..qualifier.len())
                    .is_some_and(|name| name.eq_ignore_ascii_case(qualifier))
                    && table
                        .get(qualifier.len()..)
                        .is_some_and(|rest| rest.starts_with('.'))
                    && starts(table, prefix)
                {
                    values.insert(table.clone());
                }
            }
            return (start, values.into_iter().map(pair).collect());
        }
        if previous.eq_ignore_ascii_case("USE") || previous.eq_ignore_ascii_case("UNMOUNT") {
            return (
                start,
                matches(catalog.databases.iter().map(String::as_str), prefix, false),
            );
        }
        if expect_table {
            let mut result = catalog.table_completions(prefix);
            result.extend(matches(TABLE_FUNCTIONS.iter().copied(), prefix, true));
            if result.is_empty() && prefix.len() >= 2 {
                for name in &catalog.tables {
                    if contains_ci(name, prefix) {
                        result.push(pair(name.clone()));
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
                result.extend(matches(cols.iter().map(String::as_str), prefix, false));
            }
        }
        result.extend(matches(
            catalog.all_columns.iter().map(String::as_str),
            prefix,
            false,
        ));
        result.extend(catalog.table_completions(prefix));
        result.extend(matches(
            KEYWORDS.iter().copied().chain(FUNCTIONS.iter().copied()),
            prefix,
            true,
        ));
        // Substring fallback when no prefix matched (e.g. `price` -> `l_extendedprice`).
        if result.is_empty() && prefix.len() >= 2 {
            for table in &referenced_tables {
                if let Some(cols) = catalog.columns_by_table.get(table) {
                    for col in cols {
                        if contains_ci(col, prefix) {
                            result.push(pair(col.clone()));
                        }
                    }
                }
            }
            for col in &catalog.all_columns {
                if contains_ci(col, prefix) {
                    result.push(pair(col.clone()));
                }
            }
        }
        let mut seen = BTreeSet::new();
        result.retain(|item| seen.insert(item.replacement.clone()));
        (start, result)
    }
}

fn pair(replacement: String) -> Pair {
    Pair {
        display: replacement.clone(),
        replacement,
    }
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
) -> Vec<Pair> {
    let lowercase = match_case
        && prefix
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_lowercase);
    values
        .into_iter()
        .filter(|value| starts(value, prefix))
        .map(|value| {
            pair(if lowercase {
                value.to_ascii_lowercase()
            } else {
                value.to_owned()
            })
        })
        .collect()
}

fn paths(prefix: &str, quote: Option<char>) -> Vec<Pair> {
    let (directory, name) = prefix
        .rsplit_once('/')
        .map_or(("", prefix), |(dir, name)| (&prefix[..dir.len() + 1], name));
    let folder = if directory.is_empty() {
        std::path::PathBuf::from(".")
    } else {
        commands::resolve_path(&commands::unescape_path(directory, quote))
    };
    let Ok(entries) = std::fs::read_dir(folder) else {
        return Vec::new();
    };
    let name = commands::unescape_path(name, quote);
    let mut result = Vec::new();
    for entry in entries.flatten() {
        let Ok(filename) = entry.file_name().into_string() else {
            continue;
        };
        if !filename.starts_with(name.as_ref()) || (name.is_empty() && filename.starts_with('.')) {
            continue;
        }
        let candidate = if let Some(quote) = quote {
            filename.replace(quote, &format!("{quote}{quote}"))
        } else {
            filename
        };
        let suffix = if entry.path().is_dir() { "/" } else { "" };
        result.push(pair(format!("{directory}{candidate}{suffix}")));
    }
    result.sort_unstable_by(|a, b| a.display.cmp(&b.display));
    result
}

fn open_string(input: &str) -> Option<usize> {
    tokens(input).last().and_then(|(start, end, token)| {
        (end == input.len() && token == Token::OpenString && input[start..].starts_with('\''))
            .then_some(start + 1)
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Token {
    Word,
    Number,
    String,
    OpenString,
    Comment,
    Other,
}

pub(super) fn tokens(input: &str) -> impl Iterator<Item = (usize, usize, Token)> + '_ {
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

impl Highlighter for GooseReplHelper<'_> {
    fn highlight<'l>(&self, line: &'l str, pos: usize) -> Cow<'l, str> {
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

    fn highlight_hint<'h>(&self, hint: &'h str) -> Cow<'h, str> {
        if self.color {
            Cow::Owned(format!("\x1b[2m{hint}\x1b[0m"))
        } else {
            Cow::Borrowed(hint)
        }
    }

    fn highlight_candidate<'c>(
        &self,
        candidate: &'c str,
        _: rustyline::CompletionType,
    ) -> Cow<'c, str> {
        if !self.color {
            return Cow::Borrowed(candidate);
        }
        if candidate.starts_with(['.', '\\'])
            || KEYWORDS.iter().any(|kw| candidate.eq_ignore_ascii_case(kw))
        {
            Cow::Owned(format!("\x1b[36m{candidate}\x1b[0m"))
        } else if FUNCTIONS.iter().any(|f| candidate.eq_ignore_ascii_case(f))
            || TABLE_FUNCTIONS
                .iter()
                .any(|f| candidate.eq_ignore_ascii_case(f))
        {
            Cow::Owned(format!("\x1b[33m{candidate}\x1b[0m"))
        } else if candidate.contains('.') {
            Cow::Owned(format!("\x1b[32m{candidate}\x1b[0m"))
        } else {
            Cow::Borrowed(candidate)
        }
    }

    fn highlight_char(&self, _: &str, _: usize, _: CmdKind) -> bool {
        self.color
    }
}

fn bracket_pair(line: &str, cursor: usize) -> Option<(usize, usize)> {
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
