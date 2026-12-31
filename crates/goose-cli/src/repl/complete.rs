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

//! Context-aware SQL, dot-command, setting, catalog, and filesystem path completion.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use goose_io::TableSource as _;

use crate::cli::OutputFormat;
use crate::repl::catalog::CatalogSnapshot;
use crate::repl::ident::resolve_path;
use crate::repl::ident::split_dotted_first;
use crate::repl::ident::unescape_path;
use crate::repl::registry;
use crate::repl::registry::ArgCompleter;
use crate::repl::syntax::FUNCTIONS;
use crate::repl::syntax::KEYWORDS;
use crate::repl::syntax::TABLE_FUNCTIONS;
use crate::repl::syntax::Token;
use crate::repl::syntax::first_sql_word;
use crate::repl::syntax::tokens;

const MAX_PATH_COMPLETIONS: usize = 256;

const SCOPE_PIPELINE_KEYWORDS: &[&str] = &[
    "WHERE",
    "SELECT",
    "GROUP BY",
    "AGGREGATE",
    "WITHIN GROUP ORDER BY",
    "WINDOW",
    "DISTINCT ON",
    "JOIN",
    "LEFT JOIN",
    "ORDER BY",
    "LIMIT",
    "SAMPLE",
    "SUMMARIZE",
    "UNION ALL",
    "INSERT INTO",
];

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

#[derive(Clone, Debug, Default)]
struct TableAlias {
    alias_lower: String,
    target_table: String,
}

/// Referenced tables, local data files, and `FROM`/`JOIN` aliases visible in the active query.
#[derive(Clone, Debug, Default)]
struct QueryTableScope {
    referenced_tables: Vec<String>,
    aliases: Vec<TableAlias>,
    /// Columns discovered from local data files referenced in `FROM`/`JOIN` clauses, keyed by
    /// synthetic file key `file:<raw_path>`.
    file_columns: BTreeMap<String, Vec<(String, String)>>,
}

impl QueryTableScope {
    fn insert_alias(&mut self, alias_lower: String, target_table: String) {
        if let Some(existing) = self
            .aliases
            .iter_mut()
            .find(|entry| entry.alias_lower == alias_lower)
        {
            existing.target_table = target_table;
        } else {
            self.aliases.push(TableAlias {
                alias_lower,
                target_table,
            });
        }
    }

    fn resolve_alias(&self, qualifier: &str) -> Option<&str> {
        self.aliases
            .iter()
            .find(|entry| entry.alias_lower.eq_ignore_ascii_case(qualifier))
            .map(|entry| entry.target_table.as_str())
    }
}

fn unquote_sql_string(raw: &str) -> Option<String> {
    let inner = raw.strip_prefix('\'')?.strip_suffix('\'')?;
    Some(inner.replace("''", "'"))
}

/// Inspects the schema of a local data file (`.parquet`, `.goose`, `.csv`, `.tsv`, `.jsonl`,
/// `.ndjson`, `.json`) for `Tab` column completion without reading full table data.
fn inspect_local_file_columns(
    ctx: &goose_ir::GlobalContext,
    raw_path: &str,
) -> Option<Vec<(String, String)>> {
    if raw_path.is_empty()
        || raw_path == "-"
        || raw_path.contains("://")
        || raw_path.contains(['*', '?', '['])
    {
        return None;
    }
    let fmt = crate::dataset::format_name(raw_path)?;
    let path = resolve_path(ctx, raw_path);
    if !path.is_file() {
        return None;
    }
    let schema = match fmt {
        "parquet" => goose_io::read_parquet_schema(&path).ok()?,
        "goose" => {
            let loc = path.to_string_lossy();
            goose_lakehouse::GooseFile::open_location(
                &loc,
                goose_io::credentials::StorageCredentials::default(),
            )
            .ok()?
            .schema()
            .clone()
        }
        "csv" | "tsv" | "jsonl" | "ndjson" | "json" => {
            let loc = path.to_string_lossy().into_owned();
            goose_io::TextTableSource::open_locations_with_options(
                "complete",
                vec![loc],
                None,
                goose_io::TextScanOptions::default(),
                goose_io::credentials::StorageCredentials::default(),
            )
            .ok()?
            .schema()
            .clone()
        }
        _ => return None,
    };
    Some(
        schema
            .fields
            .iter()
            .map(|f| {
                (
                    f.name.clone(),
                    goose_control::catalog::format_data_type(&f.data_type),
                )
            })
            .collect(),
    )
}

#[derive(Clone, Debug)]
enum ScopeToken {
    Word(String),
    StringLit(String),
    Punct(String),
}

/// Extract referenced tables, local data files, and `FROM`/`JOIN` aliases from `sql`.
fn extract_query_tables(
    ctx: &goose_ir::GlobalContext,
    sql: &str,
    catalog: &CatalogSnapshot,
) -> QueryTableScope {
    let mut items: Vec<ScopeToken> = Vec::new();
    let mut cur = String::new();
    for (start, end, token) in tokens(sql) {
        let text = &sql[start..end];
        match token {
            Token::Word => cur.push_str(text),
            Token::Other if text == "." && !cur.is_empty() => cur.push('.'),
            Token::String => {
                if !cur.is_empty() {
                    items.push(ScopeToken::Word(std::mem::take(&mut cur)));
                }
                if let Some(unquoted) = unquote_sql_string(text) {
                    items.push(ScopeToken::StringLit(unquoted));
                }
            }
            _ => {
                if !cur.is_empty() {
                    items.push(ScopeToken::Word(std::mem::take(&mut cur)));
                }
                if token == Token::Other && matches!(text, "," | "(" | ")" | ";") {
                    items.push(ScopeToken::Punct(text.to_owned()));
                }
            }
        }
    }
    if !cur.is_empty() {
        items.push(ScopeToken::Word(cur));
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

    let mut scope = QueryTableScope::default();
    let mut i = 0;
    while i < items.len() {
        let is_from_or_join = matches!(
            &items[i],
            ScopeToken::Word(w)
                if w.eq_ignore_ascii_case("FROM") || w.eq_ignore_ascii_case("JOIN")
        );
        if !is_from_or_join {
            i += 1;
            continue;
        }
        let Some(next) = items.get(i + 1) else {
            break;
        };
        let (target_key, after_source) = match next {
            ScopeToken::Word(table_tok) => {
                if let Some(resolved) = resolve_table(table_tok) {
                    (Some(resolved), i + 2)
                } else if matches!(items.get(i + 2), Some(ScopeToken::Punct(p)) if p == "(")
                    && let Some(ScopeToken::StringLit(path)) = items.get(i + 3)
                {
                    let mut close = i + 4;
                    let mut depth = 1usize;
                    while close < items.len() && depth > 0 {
                        if let ScopeToken::Punct(p) = &items[close] {
                            if p == "(" {
                                depth += 1;
                            } else if p == ")" {
                                depth -= 1;
                            }
                        }
                        close += 1;
                    }
                    let key = inspect_local_file_columns(ctx, path).map(|cols| {
                        let k = format!("file:{path}");
                        scope.file_columns.insert(k.clone(), cols);
                        k
                    });
                    (key, close)
                } else {
                    (None, i + 2)
                }
            }
            ScopeToken::StringLit(path) => {
                let key = inspect_local_file_columns(ctx, path).map(|cols| {
                    let k = format!("file:{path}");
                    scope.file_columns.insert(k.clone(), cols);
                    k
                });
                (key, i + 2)
            }
            ScopeToken::Punct(_) => (None, i + 2),
        };
        if let Some(resolved) = target_key {
            if !scope.referenced_tables.contains(&resolved) {
                scope.referenced_tables.push(resolved.clone());
            }
            let mut alias_idx = after_source;
            if matches!(
                items.get(alias_idx),
                Some(ScopeToken::Word(w)) if w.eq_ignore_ascii_case("AS")
            ) {
                alias_idx += 1;
            }
            if let Some(ScopeToken::Word(cand)) = items.get(alias_idx)
                && !cand.contains('.')
                && !KEYWORDS.iter().any(|kw| cand.eq_ignore_ascii_case(kw))
            {
                scope.insert_alias(cand.to_ascii_lowercase(), resolved);
            }
        }
        i += 1;
    }
    scope
}

fn contains_ci(candidate: &str, needle: &str) -> bool {
    !needle.is_empty()
        && candidate
            .to_ascii_lowercase()
            .contains(&needle.to_ascii_lowercase())
}

pub fn complete_sql(
    ctx: &goose_ir::GlobalContext,
    before: &str,
    catalog: &CatalogSnapshot,
) -> (usize, Vec<Completion>) {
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
                    let mut choices = paths(ctx, prefix, quote);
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
        return (start, paths(ctx, &before[start..], Some('\'')));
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
    let table_scope = extract_query_tables(ctx, before, catalog);
    if let Some((qualifier, tail)) = prefix.rsplit_once('.') {
        return (
            start,
            complete_qualified(qualifier, tail, catalog, Some(&table_scope)),
        );
    }
    if previous.eq_ignore_ascii_case("UNMOUNT") {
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
    let is_pipeline = is_scope_pipeline_query(before);
    let (pipeline_cols, dropped_cols) = if is_pipeline {
        extract_pipeline_columns(&before[..start], &table_scope, catalog)
    } else {
        (Vec::new(), BTreeSet::new())
    };
    let expect_agg_or_win_fn = is_pipeline
        && (previous.eq_ignore_ascii_case("AGGREGATE") || previous.eq_ignore_ascii_case("WINDOW"));
    let at_pipeline_stage_boundary = is_pipeline && is_at_pipeline_stage_boundary(&before[..start]);

    if expect_agg_or_win_fn {
        result.extend(matches(
            FUNCTIONS.iter().copied(),
            prefix,
            true,
            CompletionKind::Function,
        ));
    }
    if at_pipeline_stage_boundary {
        result.extend(matches(
            SCOPE_PIPELINE_KEYWORDS.iter().copied(),
            prefix,
            true,
            CompletionKind::Keyword,
        ));
    }

    // Prioritize columns from the active pipeline schema or tables referenced in FROM/JOIN clauses.
    if is_pipeline {
        for (col, detail) in &pipeline_cols {
            if starts(col, prefix) {
                result.push(completion_with_detail(
                    col.clone(),
                    CompletionKind::Column,
                    detail.clone(),
                ));
            }
        }
    } else {
        for table in &table_scope.referenced_tables {
            if let Some(cols) = table_scope.file_columns.get(table) {
                for (col, detail) in cols {
                    if starts(col, prefix) {
                        result.push(completion_with_detail(
                            col.clone(),
                            CompletionKind::Column,
                            detail.clone(),
                        ));
                    }
                }
            } else if let Some(cols) = catalog.columns_by_table.get(table) {
                result.extend(matches(
                    cols.iter().map(String::as_str),
                    prefix,
                    false,
                    CompletionKind::Column,
                ));
            }
        }
    }
    if !prefix.is_empty() {
        result.extend(matches(
            catalog
                .all_columns
                .iter()
                .filter(|col| !dropped_cols.contains(&col.to_ascii_lowercase()))
                .map(String::as_str),
            prefix,
            false,
            CompletionKind::Column,
        ));
    }
    result.extend(catalog.table_completions(prefix));
    if is_pipeline {
        result.extend(matches(
            SCOPE_PIPELINE_KEYWORDS.iter().copied(),
            prefix,
            true,
            CompletionKind::Keyword,
        ));
    }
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
        if is_pipeline {
            for (col, detail) in &pipeline_cols {
                if contains_ci(col, prefix) {
                    result.push(completion_with_detail(
                        col.clone(),
                        CompletionKind::Column,
                        detail.clone(),
                    ));
                }
            }
        } else {
            for table in &table_scope.referenced_tables {
                if let Some(cols) = table_scope.file_columns.get(table) {
                    for (col, detail) in cols {
                        if contains_ci(col, prefix) {
                            result.push(completion_with_detail(
                                col.clone(),
                                CompletionKind::Column,
                                detail.clone(),
                            ));
                        }
                    }
                } else if let Some(cols) = catalog.columns_by_table.get(table) {
                    for col in cols {
                        if contains_ci(col, prefix) {
                            result.push(completion(col.clone(), CompletionKind::Column));
                        }
                    }
                }
            }
        }
        for col in &catalog.all_columns {
            if !dropped_cols.contains(&col.to_ascii_lowercase()) && contains_ci(col, prefix) {
                result.push(completion(col.clone(), CompletionKind::Column));
            }
        }
    }
    let mut seen = BTreeSet::new();
    result.retain(|item| seen.insert(item.replacement.clone()));
    let primary_table = table_scope.referenced_tables.first().map(String::as_str);
    for item in &mut result {
        if item.kind == CompletionKind::Column && item.detail.is_empty() {
            item.detail = catalog.column_type(primary_table, &item.replacement);
        }
    }
    (start, result)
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

pub(crate) fn completion_with_detail(
    replacement: String,
    kind: CompletionKind,
    detail: String,
) -> Completion {
    Completion {
        display: replacement.clone(),
        replacement,
        kind,
        detail,
        expandable: false,
    }
}

/// Completes one hierarchical level below `qualifier.` — direct child namespaces (`NS`),
/// direct child tables (`TBL`), and (when `column_scope` is provided) columns of a matching
/// table or alias (`COL`).
fn complete_qualified(
    qualifier: &str,
    tail: &str,
    catalog: &CatalogSnapshot,
    column_scope: Option<&QueryTableScope>,
) -> Vec<Completion> {
    let mut child_namespaces: BTreeMap<String, (String, usize)> = BTreeMap::new();
    let mut direct_tables: BTreeMap<String, Completion> = BTreeMap::new();
    let mut columns: BTreeMap<String, Completion> = BTreeMap::new();
    let alias_target = column_scope.and_then(|scope| scope.resolve_alias(qualifier));

    if let Some(scope) = column_scope
        && let Some(target) = alias_target
        && let Some(cols) = scope.file_columns.get(target)
    {
        let mut hits: Vec<&(String, String)> =
            cols.iter().filter(|(c, _)| starts(c, tail)).collect();
        if hits.is_empty() && tail.len() >= 2 {
            hits = cols.iter().filter(|(c, _)| contains_ci(c, tail)).collect();
        }
        for (col, detail) in hits {
            let replacement = format!("{qualifier}.{col}");
            columns
                .entry(replacement.clone())
                .or_insert_with(|| Completion {
                    display: col.clone(),
                    replacement,
                    kind: CompletionKind::Column,
                    detail: detail.clone(),
                    expandable: false,
                });
        }
    }

    for (table, cols) in &catalog.columns_by_table {
        if column_scope.is_some()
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

pub(crate) fn plural<'a>(count: usize, singular: &'a str, plural: &'a str) -> &'a str {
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
            if let Some(spec) = registry::lookup_command(cmd)
                && let ArgCompleter::Path { .. } = spec.completer
            {
                let quote = value.chars().next().filter(|ch| matches!(ch, '\'' | '"'));
                let prefix = quote.map_or(value, |ch| &value[ch.len_utf8()..]);
                if let Some((dir, _)) = prefix.rsplit_once('/') {
                    return format!("{dir}/");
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

pub(crate) fn starts(value: &str, prefix: &str) -> bool {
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

fn paths(ctx: &goose_ir::GlobalContext, prefix: &str, quote: Option<char>) -> Vec<Completion> {
    let (directory, name) = prefix
        .rsplit_once('/')
        .map_or(("", prefix), |(dir, name)| (&prefix[..dir.len() + 1], name));
    let folder = if directory.is_empty() {
        std::path::PathBuf::from(".")
    } else {
        resolve_path(ctx, &unescape_path(directory, quote))
    };
    let Ok(entries) = std::fs::read_dir(folder) else {
        return Vec::new();
    };
    let name = unescape_path(name, quote);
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

pub(crate) fn is_scope_pipeline_query(sql: &str) -> bool {
    first_sql_word(sql).is_some_and(|word| {
        word.eq_ignore_ascii_case("FROM") || word.eq_ignore_ascii_case("VALUES")
    })
}

/// Returns true when `before` ends immediately after a ScopeQL pipeline clause keyword that
/// expects columns or aggregate/window functions (e.g. `FROM t GROUP BY `, `... AGGREGATE `).
pub(crate) fn should_auto_trigger_scope_completion(before: &str) -> bool {
    if !is_scope_pipeline_query(before) || !before.ends_with(' ') {
        return false;
    }
    let words: Vec<&str> = tokens(before)
        .filter_map(|(s, e, tok)| match tok {
            Token::Word => Some(&before[s..e]),
            Token::Other if !before[s..e].trim().is_empty() => Some(&before[s..e]),
            _ => None,
        })
        .collect();
    match words.as_slice() {
        [.., last]
            if last.eq_ignore_ascii_case("AGGREGATE") || last.eq_ignore_ascii_case("WINDOW") =>
        {
            true
        }
        [.., prev, last]
            if (prev.eq_ignore_ascii_case("GROUP") && last.eq_ignore_ascii_case("BY"))
                || (prev.eq_ignore_ascii_case("DISTINCT") && last.eq_ignore_ascii_case("ON")) =>
        {
            true
        }
        _ => false,
    }
}

fn is_at_pipeline_stage_boundary(before_prefix: &str) -> bool {
    let last_non_ws = tokens(before_prefix)
        .filter(|&(s, e, tok)| {
            tok != Token::Comment && !(tok == Token::Other && before_prefix[s..e].trim().is_empty())
        })
        .last();
    let Some((s, e, tok)) = last_non_ws else {
        return false;
    };
    let text = &before_prefix[s..e];
    if tok == Token::Word {
        return !matches!(
            text.to_ascii_uppercase().as_str(),
            "FROM"
                | "WHERE"
                | "SELECT"
                | "GROUP"
                | "BY"
                | "AGGREGATE"
                | "WITHIN"
                | "WINDOW"
                | "DISTINCT"
                | "ON"
                | "ORDER"
                | "LIMIT"
                | "OFFSET"
                | "JOIN"
                | "LEFT"
                | "RIGHT"
                | "FULL"
                | "INNER"
                | "CROSS"
                | "OUTER"
                | "AS"
                | "AND"
                | "OR"
                | "NOT"
                | "SAMPLE"
                | "UNION"
                | "INTERSECT"
                | "EXCEPT"
                | "INSERT"
                | "INTO"
        );
    }
    matches!(tok, Token::Number | Token::String) || text == ")"
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PipelineClauseKind {
    From,
    Select,
    GroupBy,
    Aggregate,
    Window,
    Other,
}

fn is_pipeline_clause_starter(toks: &[(&str, Token)], idx: usize) -> Option<PipelineClauseKind> {
    let (word, Token::Word) = toks[idx] else {
        return None;
    };
    let upper = word.to_ascii_uppercase();
    match upper.as_str() {
        "FROM" => Some(PipelineClauseKind::From),
        "SELECT" => Some(PipelineClauseKind::Select),
        "GROUP"
            if toks
                .get(idx + 1)
                .is_some_and(|(w, t)| *t == Token::Word && w.eq_ignore_ascii_case("BY"))
                && !toks.get(idx.wrapping_sub(1)).is_some_and(|(w, t)| {
                    *t == Token::Word && w.eq_ignore_ascii_case("WITHIN")
                }) =>
        {
            Some(PipelineClauseKind::GroupBy)
        }
        "AGGREGATE" => Some(PipelineClauseKind::Aggregate),
        "WINDOW" => Some(PipelineClauseKind::Window),
        "WHERE" | "WITHIN" | "DISTINCT" | "ORDER" | "LIMIT" | "OFFSET" | "FETCH" | "SAMPLE"
        | "TABLESAMPLE" | "JOIN" | "LEFT" | "RIGHT" | "FULL" | "INNER" | "CROSS" | "SEMI"
        | "ANTI" | "ASOF" | "NATURAL" | "UNION" | "INTERSECT" | "EXCEPT" | "SUMMARIZE"
        | "INSERT" => {
            if upper == "DISTINCT"
                && toks
                    .get(idx.wrapping_sub(1))
                    .is_some_and(|(w, t)| *t == Token::Word && w.eq_ignore_ascii_case("SELECT"))
            {
                return None;
            }
            if upper == "ORDER"
                && toks
                    .get(idx.wrapping_sub(1))
                    .is_some_and(|(w, t)| *t == Token::Word && w.eq_ignore_ascii_case("GROUP"))
            {
                return None;
            }
            Some(PipelineClauseKind::Other)
        }
        _ => None,
    }
}

fn split_top_level_commas<'s, 'a>(slice: &'s [(&'a str, Token)]) -> Vec<&'s [(&'a str, Token)]> {
    let mut items = Vec::new();
    let mut start = 0;
    let mut depth = 0usize;
    for (idx, (text, tok)) in slice.iter().enumerate() {
        if *tok == Token::Other {
            match *text {
                "(" | "[" => depth += 1,
                ")" | "]" => depth = depth.saturating_sub(1),
                "," if depth == 0 => {
                    items.push(&slice[start..idx]);
                    start = idx + 1;
                }
                _ => {}
            }
        }
    }
    if start < slice.len() {
        items.push(&slice[start..]);
    }
    items
}

fn is_wildcard_item(item: &[(&str, Token)]) -> Option<usize> {
    if item
        .first()
        .is_some_and(|(txt, tok)| *tok == Token::Other && *txt == "*")
    {
        return Some(0);
    }
    let pos = item
        .iter()
        .position(|(txt, tok)| *tok == Token::Other && *txt == "*")?;
    if pos >= 2
        && item[pos - 1] == (".", Token::Other)
        && item[..pos - 1]
            .iter()
            .all(|(t, tok)| *tok == Token::Word || (*tok == Token::Other && *t == "."))
    {
        return Some(pos);
    }
    None
}

fn item_output_name(item: &[(&str, Token)]) -> Option<String> {
    if item.is_empty() {
        return None;
    }
    // Look for top-level `AS <ident>` from the right.
    let mut depth = 0usize;
    for i in (0..item.len()).rev() {
        let (text, tok) = item[i];
        if tok == Token::Other {
            match text {
                ")" | "]" => depth += 1,
                "(" | "[" => depth = depth.saturating_sub(1),
                _ => {}
            }
        } else if depth == 0
            && tok == Token::Word
            && text.eq_ignore_ascii_case("AS")
            && let Some((alias, Token::Word)) = item.get(i + 1)
        {
            return Some((*alias).to_owned());
        }
    }
    // Single bare or qualified identifier (`a` or `t.a`).
    if item
        .iter()
        .all(|(text, tok)| *tok == Token::Word || (*tok == Token::Other && *text == "."))
        && let Some((last, Token::Word)) = item.last()
    {
        return Some((*last).to_owned());
    }
    None
}

fn extract_pipeline_columns(
    sql: &str,
    scope: &QueryTableScope,
    catalog: &CatalogSnapshot,
) -> (Vec<(String, String)>, BTreeSet<String>) {
    let mut active: Vec<(String, String)> = Vec::new();
    let mut seen = BTreeSet::new();
    for table in &scope.referenced_tables {
        if let Some(cols) = scope.file_columns.get(table) {
            for (col, detail) in cols {
                if seen.insert(col.to_ascii_lowercase()) {
                    active.push((col.clone(), detail.clone()));
                }
            }
        } else if let Some(cols) = catalog.columns_by_table.get(table) {
            for col in cols {
                if seen.insert(col.to_ascii_lowercase()) {
                    let detail = catalog.column_type(Some(table), col);
                    active.push((col.clone(), detail));
                }
            }
        }
    }
    let mut dropped = BTreeSet::new();

    let toks: Vec<(&str, Token)> = tokens(sql)
        .filter_map(|(s, e, tok)| {
            if tok == Token::Comment || (tok == Token::Other && sql[s..e].trim().is_empty()) {
                return None;
            }
            Some((&sql[s..e], tok))
        })
        .collect();

    // Locate top-level clause spans.
    let mut segments: Vec<(PipelineClauseKind, usize, usize)> = Vec::new();
    let mut depth = 0usize;
    for i in 0..toks.len() {
        let (text, tok) = toks[i];
        if tok == Token::Other {
            match text {
                "(" | "[" => depth += 1,
                ")" | "]" => depth = depth.saturating_sub(1),
                _ => {}
            }
            continue;
        }
        if depth == 0
            && let Some(kind) = is_pipeline_clause_starter(&toks, i)
        {
            if let Some(prev) = segments.last_mut() {
                prev.2 = i;
            }
            segments.push((kind, i, toks.len()));
        }
    }

    // Only apply completed clauses (strictly before the last segment when the user is still inside
    // that segment, i.e., segments[..segments.len().saturating_sub(1)]).
    let completed = segments.len().saturating_sub(1);
    let mut pending_group_cols: Vec<(String, String)> = Vec::new();

    for &(kind, seg_start, seg_end) in &segments[..completed] {
        let body = &toks[seg_start..seg_end];
        match kind {
            PipelineClauseKind::Select => {
                pending_group_cols.clear();
                let mut offset = 1;
                if body
                    .get(offset)
                    .is_some_and(|(w, t)| *t == Token::Word && w.eq_ignore_ascii_case("DISTINCT"))
                {
                    offset += 1;
                }
                let items = split_top_level_commas(&body[offset..]);
                let has_star = items.iter().any(|it| is_wildcard_item(it).is_some());
                if has_star {
                    for it in items {
                        if let Some(star_pos) = is_wildcard_item(it) {
                            // Apply simple `* EXCLUDE (...)` and `* RENAME (old AS new)`.
                            let modifiers = &it[star_pos + 1..];
                            let mut j = 0;
                            while j < modifiers.len() {
                                if modifiers[j].1 == Token::Word
                                    && (modifiers[j].0.eq_ignore_ascii_case("EXCLUDE")
                                        || modifiers[j].0.eq_ignore_ascii_case("EXCEPT"))
                                {
                                    j += 1;
                                    if modifiers.get(j).is_some_and(|(t, _)| *t == "(") {
                                        j += 1;
                                        while j < modifiers.len() && modifiers[j].0 != ")" {
                                            if modifiers[j].1 == Token::Word {
                                                let name = modifiers[j].0.to_ascii_lowercase();
                                                active.retain(|(c, _)| {
                                                    !c.eq_ignore_ascii_case(&name)
                                                });
                                                dropped.insert(name);
                                            }
                                            j += 1;
                                        }
                                    } else if let Some((col, Token::Word)) = modifiers.get(j) {
                                        let name = col.to_ascii_lowercase();
                                        active.retain(|(c, _)| !c.eq_ignore_ascii_case(&name));
                                        dropped.insert(name);
                                    }
                                } else if modifiers[j].1 == Token::Word
                                    && modifiers[j].0.eq_ignore_ascii_case("RENAME")
                                {
                                    j += 1;
                                    let in_parens =
                                        modifiers.get(j).is_some_and(|(t, _)| *t == "(");
                                    if in_parens {
                                        j += 1;
                                    }
                                    while j + 2 < modifiers.len() {
                                        if modifiers[j].0 == ")" {
                                            break;
                                        }
                                        if modifiers[j].1 == Token::Word
                                            && modifiers[j + 1].1 == Token::Word
                                            && modifiers[j + 1].0.eq_ignore_ascii_case("AS")
                                            && modifiers[j + 2].1 == Token::Word
                                        {
                                            let old = modifiers[j].0;
                                            let new_name = modifiers[j + 2].0.to_owned();
                                            for (c, _) in &mut active {
                                                if c.eq_ignore_ascii_case(old) {
                                                    *c = new_name.clone();
                                                }
                                            }
                                            dropped.insert(old.to_ascii_lowercase());
                                            dropped.remove(&new_name.to_ascii_lowercase());
                                            j += 3;
                                            if !in_parens {
                                                break;
                                            }
                                            continue;
                                        }
                                        j += 1;
                                    }
                                }
                                j += 1;
                            }
                        } else if let Some(name) = item_output_name(it) {
                            dropped.remove(&name.to_ascii_lowercase());
                            if !active.iter().any(|(c, _)| c.eq_ignore_ascii_case(&name)) {
                                active.push((name, "computed".to_owned()));
                            }
                        }
                    }
                } else {
                    let prev = std::mem::take(&mut active);
                    let mut next = Vec::new();
                    for it in items {
                        if let Some(name) = item_output_name(it) {
                            let detail = prev
                                .iter()
                                .find(|(c, _)| c.eq_ignore_ascii_case(&name))
                                .map(|(_, d)| d.clone())
                                .unwrap_or_else(|| "computed".to_owned());
                            dropped.remove(&name.to_ascii_lowercase());
                            next.push((name, detail));
                        }
                    }
                    if !next.is_empty() {
                        for (old_name, _) in prev {
                            if !next.iter().any(|(c, _)| c.eq_ignore_ascii_case(&old_name)) {
                                dropped.insert(old_name.to_ascii_lowercase());
                            }
                        }
                        active = next;
                    } else {
                        active = prev;
                    }
                }
            }
            PipelineClauseKind::GroupBy => {
                pending_group_cols.clear();
                let items = split_top_level_commas(body.get(2..).unwrap_or(&[]));
                for it in items {
                    if let Some(name) = item_output_name(it) {
                        if name.eq_ignore_ascii_case("ALL") {
                            pending_group_cols.clone_from(&active);
                            break;
                        }
                        let detail = active
                            .iter()
                            .find(|(c, _)| c.eq_ignore_ascii_case(&name))
                            .map(|(_, d)| d.clone())
                            .unwrap_or_else(|| "group".to_owned());
                        pending_group_cols.push((name, detail));
                    }
                }
            }
            PipelineClauseKind::Aggregate => {
                let prev = std::mem::take(&mut active);
                let mut next = std::mem::take(&mut pending_group_cols);
                let items = split_top_level_commas(body.get(1..).unwrap_or(&[]));
                for it in items {
                    if let Some(name) = item_output_name(it) {
                        dropped.remove(&name.to_ascii_lowercase());
                        next.push((name, "aggregate".to_owned()));
                    }
                }
                if !next.is_empty() {
                    for (old_name, _) in prev {
                        if !next.iter().any(|(c, _)| c.eq_ignore_ascii_case(&old_name)) {
                            dropped.insert(old_name.to_ascii_lowercase());
                        }
                    }
                    active = next;
                } else {
                    active = prev;
                }
            }
            PipelineClauseKind::Window => {
                pending_group_cols.clear();
                let items = split_top_level_commas(body.get(1..).unwrap_or(&[]));
                for it in items {
                    if let Some(name) = item_output_name(it) {
                        dropped.remove(&name.to_ascii_lowercase());
                        if !active.iter().any(|(c, _)| c.eq_ignore_ascii_case(&name)) {
                            active.push((name, "window".to_owned()));
                        }
                    }
                }
            }
            PipelineClauseKind::From | PipelineClauseKind::Other => {
                // Keep pending_group_cols across `WITHIN GROUP ORDER BY` before
                // `AGGREGATE`/`WINDOW`.
                let is_within = body
                    .first()
                    .is_some_and(|(w, t)| *t == Token::Word && w.eq_ignore_ascii_case("WITHIN"));
                if !is_within && !pending_group_cols.is_empty() {
                    // Standalone `GROUP BY k` followed by `WHERE`/`ORDER BY`/etc.
                    let prev = std::mem::take(&mut active);
                    let next = std::mem::take(&mut pending_group_cols);
                    for (old_name, _) in prev {
                        if !next.iter().any(|(c, _)| c.eq_ignore_ascii_case(&old_name)) {
                            dropped.insert(old_name.to_ascii_lowercase());
                        }
                    }
                    active = next;
                }
            }
        }
    }

    (active, dropped)
}
