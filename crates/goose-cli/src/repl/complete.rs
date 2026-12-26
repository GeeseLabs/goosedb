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

use super::catalog::CatalogSnapshot;
use super::ident::resolve_path;
use super::ident::split_dotted_first;
use super::ident::unescape_path;
use super::registry;
use super::registry::ArgCompleter;
use super::syntax::FUNCTIONS;
use super::syntax::KEYWORDS;
use super::syntax::TABLE_FUNCTIONS;
use super::syntax::Token;
use super::syntax::tokens;
use crate::cli::OutputFormat;

const MAX_PATH_COMPLETIONS: usize = 256;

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

pub fn complete_sql(before: &str, catalog: &CatalogSnapshot) -> (usize, Vec<Completion>) {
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

pub(super) fn completion_with_detail(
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

pub(super) fn plural<'a>(count: usize, singular: &'a str, plural: &'a str) -> &'a str {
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

pub(super) fn starts(value: &str, prefix: &str) -> bool {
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

fn paths(prefix: &str, quote: Option<char>) -> Vec<Completion> {
    let (directory, name) = prefix
        .rsplit_once('/')
        .map_or(("", prefix), |(dir, name)| (&prefix[..dir.len() + 1], name));
    let folder = if directory.is_empty() {
        std::path::PathBuf::from(".")
    } else {
        resolve_path(&unescape_path(directory, quote))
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
