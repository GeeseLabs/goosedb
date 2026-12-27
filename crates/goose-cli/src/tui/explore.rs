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

//! Composable click/key-to-SQL exploration pipeline for the interactive TUI ResultGrid.

use crate::output::GridCellKind;
use crate::repl;

/// Default row cap for `g` (Group By & Count / Top-K) exploration queries.
pub(crate) const DEFAULT_GROUP_COUNT_LIMIT: usize = 50;

/// Compact keybinding hint bar displayed in `Modal::Inspector` results view.
pub(crate) const INSPECTOR_EXPLORE_HINTS: &str =
    " f filter  = match  s sort  g group  n nulls  S summarize  u undo  e edit SQL  x export";

/// Ordering direction cycled by `s` or column header click.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SortDir {
    Asc,
    Desc,
}

impl SortDir {
    pub(crate) const fn as_sql(self) -> &'static str {
        match self {
            Self::Asc => "ASC",
            Self::Desc => "DESC",
        }
    }

    pub(crate) const fn glyph(self) -> &'static str {
        match self {
            Self::Asc => "▲",
            Self::Desc => "▼",
        }
    }
}

/// Nullness filter state cycled by `n`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NullMode {
    NotNull,
    IsNull,
}

impl NullMode {
    pub(crate) const fn as_sql(self) -> &'static str {
        match self {
            Self::NotNull => "IS NOT NULL",
            Self::IsNull => "IS NULL",
        }
    }
}

/// Column filter comparison operators offered in `Modal::ColumnFilter`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FilterOp {
    Eq,
    Neq,
    Gt,
    Gte,
    Lt,
    Lte,
    Contains,
}

pub(crate) const FILTER_OPS: [FilterOp; 7] = [
    FilterOp::Eq,
    FilterOp::Neq,
    FilterOp::Gt,
    FilterOp::Gte,
    FilterOp::Lt,
    FilterOp::Lte,
    FilterOp::Contains,
];

impl FilterOp {
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::Eq => "=",
            Self::Neq => "!=",
            Self::Gt => ">",
            Self::Gte => ">=",
            Self::Lt => "<",
            Self::Lte => "<=",
            Self::Contains => "ILIKE",
        }
    }
}

/// One composable exploration transformation on the current query result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExploreStep {
    Filter {
        column: String,
        op: FilterOp,
        value: String,
        kind: GridCellKind,
    },
    NullFilter {
        column: String,
        mode: Option<NullMode>,
    },
    Sort {
        column: String,
        dir: Option<SortDir>,
    },
    GroupCount {
        column: String,
        limit: usize,
    },
    Summarize,
}

/// Undoable stack of ResultGrid exploration steps compiled into runnable GooseDB SQL.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ExplorePipeline {
    pub base_sql: String,
    pub steps: Vec<ExploreStep>,
}

impl ExplorePipeline {
    pub fn new(base_sql: &str) -> Self {
        Self {
            base_sql: normalize_base_sql(base_sql),
            steps: Vec::new(),
        }
    }

    pub fn is_explorable(&self) -> bool {
        is_explorable_sql(&self.base_sql)
    }

    pub fn is_summarized(&self) -> bool {
        matches!(self.steps.last(), Some(ExploreStep::Summarize))
    }

    pub fn step_count(&self) -> usize {
        self.steps.len()
    }

    /// Returns the active column sort in the current stage, if any.
    pub fn active_sort(&self) -> Option<(&str, SortDir)> {
        for step in self.steps.iter().rev() {
            match step {
                ExploreStep::Sort { column, dir } => {
                    return dir.map(|d| (column.as_str(), d));
                }
                ExploreStep::GroupCount { .. } | ExploreStep::Summarize => return None,
                ExploreStep::Filter { .. } | ExploreStep::NullFilter { .. } => {}
            }
        }
        None
    }

    /// Returns the active null filter mode for `column` in the current stage.
    pub fn active_null_mode(&self, column: &str) -> Option<NullMode> {
        for step in self.steps.iter().rev() {
            match step {
                ExploreStep::NullFilter {
                    column: step_col,
                    mode,
                } if step_col == column => return *mode,
                ExploreStep::GroupCount { .. } | ExploreStep::Summarize => return None,
                _ => {}
            }
        }
        None
    }

    /// Pushes a column value filter (turning `= NULL` / `!= NULL` into SQL null checks).
    pub fn push_filter(&mut self, column: &str, op: FilterOp, value: &str, kind: GridCellKind) {
        if kind == GridCellKind::Null {
            match op {
                FilterOp::Eq => {
                    self.steps.push(ExploreStep::NullFilter {
                        column: column.to_owned(),
                        mode: Some(NullMode::IsNull),
                    });
                    return;
                }
                FilterOp::Neq => {
                    self.steps.push(ExploreStep::NullFilter {
                        column: column.to_owned(),
                        mode: Some(NullMode::NotNull),
                    });
                    return;
                }
                _ => {}
            }
        }
        self.steps.push(ExploreStep::Filter {
            column: column.to_owned(),
            op,
            value: value.to_owned(),
            kind,
        });
    }

    /// Cycles ordering on `column`: `ASC` → `DESC` → unsorted, pushing one undoable step.
    pub fn cycle_sort(&mut self, column: &str) -> Option<SortDir> {
        let next = match self.active_sort() {
            Some((col, SortDir::Asc)) if col == column => Some(SortDir::Desc),
            Some((col, SortDir::Desc)) if col == column => None,
            _ => Some(SortDir::Asc),
        };
        self.steps.push(ExploreStep::Sort {
            column: column.to_owned(),
            dir: next,
        });
        next
    }

    /// Cycles null filtering on `column`: `IS NOT NULL` → `IS NULL` → cleared.
    pub fn cycle_null_filter(&mut self, column: &str) -> Option<NullMode> {
        let next = match self.active_null_mode(column) {
            None => Some(NullMode::NotNull),
            Some(NullMode::NotNull) => Some(NullMode::IsNull),
            Some(NullMode::IsNull) => None,
        };
        self.steps.push(ExploreStep::NullFilter {
            column: column.to_owned(),
            mode: next,
        });
        next
    }

    /// Pushes a Group By & Count / Top-K aggregation step on `column`.
    pub fn push_group_count(&mut self, column: &str, limit: usize) {
        self.steps.push(ExploreStep::GroupCount {
            column: column.to_owned(),
            limit: limit.max(1),
        });
    }

    /// Toggles `SUMMARIZE (<current>)` at the top of the pipeline.
    pub fn toggle_summarize(&mut self) -> bool {
        if self.is_summarized() {
            self.steps.pop();
            false
        } else {
            self.steps.push(ExploreStep::Summarize);
            true
        }
    }

    /// Pops the most recent exploration step, returning `true` if a step was undone.
    pub fn undo(&mut self) -> bool {
        self.steps.pop().is_some()
    }

    /// Compiles `base_sql` + `steps` into readable, runnable GooseDB SQL.
    pub fn compile_sql(&self) -> Option<String> {
        if self.base_sql.is_empty() {
            return None;
        }
        if self.steps.is_empty() {
            return Some(format!("{};", self.base_sql));
        }
        if !self.is_explorable() {
            return None;
        }

        let mut current = self.base_sql.clone();
        let mut filters: Vec<String> = Vec::new();
        let mut nulls: Vec<(String, Option<NullMode>)> = Vec::new();
        let mut sort: Option<(String, SortDir)> = None;

        for step in &self.steps {
            match step {
                ExploreStep::Filter {
                    column,
                    op,
                    value,
                    kind,
                } => {
                    filters.push(format_filter_predicate(column, *op, value, *kind));
                }
                ExploreStep::NullFilter { column, mode } => {
                    if let Some(existing) = nulls.iter_mut().find(|(c, _)| c == column) {
                        existing.1 = *mode;
                    } else {
                        nulls.push((column.clone(), *mode));
                    }
                }
                ExploreStep::Sort { column, dir } => {
                    sort = dir.map(|d| (column.clone(), d));
                }
                ExploreStep::GroupCount { column, limit } => {
                    // Ordering before a GROUP BY is superseded by GROUP BY's Top-K order.
                    sort = None;
                    flush_segment(&mut current, &mut filters, &mut nulls, &mut sort);
                    current = format!(
                        "SELECT {}, COUNT(*) AS count FROM {} GROUP BY 1 ORDER BY 2 DESC LIMIT {limit}",
                        quote_ident(column),
                        wrap_subquery(&current)
                    );
                }
                ExploreStep::Summarize => {
                    flush_segment(&mut current, &mut filters, &mut nulls, &mut sort);
                    current = format!("SUMMARIZE {}", wrap_subquery(&current));
                }
            }
        }
        flush_segment(&mut current, &mut filters, &mut nulls, &mut sort);
        Some(format!("{current};"))
    }
}

fn flush_segment(
    current: &mut String,
    filters: &mut Vec<String>,
    nulls: &mut Vec<(String, Option<NullMode>)>,
    sort: &mut Option<(String, SortDir)>,
) {
    let mut predicates = std::mem::take(filters);
    for (col, mode) in nulls.drain(..) {
        if let Some(m) = mode {
            predicates.push(format!("{} {}", quote_ident(&col), m.as_sql()));
        }
    }
    let order = sort.take();
    if predicates.is_empty() && order.is_none() {
        return;
    }
    let mut next = format!("FROM {}", wrap_subquery(current));
    if !predicates.is_empty() {
        next.push_str(" WHERE ");
        next.push_str(&predicates.join(" AND "));
    }
    if let Some((col, dir)) = order {
        next.push_str(" ORDER BY ");
        next.push_str(&quote_ident(&col));
        next.push(' ');
        next.push_str(dir.as_sql());
    }
    *current = next;
}

fn wrap_subquery(inner: &str) -> String {
    if inner
        .rsplit('\n')
        .next()
        .is_some_and(|line| line.contains("--"))
    {
        format!("({inner}\n)")
    } else {
        format!("({inner})")
    }
}

pub(crate) fn normalize_base_sql(sql: &str) -> String {
    let (stripped, _) = repl::lexer::strip_expanded_terminator(sql.trim());
    stripped.trim().trim_end_matches(';').trim().to_owned()
}

pub(crate) fn is_explorable_sql(sql: &str) -> bool {
    let trimmed = sql.trim();
    if trimmed.is_empty() {
        return false;
    }
    let starts_query = if let Some(word) = repl::first_sql_word(trimmed) {
        ["SELECT", "FROM", "WITH", "VALUES"]
            .iter()
            .any(|verb| word.eq_ignore_ascii_case(verb))
    } else {
        trimmed.starts_with('(')
    };
    starts_query && goose_control::validate_read_only_sql(trimmed).is_ok()
}

/// Safely double-quotes a SQL identifier, escaping embedded `"` as `""`.
pub(crate) fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Safely single-quotes a SQL string literal, escaping embedded `'` as `''`.
pub(crate) fn quote_string_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// Formats one column filter predicate with safe quoting derived from [`GridCellKind`].
pub(crate) fn format_filter_predicate(
    column: &str,
    op: FilterOp,
    value: &str,
    kind: GridCellKind,
) -> String {
    let col = quote_ident(column);
    if op == FilterOp::Contains {
        let pattern = escape_like_pattern(value);
        return format!(
            "CAST({col} AS VARCHAR) ILIKE {} ESCAPE '\\'",
            quote_string_literal(&format!("%{pattern}%"))
        );
    }
    if kind == GridCellKind::Null {
        return match op {
            FilterOp::Eq => format!("{col} IS NULL"),
            FilterOp::Neq => format!("{col} IS NOT NULL"),
            _ => format!("{col} {} {}", op.label(), quote_string_literal(value)),
        };
    }
    if kind == GridCellKind::Variant {
        return format!(
            "CAST({col} AS VARCHAR) {} {}",
            op.label(),
            quote_string_literal(value)
        );
    }
    let literal = format_sql_literal(value, kind);
    format!("{col} {} {literal}", op.label())
}

/// Formats a scalar cell value into a safe SQL literal for its [`GridCellKind`].
pub(crate) fn format_sql_literal(value: &str, kind: GridCellKind) -> String {
    match kind {
        GridCellKind::Null => "NULL".to_owned(),
        GridCellKind::Bool => {
            let trimmed = value.trim();
            if trimmed.eq_ignore_ascii_case("true") {
                "TRUE".to_owned()
            } else if trimmed.eq_ignore_ascii_case("false") {
                "FALSE".to_owned()
            } else {
                quote_string_literal(value)
            }
        }
        GridCellKind::Number => {
            let trimmed = value.trim();
            if trimmed.eq_ignore_ascii_case("nan") {
                "CAST('NaN' AS DOUBLE)".to_owned()
            } else if trimmed.eq_ignore_ascii_case("inf")
                || trimmed.eq_ignore_ascii_case("+inf")
                || trimmed.eq_ignore_ascii_case("infinity")
                || trimmed.eq_ignore_ascii_case("+infinity")
            {
                "CAST('inf' AS DOUBLE)".to_owned()
            } else if trimmed.eq_ignore_ascii_case("-inf")
                || trimmed.eq_ignore_ascii_case("-infinity")
            {
                "CAST('-inf' AS DOUBLE)".to_owned()
            } else if trimmed == "-9223372036854775808" {
                "CAST('-9223372036854775808' AS BIGINT)".to_owned()
            } else if is_safe_sql_number(trimmed) {
                trimmed.to_owned()
            } else {
                quote_string_literal(value)
            }
        }
        GridCellKind::Text | GridCellKind::Variant => quote_string_literal(value),
    }
}

fn is_safe_sql_number(s: &str) -> bool {
    let bytes = s.as_bytes();
    if bytes.is_empty() {
        return false;
    }
    let mut i = 0;
    if matches!(bytes[i], b'+' | b'-') {
        i += 1;
    }
    let mut saw_digit = false;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        saw_digit = true;
        i += 1;
    }
    if i < bytes.len() && bytes[i] == b'.' {
        i += 1;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            saw_digit = true;
            i += 1;
        }
    }
    if !saw_digit {
        return false;
    }
    if i < bytes.len() && matches!(bytes[i], b'e' | b'E') {
        i += 1;
        if i < bytes.len() && matches!(bytes[i], b'+' | b'-') {
            i += 1;
        }
        let mut exp_digits = false;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            exp_digits = true;
            i += 1;
        }
        if !exp_digits {
            return false;
        }
    }
    i == bytes.len()
}

fn escape_like_pattern(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        if matches!(ch, '\\' | '%' | '_') {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}
