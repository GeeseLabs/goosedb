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

//! Source-span snippet rendering and edit-distance spelling suggestions for SQL diagnostics.

use std::fmt::Write as _;

use crate::SourceSpan;

/// Common SQL statement and clause keywords used for parser typo suggestions.
pub(crate) const SQL_KEYWORDS: &[&str] = &[
    "SELECT",
    "FROM",
    "WHERE",
    "GROUP",
    "HAVING",
    "ORDER",
    "LIMIT",
    "OFFSET",
    "FETCH",
    "JOIN",
    "INNER",
    "LEFT",
    "RIGHT",
    "FULL",
    "CROSS",
    "OUTER",
    "UNION",
    "INTERSECT",
    "EXCEPT",
    "VALUES",
    "WITH",
    "RECURSIVE",
    "CREATE",
    "REPLACE",
    "DROP",
    "ALTER",
    "INSERT",
    "UPDATE",
    "DELETE",
    "INTO",
    "COPY",
    "EXPLAIN",
    "ANALYZE",
    "VERBOSE",
    "DESCRIBE",
    "SHOW",
    "ATTACH",
    "DETACH",
    "USE",
    "SET",
    "RESET",
    "CALL",
    "SUMMARIZE",
    "PIVOT",
    "UNPIVOT",
    "QUALIFY",
    "WINDOW",
    "DISTINCT",
    "TABLE",
    "VIEW",
    "SCHEMA",
    "DATABASE",
    "CATALOG",
    "BY",
    "AS",
    "ON",
    "USING",
    "AND",
    "OR",
    "NOT",
    "IN",
    "BETWEEN",
    "LIKE",
    "ILIKE",
    "CASE",
    "WHEN",
    "THEN",
    "ELSE",
    "END",
    "CAST",
    "TRY_CAST",
    "ASC",
    "DESC",
    "NULLS",
    "FIRST",
    "LAST",
    "OVER",
    "PARTITION",
    "FILTER",
    "EXISTS",
    "AGGREGATE",
    "RENAME",
    "SAMPLE",
    "WITHIN",
    "FORMAT",
    "SETTINGS",
    "OPTIMIZE",
];

/// Case-insensitive optimal string alignment (restricted Damerau-Levenshtein) distance.
/// Counts single-character insertions, deletions, substitutions, and adjacent transpositions.
pub fn edit_distance(a: &str, b: &str) -> usize {
    let a: Vec<char> = a.chars().flat_map(char::to_lowercase).collect();
    let b: Vec<char> = b.chars().flat_map(char::to_lowercase).collect();
    let m = a.len();
    let n = b.len();
    if m == 0 {
        return n;
    }
    if n == 0 {
        return m;
    }
    let cols = n + 1;
    let mut dp = vec![0usize; (m + 1) * cols];
    for i in 0..=m {
        dp[i * cols] = i;
    }
    for (j, cell) in dp.iter_mut().take(n + 1).enumerate() {
        *cell = j;
    }
    for i in 1..=m {
        for j in 1..=n {
            let cost = usize::from(a[i - 1] != b[j - 1]);
            let mut best = (dp[(i - 1) * cols + j] + 1)
                .min(dp[i * cols + (j - 1)] + 1)
                .min(dp[(i - 1) * cols + (j - 1)] + cost);
            if i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1] {
                best = best.min(dp[(i - 2) * cols + (j - 2)] + 1);
            }
            dp[i * cols + j] = best;
        }
    }
    dp[m * cols + n]
}

/// Returns the closest candidate to `input` within an adaptive edit-distance threshold.
/// Returns `None` when `input` is empty, overly long, already matches a candidate
/// case-insensitively, or no candidate is close enough to be a credible typo.
/// Also matches qualified dotted suffixes (preferring direct matches over suffix matches)
/// while skipping path-like strings containing `/`, `\`, or `:`.
pub fn suggest_similar<'a>(
    input: &str,
    candidates: impl IntoIterator<Item = &'a str>,
) -> Option<&'a str> {
    if input.len() > 128 {
        return None;
    }
    let input_len = input.chars().count();
    if input_len < 2 {
        return None;
    }
    let max_distance = match input_len {
        2..=4 => 1,
        5..=7 => 2,
        _ => 3,
    };
    let score_pair = |candidate: &str, allow_exact: bool| -> Option<usize> {
        if candidate.len() > 128 {
            return None;
        }
        let cand_len = candidate.chars().count();
        if cand_len == 0 || input_len.abs_diff(cand_len) > max_distance {
            return None;
        }
        let dist = edit_distance(input, candidate);
        if dist == 0 {
            return allow_exact.then_some(0);
        }
        if dist > max_distance || dist * 2 > input_len.min(cand_len) + 1 {
            return None;
        }
        Some(dist)
    };

    let mut best: Option<(bool, usize, usize, &'a str)> = None;
    for candidate in candidates {
        if candidate.contains(['/', '\\', ':']) {
            continue;
        }
        if candidate.len() <= 128
            && candidate.chars().count() == input_len
            && edit_distance(input, candidate) == 0
        {
            return None;
        }
        let ranked = if let Some(dist) = score_pair(candidate, false) {
            (
                false,
                dist,
                candidate.chars().count().abs_diff(input_len),
                candidate,
            )
        } else {
            let suffix = if input.contains('.') {
                candidate.split_once('.').map(|(_, s)| s)
            } else {
                candidate.rsplit_once('.').map(|(_, s)| s)
            };
            let Some(suffix) = suffix else {
                continue;
            };
            let Some(dist) = score_pair(suffix, true) else {
                continue;
            };
            (
                true,
                dist,
                suffix.chars().count().abs_diff(input_len),
                candidate,
            )
        };
        if best.is_none_or(|prev| ranked < prev) {
            best = Some(ranked);
        }
    }
    best.map(|(_, _, _, candidate)| candidate)
}

/// Formats a `"did you mean '<candidate>'?"` hint when a close match exists.
pub fn did_you_mean<'a>(
    input: &str,
    candidates: impl IntoIterator<Item = &'a str>,
) -> Option<String> {
    suggest_similar(input, candidates).map(|candidate| format!("did you mean '{candidate}'?"))
}

/// Renders a plain-text source snippet with line number gutter and `^` underline
/// for `span`, plus an optional secondary snippet for `related`.
pub fn render_span_snippet(
    source: &str,
    span: SourceSpan,
    related: Option<SourceSpan>,
) -> Option<String> {
    let primary = render_single_span(source, span, '^', None)?;
    let Some(related_span) = related else {
        return Some(primary);
    };
    let Some(secondary) = render_single_span(source, related_span, '-', Some("related expression"))
    else {
        return Some(primary);
    };
    Some(format!("{primary}\n{secondary}"))
}

fn render_single_span(
    source: &str,
    span: SourceSpan,
    marker: char,
    label: Option<&str>,
) -> Option<String> {
    source.get(span.start..span.end)?;
    let (line_no, col_no) = span.line_column(source)?;
    let line_start = source[..span.start].rfind('\n').map_or(0, |idx| idx + 1);
    let line_end = source[line_start..]
        .find('\n')
        .map_or(source.len(), |rel| line_start + rel);
    let line_text = source[line_start..line_end].trim_end_matches('\r');
    let line_byte_end = line_start + line_text.len();

    let highlight_end = span.end.min(line_byte_end).max(span.start);
    let caret_len = source[span.start..highlight_end].chars().count().max(1);
    let prefix_chars = col_no.saturating_sub(1);
    let gutter_width = line_no.to_string().len();

    let mut out = String::new();
    let _ = writeln!(out, "{line_no:>gutter_width$} | {line_text}");
    let _ = write!(
        out,
        "{:>gutter_width$} | {}{}",
        "",
        " ".repeat(prefix_chars),
        std::iter::repeat_n(marker, caret_len).collect::<String>()
    );
    if let Some(label) = label {
        let _ = write!(out, " {label}");
    }
    Some(out)
}
