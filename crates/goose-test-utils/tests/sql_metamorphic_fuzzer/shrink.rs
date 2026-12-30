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

//! Automatic counterexample shrinker & diagnostic printer for failing fuzzer seeds.

use std::fmt::Write as _;

use goose_ir::ErrorCode;

use crate::fixtures::TableFixture;
use crate::fixtures::emit_table_ddl_and_inserts;

/// Preserve the second statement and both outcome classes while allowing row values to shrink.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PairedFailure {
    pub sql: String,
    pub expected_error: Option<ErrorCode>,
    pub actual_error: Option<ErrorCode>,
}

/// Structured failure report produced by a differential oracle arm.
#[derive(Debug, Clone)]
pub struct FailureDetail {
    pub kind: &'static str,
    pub seed: u64,
    pub family: &'static str,
    pub sql: String,
    pub pair: Option<PairedFailure>,
    pub expected: String,
    pub actual: String,
    pub details: String,
}

/// Result of shrinking a failing `(tables, sql)` pair.
pub struct ShrunkCounterexample {
    pub tables: Vec<TableFixture>,
    pub failure: FailureDetail,
    pub sql_steps: usize,
    pub row_steps: usize,
}

/// Match standalone fixture identifiers, including names used only by the second statement.
fn references(sql: &str, table: &str) -> bool {
    sql.split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .any(|word| word.eq_ignore_ascii_case(table))
}

/// Generates simpler SQL candidates from `sql` (stripping clauses, simplifying `WHERE` conjuncts,
/// unwrapping `SELECT * FROM (...)`, removing `DISTINCT` / `MATERIALIZED`).
pub fn sql_shrink_candidates(sql: &str) -> Vec<String> {
    let mut candidates = Vec::new();
    let trimmed = sql.trim();

    // 1. Strip trailing `LIMIT ...` or `ORDER BY ...`.
    for kw in [" LIMIT ", " ORDER BY "] {
        if let Some(pos) = find_top_level_keyword_last(trimmed, kw) {
            let shorter = trimmed[..pos].trim();
            if !shorter.is_empty() && shorter.len() < trimmed.len() {
                candidates.push(shorter.to_owned());
            }
        }
    }

    // 2. Simplify top-level `WHERE <pred>` by dropping `WHERE` or keeping one conjunct.
    if let Some(where_pos) = find_top_level_keyword_last(trimmed, " WHERE ") {
        let after_where = where_pos + " WHERE ".len();
        let pred_end = find_top_level_clause_end(trimmed, after_where);
        let prefix = trimmed[..where_pos].trim_end();
        let pred = trimmed[after_where..pred_end].trim();
        let suffix = &trimmed[pred_end..];

        // Drop WHERE entirely.
        candidates.push(format!("{prefix}{suffix}"));

        // Split top-level `AND` / `OR` conjuncts (including inside outer parentheses).
        let stripped = strip_outer_parens(pred);
        for op in [" AND ", " OR "] {
            let parts = split_top_level_op(stripped, op);
            if parts.len() > 1 {
                for p in &parts {
                    candidates.push(format!("{prefix} WHERE {}{suffix}", p.trim()));
                }
                if parts.len() > 2 {
                    for drop_idx in 0..parts.len() {
                        let kept: Vec<&str> = parts
                            .iter()
                            .enumerate()
                            .filter(|&(i, _)| i != drop_idx)
                            .map(|(_, s)| s.trim())
                            .collect();
                        candidates.push(format!("{prefix} WHERE {}{suffix}", kept.join(op)));
                    }
                }
            }
        }
    }

    // 3. Remove `DISTINCT` or `MATERIALIZED`.
    if trimmed.contains("SELECT DISTINCT ") {
        candidates.push(trimmed.replacen("SELECT DISTINCT ", "SELECT ", 1));
    }
    if trimmed.contains(" AS MATERIALIZED (") {
        candidates.push(trimmed.replacen(" AS MATERIALIZED (", " AS (", 1));
    }

    // 4. Replace `SELECT <cols> FROM ...` with `SELECT COUNT(*) FROM ...` if single-level.
    if let Some(rest) = trimmed.strip_prefix("SELECT ")
        && let Some(from_pos) = find_top_level_keyword_first(rest, " FROM ")
    {
        let select_list = rest[..from_pos].trim();
        if select_list != "COUNT(*)" && !select_list.contains('*') {
            candidates.push(format!("SELECT COUNT(*){}", &rest[from_pos..]));
        }
    }

    candidates.retain(|c| c.len() < trimmed.len());
    candidates.sort_by_key(|c| c.len());
    candidates.dedup();
    candidates
}

fn strip_outer_parens(s: &str) -> &str {
    let mut cur = s.trim();
    while cur.starts_with('(') && cur.ends_with(')') {
        let mut depth = 0i32;
        let mut wraps_all = true;
        let bytes = cur.as_bytes();
        let mut in_str = false;
        for (i, &b) in bytes.iter().enumerate() {
            if b == b'\'' {
                in_str = !in_str;
            } else if !in_str {
                if b == b'(' {
                    depth += 1;
                } else if b == b')' {
                    depth -= 1;
                    if depth == 0 && i + 1 < bytes.len() {
                        wraps_all = false;
                        break;
                    }
                }
            }
        }
        if wraps_all && depth == 0 {
            cur = cur[1..cur.len() - 1].trim();
        } else {
            break;
        }
    }
    cur
}

fn find_top_level_keyword_first(sql: &str, kw: &str) -> Option<usize> {
    let bytes = sql.as_bytes();
    let needle = kw.as_bytes();
    let mut depth = 0i32;
    let mut in_str = false;
    for i in 0..bytes.len() {
        let b = bytes[i];
        if b == b'\'' {
            in_str = !in_str;
        } else if !in_str {
            if b == b'(' {
                depth += 1;
            } else if b == b')' {
                depth -= 1;
            } else if depth == 0
                && i + needle.len() <= bytes.len()
                && bytes[i..i + needle.len()].eq_ignore_ascii_case(needle)
            {
                return Some(i);
            }
        }
    }
    None
}

fn find_top_level_keyword_last(sql: &str, kw: &str) -> Option<usize> {
    let bytes = sql.as_bytes();
    let needle = kw.as_bytes();
    let mut depth = 0i32;
    let mut in_str = false;
    let mut found = None;
    for i in 0..bytes.len() {
        let b = bytes[i];
        if b == b'\'' {
            in_str = !in_str;
        } else if !in_str {
            if b == b'(' {
                depth += 1;
            } else if b == b')' {
                depth -= 1;
            } else if depth == 0
                && i + needle.len() <= bytes.len()
                && bytes[i..i + needle.len()].eq_ignore_ascii_case(needle)
            {
                found = Some(i);
            }
        }
    }
    found
}

fn find_top_level_clause_end(sql: &str, start: usize) -> usize {
    let tail = &sql[start..];
    let mut best = sql.len();
    for kw in [
        " GROUP BY ",
        " HAVING ",
        " QUALIFY ",
        " WINDOW ",
        " AGGREGATE ",
        " ORDER BY ",
        " LIMIT ",
        " UNION ",
        " INTERSECT ",
        " EXCEPT ",
    ] {
        if let Some(pos) = find_top_level_keyword_first(tail, kw) {
            best = best.min(start + pos);
        }
    }
    best
}

fn split_top_level_op<'a>(expr: &'a str, op: &str) -> Vec<&'a str> {
    let bytes = expr.as_bytes();
    let needle = op.as_bytes();
    let mut depth = 0i32;
    let mut in_str = false;
    let mut parts = Vec::new();
    let mut start = 0;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' {
            in_str = !in_str;
            i += 1;
        } else if !in_str {
            if b == b'(' {
                depth += 1;
                i += 1;
            } else if b == b')' {
                depth -= 1;
                i += 1;
            } else if depth == 0
                && i + needle.len() <= bytes.len()
                && bytes[i..i + needle.len()].eq_ignore_ascii_case(needle)
            {
                parts.push(&expr[start..i]);
                i += needle.len();
                start = i;
            } else {
                i += 1;
            }
        } else {
            i += 1;
        }
    }
    parts.push(&expr[start..]);
    parts
}

/// Delta-debugs a failing `(sql, tables)` counterexample by first shrinking the SQL text and then
/// minimizing the rows in each referenced fixture table while keeping a reproducing failure.
pub fn shrink_counterexample<F>(
    initial_failure: FailureDetail,
    all_tables: &[TableFixture],
    mut replay: F,
) -> ShrunkCounterexample
where
    F: FnMut(&str, &[TableFixture]) -> Option<FailureDetail>,
{
    let mut best_sql = initial_failure.sql.clone();
    let mut reproduces = |sql: &str, tables: &[TableFixture]| {
        replay(sql, tables)
            .filter(|f| f.kind == initial_failure.kind && f.pair == initial_failure.pair)
    };
    let mut sql_steps = 0usize;

    // A one-sided rewrite can invalidate the equivalence relation. Only shrink standalone SQL.
    let mut probes = 0usize;
    'sql_loop: while initial_failure.pair.is_none() && probes < 32 {
        let candidates = sql_shrink_candidates(&best_sql);
        for cand in candidates {
            if probes >= 32 {
                break 'sql_loop;
            }
            probes += 1;
            if reproduces(&cand, all_tables).is_some() {
                best_sql = cand;
                sql_steps += 1;
                continue 'sql_loop;
            }
        }
        break;
    }

    // Probe exactly the fixture schemas that the diagnostic will emit.
    let mut best_tables: Vec<_> = all_tables
        .iter()
        .filter(|t| {
            references(&best_sql, t.name)
                || initial_failure
                    .pair
                    .as_ref()
                    .is_some_and(|p| references(&p.sql, t.name))
        })
        .cloned()
        .collect();

    let mut row_steps = 0usize;
    for t_idx in 0..best_tables.len() {
        if best_tables[t_idx].rows.is_empty() {
            continue;
        }
        // Try emptying the table in one shot first.
        let mut try_empty = best_tables.clone();
        try_empty[t_idx].rows.clear();
        if reproduces(&best_sql, &try_empty).is_some() {
            best_tables = try_empty;
            row_steps += 1;
            continue;
        }
        // Otherwise try removing individual rows.
        let mut r_idx = 0;
        while r_idx < best_tables[t_idx].rows.len() {
            let mut cand = best_tables.clone();
            cand[t_idx].rows.remove(r_idx);
            if reproduces(&best_sql, &cand).is_some() {
                best_tables = cand;
                row_steps += 1;
            } else {
                r_idx += 1;
            }
        }
    }

    if let Some(failure) = reproduces(&best_sql, &best_tables) {
        ShrunkCounterexample {
            tables: best_tables,
            failure,
            sql_steps,
            row_steps,
        }
    } else {
        ShrunkCounterexample {
            tables: all_tables.to_vec(),
            failure: initial_failure,
            sql_steps: 0,
            row_steps: 0,
        }
    }
}

/// Print the reproducer and the successful reduction steps.
pub fn format_diagnostic(original_sql: &str, shrunk: &ShrunkCounterexample) -> String {
    let f = &shrunk.failure;
    let mut out = String::new();
    let _ = writeln!(
        out,
        "{} (seed={}, family={}, sql_steps={}, row_steps={})",
        f.kind, f.seed, f.family, shrunk.sql_steps, shrunk.row_steps
    );
    let _ = writeln!(
        out,
        "replay=GOOSE_OPT_FUZZ_SEED_BASE={} GOOSE_OPT_FUZZ_SEEDS=1 cargo test --locked --release -p goose-test-utils --test sql_metamorphic_fuzzer sql_metamorphic_differential_gate -- --nocapture",
        f.seed
    );
    let _ = writeln!(out, "\nFIXTURE DDL & ROWS:");
    for table in &shrunk.tables {
        out.push_str(&emit_table_ddl_and_inserts(table));
    }
    let _ = writeln!(out, "\nFAILING SQL:\n{}", f.sql);
    if f.sql != original_sql {
        let _ = writeln!(out, "\nORIGINAL SQL:\n{original_sql}");
    }
    if let Some(pair) = &f.pair {
        let _ = writeln!(out, "\nMETAMORPHIC SQL:\n{}", pair.sql);
    }
    let _ = writeln!(out, "\nEXPECTED: {}", f.expected);
    let _ = writeln!(out, "ACTUAL:   {}", f.actual);
    if !f.details.is_empty() {
        let _ = writeln!(out, "\nDETAILS:\n{}", f.details);
    }
    out
}
