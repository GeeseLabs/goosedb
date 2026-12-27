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

use std::collections::BTreeSet;
use std::fmt::Write as _;

use crate::fixtures::TableFixture;
use crate::fixtures::emit_table_ddl_and_inserts;

/// Structured failure report produced by a differential oracle arm.
#[derive(Debug, Clone)]
pub struct FailureDetail {
    pub kind: &'static str,
    pub seed: u64,
    pub family: &'static str,
    pub sql: String,
    pub metamorphic_sql: Option<String>,
    pub expected: String,
    pub actual: String,
    pub details: String,
}

/// Result of shrinking a failing `(tables, sql)` pair.
pub struct ShrunkCounterexample {
    pub sql: String,
    pub tables: Vec<TableFixture>,
    pub failure: FailureDetail,
    pub sql_steps: usize,
    pub row_steps: usize,
}

/// Identifies which fixture table names appear as standalone SQL identifiers in `sql`.
pub fn referenced_fixture_tables<'a>(
    sql: &str,
    all_tables: &'a [TableFixture],
) -> Vec<&'a TableFixture> {
    let mut found = BTreeSet::new();
    let bytes = sql.as_bytes();
    for table in all_tables {
        let needle = table.name.as_bytes();
        let mut i = 0;
        while i + needle.len() <= bytes.len() {
            if &bytes[i..i + needle.len()] == needle {
                let before_ok = i == 0 || !is_ident_byte(bytes[i - 1]);
                let after_ok =
                    i + needle.len() == bytes.len() || !is_ident_byte(bytes[i + needle.len()]);
                if before_ok && after_ok {
                    found.insert(table.name);
                    break;
                }
            }
            i += 1;
        }
    }
    all_tables
        .iter()
        .filter(|t| found.contains(t.name))
        .collect()
}

fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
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
    mut reproduces: F,
) -> ShrunkCounterexample
where
    F: FnMut(&str, &[TableFixture]) -> Option<FailureDetail>,
{
    let mut best_sql = initial_failure.sql.clone();
    let mut best_failure = initial_failure;
    let mut sql_steps = 0usize;

    // Phase 1: Bounded SQL shrinking (max 32 probe evaluations).
    let mut probes = 0usize;
    'sql_loop: while probes < 32 {
        let candidates = sql_shrink_candidates(&best_sql);
        for cand in candidates {
            if probes >= 32 {
                break 'sql_loop;
            }
            probes += 1;
            if let Some(fail) = reproduces(&cand, all_tables) {
                best_sql = cand;
                best_failure = fail;
                sql_steps += 1;
                continue 'sql_loop;
            }
        }
        break;
    }

    // Phase 2: Minimize table rows across referenced tables (preserve full table list for binding,
    // clear unreferenced tables, and 1-minimize rows in each referenced table).
    let mut best_tables: Vec<TableFixture> = all_tables.to_vec();
    let referenced_names: BTreeSet<&str> = referenced_fixture_tables(&best_sql, all_tables)
        .into_iter()
        .map(|t| t.name)
        .collect();
    for table in &mut best_tables {
        if !referenced_names.contains(table.name) {
            table.rows.clear();
        }
    }

    let mut row_steps = 0usize;
    for t_idx in 0..best_tables.len() {
        if !referenced_names.contains(best_tables[t_idx].name) || best_tables[t_idx].rows.is_empty()
        {
            continue;
        }
        // Try emptying the table in one shot first.
        let mut try_empty = best_tables.clone();
        try_empty[t_idx].rows.clear();
        if let Some(fail) = reproduces(&best_sql, &try_empty) {
            best_tables = try_empty;
            best_failure = fail;
            row_steps += 1;
            continue;
        }
        // Otherwise 1-minimize rows (tables are <= 8 rows so linear pass is fast & optimal).
        let mut r_idx = 0;
        while r_idx < best_tables[t_idx].rows.len() {
            let mut cand = best_tables.clone();
            cand[t_idx].rows.remove(r_idx);
            if let Some(fail) = reproduces(&best_sql, &cand) {
                best_tables = cand;
                best_failure = fail;
                row_steps += 1;
            } else {
                r_idx += 1;
            }
        }
    }

    let minimal_referenced: Vec<TableFixture> = best_tables
        .into_iter()
        .filter(|t| referenced_names.contains(t.name))
        .collect();

    ShrunkCounterexample {
        sql: best_sql,
        tables: minimal_referenced,
        failure: best_failure,
        sql_steps,
        row_steps,
    }
}

/// Formats a complete, actionable diagnostic report with replay command, minimal `CREATE TABLE`
/// DDL + `INSERT` rows, failing SQL, expected vs actual outcomes, and plan dumps.
pub fn format_diagnostic(original_sql: &str, shrunk: &ShrunkCounterexample) -> String {
    let f = &shrunk.failure;
    let mut out = String::new();
    let _ = writeln!(
        out,
        "{} (seed={}, family={}, shrunk sql_steps={}, row_steps={})",
        f.kind, f.seed, f.family, shrunk.sql_steps, shrunk.row_steps
    );
    let _ = writeln!(
        out,
        "replay=GOOSE_OPT_FUZZ_SEED_BASE={} GOOSE_OPT_FUZZ_SEEDS=1 cargo test --locked --release -p goose-test-utils --test sql_metamorphic_fuzzer sql_metamorphic_differential_gate -- --nocapture",
        f.seed
    );
    let _ = writeln!(out, "\nMINIMAL DDL & ROWS:");
    for table in &shrunk.tables {
        out.push_str(&emit_table_ddl_and_inserts(table));
    }
    let _ = writeln!(out, "\nFAILING SQL (minimal):\n{}", shrunk.sql);
    if shrunk.sql != original_sql {
        let _ = writeln!(out, "\nORIGINAL SQL:\n{original_sql}");
    }
    if let Some(meta) = &f.metamorphic_sql {
        let _ = writeln!(out, "\nMETAMORPHIC SQL:\n{meta}");
    }
    let _ = writeln!(out, "\nEXPECTED: {}", f.expected);
    let _ = writeln!(out, "ACTUAL:   {}", f.actual);
    if !f.details.is_empty() {
        let _ = writeln!(out, "\nDETAILS:\n{}", f.details);
    }
    out
}
