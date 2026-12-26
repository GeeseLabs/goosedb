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

use std::path::Path;
use std::sync::Arc;

use goose_dataframe::SessionContext;
use goose_dataframe::internal::SqlOutput;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_vector::RowVector;

use crate::TestUtilError;
use crate::comparison::ColumnPolicy;
use crate::comparison::Comparison;
use crate::comparison::FloatIdentity;
use crate::comparison::canonical_text;
use crate::comparison::compare_values;
use crate::sql_fixture::SqlFixture;

/// Runs declarative `.slt` SQL logic test files supporting:
/// - `statement ok` (including `CREATE TABLE name AS <query>`)
/// - `statement error` or `query error` followed by a code, message substring, or both
/// - `query <types> [rowsort|nosort]` (`B` verifies Binary, `U` verifies unsigned integer, `R`
///   verifies a numeric column). Every value compares exactly: floats as their shortest round-trip
///   text (`NaN`, `inf`, `-inf`, and `0` for either zero), decimals with their full scale.
///   `rowsort` compares the rows as a multiset.
/// - `policy <column> ulp|relative <max> <justification>` (bounds one 1-based float column of the
///   next `query` or `query_oracle`; only for arbitrary-order parallel float reductions or platform
///   math functions)
/// - `query_oracle` (compare typed rows to the row interpreter, preserving explicit ordering)
/// - `query_schema` (one `name:type[:null|notnull]` per field, in order)
/// - `plan_logical`, `plan_optimized`, `trace_rbo`, `plan_physical`, `plan_analyzed` (prefix a
///   substring with `! ` to exclude it)
pub fn run_slt_file(ctx: &mut SessionContext, path: &Path) -> exn::Result<(), TestUtilError> {
    let content = std::fs::read_to_string(path).map_err(|e| {
        TestUtilError::internal(format!("Failed to read SLT file {}: {e}", path.display()))
    })?;
    run_slt_str(ctx, &content, &path.display().to_string())
}

pub fn run_slt_str(
    ctx: &mut SessionContext,
    content: &str,
    label: &str,
) -> exn::Result<(), TestUtilError> {
    let lines: Vec<&str> = content.lines().collect();
    let mut i = 0usize;
    let mut pending: Vec<SltPolicy> = Vec::new();

    while i < lines.len() {
        let line = lines[i].trim();
        if line.is_empty() || line.starts_with('#') {
            i += 1;
            continue;
        }

        let start_line = i + 1;
        let parts: Vec<&str> = line.split_whitespace().collect();
        // Error queries use the same blank-line-terminated SQL block as statements.
        let directive = match parts.as_slice() {
            ["query", "error", ..] => "statement",
            _ => parts[0],
        };
        i += 1;

        if !pending.is_empty() && !matches!(directive, "policy" | "query" | "query_oracle") {
            exn::bail!(TestUtilError::internal(format!(
                "{label}:{start_line}: a policy must precede query or query_oracle, got '{directive}'"
            )));
        }
        let policies = if matches!(directive, "query" | "query_oracle") {
            std::mem::take(&mut pending)
        } else {
            Vec::new()
        };
        match directive {
            "policy" => {
                pending.push(SltPolicy::parse(&parts).map_err(|message| {
                    TestUtilError::internal(format!("{label}:{start_line}: {message}"))
                })?);
            }
            "statement" | "query_oracle" => {
                let begin = i;
                while i < lines.len() && !lines[i].trim().is_empty() {
                    i += 1;
                }
                let sql = lines[begin..i].join("\n");
                if sql.trim().is_empty() {
                    exn::bail!(TestUtilError::internal(format!(
                        "{label}:{start_line}: missing SQL for {directive}"
                    )));
                }
                if directive == "query_oracle" {
                    let columns: Vec<_> = policies.iter().map(SltPolicy::column_policy).collect();
                    crate::fixtures::compare_with_oracle_under(ctx, &[ctx], &sql, &columns)
                        .map_err(|err| {
                            err.raise(TestUtilError::internal(format!(
                                "{label}:{start_line}: {sql}{}",
                                describe_policies(&policies)
                            )))
                        })?;
                    continue;
                }
                let expectation = match parts.as_slice() {
                    ["statement", "ok"] => None,
                    ["statement" | "query", "error", ..] => {
                        let suffix = line[parts[0].len()..].trim_start();
                        Some(suffix["error".len()..].trim_start())
                    }
                    _ => exn::bail!(TestUtilError::internal(format!(
                        "{label}:{start_line}: expected 'statement ok' or 'statement error <pattern>', got '{line}'"
                    ))),
                };
                match (expectation, exec_slt_statement(ctx, &sql)) {
                    (None, Err(error)) => {
                        let msg = format!(
                            "{label}:{start_line}: statement ok failed:\nSQL: {sql}\nErr: {error}"
                        );
                        return Err(error.raise(TestUtilError::internal(msg)));
                    }
                    (Some(_), Ok(())) => {
                        exn::bail!(TestUtilError::internal(format!(
                            "{label}:{start_line}: statement error unexpectedly succeeded:\nSQL: {sql}"
                        )));
                    }
                    (Some(""), Err(error)) => {
                        let msg = format!(
                            "{label}:{start_line}: expected an error code or message substring for {sql}, got {}: {}",
                            error.code, error.message
                        );
                        return Err(error.raise(TestUtilError::internal(msg)));
                    }
                    (Some(pattern), Err(error))
                        if !error_matches(pattern, error.code, &error.message) =>
                    {
                        let msg = format!(
                            "{label}:{start_line}: statement error did not match '{pattern}':\nSQL: {sql}\nActual: {}: {}",
                            error.code, error.message,
                        );
                        return Err(error.raise(TestUtilError::internal(msg)));
                    }
                    _ => {}
                }
            }
            "query" | "query_schema" | "plan_logical" | "plan_optimized" | "trace_rbo"
            | "plan_physical" | "plan_analyzed" => {
                let types_str = parts.get(1).copied().unwrap_or("");
                let sort_mode = parts.get(2).copied().unwrap_or("nosort");
                if directive == "query"
                    && (parts.len() > 3 || !matches!(sort_mode, "nosort" | "rowsort"))
                {
                    exn::bail!(TestUtilError::internal(format!(
                        "{label}:{start_line}: invalid query sort mode in '{line}'"
                    )));
                }
                let mut sql_lines = Vec::new();
                while i < lines.len() && lines[i].trim() != "----" {
                    sql_lines.push(lines[i]);
                    i += 1;
                }
                if i >= lines.len() {
                    return Err(TestUtilError::internal(format!(
                        "{label}:{start_line}: missing '----' separator"
                    ))
                    .into());
                }
                i += 1; // skip ----
                let mut expected_lines = Vec::new();
                while i < lines.len() && !lines[i].trim().is_empty() {
                    expected_lines.push(lines[i].trim().to_string());
                    i += 1;
                }
                let sql = sql_lines.join("\n");
                let df = ctx.fixture_query(&sql).map_err(|e| {
                    let msg = format!("{label}:{start_line}: SQL bind error: {e}\nSQL: {sql}");
                    e.raise(TestUtilError::invalid_sql(msg))
                })?;
                if !policies.is_empty() && directive != "query" {
                    exn::bail!(TestUtilError::internal(format!(
                        "{label}:{start_line}: a policy cannot apply to {directive}"
                    )));
                }
                if !matches!(directive, "query" | "query_schema") {
                    if expected_lines.is_empty() {
                        exn::bail!(TestUtilError::internal(format!(
                            "{label}:{start_line}: missing expectations for {directive}"
                        )));
                    }
                    let actual_text = match directive {
                        "plan_analyzed" => df
                            .explain_analyze()
                            .map_err(TestUtilError::from_dataframe)?,
                        "plan_logical" => df.logical_plan().display_tree(),
                        "plan_optimized" => df
                            .optimized_plan()
                            .map_err(TestUtilError::from_dataframe)?
                            .display_tree(),
                        "trace_rbo" => ctx
                            .optimizer()
                            .optimize_with_trace_and_stats(df.logical_plan().clone(), Some(ctx))
                            .map_err(|e| exn::Exn::new(goose_dataframe::DataFrameError::from(e)))
                            .map_err(TestUtilError::from_dataframe)?
                            .format_trace(),
                        "plan_physical" => df
                            .physical_plan()
                            .map_err(TestUtilError::from_dataframe)?
                            .display_tree(),
                        _ => unreachable!(),
                    };
                    for sub in expected_lines {
                        let (needle, forbidden) = match sub.strip_prefix("! ") {
                            Some(needle) => (needle, true),
                            None => (sub.as_str(), false),
                        };
                        if actual_text.contains(needle) == forbidden {
                            let mismatch = if forbidden {
                                "unexpectedly contains"
                            } else {
                                "missing"
                            };
                            return Err(TestUtilError::internal(format!(
                            "{label}:{start_line}: {directive} {mismatch} '{needle}':\nSQL: {sql}\nActual:\n{actual_text}"
                        ))
                        .into());
                        }
                    }
                    continue;
                }
                let schema = Arc::new(df.schema());
                if directive == "query_schema" {
                    let actual: Vec<_> = schema
                        .fields
                        .iter()
                        .map(|field| {
                            let shape = format!("{}:{}", field.name, field.data_type);
                            let nullability = if field.nullable { "null" } else { "notnull" };
                            (shape.clone(), format!("{shape}:{nullability}"))
                        })
                        .collect();
                    if actual.len() != expected_lines.len()
                        || actual
                            .iter()
                            .zip(&expected_lines)
                            .any(|((shape, full), expected)| expected != shape && expected != full)
                    {
                        exn::bail!(TestUtilError::type_mismatch(format!(
                            "{label}:{start_line}: schema mismatch for {sql}\nExpected: {expected_lines:?}\nActual: {actual:?}"
                        )));
                    }
                    continue;
                }
                if types_str.len() != schema.fields.len() {
                    exn::bail!(TestUtilError::type_mismatch(format!(
                        "{label}:{start_line}: query declares {} columns but returns {} for {sql}",
                        types_str.len(),
                        schema.fields.len()
                    )));
                }
                for (index, kind) in types_str.bytes().enumerate() {
                    let expected = match kind {
                        b'B' => "Binary",
                        b'U' => "unsigned integer",
                        b'R' => "numeric",
                        _ => continue,
                    };
                    let data_type = schema.fields.get(index).map(|field| &field.data_type);
                    if !data_type.is_some_and(|dt| match kind {
                        b'B' => *dt == DataType::Binary,
                        b'U' => dt.is_unsigned_integer(),
                        b'R' => dt.is_numeric(),
                        _ => unreachable!(),
                    }) {
                        exn::bail!(TestUtilError::type_mismatch(format!(
                            "{label}:{start_line}: result column {} must be {expected}, got {data_type:?}",
                            index + 1,
                        )));
                    }
                }
                let mut bounds = vec![Comparison::Exact; schema.fields.len()];
                for policy in &policies {
                    let index = policy.column - 1;
                    match schema.fields.get(index) {
                        Some(field) if field.data_type.is_float() => {
                            bounds[index] = policy.comparison();
                        }
                        field => exn::bail!(TestUtilError::type_mismatch(format!(
                            "{label}:{start_line}: policy column {} must be a float column, got {:?}",
                            policy.column,
                            field.map(|f| &f.data_type)
                        ))),
                    }
                }
                let batches = df.collect().map_err(|e| {
                    let msg = format!("{label}:{start_line}: exec error: {e}\nSQL: {sql}");
                    let code = e.code;
                    e.raise(TestUtilError::new(code, msg))
                })?;
                let combined =
                    RowVector::concat(schema, &batches).map_err(TestUtilError::from_vector)?;

                let actual_rows: Vec<_> = (0..combined.num_rows)
                    .map(|r| combined.get_row(r))
                    .collect();
                let rendered: Vec<Vec<String>> = actual_rows
                    .iter()
                    .map(|row| format_slt_row(row, types_str))
                    .collect();
                let matches = |row: usize, expected: &str| {
                    row_matches(&actual_rows[row], &rendered[row], expected, &bounds)
                };
                let mismatch = if actual_rows.len() != expected_lines.len() {
                    true
                } else if sort_mode == "rowsort" {
                    crate::comparison::unmatched_expected(
                        expected_lines.len(),
                        actual_rows.len(),
                        |e, a| matches(a, &expected_lines[e]),
                    )
                    .is_some()
                } else {
                    !expected_lines
                        .iter()
                        .enumerate()
                        .all(|(row, expected)| matches(row, expected))
                };
                if mismatch {
                    let mut actual_lines: Vec<_> =
                        rendered.iter().map(|row| row.join(" ")).collect();
                    if sort_mode == "rowsort" {
                        actual_lines.sort();
                        expected_lines.sort();
                    }
                    return Err(TestUtilError::internal(format!(
                        "{label}:{start_line}: query mismatch:\nSQL: {sql}{}\nExpected ({}):\n{}\nActual ({}):\n{}",
                        describe_policies(&policies),
                        expected_lines.len(),
                        expected_lines.join("\n"),
                        actual_lines.len(),
                        actual_lines.join("\n"),
                    ))
                    .into());
                }
            }
            other => {
                return Err(TestUtilError::internal(format!(
                    "{label}:{start_line}: unknown SLT directive '{other}'"
                ))
                .into());
            }
        }
    }
    Ok(())
}

pub(crate) fn error_matches(pattern: &str, actual: ErrorCode, message: &str) -> bool {
    if actual == ErrorCode::Internal {
        return false;
    }
    let (token, remainder) = pattern
        .split_once(char::is_whitespace)
        .unwrap_or((pattern, ""));
    let token = token.to_ascii_lowercase().replace('_', "");
    let code = if token == "outofmemory" {
        Some(ErrorCode::MemoryLimitExceeded)
    } else {
        ErrorCode::ALL.iter().copied().find(|code| {
            code.as_str()
                .bytes()
                .filter(|&b| b != b'_')
                .eq(token.bytes())
        })
    };
    let message = message.to_ascii_lowercase();
    if let Some(expected) = code {
        actual == expected && message.contains(&remainder.trim().to_ascii_lowercase())
    } else {
        let pattern = pattern.to_ascii_lowercase();
        message.contains(&pattern)
    }
}

fn exec_slt_statement(ctx: &mut SessionContext, sql: &str) -> exn::Result<(), TestUtilError> {
    let trimmed = sql.trim().trim_end_matches(';');
    let upper = trimmed.to_ascii_uppercase();
    if upper.starts_with("CREATE TABLE ") {
        let orig_rest = &trimmed["CREATE TABLE ".len()..];
        let mut tokens = orig_rest.splitn(3, char::is_whitespace);
        if let Some(raw_name) = tokens.next() {
            let table_name = raw_name.trim().to_string();
            let after_name = orig_rest[table_name.len()..].trim_start();
            // Fast in-memory CTAS shorthand (`CREATE TABLE <name> AS <query>`) without
            // LOCATION/OPTIONS/USING clauses so declarative `.slt` fixtures need no warehouse dir.
            if after_name.len() >= 2
                && after_name[..2].eq_ignore_ascii_case("AS")
                && after_name[2..].starts_with(char::is_whitespace)
            {
                let after_as = after_name[2..].trim_start();
                let df = ctx
                    .fixture_query(after_as)
                    .map_err(TestUtilError::from_dataframe)?;
                let schema = df.schema();
                let batches = df.collect().map_err(TestUtilError::from_dataframe)?;
                ctx.register_memory(table_name, schema, batches);
                return Ok(());
            }
        }
    }
    match ctx
        .execute_etl_sql(trimmed)
        .map_err(TestUtilError::from_dataframe)?
    {
        SqlOutput::Rows { .. } | SqlOutput::Explain(_) => Ok(()),
    }
}

/// Text of one row for exact comparison and diagnostics. `R` floats use the lossless
/// canonical form; every other value uses its SQL display text.
fn format_slt_row(row: &[ScalarValue], types_str: &str) -> Vec<String> {
    row.iter()
        .enumerate()
        .map(|(idx, sv)| match types_str.as_bytes().get(idx) {
            _ if sv.is_null() => "NULL".to_string(),
            Some(b'R') => canonical_text(sv),
            _ => sv.to_string(),
        })
        .collect()
}

/// Keep the actual column boundaries. A text field can contain spaces and numeric-looking
/// words, so splitting the whole line could apply the next column's bound to text. Columns
/// without a declared policy must match their exact text.
fn row_matches(
    values: &[ScalarValue],
    rendered: &[String],
    mut expected: &str,
    bounds: &[Comparison],
) -> bool {
    for (index, (value, text)) in values.iter().zip(rendered).enumerate() {
        if index != 0 {
            let Some(rest) = expected.strip_prefix(' ') else {
                return false;
            };
            expected = rest;
        }
        let bound = bounds.get(index).copied().unwrap_or(Comparison::Exact);
        if bound.is_exact() || value.is_null() {
            let Some(rest) = expected.strip_prefix(text.as_str()) else {
                return false;
            };
            expected = rest;
            continue;
        }
        let token = expected.split(' ').next().unwrap_or_default();
        let parsed = match value {
            ScalarValue::Float64(_) => token.parse::<f64>().map(ScalarValue::Float64).ok(),
            ScalarValue::Float32(_) => token.parse::<f32>().map(ScalarValue::Float32).ok(),
            _ => None,
        };
        let Some(parsed) = parsed else {
            return false;
        };
        if compare_values(&parsed, value, bound, FloatIdentity::Sql).is_err() {
            return false;
        }
        expected = &expected[token.len()..];
    }
    expected.is_empty()
}

/// A bound declared by a `policy` line for one column of the next query.
#[derive(Debug, Clone, PartialEq)]
struct SltPolicy {
    column: usize,
    kind: SltBound,
    justification: String,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum SltBound {
    Ulp(u32),
    Relative(f64),
}

/// `Comparison` carries a static justification; the directive's own text is reported with
/// every mismatch.
const SLT_POLICY: &str = "declared by an .slt policy directive";

impl SltPolicy {
    fn parse(parts: &[&str]) -> Result<Self, String> {
        let [_, column, kind, max, justification @ ..] = parts else {
            return Err("expected 'policy <column> ulp|relative <max> <justification>'".to_owned());
        };
        let column = column
            .parse::<usize>()
            .ok()
            .filter(|&c| c > 0)
            .ok_or_else(|| format!("policy column must be a 1-based index, got '{column}'"))?;
        if justification.len() < 3 {
            return Err(
                "policy justification must explain the bound in at least three words".to_owned(),
            );
        }
        let kind = match *kind {
            "ulp" => SltBound::Ulp(
                max.parse::<u32>()
                    .ok()
                    .filter(|&m| m > 0)
                    .ok_or_else(|| format!("ulp bound must be a positive integer, got '{max}'"))?,
            ),
            "relative" => SltBound::Relative(
                max.parse::<f64>()
                    .map_err(|_| format!("relative bound must be a number, got '{max}'"))?,
            ),
            other => return Err(format!("unknown policy kind '{other}'")),
        };
        let policy = Self {
            column,
            kind,
            justification: justification.join(" "),
        };
        policy.comparison().validate().map_err(|err| err.message)?;
        Ok(policy)
    }

    fn comparison(&self) -> Comparison {
        match self.kind {
            SltBound::Ulp(max) => Comparison::Ulp {
                max,
                justification: SLT_POLICY,
            },
            SltBound::Relative(max) => Comparison::Relative {
                max,
                justification: SLT_POLICY,
            },
        }
    }

    fn column_policy(&self) -> ColumnPolicy {
        ColumnPolicy {
            column: self.column - 1,
            comparison: self.comparison(),
        }
    }
}

fn describe_policies(policies: &[SltPolicy]) -> String {
    policies
        .iter()
        .map(|p| {
            let bound = match p.kind {
                SltBound::Ulp(max) => format!("ulp {max}"),
                SltBound::Relative(max) => format!("relative {max:e}"),
            };
            format!(
                "\nPolicy: column {} {bound} ({})",
                p.column, p.justification
            )
        })
        .collect()
}
