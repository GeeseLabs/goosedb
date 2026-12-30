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

//! Zero-SQL dataset comparison (`goose diff <a> <b>`).

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::io;
use std::io::Write;
use std::path::Path;

use clap::Args;
use clap::ValueEnum;
use goose_control::scalar_to_json;
use goose_dataframe::Database;
use goose_dataframe::DatabaseOptions;
use goose_ir::ScalarValue;
use serde::Serialize;
use serde_json::Value;

use crate::cli::ConnectionArgs;
use crate::dataset;
use crate::dataset::Dataset;
use crate::error::CliError;
use crate::inspect::QueryRunner;
use crate::output::AGENT_MAX_PAYLOAD_BYTES;
use crate::output::bound_agent_rows;
use crate::output::truncate_agent_value;
use crate::repl::ident::quote_ident;
use crate::repl::ident::quote_string_literal;

/// Output format for `goose diff`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
#[value(rename_all = "lowercase")]
pub enum DiffFormat {
    Table,
    Json,
}

#[derive(Args)]
#[command(after_help = r#"Examples:
  goose diff v1.parquet v2.parquet
  goose diff before.csv after.csv --key id --limit 50
  goose diff prod.orders staging.orders -w Goosefile.toml --key order_id --format json
  goose diff -C prod lake.core.orders_v1 lake.core.orders_v2 --key order_id
  goose diff before.csv after.csv --key id --show-sql"#)]
pub struct DiffArgs {
    /// Left file or dataset directory, remote URI, or workspace/remote relation
    pub left: String,
    /// Right file or dataset directory, remote URI, or workspace/remote relation
    pub right: String,
    /// Key column(s) for keyed row diff (`FULL OUTER JOIN` + `IS DISTINCT FROM`), comma-separated
    #[arg(long, value_delimiter = ',', value_name = "COL")]
    pub key: Vec<String>,
    /// Maximum differing rows to display per section
    #[arg(long, default_value_t = 20, value_name = "N")]
    pub limit: usize,
    /// Output format: table or json
    #[arg(long, value_enum)]
    pub format: Option<DiffFormat>,
    /// Enable agent mode: bounded JSON output and structured JSON errors
    #[arg(long)]
    pub agent: bool,
    /// Print the equivalent GooseDB SQL queries and exit without running them
    #[arg(long)]
    pub show_sql: bool,
    /// Choose a Goosefile for workspace relations or remote URI auth
    #[arg(short = 'w', long, value_name = "FILE")]
    pub workspace: Option<String>,
    /// Disable automatic Goosefile discovery
    #[arg(long)]
    pub no_workspace: bool,
    /// Select a named workspace profile overlay (env: GOOSE_PROFILE)
    #[arg(long, value_name = "NAME")]
    pub profile: Option<String>,
    #[command(flatten)]
    pub remote: ConnectionArgs,
}

impl std::fmt::Debug for DiffArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DiffArgs")
            .field("left", &self.left)
            .field("right", &self.right)
            .finish_non_exhaustive()
    }
}

/// Exit outcome for `goose diff`: `0` identical, `1` differences found (`Err` maps to `2`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiffOutcome {
    Identical,
    Different,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ColumnDef {
    pub name: String,
    pub data_type: String,
    pub nullable: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TypeChange {
    pub name: String,
    pub left_type: String,
    pub right_type: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct NullabilityChange {
    pub name: String,
    pub left_nullable: bool,
    pub right_nullable: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct OrderChange {
    pub name: String,
    pub left_index: usize,
    pub right_index: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SharedColumn {
    pub name: String,
    pub left_type: String,
    pub right_type: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SchemaDiff {
    pub identical: bool,
    pub added: Vec<ColumnDef>,
    pub removed: Vec<ColumnDef>,
    pub type_changed: Vec<TypeChange>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub nullability_changed: Vec<NullabilityChange>,
    pub reordered: Vec<OrderChange>,
    #[serde(skip)]
    pub shared: Vec<SharedColumn>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RowCountDiff {
    pub left: usize,
    pub right: usize,
    pub delta: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ColumnSummaryDiff {
    pub column: String,
    pub left_nulls: usize,
    pub right_nulls: usize,
    pub left_min: Option<Value>,
    pub right_min: Option<Value>,
    pub left_max: Option<Value>,
    pub right_max: Option<Value>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "mode", rename_all = "lowercase")]
pub enum RowDiffReport {
    Keyed {
        keys: Vec<String>,
        columns: Vec<String>,
        rows: Vec<Vec<Value>>,
        truncated: bool,
    },
    Multiset {
        columns: Vec<String>,
        removed: Vec<Vec<Value>>,
        added: Vec<Vec<Value>>,
        truncated: bool,
    },
}

impl RowDiffReport {
    fn is_empty(&self) -> bool {
        match self {
            Self::Keyed {
                rows, truncated, ..
            } => rows.is_empty() && !*truncated,
            Self::Multiset {
                removed,
                added,
                truncated,
                ..
            } => removed.is_empty() && added.is_empty() && !*truncated,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct DiffReport {
    pub version: u8,
    pub identical: bool,
    pub left: String,
    pub right: String,
    pub schema_diff: SchemaDiff,
    pub row_count: RowCountDiff,
    pub column_summary_diffs: Vec<ColumnSummaryDiff>,
    pub row_diff: RowDiffReport,
}

struct ResolvedSource {
    display: String,
    describe_expr: String,
    from_expr: String,
}

fn is_orderable_type(data_type: &str) -> bool {
    let upper = data_type.to_ascii_uppercase();
    !upper.starts_with("VARIANT")
        && !upper.starts_with("LIST")
        && !upper.starts_with("STRUCT")
        && !upper.starts_with("MAP")
}

fn is_uri(raw: &str) -> bool {
    goose_io::is_remote_uri(raw) || goose_io::is_sample_uri(raw)
}

/// Whether `raw` names a local file or dataset directory. A bare name that is a directory can
/// also be a relation, which `prefer_relation` decides for.
fn is_local_data(raw: &str, prefer_relation: bool) -> bool {
    let path = Path::new(raw);
    !is_uri(raw)
        && (path.is_file()
            || path.is_dir() && (!prefer_relation || dataset::is_explicit_local_path(raw)))
}

fn local_dataset(raw: &str) -> exn::Result<Dataset, CliError> {
    let path = Path::new(raw);
    if path.is_dir() {
        Dataset::directory(path)
    } else {
        Dataset::file(path)
    }
}

/// Resolves a remote URI or a relation, the sources that need no local data.
fn resolve_named_source(raw: &str) -> exn::Result<ResolvedSource, CliError> {
    if is_uri(raw) {
        return Ok(ResolvedSource {
            display: goose_io::redact_uri(raw),
            describe_expr: quote_string_literal(raw),
            from_expr: dataset::uri_sql(raw),
        });
    }
    let quoted = crate::repl::quote_table(raw)?;
    Ok(ResolvedSource {
        display: raw.to_owned(),
        describe_expr: quoted.clone(),
        from_expr: quoted,
    })
}

fn reject_glob(raw: &str) -> exn::Result<(), CliError> {
    if dataset::has_glob_chars(raw) {
        exn::bail!(CliError::invalid_arg(
            "Expected a local path, remote URI, or workspace relation without glob characters"
        ));
    }
    Ok(())
}

fn resolve_source(
    raw: &str,
    allow_missing_local: bool,
    prefer_relation: bool,
) -> exn::Result<ResolvedSource, CliError> {
    reject_glob(raw)?;
    let path = Path::new(raw);
    if !is_uri(raw) && !path.is_dir() && path.exists() {
        dataset::ensure_regular_file(path)?;
    }
    let data = if is_local_data(raw, prefer_relation) {
        Some(local_dataset(raw)?)
    } else if allow_missing_local && !prefer_relation && !is_uri(raw) {
        Dataset::file(Path::new(raw)).ok()
    } else {
        None
    };
    match data {
        Some(data) => {
            let sql_path = data.sql_path()?;
            Ok(ResolvedSource {
                display: raw.to_owned(),
                describe_expr: quote_string_literal(&sql_path),
                from_expr: data.sql()?,
            })
        }
        None => resolve_named_source(raw),
    }
}

/// Computes schema differences between two column lists.
pub fn compute_schema_diff(left: &[ColumnDef], right: &[ColumnDef]) -> SchemaDiff {
    let left_map: HashMap<&str, (usize, &ColumnDef)> = left
        .iter()
        .enumerate()
        .map(|(idx, col)| (col.name.as_str(), (idx, col)))
        .collect();
    let right_map: HashMap<&str, (usize, &ColumnDef)> = right
        .iter()
        .enumerate()
        .map(|(idx, col)| (col.name.as_str(), (idx, col)))
        .collect();

    let mut removed = Vec::new();
    let mut type_changed = Vec::new();
    let mut nullability_changed = Vec::new();
    let mut shared = Vec::new();
    let mut shared_positions = Vec::new();

    for (l_idx, l_col) in left.iter().enumerate() {
        if let Some(&(r_idx, r_col)) = right_map.get(l_col.name.as_str()) {
            if !l_col.data_type.eq_ignore_ascii_case(&r_col.data_type) {
                type_changed.push(TypeChange {
                    name: l_col.name.clone(),
                    left_type: l_col.data_type.clone(),
                    right_type: r_col.data_type.clone(),
                });
            }
            if l_col.nullable != r_col.nullable {
                nullability_changed.push(NullabilityChange {
                    name: l_col.name.clone(),
                    left_nullable: l_col.nullable,
                    right_nullable: r_col.nullable,
                });
            }
            shared.push(SharedColumn {
                name: l_col.name.clone(),
                left_type: l_col.data_type.clone(),
                right_type: r_col.data_type.clone(),
            });
            shared_positions.push((l_col.name.clone(), l_idx, r_idx));
        } else {
            removed.push(l_col.clone());
        }
    }

    let added: Vec<ColumnDef> = right
        .iter()
        .filter(|col| !left_map.contains_key(col.name.as_str()))
        .cloned()
        .collect();

    let right_shared_ranks: HashMap<&str, usize> = right
        .iter()
        .filter(|col| left_map.contains_key(col.name.as_str()))
        .enumerate()
        .map(|(rank, col)| (col.name.as_str(), rank))
        .collect();

    let mut reordered = Vec::new();
    for (l_rank, (name, l_idx, r_idx)) in shared_positions.iter().enumerate() {
        let r_rank = right_shared_ranks[name.as_str()];
        if l_rank != r_rank && l_idx != r_idx {
            reordered.push(OrderChange {
                name: name.clone(),
                left_index: *l_idx,
                right_index: *r_idx,
            });
        }
    }

    let identical = added.is_empty()
        && removed.is_empty()
        && type_changed.is_empty()
        && nullability_changed.is_empty()
        && reordered.is_empty();
    SchemaDiff {
        identical,
        added,
        removed,
        type_changed,
        nullability_changed,
        reordered,
        shared,
    }
}

/// Builds the keyed `FULL OUTER JOIN` + `IS DISTINCT FROM` SQL query.
pub fn build_keyed_diff_sql(
    left_from: &str,
    right_from: &str,
    keys: &[String],
    shared: &[SharedColumn],
    limit: usize,
) -> String {
    let key_set: Vec<&str> = keys.iter().map(String::as_str).collect();
    let non_keys: Vec<&SharedColumn> = shared
        .iter()
        .filter(|c| !key_set.contains(&c.name.as_str()))
        .collect();

    let mut select_items = vec![
        "CASE WHEN __left.__present IS NULL THEN 'ADDED' WHEN __right.__present IS NULL THEN 'REMOVED' ELSE 'MODIFIED' END AS \"__diff\"".to_owned(),
    ];
    let mut join_conds = Vec::with_capacity(keys.len());
    let mut order_items = Vec::with_capacity(keys.len());
    for key in keys {
        let qk = quote_ident(key);
        let needs_cast = shared
            .iter()
            .find(|c| c.name == *key)
            .is_some_and(|c| !c.left_type.eq_ignore_ascii_case(&c.right_type));
        let (lk, rk) = if needs_cast {
            (
                format!("CAST(__left.{qk} AS VARCHAR)"),
                format!("CAST(__right.{qk} AS VARCHAR)"),
            )
        } else {
            (format!("__left.{qk}"), format!("__right.{qk}"))
        };
        select_items.push(format!("COALESCE({lk}, {rk}) AS {qk}"));
        join_conds.push(format!("{lk} IS NOT DISTINCT FROM {rk}"));
        order_items.push(format!("COALESCE({lk}, {rk})"));
    }

    let mut diff_preds = Vec::new();
    for col in &non_keys {
        let qc = quote_ident(&col.name);
        let left_alias = quote_ident(&format!("left.{}", col.name));
        let right_alias = quote_ident(&format!("right.{}", col.name));
        let (lc, rc) = if col.left_type.eq_ignore_ascii_case(&col.right_type) {
            (format!("__left.{qc}"), format!("__right.{qc}"))
        } else {
            (
                format!("CAST(__left.{qc} AS VARCHAR)"),
                format!("CAST(__right.{qc} AS VARCHAR)"),
            )
        };
        select_items.push(format!("{lc} AS {left_alias}"));
        select_items.push(format!("{rc} AS {right_alias}"));
        diff_preds.push(format!("{lc} IS DISTINCT FROM {rc}"));
    }

    let mut where_clause = "__left.__present IS NULL OR __right.__present IS NULL".to_owned();
    if !diff_preds.is_empty() {
        where_clause.push_str(" OR (");
        where_clause.push_str(&diff_preds.join(" OR "));
        where_clause.push(')');
    }

    format!(
        "WITH __left AS (SELECT 1 AS __present, * FROM {left_from}), __right AS (SELECT 1 AS __present, * FROM {right_from}) SELECT {} FROM __left FULL OUTER JOIN __right ON {} WHERE {} ORDER BY {} LIMIT {}",
        select_items.join(", "),
        join_conds.join(" AND "),
        where_clause,
        order_items.join(", "),
        limit,
    )
}

/// Builds the pair of multiset `EXCEPT ALL` queries `(removed_sql, added_sql)` for unkeyed diff.
pub fn build_multiset_diff_sql(
    left_from: &str,
    right_from: &str,
    shared: &[SharedColumn],
    limit: usize,
) -> (String, String) {
    let proj = if shared.is_empty() {
        "*".to_owned()
    } else {
        shared
            .iter()
            .map(|c| {
                let qc = quote_ident(&c.name);
                if c.left_type.eq_ignore_ascii_case(&c.right_type) {
                    qc
                } else {
                    format!("CAST({qc} AS VARCHAR) AS {qc}")
                }
            })
            .collect::<Vec<_>>()
            .join(", ")
    };
    let removed = format!(
        "SELECT {proj} FROM {left_from} EXCEPT ALL SELECT {proj} FROM {right_from} LIMIT {limit}"
    );
    let added = format!(
        "SELECT {proj} FROM {right_from} EXCEPT ALL SELECT {proj} FROM {left_from} LIMIT {limit}"
    );
    (removed, added)
}

fn build_summary_sql(from_expr: &str, shared: &[SharedColumn]) -> String {
    let mut items = vec!["COUNT(*) AS __row_count".to_owned()];
    for (idx, col) in shared.iter().enumerate() {
        let qc = quote_ident(&col.name);
        items.push(format!("COUNT(*) - COUNT({qc}) AS __nulls_{idx}"));
        if is_orderable_type(&col.left_type) && is_orderable_type(&col.right_type) {
            items.push(format!("CAST(MIN({qc}) AS VARCHAR) AS __min_{idx}"));
            items.push(format!("CAST(MAX({qc}) AS VARCHAR) AS __max_{idx}"));
        } else {
            items.push(format!("CAST(NULL AS VARCHAR) AS __min_{idx}"));
            items.push(format!("CAST(NULL AS VARCHAR) AS __max_{idx}"));
        }
    }
    format!("SELECT {} FROM {from_expr}", items.join(", "))
}

/// Resolves a source for a coordinator. Local data goes into `inputs`; `packed` keeps the file
/// that stands for a directory until it is uploaded.
fn resolve_remote_source(
    raw: &str,
    upload_alias: &str,
    inputs: &mut BTreeMap<String, String>,
    packed: &mut Vec<tempfile::NamedTempFile>,
) -> exn::Result<ResolvedSource, CliError> {
    reject_glob(raw)?;
    let path = Path::new(raw);
    if !is_uri(raw) && !path.is_dir() && path.exists() {
        dataset::ensure_regular_file(path)?;
    }
    if is_local_data(raw, true) {
        let data = local_dataset(raw)?;
        let upload = if data.path.is_dir() || data.reader == "read_avro" {
            let file = data.pack()?;
            let path = file.path().to_string_lossy().into_owned();
            packed.push(file);
            path
        } else {
            raw.to_owned()
        };
        inputs.insert(upload_alias.to_owned(), upload);
        return Ok(ResolvedSource {
            display: raw.to_owned(),
            describe_expr: upload_alias.to_owned(),
            from_expr: upload_alias.to_owned(),
        });
    }
    if !is_uri(raw) && dataset::is_explicit_local_path(raw) {
        exn::bail!(CliError::invalid_arg(format!(
            "Local file '{raw}' does not exist"
        )));
    }
    resolve_named_source(raw)
}

async fn describe_columns(
    runner: &mut QueryRunner,
    src: &ResolvedSource,
) -> exn::Result<Vec<ColumnDef>, CliError> {
    let (schema, _) = runner
        .query_batches(&format!("SELECT * FROM {} LIMIT 0", src.from_expr))
        .await?;
    Ok(schema
        .fields
        .iter()
        .map(|f| ColumnDef {
            name: f.name.clone(),
            data_type: f.data_type.sql_name(),
            nullable: f.nullable,
        })
        .collect())
}

#[derive(Default)]
struct SideSummary {
    row_count: usize,
    columns: BTreeMap<String, (usize, Option<Value>, Option<Value>)>,
}

async fn run_summary(
    runner: &mut QueryRunner,
    from_expr: &str,
    shared: &[SharedColumn],
) -> exn::Result<SideSummary, CliError> {
    let sql = build_summary_sql(from_expr, shared);
    let (_, batches) = runner.query_batches(&sql).await?;
    let mut summary = SideSummary::default();
    if let Some(batch) = batches.into_iter().next() {
        let batch = batch.compact();
        if batch.num_rows > 0 {
            let row = batch.get_row(0);
            summary.row_count = scalar_to_usize(row.first());
            for (idx, col) in shared.iter().enumerate() {
                let base = 1 + idx * 3;
                let nulls = scalar_to_usize(row.get(base));
                let min = row
                    .get(base + 1)
                    .filter(|v| !v.is_null())
                    .map(scalar_to_json);
                let max = row
                    .get(base + 2)
                    .filter(|v| !v.is_null())
                    .map(scalar_to_json);
                summary.columns.insert(col.name.clone(), (nulls, min, max));
            }
        }
    }
    Ok(summary)
}

fn scalar_to_usize(val: Option<&ScalarValue>) -> usize {
    match val {
        Some(ScalarValue::Int64(n)) if *n >= 0 => *n as usize,
        Some(ScalarValue::UInt64(n)) => *n as usize,
        Some(ScalarValue::Int32(n)) if *n >= 0 => *n as usize,
        _ => 0,
    }
}

struct CollectedRows {
    columns: Vec<String>,
    rows: Vec<Vec<Value>>,
    truncated: bool,
}

async fn collect_rows(
    runner: &mut QueryRunner,
    sql: &str,
    limit: usize,
    agent_bounds: bool,
) -> exn::Result<CollectedRows, CliError> {
    let (schema, batches) = runner.query_batches(sql).await?;
    let columns: Vec<String> = schema.fields.iter().map(|f| f.name.clone()).collect();
    let mut rows = Vec::new();
    let mut truncated = false;
    for batch in batches {
        let batch = batch.compact();
        for i in 0..batch.num_rows {
            if rows.len() >= limit {
                truncated = true;
                break;
            }
            let row: Vec<Value> = batch
                .get_row(i)
                .iter()
                .map(|cell| {
                    let json = scalar_to_json(cell);
                    if agent_bounds {
                        truncate_agent_value(json).0
                    } else {
                        json
                    }
                })
                .collect();
            rows.push(row);
        }
        if truncated {
            break;
        }
    }
    if agent_bounds {
        let (bounded, payload_truncated) = bound_agent_rows(rows, AGENT_MAX_PAYLOAD_BYTES);
        rows = bounded;
        truncated |= payload_truncated;
    }
    Ok(CollectedRows {
        columns,
        rows,
        truncated,
    })
}

fn render_show_sql(
    left: &ResolvedSource,
    right: &ResolvedSource,
    keys: &[String],
    shared: &[SharedColumn],
    limit: usize,
) -> String {
    let mut lines = vec![
        "-- 1. Schema diff".to_owned(),
        format!("DESCRIBE {};", left.describe_expr),
        format!("DESCRIBE {};", right.describe_expr),
        String::new(),
        "-- 2. Row-count & summary diff".to_owned(),
        format!("{};", build_summary_sql(&left.from_expr, shared)),
        format!("{};", build_summary_sql(&right.from_expr, shared)),
        String::new(),
        "-- 3. Row diff".to_owned(),
    ];
    if !keys.is_empty() {
        lines.push(format!(
            "{};",
            build_keyed_diff_sql(&left.from_expr, &right.from_expr, keys, shared, limit)
        ));
    } else {
        let (removed, added) =
            build_multiset_diff_sql(&left.from_expr, &right.from_expr, shared, limit);
        lines.push(format!("{removed};"));
        lines.push(format!("{added};"));
    }
    lines.join("\n")
}

fn render_table(report: &DiffReport, out: &mut impl Write) -> io::Result<()> {
    let status = if report.identical {
        "identical"
    } else {
        "differences found"
    };
    writeln!(out, "Diff: {} vs {}  ({status})", report.left, report.right)?;
    if report.schema_diff.identical {
        writeln!(
            out,
            "Schema: identical ({} columns)",
            report.schema_diff.shared.len()
        )?;
    } else {
        writeln!(out, "Schema differences:")?;
        for col in &report.schema_diff.added {
            writeln!(out, "  + {} {}", col.name, col.data_type)?;
        }
        for col in &report.schema_diff.removed {
            writeln!(out, "  - {} {}", col.name, col.data_type)?;
        }
        for tc in &report.schema_diff.type_changed {
            writeln!(out, "  ~ {} {} -> {}", tc.name, tc.left_type, tc.right_type)?;
        }
        for change in &report.schema_diff.nullability_changed {
            writeln!(
                out,
                "  ~ {} nullable {} -> {}",
                change.name, change.left_nullable, change.right_nullable
            )?;
        }
        for ord in &report.schema_diff.reordered {
            writeln!(
                out,
                "  @ {} column position {} -> {}",
                ord.name, ord.left_index, ord.right_index
            )?;
        }
    }
    writeln!(
        out,
        "Rows: left={} right={} (delta={:+})",
        report.row_count.left, report.row_count.right, report.row_count.delta
    )?;
    if !report.column_summary_diffs.is_empty() {
        writeln!(out, "Column summary deltas:")?;
        for delta in &report.column_summary_diffs {
            writeln!(
                out,
                "  {}  nulls: {} -> {}  min: {} -> {}  max: {} -> {}",
                delta.column,
                delta.left_nulls,
                delta.right_nulls,
                delta.left_min.as_ref().unwrap_or(&Value::Null),
                delta.right_min.as_ref().unwrap_or(&Value::Null),
                delta.left_max.as_ref().unwrap_or(&Value::Null),
                delta.right_max.as_ref().unwrap_or(&Value::Null),
            )?;
        }
    }
    if report.row_diff.is_empty() {
        writeln!(out, "Row diff: identical")?;
    } else {
        let truncated = match &report.row_diff {
            RowDiffReport::Keyed {
                columns,
                rows,
                truncated,
                ..
            } => {
                writeln!(out, "Row diff ({}):", columns.join(", "))?;
                for row in rows {
                    writeln!(out, "  {}", serde_json::to_string(row)?)?;
                }
                *truncated
            }
            RowDiffReport::Multiset {
                columns,
                removed,
                added,
                truncated,
            } => {
                writeln!(out, "Row diff ({}):", columns.join(", "))?;
                for row in removed {
                    writeln!(out, "  - {}", serde_json::to_string(row)?)?;
                }
                for row in added {
                    writeln!(out, "  + {}", serde_json::to_string(row)?)?;
                }
                *truncated
            }
        };
        if truncated {
            writeln!(out, "  ... (truncated; pass --limit to show more)")?;
        }
    }
    Ok(())
}

async fn ensure_unique_keys(
    runner: &mut QueryRunner,
    side: &str,
    display: &str,
    from_expr: &str,
    keys: &[String],
) -> exn::Result<(), CliError> {
    let quoted_keys = keys
        .iter()
        .map(|k| quote_ident(k))
        .collect::<Vec<_>>()
        .join(", ");
    let sql =
        format!("SELECT 1 FROM {from_expr} GROUP BY {quoted_keys} HAVING COUNT(*) > 1 LIMIT 1");
    let (_, batches) = runner.query_batches(&sql).await?;
    if batches.iter().any(|b| b.num_rows > 0) {
        let key_list = keys.join(", ");
        exn::bail!(CliError::invalid_arg(format!(
            "Duplicate key values for --key {key_list} in {side} target '{display}'; add more --key columns to uniquely identify rows or omit --key for multiset diff"
        )));
    }
    Ok(())
}

fn validate_key_columns(
    keys: &[String],
    left: &ResolvedSource,
    right: &ResolvedSource,
    left_cols: &[ColumnDef],
    right_cols: &[ColumnDef],
) -> exn::Result<(), CliError> {
    for key in keys {
        if !left_cols.iter().any(|c| c.name == *key) {
            exn::bail!(CliError::invalid_arg(format!(
                "Key column '{key}' not found in left target '{}'",
                left.display
            )));
        }
        if !right_cols.iter().any(|c| c.name == *key) {
            exn::bail!(CliError::invalid_arg(format!(
                "Key column '{key}' not found in right target '{}'",
                right.display
            )));
        }
    }
    Ok(())
}

async fn execute_diff(
    runner: &mut QueryRunner,
    left: ResolvedSource,
    right: ResolvedSource,
    keys: Vec<String>,
    limit: usize,
    agent: bool,
    format_opt: Option<DiffFormat>,
) -> exn::Result<DiffOutcome, CliError> {
    let left_cols = describe_columns(runner, &left).await?;
    let right_cols = describe_columns(runner, &right).await?;
    let schema_diff = compute_schema_diff(&left_cols, &right_cols);
    validate_key_columns(&keys, &left, &right, &left_cols, &right_cols)?;

    let left_summary = run_summary(runner, &left.from_expr, &schema_diff.shared).await?;
    let right_summary = run_summary(runner, &right.from_expr, &schema_diff.shared).await?;
    let row_count = RowCountDiff {
        left: left_summary.row_count,
        right: right_summary.row_count,
        delta: right_summary.row_count as i64 - left_summary.row_count as i64,
    };

    let agent_bounds = agent;
    let format = format_opt.unwrap_or(if agent {
        DiffFormat::Json
    } else {
        DiffFormat::Table
    });
    let bound = |v: Option<Value>| {
        if agent_bounds {
            v.map(|val| truncate_agent_value(val).0)
        } else {
            v
        }
    };
    let mut column_summary_diffs = Vec::new();
    for col in &schema_diff.shared {
        let (l_nulls, l_min, l_max) = left_summary
            .columns
            .get(&col.name)
            .cloned()
            .unwrap_or((0, None, None));
        let (r_nulls, r_min, r_max) = right_summary
            .columns
            .get(&col.name)
            .cloned()
            .unwrap_or((0, None, None));
        if l_nulls != r_nulls || l_min != r_min || l_max != r_max {
            column_summary_diffs.push(ColumnSummaryDiff {
                column: col.name.clone(),
                left_nulls: l_nulls,
                right_nulls: r_nulls,
                left_min: bound(l_min),
                right_min: bound(r_min),
                left_max: bound(l_max),
                right_max: bound(r_max),
            });
        }
    }

    let fetch_limit = limit.saturating_add(1);
    let row_diff = if schema_diff.shared.is_empty() {
        RowDiffReport::Multiset {
            columns: Vec::new(),
            removed: Vec::new(),
            added: Vec::new(),
            truncated: false,
        }
    } else if !keys.is_empty() {
        ensure_unique_keys(runner, "left", &left.display, &left.from_expr, &keys).await?;
        ensure_unique_keys(runner, "right", &right.display, &right.from_expr, &keys).await?;
        let sql = build_keyed_diff_sql(
            &left.from_expr,
            &right.from_expr,
            &keys,
            &schema_diff.shared,
            fetch_limit,
        );
        let collected = collect_rows(runner, &sql, limit, agent_bounds).await?;
        RowDiffReport::Keyed {
            keys,
            columns: collected.columns,
            rows: collected.rows,
            truncated: collected.truncated,
        }
    } else {
        let (removed_sql, added_sql) = build_multiset_diff_sql(
            &left.from_expr,
            &right.from_expr,
            &schema_diff.shared,
            fetch_limit,
        );
        let removed = collect_rows(runner, &removed_sql, limit, agent_bounds).await?;
        let added = collect_rows(runner, &added_sql, limit, agent_bounds).await?;
        RowDiffReport::Multiset {
            columns: removed.columns,
            removed: removed.rows,
            added: added.rows,
            truncated: removed.truncated || added.truncated,
        }
    };

    let identical =
        schema_diff.identical && row_count.left == row_count.right && row_diff.is_empty();

    let report = DiffReport {
        version: 1,
        identical,
        left: left.display,
        right: right.display,
        schema_diff,
        row_count,
        column_summary_diffs,
        row_diff,
    };

    let mut out = io::stdout().lock();
    match format {
        DiffFormat::Json => {
            serde_json::to_writer(&mut out, &report)
                .map_err(|e| CliError::from_output(e.into()))?;
            writeln!(out)
        }
        DiffFormat::Table => render_table(&report, &mut out),
    }
    .map_err(CliError::from_output)?;

    Ok(if identical {
        DiffOutcome::Identical
    } else {
        DiffOutcome::Different
    })
}

pub(crate) async fn run(mut args: DiffArgs) -> exn::Result<DiffOutcome, CliError> {
    args.left = dataset::normalize_file_uri(&args.left)?;
    args.right = dataset::normalize_file_uri(&args.right)?;
    let keys: Vec<String> = args
        .key
        .iter()
        .map(|k| k.trim().to_owned())
        .filter(|k| !k.is_empty())
        .collect();

    let left_is_local = is_local_data(&args.left, true);
    let right_is_local = is_local_data(&args.right, true);
    let both_local_files = left_is_local && right_is_local;

    let remote_target =
        if args.remote.connect.is_some() || (!both_local_files && args.workspace.is_none()) {
            crate::config::client::resolve_coordinator_target(&args.remote)?
        } else {
            if args.remote.token.is_some() || args.remote.token_file.is_some() {
                exn::bail!(CliError::invalid_arg(
                    "Explicit credentials require --connect (-C) to select a coordinator"
                ));
            }
            None
        };

    if args.show_sql {
        let left = resolve_source(&args.left, true, remote_target.is_some())?;
        let right = resolve_source(&args.right, true, remote_target.is_some())?;
        let shared = if let Some(target) = remote_target {
            let settings = crate::config::layers::Settings::load(&args.remote.files, false)?;
            let ws_loc = crate::workspace::location(
                args.workspace,
                settings.file.client.workspace.clone(),
                args.no_workspace,
            )?;
            let spec = crate::workspace::load_with_profile(
                ws_loc.as_deref(),
                args.profile.as_deref(),
                goose_io::workspace::TrustPosture::RemoteUntrusted,
            )
            .await?;
            let client = crate::client::Remote::from_target(&target)?
                .with_stage_execution_mode(settings.file.execution.stage_execution_mode)
                .with_workspace(spec)?;
            let mut remote_runner = QueryRunner::Remote {
                client: Box::new(client),
                inputs: BTreeMap::new(),
                coordinator_id: None,
                confirmed_terminal: true,
            };
            let mut local_runner = (left_is_local || right_is_local)
                .then(|| Database::open(":memory:", DatabaseOptions::default()))
                .transpose()
                .map_err(CliError::from_dataframe)?
                .map(QueryRunner::Local);
            let l_cols = if left_is_local {
                describe_columns(
                    local_runner.as_mut().expect("local runner for local file"),
                    &left,
                )
                .await?
            } else {
                describe_columns(&mut remote_runner, &left).await?
            };
            let r_cols = if right_is_local {
                describe_columns(
                    local_runner.as_mut().expect("local runner for local file"),
                    &right,
                )
                .await?
            } else {
                describe_columns(&mut remote_runner, &right).await?
            };
            validate_key_columns(&keys, &left, &right, &l_cols, &r_cols)?;
            compute_schema_diff(&l_cols, &r_cols).shared
        } else {
            let (workspace_loc, workspace_explicit) =
                crate::config::client::resolve_workspace_only(
                    &args.remote.files,
                    args.workspace,
                    args.no_workspace,
                )?;
            let posture =
                crate::sql::local_workspace_posture(workspace_loc.is_some(), workspace_explicit)?;
            let spec = if workspace_loc.is_some() {
                Some(
                    crate::workspace::load_with_profile(
                        workspace_loc.as_deref(),
                        args.profile.as_deref(),
                        posture.clone(),
                    )
                    .await?,
                )
            } else {
                None
            };
            let mut opts = DatabaseOptions::default().with_trust_posture(posture);
            opts.workspace = spec;
            let db = Database::open(":memory:", opts).map_err(CliError::from_dataframe)?;
            let mut runner = QueryRunner::Local(db);
            let l_res = describe_columns(&mut runner, &left).await;
            let r_res = describe_columns(&mut runner, &right).await;
            if !keys.is_empty() {
                let l_cols = l_res?;
                let r_cols = r_res?;
                validate_key_columns(&keys, &left, &right, &l_cols, &r_cols)?;
                compute_schema_diff(&l_cols, &r_cols).shared
            } else {
                match (l_res, r_res) {
                    (Ok(l_cols), Ok(r_cols)) => compute_schema_diff(&l_cols, &r_cols).shared,
                    _ => Vec::new(),
                }
            }
        };
        let sql = render_show_sql(&left, &right, &keys, &shared, args.limit);
        crate::output::stdout_line(format_args!("{sql}"))?;
        return Ok(DiffOutcome::Identical);
    }

    if let Some(target) = remote_target {
        let settings = crate::config::layers::Settings::load(&args.remote.files, false)?;
        let ws_loc = crate::workspace::location(
            args.workspace,
            settings.file.client.workspace.clone(),
            false,
        )?;
        let spec = crate::workspace::load_with_profile(
            ws_loc.as_deref(),
            args.profile.as_deref(),
            goose_io::workspace::TrustPosture::RemoteUntrusted,
        )
        .await?;
        let client = crate::client::Remote::from_target(&target)?
            .with_stage_execution_mode(settings.file.execution.stage_execution_mode)
            .with_workspace(spec)?;
        let mut inputs = BTreeMap::new();
        let mut packed = Vec::new();
        let left =
            resolve_remote_source(&args.left, "__goose_diff_left", &mut inputs, &mut packed)?;
        let right =
            resolve_remote_source(&args.right, "__goose_diff_right", &mut inputs, &mut packed)?;
        let mut coordinator_id = None;
        if !inputs.is_empty() {
            let stage_res =
                crate::sql::stage_remote_uploads(&client, &mut inputs, &mut coordinator_id, None)
                    .await;
            if let Err(err) = stage_res {
                crate::sql::release_remote_uploads(&client, &inputs, coordinator_id.as_deref())
                    .await;
                return Err(err);
            }
        }
        let mut runner = QueryRunner::Remote {
            client: Box::new(client),
            inputs,
            coordinator_id,
            confirmed_terminal: true,
        };
        let outcome = execute_diff(
            &mut runner,
            left,
            right,
            keys,
            args.limit,
            args.agent,
            args.format,
        )
        .await;
        if let QueryRunner::Remote {
            client,
            inputs,
            coordinator_id,
            confirmed_terminal,
        } = &runner
            && !inputs.is_empty()
            && (outcome.is_ok() || *confirmed_terminal)
        {
            crate::sql::release_remote_uploads(client, inputs, coordinator_id.as_deref()).await;
        }
        return outcome;
    }

    let left = resolve_source(&args.left, false, false)?;
    let right = resolve_source(&args.right, false, false)?;
    let (workspace_loc, workspace_explicit) = crate::config::client::resolve_workspace_only(
        &args.remote.files,
        args.workspace,
        args.no_workspace,
    )?;
    let posture = crate::sql::local_workspace_posture(workspace_loc.is_some(), workspace_explicit)?;
    let spec = if workspace_loc.is_some() {
        Some(
            crate::workspace::load_with_profile(
                workspace_loc.as_deref(),
                args.profile.as_deref(),
                posture.clone(),
            )
            .await?,
        )
    } else {
        None
    };

    let mut opts = DatabaseOptions::default().with_trust_posture(posture);
    opts.workspace = spec;
    let db = Database::open(":memory:", opts).map_err(CliError::from_dataframe)?;
    let mut runner = QueryRunner::Local(db);
    execute_diff(
        &mut runner,
        left,
        right,
        keys,
        args.limit,
        args.agent,
        args.format,
    )
    .await
}
