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

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::fs;
use std::io;
use std::io::Write;
use std::path::Path;

use clap::Args;
use goose_control::FieldDto;
use goose_control::catalog::schema_to_field_dtos;
use goose_control::scalar_to_json;
use goose_dataframe::Database;
use goose_dataframe::DatabaseOptions;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use serde::Serialize;
use serde_json::Value;

use crate::cli::ConnectionArgs;
use crate::cli::InputFormatArg;
use crate::cli::OutputFormat;
use crate::error::CliError;
use crate::output::AGENT_MAX_PAYLOAD_BYTES;
use crate::output::bound_agent_rows;
use crate::output::truncate_agent_value;
use crate::stdin_sniff;

const DEFAULT_MAX_SCAN_ROWS: usize = 100_000;
const MAX_EXACT_DISTINCT: usize = 10_000;
const MAX_TOP_VALUES_CARDINALITY: usize = 100;
const TOP_VALUES_LIMIT: usize = 5;
const MAX_EXACT_NUMERIC_SAMPLES: usize = 100_000;

#[derive(Args)]
#[command(after_help = r#"Examples:
  goose inspect sales.parquet --sample 3
  goose inspect ./exports --format json --sample 0
  goose inspect -C prod lake.core.sales --sample 5
  cat events.jsonl | goose inspect - --format json
  goose inspect sales.tsv --show-sql"#)]
pub struct Inspect {
    /// Local path, remote URI, workspace/remote relation, or `-` for stdin
    target: String,
    /// Output format (json/jsonl emit structured JSON; tabular formats emit text summary)
    #[arg(long, value_enum)]
    format: Option<OutputFormat>,
    /// Enable agent mode: bounded JSON output and structured JSON errors
    #[arg(long)]
    pub agent: bool,
    /// Explicit input format when inspecting stdin (`-`)
    #[arg(long = "input-format", value_enum, value_name = "FMT")]
    input_format: Option<InputFormatArg>,
    /// Maximum preview rows across the whole target (zero omits row data)
    #[arg(long, default_value_t = 5, value_parser = clap::value_parser!(u32).range(0..=1000))]
    sample: u32,
    /// Maximum rows scanned per relation for column statistics (zero scans all rows)
    #[arg(long, default_value_t = DEFAULT_MAX_SCAN_ROWS)]
    max_scan_rows: usize,
    /// Print the equivalent GooseDB SQL statements and exit without running them
    #[arg(long)]
    show_sql: bool,
    /// Choose a Goosefile for a workspace relation or remote URI auth
    #[arg(short = 'w', long)]
    workspace: Option<String>,
    /// Disable automatic Goosefile discovery
    #[arg(long)]
    no_workspace: bool,
    /// Select a named workspace profile overlay (env: GOOSE_PROFILE)
    #[arg(long, value_name = "NAME")]
    profile: Option<String>,
    #[command(flatten)]
    pub remote: ConnectionArgs,
}

impl std::fmt::Debug for Inspect {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Inspect")
            .field("target", &self.target)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum DistinctKey {
    Bool(bool),
    Signed(i128),
    Unsigned(u64),
    Decimal(i128, u8, i8),
    FloatBits(u64),
    FloatNaN,
    Text(String),
    Bytes(Vec<u8>),
    Fallback(String),
}

impl DistinctKey {
    fn from_scalar(value: &ScalarValue) -> Self {
        match value {
            ScalarValue::Boolean(b) => Self::Bool(*b),
            ScalarValue::Int8(n) => Self::Signed(i128::from(*n)),
            ScalarValue::Int16(n) => Self::Signed(i128::from(*n)),
            ScalarValue::Int32(n) => Self::Signed(i128::from(*n)),
            ScalarValue::Int64(n) => Self::Signed(i128::from(*n)),
            ScalarValue::UInt8(n) => Self::Unsigned(u64::from(*n)),
            ScalarValue::UInt16(n) => Self::Unsigned(u64::from(*n)),
            ScalarValue::UInt32(n) => Self::Unsigned(u64::from(*n)),
            ScalarValue::UInt64(n) => Self::Unsigned(*n),
            ScalarValue::Decimal128(v, p, s) => Self::Decimal(*v, *p, *s),
            ScalarValue::Float32(v) => Self::from_f64(f64::from(*v)),
            ScalarValue::Float64(v) => Self::from_f64(*v),
            ScalarValue::Utf8(s) => Self::Text(s.clone()),
            ScalarValue::Binary(b) => Self::Bytes(b.clone()),
            ScalarValue::Date32(d) => Self::Signed(i128::from(*d)),
            ScalarValue::TimestampMicros(ts) => Self::Signed(i128::from(*ts)),
            other => Self::Fallback(other.to_string()),
        }
    }

    fn from_f64(v: f64) -> Self {
        if v.is_nan() {
            Self::FloatNaN
        } else if v == 0.0 {
            Self::FloatBits(0.0f64.to_bits())
        } else {
            Self::FloatBits(v.to_bits())
        }
    }
}

fn scalar_as_finite_f64(value: &ScalarValue) -> Option<f64> {
    let n = match value {
        ScalarValue::Int8(v) => f64::from(*v),
        ScalarValue::Int16(v) => f64::from(*v),
        ScalarValue::Int32(v) => f64::from(*v),
        ScalarValue::Int64(v) => *v as f64,
        ScalarValue::UInt8(v) => f64::from(*v),
        ScalarValue::UInt16(v) => f64::from(*v),
        ScalarValue::UInt32(v) => f64::from(*v),
        ScalarValue::UInt64(v) => *v as f64,
        ScalarValue::Float32(v) => f64::from(*v),
        ScalarValue::Float64(v) => *v,
        ScalarValue::Decimal128(v, _, s) => (*v as f64) / 10f64.powi(i32::from(*s)),
        _ => return None,
    };
    n.is_finite().then_some(n)
}

#[derive(Default)]
struct Stats {
    is_numeric: bool,
    nulls: usize,
    non_nulls: usize,
    min: Option<ScalarValue>,
    max: Option<ScalarValue>,
    freq: HashMap<DistinctKey, (ScalarValue, usize)>,
    distinct_overflow: bool,
    numeric_vals: Vec<f64>,
    numeric_overflow: bool,
    welford_count: usize,
    welford_mean: f64,
    welford_m2: f64,
    whitespace_padded: bool,
}

impl Stats {
    fn new(data_type: &DataType) -> Self {
        Self {
            is_numeric: data_type.is_numeric(),
            ..Default::default()
        }
    }

    fn add(&mut self, value: ScalarValue) {
        if value.is_null() {
            self.nulls += 1;
            return;
        }
        self.non_nulls += 1;

        if let ScalarValue::Utf8(ref s) = value
            && !s.is_empty()
            && s.trim().len() != s.len()
        {
            self.whitespace_padded = true;
        }

        if self.is_numeric
            && let Some(num) = scalar_as_finite_f64(&value)
        {
            self.welford_count += 1;
            let delta = num - self.welford_mean;
            self.welford_mean += delta / self.welford_count as f64;
            let delta2 = num - self.welford_mean;
            self.welford_m2 += delta * delta2;
            if !self.numeric_overflow {
                if self.numeric_vals.len() < MAX_EXACT_NUMERIC_SAMPLES {
                    self.numeric_vals.push(num);
                } else {
                    self.numeric_overflow = true;
                    self.numeric_vals.clear();
                }
            }
        }

        if !self.distinct_overflow {
            let key = DistinctKey::from_scalar(&value);
            if let Some((_, count)) = self.freq.get_mut(&key) {
                *count += 1;
            } else if self.freq.len() < MAX_EXACT_DISTINCT {
                self.freq.insert(key, (value.clone(), 1));
            } else {
                self.distinct_overflow = true;
                self.freq.clear();
            }
        }

        if self.min.is_none() && value.sql_partial_cmp(&value).is_none() {
            return;
        }
        if self
            .min
            .as_ref()
            .is_none_or(|old| value.sql_partial_cmp(old).is_some_and(|v| v.is_lt()))
        {
            self.min = Some(value.clone());
        }
        if self
            .max
            .as_ref()
            .is_none_or(|old| value.sql_partial_cmp(old).is_some_and(|v| v.is_gt()))
        {
            self.max = Some(value);
        }
    }

    fn exact_percentiles(&mut self) -> Option<NumericPercentiles> {
        if !self.is_numeric || self.numeric_overflow || self.numeric_vals.is_empty() {
            return None;
        }
        self.numeric_vals.sort_by(f64::total_cmp);
        let avg = self.welford_mean;
        let std = (self.welford_count >= 2)
            .then(|| (self.welford_m2 / (self.welford_count - 1) as f64).sqrt())
            .filter(|v| v.is_finite());
        let q25 = linear_quantile(&self.numeric_vals, 0.25);
        let q50 = linear_quantile(&self.numeric_vals, 0.50);
        let q75 = linear_quantile(&self.numeric_vals, 0.75);
        if !(avg.is_finite() && q25.is_finite() && q50.is_finite() && q75.is_finite()) {
            return None;
        }
        Some(NumericPercentiles {
            avg,
            std,
            q25,
            q50,
            q75,
        })
    }
}

fn linear_quantile(sorted: &[f64], q: f64) -> f64 {
    let n = sorted.len();
    if n == 1 {
        return sorted[0];
    }
    let pos = q * (n - 1) as f64;
    let lo = pos.floor() as usize;
    let hi = pos.ceil() as usize;
    if lo == hi {
        sorted[lo]
    } else {
        sorted[lo] + (pos - lo as f64) * (sorted[hi] - sorted[lo])
    }
}

#[derive(Serialize)]
struct TopValue {
    value: Value,
    count: usize,
}

#[derive(Serialize)]
struct NumericPercentiles {
    avg: f64,
    std: Option<f64>,
    q25: f64,
    q50: f64,
    q75: f64,
}

#[derive(Serialize)]
struct Column {
    #[serde(flatten)]
    field: FieldDto,
    null_count: usize,
    null_fraction: Option<f64>,
    min: Option<Value>,
    max: Option<Value>,
    distinct_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    top_values: Option<Vec<TopValue>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    percentiles: Option<NumericPercentiles>,
    diagnostics: Vec<String>,
}

#[derive(Serialize)]
struct Relation {
    name: String,
    schema: Vec<Column>,
    row_count: usize,
    stats_truncated: bool,
    rows: Vec<Vec<Value>>,
    truncated: bool,
}

#[derive(Serialize)]
struct Report {
    version: u8,
    target: String,
    row_count: usize,
    relations: Vec<Relation>,
}

impl Report {
    fn text(&self, out: &mut impl Write) -> io::Result<()> {
        let count = |rows, truncated| {
            if truncated {
                format!("at least {rows} rows, statistics truncated to scanned prefix")
            } else {
                format!("{rows} rows")
            }
        };
        let truncated = self.relations.iter().any(|r| r.stats_truncated);
        let top_target = if self.target == "-" {
            "stdin"
        } else {
            self.target.as_str()
        };
        writeln!(out, "{top_target}  ({})", count(self.row_count, truncated))?;
        for relation in &self.relations {
            if self.relations.len() != 1 || relation.name != top_target {
                writeln!(
                    out,
                    "{}  ({})",
                    relation.name,
                    count(relation.row_count, relation.stats_truncated)
                )?;
            }
            for col in &relation.schema {
                let ratio = col
                    .null_fraction
                    .map_or_else(|| "n/a".to_string(), |n| format!("{:.2}%", n * 100.0));
                let diag = if col.diagnostics.is_empty() {
                    String::new()
                } else {
                    format!("  diag=[{}]", col.diagnostics.join(","))
                };
                writeln!(
                    out,
                    "  {} {}  nulls={} ({ratio})  distinct={}  min={}  max={}{diag}",
                    col.field.name,
                    col.field.data_type,
                    col.null_count,
                    col.distinct_count,
                    col.min.as_ref().unwrap_or(&Value::Null),
                    col.max.as_ref().unwrap_or(&Value::Null)
                )?;
            }
            for row in &relation.rows {
                writeln!(out, "  {}", serde_json::to_string(row)?)?;
            }
        }
        Ok(())
    }
}

pub(crate) enum QueryRunner {
    Local(std::sync::Arc<Database>),
    Remote {
        client: Box<crate::client::Remote>,
        inputs: BTreeMap<String, String>,
        coordinator_id: Option<String>,
        confirmed_terminal: bool,
    },
}

impl QueryRunner {
    pub(crate) async fn query_batches(
        &mut self,
        sql: &str,
    ) -> exn::Result<(goose_ir::Schema, Vec<goose_vector::RowVector>), CliError> {
        match self {
            Self::Local(db) => {
                let mut stream = db.query(sql, &[]).map_err(CliError::from_dataframe)?;
                let schema = stream.schema().clone();
                let mut batches = Vec::new();
                while let Some(batch) = stream.next_batch().map_err(CliError::from_dataframe)? {
                    batches.push(batch);
                }
                Ok((schema, batches))
            }
            Self::Remote {
                client,
                inputs,
                coordinator_id,
                confirmed_terminal,
            } => {
                client
                    .query_ephemeral_batches_tracked(
                        sql,
                        inputs,
                        coordinator_id.as_deref(),
                        confirmed_terminal,
                    )
                    .await
            }
        }
    }
}

struct SummarizeFallback {
    approx_unique: usize,
    percentiles: Option<NumericPercentiles>,
}

async fn query_summarize_fallback(
    runner: &mut QueryRunner,
    source: &str,
    max_scan_rows: usize,
) -> HashMap<String, SummarizeFallback> {
    let sql = if max_scan_rows == 0 {
        format!("SUMMARIZE SELECT * FROM {source}")
    } else {
        format!("SUMMARIZE SELECT * FROM {source} LIMIT {max_scan_rows}")
    };
    let mut out = HashMap::new();
    let Ok((_, batches)) = runner.query_batches(&sql).await else {
        return out;
    };
    for batch in batches {
        let batch = batch.compact();
        for i in 0..batch.num_rows {
            let row = batch.get_row(i);
            let Some(ScalarValue::Utf8(name)) = row.first() else {
                continue;
            };
            let approx_unique = match row.get(4) {
                Some(ScalarValue::Int64(n)) if *n >= 0 => *n as usize,
                _ => 0,
            };
            let f64_at = |idx| match row.get(idx) {
                Some(ScalarValue::Float64(v)) if v.is_finite() => Some(*v),
                _ => None,
            };
            let percentiles = match (f64_at(5), f64_at(7), f64_at(8), f64_at(9)) {
                (Some(avg), Some(q25), Some(q50), Some(q75)) => Some(NumericPercentiles {
                    avg,
                    std: f64_at(6),
                    q25,
                    q50,
                    q75,
                }),
                _ => None,
            };
            out.insert(
                name.clone(),
                SummarizeFallback {
                    approx_unique,
                    percentiles,
                },
            );
        }
    }
    out
}

async fn scan(
    runner: &mut QueryRunner,
    name: String,
    source: &str,
    remaining: &mut usize,
    max_scan_rows: usize,
    agent_bounds: bool,
) -> exn::Result<Relation, CliError> {
    let query = if max_scan_rows == 0 {
        format!("SELECT * FROM {source}")
    } else {
        format!(
            "SELECT * FROM {source} LIMIT {}",
            max_scan_rows.saturating_add(1)
        )
    };
    let (stream_schema, batches) = runner.query_batches(&query).await?;
    let schema_fields = stream_schema.fields.clone();
    let fields = schema_to_field_dtos(&stream_schema);
    let mut stats: Vec<_> = schema_fields
        .iter()
        .map(|f| Stats::new(&f.data_type))
        .collect();
    let mut rows = Vec::new();
    let mut row_count = 0usize;
    let mut stats_truncated = false;
    for batch in batches {
        let batch = batch.compact();
        for i in 0..batch.num_rows {
            if max_scan_rows != 0 && row_count >= max_scan_rows {
                stats_truncated = true;
                break;
            }
            row_count += 1;
            let row = batch.get_row(i);
            if *remaining != 0 {
                rows.push(row.iter().map(scalar_to_json).collect());
                *remaining -= 1;
            }
            for (stat, cell) in stats.iter_mut().zip(row) {
                stat.add(cell);
            }
        }
        if stats_truncated {
            break;
        }
    }

    let needs_summarize = stats
        .iter()
        .any(|s| s.distinct_overflow || s.numeric_overflow);
    let fallback = if needs_summarize {
        query_summarize_fallback(runner, source, max_scan_rows).await
    } else {
        HashMap::new()
    };

    let mut any_value_truncated = false;
    let schema = fields
        .into_iter()
        .zip(stats)
        .map(|(field, mut stat)| {
            let min = stat.min.as_ref().map(|v| {
                let json = scalar_to_json(v);
                if agent_bounds {
                    let (clipped, did_clip) = truncate_agent_value(json);
                    any_value_truncated |= did_clip;
                    clipped
                } else {
                    json
                }
            });
            let max = stat.max.as_ref().map(|v| {
                let json = scalar_to_json(v);
                if agent_bounds {
                    let (clipped, did_clip) = truncate_agent_value(json);
                    any_value_truncated |= did_clip;
                    clipped
                } else {
                    json
                }
            });
            let distinct_count = if stat.distinct_overflow {
                fallback
                    .get(&field.name)
                    .map_or(MAX_EXACT_DISTINCT, |f| f.approx_unique)
            } else {
                stat.freq.len()
            };
            let top_values = if !stat.distinct_overflow
                && !stat.freq.is_empty()
                && stat.freq.len() <= MAX_TOP_VALUES_CARDINALITY
            {
                let mut entries: Vec<(DistinctKey, ScalarValue, usize)> = stat
                    .freq
                    .drain()
                    .map(|(k, (val, cnt))| (k, val, cnt))
                    .collect();
                entries.sort_by(|(k1, _, c1), (k2, _, c2)| {
                    Reverse(*c1).cmp(&Reverse(*c2)).then_with(|| k1.cmp(k2))
                });
                entries.truncate(TOP_VALUES_LIMIT);
                Some(
                    entries
                        .into_iter()
                        .map(|(_, val, count)| {
                            let json = scalar_to_json(&val);
                            let value = if agent_bounds {
                                let (clipped, did_clip) = truncate_agent_value(json);
                                any_value_truncated |= did_clip;
                                clipped
                            } else {
                                json
                            };
                            TopValue { value, count }
                        })
                        .collect(),
                )
            } else {
                None
            };
            let percentiles = if stat.numeric_overflow {
                fallback
                    .get(&field.name)
                    .and_then(|f| f.percentiles.as_ref())
                    .map(|p| NumericPercentiles {
                        avg: p.avg,
                        std: p.std,
                        q25: p.q25,
                        q50: p.q50,
                        q75: p.q75,
                    })
            } else {
                stat.exact_percentiles()
            };
            let mut diagnostics = Vec::new();
            if row_count > 0 && stat.nulls == row_count {
                diagnostics.push("all_null".to_owned());
            } else if row_count > 0 && (stat.nulls as f64 / row_count as f64) > 0.5 {
                diagnostics.push("high_null_rate".to_owned());
            }
            if stat.non_nulls >= 2 && distinct_count == 1 {
                diagnostics.push("constant".to_owned());
            }
            if stat.whitespace_padded {
                diagnostics.push("whitespace_padded".to_owned());
            }
            Column {
                field,
                null_count: stat.nulls,
                null_fraction: (row_count > 0).then_some(stat.nulls as f64 / row_count as f64),
                min,
                max,
                distinct_count,
                top_values,
                percentiles,
                diagnostics,
            }
        })
        .collect();
    let (rows, payload_truncated) = if agent_bounds {
        bound_agent_rows(rows, AGENT_MAX_PAYLOAD_BYTES)
    } else {
        (rows, false)
    };
    Ok(Relation {
        name,
        schema,
        row_count,
        stats_truncated,
        truncated: stats_truncated
            || rows.len() < row_count
            || any_value_truncated
            || payload_truncated,
        rows,
    })
}

pub(crate) fn reader(path: &Path) -> Option<&'static str> {
    let lower = path.to_string_lossy().to_ascii_lowercase();
    let clean = lower
        .strip_suffix(".gz")
        .or_else(|| lower.strip_suffix(".zst"))
        .unwrap_or(&lower);
    match Path::new(clean).extension()?.to_str()? {
        "parquet" | "pq" => Some("read_parquet"),
        "csv" => Some("read_csv"),
        "tsv" => Some("read_tsv"),
        "json" | "jsonl" | "ndjson" => Some("read_jsonl"),
        "goose" => Some("read_goose"),
        _ => None,
    }
}

fn files(root: &Path) -> io::Result<Vec<std::path::PathBuf>> {
    if !root.is_dir() {
        return Ok(vec![root.to_owned()]);
    }
    let mut dirs = vec![root.to_owned()];
    let mut paths = Vec::new();
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let kind = entry.file_type()?;
            if crate::local_scan::should_skip_entry_name(&entry.file_name()) {
                continue;
            }
            if kind.is_dir() {
                dirs.push(entry.path());
            } else if kind.is_file() && reader(&entry.path()).is_some() {
                paths.push(entry.path());
            }
        }
    }
    paths.sort();
    Ok(paths)
}

pub(crate) fn uri_reader(uri: &str) -> Option<&'static str> {
    let without_fragment = uri.split('#').next().unwrap_or(uri);
    let without_query = without_fragment
        .split('?')
        .next()
        .unwrap_or(without_fragment);
    reader(Path::new(without_query))
}

fn format_show_sql(source: &str, sample: u32, max_scan_rows: usize) -> String {
    let summarize = if max_scan_rows == 0 {
        format!("SUMMARIZE {source};")
    } else {
        format!("SUMMARIZE SELECT * FROM {source} LIMIT {max_scan_rows};")
    };
    if sample == 0 {
        summarize
    } else {
        format!("{summarize}\nFROM {source} LIMIT {sample};")
    }
}

fn stdin_show_sql_source(input_format: Option<InputFormatArg>) -> String {
    match input_format.and_then(stdin_sniff::StdinDataFormat::from_input_format) {
        Some(fmt) => format!("{}('-')", fmt.reader_fn()),
        None => "'-'".to_owned(),
    }
}

fn write_report(report: &Report, format: OutputFormat) -> exn::Result<(), CliError> {
    let mut out = io::stdout().lock();
    match format {
        OutputFormat::Json | OutputFormat::Jsonl => {
            serde_json::to_writer(&mut out, report).map_err(|e| CliError::from_output(e.into()))?;
            writeln!(out)
        }
        _ => report.text(&mut out),
    }
    .map_err(CliError::from_output)
    .map_err(Into::into)
}

pub(crate) async fn run(args: Inspect) -> exn::Result<(), CliError> {
    let format = args.format.unwrap_or(if args.agent {
        OutputFormat::Json
    } else {
        OutputFormat::Table
    });
    let agent_bounds = args.agent;

    if args.target == "-" && args.show_sql {
        let source = stdin_show_sql_source(args.input_format);
        return crate::output::stdout_line(format_args!(
            "{}",
            format_show_sql(&source, args.sample, args.max_scan_rows)
        ));
    }

    let is_remote = args.target != "-"
        && (goose_io::is_remote_uri(&args.target) || goose_io::is_sample_uri(&args.target));
    if args.target != "-" {
        let glob_target = if is_remote {
            args.target.split('?').next().unwrap_or(&args.target)
        } else {
            args.target.as_str()
        };
        if glob_target.contains(['*', '?', '[']) {
            exn::bail!(CliError::invalid_arg(
                "Expected a local path, remote URI, or workspace relation without glob characters"
            ));
        }
    }

    let target = Path::new(&args.target);
    let local_exists = args.target != "-"
        && !is_remote
        && target
            .try_exists()
            .map_err(|e| CliError::invalid_arg(format!("Cannot inspect target: {e}")))?;

    if !args.show_sql {
        let is_local_target = args.target == "-" || local_exists;
        let remote_target =
            if args.remote.connect.is_some() || (!is_local_target && args.workspace.is_none()) {
                crate::config::client::resolve_coordinator_target(&args.remote)?
            } else {
                if args.remote.token.is_some() || args.remote.token_file.is_some() {
                    exn::bail!(CliError::invalid_arg(
                        "Explicit credentials require --connect (-C) to select a coordinator"
                    ));
                }
                None
            };

        if let Some(coord_target) = remote_target {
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
            let client = crate::client::Remote::from_target(&coord_target)?
                .with_stage_execution_mode(settings.file.execution.stage_execution_mode)
                .with_workspace(spec)?;

            let mut _staged_stdin = None;
            let mut inputs = BTreeMap::new();
            let mut explicit_upload_fmt = None;
            let (relation_name, report_target, source_sql) = if args.target == "-" {
                let staged = stdin_sniff::stage_stdin_data(args.input_format, None)?;
                explicit_upload_fmt = Some(staged.format.label());
                inputs.insert(
                    "__goose_inspect".to_owned(),
                    staged.path().to_string_lossy().into_owned(),
                );
                _staged_stdin = Some(staged);
                (
                    "stdin".to_owned(),
                    "-".to_owned(),
                    "__goose_inspect".to_owned(),
                )
            } else if local_exists {
                if target.is_dir() {
                    exn::bail!(CliError::invalid_arg(format!(
                        "Cannot inspect local directory '{}' on a remote coordinator; omit --connect to inspect local directories or specify a remote relation",
                        args.target
                    )));
                }
                let _ = reader(target)
                    .ok_or_else(|| CliError::invalid_arg("Unsupported inspection file format"))?;
                inputs.insert("__goose_inspect".to_owned(), args.target.clone());
                (
                    args.target.clone(),
                    args.target.clone(),
                    "__goose_inspect".to_owned(),
                )
            } else if is_remote {
                let quoted = args.target.replace('\'', "''");
                let source = match uri_reader(&args.target) {
                    Some(function) => format!("{function}('{quoted}')"),
                    None => format!("'{quoted}'"),
                };
                let redacted = goose_io::redact_uri(&args.target);
                (redacted.clone(), redacted, source)
            } else {
                if args.target.contains(['/', '\\']) {
                    exn::bail!(CliError::invalid_arg(format!(
                        "Local file '{}' does not exist",
                        args.target
                    )));
                }
                let source = crate::repl::quote_table(&args.target)?;
                (args.target.clone(), args.target.clone(), source)
            };

            let mut coordinator_id = None;
            if !inputs.is_empty() {
                let stage_res = crate::sql::stage_remote_uploads(
                    &client,
                    &mut inputs,
                    &mut coordinator_id,
                    explicit_upload_fmt,
                )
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
            let mut remaining = args.sample as usize;
            let scan_res = scan(
                &mut runner,
                relation_name,
                &source_sql,
                &mut remaining,
                args.max_scan_rows,
                agent_bounds,
            )
            .await;
            if let QueryRunner::Remote {
                client,
                inputs,
                coordinator_id,
                confirmed_terminal,
            } = &runner
                && !inputs.is_empty()
                && (scan_res.is_ok() || *confirmed_terminal)
            {
                crate::sql::release_remote_uploads(client, inputs, coordinator_id.as_deref()).await;
            }
            let relation = scan_res?;
            let report = Report {
                version: 1,
                target: report_target,
                row_count: relation.row_count,
                relations: vec![relation],
            };
            return write_report(&report, format);
        }
    }

    if args.target == "-" {
        let staged = stdin_sniff::stage_stdin_data(args.input_format, None)?;
        let db = Database::open(":memory:", DatabaseOptions::default())
            .map_err(CliError::from_dataframe)?;
        let mut runner = QueryRunner::Local(db);
        let mut remaining = args.sample as usize;
        let relation = scan(
            &mut runner,
            "stdin".to_owned(),
            &staged.source_sql,
            &mut remaining,
            args.max_scan_rows,
            agent_bounds,
        )
        .await?;
        let report = Report {
            version: 1,
            target: "-".to_owned(),
            row_count: relation.row_count,
            relations: vec![relation],
        };
        return write_report(&report, format);
    }

    let mut remaining = args.sample as usize;
    let max_scan_rows = args.max_scan_rows;
    let mut relations = Vec::new();
    if local_exists {
        let discovered = files(target)
            .map_err(|e| CliError::invalid_arg(format!("Cannot list inspection target: {e}")))?;
        if args.show_sql {
            let mut blocks = Vec::new();
            for file in discovered {
                let function = reader(&file)
                    .ok_or_else(|| CliError::invalid_arg("Unsupported inspection file format"))?;
                let name = file
                    .to_str()
                    .ok_or_else(|| CliError::invalid_arg("Expected a UTF-8 path"))?;
                let quoted = name.replace('\'', "''");
                blocks.push(format_show_sql(
                    &format!("{function}('{quoted}')"),
                    args.sample,
                    max_scan_rows,
                ));
            }
            return crate::output::stdout_line(format_args!("{}", blocks.join("\n\n")));
        }
        let db = Database::open(":memory:", DatabaseOptions::default())
            .map_err(CliError::from_dataframe)?;
        let mut runner = QueryRunner::Local(db);
        for file in discovered {
            let function = reader(&file)
                .ok_or_else(|| CliError::invalid_arg("Unsupported inspection file format"))?;
            let name = file
                .to_str()
                .ok_or_else(|| CliError::invalid_arg("Expected a UTF-8 path"))?;
            if !file.is_file() || name.contains(['*', '?', '[']) {
                exn::bail!(CliError::invalid_arg(
                    "Expected a regular file without glob characters"
                ));
            }
            let quoted = name.replace('\'', "''");
            relations.push(
                scan(
                    &mut runner,
                    name.to_owned(),
                    &format!("{function}('{quoted}')"),
                    &mut remaining,
                    max_scan_rows,
                    agent_bounds,
                )
                .await?,
            );
        }
    } else {
        let source = if is_remote {
            let quoted = args.target.replace('\'', "''");
            match uri_reader(&args.target) {
                Some(function) => format!("{function}('{quoted}')"),
                None => format!("'{quoted}'"),
            }
        } else {
            crate::repl::quote_table(&args.target)?
        };
        if args.show_sql {
            return crate::output::stdout_line(format_args!(
                "{}",
                format_show_sql(&source, args.sample, max_scan_rows)
            ));
        }
        let (workspace_loc, workspace_explicit) = crate::config::client::resolve_workspace_only(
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
        let display_target = if is_remote {
            goose_io::redact_uri(&args.target)
        } else {
            args.target.clone()
        };
        relations.push(
            scan(
                &mut runner,
                display_target,
                &source,
                &mut remaining,
                max_scan_rows,
                agent_bounds,
            )
            .await?,
        );
    }
    let report_target = if is_remote {
        goose_io::redact_uri(&args.target)
    } else {
        args.target
    };
    let report = Report {
        version: 1,
        target: report_target,
        row_count: relations.iter().map(|r| r.row_count).sum(),
        relations,
    };
    write_report(&report, format)
}
