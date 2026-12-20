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

use std::fs;
use std::io;
use std::io::Write;
use std::path::Path;

use clap::Args;
use clap::ValueEnum;
use goose_control::FieldDto;
use goose_control::catalog::schema_to_field_dtos;
use goose_control::scalar_to_json;
use goose_dataframe::Database;
use goose_dataframe::DatabaseOptions;
use goose_ir::ScalarValue;
use serde::Serialize;
use serde_json::Value;

use crate::error::CliError;
use crate::output::AGENT_MAX_PAYLOAD_BYTES;
use crate::output::bound_agent_rows;
use crate::output::truncate_agent_value;

const DEFAULT_MAX_SCAN_ROWS: usize = 100_000;

#[derive(Debug, Args)]
pub struct Inspect {
    /// Local file, directory or qualified workspace relation
    target: String,
    #[arg(long, value_enum, default_value = "text")]
    format: Format,
    /// Maximum preview rows across the whole target (zero omits row data)
    #[arg(long, default_value_t = 5, value_parser = clap::value_parser!(u32).range(0..=1000))]
    sample: u32,
    /// Maximum rows scanned per relation for column statistics (zero scans all rows)
    #[arg(long, default_value_t = DEFAULT_MAX_SCAN_ROWS)]
    max_scan_rows: usize,
    /// Choose a Goosefile for a named relation
    #[arg(short = 'w', long)]
    workspace: Option<String>,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum Format {
    Text,
    Json,
    Agent,
}

#[derive(Default)]
struct Stats {
    nulls: usize,
    min: Option<ScalarValue>,
    max: Option<ScalarValue>,
}

impl Stats {
    fn add(&mut self, value: ScalarValue) {
        if value.is_null() {
            self.nulls += 1;
            return;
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
}

#[derive(Serialize)]
struct Column {
    #[serde(flatten)]
    field: FieldDto,
    null_count: usize,
    null_fraction: Option<f64>,
    min: Option<Value>,
    max: Option<Value>,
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
        writeln!(out, "{}  ({} rows)", self.target, self.row_count)?;
        // A single file is its own relation; print its heading once.
        let single = matches!(self.relations.as_slice(), [only] if only.name == self.target);
        for relation in &self.relations {
            if !single {
                writeln!(out, "{}  ({} rows)", relation.name, relation.row_count)?;
            }
            for col in &relation.schema {
                let ratio = col
                    .null_fraction
                    .map_or_else(|| "n/a".to_string(), |n| format!("{:.2}%", n * 100.0));
                writeln!(
                    out,
                    "  {} {}  nulls={} ({ratio})  min={}  max={}",
                    col.field.name,
                    col.field.data_type,
                    col.null_count,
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

fn scan(
    db: &std::sync::Arc<Database>,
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
    let mut stream = db.query(&query, &[]).map_err(CliError::from_dataframe)?;
    let fields = schema_to_field_dtos(stream.schema());
    let mut stats: Vec<_> = fields.iter().map(|_| Stats::default()).collect();
    let mut rows = Vec::new();
    let mut row_count = 0usize;
    let mut stats_truncated = false;
    while let Some(batch) = stream.next_batch().map_err(CliError::from_dataframe)? {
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
    let mut any_value_truncated = false;
    let schema = fields
        .into_iter()
        .zip(stats)
        .map(|(field, stat)| {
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
            Column {
                field,
                null_count: stat.nulls,
                null_fraction: (row_count > 0).then(|| stat.nulls as f64 / row_count as f64),
                min,
                max,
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
    match path.extension()?.to_str()?.to_ascii_lowercase().as_str() {
        "parquet" => Some("read_parquet"),
        "csv" => Some("read_csv"),
        "json" | "jsonl" | "ndjson" => Some("read_json"),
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
            if entry.file_name().to_string_lossy().starts_with('.') {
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

pub fn run(args: Inspect) -> exn::Result<(), CliError> {
    // A quoted relation can also resolve to an implicit file scan.
    if args.target.contains("://") || args.target.contains(['*', '?', '[']) {
        exn::bail!(CliError::invalid_arg(
            "Expected a local path or workspace relation without glob characters"
        ));
    }
    let mut remaining = args.sample as usize;
    let max_scan_rows = args.max_scan_rows;
    let agent_bounds = matches!(args.format, Format::Agent);
    let target = Path::new(&args.target);
    let mut relations = Vec::new();
    if target
        .try_exists()
        .map_err(|e| CliError::invalid_arg(format!("Cannot inspect target: {e}")))?
    {
        let db = Database::open(":memory:", DatabaseOptions::default())
            .map_err(CliError::from_dataframe)?;
        for file in files(target)
            .map_err(|e| CliError::invalid_arg(format!("Cannot list inspection target: {e}")))?
        {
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
            relations.push(scan(
                &db,
                name.to_owned(),
                &format!("{function}('{quoted}')"),
                &mut remaining,
                max_scan_rows,
                agent_bounds,
            )?);
        }
    } else {
        let settings = crate::config::client::ClientSettings::resolve(
            &crate::cli::SqlOptions {
                workspace: args.workspace,
                ..Default::default()
            },
            false,
            false,
        )?;
        let spec = settings
            .workspace
            .as_deref()
            .map(|path| {
                goose_io::workspace::load_from_path(
                    path,
                    None,
                    goose_io::workspace::TrustPosture::TrustedHost,
                )
                .map(|loaded| loaded.spec)
                .map_err(CliError::from_io)
            })
            .transpose()?;
        let db = Database::open(
            ":memory:",
            DatabaseOptions {
                workspace: spec,
                ..Default::default()
            },
        )
        .map_err(CliError::from_dataframe)?;
        let relation = crate::repl::quote_table(&args.target)?;
        relations.push(scan(
            &db,
            args.target.clone(),
            &relation,
            &mut remaining,
            max_scan_rows,
            agent_bounds,
        )?);
    }
    let report = Report {
        version: 1,
        target: args.target,
        row_count: relations.iter().map(|r| r.row_count).sum(),
        relations,
    };
    let mut out = io::stdout().lock();
    match args.format {
        Format::Text => report.text(&mut out),
        Format::Json | Format::Agent => {
            serde_json::to_writer(&mut out, &report)
                .map_err(|_| CliError::internal("Cannot serialize inspection"))?;
            writeln!(out)
        }
    }
    .map_err(CliError::from_output)?;
    Ok(())
}
