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
use goose_control::FieldDto;
use goose_control::catalog::schema_to_field_dtos;
use goose_control::scalar_to_json;
use goose_dataframe::Database;
use goose_dataframe::DatabaseOptions;
use goose_ir::ScalarValue;
use serde::Serialize;
use serde_json::Value;

use crate::cli::ConfigFiles;
use crate::cli::OutputFormat;
use crate::error::CliError;
use crate::output::AGENT_MAX_PAYLOAD_BYTES;
use crate::output::bound_agent_rows;
use crate::output::truncate_agent_value;

const DEFAULT_MAX_SCAN_ROWS: usize = 100_000;

#[derive(Debug, Args)]
pub struct Inspect {
    /// Local path, remote URI, or workspace table/view/catalog relation
    target: String,
    /// Output format (json/jsonl/agent emit structured JSON; tabular formats emit text summary)
    #[arg(long, value_enum)]
    format: Option<OutputFormat>,
    /// Maximum preview rows across the whole target (zero omits row data)
    #[arg(long, default_value_t = 5, value_parser = clap::value_parser!(u32).range(0..=1000))]
    sample: u32,
    /// Maximum rows scanned per relation for column statistics (zero scans all rows)
    #[arg(long, default_value_t = DEFAULT_MAX_SCAN_ROWS)]
    max_scan_rows: usize,
    /// Choose a Goosefile for a workspace relation or remote URI auth
    #[arg(short = 'w', long)]
    workspace: Option<String>,
    /// Select a named workspace profile overlay (env: GOOSE_PROFILE)
    #[arg(long, value_name = "NAME")]
    profile: Option<String>,
    #[command(flatten)]
    files: ConfigFiles,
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
        let count = |rows, truncated| {
            if truncated {
                format!("at least {rows} rows, statistics truncated to scanned prefix")
            } else {
                format!("{rows} rows")
            }
        };
        let truncated = self.relations.iter().any(|r| r.stats_truncated);
        writeln!(
            out,
            "{}  ({})",
            self.target,
            count(self.row_count, truncated)
        )?;
        for relation in &self.relations {
            if self.relations.len() != 1 || relation.name != self.target {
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
                null_fraction: (row_count > 0).then_some(stat.nulls as f64 / row_count as f64),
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
        "csv" | "tsv" => Some("read_csv"),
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

fn uri_reader(uri: &str) -> Option<&'static str> {
    let without_fragment = uri.split('#').next().unwrap_or(uri);
    let without_query = without_fragment
        .split('?')
        .next()
        .unwrap_or(without_fragment);
    reader(Path::new(without_query))
}

pub async fn run(args: Inspect) -> exn::Result<(), CliError> {
    let is_remote =
        goose_io::is_remote_uri(&args.target) || goose_sample::is_sample_uri(&args.target);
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
    let mut remaining = args.sample as usize;
    let max_scan_rows = args.max_scan_rows;
    let format = args.format.unwrap_or(OutputFormat::Table);
    let agent_bounds = matches!(format, OutputFormat::Agent);
    let target = Path::new(&args.target);
    let mut relations = Vec::new();
    if !is_remote
        && target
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
                remote: crate::cli::ConnectionArgs {
                    files: args.files,
                    ..Default::default()
                },
                workspace: args.workspace,
                profile: args.profile.clone(),
                ..Default::default()
            },
            false,
            false,
        )?;
        let posture = crate::sql::local_workspace_posture(
            settings.workspace.is_some(),
            settings.workspace_explicit,
        )?;
        let spec = if settings.workspace.is_some() {
            Some(
                crate::workspace::load_with_profile(
                    settings.workspace.as_deref(),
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
        let source = if is_remote {
            let quoted = args.target.replace('\'', "''");
            match uri_reader(&args.target) {
                Some(function) => format!("{function}('{quoted}')"),
                None => format!("'{quoted}'"),
            }
        } else {
            crate::repl::quote_table(&args.target)?
        };
        let display_target = if is_remote {
            goose_io::redact_uri(&args.target)
        } else {
            args.target.clone()
        };
        relations.push(scan(
            &db,
            display_target,
            &source,
            &mut remaining,
            max_scan_rows,
            agent_bounds,
        )?);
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
    let mut out = io::stdout().lock();
    match format {
        OutputFormat::Json | OutputFormat::Jsonl | OutputFormat::Agent => {
            serde_json::to_writer(&mut out, &report)
                .map_err(|e| CliError::from_output(e.into()))?;
            writeln!(out)
        }
        _ => report.text(&mut out),
    }
    .map_err(CliError::from_output)?;
    Ok(())
}
