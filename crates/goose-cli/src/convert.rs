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

//! Zero-SQL format conversion (`goose convert <src> <dst>`).

use std::io;
use std::io::IsTerminal;
use std::io::Write;
use std::path::Path;

use clap::Args;
use clap::ValueEnum;
use goose_dataframe::Database;
use goose_dataframe::DatabaseOptions;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;

use crate::cli::ConfigFiles;
use crate::cli::InputFormatArg;
use crate::error::CliError;
use crate::stdin_sniff;

/// Supported source and destination formats for `goose convert`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
#[value(rename_all = "lowercase")]
pub enum ConvertFormat {
    Csv,
    Tsv,
    Json,
    #[value(alias = "ndjson")]
    Jsonl,
    Parquet,
    Goose,
}

impl ConvertFormat {
    pub fn from_location(location: &str) -> Option<Self> {
        let without_fragment = location.split('#').next().unwrap_or(location);
        let without_query = without_fragment
            .split('?')
            .next()
            .unwrap_or(without_fragment);
        let lower = without_query.to_ascii_lowercase();
        let clean = lower
            .strip_suffix(".gz")
            .or_else(|| lower.strip_suffix(".zst"))
            .unwrap_or(&lower);
        match Path::new(clean).extension()?.to_str()? {
            "csv" => Some(Self::Csv),
            "tsv" => Some(Self::Tsv),
            "json" => Some(Self::Json),
            "jsonl" | "ndjson" => Some(Self::Jsonl),
            "parquet" | "pq" => Some(Self::Parquet),
            "goose" => Some(Self::Goose),
            _ => None,
        }
    }

    pub fn is_binary(self) -> bool {
        matches!(self, Self::Parquet | Self::Goose)
    }

    fn reader_fn(self) -> &'static str {
        match self {
            Self::Csv => "read_csv",
            Self::Tsv => "read_tsv",
            Self::Json | Self::Jsonl => "read_json",
            Self::Parquet => "read_parquet",
            Self::Goose => "read_goose",
        }
    }

    fn to_input_format(self) -> InputFormatArg {
        match self {
            Self::Csv => InputFormatArg::Csv,
            Self::Tsv => InputFormatArg::Tsv,
            Self::Json => InputFormatArg::Json,
            Self::Jsonl => InputFormatArg::Jsonl,
            Self::Parquet => InputFormatArg::Parquet,
            Self::Goose => InputFormatArg::Goose,
        }
    }

    fn from_stdin_format(fmt: stdin_sniff::StdinDataFormat) -> Self {
        match fmt {
            stdin_sniff::StdinDataFormat::Csv => Self::Csv,
            stdin_sniff::StdinDataFormat::Tsv => Self::Tsv,
            stdin_sniff::StdinDataFormat::Jsonl => Self::Jsonl,
            stdin_sniff::StdinDataFormat::Parquet => Self::Parquet,
            stdin_sniff::StdinDataFormat::Goose => Self::Goose,
        }
    }
}

#[derive(Debug, Args)]
#[command(after_help = r#"Examples:
  goose convert sales.csv sales.parquet --compression zstd --overwrite
  goose convert events.jsonl report.tsv --where "status = 'ok'" --limit 500
  cat raw.csv | goose convert - - --to-format jsonl
  goose convert sales.csv sales.parquet --show-sql"#)]
pub struct ConvertArgs {
    /// Source file path, remote URI, workspace relation, or `-` for stdin
    pub source: String,
    /// Destination file path, remote URI, or `-` for stdout
    pub destination: String,
    /// Explicit source format (defaults to file extension or stdin auto-detection)
    #[arg(long = "from-format", value_enum, value_name = "FMT")]
    pub from_format: Option<ConvertFormat>,
    /// Explicit destination format (defaults to destination extension; required for stdout `-`)
    #[arg(long = "to-format", value_enum, value_name = "FMT")]
    pub to_format: Option<ConvertFormat>,
    /// Overwrite an existing destination file
    #[arg(long)]
    pub overwrite: bool,
    /// Compression codec for Parquet/Goose output (e.g. zstd, snappy, lz4, uncompressed)
    #[arg(long, value_name = "CODEC")]
    pub compression: Option<String>,
    /// Single ASCII character field delimiter for CSV input/output (e.g. `;` or `|`)
    #[arg(long, value_name = "CHAR")]
    pub delimiter: Option<String>,
    /// Treat delimited input as headerless and omit headers on CSV/TSV output
    #[arg(long)]
    pub no_header: bool,
    /// Optional SQL WHERE predicate to filter rows before writing
    #[arg(long = "where", value_name = "EXPR")]
    pub filter: Option<String>,
    /// Maximum number of rows to convert
    #[arg(long, value_name = "N")]
    pub limit: Option<u64>,
    /// Print the runnable GooseDB SQL and exit without executing
    #[arg(long)]
    pub show_sql: bool,
    /// Allow writing raw binary formats (Parquet/Goose) directly to a terminal
    #[arg(long)]
    pub force: bool,
    /// Choose a Goosefile for workspace relations or remote URI auth
    #[arg(short = 'w', long, value_name = "FILE")]
    pub workspace: Option<String>,
    /// Select a named workspace profile overlay (env: GOOSE_PROFILE)
    #[arg(long, value_name = "NAME")]
    pub profile: Option<String>,
    #[command(flatten)]
    pub files: ConfigFiles,
}

/// Resolved SQL statements for a conversion request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConvertSqlPlan {
    pub select_sql: String,
    pub copy_sql: Option<String>,
    pub dst_format: ConvertFormat,
}

fn parse_delimiter(raw: &str) -> exn::Result<u8, CliError> {
    let normalized = match raw {
        r"\t" => "\t",
        r"\\" => "\\",
        other => other,
    };
    let [byte] = normalized.as_bytes() else {
        exn::bail!(CliError::invalid_arg(
            "--delimiter must be a single ASCII character (or '\\t')"
        ));
    };
    if !byte.is_ascii() || matches!(*byte, b'\n' | b'\r' | b'"') {
        exn::bail!(CliError::invalid_arg(
            "--delimiter cannot be a newline, quote, or non-ASCII byte"
        ));
    }
    Ok(*byte)
}

fn sql_delimiter_literal(byte: u8) -> String {
    match byte {
        b'\t' => r"\t".to_owned(),
        b'\'' => "''".to_owned(),
        b'\\' => r"\\".to_owned(),
        other => (other as char).to_string(),
    }
}

fn format_reader_expr(
    location: &str,
    format: Option<ConvertFormat>,
    delimiter: Option<u8>,
    no_header: bool,
) -> String {
    let escaped = location.replace('\'', "''");
    let Some(fmt) = format else {
        return format!("'{escaped}'");
    };
    let func = fmt.reader_fn();
    let mut opts = Vec::new();
    if matches!(fmt, ConvertFormat::Csv | ConvertFormat::Tsv) {
        if fmt == ConvertFormat::Csv
            && let Some(delim) = delimiter
        {
            opts.push(format!("delimiter = '{}'", sql_delimiter_literal(delim)));
        }
        if no_header {
            opts.push("header = false".to_owned());
        }
    }
    if opts.is_empty() {
        format!("{func}('{escaped}')")
    } else {
        format!("{func}('{escaped}', {})", opts.join(", "))
    }
}

fn build_copy_options(
    dst_format: ConvertFormat,
    delimiter: Option<u8>,
    no_header: bool,
    compression: Option<&str>,
    overwrite: bool,
) -> exn::Result<String, CliError> {
    if compression.is_some() && !dst_format.is_binary() {
        exn::bail!(CliError::invalid_arg(
            "--compression is only supported for parquet and goose destinations"
        ));
    }
    let mut parts = Vec::new();
    match dst_format {
        ConvertFormat::Parquet => parts.push("FORMAT PARQUET".to_owned()),
        ConvertFormat::Goose => parts.push("FORMAT GOOSE".to_owned()),
        ConvertFormat::Json | ConvertFormat::Jsonl => parts.push("FORMAT JSONL".to_owned()),
        ConvertFormat::Csv => {
            parts.push("FORMAT CSV".to_owned());
            if let Some(delim) = delimiter {
                parts.push(format!("DELIMITER '{}'", sql_delimiter_literal(delim)));
            }
            if no_header {
                parts.push("HEADER false".to_owned());
            }
        }
        ConvertFormat::Tsv => {
            parts.push("FORMAT CSV".to_owned());
            parts.push("DELIMITER '\\t'".to_owned());
            if no_header {
                parts.push("HEADER false".to_owned());
            }
        }
    }
    if let Some(codec) = compression {
        let trimmed = codec.trim();
        if trimmed.is_empty() {
            exn::bail!(CliError::invalid_arg("--compression cannot be empty"));
        }
        let escaped = trimmed.replace('\'', "''");
        parts.push(format!("COMPRESSION '{escaped}'"));
    }
    if overwrite {
        parts.push("OVERWRITE true".to_owned());
    }
    Ok(parts.join(", "))
}

/// Compiles `ConvertArgs` and a resolved source relation expression into runnable GooseDB SQL.
pub fn compile_convert_sql(
    args: &ConvertArgs,
    source_expr: &str,
    dst_location: Option<&str>,
    dst_format: ConvertFormat,
) -> exn::Result<ConvertSqlPlan, CliError> {
    let delimiter = args.delimiter.as_deref().map(parse_delimiter).transpose()?;
    let mut select_sql = format!("FROM {source_expr}");
    if let Some(pred) = args.filter.as_deref() {
        let trimmed = pred.trim();
        if trimmed.is_empty() {
            exn::bail!(CliError::invalid_arg("--where expression cannot be empty"));
        }
        select_sql.push_str(" WHERE ");
        select_sql.push_str(trimmed);
    }
    if let Some(limit) = args.limit {
        select_sql.push_str(&format!(" LIMIT {limit}"));
    }
    let copy_sql = if let Some(dst) = dst_location {
        let opts = build_copy_options(
            dst_format,
            delimiter,
            args.no_header,
            args.compression.as_deref(),
            args.overwrite,
        )?;
        let escaped_dst = dst.replace('\'', "''");
        Some(format!("COPY ({select_sql}) TO '{escaped_dst}' ({opts})"))
    } else {
        // Still validate compression / delimiter compatibility for stdout mode.
        let _ = build_copy_options(
            dst_format,
            delimiter,
            args.no_header,
            args.compression.as_deref(),
            args.overwrite,
        )?;
        None
    };
    Ok(ConvertSqlPlan {
        select_sql,
        copy_sql,
        dst_format,
    })
}

fn resolve_dst_format(args: &ConvertArgs) -> exn::Result<ConvertFormat, CliError> {
    if let Some(fmt) = args.to_format {
        return Ok(fmt);
    }
    if args.destination == "-" {
        exn::bail!(CliError::invalid_arg(
            "Writing to stdout (-) requires --to-format (csv, tsv, json, jsonl, parquet, or goose)"
        ));
    }
    ConvertFormat::from_location(&args.destination).ok_or_else(|| {
        CliError::invalid_arg(format!(
            "Cannot infer destination format from '{}'; specify --to-format (csv, tsv, json, jsonl, parquet, or goose)",
            args.destination
        ))
        .into()
    })
}

fn resolve_source_dry_run(
    args: &ConvertArgs,
    delimiter: Option<u8>,
) -> exn::Result<String, CliError> {
    if args.source == "-" {
        return Ok(format_reader_expr(
            "-",
            args.from_format,
            delimiter,
            args.no_header,
        ));
    }
    let is_remote = goose_io::is_remote_uri(&args.source) || goose_io::is_sample_uri(&args.source);
    let path = Path::new(&args.source);
    let exists_local = !is_remote && path.exists();
    if is_remote || exists_local || ConvertFormat::from_location(&args.source).is_some() {
        let fmt = args
            .from_format
            .or_else(|| ConvertFormat::from_location(&args.source));
        return Ok(format_reader_expr(
            &args.source,
            fmt,
            delimiter,
            args.no_header,
        ));
    }
    crate::repl::quote_table(&args.source)
}

pub(crate) async fn run(args: ConvertArgs) -> exn::Result<(), CliError> {
    let delimiter = args.delimiter.as_deref().map(parse_delimiter).transpose()?;
    let dst_format = resolve_dst_format(&args)?;
    let to_stdout = args.destination == "-";

    if args.show_sql {
        let src_expr = resolve_source_dry_run(&args, delimiter)?;
        let plan = compile_convert_sql(
            &args,
            &src_expr,
            (!to_stdout).then_some(args.destination.as_str()),
            dst_format,
        )?;
        let sql = plan.copy_sql.unwrap_or(plan.select_sql);
        return crate::output::stdout_line(format_args!("{sql};"));
    }

    if to_stdout && dst_format.is_binary() && io::stdout().is_terminal() && !args.force {
        exn::bail!(CliError::invalid_arg(
            "Refusing to write raw binary output to a terminal; redirect stdout or pass --force"
        ));
    }

    let dst_is_remote =
        goose_io::is_remote_uri(&args.destination) || goose_io::is_sample_uri(&args.destination);
    if !to_stdout && !dst_is_remote && !args.overwrite && Path::new(&args.destination).exists() {
        exn::bail!(CliError::invalid_arg(format!(
            "Destination '{}' already exists; pass --overwrite to replace it",
            args.destination
        )));
    }

    let (workspace_loc, workspace_explicit) =
        crate::config::client::resolve_workspace_only(&args.files, args.workspace.clone())?;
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

    let mut _staged_stdin: Option<stdin_sniff::StagedStdin> = None;
    let source_expr = if args.source == "-" {
        if posture != goose_io::workspace::TrustPosture::TrustedHost {
            exn::bail!(CliError::new(
                goose_ir::ErrorCode::AccessDenied,
                "Untrusted workspaces cannot use stdin",
            ));
        }
        let staged = stdin_sniff::stage_stdin_data(
            args.from_format.map(ConvertFormat::to_input_format),
            None,
        )?;
        let fmt = args
            .from_format
            .unwrap_or_else(|| ConvertFormat::from_stdin_format(staged.format));
        let expr = if delimiter.is_some() || args.no_header {
            // Re-wrap staged temp path with explicit CSV/TSV options.
            let path = extract_quoted_path(&staged.source_sql).unwrap_or_default();
            format_reader_expr(&path, Some(fmt), delimiter, args.no_header)
        } else {
            staged.source_sql.clone()
        };
        _staged_stdin = Some(staged);
        expr
    } else {
        let is_remote =
            goose_io::is_remote_uri(&args.source) || goose_io::is_sample_uri(&args.source);
        if is_remote {
            let fmt = args
                .from_format
                .or_else(|| ConvertFormat::from_location(&args.source));
            format_reader_expr(&args.source, fmt, delimiter, args.no_header)
        } else if Path::new(&args.source)
            .try_exists()
            .map_err(|e| CliError::invalid_arg(format!("Cannot read source: {e}")))?
        {
            if Path::new(&args.source).is_dir() {
                exn::bail!(CliError::invalid_arg(
                    "Expected a file, URI, workspace relation, or `-` for convert source, not a directory"
                ));
            }
            let fmt = args
                .from_format
                .or_else(|| ConvertFormat::from_location(&args.source))
                .ok_or_else(|| {
                    CliError::invalid_arg(format!(
                        "Cannot infer source format from '{}'; specify --from-format",
                        args.source
                    ))
                })?;
            format_reader_expr(&args.source, Some(fmt), delimiter, args.no_header)
        } else {
            crate::repl::quote_table(&args.source)?
        }
    };

    let mut opts = DatabaseOptions::default().with_trust_posture(posture);
    opts.workspace = spec;
    let db = Database::open(":memory:", opts).map_err(CliError::from_dataframe)?;

    if !to_stdout {
        if !dst_is_remote && matches!(dst_format, ConvertFormat::Tsv | ConvertFormat::Json) {
            let plan = compile_convert_sql(&args, &source_expr, None, dst_format)?;
            let mut stream = db
                .query(&plan.select_sql, &[])
                .map_err(CliError::from_dataframe)?;
            let schema = stream.schema().clone();
            let dst_path = Path::new(&args.destination);
            let parent = dst_path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            let temp = tempfile::Builder::new()
                .prefix(".goose-convert-")
                .tempfile_in(parent)
                .map_err(crate::repl::output_error)?;
            {
                let mut writer = io::BufWriter::with_capacity(64 * 1024, temp.as_file());
                stream_text_stdout(
                    &mut writer,
                    &schema,
                    &mut stream,
                    dst_format,
                    delimiter,
                    !args.no_header,
                )?;
                writer.flush().map_err(CliError::from_output)?;
            }
            if args.overwrite {
                temp.persist(dst_path)
                    .map_err(|e| CliError::from_output(e.error))?;
            } else {
                temp.persist_noclobber(dst_path)
                    .map_err(|e| CliError::from_output(e.error))?;
            }
            return Ok(());
        }
        let plan = compile_convert_sql(&args, &source_expr, Some(&args.destination), dst_format)?;
        let sql = plan.copy_sql.expect("destination path produces COPY SQL");
        let mut stream = db.query(&sql, &[]).map_err(CliError::from_dataframe)?;
        while stream
            .next_batch()
            .map_err(CliError::from_dataframe)?
            .is_some()
        {}
        return Ok(());
    }

    if dst_format.is_binary() {
        let suffix = match dst_format {
            ConvertFormat::Parquet => ".parquet",
            ConvertFormat::Goose => ".goose",
            _ => unreachable!(),
        };
        let temp = tempfile::Builder::new()
            .prefix("goose-convert-")
            .suffix(suffix)
            .tempfile()
            .map_err(crate::repl::output_error)?;
        let temp_path = temp
            .path()
            .to_str()
            .ok_or_else(|| CliError::invalid_arg("Temporary path is not valid UTF-8"))?
            .to_owned();
        let copy_opts = build_copy_options(
            dst_format,
            delimiter,
            args.no_header,
            args.compression.as_deref(),
            true,
        )?;
        let plan = compile_convert_sql(&args, &source_expr, None, dst_format)?;
        let escaped = temp_path.replace('\'', "''");
        let copy_sql = format!("COPY ({}) TO '{escaped}' ({copy_opts})", plan.select_sql);
        let mut stream = db.query(&copy_sql, &[]).map_err(CliError::from_dataframe)?;
        while stream
            .next_batch()
            .map_err(CliError::from_dataframe)?
            .is_some()
        {}
        let mut file = std::fs::File::open(temp.path()).map_err(crate::repl::output_error)?;
        let mut out = io::stdout().lock();
        io::copy(&mut file, &mut out).map_err(CliError::from_output)?;
        out.flush().map_err(CliError::from_output)?;
        return Ok(());
    }

    let plan = compile_convert_sql(&args, &source_expr, None, dst_format)?;
    let mut stream = db
        .query(&plan.select_sql, &[])
        .map_err(CliError::from_dataframe)?;
    let schema = stream.schema().clone();
    let mut out = io::BufWriter::with_capacity(64 * 1024, io::stdout().lock());
    stream_text_stdout(
        &mut out,
        &schema,
        &mut stream,
        dst_format,
        delimiter,
        !args.no_header,
    )?;
    out.flush().map_err(CliError::from_output)?;
    Ok(())
}

fn extract_quoted_path(source_sql: &str) -> Option<String> {
    let start = source_sql.find('\'')?;
    let end = source_sql.rfind('\'')?;
    if end <= start {
        return None;
    }
    Some(source_sql[start + 1..end].replace("''", "'"))
}

fn stream_text_stdout(
    out: &mut dyn Write,
    schema: &Schema,
    stream: &mut goose_dataframe::QueryStream,
    format: ConvertFormat,
    delimiter: Option<u8>,
    headers: bool,
) -> exn::Result<(), CliError> {
    match format {
        ConvertFormat::Jsonl => {
            while let Some(batch) = stream.next_batch().map_err(CliError::from_dataframe)? {
                crate::output::print_jsonl(out, schema, &[batch]).map_err(CliError::from_output)?;
            }
            Ok(())
        }
        ConvertFormat::Json => {
            out.write_all(b"[").map_err(CliError::from_output)?;
            let mut first = true;
            while let Some(batch) = stream.next_batch().map_err(CliError::from_dataframe)? {
                let batch = batch.compact();
                for row_idx in 0..batch.num_rows {
                    if first {
                        out.write_all(b"\n").map_err(CliError::from_output)?;
                        first = false;
                    } else {
                        out.write_all(b",\n").map_err(CliError::from_output)?;
                    }
                    let row = batch.get_row(row_idx);
                    write_json_row(out, schema, &row).map_err(CliError::from_output)?;
                }
            }
            if !first {
                out.write_all(b"\n").map_err(CliError::from_output)?;
            }
            out.write_all(b"]\n").map_err(CliError::from_output)?;
            Ok(())
        }
        ConvertFormat::Csv | ConvertFormat::Tsv => {
            let is_tsv = format == ConvertFormat::Tsv;
            let delim = if is_tsv {
                b'\t'
            } else {
                delimiter.unwrap_or(b',')
            };
            if headers {
                for (i, field) in schema.fields.iter().enumerate() {
                    if i > 0 {
                        out.write_all(&[delim]).map_err(CliError::from_output)?;
                    }
                    write_delimited_field(out, &field.name, delim, is_tsv)
                        .map_err(CliError::from_output)?;
                }
                out.write_all(b"\n").map_err(CliError::from_output)?;
            }
            while let Some(batch) = stream.next_batch().map_err(CliError::from_dataframe)? {
                write_delimited_batch(out, &batch, delim, is_tsv).map_err(CliError::from_output)?;
            }
            Ok(())
        }
        ConvertFormat::Parquet | ConvertFormat::Goose => unreachable!("handled as binary"),
    }
}

fn write_json_row(out: &mut dyn Write, schema: &Schema, row: &[ScalarValue]) -> io::Result<()> {
    let mut map = serde_json::Map::with_capacity(schema.fields.len());
    for (field, cell) in schema.fields.iter().zip(row) {
        map.insert(field.name.clone(), goose_control::scalar_to_json(cell));
    }
    serde_json::to_writer(out, &serde_json::Value::Object(map)).map_err(io::Error::other)
}

fn write_delimited_batch(
    out: &mut dyn Write,
    batch: &RowVector,
    delim: u8,
    is_tsv: bool,
) -> io::Result<()> {
    let batch = batch.compact();
    for row_idx in 0..batch.num_rows {
        let row = batch.get_row(row_idx);
        for (i, cell) in row.iter().enumerate() {
            if i > 0 {
                out.write_all(&[delim])?;
            }
            if cell.is_null() {
                continue;
            }
            let text = match cell {
                ScalarValue::Utf8(s) => s.clone(),
                other => other.to_string(),
            };
            write_delimited_field(out, &text, delim, is_tsv)?;
        }
        out.write_all(b"\n")?;
    }
    Ok(())
}

fn write_delimited_field(
    out: &mut dyn Write,
    text: &str,
    delim: u8,
    is_tsv: bool,
) -> io::Result<()> {
    if is_tsv {
        let mut start = 0;
        for (idx, byte) in text.bytes().enumerate() {
            let escaped: &[u8] = match byte {
                b'\t' => b"\\t",
                b'\r' => b"\\r",
                b'\n' => b"\\n",
                b'\\' => b"\\\\",
                _ => continue,
            };
            out.write_all(&text.as_bytes()[start..idx])?;
            out.write_all(escaped)?;
            start = idx + 1;
        }
        return out.write_all(&text.as_bytes()[start..]);
    }
    if !text.is_empty()
        && !text
            .bytes()
            .any(|b| b == delim || matches!(b, b'"' | b'\r' | b'\n'))
    {
        return out.write_all(text.as_bytes());
    }
    out.write_all(b"\"")?;
    for (i, part) in text.split('"').enumerate() {
        if i != 0 {
            out.write_all(b"\"\"")?;
        }
        out.write_all(part.as_bytes())?;
    }
    out.write_all(b"\"")
}
