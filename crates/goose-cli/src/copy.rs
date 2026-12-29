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

//! Unified `goose copy <src> <dst>` supporting file ↔ file, stdio (`-`), and local/remote table
//! copies and format conversions.

use std::io;
use std::io::IsTerminal;
use std::io::Write;
use std::path::Path;
use std::sync::atomic::AtomicBool;

use goose_dataframe::Database;
use goose_dataframe::DatabaseOptions;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;

use crate::cli::CopyArgs;
use crate::cli::CopyFormat;
use crate::cli::SqlArgs;
use crate::cli::SqlOptions;
use crate::client;
use crate::config;
use crate::dataset::Dataset;
use crate::error::CliError;
use crate::platform::prepare_local_warehouse;
use crate::stdin_sniff;

/// Resolved SQL statements for a file/stream copy request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopySqlPlan {
    pub select_sql: String,
    pub copy_sql: Option<String>,
    pub dst_format: CopyFormat,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum CopyDest {
    Stdout(CopyFormat),
    File {
        location: String,
        format: CopyFormat,
        is_remote: bool,
    },
    Table {
        quoted: String,
    },
}

fn has_text_compression_suffix(location: &str) -> bool {
    let clean = location
        .split('#')
        .next()
        .unwrap_or(location)
        .split('?')
        .next()
        .unwrap_or(location)
        .to_ascii_lowercase();
    clean.ends_with(".gz") || clean.ends_with(".zst")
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
    format: Option<CopyFormat>,
    delimiter: Option<u8>,
    no_header: bool,
) -> String {
    let escaped = location.replace('\'', "''");
    let Some(fmt) = format else {
        return format!("'{escaped}'");
    };
    let func = fmt.reader_fn();
    let mut opts = Vec::new();
    if matches!(fmt, CopyFormat::Csv | CopyFormat::Tsv) {
        if fmt == CopyFormat::Csv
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
    dst_format: CopyFormat,
    delimiter: Option<u8>,
    no_header: bool,
    compression: Option<&str>,
    overwrite: bool,
    for_copy_to: bool,
) -> exn::Result<String, CliError> {
    if compression.is_some() && !dst_format.is_binary() {
        exn::bail!(CliError::invalid_arg(
            "--compression is only supported for parquet and goose destinations"
        ));
    }
    let mut parts = Vec::new();
    match dst_format {
        CopyFormat::Parquet => parts.push("FORMAT PARQUET".to_owned()),
        CopyFormat::Goose => parts.push("FORMAT GOOSE".to_owned()),
        CopyFormat::Json if for_copy_to => {
            exn::bail!(CliError::invalid_arg(
                "SQL COPY TO does not support JSON array output; use a .jsonl destination or pass --to-format jsonl"
            ));
        }
        CopyFormat::Json | CopyFormat::Jsonl => parts.push("FORMAT JSONL".to_owned()),
        CopyFormat::Csv => {
            parts.push("FORMAT CSV".to_owned());
            if let Some(delim) = delimiter {
                parts.push(format!("DELIMITER '{}'", sql_delimiter_literal(delim)));
            }
            if no_header {
                parts.push("HEADER false".to_owned());
            }
        }
        CopyFormat::Tsv => {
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
    if for_copy_to {
        parts.push(if overwrite {
            "OVERWRITE true".to_owned()
        } else {
            "OVERWRITE false".to_owned()
        });
    }
    Ok(parts.join(", "))
}

fn build_select_sql(
    source_expr: &str,
    filter: Option<&str>,
    limit: Option<u64>,
) -> exn::Result<String, CliError> {
    let mut select_sql = format!("SELECT * FROM {source_expr}");
    if let Some(pred) = filter {
        let trimmed = pred.trim();
        if trimmed.is_empty() {
            exn::bail!(CliError::invalid_arg("--where expression cannot be empty"));
        }
        // The line break ends a trailing `--` comment before the rest of the statement.
        select_sql.push_str(&format!(" WHERE (\n{trimmed}\n)"));
    }
    if let Some(limit) = limit {
        select_sql.push_str(&format!(" LIMIT {limit}"));
    }
    Ok(select_sql)
}

/// Compiles `CopyArgs` and a resolved source relation expression into runnable GooseDB SQL.
pub fn compile_copy_sql(
    args: &CopyArgs,
    source_expr: &str,
    dst_location: Option<&str>,
    dst_format: CopyFormat,
) -> exn::Result<CopySqlPlan, CliError> {
    let delimiter = args.delimiter.as_deref().map(parse_delimiter).transpose()?;
    let select_sql = build_select_sql(source_expr, args.filter.as_deref(), args.limit)?;
    let copy_sql = if let Some(dst) = dst_location {
        let opts = build_copy_options(
            dst_format,
            delimiter,
            args.no_header,
            args.compression.as_deref(),
            args.overwrite,
            true,
        )?;
        let escaped_dst = dst.replace('\'', "''");
        Some(format!(
            "COPY ({select_sql}) TO '{escaped_dst}' WITH ({opts})"
        ))
    } else {
        // Still validate compression / delimiter compatibility for stdout mode.
        let _ = build_copy_options(
            dst_format,
            delimiter,
            args.no_header,
            args.compression.as_deref(),
            args.overwrite,
            false,
        )?;
        None
    };
    Ok(CopySqlPlan {
        select_sql,
        copy_sql,
        dst_format,
    })
}

fn quote_table_target(target: &str) -> exn::Result<String, CliError> {
    if target.split('.').count() > 3 || !target.split('.').all(crate::drilldown::identifier) {
        exn::bail!(CliError::invalid_arg(
            "Expected a table name with up to three identifier parts"
        ));
    }
    Ok(target
        .split('.')
        .map(|part| format!(r#""{part}""#))
        .collect::<Vec<_>>()
        .join("."))
}

fn classify_destination(
    args: &CopyArgs,
    has_table_context: bool,
) -> exn::Result<CopyDest, CliError> {
    let dst = args.target.as_str();
    if dst == "-" {
        if args.append {
            exn::bail!(CliError::invalid_arg(
                "--append is only supported when copying into a table"
            ));
        }
        let fmt = args.to_format.ok_or_else(|| {
            CliError::invalid_arg(
                "Writing to stdout (-) requires --to-format (csv, tsv, json, jsonl, parquet, or goose)",
            )
        })?;
        return Ok(CopyDest::Stdout(fmt));
    }

    let is_remote = goose_io::is_remote_uri(dst) || goose_io::is_sample_uri(dst);
    let inferred_format = CopyFormat::from_destination(dst);
    let looks_like_file_path = dst.contains(['/', '\\'])
        || dst.starts_with('.')
        || dst.starts_with('~')
        || args.to_format.is_some()
        || inferred_format.is_some()
        || args.compression.is_some()
        || args.force;

    if is_remote || looks_like_file_path {
        if args.append {
            exn::bail!(CliError::invalid_arg(
                "--append is only supported when copying into a table"
            ));
        }
        let format = args.to_format.or(inferred_format).ok_or_else(|| {
            CliError::invalid_arg(format!(
                "Cannot infer destination format from '{dst}'; specify --to-format (csv, tsv, json, jsonl, parquet, or goose)"
            ))
        })?;
        return Ok(CopyDest::File {
            location: dst.to_owned(),
            format,
            is_remote,
        });
    }

    let parts: Vec<&str> = dst.split('.').collect();
    let valid_table_name =
        (1..=3).contains(&parts.len()) && parts.iter().copied().all(crate::drilldown::identifier);
    if valid_table_name && (parts.len() != 2 || has_table_context) {
        return Ok(CopyDest::Table {
            quoted: quote_table_target(dst)?,
        });
    }

    exn::bail!(CliError::invalid_arg(format!(
        "Cannot infer destination format from '{dst}'; specify --to-format (csv, tsv, json, jsonl, parquet, or goose)"
    )));
}

fn resolve_canonical_path(path: &Path) -> io::Result<std::path::PathBuf> {
    let mut tail = Vec::new();
    let mut cur = path;
    loop {
        if cur.exists() {
            let mut base = std::fs::canonicalize(cur)?;
            for component in tail.into_iter().rev() {
                base.push(component);
            }
            return Ok(base);
        }
        match (cur.file_name(), cur.parent()) {
            (Some(name), Some(parent)) if !parent.as_os_str().is_empty() => {
                tail.push(name.to_os_string());
                cur = parent;
            }
            (Some(name), _) => {
                tail.push(name.to_os_string());
                let mut base = std::fs::canonicalize(".")?;
                for component in tail.into_iter().rev() {
                    base.push(component);
                }
                return Ok(base);
            }
            (None, _) => return std::fs::canonicalize("."),
        }
    }
}

fn local_path_or_file_uri(location: &str) -> Option<std::path::PathBuf> {
    if goose_io::is_sample_uri(location)
        || (goose_io::is_remote_uri(location)
            && !location
                .get(..7)
                .is_some_and(|p| p.eq_ignore_ascii_case("file://")))
    {
        return None;
    }
    goose_io::local_path_from_location(location).ok()
}

/// Resolves the directory path where `path` itself lives (canonicalizing the parent without
/// following a symlink at the final path component), so overwriting a destination symlink stored
/// inside a source dataset directory cannot bypass overlap detection.
fn resolve_canonical_parent_path(path: &Path) -> io::Result<std::path::PathBuf> {
    let Some(name) = path.file_name() else {
        return resolve_canonical_path(path);
    };
    let parent = match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    let mut base = resolve_canonical_path(parent)?;
    base.push(name);
    Ok(base)
}

fn reject_overlapping_dir_destination(src_dir: &Path, dst: &Path) -> exn::Result<(), CliError> {
    let Ok(src_canon) = std::fs::canonicalize(src_dir) else {
        return Ok(());
    };
    let overlaps =
        |candidate: &Path| candidate.starts_with(&src_canon) || src_canon.starts_with(candidate);
    let target_overlaps = resolve_canonical_path(dst).is_ok_and(|c| overlaps(&c));
    let entry_overlaps = resolve_canonical_parent_path(dst).is_ok_and(|c| overlaps(&c));
    if target_overlaps || entry_overlaps {
        exn::bail!(CliError::invalid_arg(format!(
            "Destination '{}' overlaps source directory '{}'",
            dst.display(),
            src_dir.display()
        )));
    }
    Ok(())
}

/// Resolves the remote coordinator target using the same `--catalog` / `GOOSE_CATALOG`
/// precedence as `ClientSettings::resolve`.
fn resolve_copy_coordinator_target(
    args: &CopyArgs,
) -> exn::Result<Option<config::CoordinatorTarget>, CliError> {
    let has_explicit_local_catalog =
        args.catalog.is_some() || config::non_empty_env("GOOSE_CATALOG").is_some();
    if has_explicit_local_catalog && args.remote.connect.is_none() {
        if args.remote.token.is_some() || args.remote.token_file.is_some() {
            exn::bail!(CliError::invalid_arg(
                "Explicit credentials require --connect (-C) to select a coordinator"
            ));
        }
        return Ok(None);
    }
    config::client::resolve_coordinator_target(&args.remote)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CopySourceKind {
    Stdin,
    RemoteUri,
    LocalDir,
    LocalFile,
    Table,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CopySourceBias {
    /// Local execution: local files, directories, and extension-named paths take precedence.
    Local,
    /// Ambient `GOOSE_CONNECT` / `[client].connect` probe when `--connect` is not explicitly
    /// passed: local files, extension-named paths, and explicit paths stay local, while bare
    /// extensionless names (even if a same-named directory exists) route to the remote table.
    AmbientRemoteProbe,
    /// Active remote coordinator (both table and file/stdout destinations): existing local files
    /// and explicit local paths stay local, while any bare non-file SQL identifier (including
    /// `sales.parq`, whether or not a local directory of that name exists) resolves as a remote
    /// relation.
    Remote,
}

fn classify_copy_source(args: &CopyArgs, bias: CopySourceBias) -> CopySourceKind {
    let src = args.source.as_str();
    if src == "-" {
        return CopySourceKind::Stdin;
    }
    if goose_io::is_remote_uri(src) || goose_io::is_sample_uri(src) {
        return CopySourceKind::RemoteUri;
    }
    let path = Path::new(src);
    let explicit_local = crate::dataset::is_explicit_local_path(src) || args.from_format.is_some();
    let has_ext = CopyFormat::from_location(src).is_some();
    match bias {
        CopySourceBias::Local => {
            if path.is_dir() {
                CopySourceKind::LocalDir
            } else if path.exists() || explicit_local || has_ext {
                CopySourceKind::LocalFile
            } else {
                CopySourceKind::Table
            }
        }
        CopySourceBias::AmbientRemoteProbe => {
            if path.is_dir() {
                if explicit_local || has_ext {
                    CopySourceKind::LocalDir
                } else {
                    CopySourceKind::Table
                }
            } else if path.exists() || explicit_local || has_ext {
                CopySourceKind::LocalFile
            } else {
                CopySourceKind::Table
            }
        }
        CopySourceBias::Remote => {
            if path.is_file() {
                CopySourceKind::LocalFile
            } else if explicit_local {
                if path.is_dir() {
                    CopySourceKind::LocalDir
                } else {
                    CopySourceKind::LocalFile
                }
            } else if crate::repl::quote_table(src).is_ok() {
                CopySourceKind::Table
            } else if path.is_dir() {
                CopySourceKind::LocalDir
            } else {
                CopySourceKind::LocalFile
            }
        }
    }
}

fn resolve_source_dry_run(
    args: &CopyArgs,
    delimiter: Option<u8>,
    bias: CopySourceBias,
) -> exn::Result<String, CliError> {
    match classify_copy_source(args, bias) {
        CopySourceKind::Stdin => Ok(format_reader_expr(
            "-",
            args.from_format,
            delimiter,
            args.no_header,
        )),
        CopySourceKind::RemoteUri => Ok(file_reader_expr(args, delimiter)),
        CopySourceKind::LocalDir => local_source_expr(args, delimiter),
        CopySourceKind::LocalFile => {
            if Path::new(&args.source).exists() {
                return local_source_expr(args, delimiter);
            }
            if crate::dataset::has_glob_chars(&args.source) {
                exn::bail!(CliError::invalid_arg(
                    "Expected a data path without glob characters"
                ));
            }
            Ok(file_reader_expr(args, delimiter))
        }
        CopySourceKind::Table => crate::repl::quote_table(&args.source),
    }
}

/// Reads the file or URI `args.source` in the format given by the options or its extension.
fn file_reader_expr(args: &CopyArgs, delimiter: Option<u8>) -> String {
    let format = args
        .from_format
        .or_else(|| CopyFormat::from_location(&args.source));
    match format {
        None => crate::dataset::uri_sql(&args.source),
        format => format_reader_expr(&args.source, format, delimiter, args.no_header),
    }
}

/// The dataset at the existing local file or directory `args.source`.
fn local_dataset(args: &CopyArgs) -> exn::Result<Dataset, CliError> {
    let path = Path::new(&args.source);
    if path.is_dir() {
        if args.from_format.is_some() && crate::dataset::contains_iceberg_dir(path)? {
            exn::bail!(CliError::invalid_arg(format!(
                "Directory '{}' contains an Iceberg table; omit --from-format to read the committed Iceberg snapshot instead of raw data files",
                args.source
            )));
        }
        if crate::dataset::check_iceberg_dir(path)? {
            return Dataset::directory(path);
        }
    }
    match args.from_format {
        Some(format) => {
            if path.is_dir() {
                if crate::dataset::has_tool_dir_conflict(path, format.reader_fn())? {
                    exn::bail!(CliError::invalid_arg(format!(
                        "Directory '{}' contains matching data files inside an excluded tool directory; specify individual files or clean the tool directory",
                        path.display()
                    )));
                }
                if !crate::dataset::supports_hive_partitions(format.reader_fn())
                    && crate::dataset::has_hive_partition_dirs(path)?
                {
                    exn::bail!(CliError::invalid_arg(format!(
                        "Directory '{}' is Hive-partitioned, which is not supported for {}; inspect or copy individual partition files instead",
                        path.display(),
                        format.reader_fn()
                    )));
                }
            } else {
                crate::dataset::ensure_regular_file(path)?;
            }
            Ok(Dataset {
                path: path.to_owned(),
                reader: format.reader_fn(),
            })
        }
        None if path.is_dir() => Dataset::directory(path),
        None => {
            crate::dataset::ensure_regular_file(path)?;
            Dataset::file(path).map_err(|_| {
                CliError::invalid_arg(format!(
                    "Cannot infer source format from '{}'; specify --from-format",
                    args.source
                ))
                .into()
            })
        }
    }
}

fn local_source_expr(args: &CopyArgs, delimiter: Option<u8>) -> exn::Result<String, CliError> {
    let data = local_dataset(args)?;
    let path = data.sql_path()?;
    match CopyFormat::from_reader_fn(data.reader) {
        None => Ok(format!("{}('{}')", data.reader, path.replace('\'', "''"))),
        format => Ok(format_reader_expr(&path, format, delimiter, args.no_header)),
    }
}

fn table_dml_prefix(quoted_target: &str, append: bool, overwrite: bool) -> String {
    if append {
        format!("INSERT INTO {quoted_target} BY NAME")
    } else {
        let replace = if overwrite { " OR REPLACE" } else { "" };
        format!("CREATE{replace} TABLE {quoted_target} AS")
    }
}

/// Whether a copy source reads as a SQL query (`SELECT`, `FROM` or `WITH`, optionally inside
/// parentheses) rather than a table, file or URI.
fn looks_like_query_source(source: &str) -> bool {
    let body = source.trim_start_matches(|c: char| c == '(' || c.is_whitespace());
    let keyword_len = body
        .find(|c: char| !c.is_ascii_alphabetic())
        .unwrap_or(body.len());
    let (keyword, rest) = body.split_at(keyword_len);
    ["select", "from", "with"]
        .iter()
        .any(|kw| keyword.eq_ignore_ascii_case(kw))
        && rest.starts_with(|c: char| c.is_whitespace() || c == '(' || c == '*')
}

fn reject_query_source(source: &str) -> exn::Result<(), CliError> {
    if !looks_like_query_source(source) || Path::new(source).exists() {
        return Ok(());
    }
    exn::bail!(CliError::invalid_arg(
        "goose copy takes a table, file, URI or `-` as SRC, not a SQL query.\n  hint: filter a table with `goose copy <table> <dst> --where \"...\" --limit N`, or run `goose \"COPY (SELECT ...) TO '<dst>' WITH (FORMAT PARQUET)\"`"
    ));
}

pub(crate) async fn run(mut args: CopyArgs) -> exn::Result<(), CliError> {
    args.source = crate::dataset::normalize_file_uri(&args.source)?;
    args.target = crate::dataset::normalize_file_uri(&args.target)?;
    reject_query_source(&args.source)?;
    if args
        .idempotency_key
        .as_deref()
        .is_some_and(|key| key.trim().is_empty())
    {
        exn::bail!(CliError::invalid_arg("--idempotency-key cannot be empty"));
    }
    let delimiter = args.delimiter.as_deref().map(parse_delimiter).transpose()?;
    let settings = config::layers::Settings::load(&args.remote.files, false)?.file;
    let has_remote_connect = args.remote.connect.is_some()
        || config::non_empty_env("GOOSE_CONNECT").is_some()
        || settings.client.connect.is_some();
    let has_catalog = args.catalog.is_some()
        || config::non_empty_env("GOOSE_CATALOG").is_some()
        || settings.client.catalog.is_some();
    let has_workspace = args.workspace.is_some()
        || config::non_empty_env("GOOSE_WORKSPACE").is_some()
        || settings.client.workspace.is_some()
        || (!args.no_workspace
            && goose_io::workspace::discover_in_dir(".")
                .ok()
                .flatten()
                .is_some());
    let has_table_context = has_remote_connect || has_catalog || has_workspace || args.append;

    let dest = classify_destination(&args, has_table_context)?;

    match dest {
        CopyDest::Table { quoted } => run_copy_to_table(args, quoted, delimiter).await,
        CopyDest::Stdout(dst_format) => {
            run_copy_to_file_or_stdout(args, None, dst_format, false, delimiter).await
        }
        CopyDest::File {
            location,
            format,
            is_remote,
        } => run_copy_to_file_or_stdout(args, Some(location), format, is_remote, delimiter).await,
    }
}

async fn run_copy_to_table(
    mut args: CopyArgs,
    quoted_target: String,
    delimiter: Option<u8>,
) -> exn::Result<(), CliError> {
    if args.compression.is_some() {
        exn::bail!(CliError::invalid_arg(
            "--compression is only supported for file destinations (parquet or goose)"
        ));
    }
    if args.to_format.is_some() {
        exn::bail!(CliError::invalid_arg(
            "--to-format is only supported for file or stdout destinations"
        ));
    }
    let prefix = table_dml_prefix(&quoted_target, args.append, args.overwrite);
    let remote_target = resolve_copy_coordinator_target(&args)?;
    let source_bias = if remote_target.is_some() {
        CopySourceBias::Remote
    } else {
        CopySourceBias::Local
    };
    let source_kind = classify_copy_source(&args, source_bias);

    if args.show_sql {
        let src_expr = resolve_source_dry_run(&args, delimiter, source_bias)?;
        let select = build_select_sql(&src_expr, args.filter.as_deref(), args.limit)?;
        return crate::output::stdout_line(format_args!("{prefix} {select};"));
    }

    let source_is_local_dir = source_kind == CopySourceKind::LocalDir;
    let is_local_upload = matches!(
        source_kind,
        CopySourceKind::Stdin | CopySourceKind::LocalFile | CopySourceKind::LocalDir
    );
    let is_remote_src = source_kind == CopySourceKind::RemoteUri;

    if is_local_upload {
        let source_path = Path::new(&args.source);
        if args.source != "-" && !source_path.is_file() && !source_is_local_dir {
            if source_path.exists() {
                crate::dataset::ensure_regular_file(source_path)?;
            }
            exn::bail!(CliError::invalid_arg(format!(
                "Source file '{}' does not exist",
                args.source
            )));
        }
        let explicit_fmt = args.from_format.map(CopyFormat::as_str);

        if remote_target.is_some() && (delimiter.is_some() || args.no_header) {
            exn::bail!(CliError::invalid_arg(
                "--delimiter and --no-header are not supported when uploading a local file to a remote coordinator; convert locally first or copy via SQL"
            ));
        }

        let local_data = if args.source != "-" {
            let data = local_dataset(&args)?;
            let _ = data.sql_path()?;
            Some(data)
        } else {
            None
        };
        let is_avro_file = local_data
            .as_ref()
            .is_some_and(|data| !source_is_local_dir && data.reader == "read_avro");

        // When targeting a local table with explicit CSV delimiter/header options, a directory
        // dataset, or a local Avro file (including stdin), read directly via SQL table functions
        // so options and directory/Avro semantics are preserved faithfully.
        if remote_target.is_none()
            && (delimiter.is_some() || args.no_header || source_is_local_dir || is_avro_file)
        {
            let mut _staged_stdin: Option<stdin_sniff::StagedStdin> = None;
            let reader = if args.source == "-" {
                let staged = stdin_sniff::stage_stdin_data(
                    args.from_format.map(CopyFormat::to_input_format),
                    None,
                )?;
                let detected_fmt = args
                    .from_format
                    .unwrap_or_else(|| CopyFormat::from_stdin_format(staged.format));
                let staged_path = extract_quoted_path(&staged.source_sql)
                    .ok_or_else(|| CliError::internal("Cannot locate staged stdin file path"))?;
                _staged_stdin = Some(staged);
                format_reader_expr(&staged_path, Some(detected_fmt), delimiter, args.no_header)
            } else {
                let abs = goose_ir::GlobalContext::current()
                    .absolute_path(Path::new(&args.source))
                    .map_err(|_| CliError::invalid_arg("Invalid local input path"))?;
                args.source = abs.to_string_lossy().into_owned();
                local_source_expr(&args, delimiter)?
            };
            let select = build_select_sql(&reader, args.filter.as_deref(), args.limit)?;
            let sql = SqlArgs {
                command: Some(format!("{prefix} {select}")),
                write_origin: args.write_origin,
                idempotency_key: args.idempotency_key,
                options: SqlOptions {
                    remote: args.remote,
                    workspace: args.workspace,
                    no_workspace: args.no_workspace,
                    profile: args.profile,
                    catalog: args.catalog,
                    ..Default::default()
                },
                ..Default::default()
            };
            return crate::sql::run_sql_with_upload(sql, None, None).await;
        }

        let mut _staged_stdin: Option<stdin_sniff::StagedStdin> = None;
        let mut _packed: Option<tempfile::NamedTempFile> = None;
        let (upload_src, fmt) = if source_is_local_dir {
            let data = local_data.expect("local directory validated above");
            if args.append && matches!(data.reader, "read_csv" | "read_tsv") {
                // Keep raw CSV/TSV directory so `run_sql_with_upload` describes the remote target
                // table and stages a typed Parquet file preserving VARCHAR/DECIMAL columns.
                let text_fmt = if data.reader == "read_tsv" {
                    "tsv"
                } else {
                    "csv"
                };
                (args.source.clone(), text_fmt.to_owned())
            } else {
                let file = data.pack()?;
                let upload = file.path().to_string_lossy().into_owned();
                _packed = Some(file);
                (upload, "goose".to_owned())
            }
        } else if is_avro_file {
            let data = local_data.expect("local avro file validated above");
            let file = data.pack()?;
            let upload = file.path().to_string_lossy().into_owned();
            _packed = Some(file);
            (upload, "goose".to_owned())
        } else if args.source == "-" {
            let staged = stdin_sniff::stage_stdin_data(
                args.from_format.map(CopyFormat::to_input_format),
                None,
            )?;
            let detected_fmt = explicit_fmt
                .unwrap_or_else(|| staged.format.label())
                .to_owned();
            let staged_path = staged.path().to_string_lossy().into_owned();
            _staged_stdin = Some(staged);
            (staged_path, detected_fmt)
        } else {
            let fmt = crate::sql::copy_upload_input_format(&args.source, explicit_fmt)?;
            (args.source.clone(), fmt)
        };

        let tail = build_select_sql("__goose_upload", args.filter.as_deref(), args.limit)?;
        let sql = SqlArgs {
            command: Some(format!("{prefix} {tail}")),
            inputs: vec![format!("__goose_upload={upload_src}")],
            write_origin: args.write_origin,
            idempotency_key: args.idempotency_key,
            options: SqlOptions {
                remote: args.remote,
                workspace: args.workspace,
                no_workspace: args.no_workspace,
                profile: args.profile,
                catalog: args.catalog,
                ..Default::default()
            },
            ..Default::default()
        };
        return crate::sql::run_sql_with_upload(
            sql,
            Some(&fmt),
            args.append.then_some(quoted_target.as_str()),
        )
        .await;
    }

    // Table -> Table or Remote URI -> Table (local or via --connect)
    let src_expr = if is_remote_src {
        file_reader_expr(&args, delimiter)
    } else {
        crate::repl::quote_table(&args.source)?
    };
    let tail = build_select_sql(&src_expr, args.filter.as_deref(), args.limit)?;
    let sql = SqlArgs {
        command: Some(format!("{prefix} {tail}")),
        write_origin: args.write_origin,
        idempotency_key: args.idempotency_key,
        options: SqlOptions {
            remote: args.remote,
            workspace: args.workspace,
            no_workspace: args.no_workspace,
            profile: args.profile,
            catalog: args.catalog,
            ..Default::default()
        },
        ..Default::default()
    };
    crate::sql::run_sql_with_upload(sql, None, None).await
}

async fn run_copy_to_file_or_stdout(
    args: CopyArgs,
    dst_location: Option<String>,
    dst_format: CopyFormat,
    dst_is_remote: bool,
    delimiter: Option<u8>,
) -> exn::Result<(), CliError> {
    let to_stdout = dst_location.is_none();

    if let Some(ref dst) = dst_location
        && matches!(dst_format, CopyFormat::Tsv | CopyFormat::Json)
        && has_text_compression_suffix(dst)
    {
        exn::bail!(CliError::invalid_arg(
            "Compressed .gz/.zst output is supported for csv and jsonl destinations (or use --compression with parquet/goose)"
        ));
    }

    if dst_is_remote && dst_format == CopyFormat::Json {
        exn::bail!(CliError::invalid_arg(
            "Remote JSON array output is not supported; use a .jsonl destination or pass --to-format jsonl"
        ));
    }

    // Check if `--connect` routes source reads through a remote coordinator. Local file <->
    // file/URI copies stay local even when GOOSE_CONNECT or [client].connect is set unless
    // `--connect` is explicitly passed on the command line.
    let remote_target = if args.remote.connect.is_some() {
        resolve_copy_coordinator_target(&args)?
    } else {
        let ambient_src_is_local = matches!(
            classify_copy_source(&args, CopySourceBias::AmbientRemoteProbe),
            CopySourceKind::Stdin | CopySourceKind::LocalFile | CopySourceKind::LocalDir
        );
        if !ambient_src_is_local {
            resolve_copy_coordinator_target(&args)?
        } else {
            if args.remote.token.is_some() || args.remote.token_file.is_some() {
                exn::bail!(CliError::invalid_arg(
                    "Explicit credentials require --connect (-C) to select a coordinator"
                ));
            }
            None
        }
    };
    let source_bias = if remote_target.is_some() {
        CopySourceBias::Remote
    } else {
        CopySourceBias::Local
    };
    let source_kind = classify_copy_source(&args, source_bias);
    let src_is_local = matches!(
        source_kind,
        CopySourceKind::Stdin | CopySourceKind::LocalFile | CopySourceKind::LocalDir
    );

    if remote_target.is_some() && src_is_local {
        exn::bail!(CliError::invalid_arg(
            "Remote --connect copy to a file requires a remote table or URI source, not a local file, directory, or stdin"
        ));
    }

    if args.show_sql {
        let src_expr = resolve_source_dry_run(&args, delimiter, source_bias)?;
        let plan = compile_copy_sql(&args, &src_expr, dst_location.as_deref(), dst_format)?;
        let sql = plan.copy_sql.unwrap_or(plan.select_sql);
        return crate::output::stdout_line(format_args!("{sql};"));
    }

    if to_stdout && dst_format.is_binary() && io::stdout().is_terminal() && !args.force {
        exn::bail!(CliError::invalid_arg(
            "Refusing to write raw binary output to a terminal; redirect stdout or pass --force"
        ));
    }

    if let Some(ref dst) = dst_location
        && !dst_is_remote
        && !args.overwrite
        && Path::new(dst).exists()
    {
        exn::bail!(CliError::invalid_arg(format!(
            "Destination '{dst}' already exists; pass --overwrite to replace it"
        )));
    }

    if let Some(target) = remote_target {
        return run_remote_copy_to_file(
            args,
            target,
            dst_location,
            dst_format,
            dst_is_remote,
            delimiter,
        )
        .await;
    }

    if args.idempotency_key.is_some() {
        exn::bail!(CliError::invalid_arg(
            "--idempotency-key applies to remote jobs; select a coordinator with --connect (-C) <TARGET>"
        ));
    }

    // Pure local file / stdin / stdout copies that do not reference a workspace catalog relation
    // or remote URI must not auto-discover an untrusted `./Goosefile.toml` in the working
    // directory (which would confine paths to CWD, reject stdin, and mark the session read-only).
    let pure_local_file_or_stdio = !dst_is_remote && args.catalog.is_none() && src_is_local;

    let (workspace_loc, workspace_explicit) = config::client::resolve_workspace_only(
        &args.remote.files,
        args.workspace.clone(),
        args.no_workspace || pure_local_file_or_stdio,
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

    let mut _staged_stdin: Option<stdin_sniff::StagedStdin> = None;
    let source_expr = match source_kind {
        CopySourceKind::Stdin => {
            if posture != goose_io::workspace::TrustPosture::TrustedHost {
                exn::bail!(CliError::new(
                    goose_ir::ErrorCode::AccessDenied,
                    "Untrusted workspaces cannot use stdin",
                ));
            }
            let staged = stdin_sniff::stage_stdin_data(
                args.from_format.map(CopyFormat::to_input_format),
                None,
            )?;
            let fmt = args
                .from_format
                .unwrap_or_else(|| CopyFormat::from_stdin_format(staged.format));
            let expr = if delimiter.is_some() || args.no_header {
                let path = extract_quoted_path(&staged.source_sql).unwrap_or_default();
                format_reader_expr(&path, Some(fmt), delimiter, args.no_header)
            } else {
                staged.source_sql.clone()
            };
            _staged_stdin = Some(staged);
            expr
        }
        CopySourceKind::RemoteUri => file_reader_expr(&args, delimiter),
        CopySourceKind::LocalDir => {
            if let Some(ref dst) = dst_location
                && let Some(dst_local) = local_path_or_file_uri(dst)
            {
                reject_overlapping_dir_destination(Path::new(&args.source), &dst_local)?;
            }
            local_source_expr(&args, delimiter)?
        }
        CopySourceKind::LocalFile => {
            let exists = Path::new(&args.source)
                .try_exists()
                .map_err(|e| CliError::invalid_arg(format!("Cannot read source: {e}")))?;
            if !exists {
                exn::bail!(CliError::invalid_arg(format!(
                    "Source file '{}' does not exist",
                    args.source
                )));
            }
            local_source_expr(&args, delimiter)?
        }
        CopySourceKind::Table => crate::repl::quote_table(&args.source)?,
    };

    let settings_file = config::layers::Settings::load(&args.remote.files, false)?.file;
    let warehouse = args
        .catalog
        .clone()
        .or_else(|| config::non_empty_env("GOOSE_CATALOG"))
        .or(settings_file.client.catalog);
    prepare_local_warehouse(warehouse.as_deref(), true)?;

    let mut opts = DatabaseOptions::default().with_trust_posture(posture);
    opts.workspace = spec;
    let db = Database::open(warehouse.as_deref().unwrap_or(":memory:"), opts)
        .map_err(CliError::from_dataframe)?;

    execute_local_db_copy(
        &db,
        &args,
        &source_expr,
        dst_location.as_deref(),
        dst_format,
        dst_is_remote,
        delimiter,
    )
}

async fn run_remote_copy_to_file(
    args: CopyArgs,
    target: config::CoordinatorTarget,
    dst_location: Option<String>,
    dst_format: CopyFormat,
    dst_is_remote: bool,
    delimiter: Option<u8>,
) -> exn::Result<(), CliError> {
    let settings = config::layers::Settings::load(&args.remote.files, false)?;
    let ws_loc = if args.no_workspace {
        args.workspace.clone()
    } else {
        crate::workspace::location(
            args.workspace.clone(),
            settings.file.client.workspace.clone(),
            false,
        )?
    };
    let spec = crate::workspace::load_with_profile(
        ws_loc.as_deref(),
        args.profile.as_deref(),
        goose_io::workspace::TrustPosture::RemoteUntrusted,
    )
    .await?;
    let mut remote = client::Remote::from_target(&target)?
        .with_job_options(client::JobOptions {
            write_origin: args.write_origin.clone(),
            idempotency_key: args.idempotency_key.clone(),
        })
        .with_workspace(spec)?;

    let source_kind = classify_copy_source(&args, CopySourceBias::Remote);
    if matches!(
        source_kind,
        CopySourceKind::Stdin | CopySourceKind::LocalFile | CopySourceKind::LocalDir
    ) {
        exn::bail!(CliError::invalid_arg(
            "Remote --connect copy to a file requires a remote table or URI source, not a local file, directory, or stdin"
        ));
    }
    let src_expr = if source_kind == CopySourceKind::RemoteUri {
        file_reader_expr(&args, delimiter)
    } else {
        crate::repl::quote_table(&args.source)?
    };

    if dst_is_remote {
        let plan = compile_copy_sql(&args, &src_expr, dst_location.as_deref(), dst_format)?;
        let copy_sql = plan.copy_sql.expect("remote URI produces COPY SQL");
        let cancel = AtomicBool::new(false);
        remote
            .execute_structured(&copy_sql, &cancel, &mut |_, _, _| {})
            .await?;
        return Ok(());
    }

    // Fetch query results from the remote coordinator, then materialize locally in the requested
    // format (including binary Parquet/Goose, compressed text, TSV, JSON, JSONL, or stdout).
    let plan = compile_copy_sql(&args, &src_expr, None, dst_format)?;
    let cancel = AtomicBool::new(false);
    let output = match remote
        .execute_structured(&plan.select_sql, &cancel, &mut |_, _, _| {})
        .await?
    {
        client::RemoteStructuredOutcome::Output(out) => *out,
        client::RemoteStructuredOutcome::Message(_) => {
            exn::bail!(CliError::invalid_arg(
                "Remote copy source did not return a query result"
            ));
        }
    };

    let needs_engine_writer = dst_format.is_binary()
        || dst_location
            .as_deref()
            .is_some_and(has_text_compression_suffix);

    if !needs_engine_writer {
        if let Some(ref dst) = dst_location {
            write_batches_to_local_text_file(
                Path::new(dst),
                &output.schema,
                &output.batches,
                dst_format,
                delimiter,
                !args.no_header,
                args.overwrite,
            )?;
        } else {
            let mut out = io::BufWriter::with_capacity(64 * 1024, io::stdout().lock());
            write_batches_as_text(
                &mut out,
                &output.schema,
                &output.batches,
                dst_format,
                delimiter,
                !args.no_header,
            )?;
            out.flush().map_err(CliError::from_output)?;
        }
        return Ok(());
    }

    // Stage remote result as a temporary local `.goose` file and invoke the local engine's
    // `COPY (...) TO ...` so every binary codec and compression option stays single-sourced.
    let tmp_dir = tempfile::Builder::new()
        .prefix(".goose-copy-remote-")
        .tempdir()
        .map_err(crate::repl::output_error)?;
    crate::drilldown::save(tmp_dir.path(), &output).map_err(crate::repl::output_error)?;
    let staged_goose = tmp_dir.path().join(format!("{}.goose", output.query_id));
    let escaped = staged_goose.to_string_lossy().replace('\'', "''");
    let staged_src = format!("read_goose('{escaped}')");
    let db =
        Database::open(":memory:", DatabaseOptions::default()).map_err(CliError::from_dataframe)?;
    // Filter and limit were already applied remotely on the coordinator.
    let local_args = CopyArgs {
        filter: None,
        limit: None,
        ..args
    };
    execute_local_db_copy(
        &db,
        &local_args,
        &staged_src,
        dst_location.as_deref(),
        dst_format,
        false,
        delimiter,
    )
}

fn query_local_copy_db(
    db: &std::sync::Arc<Database>,
    write_origin: Option<&crate::cli::WriteOriginArg>,
    sql: &str,
) -> exn::Result<goose_dataframe::QueryStream, CliError> {
    let session = db
        .session(goose_dataframe::SessionOptions::default())
        .map_err(CliError::from_dataframe)?;
    if let Some(origin) = write_origin {
        session.set_write_origin(origin.to_wire());
    }
    session.query(sql, &[]).map_err(CliError::from_dataframe)
}

fn execute_local_db_copy(
    db: &std::sync::Arc<Database>,
    args: &CopyArgs,
    source_expr: &str,
    dst_location: Option<&str>,
    dst_format: CopyFormat,
    dst_is_remote: bool,
    delimiter: Option<u8>,
) -> exn::Result<(), CliError> {
    if let Some(dst) = dst_location {
        if !dst_is_remote && matches!(dst_format, CopyFormat::Tsv | CopyFormat::Json) {
            let plan = compile_copy_sql(args, source_expr, None, dst_format)?;
            let mut stream = query_local_copy_db(db, args.write_origin.as_ref(), &plan.select_sql)?;
            let schema = stream.schema().clone();
            let dst_path = Path::new(dst);
            let parent = dst_path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            let temp = tempfile::Builder::new()
                .prefix(".goose-copy-")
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
        let plan = compile_copy_sql(args, source_expr, Some(dst), dst_format)?;
        let sql = plan.copy_sql.expect("destination path produces COPY SQL");
        let mut stream = query_local_copy_db(db, args.write_origin.as_ref(), &sql)?;
        while stream
            .next_batch()
            .map_err(CliError::from_dataframe)?
            .is_some()
        {}
        return Ok(());
    }

    if dst_format.is_binary() {
        let suffix = match dst_format {
            CopyFormat::Parquet => ".parquet",
            CopyFormat::Goose => ".goose",
            _ => unreachable!(),
        };
        let temp = tempfile::Builder::new()
            .prefix(".goose-copy-")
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
            true,
        )?;
        let plan = compile_copy_sql(args, source_expr, None, dst_format)?;
        let escaped = temp_path.replace('\'', "''");
        let copy_sql = format!(
            "COPY ({}) TO '{escaped}' WITH ({copy_opts})",
            plan.select_sql
        );
        let mut stream = query_local_copy_db(db, args.write_origin.as_ref(), &copy_sql)?;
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

    let plan = compile_copy_sql(args, source_expr, None, dst_format)?;
    let mut stream = query_local_copy_db(db, args.write_origin.as_ref(), &plan.select_sql)?;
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

fn write_batches_to_local_text_file(
    dst_path: &Path,
    schema: &Schema,
    batches: &[RowVector],
    format: CopyFormat,
    delimiter: Option<u8>,
    headers: bool,
    overwrite: bool,
) -> exn::Result<(), CliError> {
    let parent = dst_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let temp = tempfile::Builder::new()
        .prefix(".goose-copy-")
        .tempfile_in(parent)
        .map_err(crate::repl::output_error)?;
    {
        let mut writer = io::BufWriter::with_capacity(64 * 1024, temp.as_file());
        write_batches_as_text(&mut writer, schema, batches, format, delimiter, headers)?;
        writer.flush().map_err(CliError::from_output)?;
    }
    if overwrite {
        temp.persist(dst_path)
            .map_err(|e| CliError::from_output(e.error))?;
    } else {
        temp.persist_noclobber(dst_path)
            .map_err(|e| CliError::from_output(e.error))?;
    }
    Ok(())
}

fn write_batches_as_text(
    out: &mut dyn Write,
    schema: &Schema,
    batches: &[RowVector],
    format: CopyFormat,
    delimiter: Option<u8>,
    headers: bool,
) -> exn::Result<(), CliError> {
    match format {
        CopyFormat::Jsonl => {
            crate::output::print_jsonl(out, schema, batches).map_err(CliError::from_output)?;
            Ok(())
        }
        CopyFormat::Json => {
            out.write_all(b"[").map_err(CliError::from_output)?;
            let mut first = true;
            for batch in batches {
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
        CopyFormat::Csv | CopyFormat::Tsv => {
            let is_tsv = format == CopyFormat::Tsv;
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
            for batch in batches {
                write_delimited_batch(out, batch, delim, is_tsv).map_err(CliError::from_output)?;
            }
            Ok(())
        }
        CopyFormat::Parquet | CopyFormat::Goose => unreachable!("handled as binary"),
    }
}

fn stream_text_stdout(
    out: &mut dyn Write,
    schema: &Schema,
    stream: &mut goose_dataframe::QueryStream,
    format: CopyFormat,
    delimiter: Option<u8>,
    headers: bool,
) -> exn::Result<(), CliError> {
    match format {
        CopyFormat::Jsonl => {
            while let Some(batch) = stream.next_batch().map_err(CliError::from_dataframe)? {
                crate::output::print_jsonl(out, schema, &[batch]).map_err(CliError::from_output)?;
            }
            Ok(())
        }
        CopyFormat::Json => {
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
        CopyFormat::Csv | CopyFormat::Tsv => {
            let is_tsv = format == CopyFormat::Tsv;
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
        CopyFormat::Parquet | CopyFormat::Goose => unreachable!("handled as binary"),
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
