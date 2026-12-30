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

//! Source/destination classification, path validation, and SQL compilation for `goose copy`.

use std::io;
use std::path::Path;

use crate::cli::CopyArgs;
use crate::cli::CopyFormat;
use crate::config;
use crate::dataset::Dataset;
use crate::error::CliError;
use crate::internal_sql::RelationSource;
use crate::internal_sql::delimiter_literal;
use crate::repl::ident;
use crate::repl::ident::quote_string_literal;

/// Resolved SQL statements for a file/stream copy request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopySqlPlan {
    pub select_sql: String,
    pub copy_sql: Option<String>,
    pub dst_format: CopyFormat,
}

/// Parsed text formatting options for delimited and JSON copy readers and writers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CopyTextFormatOptions {
    pub(crate) delimiter: Option<u8>,
    pub(crate) include_headers: bool,
}

impl CopyTextFormatOptions {
    pub(crate) fn from_args(args: &CopyArgs) -> exn::Result<Self, CliError> {
        Ok(Self {
            delimiter: args.delimiter.as_deref().map(parse_delimiter).transpose()?,
            include_headers: !args.no_header,
        })
    }

    pub(crate) fn effective_delimiter(self, format: CopyFormat) -> u8 {
        if format == CopyFormat::Tsv {
            b'\t'
        } else {
            self.delimiter.unwrap_or(b',')
        }
    }
}

/// Resolved file or stdout destination target for `goose copy`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CopyFileTarget {
    pub(crate) location: Option<String>,
    pub(crate) format: CopyFormat,
    pub(crate) is_remote: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CopyDest {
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

pub(crate) fn has_text_compression_suffix(location: &str) -> bool {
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

pub(crate) fn format_reader_expr(
    location: &str,
    format: Option<CopyFormat>,
    text_opts: CopyTextFormatOptions,
) -> RelationSource {
    let Some(fmt) = format else {
        return RelationSource::file(location, None);
    };
    RelationSource::reader(
        location,
        fmt.reader_fn(),
        text_opts.delimiter.filter(|_| fmt == CopyFormat::Csv),
        !text_opts.include_headers && matches!(fmt, CopyFormat::Csv | CopyFormat::Tsv),
    )
}

pub(crate) fn build_copy_options(
    dst_format: CopyFormat,
    text_opts: CopyTextFormatOptions,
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
            if let Some(delim) = text_opts.delimiter {
                parts.push(format!("DELIMITER {}", delimiter_literal(delim)));
            }
            if !text_opts.include_headers {
                parts.push("HEADER false".to_owned());
            }
        }
        CopyFormat::Tsv => {
            parts.push("FORMAT CSV".to_owned());
            parts.push("DELIMITER '\\t'".to_owned());
            if !text_opts.include_headers {
                parts.push("HEADER false".to_owned());
            }
        }
    }
    if let Some(codec) = compression {
        let trimmed = codec.trim();
        if trimmed.is_empty() {
            exn::bail!(CliError::invalid_arg("--compression cannot be empty"));
        }
        parts.push(format!("COMPRESSION {}", quote_string_literal(trimmed)));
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

pub(crate) fn build_select_sql(
    source_expr: &RelationSource,
    filter: Option<&str>,
    limit: Option<u64>,
) -> exn::Result<String, CliError> {
    let mut select = source_expr.all();
    if let Some(pred) = filter {
        let trimmed = pred.trim();
        if trimmed.is_empty() {
            exn::bail!(CliError::invalid_arg("--where expression cannot be empty"));
        }
        // The line break ends a trailing `--` comment before the rest of the statement.
        select = select.filter(format!("(\n{trimmed}\n)"));
    }
    if let Some(limit) = limit {
        select = select.checked_limit(limit)?;
    }
    Ok(select.to_sql())
}

/// Compiles `CopyArgs` and a resolved source relation expression into runnable GooseDB SQL.
pub fn compile_copy_sql(
    args: &CopyArgs,
    source_expr: &RelationSource,
    dst_location: Option<&str>,
    dst_format: CopyFormat,
) -> exn::Result<CopySqlPlan, CliError> {
    let text_opts = CopyTextFormatOptions::from_args(args)?;
    let select_sql = build_select_sql(source_expr, args.filter.as_deref(), args.limit)?;
    let copy_sql = if let Some(dst) = dst_location {
        let opts = build_copy_options(
            dst_format,
            text_opts,
            args.compression.as_deref(),
            args.overwrite,
            true,
        )?;
        let target = quote_string_literal(dst);
        Some(format!("COPY ({select_sql}) TO {target} WITH ({opts})"))
    } else {
        // Still validate compression / delimiter compatibility for stdout mode.
        let _ = build_copy_options(
            dst_format,
            text_opts,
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

pub(crate) fn classify_destination(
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

    if let Some(parts) = ident::parse_dotted_segments(dst)
        && parts.len() <= 3
        && (parts.len() != 2 || has_table_context)
        && parts
            .iter()
            .all(|p| p.was_quoted || crate::drilldown::identifier(&p.text))
    {
        return Ok(CopyDest::Table {
            quoted: ident::quote_qualified(&parts)?,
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

pub(crate) fn local_path_or_file_uri(location: &str) -> Option<std::path::PathBuf> {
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

pub(crate) fn reject_overlapping_dir_destination(
    src_dir: &Path,
    dst: &Path,
) -> exn::Result<(), CliError> {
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
pub(crate) fn resolve_copy_coordinator_target(
    ctx: &goose_ir::GlobalContext,
    args: &CopyArgs,
) -> exn::Result<Option<config::CoordinatorTarget>, CliError> {
    let has_explicit_local_catalog =
        args.catalog.is_some() || config::non_empty_env_in(ctx, "GOOSE_CATALOG").is_some();
    if has_explicit_local_catalog && args.remote.connect.is_none() {
        if args.remote.token.is_some() || args.remote.token_file.is_some() {
            exn::bail!(CliError::invalid_arg(
                "Explicit credentials require --connect (-C) to select a coordinator"
            ));
        }
        return Ok(None);
    }
    config::client::resolve_coordinator_target_in(ctx, &args.remote)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CopySourceKind {
    Stdin,
    RemoteUri,
    LocalDir,
    LocalFile,
    Table,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CopySourceBias {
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

pub(crate) fn classify_copy_source(args: &CopyArgs, bias: CopySourceBias) -> CopySourceKind {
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
            } else if RelationSource::table(src).is_ok() {
                CopySourceKind::Table
            } else if path.is_dir() {
                CopySourceKind::LocalDir
            } else {
                CopySourceKind::LocalFile
            }
        }
    }
}

pub(crate) fn resolve_source_dry_run(
    args: &CopyArgs,
    text_opts: CopyTextFormatOptions,
    bias: CopySourceBias,
) -> exn::Result<RelationSource, CliError> {
    match classify_copy_source(args, bias) {
        CopySourceKind::Stdin => Ok(format_reader_expr("-", args.from_format, text_opts)),
        CopySourceKind::RemoteUri => Ok(file_reader_expr(args, text_opts)),
        CopySourceKind::LocalDir => local_source_expr(args, text_opts),
        CopySourceKind::LocalFile => {
            if Path::new(&args.source).exists() {
                return local_source_expr(args, text_opts);
            }
            if crate::dataset::has_glob_chars(&args.source) {
                exn::bail!(CliError::invalid_arg(
                    "Expected a data path without glob characters"
                ));
            }
            Ok(file_reader_expr(args, text_opts))
        }
        CopySourceKind::Table => RelationSource::table(&args.source),
    }
}

/// Reads the file or URI `args.source` in the format given by the options or its extension.
pub(crate) fn file_reader_expr(
    args: &CopyArgs,
    text_opts: CopyTextFormatOptions,
) -> RelationSource {
    let format = args
        .from_format
        .or_else(|| CopyFormat::from_location(&args.source));
    match format {
        None => crate::dataset::uri_sql(&args.source),
        format => format_reader_expr(&args.source, format, text_opts),
    }
}

/// The dataset at the existing local file or directory `args.source`.
pub(crate) fn local_dataset(args: &CopyArgs) -> exn::Result<Dataset, CliError> {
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

pub(crate) fn local_source_expr(
    args: &CopyArgs,
    text_opts: CopyTextFormatOptions,
) -> exn::Result<RelationSource, CliError> {
    let data = local_dataset(args)?;
    match CopyFormat::from_reader_fn(data.reader) {
        None => data.sql(),
        format => Ok(format_reader_expr(&data.sql_path()?, format, text_opts)),
    }
}

pub(crate) fn table_dml_prefix(quoted_target: &str, append: bool, overwrite: bool) -> String {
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

pub(crate) fn reject_query_source(source: &str) -> exn::Result<(), CliError> {
    if !looks_like_query_source(source) || Path::new(source).exists() {
        return Ok(());
    }
    exn::bail!(CliError::invalid_arg(
        "goose copy takes a table, file, URI or `-` as SRC, not a SQL query.\n  hint: filter a table with `goose copy <table> <dst> --where \"...\" --limit N`, or run `goose \"COPY (SELECT ...) TO '<dst>' WITH (FORMAT PARQUET)\"`"
    ));
}
