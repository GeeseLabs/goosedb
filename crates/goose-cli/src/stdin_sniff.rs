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

//! Piped stdin format auto-sniffing, SQL alias detection, and bounded staging.

use std::io;
use std::io::Read;
use std::io::Write;
use std::sync::Arc;

use goose_io::TableSource as _;
use goose_io::TextFormat;
use goose_io::TextScanOptions;
use goose_io::TextTableSource;
use goose_io::workspace::ViewSpec;
use goose_io::workspace::WorkspaceSpec;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;

use crate::cli::InputFormatArg;
use crate::error::CliError;

/// Prefix size buffered when classifying bare piped stdin.
pub const STDIN_SNIFF_PREFIX_BYTES: usize = 64 * 1024;
/// Upper bound on stdin bytes staged for data queries (matches `goose-io`'s 64 MiB stdin cap).
pub const STDIN_MAX_BYTES: usize = 64 * 1024 * 1024;
/// Actionable hint shown when a command or SQL query attempts to read an empty piped stdin stream.
pub const EMPTY_STDIN_HINT: &str = "Ensure the upstream command writes header or rows to stdout, or pass an explicit file or table.";

/// Formats the diagnostic message when piped stdin has zero data bytes.
pub fn empty_stdin_message(target: &str, byte_len: usize) -> String {
    if byte_len == 0 {
        format!("Piped stdin is empty (0 bytes); cannot infer schema for '{target}'")
    } else {
        format!(
            "Piped stdin is empty (whitespace only, {byte_len} bytes); cannot infer schema for '{target}'"
        )
    }
}

const PARQUET_MAGIC: &[u8; 4] = b"PAR1";
const GOOSE_MAGIC: &[u8; 8] = b"GOOSEDB1";
const GZIP_MAGIC: &[u8; 2] = &[0x1f, 0x8b];
const ZSTD_MAGIC: &[u8; 4] = &[0x28, 0xb5, 0x2f, 0xfd];

const SQL_STATEMENT_STARTERS: &[&str] = &[
    "SELECT",
    "FROM",
    "WITH",
    "VALUES",
    "CREATE",
    "DROP",
    "ALTER",
    "INSERT",
    "UPDATE",
    "DELETE",
    "MERGE",
    "COPY",
    "CALL",
    "DESCRIBE",
    "DESC",
    "SHOW",
    "EXPLAIN",
    "SUMMARIZE",
    "PIVOT",
    "UNPIVOT",
    "USE",
    "SET",
    "RESET",
    "OPTIMIZE",
    "MOUNT",
    "UNMOUNT",
    "ATTACH",
    "DETACH",
];

/// Data format detected or explicitly selected for piped stdin.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StdinDataFormat {
    Csv,
    Tsv,
    Jsonl,
    Parquet,
    Goose,
}

impl StdinDataFormat {
    pub fn label(self) -> &'static str {
        match self {
            Self::Csv => "csv",
            Self::Tsv => "tsv",
            Self::Jsonl => "jsonl",
            Self::Parquet => "parquet",
            Self::Goose => "goose",
        }
    }

    pub fn extension(self) -> &'static str {
        match self {
            Self::Csv => ".csv",
            Self::Tsv => ".tsv",
            Self::Jsonl => ".jsonl",
            Self::Parquet => ".parquet",
            Self::Goose => ".goose",
        }
    }

    pub fn reader_fn(self) -> &'static str {
        match self {
            Self::Csv => "read_csv",
            Self::Tsv => "read_tsv",
            Self::Jsonl => "read_jsonl",
            Self::Parquet => "read_parquet",
            Self::Goose => "read_goose",
        }
    }

    pub fn from_input_format(arg: InputFormatArg) -> Option<Self> {
        match arg {
            InputFormatArg::Auto | InputFormatArg::Sql => None,
            InputFormatArg::Csv => Some(Self::Csv),
            InputFormatArg::Tsv => Some(Self::Tsv),
            InputFormatArg::Json | InputFormatArg::Jsonl => Some(Self::Jsonl),
            InputFormatArg::Parquet => Some(Self::Parquet),
            InputFormatArg::Goose => Some(Self::Goose),
        }
    }
}

/// Top-level classification for bare `cmd | goose` stdin streams.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StdinKind {
    Sql,
    Data(StdinDataFormat),
}

/// Staged stdin data file held alive for the duration of a local query or command.
pub struct StagedStdin {
    pub format: StdinDataFormat,
    pub source_sql: String,
    _file: tempfile::NamedTempFile,
}

impl StagedStdin {
    pub fn path(&self) -> &std::path::Path {
        self._file.path()
    }
}

/// Result of inspecting bare `cmd | goose` stdin.
pub enum BareStdinOutcome {
    /// Stdin holds SQL statements, dot-commands, or workspace declarations.
    Sql { prefix: Vec<u8> },
    /// Stdin holds structured data staged into a bounded private temporary file.
    Data(StagedStdin),
}

/// Effective stdin capture cap respecting any configured execution memory limit.
pub fn effective_stdin_limit(memory_limit: Option<usize>) -> usize {
    memory_limit
        .unwrap_or(STDIN_MAX_BYTES)
        .clamp(1, STDIN_MAX_BYTES)
}

/// Checks whether a SQL script references the implicit stdin views `_` or `stdin` as a
/// standalone identifier (skipping string literals, comments, dollar-quoted strings, and
/// dotted/aliased qualifiers).
pub fn sql_references_stdin_alias(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut i = 0;
    let mut prev_was_dot_or_as = false;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            let mut depth = 1usize;
            while i < bytes.len() && depth > 0 {
                if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            continue;
        }
        if b == b'\'' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    i += 1;
                    if bytes.get(i) == Some(&b'\'') {
                        i += 1;
                    } else {
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            prev_was_dot_or_as = false;
            continue;
        }
        if b == b'$'
            && let Some(end) = skip_dollar_quote(sql, i)
        {
            i = end;
            prev_was_dot_or_as = false;
            continue;
        }
        if b == b'"' {
            i += 1;
            let mut ident = String::new();
            while i < bytes.len() {
                if bytes[i] == b'"' {
                    if bytes.get(i + 1) == Some(&b'"') {
                        ident.push('"');
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    ident.push(bytes[i] as char);
                    i += 1;
                }
            }
            if !prev_was_dot_or_as && (ident == "_" || ident.eq_ignore_ascii_case("stdin")) {
                return true;
            }
            prev_was_dot_or_as = false;
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            i += 1;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let word = &sql[start..i];
            if !prev_was_dot_or_as && (word == "_" || word.eq_ignore_ascii_case("stdin")) {
                return true;
            }
            prev_was_dot_or_as = word.eq_ignore_ascii_case("AS");
            continue;
        }
        prev_was_dot_or_as = b == b'.';
        i += 1;
    }
    false
}

fn skip_dollar_quote(sql: &str, start: usize) -> Option<usize> {
    let bytes = sql.as_bytes();
    if *bytes.get(start)? != b'$' {
        return None;
    }
    let mut i = start + 1;
    if bytes.get(i) == Some(&b'$') {
        i += 1;
    } else {
        let first = *bytes.get(i)?;
        if !(first.is_ascii_alphabetic() || first == b'_') {
            return None;
        }
        i += 1;
        while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
            i += 1;
        }
        if bytes.get(i) != Some(&b'$') {
            return None;
        }
        i += 1;
    }
    let tag = &sql[start..i];
    if let Some(rel) = sql[i..].find(tag) {
        Some(i + rel + tag.len())
    } else {
        Some(sql.len())
    }
}

/// Checks whether a workspace already declares a catalog, table, or view with `name`.
pub fn workspace_has_relation(spec: &WorkspaceSpec, name: &str) -> bool {
    spec.views
        .keys()
        .chain(spec.tables.keys())
        .chain(spec.catalogs.keys())
        .any(|existing| existing.eq_ignore_ascii_case(name))
}

/// Registers `_` and `stdin` views in `spec` whenever neither collides with existing entries.
pub fn bind_stdin_views(spec: &mut WorkspaceSpec, source_sql: &str) {
    let view_sql = format!("SELECT * FROM {source_sql}");
    for alias in ["_", "stdin"] {
        if !workspace_has_relation(spec, alias) {
            spec.views.insert(
                alias.to_owned(),
                ViewSpec {
                    sql: view_sql.clone(),
                    description: None,
                },
            );
        }
    }
}

/// Returns true if `bytes` begins with gzip or zstd magic bytes.
pub fn is_compressed_magic(bytes: &[u8]) -> bool {
    bytes.starts_with(GZIP_MAGIC) || bytes.starts_with(ZSTD_MAGIC)
}

/// Classifies a stdin byte prefix under Case B (bare `cmd | goose`), strictly preserving SQL
/// scripts, comments, dot-commands, workspace declarations, and SQL typos.
pub fn classify_prefix(
    prefix: &[u8],
    truncated: bool,
    explicit: Option<InputFormatArg>,
) -> exn::Result<StdinKind, CliError> {
    if let Some(arg) = explicit
        && arg != InputFormatArg::Auto
    {
        return Ok(match StdinDataFormat::from_input_format(arg) {
            Some(fmt) => StdinKind::Data(fmt),
            None => StdinKind::Sql,
        });
    }
    if prefix.is_empty() {
        return Ok(StdinKind::Sql);
    }
    if prefix.starts_with(PARQUET_MAGIC) {
        return Ok(StdinKind::Data(StdinDataFormat::Parquet));
    }
    if prefix.starts_with(GOOSE_MAGIC) {
        return Ok(StdinKind::Data(StdinDataFormat::Goose));
    }
    if is_compressed_magic(prefix) {
        let (decompressed, decomp_truncated) = decompress_text_prefix(prefix)?;
        return classify_utf8_bytes(&decompressed, decomp_truncated);
    }
    classify_utf8_bytes(prefix, truncated)
}

/// Classifies stdin bytes under Case A (`cmd | goose "FROM _"`), where stdin is known to be data
/// rather than SQL.
pub fn classify_data_bytes(
    bytes: &[u8],
    truncated: bool,
    explicit: Option<InputFormatArg>,
) -> exn::Result<StdinDataFormat, CliError> {
    if let Some(arg) = explicit
        && let Some(fmt) = StdinDataFormat::from_input_format(arg)
    {
        return Ok(fmt);
    }
    if bytes.starts_with(PARQUET_MAGIC) {
        return Ok(StdinDataFormat::Parquet);
    }
    if bytes.starts_with(GOOSE_MAGIC) {
        return Ok(StdinDataFormat::Goose);
    }
    if is_compressed_magic(bytes) {
        let (decompressed, decomp_truncated) = decompress_text_prefix(bytes)?;
        return classify_text_as_data(&decompressed, decomp_truncated);
    }
    classify_text_as_data(bytes, truncated)
}

fn decode_utf8_prefix(bytes: &[u8], truncated: bool) -> exn::Result<&str, CliError> {
    if bytes.contains(&0) {
        exn::bail!(CliError::invalid_arg(
            "Binary stdin is not a recognized Parquet/Goose/compressed-text stream"
        ));
    }
    match std::str::from_utf8(bytes) {
        Ok(text) => Ok(text),
        Err(err) if truncated && err.error_len().is_none() => {
            std::str::from_utf8(&bytes[..err.valid_up_to()]).map_err(|_| {
                CliError::invalid_arg(
                    "Binary stdin is not a recognized Parquet/Goose/compressed-text stream",
                )
                .into()
            })
        }
        Err(_) => exn::bail!(CliError::invalid_arg(
            "Binary stdin is not a recognized Parquet/Goose/compressed-text stream"
        )),
    }
}

fn classify_text_as_data(bytes: &[u8], truncated: bool) -> exn::Result<StdinDataFormat, CliError> {
    let text = decode_utf8_prefix(bytes, truncated)?;
    let trimmed = strip_bom_and_ws(text);
    if trimmed.is_empty() {
        return Ok(StdinDataFormat::Csv);
    }
    if is_json_data(trimmed, truncated) {
        return Ok(StdinDataFormat::Jsonl);
    }
    if detect_delimited_format(trimmed, truncated) == Some(StdinDataFormat::Tsv) {
        return Ok(StdinDataFormat::Tsv);
    }
    Ok(StdinDataFormat::Csv)
}

fn classify_utf8_bytes(bytes: &[u8], truncated: bool) -> exn::Result<StdinKind, CliError> {
    let text = decode_utf8_prefix(bytes, truncated)?;
    let trimmed = strip_bom_and_ws(text);
    if trimmed.is_empty() {
        return Ok(StdinKind::Sql);
    }
    if is_json_data(trimmed, truncated) {
        return Ok(StdinKind::Data(StdinDataFormat::Jsonl));
    }
    if trimmed.starts_with("--")
        || trimmed.starts_with("/*")
        || trimmed.starts_with('.')
        || trimmed.starts_with('\\')
        || trimmed.starts_with('(')
        || crate::workspace::is_declaration(trimmed)
    {
        return Ok(StdinKind::Sql);
    }
    if starts_with_sql_statement(trimmed) {
        return Ok(StdinKind::Sql);
    }
    if let Some(fmt) = detect_delimited_format(trimmed, truncated) {
        return Ok(StdinKind::Data(fmt));
    }
    Ok(StdinKind::Sql)
}

fn strip_bom_and_ws(text: &str) -> &str {
    text.strip_prefix('\u{feff}').unwrap_or(text).trim_start()
}

fn is_json_data(trimmed: &str, truncated: bool) -> bool {
    if !matches!(trimmed.as_bytes().first(), Some(b'{' | b'[')) {
        return false;
    }
    if let Some(Ok(val)) = serde_json::Deserializer::from_str(trimmed)
        .into_iter::<serde_json::Value>()
        .next()
    {
        return matches!(
            val,
            serde_json::Value::Object(_) | serde_json::Value::Array(_)
        );
    }
    if truncated && let Some(rest) = trimmed.strip_prefix('[') {
        let rest = rest.trim_start();
        if let Some(Ok(val)) = serde_json::Deserializer::from_str(rest)
            .into_iter::<serde_json::Value>()
            .next()
        {
            return matches!(
                val,
                serde_json::Value::Object(_) | serde_json::Value::Array(_)
            );
        }
    }
    false
}

fn starts_with_sql_statement(trimmed: &str) -> bool {
    let word_len = trimmed
        .bytes()
        .take_while(|b| b.is_ascii_alphanumeric() || *b == b'_')
        .count();
    if word_len == 0 {
        return false;
    }
    let word = &trimmed[..word_len];
    if !SQL_STATEMENT_STARTERS
        .iter()
        .any(|starter| word.eq_ignore_ascii_case(starter))
    {
        return false;
    }
    // A SQL keyword is never immediately followed by `,` (e.g. a CSV header `from,to,amount`).
    match trimmed.as_bytes().get(word_len) {
        None => true,
        Some(b) => b.is_ascii_whitespace() || matches!(b, b'(' | b';' | b'-' | b'/'),
    }
}

fn detect_delimited_format(trimmed: &str, truncated: bool) -> Option<StdinDataFormat> {
    let mut lines: Vec<&str> = trimmed
        .lines()
        .map(|line| line.strip_suffix('\r').unwrap_or(line))
        .filter(|line| !line.trim().is_empty())
        .take(22)
        .collect();
    if lines.is_empty() {
        return None;
    }
    if truncated && lines.len() >= 3 {
        // The last line may have been cut mid-record at the prefix boundary.
        lines.pop();
    }
    if check_delimiter_consistency(&lines, b'\t') {
        return Some(StdinDataFormat::Tsv);
    }
    if check_delimiter_consistency(&lines, b',') {
        return Some(StdinDataFormat::Csv);
    }
    None
}

fn check_delimiter_consistency(lines: &[&str], delimiter: u8) -> bool {
    let header_fields = split_delimited_line(lines[0], delimiter);
    if header_fields.len() < 2 {
        return false;
    }
    let single_line = lines.len() == 1;
    if !header_fields
        .iter()
        .all(|field| is_valid_header_cell(field, single_line))
    {
        return false;
    }
    if single_line {
        return true;
    }
    let expected = header_fields.len();
    lines[1..]
        .iter()
        .all(|line| split_delimited_line(line, delimiter).len() == expected)
}

fn is_valid_header_cell(raw: &str, strict_identifier: bool) -> bool {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 128 {
        return false;
    }
    let unquoted = trimmed
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .unwrap_or(trimmed);
    if unquoted.is_empty() || unquoted.contains(';') {
        return false;
    }
    if strict_identifier {
        let mut bytes = unquoted.bytes();
        let Some(first) = bytes.next() else {
            return false;
        };
        (first.is_ascii_alphabetic() || first == b'_')
            && bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    } else {
        unquoted
            .bytes()
            .next()
            .is_some_and(|b| b.is_ascii_alphanumeric() || b == b'_')
    }
}

fn split_delimited_line(line: &str, delimiter: u8) -> Vec<String> {
    let mut fields = Vec::new();
    let mut current = String::new();
    let bytes = line.as_bytes();
    let mut i = 0;
    let mut in_quotes = false;
    while i < bytes.len() {
        let b = bytes[i];
        if delimiter == b',' && b == b'"' {
            if in_quotes && bytes.get(i + 1) == Some(&b'"') {
                current.push('"');
                i += 2;
                continue;
            }
            in_quotes = !in_quotes;
            current.push('"');
            i += 1;
            continue;
        }
        if !in_quotes && b == delimiter {
            fields.push(std::mem::take(&mut current));
            i += 1;
            continue;
        }
        let ch = line[i..].chars().next().unwrap_or('\u{fffd}');
        current.push(ch);
        i += ch.len_utf8();
    }
    fields.push(current);
    fields
}

/// Decompresses a bounded UTF-8 text prefix from gzip or zstd bytes via `goose-io`'s built-in
/// codecs (requiring zero extra compression crates in `goose-cli`).
fn decompress_text_prefix(compressed: &[u8]) -> exn::Result<(Vec<u8>, bool), CliError> {
    let opts = TextScanOptions {
        delimiter: Some(0x1f),
        has_header: Some(false),
        quote: 0x1f,
        escape: Some(0x1f),
        all_varchar: true,
        sample_size: 64,
        ..Default::default()
    };
    let source = TextTableSource::open_input_bytes(
        "stdin",
        Arc::<[u8]>::from(compressed),
        Some(TextFormat::Csv),
        opts,
    )
    .map_err(|_| {
        CliError::invalid_arg(
            "Binary stdin is not a recognized Parquet/Goose/compressed-text stream",
        )
    })?;
    let (morsels, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 64))
        .map_err(|_| {
            CliError::invalid_arg(
                "Binary stdin is not a recognized Parquet/Goose/compressed-text stream",
            )
        })?;
    let mut out = Vec::new();
    let mut truncated = false;
    'outer: for morsel in &morsels {
        let batches = source.read_morsel(morsel, 64).map_err(|_| {
            CliError::invalid_arg(
                "Binary stdin is not a recognized Parquet/Goose/compressed-text stream",
            )
        })?;
        for batch in batches {
            let batch = batch.compact();
            for row_idx in 0..batch.num_rows {
                let row = batch.get_row(row_idx);
                if let Some(ScalarValue::Utf8(line)) = row.first() {
                    if out.len().saturating_add(line.len() + 1) > STDIN_SNIFF_PREFIX_BYTES {
                        let remaining = STDIN_SNIFF_PREFIX_BYTES.saturating_sub(out.len());
                        out.extend_from_slice(&line.as_bytes()[..remaining]);
                        truncated = true;
                        break 'outer;
                    }
                    out.extend_from_slice(line.as_bytes());
                    out.push(b'\n');
                }
            }
        }
    }
    Ok((out, truncated))
}

fn read_prefix_exact(reader: &mut impl Read, max_bytes: usize) -> io::Result<(Vec<u8>, bool)> {
    let mut buf = Vec::with_capacity(max_bytes.min(8192));
    let mut chunk = [0u8; 8192];
    while buf.len() < max_bytes {
        let want = (max_bytes - buf.len()).min(chunk.len());
        match reader.read(&mut chunk[..want]) {
            Ok(0) => return Ok((buf, false)),
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    let mut probe = [0u8; 1];
    loop {
        match reader.read(&mut probe) {
            Ok(0) => return Ok((buf, false)),
            Ok(1) => {
                buf.push(probe[0]);
                return Ok((buf, true));
            }
            Ok(_) => unreachable!(),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
}

fn write_staged_file(
    prefix: &[u8],
    mut rest: Option<&mut dyn Read>,
    format: StdinDataFormat,
    limit: usize,
) -> exn::Result<StagedStdin, CliError> {
    if prefix.len() > limit {
        exn::bail!(CliError::new(
            ErrorCode::MemoryLimitExceeded,
            format!("Stdin exceeds the {limit}-byte input limit"),
        ));
    }
    let mut file = tempfile::Builder::new()
        .prefix("goose-stdin-")
        .suffix(format.extension())
        .tempfile()
        .map_err(crate::repl::output_error)?;
    file.write_all(prefix).map_err(crate::repl::output_error)?;
    let mut total = prefix.len();
    if let Some(reader) = rest.as_mut() {
        let mut buf = [0u8; 64 * 1024];
        loop {
            match reader.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    total = total.saturating_add(n);
                    if total > limit {
                        exn::bail!(CliError::new(
                            ErrorCode::MemoryLimitExceeded,
                            format!("Stdin exceeds the {limit}-byte input limit"),
                        ));
                    }
                    file.write_all(&buf[..n])
                        .map_err(crate::repl::output_error)?;
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => exn::bail!(crate::repl::output_error(e)),
            }
        }
    }
    file.flush().map_err(crate::repl::output_error)?;
    let path = file
        .path()
        .to_str()
        .ok_or_else(|| CliError::invalid_arg("Temporary stdin path is not valid UTF-8"))?;
    let escaped = path.replace('\'', "''");
    let source_sql = format!("{}('{escaped}')", format.reader_fn());
    Ok(StagedStdin {
        format,
        source_sql,
        _file: file,
    })
}

fn read_all_bounded(
    prefix: Vec<u8>,
    reader: &mut impl Read,
    limit: usize,
) -> exn::Result<Vec<u8>, CliError> {
    if prefix.len() > limit {
        exn::bail!(CliError::new(
            ErrorCode::MemoryLimitExceeded,
            format!("Stdin exceeds the {limit}-byte input limit"),
        ));
    }
    let mut data = prefix;
    let mut buf = [0u8; 64 * 1024];
    loop {
        match reader.read(&mut buf) {
            Ok(0) => return Ok(data),
            Ok(n) => {
                if data.len().saturating_add(n) > limit {
                    exn::bail!(CliError::new(
                        ErrorCode::MemoryLimitExceeded,
                        format!("Stdin exceeds the {limit}-byte input limit"),
                    ));
                }
                data.extend_from_slice(&buf[..n]);
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => exn::bail!(crate::repl::output_error(e)),
        }
    }
}

/// Result of attempting to stage piped stdin for a query referencing `_` or `stdin`.
pub enum StdinStageOutcome {
    /// Non-empty data staged to a temporary file.
    Staged(StagedStdin),
    /// Stdin reached EOF with zero data bytes (either 0 bytes or UTF-8 whitespace/BOM only).
    Empty { byte_len: usize },
}

/// Sniffs and stages piped stdin for bare `cmd | goose` (Case B).
pub fn sniff_bare_stdin(
    explicit: Option<InputFormatArg>,
    memory_limit: Option<usize>,
) -> exn::Result<BareStdinOutcome, CliError> {
    if explicit == Some(InputFormatArg::Sql) {
        return Ok(BareStdinOutcome::Sql { prefix: Vec::new() });
    }
    if explicit
        .and_then(StdinDataFormat::from_input_format)
        .is_some()
    {
        return match stage_stdin_data_with_status(explicit, memory_limit)? {
            StdinStageOutcome::Staged(staged) => Ok(BareStdinOutcome::Data(staged)),
            StdinStageOutcome::Empty { byte_len } => {
                exn::bail!(CliError::invalid_arg(empty_stdin_message("_", byte_len)))
            }
        };
    }
    let limit = effective_stdin_limit(memory_limit);
    let mut stdin = io::stdin().lock();
    let sniff_cap = STDIN_SNIFF_PREFIX_BYTES.min(limit.saturating_add(1));
    let (prefix, has_more) =
        read_prefix_exact(&mut stdin, sniff_cap).map_err(crate::repl::output_error)?;
    if is_compressed_magic(&prefix) {
        let full = if has_more {
            read_all_bounded(prefix, &mut stdin, limit)?
        } else {
            prefix
        };
        let (decompressed, truncated) = decompress_text_prefix(&full)?;
        return match classify_utf8_bytes(&decompressed, truncated)? {
            StdinKind::Sql => exn::bail!(CliError::invalid_arg(
                "Compressed stdin is only supported for data formats (CSV/TSV/JSONL); decompress SQL scripts before piping"
            )),
            StdinKind::Data(fmt) => {
                let staged = write_staged_file(&full, None, fmt, limit)?;
                Ok(BareStdinOutcome::Data(staged))
            }
        };
    }
    let inspect_len = if has_more {
        prefix.len().saturating_sub(1)
    } else {
        prefix.len()
    };
    match classify_prefix(&prefix[..inspect_len], has_more, explicit)? {
        StdinKind::Sql => Ok(BareStdinOutcome::Sql { prefix }),
        StdinKind::Data(fmt) => {
            let staged = write_staged_file(
                &prefix,
                has_more.then_some(&mut stdin as &mut dyn Read),
                fmt,
                limit,
            )?;
            Ok(BareStdinOutcome::Data(staged))
        }
    }
}

/// Stages piped stdin as data for Case A (`cmd | goose "FROM _"`), distinguishing non-empty data
/// from an empty/whitespace-only stream so callers can preserve real warehouse tables named `"_"`
/// or `"stdin"` while emitting a clear diagnostic if lookup fails with `Table '_' not found`.
pub fn stage_stdin_data_with_status(
    explicit: Option<InputFormatArg>,
    memory_limit: Option<usize>,
) -> exn::Result<StdinStageOutcome, CliError> {
    let limit = effective_stdin_limit(memory_limit);
    let mut stdin = io::stdin().lock();
    let sniff_cap = STDIN_SNIFF_PREFIX_BYTES.min(limit.saturating_add(1));
    let (prefix, has_more) =
        read_prefix_exact(&mut stdin, sniff_cap).map_err(crate::repl::output_error)?;
    if prefix.is_empty() {
        return Ok(StdinStageOutcome::Empty { byte_len: 0 });
    }
    let explicit_fmt = explicit.and_then(StdinDataFormat::from_input_format);
    let is_binary_magic = prefix.starts_with(PARQUET_MAGIC) || prefix.starts_with(GOOSE_MAGIC);
    if !is_binary_magic
        && !matches!(
            explicit_fmt,
            Some(StdinDataFormat::Parquet | StdinDataFormat::Goose)
        )
    {
        if is_compressed_magic(&prefix) {
            let full = if has_more {
                read_all_bounded(prefix, &mut stdin, limit)?
            } else {
                prefix
            };
            let (decompressed, truncated) = decompress_text_prefix(&full)?;
            if !truncated
                && std::str::from_utf8(&decompressed)
                    .is_ok_and(|text| strip_bom_and_ws(text).is_empty())
            {
                return Ok(StdinStageOutcome::Empty {
                    byte_len: decompressed.len(),
                });
            }
            let fmt = match explicit_fmt {
                Some(fmt) => fmt,
                None => classify_text_as_data(&decompressed, truncated)?,
            };
            return write_staged_file(&full, None, fmt, limit).map(StdinStageOutcome::Staged);
        }
        if std::str::from_utf8(&prefix).is_ok_and(|text| strip_bom_and_ws(text).is_empty()) {
            let full = if has_more {
                read_all_bounded(prefix, &mut stdin, limit)?
            } else {
                prefix
            };
            if std::str::from_utf8(&full).is_ok_and(|text| strip_bom_and_ws(text).is_empty()) {
                return Ok(StdinStageOutcome::Empty {
                    byte_len: full.len(),
                });
            }
            let fmt = match explicit_fmt {
                Some(fmt) => fmt,
                None => classify_data_bytes(&full, false, explicit)?,
            };
            return write_staged_file(&full, None, fmt, limit).map(StdinStageOutcome::Staged);
        }
    }
    let inspect_len = if has_more {
        prefix.len().saturating_sub(1)
    } else {
        prefix.len()
    };
    let fmt = match explicit_fmt {
        Some(fmt) => fmt,
        None => classify_data_bytes(&prefix[..inspect_len], has_more, explicit)?,
    };
    write_staged_file(
        &prefix,
        has_more.then_some(&mut stdin as &mut dyn Read),
        fmt,
        limit,
    )
    .map(StdinStageOutcome::Staged)
}

/// Stages piped stdin as data for `inspect -` and `copy -` (errors cleanly if stdin is empty).
pub fn stage_stdin_data(
    explicit: Option<InputFormatArg>,
    memory_limit: Option<usize>,
) -> exn::Result<StagedStdin, CliError> {
    match stage_stdin_data_with_status(explicit, memory_limit)? {
        StdinStageOutcome::Staged(staged) => Ok(staged),
        StdinStageOutcome::Empty { byte_len } => {
            exn::bail!(CliError::invalid_arg(empty_stdin_message(
                "stdin", byte_len
            )))
        }
    }
}
