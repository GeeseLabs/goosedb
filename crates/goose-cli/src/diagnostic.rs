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

use std::borrow::Cow;
use std::ops::Range;

use annotate_snippets::AnnotationKind;
use annotate_snippets::Group;
use annotate_snippets::Level;
use annotate_snippets::Renderer;
use annotate_snippets::Snippet;
use goose_control::error::SqlLocation;
use goose_ir::ErrorCode;
use goose_ir::SourceSpan;
use serde_json::json;

/// Kept relative to the submitted statement until the CLI knows its script origin.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SqlDiagnostic {
    pub message: String,
    pub location: SqlLocation,
}

/// 1-based line/column coordinates and clean single-line diagnostic title preserved for
/// structured agent error output.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SourceLocation {
    pub line: usize,
    pub column: usize,
    pub raw_message: String,
}

/// Legacy coordinator messages include statement-relative coordinates. The snippet
/// supplies their file-relative replacements, including the related expression.
pub(crate) fn remote_title(message: &str) -> &str {
    fn coordinates(text: &str, separator: &str) -> bool {
        text.split_once(separator).is_some_and(|(line, column)| {
            line.parse::<usize>().is_ok() && column.parse::<usize>().is_ok()
        })
    }

    let mut title = message;
    if let Some((prefix, tail)) = title.rsplit_once(" (related expression at line ")
        && tail
            .strip_suffix(')')
            .is_some_and(|pos| coordinates(pos, ", column "))
    {
        title = prefix;
    }
    for (start, separator) in [(" at line ", ", column "), (" at Line: ", ", Column: ")] {
        if let Some((prefix, pos)) = title.rsplit_once(start)
            && coordinates(pos, separator)
        {
            return prefix;
        }
    }
    message
}

impl SqlDiagnostic {
    pub fn source_location(&self, source: &str, statement: Range<usize>) -> Option<SourceLocation> {
        let text = source.get(statement.clone())?;
        text.get(self.location.primary.clone())?;
        let offset = statement.start;
        let start = offset.checked_add(self.location.primary.start)?;
        let end = offset.checked_add(self.location.primary.end)?;
        source.get(start..end)?;
        let (line, column) = SourceSpan { start, end }.line_column(source)?;
        let raw_message = if self.message == "SQL parse error: Expected a SQL statement" {
            "Expected a SQL statement or a command beginning with '.'".to_owned()
        } else {
            self.message.clone()
        };
        Some(SourceLocation {
            line,
            column,
            raw_message,
        })
    }

    pub fn render(&self, source: &str, statement: Range<usize>, name: &str) -> Option<String> {
        let text = source.get(statement.clone())?;
        let range = |span: &Range<usize>| {
            text.get(span.clone())?;
            let offset = statement.start;
            let range = offset.checked_add(span.start)?..offset.checked_add(span.end)?;
            source.get(range.clone()).map(|_| range)
        };
        let primary = range(&self.location.primary)?;
        let visible = |s: &str| {
            s.chars()
                .map(|c| if c.is_control() { '�' } else { c })
                .collect::<String>()
        };
        let title = if self.message == "SQL parse error: Expected a SQL statement" {
            "Expected a SQL statement or a command beginning with '.'".to_owned()
        } else {
            visible(&self.message)
        };
        let name = visible(name);
        if !crate::repl::safe_to_echo_sql(source) {
            let (line, col) = SourceSpan {
                start: primary.start,
                end: primary.end,
            }
            .line_column(source)?;
            return Some(format!("{title} at {name}:{line}:{col}"));
        }
        let mut annotation = AnnotationKind::Primary.span(primary.clone());
        if let Some(types) = &self.location.types {
            annotation = annotation.label(format!("has type {}", visible(&types[0])));
        } else if primary.is_empty() {
            annotation = annotation.label("expected here");
        }
        let mut snippet = Snippet::source(source)
            .path(&name)
            .fold(true)
            .annotation(annotation);
        if let Some(related) = self.location.related.as_ref().and_then(range) {
            let label = self.location.types.as_ref().map_or_else(
                || "related expression".to_owned(),
                |types| format!("has type {}", visible(&types[1])),
            );
            snippet = snippet.annotation(AnnotationKind::Context.span(related).label(label));
        }
        let excerpt = Renderer::plain().render(&[Group::with_level(Level::ERROR).element(snippet)]);
        Some(format!("{title}\n{excerpt}"))
    }
}

pub(crate) fn is_sql_syntax_error(message: &str) -> bool {
    message.starts_with("SQL parse error")
        || message.starts_with("Expected a SQL statement")
        || message.starts_with("Unterminated ")
        || message.starts_with("Invalid or unterminated escape string")
        || message.starts_with("Expected hexadecimal digits")
        || message.starts_with("Invalid SQL token")
        || message.starts_with("Invalid numeric literal")
}
pub(crate) fn classify_agent_error(
    code: ErrorCode,
    message: &str,
    has_location: bool,
) -> (&'static str, Option<Cow<'static, str>>) {
    if message.starts_with("Piped stdin is empty") {
        return (
            code.as_str(),
            Some(Cow::Borrowed(crate::stdin_sniff::EMPTY_STDIN_HINT)),
        );
    }
    if matches!(
        code,
        ErrorCode::InvalidSql
            | ErrorCode::InvalidRequest
            | ErrorCode::AccessDenied
            | ErrorCode::AuthRequired
    ) && let Some(hint) = read_only_hint(message)
    {
        return (code.as_str(), Some(Cow::Borrowed(hint)));
    }
    match code {
        ErrorCode::InvalidSql => {
            if is_sql_syntax_error(message) {
                let hint = if has_location {
                    "Check SQL syntax near the reported line and column."
                } else {
                    "Check SQL syntax and statement structure."
                };
                ("sql_syntax_error", Some(Cow::Borrowed(hint)))
            } else if message.contains("Column '") && message.contains("not found") {
                (
                    "column_not_found",
                    Some(Cow::Borrowed(
                        "Run DESCRIBE <source> or check the available columns listed in the message to verify column names.",
                    )),
                )
            } else {
                (code.as_str(), Some(Cow::Borrowed(GENERIC_INVALID_SQL_HINT)))
            }
        }
        ErrorCode::InvalidRequest => (
            "invalid_request",
            Some(Cow::Borrowed(GENERIC_INVALID_REQUEST_HINT)),
        ),
        ErrorCode::TableNotFound => {
            if message.contains("No such file or directory")
                || message.contains("Cannot access '")
                || message.contains("Object not found")
            {
                (
                    "file_not_found",
                    Some(Cow::Borrowed(
                        "Verify the file path exists, is readable, and is wrapped in single quotes (e.g. SELECT * FROM 'path/to/file.parquet').",
                    )),
                )
            } else if (message.contains("Worker '") && message.contains("is not registered"))
                || message.contains("Unknown worker")
            {
                (
                    "table_not_found",
                    Some(Cow::Borrowed(
                        "Run 'goose worker list' to inspect registered workers on the coordinator.",
                    )),
                )
            } else if message.contains("Unknown job") || message.contains("Job '") {
                (
                    "table_not_found",
                    Some(Cow::Borrowed(
                        "Run 'goose job list' to inspect jobs on the coordinator, or verify the job ID and --connect (-C) target.",
                    )),
                )
            } else {
                (
                    "table_not_found",
                    Some(Cow::Borrowed(
                        "Run SHOW TABLES to list available tables, or quote a local file path like 'data.parquet'.",
                    )),
                )
            }
        }
        ErrorCode::MemoryLimitExceeded => (
            "memory_limit_exceeded",
            Some(Cow::Borrowed(
                "Increase --memory-limit, pass --scratch-dir <DIR> to enable external disk spill, or narrow the query with WHERE/LIMIT.",
            )),
        ),
        ErrorCode::AmbiguousColumn => (
            "ambiguous_column",
            Some(Cow::Borrowed(
                "Qualify the column name with its table or alias (e.g. t.col).",
            )),
        ),
        ErrorCode::TypeMismatch => (
            "type_mismatch",
            Some(Cow::Borrowed(
                "Use explicit CAST(expr AS <type>) to align operand types, or run DESCRIBE on the input.",
            )),
        ),
        ErrorCode::DivisionByZero => (
            "division_by_zero",
            Some(Cow::Borrowed(
                "Guard the divisor with NULLIF(divisor, 0) or a CASE expression.",
            )),
        ),
        ErrorCode::Overflow => (
            "overflow",
            Some(Cow::Borrowed(
                "Cast intermediate values to a wider numeric type (such as BIGINT or DOUBLE).",
            )),
        ),
        ErrorCode::AuthRequired | ErrorCode::AccessDenied => {
            if let Some(hint) = sandbox_grant_hint(message) {
                (code.as_str(), Some(hint))
            } else if message.contains("ownership conflict")
                || message.contains("goose.managed_by")
                || message.contains("does not match write origin")
            {
                (
                    code.as_str(),
                    Some(Cow::Borrowed(
                        "Pass --write-origin managed:<owner> for the table's recorded manager, or --write-origin override for an explicit operator override.",
                    )),
                )
            } else if message.starts_with("Missing workspace environment variable")
                || message.starts_with("Cannot read workspace credential file")
            {
                (
                    code.as_str(),
                    Some(Cow::Borrowed(
                        "Export the referenced environment variable (or verify the credential file path), or switch to a workspace profile that does not require it.",
                    )),
                )
            } else if message.contains("aws_chain") || message.contains("[auth.<name>]") {
                (
                    code.as_str(),
                    Some(Cow::Borrowed(
                        "Configure an [auth.<name>] block in Goosefile.toml (for example type = \"aws_chain\") and pass -w <path>.",
                    )),
                )
            } else {
                (
                    code.as_str(),
                    Some(Cow::Borrowed(
                        "Verify credentials (--token / --token-file / GOOSE_TOKEN) and permissions for the target resource.",
                    )),
                )
            }
        }
        ErrorCode::QuotaExceeded => {
            let hint = if message.contains("max_scan_bytes") {
                SCAN_BUDGET_HINT
            } else {
                "Narrow the scan with predicates or LIMIT, or raise the configured scan/concurrency quota."
            };
            ("quota_exceeded", Some(Cow::Borrowed(hint)))
        }
        ErrorCode::Timeout => (
            "timeout",
            Some(Cow::Borrowed(
                "Narrow the scan with predicates or LIMIT, or increase the query timeout.",
            )),
        ),
        ErrorCode::Transport => (
            "transport",
            Some(Cow::Borrowed(
                "Verify the coordinator endpoint is reachable and healthy.",
            )),
        ),
        _ => (code.as_str(), None),
    }
}

/// Extracts a safe `--grant "<mode>:<target>"` specification already suggested by `goose-io`,
/// rejecting control characters or credential-bearing URI delimiters.
fn extract_safe_grant_spec(message: &str) -> Option<&str> {
    let (_, after) = message.split_once("--grant \"")?;
    let (spec, _) = after.split_once('"')?;
    let (mode, target) = spec.split_once(':')?;
    if !matches!(mode, "r" | "m" | "rw")
        || target.is_empty()
        || spec.chars().any(|c| {
            c.is_control() || matches!(c, '?' | '#' | '@' | '\'' | '"' | '`' | '$' | '\\' | ';')
        })
    {
        return None;
    }
    Some(spec)
}

/// Single authoritative sandbox/grant remediation hint with a copy-pasteable one-line fix.
fn sandbox_grant_hint(message: &str) -> Option<Cow<'static, str>> {
    if message.contains("Local path is outside the configured roots")
        || message.contains("Local path or its parent is outside the configured roots")
    {
        let grant =
            extract_safe_grant_spec(message).unwrap_or(if message.contains("or its parent") {
                "rw:<dir>"
            } else {
                "r:<dir>"
            });
        return Some(Cow::Owned(format!(
            "Start the server with `goose serve --grant \"{grant}\"` (or declare the catalog in Goosefile.toml), or bind a local file with `goose -C <target> --input data=<local_path> \"<SQL>\"` or `goose copy <local_path> <target_table>`."
        )));
    }
    if message.contains("Remote location is outside the configured grants") {
        let grant = extract_safe_grant_spec(message).unwrap_or("r:s3://<bucket>/<prefix>/*");
        return Some(Cow::Owned(format!(
            "Start with `goose serve --grant \"{grant}\"` (or add `grants = [\"{grant}\"]` under [server] in goose.toml / declare it in Goosefile.toml)."
        )));
    }
    if message.contains("Review the Goosefile")
        || message.contains("select it explicitly with -w")
        || message.contains("trusted workspace")
        || message.contains("automatically discovered Goosefile")
        || message.contains("Untrusted workspaces cannot")
    {
        return Some(Cow::Borrowed(
            "Pass `goose -w <path> ...` (for example `-w Goosefile.toml`) to explicitly trust the workspace after review, or `goose --no-workspace ...` to ignore it.",
        ));
    }
    None
}

/// Formats a CLI error as a single-line structured JSON object for coding agents.
pub fn format_agent_error(err: &crate::error::CliError) -> String {
    let (line, column, raw_message) = err.agent_location();
    let redacted = goose_io::redact_uri_in_text(raw_message);
    let clean_message = redacted.lines().next().unwrap_or(&redacted).trim();
    let (code, classified_hint) = classify_agent_error(err.code, clean_message, line.is_some());
    let hint = err.remote_hint().or(classified_hint.as_deref());
    json!({
        "error": {
            "code": code,
            "message": clean_message,
            "line": line,
            "column": column,
            "hint": hint,
        }
    })
    .to_string()
}

/// Fallback hint for invalid SQL; too generic to repeat in human output.
const GENERIC_INVALID_SQL_HINT: &str =
    "Verify the SQL statement, arguments, and referenced identifiers.";

/// Fallback hint for invalid CLI arguments, configuration, or request parameters; kept in JSON
/// agent envelopes and omitted in human output when the error message is already specific.
const GENERIC_INVALID_REQUEST_HINT: &str =
    "Verify the command-line arguments, configuration values, or request parameters.";

const SCAN_BUDGET_HINT: &str = "Narrow the scan with predicates or LIMIT, raise limits.max_scan in Goosefile.toml, adjust SET sandbox_max_scan_bytes, or select a larger --profile.";

const READ_ONLY_HINT: &str = "The target is read-only, so credentials will not help. Set read_only = false on the catalog in Goosefile.toml, or check table read_only settings, select a writable --profile, or drop --read-only / GOOSE_READ_ONLY.";

const SESSION_READ_ONLY_HINT: &str = "This session is read-only. An automatically discovered Goosefile opens read-only until you pass -w <Goosefile> after review; --read-only, GOOSE_READ_ONLY and read-only profiles also disable writes.";

const SERVER_READ_ONLY_HINT: &str = "The coordinator was started with --read-only (or GOOSE_READ_ONLY), so credentials will not help. Submit writes to a writable coordinator.";

/// Hint for an error caused by a read-only mount, catalog, session or server rather than by
/// missing credentials.
fn read_only_hint(message: &str) -> Option<&'static str> {
    if message.contains("Server is running in read-only mode") {
        Some(SERVER_READ_ONLY_HINT)
    } else if message.starts_with("Read-only SQL session") {
        Some(SESSION_READ_ONLY_HINT)
    } else if message.contains("Cannot modify a read-only")
        || message.contains("read-only mode")
        || message.contains("read-only catalog")
        || message.contains("read-only mount")
    {
        Some(READ_ONLY_HINT)
    } else {
        None
    }
}

/// Formats a CLI error for people: `error [<code>]: <message>` plus an optional `  hint: ...`
/// line, using the same classification as the JSON envelope.
pub fn format_human_error(err: &crate::error::CliError) -> String {
    let (line, _, raw_message) = err.agent_location();
    let first_line = raw_message.lines().next().unwrap_or(raw_message).trim();
    let (code, _) = classify_agent_error(err.code, first_line, line.is_some());
    let hint = err
        .remote_hint()
        .map(Cow::Borrowed)
        .or_else(|| {
            err.hint().filter(|hint| {
                !matches!(
                    hint.as_ref(),
                    GENERIC_INVALID_SQL_HINT | GENERIC_INVALID_REQUEST_HINT
                )
            })
        })
        .filter(|_| !err.message.to_ascii_lowercase().contains("hint:"));
    let mut text = format!("error [{code}]: {}", err.message.trim_end());
    if let Some(hint) = hint {
        text.push_str("\n  hint: ");
        text.push_str(hint.as_ref());
    }
    text
}
