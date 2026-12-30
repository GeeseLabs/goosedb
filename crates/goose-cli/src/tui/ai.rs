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

//! Optional external NL-to-SQL hook (`? <prompt>`) backed by `GOOSE_AI_CMD`.
//!
//! Passes strictly schema-only metadata (zero row data, zero credentials, bounded to 16 KiB)
//! on stdin and returns one validated SQL statement that is never auto-executed.

use std::io::Read as _;
use std::io::Seek as _;
use std::io::SeekFrom;
use std::io::Write as _;
use std::process::Child;
use std::process::Command;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use parking_lot::Mutex;
use serde::Serialize;

use crate::error::CliError;
use crate::repl::CatalogSnapshot;
use crate::repl::lexer;
use crate::repl::registry;

/// Environment variable configuring the external NL-to-SQL command.
pub(crate) const AI_CMD_ENV: &str = "GOOSE_AI_CMD";

/// Hard upper bound on the schema-only JSON written to subprocess stdin.
pub(crate) const MAX_SCHEMA_JSON_BYTES: usize = 16 * 1024;

/// Maximum prompt bytes included inside the 16 KiB schema JSON payload.
const MAX_PROMPT_BYTES: usize = 4 * 1024;

/// Maximum stdout bytes accepted from an external AI helper command.
const MAX_AI_STDOUT_BYTES: usize = 64 * 1024;

/// Maximum stderr bytes captured into an error message on non-zero exit.
const MAX_AI_STDERR_BYTES: usize = 4 * 1024;

/// Shared cancellation handle for an in-flight `GOOSE_AI_CMD` child process.
#[derive(Clone, Default)]
pub(crate) struct ActiveAiChild {
    inner: Arc<Mutex<Option<Child>>>,
}

impl ActiveAiChild {
    /// Terminates any currently running AI subprocess (including its process group on Unix).
    pub(crate) fn kill(&self) {
        let mut guard = self.inner.lock();
        if let Some(child) = guard.as_mut() {
            terminate_child(child);
        }
    }

    fn install_or_cancel(&self, mut child: Child, cancel: &AtomicBool) -> bool {
        let mut guard = self.inner.lock();
        if cancel.load(Ordering::Acquire) {
            terminate_child(&mut child);
            let _ = child.wait();
            return false;
        }
        *guard = Some(child);
        true
    }

    fn take(&self) -> Option<Child> {
        self.inner.lock().take()
    }
}

fn terminate_child(child: &mut Child) {
    #[cfg(unix)]
    {
        let pid = child.id() as libc::pid_t;
        if pid > 0 {
            // SAFETY: child was spawned in its own process group (`process_group(0)`) and has
            // not been reaped yet while held under `ActiveAiChild`'s lock, so `-pid` targets
            // only this child's process group.
            unsafe {
                libc::kill(-pid, libc::SIGKILL);
            }
        }
    }
    let _ = child.kill();
}

/// Parses a single-line `?` or `? <prompt>` request.
pub(crate) fn parse_ai_prompt(input: &str) -> Option<&str> {
    let trimmed = input.trim();
    if trimmed.contains('\n') {
        return None;
    }
    if trimmed == "?" {
        return Some("");
    }
    let rest = trimmed.strip_prefix('?')?;
    if rest.starts_with(char::is_whitespace) {
        Some(rest.trim())
    } else {
        None
    }
}

/// Returns `true` when `input` is a complete single-line `?` NL-to-SQL prompt.
pub(crate) fn is_ai_prompt(input: &str) -> bool {
    parse_ai_prompt(input).is_some()
}

/// Reads the configured `GOOSE_AI_CMD` through `GlobalContext`, falling back to `[client].ai_cmd`
/// from `goose.toml`.
pub(crate) fn configured_ai_cmd(ctx: &goose_ir::GlobalContext) -> Option<String> {
    if let Some(cmd) = ctx
        .env_var(AI_CMD_ENV)
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
    {
        return Some(cmd);
    }
    crate::config::layers::Settings::load_in(ctx, &crate::cli::ConfigFiles::default(), false)
        .ok()
        .and_then(|s| s.file.client.ai_cmd)
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
}

/// Concise setup message shown when `GOOSE_AI_CMD` is unset.
pub(crate) fn setup_hint() -> String {
    format!(
        "NL-to-SQL hook is not configured ({AI_CMD_ENV} is unset).\n\
         Set {AI_CMD_ENV} to a command that reads schema JSON on stdin and prints one SQL statement to stdout:\n\
           export {AI_CMD_ENV}=\"my-sql-helper\"\n\
         Then type: ? <question>  (populates the editor only; never auto-executes; use \\?, \\h, or .help for command help)"
    )
}

/// Usage message for a bare `?` line.
pub(crate) fn usage_or_setup_hint_for(
    ctx: &goose_ir::GlobalContext,
    ai_cmd: Option<&str>,
) -> String {
    if ai_cmd.is_some() || configured_ai_cmd(ctx).is_some() {
        format!(
            "Usage: ? <question>  (runs {AI_CMD_ENV} or [client].ai_cmd with schema-only JSON; populates editor, never auto-executes; use \\?, \\h, or .help for command help)"
        )
    } else {
        setup_hint()
    }
}

/// Extracts only the active catalog/namespace suffix from a connection label, stripping host/URIs.
pub(crate) fn active_catalog_from_label(connection_label: &str) -> String {
    let raw = connection_label
        .rsplit_once('/')
        .map_or("default", |(_, cat)| cat)
        .trim();
    if raw.is_empty() {
        "default".to_owned()
    } else {
        goose_io::redact_uri(raw)
    }
}

#[derive(Serialize)]
struct AiSchemaRequest<'a> {
    prompt: &'a str,
    dialect: &'static str,
    catalog: &'a str,
    tables: Vec<AiTableSchema>,
}

#[derive(Serialize)]
struct AiTableSchema {
    name: String,
    columns: Vec<AiColumnSchema>,
}

#[derive(Serialize)]
struct AiColumnSchema {
    name: String,
    #[serde(rename = "type")]
    data_type: String,
}

/// Serializes a compact schema-only JSON request bounded strictly to `<= 16 KiB`.
///
/// Includes prompt, dialect (`"goosedb"`), active catalog, and table/column schemas only —
/// never row data and never credentials.
pub(crate) fn build_schema_json(prompt: &str, catalog: &str, snapshot: &CatalogSnapshot) -> String {
    let safe_prompt = truncate_utf8_bytes(prompt.trim(), MAX_PROMPT_BYTES);
    let redacted_catalog = goose_io::redact_uri(catalog.trim());
    let safe_catalog = truncate_utf8_bytes(
        if redacted_catalog.is_empty() {
            "default"
        } else {
            &redacted_catalog
        },
        256,
    );

    let mut req = AiSchemaRequest {
        prompt: safe_prompt,
        dialect: "goosedb",
        catalog: safe_catalog,
        tables: Vec::new(),
    };
    let mut best = serde_json::to_string(&req).unwrap_or_else(|_| {
        r#"{"prompt":"","dialect":"goosedb","catalog":"default","tables":[]}"#.to_owned()
    });
    if best.len() > MAX_SCHEMA_JSON_BYTES {
        req.prompt = truncate_utf8_bytes(safe_prompt, 512);
        best = serde_json::to_string(&req).unwrap_or_else(|_| {
            r#"{"prompt":"","dialect":"goosedb","catalog":"default","tables":[]}"#.to_owned()
        });
    }

    for table_name in &snapshot.tables {
        let safe_table = goose_io::redact_uri(table_name);
        let columns: Vec<AiColumnSchema> = snapshot
            .column_types_by_table
            .get(table_name)
            .map(|typed| {
                typed
                    .iter()
                    .map(|(col, dtype)| AiColumnSchema {
                        name: col.clone(),
                        data_type: dtype.clone(),
                    })
                    .collect()
            })
            .unwrap_or_else(|| {
                snapshot
                    .columns_by_table
                    .get(table_name)
                    .into_iter()
                    .flatten()
                    .map(|col| AiColumnSchema {
                        name: col.clone(),
                        data_type: String::new(),
                    })
                    .collect()
            });

        req.tables.push(AiTableSchema {
            name: safe_table,
            columns,
        });
        match serde_json::to_string(&req) {
            Ok(encoded) if encoded.len() <= MAX_SCHEMA_JSON_BYTES => {
                best = encoded;
            }
            _ => {
                req.tables.pop();
                break;
            }
        }
    }
    best
}

/// Strips optional markdown code fences and validates that stdout contains one SQL statement.
pub fn extract_generated_sql(raw: &str) -> exn::Result<String, CliError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        exn::bail!(CliError::invalid_arg(
            "AI command returned empty SQL output"
        ));
    }

    let unfenced = if let Some(after_open) = trimmed.strip_prefix("```") {
        let Some((_info, rest)) = after_open.split_once('\n') else {
            exn::bail!(CliError::invalid_arg(
                "AI command returned an unclosed markdown code fence"
            ));
        };
        let rest_trimmed = rest.trim_end();
        let Some(body) = rest_trimmed.strip_suffix("```") else {
            exn::bail!(CliError::invalid_arg(
                "AI command returned an unclosed markdown code fence"
            ));
        };
        let inner = body.trim();
        if inner.lines().any(|l| l.trim_start().starts_with("```")) {
            exn::bail!(CliError::invalid_arg(
                "AI command returned multiple fenced blocks; expected one SQL statement"
            ));
        }
        inner
    } else {
        trimmed
    };

    if unfenced.is_empty() {
        exn::bail!(CliError::invalid_arg(
            "AI command returned empty SQL output"
        ));
    }
    if registry::is_meta(unfenced)
        || is_ai_prompt(unfenced)
        || crate::repl::split_script_entries(unfenced)
            .iter()
            .any(|entry| matches!(entry, crate::repl::ScriptEntry::Meta(_)))
    {
        exn::bail!(CliError::invalid_arg(
            "AI command must return a SQL statement, not a REPL command"
        ));
    }

    let slices = lexer::split_statements(unfenced);
    if slices.is_empty() {
        exn::bail!(CliError::invalid_arg(
            "AI command returned empty SQL output"
        ));
    }
    if slices.len() > 1 {
        exn::bail!(CliError::invalid_arg(format!(
            "AI command returned {} statements; expected a single SQL statement",
            slices.len()
        )));
    }
    if slices[0].expanded {
        exn::bail!(CliError::invalid_arg(
            "AI command returned unsupported \\G terminator"
        ));
    }

    let stmt = unfenced[slices[0].range.clone()].trim();
    if stmt.is_empty() {
        exn::bail!(CliError::invalid_arg(
            "AI command returned empty SQL output"
        ));
    }
    if is_ai_prompt(stmt)
        || lexer::looks_like_inline_meta(stmt)
        || crate::repl::split_script_entries(stmt)
            .iter()
            .any(|entry| matches!(entry, crate::repl::ScriptEntry::Meta(_)))
    {
        exn::bail!(CliError::invalid_arg(
            "AI command must return a SQL statement, not a REPL command"
        ));
    }
    let exec_stmts = lexer::split_workbench_statements(stmt);
    if exec_stmts.len() != 1 {
        exn::bail!(CliError::invalid_arg(format!(
            "AI command returned {} statements; expected a single SQL statement",
            exec_stmts.len()
        )));
    }
    let normalized = format!("{stmt};");
    if lexer::is_complete(&normalized) {
        Ok(normalized)
    } else {
        let terminated = format!("{stmt}\n;");
        if !lexer::is_complete(&terminated) {
            exn::bail!(CliError::invalid_arg(
                "AI command returned an incomplete SQL statement"
            ));
        }
        Ok(terminated)
    }
}

/// Runs the configured AI command (`ai_cmd` override, `GOOSE_AI_CMD`, or `[client].ai_cmd`)
/// on the caller's thread with cooperative cancellation.
pub(crate) fn run_configured_ai_cmd(
    ctx: &goose_ir::GlobalContext,
    override_cmd: Option<&str>,
    prompt: &str,
    catalog: &str,
    snapshot: &CatalogSnapshot,
    cancel: &AtomicBool,
    active_child: &ActiveAiChild,
) -> exn::Result<String, CliError> {
    let resolved = override_cmd
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| configured_ai_cmd(ctx));
    let Some(ai_cmd) = resolved else {
        exn::bail!(CliError::invalid_arg(setup_hint()));
    };
    run_ai_command(&ai_cmd, prompt, catalog, snapshot, cancel, active_child)
}

/// Executes an external NL-to-SQL command string, feeding bounded schema-only JSON on stdin.
pub(crate) fn run_ai_command(
    ai_cmd: &str,
    prompt: &str,
    catalog: &str,
    snapshot: &CatalogSnapshot,
    cancel: &AtomicBool,
    active_child: &ActiveAiChild,
) -> exn::Result<String, CliError> {
    if cancel.load(Ordering::Acquire) {
        exn::bail!(CliError::interrupted());
    }
    let payload = build_schema_json(prompt, catalog, snapshot);

    let mut stdin_file = tempfile::tempfile()
        .map_err(|e| CliError::transport(format!("Could not prepare AI stdin buffer: {e}")))?;
    stdin_file
        .write_all(payload.as_bytes())
        .and_then(|()| stdin_file.flush())
        .and_then(|()| stdin_file.seek(SeekFrom::Start(0)))
        .map_err(|e| CliError::transport(format!("Could not write AI stdin payload: {e}")))?;

    let mut stderr_file = tempfile::tempfile()
        .map_err(|e| CliError::transport(format!("Could not prepare AI stderr buffer: {e}")))?;
    let stderr_child = stderr_file
        .try_clone()
        .map_err(|e| CliError::transport(format!("Could not clone AI stderr handle: {e}")))?;

    let mut command = build_shell_command(ai_cmd);
    command
        .stdin(Stdio::from(stdin_file))
        .stdout(Stdio::piped())
        .stderr(Stdio::from(stderr_child));

    let mut child = Command::spawn(&mut command)
        .map_err(|e| CliError::transport(format!("Could not launch {AI_CMD_ENV}: {e}")))?;
    let mut stdout = child
        .stdout
        .take()
        .ok_or_else(|| CliError::transport("AI command stdout pipe unavailable"))?;

    if !active_child.install_or_cancel(child, cancel) {
        exn::bail!(CliError::interrupted());
    }

    let mut raw_stdout = Vec::new();
    let read_result = stdout
        .by_ref()
        .take((MAX_AI_STDOUT_BYTES + 1) as u64)
        .read_to_end(&mut raw_stdout);
    drop(stdout);

    if raw_stdout.len() > MAX_AI_STDOUT_BYTES {
        active_child.kill();
    }

    let status = if let Some(mut child) = active_child.take() {
        child
            .wait()
            .map_err(|e| CliError::transport(format!("Failed waiting for {AI_CMD_ENV}: {e}")))?
    } else {
        exn::bail!(CliError::interrupted());
    };

    if cancel.load(Ordering::Acquire) {
        exn::bail!(CliError::interrupted());
    }
    read_result
        .map_err(|e| CliError::transport(format!("Could not read {AI_CMD_ENV} stdout: {e}")))?;
    if raw_stdout.len() > MAX_AI_STDOUT_BYTES {
        exn::bail!(CliError::invalid_arg(format!(
            "{AI_CMD_ENV} output exceeded {} KiB limit",
            MAX_AI_STDOUT_BYTES / 1024
        )));
    }
    if !status.success() {
        let stderr_text = read_bounded_stderr(&mut stderr_file);
        let detail = if stderr_text.is_empty() {
            String::new()
        } else {
            format!(": {stderr_text}")
        };
        exn::bail!(CliError::transport(format!(
            "{AI_CMD_ENV} exited with {status}{detail}"
        )));
    }

    let text = String::from_utf8(raw_stdout)
        .map_err(|_| CliError::invalid_arg(format!("{AI_CMD_ENV} produced non-UTF-8 output")))?;
    extract_generated_sql(&text)
}

fn build_shell_command(ai_cmd: &str) -> Command {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt as _;
        let mut cmd = Command::new("sh");
        cmd.arg("-c").arg(ai_cmd);
        cmd.process_group(0);
        cmd
    }
    #[cfg(windows)]
    {
        let mut cmd = Command::new("cmd");
        cmd.args(["/C", ai_cmd]);
        cmd
    }
    #[cfg(not(any(unix, windows)))]
    {
        let mut cmd = Command::new("sh");
        cmd.arg("-c").arg(ai_cmd);
        cmd
    }
}

fn read_bounded_stderr(file: &mut std::fs::File) -> String {
    if file.seek(SeekFrom::Start(0)).is_err() {
        return String::new();
    }
    let mut buf = Vec::new();
    let _ = std::io::Read::take(file, MAX_AI_STDERR_BYTES as u64).read_to_end(&mut buf);
    String::from_utf8_lossy(&buf).trim().to_owned()
}

fn truncate_utf8_bytes(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}
